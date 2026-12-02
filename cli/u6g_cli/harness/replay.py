"""Recorded inputs, replayed: the file u6g run --replay reads, one JSON object per line, in time order.

    {"at": "<RFC 3339>", "source": "<declared source>", "data": <JSON>}     a record of a source, which
                                                                            the Monitoring System acquires
    {"at": "<RFC 3339>", "features": {"<entity>": {"<feature>": <value>}}}  the values the feature gateway
                                                                            serves from that moment
    {"at": "<RFC 3339>", "flow": "<flow>", "document": {...}}               a document of a flow (an
                                                                            observation or an insight of a
                                                                            data product), delivered on the
                                                                            bindings that consume the flow

A record may carry "contentType" where its data is text. The records of a source reach the Monitoring System
through the replay's source adapter, at their times on the run's clock; a source whose records stop for three
of its periods reports no liveness until its next record, and the end of the recording is not a silence."""

import asyncio
import bisect
import json
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from u6g.common.v1 import common_pb2
from u6g.ms.source import Credentials, Liveness, SourceDecl, SourceRecord

from u6g_cli.harness.clock import VirtualTime

FLOWS = frozenset({"observation", "insight", "intent", "outcome"})
KINDS = ("source", "features", "flow")
SILENT_PERIODS = 3
"""The periods without a record after which a replayed source reports no liveness."""


class ReplayError(ValueError):
    """The replay cannot be read; the message names the line."""


@dataclass(frozen=True)
class Line:
    at: datetime
    number: int
    source: str | None = None
    data: bytes = b""
    content_type: str = "application/json"
    features: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    flow: str | None = None
    document: Mapping[str, Any] = field(default_factory=dict)

    @property
    def kind(self) -> str:
        return "source" if self.source is not None else "flow" if self.flow is not None else "features"


@dataclass(frozen=True)
class Replay:
    path: Path
    lines: tuple[Line, ...]

    @property
    def start(self) -> datetime:
        return self.lines[0].at

    @property
    def end(self) -> datetime:
        return self.lines[-1].at

    def of_source(self, name: str) -> tuple[Line, ...]:
        return tuple(line for line in self.lines if line.source == name)

    def sources(self) -> frozenset[str]:
        return frozenset(line.source for line in self.lines if line.source is not None)

    def flow_lines(self) -> tuple[Line, ...]:
        return tuple(line for line in self.lines if line.flow is not None)

    def counts(self) -> dict[str, int]:
        found: dict[str, int] = {}
        for line in self.lines:
            key = line.source or line.flow or "features"
            found[key] = found.get(key, 0) + 1
        return found


def _moment(text: Any, number: int) -> datetime:
    if not isinstance(text, str):
        raise ReplayError(f"line {number}: at is a date and time of RFC 3339")
    try:
        moment = datetime.fromisoformat(text)
    except ValueError as err:
        raise ReplayError(f"line {number}: at {text!r} is not a date and time of RFC 3339") from err
    if moment.tzinfo is None:
        raise ReplayError(f"line {number}: at {text!r} has no time zone")
    return moment.astimezone(UTC)


def parse_line(item: Any, number: int) -> Line:
    if not isinstance(item, dict):
        raise ReplayError(f"line {number}: a line is a JSON object")
    kinds = [k for k in KINDS if k in item]
    if len(kinds) != 1:
        raise ReplayError(f"line {number}: one of source, features or flow, found {kinds or 'none'}")
    at = _moment(item.get("at"), number)
    kind = kinds[0]
    allowed = {"at", kind} | {"source": {"data", "contentType"}, "flow": {"document"}}.get(kind, set())
    extra = sorted(set(item) - allowed)
    if extra:
        raise ReplayError(f"line {number}: fields that are not the replay's: {extra}")
    if kind == "source":
        if "data" not in item:
            raise ReplayError(f"line {number}: a record holds its data")
        content_type = str(item.get("contentType", "application/json"))
        if content_type == "application/json":
            data = json.dumps(item["data"], separators=(",", ":")).encode()
        elif isinstance(item["data"], str):
            data = item["data"].encode()
        else:
            raise ReplayError(f"line {number}: data of {content_type} is text")
        return Line(at, number, source=str(item["source"]), data=data, content_type=content_type)
    if kind == "features":
        features = item["features"]
        if not isinstance(features, dict) or not all(isinstance(v, dict) for v in features.values()):
            raise ReplayError(f"line {number}: features map each entity to its features and values")
        return Line(at, number, features={str(k): dict(v) for k, v in features.items()})
    flow = str(item["flow"])
    if flow not in FLOWS:
        raise ReplayError(f"line {number}: {flow} is not a flow; one of {', '.join(sorted(FLOWS))}")
    if not isinstance(item.get("document"), dict):
        raise ReplayError(f"line {number}: a flow line holds its document")
    return Line(at, number, flow=flow, document=dict(item["document"]))


def load_replay(path: Path) -> Replay:
    lines = []
    with path.open() as handle:
        for number, text in enumerate(handle, start=1):
            if not text.strip():
                continue
            try:
                item = json.loads(text)
            except json.JSONDecodeError as err:
                raise ReplayError(f"line {number}: not JSON: {err}") from err
            lines.append(parse_line(item, number))
    if not lines:
        raise ReplayError(f"{path}: the replay holds no line")
    return Replay(path, tuple(sorted(lines, key=lambda line: (line.at, line.number))))


Observe = Callable[[str, bytes, datetime], bytes]
"""The closed loop of a twin: a recorded record as the source reports it with the twin's state."""


@dataclass
class _Session:
    decl: SourceDecl
    lines: tuple[Line, ...]
    delivered: int = 0
    last: datetime | None = None


class ReplaySource:
    """The source adapter of a declared source in a replay: its recorded records at their times."""

    def __init__(
        self,
        kind: str,
        lines: Sequence[Line],
        time: VirtualTime,
        *,
        observe: Observe | None = None,
        end: datetime | None = None,
    ) -> None:
        self.kind = kind
        self._lines = tuple(lines)
        self._time = time
        self._observe = observe
        self._end = end

    async def open(self, source: SourceDecl, scope: common_pb2.ScopeView, creds: Credentials) -> _Session:
        return _Session(source, self._lines)

    async def records(self, session: _Session) -> AsyncIterator[SourceRecord]:
        for line in session.lines:
            wait = self._time.at(line.at) - self._time.now
            if wait > 0:
                await asyncio.sleep(wait)
            data = self._observe(line.source or "", line.data, line.at) if self._observe else line.data
            session.delivered += 1
            session.last = line.at
            yield SourceRecord(line.source or session.decl.name, data, line.content_type, line.at)

    async def liveness(self, session: _Session) -> Liveness:
        now = self._time.wall()
        if not session.lines or (self._end is not None and now >= self._end):
            return Liveness(bool(session.lines), "the recording ended" if session.lines else "no records")
        period = session.decl.interval_s or 10.0
        if session.last is None:
            alive = now < session.lines[0].at + timedelta(seconds=SILENT_PERIODS * period)
            return Liveness(alive, "before the first record" if alive else "no record yet")
        silent = (now - session.last).total_seconds() > SILENT_PERIODS * period
        return Liveness(not silent, "a recorded silence" if silent else "", session.last)

    async def close(self, session: _Session) -> None:
        return None


class Features:
    """The feature gateway of a replay: for each entity, the latest recorded value of each feature at the
    run's time."""

    def __init__(self, lines: Sequence[Line], time: VirtualTime) -> None:
        self._time = time
        self._series: dict[str, list[tuple[datetime, Mapping[str, Any]]]] = {}
        for line in lines:
            for entity, values in line.features.items():
                self._series.setdefault(entity, []).append((line.at, values))
        self._times = {entity: [at for at, _ in series] for entity, series in self._series.items()}

    def __call__(self, entity: str) -> Mapping[str, Any]:
        series = self._series.get(entity)
        if not series:
            return {}
        upto = bisect.bisect_right(self._times[entity], self._time.wall())
        values: dict[str, Any] = {}
        for _, recorded in series[:upto]:
            values.update(recorded)
        return values


__all__ = [
    "FLOWS",
    "SILENT_PERIODS",
    "Features",
    "Line",
    "Observe",
    "Replay",
    "ReplayError",
    "ReplaySource",
    "load_replay",
    "parse_line",
]
