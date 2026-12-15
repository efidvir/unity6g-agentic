"""The fabric's verdicts as evaluation reads them (specification Section 16.4; decision log 2026-12-13): the
fabric endpoint publishes each verdict it gives on a submission on its domain's topic of verdicts,
u6g.verdicts.<domain>, keyed by instance (u6g_mediator.service), and evaluation keeps each instance's verdicts
for the windows it evaluates: the summary's allow, modify, defer and deny, beside the unresolved submissions
the runtime events give (u6g_eval.events), and so its deferral and unresolved-conflict rates.

A record holds the instance as its key and the verdict as its value, the verdict's identity and generation
among its headers and the same in the value. A record that is no such record is refused with what it lacks
(VerdictRecordRefused), counted and logged, and the reading goes on. The log keeps each verdict once by its
identity, over the span of the longest window, as the outcome log does. The reader follows the topic
through the records the site gives (u6g_eval.outcomes.KafkaRecords)."""

import bisect
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Literal

from u6g.stream import VERDICT_KINDS, StreamRecord

from u6g_eval.outcomes import Records
from u6g_eval.summary import Verdict

logger = logging.getLogger(__name__)

Added = Literal["kept", "repeat", "past"]


class VerdictRecordRefused(ValueError):
    """A record of the topic of verdicts evaluation cannot take: what it lacks."""


@dataclass(frozen=True)
class Given:
    """One verdict of the fabric on one of the agent's submissions."""

    instance: str
    generation: int
    verdict: str
    """The verdict's identity, vrd-..."""
    kind: str
    at: datetime
    intent: str


def given_of(record: StreamRecord) -> Given:
    """The verdict a record holds; VerdictRecordRefused naming what it lacks."""
    try:
        instance = json.loads(record.key)
        found = json.loads(record.value)
    except ValueError as err:
        raise VerdictRecordRefused(f"the key or the value is no JSON: {err}") from err
    if not isinstance(found, dict):
        raise VerdictRecordRefused("the value is no JSON object")
    problems = []
    if not isinstance(instance, str) or not instance or found.get("instance") != instance:
        problems.append("the key names no instance, or another than the verdict's")
    generation = found.get("generation")
    if not isinstance(generation, int) or record.header("u6g-generation") != str(generation):
        problems.append("the verdict and its header name no generation, or two")
    identity = found.get("verdict")
    if not isinstance(identity, str) or not identity or record.header("u6g-message") != identity:
        problems.append("the verdict and its header name no identity, or two")
    kind = found.get("kind")
    if kind not in VERDICT_KINDS:
        problems.append(f"the kind {kind!r} is none of {', '.join(VERDICT_KINDS)}")
    moment = None
    try:
        moment = datetime.fromisoformat(str(found.get("at")).replace("Z", "+00:00"))
    except ValueError:
        problems.append(f"the time {found.get('at')!r} is no time")
    if moment is not None and moment.tzinfo is None:
        problems.append(f"the time {found.get('at')!r} names no offset")
    if problems or moment is None or not isinstance(generation, int):
        raise VerdictRecordRefused("; ".join(problems))
    return Given(
        instance=str(instance),
        generation=generation,
        verdict=str(identity),
        kind=str(kind),
        at=moment.astimezone(UTC),
        intent=str(found.get("intent") or ""),
    )


@dataclass
class _Kept:
    verdicts: list[Given] = field(default_factory=list)
    """In the order of their times."""
    ids: set[str] = field(default_factory=set)


class VerdictLog:
    """The fabric's verdicts on each instance's submissions, each once, over the span of the longest window
    evaluation evaluates."""

    def __init__(self, keep_s: float, *, wall: Callable[[], datetime] | None = None) -> None:
        if not keep_s > 0:
            raise ValueError(f"the log keeps a span above 0 s, found {keep_s}")
        self.keep = timedelta(seconds=keep_s)
        self._wall = wall or (lambda: datetime.now(UTC))
        self._kept: dict[str, _Kept] = {}

    def add(self, given: Given) -> Added:
        horizon = self._wall() - self.keep
        if given.at < horizon:
            return "past"
        kept = self._kept.setdefault(given.instance, _Kept())
        self._forget(kept, horizon)
        if given.verdict in kept.ids:
            return "repeat"
        bisect.insort(kept.verdicts, given, key=lambda g: g.at)
        kept.ids.add(given.verdict)
        return "kept"

    def within(
        self, instance: str, start: datetime, end: datetime, generation: int | None = None
    ) -> list[Verdict]:
        """The verdicts on an instance's submissions in [start, end), of one generation or of all, in the
        order of their times."""
        kept = self._kept.get(instance)
        if kept is None:
            return []
        self._forget(kept, self._wall() - self.keep)
        return [
            Verdict(g.at, g.kind)
            for g in kept.verdicts
            if start <= g.at < end and (generation is None or g.generation == generation)
        ]

    def held(self) -> int:
        return sum(len(kept.ids) for kept in self._kept.values())

    @staticmethod
    def _forget(kept: _Kept, horizon: datetime) -> None:
        gone = bisect.bisect_left(kept.verdicts, horizon, key=lambda g: g.at)
        for g in kept.verdicts[:gone]:
            kept.ids.discard(g.verdict)
        del kept.verdicts[:gone]


@dataclass
class VerdictsCounted:
    read: int = 0
    kept: int = 0
    repeats: int = 0
    past: int = 0
    refused: int = 0


class VerdictReader:
    """Follows the topic of verdicts into the log, counting what it reads."""

    def __init__(self, records: Records, log: VerdictLog) -> None:
        self.records = records
        self.log = log
        self.counted = VerdictsCounted()

    async def run(self) -> None:
        """Reads until the records end. StreamUnavailable where the stream layer cannot be reached."""
        async for record in self.records.records():
            self.take(record)

    def take(self, record: StreamRecord) -> None:
        self.counted.read += 1
        try:
            given = given_of(record)
        except VerdictRecordRefused as err:
            self.counted.refused += 1
            logger.warning("a record of the verdicts is refused: %s", err)
            return
        added = self.log.add(given)
        if added == "kept":
            self.counted.kept += 1
        elif added == "repeat":
            self.counted.repeats += 1
        else:
            self.counted.past += 1


__all__ = [
    "Given",
    "VerdictLog",
    "VerdictReader",
    "VerdictRecordRefused",
    "VerdictsCounted",
    "given_of",
]
