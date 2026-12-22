"""The samples of an objective's KPI (specification Section 16.4; [FW] 9.5; the owner's ruling of 2026-12-22):
the observations of the metric the KPI's entry names (samples.metric) on the domains' observation streams,
u6g.observations.<domain>, for the objects of the agent's scope, a window's value for each object formed as
the entry's samples.formation says.

- availability: one minus the seconds the samples count over the seconds of the window, as
  kpi/link-availability takes the radios' unavailable seconds (transport/metric/unavailable-seconds, one
  sample per completed performance monitoring interval, stamped with its end).
- planRatio: the mean of the samples over the window, divided by the object's plan for the KPI in the site's
  settings (config.evaluation.plans), as kpi/link-capacity-ratio takes the capacity against its plan; an
  object without a plan gives no value.

An observation counts in the window (start, end] its windowEnd falls in. An object without an observation in
the window gives no value, and a window without a value leaves the objective unknown (u6g_eval.objectives).
The log keeps the span the evaluation keeps, one observation for each metric, object and windowEnd; a record
without its metric, object, number and windowEnd is refused and counted."""

import bisect
import json
import logging
from collections.abc import AsyncIterator, Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol

from u6g.stream import StreamRecord

from u6g_eval.objectives import Sample

logger = logging.getLogger(__name__)

FORMATIONS = ("availability", "planRatio")
"""How a window's value of the KPI is formed from the samples of its metric."""
CATALOG = "catalog://"


def metric_of(ref: str) -> str:
    """A metric's identity, without the scheme or the version: transport/metric/capacity."""
    return ref.removeprefix(CATALOG).split("@", 1)[0]


@dataclass(frozen=True)
class Observed:
    """One observation of a metric: its object, the end of its window and its value."""

    object: str
    end: datetime
    value: float


class ObservationRecordRefused(ValueError):
    """A record of an observation stream without its metric, object, number or windowEnd."""


def observed_of(record: StreamRecord) -> tuple[str, Observed]:
    """The metric and the observation a record carries. ObservationRecordRefused where it lacks one."""
    try:
        document = json.loads(record.value)
        metric, name, value = document["metric"], document["object"], document["value"]
        end = datetime.fromisoformat(str(document["envelope"]["times"]["windowEnd"]))
    except (ValueError, KeyError, TypeError) as err:
        raise ObservationRecordRefused(
            f"no observation with its metric, object, value and windowEnd: {err}"
        ) from err
    if not isinstance(metric, str) or not isinstance(name, str) or not metric or not name:
        raise ObservationRecordRefused("the observation names no metric or object")
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ObservationRecordRefused(f"the observation's value {value!r} is no number")
    if end.tzinfo is None:
        raise ObservationRecordRefused(f"the windowEnd {end.isoformat()} carries no offset")
    return metric_of(metric), Observed(name, end.astimezone(UTC), float(value))


class ObservationLog:
    """The observations evaluation keeps, by metric and object, for the span it keeps back from the wall
    clock."""

    def __init__(self, keep_s: float, *, wall: Callable[[], datetime] | None = None) -> None:
        if not keep_s > 0:
            raise ValueError(f"the log keeps a span above 0 s, found {keep_s}")
        self.keep = timedelta(seconds=keep_s)
        self._wall = wall or (lambda: datetime.now(UTC))
        self._series: dict[str, dict[str, list[Observed]]] = {}

    def add(self, metric: str, observed: Observed) -> bool:
        """Keeps an observation; False for one past the span or a repeat of one kept."""
        horizon = self._wall() - self.keep
        if observed.end <= horizon:
            return False
        series = self._series.setdefault(metric, {}).setdefault(observed.object, [])
        if any(o.end == observed.end for o in series):
            return False
        bisect.insort(series, observed, key=lambda o: o.end)
        while series and series[0].end <= horizon:
            series.pop(0)
        return True

    def within(
        self, metric: str, objects: Iterable[str], start: datetime, end: datetime
    ) -> dict[str, list[Observed]]:
        """The observations of the metric of each object with any in the window (start, end]."""
        found = {}
        held = self._series.get(metric, {})
        for name in objects:
            inside = [o for o in held.get(name, []) if start < o.end <= end]
            if inside:
                found[name] = inside
        return found


def samples_of(
    formation: str,
    observed: Mapping[str, list[Observed]],
    start: datetime,
    end: datetime,
    plans: Mapping[str, float],
) -> list[Sample]:
    """The window's value of the KPI for each object with observations, formed as the formation says;
    ValueError for a formation of none of FORMATIONS."""
    if formation not in FORMATIONS:
        raise ValueError(f"the formation {formation!r} is none of {', '.join(FORMATIONS)}")
    window_s = (end - start).total_seconds()
    found = []
    for name, values in sorted(observed.items()):
        if formation == "availability":
            value = 1.0 - sum(o.value for o in values) / window_s
        else:
            plan = plans.get(name)
            if plan is None:
                continue
            value = sum(o.value for o in values) / len(values) / plan
        found.append(Sample(name, end, value))
    return found


class Records(Protocol):
    """The records of an observation stream, in the order of each partition."""

    def records(self) -> AsyncIterator[StreamRecord]: ...


@dataclass
class Counted:
    """What the reader read, and what it did with each record."""

    read: int = 0
    refused: int = 0
    kept: int = 0


class ObservationReader:
    """Follows an observation stream into the log, counting what it reads."""

    def __init__(self, records: Records, log: ObservationLog) -> None:
        self.records = records
        self.log = log
        self.counted = Counted()

    async def run(self) -> None:
        """Reads until the records end; a record refused is logged and counted, and the reading goes on.
        StreamUnavailable where the stream layer cannot be reached."""
        async for record in self.records.records():
            self.take(record)

    def take(self, record: StreamRecord) -> None:
        self.counted.read += 1
        try:
            metric, observed = observed_of(record)
        except ObservationRecordRefused as err:
            self.counted.refused += 1
            logger.warning("a record of an observation stream is refused: %s", err)
            return
        if self.log.add(metric, observed):
            self.counted.kept += 1


__all__ = [
    "FORMATIONS",
    "ObservationLog",
    "ObservationReader",
    "ObservationRecordRefused",
    "Observed",
    "metric_of",
    "observed_of",
    "samples_of",
]
