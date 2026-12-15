"""The runtime events as evaluation reads them (specification Section 16.4; decision log 2026-12-13): the
agent host publishes each event its runtimes report on its domain's topic of runtime events,
u6g.events.<domain>, keyed by instance (u6g_agenthost.eventstream), and evaluation keeps, for the windows it
evaluates, what they count:

- a conformance fault by its kind of Annex C.3 (CONFORMANCE_FAULT, its detail's conformance) and a deadline
  overrun (DEADLINE_OVERRUN): the runtime faults of the outcome summary;
- a submission the fabric left without a verdict (MEDIATION_UNRESOLVED): an unresolved verdict of the summary;
- an objective whose budget of re-decisions was spent (BUDGET_EXHAUSTED, its detail's objective): the
  assurance state's failed.

A record holds the instance as its key and the event's JSON form as its value, the event's identity and
generation among its headers and the same in the event. A record that is no such record is refused with
what it lacks (EventRecordRefused), counted and logged, and the reading goes on. The log keeps each event
once by its identity, over the span of the longest window, as the outcome log does; an event of another
kind counts for nothing. The reader follows the topic through the records the site gives
(u6g_eval.outcomes.KafkaRecords)."""

import bisect
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Literal

from u6g.stream import StreamRecord

from u6g_eval.outcomes import Records
from u6g_eval.summary import RuntimeFault, Verdict

logger = logging.getLogger(__name__)

COUNTED = ("CONFORMANCE_FAULT", "DEADLINE_OVERRUN", "MEDIATION_UNRESOLVED", "BUDGET_EXHAUSTED")
"""The kinds of runtime event evaluation counts."""

Added = Literal["kept", "repeat", "past", "uncounted"]


class EventRecordRefused(ValueError):
    """A record of the topic of runtime events evaluation cannot take: what it lacks."""


@dataclass(frozen=True)
class Taken:
    """What one runtime event holds for evaluation."""

    instance: str
    generation: int
    id: str
    kind: str
    """The kind's name, CONFORMANCE_FAULT for example."""
    at: datetime
    conformance: str | None = None
    """A conformance fault's kind of Annex C.3."""
    objective: str | None = None
    """The objective whose budget of re-decisions an event of the budget names."""


def taken_of(record: StreamRecord) -> Taken:
    """The event a record holds; EventRecordRefused naming what it lacks."""
    try:
        instance = json.loads(record.key)
        event = json.loads(record.value)
    except ValueError as err:
        raise EventRecordRefused(f"the key or the value is no JSON: {err}") from err
    if not isinstance(event, dict):
        raise EventRecordRefused("the value is no JSON object")
    problems = []
    if not isinstance(instance, str) or not instance or event.get("instance") != instance:
        problems.append("the key names no instance, or another than the event's")
    generation = event.get("generation")
    if not isinstance(generation, int) or record.header("u6g-generation") != str(generation):
        problems.append("the event and its header name no generation, or two")
    identity = event.get("id")
    if not isinstance(identity, str) or not identity or record.header("u6g-message") != identity:
        problems.append("the event and its header name no identity, or two")
    kind, at = event.get("kind"), event.get("at")
    if not isinstance(kind, str) or not kind:
        problems.append("the event names no kind")
    moment = None
    try:
        moment = datetime.fromisoformat(str(at).replace("Z", "+00:00"))
    except ValueError:
        problems.append(f"the event's time {at!r} is no time")
    if moment is not None and moment.tzinfo is None:
        problems.append(f"the event's time {at!r} names no offset")
    if problems or moment is None or not isinstance(generation, int):
        raise EventRecordRefused("; ".join(problems))
    found = event.get("detail")
    detail = found if isinstance(found, dict) else {}
    conformance, objective = detail.get("conformance"), detail.get("objective")
    return Taken(
        instance=str(instance),
        generation=generation,
        id=str(identity),
        kind=str(kind),
        at=moment.astimezone(UTC),
        conformance=conformance if isinstance(conformance, str) and conformance else None,
        objective=objective if isinstance(objective, str) and objective else None,
    )


@dataclass
class _Kept:
    events: list[Taken] = field(default_factory=list)
    """In the order of their times."""
    ids: set[str] = field(default_factory=set)


class EventLog:
    """The runtime events evaluation counts, of each instance, each once, over the span of the longest window
    it evaluates."""

    def __init__(self, keep_s: float, *, wall: Callable[[], datetime] | None = None) -> None:
        if not keep_s > 0:
            raise ValueError(f"the log keeps a span above 0 s, found {keep_s}")
        self.keep = timedelta(seconds=keep_s)
        self._wall = wall or (lambda: datetime.now(UTC))
        self._kept: dict[str, _Kept] = {}

    def add(self, taken: Taken) -> Added:
        if taken.kind not in COUNTED:
            return "uncounted"
        horizon = self._wall() - self.keep
        if taken.at < horizon:
            return "past"
        kept = self._kept.setdefault(taken.instance, _Kept())
        self._forget(kept, horizon)
        if taken.id in kept.ids:
            return "repeat"
        bisect.insort(kept.events, taken, key=lambda e: e.at)
        kept.ids.add(taken.id)
        return "kept"

    def within(
        self, instance: str, start: datetime, end: datetime, generation: int | None = None
    ) -> list[Taken]:
        """The events of an instance in [start, end), of one generation or of all, in the order of their
        times."""
        kept = self._kept.get(instance)
        if kept is None:
            return []
        self._forget(kept, self._wall() - self.keep)
        return [
            e
            for e in kept.events
            if start <= e.at < end and (generation is None or e.generation == generation)
        ]

    def faults(
        self, instance: str, start: datetime, end: datetime, generation: int | None = None
    ) -> list[RuntimeFault]:
        """The conformance faults, by their kind, and the deadline overruns of the window, for its summary."""
        found = []
        for e in self.within(instance, start, end, generation):
            if e.kind == "CONFORMANCE_FAULT" and e.conformance is not None:
                found.append(RuntimeFault(e.at, e.conformance))
            elif e.kind == "DEADLINE_OVERRUN":
                found.append(RuntimeFault(e.at, "deadlineOverrun"))
        return found

    def unresolved(
        self, instance: str, start: datetime, end: datetime, generation: int | None = None
    ) -> list[Verdict]:
        """The submissions the fabric left without a verdict in the window, as unresolved verdicts."""
        return [
            Verdict(e.at, "unresolved")
            for e in self.within(instance, start, end, generation)
            if e.kind == "MEDIATION_UNRESOLVED"
        ]

    def spent(self, instance: str, start: datetime, end: datetime, generation: int | None = None) -> set[str]:
        """The objectives whose budget of re-decisions was spent in the window."""
        return {
            e.objective
            for e in self.within(instance, start, end, generation)
            if e.kind == "BUDGET_EXHAUSTED" and e.objective is not None
        }

    def held(self) -> int:
        return sum(len(kept.ids) for kept in self._kept.values())

    @staticmethod
    def _forget(kept: _Kept, horizon: datetime) -> None:
        gone = bisect.bisect_left(kept.events, horizon, key=lambda e: e.at)
        for e in kept.events[:gone]:
            kept.ids.discard(e.id)
        del kept.events[:gone]


@dataclass
class EventsCounted:
    read: int = 0
    kept: int = 0
    repeats: int = 0
    past: int = 0
    uncounted: int = 0
    refused: int = 0


class EventReader:
    """Follows the topic of runtime events into the log, counting what it reads."""

    def __init__(self, records: Records, log: EventLog) -> None:
        self.records = records
        self.log = log
        self.counted = EventsCounted()

    async def run(self) -> None:
        """Reads until the records end. StreamUnavailable where the stream layer cannot be reached."""
        async for record in self.records.records():
            self.take(record)

    def take(self, record: StreamRecord) -> None:
        self.counted.read += 1
        try:
            taken = taken_of(record)
        except EventRecordRefused as err:
            self.counted.refused += 1
            logger.warning("a record of the runtime events is refused: %s", err)
            return
        added = self.log.add(taken)
        if added == "kept":
            self.counted.kept += 1
        elif added == "repeat":
            self.counted.repeats += 1
        elif added == "past":
            self.counted.past += 1
        else:
            self.counted.uncounted += 1


__all__ = [
    "COUNTED",
    "EventLog",
    "EventReader",
    "EventRecordRefused",
    "EventsCounted",
    "Taken",
    "taken_of",
]
