"""Item 1.13: the runtime events on the domain's stream layer, from the agent host to evaluation
(u6g_agenthost.eventstream, u6g_eval.events; Section 16.4; decision log 2026-12-13).

- The AuthorityService hands each event it records, once, to the stream; the publisher sends each on
  u6g.events.<domain> at least once and in order, through a loss of the stream layer, keyed by the instance
  with the event's identity, generation and schema in its headers, and drops the oldest beyond what it keeps.
- The Decision Engine reports a conflict the fabric left unresolved as MEDIATION_UNRESOLVED, and names the
  objective whose budget it spent.
- Evaluation's log keeps each counted event once over its span: the conformance faults by kind and the
  overruns for the summary, the unresolved submissions as verdicts, the objectives whose budget was spent; a
  record that is no event of the topic is refused with what it lacks ([FW] 9.5)."""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from typing import Any

import grpc
import grpc.aio
import pytest
import rfc8785
from google.protobuf import json_format
from hypothesis import given, settings
from hypothesis import strategies as st
from stream_standin import MemoryStreams
from test_copies import INSTANCE, realized, serve
from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g.de.runtime import DecisionEvent
from u6g.runtime.events import Origin, event_of_situation
from u6g.stream import EVENT_HEADERS, EVENT_SCHEMA, StreamRecord, event_record
from u6g_agenthost.eventstream import MemoryEventStream, StreamEvents, events_of
from u6g_agenthost.service import Events
from u6g_eval.events import EventLog, EventReader, EventRecordRefused, taken_of
from u6g_eval.summary import RuntimeFault, Verdict

Event = authority_pb2.RuntimeEvent
NOW = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)
TOPIC = events_of("tx-1")


def event(
    identity: str,
    kind: "authority_pb2.RuntimeEvent.Kind.ValueType" = Event.CONFORMANCE_FAULT,
    *,
    at: datetime = NOW,
    generation: int = 4,
    detail: dict[str, Any] | None = None,
) -> authority_pb2.RuntimeEvent:
    found = Event(
        instance=INSTANCE,
        generation=generation,
        capability="de",
        kind=kind,
        reason_code="POST-BOUNDS",
        id=identity,
    )
    found.at.FromDatetime(at)
    found.detail.update(detail if detail is not None else {"conformance": "suppressedIntent"})
    return found


def record_of(found: authority_pb2.RuntimeEvent) -> StreamRecord:
    document = json_format.MessageToDict(found)
    document["generation"] = int(found.generation)
    return event_record(document, NOW)


def test_the_authority_service_hands_each_event_it_records_once_to_the_stream() -> None:
    _, copies = realized()
    stream = MemoryEventStream()

    async def run() -> None:
        server, target = await serve(copies, Events(), stream=stream)
        try:
            async with grpc.aio.insecure_channel(target) as channel:
                stub = authority_pb2_grpc.AuthorityServiceStub(channel)
                for identity in ("evt-1", "evt-2", "evt-2", "evt-3"):
                    found = event(identity)
                    found.instance, found.capability = INSTANCE, "de"
                    await stub.ReportEvent(found)
        finally:
            await server.stop(None)

    asyncio.run(run())
    assert [e.id for e in stream.events] == ["evt-1", "evt-2", "evt-3"]


def test_the_publisher_sends_each_event_at_least_once_in_order_through_a_loss() -> None:
    streams = MemoryStreams()

    async def run() -> StreamEvents:
        publisher = StreamEvents(streams.producer("atLeastOnce"), TOPIC, retry=(0.01, 0.05), wall=lambda: NOW)
        task = asyncio.create_task(publisher.run())
        publisher.put(event("evt-1"))
        await until(lambda: publisher.published == 1)
        streams.down = True
        publisher.put(event("evt-2", Event.DEADLINE_OVERRUN, detail={}))
        publisher.put(event("evt-3"))
        await asyncio.sleep(0.1)
        assert publisher.published == 1 and publisher.waiting == 2
        streams.down = False
        await until(lambda: publisher.published == 3)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        return publisher

    publisher = asyncio.run(run())
    records = streams.topic(TOPIC).records()
    assert [r.header("u6g-message") for r in records] == ["evt-1", "evt-2", "evt-3"]
    for found in records:
        assert found.key == rfc8785.dumps(INSTANCE) and [n for n, _ in found.headers] == list(EVENT_HEADERS)
        assert found.header("u6g-schema") == EVENT_SCHEMA and found.header("u6g-generation") == "4"
        value = json.loads(found.value)
        assert value["instance"] == INSTANCE and value["generation"] == 4 and value["capability"] == "de"
    assert json.loads(records[1].value)["kind"] == "DEADLINE_OVERRUN" and publisher.dropped == 0
    assert TOPIC == "u6g.events.tx-1"


def test_the_publisher_drops_the_oldest_beyond_what_it_keeps() -> None:
    publisher = StreamEvents(MemoryStreams().producer("atLeastOnce"), TOPIC, keep=2)
    for identity in ("evt-1", "evt-2", "evt-3"):
        publisher.put(event(identity))
    assert publisher.dropped == 1 and publisher.waiting == 2
    assert [e.id for e in publisher.held()] == ["evt-2", "evt-3"], "the oldest dropped"
    with pytest.raises(ValueError, match="names its topic"):
        StreamEvents(MemoryStreams().producer("atLeastOnce"), "")


def test_the_decision_engine_reports_an_unresolved_conflict_and_the_objective_of_a_spent_budget() -> None:
    origin = Origin(INSTANCE, 4, "de")
    unresolved = event_of_situation(
        DecisionEvent("unresolvedConflict", "FAB-TIMEOUT", "defer", "no verdict", "int-1"), origin, 0.0
    )
    spent = event_of_situation(
        DecisionEvent(
            "budgetSpent", "PRE-BUDGET", "objectiveUnachievable", "spent", None, "link-availability"
        ),
        origin,
        0.0,
    )
    assert unresolved is not None and unresolved.kind == Event.MEDIATION_UNRESOLVED
    assert unresolved.reason_code == "FAB-TIMEOUT"
    assert spent is not None and spent.kind == Event.BUDGET_EXHAUSTED
    assert json_format.MessageToDict(spent.detail)["objective"] == "link-availability"


def test_evaluations_log_counts_the_faults_the_unresolved_submissions_and_the_spent_budgets() -> None:
    log = EventLog(86400, wall=lambda: NOW + timedelta(hours=1))
    reader = EventReader(_Records([]), log)
    sent = [
        event("evt-1", at=NOW),
        event("evt-1", at=NOW),
        event(
            "evt-2",
            Event.DEADLINE_OVERRUN,
            at=NOW + timedelta(minutes=1),
            detail={"fault": "deadlineOverrun"},
        ),
        event("evt-3", Event.MEDIATION_UNRESOLVED, at=NOW + timedelta(minutes=2), detail={"intent": "int-1"}),
        event(
            "evt-4",
            Event.BUDGET_EXHAUSTED,
            at=NOW + timedelta(minutes=3),
            detail={"objective": "link-availability"},
        ),
        event("evt-5", Event.READINESS_CHANGED, at=NOW, detail={"ready": "true"}),
        event("evt-6", at=NOW - timedelta(days=2)),
        event("evt-7", at=NOW + timedelta(minutes=4), generation=3),
        event(
            "evt-8",
            at=NOW + timedelta(minutes=5),
            generation=3,
            detail={"conformance": "suppressedIntent", "objective": "link-capacity-ratio"},
        ),
    ]
    for found in sent:
        reader.take(record_of(found))
    reader.take(StreamRecord(b"not json", b"{}", ()))
    assert (reader.counted.kept, reader.counted.repeats, reader.counted.uncounted) == (6, 1, 1)
    assert (reader.counted.past, reader.counted.refused, reader.counted.read) == (1, 1, 10)
    start, end = NOW, NOW + timedelta(hours=1)
    assert log.faults(INSTANCE, start, end, 4) == [
        RuntimeFault(NOW, "suppressedIntent"),
        RuntimeFault(NOW + timedelta(minutes=1), "deadlineOverrun"),
    ]
    assert log.unresolved(INSTANCE, start, end) == [Verdict(NOW + timedelta(minutes=2), "unresolved")]
    assert log.spent(INSTANCE, start, end) == {"link-availability"}, (
        "a fault naming an objective spends nothing"
    )
    assert [f.at for f in log.faults(INSTANCE, start, end)][-2] == NOW + timedelta(minutes=4), (
        "every generation"
    )
    assert log.faults(INSTANCE, start, NOW + timedelta(seconds=30)) == [RuntimeFault(NOW, "suppressedIntent")]


@pytest.mark.parametrize(
    ("change", "lacking"),
    [
        (lambda d, h: (dict(d, instance="tx-1/other/i-1"), h), "names no instance"),
        (lambda d, h: (dict(d, generation=3), h), "no generation, or two"),
        (lambda d, h: (dict(d, id="evt-other"), h), "no identity, or two"),
        (lambda d, h: ({k: v for k, v in d.items() if k != "kind"}, h), "names no kind"),
        (lambda d, h: (dict(d, at="noon"), h), "is no time"),
        (lambda d, h: (dict(d, at="2026-12-15T12:00:00"), h), "names no offset"),
    ],
)
def test_a_record_that_is_no_event_of_the_topic_is_refused_with_what_it_lacks(
    change: Any, lacking: str
) -> None:
    found = record_of(event("evt-1"))
    document, headers = change(json.loads(found.value), found.headers)
    with pytest.raises(EventRecordRefused, match=lacking):
        taken_of(StreamRecord(found.key, json.dumps(document).encode(), headers))


@pytest.mark.property
@settings(max_examples=150, deadline=None)
@given(
    sent=st.lists(
        st.tuples(
            st.integers(0, 9),
            st.sampled_from(
                ["CONFORMANCE_FAULT", "DEADLINE_OVERRUN", "MEDIATION_UNRESOLVED", "LOGIC_RESTARTED"]
            ),
            st.integers(-120, 120),
        ),
        max_size=30,
    ),
    order=st.randoms(use_true_random=False),
)
def test_fw_9_5_the_log_counts_each_event_of_its_window_once_however_often_and_in_whatever_order_it_comes(
    sent: list[tuple[int, str, int]], order: Any
) -> None:
    """[FW] 9.5: the faults, the overruns and the unresolved submissions a window counts are those of the
    distinct events within it, whatever repeats and order the stream delivers them in."""
    log = EventLog(3600, wall=lambda: NOW + timedelta(minutes=30))
    firsts: dict[int, tuple[str, int]] = {}
    for n, kind, minute in sent:
        firsts.setdefault(n, (kind, minute))
    delivered = [(n, *firsts[n]) for n, _, _ in sent] * 2
    order.shuffle(delivered)
    for n, kind, minute in delivered:
        found = event(f"evt-{n}", getattr(Event, kind), at=NOW + timedelta(minutes=minute))
        log.add(taken_of(record_of(found)))
    start, end = NOW - timedelta(minutes=30), NOW + timedelta(minutes=30)
    within = {n: v for n, v in firsts.items() if start <= NOW + timedelta(minutes=v[1]) < end}
    kinds = [k for k, _ in within.values()]
    assert len(log.faults(INSTANCE, start, end)) == kinds.count("CONFORMANCE_FAULT") + kinds.count(
        "DEADLINE_OVERRUN"
    )
    assert len(log.unresolved(INSTANCE, start, end)) == kinds.count("MEDIATION_UNRESOLVED")


class _Records:
    def __init__(self, records: list[StreamRecord]) -> None:
        self.found = records

    async def records(self) -> Any:
        for found in self.found:
            yield found


async def until(condition: Any, within: float = 5.0) -> None:
    for _ in range(int(within / 0.01)):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("the condition did not hold in time")
