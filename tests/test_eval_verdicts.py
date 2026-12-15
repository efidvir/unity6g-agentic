"""Item 1.13: the fabric's verdicts on the domain's stream layer, from the fabric endpoint to evaluation
(u6g_mediator.service, u6g.stream.QueuedPublisher, u6g_eval.verdicts; Section 16.4; decision log 2026-12-13).

- The fabric endpoint hands each verdict on a submission to the stream, a dry run's left out, naming the
  instance, the generation, the intent, the kind, the verdict's identity and reason code, its time and
  latency.
- The publisher sends each verdict at least once and in order through a loss of the stream layer, keyed by the
  instance with the verdict's identity, generation and schema in its headers; one that forms no record is
  dropped, counted and logged, and the rest go on.
- Evaluation's log keeps each verdict once over its span, of one generation or all, and with the unresolved
  submissions of the runtime events it gives the summary's rates; a record that is no verdict of the topic is
  refused with what it lacks ([FW] 9.5)."""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import rfc8785
from hypothesis import given, settings
from hypothesis import strategies as st
from stream_standin import MemoryStreams
from test_eval_events import until
from test_mediator import A, B, Clock, Context, de, intent, mediator, submission
from u6g.fabric.token import LocalSigner
from u6g.stream import EVENT_HEADERS, VERDICT_SCHEMA, QueuedPublisher, StreamRecord, verdict_record
from u6g_eval.summary import Verdict, summary_of
from u6g_eval.verdicts import VerdictLog, VerdictReader, VerdictRecordRefused, given_of
from u6g_mediator.service import FabricService, verdicts_of

NOW = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)
TOPIC = verdicts_of("tx-1")


class Kept:
    def __init__(self) -> None:
        self.verdicts: list[dict[str, Any]] = []

    def put(self, verdict: dict[str, Any]) -> None:
        self.verdicts.append(verdict)


def verdict(
    n: int, kind: str = "allow", *, instance: str = A, generation: int = 4, at: datetime = NOW
) -> dict[str, Any]:
    return {
        "instance": instance,
        "generation": generation,
        "intent": f"int-{n}",
        "kind": kind,
        "verdict": f"vrd-{n}",
        "reasonCode": "FAB-ALLOW" if kind == "allow" else "FAB-CONFLICT",
        "at": at.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "latency": 0.002,
    }


def test_the_fabric_endpoint_hands_each_verdict_on_a_submission_to_the_stream() -> None:
    kept = Kept()
    clock = Clock()
    service = FabricService(mediator(clock), LocalSigner.generate(), identify=lambda _: de(A), verdicts=kept)

    async def run() -> list[str]:
        given = []
        for doc, dry in ((intent(A), False), (intent(A), True), (intent(A, targets=("link-0042",)), False)):
            found = await service.Submit(submission(doc, dry_run=dry), Context(de(A)))  # type: ignore[arg-type]
            given.append(found.verdict_id)
        return given

    ids = asyncio.run(run())
    assert [v["verdict"] for v in kept.verdicts] == [ids[0], ids[2]], "a dry run's verdict is left out"
    first = kept.verdicts[0]
    assert (first["instance"], first["generation"], first["kind"]) == (A, 4, "allow")
    assert first["intent"].startswith("int-") and first["at"].endswith("Z") and first["latency"] >= 0
    assert verdict_record(first, NOW).header("u6g-message") == ids[0]


def test_the_publisher_sends_each_verdict_at_least_once_in_order_and_drops_one_that_forms_no_record() -> None:
    streams = MemoryStreams()

    async def run() -> QueuedPublisher[dict[str, Any]]:
        publisher: QueuedPublisher[dict[str, Any]] = QueuedPublisher(
            streams.producer("atLeastOnce"), TOPIC, verdict_record, retry=(0.01, 0.05), wall=lambda: NOW
        )
        task = asyncio.create_task(publisher.run())
        publisher.put(verdict(1))
        await until(lambda: publisher.published == 1)
        streams.down = True
        publisher.put(verdict(2, "defer"))
        publisher.put({**verdict(3), "kind": "maybe"})
        publisher.put(verdict(4, "deny", instance=B))
        await asyncio.sleep(0.1)
        streams.down = False
        await until(lambda: publisher.published == 3 and publisher.dropped == 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        return publisher

    asyncio.run(run())
    records = streams.topic(TOPIC).records()
    assert sorted(str(r.header("u6g-message")) for r in records) == ["vrd-1", "vrd-2", "vrd-4"]
    for found in records:
        value = json.loads(found.value)
        assert found.key == rfc8785.dumps(value["instance"]) and [n for n, _ in found.headers] == list(
            EVENT_HEADERS
        )
        assert found.header("u6g-schema") == VERDICT_SCHEMA and found.header("u6g-generation") == "4"
    assert TOPIC == "u6g.verdicts.tx-1"


def test_evaluations_log_keeps_each_verdict_once_and_gives_the_summarys_rates() -> None:
    log = VerdictLog(86400, wall=lambda: NOW + timedelta(hours=1))
    reader = VerdictReader(_Records(), log)
    for found in (
        verdict(1),
        verdict(1),
        verdict(2, "defer", at=NOW + timedelta(minutes=1)),
        verdict(3, "deny", at=NOW + timedelta(minutes=2), generation=3),
        verdict(4, at=NOW - timedelta(days=2)),
        verdict(5, "modify", instance=B, at=NOW + timedelta(minutes=3)),
    ):
        reader.take(verdict_record(found, NOW))
    reader.take(StreamRecord(b"[]", b"{}", ()))
    counted = reader.counted
    assert (counted.read, counted.kept, counted.repeats, counted.past, counted.refused) == (7, 4, 1, 1, 1)
    start, end = NOW, NOW + timedelta(hours=1)
    assert log.within(A, start, end, 4) == [
        Verdict(NOW, "allow"),
        Verdict(NOW + timedelta(minutes=1), "defer"),
    ]
    assert [v.kind for v in log.within(A, start, end)] == ["allow", "defer", "deny"]
    assert log.within(B, start, end) == [Verdict(NOW + timedelta(minutes=3), "modify")]
    unresolved = [Verdict(NOW + timedelta(minutes=4), "unresolved")]
    window = summary_of(start, end, [], [*log.within(A, start, end), *unresolved])
    assert (window.submissions, window.deferral_rate, window.unresolved_conflict_rate) == (4, 0.25, 0.25)


@pytest.mark.parametrize(
    ("change", "lacking"),
    [
        (lambda v: dict(v, instance=B), "names no instance"),
        (lambda v: dict(v, generation=3), "no generation, or two"),
        (lambda v: dict(v, verdict="vrd-other"), "no identity, or two"),
        (lambda v: dict(v, kind="unresolved"), "is none of allow, modify, defer, deny"),
        (lambda v: dict(v, at="noon"), "is no time"),
        (lambda v: dict(v, at="2026-12-15T12:00:00"), "names no offset"),
    ],
)
def test_a_record_that_is_no_verdict_of_the_topic_is_refused_with_what_it_lacks(
    change: Any, lacking: str
) -> None:
    found = verdict_record(verdict(1), NOW)
    changed = change(json.loads(found.value))
    with pytest.raises(VerdictRecordRefused, match=lacking):
        given_of(StreamRecord(found.key, json.dumps(changed).encode(), found.headers))


@pytest.mark.property
@settings(max_examples=150, deadline=None)
@given(
    sent=st.lists(
        st.tuples(
            st.integers(0, 9), st.sampled_from(["allow", "modify", "defer", "deny"]), st.integers(-90, 90)
        ),
        max_size=30,
    ),
    order=st.randoms(use_true_random=False),
)
def test_fw_9_5_the_verdicts_of_a_window_are_each_verdict_within_it_once_whatever_the_stream_delivers(
    sent: list[tuple[int, str, int]], order: Any
) -> None:
    """[FW] 9.5: the deferral and unresolved-conflict rates rest on each verdict within the window once,
    however often and in whatever order the stream delivers them."""
    log = VerdictLog(3600, wall=lambda: NOW + timedelta(minutes=30))
    firsts: dict[int, tuple[str, int]] = {}
    for n, kind, minute in sent:
        firsts.setdefault(n, (kind, minute))
    delivered = [(n, *firsts[n]) for n, _, _ in sent] * 2
    order.shuffle(delivered)
    for n, kind, minute in delivered:
        log.add(given_of(verdict_record(verdict(n, kind, at=NOW + timedelta(minutes=minute)), NOW)))
    start, end = NOW - timedelta(minutes=30), NOW + timedelta(minutes=30)
    expected = sorted(
        (NOW + timedelta(minutes=minute), kind)
        for kind, minute in firsts.values()
        if start <= NOW + timedelta(minutes=minute) < end
    )
    assert sorted((v.at, v.kind) for v in log.within(A, start, end)) == expected


class _Records:
    async def records(self) -> Any:
        found: tuple[StreamRecord, ...] = ()
        for each in found:
            yield each
