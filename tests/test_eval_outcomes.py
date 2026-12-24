"""Item 1.13, evaluation's reader of the outcome stream (u6g_eval.outcomes; specification Sections 14.4 and
16.4; [FW] 9.5).

- A record of the outcome stream read as its instance, generation and outcome, a provisional outcome and the
  gate's as counting for nothing; records that are no execution feedback of their key's instance and their
  header's generation refused with what they lack.
- The log: each transaction once, a repeat with another outcome or generation told apart as a conflict and the
  first kept; the span by the wall clock, an outcome past it left out and an instance with none forgotten; a
  window of one generation or of all, in the order of the outcomes' times.
- The reader: what it reads counted, on past a refused record; what an Actuator's outcome publisher puts on
  the stream taken as it is.
- The Kafka records: each partition from the first record of the span apart from any consumer group, one with
  no record as recent from its end; a topic the stream layer does not hold, a failure while reading and a
  broker out of reach reported as the stream layer unavailable.
- [FW] 9.5: over generated deliveries, each outcome delivered one or more times in any order, the log holds
  each outcome of its span once and none past it, and a window's summary counts each once (property test)."""

import asyncio
import copy
import json
import logging
import random
import ssl
from collections import Counter
from collections.abc import AsyncIterator, Iterable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, ClassVar

import aiokafka
import pytest
from aiokafka.errors import KafkaConnectionError
from aiokafka.structs import ConsumerRecord, OffsetAndTimestamp, TopicPartition
from hypothesis import given, settings
from hypothesis import strategies as st
from u6g.stream import OutcomePublisher, StreamRecord, StreamUnavailable, outcome_record
from u6g_eval.outcomes import (
    Counted,
    KafkaRecords,
    OutcomeLog,
    OutcomeReader,
    OutcomeRecordRefused,
    Received,
    received,
)
from u6g_eval.summary import OUTCOMES, Outcome, summary_of

ROOT = Path(__file__).resolve().parents[1]
EXECUTION: dict[str, Any] = json.loads(
    (ROOT / "examples" / "contracts" / "envelope" / "execution.json").read_text()
)
INSTANCE = "tx-1/example.link-assurance/0042-88e3ed9f"
OTHER = "tx-1/example.link-assurance/i-0043"
BINDING = "b-0042-88e3ed9f-act-de"
INTENTS_CONTRACT = "transport/contract/link-intent@1.1.0"
TOPIC = "u6g.outcomes.tx-1"
T0 = datetime(2026, 12, 11, 10, 0, tzinfo=UTC)


def iso(moment: datetime) -> str:
    return moment.isoformat().replace("+00:00", "Z")


def feedback(
    transaction: str = "txn-c41b7e05",
    *,
    outcome: str = "acknowledgedVerified",
    at: datetime = T0,
    instance: str = INSTANCE,
    generation: int = 4,
    final: bool | None = None,
    reason: str = "ACT-OK",
) -> dict[str, Any]:
    doc = copy.deepcopy(EXECUTION)
    doc["envelope"].update(id=transaction, producer=instance, generation=generation)
    doc["envelope"]["times"] = {"submitted": iso(at - timedelta(seconds=2)), "outcome": iso(at)}
    doc["outcome"], doc["reasonCode"] = outcome, reason
    if final is not None:
        doc["final"] = final
    return doc


def record(document: dict[str, Any]) -> StreamRecord:
    return outcome_record(BINDING, INTENTS_CONTRACT, document, T0)


def outcome(transaction: str, *, at: datetime = T0, kind: str = "acknowledgedVerified") -> Outcome:
    return Outcome(transaction, kind, "ACT-OK", at, at - timedelta(seconds=2))


def with_header(found: StreamRecord, name: str, value: bytes | None) -> StreamRecord:
    headers = tuple((k, v) for k, v in found.headers if k != name)
    return replace(found, headers=headers if value is None else (*headers, (name, value)))


class Listed:
    """Records of the outcome stream held in a list."""

    def __init__(self, held: Iterable[StreamRecord]) -> None:
        self.held = list(held)

    async def records(self) -> AsyncIterator[StreamRecord]:
        for found in self.held:
            yield found


class Recorded:
    """A producer of the stream layer that holds what it is sent."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, StreamRecord]] = []

    async def send(self, topic: str, found: StreamRecord) -> None:
        self.sent.append((topic, found))


# A record of the outcome stream


def test_a_record_of_the_outcome_stream_is_read_as_its_instance_generation_and_outcome() -> None:
    found = received(record(feedback("txn-0001", outcome="acknowledgedUnverified", reason="ACT-UNVERIFIED")))
    assert found == Received(
        INSTANCE,
        4,
        Outcome("txn-0001", "acknowledgedUnverified", "ACT-UNVERIFIED", T0, T0 - timedelta(seconds=2)),
    )
    assert received(record(feedback(final=True))).outcome is not None
    assert received(record(feedback(final=False))) == Received(INSTANCE, 4, None)
    assert received(record(feedback(outcome="rejected", reason="ACT-GATE"))) == Received(INSTANCE, 4, None)


GOOD = record(feedback())
REFUSED = [
    (replace(GOOD, key=b"tx-1/example.link-assurance/0042-88e3ed9f"), "the key is no JSON"),
    (replace(GOOD, key=b'"\xff"'), "the key is no JSON"),
    (replace(GOOD, key=b'["tx-1/example.link-assurance/0042-88e3ed9f"]'), "names no instance"),
    (replace(GOOD, key=b'""'), "names no instance"),
    (with_header(GOOD, "u6g-generation", None), "None is no generation"),
    (with_header(GOOD, "u6g-generation", b"4a"), "'4a' is no generation"),
    (with_header(GOOD, "u6g-generation", "\uff14".encode()), "is no generation"),
    (with_header(GOOD, "u6g-generation", b"\xff"), "u6g-generation is no text"),
    (replace(GOOD, value=b"{"), "the value is no execution feedback: Expecting"),
    (replace(GOOD, value=b'{"envelope": {}}'), "the value is no execution feedback: .* validation error"),
    (
        replace(GOOD, value=json.dumps(feedback(outcome="acknowledgedPartly")).encode()),
        "the value is no execution feedback: the outcome acknowledgedPartly is none of",
    ),
    (
        replace(GOOD, value=json.dumps(feedback(instance=OTHER)).encode()),
        f"the feedback's producer {OTHER} is not the key's {INSTANCE}",
    ),
    (with_header(GOOD, "u6g-generation", b"5"), "the feedback's generation 4 is not the header's 5"),
]


@pytest.mark.parametrize(("found", "problem"), REFUSED)
def test_a_record_that_is_no_feedback_of_its_key_and_generation_is_refused_with_what_it_lacks(
    found: StreamRecord, problem: str
) -> None:
    with pytest.raises(OutcomeRecordRefused, match=problem):
        received(found)


# The log


def test_the_log_keeps_each_transaction_once_and_tells_a_conflicting_repeat_apart() -> None:
    log = OutcomeLog(3600, wall=lambda: T0)
    first = outcome("txn-0001", at=T0 - timedelta(seconds=10))
    assert log.add(INSTANCE, 4, first) == "kept"
    assert log.add(INSTANCE, 4, first) == "repeat"
    assert log.add(INSTANCE, 4, replace(first, kind="rejected")) == "conflict"
    assert log.add(INSTANCE, 5, first) == "conflict"
    assert log.add(OTHER, 4, first) == "kept"
    assert log.within(INSTANCE, T0 - timedelta(hours=1), T0) == [first]
    assert log.within(OTHER, T0 - timedelta(hours=1), T0) == [first]


def test_the_log_keeps_its_span_by_the_wall_clock_and_forgets_what_lies_further_back() -> None:
    now = [T0]
    log = OutcomeLog(600, wall=lambda: now[0])
    old, edge, recent = (
        outcome("txn-0001", at=T0 - timedelta(seconds=601)),
        outcome("txn-0002", at=T0 - timedelta(seconds=600)),
        outcome("txn-0003", at=T0 - timedelta(seconds=1)),
    )
    assert log.add(INSTANCE, 4, old) == "past"
    assert [log.add(INSTANCE, 4, o) for o in (edge, recent)] == ["kept", "kept"]
    assert log.add(OTHER, 4, outcome("txn-0004", at=T0 - timedelta(seconds=300))) == "kept"
    everything = (T0 - timedelta(days=1), T0 + timedelta(days=1))
    assert log.within(INSTANCE, *everything) == [edge, recent]
    assert log.held() == 3
    now[0] = T0 + timedelta(seconds=1)
    newest = outcome("txn-0005", at=now[0])
    assert log.add(INSTANCE, 4, newest) == "kept"  # the edge leaves the span as the next outcome comes
    assert log.held() == 3
    assert log.add(INSTANCE, 4, edge) == "past"  # forgotten, and delivered again: it stays forgotten
    assert log.within(INSTANCE, *everything) == [recent, newest]
    assert log.instances() == [INSTANCE, OTHER]
    now[0] = T0 + timedelta(seconds=301)
    assert log.within(OTHER, *everything) == []
    assert log.instances() == [INSTANCE]
    assert log.held() == 2
    now[0] = T0 + timedelta(seconds=602)
    assert log.instances() == []
    assert (log.held(), log.within(INSTANCE, *everything)) == (0, [])
    for span in (0, -1):
        with pytest.raises(ValueError, match="above 0 s"):
            OutcomeLog(span)


def test_a_window_of_the_log_is_of_one_generation_or_of_all_in_the_order_of_the_outcomes_times() -> None:
    log = OutcomeLog(3600, wall=lambda: T0)
    made = [(4, "txn-0001", -50), (5, "txn-0002", -10), (4, "txn-0003", -30), (5, "txn-0004", -40)]
    made.append((5, "txn-0005", -20))
    for generation, transaction, seconds in made:
        at = T0 + timedelta(seconds=seconds)
        assert log.add(INSTANCE, generation, outcome(transaction, at=at)) == "kept"

    def named(found: list[Outcome]) -> list[str]:
        return [o.transaction for o in found]

    hour = T0 - timedelta(hours=1)
    in_time = ["txn-0001", "txn-0004", "txn-0003", "txn-0005", "txn-0002"]
    assert named(log.within(INSTANCE, hour, T0)) == in_time
    assert named(log.within(INSTANCE, hour, T0, generation=5)) == ["txn-0004", "txn-0005", "txn-0002"]
    assert named(log.within(INSTANCE, hour, T0, generation=4)) == ["txn-0001", "txn-0003"]
    assert named(log.within(INSTANCE, hour, T0, generation=6)) == []
    window = (T0 - timedelta(seconds=40), T0 - timedelta(seconds=20))
    assert named(log.within(INSTANCE, *window)) == ["txn-0004", "txn-0003"]  # [start, end)
    assert log.within(OTHER, hour, T0) == []


# The reader


def test_the_reader_counts_what_it_reads_and_goes_on_past_a_refused_record(
    caplog: pytest.LogCaptureFixture,
) -> None:
    deliveries = [
        record(feedback("txn-0001")),
        record(feedback("txn-0001")),
        record(feedback("txn-0002", final=False)),
        replace(record(feedback("txn-0003")), key=b"tx-1/example.link-assurance/0042-88e3ed9f"),
        record(feedback("txn-0004", instance=OTHER)),
        record(feedback("txn-0001", outcome="rejected")),
        record(feedback("txn-0005", at=T0 - timedelta(hours=2))),
        record(feedback("txn-0006")),
    ]
    reader = OutcomeReader(Listed(deliveries), OutcomeLog(3600, wall=lambda: T0))
    with caplog.at_level(logging.WARNING, logger="u6g_eval.outcomes"):
        asyncio.run(reader.run())
    assert reader.counted == Counted(read=8, kept=3, repeats=1, conflicts=1, past=1, uncounted=1, refused=1)
    hour = (T0 - timedelta(hours=1), T0 + timedelta(seconds=1))
    assert [(o.transaction, o.kind) for o in reader.log.within(INSTANCE, *hour)] == [
        ("txn-0001", "acknowledgedVerified"),
        ("txn-0006", "acknowledgedVerified"),
    ]
    assert [o.transaction for o in reader.log.within(OTHER, *hour)] == ["txn-0004"]
    warned = [r.getMessage() for r in caplog.records]
    assert any("is refused: the key is no JSON" in m for m in warned)
    assert any("txn-0001" in m and "closed again with another outcome, rejected" in m for m in warned)


def test_the_reader_takes_what_an_actuators_outcome_publisher_puts_on_the_stream() -> None:
    async def main() -> None:
        producer = Recorded()
        publisher = OutcomePublisher(producer, TOPIC, binding=BINDING, schema=INTENTS_CONTRACT)
        for document in (feedback("txn-0001"), feedback("txn-0002", final=False), feedback("txn-0001")):
            await publisher.publish(document)
        reader = OutcomeReader(Listed(r for _, r in producer.sent), OutcomeLog(3600, wall=lambda: T0))
        await reader.run()
        assert reader.counted == Counted(read=3, kept=1, repeats=1, uncounted=1)
        assert reader.log.within(INSTANCE, T0, T0 + timedelta(seconds=1)) == [outcome("txn-0001")]

    asyncio.run(main())


# The Kafka records


class ConsumerStandin:
    """A Kafka consumer over records held by partition, each with its time in ms."""

    made: ClassVar[list["ConsumerStandin"]] = []
    held: ClassVar[dict[int, list[tuple[int, StreamRecord]]]] = {}
    topic: ClassVar[str] = TOPIC
    failing: ClassVar[bool] = False

    def __init__(self, *subscribed: str, **config: Any) -> None:
        assert not subscribed
        self.config = config
        self.metadata = False
        self.assigned: list[TopicPartition] = []
        self.positions: dict[TopicPartition, int] = {}
        self.asked: dict[TopicPartition, int] = {}
        self.stopped = False
        ConsumerStandin.made.append(self)

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        self.stopped = True

    def partitions_for_topic(self, topic: str) -> set[int] | None:
        if not self.metadata:  # the consumer's first metadata knows no topic yet
            return None
        return set(ConsumerStandin.held) if topic == ConsumerStandin.topic else None

    async def topics(self) -> set[str]:
        self.metadata = True
        return {ConsumerStandin.topic}

    def assign(self, partitions: list[TopicPartition]) -> None:
        self.assigned = list(partitions)

    async def offsets_for_times(
        self, times: dict[TopicPartition, int]
    ) -> dict[TopicPartition, OffsetAndTimestamp | None]:
        self.asked = dict(times)
        found: dict[TopicPartition, OffsetAndTimestamp | None] = {}
        for partition, ms in times.items():
            held = ConsumerStandin.held[partition.partition]
            first = next((i for i, (at, _) in enumerate(held) if at >= ms), None)
            found[partition] = None if first is None else OffsetAndTimestamp(first, held[first][0])
        return found

    def seek(self, partition: TopicPartition, offset: int) -> None:
        self.positions[partition] = offset

    async def seek_to_end(self, *partitions: TopicPartition) -> None:
        for partition in partitions:
            self.positions[partition] = len(ConsumerStandin.held[partition.partition])

    def __aiter__(self) -> "ConsumerStandin":
        return self

    async def __anext__(self) -> ConsumerRecord[bytes, bytes]:
        if ConsumerStandin.failing:
            raise KafkaConnectionError("the broker went away")
        for partition in self.assigned:
            offset = self.positions[partition]
            held = ConsumerStandin.held[partition.partition]
            if offset < len(held):
                self.positions[partition] = offset + 1
                at, found = held[offset]
                return ConsumerRecord(
                    partition.topic,
                    partition.partition,
                    offset,
                    at,
                    0,
                    found.key,
                    found.value,
                    None,
                    len(found.key),
                    len(found.value),
                    list(found.headers),
                )
        raise StopAsyncIteration


def ms(moment: datetime) -> int:
    return int(moment.timestamp() * 1000)


async def read(records: KafkaRecords) -> list[StreamRecord]:
    return [found async for found in records.records()]


@pytest.fixture
def standin(monkeypatch: pytest.MonkeyPatch) -> type[ConsumerStandin]:
    monkeypatch.setattr(aiokafka, "AIOKafkaConsumer", ConsumerStandin)
    ConsumerStandin.made, ConsumerStandin.topic, ConsumerStandin.failing = [], TOPIC, False
    ConsumerStandin.held = {
        1: [(ms(T0 - timedelta(hours=3)), record(feedback("txn-0010")))],
        0: [
            (ms(T0 - timedelta(hours=2)), record(feedback("txn-0001"))),
            (ms(T0 - timedelta(minutes=30)), record(feedback("txn-0002"))),
            (ms(T0 - timedelta(minutes=10)), record(feedback("txn-0003"))),
        ],
    }
    return ConsumerStandin


def test_the_kafka_records_read_each_partition_from_the_first_record_of_the_span_apart_from_any_group(
    standin: type[ConsumerStandin],
) -> None:
    records = KafkaRecords("kafka:9093", TOPIC, since_s=3600, client_id="u6g-eval", wall=lambda: T0)
    found = asyncio.run(read(records))
    assert found == [standin.held[0][1][1], standin.held[0][2][1]]
    consumer = standin.made[0]
    assert consumer.config["group_id"] is None and consumer.config["enable_auto_commit"] is False
    assert consumer.config["auto_offset_reset"] == "earliest"
    assert (consumer.config["security_protocol"], consumer.config["ssl_context"]) == ("PLAINTEXT", None)
    assert consumer.assigned == [TopicPartition(TOPIC, 0), TopicPartition(TOPIC, 1)]
    assert consumer.asked == dict.fromkeys(consumer.assigned, ms(T0 - timedelta(hours=1)))
    assert consumer.positions == {TopicPartition(TOPIC, 0): 3, TopicPartition(TOPIC, 1): 1}
    assert consumer.stopped
    context = ssl.create_default_context()
    secured = KafkaRecords("kafka:9093", TOPIC, since_s=3600, client_id="u6g-eval", ssl_context=context)
    asyncio.run(read(secured))
    assert (standin.made[1].config["security_protocol"], standin.made[1].config["ssl_context"]) == (
        "SSL",
        context,
    )
    with pytest.raises(ValueError, match="names its topic"):
        KafkaRecords("kafka:9093", "", since_s=3600, client_id="u6g-eval")
    with pytest.raises(ValueError, match="above 0 s back"):
        KafkaRecords("kafka:9093", TOPIC, since_s=0, client_id="u6g-eval")


def test_the_kafka_records_report_a_topic_the_stream_layer_does_not_hold_and_a_failure_while_reading(
    standin: type[ConsumerStandin],
) -> None:
    standin.topic = "u6g.outcomes.tx-2"
    with pytest.raises(StreamUnavailable, match=r"u6g\.outcomes\.tx-1: the stream layer holds no such topic"):
        asyncio.run(read(KafkaRecords("kafka:9093", TOPIC, since_s=3600, client_id="u6g-eval")))
    standin.topic, standin.failing = TOPIC, True
    with pytest.raises(StreamUnavailable, match=r"KafkaConnectionError: .*the broker went away"):
        asyncio.run(read(KafkaRecords("kafka:9093", TOPIC, since_s=3600, client_id="u6g-eval")))
    assert len(standin.made) == 2 and all(c.stopped for c in standin.made)


def test_the_kafka_records_report_a_broker_they_cannot_reach() -> None:
    records = KafkaRecords("127.0.0.1:9", TOPIC, since_s=3600, client_id="u6g-test", request_timeout_s=1)
    with pytest.raises(StreamUnavailable, match=r"u6g\.outcomes\.tx-1: KafkaConnectionError"):
        asyncio.run(read(records))


# [FW] 9.5


@settings(max_examples=150, deadline=None)
@given(
    st.lists(
        st.tuples(
            st.sampled_from([INSTANCE, OTHER]),
            st.integers(0, 7200),
            st.sampled_from(OUTCOMES),
            st.integers(1, 3),
        ),
        max_size=20,
    ),
    st.integers(60, 7200),
    st.randoms(use_true_random=False),
)
def test_fw_9_5_the_log_holds_each_outcome_of_its_span_once_however_often_and_in_whatever_order_it_comes(
    made: list[tuple[str, int, str, int]], keep_s: int, shuffled: random.Random
) -> None:
    now = T0 + timedelta(hours=2)
    sent = [
        (instance, feedback(f"txn-{i:04x}", outcome=kind, at=T0 + timedelta(seconds=s), instance=instance), n)
        for i, (instance, s, kind, n) in enumerate(made)
    ]
    deliveries = [record(document) for _, document, n in sent for _ in range(n)]
    shuffled.shuffle(deliveries)
    reader = OutcomeReader(Listed(deliveries), OutcomeLog(keep_s, wall=lambda: now))
    asyncio.run(reader.run())
    horizon = now - timedelta(seconds=keep_s)
    outcomes = [(instance, Outcome.of(document), n) for instance, document, n in sent]
    recent = [(instance, o, n) for instance, o, n in outcomes if o is not None and o.at >= horizon]
    past = [n for _, o, n in outcomes if o is not None and o.at < horizon]
    assert reader.counted == Counted(
        read=len(deliveries),
        kept=len(recent),
        repeats=sum(n - 1 for _, _, n in recent),
        past=sum(past),
    )
    assert reader.log.instances() == sorted({instance for instance, _, _ in recent})
    end = now + timedelta(seconds=1)
    for instance in (INSTANCE, OTHER):
        found = reader.log.within(instance, horizon, end)
        expected = [o for i, o, _ in recent if i == instance]
        assert sorted(found, key=lambda o: (o.at, o.transaction)) == sorted(
            expected, key=lambda o: (o.at, o.transaction)
        )
        assert [o.at for o in found] == sorted(o.at for o in found)
        summary = summary_of(horizon, end, found)
        assert summary.outcomes == {kind: Counter(o.kind for o in expected)[kind] for kind in OUTCOMES}
