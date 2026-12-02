"""The stream layer's records and the Monitoring System's publisher on the Data Continuum (u6g.stream).

- A record: key the managed object and the metric, value the message's JSON form, headers the binding, the
  message's identity, the generation, the schema and the egress time (the specification's Annex A).
- The records of one object and metric share their key, whatever the metric's version, so that they keep one
  partition and their order ([FW] 5.6: the domain's stream keyed by object and metric).
- The publisher carries the observations of the bindings it names; at most once, a record the stream layer
  does not take is dropped and counted; at least once, it raises."""

import asyncio
import json
from collections.abc import Coroutine, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import rfc8785
from hypothesis import given, settings
from hypothesis import strategies as st
from test_ms_runtime import OUT, T0, Rig
from u6g.stream import (
    HEADERS,
    ContinuumPublisher,
    Fanout,
    KafkaProducer,
    RecordError,
    StreamRecord,
    StreamUnavailable,
    observation_key,
    observation_record,
)

TOPIC = "u6g.transport.observations"
EGRESS = datetime(2026, 12, 2, 16, 55, 0, 123456, tzinfo=UTC)


def run(work: Coroutine[Any, Any, None]) -> None:
    asyncio.run(work)


def observation(
    managed: str = "link-0041", metric: str = "catalog://transport/metric/rsl@1.2.0"
) -> dict[str, Any]:
    return {
        "envelope": {
            "id": "obs-7f3c9a52",
            "producer": "tx-1/example.link-assurance/i-0042",
            "contract": "catalog://transport/contract/link-observation@2.1.0",
            "generation": 4,
            "times": {"event": "2026-11-21T10:15:20Z"},
        },
        "object": managed,
        "metric": metric,
        "kind": "gauge",
        "unit": "dBm",
        "aggregation": "mean",
        "value": -41.7,
    }


class Recorded:
    """A producer that holds what it was given, or fails, or answers late."""

    def __init__(self, *, fail: bool = False, delay: float = 0.0) -> None:
        self.sent: list[tuple[str, StreamRecord]] = []
        self.fail = fail
        self.delay = delay

    async def send(self, topic: str, record: StreamRecord) -> None:
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.fail:
            raise StreamUnavailable("KafkaConnectionError: the broker is away")
        self.sent.append((topic, record))


class Layer:
    def __init__(self, name: str, order: list[str]) -> None:
        self.name, self.order = name, order

    async def publish(self, binding: str, document: Mapping[str, Any]) -> None:
        self.order.append(f"{self.name}:{binding}")


# The records


def test_a_record_holds_the_key_the_value_and_the_headers() -> None:
    document = observation()
    record = observation_record(OUT, document, EGRESS)
    assert record.key == b'["link-0041","transport/metric/rsl"]'
    assert json.loads(record.value) == document and record.value == rfc8785.dumps(document)
    assert [name for name, _ in record.headers] == list(HEADERS)
    assert record.header("u6g-binding") == OUT and record.header("u6g-message") == "obs-7f3c9a52"
    assert record.header("u6g-generation") == "4"
    assert record.header("u6g-schema") == "catalog://transport/contract/link-observation@2.1.0"
    assert record.header("u6g-egress") == "2026-12-02T16:55:00.123Z" and record.header("absent") is None


@pytest.mark.parametrize(
    "change",
    [
        lambda d: d.pop("envelope"),
        lambda d: d["envelope"].pop("id"),
        lambda d: d["envelope"].pop("contract"),
        lambda d: d["envelope"].update(generation=None),
        lambda d: d.pop("object"),
        lambda d: d.update(metric=""),
    ],
    ids=["no envelope", "no id", "no contract", "no generation", "no object", "no metric"],
)
def test_a_message_without_what_its_record_needs_is_refused(change: Any) -> None:
    document = observation()
    change(document)
    with pytest.raises(RecordError):
        observation_record(OUT, document, EGRESS)


IDENTITIES = st.from_regex(r"[a-z0-9]+(?:[/-][a-z0-9]+){1,3}", fullmatch=True)
VERSIONS = st.tuples(st.integers(0, 20), st.integers(0, 20), st.integers(0, 20)).map(
    lambda v: f"{v[0]}.{v[1]}.{v[2]}"
)


@settings(max_examples=200)
@given(managed=st.text(min_size=1), identity=IDENTITIES, first=VERSIONS, second=VERSIONS)
def test_fw_5_6_the_records_of_one_object_and_metric_share_their_key(
    managed: str, identity: str, first: str, second: str
) -> None:
    """Whatever the object's identity holds and whatever the metric's version, the key reads back as the
    object and the metric's identity, the same for every record of the pair."""
    one = observation_key({"object": managed, "metric": f"catalog://{identity}@{first}"})
    other = observation_key({"object": managed, "metric": f"catalog://{identity}@{second}"})
    assert one == other and json.loads(one) == [managed, identity]
    assert observation_key({"object": managed + "x", "metric": f"catalog://{identity}@{first}"}) != one


# The publisher


def test_the_publisher_carries_the_observations_of_its_bindings() -> None:
    async def main() -> None:
        producer = Recorded()
        publisher = ContinuumPublisher(producer, TOPIC, [OUT], delivery="atMostOnce", wall=lambda: EGRESS)
        await publisher.publish(OUT, observation())
        await publisher.publish("b-0042-ae-de", observation())
        ((topic, record),) = producer.sent
        assert topic == TOPIC and record == observation_record(OUT, observation(), EGRESS)
        assert (publisher.counts.published, publisher.counts.dropped) == (1, 0)

    run(main())


@pytest.mark.parametrize("producer", [Recorded(fail=True), Recorded(delay=1.0)], ids=["refused", "late"])
def test_at_most_once_a_record_the_stream_layer_does_not_take_is_dropped_and_counted(
    producer: Recorded,
) -> None:
    async def main() -> None:
        publisher = ContinuumPublisher(producer, TOPIC, [OUT], delivery="atMostOnce", timeout_s=0.05)
        await publisher.publish(OUT, observation())
        assert (publisher.counts.published, publisher.counts.dropped) == (0, 1)
        assert publisher.counts.last_error.startswith(TOPIC)

    run(main())


def test_at_least_once_a_record_the_stream_layer_does_not_take_raises() -> None:
    async def main() -> None:
        for producer in (Recorded(fail=True), Recorded(delay=1.0)):
            publisher = ContinuumPublisher(producer, TOPIC, [OUT], delivery="atLeastOnce", timeout_s=0.05)
            with pytest.raises(StreamUnavailable):
                await publisher.publish(OUT, observation())
            assert publisher.counts.dropped == 0

    run(main())


def test_the_publisher_refuses_settings_it_cannot_keep() -> None:
    wrongs: list[dict[str, Any]] = [
        {"topic": ""},
        {"bindings": []},
        {"delivery": "exactlyOnce"},
        {"timeout_s": 0},
    ]
    for wrong in wrongs:
        arguments: dict[str, Any] = {"topic": TOPIC, "bindings": [OUT], "delivery": "atMostOnce"} | wrong
        topic, bindings = arguments.pop("topic"), arguments.pop("bindings")
        with pytest.raises(ValueError):
            ContinuumPublisher(Recorded(), topic, bindings, **arguments)


def test_fanout_publishes_on_every_layer_in_order() -> None:
    async def main() -> None:
        order: list[str] = []
        await Fanout(Layer("flows", order), Layer("continuum", order)).publish(OUT, observation())
        assert order == [f"flows:{OUT}", f"continuum:{OUT}"]

    run(main())


def test_the_monitoring_systems_observations_reach_the_continuum() -> None:
    """The Monitoring System's windows, published on its binding and on the Data Continuum alike."""

    async def main() -> None:
        rig = Rig()
        producer = Recorded()
        publisher = ContinuumPublisher(producer, TOPIC, [OUT], delivery="atMostOnce", wall=rig.clock)
        rig.runtime._bindings = Fanout(rig.bindings, publisher)
        for second in range(0, 10, 2):
            rig.record(
                "link-0041",
                "transport/metric/rsl@1.2.0",
                -40.0 - second,
                event=T0 + timedelta(seconds=second),
            )
        await rig.close(T0 + timedelta(seconds=10, milliseconds=1))
        observations = rig.observations()
        assert observations and len(producer.sent) == len(observations)
        for document, (topic, record) in zip(observations, producer.sent, strict=True):
            assert topic == TOPIC and json.loads(record.value) == document
            assert json.loads(record.key) == [
                document["object"],
                document["metric"].split("//")[1].split("@")[0],
            ]
            assert record.header("u6g-message") == document["envelope"]["id"]

    run(main())


def test_the_kafka_client_reports_a_broker_it_cannot_reach() -> None:
    async def main() -> None:
        producer = KafkaProducer(
            "127.0.0.1:9", client_id="u6g-test", delivery="atMostOnce", request_timeout_s=1
        )
        with pytest.raises(StreamUnavailable):
            await producer.start()
        await producer.stop()

    run(main())


# The lab check, against a stream layer in memory


class Message:
    def __init__(self, offset: int, record: StreamRecord) -> None:
        self.offset, self.key, self.value = offset, record.key, record.value
        self.headers = list(record.headers)


class Broker:
    """A topic of three partitions, each record placed by its key."""

    def __init__(self) -> None:
        self.partitions: dict[int, list[Message]] = {0: [], 1: [], 2: []}

    def append(self, record: StreamRecord) -> None:
        log = self.partitions[sum(record.key) % len(self.partitions)]
        log.append(Message(len(log), record))


def test_the_lab_check_of_the_continuum_passes_against_a_stream_layer_in_memory(
    capsys: pytest.CaptureFixture[str],
) -> None:
    import importlib.util
    from pathlib import Path

    from aiokafka import TopicPartition

    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location(
        "continuum_check", root / "deploy/lab/continuum/stream_check.py"
    )
    assert spec is not None and spec.loader is not None
    lab_check = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(lab_check)
    broker = Broker()
    for earlier in range(4):
        broker.append(observation_record(OUT, observation(f"link-{earlier}"), EGRESS))

    class Producer:
        def __init__(self, bootstrap: str, **options: Any) -> None:
            assert bootstrap == "stream:9092" and options["delivery"] == "atLeastOnce"

        async def start(self) -> None:
            return None

        async def stop(self) -> None:
            return None

        async def send(self, topic: str, record: StreamRecord) -> None:
            assert topic == TOPIC
            broker.append(record)

    class Consumer:
        def __init__(self, **options: Any) -> None:
            self.positions: dict[TopicPartition, int] = {}

        async def start(self) -> None:
            return None

        async def stop(self) -> None:
            return None

        def partitions_for_topic(self, topic: str) -> set[int]:
            return set(broker.partitions) if topic == TOPIC else set()

        def assign(self, partitions: list[TopicPartition]) -> None:
            self.positions = dict.fromkeys(partitions, 0)

        async def end_offsets(self, partitions: list[TopicPartition]) -> dict[TopicPartition, int]:
            return {p: len(broker.partitions[p.partition]) for p in partitions}

        def seek(self, partition: TopicPartition, offset: int) -> None:
            self.positions[partition] = offset

        async def getmany(self, timeout_ms: int) -> dict[TopicPartition, list[Message]]:
            found = {}
            for partition, position in self.positions.items():
                messages = broker.partitions[partition.partition][position:]
                if messages:
                    found[partition] = messages
                    self.positions[partition] = position + len(messages)
            return found

    lab_check.__dict__.update(KafkaProducer=Producer, AIOKafkaConsumer=Consumer)
    code = lab_check.main(["--bootstrap", "stream:9092", "--topic", TOPIC, "--wait", "2"])
    printed = capsys.readouterr().out.splitlines()
    assert code == 0, "\n".join(printed)
    assert json.loads(printed[-1]) == {"checks": 7, "failed": []}
