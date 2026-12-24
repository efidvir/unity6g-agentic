"""The service-based management bus as the adapters use it (u6g_adapters_idmo), in the structure of the IDMO's
reference implementation:

- The topics carry the reference implementation's names, and each agent's topic its resource name.
- A message is the reference implementation's base message, its record the compact JSON its producer writes,
  and its consumer reads what the adapters write; its dispatcher leaves the agent families' types aside.
- A message of the agent families carries the envelope of Annex A.3, which validates against its schema, and
  is refused with every problem found where its envelope or payload does not hold or it expired.
- The clients read each topic in a consumer group, from where the group was left or from the start asked,
  commit a record once its handler returned, read again a record whose handler failed, and hand a record
  whose handling a stop interrupted to the next client of the group; over Kafka (stand-ins of aiokafka's
  producer and consumer) and in the process."""

import asyncio
import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar

import aiokafka
import pytest
from aiokafka.errors import KafkaTimeoutError
from pydantic import BaseModel
from test_contracts import validator
from u6g.generated.bus.agent_feasibility_request_schema import AgentFeasibilityRequest
from u6g.generated.bus.agent_feasibility_response_schema import AgentFeasibilityResponse
from u6g.generated.bus.agent_instantiation_request_schema import AgentInstantiationRequest
from u6g.generated.bus.agent_instantiation_status_schema import AgentInstantiationStatus
from u6g.generated.bus.agent_termination_schema import AgentTermination
from u6g.generated.bus.message_schema import BusMessage
from u6g_adapters_idmo import topics
from u6g_adapters_idmo.bus import BusUnavailable
from u6g_adapters_idmo.kafka import KafkaBus
from u6g_adapters_idmo.memory import MemoryBroker, MemoryBus
from u6g_adapters_idmo.messages import (
    MessageRefused,
    agent_message,
    decode,
    domain_party,
    encode,
    message_id_of,
    read_agent,
    request_correlation,
    request_key,
    request_of_key,
)

DOMAIN = "tx_1-3f9a"
"""The identifier the IDMO assigned the domain at registration."""
NOW = datetime(2026, 12, 8, 14, 0, 0, 120000, tzinfo=UTC)
INSTANCE = "tx-1/example.link-assurance/0042-88e3ed9f"
JWS = "eyJhbGciOiJFZERTQSJ9.eyJzdWIiOiJ4In0.c2lnbmF0dXJl"
REQUEST = AgentInstantiationRequest.model_validate(
    {
        "descriptorRef": "oci://harbor.u6g.lab/example/link-assurance@sha256:" + "a" * 64,
        "grant": {"registry": "aiml-1", "ref": "grt-0042", "signature": JWS},
        "values": {"scope": {"objects": ["link-0041"]}},
        "endpoints": [],
    }
)
IDMO_TYPES = {
    "DomainRegistrationRequest",
    "DomainDeregistrationRequest",
    "DomainRegistrationResponse",
    "DomainHealthMessage",
    "DomainStatusMessage",
    "DomainServiceCreationRequest",
    "DomainServiceCreationResponse",
    "DomainFeasibilityCheckRequest",
    "DomainFeasibilityCheckResponse",
    "DomainServiceCommandRequest",
    "DomainServiceCommandResponse",
    "DomainServiceMetricsReport",
}
"""The message types of the reference implementation's domain service adapter."""


class ReferenceBase(BaseModel):
    """The fields of the reference implementation's base message, in its order, for the comparison of what
    pydantic writes of each."""

    message_type: str
    domain_id: str | None = None
    correlation_id: str | None = None
    payload: Any


def request_message(**changes: Any) -> BusMessage:
    arguments: dict[str, Any] = {
        "domain_id": DOMAIN,
        "sender": domain_party("aiml-1"),
        "recipient": domain_party(DOMAIN),
        "instance": INSTANCE,
        "generation": 4,
        "key": f"{INSTANCE}/4/{DOMAIN}/instantiate",
        "causation_id": None,
        "now": NOW,
    }
    return agent_message(REQUEST, **(arguments | changes))


def tampered(message: BusMessage, change: Callable[[dict[str, Any]], None]) -> BusMessage:
    found = json.loads(encode(message))
    change(found)
    decoded = decode(json.dumps(found).encode())
    assert decoded is not None
    return decoded


# Topics


def test_the_topics_carry_the_reference_implementations_names() -> None:
    assert topics.REGISTRATION_REQUEST == "unity6g.domain.registration.request"
    assert topics.REGISTRATION_RESPONSE == "unity6g.domain.registration.response"
    assert topics.domain_up(DOMAIN) == "unity6g.domain.up.tx_1-3f9a"
    assert topics.domain_down(DOMAIN) == "unity6g.domain.down.tx_1-3f9a"
    assert topics.service("svc-17") == "unity6g.service.svc-17"
    assert (
        topics.agent("tx-1-link-assurance-0042-88e3ed9f") == "unity6g.agent.tx-1-link-assurance-0042-88e3ed9f"
    )
    assert (
        topics.agent_resource("unity6g.agent.tx-1-link-assurance-0042-88e3ed9f")
        == "tx-1-link-assurance-0042-88e3ed9f"
    )
    assert topics.agent_resource("unity6g.domain.down.tx_1-3f9a") is None
    assert topics.agent_resource("unity6g.agent.") is None
    with pytest.raises(ValueError, match="non-empty"):
        topics.domain_down("")


# The base message


def test_a_record_is_the_compact_json_the_reference_implementations_producer_writes() -> None:
    message = BusMessage(
        message_type="DomainHealthMessage",
        domain_id=DOMAIN,
        correlation_id=None,
        payload={"status": True, "services": ["svc-17"], "note": "réseau"},
    )
    reference = ReferenceBase(
        message_type="DomainHealthMessage",
        domain_id=DOMAIN,
        payload={"status": True, "services": ["svc-17"], "note": "réseau"},
    )
    assert encode(message) == reference.model_dump_json().encode("utf-8")
    assert encode(message).startswith(b'{"message_type":"DomainHealthMessage","domain_id":"tx_1-3f9a",')
    assert decode(encode(message)) == message


def test_the_reference_implementations_messages_are_read_and_their_further_fields_left() -> None:
    written = b'{"message_type":"DomainServiceCommandRequest","domain_id":null,"correlation_id":"c-7",'
    written += b'"payload":{"service_id":"svc-17","command":{"kind":"start"}},"extra":1}'
    found = decode(written)
    assert found is not None
    assert (found.message_type, found.domain_id, found.correlation_id) == (
        "DomainServiceCommandRequest",
        None,
        "c-7",
    )
    assert found.payload == {"service_id": "svc-17", "command": {"kind": "start"}}


@pytest.mark.parametrize(
    "value",
    [
        None,
        b"\xff\xfe",
        b"not json",
        b"[1, 2]",
        b'{"domain_id": "x", "payload": {}}',
        b'{"message_type": ""}',
    ],
)
def test_a_record_that_holds_no_base_message_is_left(value: bytes | None) -> None:
    assert decode(value) is None


def test_the_reference_implementations_dispatcher_leaves_the_agent_families_aside() -> None:
    """Its consumer reads the record as json.loads, its dispatcher builds the type's class by the message_type
    it registered, and leaves every other type."""
    raw = json.loads(encode(request_message()).decode("utf-8"))
    assert isinstance(raw, dict) and dict(**raw) == raw
    assert raw["message_type"] == "AgentInstantiationRequest" and raw["message_type"] not in IDMO_TYPES
    assert list(raw) == ["message_type", "domain_id", "correlation_id", "payload"]


# The envelope


def test_a_message_of_the_agent_families_carries_the_envelope_of_annex_a3() -> None:
    message = request_message()
    errors = [
        e.message for e in validator("bus/message.schema.json").iter_errors(json.loads(encode(message)))
    ]
    assert errors == []
    envelope = message.payload
    assert envelope is not None
    errors = [e.message for e in validator("bus/envelope.schema.json").iter_errors(envelope)]
    errors += [
        e.message
        for e in validator("bus/agent-instantiation-request.schema.json").iter_errors(envelope["payload"])
    ]
    assert errors == []
    assert message.correlation_id == envelope["correlationId"] == f"{INSTANCE}/4"
    assert envelope["messageType"] == message.message_type == "AgentInstantiationRequest"
    assert (envelope["schemaSubject"], envelope["schemaVersion"]) == (
        "unity6g.bus.AgentInstantiationRequest",
        "1.0.0",
    )
    assert envelope["timestamp"] == "2026-12-08T14:00:00.120000Z"
    assert (
        "causationId" not in envelope and envelope["idempotencyKey"] == f"{INSTANCE}/4/{DOMAIN}/instantiate"
    )
    assert envelope["sender"] == {"kind": "domain", "id": "aiml-1"}
    read = read_agent(message, AgentInstantiationRequest, NOW)
    assert read.payload == REQUEST and read.domain_id == DOMAIN
    assert read.envelope.message_id == message_id_of(message)


def test_each_message_has_an_identity_of_its_own() -> None:
    assert message_id_of(request_message()) != message_id_of(request_message())


def test_a_type_outside_the_agent_families_is_not_written_as_one() -> None:
    with pytest.raises(ValueError, match="no message of the agent families"):
        agent_message(
            ReferenceBase(message_type="x", payload=None),
            domain_id=DOMAIN,
            sender=domain_party("aiml-1"),
            recipient=domain_party(DOMAIN),
            instance=INSTANCE,
            generation=4,
            key="k",
            causation_id=None,
            now=NOW,
        )


def test_a_message_whose_envelope_and_payload_do_not_hold_is_refused_with_every_problem() -> None:
    def change(found: dict[str, Any]) -> None:
        envelope = found["payload"]
        envelope["schemaSubject"] = "unity6g.bus.Other"
        envelope["schemaVersion"] = "2.0.0"
        envelope["correlationId"] = f"{INSTANCE}/5"
        del envelope["idempotencyKey"]
        envelope["ttl"] = "PT1S"
        envelope["payload"]["descriptorRef"] = "oci://harbor.u6g.lab/example/link-assurance:latest"
        del envelope["payload"]["values"]

    with pytest.raises(MessageRefused) as refused:
        read_agent(tampered(request_message(), change), AgentInstantiationRequest, NOW + timedelta(seconds=2))
    problems = refused.value.problems
    assert refused.value.envelope is not None
    assert any("correlationId" in p and "correlation_id" in p for p in problems)
    assert any("schema subject is unity6g.bus.Other" in p for p in problems)
    assert any("schema version 2.0.0" in p for p in problems)
    assert any(f"correlationId {INSTANCE}/5 is not {INSTANCE}/4" in p for p in problems)
    assert any("idempotencyKey" in p for p in problems)
    assert any("expired at 2026-12-08T14:00:01.120000Z" in p for p in problems)
    assert any(p.startswith("the payload: descriptorRef") for p in problems)
    assert any(p.startswith("the payload: values") for p in problems)


def test_a_message_whose_envelope_does_not_hold_is_refused_without_it() -> None:
    def change(found: dict[str, Any]) -> None:
        del found["payload"]["sender"]
        found["payload"]["unknown"] = 1

    with pytest.raises(MessageRefused) as refused:
        read_agent(tampered(request_message(), change), AgentInstantiationRequest, NOW)
    assert refused.value.envelope is None
    assert any(p.startswith("the envelope: sender") for p in refused.value.problems)
    assert any(p.startswith("the envelope: unknown") for p in refused.value.problems)


def feasibility_answer(instance: str | None, generation: int | None) -> BusMessage:
    return agent_message(
        AgentFeasibilityResponse.model_validate({"feasible": True, "diagnosis": []}),
        domain_id=DOMAIN,
        sender=domain_party(DOMAIN),
        recipient=domain_party("aiml-1"),
        instance=instance,
        generation=generation,
        key=request_key("aiml-1", "0042", DOMAIN),
        causation_id=None,
        now=NOW,
        correlation=request_correlation("aiml-1", "0042"),
    )


def test_fw_9_1_a_feasibility_exchange_is_correlated_by_its_request_and_its_answer_names_the_instance() -> (
    None
):
    """[FW] 9.1: the DMO assigns the instance, so the request names none and is correlated by its sender
    and request; the answer names the instance with its generation, both or neither."""
    asked = agent_message(
        AgentFeasibilityRequest.model_validate(
            {"request": "0042", "descriptorRef": REQUEST.descriptor_ref, "values": dict(REQUEST.values)}
        ),
        domain_id=DOMAIN,
        sender=domain_party("aiml-1"),
        recipient=domain_party(DOMAIN),
        instance=None,
        generation=None,
        key=request_key("aiml-1", "0042", DOMAIN),
        causation_id=None,
        now=NOW,
        correlation=request_correlation("aiml-1", "0042"),
    )
    found = read_agent(asked, AgentFeasibilityRequest, NOW)
    assert found.envelope.correlation_id == "aiml-1/0042" and found.envelope.agent_instance_id is None
    assert request_of_key(str(found.envelope.idempotency_key)) == ("aiml-1", "0042")
    assert request_of_key(f"{INSTANCE}/4/{DOMAIN}/feasibility") is None
    answered = read_agent(feasibility_answer(INSTANCE, 1), AgentFeasibilityResponse, NOW)
    assert (answered.envelope.agent_instance_id, answered.envelope.generation) == (INSTANCE, 1)
    assert (
        read_agent(feasibility_answer(None, None), AgentFeasibilityResponse, NOW).envelope.generation is None
    )

    def half(found: dict[str, Any]) -> None:
        del found["payload"]["generation"]

    with pytest.raises(MessageRefused) as refused:
        read_agent(tampered(feasibility_answer(INSTANCE, 1), half), AgentFeasibilityResponse, NOW)
    assert refused.value.problems == [
        "a feasibility answer names the instance it assigned with its generation"
    ]
    payload = AgentFeasibilityRequest.model_validate(
        {"request": "0042", "descriptorRef": REQUEST.descriptor_ref, "values": {}}
    )
    sender, recipient = domain_party("aiml-1"), domain_party(DOMAIN)
    with pytest.raises(ValueError, match="names its instance and generation as the exchange has them"):
        agent_message(
            payload,
            domain_id=DOMAIN,
            sender=sender,
            recipient=recipient,
            instance=INSTANCE,
            generation=1,
            key="k",
            causation_id=None,
            now=NOW,
            correlation="aiml-1/0042",
        )
    with pytest.raises(ValueError, match="is correlated by its request"):
        agent_message(
            payload,
            domain_id=DOMAIN,
            sender=sender,
            recipient=recipient,
            instance=None,
            generation=None,
            key="k",
            causation_id=None,
            now=NOW,
        )


def test_a_message_is_read_as_its_own_type() -> None:
    with pytest.raises(MessageRefused, match="read as a AgentTermination"):
        read_agent(request_message(), AgentTermination, NOW)


def test_a_status_validates_against_its_schema() -> None:
    status = AgentInstantiationStatus.model_validate({"state": "inProgress", "step": "topicOpened"})
    message = agent_message(
        status,
        domain_id=DOMAIN,
        sender=domain_party(DOMAIN),
        recipient=domain_party("aiml-1"),
        instance=INSTANCE,
        generation=4,
        key="k",
        causation_id="m-1",
        now=NOW,
    )
    envelope = message.payload
    assert envelope is not None and envelope["causationId"] == "m-1"
    schema = validator("bus/agent-instantiation-status.schema.json")
    assert [e.message for e in schema.iter_errors(envelope["payload"])] == []
    assert envelope["payload"] == {"state": "inProgress", "step": "topicOpened"}


# The clients in the process


async def until(test: Callable[[], bool], what: str, within: float = 5.0) -> None:
    for _ in range(int(within / 0.01)):
        if test():
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"{what} did not happen within {within:g} s")


def test_a_client_reads_from_the_start_asked_and_commits_each_record_handled() -> None:
    async def scenario() -> None:
        broker = MemoryBroker()
        read: list[tuple[str, str]] = []

        async def handler(topic: str, message: BusMessage) -> None:
            read.append((topic, message.message_type))

        writer = MemoryBus(broker, group="writer", handler=handler)
        await writer.publish("t.latest", BusMessage(message_type="Old", payload=None))
        await writer.publish("t.earliest", BusMessage(message_type="Old", payload=None))
        reader = MemoryBus(broker, group="reader", handler=handler)
        await reader.subscribe("t.latest", start="latest")
        await reader.subscribe("t.earliest", start="earliest")
        await reader.subscribe("t.earliest", start="earliest")
        await writer.publish("t.latest", BusMessage(message_type="New", payload=None))
        await until(lambda: len(read) == 2, "two records read")
        assert sorted(read) == [("t.earliest", "Old"), ("t.latest", "New")]
        assert broker.committed == {
            ("reader.t.latest", "t.latest"): 2,
            ("reader.t.earliest", "t.earliest"): 1,
        }
        await reader.stop()

    asyncio.run(scenario())


def test_a_record_whose_handler_fails_is_read_again() -> None:
    async def scenario() -> None:
        broker = MemoryBroker()
        tries: list[str] = []

        async def handler(topic: str, message: BusMessage) -> None:
            tries.append(message.message_type)
            if len(tries) < 3:
                raise RuntimeError("the cluster is unavailable")

        bus = MemoryBus(broker, group="g", handler=handler)
        await bus.subscribe("t", start="earliest")
        await bus.publish("t", BusMessage(message_type="Request", payload=None))
        await until(lambda: broker.committed[("g.t", "t")] == 1, "the record committed")
        assert tries == ["Request"] * 3
        await bus.stop()

    asyncio.run(scenario())


def test_a_record_whose_handling_a_stop_interrupted_is_read_by_the_next_client_of_the_group() -> None:
    async def scenario() -> None:
        broker = MemoryBroker()
        started, handled = asyncio.Event(), []

        async def stuck(topic: str, message: BusMessage) -> None:
            started.set()
            await asyncio.sleep(3600)

        async def handler(topic: str, message: BusMessage) -> None:
            handled.append(message.message_type)

        first = MemoryBus(broker, group="g", handler=stuck)
        await first.subscribe("t", start="latest")
        await first.publish("t", BusMessage(message_type="Request", payload=None))
        await asyncio.wait_for(started.wait(), 5)
        await first.stop()
        assert broker.committed[("g.t", "t")] == 0
        second = MemoryBus(broker, group="g", handler=handler)
        await second.subscribe("t", start="latest")
        await until(lambda: handled == ["Request"], "the record read again")
        other = MemoryBus(broker, group="h", handler=handler)
        await other.subscribe("t", start="latest")
        await asyncio.sleep(0.05)
        assert handled == ["Request"]
        await second.stop()
        await other.stop()

    asyncio.run(scenario())


def test_a_broker_that_is_unavailable_takes_no_record() -> None:
    async def scenario() -> None:
        broker = MemoryBroker()
        broker.unavailable = True

        async def handler(topic: str, message: BusMessage) -> None:
            return None

        with pytest.raises(BusUnavailable):
            await MemoryBus(broker, group="g", handler=handler).publish("t", request_message())
        assert broker.topics == {}

    asyncio.run(scenario())


# The client over Kafka


class Record:
    def __init__(self, topic: str, offset: int, value: bytes) -> None:
        self.topic, self.partition, self.offset, self.value = topic, 0, offset, value


class ProducerStandin:
    made: ClassVar[list["ProducerStandin"]] = []

    def __init__(self, **config: Any) -> None:
        self.config = config
        self.sent: list[tuple[str, dict[str, Any]]] = []
        ProducerStandin.made.append(self)

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def send_and_wait(self, topic: str, **record: Any) -> None:
        self.sent.append((topic, record))


class ConsumerStandin:
    """A consumer of one topic holding the records given, which hands them out in order from its position."""

    made: ClassVar[list["ConsumerStandin"]] = []
    records: ClassVar[list[bytes]] = []

    def __init__(self, topic: str, **config: Any) -> None:
        self.topic, self.config = topic, config
        self.position = 0
        self.commits: list[int] = []
        self.seeks: list[int] = []
        self.stopped = False
        ConsumerStandin.made.append(self)

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        self.stopped = True

    async def getone(self) -> Record:
        if self.position >= len(self.records):  # the topic holds no more: the consumer waits for its stop
            await asyncio.Event().wait()
        record = Record(self.topic, self.position, self.records[self.position])
        self.position += 1
        return record

    def seek(self, partition: Any, offset: int) -> None:
        self.seeks.append(offset)
        self.position = offset

    async def commit(self, offsets: dict[Any, int]) -> None:
        self.commits += list(offsets.values())


def test_the_client_over_kafka_writes_and_reads_as_the_reference_adapter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(aiokafka, "AIOKafkaProducer", ProducerStandin)
    monkeypatch.setattr(aiokafka, "AIOKafkaConsumer", ConsumerStandin)
    monkeypatch.setattr("u6g_adapters_idmo.kafka.PAUSE", 0.01)
    ProducerStandin.made, ConsumerStandin.made = [], []
    message = request_message()
    ConsumerStandin.records = [b"not json", encode(message), encode(message)]

    async def scenario() -> None:
        handled: list[str] = []

        async def handler(topic: str, found: BusMessage) -> None:
            handled.append(found.message_type)
            if len(handled) == 1:
                raise RuntimeError("the cluster is unavailable")

        bus = KafkaBus("kafka:9093", group="u6g-agenthost.tx_1-3f9a", client_id="agenthost", handler=handler)
        await bus.start()
        await bus.publish(topics.domain_up(DOMAIN), message)
        producer = ProducerStandin.made[0]
        assert producer.config["acks"] == "all" and producer.config["enable_idempotence"] is True
        assert producer.config["security_protocol"] == "PLAINTEXT"
        assert producer.sent == [(topics.domain_up(DOMAIN), {"value": encode(message)})]
        await bus.subscribe(topics.domain_down(DOMAIN), start="latest")
        await bus.subscribe(topics.domain_down(DOMAIN), start="latest")
        consumer = ConsumerStandin.made[0]
        assert len(ConsumerStandin.made) == 1
        assert consumer.config["group_id"] == "u6g-agenthost.tx_1-3f9a.unity6g.domain.down.tx_1-3f9a"
        assert (
            consumer.config["enable_auto_commit"] is False
            and consumer.config["auto_offset_reset"] == "latest"
        )
        await until(lambda: consumer.commits == [1, 2, 3], "three offsets committed")
        assert handled == ["AgentInstantiationRequest"] * 3 and consumer.seeks == [1]
        await bus.stop()
        assert consumer.stopped

    asyncio.run(scenario())


def test_the_client_over_kafka_reports_a_record_the_bus_did_not_take(monkeypatch: pytest.MonkeyPatch) -> None:
    class Refusing(ProducerStandin):
        async def send_and_wait(self, topic: str, **record: Any) -> None:
            raise KafkaTimeoutError()

    monkeypatch.setattr(aiokafka, "AIOKafkaProducer", Refusing)

    async def scenario() -> None:
        async def handler(topic: str, found: BusMessage) -> None:
            return None

        bus = KafkaBus("kafka:9093", group="g", client_id="c", handler=handler)
        with pytest.raises(BusUnavailable, match="KafkaTimeoutError"):
            await bus.publish("t", request_message())

    asyncio.run(scenario())


class ScanStandin:
    """A consumer outside any group over the topics given, each one partition of record values, read from its
    first record in batches of two; an empty batch where it is told to hold back."""

    made: ClassVar[list["ScanStandin"]] = []
    held: ClassVar[dict[str, list[bytes]]] = {}
    holding: ClassVar[bool] = False

    def __init__(self, *subscribed: str, **config: Any) -> None:
        self.config = config
        self.assigned: list[Any] = []
        self.positions: dict[Any, int] = {}
        self.metadata = False
        self.stopped = False
        ScanStandin.made.append(self)

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        self.stopped = True

    def partitions_for_topic(self, topic: str) -> set[int] | None:
        if not self.metadata:  # the consumer's first metadata knows no topic yet
            return None
        return {0} if topic in ScanStandin.held else None

    async def topics(self) -> set[str]:
        self.metadata = True
        return set(ScanStandin.held)

    def assign(self, partitions: list[Any]) -> None:
        self.assigned = list(partitions)

    async def seek_to_beginning(self, *partitions: Any) -> None:
        for partition in partitions:
            self.positions[partition] = 0

    async def end_offsets(self, partitions: list[Any]) -> dict[Any, int]:
        return {p: len(ScanStandin.held[p.topic]) for p in partitions}

    async def position(self, partition: Any) -> int:
        return self.positions[partition]

    async def getmany(self, partition: Any, timeout_ms: int) -> dict[Any, list[Record]]:
        if ScanStandin.holding:
            return {}
        start = self.positions[partition]
        values = ScanStandin.held[partition.topic][start : start + 2]
        self.positions[partition] = start + len(values)
        return {partition: [Record(partition.topic, start + i, v) for i, v in enumerate(values)]}


def test_the_client_over_kafka_reads_a_topic_to_its_end_apart_from_any_group(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(aiokafka, "AIOKafkaProducer", ProducerStandin)
    monkeypatch.setattr(aiokafka, "AIOKafkaConsumer", ScanStandin)
    message = request_message()
    ScanStandin.made, ScanStandin.holding = [], False
    ScanStandin.held = {"unity6g.agent.a": [encode(message), b"not json", encode(message)]}

    async def scenario() -> None:
        async def handler(topic: str, found: BusMessage) -> None:
            return None

        bus = KafkaBus("kafka:9093", group="u6g-registry.aiml-1", client_id="registry", handler=handler)
        found = await bus.records("unity6g.agent.a")
        assert [m.message_type for m in found] == ["AgentInstantiationRequest"] * 2
        scan = ScanStandin.made[0]
        assert scan.config["group_id"] is None and scan.config["enable_auto_commit"] is False
        assert scan.stopped and [p.topic for p in scan.assigned] == ["unity6g.agent.a"]
        assert await bus.records("unity6g.agent.none") == []
        ScanStandin.holding = True
        with pytest.raises(BusUnavailable, match="were not read"):
            await bus.records("unity6g.agent.a")
        assert all(s.stopped for s in ScanStandin.made)

    asyncio.run(scenario())
