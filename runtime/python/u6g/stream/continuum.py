"""The publisher of a Monitoring System on the Data Continuum: each observation it publishes also goes, as a
record of the stream layer (records.py), on the domain's topic of observations (Section 9.5; decision of
2026-11-26: the Monitoring System is the only publisher of transport observations on the Data Continuum).

The publisher is a binding of the capability pipeline, publish(binding, document), beside the bindings of the
agent's own flows (Fanout publishes on each). The topic, the bindings it carries and the delivery are the
binding manager's to give ([FW] 8.1.2); until the agent host's binding manager does, the runner names them.

Delivery follows the binding's: atMostOnce sends once and, where the stream layer does not take the record
within the timeout, drops it and counts it; atLeastOnce raises StreamUnavailable, for the runtime's failure
policy. The producer behind it is the stream layer's client: Kafka (KafkaProducer), or any object with its
send.

The binding layer's clients of a binding over the Data Continuum (u6g.binding.flows) come from a StreamLayer:
a producer of the binding's delivery, and a consumer of the binding's stream in the consuming capability's
group, which reads the records in each partition's order and commits the group's position past each one
(KafkaStreams on Kafka)."""

import asyncio
import contextlib
import logging
import ssl
from collections import deque
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal, Protocol

from u6g.stream.records import StreamRecord, observation_record, outcome_record

Delivery = Literal["atMostOnce", "atLeastOnce"]
LOG = logging.getLogger("u6g.stream")


class StreamUnavailable(RuntimeError):
    """The stream layer did not take a record."""


class Producer(Protocol):
    async def send(self, topic: str, record: StreamRecord) -> None:
        """Returns once the stream layer holds the record; raises StreamUnavailable otherwise."""
        ...


class Bindings(Protocol):
    async def publish(self, binding: str, document: Mapping[str, Any]) -> None: ...


class StreamProducer(Producer, Protocol):
    """A producer the binding layer starts and stops."""

    async def start(self) -> None: ...

    async def stop(self) -> None: ...


@dataclass(frozen=True)
class Received:
    """A record read from a stream: its partition and offset, the record, and when it arrived."""

    partition: int
    offset: int
    record: StreamRecord
    arrived: datetime


class StreamConsumer(Protocol):
    """The reader of one stream in one group."""

    async def start(self) -> None:
        """Returns once the consumer joined its group; raises StreamUnavailable otherwise."""
        ...

    async def stop(self) -> None: ...

    async def read(self, within_s: float) -> list[Received]:
        """The records that came within the time, in each partition's order; raises StreamUnavailable."""
        ...

    async def commit(self, received: Received) -> None:
        """Moves the group's position past the record; raises StreamUnavailable."""
        ...


class StreamLayer(Protocol):
    """The stream layer's clients of one runtime."""

    def producer(self, delivery: Delivery) -> StreamProducer: ...

    def consumer(self, topic: str, group: str) -> StreamConsumer: ...


@dataclass
class Counts:
    published: int = 0
    dropped: int = 0
    last_error: str = ""


class ContinuumPublisher:
    """The records of the observations published on the named bindings, on one topic of the stream layer."""

    def __init__(
        self,
        producer: Producer,
        topic: str,
        bindings: Collection[str],
        *,
        delivery: Delivery,
        timeout_s: float = 5.0,
        wall: Callable[[], datetime] | None = None,
    ) -> None:
        if not topic:
            raise ValueError("the publisher names its topic")
        if not bindings:
            raise ValueError("the publisher names the bindings of the observations it carries")
        if delivery not in ("atMostOnce", "atLeastOnce"):
            raise ValueError(f"delivery is atMostOnce or atLeastOnce, found {delivery!r}")
        if not timeout_s > 0:
            raise ValueError("the timeout is a positive number of seconds")
        self.producer = producer
        self.topic = topic
        self.bindings = frozenset(bindings)
        self.delivery = delivery
        self.timeout_s = timeout_s
        self.counts = Counts()
        self._wall = wall or (lambda: datetime.now(UTC))

    async def publish(self, binding: str, document: Mapping[str, Any]) -> None:
        if binding not in self.bindings:
            return
        record = observation_record(binding, document, self._wall())
        try:
            async with asyncio.timeout(self.timeout_s):
                await self.producer.send(self.topic, record)
        except (TimeoutError, StreamUnavailable) as err:
            detail = f"{self.topic}: {str(err) or f'no answer within {self.timeout_s} s'}"
            self.counts.last_error = detail
            if self.delivery == "atLeastOnce":
                raise StreamUnavailable(detail) from err
            self.counts.dropped += 1
            LOG.warning("observation %s dropped: %s", record.header("u6g-message"), detail)
            return
        self.counts.published += 1


class OutcomeSink(Protocol):
    """Where an Actuator's feedback goes beside its outcome bindings: its domain's outcome stream."""

    topic: str

    async def publish(self, document: Mapping[str, Any]) -> None:
        """Returns once the stream holds the feedback; raises StreamUnavailable otherwise."""
        ...


class OutcomePublisher:
    """The execution feedback of an Actuator on its domain's outcome stream, at least once: a record the
    stream layer does not take within the timeout raises StreamUnavailable (Section 14.4)."""

    def __init__(
        self,
        producer: Producer,
        topic: str,
        *,
        binding: str,
        schema: str,
        timeout_s: float = 5.0,
        wall: Callable[[], datetime] | None = None,
    ) -> None:
        if not topic or not binding or not schema:
            raise ValueError("the publisher names its topic, its binding and the intents' contract")
        if not timeout_s > 0:
            raise ValueError("the timeout is a positive number of seconds")
        self.producer = producer
        self.topic = topic
        self.binding = binding
        self.schema = schema
        self.timeout_s = timeout_s
        self.counts = Counts()
        self._wall = wall or (lambda: datetime.now(UTC))

    async def publish(self, document: Mapping[str, Any]) -> None:
        record = outcome_record(self.binding, self.schema, document, self._wall())
        try:
            async with asyncio.timeout(self.timeout_s):
                await self.producer.send(self.topic, record)
        except (TimeoutError, StreamUnavailable) as err:
            detail = f"{self.topic}: {str(err) or f'no answer within {self.timeout_s} s'}"
            self.counts.last_error = detail
            raise StreamUnavailable(detail) from err
        self.counts.published += 1


class QueuedPublisher[T]:
    """The publisher of a platform's own records on one topic, at least once and in order, for a sender that
    waits for nothing: each item put is kept, KEEP at most, the oldest dropped, counted and logged beyond
    them, and sent as its record, formed as it leaves (record_of), until the stream layer takes it, the stream
    layer reached again after a delay that doubles up to the ceiling. The agent host's runtime events and the
    fabric endpoint's verdicts go so (Section 16.4)."""

    KEEP = 10_000

    def __init__(
        self,
        producer: "StreamProducer",
        topic: str,
        record_of: Callable[[T, datetime], StreamRecord],
        *,
        keep: int = KEEP,
        timeout_s: float = 5.0,
        retry: tuple[float, float] = (0.05, 2.0),
        wall: Callable[[], datetime] | None = None,
        name: Callable[[T], str] = str,
    ) -> None:
        if not topic:
            raise ValueError("the publisher names its topic")
        if keep < 1:
            raise ValueError(f"the publisher keeps at least one item, found {keep}")
        self.producer = producer
        self.topic = topic
        self.record_of = record_of
        self.keep = keep
        self.timeout_s = timeout_s
        self.retry = retry
        self.published = 0
        self.dropped = 0
        self._name = name
        self._queue: deque[T] = deque()
        self._wake = asyncio.Event()
        self._wall = wall or (lambda: datetime.now(UTC))
        self._started = False
        self._lost = False

    def put(self, item: T) -> None:
        """Takes an item to publish, without waiting."""
        if len(self._queue) >= self.keep:
            dropped = self._queue.popleft()
            self.dropped += 1
            name = self._name(dropped)
            LOG.warning("%s dropped from %s: %d items wait already", name, self.topic, self.keep)
        self._queue.append(item)
        self._wake.set()

    @property
    def waiting(self) -> int:
        return len(self._queue)

    def held(self) -> list[T]:
        """The items waiting, in order."""
        return list(self._queue)

    async def run(self) -> None:
        """Sends the items as they come, each until the stream layer takes it, until cancelled."""
        first, ceiling = self.retry
        delay = first
        try:
            while True:
                if not self._queue:
                    self._wake.clear()
                    await self._wake.wait()
                    continue
                try:
                    await self._send(self._queue[0])
                except StreamUnavailable as err:
                    if not self._lost:
                        self._lost = True
                        LOG.warning("the stream layer does not take the records of %s: %s", self.topic, err)
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, ceiling)
                    continue
                except ValueError as err:  # an item that forms no record: dropped, counted and logged
                    refused = self._queue.popleft()
                    self.dropped += 1
                    LOG.warning("%s forms no record of %s: %s", self._name(refused), self.topic, err)
                    continue
                self._queue.popleft()
                self.published += 1
                self._lost = False
                delay = first
        finally:
            if self._started:
                self._started = False
                with contextlib.suppress(Exception):
                    await self.producer.stop()

    async def _send(self, item: T) -> None:
        if not self._started:
            await self.producer.start()
            self._started = True
        record = self.record_of(item, self._wall())
        try:
            async with asyncio.timeout(self.timeout_s):
                await self.producer.send(self.topic, record)
        except TimeoutError as err:
            raise StreamUnavailable(f"no answer within {self.timeout_s:g} s") from err


class Fanout:
    """Publishes each document on every binding layer it holds, in order."""

    def __init__(self, *layers: Bindings) -> None:
        self.layers = layers

    async def publish(self, binding: str, document: Mapping[str, Any]) -> None:
        for layer in self.layers:
            await layer.publish(binding, document)


class KafkaProducer:
    """The stream layer's client: a Kafka producer (aiokafka). atMostOnce asks the leader's acknowledgement
    alone; atLeastOnce every replica's, with the producer's idempotence. TLS where a context is given."""

    def __init__(
        self,
        bootstrap: str,
        *,
        client_id: str,
        delivery: Delivery,
        ssl_context: ssl.SSLContext | None = None,
        request_timeout_s: float = 10.0,
    ) -> None:
        from aiokafka import AIOKafkaProducer

        self._producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap,
            client_id=client_id,
            acks=1 if delivery == "atMostOnce" else "all",
            enable_idempotence=delivery == "atLeastOnce",
            request_timeout_ms=int(request_timeout_s * 1000),
            security_protocol="SSL" if ssl_context is not None else "PLAINTEXT",
            ssl_context=ssl_context,
        )

    async def start(self) -> None:
        from aiokafka.errors import KafkaError

        try:
            await self._producer.start()
        except KafkaError as err:
            with contextlib.suppress(Exception):
                await self._producer.stop()
            raise StreamUnavailable(f"{type(err).__name__}: {err}") from err

    async def stop(self) -> None:
        await self._producer.stop()

    async def send(self, topic: str, record: StreamRecord) -> None:
        from aiokafka.errors import KafkaError

        try:
            await self._producer.send_and_wait(
                topic, value=record.value, key=record.key, headers=list(record.headers)
            )
        except KafkaError as err:
            raise StreamUnavailable(f"{type(err).__name__}: {err}") from err


class KafkaConsumer:
    """The stream layer's reader of one stream in one group: a Kafka consumer (aiokafka) that commits by
    itself nothing, starting where the group's position is and, for a group without one, at the stream's
    first record. TLS where a context is given."""

    def __init__(
        self,
        bootstrap: str,
        topic: str,
        *,
        group: str,
        client_id: str,
        ssl_context: ssl.SSLContext | None = None,
        request_timeout_s: float = 10.0,
    ) -> None:
        from aiokafka import AIOKafkaConsumer

        self.topic = topic
        self._consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=bootstrap,
            group_id=group,
            client_id=client_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            request_timeout_ms=int(request_timeout_s * 1000),
            security_protocol="SSL" if ssl_context is not None else "PLAINTEXT",
            ssl_context=ssl_context,
        )

    async def start(self) -> None:
        from aiokafka.errors import KafkaError

        try:
            await self._consumer.start()
        except KafkaError as err:
            with contextlib.suppress(Exception):
                await self._consumer.stop()
            raise StreamUnavailable(f"{type(err).__name__}: {err}") from err

    async def stop(self) -> None:
        await self._consumer.stop()

    async def read(self, within_s: float) -> list[Received]:
        from aiokafka.errors import KafkaError

        try:
            batches = await self._consumer.getmany(timeout_ms=int(within_s * 1000))
        except KafkaError as err:
            raise StreamUnavailable(f"{type(err).__name__}: {err}") from err
        arrived = datetime.now(UTC)
        found = []
        for partition, messages in batches.items():
            for message in messages:
                headers = tuple((str(k), bytes(v)) for k, v in message.headers or ())
                record = StreamRecord(bytes(message.key or b""), bytes(message.value or b""), headers)
                found.append(Received(partition.partition, int(message.offset), record, arrived))
        return found

    async def commit(self, received: Received) -> None:
        from aiokafka import TopicPartition
        from aiokafka.errors import KafkaError

        try:
            await self._consumer.commit({TopicPartition(self.topic, received.partition): received.offset + 1})
        except KafkaError as err:
            raise StreamUnavailable(f"{type(err).__name__}: {err}") from err


class KafkaStreams:
    """The stream layer's clients on Kafka at its bootstrap address: a producer of each delivery and a
    consumer of each stream, named after the runtime."""

    def __init__(self, bootstrap: str, *, client_id: str, ssl_context: ssl.SSLContext | None = None) -> None:
        if not bootstrap:
            raise ValueError("the stream layer's clients name its bootstrap address")
        self.bootstrap = bootstrap
        self.client_id = client_id
        self.ssl_context = ssl_context

    def producer(self, delivery: Delivery) -> KafkaProducer:
        return KafkaProducer(
            self.bootstrap, client_id=self.client_id, delivery=delivery, ssl_context=self.ssl_context
        )

    def consumer(self, topic: str, group: str) -> KafkaConsumer:
        return KafkaConsumer(
            self.bootstrap, topic, group=group, client_id=self.client_id, ssl_context=self.ssl_context
        )


__all__ = [
    "Bindings",
    "ContinuumPublisher",
    "Counts",
    "Delivery",
    "Fanout",
    "KafkaConsumer",
    "KafkaProducer",
    "KafkaStreams",
    "Producer",
    "QueuedPublisher",
    "Received",
    "StreamConsumer",
    "StreamLayer",
    "StreamProducer",
    "StreamUnavailable",
]
