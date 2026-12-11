"""The publisher of a Monitoring System on the Data Continuum: each observation it publishes also goes, as a
record of the stream layer (records.py), on the domain's topic of observations (Section 9.5; decision of
2026-11-26: the Monitoring System is the only publisher of transport observations on the Data Continuum).

The publisher is a binding of the capability pipeline, publish(binding, document), beside the bindings of the
agent's own flows (Fanout publishes on each). The topic, the bindings it carries and the delivery are the
binding manager's to give ([FW] 8.1.2); until the agent host's binding manager does, the runner names them.

Delivery follows the binding's: atMostOnce sends once and, where the stream layer does not take the record
within the timeout, drops it and counts it; atLeastOnce raises StreamUnavailable, for the runtime's failure
policy. The producer behind it is the stream layer's client: Kafka (KafkaProducer), or any object with its
send."""

import asyncio
import logging
import ssl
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


__all__ = [
    "Bindings",
    "ContinuumPublisher",
    "Counts",
    "Delivery",
    "Fanout",
    "KafkaProducer",
    "Producer",
    "StreamUnavailable",
]
