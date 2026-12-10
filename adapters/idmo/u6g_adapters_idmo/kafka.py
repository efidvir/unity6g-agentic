"""The management bus over the inter-domain site's Kafka (aiokafka), as the IDMO's reference adapter uses it
([IDMO-RI], kafka_domain_management_bus.py): one producer; one consumer for each topic subscribed, each
record's value the message's compact JSON (u6g_adapters_idmo.messages), with no key and no headers.

Beside the reference adapter: the producer waits for every in-sync replica, with idempotence; each consumer
belongs to the consumer group <group>.<topic> and commits a record's offset once its handler returned, and a
handler that fails has its record read again after a pause, so that no record is lost to a stop or a failure
(u6g_adapters_idmo.bus). A topic's records are read apart from any group, from its first to its last, by a
consumer of their own (records). Every connection is authenticated by TLS where a context is given: mutual TLS
at the inter-domain site (specification Section 14.1). KafkaTopics creates and deletes the agents' topics
through the bus's administration."""

import asyncio
import contextlib
import logging
import ssl
from collections.abc import Awaitable, Mapping
from typing import Any

from u6g.generated.bus.message_schema import BusMessage

from u6g_adapters_idmo.bus import BusUnavailable, Handler, Start
from u6g_adapters_idmo.messages import decode, encode

PAUSE = 1.0
"""Seconds before a record whose handler failed, or a topic that could not be read, is read again."""
METADATA_AGE_MS = 5000
"""How often, in milliseconds, a consumer looks for a topic subscribed that the bus did not hold yet."""

logger = logging.getLogger(__name__)


class KafkaBus:
    """The bus's client of one party: its producer, and its consumers, each in the group <group>.<topic>."""

    def __init__(
        self,
        bootstrap: str,
        *,
        group: str,
        client_id: str,
        handler: Handler,
        ssl_context: ssl.SSLContext | None = None,
        request_timeout_s: float = 10.0,
    ) -> None:
        from aiokafka import AIOKafkaProducer

        self._bootstrap = bootstrap
        self._group = group
        self._client_id = client_id
        self._handler = handler
        self._ssl_context = ssl_context
        self._timeout_ms = int(request_timeout_s * 1000)
        self._producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap,
            client_id=client_id,
            acks="all",
            enable_idempotence=True,
            request_timeout_ms=self._timeout_ms,
            **self._security(),
        )
        self._consumers: dict[str, Any] = {}
        self._loops: dict[str, asyncio.Task[None]] = {}

    def _security(self) -> dict[str, Any]:
        if self._ssl_context is None:
            return {"security_protocol": "PLAINTEXT"}
        return {"security_protocol": "SSL", "ssl_context": self._ssl_context}

    async def start(self) -> None:
        from aiokafka.errors import KafkaError

        try:
            await self._producer.start()
        except KafkaError as err:
            raise BusUnavailable(f"{type(err).__name__}: {err}") from err

    async def stop(self) -> None:
        for topic in list(self._consumers):
            await self.unsubscribe(topic)
        await self._producer.stop()

    async def publish(self, topic: str, message: BusMessage) -> None:
        from aiokafka.errors import KafkaError

        try:
            await self._producer.send_and_wait(topic, value=encode(message))
        except KafkaError as err:
            raise BusUnavailable(f"{topic}: {type(err).__name__}: {err}") from err

    async def subscribe(self, topic: str, *, start: Start) -> None:
        from aiokafka import AIOKafkaConsumer
        from aiokafka.errors import KafkaError

        if topic in self._consumers:
            return
        consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=self._bootstrap,
            client_id=self._client_id,
            group_id=f"{self._group}.{topic}",
            enable_auto_commit=False,
            auto_offset_reset=start,
            metadata_max_age_ms=METADATA_AGE_MS,
            request_timeout_ms=self._timeout_ms,
            **self._security(),
        )
        try:
            await consumer.start()
        except KafkaError as err:
            raise BusUnavailable(f"{topic}: {type(err).__name__}: {err}") from err
        self._consumers[topic] = consumer
        self._loops[topic] = asyncio.create_task(self._read(topic, consumer), name=f"bus {topic}")

    async def records(self, topic: str) -> list[BusMessage]:
        from aiokafka import AIOKafkaConsumer, TopicPartition
        from aiokafka.errors import KafkaError

        consumer = AIOKafkaConsumer(
            bootstrap_servers=self._bootstrap,
            client_id=self._client_id,
            group_id=None,
            enable_auto_commit=False,
            request_timeout_ms=self._timeout_ms,
            **self._security(),
        )
        found: list[BusMessage] = []
        try:
            await consumer.start()
            partitions = consumer.partitions_for_topic(topic)
            if partitions is None:  # the consumer's metadata is older than the topic
                await consumer.topics()
                partitions = consumer.partitions_for_topic(topic)
            assigned = [TopicPartition(topic, p) for p in sorted(partitions or ())]
            if not assigned:
                return found
            consumer.assign(assigned)
            await consumer.seek_to_beginning(*assigned)
            ends = await consumer.end_offsets(assigned)
            for partition in assigned:
                while await consumer.position(partition) < ends[partition]:
                    batch = (await consumer.getmany(partition, timeout_ms=self._timeout_ms)).get(partition)
                    if not batch:
                        raise BusUnavailable(f"{topic}: its records up to {ends[partition]} were not read")
                    for record in batch:
                        message = decode(record.value) if record.offset < ends[partition] else None
                        if message is not None:
                            found.append(message)
            return found
        except KafkaError as err:
            raise BusUnavailable(f"{topic}: {type(err).__name__}: {err}") from err
        finally:
            await consumer.stop()

    async def unsubscribe(self, topic: str) -> None:
        loop, consumer = self._loops.pop(topic, None), self._consumers.pop(topic, None)
        if loop is not None:
            loop.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await loop
        if consumer is not None:
            await consumer.stop()

    async def _read(self, topic: str, consumer: Any) -> None:
        from aiokafka import TopicPartition
        from aiokafka.errors import KafkaError

        while True:
            try:
                record = await consumer.getone()
            except KafkaError as err:
                logger.warning("the bus's topic %s could not be read: %s; it is read again", topic, err)
                await asyncio.sleep(PAUSE)
                continue
            partition = TopicPartition(record.topic, record.partition)
            message = decode(record.value)
            if message is not None:
                try:
                    await self._handler(topic, message)
                except Exception:  # the record is read again after the pause
                    logger.exception(
                        "a record of %s at %d was not handled; it is read again", topic, record.offset
                    )
                    consumer.seek(partition, record.offset)
                    await asyncio.sleep(PAUSE)
                    continue
            try:
                await consumer.commit({partition: record.offset + 1})
            except KafkaError as err:  # the record may be read again, and is answered once (Section 19.1)
                logger.warning("the offset of a record of %s was not committed: %s", topic, err)


class KafkaTopics:
    """The agents' topics on the bus (the agent host's Bus port), created and deleted through the bus's
    administration (aiokafka's admin client) with the agent host's credentials. Each topic has one partition,
    so that its messages keep their order, as the topic's policy keys them by the instance, and the
    replication the site sets. A topic that exists already is no error, and neither is one that is gone. The
    policy's producers and consumers become the bus's access rules once the bus authenticates its parties by
    their certificates."""

    def __init__(
        self,
        bootstrap: str,
        *,
        client_id: str,
        replication: int,
        ssl_context: ssl.SSLContext | None = None,
        request_timeout_s: float = 10.0,
    ) -> None:
        from aiokafka.admin import AIOKafkaAdminClient

        security: dict[str, Any] = (
            {"security_protocol": "PLAINTEXT"}
            if ssl_context is None
            else {"security_protocol": "SSL", "ssl_context": ssl_context}
        )
        self._replication = replication
        self._admin = AIOKafkaAdminClient(
            bootstrap_servers=bootstrap,
            client_id=client_id,
            request_timeout_ms=int(request_timeout_s * 1000),
            **security,
        )

    async def start(self) -> None:
        from aiokafka.errors import KafkaError

        try:
            await self._admin.start()
        except KafkaError as err:
            raise BusUnavailable(f"the bus's administration: {type(err).__name__}: {err}") from err

    async def stop(self) -> None:
        await self._admin.close()

    async def open_topic(self, name: str, policy: Mapping[str, Any]) -> None:
        from aiokafka.admin import NewTopic

        response = await self._call(self._admin.create_topics([NewTopic(name, 1, self._replication)]), name)
        _check(name, [(e[0], e[1]) for e in response.topic_errors], TOPIC_EXISTS)

    async def delete_topic(self, name: str) -> None:
        response = await self._call(self._admin.delete_topics([name]), name)
        _check(name, [(e[0], e[1]) for e in response.topic_error_codes], UNKNOWN_TOPIC)

    async def _call(self, request: Awaitable[Any], name: str) -> Any:
        from aiokafka.errors import KafkaError

        try:
            return await request
        except KafkaError as err:
            raise BusUnavailable(f"{name}: {type(err).__name__}: {err}") from err


TOPIC_EXISTS = 36
UNKNOWN_TOPIC = 3


def _check(name: str, errors: list[tuple[str, int]], allowed: int) -> None:
    """Raises BusUnavailable for the topic's error code, where it is neither 0 nor the one allowed."""
    from aiokafka.errors import for_code

    for topic, code in errors:
        if topic == name and code not in (0, allowed):
            raise BusUnavailable(f"{name}: {for_code(code).__name__} ({code})")
