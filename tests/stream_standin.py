"""A stream layer in memory for the tests (u6g.stream.StreamLayer): topics of three partitions, each record
placed by its key, and the position of each group in each partition, which a consumer starts from (the first
record where the group has none) and commits past a record. The layer can be made unreachable, every client
then failing with StreamUnavailable, and can hold back the records it is sent."""

import asyncio
import zlib
from dataclasses import dataclass, field
from datetime import UTC, datetime

from u6g.stream import Delivery, Received, StreamRecord, StreamUnavailable

PARTITIONS = 3


@dataclass
class Topic:
    partitions: list[list[StreamRecord]] = field(default_factory=lambda: [[] for _ in range(PARTITIONS)])

    def append(self, record: StreamRecord) -> None:
        self.partitions[zlib.crc32(record.key) % PARTITIONS].append(record)

    def records(self) -> list[StreamRecord]:
        return [r for log in self.partitions for r in log]


class MemoryStreams:
    """The stream layer of a domain in memory, shared by every runtime's clients in a test."""

    def __init__(self) -> None:
        self.topics: dict[str, Topic] = {}
        self.positions: dict[tuple[str, str, int], int] = {}
        """The position of each group in each partition of each topic: (group, topic, partition)."""
        self.down = False
        self.sent = 0
        self.changed = asyncio.Condition()
        self.clients: list[tuple[str, str]] = []
        """The address and the client's name each layer was made with."""

    def layer(self, address: str, client: str) -> "MemoryStreams":
        self.clients.append((address, client))
        return self

    def topic(self, name: str) -> Topic:
        return self.topics.setdefault(name, Topic())

    def check(self) -> None:
        if self.down:
            raise StreamUnavailable("the stream layer does not answer")

    def producer(self, delivery: Delivery) -> "MemoryProducer":
        return MemoryProducer(self, delivery)

    def consumer(self, topic: str, group: str) -> "MemoryConsumer":
        return MemoryConsumer(self, topic, group)


class MemoryProducer:
    def __init__(self, streams: MemoryStreams, delivery: Delivery) -> None:
        self.streams = streams
        self.delivery = delivery
        self.started = False

    async def start(self) -> None:
        self.streams.check()
        self.started = True

    async def stop(self) -> None:
        self.started = False

    async def send(self, topic: str, record: StreamRecord) -> None:
        assert self.started, "a record sent by a producer not started"
        self.streams.check()
        async with self.streams.changed:
            self.streams.topic(topic).append(record)
            self.streams.sent += 1
            self.streams.changed.notify_all()


class MemoryConsumer:
    def __init__(self, streams: MemoryStreams, topic: str, group: str) -> None:
        self.streams = streams
        self.topic = topic
        self.group = group
        self.next: dict[int, int] = {}
        """The next record of each partition this consumer reads."""

    async def start(self) -> None:
        self.streams.check()
        self.next = {p: self.streams.positions.get((self.group, self.topic, p), 0) for p in range(PARTITIONS)}

    async def stop(self) -> None:
        return None

    async def read(self, within_s: float) -> list[Received]:
        self.streams.check()
        try:
            async with asyncio.timeout(within_s), self.streams.changed:
                await self.streams.changed.wait_for(lambda: bool(self._pending()))
        except TimeoutError:
            return []
        self.streams.check()
        found = self._pending()
        arrived = datetime.now(UTC)
        for partition, offset, _ in found:
            self.next[partition] = offset + 1
        return [Received(partition, offset, record, arrived) for partition, offset, record in found]

    def _pending(self) -> list[tuple[int, int, StreamRecord]]:
        topic = self.streams.topic(self.topic)
        return [
            (partition, offset, log[offset])
            for partition, log in enumerate(topic.partitions)
            for offset in range(self.next.get(partition, 0), len(log))
        ]

    async def commit(self, received: Received) -> None:
        self.streams.check()
        self.streams.positions[(self.group, self.topic, received.partition)] = received.offset + 1
