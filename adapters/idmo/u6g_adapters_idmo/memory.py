"""The management bus in the process, for the tests and the development kit: a broker that keeps each topic's
records as their values and each consumer group's committed offsets, and its clients, which behave as the
Kafka client does (u6g_adapters_idmo.kafka). A client that stops while a handler runs leaves that record
uncommitted, so that a client of the same group started after it reads the record again."""

import asyncio
import contextlib
import logging

from u6g.generated.bus.message_schema import BusMessage

from u6g_adapters_idmo.bus import BusUnavailable, Handler, Start
from u6g_adapters_idmo.messages import decode, encode

logger = logging.getLogger(__name__)


class MemoryBroker:
    """The topics, each a list of record values, and the offsets each consumer group committed; a topic is
    held from its first record or from deliberately opening it. While unavailable, it takes no record."""

    def __init__(self) -> None:
        self.topics: dict[str, list[bytes]] = {}
        self.committed: dict[tuple[str, str], int] = {}
        self.unavailable = False
        self._loop: asyncio.AbstractEventLoop | None = None
        self._changed = asyncio.Condition()

    def _condition(self) -> asyncio.Condition:
        """The condition of the running event loop, so that the broker outlives one."""
        loop = asyncio.get_running_loop()
        if self._loop is not loop:
            self._loop, self._changed = loop, asyncio.Condition()
        return self._changed

    def open(self, topic: str) -> None:
        self.topics.setdefault(topic, [])

    def delete(self, topic: str) -> None:
        self.topics.pop(topic, None)

    async def append(self, topic: str, value: bytes) -> None:
        if self.unavailable:
            raise BusUnavailable(f"{topic}: the broker is unavailable")
        changed = self._condition()
        async with changed:
            self.topics.setdefault(topic, []).append(value)
            changed.notify_all()

    def messages(self, topic: str) -> list[BusMessage]:
        """The messages the topic holds, in order; a value that holds none is left out."""
        return [m for m in (decode(v) for v in self.topics.get(topic, [])) if m is not None]

    async def next_record(self, topic: str, offset: int) -> bytes:
        """The value at the offset once the topic holds it."""
        changed = self._condition()
        async with changed:
            await changed.wait_for(lambda: len(self.topics.get(topic, [])) > offset)
            return self.topics[topic][offset]


class MemoryBus:
    """A client of the broker, reading each topic subscribed in the consumer group <group>.<topic> and
    committing each record once its handler returned; a handler that fails has its record read again."""

    def __init__(self, broker: MemoryBroker, *, group: str, handler: Handler, pause: float = 0.01) -> None:
        self.broker = broker
        self.group = group
        self.handler = handler
        self.pause = pause
        self.published: list[tuple[str, BusMessage]] = []
        self._loops: dict[str, asyncio.Task[None]] = {}

    @property
    def reading(self) -> set[str]:
        """The topics the client reads."""
        return set(self._loops)

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        for topic in list(self._loops):
            await self.unsubscribe(topic)

    async def publish(self, topic: str, message: BusMessage) -> None:
        await self.broker.append(topic, encode(message))
        self.published.append((topic, message))

    async def subscribe(self, topic: str, *, start: Start) -> None:
        if topic in self._loops:
            return
        key = (f"{self.group}.{topic}", topic)
        if key not in self.broker.committed:
            self.broker.committed[key] = 0 if start == "earliest" else len(self.broker.topics.get(topic, []))
        self._loops[topic] = asyncio.create_task(self._read(topic, key), name=f"bus {topic}")

    async def records(self, topic: str) -> list[BusMessage]:
        if self.broker.unavailable:
            raise BusUnavailable(f"{topic}: the broker is unavailable")
        return self.broker.messages(topic)

    async def unsubscribe(self, topic: str) -> None:
        loop = self._loops.pop(topic, None)
        if loop is not None:
            loop.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await loop

    async def _read(self, topic: str, key: tuple[str, str]) -> None:
        while True:
            offset = self.broker.committed[key]
            message = decode(await self.broker.next_record(topic, offset))
            if message is not None:
                try:
                    await self.handler(topic, message)
                except Exception:  # the record is read again after the pause
                    logger.exception("a record of %s at %d was not handled; it is read again", topic, offset)
                    await asyncio.sleep(self.pause)
                    continue
            self.broker.committed[key] = offset + 1
