"""The runtime events on the domain's stream layer (specification Section 16.4; decision log 2026-12-13): each
event the agent's runtimes report, once the AuthorityService recorded it, goes on the domain's topic of
runtime events, u6g.events.<domain>, keyed by the instance (u6g.stream.event_record), for evaluation to read
the conformance faults, the deadline overruns, the conflicts the fabric left unresolved and the budgets of
re-decisions spent.

ReportEvent waits for nothing of it: the publisher keeps the events in order, KEEP at most, the oldest
dropped, counted and logged beyond them, and sends each until the stream layer takes it, at least once,
reaching the stream layer again after a delay that doubles up to the ceiling. The configuration's
systems.events names it (kind stream, on the site's stream layer) or the stand-in that keeps the events in
the process (inProcess)."""

import asyncio
import contextlib
import logging
from collections import deque
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Protocol

from google.protobuf import json_format
from u6g.authority.v1 import authority_pb2
from u6g.stream import StreamProducer, StreamUnavailable, event_record

logger = logging.getLogger(__name__)

KEEP = 10_000
"""The events the publisher keeps waiting at most."""


def events_of(domain: str) -> str:
    """The domain's topic of runtime events."""
    return f"u6g.events.{domain}"


class EventStream(Protocol):
    def put(self, event: authority_pb2.RuntimeEvent) -> None:
        """Takes an event to publish, without waiting."""
        ...


class MemoryEventStream:
    """The stand-in: the events kept in the process, in order."""

    def __init__(self) -> None:
        self.events: list[authority_pb2.RuntimeEvent] = []

    def put(self, event: authority_pb2.RuntimeEvent) -> None:
        self.events.append(event)


class StreamEvents:
    """The publisher of the runtime events on the domain's topic, at least once."""

    def __init__(
        self,
        producer: StreamProducer,
        topic: str,
        *,
        keep: int = KEEP,
        timeout_s: float = 5.0,
        retry: tuple[float, float] = (0.05, 2.0),
        wall: Callable[[], datetime] | None = None,
    ) -> None:
        if not topic:
            raise ValueError("the publisher names its topic")
        if keep < 1:
            raise ValueError(f"the publisher keeps at least one event, found {keep}")
        self.producer = producer
        self.topic = topic
        self.keep = keep
        self.timeout_s = timeout_s
        self.retry = retry
        self.published = 0
        self.dropped = 0
        self._queue: deque[authority_pb2.RuntimeEvent] = deque()
        self._wake = asyncio.Event()
        self._wall = wall or (lambda: datetime.now(UTC))
        self._started = False
        self._lost = False

    def put(self, event: authority_pb2.RuntimeEvent) -> None:
        if len(self._queue) >= self.keep:
            dropped = self._queue.popleft()
            self.dropped += 1
            logger.warning("the runtime event %s dropped: %d events wait already", dropped.id, self.keep)
        self._queue.append(event)
        self._wake.set()

    @property
    def waiting(self) -> int:
        return len(self._queue)

    async def run(self) -> None:
        """Sends the events as they come, each until the stream layer takes it, until cancelled."""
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
                        detail = f"the stream layer does not take the runtime events on {self.topic}: {err}"
                        logger.warning(detail)
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, ceiling)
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

    async def _send(self, event: authority_pb2.RuntimeEvent) -> None:
        if not self._started:
            await self.producer.start()
            self._started = True
        document = json_format.MessageToDict(event)
        document["generation"] = int(event.generation)
        record = event_record(document, self._wall())
        try:
            async with asyncio.timeout(self.timeout_s):
                await self.producer.send(self.topic, record)
        except TimeoutError as err:
            raise StreamUnavailable(f"no answer within {self.timeout_s:g} s") from err


__all__ = ["KEEP", "EventStream", "MemoryEventStream", "StreamEvents", "events_of"]
