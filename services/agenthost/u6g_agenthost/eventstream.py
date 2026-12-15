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

from collections.abc import Callable
from datetime import datetime
from typing import Protocol

from google.protobuf import json_format
from u6g.authority.v1 import authority_pb2
from u6g.stream import QueuedPublisher, StreamProducer, StreamRecord, event_record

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


def event_of(event: authority_pb2.RuntimeEvent, egress: datetime) -> StreamRecord:
    """The record of a runtime event leaving the agent host at egress."""
    document = json_format.MessageToDict(event)
    document["generation"] = int(event.generation)
    return event_record(document, egress)


class StreamEvents(QueuedPublisher[authority_pb2.RuntimeEvent]):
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
        super().__init__(
            producer,
            topic,
            event_of,
            keep=keep,
            timeout_s=timeout_s,
            retry=retry,
            wall=wall,
            name=lambda event: f"the runtime event {event.id}",
        )


__all__ = ["KEEP", "EventStream", "MemoryEventStream", "StreamEvents", "event_of", "events_of"]
