"""The client of the service-based management bus (specification Section 14.1) that the adapters and the agent
host use: it publishes a message on a topic, and reads the topics subscribed, handing each record's message
to one handler. Two clients serve it: u6g_adapters_idmo.kafka over the inter-domain site's Kafka, and
u6g_adapters_idmo.memory in the process.

Both read the bus as the IDMO's reference adapter does ([IDMO-RI], kafka_domain_management_bus.py), a consumer
for each topic, and add what a receiver needs to answer each request once (Section 19.1): each consumer
belongs to a consumer group, and a record's offset is committed once its handler returned, so that a record
whose handling a stop or a failure interrupted is read again."""

from collections.abc import Awaitable, Callable
from typing import Literal, Protocol

from u6g.generated.bus.message_schema import BusMessage

type Start = Literal["latest", "earliest"]
"""Where a consumer group reads a topic it has not read before: from the next record published, as the
reference adapter reads the down topic, or from the topic's first record, as the agent host reads an agent's
topic it opened, which holds nothing older than the instance."""

type Handler = Callable[[str, BusMessage], Awaitable[None]]
"""Handles the message of one record of a topic; the record counts as read once it returns."""


class BusUnavailable(RuntimeError):
    """A message the bus did not take, or a topic it could not be read from."""


class ManagementBus(Protocol):
    async def publish(self, topic: str, message: BusMessage) -> None:
        """Returns once the bus holds the message; BusUnavailable otherwise."""
        ...

    async def subscribe(self, topic: str, *, start: Start) -> None:
        """Reads the topic from now on, from its last record read by the client's group, or from start where
        the group read none; a topic read already is no error."""
        ...

    async def unsubscribe(self, topic: str) -> None:
        """Stops reading the topic; a topic not read is no error."""
        ...


class TopicReader(Protocol):
    async def records(self, topic: str) -> list[BusMessage]:
        """The messages the topic holds, from its first record to its last at the call, in order, read apart
        from any consumer group; none where the bus holds no such topic; BusUnavailable where it cannot be
        read to its end. The relay of a registry reads an agent's topic so that each authority record of its
        outbox reaches the topic once (specification Section 16.2)."""
        ...
