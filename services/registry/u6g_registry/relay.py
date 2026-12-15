"""The relay of the registry's outbox (specification Section 16.2): it publishes each authority record of the
outbox on the agent's topic as AuthorityRecord, signed with a key of the AI/ML domain, once.

The relay publishes the pending records in the order they were written, so that each instance's follow the
order of their seq, and marks each as published once the bus holds it; a record the bus does not take stops
the round, and the round is run again after a pause. A relay that stopped between a publication and its mark
leaves a record pending that the topic holds already: before its first round, and after a mark that failed,
the relay reads the topics of the pending records and marks those it finds there by their idempotency key,
<instance>/<generation>/<domain>/record-<seq>, so that each record reaches the agent's topic once. The record
is signed from the claims the outbox holds, the time of the decision among them, so that a record signed
again is the same record.

The relay also publishes evaluation's assurance reports on the agent's topic as AssuranceReport (decision log
2026-12-13), each at once and with no outbox: a report the bus does not take raises BusUnavailable, and the
next evaluation reports again. A report's idempotency key is <instance>/<generation>/<domain>/report-<the end
of its window>."""

import asyncio
import contextlib
import logging
from collections.abc import Callable
from datetime import UTC, datetime

from u6g import jws
from u6g.fabric.token import Signer
from u6g.generated.bus.assurance_report_schema import AssuranceReport
from u6g.generated.bus.authority_record_schema import AuthorityRecord
from u6g.generated.registry.registry_entry_schema import RegistryEntry
from u6g.names import InstanceName
from u6g_adapters_idmo import topics
from u6g_adapters_idmo.bus import BusUnavailable, ManagementBus, TopicReader
from u6g_adapters_idmo.messages import agent_message, domain_party, idempotency_key

from u6g_registry.store import Pending, Store

logger = logging.getLogger(__name__)


def record_key(record: Pending) -> str:
    """The idempotency key of a record's message on the agent's topic."""
    return idempotency_key(record.instance, record.generation, record.domain, f"record-{record.seq}")


def record_topic(instance: str) -> str:
    """The topic of the instance, which its records reach."""
    return topics.agent(InstanceName.parse(instance).resource_name)


class Relay:
    """The relay of one AI/ML domain's registry, which signs its records with the domain's key."""

    def __init__(
        self,
        store: Store,
        bus: ManagementBus,
        reader: TopicReader,
        signer: Signer,
        issuer: str,
        clock: Callable[[], float],
        pause: float,
    ) -> None:
        self.store = store
        self.bus = bus
        self.reader = reader
        self.signer = signer
        self.issuer = issuer
        self.clock = clock
        self.pause = pause
        self._recovered = False
        self._wake: asyncio.Event | None = None

    async def recover(self) -> int:
        """Marks as published each pending record its agent's topic holds already; the number marked."""
        pending = await self.store.pending()
        held: dict[str, set[str]] = {}
        marked = 0
        for record in pending:
            topic = record_topic(record.instance)
            if topic not in held:
                held[topic] = {
                    m.payload["idempotencyKey"]
                    for m in await self.reader.records(topic)
                    if m.message_type == "AuthorityRecord"
                    and m.payload is not None
                    and m.payload.get("sender") == domain_party(self.issuer).model_dump()
                }
            if record_key(record) in held[topic]:
                await self.store.published(record.instance, record.generation, record.seq)
                marked += 1
        self._recovered = True
        return marked

    async def publish(self) -> int:
        """Publishes the pending records in order, each once; the number published. A record the bus does not
        take raises BusUnavailable, leaving it and those after it pending."""
        if not self._recovered:
            await self.recover()
        published = 0
        for record in await self.store.pending():
            token = await jws.sign(record.claims, self.signer, jws.RECORD)
            message = agent_message(
                AuthorityRecord(record=token),
                domain_id=self.issuer,
                sender=domain_party(self.issuer),
                recipient=domain_party(record.domain),
                instance=record.instance,
                generation=record.generation,
                key=record_key(record),
                causation_id=None,
                now=datetime.fromtimestamp(self.clock(), UTC),
            )
            await self.bus.publish(record_topic(record.instance), message)
            try:
                await self.store.published(record.instance, record.generation, record.seq)
            except Exception:
                self._recovered = False  # the next round reads the topic before it publishes again
                raise
            published += 1
        return published

    async def report(self, entry: RegistryEntry, report: AssuranceReport) -> None:
        """Publishes an assurance report of the entry's generation on the agent's topic, addressed to the
        domain that hosts it; BusUnavailable where the bus does not take it."""
        end = report.window.end.astimezone(UTC).strftime("%Y%m%dT%H%M%S.%fZ")
        message = agent_message(
            report,
            domain_id=self.issuer,
            sender=domain_party(self.issuer),
            recipient=domain_party(entry.domain),
            instance=entry.instance,
            generation=entry.generation,
            key=idempotency_key(entry.instance, entry.generation, entry.domain, f"report-{end}"),
            causation_id=None,
            now=datetime.fromtimestamp(self.clock(), UTC),
        )
        await self.bus.publish(record_topic(entry.instance), message)

    def wake(self) -> None:
        """Runs a round at once: the registry wrote a record."""
        if self._wake is not None:
            self._wake.set()

    async def run(self) -> None:
        """Publishes whenever woken, and after each pause, until cancelled."""
        self._wake = asyncio.Event()
        while True:
            self._wake.clear()
            try:
                await self.publish()
            except BusUnavailable as err:
                logger.warning("the registry's records wait for the bus: %s", err)
            except Exception:
                logger.exception("the registry's records wait for the next round")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._wake.wait(), self.pause)
