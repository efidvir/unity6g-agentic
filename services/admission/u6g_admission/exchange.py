"""Admission's exchanges with the DMOs over the bus (specification Sections 17.6 and 19.2):
AgentFeasibilityRequest on the domain's down topic, its answer on the domain's up topic, and
AgentInstantiationRequest on the down topic.

Admission reads each domain's up topic it asks from the moment before its first request, in its own consumer
group, and hands an answer to the request that awaits it by the idempotency key the answer echoes,
<AI/ML domain>/<request>/<domain>/feasibility, with the identity and generation the DMO assigned the instance,
which the answer's envelope names ([FW] 9.1). An answer nobody awaits is left."""

import asyncio
import logging
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any

from u6g.generated.bus.agent_feasibility_request_schema import AgentFeasibilityRequest
from u6g.generated.bus.agent_feasibility_response_schema import AgentFeasibilityResponse
from u6g.generated.bus.agent_instantiation_request_schema import AgentInstantiationRequest
from u6g.generated.bus.message_schema import BusMessage
from u6g_adapters_idmo import topics
from u6g_adapters_idmo.bus import BusUnavailable, ManagementBus
from u6g_adapters_idmo.messages import (
    MessageRefused,
    agent_message,
    domain_party,
    idempotency_key,
    read_agent,
    request_correlation,
    request_key,
)

from u6g_admission.ports import DomainSilent, Feasibility

logger = logging.getLogger(__name__)


class BusDomains:
    """The DMOs as admission reaches them over the bus, as the AI/ML domain issuer."""

    def __init__(self, bus: ManagementBus, issuer: str, clock: Callable[[], float], within: float) -> None:
        self.bus = bus
        self.issuer = issuer
        self.clock = clock
        self.within = within
        self._waiting: dict[str, asyncio.Future[Feasibility]] = {}

    def _now(self) -> datetime:
        return datetime.fromtimestamp(self.clock(), UTC)

    async def received(self, topic: str, message: BusMessage) -> None:
        """Hands an answer on a domain's up topic to the request that awaits it."""
        if message.message_type != "AgentFeasibilityResponse":
            return
        try:
            found = read_agent(message, AgentFeasibilityResponse, self._now())
        except MessageRefused as err:
            logger.warning("an answer on %s is left: %s", topic, "; ".join(err.problems))
            return
        if found.envelope.recipient != domain_party(self.issuer):
            return
        waiting = self._waiting.get(found.envelope.idempotency_key or "")
        if waiting is not None and not waiting.done():
            envelope = found.envelope
            waiting.set_result(Feasibility(found.payload, envelope.agent_instance_id, envelope.generation))

    async def feasibility(
        self,
        domain: str,
        request: str,
        descriptor_ref: str,
        values: Mapping[str, Any],
        replaces: Mapping[str, Any] | None = None,
    ) -> Feasibility:
        key = request_key(self.issuer, request, domain)
        answer: asyncio.Future[Feasibility] = asyncio.get_running_loop().create_future()
        self._waiting[key] = answer
        try:
            await self.bus.subscribe(topics.domain_up(domain), start="latest")
            asked = {"request": request, "descriptorRef": descriptor_ref, "values": dict(values)}
            payload = AgentFeasibilityRequest.model_validate(
                asked if replaces is None else {**asked, "replaces": dict(replaces)}
            )
            message = agent_message(
                payload,
                domain_id=domain,
                sender=domain_party(self.issuer),
                recipient=domain_party(domain),
                instance=None,
                generation=None,
                key=key,
                causation_id=None,
                now=self._now(),
                correlation=request_correlation(self.issuer, request),
            )
            await self._publish(domain, message)
            return await asyncio.wait_for(answer, self.within)
        except TimeoutError as err:
            raise DomainSilent(
                f"{domain} gave no answer to the feasibility request within {self.within:g} s"
            ) from err
        finally:
            self._waiting.pop(key, None)

    async def instantiate(
        self, domain: str, instance: str, generation: int, request: AgentInstantiationRequest
    ) -> None:
        message = agent_message(
            request,
            domain_id=domain,
            sender=domain_party(self.issuer),
            recipient=domain_party(domain),
            instance=instance,
            generation=generation,
            key=idempotency_key(instance, generation, domain, "instantiate"),
            causation_id=None,
            now=self._now(),
        )
        await self._publish(domain, message)

    async def _publish(self, domain: str, message: BusMessage) -> None:
        try:
            await self.bus.publish(topics.domain_down(domain), message)
        except BusUnavailable as err:
            raise DomainSilent(f"the bus did not take the request to {domain}: {err}") from err
