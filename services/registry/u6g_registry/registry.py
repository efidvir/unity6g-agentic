"""The registry of an AI/ML domain on the bus (specification Section 16.2; [FW] 3.5.22): it holds the entry of
each instance the domain admitted, decides the instance's authority state by authority records, and keeps the
history of every transition with its evidence and its decider.

- Admission records the entry of a generation, admitted but not active, and the registry reads the agent's
  topic from its first record (Section 16.1, its last step). A replacement's entry stands beside the
  incumbent's, each generation with an entry of its own, so that the incumbent keeps its state and its
  records until it ends, and a replacement that fails takes nothing from it ([FW] 9.6.1).
- ActivationGateResult from the DMO that hosts the instance decides the first authority state: a gate that
  passed sets the state its outcome names, within the ceiling, by an authority record; a gate that failed
  leaves the instance admitted but not active and decides nothing (Section 15.4).
- decide() is how evaluation and the operators change the state (Section 16.4): a record raises or lowers it,
  for a generation held and within its ceiling. A generation older than one that holds authority is retired
  by it, and decided no more.
- AuthorityStateChange from the DMO reports a change its enforced copy made: the registry records a lowering
  the copy made at once, a demotion or a hold (Section 15.5), as the DMO reported it and with no record of its
  own, and leaves a change one of its records caused.
- AgentInstantiationStatus naming the operation of a generation the DMO raised, for a restart or a move of the
  generation it replaces ([FW] 3.11), adds the generation's entry beside that one, under the same grant,
  admitted but not active, where the DMO raised it above every generation held; its gate then decides its
  first state, and that record is the handover's switch.
- AgentTermination, the DMO's confirmation that the domain deactivated a generation of the instance, records
  the generation as terminated, and the registry stops reading the agent's topic once every generation it
  holds of the instance is terminated.
- report() hands evaluation's assurance report of a generation held to the relay, which publishes it on the
  agent's topic (decision log 2026-12-13); entry(), entries() and history() read the store.

The registry takes a message addressed to its AI/ML domain only where it comes from the domain that hosts the
instance and names a generation it holds, and logs any other with every reason."""

import logging
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel
from u6g.authority.states import RECORDED, rank
from u6g.generated.bus.activation_gate_result_schema import ActivationGateResult
from u6g.generated.bus.agent_instantiation_status_schema import AgentInstantiationStatus
from u6g.generated.bus.agent_termination_schema import AgentTermination
from u6g.generated.bus.assurance_report_schema import AssuranceReport
from u6g.generated.bus.authority_state_change_schema import AuthorityStateChange
from u6g.generated.bus.message_schema import BusMessage
from u6g.generated.registry.authority_record_claims_schema import AuthorityRecordClaims
from u6g.generated.registry.authority_transition_schema import AuthorityTransition
from u6g.generated.registry.registry_entry_schema import RegistryEntry
from u6g.names import InstanceName
from u6g_adapters_idmo.bus import ManagementBus
from u6g_adapters_idmo.messages import AgentMessage, MessageRefused, domain_party, read_agent

from u6g_registry.relay import Relay, record_topic
from u6g_registry.store import RegistryRefused, Store, Written

logger = logging.getLogger(__name__)

ADMISSION = "admission"
GATE = "activation gate"


def record_id(instance: str, generation: int, seq: int) -> str:
    """The identity of an authority record: one per seq of a generation, the same however often signed."""
    return f"rec-{InstanceName.parse(instance).resource_name}-g{generation}-{seq}"


def dmo_of(entry: RegistryEntry) -> str:
    """The decider of a change the DMO that hosts the instance made."""
    return f"the DMO of {entry.domain}"


class Registry:
    """The registry of one AI/ML domain, the only writer of the entries of the instances it admitted."""

    def __init__(
        self, store: Store, bus: ManagementBus, relay: Relay, issuer: str, clock: Callable[[], float]
    ) -> None:
        self.store = store
        self.bus = bus
        self.relay = relay
        self.issuer = issuer
        self.clock = clock

    def _now(self) -> datetime:
        return datetime.fromtimestamp(self.clock(), UTC)

    async def entry(self, instance: str, generation: int | None = None) -> RegistryEntry | None:
        """The entry of an instance's generation, or of its latest generation where none is named; None where
        the registry holds none."""
        return await self.store.entry(instance, generation)

    async def entries(self, instance: str | None = None) -> list[RegistryEntry]:
        """The entries the registry holds, or the instance's, each generation's."""
        return await self.store.entries(instance)

    async def history(self, instance: str) -> list[AuthorityTransition]:
        """The transitions of an instance's authority state, of every generation, in their order."""
        return await self.store.history(instance)

    async def report(self, entry: RegistryEntry, report: AssuranceReport) -> None:
        """Publishes evaluation's assurance report of the entry's generation on the agent's topic, through the
        relay; RegistryRefused where the registry holds no such generation or it is terminated, and
        BusUnavailable where the bus does not take it."""
        held = await self.store.entry(entry.instance, entry.generation)
        if held is None:
            reason = f"the registry holds no generation {entry.generation} of {entry.instance} to report"
            raise RegistryRefused([reason])
        if held.state == "terminated":
            reason = f"generation {entry.generation} of {entry.instance} is terminated, and has no report"
            raise RegistryRefused([reason])
        await self.relay.report(held, report)

    async def start(self) -> None:
        """Reads the topic of each instance the registry holds a generation of that is not terminated."""
        live = {e.instance for e in await self.store.entries() if e.state != "terminated"}
        for instance in sorted(live):
            await self.bus.subscribe(record_topic(instance), start="earliest")

    async def admit(self, entry: RegistryEntry) -> AuthorityTransition:
        """Records the entry of a generation admission admitted, and reads the agent's topic; RegistryRefused
        with every reason where the entry is not one this registry writes. The entry of a generation held
        under the same grant is the same admission: it is answered with the transition recorded, and the
        agent's topic read, as admission repeats a step it did not finish."""
        held = await self.store.entry(entry.instance, entry.generation)
        if held is not None and held.grant == entry.grant:
            await self.bus.subscribe(record_topic(entry.instance), start="earliest")
            history = await self.store.history(entry.instance)
            admitted = [t for t in history if t.generation == entry.generation and t.decider == ADMISSION]
            return admitted[0]
        reasons = []
        if entry.writer != self.issuer or entry.grant.registry != self.issuer:
            reasons.append(f"the entry is written and granted by {self.issuer}, its registry")
        if entry.state != "admittedNotActive" or entry.seq != 0:
            reasons.append("a generation is admitted admittedNotActive, before any record")
        if rank(entry.ceiling) < rank("monitoringOnly"):
            reasons.append(f"the ceiling {entry.ceiling} lets the instance do nothing")
        if reasons:
            raise RegistryRefused(reasons)
        transition = AuthorityTransition(
            instance=entry.instance,
            generation=entry.generation,
            from_=None,
            to="admittedNotActive",
            cause=f"admitted with the grant {entry.grant.ref}",
            evidence={"grant": entry.grant.ref, "descriptor": entry.descriptor.content_hash},
            decider=ADMISSION,
            at=self._now(),
        )
        await self.store.admit(entry, transition)
        await self.bus.subscribe(record_topic(entry.instance), start="earliest")
        return transition

    async def decide(
        self,
        instance: str,
        generation: int,
        state: str,
        *,
        cause: str,
        evidence: dict[str, Any],
        decider: str,
    ) -> AuthorityTransition:
        """Decides the instance's authority state by an authority record, which the relay publishes on the
        agent's topic; RegistryRefused with every reason where the registry holds no such generation, the
        generation is terminated or retired by a later one that holds authority, or the state is one a record
        does not decide or lies above the ceiling."""
        at, iat = self._now(), self.clock()
        entries = await self.store.entries(instance)
        later = [
            e.generation
            for e in entries
            if e.generation > generation and rank(e.state) > rank("admittedNotActive")
        ]

        def problems(entry: RegistryEntry | None) -> list[str]:
            reasons = []
            if entry is None:
                reasons.append(f"the registry holds no generation {generation} of {instance}")
            elif entry.state == "terminated":
                reasons.append(f"generation {generation} of {instance} is terminated")
            if later:
                reasons.append(
                    f"generation {generation} of {instance} is retired by generation {later[-1]}, which "
                    "holds authority"
                )
            if state not in RECORDED:
                reasons.append(f"{state!r} is no state an authority record decides")
            elif entry is not None and rank(state) > rank(entry.ceiling):
                reasons.append(f"{state} lies above the ceiling {entry.ceiling}")
            return reasons

        found = problems(next((e for e in entries if e.generation == generation), None))
        if found:
            raise RegistryRefused(found)

        def change(entry: RegistryEntry) -> Written:
            reasons = problems(entry)
            if reasons:
                raise RegistryRefused(reasons)
            seq = entry.seq + 1
            claims = AuthorityRecordClaims.model_validate(
                {
                    "iss": self.issuer,
                    "jti": record_id(instance, generation, seq),
                    "sub": instance,
                    "gen": generation,
                    "seq": seq,
                    "state": state,
                    "cause": cause,
                    "iat": iat,
                    "ceiling": entry.ceiling,
                }
            ).model_dump(mode="json", by_alias=True, exclude_none=True)
            transition = AuthorityTransition(
                instance=instance,
                generation=generation,
                from_=entry.state,
                to=state,
                cause=cause,
                evidence=evidence,
                decider=decider,
                record=seq,
                at=at,
            )
            return Written(entry.model_copy(update={"state": state, "seq": seq}), transition, claims)

        written = await self.store.change(instance, generation, change)
        self.relay.wake()
        return written.transition

    async def received(self, topic: str, message: BusMessage) -> None:
        """Handles a message of an agent's topic the registry reads; the others are left."""
        if message.message_type == "ActivationGateResult":
            await self._gate(message)
        elif message.message_type == "AuthorityStateChange":
            await self._state_change(message)
        elif message.message_type == "AgentTermination":
            await self._termination(message)
        elif message.message_type == "AgentInstantiationStatus":
            await self._raised(message)

    async def _read[P: BaseModel](
        self, message: BusMessage, model: type[P]
    ) -> tuple[AgentMessage[P], RegistryEntry] | None:
        """The message and the entry it concerns, where it is addressed to this registry and holds; None, and
        logged with every reason where it does not hold."""
        try:
            found = read_agent(message, model, self._now())
        except MessageRefused as err:
            logger.warning("a %s is left: %s", message.message_type, "; ".join(err.problems))
            return None
        envelope = found.envelope
        if envelope.recipient != domain_party(self.issuer):
            return None
        instance, generation = envelope.agent_instance_id or "", envelope.generation
        entry = None if generation is None else await self.store.entry(instance, generation)
        if entry is None:
            reasons = [f"the registry holds no generation {generation} of {instance!r}"]
        else:
            reasons = []
            if envelope.sender != domain_party(entry.domain):
                reasons.append(f"it comes from {envelope.sender.id}, where {entry.domain} hosts {instance}")
        if entry is None or reasons:
            logger.warning("a %s is left: %s", model.__name__, "; ".join(reasons))
            return None
        return found, entry

    async def _gate(self, message: BusMessage) -> None:
        read = await self._read(message, ActivationGateResult)
        if read is None:
            return
        found, entry = read
        result = found.payload
        if result.outcome == "failed":
            logger.info(
                "the gate %s of %s failed at %s; the instance stays admitted but not active",
                result.gate,
                entry.instance,
                result.failed_check,
            )
            return
        if entry.state != "admittedNotActive":
            logger.info(
                "the gate %s of %s is left: the instance is %s", result.gate, entry.instance, entry.state
            )
            return
        evidence = {
            "gate": result.gate,
            "outcome": result.outcome,
            "checks": [c.model_dump(mode="json", by_alias=True, exclude_none=True) for c in result.checks],
        }
        try:
            await self.decide(
                entry.instance,
                entry.generation,
                result.state,
                cause=f"the activation gate {result.gate}: {result.outcome}",
                evidence=evidence,
                decider=GATE,
            )
        except RegistryRefused as err:
            logger.warning("the gate %s of %s decides nothing: %s", result.gate, entry.instance, err)

    async def _state_change(self, message: BusMessage) -> None:
        read = await self._read(message, AuthorityStateChange)
        if read is None:
            return
        found, entry = read
        change = found.payload
        if change.to == entry.state or entry.state == "terminated":
            return
        if rank(change.to) > rank(entry.state):
            logger.warning(
                "%s reports %s raised to %s, which no record of %s decided; it is left",
                dmo_of(entry),
                entry.instance,
                change.to,
                self.issuer,
            )
            return

        def lowered(held: RegistryEntry) -> Written:
            if rank(change.to) >= rank(held.state):
                raise RegistryRefused([f"{change.to} lowers nothing of {held.state}"])
            transition = AuthorityTransition(
                instance=held.instance,
                generation=held.generation,
                from_=held.state,
                to=change.to,
                cause=change.cause,
                evidence={"copyVersion": change.version, "copyFrom": change.from_},
                decider=dmo_of(held),
                at=change.at,
            )
            return Written(held.model_copy(update={"state": change.to}), transition, None)

        try:
            await self.store.change(entry.instance, entry.generation, lowered)
        except RegistryRefused as err:
            logger.info("the lowering of %s to %s is recorded already: %s", entry.instance, change.to, err)

    async def _raised(self, message: BusMessage) -> None:
        """AgentInstantiationStatus naming the operation of a generation the DMO raised, for a restart or a
        move of the generation it replaces ([FW] 3.11): the registry takes the generation beside the one it
        replaces, under the same grant, admitted but not active, so that its gate decides its first state and
        that record is the handover's switch ([FW] 9.6.1). It takes it where the DMO that hosts the instance
        raised it above every generation held, replacing the newest in service; any other status is left."""
        try:
            found = read_agent(message, AgentInstantiationStatus, self._now())
        except MessageRefused as err:
            logger.warning("a %s is left: %s", message.message_type, "; ".join(err.problems))
            return
        envelope, status = found.envelope, found.payload
        operation = status.operation
        if operation is None or envelope.recipient != domain_party(self.issuer):
            return
        instance, generation = envelope.agent_instance_id or "", envelope.generation
        entries = await self.store.entries(instance)
        if generation is None or any(e.generation == generation for e in entries):
            return  # taken already, the status read again
        replaced = next((e for e in entries if e.generation == operation.replaces), None)
        live = [e for e in entries if e.state != "terminated"]
        if replaced is None:
            reasons = [f"the registry holds no generation {operation.replaces} of {instance!r}"]
        else:
            reasons = []
            if envelope.sender != domain_party(replaced.domain):
                reasons.append(
                    f"it comes from {envelope.sender.id}, where {replaced.domain} hosts {instance}"
                )
            if replaced.state == "terminated":
                reasons.append(f"generation {operation.replaces} of {instance} is terminated")
            elif live[-1].generation != replaced.generation:
                standing = live[-1].generation
                reasons.append(
                    f"generation {standing} of {instance} stands beside generation {replaced.generation}"
                )
            if generation <= entries[-1].generation:
                reasons.append(
                    f"generation {generation} lies at or below generation {entries[-1].generation}"
                )
        if reasons or replaced is None:
            logger.warning(
                "the raised generation %s of %s is left: %s", generation, instance, "; ".join(reasons)
            )
            return
        at = self._now()
        entry = replaced.model_copy(
            update={"generation": generation, "state": "admittedNotActive", "seq": 0, "admitted": at}
        )
        transition = AuthorityTransition(
            instance=instance,
            generation=generation,
            from_=None,
            to="admittedNotActive",
            cause=(
                f"{dmo_of(replaced)} raised generation {generation} for a {operation.kind} of generation "
                f"{operation.replaces}: {operation.cause}"
            ),
            evidence={"operation": operation.model_dump(mode="json", by_alias=True)},
            decider=dmo_of(replaced),
            at=at,
        )
        try:
            await self.store.admit(entry, transition)
        except RegistryRefused as err:
            logger.info("the raised generation %d of %s is held already: %s", generation, instance, err)

    async def _termination(self, message: BusMessage) -> None:
        read = await self._read(message, AgentTermination)
        if read is None:
            return
        found, entry = read
        answer = found.payload
        if entry.state == "terminated" or (answer.domains or {}).get(entry.domain) != "deactivated":
            return

        def ended(held: RegistryEntry) -> Written:
            if held.state == "terminated":
                raise RegistryRefused(
                    [f"generation {held.generation} of {held.instance} is terminated already"]
                )
            transition = AuthorityTransition(
                instance=held.instance,
                generation=held.generation,
                from_=held.state,
                to="terminated",
                cause=f"{dmo_of(held)} deactivated the instance",
                evidence=answer.model_dump(mode="json", by_alias=True, exclude_none=True),
                decider=dmo_of(held),
                at=self._now(),
            )
            return Written(held.model_copy(update={"state": "terminated"}), transition, None)

        try:
            await self.store.change(entry.instance, entry.generation, ended)
        except RegistryRefused as err:
            logger.info("the termination of %s is recorded already: %s", entry.instance, err)
            return
        if all(e.state == "terminated" for e in await self.store.entries(entry.instance)):
            await self.bus.unsubscribe(record_topic(entry.instance))
