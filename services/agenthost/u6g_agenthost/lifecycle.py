"""Requests to start and stop an agent, arriving over the service-based management bus (specification Sections
14.1, 17.6 and 19), on the IDMO's topics and in the structure of its reference implementation
(u6g_adapters_idmo):

- AgentFeasibilityRequest, from one of the domain's AI/ML domains or from the IDMO, on the domain's down
  topic: the agent host assigns the instance its identity and first generation, as the DMO does when it
  realizes an agent ([FW] 9.1), the identity's local part derived from the sender and the request it names
  (InstanceName.assigned), so that the same request is answered for the same instance; it answers with
  AgentFeasibilityResponse on the domain's up topic, the envelope naming the instance and generation under
  the request's correlation (u6g_agenthost.feasibility), and the placement a feasible answer fixes is the one
  the instantiation of the generation takes (AnsweredPlacements). A feasibility request under a new key is
  answered anew. A replacement's request, a new descriptor version or a change of objective, scope or
  service tree ([FW] 9.6), names the generation of the instance it replaces, the newest the agent host holds,
  in service, of the same descriptor, from the AI/ML domain that admitted it: the answer assigns the
  instance's next generation, above every generation the agent host assigned it, a replacement's that failed
  included, and that generation is realized beside the incumbent ([FW] 9.6.1).
- AgentInstantiationRequest, from the AI/ML domain that admitted the agent or from the IDMO, on the domain's
  down topic, for an instance and generation the agent host assigned in a feasibility answer to the same
  sender, whose grant answers the request that answer was given to: the agent host realizes the generation
  (u6g_agenthost.realization) and reports each step as
  AgentInstantiationStatus on the agent's topic, the steps before the topic opened once it has, and the
  resolved configuration on completion; the activation gate then runs (u6g_agenthost.gate), and its result
  is published as ActivationGateResult on the agent's topic. An instantiation that ends without an instance
  has its topic closed with everything else, and is answered on the domain's up topic with its diagnosis.
- AgentTermination, from the instantiation's requester or the agent's owning AI/ML domain, on the agent's
  topic: the agent host terminates the generation and answers with AgentTermination, the domain's
  confirmation of deactivation, the transactions left unresolved and whether every entry closed; the
  AgentInstance then goes, and the operator finishes what the termination left (u6g_agenthost.operator).
- AuthorityRecord, from the registry of the AI/ML domain that admitted the agent, on the agent's topic: the
  signed authority record its relay publishes once (Sections 15.2 and 16.2), which the enforced copy applies
  (u6g_agenthost.copies). Nothing answers it: a change it makes is published as AuthorityStateChange, the same
  record again changes nothing, and a record that does not hold changes nothing and is logged with every
  reason. A record that grants a replacement authority while the generation it replaces is in service is the
  handover's switch ([FW] 9.6.1, Section 19.6), refused until the replacement's gate has passed: once the
  record holds, and ahead of the replacement's change, the incumbent turns Terminating, so that no record
  raises it again, its copy is suspended and its generation retired at the fabric, which puts the
  replacement's registration in force; the replacement's first state then applies, and the incumbent is
  terminated, its open transactions finished or rolled back as termination has them.
- A restart of a generation in service, which a runtime asks after overruns in a row (LOGIC_RESTARTED on the
  AuthorityService): the agent host raises the instance's next generation, above every one it assigned it,
  with the incumbent's descriptor, grant, values and model endpoints and a placement it answers for it,
  registers it at the fabric beside the incumbent, and realizes and gates it beside the incumbent, its first
  status naming the restart so that the admitting AI/ML domain's registry takes it ([FW] 3.11, 9.6.1). The
  registry's first record granting it authority is the handover's switch; a new generation that fails ends,
  its generation retired and its end confirmed on the agent's topic, and the incumbent keeps its authority.
- Every termination, requested over the bus or not, and every change of an instance's authority state are
  published on the agent's topic (AgentTermination, AuthorityStateChange; Section 19.8).

Each request is answered once (Section 19.1). The answer owed to a request is kept from the request's
acceptance as the ConfigMap ans-<resource name>-g<generation>-<operation>, with the request's identity, key
and sender, the last message of its exchange, and the answer once given. A request that repeats the key is
given the earlier answer, or nothing while the answer is owed; one for the same instance, generation and
operation under another key is refused, unless the earlier instantiation ended without an instance, which a
new one may then attempt. Every message of an exchange carries the request's correlation identifier and key,
and as causation the message before it. A request is refused with every problem found where its envelope or
payload does not hold, where its sender may not ask it, or where its generation is not the instance's
(GEN-STALE for an older one); a refusal is not kept, so a repeat of it is examined again, and changes nothing
either."""

import asyncio
import json
import logging
from collections.abc import Callable, Coroutine, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel
from u6g.authority.states import LADDER, rank
from u6g.generated.bus.activation_gate_result_schema import ActivationGateResult
from u6g.generated.bus.agent_feasibility_request_schema import AgentFeasibilityRequest
from u6g.generated.bus.agent_feasibility_response_schema import AgentFeasibilityResponse
from u6g.generated.bus.agent_instantiation_request_schema import AgentInstantiationRequest
from u6g.generated.bus.agent_instantiation_status_schema import AgentInstantiationStatus
from u6g.generated.bus.agent_termination_schema import AgentTermination
from u6g.generated.bus.authority_record_schema import AuthorityRecord
from u6g.generated.bus.authority_state_change_schema import AuthorityStateChange
from u6g.generated.bus.envelope_schema import BusEnvelope, BusParty
from u6g.generated.bus.message_schema import BusMessage
from u6g.jws import SignatureRefused, claims_of
from u6g.names import InstanceName
from u6g_adapters_idmo import topics
from u6g_adapters_idmo.bus import BusUnavailable, ManagementBus
from u6g_adapters_idmo.messages import (
    MessageRefused,
    agent_message,
    domain_party,
    idempotency_key,
    message_id_of,
    read_agent,
    request_correlation,
    request_key,
    request_of_key,
)

from u6g_agenthost import feasibility, objects
from u6g_agenthost.configuration import Placement
from u6g_agenthost.copies import CopyRefused
from u6g_agenthost.gate import GateRefused, GateRunner
from u6g_agenthost.operator import REALIZED, STOPPED, AgentHost, phase_of
from u6g_agenthost.ports import Cluster, Descriptors, Placements
from u6g_agenthost.realization import (
    IN_SERVICE,
    RUNNING,
    STEPS,
    RealizationFailed,
    Request,
    TerminationIncomplete,
)
from u6g_agenthost.record import record_id

type Operation = Literal["instantiate", "terminate", "feasibility"]
INSTANTIATE: Operation = "instantiate"
TERMINATE: Operation = "terminate"
FEASIBILITY: Operation = "feasibility"
RESTART = "restart"
"""The procedure that raises an instance's next generation for a restart of its running one ([FW] 3.11)."""
ACCEPTED, ANSWERED = "accepted", "answered"
ANSWER_OF = "agents.unity6g.io/answer-of"
"""The label of an answer's ConfigMap: the resource name of the instance it concerns."""
OPERATION = "agents.unity6g.io/operation"
STATE = "agents.unity6g.io/answer"
"""The label of an answer's ConfigMap: accepted while the answer is owed, answered once it is given."""
EARLY = STEPS[: STEPS.index("topicOpened")]
"""The steps completed before the agent's topic opens, reported once it has."""

logger = logging.getLogger(__name__)


@dataclass
class Answer:
    """The answer owed to one request, or given: the instance, generation and operation it concerns, the
    request's key, identity and sender, the identity of the exchange's last message, and the answer with the
    topic it went on, once given (None while owed, and for a termination concluded after its topic went)."""

    instance: str
    generation: int
    operation: Operation
    key: str
    request: str
    requester: BusParty
    state: str
    last: str
    message: dict[str, Any] | None
    topic: str | None

    def to_json(self) -> dict[str, Any]:
        return {
            "instance": self.instance,
            "generation": self.generation,
            "operation": self.operation,
            "key": self.key,
            "request": self.request,
            "requester": self.requester.model_dump(),
            "state": self.state,
            "last": self.last,
            "message": self.message,
            "topic": self.topic,
        }

    @classmethod
    def from_json(cls, found: Mapping[str, Any]) -> "Answer":
        operation = found["operation"]
        if operation not in (INSTANTIATE, TERMINATE, FEASIBILITY):
            raise ValueError(f"an answer of the operation {operation!r}")
        return cls(
            instance=str(found["instance"]),
            generation=int(found["generation"]),
            operation=operation,
            key=str(found["key"]),
            request=str(found["request"]),
            requester=BusParty.model_validate(found["requester"]),
            state=str(found["state"]),
            last=str(found["last"]),
            message=found["message"],
            topic=found["topic"],
        )


def correlation_of_answer(answer: Answer) -> str | None:
    """The correlation of a feasibility answer, its request's, which its key names; None for an answer of
    another operation, which its instance and generation correlate."""
    asked = request_of_key(answer.key) if answer.operation == FEASIBILITY else None
    return None if asked is None else request_correlation(*asked)


class Answers:
    """The answers owed and given, as ConfigMaps in the agents' namespace."""

    def __init__(self, cluster: Cluster, namespace: str) -> None:
        self.cluster = cluster
        self.namespace = namespace

    @staticmethod
    def name_of(instance: InstanceName, generation: int, operation: Operation) -> str:
        return f"ans-{instance.resource_name}-g{generation}-{operation}"

    async def get(self, instance: InstanceName, generation: int, operation: Operation) -> Answer | None:
        found = await self.cluster.get(
            "ConfigMap", self.namespace, self.name_of(instance, generation, operation)
        )
        return None if found is None else Answer.from_json(json.loads(found["data"]["answer.json"]))

    async def put(self, answer: Answer) -> None:
        instance = InstanceName.parse(answer.instance)
        labels = {
            **objects.MANAGED,
            ANSWER_OF: instance.resource_name,
            objects.GENERATION: str(answer.generation),
            OPERATION: answer.operation,
            STATE: answer.state,
        }
        await self.cluster.apply(
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": objects.metadata(
                    self.name_of(instance, answer.generation, answer.operation), self.namespace, labels
                ),
                "data": {"answer.json": json.dumps(answer.to_json(), sort_keys=True, separators=(",", ":"))},
            }
        )

    async def of(self, instance: InstanceName) -> list[Answer]:
        """Every answer kept of the instance, owed or given, of each generation and operation."""
        found = await self.cluster.labelled({ANSWER_OF: instance.resource_name})
        return [
            Answer.from_json(json.loads(o["data"]["answer.json"]))
            for o in found
            if o["kind"] == "ConfigMap" and o["metadata"]["namespace"] == self.namespace
        ]

    async def accepted(self) -> list[Answer]:
        """The answers still owed."""
        found = await self.cluster.labelled({STATE: ACCEPTED})
        return [
            Answer.from_json(json.loads(o["data"]["answer.json"]))
            for o in found
            if o["kind"] == "ConfigMap" and o["metadata"]["namespace"] == self.namespace
        ]


class AnsweredPlacements:
    """The placements the agent host's own feasibility answers fixed (u6g_agenthost.ports.Placements): a
    generation's is the one its kept answer fixed, none where that answer refused the agent or none was
    given."""

    def __init__(self, answers: Answers) -> None:
        self.answers = answers

    async def fixed(self, instance: str, generation: int) -> Placement | None:
        found = await self.answers.get(InstanceName.parse(instance), generation, FEASIBILITY)
        if found is None or found.state != ANSWERED or found.message is None:
            return None
        payload = (found.message.get("payload") or {}).get("payload") or {}
        return feasibility.placement_of(AgentFeasibilityResponse.model_validate(payload))


class BusReports:
    """The reports of the procedures (u6g_agenthost.ports.Reports) on the bus, as the domain the IDMO
    registered as domain_id: each as the answer owed to the request it concerns, or published to the
    instance's requester where the instance's procedure was not requested over the bus. The agent's topic is
    read from the moment it opens until the instance's last generation ends, every generation sharing it. A
    progress report or an authority change that the bus does not take is left out; an answer that it does not
    take stays owed, and is given when the request is repeated or the agent host starts again."""

    def __init__(
        self,
        bus: ManagementBus,
        answers: Answers,
        *,
        domain_id: str,
        site_domain: str,
        clock: Callable[[], float],
    ) -> None:
        self.bus = bus
        self.answers = answers
        self.domain_id = domain_id
        self.site_domain = site_domain
        self.clock = clock
        self.party = domain_party(domain_id)
        self._early: dict[tuple[str, int], list[tuple[str, Mapping[str, Any] | None]]] = {}

    def now(self) -> datetime:
        return datetime.fromtimestamp(self.clock(), UTC)

    async def send(self, answer: Answer, topic: str, payload: BaseModel, *, final: bool) -> None:
        """Publishes the next message of the request's exchange, the answer where final, and keeps it."""
        message = agent_message(
            payload,
            domain_id=self.domain_id,
            sender=self.party,
            recipient=answer.requester,
            instance=answer.instance,
            generation=answer.generation,
            key=answer.key,
            causation_id=answer.last,
            now=self.now(),
            correlation=correlation_of_answer(answer),
        )
        await self.bus.publish(topic, message)
        answer.last = message_id_of(message)
        if final:
            answer.state, answer.message, answer.topic = ANSWERED, message.model_dump(), topic
        await self.answers.put(answer)

    async def notify(
        self, instance: InstanceName, generation: int, payload: BaseModel, operation: str, *, required: bool
    ) -> None:
        """Publishes on the agent's topic, to the requester of its instantiation, a message no request asked
        for, following the instantiation's last message. One the bus does not take raises BusUnavailable where
        required, and is left out otherwise."""
        instantiated = await self.answers.get(instance, generation, INSTANTIATE)
        if instantiated is None:
            logger.warning("%s of %s has no requester on the bus", type(payload).__name__, instance)
            return
        message = agent_message(
            payload,
            domain_id=self.domain_id,
            sender=self.party,
            recipient=instantiated.requester,
            instance=str(instance),
            generation=generation,
            key=idempotency_key(str(instance), generation, self.domain_id, operation),
            causation_id=instantiated.last,
            now=self.now(),
        )
        try:
            await self.bus.publish(topics.agent(instance.resource_name), message)
        except BusUnavailable as err:
            if required:
                raise
            logger.warning("%s of %s was not published: %s", type(payload).__name__, instance, err)
            return
        instantiated.last = message_id_of(message)
        await self.answers.put(instantiated)

    async def progress(
        self, instance: str, generation: int, step: str, operation: Mapping[str, Any] | None = None
    ) -> None:
        if step in EARLY:
            self._early.setdefault((instance, generation), []).append((step, operation))
            return
        steps = [*self._early.pop((instance, generation), []), (step, operation)]
        name = InstanceName.parse(instance)
        topic = topics.agent(name.resource_name)
        if step == "topicOpened":
            await self.bus.subscribe(topic, start="earliest")
        answer = await self.answers.get(name, generation, INSTANTIATE)
        if answer is None or answer.state != ACCEPTED:
            return
        try:
            for done, raised in steps:
                found: dict[str, Any] = {"state": "inProgress", "step": done}
                if raised is not None:  # the first status of a generation the DMO raised ([FW] 3.11)
                    found["operation"] = {k: raised[k] for k in ("kind", "replaces", "cause")}
                status = AgentInstantiationStatus.model_validate(found)
                await self.send(answer, topic, status, final=False)
        except BusUnavailable as err:
            logger.warning("the progress of %s was not published: %s", instance, err)

    async def realized(self, instance: str, generation: int, record: Mapping[str, Any]) -> None:
        name = InstanceName.parse(instance)
        answer = await self.answers.get(name, generation, INSTANTIATE)
        if answer is not None and answer.state == ACCEPTED:
            await self.answer_realized(answer, record)

    async def answer_realized(self, answer: Answer, record: Mapping[str, Any]) -> None:
        status = AgentInstantiationStatus.model_validate(
            {"state": "realized", "resolvedConfiguration": dict(record)}
        )
        topic = topics.agent(InstanceName.parse(answer.instance).resource_name)
        await self.send(answer, topic, status, final=True)

    async def failed(self, instance: str, generation: int, diagnosis: Sequence[str]) -> None:
        self._early.pop((instance, generation), None)
        name = InstanceName.parse(instance)
        if not await self._beside(name, generation):
            await self.bus.unsubscribe(topics.agent(name.resource_name))
        answer = await self.answers.get(name, generation, INSTANTIATE)
        if answer is not None and answer.state == ACCEPTED:
            await self.answer_failed(answer, diagnosis)

    async def answer_failed(self, answer: Answer, diagnosis: Sequence[str]) -> None:
        """The instantiation's end without an instance, on the domain's up topic: the agent's topic closed
        with everything the realization created."""
        found = list(diagnosis) or [
            f"the realization of generation {answer.generation} ended without a cause"
        ]
        status = AgentInstantiationStatus.model_validate({"state": "failed", "diagnosis": found})
        await self.send(answer, topics.domain_up(self.domain_id), status, final=True)

    async def terminated(self, instance: str, generation: int, confirmation: Mapping[str, Any]) -> None:
        name = InstanceName.parse(instance)
        payload = AgentTermination.model_validate(
            {
                "domains": {
                    self.domain_id if domain == self.site_domain else domain: state
                    for domain, state in confirmation["domains"].items()
                },
                "unresolved": list(confirmation["unresolved"]),
                "complete": bool(confirmation["complete"]),
            }
        )
        answer = await self.answers.get(name, generation, TERMINATE)
        if answer is not None and answer.state == ACCEPTED:
            await self.send(answer, topics.agent(name.resource_name), payload, final=True)
        else:
            await self.notify(name, generation, payload, TERMINATE, required=True)
        if payload.complete and not await self._beside(name, generation):
            await self.bus.unsubscribe(topics.agent(name.resource_name))

    async def _beside(self, instance: InstanceName, generation: int) -> bool:
        """Whether the agent host holds another generation of the instance, which shares its topic: the
        replacement of an incumbent ending at the switch, or the incumbent of a replacement that failed."""
        for held in await self.answers.cluster.listed("AgentInstance", self.answers.namespace):
            labels = held["metadata"].get("labels") or {}
            if (
                labels.get(objects.INSTANCE) == instance.resource_name
                and int(held["spec"]["generation"]) != generation
            ):
                return True
        return False

    async def authority_changed(self, instance: str, generation: int, change: Mapping[str, Any]) -> None:
        payload = AuthorityStateChange.model_validate(dict(change))
        operation = f"authority-{change['version']}"
        await self.notify(InstanceName.parse(instance), generation, payload, operation, required=False)

    async def gate_result(self, instance: str, generation: int, result: Mapping[str, Any]) -> None:
        payload = ActivationGateResult.model_validate(dict(result))
        operation = f"gate-{result['gate']}"
        await self.notify(InstanceName.parse(instance), generation, payload, operation, required=True)


class Lifecycle:
    """The agent host's endpoint on the bus for the requests to start and stop an agent, as the domain the
    IDMO registered as domain_id, reading the domain's down topic and the topics of the instances it holds."""

    def __init__(
        self,
        agent_host: AgentHost,
        reports: BusReports,
        descriptors: Descriptors,
        placements: Placements,
        facts: feasibility.Facts,
        gate: GateRunner,
    ) -> None:
        self.agent_host = agent_host
        self.reports = reports
        self.descriptors = descriptors
        self.placements = placements
        self.facts = facts
        self.gate = gate
        self._running: set[tuple[str, int, str]] = set()
        self._tasks: set[asyncio.Task[Any]] = set()

    @property
    def bus(self) -> ManagementBus:
        return self.reports.bus

    @property
    def answers(self) -> Answers:
        return self.reports.answers

    @property
    def party(self) -> BusParty:
        return self.reports.party

    @property
    def down(self) -> str:
        return topics.domain_down(self.reports.domain_id)

    @property
    def cluster(self) -> Cluster:
        return self.agent_host.host.cluster

    @property
    def namespace(self) -> str:
        return self.agent_host.namespace

    async def start(self) -> None:
        """Reads the domain's down topic from its next request, and each held instance's topic from where it
        was left; then gives each answer still owed by a procedure that stopped with the agent host."""
        await self.bus.subscribe(self.down, start="latest")
        held = await self.cluster.labelled(objects.MANAGED)
        followed: set[str] = set()
        for found in held:
            if found["kind"] == "AgentInstance" and phase_of(found) not in ("Terminated", "Failed"):
                resource = InstanceName.parse(str(found["spec"]["instance"])).resource_name
                if resource not in followed:
                    followed.add(resource)
                    await self.bus.subscribe(topics.agent(resource), start="earliest")
        for answer in await self.answers.accepted():
            await self.conclude(answer)

    async def stop(self) -> None:
        """Stops the procedures started from the bus, as the agent host's end does: the answer each owes is
        given when the agent host starts again."""
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    @property
    def busy(self) -> bool:
        """Whether a procedure started from the bus runs."""
        return any(not task.done() for task in self._tasks)

    async def settled(self) -> None:
        """Returns once no procedure started from the bus runs."""
        while running := {task for task in self._tasks if not task.done()}:
            await asyncio.wait(running)

    async def received(self, topic: str, message: BusMessage) -> None:
        """The handler of the bus's records: the requests the agent host answers, every other message left."""
        if topic == self.down and message.message_type == AgentFeasibilityRequest.__name__:
            if message.domain_id in (None, self.reports.domain_id):  # as the reference adapter
                await self._feasibility(message)
        elif topic == self.down and message.message_type == AgentInstantiationRequest.__name__:
            if message.domain_id in (None, self.reports.domain_id):
                await self._instantiation(message)
        elif message.message_type == AgentTermination.__name__:
            resource = topics.agent_resource(topic)
            if resource is not None:
                await self._termination(resource, message)
        elif message.message_type == AuthorityRecord.__name__:
            resource = topics.agent_resource(topic)
            if resource is not None:
                await self._record(resource, message)

    def _addressed(self, envelope: BusEnvelope) -> bool:
        return envelope.recipient == self.party and envelope.sender != self.party

    async def _admission(
        self,
        request: AgentInstantiationRequest,
        descriptor: Mapping[str, Any],
        sender: BusParty,
        instance: InstanceName,
        generation: int,
        problems: list[str],
    ) -> str | None:
        """The admission request the grant answers, where the instance is the one the agent host assigns
        that request of the sender ([FW] 9.1), or the generation the one its feasibility answer to that
        request of the sender assigned a replacement ([FW] 9.6.1); None with the problem added otherwise. The
        grant's signature is verified as the realization begins."""
        try:
            answered = claims_of(request.grant.signature).get("sub")
        except SignatureRefused as err:
            problems += err.reasons
            return None
        identity = (descriptor.get("identity") or {}).get("id")
        if not isinstance(answered, str) or not isinstance(identity, str):
            if descriptor:
                problems.append("the grant names no request, or the descriptor no identity")
            return None
        try:
            assigned = InstanceName.assigned(instance.domain, identity, sender.id, answered)
        except ValueError as err:
            problems.append(str(err))
            return None
        kept = await self.answers.get(instance, generation, FEASIBILITY)
        if kept is not None:  # the generation the feasibility answer to a request of the sender assigned
            asked = request_of_key(kept.key)
            if asked == (sender.id, answered):
                return answered
            named = asked[1] if asked else kept.key
            problems.append(
                f"generation {generation} of {instance} answers the request {named}, and the grant the "
                f"request {answered} of {sender.id}"
            )
            return None
        if assigned != instance or instance.domain != self.agent_host.host.site.domain:
            problems.append(
                f"{instance} is not the instance this domain assigns the request {answered} of {sender.id}"
            )
            return None
        return answered

    async def _feasibility(self, message: BusMessage) -> None:
        """AgentFeasibilityRequest: answered on the domain's up topic once per key, the answer kept, and the
        placement it fixes the one the instantiation of the generation takes; a request under a new key is
        answered anew."""
        try:
            received = read_agent(message, AgentFeasibilityRequest, self.reports.now())
        except MessageRefused as refused:
            if refused.envelope is not None and self._addressed(refused.envelope):
                refusal = {"feasible": False, "diagnosis": refused.problems}
                await self._refuse(
                    refused.envelope, FEASIBILITY, AgentFeasibilityResponse.model_validate(refusal)
                )
            return
        envelope, request = received.envelope, received.payload
        if not self._addressed(envelope):
            return
        problems = []
        sender = envelope.sender
        if not (
            sender.kind == "idmo" or (sender.kind == "domain" and sender.id in self.agent_host.host.keys)
        ):
            problems.append(f"the {sender.kind} {sender.id} is no AI/ML domain of this domain, nor the IDMO")
        key = request_key(sender.id, request.request, self.reports.domain_id)
        if envelope.idempotency_key != key:
            problems.append(f"the key of the request {request.request} is {key}")
        if envelope.correlation_id != request_correlation(sender.id, request.request):
            problems.append(
                f"the correlationId of the request {request.request} is "
                f"{request_correlation(sender.id, request.request)}"
            )
        descriptor: dict[str, Any] = {}
        try:
            descriptor = await self.descriptors.fetch(request.descriptor_ref)
        except LookupError as err:
            problems.append(f"{feasibility.CODE}: the descriptor {request.descriptor_ref}: {err}")
        identity = (descriptor.get("identity") or {}).get("id")
        if descriptor and not isinstance(identity, str):
            problems.append(f"{feasibility.CODE}: the descriptor {request.descriptor_ref} names no identity")
        if problems or not isinstance(identity, str):
            refusal = {"feasible": False, "diagnosis": problems}
            await self._refuse(envelope, FEASIBILITY, AgentFeasibilityResponse.model_validate(refusal))
            return
        site = self.agent_host.host.site
        try:
            if request.replaces is None:
                instance, generation = (
                    InstanceName.assigned(site.domain, identity, sender.id, request.request),
                    1,
                )
            else:  # a replacement, the instance's next generation ([FW] 9.6.1)
                instance = InstanceName.parse(request.replaces.instance)
                generation = await self._next(instance, request.replaces.generation, envelope.idempotency_key)
        except ValueError as err:
            refusal = {"feasible": False, "diagnosis": [f"{feasibility.CODE}: {err}"]}
            await self._refuse(envelope, FEASIBILITY, AgentFeasibilityResponse.model_validate(refusal))
            return
        known = await self.answers.get(instance, generation, FEASIBILITY)
        if known is not None and known.key == envelope.idempotency_key:
            await self._repeated(known, envelope)
            return
        if request.replaces is not None:
            problems = await self._replacement(instance, request.replaces.generation, identity, sender)
            if problems:
                refusal = {"feasible": False, "diagnosis": problems}
                await self._refuse(envelope, FEASIBILITY, AgentFeasibilityResponse.model_validate(refusal))
                return
        current = await self.newest(instance)
        if current is not None and int(current["spec"]["generation"]) > generation:
            stale = (
                f"GEN-STALE: generation {generation} of {instance} is older than its generation "
                f"{current['spec']['generation']}"
            )
            refusal = {"feasible": False, "diagnosis": [stale]}
            await self._refuse(envelope, FEASIBILITY, AgentFeasibilityResponse.model_validate(refusal))
            return
        host = self.agent_host.host
        response, _ = feasibility.answer(
            descriptor, request.values, instance, generation, host.catalog, host.site, self.facts
        )
        answer = self._accepted(envelope, instance, generation, FEASIBILITY)
        await self.reports.send(answer, topics.domain_up(self.reports.domain_id), response, final=True)

    async def _next(self, instance: InstanceName, replaced: int, key: str | None) -> int:
        """The generation a replacement's feasibility request, or a restart, is answered for: the one the
        request's key was answered for already, or the next above every generation the agent host assigned the
        instance, so that the generation of a replacement that failed, retired at the fabric, is assigned no
        more ([FW] 3.11)."""
        kept = await self.answers.of(instance)
        for answer in kept:
            if key is not None and answer.operation == FEASIBILITY and answer.key == key:
                return answer.generation
        assigned = [replaced, *(answer.generation for answer in kept)]
        newest = await self.newest(instance)
        if newest is not None:
            assigned.append(int(newest["spec"]["generation"]))
        return max(assigned) + 1

    def restart_asked(self, instance: str, generation: int, cause: str) -> None:
        """A runtime's ask to restart its logic: the restart of the generation runs apart from the caller,
        once at a time ([FW] 3.11)."""
        try:
            name = InstanceName.parse(instance)
        except ValueError as err:
            logger.warning("a restart of %r is left: %s", instance, err)
            return
        if (str(name), generation, RESTART) not in self._running:
            self._spawn(name, generation, RESTART, self.restart(name, generation, cause))

    async def restart(self, instance: InstanceName, generation: int, cause: str) -> int | None:
        """[FW] 3.11, 9.6.1: a restart raises the instance's next generation, above every generation the agent
        host assigned it, and realizes it beside the running one through the handover of a replacement. The
        new generation takes a placement the agent host answers for it, the incumbent's descriptor, grant,
        values and model endpoints, and a registration at the fabric beside the incumbent's; its first status
        names the restart, so that the registry takes it, and its gate runs. The registry's first record
        granting it authority is the switch; a new generation that fails ends, its generation retired, and the
        incumbent keeps its authority. The generation raised, None where the restart is left."""
        held, newest = await self.held(instance, generation), await self.newest(instance)
        incumbent = await self.answers.get(instance, generation, INSTANTIATE)
        problems = []
        if held is None:
            problems.append(f"the domain holds no generation {generation} of {instance}")
        else:
            gated = ((held.get("status") or {}).get("gate") or {}).get("outcome")
            if phase_of(held) not in IN_SERVICE or held["metadata"].get("deletionTimestamp"):
                problems.append(f"generation {generation} of {instance} is {phase_of(held)}")
            elif gated is None:
                problems.append(f"generation {generation} of {instance} has not run its gate")
            if newest is not None and int(newest["spec"]["generation"]) != generation:
                problems.append(f"generation {newest['spec']['generation']} of {instance} stands beside it")
            if held["spec"]["owner"]["kind"] != "local":
                problems.append(f"{instance} is a global agent, whose owning AI/ML domain restarts it")
            if "endpoints" not in held["spec"]:
                problems.append(f"generation {generation} of {instance} names no model endpoints")
        if incumbent is None:
            problems.append(f"generation {generation} of {instance} has no requester on the bus")
        if problems or held is None or incumbent is None:
            logger.warning("the restart of generation %d of %s is left: %s", generation, instance, problems)
            return None
        spec, host = held["spec"], self.agent_host.host
        try:
            descriptor = await self.descriptors.fetch(spec["descriptor"]["ref"])
        except LookupError as err:
            logger.warning("the restart of generation %d of %s is left: %s", generation, instance, err)
            return None
        assigned = await self._next(instance, generation, None)
        ref = f"op-{instance.resource_name}-g{assigned}-{RESTART}"
        key = idempotency_key(str(instance), assigned, self.reports.domain_id, RESTART)
        response, _ = feasibility.answer(
            descriptor, spec["values"], instance, assigned, host.catalog, host.site, self.facts
        )
        answered = agent_message(
            response,
            domain_id=self.reports.domain_id,
            sender=self.party,
            recipient=incumbent.requester,
            instance=str(instance),
            generation=assigned,
            key=key,
            causation_id=None,
            now=self.reports.now(),
            correlation=request_correlation(self.reports.domain_id, ref),
        )
        await self.answers.put(  # the generation is assigned from here on, whatever follows
            Answer(
                instance=str(instance),
                generation=assigned,
                operation=FEASIBILITY,
                key=key,
                request=ref,
                requester=incumbent.requester,
                state=ANSWERED,
                last=message_id_of(answered),
                message=answered.model_dump(),
                topic=None,
            )
        )
        placement = feasibility.placement_of(response)
        if placement is None:
            logger.warning(
                "the restart of %s at generation %d is infeasible: %s", instance, assigned, response
            )
            return None
        grant = dict(spec["grant"])
        try:
            await host.fabric.register(str(instance), assigned, descriptor, grant)
        except Exception:
            logger.exception("the fabric did not register generation %d of %s", assigned, instance)
            return None
        await self.answers.put(
            Answer(
                instance=str(instance),
                generation=assigned,
                operation=INSTANTIATE,
                key=key,
                request=ref,
                requester=incumbent.requester,
                state=ACCEPTED,
                last=incumbent.last,
                message=None,
                topic=None,
            )
        )
        request = Request(
            instance=instance,
            generation=assigned,
            admission=str(claims_of(grant["signature"]).get("sub")),
            descriptor_ref=spec["descriptor"]["ref"],
            descriptor=descriptor,
            grant=grant,
            owner=dict(spec["owner"]),
            values=dict(spec["values"]),
            placement=placement,
            endpoints=[dict(e) for e in spec["endpoints"]],
            operation={"kind": RESTART, "ref": ref, "replaces": generation, "cause": cause},
        )
        try:
            await self.agent_host.realize(request)
        except RealizationFailed:  # answered; the generation retired, and its end told the registry
            await self._unraise(instance, assigned)
            return None
        except Exception:
            logger.exception("the realization of generation %d of %s stopped", assigned, instance)
            return None
        await self._gate(instance, assigned)
        gated = ((await self.held(instance, assigned) or {}).get("status") or {}).get("gate") or {}
        if gated.get("outcome") == "failed":  # the incumbent keeps its authority ([FW] 9.6.1)
            await self._terminate(instance, assigned)
            return None
        return assigned

    async def _unraise(self, instance: InstanceName, generation: int) -> None:
        """A raised generation whose realization failed: retired at the fabric, and its end confirmed to the
        registry, which took it at its first status, as a termination of nothing left."""
        host = self.agent_host.host
        try:
            await host.fabric.retire(str(instance), generation)
            await self.reports.terminated(
                str(instance),
                generation,
                {"domains": {host.site.domain: "deactivated"}, "unresolved": [], "complete": True},
            )
        except Exception:
            logger.exception("the end of generation %d of %s was not told", generation, instance)

    async def _replacement(
        self, instance: InstanceName, generation: int, identity: str, sender: BusParty
    ) -> list[str]:
        """Why the generation of the instance cannot be replaced at the request of the sender: an instance of
        another domain or descriptor, a generation the agent host does not hold in service or that is not the
        newest it holds, a sender other than the AI/ML domain that admitted it; nothing where it can."""
        problems = []
        if instance.domain != self.agent_host.host.site.domain:
            problems.append(f"{feasibility.CODE}: {instance} is no instance of the domain")
        if instance.descriptor_id != identity:
            problems.append(
                f"{feasibility.CODE}: {instance} is an instance of another descriptor than {identity}"
            )
        incumbent, newest = await self.held(instance, generation), await self.newest(instance)
        if incumbent is None:
            problems.append(f"{feasibility.CODE}: the domain holds no generation {generation} of {instance}")
            return problems
        if phase_of(incumbent) not in IN_SERVICE or incumbent["metadata"].get("deletionTimestamp"):
            problems.append(
                f"{feasibility.CODE}: generation {generation} of {instance} is {phase_of(incumbent)}, and is "
                "replaced while in service"
            )
        if newest is not None and int(newest["spec"]["generation"]) != generation:
            problems.append(
                f"GEN-STALE: generation {generation} of {instance} is older than its generation "
                f"{newest['spec']['generation']}"
            )
        registry = str(incumbent["spec"]["grant"]["registry"])
        if sender != domain_party(registry):
            problems.append(
                f"the {sender.kind} {sender.id} asks to replace {instance}, which {registry} admitted"
            )
        return problems

    async def _instantiation(self, message: BusMessage) -> None:
        try:
            received = read_agent(message, AgentInstantiationRequest, self.reports.now())
        except MessageRefused as refused:
            if refused.envelope is not None and self._addressed(refused.envelope):
                refusal = {"state": "failed", "diagnosis": refused.problems}
                await self._refuse(
                    refused.envelope, INSTANTIATE, AgentInstantiationStatus.model_validate(refusal)
                )
            return
        envelope, request = received.envelope, received.payload
        if not self._addressed(envelope):
            return
        instance, generation = (
            InstanceName.parse(str(envelope.agent_instance_id)),
            int(envelope.generation or 0),
        )
        known = await self.answers.get(instance, generation, INSTANTIATE)
        if known is not None and not (known.key != envelope.idempotency_key and self._failed(known)):
            await self._repeated(known, envelope)
            return
        problems = []
        sender = envelope.sender
        if not (sender.kind == "idmo" or (sender.kind == "domain" and sender.id == request.grant.registry)):
            problems.append(
                f"the {sender.kind} {sender.id} may not ask the instantiation of an agent the AI/ML domain "
                f"{request.grant.registry} admitted"
            )
        if "scope" not in request.values:
            problems.append("the values bound at instantiation hold no scope")
        current = await self.newest(instance)
        if current is not None and int(current["spec"]["generation"]) > generation:
            problems.append(
                f"GEN-STALE: generation {generation} of {instance} is older than its generation "
                f"{current['spec']['generation']}"
            )
        placement = None
        try:
            placement = await self.placements.fixed(str(instance), generation)
        except LookupError as err:
            problems.append(f"the placement of generation {generation} of {instance}: {err}")
        else:
            if placement is None:
                problems.append(
                    f"no placement of generation {generation} of {instance} was fixed in this domain"
                )
        descriptor: dict[str, Any] = {}
        try:
            descriptor = await self.descriptors.fetch(request.descriptor_ref)
        except LookupError as err:
            problems.append(f"the descriptor {request.descriptor_ref}: {err}")
        admission = await self._admission(request, descriptor, sender, instance, generation, problems)
        if problems or placement is None or admission is None:
            status = AgentInstantiationStatus.model_validate({"state": "failed", "diagnosis": problems})
            await self._refuse(envelope, INSTANTIATE, status)
            return
        await self.answers.put(self._accepted(envelope, instance, generation, INSTANTIATE))
        realization = Request(
            instance=instance,
            generation=generation,
            admission=admission,
            descriptor_ref=request.descriptor_ref,
            descriptor=descriptor,
            grant=request.grant.model_dump(),
            owner={"kind": "local", "aimlDomain": request.grant.registry},
            values=dict(request.values),
            placement=placement,
            endpoints=[e.model_dump(mode="json", by_alias=True) for e in request.endpoints],
            operation={"kind": "none"},
        )
        self._spawn(instance, generation, INSTANTIATE, self._instantiate(realization))

    async def _instantiate(self, request: Request) -> None:
        try:
            await self.agent_host.realize(request)
        except RealizationFailed:  # answered, its topic closed with everything else
            return
        except Exception:  # the answer stays owed, and is given once the request repeats or the host starts
            logger.exception(
                "the realization of generation %d of %s stopped", request.generation, request.instance
            )
            return
        await self._gate(request.instance, request.generation)

    async def _gate(self, instance: InstanceName, generation: int) -> None:
        """Step 7 of sequence 19.2: once the realization answered, the activation gate runs and its result is
        published on the agent's topic (u6g_agenthost.gate). A gate that cannot run, or whose result the bus
        does not take, is logged, and runs again when the cause changes."""
        try:
            await self.gate.run(instance, generation)
        except GateRefused as refused:
            logger.warning("the gate of generation %d of %s did not run: %s", generation, instance, refused)
        except BusUnavailable as err:
            logger.warning("the gate's result of %s was not published: %s", instance, err)

    async def _termination(self, resource: str, message: BusMessage) -> None:
        try:
            received = read_agent(message, AgentTermination, self.reports.now())
        except MessageRefused as refused:
            if refused.envelope is not None and self._addressed(refused.envelope):
                refusal = AgentTermination.model_validate({"diagnosis": refused.problems})
                await self._refuse(refused.envelope, TERMINATE, refusal)
            return
        envelope, request = received.envelope, received.payload
        answered = (request.domains, request.unresolved, request.complete, request.diagnosis)
        if not self._addressed(envelope) or any(part is not None for part in answered):
            return  # not addressed to the domain, or no request
        instance, generation = (
            InstanceName.parse(str(envelope.agent_instance_id)),
            int(envelope.generation or 0),
        )
        known = await self.answers.get(instance, generation, TERMINATE)
        if known is not None:
            await self._repeated(known, envelope)
            return
        problems = []
        if request.cause is None:
            problems.append("a termination names its cause")
        if instance.resource_name != resource:
            problems.append(f"the termination of {instance} arrived on the topic of {resource}")
        current = await self.newest(instance)
        instantiated = await self.answers.get(instance, generation, INSTANTIATE)
        if current is None:
            problems.append(f"the domain holds no instance {instance}")
        else:
            held, phase = int(current["spec"]["generation"]), phase_of(current)
            if generation < held:
                problems.append(
                    f"GEN-STALE: generation {generation} of {instance} is older than its generation {held}"
                )
            elif generation > held:
                problems.append(f"{instance} holds generation {held}, and no generation {generation}")
            elif phase not in REALIZED:
                problems.append(
                    f"generation {generation} of {instance} is {phase}, and is terminated once realized"
                )
            owner = domain_party(str(current["spec"]["owner"]["aimlDomain"]))
            may = [owner] if instantiated is None else [owner, instantiated.requester]
            if envelope.sender not in may:
                sender = f"the {envelope.sender.kind} {envelope.sender.id}"
                problems.append(f"{sender} may not ask the termination of {instance}")
        if problems:
            await self._refuse(envelope, TERMINATE, AgentTermination.model_validate({"diagnosis": problems}))
            return
        await self.answers.put(self._accepted(envelope, instance, generation, TERMINATE))
        self._spawn(instance, generation, TERMINATE, self._terminate(instance, generation))

    async def _terminate(self, instance: InstanceName, generation: int) -> None:
        try:
            await self.agent_host.terminate(instance, generation)
        except TerminationIncomplete as err:  # answered, complete false; the operator closes the rest
            logger.warning("the termination of %s left %s", instance, err)
        except Exception:  # the operator terminates it again, and the answer is given then
            logger.exception("the termination of generation %d of %s stopped", generation, instance)
        try:
            await self.cluster.delete(
                "AgentInstance", self.namespace, objects.generation_name(instance, generation)
            )
        except Exception:  # the answer stays owed; the termination's repeat or the host's start concludes it
            logger.exception("the AgentInstance of generation %d of %s was not deleted", generation, instance)

    async def _record(self, resource: str, message: BusMessage) -> None:
        """AuthorityRecord: the enforced copy applies the record, which raises the copy or changes what it
        bounds; the copy checks its signature, issuer, seq and state (u6g_agenthost.copies), and the change is
        published as AuthorityStateChange. A record comes from the AI/ML domain that admitted the instance,
        for the instance and generation its envelope names, on that instance's topic. The relay publishes each
        record once and nothing answers it: the same record again, as a redelivery brings it, changes nothing,
        and a record that does not hold changes nothing and is logged with every reason."""
        try:
            received = read_agent(message, AuthorityRecord, self.reports.now())
        except MessageRefused as refused:
            if refused.envelope is not None and self._addressed(refused.envelope):
                logger.warning("an authority record on the topic of %s is refused: %s", resource, refused)
            return
        envelope, token = received.envelope, received.payload.record
        if not self._addressed(envelope):
            return
        instance, generation = str(envelope.agent_instance_id), int(envelope.generation or 0)
        problems = await self._record_problems(resource, envelope, instance, generation, token)
        if problems:
            logger.warning("an authority record of %s is refused: %s", instance, "; ".join(problems))
            return
        name = InstanceName.parse(instance)
        decided = claims_of(token).get("state")  # verified as the copy applies the record
        granting = (
            isinstance(decided, str) and decided in LADDER and rank(decided) > rank("admittedNotActive")
        )
        incumbent = await self._incumbent(name, generation) if granting else None
        if incumbent is not None:
            gated = await self._passed(name, generation)
            if gated is not None:
                logger.warning("an authority record of %s is refused: %s", instance, gated)
                return

        async def switch() -> None:  # the incumbent's authority withdrawn in the same step ([FW] 9.6.1)
            if incumbent is None:
                return
            held = objects.generation_name(name, incumbent)
            await self.cluster.status("AgentInstance", self.namespace, held, {"phase": "Terminating"})
            await self.agent_host.copies.suspend(instance, incumbent, "DEM-LIFECYCLE")
            await self.agent_host.host.fabric.retire(instance, incumbent)

        try:
            version = await self.agent_host.copies.apply_record(token, switch)
        except CopyRefused as refused:
            if not await self._applied(instance, generation, token):
                logger.warning("an authority record of %s is refused: %s", instance, refused)
            return
        logger.info("the authority record of %s applied, the copy at version %d", instance, version)
        if incumbent is not None and (instance, incumbent, TERMINATE) not in self._running:
            logger.info(
                "generation %d of %s replaces generation %d, which ends", generation, instance, incumbent
            )
            self._spawn(name, incumbent, TERMINATE, self._terminate(name, incumbent))

    async def _passed(self, instance: InstanceName, generation: int) -> str | None:
        """Why the replacement takes no authority from its incumbent yet: its gate has not passed; None where
        it has ([FW] 9.6.1)."""
        held = await self.held(instance, generation)
        outcome = ((held or {}).get("status") or {}).get("gate", {}).get("outcome")
        if outcome is None or outcome == "failed":
            return (
                f"generation {generation} of {instance} replaces a generation in service and has not passed "
                f"its gate (outcome {outcome or 'none yet'})"
            )
        return None

    async def _incumbent(self, instance: InstanceName, generation: int) -> int | None:
        """The older generation of the instance in service that the generation replaces, None where there is
        none: a record of that generation is the handover's switch."""
        for held in await self.cluster.listed("AgentInstance", self.namespace):
            labels = held["metadata"].get("labels") or {}
            older = int(held["spec"]["generation"])
            if labels.get(objects.INSTANCE) == instance.resource_name and older < generation:
                if phase_of(held) in IN_SERVICE and not held["metadata"].get("deletionTimestamp"):
                    return older
        return None

    async def _record_problems(
        self, resource: str, envelope: BusEnvelope, instance: str, generation: int, token: str
    ) -> list[str]:
        """What does not hold of a record's envelope against the instance and the record it carries."""
        problems = []
        try:
            name = InstanceName.parse(instance)
        except ValueError as err:
            return [str(err)]
        if name.resource_name != resource:
            problems.append(f"the record of {instance} arrived on the topic of {resource}")
        current = await self.held(name, generation)
        if current is None:
            problems.append(f"the domain holds no generation {generation} of {instance}")
        else:
            registry = str(current["spec"]["grant"]["registry"])
            if envelope.sender != domain_party(registry):
                sender = f"the {envelope.sender.kind} {envelope.sender.id}"
                problems.append(f"{sender} sent a record of {instance}, which {registry} admitted")
        try:
            claims = claims_of(token)
        except SignatureRefused as refused:
            return [*problems, *refused.reasons]
        if (claims.get("sub"), claims.get("gen")) != (instance, generation):
            problems.append(
                f"the record is of {claims.get('sub')!r}, generation {claims.get('gen')!r}, and its envelope "
                f"of {instance}, generation {generation}"
            )
        return problems

    async def _applied(self, instance: str, generation: int, token: str) -> bool:
        """Whether the copy applied this very record last: a redelivery, which changes nothing."""
        try:
            copy = await self.agent_host.copies.copy(instance, generation)
        except CopyRefused:
            return False
        return bool((copy["spec"].get("lastRaise") or {}).get("signature") == token)

    async def held(self, instance: InstanceName, generation: int) -> dict[str, Any] | None:
        """The AgentInstance of one generation of the instance; None where the agent host holds none."""
        return await self.cluster.get(
            "AgentInstance", self.namespace, objects.generation_name(instance, generation)
        )

    async def newest(self, instance: InstanceName) -> dict[str, Any] | None:
        """The AgentInstance of the instance's newest generation the agent host holds; None where it holds
        none."""
        found = [
            held
            for held in await self.cluster.listed("AgentInstance", self.namespace)
            if (held["metadata"].get("labels") or {}).get(objects.INSTANCE) == instance.resource_name
        ]
        return max(found, key=lambda held: int(held["spec"]["generation"]), default=None)

    def _failed(self, answer: Answer) -> bool:
        """An instantiation that ended without an instance, which a request under a new key may attempt
        again."""
        return (
            answer.state == ANSWERED
            and answer.message is not None
            and (answer.message.get("payload") or {}).get("payload", {}).get("state") == "failed"
        )

    def _accepted(
        self, envelope: BusEnvelope, instance: InstanceName, generation: int, operation: Operation
    ) -> Answer:
        return Answer(
            instance=str(instance),
            generation=generation,
            operation=operation,
            key=str(envelope.idempotency_key),
            request=envelope.message_id,
            requester=envelope.sender,
            state=ACCEPTED,
            last=envelope.message_id,
            message=None,
            topic=None,
        )

    async def _repeated(self, known: Answer, envelope: BusEnvelope) -> None:
        """A request for an instance, generation and operation asked already: under its key, the earlier
        answer, or nothing while it is owed; under another, a refusal."""
        if known.key != envelope.idempotency_key:
            asked = f"generation {known.generation} of {known.instance} is asked to {known.operation}"
            problem = f"{asked} under the key {known.key}"
            payload: BaseModel = (
                AgentInstantiationStatus.model_validate({"state": "failed", "diagnosis": [problem]})
                if known.operation == INSTANTIATE
                else AgentTermination.model_validate({"diagnosis": [problem]})
                if known.operation == TERMINATE
                else AgentFeasibilityResponse.model_validate({"feasible": False, "diagnosis": [problem]})
            )
            await self._refuse(envelope, known.operation, payload)
        elif known.state == ANSWERED:
            if known.message is not None and known.topic is not None:
                await self.bus.publish(known.topic, BusMessage.model_validate(known.message))
        elif (known.instance, known.generation, known.operation) not in self._running:
            await self.conclude(known)

    async def _refuse(self, envelope: BusEnvelope, operation: Operation, payload: BaseModel) -> None:
        """Answers a request refused, where it names its instance and generation, and a feasibility request
        under its own correlation and key; nothing of it is kept."""
        if operation == FEASIBILITY and envelope.idempotency_key is not None:
            message = agent_message(
                payload,
                domain_id=self.reports.domain_id,
                sender=self.party,
                recipient=envelope.sender,
                instance=None,
                generation=None,
                key=envelope.idempotency_key,
                causation_id=envelope.message_id,
                now=self.reports.now(),
                correlation=envelope.correlation_id,
            )
            await self.bus.publish(topics.domain_up(self.reports.domain_id), message)
            return
        if envelope.agent_instance_id is None or envelope.generation is None:
            logger.warning("a request %s naming no instance was refused: %s", envelope.message_id, payload)
            return
        instance, generation = envelope.agent_instance_id, envelope.generation
        domain = self.reports.domain_id
        resource = InstanceName.parse(instance).resource_name
        topic = (
            topics.domain_up(domain) if operation in (INSTANTIATE, FEASIBILITY) else topics.agent(resource)
        )
        message = agent_message(
            payload,
            domain_id=domain,
            sender=self.party,
            recipient=envelope.sender,
            instance=instance,
            generation=generation,
            key=envelope.idempotency_key or idempotency_key(instance, generation, domain, operation),
            causation_id=envelope.message_id,
            now=self.reports.now(),
        )
        await self.bus.publish(topic, message)

    async def conclude(self, answer: Answer) -> None:
        """Gives the answer owed by a procedure that stopped with the agent host, from what it left: under the
        instance's lock, so after the operator's own conclusion of the procedure where it ran first. A
        realization the operator finds still Realizing is concluded by the operator (u6g_agenthost.operator),
        and a termination still Terminating is run again by it."""
        instance = InstanceName.parse(answer.instance)
        async with self.agent_host.lock(instance):
            owed = await self.answers.get(instance, answer.generation, answer.operation)
            if owed is None or owed.state != ACCEPTED or owed.operation == FEASIBILITY:
                return  # a feasibility answer is kept when given, and owed at no time
            current = await self.held(instance, owed.generation)
            phase = None if current is None else phase_of(current)
            if owed.operation == TERMINATE:
                if phase in REALIZED and phase != "Terminating":  # accepted, and stopped before it began
                    self._spawn(
                        instance, owed.generation, TERMINATE, self._terminate(instance, owed.generation)
                    )
                elif phase != "Terminating":  # it ended, its topic with it: nothing is left to answer on
                    owed.state = ANSWERED
                    await self.answers.put(owed)
                return
            if current is None:
                ended = f"the instantiation of generation {owed.generation} ended without an instance"
                await self.reports.answer_failed(owed, [f"{STOPPED}: {ended} before it was answered"])
            elif phase == "Failed":
                reasons = [c.get("reason") for c in (current.get("status") or {}).get("conditions", [])]
                found = [f"{r}: the realization of generation {owed.generation} failed" for r in reasons if r]
                await self.reports.answer_failed(owed, found)
            if owed.request.startswith("op-") and (current is None or phase == "Failed"):
                await self._unraise(instance, owed.generation)  # a raised generation's end, to the registry
            elif phase in RUNNING:
                kept = await self.cluster.get(
                    "ConfigMap", self.namespace, record_id(instance, owed.generation)
                )
                if kept is not None:
                    await self.reports.answer_realized(owed, json.loads(kept["data"]["record.json"]))

    def _spawn(
        self, instance: InstanceName, generation: int, operation: str, run: Coroutine[Any, Any, Any]
    ) -> None:
        key = (str(instance), generation, operation)
        self._running.add(key)
        task = asyncio.create_task(run, name=f"{operation} {instance} g{generation}")
        self._tasks.add(task)

        def done(finished: asyncio.Task[Any]) -> None:
            self._running.discard(key)
            self._tasks.discard(finished)

        task.add_done_callback(done)
