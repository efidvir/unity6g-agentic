"""The five stages around every invocation of contributed logic ([FW] 3.7.1, guide Section 3.2).

1. Ingress: the message must arrive on a declared input binding, hold every mandatory structure and pass its
   schema, and be of the generation of the binding record or a later one.
2. Pre-gate: the capability's checks decide whether the logic is invoked; where one fails, the declared
   failure behavior applies in its place.
3. The logic, under its function contract and within its deadline.
4. Post-gate: the capability's checks of the output against its contract, bounds and stability controls.
5. Egress: fields the logic may not set are refused, the platform's fields are stamped, the message is checked
   against its schema and published on each output binding of its flow.

The pipeline is the same for the four capabilities. What differs is plugged in: the two gates, the platform's
envelope fields of each flow, and the failure behavior. Every check counts its faults against the binding.

The Decision Engine plugs in three things more (specification Section 11): gates that read the state store
and so answer as awaitables, a pre-gate that may answer with a response the runtime formed itself (the safe
intent), and a mediation stage between stamping and publication, which returns the documents to publish for
each stamped output. The pipeline validates every document the stage returns against its flow's schema again
before it publishes it."""

import asyncio
import inspect
import secrets
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from functools import cache
from typing import Any, Protocol

from google.protobuf import struct_pb2, timestamp_pb2
from google.protobuf.message import Message
from pydantic import BaseModel, ValidationError

from u6g.contracts import ExecutionFeedback, Insight, Intent, Observation, platform_fields
from u6g.generated.runtime.runtime_config_schema import InputBinding, RuntimeConfig
from u6g.logic.v1 import logic_pb2
from u6g.runtime.config import duration_seconds
from u6g.runtime.faults import Fault, FaultKind, FaultLog
from u6g.runtime.latency import SlidingQuantile
from u6g.runtime.logic import BuildCheck, DeadlineExceeded, Logic, LogicError, check_build

FLOW_MODELS: dict[str, type[BaseModel]] = {
    "observation": Observation,
    "insight": Insight,
    "intent": Intent,
    "outcome": ExecutionFeedback,
}
"""The semantic object each flow carries."""

ID_PREFIX: dict[str, str] = {"observation": "obs", "insight": "ins", "intent": "int", "outcome": "txn"}
"""The prefix of the identity the platform gives the objects of each flow (guide Annex F.9)."""


class Situation(StrEnum):
    """The situations of the failure policy that the shared pipeline raises itself ([FW] 3.7.3)."""

    LOGIC_ERROR = "logicError"
    DEADLINE_EXCEEDED = "deadlineExceeded"


class Outcome(StrEnum):
    PUBLISHED = "published"
    """At least one output was published."""
    QUIET = "quiet"
    """The logic ran and nothing was published: no output, or every output refused."""
    HELD = "held"
    """The pre-gate kept the input for a later cycle."""
    REFUSED = "refused"
    """The pre-gate refused to invoke the logic; the declared failure behavior applied."""
    FAILED = "failed"
    """The logic failed or overran its deadline; the declared failure behavior applied."""
    REJECTED = "rejected"
    """Ingress rejected the message."""
    DISCARDED = "discarded"
    """Ingress discarded the message as of an older generation."""


@dataclass(frozen=True)
class Inbound:
    """A message as a binding delivered it, in its JSON form."""

    binding: str
    document: Mapping[str, Any]


@dataclass(frozen=True)
class Admitted:
    """A message that passed ingress."""

    binding: InputBinding
    message: BaseModel
    document: Mapping[str, Any]
    generation: int


@dataclass(frozen=True)
class GateDecision:
    """The pre-gate's answer: invoke the logic with this request, apply a declared behavior, hold, or answer
    with a response the runtime formed itself."""

    invoke: bool
    request: Message | None = None
    situation: str | None = None
    response: Message | None = None
    """A response of the logic's contract formed by the runtime (a Decision Engine's safe intent); the
    post-gate, egress and mediation apply to it as to the logic's own."""

    @classmethod
    def call(cls, request: Message) -> "GateDecision":
        return cls(invoke=True, request=request)

    @classmethod
    def refuse(cls, situation: str) -> "GateDecision":
        return cls(invoke=False, situation=situation)

    @classmethod
    def hold(cls) -> "GateDecision":
        return cls(invoke=False)

    @classmethod
    def respond(cls, response: Message) -> "GateDecision":
        return cls(invoke=False, response=response)


@dataclass(frozen=True)
class Output:
    """One output that passed the post-gate: the content the logic is responsible for, in its JSON form."""

    flow: str
    document: Mapping[str, Any]


@dataclass(frozen=True)
class StampContext:
    instance: str
    generation: int
    invocation: str
    traceparent: str
    now: datetime


class PreGate(Protocol):
    def evaluate(self, admitted: Admitted, authority: Any) -> GateDecision | Awaitable[GateDecision]: ...


class PostGate(Protocol):
    def evaluate(
        self, response: Message, admitted: Admitted, authority: Any
    ) -> Sequence[Output] | Awaitable[Sequence[Output]]: ...


class Mediation(Protocol):
    """The stage between stamping and publication: for one stamped output, the documents to publish now. None
    where the output waits (a deferral, a recommendation) or is dropped; the output with its verdict; or a
    document the stage formed in its place (a modification, a safe intent)."""

    async def mediate(
        self, output: Output, document: Mapping[str, Any], admitted: Admitted, context: StampContext
    ) -> Sequence[Mapping[str, Any]]: ...


class EnvelopeFields(Protocol):
    """The platform's fields of each flow beyond identity, producer and generation: times, contract,
    quality."""

    def fields(self, output: Output, admitted: Admitted, context: StampContext) -> Mapping[str, Any]: ...


class Bindings(Protocol):
    async def publish(self, binding: str, document: Mapping[str, Any]) -> None: ...


class FailurePolicy(Protocol):
    async def apply(self, situation: str, admitted: Admitted, cause: BaseException | None) -> None: ...


class AuthoritySource(Protocol):
    """The snapshot of the enforced copy that every cycle reads (guide Section 3.7)."""

    def snapshot(self) -> Any: ...


@dataclass(frozen=True)
class Cycle:
    """What one cycle did, for the caller and for the tests."""

    outcome: Outcome
    invocation: str | None = None
    published: tuple[tuple[str, Mapping[str, Any]], ...] = ()
    faults: tuple[Fault, ...] = ()
    logic_seconds: float = 0.0
    overhead_seconds: float = 0.0


@cache
def _platform_pointers(flow: str) -> tuple[tuple[str, ...], ...]:
    return tuple(tuple(p.split("/")[1:]) for p in platform_fields(FLOW_MODELS[flow]))


def _holds(document: Mapping[str, Any], path: tuple[str, ...]) -> bool:
    node: Any = document
    for key in path:
        if not isinstance(node, Mapping) or key not in node:
            return False
        node = node[key]
    return True


def new_traceparent() -> str:
    """A W3C trace context for a cycle that starts a trace."""
    return f"00-{secrets.token_hex(16)}-{secrets.token_hex(8)}-01"


async def _resolved[T](answer: T | Awaitable[T]) -> T:
    """A gate's answer, awaited where the gate answers with an awaitable."""
    if inspect.isawaitable(answer):
        return await answer
    return answer


def parameters_struct(config: RuntimeConfig) -> struct_pb2.Struct:
    """The descriptor's parameter block as the logic receives it, uninterpreted."""
    block = struct_pb2.Struct()
    block.update(dict(config.descriptor.parameters))
    return block


@dataclass
class _CycleState:
    started: float
    faults: list[Fault] = field(default_factory=list)


class CapabilityPipeline:
    """One capability runtime's pipeline.

    The gates, the envelope fields and the failure policy are plugged in. The stages, their order, the
    deadline, the generation fence and the refusal of the platform's fields are the pipeline's own, out of
    reach of what is plugged in."""

    def __init__(
        self,
        config: RuntimeConfig,
        logic: Logic,
        *,
        pre_gate: PreGate,
        post_gate: PostGate,
        envelope: EnvelopeFields,
        bindings: Bindings,
        failure_policy: FailurePolicy,
        authority: AuthoritySource,
        mediation: Mediation | None = None,
        faults: FaultLog | None = None,
        restart_after: int = 3,
        clock: Callable[[], float] = time.perf_counter,
        wall: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.config = config
        self.capability = str(config.capability)
        self.instance = str(config.instance)
        self.generation = int(config.generation)
        self.deadline = duration_seconds(str(config.deadline))
        self.faults = faults if faults is not None else FaultLog()
        self.logic_latency = SlidingQuantile()
        self.overhead = SlidingQuantile()
        self._logic = logic
        self._pre_gate = pre_gate
        self._post_gate = post_gate
        self._envelope = envelope
        self._bindings = bindings
        self._failure_policy = failure_policy
        self._authority = authority
        self._mediation = mediation
        self._restart_after = restart_after
        self._clock = clock
        self._wall = wall
        self._inputs = {str(b.binding): b for b in config.inputs}
        self._outputs: dict[str, list[str]] = {}
        for out in config.outputs:
            self._outputs.setdefault(str(out.flow), []).append(str(out.binding))
        self._fences: dict[str, int] = {}
        self._overruns = 0

    def fence(self, binding: str, generation: int) -> None:
        """Set the binding record's generation; messages of an older generation are discarded from now on."""
        self._fences[binding] = max(generation, self._fences.get(binding, 0))

    async def check_build(self) -> BuildCheck:
        """Ask the logic for its build and compare it with the descriptor's pins (guide 3.3, 10.5)."""
        try:
            answer = await asyncio.wait_for(self._logic.describe(self.deadline), self.deadline)
        except (LogicError, TimeoutError) as err:
            check = BuildCheck(False, (f"no description of the build: {err}",), logic_pb2.DescribeResponse())
        else:
            check = check_build(answer, self.config)
        if not check.passed:
            self.faults.record(Fault(FaultKind.GATE_MODEL, None, "; ".join(check.mismatches)))
        return check

    async def on_input(self, inbound: Inbound) -> Cycle:
        state = _CycleState(started=self._clock())

        # 1. Ingress
        admitted = self._ingress(inbound, state)
        if not isinstance(admitted, Admitted):
            return self._close(state, admitted, logic_seconds=0.0)
        authority = self._authority.snapshot()

        # 2. Pre-gate
        decision = await _resolved(self._pre_gate.evaluate(admitted, authority))
        invoked = decision.response is None
        if invoked and (not decision.invoke or decision.request is None):
            if decision.situation is None:
                return self._close(state, Outcome.HELD, logic_seconds=0.0)
            await self._failure_policy.apply(decision.situation, admitted, None)
            return self._close(state, Outcome.REFUSED, logic_seconds=0.0)
        context = self._context(admitted)

        # 3. The logic, within its deadline; or the response the runtime formed itself
        logic_seconds = 0.0
        if decision.response is not None:
            response = decision.response
        else:
            if decision.request is None:  # excluded above; kept for the type checker
                return self._close(state, Outcome.HELD, logic_seconds=0.0)
            request = self._with_invocation(decision.request, context)
            logic_started = self._clock()
            try:
                async with asyncio.timeout(self.deadline):
                    response = await self._logic.invoke(self.capability, request, self.deadline)
            except (DeadlineExceeded, TimeoutError) as err:
                logic_seconds = self._clock() - logic_started
                detail = f"no answer within {self.deadline} s"
                self._fault(state, FaultKind.DEADLINE_OVERRUN, admitted, detail, context)
                self._overruns += 1
                if self._overruns >= self._restart_after:
                    overruns = f"{self._overruns} overruns"
                    self._fault(state, FaultKind.LOGIC_RESTARTED, admitted, overruns, context)
                    self._overruns = 0
                await self._failure_policy.apply(Situation.DEADLINE_EXCEEDED, admitted, err)
                return self._close(state, Outcome.FAILED, logic_seconds, context.invocation)
            except LogicError as err:
                logic_seconds = self._clock() - logic_started
                self._fault(state, FaultKind.LOGIC_ERROR, admitted, str(err), context)
                await self._failure_policy.apply(Situation.LOGIC_ERROR, admitted, err)
                return self._close(state, Outcome.FAILED, logic_seconds, context.invocation)
            logic_seconds = self._clock() - logic_started
            self._overruns = 0

        # 4. Post-gate
        outputs = await _resolved(self._post_gate.evaluate(response, admitted, authority))

        # 5. Egress, with the mediation stage between stamping and publication where one is plugged in
        published: list[tuple[str, Mapping[str, Any]]] = []
        for output in outputs:
            document = self._egress(output, admitted, context, state)
            if document is None:
                continue
            documents: Sequence[Mapping[str, Any]] = [document]
            if self._mediation is not None:
                mediated = await self._mediation.mediate(output, document, admitted, context)
                documents = [d for d in mediated if self._valid(output.flow, d, admitted, context, state)]
            for final in documents:
                for binding in self._outputs[output.flow]:
                    await self._bindings.publish(binding, final)
                    published.append((binding, final))
        outcome = Outcome.PUBLISHED if published else Outcome.QUIET
        return self._close(
            state, outcome, logic_seconds, context.invocation, tuple(published), invoked=invoked
        )

    def _ingress(self, inbound: Inbound, state: _CycleState) -> Admitted | Outcome:
        binding = self._inputs.get(inbound.binding)
        if binding is None:
            self._record(state, Fault(FaultKind.ING_ORIGIN, inbound.binding, "not a declared input"))
            return Outcome.REJECTED
        model = FLOW_MODELS[str(binding.flow)]
        try:
            message = model.model_validate(inbound.document)
        except ValidationError as err:
            errors = err.errors()
            detail = "; ".join(f"/{'/'.join(map(str, e['loc']))}: {e['msg']}" for e in errors[:5])
            in_envelope = any(e["loc"] and e["loc"][0] == "envelope" for e in errors)
            kind = FaultKind.ING_ENVELOPE if in_envelope else FaultKind.ING_SCHEMA
            self._record(state, Fault(kind, inbound.binding, detail))
            return Outcome.REJECTED
        generation = int(inbound.document["envelope"]["generation"])
        fence = self._fences.get(inbound.binding, 0)
        if generation < fence:
            detail = f"generation {generation}, the binding record holds {fence}"
            self._record(state, Fault(FaultKind.GEN_STALE, inbound.binding, detail))
            return Outcome.DISCARDED
        return Admitted(binding=binding, message=message, document=inbound.document, generation=generation)

    def _egress(
        self, output: Output, admitted: Admitted, context: StampContext, state: _CycleState
    ) -> dict[str, Any] | None:
        model = FLOW_MODELS.get(output.flow)
        if model is None or output.flow not in self._outputs:
            detail = f"no output binding for {output.flow}"
            self._fault(state, FaultKind.POST_CONTRACT, admitted, detail, context)
            return None
        for path in _platform_pointers(output.flow):
            if _holds(output.document, path):
                pointer = "/" + "/".join(path)
                detail = f"set by the logic: {pointer}"
                self._fault(state, FaultKind.POST_PLATFORM_FIELD, admitted, detail, context)
                return None
        envelope = dict(output.document.get("envelope", {}))
        envelope.update(
            {
                "id": f"{ID_PREFIX[output.flow]}-{uuid.uuid4().hex}",
                "producer": context.instance,
                "generation": context.generation,
            }
        )
        envelope.update(self._envelope.fields(output, admitted, context))
        document = {**output.document, "envelope": envelope}
        if not self._valid(output.flow, document, admitted, context, state):
            return None
        return document

    def _valid(
        self,
        flow: str,
        document: Mapping[str, Any],
        admitted: Admitted,
        context: StampContext,
        state: _CycleState,
    ) -> bool:
        """Whether a document holds its flow's schema; a document that does not is refused and counted."""
        try:
            FLOW_MODELS[flow].model_validate(document)
        except ValidationError as err:
            detail = "; ".join(f"/{'/'.join(map(str, e['loc']))}: {e['msg']}" for e in err.errors()[:5])
            self._fault(state, FaultKind.POST_CONTRACT, admitted, detail, context)
            return False
        return True

    def _context(self, admitted: Admitted) -> StampContext:
        envelope = admitted.document.get("envelope", {})
        traceparent = envelope.get("traceparent") if isinstance(envelope, Mapping) else None
        return StampContext(
            instance=self.instance,
            generation=self.generation,
            invocation=uuid.uuid4().hex,
            traceparent=traceparent if isinstance(traceparent, str) else new_traceparent(),
            now=self._wall(),
        )

    def _with_invocation(self, request: Message, context: StampContext) -> Message:
        if "call" not in request.DESCRIPTOR.fields_by_name:
            raise TypeError(f"{request.DESCRIPTOR.full_name} carries no invocation")
        deadline = timestamp_pb2.Timestamp()
        deadline.FromDatetime(context.now + timedelta(seconds=self.deadline))
        call = logic_pb2.Invocation(
            invocation_id=context.invocation,
            generation=context.generation,
            deadline=deadline,
            traceparent=context.traceparent,
        )
        request.call.CopyFrom(call)  # type: ignore[attr-defined]
        return request

    def _fault(
        self, state: _CycleState, kind: FaultKind, admitted: Admitted, detail: str, context: StampContext
    ) -> None:
        self._record(state, Fault(kind, str(admitted.binding.binding), detail, context.invocation))

    def _record(self, state: _CycleState, fault: Fault) -> None:
        state.faults.append(self.faults.record(fault))

    def _close(
        self,
        state: _CycleState,
        outcome: Outcome,
        logic_seconds: float,
        invocation: str | None = None,
        published: tuple[tuple[str, Mapping[str, Any]], ...] = (),
        *,
        invoked: bool = True,
    ) -> Cycle:
        total = self._clock() - state.started
        overhead = max(0.0, total - logic_seconds)
        if invoked and outcome in (Outcome.PUBLISHED, Outcome.QUIET, Outcome.FAILED):
            self.logic_latency.record(logic_seconds)
        self.overhead.record(overhead)
        return Cycle(outcome, invocation, published, tuple(state.faults), logic_seconds, overhead)
