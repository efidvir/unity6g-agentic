"""The five stages around every invocation of contributed logic ([FW] 3.7.1, guide Section 3.2).

1. Ingress: the message must arrive on a declared input binding, hold every mandatory structure and pass its
   schema, and be of the generation its binding record holds, a newer one taken once the refreshed record
   holds it ([FW] 3.11; u6g.runtime.records).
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
before it publishes it.

Each stage is a span of the cycle's trace, which the inbound envelope's traceparent names; the egress stamps
its own span's on each observation and insight, the mediation stage passes its span's to the intents it forms,
and the stages count their latency, overhead, invocations, overruns and faults (u6g.telemetry)."""

import asyncio
import inspect
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from functools import cache
from typing import Any, Protocol

from google.protobuf import struct_pb2, timestamp_pb2
from google.protobuf.message import Message
from opentelemetry import context as otel_context
from pydantic import BaseModel, ValidationError

from u6g.contracts import ExecutionFeedback, Insight, Intent, Observation, platform_fields
from u6g.generated.runtime.runtime_config_schema import InputBinding, RuntimeConfig
from u6g.logic.v1 import logic_pb2
from u6g.runtime.config import duration_seconds
from u6g.runtime.faults import Fault, FaultKind, FaultLog
from u6g.runtime.latency import SlidingQuantile
from u6g.runtime.logic import BuildCheck, DeadlineExceeded, Logic, LogicError, check_build
from u6g.runtime.records import BindingRecords
from u6g.telemetry import Telemetry, attributes_of, parent, traceparent_of
from u6g.telemetry import new_traceparent as new_traceparent

FLOW_MODELS: dict[str, type[BaseModel]] = {
    "observation": Observation,
    "insight": Insight,
    "intent": Intent,
    "outcome": ExecutionFeedback,
}
"""The semantic object each flow carries."""

ID_PREFIX: dict[str, str] = {"observation": "obs", "insight": "ins", "intent": "int", "outcome": "txn"}
"""The prefix of the identity the platform gives the objects of each flow (guide Annex F.9)."""

TRACED_AT_EGRESS = frozenset({"observation", "insight"})
"""The flows whose envelope the egress stamps with its span's trace context; an intent's is written after
mediation, an outcome's by the Actuator."""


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
    """A message as a binding delivered it, in its JSON form, with the time it left its producer where the
    binding carries it."""

    binding: str
    document: Mapping[str, Any]
    egress: datetime | None = None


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


def _verdict(document: Mapping[str, Any]) -> Any:
    """The kind of an intent's verdict, where mediation wrote one."""
    envelope = document.get("envelope")
    verdict = envelope.get("verdict") if isinstance(envelope, Mapping) else None
    return verdict.get("kind") if isinstance(verdict, Mapping) else None


def _holds(document: Mapping[str, Any], path: tuple[str, ...]) -> bool:
    node: Any = document
    for key in path:
        if not isinstance(node, Mapping) or key not in node:
            return False
        node = node[key]
    return True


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
    trace: otel_context.Context
    traceparent: str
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
        records: BindingRecords | None = None,
        faults: FaultLog | None = None,
        restart_after: int = 3,
        clock: Callable[[], float] = time.perf_counter,
        wall: Callable[[], datetime] = lambda: datetime.now(UTC),
        telemetry: Telemetry | None = None,
    ) -> None:
        self.config = config
        self.capability = str(config.capability)
        self.instance = str(config.instance)
        self.generation = int(config.generation)
        self.deadline = duration_seconds(str(config.deadline))
        self.faults = faults if faults is not None else FaultLog()
        self.telemetry = telemetry or Telemetry(self.capability, self.instance, self.generation)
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
        self.records = records if records is not None else BindingRecords.of(config)
        """The binding records the ingress fences each message's generation by: the process's, which follow
        the realized bindings and refresh from the agent host, or the configuration's alone."""
        self._overruns = 0

    def fence(self, binding: str, generation: int) -> None:
        """Moves the binding record to the generation given; messages of an older one are discarded from now
        on."""
        self.records.hold(binding, generation)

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
        envelope = inbound.document.get("envelope") if isinstance(inbound.document, Mapping) else None
        found = envelope.get("traceparent") if isinstance(envelope, Mapping) else None
        traceparent = found if isinstance(found, str) else new_traceparent()
        state = _CycleState(started=self._clock(), trace=parent(traceparent), traceparent=traceparent)
        stage = self.telemetry.stage

        # 1. Ingress
        with stage("u6g.ingress", state.trace, binding=inbound.binding) as span:
            if inbound.egress is not None:
                transport = (self._wall() - inbound.egress).total_seconds()
                self.telemetry.record(
                    self.telemetry.binding_latency, max(0.0, transport), binding=inbound.binding
                )
            admitted = await self._ingress(inbound, state)
            if not isinstance(admitted, Admitted):
                span.set_attribute("u6g.outcome", admitted.value)
                return self._close(state, admitted, logic_seconds=0.0)
        authority = self._authority.snapshot()

        # 2. Pre-gate
        with stage("u6g.pregate", state.trace) as span:
            decision = await _resolved(self._pre_gate.evaluate(admitted, authority))
            invoked = decision.response is None
            if invoked and (not decision.invoke or decision.request is None):
                if decision.situation is None:
                    span.set_attribute("u6g.outcome", Outcome.HELD.value)
                    return self._close(state, Outcome.HELD, logic_seconds=0.0)
                span.set_attribute("u6g.outcome", Outcome.REFUSED.value)
                span.set_attribute("u6g.situation", str(decision.situation))
                await self._failure_policy.apply(decision.situation, admitted, None)
                return self._close(state, Outcome.REFUSED, logic_seconds=0.0)
        context = self._context(admitted, state.traceparent)

        # 3. The logic, within its deadline; or the response the runtime formed itself
        logic_seconds = 0.0
        if decision.response is not None:
            response = decision.response
        else:
            if decision.request is None:  # excluded above; kept for the type checker
                return self._close(state, Outcome.HELD, logic_seconds=0.0)
            with stage("u6g.logic", state.trace, invocation=context.invocation) as span:
                called = replace(context, traceparent=traceparent_of(span, state.traceparent))
                request = self._with_invocation(decision.request, called)
                self.telemetry.record(self.telemetry.invocations, 1)
                logic_started = self._clock()
                try:
                    async with asyncio.timeout(self.deadline):
                        response = await self._logic.invoke(self.capability, request, self.deadline)
                except (DeadlineExceeded, TimeoutError) as err:
                    logic_seconds = self._clock() - logic_started
                    detail = f"no answer within {self.deadline} s"
                    span.set_attribute("u6g.outcome", Outcome.FAILED.value)
                    self.telemetry.record(self.telemetry.overruns, 1)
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
                    span.set_attribute("u6g.outcome", Outcome.FAILED.value)
                    self._fault(state, FaultKind.LOGIC_ERROR, admitted, str(err), context)
                    await self._failure_policy.apply(Situation.LOGIC_ERROR, admitted, err)
                    return self._close(state, Outcome.FAILED, logic_seconds, context.invocation)
                logic_seconds = self._clock() - logic_started
                self._overruns = 0

        # 4. Post-gate
        with stage("u6g.postgate", state.trace):
            outputs = await _resolved(self._post_gate.evaluate(response, admitted, authority))

        # 5. Egress, with the mediation stage between stamping and publication where one is plugged in
        published: list[tuple[str, Mapping[str, Any]]] = []
        with stage("u6g.egress", state.trace, outputs=len(outputs)) as span:
            stamped = replace(context, traceparent=traceparent_of(span, state.traceparent))
            for output in outputs:
                document = self._egress(output, admitted, stamped, state)
                if document is None:
                    continue
                documents: Sequence[Mapping[str, Any]] = [document]
                if self._mediation is not None:
                    documents = await self._mediate(
                        self._mediation, output, document, admitted, context, state
                    )
                for final in documents:
                    for binding in self._outputs[output.flow]:
                        await self._bindings.publish(binding, final)
                        published.append((binding, final))
            outcome = Outcome.PUBLISHED if published else Outcome.QUIET
            span.set_attribute("u6g.outcome", outcome.value)
        return self._close(
            state, outcome, logic_seconds, context.invocation, tuple(published), invoked=invoked
        )

    async def _mediate(
        self,
        mediation: Mediation,
        output: Output,
        document: Mapping[str, Any],
        admitted: Admitted,
        context: StampContext,
        state: _CycleState,
    ) -> list[Mapping[str, Any]]:
        """The documents mediation returns for a stamped output, each valid against its flow's schema, under
        the span u6g.mediate, whose trace context the intents formed there carry."""
        with self.telemetry.stage("u6g.mediate", state.trace, **attributes_of(document)) as span:
            mediated = replace(context, traceparent=traceparent_of(span, state.traceparent))
            answered = await mediation.mediate(output, document, admitted, mediated)
            documents = [d for d in answered if self._valid(output.flow, d, admitted, mediated, state)]
            verdicts = sorted({str(v) for d in documents if (v := _verdict(d)) is not None})
            if verdicts:
                span.set_attribute("u6g.verdict", ",".join(verdicts))
            for verdict in verdicts:
                self.telemetry.record(self.telemetry.verdicts, 1, verdict=verdict)
            return documents

    async def _ingress(self, inbound: Inbound, state: _CycleState) -> Admitted | Outcome:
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
        fenced = await self.records.check(inbound.binding, generation)
        if fenced is not None:
            self._record(state, Fault(FaultKind.GEN_STALE, inbound.binding, fenced))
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
        if output.flow in TRACED_AT_EGRESS:
            envelope["traceparent"] = context.traceparent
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

    def _context(self, admitted: Admitted, traceparent: str) -> StampContext:
        return StampContext(
            instance=self.instance,
            generation=self.generation,
            invocation=uuid.uuid4().hex,
            traceparent=traceparent,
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
        self.telemetry.record(self.telemetry.faults, 1, kind=str(fault.kind))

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
            self.telemetry.record(self.telemetry.capability_latency, logic_seconds)
        self.overhead.record(overhead)
        self.telemetry.record(self.telemetry.overhead, overhead, outcome=outcome.value)
        return Cycle(outcome, invocation, published, tuple(state.faults), logic_seconds, overhead)
