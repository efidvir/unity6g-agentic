"""The runtime's side of the activation gate (specification Section 15.4, [FW] 9.3).

The gate runner of the agent host asks each runtime for the checks it runs, one call of FlowService.GateCheck
per check, as the owner approved on 2026-12-08. The runtime runs the check within the deadline the request
gives and answers passed or failed, with its evidence and, where it failed, the check's reason code:

    liveObservation  the Monitoring System   GATE-LIVE-OBSERVATION
    model            each runtime            GATE-MODEL
    controller       the Actuator            GATE-CONTROLLER
    verification     the Actuator            GATE-VERIFICATION
    rollback         the Actuator            GATE-ROLLBACK
    conflict         the Decision Engine     GATE-CONFLICT
    feedback         the Actuator            GATE-FEEDBACK
    dryRun           the Monitoring System   GATE-DRY-RUN

The runtime keeps a margin of the deadline for its answer to travel: a check gets the deadline less two
margins, and one that has no result by the deadline less one margin, or that raises, fails with what stopped
it. A request for another instance or generation is refused as VerifyRead refuses one (ING-ORIGIN, GEN-STALE),
a request without its deadline, its gate or its trace context is refused as malformed (ING-SCHEMA), and a
check the runtime does not run answers UNIMPLEMENTED, which the gate runner records as the check failed.

Each check is a span u6g.gate of the gate's trace, which the request's traceparent names; the gate's identity,
trc-<32 hex>, names its evidence.

The gate's trace also marks its own messages (GateTrace): the runner gives every check of a run one trace,
whose identity is the run's, so a runtime notes the run it was asked a check in, and while the agent's copy is
admittedNotActive a message in that trace is the gate's: the feedback route's synthetic outcome, or a cycle of
the correlated dry run, which the runtimes carry through without effect and count in no budget, flag or
statistic."""

import asyncio
import json
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, NoReturn

import grpc
import grpc.aio
from google.protobuf import struct_pb2, timestamp_pb2

from u6g.binding.v1 import binding_pb2, binding_pb2_grpc
from u6g.errors import ServiceError, abort
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.logic.v1 import logic_pb2
from u6g.runtime.faults import Fault, FaultKind, FaultLog
from u6g.runtime.logic import Logic, LogicError, check_build
from u6g.telemetry import Telemetry, parent, span_context

DOMAIN = "u6g.binding.v1.FlowService"

CHECKS: dict[str, str] = {
    "liveObservation": "GATE-LIVE-OBSERVATION",
    "model": "GATE-MODEL",
    "controller": "GATE-CONTROLLER",
    "verification": "GATE-VERIFICATION",
    "rollback": "GATE-ROLLBACK",
    "conflict": "GATE-CONFLICT",
    "feedback": "GATE-FEEDBACK",
    "dryRun": "GATE-DRY-RUN",
}
"""The checks a runtime runs, with the reason code each fails with (Annex C); the authority check is the agent
host's own."""

GATE_ID = re.compile(r"^trc-[0-9a-f]{32}$")
GATE_OUTCOME = "ACT-GATE"
"""The reason code of an outcome of the gate: the feedback route's synthetic outcome, or the correlated dry
run's intent after the last-mile check and Translate, with nothing submitted."""


@dataclass(frozen=True)
class Ask:
    """One check as the gate runner asks for it: its deadline, the gate's run and its trace."""

    check: str
    deadline_s: float
    gate: str
    traceparent: str

    @property
    def within_s(self) -> float:
        """The time the check may take: the deadline less two margins."""
        return self.deadline_s - 2 * margin_of(self.deadline_s)

    @property
    def limit_s(self) -> float:
        """When the runtime stops waiting for the check and answers: the deadline less one margin."""
        return self.deadline_s - margin_of(self.deadline_s)


@dataclass(frozen=True)
class Found:
    """What a check found: passed or failed, and the evidence, a JSON object."""

    passed: bool
    evidence: Mapping[str, Any] = field(default_factory=dict)


Check = Callable[[Ask], Awaitable[Found]]


class Refused(Exception):
    """A request the runtime does not run a check for: its status, its reason code where one applies."""

    def __init__(self, code: grpc.StatusCode, reason: str | None, message: str) -> None:
        super().__init__(f"{reason or code.name}: {message}")
        self.code = code
        self.reason = reason
        self.message = message


def trace_id_of(traceparent: object) -> str | None:
    """The trace identity of a W3C traceparent, 32 hex; None for anything else."""
    context = span_context(traceparent) if isinstance(traceparent, str) else None
    return f"{context.trace_id:032x}" if context is not None else None


class GateTrace:
    """The latest run of the activation gate a runtime was asked a check in, and its trace: a message in that
    trace is the gate's own while the agent's copy is admittedNotActive."""

    def __init__(self) -> None:
        self.gate: str | None = None
        self.trace_id: str | None = None

    def note(self, ask: Ask) -> None:
        self.gate = ask.gate
        self.trace_id = trace_id_of(ask.traceparent)

    @property
    def run(self) -> str | None:
        """The run's 32 hex, which names the gate's synthetic messages."""
        return self.gate.removeprefix("trc-") if self.gate is not None else None

    def holds(self, traceparent: object) -> bool:
        """Whether a message's trace context lies in the gate's trace."""
        found = trace_id_of(traceparent)
        return found is not None and found == self.trace_id


def margin_of(deadline_s: float) -> float:
    """The part of a deadline kept for the answer: a tenth, at most one second."""
    return min(1.0, deadline_s / 10)


def evidence_struct(evidence: Mapping[str, Any]) -> struct_pb2.Struct:
    """The evidence as a Struct: a JSON object, with what JSON cannot hold written as text."""
    found = struct_pb2.Struct()
    found.update(json.loads(json.dumps(dict(evidence), default=str)))
    return found


class GateChecks:
    """The checks one runtime runs, answered as GateCheck asks for them."""

    def __init__(
        self,
        capability: str,
        instance: str,
        generation: int,
        checks: Mapping[str, Check],
        *,
        wall: Callable[[], datetime] = lambda: datetime.now(UTC),
        telemetry: Telemetry | None = None,
        trace: GateTrace | None = None,
    ) -> None:
        unknown = sorted(set(checks) - set(CHECKS))
        if unknown:
            raise ValueError(f"no check of the activation gate is named {', '.join(unknown)}")
        self.capability = capability
        self.instance = instance
        self.generation = generation
        self.checks = dict(checks)
        self._wall = wall
        self.telemetry = telemetry or Telemetry(capability, instance, generation)
        self.trace = trace or GateTrace()

    def ask(self, request: binding_pb2.GateCheckRequest) -> Ask:
        """The check a request asks for, or Refused with why the runtime does not run it."""
        if request.instance != self.instance:
            message = f"a check for {request.instance}, which this runtime does not serve"
            raise Refused(grpc.StatusCode.PERMISSION_DENIED, "ING-ORIGIN", message)
        if request.generation != self.generation:
            message = f"generation {request.generation}, the runtime runs {self.generation}"
            raise Refused(grpc.StatusCode.FAILED_PRECONDITION, "GEN-STALE", message)
        problems = []
        deadline_s = request.deadline.ToNanoseconds() / 1e9 if request.HasField("deadline") else 0.0
        if deadline_s <= 0:
            problems.append("no deadline")
        if not GATE_ID.match(request.gate):
            problems.append(f"the gate {request.gate!r} is no run of the gate, trc-<32 hex>")
        if span_context(request.traceparent) is None:
            problems.append(f"the trace context {request.traceparent!r} is no W3C traceparent")
        if problems:
            raise Refused(grpc.StatusCode.INVALID_ARGUMENT, "ING-SCHEMA", "; ".join(problems))
        found = Ask(request.check, deadline_s, request.gate, request.traceparent)
        self.trace.note(found)
        if request.check not in CHECKS:
            message = f"{request.check!r} is no check of the activation gate"
            raise Refused(grpc.StatusCode.UNIMPLEMENTED, None, message)
        if request.check not in self.checks:
            message = f"the runtime of {self.capability} runs no check {request.check} of the activation gate"
            raise Refused(grpc.StatusCode.UNIMPLEMENTED, None, message)
        return found

    async def run(self, ask: Ask) -> binding_pb2.GateCheckResponse:
        """Runs one check: its answer, or a failure where it ends without one by the deadline or raises."""
        with self.telemetry.stage("u6g.gate", parent(ask.traceparent), check=ask.check, gate=ask.gate):
            try:
                async with asyncio.timeout(ask.limit_s):
                    found = await self.checks[ask.check](ask)
            except TimeoutError:
                found = Found(False, {"problem": f"no result within {ask.within_s:.3f} s"})
            except Exception as err:  # a check that raises fails, with what stopped it
                found = Found(False, {"problem": f"{type(err).__name__}: {err}"})
        answer = binding_pb2.GateCheckResponse(passed=found.passed)
        if not found.passed:
            answer.reason_code = CHECKS[ask.check]
        answer.evidence.CopyFrom(evidence_struct({"gate": ask.gate, **found.evidence}))
        at = timestamp_pb2.Timestamp()
        at.FromDatetime(self._wall())
        answer.at.CopyFrom(at)
        return answer

    async def answer(self, request: binding_pb2.GateCheckRequest) -> binding_pb2.GateCheckResponse:
        return await self.run(self.ask(request))


async def refuse(context: "grpc.aio.ServicerContext[Any, Any]", refused: Refused) -> NoReturn:
    """Ends a call the runtime does not run a check for, with its reason code where one applies."""
    if refused.reason is None:
        await context.abort(refused.code, refused.message)
    await abort(context, ServiceError(refused.code, refused.reason, refused.message), DOMAIN)


class GateServicer(binding_pb2_grpc.FlowServiceServicer):
    """The flow port of a runtime that serves the gate: GateCheck. Only a Monitoring System serves
    VerifyRead (Section 9.6) and ReadState."""

    def __init__(self, gate: GateChecks) -> None:
        self.gate = gate

    async def GateCheck(
        self,
        request: binding_pb2.GateCheckRequest,
        context: "grpc.aio.ServicerContext[binding_pb2.GateCheckRequest, binding_pb2.GateCheckResponse]",
    ) -> binding_pb2.GateCheckResponse:
        try:
            ask = self.gate.ask(request)
        except Refused as refused:
            await refuse(context, refused)
        return await self.gate.run(ask)

    async def VerifyRead(
        self,
        request: binding_pb2.VerifyReadRequest,
        context: "grpc.aio.ServicerContext[binding_pb2.VerifyReadRequest, binding_pb2.VerifyReadResponse]",
    ) -> binding_pb2.VerifyReadResponse:
        message = f"the runtime of {self.gate.capability} serves no reads; its Monitoring System does"
        await context.abort(grpc.StatusCode.UNIMPLEMENTED, message)

    async def ReadState(
        self,
        request: binding_pb2.ReadStateRequest,
        context: "grpc.aio.ServicerContext[binding_pb2.ReadStateRequest, binding_pb2.ReadStateResponse]",
    ) -> binding_pb2.ReadStateResponse:
        message = f"the runtime of {self.gate.capability} serves no reads; its Monitoring System does"
        await context.abort(grpc.StatusCode.UNIMPLEMENTED, message)

    # The flows are the binding layer's, which the flow port serves beside these (u6g.binding.flows.FlowPort)

    async def Observations(
        self, request: binding_pb2.Subscribe, context: "grpc.aio.ServicerContext[Any, Any]"
    ) -> AsyncIterator[binding_pb2.FlowMessage]:
        await _unserved(context)
        yield binding_pb2.FlowMessage()

    async def Insights(
        self, request: binding_pb2.Subscribe, context: "grpc.aio.ServicerContext[Any, Any]"
    ) -> AsyncIterator[binding_pb2.FlowMessage]:
        await _unserved(context)
        yield binding_pb2.FlowMessage()

    async def Feedback(
        self, request: binding_pb2.Subscribe, context: "grpc.aio.ServicerContext[Any, Any]"
    ) -> AsyncIterator[binding_pb2.FlowMessage]:
        await _unserved(context)
        yield binding_pb2.FlowMessage()

    async def Intent(
        self, request: binding_pb2.FlowMessage, context: "grpc.aio.ServicerContext[Any, Any]"
    ) -> binding_pb2.IntentReceipt:
        await _unserved(context)

    async def Probe(
        self, request: binding_pb2.ProbeRequest, context: "grpc.aio.ServicerContext[Any, Any]"
    ) -> binding_pb2.ProbeResult:
        await _unserved(context)


async def _unserved(context: "grpc.aio.ServicerContext[Any, Any]") -> NoReturn:
    message = "the runtime's checks serve no flows; its binding layer does"
    await context.abort(grpc.StatusCode.UNIMPLEMENTED, message)
    raise RuntimeError(message)


# The model check, which every runtime runs (Section 15.4, item 2; Section 3.3)

ModelMismatches = Callable[[logic_pb2.DescribeResponse], Awaitable[list[str]]]
"""What a capability compares besides the build: an Analytics Engine its models and its feature set."""


def described(answer: logic_pb2.DescribeResponse) -> dict[str, Any]:
    """What Describe answered, as evidence."""
    return {
        "imageDigest": answer.image_digest,
        "parametersDigest": answer.parameters_digest,
        "sourceRevision": answer.source_revision,
        "sdkVersion": answer.sdk_version,
        "models": [{"hook": m.hook, "digest": m.digest} for m in answer.models],
    }


async def model_check(
    logic: Logic,
    config: RuntimeConfig,
    ask: Ask,
    faults: FaultLog,
    more: ModelMismatches | None = None,
) -> Found:
    """Describe within the check's time, compared with the descriptor's pins: the image and the parameter
    block, and what the capability compares besides. A difference, or no description, fails with GATE-MODEL
    and is recorded as a fault of the logic."""
    try:
        answer = await asyncio.wait_for(logic.describe(ask.within_s), ask.within_s)
    except (LogicError, TimeoutError) as err:
        mismatches = [f"no description of the build: {str(err) or type(err).__name__}"]
        evidence: dict[str, Any] = {}
    else:
        mismatches = list(check_build(answer, config).mismatches)
        if more is not None:
            mismatches += await more(answer)
        evidence = described(answer)
    evidence["pinned"] = {"imageDigest": str(config.logic.image), "descriptor": str(config.descriptor.digest)}
    if mismatches:
        evidence["mismatches"] = mismatches
        faults.record(Fault(FaultKind.GATE_MODEL, None, "; ".join(mismatches)))
    return Found(not mismatches, evidence)


__all__ = [
    "CHECKS",
    "DOMAIN",
    "GATE_OUTCOME",
    "Ask",
    "Check",
    "Found",
    "GateChecks",
    "GateServicer",
    "GateTrace",
    "ModelMismatches",
    "Refused",
    "described",
    "evidence_struct",
    "margin_of",
    "model_check",
    "refuse",
    "trace_id_of",
]
