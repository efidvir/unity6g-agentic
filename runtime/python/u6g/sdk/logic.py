"""The contributor's side of the logic service (specification Sections 3.3 and 24.9, Annex A).

A capability's logic implements one call of LogicService: Collect for a Monitoring System, Analyze for an
Analytics Engine, Decide for a Decision Engine, Translate for an Actuator. The runtime calls it with a
deadline over the socket of the volume the two containers share; the logic has no network, identity or
credentials.

- serve() runs a logic as LogicService on the shared socket, with Describe answering its build;
- InProcessLogic runs it in the runtime's process, for the harness and the tests;
- the builders form the messages the four calls answer with."""

import asyncio
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

import grpc
import grpc.aio
from google.protobuf import json_format, struct_pb2, timestamp_pb2
from google.protobuf.message import Message

from u6g.logic.v1 import logic_pb2, logic_pb2_grpc
from u6g.runtime.digest import canonical_digest
from u6g.runtime.latency import SlidingQuantile
from u6g.runtime.logic import CAPABILITY_METHOD, LOGIC_SOCKET, DeadlineExceeded, LogicError

SDK_VERSION = "0.1.0"


class CollectLogic(Protocol):
    async def collect(self, request: logic_pb2.CollectRequest) -> logic_pb2.CollectResponse: ...


class AnalyzeLogic(Protocol):
    async def analyze(self, request: logic_pb2.AnalyzeRequest) -> logic_pb2.AnalyzeResponse: ...


class DecideLogic(Protocol):
    async def decide(self, request: logic_pb2.DecideRequest) -> logic_pb2.DecideResponse: ...


class TranslateLogic(Protocol):
    async def translate(self, request: logic_pb2.TranslateRequest) -> logic_pb2.TranslateResponse: ...


METHODS = {"ms": "collect", "ae": "analyze", "de": "decide", "act": "translate"}
"""The method of the contributor's logic for each capability."""


@dataclass(frozen=True)
class Build:
    """The identity of a logic's build, which Describe answers and the gate compares with the descriptor."""

    image_digest: str = ""
    source_revision: str = ""
    parameters: Mapping[str, Any] | None = None
    """The parameter block the logic loaded; Describe answers its canonical digest."""
    models: Sequence[tuple[str, str]] = ()
    """The embedded models loaded: hook and digest."""

    def describe(self, fallback_active: bool = False) -> logic_pb2.DescribeResponse:
        answer = logic_pb2.DescribeResponse(
            image_digest=self.image_digest,
            source_revision=self.source_revision,
            sdk_version=SDK_VERSION,
            fallback_active=fallback_active,
        )
        if self.parameters is not None:
            answer.parameters_digest = canonical_digest(dict(self.parameters))
        for hook, digest in self.models:
            answer.models.add(hook=hook, digest=digest)
        return answer


def _method(logic: Any, capability: str) -> Any:
    method = getattr(logic, METHODS.get(capability, ""), None)
    if method is None:
        raise LogicError(
            f"the logic has no {METHODS.get(capability, capability)} for the capability {capability}"
        )
    return method


class InProcessLogic:
    """A logic in the runtime's process: the runtime's Logic for the harness and the tests. The deadline holds
    as over the socket, on the event loop's clock and on the processor's: an answer later than it is
    abandoned. The latency of every answer is kept."""

    def __init__(self, logic: Any, build: Build | None = None) -> None:
        self.logic = logic
        self.build = build or Build()
        self.calls = 0
        self.latency = SlidingQuantile()

    async def invoke(self, capability: str, request: Message, deadline: float) -> Message:
        method = _method(self.logic, capability)
        self.calls += 1
        start = time.perf_counter()
        try:
            async with asyncio.timeout(deadline):
                answer: Message = await method(request)
        except TimeoutError as err:
            raise DeadlineExceeded(f"no answer within {deadline:.3f} s") from err
        except LogicError:
            raise
        except Exception as err:  # what the logic raises is an error of the logic
            raise LogicError(f"{type(err).__name__}: {err}") from err
        elapsed = time.perf_counter() - start
        self.latency.record(elapsed)
        if elapsed > deadline:
            raise DeadlineExceeded(f"an answer after {elapsed:.3f} s, the deadline is {deadline:.3f} s")
        if not isinstance(answer, Message):
            raise LogicError(
                f"the logic answered with a {type(answer).__name__}: a call is answered by a message"
            )
        return answer

    async def describe(self, deadline: float) -> logic_pb2.DescribeResponse:
        return self.build.describe()


class LogicServicer(logic_pb2_grpc.LogicServiceServicer):
    """LogicService for one capability's logic: its own call answered, the others refused."""

    def __init__(self, logic: Any, capability: str, build: Build | None = None) -> None:
        self._method = _method(logic, capability)
        self._name = CAPABILITY_METHOD[capability]
        self._build = build or Build()

    async def _call(self, name: str, request: Message, context: Any) -> Message:
        if name != self._name:
            await context.abort(grpc.StatusCode.UNIMPLEMENTED, f"this logic serves {self._name}")
        try:
            answer: Message = await self._method(request)
        except Exception as err:  # the runtime receives the error as the status of the call
            await context.abort(grpc.StatusCode.INTERNAL, f"{type(err).__name__}: {err}")
        return answer

    async def Collect(self, request: Any, context: Any) -> Any:
        return await self._call("Collect", request, context)

    async def Analyze(self, request: Any, context: Any) -> Any:
        return await self._call("Analyze", request, context)

    async def Decide(self, request: Any, context: Any) -> Any:
        return await self._call("Decide", request, context)

    async def Translate(self, request: Any, context: Any) -> Any:
        return await self._call("Translate", request, context)

    async def Describe(self, request: Any, context: Any) -> Any:
        return self._build.describe()


async def serve(
    logic: Any, capability: str, *, socket: str = LOGIC_SOCKET, build: Build | None = None
) -> None:
    """Serves a logic as LogicService on the shared socket until cancelled."""
    server = grpc.aio.server()
    logic_pb2_grpc.add_LogicServiceServicer_to_server(LogicServicer(logic, capability, build), server)
    server.add_insecure_port(f"unix://{socket}")
    await server.start()
    try:
        await server.wait_for_termination()
    finally:
        await server.stop(None)


# The builders


def struct(values: Mapping[str, Any]) -> struct_pb2.Struct:
    block = struct_pb2.Struct()
    block.update(dict(values))
    return block


def as_dict(block: struct_pb2.Struct) -> dict[str, Any]:
    return dict(json_format.MessageToDict(block))


def timestamp(moment: datetime) -> timestamp_pb2.Timestamp:
    stamp = timestamp_pb2.Timestamp()
    stamp.FromDatetime(moment.astimezone(UTC))
    return stamp


def record(
    source: str,
    target: str,
    metric: str,
    value: Any,
    *,
    event: datetime | None = None,
    batch: int | None = None,
    position: int = 0,
) -> logic_pb2.Record:
    """A shaped record of a catalog metric, naming its raw batch as the runtime reads it:
    <index>:<position>."""
    shaped = logic_pb2.Record(
        source=source,
        object=target,
        metric=metric,
        source_ref=f"{batch}:{position}" if batch is not None else "",
    )
    if isinstance(value, bool):
        shaped.value.bool_value = value
    elif isinstance(value, int | float):
        shaped.value.number_value = float(value)
    else:
        shaped.value.string_value = str(value)
    if event is not None:
        shaped.event_time.CopyFrom(timestamp(event))
    return shaped


def insight(
    insight_type: str,
    subject: str,
    payload: Mapping[str, Any],
    *,
    confidence: float,
    used: Sequence[str] = (),
) -> logic_pb2.ProducedInsight:
    return logic_pb2.ProducedInsight(
        insight_type=insight_type,
        subject=subject,
        payload=struct(payload),
        confidence=confidence,
        used_inputs=list(used),
    )


def proposal(
    action_type: str,
    targets: Sequence[str],
    parameters: Mapping[str, Any],
    *,
    reason_code: str,
    insights: Sequence[str] = (),
    objectives: Sequence[str] = (),
    constraints: Sequence[str] = (),
    validity_s: float = 60.0,
    urgency: int = 1,
    confidence: float = 1.0,
    explanation: Mapping[str, Any] | None = None,
) -> logic_pb2.ProposedIntent:
    proposed = logic_pb2.ProposedIntent(
        action_type=action_type,
        targets=list(targets),
        parameters=struct(parameters),
        urgency=urgency,
        confidence=confidence,
        rationale=logic_pb2.Rationale(
            insights=list(insights),
            objectives=list(objectives),
            constraints=list(constraints),
            reason_code=reason_code,
        ),
    )
    proposed.validity.FromTimedelta(timedelta(seconds=validity_s))
    if explanation is not None:
        proposed.explanation.CopyFrom(struct(explanation))
    return proposed


def command(operation: str, target: str, body: Mapping[str, Any], order: int = 0) -> logic_pb2.Command:
    return logic_pb2.Command(operation=operation, target=target, body=struct(body), order=order)


__all__ = [
    "METHODS",
    "SDK_VERSION",
    "AnalyzeLogic",
    "Build",
    "CollectLogic",
    "DecideLogic",
    "InProcessLogic",
    "LogicServicer",
    "TranslateLogic",
    "as_dict",
    "command",
    "insight",
    "proposal",
    "record",
    "serve",
    "struct",
    "timestamp",
]
