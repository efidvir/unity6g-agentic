"""The binding layer of a runtime: the flows of its bindings over the transports the binding manager
realized (specification Sections 14.2 and 14.5, Annex A.1; docs/design/runtime-process.md).

Each binding has a serving end and a calling end (u6g_agenthost.bindings.serving): observations, insights
and feedback are server streams of the producer's runtime, which the consumer's subscribes to; an intent is a
unary call of the Decision Engine's runtime to the Actuator's. A local binding is served on its socket on the
pod's shared volume, without TLS; a direct one on the serving runtime's flow port, over mutual TLS, the
caller's SPIFFE ID being the binding's peer. A message is a FlowMessage: a fresh identity, the producer's
generation, the contract, the document's JSON form as the stream layer's records carry it, so that the digests
bound to the document hold, its egress, and its place in the producer's epoch.

The producing end of a server stream keeps the latest OUTBOX messages of each binding. A subscription of a
binding delivered at least once receives those after the last its consumer processed, as Subscribe names it
by the producer's epoch and the message's place, then each one published; one delivered at most once
receives those published from then on. The consuming end subscribes from the last message it processed, and
again after a loss with a delay that doubles up to the ceiling, each loss reported once as a BINDING_FAULT; it
delivers each message of its binding and generation whose identity is none of the latest SEEN it took, and a
probe to nothing.

The Decision Engine's runtime sends its intents of each binding in order, each again with the same identity
until a receipt answers it or the intent's validity ends, which counts as a BINDING_FAULT. The Actuator's
runtime answers each intent with a receipt: ACCEPTED once delivered, DUPLICATE for an identity it took
already, REFUSED with the code of the check that rejected it.

The serving end refuses a call of a binding it does not serve for the flow, one on another transport than the
binding's realization, and one whose caller is not the binding's peer, with PERMISSION_DENIED and ING-ORIGIN,
one of another generation with FAILED_PRECONDITION and GEN-STALE, and one of a binding whose realization it
has not taken yet with UNAVAILABLE, as the calling end may take it first.

The probe (Section 14.3): the agent host asks the runtime at a binding's calling end, which sends one probe
over the binding, a subscription asking for one or an intent marked as one, and answers whether it arrived and
validated within the deadline, with its latency. The probe names the version of the binding's realization;
the runtime answers it pending while the set of the realized bindings it holds is of an earlier version, or
while the serving end does not answer yet (UNAVAILABLE), and the agent host asks again
(u6g_agenthost.links).

follow(realized) opens what a set of the realized bindings holds and the layer does not, opens again a
binding whose realization changed, and closes one the set left; a binding over the Data Continuum waits for
the stream layer's client, which follows."""

import asyncio
import contextlib
import json
import logging
import time
import uuid
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, NoReturn, Protocol

import grpc
import grpc.aio
from google.protobuf import duration_pb2, timestamp_pb2

from u6g.authority.bindings import RealizedBinding, RealizedSet
from u6g.binding.v1 import binding_pb2, binding_pb2_grpc
from u6g.errors import ServiceError, abort, reason_of
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.identity import Credentials, channel_of, peer_of
from u6g.runtime.gate import GateServicer
from u6g.runtime.pipeline import Bindings, Cycle, Inbound, Outcome

logger = logging.getLogger(__name__)

DOMAIN = "u6g.binding.v1.FlowService"
OUTBOX = 1000
"""The messages a producing end keeps of each server stream, the latest ones, for its consumers to resume."""
SEEN = 1000
"""The identities a consuming end keeps of each binding, the latest ones: a repeat among them runs once."""
STREAMS = {"observation": "Observations", "insight": "Insights", "outcome": "Feedback"}
"""The server stream of each flow, as the FlowService names it."""
LOCAL, DIRECT = "local", "direct"

Deliver = Callable[[Inbound], Awaitable[Cycle | None]]
Report = Callable[[str, str], None]
"""A binding's fault, by the binding and what failed, which the process reports as a BINDING_FAULT."""


class Flows(Protocol):
    """The flows a binding layer serves: the subscriptions and intents of the bindings it serves, and the
    probe of those it calls, by the transport the call came on."""

    def subscribe(
        self, flow: str, request: binding_pb2.Subscribe, context: Any, transport: str
    ) -> AsyncIterator[binding_pb2.FlowMessage]: ...

    async def intent(
        self, request: binding_pb2.FlowMessage, context: Any, transport: str
    ) -> binding_pb2.IntentReceipt: ...

    async def probe(self, request: binding_pb2.ProbeRequest, context: Any) -> binding_pb2.ProbeResult: ...


def _timestamp(seconds: float) -> timestamp_pb2.Timestamp:
    found = timestamp_pb2.Timestamp()
    found.FromNanoseconds(int(seconds * 1e9))
    return found


def _seconds(timestamp: timestamp_pb2.Timestamp) -> float:
    return float(timestamp.ToNanoseconds()) / 1e9


def _validity(document: Mapping[str, Any]) -> float | None:
    """The end of an intent's validity, in seconds since the epoch; None where it names none."""
    envelope = document.get("envelope")
    found = envelope.get("validUntil") if isinstance(envelope, Mapping) else None
    if not isinstance(found, str):
        return None
    try:
        return datetime.fromisoformat(found.replace("Z", "+00:00")).astimezone(UTC).timestamp()
    except ValueError:
        return None


def _contract(document: Mapping[str, Any]) -> str:
    envelope = document.get("envelope")
    found = envelope.get("contract") if isinstance(envelope, Mapping) else None
    return found if isinstance(found, str) else ""


@dataclass
class _Seen:
    """The latest identities taken on a binding."""

    order: deque[str] = field(default_factory=lambda: deque(maxlen=SEEN))
    held: set[str] = field(default_factory=set)

    def take(self, identity: str) -> bool:
        """Takes an identity; False where it was taken already."""
        if identity in self.held:
            return False
        if len(self.order) == SEEN:
            self.held.discard(self.order[0])
        self.order.append(identity)
        self.held.add(identity)
        return True


class _Outbox:
    """The messages of one server stream the runtime produces, the latest OUTBOX of them."""

    def __init__(self, epoch: str, replays: bool) -> None:
        self.epoch = epoch
        self.replays = replays
        self.sequence = 0
        self.messages: deque[binding_pb2.FlowMessage] = deque(maxlen=OUTBOX)
        self.changed = asyncio.Condition()
        self.closed = False
        self.streams = 0
        """The subscriptions streaming now."""

    async def put(self, message: binding_pb2.FlowMessage) -> None:
        async with self.changed:
            self.sequence += 1
            message.epoch = self.epoch
            message.sequence = self.sequence
            self.messages.append(message)
            self.changed.notify_all()

    async def close(self) -> None:
        async with self.changed:
            self.closed = True
            self.changed.notify_all()

    async def stream(self, epoch: str, after: int) -> AsyncIterator[binding_pb2.FlowMessage]:
        """The messages after the one named, where the binding replays and the epoch is this producer's (from
        the oldest kept for another epoch), else from now on; until the outbox closes."""
        if not self.replays:
            sent = self.sequence
        elif epoch == self.epoch:
            sent = after
        else:
            sent = 0
        self.streams += 1
        try:
            while True:
                async with self.changed:
                    while not self.closed and self.sequence <= sent:
                        await self.changed.wait()
                    if self.closed:
                        return
                    pending = [m for m in self.messages if m.sequence > sent]
                for message in pending:
                    sent = message.sequence
                    yield message
        finally:
            self.streams -= 1


class _Sender:
    """The intents of one binding the runtime produces, sent in order, each until a receipt answers it or its
    validity ends."""

    def __init__(self, layer: "FlowBindings", binding: str) -> None:
        self.layer = layer
        self.binding = binding
        self.queue: asyncio.Queue[tuple[binding_pb2.FlowMessage, float | None]] = asyncio.Queue()
        self.task = asyncio.ensure_future(self.run())

    async def run(self) -> None:
        while True:
            message, until = await self.queue.get()
            await self.send(message, until)

    async def send(self, message: binding_pb2.FlowMessage, until: float | None) -> None:
        first, ceiling = self.layer.retry
        delay = first
        while True:
            receipt, problem = await self.layer.call_intent(self.binding, message)
            if receipt is not None:
                if receipt.result == binding_pb2.IntentReceipt.REFUSED:
                    logger.warning(
                        "the intent %s on %s was refused: %s %s",
                        message.id,
                        self.binding,
                        receipt.reason_code,
                        receipt.detail,
                    )
                return
            if until is None or self.layer.wall() + delay > until:
                self.layer.fault(
                    self.binding, f"the intent {message.id} unanswered within its validity: {problem}"
                )
                return
            await asyncio.sleep(delay)
            delay = min(delay * 2, ceiling)


class _Inbox:
    """One server stream the runtime consumes: subscribed from the last message processed, again after each
    loss."""

    def __init__(self, layer: "FlowBindings", binding: str, flow: str, realized: RealizedBinding) -> None:
        self.layer = layer
        self.binding = binding
        self.flow = flow
        self.realized = realized
        self.epoch = ""
        self.after = 0
        self.seen = _Seen()
        self.lost = False
        self.task = asyncio.ensure_future(self.run())

    async def run(self) -> None:
        first, ceiling = self.layer.retry
        delay = first
        while True:
            problem = await self.subscribe()
            if problem is None:
                delay = first
            elif not self.lost:
                self.lost = True
                self.layer.fault(self.binding, f"the stream of {self.binding} was lost: {problem}")
            await asyncio.sleep(delay)
            delay = min(delay * 2, ceiling)

    async def subscribe(self) -> str | None:
        """One subscription, until it ends: None where it ended without an error."""
        request = binding_pb2.Subscribe(
            binding=self.binding, generation=self.layer.generation, epoch=self.epoch, after=self.after
        )
        channel = self.layer.channel(self.realized)
        try:
            stub = binding_pb2_grpc.FlowServiceStub(channel)
            call = getattr(stub, STREAMS[self.flow])(request)
            async for message in call:
                self.lost = False
                await self.take(message)
        except grpc.aio.AioRpcError as err:
            return f"{err.code().name} {err.details()}"
        finally:
            await channel.close()
        return None

    async def take(self, message: binding_pb2.FlowMessage) -> None:
        """Delivers a message of the binding and generation once, and counts it processed after."""
        if message.binding != self.binding or message.generation != self.layer.generation:
            logger.warning(
                "a message of %s generation %d on %s", message.binding, message.generation, self.binding
            )
            return
        if not message.probe and self.seen.take(message.id):
            try:
                document = json.loads(message.payload)
            except ValueError as err:
                logger.warning("a message on %s that is no JSON document: %s", self.binding, err)
            else:
                egress = (
                    datetime.fromtimestamp(_seconds(message.egress), UTC)
                    if message.HasField("egress")
                    else None
                )
                await self.layer.deliver(Inbound(self.binding, document, egress))
        self.epoch, self.after = message.epoch, message.sequence


@dataclass(frozen=True)
class _End:
    """A binding of the runtime's configuration: the flow it carries and whether the runtime produces it."""

    binding: str
    flow: str
    produces: bool
    delivery: str | None

    @property
    def serves(self) -> bool:
        """Whether the runtime serves the binding: it produces a server stream, or consumes an intent."""
        return self.produces != (self.flow == "intent")


class FlowBindings:
    """The binding layer of one runtime (BindingLayer of u6g.process), serving its flows (Flows)."""

    def __init__(
        self,
        identity: Credentials | grpc.ChannelCredentials | None,
        *,
        retry: tuple[float, float] = (0.05, 2.0),
        call_timeout_s: float = 2.0,
        wall: Callable[[], float] = time.time,
    ) -> None:
        self.identity = identity
        self.retry = retry
        self.call_timeout_s = call_timeout_s
        self.wall = wall
        self.epoch = uuid.uuid4().hex
        self.instance = ""
        self.generation = 0
        self._deliver: Deliver | None = None
        self._report: Report | None = None
        self._ends: dict[str, _End] = {}
        self._realized: dict[str, RealizedBinding] = {}
        self._outboxes: dict[str, _Outbox] = {}
        self._senders: dict[str, _Sender] = {}
        self._inboxes: dict[str, _Inbox] = {}
        self._intents: dict[str, _Seen] = {}
        self._sockets: dict[str, grpc.aio.Server] = {}
        self._version = 0
        """The version of the set of the realized bindings the layer holds."""
        self._closed = False

    # The BindingLayer of the process

    async def open(self, config: RuntimeConfig, deliver: Deliver, report: Report) -> Bindings:
        self.instance, self.generation = str(config.instance), int(config.generation)
        self._deliver, self._report = deliver, report
        for taken in config.inputs:
            self._ends[str(taken.binding)] = _End(str(taken.binding), str(taken.flow), False, None)
        for given in config.outputs:
            delivery = str(given.delivery) if given.delivery is not None else None
            self._ends[str(given.binding)] = _End(str(given.binding), str(given.flow), True, delivery)
        for end in self._ends.values():
            if end.produces and end.flow in STREAMS:
                self._outboxes[end.binding] = _Outbox(self.epoch, end.delivery == "atLeastOnce")
            if end.produces and end.flow == "intent":
                self._senders[end.binding] = _Sender(self, end.binding)
            if not end.produces and end.flow == "intent":
                self._intents[end.binding] = _Seen()
        return self

    async def follow(self, realized: RealizedSet) -> None:
        for name, end in self._ends.items():
            found = realized.bindings.get(name)
            held = self._realized.get(name)
            if found == held:
                continue
            await self._leave(name)
            if found is None:
                continue
            self._realized[name] = found
            if found.kind not in (LOCAL, DIRECT):
                self.fault(name, f"a binding over the {found.kind} waits for the stream layer's client")
                continue
            if found.kind == LOCAL and end.serves:
                await self._serve_socket(name, found)
            if not end.produces and end.flow in STREAMS:
                self._inboxes[name] = _Inbox(self, name, end.flow, found)
        self._version = realized.version

    async def close(self) -> None:
        self._closed = True
        for name in list(self._realized):
            await self._leave(name)
        for outbox in self._outboxes.values():
            await outbox.close()
        for sender in self._senders.values():
            sender.task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await sender.task

    def flows(self) -> Flows:
        return self

    async def _leave(self, name: str) -> None:
        """Closes what the layer opened for a binding's realization."""
        self._realized.pop(name, None)
        inbox = self._inboxes.pop(name, None)
        if inbox is not None:
            inbox.task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await inbox.task
        socket = self._sockets.pop(name, None)
        if socket is not None:
            await socket.stop(None)

    async def _serve_socket(self, name: str, realized: RealizedBinding) -> None:
        path = _socket_path(realized.endpoint)
        if path is None:
            self.fault(name, f"the local binding's endpoint {realized.endpoint!r} is no unix:// socket")
            return
        server = grpc.aio.server()
        binding_pb2_grpc.add_FlowServiceServicer_to_server(FlowPort(None, self, LOCAL), server)
        try:
            server.add_insecure_port(f"unix://{path}")
            await server.start()
        except (RuntimeError, OSError) as err:
            self.fault(name, f"the socket {path} cannot be served: {err}")
            return
        self._sockets[name] = server

    # The producing end

    async def publish(self, binding: str, document: Mapping[str, Any]) -> None:
        end = self._ends.get(binding)
        if end is None or not end.produces:
            raise ValueError(f"the binding {binding} is no output of this runtime")
        message = binding_pb2.FlowMessage(
            binding=binding,
            id=uuid.uuid4().hex,
            generation=self.generation,
            schema=_contract(document),
            payload=json.dumps(document, separators=(",", ":"), ensure_ascii=False).encode(),
            egress=_timestamp(self.wall()),
        )
        if end.flow == "intent":
            await self._senders[binding].queue.put((message, _validity(document)))
        else:
            await self._outboxes[binding].put(message)

    async def call_intent(
        self, binding: str, message: binding_pb2.FlowMessage
    ) -> tuple[binding_pb2.IntentReceipt | None, str]:
        """One call of an intent to the Actuator's runtime: its receipt, or why none came."""
        realized = self._realized.get(binding)
        if realized is None:
            return None, "the binding is not realized yet"
        channel = self.channel(realized)
        try:
            stub = binding_pb2_grpc.FlowServiceStub(channel)
            return await stub.Intent(message, timeout=self.call_timeout_s), ""
        except grpc.aio.AioRpcError as err:
            return None, f"{err.code().name} {err.details()}"
        finally:
            await channel.close()

    def channel(self, realized: RealizedBinding) -> grpc.aio.Channel:
        """The channel to a binding's serving end: its socket, or its flow port over mutual TLS."""
        if realized.kind == LOCAL:
            return grpc.aio.insecure_channel(realized.endpoint or "")
        return channel_of(realized.endpoint or "", self.identity)

    def fault(self, binding: str, detail: str) -> None:
        logger.warning("binding %s: %s", binding, detail)
        if self._report is not None:
            self._report(binding, detail)

    async def deliver(self, inbound: Inbound) -> Cycle | None:
        if self._deliver is None or self._closed:
            return None
        return await self._deliver(inbound)

    # The serving end (Flows)

    async def _admit(self, binding: str, generation: int, context: Any, transport: str, flow: str) -> _End:
        """The binding a call names, where the runtime serves it for the flow, on the transport and to the
        caller of its realization; the call refused otherwise."""
        end = self._ends.get(binding)
        realized = self._realized.get(binding)
        if end is None or not end.serves or end.flow != flow:
            await _refuse(context, "ING-ORIGIN", f"the runtime serves no {flow} binding {binding}")
        if generation != self.generation:
            message = f"generation {generation}, the runtime runs {self.generation}"
            await _refuse(context, "GEN-STALE", message, grpc.StatusCode.FAILED_PRECONDITION)
        if realized is None:
            await _end(
                context, grpc.StatusCode.UNAVAILABLE, f"the runtime holds no realization of {binding} yet"
            )
        if realized.kind != transport:
            await _refuse(
                context, "ING-ORIGIN", f"{binding} is a {realized.kind} binding, called as {transport}"
            )
        if transport == DIRECT:
            caller = peer_of(context)
            if caller != realized.peer:
                await _refuse(
                    context, "ING-ORIGIN", f"the caller {caller} is not {binding}'s peer {realized.peer}"
                )
        return end

    async def subscribe(
        self, flow: str, request: binding_pb2.Subscribe, context: Any, transport: str
    ) -> AsyncIterator[binding_pb2.FlowMessage]:
        await self._admit(request.binding, request.generation, context, transport, flow)
        if request.probe:
            yield binding_pb2.FlowMessage(
                binding=request.binding,
                id=uuid.uuid4().hex,
                generation=self.generation,
                egress=_timestamp(self.wall()),
                epoch=self.epoch,
                probe=True,
            )
            return
        async for message in self._outboxes[request.binding].stream(request.epoch, request.after):
            yield message

    async def intent(
        self, request: binding_pb2.FlowMessage, context: Any, transport: str
    ) -> binding_pb2.IntentReceipt:
        await self._admit(request.binding, request.generation, context, transport, "intent")
        Receipt = binding_pb2.IntentReceipt
        if request.probe:
            return Receipt(result=Receipt.ACCEPTED)
        if not self._intents[request.binding].take(request.id):
            return Receipt(result=Receipt.DUPLICATE)
        try:
            document = json.loads(request.payload)
        except ValueError as err:
            return Receipt(
                result=Receipt.REFUSED, reason_code="ING-SCHEMA", detail=f"no JSON document: {err}"
            )
        egress = datetime.fromtimestamp(_seconds(request.egress), UTC) if request.HasField("egress") else None
        cycle = await self.deliver(Inbound(request.binding, document, egress))
        if cycle is None:
            await _end(context, grpc.StatusCode.UNAVAILABLE, "the runtime takes no inputs: it stops")
        if cycle.outcome in (Outcome.REJECTED, Outcome.DISCARDED):
            code = cycle.faults[0].kind.value if cycle.faults else ""
            detail = cycle.faults[0].detail if cycle.faults else cycle.outcome.value
            return Receipt(result=Receipt.REFUSED, reason_code=code, detail=detail)
        return Receipt(result=Receipt.ACCEPTED)

    async def probe(self, request: binding_pb2.ProbeRequest, context: Any) -> binding_pb2.ProbeResult:
        if request.instance != self.instance:
            await _refuse(
                context, "ING-ORIGIN", f"a probe of {request.instance}, which the runtime does not serve"
            )
        if request.generation != self.generation:
            message = f"generation {request.generation}, the runtime runs {self.generation}"
            await _refuse(context, "GEN-STALE", message, grpc.StatusCode.FAILED_PRECONDITION)
        end = self._ends.get(request.binding)
        if end is None or end.serves:
            await _refuse(context, "ING-ORIGIN", f"the runtime is not the calling end of {request.binding}")
        deadline = request.deadline.ToNanoseconds() / 1e9 if request.HasField("deadline") else 0.0
        if deadline <= 0:
            await _refuse(
                context, "ING-SCHEMA", "the probe names no deadline", grpc.StatusCode.INVALID_ARGUMENT
            )
        if request.version == 0:
            await _refuse(
                context,
                "ING-SCHEMA",
                "the probe names no version of the binding's realization",
                grpc.StatusCode.INVALID_ARGUMENT,
            )
        if self._version < request.version:
            held = self._version
            detail = f"the runtime holds the realized bindings of version {held}, below {request.version}"
            return binding_pb2.ProbeResult(arrived=False, pending=True, detail=detail)
        realized = self._realized.get(request.binding)
        if realized is None:
            detail = f"the realized bindings of version {self._version} hold no realization of it"
            return binding_pb2.ProbeResult(arrived=False, detail=detail)
        if realized.kind not in (LOCAL, DIRECT):
            detail = f"a binding over the {realized.kind} waits for the stream layer's client"
            return binding_pb2.ProbeResult(arrived=False, detail=detail)
        started = time.monotonic()
        try:
            await asyncio.wait_for(self._probe(end, realized), deadline)
        except TimeoutError:
            return binding_pb2.ProbeResult(arrived=False, detail="no answer within the deadline")
        except grpc.aio.AioRpcError as err:
            said = " ".join(p for p in (err.code().name, reason_of(err), err.details()) if p)
            detail = f"the serving end: {said}"
            return binding_pb2.ProbeResult(
                arrived=False, pending=err.code() == grpc.StatusCode.UNAVAILABLE, detail=detail
            )
        except ValueError as err:
            return binding_pb2.ProbeResult(arrived=False, detail=str(err))
        latency = duration_pb2.Duration()
        latency.FromNanoseconds(int((time.monotonic() - started) * 1e9))
        return binding_pb2.ProbeResult(arrived=True, latency=latency)

    async def _probe(self, end: _End, realized: RealizedBinding) -> None:
        """One probe over the binding, returning once it arrived and validated; ValueError where it did
        not."""
        channel = self.channel(realized)
        try:
            stub = binding_pb2_grpc.FlowServiceStub(channel)
            if end.flow == "intent":
                probe = binding_pb2.FlowMessage(
                    binding=end.binding, id=uuid.uuid4().hex, generation=self.generation, probe=True
                )
                receipt = await stub.Intent(probe)
                if receipt.result != binding_pb2.IntentReceipt.ACCEPTED:
                    answer = binding_pb2.IntentReceipt.Result.Name(receipt.result)
                    raise ValueError(f"the probe was answered {answer}")
                return
            request = binding_pb2.Subscribe(binding=end.binding, generation=self.generation, probe=True)
            async for message in getattr(stub, STREAMS[end.flow])(request):
                if (
                    not message.probe
                    or message.binding != end.binding
                    or message.generation != self.generation
                ):
                    raise ValueError("the stream answered no probe of the binding")
                return
            raise ValueError("the stream ended without the probe")
        finally:
            await channel.close()


class FlowPort(binding_pb2_grpc.FlowServiceServicer):
    """A runtime's FlowService on one transport: the capability's checks and reads where given (the flow
    port), and the flows of the binding layer where it serves any."""

    def __init__(self, checks: GateServicer | None, flows: Flows | None, transport: str) -> None:
        self.checks = checks
        self._flows = flows
        self.transport = transport

    async def GateCheck(
        self, request: binding_pb2.GateCheckRequest, context: Any
    ) -> binding_pb2.GateCheckResponse:
        if self.checks is None:
            await _end(context, grpc.StatusCode.UNIMPLEMENTED, "the binding's socket serves no checks")
        return await self.checks.GateCheck(request, context)

    async def VerifyRead(
        self, request: binding_pb2.VerifyReadRequest, context: Any
    ) -> binding_pb2.VerifyReadResponse:
        if self.checks is None:
            await _end(context, grpc.StatusCode.UNIMPLEMENTED, "the binding's socket serves no reads")
        return await self.checks.VerifyRead(request, context)

    async def ReadState(
        self, request: binding_pb2.ReadStateRequest, context: Any
    ) -> binding_pb2.ReadStateResponse:
        if self.checks is None:
            await _end(context, grpc.StatusCode.UNIMPLEMENTED, "the binding's socket serves no reads")
        return await self.checks.ReadState(request, context)

    async def _stream(
        self, flow: str, request: binding_pb2.Subscribe, context: Any
    ) -> AsyncIterator[binding_pb2.FlowMessage]:
        flows = await self._serving(context)
        async for message in flows.subscribe(flow, request, context, self.transport):
            yield message

    async def Observations(
        self, request: binding_pb2.Subscribe, context: Any
    ) -> AsyncIterator[binding_pb2.FlowMessage]:
        async for message in self._stream("observation", request, context):
            yield message

    async def Insights(
        self, request: binding_pb2.Subscribe, context: Any
    ) -> AsyncIterator[binding_pb2.FlowMessage]:
        async for message in self._stream("insight", request, context):
            yield message

    async def Feedback(
        self, request: binding_pb2.Subscribe, context: Any
    ) -> AsyncIterator[binding_pb2.FlowMessage]:
        async for message in self._stream("outcome", request, context):
            yield message

    async def Intent(self, request: binding_pb2.FlowMessage, context: Any) -> binding_pb2.IntentReceipt:
        flows = await self._serving(context)
        return await flows.intent(request, context, self.transport)

    async def Probe(self, request: binding_pb2.ProbeRequest, context: Any) -> binding_pb2.ProbeResult:
        if self.transport != DIRECT:
            await _end(context, grpc.StatusCode.UNIMPLEMENTED, "the agent host probes on the flow port")
        flows = await self._serving(context)
        return await flows.probe(request, context)

    async def _serving(self, context: Any) -> Flows:
        if self._flows is None:
            await _end(context, grpc.StatusCode.UNIMPLEMENTED, "the runtime's binding layer serves no flows")
        return self._flows


async def _refuse(
    context: Any, reason: str, message: str, code: grpc.StatusCode = grpc.StatusCode.PERMISSION_DENIED
) -> NoReturn:
    await abort(context, ServiceError(code, reason, message), DOMAIN)


async def _end(context: Any, code: grpc.StatusCode, message: str) -> NoReturn:
    """Ends a call with its status, without a reason code of the catalog."""
    await context.abort(code, message)
    raise RuntimeError(message)


def _socket_path(endpoint: str | None) -> str | None:
    if endpoint is None or not endpoint.startswith("unix:///"):
        return None
    return endpoint.removeprefix("unix://")


__all__ = ["OUTBOX", "SEEN", "STREAMS", "FlowBindings", "FlowPort", "Flows", "Report"]
