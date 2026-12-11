"""What a capability runtime reports to its agent host (specification Sections 15.3 and 15.5, Annex A): its
faults and the situations it meets, each as a RuntimeEvent of its instance's generation, sent on ReportEvent
in the order they occurred.

Which events. A fault with a kind of conformance fault of Annex C.3 (u6g.runtime.faults) is a
CONFORMANCE_FAULT, its kind in the detail: the conformance faults are the events that count against the agent
itself, and their rate feeds the demotion thresholds. A fault with a kind of event of its own is that event as
well: a deadline overrun is a DEADLINE_OVERRUN beside its conformance fault, a restart of the logic a
LOGIC_RESTARTED, and a message refused at ingress, or an output refused at egress where it counts nothing
against the agent, a REJECTED_MESSAGE. The situations each capability reports beside its faults go as their
kind of event where they have one:

    Monitoring System  sourceLost                                BINDING_FAULT
    Decision Engine    suppressed; budgetSpent and suppressed    SUPPRESSED_INTENT
                       budgetSpent and objectiveUnachievable     BUDGET_EXHAUSTED
    Actuator           refused                                   REJECTED_MESSAGE
                       held                                      TARGET_HELD
                       orphan                                    TARGET_RELEASED
                       closed                                    TRANSACTION_CLOSED

The authority client reports AUTHORITY_UNKNOWN itself, once for each loss (u6g.authority.client). The rest
stays in the runtime's fault log and telemetry: a logic error, a late record, a silent source's fault beside
its event, the gate's model check, and the other situations.

How they travel. Each event takes an identity of its own, the time it occurred and the trace it occurred in,
and waits in a bounded queue for its turn; the event at the head is sent until the agent host acknowledges it,
a failed send tried again after a delay that doubles up to the ceiling. The agent host counts a repeat once,
by its identity, so an acknowledgement the network loses counts nothing twice. An event the agent host refuses
for its form (INVALID_ARGUMENT) is dropped, as sending it again changes nothing; while the agent host holds no
copy of the generation (FAILED_PRECONDITION), the events wait for it. A full queue drops the oldest event
waiting, and the event being sent goes on."""

import asyncio
import contextlib
import dataclasses
import logging
import secrets
import time
from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import grpc
import grpc.aio
from google.protobuf import struct_pb2, timestamp_pb2
from opentelemetry import trace

from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g.runtime.faults import Fault, FaultKind

Event = authority_pb2.RuntimeEvent
type EventKind = authority_pb2.RuntimeEvent.Kind.ValueType

CAPABILITIES = ("ms", "ae", "de", "act")
REJECTED = frozenset(
    {
        FaultKind.ING_ORIGIN,
        FaultKind.ING_ENVELOPE,
        FaultKind.ING_SCHEMA,
        FaultKind.GEN_STALE,
        FaultKind.POST_CONTRACT,
    }
)
"""The faults of a refused message: at ingress, or at egress where it counts nothing against the agent."""
OWN_KINDS: dict[FaultKind, EventKind] = {
    FaultKind.DEADLINE_OVERRUN: Event.DEADLINE_OVERRUN,
    FaultKind.LOGIC_RESTARTED: Event.LOGIC_RESTARTED,
}
"""The faults with a kind of event of their own, beside their conformance fault."""
SITUATIONS: dict[str, dict[tuple[str, str | None], EventKind]] = {
    "ms": {("sourceLost", None): Event.BINDING_FAULT},
    "ae": {},
    "de": {
        ("suppressed", None): Event.SUPPRESSED_INTENT,
        ("budgetSpent", "suppressed"): Event.SUPPRESSED_INTENT,
        ("budgetSpent", "objectiveUnachievable"): Event.BUDGET_EXHAUSTED,
    },
    "act": {
        ("refused", None): Event.REJECTED_MESSAGE,
        ("held", None): Event.TARGET_HELD,
        ("orphan", None): Event.TARGET_RELEASED,
        ("closed", None): Event.TRANSACTION_CLOSED,
    },
}
"""Each capability's situations with a kind of event, by situation and response; a response of None stands
for any."""
KEEP = 1024
"""The events a reporter keeps waiting at most, beside the one it sends; beyond it, the oldest is dropped."""
DEADLINE_S = 5.0
"""How long one send waits for its acknowledgement."""

logger = logging.getLogger(__name__)


def new_event_id() -> str:
    return f"evt-{secrets.token_hex(16)}"


def current_traceparent() -> str:
    """The traceparent of the span the runtime is in, empty outside any."""
    found = trace.get_current_span().get_span_context()
    if not found.is_valid:
        return ""
    return f"00-{found.trace_id:032x}-{found.span_id:016x}-{int(found.trace_flags):02x}"


def described(event: Event) -> str:
    return f"{Event.Kind.Name(event.kind)} {event.reason_code or '-'} {event.id}"


@dataclass(frozen=True)
class Origin:
    """The runtime the events come from: its instance, its generation and its capability."""

    instance: str
    generation: int
    capability: str

    def event(self, kind: EventKind, reason_code: str | None, at: float, detail: Mapping[str, Any]) -> Event:
        stamp = timestamp_pb2.Timestamp()
        stamp.FromNanoseconds(int(at * 1e9))
        found = struct_pb2.Struct()
        found.update({k: v for k, v in detail.items() if v is not None and v != ""})
        return Event(
            instance=self.instance,
            generation=self.generation,
            capability=self.capability,
            kind=kind,
            reason_code=reason_code or "",
            at=stamp,
            detail=found,
            traceparent=current_traceparent(),
        )


def events_of_fault(fault: Fault, origin: Origin) -> list[Event]:
    """The events of one fault, in the order they go: its conformance fault, then its own kind of event."""
    conformance = fault.conformance_kind
    kinds: list[EventKind] = []
    if conformance is not None:
        kinds.append(Event.CONFORMANCE_FAULT)
    own = OWN_KINDS.get(fault.kind)
    if own is None and fault.kind in REJECTED and conformance is None:
        own = Event.REJECTED_MESSAGE
    if own is not None:
        kinds.append(own)
    detail = {
        "fault": fault.kind.value,
        "conformance": conformance,
        "binding": fault.binding,
        "detail": fault.detail,
        "invocation": fault.invocation,
    }
    return [origin.event(kind, fault.kind.reason_code, fault.at, detail) for kind in kinds]


def event_of_situation(event: Any, origin: Origin, at: float) -> Event | None:
    """The event of a situation a capability reports (a MonitoringEvent, AnalyticsEvent, DecisionEvent or
    ActuationEvent), with its fields as the detail; None where the situation has no kind of event."""
    situations = SITUATIONS.get(origin.capability, {})
    situation, response = event.situation, getattr(event, "response", None)
    kind = situations.get((situation, response), situations.get((situation, None)))
    if kind is None:
        return None
    detail = {k: v for k, v in dataclasses.asdict(event).items() if k != "reason_code"}
    return origin.event(kind, event.reason_code, at, detail)


class EventReporter:
    """Sends the events of one capability runtime to its agent host on ReportEvent, in order, each until it
    is acknowledged (the module's docstring).

    report is an EventSink of the authority client; fault is the listener of the runtime's FaultLog; situation
    takes the events the capability's runtime reports beside its faults. run sends until stop; drain waits for
    the queue to empty."""

    def __init__(
        self,
        target: str,
        origin: Origin,
        *,
        credentials: grpc.ChannelCredentials | None = None,
        keep: int = KEEP,
        deadline_s: float = DEADLINE_S,
        retry: tuple[float, float] = (0.05, 2.0),
        wall: Callable[[], float] = time.time,
    ) -> None:
        if origin.capability not in CAPABILITIES:
            raise ValueError(f"the capability {origin.capability!r} is none of {', '.join(CAPABILITIES)}")
        self.origin = origin
        self._target = target
        self._credentials = credentials
        self._keep = keep
        self._deadline_s = deadline_s
        self._retry = retry
        self._wall = wall
        self._queue: deque[Event] = deque()
        self._sending: Event | None = None
        self._wake = asyncio.Event()
        self._empty = asyncio.Event()
        self._empty.set()
        self._stopping = asyncio.Event()
        self.sent = 0
        """The events the agent host acknowledged."""
        self.dropped = 0
        """The events dropped: the oldest of a full queue, and those the agent host refused for their form."""

    @property
    def pending(self) -> int:
        """The events not acknowledged yet: the one being sent and those waiting."""
        return len(self._queue) + (self._sending is not None)

    # The sinks

    def report(self, event: Event) -> None:
        """Queues an event, with an identity of its own where it has none."""
        queued = Event()
        queued.CopyFrom(event)
        if not queued.id:
            queued.id = new_event_id()
        if len(self._queue) >= self._keep:
            self.dropped += 1
            logger.warning("the queue of events is full; %s is dropped", described(self._queue.popleft()))
        self._queue.append(queued)
        self._empty.clear()
        self._wake.set()

    def fault(self, fault: Fault) -> None:
        for event in events_of_fault(fault, self.origin):
            self.report(event)

    def situation(self, event: Any) -> None:
        found = event_of_situation(event, self.origin, self._wall())
        if found is not None:
            self.report(found)

    # Sending

    async def run(self) -> None:
        """Sends the queued events until stopped, each until acknowledged or refused for its form."""
        channel = (
            grpc.aio.secure_channel(self._target, self._credentials)
            if self._credentials is not None
            else grpc.aio.insecure_channel(self._target)
        )
        stub = authority_pb2_grpc.AuthorityServiceStub(channel)
        delay = self._retry[0]
        try:
            while not self._stopping.is_set():
                if self._sending is None:
                    if not self._queue:
                        self._empty.set()
                        self._wake.clear()
                        await self._wake.wait()
                        continue
                    self._sending = self._queue.popleft()
                event = self._sending
                try:
                    await stub.ReportEvent(event, timeout=self._deadline_s)
                except grpc.aio.AioRpcError as err:
                    if err.code() == grpc.StatusCode.INVALID_ARGUMENT:
                        self.dropped += 1
                        self._sending = None
                        logger.error("the agent host refused %s: %s", described(event), err.details())
                        continue
                    await self._pause(delay)
                    delay = min(delay * 2, self._retry[1])
                    continue
                self.sent += 1
                self._sending = None
                delay = self._retry[0]
        finally:
            await channel.close()

    async def drain(self, within_s: float) -> bool:
        """Waits until the agent host acknowledged every event queued, or the time passes; True where none is
        left."""
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._empty.wait(), within_s)
        return self.pending == 0

    async def stop(self) -> None:
        self._stopping.set()
        self._wake.set()

    async def _pause(self, delay: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stopping.wait(), delay)
