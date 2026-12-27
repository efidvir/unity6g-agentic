"""The agent host's AuthorityService (specification Section 15.3, Annex A): each runtime watches its
instance's enforced copy on WatchAuthority, the current snapshot first and then every change, and reports its
events on ReportEvent: binding faults, overruns, suppressions, budgets, conformance faults and the rest of
Annex A (u6g.runtime.events), which the demotion engine counts against the thresholds of the instance's
grant, lowering the copy at once where one holds (Section 15.5; u6g_agenthost.demotion). The acknowledgement
names the copy's version once the event is counted, that of the lowered copy where the event lowered it.

A runtime sends each event until it is acknowledged, so one event may arrive twice: a repeat of an event kept
already, by its id, is acknowledged and counted once. An Actuator's TARGET_HELD and TARGET_RELEASED hold and
release its target across the agents (u6g_agenthost.holds). A runtime's LOGIC_RESTARTED, its ask to restart
its logic after overruns in a row, goes to the lifecycle, which raises the instance's next generation for it
([FW] 3.11; u6g_agenthost.lifecycle). An event without its id, a capability of the
four, a kind or the time it occurred is refused with INVALID_ARGUMENT and ING-SCHEMA, naming every field
missing.

A watch or an event of an instance the agent host does not hold, or of another generation, is refused with
FAILED_PRECONDITION and the reason code PRE-AUTHORITY-UNKNOWN, and the runtime's copy stays unknown.

Each runtime also watches its capability's realized bindings on WatchBindings, the current set first and then
every change (u6g_agenthost.realized; decision of 2026-12-13). A watch without its instance, a capability of
the four or its generation is refused with INVALID_ARGUMENT and ING-SCHEMA, naming every problem; one of a
generation the agent host does not hold with FAILED_PRECONDITION and GEN-STALE."""

from collections import Counter, deque
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from typing import Any

import grpc
import grpc.aio
from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g.errors import ServiceError, abort
from u6g.names import InstanceName

from u6g_agenthost.configuration import CAPABILITIES
from u6g_agenthost.copies import Copies, CopyRefused
from u6g_agenthost.demotion import DemotionEngine
from u6g_agenthost.eventstream import EventStream
from u6g_agenthost.holds import Holds
from u6g_agenthost.realized import BindingsRefused, Realized

DOMAIN = "agenthost.unity6g.io"
"""The domain of the agent host's refusals, as ErrorInfo names it."""
KEPT = 1000
"""The events kept per instance and generation, the latest ones; a repeat of one of them counts once."""


@dataclass
class Events:
    """The runtimes' events, counted per instance, generation and kind, the latest kept in order."""

    counts: Counter[tuple[str, int, int]] = field(default_factory=Counter)
    latest: dict[tuple[str, int], deque[authority_pb2.RuntimeEvent]] = field(default_factory=dict)
    kept_ids: dict[tuple[str, int], set[str]] = field(default_factory=dict)

    def record(self, event: authority_pb2.RuntimeEvent) -> bool:
        """Counts and keeps an event; False for a repeat of an event kept already, which counts nothing."""
        key = (event.instance, event.generation)
        kept = self.latest.setdefault(key, deque(maxlen=KEPT))
        ids = self.kept_ids.setdefault(key, set())
        if event.id in ids:
            return False
        if len(kept) == KEPT:
            ids.discard(kept[0].id)
        kept.append(event)
        ids.add(event.id)
        self.counts[(event.instance, event.generation, event.kind)] += 1
        return True

    def count(self, instance: str, generation: int, kind: int) -> int:
        return self.counts[(instance, generation, kind)]


def form_problems(event: authority_pb2.RuntimeEvent) -> list[str]:
    """What an event lacks of its form; none where it holds."""
    problems = []
    if not event.id:
        problems.append("the event carries no id")
    if event.capability not in CAPABILITIES:
        problems.append(f"the capability {event.capability!r} is none of {', '.join(CAPABILITIES)}")
    if event.kind == authority_pb2.RuntimeEvent.KIND_UNSPECIFIED:
        problems.append("the event names no kind")
    elif event.kind not in authority_pb2.RuntimeEvent.Kind.values():
        problems.append(f"the kind {event.kind} is none of the kinds of event")
    if not event.HasField("at"):
        problems.append("the event carries no time")
    return problems


def watch_problems(request: authority_pb2.WatchBindingsRequest) -> list[str]:
    """What a watch of the bindings lacks of its form; none where it holds."""
    problems = []
    try:
        InstanceName.parse(request.instance)
    except ValueError as err:
        problems.append(f"the instance {request.instance!r} is no instance: {err}")
    if request.capability not in CAPABILITIES:
        problems.append(f"the capability {request.capability!r} is none of {', '.join(CAPABILITIES)}")
    if request.generation < 1:
        problems.append("the watch names no generation")
    return problems


class AuthorityServicer(authority_pb2_grpc.AuthorityServiceServicer):
    """WatchAuthority and ReportEvent over the agent host's enforced copies, and WatchBindings over the
    bindings it realized."""

    def __init__(
        self,
        copies: Copies,
        events: Events,
        demotion: DemotionEngine,
        holds: Holds,
        realized: Realized,
        stream: EventStream | None = None,
        restarts: Callable[[str, int, str], None] | None = None,
    ) -> None:
        self.copies = copies
        self.events = events
        self.demotion = demotion
        self.holds = holds
        self.realized = realized
        self.stream = stream
        """Where each event recorded goes for evaluation: the domain's topic of runtime events."""
        self.restarts = restarts
        """Where a runtime's ask to restart its logic goes: the lifecycle, which raises the instance's next
        generation for it ([FW] 3.11)."""

    async def WatchAuthority(
        self, request: authority_pb2.WatchRequest, context: "grpc.aio.ServicerContext[Any, Any]"
    ) -> AsyncIterator[authority_pb2.AuthoritySnapshot]:
        try:
            await self.copies.copy(request.instance, request.generation)
        except CopyRefused as err:
            await _refuse(context, err)
            return
        async for snapshot in self.copies.watch(request.instance, request.generation, 0):
            yield snapshot

    async def ReportEvent(
        self, request: authority_pb2.RuntimeEvent, context: "grpc.aio.ServicerContext[Any, Any]"
    ) -> authority_pb2.Ack:
        problems = form_problems(request)
        if problems:
            refusal = ServiceError(grpc.StatusCode.INVALID_ARGUMENT, "ING-SCHEMA", "; ".join(problems))
            await abort(context, refusal, DOMAIN)
            return authority_pb2.Ack()
        try:
            copy = await self.copies.copy(request.instance, request.generation)
        except CopyRefused as err:
            await _refuse(context, err)
            return authority_pb2.Ack()
        if not self.events.record(request):
            return authority_pb2.Ack(version=copy["spec"]["version"])
        if self.stream is not None:
            self.stream.put(request)
        await self.holds.event(request)
        if request.kind == authority_pb2.RuntimeEvent.LOGIC_RESTARTED and self.restarts is not None:
            asked = f"the {request.capability} runtime asked a restart of its logic"
            self.restarts(request.instance, request.generation, asked)
        lowered = await self.demotion.event(request)
        return authority_pb2.Ack(version=copy["spec"]["version"] if lowered is None else lowered)

    async def WatchBindings(
        self, request: authority_pb2.WatchBindingsRequest, context: "grpc.aio.ServicerContext[Any, Any]"
    ) -> AsyncIterator[authority_pb2.RealizedBindings]:
        problems = watch_problems(request)
        if problems:
            refusal = ServiceError(grpc.StatusCode.INVALID_ARGUMENT, "ING-SCHEMA", "; ".join(problems))
            await abort(context, refusal, DOMAIN)
            return
        try:
            await self.realized.held(request.instance, request.generation)
        except BindingsRefused as err:
            refusal = ServiceError(grpc.StatusCode.FAILED_PRECONDITION, "GEN-STALE", err.reason)
            await abort(context, refusal, DOMAIN)
            return
        async for found in self.realized.watch(request.instance, request.generation, request.capability):
            yield found

    async def GetBindings(
        self, request: authority_pb2.WatchBindingsRequest, context: "grpc.aio.ServicerContext[Any, Any]"
    ) -> authority_pb2.RealizedBindings:
        """The capability's realized bindings now, refused as WatchBindings is ([FW] 3.11)."""
        problems = watch_problems(request)
        if problems:
            refusal = ServiceError(grpc.StatusCode.INVALID_ARGUMENT, "ING-SCHEMA", "; ".join(problems))
            await abort(context, refusal, DOMAIN)
        try:
            return await self.realized.bindings(request.instance, request.generation, request.capability)
        except BindingsRefused as err:
            refusal = ServiceError(grpc.StatusCode.FAILED_PRECONDITION, "GEN-STALE", err.reason)
            await abort(context, refusal, DOMAIN)


async def _refuse(context: "grpc.aio.ServicerContext[Any, Any]", err: CopyRefused) -> None:
    await abort(
        context,
        ServiceError(grpc.StatusCode.FAILED_PRECONDITION, "PRE-AUTHORITY-UNKNOWN", err.reasons[0]),
        DOMAIN,
    )
