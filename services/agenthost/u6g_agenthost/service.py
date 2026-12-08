"""The agent host's AuthorityService (specification Section 15.3, Annex A): each runtime watches its
instance's enforced copy on WatchAuthority, the current snapshot first and then every change, and reports its
events on ReportEvent: binding faults, overruns, suppressions, budgets, conformance faults and the rest of
Annex A, which the demotion engine counts against the thresholds of the instance's grant, lowering the copy at
once where one holds (Section 15.5; u6g_agenthost.demotion). The acknowledgement names the copy's version once
the event is counted, that of the lowered copy where the event lowered it.

A watch of an instance the agent host does not hold, or of another generation, is refused with
FAILED_PRECONDITION and the reason code PRE-AUTHORITY-UNKNOWN, and the runtime's copy stays unknown."""

from collections import Counter, deque
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any

import grpc
import grpc.aio
from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g.errors import ServiceError, abort

from u6g_agenthost.copies import Copies, CopyRefused
from u6g_agenthost.demotion import DemotionEngine

DOMAIN = "agenthost.unity6g.io"
"""The domain of the agent host's refusals, as ErrorInfo names it."""
KEPT = 1000
"""The events kept per instance and generation, the latest ones."""


@dataclass
class Events:
    """The runtimes' events, counted per instance, generation and kind, the latest kept in order."""

    counts: Counter[tuple[str, int, int]] = field(default_factory=Counter)
    latest: dict[tuple[str, int], deque[authority_pb2.RuntimeEvent]] = field(default_factory=dict)

    def record(self, event: authority_pb2.RuntimeEvent) -> None:
        self.counts[(event.instance, event.generation, event.kind)] += 1
        kept = self.latest.setdefault((event.instance, event.generation), deque(maxlen=KEPT))
        kept.append(event)

    def count(self, instance: str, generation: int, kind: int) -> int:
        return self.counts[(instance, generation, kind)]


class AuthorityServicer(authority_pb2_grpc.AuthorityServiceServicer):
    """WatchAuthority and ReportEvent over the agent host's enforced copies."""

    def __init__(self, copies: Copies, events: Events, demotion: DemotionEngine) -> None:
        self.copies = copies
        self.events = events
        self.demotion = demotion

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
        try:
            copy = await self.copies.copy(request.instance, request.generation)
        except CopyRefused as err:
            await _refuse(context, err)
            return authority_pb2.Ack()
        self.events.record(request)
        lowered = await self.demotion.event(request)
        return authority_pb2.Ack(version=copy["spec"]["version"] if lowered is None else lowered)


async def _refuse(context: "grpc.aio.ServicerContext[Any, Any]", err: CopyRefused) -> None:
    await abort(
        context,
        ServiceError(grpc.StatusCode.FAILED_PRECONDITION, "PRE-AUTHORITY-UNKNOWN", err.reasons[0]),
        DOMAIN,
    )
