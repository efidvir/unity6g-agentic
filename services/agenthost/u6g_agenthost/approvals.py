"""The approval service, its runtimes' side (specification Section 11.7, Annex A's ApprovalService;
[FW] 3.4.7): an agent's intents that need approval arrive as recommendations, an approver outside the agent
decides each, and the agent's Decision Engine follows the decisions.

- Recommend takes the recommendation of an instance and generation the agent host holds, whose authority
  emits decisions (advisory, or a closed loop under a situation's advisory response), and keeps it until its
  intent's validity ends; it answers with the ticket, rec-<32 hex>, and that end. The same intent recommended
  again answers the same ticket, and one whose validity has ended expires at once.
- decide: an approver approves a recommendation that waits, with the approval's reference (apr-<32 hex>), or
  declines it, each decision naming who decided and when. The approvers' side, GET /v1/recommendations and
  POST /v1/recommendations/{id}:approve and :decline, follows with their sign-in.
- A recommendation undecided when its intent's validity ends expires (expire, which run calls as each ends).
- WatchDecisions sends the decisions on the recommendations of an instance's generation, those made before the
  watch first and then each as it is made. A decision stays until its intent's validity ends, so a Decision
  Engine that watches again receives it again, and takes it once by its recommendation.

Refused: a recommendation without its form, with INVALID_ARGUMENT and ING-SCHEMA naming every problem; of an
instance or generation the agent host does not hold, with FAILED_PRECONDITION and PRE-AUTHORITY-UNKNOWN; of
an authority that emits no decision, with FAILED_PRECONDITION and PRE-AUTHORITY-STATE. The recommendations
live in the agent host's process: a restart drops those waiting, and the Decision Engine forgets its own as
their validity ends."""

import asyncio
import contextlib
import json
import logging
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import grpc
import grpc.aio
from google.protobuf import json_format, timestamp_pb2
from pydantic import ValidationError
from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g.contracts import Intent
from u6g.errors import ServiceError, abort

from u6g_agenthost.copies import Copies, CopyRefused
from u6g_agenthost.service import DOMAIN

DECIDING = ("advisory", "closedLoopReduced", "closedLoopFull")
"""The authority states that emit decisions, and so recommendations."""

Decision = authority_pb2.ApprovalDecision

logger = logging.getLogger(__name__)


class RecommendationRefused(Exception):
    """A recommendation the service does not take: the status, the reason code and every problem found."""

    def __init__(self, code: grpc.StatusCode, reason: str, problems: list[str]) -> None:
        super().__init__("; ".join(problems))
        self.code = code
        self.reason = reason
        self.problems = problems


class NotWaiting(LookupError):
    """A decision on a recommendation that waits for none: unknown, decided already or expired."""


@dataclass
class Recommended:
    """A recommendation kept until its intent's validity ends, with its decision once made."""

    id: str
    instance: str
    generation: int
    intent: str
    document: dict[str, Any]
    explanation: dict[str, Any] | None
    until: datetime
    received: datetime
    decision: Decision | None = None


def problems_of(request: authority_pb2.Recommendation) -> tuple[list[str], dict[str, Any]]:
    """What a recommendation lacks of its form, none where it holds, and its intent as a document."""
    problems = []
    if not request.instance:
        problems.append("the recommendation names no instance")
    if request.generation < 1:
        problems.append("the recommendation names no generation")
    try:
        document = json.loads(request.intent_envelope)
    except ValueError as err:
        return [*problems, f"the intent is no JSON document: {err}"], {}
    if not isinstance(document, dict):
        return [*problems, "the intent is no JSON object"], {}
    try:
        Intent.model_validate(document)
    except ValidationError as err:
        found = [f"the intent's {'.'.join(map(str, e['loc']))}: {e['msg']}" for e in err.errors()]
        return [*problems, *found], {}
    envelope = document["envelope"]
    if request.instance and envelope["producer"] != request.instance:
        problems.append(
            f"the intent's producer {envelope['producer']} is not the instance {request.instance}"
        )
    if request.generation and envelope["generation"] != request.generation:
        problems.append(
            f"the intent's generation {envelope['generation']} is not the generation {request.generation}"
        )
    if "approval" in envelope:
        problems.append("the intent carries an approval already")
    if "verdict" in envelope:
        problems.append("the intent carries a verdict: it was mediated")
    return problems, document


def _stamp(at: datetime) -> timestamp_pb2.Timestamp:
    stamp = timestamp_pb2.Timestamp()
    stamp.FromDatetime(at)
    return stamp


class Approvals:
    """The recommendations of the agents of one agent host, and the decisions on them."""

    def __init__(self, copies: Copies, clock: Callable[[], float]) -> None:
        self.copies = copies
        self.clock = clock
        self._kept: dict[str, Recommended] = {}
        self._by_intent: dict[tuple[str, int, str], str] = {}
        self._watchers: dict[tuple[str, int], set[asyncio.Queue[Decision]]] = {}
        self._changed = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    def _now(self) -> datetime:
        return datetime.fromtimestamp(self.clock(), UTC)

    async def recommend(self, request: authority_pb2.Recommendation) -> authority_pb2.RecommendationTicket:
        """Keeps a recommendation until its intent's validity ends; its ticket. RecommendationRefused for one
        the service does not take."""
        problems, document = problems_of(request)
        if problems:
            raise RecommendationRefused(grpc.StatusCode.INVALID_ARGUMENT, "ING-SCHEMA", problems)
        try:
            copy = await self.copies.copy(request.instance, request.generation)
        except CopyRefused as err:
            code = grpc.StatusCode.FAILED_PRECONDITION
            raise RecommendationRefused(code, "PRE-AUTHORITY-UNKNOWN", err.reasons[:1]) from err
        state = copy["spec"]["state"]
        if state not in DECIDING:
            raise RecommendationRefused(
                grpc.StatusCode.FAILED_PRECONDITION,
                "PRE-AUTHORITY-STATE",
                [f"the authority state is {state}, which emits no decision"],
            )
        intent = str(document["envelope"]["id"])
        key = (request.instance, request.generation, intent)
        found = self._kept.get(self._by_intent.get(key, ""))
        if found is not None:
            return self._ticket(found)
        explanation = (
            json_format.MessageToDict(request.explanation) if request.HasField("explanation") else None
        )
        recommended = Recommended(
            id=f"rec-{uuid.uuid4().hex}",
            instance=request.instance,
            generation=request.generation,
            intent=intent,
            document=document,
            explanation=explanation,
            until=datetime.fromisoformat(str(document["envelope"]["validUntil"])).astimezone(UTC),
            received=self._now(),
        )
        self._kept[recommended.id] = recommended
        self._by_intent[key] = recommended.id
        logger.info("the intent %s of %s waits for approval as %s", intent, request.instance, recommended.id)
        self.expire()
        self._changed.set()
        return self._ticket(recommended)

    def _ticket(self, recommended: Recommended) -> authority_pb2.RecommendationTicket:
        return authority_pb2.RecommendationTicket(
            recommendation_id=recommended.id, expires=_stamp(recommended.until)
        )

    def waiting(self, instance: str | None = None) -> list[Recommended]:
        """The recommendations that wait for a decision, of one instance or of all, the oldest first."""
        self.expire()
        found = [r for r in self._kept.values() if r.decision is None]
        return sorted(
            (r for r in found if instance is None or r.instance == instance), key=lambda r: r.received
        )

    def decide(self, recommendation: str, *, approved: bool, approver: str) -> Decision:
        """An approver's approval, with its reference, or decline of a recommendation that waits. NotWaiting
        for one that waits for none; ValueError for a decision that names no approver."""
        if not approver:
            raise ValueError("a decision names who decided it")
        self.expire()
        found = self._kept.get(recommendation)
        if found is None or found.decision is not None:
            state = "unknown" if found is None else "decided already"
            raise NotWaiting(f"the recommendation {recommendation} waits for no decision: {state}")
        decision = Decision(
            recommendation_id=found.id,
            kind=Decision.APPROVED if approved else Decision.DECLINED,
            approval_ref=f"apr-{uuid.uuid4().hex}" if approved else "",
            approver=approver,
            at=_stamp(self._now()),
        )
        self._decided(found, decision)
        logger.info(
            "%s %s the intent %s of %s",
            approver,
            "approves" if approved else "declines",
            found.intent,
            found.instance,
        )
        return decision

    def expire(self) -> list[Decision]:
        """Expires each recommendation undecided at the end of its intent's validity, and forgets each whose
        validity has ended; the expiries."""
        now = self._now()
        expired = []
        for found in [r for r in self._kept.values() if r.until <= now]:
            if found.decision is None:
                decision = Decision(recommendation_id=found.id, kind=Decision.EXPIRED, at=_stamp(now))
                self._decided(found, decision)
                expired.append(decision)
                logger.info("the recommendation %s of %s expires", found.id, found.instance)
            del self._kept[found.id]
            self._by_intent.pop((found.instance, found.generation, found.intent), None)
        return expired

    def _decided(self, found: Recommended, decision: Decision) -> None:
        found.decision = decision
        for queue in self._watchers.get((found.instance, found.generation), set()):
            queue.put_nowait(decision)

    async def decisions(self, instance: str, generation: int) -> AsyncIterator[Decision]:
        """The decisions on the recommendations of an instance's generation: those made already, then each as
        it is made, until the watch ends."""
        key = (instance, generation)
        queue: asyncio.Queue[Decision] = asyncio.Queue()
        self._watchers.setdefault(key, set()).add(queue)
        try:
            made = [
                r.decision
                for r in self._kept.values()
                if (r.instance, r.generation) == key and r.decision is not None
            ]
            for decision in sorted(made, key=lambda d: d.at.ToNanoseconds()):
                yield decision
            while True:
                yield await queue.get()
        finally:
            self._watchers[key].discard(queue)

    # The expiries as they fall due

    async def run(self) -> None:
        """Expires each recommendation as its validity ends, until cancelled."""
        while True:
            self._changed.clear()
            self.expire()
            ends = [r.until for r in self._kept.values()]
            delay = max(0.0, (min(ends) - self._now()).total_seconds()) if ends else None
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._changed.wait(), delay)

    def start(self) -> None:
        self._task = asyncio.ensure_future(self.run())

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None


class ApprovalServicer(authority_pb2_grpc.ApprovalServiceServicer):
    """Recommend and WatchDecisions over the agent host's recommendations."""

    def __init__(self, approvals: Approvals) -> None:
        self.approvals = approvals

    async def Recommend(
        self, request: authority_pb2.Recommendation, context: "grpc.aio.ServicerContext[Any, Any]"
    ) -> authority_pb2.RecommendationTicket:
        try:
            return await self.approvals.recommend(request)
        except RecommendationRefused as err:
            await abort(context, ServiceError(err.code, err.reason, "; ".join(err.problems)), DOMAIN)
            return authority_pb2.RecommendationTicket()

    async def WatchDecisions(
        self, request: authority_pb2.WatchDecisionsRequest, context: "grpc.aio.ServicerContext[Any, Any]"
    ) -> AsyncIterator[Decision]:
        try:
            await self.approvals.copies.copy(request.instance, request.generation)
        except CopyRefused as err:
            refusal = ServiceError(
                grpc.StatusCode.FAILED_PRECONDITION, "PRE-AUTHORITY-UNKNOWN", err.reasons[0]
            )
            await abort(context, refusal, DOMAIN)
            return
        async for decision in self.approvals.decisions(request.instance, request.generation):
            yield decision
