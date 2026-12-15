"""The Decision Engine's calls out of the runtime: Submit on the domain's fabric endpoint (specification
Section 11.5, Annex A), Health for the activation gate's conflict check (Section 15.4), and the agent host's
approval service for recommendations (Section 11.7).

Both run over gRPC with mutual TLS in a deployment; the channel is given. Submit sends the trace context
current at the call in its metadata (W3C traceparent), so the endpoint's span joins the cycle's trace: the
call runs in the mediation stage's span. A call that ends without an answer (the deadline passed, the endpoint
unreachable, a resolver that did not decide in time) is told apart from a refusal that carries its reason
code, because the mediation client handles the first as an unresolved conflict and drops an intent on the
refusals of identity, registration, generation and form."""

from collections.abc import AsyncIterator
from typing import Protocol

import grpc
import grpc.aio
from opentelemetry import propagate

from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g.errors import reason_of
from u6g.fabric.v1 import fabric_pb2, fabric_pb2_grpc

RESOLVER_TIMEOUT = "FAB-RESOLVER-TIMEOUT"
SILENT = (grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.CANCELLED)


class FabricUnavailable(Exception):
    """No verdict: the deadline passed, the endpoint could not be reached, or the resolver did not decide."""


class FabricRefused(Exception):
    """The endpoint refused the submission with a reason code: GEN-STALE, FAB-NOT-REGISTERED, FAB-IDENTITY,
    FAB-MALFORMED, or a code of its own."""

    def __init__(self, reason: str | None, detail: str) -> None:
        super().__init__(f"{reason or 'no reason code'}: {detail}")
        self.reason = reason
        self.detail = detail


class Fabric(Protocol):
    async def submit(self, submission: fabric_pb2.Submission, deadline_s: float) -> fabric_pb2.Verdict:
        """The verdict on a submission, within the deadline in seconds."""
        ...

    async def health(self, deadline_s: float) -> fabric_pb2.HealthReply:
        """The endpoint's health, within the deadline in seconds."""
        ...


def _failed(err: grpc.aio.AioRpcError) -> Exception:
    reason = reason_of(err)
    detail = f"{err.code().name}: {err.details()}"
    if reason == RESOLVER_TIMEOUT or (reason is None and err.code() in SILENT):
        return FabricUnavailable(detail)
    return FabricRefused(reason, detail)


class GrpcFabric:
    """Submit on a fabric endpoint, over a channel the runtime holds."""

    def __init__(self, channel: grpc.aio.Channel) -> None:
        self._stub = fabric_pb2_grpc.ConflictFabricStub(channel)

    async def submit(self, submission: fabric_pb2.Submission, deadline_s: float) -> fabric_pb2.Verdict:
        carrier: dict[str, str] = {}
        propagate.inject(carrier)
        try:
            return await self._stub.Submit(submission, timeout=deadline_s, metadata=tuple(carrier.items()))
        except grpc.aio.AioRpcError as err:
            raise _failed(err) from err

    async def health(self, deadline_s: float) -> fabric_pb2.HealthReply:
        try:
            return await self._stub.Health(fabric_pb2.HealthRequest(), timeout=deadline_s)
        except grpc.aio.AioRpcError as err:
            raise _failed(err) from err


class ApprovalsUnavailable(Exception):
    """The approval service did not take the recommendation."""


class Approvals(Protocol):
    async def recommend(
        self, recommendation: authority_pb2.Recommendation
    ) -> authority_pb2.RecommendationTicket: ...

    def decisions(self, instance: str, generation: int) -> AsyncIterator[authority_pb2.ApprovalDecision]: ...


class GrpcApprovals:
    """The agent host's ApprovalService, over a channel the runtime holds."""

    def __init__(self, channel: grpc.aio.Channel, *, timeout: float = 5.0) -> None:
        self._stub = authority_pb2_grpc.ApprovalServiceStub(channel)
        self._timeout = timeout

    async def recommend(
        self, recommendation: authority_pb2.Recommendation
    ) -> authority_pb2.RecommendationTicket:
        try:
            return await self._stub.Recommend(recommendation, timeout=self._timeout)
        except grpc.aio.AioRpcError as err:
            raise ApprovalsUnavailable(f"{reason_of(err) or err.code().name}: {err.details()}") from err

    async def decisions(
        self, instance: str, generation: int
    ) -> AsyncIterator[authority_pb2.ApprovalDecision]:
        """The decisions on the instance's recommendations until the stream ends; ApprovalsUnavailable where
        it fails or is refused."""
        request = authority_pb2.WatchDecisionsRequest(instance=instance, generation=generation)
        try:
            async for decision in self._stub.WatchDecisions(request):
                yield decision
        except grpc.aio.AioRpcError as err:
            raise ApprovalsUnavailable(f"{reason_of(err) or err.code().name}: {err.details()}") from err
