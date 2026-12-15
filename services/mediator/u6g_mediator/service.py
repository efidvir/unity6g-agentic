"""The gRPC service of a fabric endpoint (guide Section 13.2, Annex F.4), served over mutual TLS.

The caller's identity is the SPIFFE identity of its certificate, read from the TLS session; the mediator
decides from it and from its registrations, and the messages' own claims confer nothing. A refusal carries
a google.rpc.ErrorInfo with its reason code. A verdict that permits action carries the token of Section
13.6, signed by the endpoint's key. The screening basis, its acknowledgement and the notification stream
arrive with the screening item of the backlog; until then they answer UNIMPLEMENTED, and a runtime without
a basis submits every intent (Section 13.8).

Each verdict on a submission (a dry run's left out) goes to the domain's topic of verdicts,
u6g.verdicts.<domain>, keyed by the instance (u6g.stream.verdict_record), for evaluation's rates of deferrals
and unresolved conflicts (decision log 2026-12-13); Submit waits for nothing of it.

The endpoint's metrics, for the fabric's dashboard (Sections 23.2 and 23.5), go through the OpenTelemetry API,
which the process exports over OTLP (u6g_mediator.__main__):
- u6g_fabric_verdict_latency_seconds, from a submission's arrival to its verdict, with the endpoint's
  u6g.domain, the mode of mediation (u6g.mode) and the verdict's kind (u6g.verdict); a dry run's left out.
- u6g_fabric_registrations, 1 for each instance registered, with its u6g.instance, u6g.domain and
  u6g.generation.
- u6g_conformance_faults_total, the conformance faults the endpoint detected, with the instance, its domain
  and the fault's u6g.kind.

Each submission is a span, u6g.fabric.submit, in the trace of the cycle whose intent it carries: the mediation
client sends the trace context of its mediation stage in the call's metadata (W3C traceparent), and a call
without one starts a trace of its own. The span carries the endpoint's u6g.domain and u6g.mode, the instance,
its generation and the verdict's kind and reason code, or the reason code of a refusal."""

from __future__ import annotations

import json
import time
from collections.abc import AsyncIterator, Callable, Iterable
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

import grpc
import grpc.aio
import rfc8785
from opentelemetry import metrics, propagate, trace
from opentelemetry.metrics import CallbackOptions, MeterProvider, Observation
from opentelemetry.trace import Span, TracerProvider
from u6g.errors import ServiceError, abort
from u6g.fabric.token import KeySet, Signer, TokenClaims, intent_digest, issue
from u6g.fabric.v1 import fabric_pb2, fabric_pb2_grpc
from u6g.names import InstanceName, bare_ref
from u6g.runtime.latency import SlidingQuantile

from u6g_mediator.mediator import Decision, Mediator

ERROR_DOMAIN = "u6g-mediator"
SCOPE = "u6g.fabric"
"""The instrumentation scope of the endpoint's metrics."""
MODE = "domain"
"""The mode of mediation of a domain endpoint, whose verdict latency Health reports (Section 13.11)."""
KIND = {
    "allow": fabric_pb2.Verdict.ALLOW,
    "modify": fabric_pb2.Verdict.MODIFY,
    "defer": fabric_pb2.Verdict.DEFER,
    "deny": fabric_pb2.Verdict.DENY,
}
LATER = "the screening basis and the notifications are not served yet: submit every intent"


def peer_spiffe_id(context: Any) -> str | None:
    """The SPIFFE identity of the peer's X.509 SVID, as gRPC reads it from the mutual TLS session."""
    values = context.auth_context().get("peer_spiffe_id") or []
    return values[0].decode("utf-8") if len(values) == 1 else None


def verdicts_of(domain: str) -> str:
    """The domain's topic of the fabric's verdicts (decision log 2026-12-13)."""
    return f"u6g.verdicts.{domain}"


def _intent_id(envelope: bytes) -> str:
    try:
        found = json.loads(envelope)["envelope"]["id"]
    except (ValueError, KeyError, TypeError):
        return ""
    return found if isinstance(found, str) else ""


def _instance(instance: str) -> dict[str, str]:
    """The attributes of a registered instance: its name and its domain."""
    return {"u6g.instance": instance, "u6g.domain": InstanceName.parse(instance).domain}


class Verdicts(Protocol):
    def put(self, verdict: dict[str, Any]) -> None:
        """Takes a verdict to publish on the domain's topic of verdicts, without waiting."""
        ...


class FabricService(fabric_pb2_grpc.ConflictFabricServicer):
    def __init__(
        self,
        mediator: Mediator,
        signer: Signer,
        *,
        identify: Callable[[Any], str | None] = peer_spiffe_id,
        clock: Callable[[], float] = time.perf_counter,
        verdicts: Verdicts | None = None,
        meter_provider: MeterProvider | None = None,
        tracer_provider: TracerProvider | None = None,
    ) -> None:
        """The metrics and the spans go to the providers given, the process's own where none is."""
        self.mediator = mediator
        self._signer = signer
        self._identify = identify
        self._clock = clock
        self._verdicts = verdicts
        """Where each verdict on a submission goes for evaluation: the domain's topic of verdicts."""
        self.latency = SlidingQuantile()
        self._tracer = trace.get_tracer(SCOPE, tracer_provider=tracer_provider)
        meter = metrics.get_meter(SCOPE, meter_provider=meter_provider)
        self._verdict_latency = meter.create_histogram(
            "u6g_fabric_verdict_latency_seconds",
            unit="s",
            description="From a submission's arrival to its verdict, per mode",
        )
        meter.create_observable_gauge(
            "u6g_fabric_registrations",
            callbacks=[self._registrations],
            description="1 for each instance registered at the endpoint, with its generation",
        )
        meter.create_observable_counter(
            "u6g_conformance_faults_total",
            callbacks=[self._faults],
            description="The conformance faults the endpoint detected, by kind",
        )

    def _registrations(self, options: CallbackOptions) -> Iterable[Observation]:
        for record in self.mediator.registrations():
            yield Observation(1, {**_instance(record.instance), "u6g.generation": record.generation})

    def _faults(self, options: CallbackOptions) -> Iterable[Observation]:
        for (instance, kind), count in sorted(self.mediator.faults.items()):
            yield Observation(count, {**_instance(instance), "u6g.kind": kind})

    def key_set(self) -> KeySet:
        """The public key set of the endpoint, for the Actuators' last-mile check."""
        return KeySet({self._signer.key_id: self._signer.public_key()})

    async def Register(
        self, request: fabric_pb2.Registration, context: grpc.aio.ServicerContext[Any, Any]
    ) -> fabric_pb2.RegistrationResult:
        try:
            return self.mediator.register(request, self._identify(context))
        except ServiceError as err:
            await abort(context, err, ERROR_DOMAIN)

    async def Submit(
        self, request: fabric_pb2.Submission, context: grpc.aio.ServicerContext[Any, Any]
    ) -> fabric_pb2.Verdict:
        with self._tracer.start_as_current_span(
            "u6g.fabric.submit",
            context=propagate.extract(dict(context.invocation_metadata() or ())),
            attributes={"u6g.domain": self.mediator.config.domain, "u6g.mode": MODE},
            record_exception=False,
            set_status_on_exception=False,
        ) as span:
            return await self._submit(request, context, span)

    async def _submit(
        self, request: fabric_pb2.Submission, context: grpc.aio.ServicerContext[Any, Any], span: Span
    ) -> fabric_pb2.Verdict:
        start = self._clock()
        try:
            decision = self.mediator.decide(request, self._identify(context))
        except ServiceError as err:
            span.set_attribute("u6g.reason", err.reason)
            await abort(context, err, ERROR_DOMAIN)
        span.set_attributes(
            {
                "u6g.instance": decision.instance,
                "u6g.generation": decision.generation,
                "u6g.verdict": decision.kind,
                "u6g.reason": decision.reason,
            }
        )
        verdict = fabric_pb2.Verdict(
            kind=KIND[decision.kind],
            verdict_id=decision.verdict_id,
            reason_code=decision.reason,
            resolving_authority=self.mediator.config.issuer,
            escalated=False,
        )
        if decision.modified and decision.intent is not None:
            verdict.modified_intent = rfc8785.dumps(dict(decision.intent))
        if decision.retry_at is not None:
            verdict.retry_at.FromNanoseconds(round(decision.retry_at * 1e9))
        if decision.permits and not request.dry_run:
            verdict.token = await self._token(decision)
        elapsed = self._clock() - start
        if not request.dry_run:
            self.latency.record(elapsed)
            self._verdict_latency.record(
                elapsed,
                {"u6g.domain": self.mediator.config.domain, "u6g.mode": MODE, "u6g.verdict": decision.kind},
            )
            if self._verdicts is not None:
                given = datetime.fromtimestamp(decision.decided_at, UTC)
                self._verdicts.put(
                    {
                        "instance": decision.instance,
                        "generation": decision.generation,
                        "intent": _intent_id(request.intent_envelope),
                        "kind": decision.kind,
                        "verdict": decision.verdict_id,
                        "reasonCode": decision.reason,
                        "at": given.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
                        "latency": elapsed,
                    }
                )
        verdict.latency.FromTimedelta(timedelta(seconds=elapsed))
        return verdict

    async def _token(self, decision: Decision) -> str:
        intent = decision.intent
        if intent is None:
            raise ValueError("a permitting verdict carries its intent")
        config = self.mediator.config
        claims = TokenClaims(
            issuer=config.issuer,
            audience=InstanceName.parse(decision.instance).workload_identity(config.trust_domain, "act"),
            instance=decision.instance,
            generation=decision.generation,
            verdict_id=decision.verdict_id,
            issued_at=int(decision.decided_at),
            expires_at=int(decision.valid_until),
            verdict=decision.kind,
            intent=intent_digest(intent),
            action=bare_ref(intent["actionType"]),
            targets=tuple(intent["targets"]),
        )
        try:
            return await issue(claims, self._signer)
        except BaseException:
            self.mediator.withdraw(decision)
            raise

    async def Health(
        self, request: fabric_pb2.HealthRequest, context: grpc.aio.ServicerContext[Any, Any]
    ) -> fabric_pb2.HealthReply:
        reply = fabric_pb2.HealthReply(status=fabric_pb2.HealthReply.SERVING, resolver="reference")
        p99 = self.latency.quantile(0.99)
        if p99 is not None:
            reply.verdict_p99[MODE].FromTimedelta(timedelta(seconds=p99))
        return reply

    async def Retire(
        self, request: fabric_pb2.RetireRequest, context: grpc.aio.ServicerContext[Any, Any]
    ) -> fabric_pb2.RetireReply:
        try:
            ended, released = self.mediator.retire(
                request.instance, request.generation, self._identify(context)
            )
        except ServiceError as err:
            await abort(context, err, ERROR_DOMAIN)
        return fabric_pb2.RetireReply(grants_ended=ended, occupancies_released=released)

    async def Deregister(
        self, request: fabric_pb2.DeregisterRequest, context: grpc.aio.ServicerContext[Any, Any]
    ) -> fabric_pb2.Empty:
        try:
            self.mediator.deregister(request.instance, self._identify(context))
        except ServiceError as err:
            await abort(context, err, ERROR_DOMAIN)
        return fabric_pb2.Empty()

    async def Screening(
        self, request: fabric_pb2.ScreeningRequest, context: grpc.aio.ServicerContext[Any, Any]
    ) -> fabric_pb2.ScreeningBasis:
        await context.abort(grpc.StatusCode.UNIMPLEMENTED, LATER)

    async def Acknowledge(
        self, request: fabric_pb2.BasisAck, context: grpc.aio.ServicerContext[Any, Any]
    ) -> fabric_pb2.Empty:
        await context.abort(grpc.StatusCode.UNIMPLEMENTED, LATER)

    async def Notify(
        self, request: fabric_pb2.NotifyRequest, context: grpc.aio.ServicerContext[Any, Any]
    ) -> AsyncIterator[fabric_pb2.Notification]:
        await context.abort(grpc.StatusCode.UNIMPLEMENTED, LATER)
        yield fabric_pb2.Notification()  # pragma: no cover - abort ends the call


def serve(
    service: FabricService, address: str, credentials: grpc.ServerCredentials
) -> tuple[grpc.aio.Server, int]:
    """A server of the service on a secure port; returns it unstarted, with the port it bound."""
    server = grpc.aio.server()
    fabric_pb2_grpc.add_ConflictFabricServicer_to_server(service, server)
    port = server.add_secure_port(address, credentials)
    return server, port
