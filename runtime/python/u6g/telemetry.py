"""The runtime's telemetry (specification Sections 23.1 and 23.2): the spans of the pipeline's stages and the
loop's metrics, through the OpenTelemetry API. The process that hosts a runtime installs the SDK and its OTLP
exporter; until it does, the API records nothing and the trace context still travels.

- A cycle is one trace. The envelope's traceparent (W3C Trace Context) is the parent of the stages' spans; the
  egress stamps the traceparent of its own span on each observation and insight it publishes, the Decision
  Engine its mediation's on each intent, and the Actuator its verification's on each outcome, so the insight
  continues the observation's trace, the intent the insight's, and the outcome closes it. A message that
  carries no trace context starts a trace of its own.
- Spans: u6g.ingress, u6g.pregate, u6g.logic, u6g.postgate, u6g.mediate, u6g.egress; the Actuator's
  u6g.act.lastmile, u6g.act.submit, u6g.act.verify and u6g.act.rollback.
- Every span and metric carries u6g.instance, u6g.generation, u6g.capability and u6g.domain; where they
  apply, u6g.correlation, u6g.action_type, u6g.verdict, u6g.outcome and the fault's u6g.kind.
- Metrics: u6g_capability_latency_seconds, u6g_runtime_overhead_seconds, u6g_binding_latency_seconds,
  u6g_capability_invocations_total, u6g_deadline_overrun_total, u6g_conformance_faults_total, and the
  Actuator's u6g_act_verification_latency_seconds, u6g_loop_time_seconds, u6g_reconfiguration_time_seconds
  and u6g_cycles_without_enforcement_total; for the dashboards, u6g_outcomes_total and u6g_verdicts_total.
  u6g_loop_time_seconds waits for the intent to carry the event time of its earliest observation."""

import re
import secrets
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Any

from opentelemetry import context as otel_context
from opentelemetry import metrics, trace
from opentelemetry.metrics import MeterProvider
from opentelemetry.trace import NonRecordingSpan, Span, SpanContext, TraceFlags, TracerProvider

from u6g.names import InstanceName

SCOPE = "u6g.runtime"
TRACEPARENT = re.compile(r"^00-(?P<trace>[0-9a-f]{32})-(?P<span>[0-9a-f]{16})-(?P<flags>[0-9a-f]{2})$")
STAGES = ("u6g.ingress", "u6g.pregate", "u6g.logic", "u6g.postgate", "u6g.mediate", "u6g.egress")
ACT_STAGES = ("u6g.act.lastmile", "u6g.act.submit", "u6g.act.verify", "u6g.act.rollback")


def new_traceparent() -> str:
    """A W3C trace context for a cycle that starts a trace."""
    return f"00-{secrets.token_hex(16)}-{secrets.token_hex(8)}-01"


def span_context(traceparent: str | None) -> SpanContext | None:
    """The remote span a traceparent names; None for anything else, or for an all-zero identity."""
    found = TRACEPARENT.match(traceparent or "")
    if found is None:
        return None
    trace_id, span_id = int(found["trace"], 16), int(found["span"], 16)
    if trace_id == 0 or span_id == 0:
        return None
    return SpanContext(trace_id, span_id, is_remote=True, trace_flags=TraceFlags(int(found["flags"], 16)))


def parent(traceparent: str | None) -> otel_context.Context:
    """The context whose current span is the remote parent a traceparent names; a message without one
    starts a trace of its own, under a parent made for it."""
    remote = span_context(traceparent)
    while remote is None:
        remote = span_context(new_traceparent())
    return trace.set_span_in_context(NonRecordingSpan(remote), otel_context.Context())


def root() -> otel_context.Context:
    """The context of a span that starts a trace: an observation's publication."""
    return otel_context.Context()


def traceparent_of(span: Span, parent_traceparent: str) -> str:
    """The traceparent of a span, for the messages it sends on; the parent's where no SDK records spans."""
    found = span.get_span_context()
    if not found.is_valid:
        return parent_traceparent
    return f"00-{found.trace_id:032x}-{found.span_id:016x}-{int(found.trace_flags):02x}"


class Telemetry:
    """The spans and the metrics of one capability runtime of an instance."""

    def __init__(
        self,
        capability: str,
        instance: str,
        generation: int,
        *,
        tracer_provider: TracerProvider | None = None,
        meter_provider: MeterProvider | None = None,
    ) -> None:
        self.attributes: dict[str, Any] = {
            "u6g.instance": instance,
            "u6g.generation": generation,
            "u6g.capability": capability,
            "u6g.domain": InstanceName.parse(instance).domain,
        }
        self.tracer = trace.get_tracer(SCOPE, tracer_provider=tracer_provider)
        meter = metrics.get_meter(SCOPE, meter_provider=meter_provider)
        seconds = "s"
        self.capability_latency = meter.create_histogram(
            "u6g_capability_latency_seconds", unit=seconds, description="Each call of the logic"
        )
        self.overhead = meter.create_histogram(
            "u6g_runtime_overhead_seconds", unit=seconds, description="The runtime's own stages, per cycle"
        )
        self.binding_latency = meter.create_histogram(
            "u6g_binding_latency_seconds", unit=seconds, description="From the producer's egress to ingress"
        )
        self.invocations = meter.create_counter(
            "u6g_capability_invocations_total", description="The calls of the logic"
        )
        self.overruns = meter.create_counter(
            "u6g_deadline_overrun_total", description="The calls of the logic past their deadline"
        )
        self.faults = meter.create_counter(
            "u6g_conformance_faults_total", description="The conformance faults detected, by kind"
        )
        self.verification_latency = meter.create_histogram(
            "u6g_act_verification_latency_seconds", unit=seconds, description="The read-back of an action"
        )
        self.loop_time = meter.create_histogram(
            "u6g_loop_time_seconds",
            unit=seconds,
            description="From the earliest observation of the decision to the enforcement of its action",
        )
        self.reconfiguration_time = meter.create_histogram(
            "u6g_reconfiguration_time_seconds",
            unit=seconds,
            description="From the emission of the intent to the enforcement of its action",
        )
        self.outcomes = meter.create_counter(
            "u6g_outcomes_total", description="The Actuator's outcomes, by outcome and action type"
        )
        self.verdicts = meter.create_counter(
            "u6g_verdicts_total", description="The verdicts of mediation on the intents formed, by kind"
        )
        self.without_enforcement = meter.create_counter(
            "u6g_cycles_without_enforcement_total",
            description="The cycles whose outcome is other than acknowledged and verified",
        )

    def with_attributes(self, **extra: Any) -> dict[str, Any]:
        return {**self.attributes, **{f"u6g.{k}": v for k, v in extra.items() if v is not None}}

    @contextmanager
    def stage(self, name: str, context: otel_context.Context, **extra: Any) -> Iterator[Span]:
        """A span of a stage, a child of the cycle's parent: the stages of one cycle are siblings."""
        with self.tracer.start_as_current_span(
            name, context=context, attributes=self.with_attributes(**extra)
        ) as span:
            yield span

    @contextmanager
    def step(self, name: str, context: otel_context.Context | None = None, **extra: Any) -> Iterator[Span]:
        """A span of a step whose exceptions carry its result, as the Actuator's transaction steps close or
        hold a transaction by raising: they end the span without marking it failed. Without a context, the
        span is a child of the current one."""
        with self.tracer.start_as_current_span(
            name,
            context=context,
            attributes=self.with_attributes(**extra),
            record_exception=False,
            set_status_on_exception=False,
        ) as span:
            yield span

    def record(self, instrument: Any, value: float, **extra: Any) -> None:
        """A measurement with the runtime's attributes and those given."""
        attributes = self.with_attributes(**extra)
        if hasattr(instrument, "record"):
            instrument.record(value, attributes)
        else:
            instrument.add(value, attributes)


def attributes_of(document: Mapping[str, Any]) -> dict[str, Any]:
    """The attributes a document lends its spans where they apply: its correlation and its action type."""
    envelope = document.get("envelope")
    found: dict[str, Any] = {}
    if isinstance(envelope, Mapping) and isinstance(envelope.get("correlation"), str):
        found["correlation"] = envelope["correlation"]
    action = document.get("actionType")
    if isinstance(action, str):
        found["action_type"] = action
    return found


__all__ = [
    "ACT_STAGES",
    "STAGES",
    "Telemetry",
    "attributes_of",
    "new_traceparent",
    "parent",
    "root",
    "span_context",
    "traceparent_of",
]
