"""The runtime's telemetry (specification Sections 23.1 and 23.2): the spans of the pipeline's stages and the
loop's metrics, through the OpenTelemetry API, and their export over OTLP. The process that hosts a runtime
installs the SDK's providers (exporting, install), which export to the node's Collector over OTLP/gRPC; where
none is installed, the API records nothing and the trace context still travels.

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
  u6g_loop_time_seconds waits for the intent to carry the event time of its earliest observation.
- The export gives every histogram in seconds the bounds of SECONDS, from 100 us to five minutes, where the
  SDK's own bounds, made for milliseconds, would put every latency of the loop in their first bucket.
- The log records of the process's loggers, from INFO up, go to the Collector as well, each with the trace and
  span of its call where it runs in one; the SDK's own records stay out of the export, which would otherwise
  report its own failures through itself."""

import logging
import re
import secrets
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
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


EXPORT_S = 10.0
"""How often the metrics are exported."""
SECONDS = (
    0.0001,
    0.00025,
    0.0005,
    0.001,
    0.0025,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
    30.0,
    60.0,
    300.0,
)
"""The bounds of the buckets of every histogram in seconds the export gives (unit s)."""


@dataclass(frozen=True)
class Exporting:
    """The SDK's providers that export to the Collector, and the handler of the process's log records."""

    tracer_provider: Any
    meter_provider: Any
    logger_provider: Any
    handler: logging.Handler
    """Sends each log record it takes to the Collector, with the trace and span of its call."""

    def shutdown(self) -> None:
        """Takes the handler off the root logger, exports what the providers hold, and stops their exports."""
        logging.getLogger().removeHandler(self.handler)
        self.tracer_provider.shutdown()
        self.meter_provider.shutdown()
        self.logger_provider.shutdown()


def _not_the_sdks(record: logging.LogRecord) -> bool:
    return not record.name.startswith("opentelemetry")


SEVERITY = ((logging.CRITICAL, 21), (logging.ERROR, 17), (logging.WARNING, 13), (logging.INFO, 9))
"""OpenTelemetry's severity number of each logging level, the first whose level a record reaches: FATAL,
ERROR, WARN, INFO, and DEBUG below them."""


class LogExport(logging.Handler):
    """Sends each log record it takes, from INFO up, to the export of a logger provider, with the trace and
    span of its call: the SDK takes the context current where the record is made, as the handler runs in the
    call. The SDK's own records stay out."""

    def __init__(self, logger_provider: Any) -> None:
        super().__init__(logging.INFO)
        self._logger = logger_provider.get_logger(SCOPE)
        self.addFilter(_not_the_sdks)

    def emit(self, record: logging.LogRecord) -> None:
        from opentelemetry._logs import SeverityNumber

        number = next((n for level, n in SEVERITY if record.levelno >= level), 5)
        try:
            self._logger.emit(
                timestamp=int(record.created * 1e9),
                observed_timestamp=time.time_ns(),
                severity_number=SeverityNumber(number),
                severity_text=record.levelname,
                body=record.getMessage(),
                attributes={
                    "logger.name": record.name,
                    "code.function.name": record.funcName,
                    "code.line.number": record.lineno,
                },
                exception=record.exc_info[1] if record.exc_info else None,
            )
        except Exception:
            self.handleError(record)


def exporting(
    endpoint: str,
    service: str,
    attributes: Mapping[str, Any],
    *,
    sampling: float | None = None,
    export_s: float = EXPORT_S,
) -> Exporting:
    """The SDK's tracer and meter providers, exporting over OTLP/gRPC to the Collector at endpoint, the node's
    Collector of Section 23.1 (http://<host>:<port> for plain HTTP/2, https:// for TLS), each span and metric
    with the service's name and the attributes given as its resource. A trace started in the process is
    sampled at the ratio given, all where none; one that continues a remote trace follows its parent's
    decision. Every histogram in seconds takes the bounds of SECONDS. The handler sends the log records it
    takes, from INFO up and the SDK's own left out, as the process's logs."""
    from opentelemetry.exporter.otlp.proto.grpc._log_exporter import OTLPLogExporter
    from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk._logs import LoggerProvider as SdkLoggerProvider
    from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
    from opentelemetry.sdk.metrics import Histogram
    from opentelemetry.sdk.metrics import MeterProvider as SdkMeterProvider
    from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
    from opentelemetry.sdk.metrics.view import ExplicitBucketHistogramAggregation, View
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider as SdkTracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.sdk.trace.sampling import ParentBased, TraceIdRatioBased

    if not endpoint:
        raise ValueError("the export names the Collector's endpoint")
    if sampling is not None and not 0.0 <= sampling <= 1.0:
        raise ValueError(f"the sampling ratio lies within [0, 1], found {sampling}")
    resource = Resource.create({"service.name": service, **attributes})
    insecure = endpoint.startswith("http://")
    ratio = 1.0 if sampling is None else sampling
    tracer = SdkTracerProvider(resource=resource, sampler=ParentBased(TraceIdRatioBased(ratio)))
    tracer.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint, insecure=insecure)))
    reader = PeriodicExportingMetricReader(
        OTLPMetricExporter(endpoint=endpoint, insecure=insecure), export_interval_millis=export_s * 1000
    )
    seconds = View(
        instrument_type=Histogram,
        instrument_unit="s",
        aggregation=ExplicitBucketHistogramAggregation(boundaries=SECONDS),
    )
    logs = SdkLoggerProvider(resource=resource)
    logs.add_log_record_processor(
        BatchLogRecordProcessor(OTLPLogExporter(endpoint=endpoint, insecure=insecure))
    )
    meters = SdkMeterProvider(resource=resource, metric_readers=[reader], views=[seconds])
    return Exporting(tracer, meters, logs, LogExport(logs))


def install(found: Exporting) -> None:
    """Makes the providers the process's own, which every runtime's telemetry records through, and puts the
    handler on the root logger, so the process's log records reach the Collector."""
    from opentelemetry._logs import set_logger_provider

    trace.set_tracer_provider(found.tracer_provider)
    metrics.set_meter_provider(found.meter_provider)
    set_logger_provider(found.logger_provider)
    logging.getLogger().addHandler(found.handler)


__all__ = [
    "ACT_STAGES",
    "EXPORT_S",
    "SECONDS",
    "STAGES",
    "Exporting",
    "LogExport",
    "Telemetry",
    "attributes_of",
    "exporting",
    "install",
    "new_traceparent",
    "parent",
    "root",
    "span_context",
    "traceparent_of",
]
