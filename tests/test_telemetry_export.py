"""Item 1.15, the telemetry's export (u6g.telemetry.exporting; specification Section 23.1): the process that
hosts a runtime exports its spans and metrics over OTLP to the node's Collector, here a Collector in the
process.

- The spans of a cycle and the loop's metrics reach the Collector, with the service's name and the
  instance's attributes as their resource.
- A trace started in the process is sampled at the configuration's ratio, and one that continues a remote
  trace follows its parent's decision.
- An export without its endpoint, or with a ratio beyond [0, 1], is refused.
- Every histogram in seconds is exported with the bounds of u6g.telemetry.SECONDS, so a latency of 3 ms falls
  between 2.5 ms and 5 ms; a histogram of another unit keeps the SDK's bounds.
- A log record reaches the Collector with the trace and span of its call and the service's resource; one below
  INFO, and the SDK's own, stay out. install puts the handler on the root logger, with the providers, and the
  export's shutdown takes it off.
- The runtime's entrypoint (tests/test_runtime_image.py) exports to its configuration's Collector at its
  ratio, and stops the export at its end."""

import logging
from collections.abc import Iterator
from concurrent import futures
from contextlib import contextmanager
from typing import Any

import grpc
import opentelemetry._logs
import pytest
from opentelemetry import metrics as metrics_api
from opentelemetry import trace as trace_api
from opentelemetry.proto.collector.logs.v1 import logs_service_pb2, logs_service_pb2_grpc
from opentelemetry.proto.collector.metrics.v1 import metrics_service_pb2, metrics_service_pb2_grpc
from opentelemetry.proto.collector.trace.v1 import trace_service_pb2, trace_service_pb2_grpc
from u6g import telemetry

INSTANCE = "tx-1/example.link-assurance/0042-88e3ed9f"
SAMPLED = "00-" + "a" * 32 + "-" + "b" * 16 + "-01"
"""A remote parent that was sampled."""


class Traces(trace_service_pb2_grpc.TraceServiceServicer):
    def __init__(self) -> None:
        self.received: list[Any] = []

    def Export(self, request: Any, context: Any) -> Any:
        self.received.append(request)
        return trace_service_pb2.ExportTraceServiceResponse()

    def spans(self) -> list[Any]:
        return [
            s for r in self.received for rs in r.resource_spans for ss in rs.scope_spans for s in ss.spans
        ]

    def resources(self) -> list[dict[str, str]]:
        return [
            {a.key: a.value.string_value for a in rs.resource.attributes}
            for r in self.received
            for rs in r.resource_spans
        ]


class Metrics(metrics_service_pb2_grpc.MetricsServiceServicer):
    def __init__(self) -> None:
        self.received: list[Any] = []

    def Export(self, request: Any, context: Any) -> Any:
        self.received.append(request)
        return metrics_service_pb2.ExportMetricsServiceResponse()

    def histograms(self) -> dict[str, Any]:
        """The last data point of each histogram received, by its name."""
        return {
            m.name: m.histogram.data_points[-1]
            for r in self.received
            for rm in r.resource_metrics
            for sm in rm.scope_metrics
            for m in sm.metrics
            if m.HasField("histogram")
        }

    def names(self) -> set[str]:
        return {
            m.name
            for r in self.received
            for rm in r.resource_metrics
            for sm in rm.scope_metrics
            for m in sm.metrics
        }


class Logs(logs_service_pb2_grpc.LogsServiceServicer):
    def __init__(self) -> None:
        self.received: list[Any] = []

    def Export(self, request: Any, context: Any) -> Any:
        self.received.append(request)
        return logs_service_pb2.ExportLogsServiceResponse()

    def records(self) -> list[Any]:
        return [
            lr
            for r in self.received
            for rl in r.resource_logs
            for sl in rl.scope_logs
            for lr in sl.log_records
        ]

    def resources(self) -> list[dict[str, str]]:
        return [
            {a.key: a.value.string_value for a in rl.resource.attributes}
            for r in self.received
            for rl in r.resource_logs
        ]


LOGS = Logs()
"""The log records the Collector of the test in course receives."""


@contextmanager
def collector() -> Iterator[tuple[str, Traces, Metrics]]:
    """A Collector in the process, its OTLP/gRPC endpoint over plain HTTP/2; its logs in LOGS."""
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    traces, metrics = Traces(), Metrics()
    LOGS.received.clear()
    trace_service_pb2_grpc.add_TraceServiceServicer_to_server(traces, server)  # type: ignore[no-untyped-call]
    metrics_service_pb2_grpc.add_MetricsServiceServicer_to_server(metrics, server)  # type: ignore[no-untyped-call]
    logs_service_pb2_grpc.add_LogsServiceServicer_to_server(LOGS, server)  # type: ignore[no-untyped-call]
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    try:
        yield f"http://127.0.0.1:{port}", traces, metrics
    finally:
        server.stop(None)


def test_the_spans_and_metrics_of_a_cycle_reach_the_collector_over_otlp() -> None:
    with collector() as (endpoint, traces, metrics):
        found = telemetry.exporting(
            endpoint, "u6g-de", {"u6g.instance": INSTANCE}, sampling=None, export_s=60.0
        )
        try:
            runtime = telemetry.Telemetry(
                "de", INSTANCE, 4, tracer_provider=found.tracer_provider, meter_provider=found.meter_provider
            )
            with runtime.tracer.start_as_current_span("u6g.logic", attributes=runtime.attributes):
                runtime.invocations.add(1, runtime.attributes)
            assert found.tracer_provider.force_flush(5000) and found.meter_provider.force_flush(5000)
        finally:
            found.shutdown()
        assert [s.name for s in traces.spans()] == ["u6g.logic"]
        (resource,) = traces.resources()
        assert resource["service.name"] == "u6g-de" and resource["u6g.instance"] == INSTANCE
        assert "u6g_capability_invocations_total" in metrics.names()


def test_a_trace_started_here_follows_the_ratio_and_a_remote_one_its_parent() -> None:
    with collector() as (endpoint, traces, _):
        found = telemetry.exporting(endpoint, "u6g-ms", {}, sampling=0.0, export_s=60.0)
        try:
            tracer = found.tracer_provider.get_tracer("u6g.test")
            with tracer.start_as_current_span("started here"):
                pass
            with tracer.start_as_current_span("continued", context=telemetry.parent(SAMPLED)):
                pass
            assert found.tracer_provider.force_flush(5000)
        finally:
            found.shutdown()
        assert [s.name for s in traces.spans()] == ["continued"]


def test_an_export_without_its_endpoint_or_with_a_ratio_beyond_one_is_refused() -> None:
    with pytest.raises(ValueError, match="names the Collector's endpoint"):
        telemetry.exporting("", "u6g-de", {})
    with pytest.raises(ValueError, match=r"within \[0, 1\], found 1.5"):
        telemetry.exporting("http://127.0.0.1:4317", "u6g-de", {}, sampling=1.5)


def test_a_histogram_in_seconds_has_buckets_of_seconds() -> None:
    with collector() as (endpoint, _, metrics):
        found = telemetry.exporting(endpoint, "u6g-de", {}, export_s=60.0)
        try:
            runtime = telemetry.Telemetry(
                "de", INSTANCE, 4, tracer_provider=found.tracer_provider, meter_provider=found.meter_provider
            )
            runtime.record(runtime.capability_latency, 0.003)
            other = found.meter_provider.get_meter("u6g.test").create_histogram("u6g_test_bytes", unit="By")
            other.record(3)
            assert found.meter_provider.force_flush(5000)
        finally:
            found.shutdown()
        points = metrics.histograms()
    latency = points["u6g_capability_latency_seconds"]
    assert list(latency.explicit_bounds) == list(telemetry.SECONDS)
    below = telemetry.SECONDS.index(0.005)
    assert [i for i, n in enumerate(latency.bucket_counts) if n] == [below]
    assert list(points["u6g_test_bytes"].explicit_bounds) != list(telemetry.SECONDS)


def test_a_log_record_reaches_the_collector_with_the_trace_and_span_of_its_call() -> None:
    log = logging.getLogger("u6g.test.export")
    with collector() as (endpoint, _, _):
        found = telemetry.exporting(endpoint, "u6g-de", {"u6g.instance": INSTANCE}, export_s=60.0)
        log.addHandler(found.handler)  # as install puts it on the root logger
        sdk = logging.getLogger("opentelemetry.test.export")
        sdk.addHandler(found.handler)
        level = log.level
        log.setLevel(logging.DEBUG)
        try:
            tracer = found.tracer_provider.get_tracer("u6g.test")
            with tracer.start_as_current_span("u6g.logic") as span:
                log.info("the logic answered")
                log.debug("a detail below INFO")
                log.warning("a record came late")
                sdk.warning("the SDK's own record")
            called = span.get_span_context()
        finally:
            log.removeHandler(found.handler)
            sdk.removeHandler(found.handler)
            log.setLevel(level)
            found.shutdown()  # exports what the providers hold
    records = LOGS.records()
    assert [(r.body.string_value, r.severity_text, r.severity_number) for r in records] == [
        ("the logic answered", "INFO", 9),
        ("a record came late", "WARNING", 13),
    ]
    for record in records:
        assert record.trace_id == called.trace_id.to_bytes(16, "big")
        assert record.span_id == called.span_id.to_bytes(8, "big")
        attributes = {a.key: a.value for a in record.attributes}
        assert attributes["logger.name"].string_value == "u6g.test.export"
    (resource,) = LOGS.resources()
    assert resource["service.name"] == "u6g-de" and resource["u6g.instance"] == INSTANCE


def test_install_puts_the_handler_on_the_root_logger_and_shutdown_takes_it_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    made: list[Any] = []
    monkeypatch.setattr(trace_api, "set_tracer_provider", made.append)
    monkeypatch.setattr(metrics_api, "set_meter_provider", made.append)
    monkeypatch.setattr(opentelemetry._logs, "set_logger_provider", made.append)
    root = logging.getLogger()
    with collector() as (endpoint, _, _):
        found = telemetry.exporting(endpoint, "u6g-de", {}, export_s=60.0)
        try:
            telemetry.install(found)
            assert made == [found.tracer_provider, found.meter_provider, found.logger_provider]
            assert found.handler in root.handlers and found.handler.level == logging.INFO
        finally:
            found.shutdown()
    assert found.handler not in root.handlers
