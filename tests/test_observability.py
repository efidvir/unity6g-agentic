"""Work item 1.15, the observability package's first version (specification Section 23): one trace per cycle,
the loop's metrics, and the package's configurations, rules and dashboards.

- The reference agent on its recorded rain fade, with an SDK recording in memory: the cycle that ends in the
  verified change of modulation is one trace, from the observation's publication through the Analytics
  Engine, the Decision Engine and its mediation, the Actuator's last mile, submission and verification, to
  the outcome the Decision Engine takes in; every span is a stage the specification names and carries the
  instance, generation, capability and domain.
- The runtimes count their invocations, latency, overhead, verification and reconfiguration time.
- The package: the recording rules name metrics the runtimes record, the dashboards and alerts are of their
  forms, each dashboard's queries are balanced and read metrics the platform's code names or its recording
  rules record (the fabric's those of the fabric endpoint), the platform health dashboard reads besides them
  the exporters' metrics the package lists, each with its assumption in the register, and the Collector's
  configurations hold their pipelines, the node's with the scrape of its exporters."""

import json
import re
from collections import Counter, defaultdict
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, MetricsData
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from redis_server import Server, running
from u6g.telemetry import ACT_STAGES, STAGES, span_context
from u6g_cli.harness.agent import load_agent
from u6g_cli.harness.replay import load_replay
from u6g_cli.harness.run import Options, Run, run_agent

ROOT = Path(__file__).resolve().parents[1]
AGENT = ROOT / "examples" / "agents" / "link-assurance"
FADE = AGENT / "replay" / "fade.jsonl"
PACKAGE = ROOT / "observability"
ATTRIBUTES = ("u6g.instance", "u6g.generation", "u6g.capability", "u6g.domain")
GENERATION = load_agent(AGENT).generation


@pytest.fixture(scope="module")
def server() -> Iterator[Server]:
    with running() as instance:
        yield instance


@pytest.fixture(scope="module")
def traced(server: Server) -> tuple[Run, tuple[ReadableSpan, ...], MetricsData]:
    exporter = InMemorySpanExporter()
    tracers = TracerProvider()
    tracers.add_span_processor(SimpleSpanProcessor(exporter))
    reader = InMemoryMetricReader()
    meters = MeterProvider(metric_readers=[reader])
    options = Options(state=server.url, tracer_provider=tracers, meter_provider=meters)
    done = run_agent(load_agent(AGENT), load_replay(FADE), options)
    metrics = reader.get_metrics_data()
    assert metrics is not None
    return done, exporter.get_finished_spans(), metrics


def trace_of(document: dict[str, Any]) -> int:
    found = span_context(document["envelope"]["traceparent"])
    assert found is not None
    return found.trace_id


def test_a_cycle_is_one_trace(traced: tuple[Run, tuple[ReadableSpan, ...], MetricsData]) -> None:
    """The intent of the fade and its outcome are of the trace that the observation behind them started."""
    done, spans, _ = traced
    (intent,) = done.report.emitted("de", "intent")
    (outcome,) = done.report.emitted("act", "outcome")
    cycle = trace_of(dict(intent))
    assert trace_of(dict(outcome)) == cycle
    within = [s for s in spans if s.context is not None and s.context.trace_id == cycle]
    by_capability: dict[str, list[str]] = defaultdict(list)
    for span in sorted(within, key=lambda s: s.start_time or 0):
        by_capability[str(span.attributes["u6g.capability"])].append(span.name)  # type: ignore[index]
    roots = [s for s in within if s.parent is None]
    assert [(r.name, r.attributes["u6g.capability"]) for r in roots] == [("u6g.egress", "ms")]  # type: ignore[index]
    assert {"u6g.ingress", "u6g.pregate", "u6g.logic", "u6g.postgate", "u6g.egress"} <= set(
        by_capability["ae"]
    )
    assert {"u6g.ingress", "u6g.logic", "u6g.egress", "u6g.mediate"} <= set(by_capability["de"])
    assert {"u6g.act.lastmile", "u6g.act.submit", "u6g.act.verify"} <= set(by_capability["act"])
    observation = [d for d in done.report.emitted("ms", "observation") if trace_of(dict(d)) == cycle]
    assert len(observation) == 1, "one observation starts the cycle"
    insights = [d for d in done.report.emitted("ae", "insight") if trace_of(dict(d)) == cycle]
    assert "link-0041" in {d["subject"] for d in insights}, "the insights of the cycle continue it"
    ids = {s.context.span_id: s for s in within if s.context is not None}
    for span in within:
        if span.parent is not None:
            assert span.parent.span_id in ids, f"{span.name} hangs from a span of its own trace"
    deciding = by_capability["de"]
    assert deciding.count("u6g.ingress") >= 2, "the Decision Engine takes in the insight, then the outcome"


def test_every_span_is_a_named_stage_with_its_attributes(
    traced: tuple[Run, tuple[ReadableSpan, ...], MetricsData],
) -> None:
    _, spans, _ = traced
    assert spans
    assert {s.name for s in spans} <= set(STAGES) | set(ACT_STAGES)
    for span in spans:
        attributes = span.attributes or {}
        assert all(name in attributes for name in ATTRIBUTES), span.name
        assert attributes["u6g.domain"] == "tx-1" and attributes["u6g.generation"] == GENERATION
    act = [s for s in spans if s.name.startswith("u6g.act.")]
    assert all((s.attributes or {}).get("u6g.action_type") for s in act)
    mediated = [s for s in spans if s.name == "u6g.mediate"]
    assert {(s.attributes or {}).get("u6g.verdict") for s in mediated} == {"allow"}


def points(metrics: MetricsData) -> dict[str, list[Any]]:
    found: dict[str, list[Any]] = defaultdict(list)
    for resource in metrics.resource_metrics:
        for scope in resource.scope_metrics:
            for metric in scope.metrics:
                found[metric.name].extend(metric.data.data_points)
    return found


def test_the_loop_is_measured(traced: tuple[Run, tuple[ReadableSpan, ...], MetricsData]) -> None:
    done, _, metrics = traced
    found = points(metrics)
    invoked = Counter(
        str(p.attributes["u6g.capability"]) for p in found["u6g_capability_invocations_total"] for _ in [p]
    )
    assert {"ms", "ae", "de"} <= set(invoked)
    latency = {str(p.attributes["u6g.capability"]): p.count for p in found["u6g_capability_latency_seconds"]}
    assert latency["ae"] > 0 and latency["de"] > 0 and latency["ms"] > 0
    assert any(p.count > 0 for p in found["u6g_runtime_overhead_seconds"])
    (verification,) = found["u6g_act_verification_latency_seconds"]
    assert verification.count == 1
    assert verification.attributes["u6g.action_type"].endswith("set-modulation-profile@1.1.0")
    (reconfiguration,) = found["u6g_reconfiguration_time_seconds"]
    assert reconfiguration.count == 1 and 0 <= reconfiguration.sum < 60
    assert "u6g_cycles_without_enforcement_total" not in found, "the one transaction closed verified"
    faults = {str(p.attributes["u6g.kind"]): p.value for p in found["u6g_conformance_faults_total"]}
    assert faults == {}, f"the reference agent runs without conformance faults: {faults}"
    assert len(done.report.emitted("act", "outcome")) == 1


# The package


def recording_rules() -> list[dict[str, Any]]:
    rules = yaml.safe_load((PACKAGE / "prometheus" / "recording-rules.yaml").read_text())
    return [rule for group in rules["groups"] for rule in group["rules"]]


INSTRUMENTS = {
    "u6g_capability_latency_seconds",
    "u6g_runtime_overhead_seconds",
    "u6g_binding_latency_seconds",
    "u6g_capability_invocations_total",
    "u6g_deadline_overrun_total",
    "u6g_conformance_faults_total",
    "u6g_act_verification_latency_seconds",
    "u6g_loop_time_seconds",
    "u6g_reconfiguration_time_seconds",
    "u6g_cycles_without_enforcement_total",
    "u6g_outcomes_total",
    "u6g_verdicts_total",
}


def test_the_recording_rules_read_what_the_runtimes_record() -> None:
    """Each recording rule reads the runtimes' metrics, and those of the clocks the hosts' exporters the
    package lists."""
    rules = recording_rules()
    assert {"u6g:loop_time:p99_rt_ran", "u6g:deadline_miss_ratio", "u6g:time_to_authority:p50"} <= {
        r["record"] for r in rules
    }
    listed = exporter_metrics()
    for rule in rules:
        named = names_in(rule["expr"])
        ours = {n for n in named if n.startswith("u6g")}
        recorded = ours - {"u6g_time_to_authority_seconds"}  # evaluation records it (item 1.13)
        assert recorded <= INSTRUMENTS, f"{rule['record']} reads {recorded - INSTRUMENTS}"
        assert named - ours <= set(listed), f"{rule['record']} reads {named - ours - set(listed)}"
    clocks = {r["record"]: names_in(r["expr"]) for r in rules if "clock" in r["record"]}
    assert set(clocks) == {"u6g_clock_offset_seconds", "u6g:clock_bound_seconds"}
    offsets = [names_in(r["expr"]) for r in rules if r["record"] == "u6g_clock_offset_seconds"]
    assert offsets == [
        {
            "chrony_tracking_last_offset_seconds",
            "chrony_tracking_root_dispersion_seconds",
            "chrony_tracking_root_delay_seconds",
        },
        {"openshift_ptp_offset_ns"},
    ]
    assert clocks["u6g:clock_bound_seconds"] == {"u6g_capability_invocations_total"}


def test_the_dashboards_and_alerts_are_of_their_forms() -> None:
    dashboards = sorted((PACKAGE / "grafana").glob("*.json"))
    titles = {json.loads(d.read_text())["title"] for d in dashboards}
    assert {"U6G domain overview", "U6G agent detail", "U6G fabric", "U6G platform health"} <= titles
    for dashboard in dashboards:
        body = json.loads(dashboard.read_text())
        assert body["uid"] and body["panels"] and body["schemaVersion"] >= 39
        for panel in body["panels"]:
            for target in panel.get("targets", []):
                assert target.get("expr") or target.get("query"), (dashboard.name, panel["title"])
    alerts = yaml.safe_load((PACKAGE / "prometheus" / "alerting-rules.yaml").read_text())
    names = {rule["alert"] for group in alerts["groups"] for rule in group["rules"]}
    assert {"U6GGateFailed", "U6GDemotion", "U6GTargetHeld", "U6GDeadlineOverruns", "U6GClockOffset"} <= names


NAMED = re.compile(r'"(u6g_[a-z]+(?:_[a-z]+)*)"')
"""A metric's name as the platform's code writes it, a string of its own."""
CODE = [ROOT / "runtime" / "python" / "u6g", *sorted((ROOT / "services").glob("*/u6g_*"))]


def named_in_code() -> set[str]:
    """Every name of the form u6g_... that the platform's code writes as a string, its metrics among them."""
    names: set[str] = set()
    for source in CODE:
        for path in source.rglob("*.py"):
            names |= set(NAMED.findall(path.read_text()))
    return names


def metrics_of(expr: str) -> set[str]:
    """The platform's metrics a query reads, a histogram's series by its own name."""
    return {n for n in names_in(expr) if n.startswith("u6g_")}


KEYWORDS = {"by", "without", "on", "ignoring", "group_left", "group_right", "bool", "and", "or", "unless"}
KEYWORDS |= {"offset", "inf", "nan"}


def names_in(expr: str) -> set[str]:
    """Every metric a PromQL query reads, whatever its exporter: the names left once the strings, the label
    matchers, the ranges, the label lists of by, without, on, ignoring and the groupings, the functions and
    the keywords are taken out; label_values reads its first argument. The platform's histograms by their
    own names."""
    text = re.sub(r'"(?:[^"\\]|\\.)*"', '""', expr)
    text = re.sub(r"label_values\(\s*([a-zA-Z_:][\w:]*)[^)]*\)", r" \1 ", text)
    text = re.sub(r"\{[^}]*\}|\[[^\]]*\]", " ", text)
    text = re.sub(r"\b(?:by|without|on|ignoring|group_left|group_right)\s*\([^)]*\)", " ", text)
    found = set()
    for match in re.finditer(r"(?<![\w.$:])([a-zA-Z_:][\w:]*)(?![\w:])(?!\s*\()", text):
        name = match.group(1)
        if name not in KEYWORDS:
            found.add(re.sub(r"_(bucket|sum|count)$", "", name) if name.startswith("u6g_") else name)
    return found


def recorded_by_rules() -> set[str]:
    """The series the recording rules record, the clock offset of each node among them."""
    return {rule["record"] for rule in recording_rules()}


def exporter_metrics() -> dict[str, dict[str, Any]]:
    """Each exporter's metric the package reads, with its exporter in observability/exporters.yaml."""
    listed = yaml.safe_load((PACKAGE / "exporters.yaml").read_text())["exporters"]
    found: dict[str, dict[str, Any]] = {}
    for exporter in listed:
        for metric in exporter["metrics"]:
            assert metric not in found, f"{metric} is listed twice"
            found[metric] = exporter
    return found


def test_names_in_finds_every_metric_of_a_query() -> None:
    assert names_in('sum by (le, u6g_domain) (rate(u6g_x_seconds_bucket{u6g_site=~"$site"}[5m]))') == {
        "u6g_x_seconds"
    }
    assert names_in("max by (a) (u6g_a) > on (a) u6g:b_seconds or c_total * 0 + 1e-4") == {
        "u6g_a",
        "u6g:b_seconds",
        "c_total",
    }
    assert names_in('label_values(up{job="x"}, u6g_site)') == {"up"}
    assert names_in('label_replace(abs(d_ns{p=~"a|b"}) / 1e9, "source", "ptp", "", "") - time()') == {"d_ns"}


def test_the_dashboards_read_what_the_platform_records() -> None:
    """Each Prometheus query of each dashboard, its variables' too, is balanced and reads metrics the
    platform's code names or its recording rules record; the fabric's dashboard reads the fabric
    endpoint's."""
    known = named_in_code() | recorded_by_rules()
    listed = exporter_metrics()
    assert {"u6g_fabric_verdict_latency_seconds", "u6g_fabric_registrations", "u6g_objective_status"} <= known
    read: dict[str, set[str]] = {}
    for dashboard in sorted((PACKAGE / "grafana").glob("*.json")):
        body = json.loads(dashboard.read_text())
        queries = [t["expr"] for p in body["panels"] for t in p.get("targets", []) if "expr" in t]
        queries += [v["definition"] for v in body["templating"]["list"]]
        read[body["uid"]] = set()
        for query in queries:
            depth = 0
            for ch in query:
                depth += {"(": 1, ")": -1}.get(ch, 0)
                assert depth >= 0, (dashboard.name, query)
            assert depth == 0, (dashboard.name, query)
            read[body["uid"]] |= metrics_of(query)
            others = {n for n in names_in(query) if not n.startswith("u6g")}
            assert others <= set(listed), (dashboard.name, others - set(listed))
        assert read[body["uid"]] and read[body["uid"]] <= known, (dashboard.name, read[body["uid"]] - known)
    assert read["u6g-holds"] == {
        "u6g_authority_state",
        "u6g_hold_start_seconds",
        "u6g_hold_affected",
        "u6g_hold_review_seconds",
    }
    assert read["u6g-fabric"] == {
        "u6g_fabric_registrations",
        "u6g_fabric_verdict_latency_seconds",
        "u6g_conformance_faults_total",
    }


def test_the_alerts_read_what_the_platform_records() -> None:
    """Every alerting rule reads metrics the platform's code names or its recording rules record: the gates'
    failures and the demotions the agent host counts, and each node's clock offset against its class bound."""
    known = named_in_code() | recorded_by_rules()
    alerts = yaml.safe_load((PACKAGE / "prometheus" / "alerting-rules.yaml").read_text())
    read = {rule["alert"]: names_in(rule["expr"]) for group in alerts["groups"] for rule in group["rules"]}
    assert read["U6GGateFailed"] == {"u6g_gate_failures_total"}
    assert read["U6GDemotion"] == {"u6g_demotions_total"}
    assert read["U6GManualHoldOverdue"] == {"u6g_hold_start_seconds", "u6g_hold_review_seconds"}
    assert read["U6GClockOffset"] == {"u6g_clock_offset_seconds", "u6g:clock_bound_seconds"}
    for alert, metrics in read.items():
        assert metrics and metrics <= known, (alert, metrics - known)


def register() -> str:
    """The register of assumptions and requirements in STATE.md."""
    state = (ROOT / "STATE.md").read_text()
    start = state.index("## Assumptions and requirements to settle")
    return state[start : state.index("\n## ", start + 1)]


def test_the_platform_health_reads_the_platform_and_the_exporters_it_lists() -> None:
    """The platform health dashboard reads the platform's own metrics, the clock offsets its recording rules
    record, and the exporters' metrics observability/exporters.yaml lists; every listed metric is read, and
    each exporter's assumption stands in the register."""
    body = json.loads((PACKAGE / "grafana" / "platform-health.json").read_text())
    queries = [t["expr"] for p in body["panels"] for t in p.get("targets", [])]
    queries += [v["definition"] for v in body["templating"]["list"]]
    read = set().union(*(names_in(q) for q in queries))
    ours = {n for n in read if n.startswith("u6g")}
    assert ours == {
        "u6g_clock_offset_seconds",
        "u6g:clock_bound_seconds",
        "u6g_fabric_registrations",
        "u6g_fabric_verdict_latency_seconds",
        "u6g_gate_results_total",
        "u6g_gate_failures_total",
    }
    assert ours <= named_in_code() | recorded_by_rules()
    listed = exporter_metrics()
    assert read - ours <= set(listed), read - ours - set(listed)
    rules = set().union(*(names_in(r["expr"]) for r in recording_rules()))
    assert set(listed) == (read - ours) | (rules & set(listed)), set(listed) - read - rules
    assert {listed[m]["component"] for m in read - ours} >= {
        "the bus and each domain's stream layer",
        "the runtimes' state stores",
        "the SPIRE servers",
    }
    standing = register()
    for exporter in {e["assumption"] for e in listed.values()}:
        assert re.search(rf"^- {exporter} .*", standing, re.M), f"{exporter} stands in the register"
    assert all(p["title"] for p in body["panels"]) and body["uid"] == "u6g-platform-health"


def test_the_collector_configurations_hold_their_pipelines() -> None:
    agent = yaml.safe_load((PACKAGE / "collector" / "agent.yaml").read_text())
    gateway = yaml.safe_load((PACKAGE / "collector" / "gateway.yaml").read_text())
    assert set(agent["service"]["pipelines"]) == {"traces", "metrics", "logs"}
    assert all(p["exporters"] == ["otlp/gateway"] for p in agent["service"]["pipelines"].values())
    assert agent["service"]["pipelines"]["metrics"]["receivers"] == ["otlp", "prometheus"]
    (scrape,) = agent["receivers"]["prometheus"]["config"]["scrape_configs"]
    assert scrape["job_name"] == "u6g-exporters"
    (pods,) = scrape["kubernetes_sd_configs"]
    assert pods["selectors"] == [{"role": "pod", "field": "spec.nodeName=${env:K8S_NODE_NAME}"}]
    kept = scrape["relabel_configs"][0]
    assert kept["action"] == "keep" and kept["regex"] == "true"
    assert kept["source_labels"] == ["__meta_kubernetes_pod_annotation_prometheus_io_scrape"]
    pipelines = gateway["service"]["pipelines"]
    assert "tail_sampling" in pipelines["traces"]["processors"]
    policies = {p["name"] for p in gateway["processors"]["tail_sampling"]["policies"]}
    assert {"not-verified", "denied-or-suppressed", "faults", "ordinary-share"} <= policies
    assert pipelines["traces"]["exporters"] == ["otlp/tempo"]
    assert pipelines["metrics"]["exporters"] == ["prometheusremotewrite"]
    assert pipelines["logs"]["exporters"] == ["otlphttp/loki"]
