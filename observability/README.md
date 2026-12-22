# u6g-observability

The package of the specification's Section 23.5, versioned with the platform: the Collector configurations, the
recording and alerting rules, and the Grafana dashboards. Its first version (work item 1.15) covers one trace
per cycle, the loop's metrics, and the domain overview and agent detail dashboards.

| Path | What it holds |
| --- | --- |
| `collector/agent.yaml` | The Collector of each node: OTLP from the node's components to the site's gateway |
| `collector/gateway.yaml` | The gateway of a site: tail sampling, metrics to Prometheus, traces to Tempo, logs to Loki |
| `prometheus/recording-rules.yaml` | The UNITY-6G KPIs of Section 23.3 and the capabilities' latency terms |
| `prometheus/alerting-rules.yaml` | The alerts of Section 23.5 that the running components feed |
| `grafana/domain-overview.json`, `grafana/agent-detail.json` | The domain overview and agent detail dashboards |
| `grafana/fabric.json` | The fabric: registrations, verdict latency per mode, verdicts by kind, the endpoint's faults |
| `grafana/holds.json` | The holds board: every standing hold with its kind, object, holder, start and agents affected |
| `grafana/provisioning/datasources.yaml` | Prometheus, Tempo and Loki under the uids the dashboards name |

## What the runtimes record

The runtimes record through the OpenTelemetry API (`runtime/python/u6g/telemetry.py`); the process that hosts
a runtime installs the SDK's providers, which export over OTLP/gRPC to the Collector its configuration's
`telemetry.endpoint` names, at its `telemetry.sampling` (`u6g.telemetry.exporting`, `u6g.entrypoint`). Every
histogram in seconds goes with the bounds of `u6g.telemetry.SECONDS`, from 100 us to five minutes, which the
dashboards' and the recording rules' quantiles interpolate between. The process's log records, from INFO up, go
to the same Collector, each with the trace and span of its call where it runs in one
(`u6g.telemetry.LogExport`, on the root logger once the export is installed), and the gateway writes them to
Loki, where Grafana opens a record's trace; the SDK's own records stay out of the export.

- A cycle is one trace. An observation's publication starts it (the span `u6g.egress` of the Monitoring System),
  its envelope carries the trace context, and each capability's stages are spans of the same trace: the
  insight continues the observation's, the intent the insight's through its mediation, and the outcome, which
  carries the trace context of the Actuator's last step, closes it.
- Spans: `u6g.ingress`, `u6g.pregate`, `u6g.logic`, `u6g.postgate`, `u6g.mediate`, `u6g.egress`, and the
  Actuator's `u6g.act.lastmile`, `u6g.act.submit`, `u6g.act.verify`, `u6g.act.rollback`. Each carries
  `u6g.instance`, `u6g.generation`, `u6g.capability`, `u6g.domain` and, where they apply, `u6g.correlation`,
  `u6g.action_type`, `u6g.verdict` and `u6g.outcome`.
- Metrics, labelled alike (`u6g_instance`, ...): `u6g_capability_latency_seconds`,
  `u6g_runtime_overhead_seconds`, `u6g_binding_latency_seconds`, `u6g_capability_invocations_total`,
  `u6g_deadline_overrun_total`, `u6g_conformance_faults_total`, `u6g_act_verification_latency_seconds`,
  `u6g_reconfiguration_time_seconds`, `u6g_cycles_without_enforcement_total`, `u6g_outcomes_total` and
  `u6g_verdicts_total`.

The agent host sets each capability's resource attributes `domain_kind` and `latency_class`, which the
gateway turns into labels. `u6g_loop_time_seconds` waits for the intent to carry the event time of its earliest
observation. The objective status of the dashboards comes from evaluation in the AI/ML domain's process,
`u6g_objective_status` with its `kpi` and `status` and `u6g_assurance_state` with its `state`, 1 for each held
by an instance's latest evaluation (`u6g_eval.service.instrument`); the authority states come from the agent
host, `u6g_authority_state` with its `state`, 1 for the state each copy it holds is in, with the instance,
domain and generation (`u6g_agenthost.copies.instrument`), exported to the node's Collector of
`config.platform.collector`. The holds board reads the agent host's `u6g_hold_start_seconds`, the start of
each standing hold, and `u6g_hold_affected`, the instances it affects, with the hold's `kind`, `object`,
`parameter`, `holder` and `reason_code` (`u6g_agenthost.holds.instrument`); the domain overview counts the
holds in force from it. `u6g_hold_review_seconds` gives each manual hold's review interval, which the board
shows as the time left before the review and the alert `U6GManualHoldOverdue` compares with the time the hold
has stood. The alerts on gates and demotions read the agent host's counters
`u6g_gate_failures_total`, by the check that failed, and `u6g_demotions_total`, by trigger and state, beside
`u6g_gate_results_total`, every gate recorded by its outcome (`u6g_agenthost.gate`, `u6g_agenthost.demotion`).

## What the fabric endpoint records

The domain's fabric endpoint (`u6g_mediator`) exports over OTLP to the node's Collector of its settings'
`telemetry`, as the service `u6g-fabric` with its domain, and gives the fabric's dashboard its metrics
(`u6g_mediator.service`):

- `u6g_fabric_verdict_latency_seconds`, from a submission's arrival to its verdict, with the endpoint's
  `u6g_domain`, the mode of mediation (`u6g_mode`, `domain` for a domain endpoint) and the verdict's kind
  (`u6g_verdict`); a dry run's is left out.
- `u6g_fabric_registrations`, 1 for each instance registered, with its `u6g_instance`, `u6g_domain` and
  `u6g_generation`.
- `u6g_conformance_faults_total`, the conformance faults the endpoint detected, with the instance, its domain
  and the fault's `u6g_kind`, beside the runtimes' own.

The fabric's dashboard (`grafana/fabric.json`) reads them for a domain: its registrations, the verdict latency
per mode (p50 and p99), the verdicts by kind and the faults the endpoint detected. The screening basis versions,
escalations, implicit-conflict attributions and oscillation it lists in Section 23.5 follow with the fabric's
screening, escalation and attribution. Each submission is a span, `u6g.fabric.submit`, in the cycle's trace:
the Decision Engine's client sends the trace context of its mediation stage in the call's metadata
(`u6g.de.transport.GrpcFabric`), and the span carries the endpoint's domain and mode, the instance, its
generation, the verdict and its reason code, or the reason code of a refusal.
