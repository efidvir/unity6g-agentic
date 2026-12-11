"""The settings of a Monitoring System (specification Section 9, Annex B.1), checked before the runtime
starts.

The agent host resolves them from the descriptor's monitoring function, observation scope and failure policy
and from the catalog's source kinds and metrics: the declared sources with their acquisition patterns, the
metrics with their type, unit, aggregation, source and window, the granted scope view, and the responses of
the failure policy. The runtime refuses to start on settings it could not enforce: a metric of an undeclared
source, a pattern with an expected count and no period, two metrics a condition could not tell apart, an
aggregation the metric's type does not permit."""

from collections.abc import Mapping
from dataclasses import dataclass

from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.names import bare_ref, catalog_identity
from u6g.runtime.actions import seconds

COUNTED = frozenset({"periodicStream", "poll", "activeProbe"})
"""The patterns whose windows have an expected count of records; loss is not determinable for the others
([FW] 4.3.3)."""

PERMITTED = {
    "gauge": frozenset({"mean", "last", "sum", "min", "max", "count"}),
    "counter": frozenset({"sum", "last", "max", "count"}),
    "state": frozenset({"last", "count"}),
    "event": frozenset({"count", "last"}),
}
"""The aggregations each type of metric permits."""


class ConfigurationError(ValueError):
    """The runtime configuration cannot run a Monitoring System; the runtime does not start."""


@dataclass(frozen=True)
class Source:
    name: str
    kind: str
    adapter: str
    pattern: str
    interval_s: float | None


@dataclass(frozen=True)
class Metric:
    metric: str
    """The catalog reference, <kind-path>@<version>."""
    name: str
    """The name a condition gives it: the last part of its catalog identity."""
    object_class: str
    type: str
    unit: str
    aggregation: str
    source: str
    window_s: float


@dataclass(frozen=True)
class Policy:
    source_loss: str
    staleness_s: float
    partial_scope: str
    health_cadence_s: float


@dataclass(frozen=True)
class Live:
    """The gate's live observation (specification Section 15.4): the latest windows of every metric, as many
    as windows, each published with an object observed and its coverage at or above min_coverage."""

    min_coverage: float
    windows: int


@dataclass(frozen=True)
class MsSettings:
    contract: str
    sources: Mapping[str, Source]
    metrics: Mapping[str, Metric]
    """The metrics by their catalog reference."""
    by_name: Mapping[str, Metric]
    view: int
    tags: Mapping[str, str]
    objects: Mapping[str, tuple[str, ...]]
    policy: Policy
    deadline_s: float
    outputs: tuple[str, ...]
    live: Live

    def metric(self, ref: str) -> Metric | None:
        return self.metrics.get(bare_ref(ref))


def check_settings(config: RuntimeConfig) -> MsSettings:
    """The settings of a Monitoring System, refused where the runtime could not enforce them."""
    monitoring = config.monitoring
    if config.capability != "ms" or monitoring is None:
        raise ConfigurationError("a Monitoring System runs with the monitoring settings of its configuration")
    problems: list[str] = []
    outputs = tuple(str(o.binding) for o in config.outputs if str(o.flow) == "observation")
    if not outputs:
        problems.append("no output binding carries the observation flow")
    sources: dict[str, Source] = {}
    for setting in monitoring.sources:
        name = str(setting.name)
        if name in sources:
            problems.append(f"the source {name} appears twice")
        interval_s = None
        if setting.interval is not None:
            interval_s = seconds(str(setting.interval), f"the interval of {name}", problems)
        elif setting.pattern in COUNTED:
            problems.append(f"the source {name} acquires by {setting.pattern} without its interval")
        sources[name] = Source(
            name, bare_ref(str(setting.kind)), setting.adapter, setting.pattern, interval_s
        )
    metrics: dict[str, Metric] = {}
    by_name: dict[str, Metric] = {}
    for entry in monitoring.metrics:
        ref = bare_ref(str(entry.metric))
        name = catalog_identity(ref).rsplit("/", 1)[-1]
        if ref in metrics:
            problems.append(f"the metric {ref} appears twice")
        if name in by_name and by_name[name].metric != ref:
            problems.append(f"the metrics {by_name[name].metric} and {ref} share the name {name}")
        if str(entry.source) not in sources:
            problems.append(f"the metric {ref} comes from {entry.source}, which is not a declared source")
        if entry.aggregation not in PERMITTED[entry.type]:
            problems.append(f"the metric {ref}, of type {entry.type}, does not permit {entry.aggregation}")
        window_s = seconds(str(entry.window), f"the window of {ref}", problems)
        metric = Metric(
            ref,
            name,
            str(entry.object_class),
            entry.type,
            entry.unit,
            entry.aggregation,
            str(entry.source),
            window_s,
        )
        metrics[ref] = metric
        by_name[name] = metric
    scope = monitoring.scope
    objects = {str(k): tuple(str(o) for o in v) for k, v in scope.objects.items()}
    for metric in metrics.values():
        if metric.object_class not in objects:
            problems.append(f"the scope view holds no object of the class {metric.object_class}")
    policy = monitoring.policy
    staleness_s = seconds(str(policy.staleness), "the staleness threshold", problems)
    cadence_s = seconds(str(policy.health_cadence), "the health cadence", problems)
    deadline_s = seconds(str(config.deadline), "the deadline of Collect", problems)
    if problems:
        raise ConfigurationError("; ".join(problems))
    return MsSettings(
        contract=bare_ref(str(monitoring.contract)),
        sources=sources,
        metrics=metrics,
        by_name=by_name,
        view=scope.view,
        tags={str(k): str(v) for k, v in scope.tags.items()},
        objects=objects,
        policy=Policy(policy.source_loss, staleness_s, policy.partial_scope, cadence_s),
        deadline_s=deadline_s,
        outputs=outputs,
        live=Live(float(monitoring.live_observation.min_coverage), int(monitoring.live_observation.windows)),
    )


__all__ = [
    "COUNTED",
    "PERMITTED",
    "ConfigurationError",
    "Live",
    "Metric",
    "MsSettings",
    "Policy",
    "Source",
    "check_settings",
]
