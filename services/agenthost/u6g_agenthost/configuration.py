"""The runtime configuration of each capability (specification Annex B), which the agent host resolves at
realization and writes as the ConfigMap mounted at /etc/u6g/runtime.yaml, one per capability and generation.

Every value comes from one of six places, and from nowhere else:

- the admitted descriptor: the functions, the flows, the action space, the objectives, the failure policy, the
  model hooks, the deployment, and the content hash it was admitted by;
- the catalog: each metric's type, unit, aggregation and sources; each source kind's and each controller
  binding's adapter; each insight type's payload; each action type's parameters, operations, verification
  predicate and rollback; the contracts that carry the insight types and the action types;
- the instance: its identity, its generation and the scope view bound at instantiation;
- the realization: the effective latency class of the grant, each capability's deadline and the mediation
  deadline of the placement, which must keep [FW] 3.7.3 (each deadline at least its capability's declared
  latency, together within the loop budget);
- the site: the addresses of the agent host, the fabric endpoint, the state store and the Collector, the trust
  domain, the agents' namespace, the domain's source of each source kind, and the settings of the adapter of
  each source kind and controller binding (decision of 2026-12-13), the credentials staying in OpenBao;
- the platform's rules: the windows of the activation gate's live observation (LIVE_WINDOWS).

A value that none of them holds is a problem, and the resolution reports every problem at once."""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

from u6g.contracts import RuntimeConfig
from u6g.names import InstanceName, bare_ref, catalog_identity, fabric_issuer
from u6g.runtime.config import duration_seconds

CAPABILITIES = ("ms", "ae", "de", "act")
LIVE_WINDOWS = 2
"""The consecutive windows of every metric the gate's live observation looks at (specification Section 15.4):
two, the fewest that are consecutive. The specification names no number; STATE.md's register holds it."""
REALIZED_MODES = ("full", "partial")
STATE_POLICIES = {"stateful": "persisted", "statefulRetained": "retained"}
"""The logic's state policy of each state a deployment declares; a stateless capability has none."""
RESOLVED = (
    "instance",
    "capability",
    "generation",
    "latencyClass",
    "deadline",
    "authority",
    "fabric",
    "state",
    "descriptor",
    "logic",
    "inputs",
    "outputs",
    "streamLayer",
    "gates",
    "monitoring",
    "analytics",
    "decision",
    "actuation",
    "stability",
    "reasonCodes",
    "telemetry",
)
"""The order of a runtime configuration's fields, the schema's."""


class Catalog(Protocol):
    """The catalog the agent host reads: each entry by its reference, and every entry."""

    def entry(self, ref: str) -> Mapping[str, Any] | None: ...

    def entries(self) -> Iterable[Mapping[str, Any]]: ...


@dataclass(frozen=True)
class IndexCatalog:
    """A catalog from its index's entries, by <id>@<version>: the catalog service's index or its snapshot."""

    by_ref: Mapping[str, Mapping[str, Any]]

    def entry(self, ref: str) -> Mapping[str, Any] | None:
        return self.by_ref.get(bare_ref(ref))

    def entries(self) -> Iterable[Mapping[str, Any]]:
        return self.by_ref.values()


@dataclass(frozen=True)
class Site:
    """What the agent host knows of its domain's site."""

    domain: str
    trust_domain: str
    namespace: str
    authority: str
    lease: str
    fabric: str
    state: str
    telemetry: str
    stream_layer: str
    """The bootstrap address of the domain's stream layer, host:port (Section 14.4)."""
    sampling: float
    sources: Mapping[str, str]
    """The name of the domain's source of each source kind, by the kind's reference."""
    adapters: Mapping[str, Mapping[str, Any]]
    """The settings of the adapter of each source kind and controller binding, by the kind's or the binding's
    reference: the keyword parameters of its factory a site sets, its endpoints and labels among them."""
    runtime_port: int = 8443
    key_sets: str = "/etc/u6g/fabric"
    feature_store: Mapping[str, Any] | None = None
    """The feature store the site's agents read their feature sets from, in the form of the runtime
    configuration; None where the site gives none."""
    feature_store_reach: Sequence[Mapping[str, Any]] = ()
    """What the pod of an Analytics Engine that reads the feature store reaches of it, as the egress rules
    of a network policy."""
    model_registry: str | None = None
    """The REST URL of the Model Registry of the AI/ML domain whose models the site's agents call outside
    their logic; None where the site names none."""
    model_serving_reach: Sequence[Mapping[str, Any]] = ()
    """What the pod of an Analytics Engine that calls a model served outside its logic reaches of the AI/ML
    domain, its inference endpoints and its Model Registry, as the egress rules of a network policy."""


@dataclass(frozen=True)
class Instance:
    """The instance being realized: its identity, its generation and the values bound at instantiation."""

    name: InstanceName
    generation: int
    scope: Mapping[str, Any]
    """The scope view bound at instantiation: view, tags and objects."""


@dataclass(frozen=True)
class Placement:
    """What the grant and the placement fix for the realization."""

    latency_class: str
    deadlines: Mapping[str, str]
    mediation_deadline: str
    transport: Mapping[str, str]
    """The latency each declared flow may take, as the placement allots it: the demand its binding meets."""
    budget: str
    """The effective loop budget: the declared one, or the loop latency where the class was lowered ([FW]
    3.8)."""
    tiers: Mapping[str, str]
    """Each capability's tier, by the capability: the tier the pod that holds it runs at, where the latencies
    the placement allots were found."""


class ResolutionError(ValueError):
    """A runtime configuration that cannot be resolved: every problem found."""

    def __init__(self, problems: list[str]) -> None:
        super().__init__("; ".join(problems))
        self.problems = problems


def binding_name(instance: InstanceName, producer: str, consumer: str) -> str:
    """The name of the binding of a flow, b-<instance number>-<producer>-<consumer>."""
    return f"b-{instance.local_id.removeprefix('i-')}-{producer}-{consumer}"


def service_address(instance: InstanceName, generation: int, capability: str, site: Site) -> str:
    """The address of a generation's capability's runtime service in the agents' namespace."""
    return f"{instance.resource_name}-g{generation}-{capability}.{site.namespace}.svc:{site.runtime_port}"


def state_prefix(instance: InstanceName) -> str:
    """The instance's prefix in the state store (Annex F.8)."""
    return f"u6g:{instance.domain}:{instance.resource_name}:"


def realized(descriptor: Mapping[str, Any]) -> list[str]:
    """The capabilities the agent realizes itself, in the tuple's order."""
    return [c for c in CAPABILITIES if descriptor["tuple"][c]["mode"] in REALIZED_MODES]


def check_deadlines(
    descriptor: Mapping[str, Any], deadlines: Mapping[str, str], capabilities: list[str], budget: str
) -> list[str]:
    """[FW] 3.7.3: the deadlines of a loop add up to its effective budget, each at least its capability's
    declared latency."""
    problems = []
    operations = descriptor["operations"]
    declared = operations.get("capabilityLatencyP99") or {}
    total = 0.0
    for capability in capabilities:
        if capability not in deadlines:
            problems.append(f"the placement gives {capability} no deadline")
            continue
        given = duration_seconds(deadlines[capability])
        total += given
        if capability in declared and given < duration_seconds(declared[capability]):
            problems.append(
                f"the deadline of {capability}, {deadlines[capability]}, is below its declared latency "
                f"{declared[capability]} ([FW] 3.7.3)"
            )
    if total > duration_seconds(budget) + 1e-9:
        problems.append(
            f"the deadlines add up to {total:g} s, beyond the effective loop budget {budget} ([FW] 3.7.3)"
        )
    return problems


@dataclass
class _Resolver:
    descriptor: Mapping[str, Any]
    catalog: Catalog
    instance: Instance
    placement: Placement
    site: Site
    endpoints: Sequence[Mapping[str, Any]] | None
    """The model endpoints the AI/ML domain raised for the instance, None before it raises them."""
    problems: list[str] = field(default_factory=list)

    # Lookups

    def served(self, served: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
        """The instance's own endpoint of each model served outside the logic, as the AI/ML domain raised it
        ([FW] 3.5.20): of the hook, the model and the digest it pins; none before the domain raises them,
        when the feasibility answer resolves the configuration. Each problem of them noted."""
        if self.endpoints is None:
            return []
        raised = {str(e.get("hook")): e for e in self.endpoints}
        own = []
        for model in served:
            endpoint = raised.pop(str(model["hook"]), None)
            if endpoint is None:
                self.problems.append(
                    f"the AI/ML domain raised no model endpoint for the hook {model['hook']}, which it "
                    f"serves outside the logic ({model['serving']})"
                )
            elif (endpoint.get("model"), endpoint.get("digest")) != (model["model"], model["digest"]):
                self.problems.append(
                    f"the model endpoint of the hook {model['hook']} serves {endpoint.get('model')} at "
                    f"{endpoint.get('digest')}, where the hook pins {model['model']} at {model['digest']}"
                )
            else:
                own.append(dict(endpoint))
        for hook in raised:
            self.problems.append(
                f"a model endpoint was raised for {hook}, which no hook serves at an endpoint"
            )
        return own

    def entry(self, ref: str, kind: str) -> Mapping[str, Any]:
        found = self.catalog.entry(ref)
        if found is None:
            self.problems.append(f"the catalog holds no entry {bare_ref(ref)}")
            return {}
        if found.get("kind") != kind:
            self.problems.append(f"{bare_ref(ref)} is a {found.get('kind')}, where a {kind} belongs")
            return {}
        return found

    def flows(self) -> list[Mapping[str, Any]]:
        return list((self.descriptor.get("interfaces") or {}).get("flows") or [])

    def flow_to(self, capability: str, kind: str) -> Mapping[str, Any] | None:
        return next((f for f in self.flows() if f["to"] == capability and f["kind"] == kind), None)

    def carrying(self, flow: str, refs: Iterable[str]) -> str | None:
        """The contract whose flow carries every entry named, the latest version first."""
        wanted = {bare_ref(r) for r in refs}
        found = [
            e
            for e in self.catalog.entries()
            if e.get("kind") == "ServiceContract"
            and e.get("flow") == flow
            and wanted <= set(e.get("carries") or [])
        ]
        if not found:
            self.problems.append(f"the catalog holds no {flow} contract carrying {', '.join(sorted(wanted))}")
            return None
        best = max(found, key=lambda e: tuple(int(p) for p in str(e["version"]).split(".")))
        return f"{best['id']}@{best['version']}"

    def insight_contract(self) -> str | None:
        types = (self.function("ae") or {}).get("insightTypes") or []
        return self.carrying("insight", [t["schema"] for t in types])

    def intent_contract(self) -> str | None:
        return self.carrying("intent", [a["actionType"] for a in self.descriptor.get("actionSpace") or []])

    def contract_of(self, flow: Mapping[str, Any]) -> str | None:
        kind = flow["kind"]
        if kind == "observation":
            return bare_ref(str((self.function("ms") or {}).get("contract", ""))) or None
        if kind == "insight":
            return self.insight_contract()
        return self.intent_contract()

    def function(self, capability: str) -> Mapping[str, Any] | None:
        found: Mapping[str, Any] | None = (self.descriptor.get("functions") or {}).get(capability)
        return found

    def failure(self, capability: str) -> Mapping[str, Any]:
        found: Mapping[str, Any] = (self.descriptor.get("failurePolicy") or {}).get(capability) or {}
        return found

    # The parts every capability has

    def common(self, capability: str) -> dict[str, Any]:
        deployment = (self.descriptor.get("deployment") or {}).get(capability) or {}
        artifact = str(deployment.get("artifact", ""))
        image = artifact.rpartition("@")[2] if "@sha256:" in artifact else None
        if image is None:
            self.problems.append(
                f"the descriptor pins no image of {capability}'s logic (deployment.{capability}.artifact)"
            )
        logic: dict[str, Any] = {"image": image or ""}
        if deployment.get("state") in STATE_POLICIES:
            logic["statePolicy"] = STATE_POLICIES[deployment["state"]]
        function = self.function(capability) or {}
        inputs = []
        outputs = []
        for flow in self.flows():
            name = binding_name(self.instance.name, flow["from"], flow["to"])
            if flow["to"] == capability:
                taken = {"binding": name, "flow": flow["kind"], "schema": self.contract_of(flow) or ""}
                if "delivery" in flow:
                    taken["delivery"] = flow["delivery"]
                inputs.append(taken)
            if flow["from"] == capability:
                output = {"binding": name, "flow": flow["kind"]}
                if "delivery" in flow:
                    output["delivery"] = flow["delivery"]
                outputs.append(output)
        found: dict[str, Any] = {
            "instance": str(self.instance.name),
            "capability": capability,
            "generation": self.instance.generation,
            "latencyClass": self.placement.latency_class,
            "deadline": self.placement.deadlines.get(capability, ""),
            "authority": {"address": self.site.authority, "lease": self.site.lease},
            "state": {"url": self.site.state, "prefix": state_prefix(self.instance.name)},
            "descriptor": {
                "digest": (self.descriptor.get("integrity") or {}).get("contentHash", ""),
                "parameters": dict(function.get("parameters") or {}),
            },
            "logic": logic,
            "inputs": inputs,
            "outputs": outputs,
            "streamLayer": {"address": self.site.stream_layer},
            "telemetry": {"endpoint": self.site.telemetry, "sampling": self.site.sampling},
        }
        return found

    # The parameters of an action, its stability and its settings

    def parameters(self, action: Mapping[str, Any], entry: Mapping[str, Any]) -> list[dict[str, Any]]:
        names = list(((entry.get("parameters") or {}).get("properties") or {}).keys())
        refs = list((entry.get("targets") or {}).get("parameters") or [])
        if len(names) != len(refs):
            self.problems.append(
                f"{entry.get('id')}@{entry.get('version')} names {len(names)} parameters and controls "
                f"{len(refs)}"
            )
            return []
        bounds = action.get("bounds") or {}
        for name in bounds:
            if name not in names:
                self.problems.append(
                    f"the action space bounds {name}, which {bare_ref(action['actionType'])} lacks"
                )
        found = []
        for name, ref in zip(names, refs, strict=True):
            setting: dict[str, Any] = {"name": name, "parameter": bare_ref(ref)}
            for key in ("enum", "min", "max", "step"):
                if key in (bounds.get(name) or {}):
                    setting[key] = bounds[name][key]
            found.append(setting)
        return found

    def actions(self) -> list[tuple[Mapping[str, Any], Mapping[str, Any]]]:
        return [
            (a, self.entry(a["actionType"], "ActionType")) for a in self.descriptor.get("actionSpace") or []
        ]

    def stability(self, capability: str) -> list[dict[str, Any]]:
        found = []
        for action, _ in self.actions():
            control: dict[str, Any] = {"action": bare_ref(action["actionType"])}
            if capability == "de":
                stability = action.get("stability") or {}
                control["cooldown"] = stability.get("minInterval")
                control["reversalHold"] = stability.get("minHoldBeforeReverse")
                control["maxStep"] = stability.get("maxStep")
            rate = action.get("rateLimit") or {}
            control["ratePerTarget"] = {"max": rate.get("max"), "period": rate.get("per")}
            found.append(control)
        return found

    # Monitoring

    def monitoring(self) -> dict[str, Any]:
        function = self.function("ms") or {}
        sources = []
        by_kind = {}
        for source in function.get("sources") or []:
            kind = bare_ref(source["kind"])
            entry = self.entry(kind, "SourceKind")
            name = self.site.sources.get(kind)
            if name is None:
                self.problems.append(f"the domain has no source of the kind {kind}")
                continue
            by_kind[kind] = name
            setting = {
                "name": name,
                "kind": kind,
                "adapter": entry.get("adapter", ""),
                "pattern": source["pattern"],
            }
            if "interval" in source:
                setting["interval"] = source["interval"]
            setting["settings"] = self.settings(kind, "source kind")
            if not entry.get("adapter"):
                self.problems.append(f"the source kind {kind} names no adapter")
            sources.append(setting)
        windows = function.get("windows") or {}
        metrics = []
        for ref in self.descriptor["scope"]["observation"]["metrics"]:
            entry = self.entry(ref, "Metric")
            name = catalog_identity(ref).rsplit("/", 1)[-1]
            source = next((by_kind[s] for s in entry.get("sources") or [] if s in by_kind), None)
            if source is None:
                self.problems.append(f"no source the agent declares serves {bare_ref(ref)}")
            window = windows.get(name, windows.get("default"))
            if window is None:
                self.problems.append(f"the monitoring function gives {name} no window")
            metrics.append(
                {
                    "metric": bare_ref(ref),
                    "objectClass": entry.get("objectClass", ""),
                    "type": entry.get("type", ""),
                    "unit": (entry.get("value") or {}).get("unit", "1"),
                    "aggregation": entry.get("aggregation", ""),
                    "source": source or "",
                    "window": window or "",
                }
            )
        failure = self.failure("ms")
        policy = {
            key: failure[name]
            for key, name in (
                ("sourceLoss", "sourceLoss"),
                ("staleness", "stalenessThreshold"),
                ("partialScope", "partialScope"),
                ("healthCadence", "healthCadence"),
            )
            if name in failure
        }
        return {
            "contract": bare_ref(str(function.get("contract", ""))),
            "sources": sources,
            "metrics": metrics,
            "scope": dict(self.instance.scope),
            "policy": policy,
            "liveObservation": self.live_observation(),
        }

    def settings(self, ref: str, kind: str) -> dict[str, Any]:
        """The site's settings of the adapter of a source kind or a controller binding."""
        found = self.site.adapters.get(ref)
        if found is None:
            self.problems.append(f"the site gives no settings of the adapter of the {kind} {ref}")
            return {}
        return dict(found)

    def live_observation(self) -> dict[str, Any]:
        """The gate's live observation (specification Section 15.4): the highest minimum coverage the agent's
        consumers declare, the Analytics Engine's minInputCoverage and the Decision Engine's, 0 where none
        does, over the latest LIVE_WINDOWS windows of every metric."""
        minimums = [
            found["minInputCoverage"]
            for found in (self.failure("ae"), self.function("de") or {})
            if "minInputCoverage" in found
        ]
        return {"minCoverage": max(minimums, default=0), "windows": LIVE_WINDOWS}

    # Analytics (Annex B.2)

    def analytics(self) -> dict[str, Any]:
        function = self.function("ae") or {}
        contract = self.insight_contract()
        insight_types = []
        for declared in function.get("insightTypes") or []:
            entry = self.entry(declared["schema"], "InsightType")
            insight_types.append(
                {
                    "type": declared["type"],
                    "insightType": bare_ref(declared["schema"]),
                    "contract": contract or "",
                    "payload": entry.get("payload", {}),
                }
            )
        hooks = {h["id"]: h for h in self.descriptor.get("modelHooks") or []}
        models = []
        for name in function.get("models") or []:
            hook = hooks.get(name)
            if hook is None:
                self.problems.append(
                    f"the analytics function uses the model hook {name}, which the descriptor lacks"
                )
                continue
            model: dict[str, Any] = {
                "hook": name,
                "model": hook["registry"],
                "version": hook["version"],
                "digest": hook["digest"],
                "serving": hook["serving"],
            }
            if "validity" in hook:
                model["validity"] = hook["validity"]
            models.append(model)
        served = [m for m in models if m["serving"] != "embedded"]
        registry = self.site.model_registry
        own = self.served(served)
        for model in served:
            if registry is None:
                self.problems.append(
                    f"the model {model['hook']} is served outside the logic ({model['serving']}), and the "
                    "site names no Model Registry"
                )
        failure = self.failure("ae")
        flow = self.flow_to("ae", "observation")
        policy: dict[str, Any] = {}
        for key in ("staleInput", "minInputCoverage"):
            if key in failure:
                policy[key] = failure[key]
        if flow is None or "freshness" not in flow:
            self.problems.append("the Analytics Engine's input flow declares no freshness")
        else:
            policy["maxInputStaleness"] = flow["freshness"]
        for key in ("outsideValidity", "modelUnavailable", "drift"):
            if key in failure:
                policy[key] = failure[key]
        found: dict[str, Any] = {"trigger": function.get("trigger"), "insightTypes": insight_types}
        if models:
            found["models"] = models
        if served and registry is not None and own:
            found["modelServing"] = {"registry": registry, "endpoints": own}
        if "featureSet" in function:
            found["featureSet"] = function["featureSet"]
            feature_set = function["featureSet"]
            if self.site.feature_store is None:
                self.problems.append(
                    f"the Analytics Engine pins the feature set {feature_set.get('service')} version "
                    f"{feature_set.get('version')}, and the site names no feature store"
                )
            else:
                found["featureStore"] = dict(self.site.feature_store)
        found["fallbackDeclared"] = bool((function.get("fallback") or {}).get("declared", False))
        found["policy"] = policy
        return found

    # Decision (Annex B.1)

    def gates(self) -> dict[str, Any]:
        function = self.function("de") or {}
        failure = self.failure("de")
        gates: dict[str, Any] = {}
        if "minInputCoverage" in function and "degradedEvidence" in failure:
            gates["degradedEvidence"] = {
                "minCoverage": function["minInputCoverage"],
                "behavior": failure["degradedEvidence"],
            }
        if "minConfidence" in function and "lowConfidence" in failure:
            gates["lowConfidence"] = {
                "threshold": function["minConfidence"],
                "behavior": failure["lowConfidence"],
            }
        actuation = failure.get("failedActuation") or {}
        if "maxRedecisions" in actuation and "window" in actuation:
            gates["redecisionBudget"] = {"max": actuation["maxRedecisions"], "window": actuation["window"]}
        return gates

    def safe_intent(self) -> dict[str, Any] | None:
        failure = self.failure("de")
        safe = failure.get("safeIntent")
        if not safe:
            return None
        entry = self.entry(safe["actionType"], "ActionType")
        names = list(((entry.get("parameters") or {}).get("properties") or {}).keys())
        codes = [c for c in (self.function("de") or {}).get("reasonCodes") or [] if c.startswith("DEC-SAFE-")]
        if len(names) != 1:
            self.problems.append(
                f"the safe intent's action {bare_ref(safe['actionType'])} has {len(names)} parameters"
            )
        if len(codes) != 1:
            self.problems.append(
                f"the decision function declares {len(codes)} reason codes of a safe intent (DEC-SAFE-)"
            )
        return {
            "action": bare_ref(safe["actionType"]),
            "parameter": names[0] if len(names) == 1 else "",
            "step": safe.get("step"),
            "reasonCode": codes[0] if len(codes) == 1 else "",
        }

    def decision(self) -> dict[str, Any]:
        function = self.function("de") or {}
        failure = self.failure("de")
        flow = self.flow_to("de", "insight")
        if flow is None or "freshness" not in flow:
            self.problems.append("the Decision Engine's insight flow declares no freshness")
        action_space = [
            {
                "action": bare_ref(action["actionType"]),
                "objectClass": action["targets"]["objectClass"],
                "parameters": self.parameters(action, entry),
            }
            for action, entry in self.actions()
        ]
        constraints = [
            {"id": c["id"], "condition": {k: v for k, v in c.items() if k != "id"}}
            for c in function.get("constraints") or []
        ]
        policy: dict[str, Any] = {
            "unavailableInsight": failure.get("unavailableInsight"),
            "unresolvedConflict": failure.get("unresolvedConflict"),
        }
        safe = self.safe_intent()
        if safe is not None:
            policy["safeIntent"] = safe
        found: dict[str, Any] = {
            "contract": self.intent_contract() or "",
            "consumes": list(function.get("consumes") or []),
            "maxInputStaleness": (flow or {}).get("freshness", ""),
            "objectives": [
                catalog_identity(o["kpi"]).rsplit("/", 1)[-1] for o in self.descriptor.get("objectives") or []
            ],
            "actionSpace": action_space,
            "constraints": constraints,
            "maxIntentValidity": function.get("maxIntentValidity"),
            "urgencyLevels": self.descriptor["policies"]["priorityBand"].get("urgencyLevels"),
            "policy": policy,
        }
        read = self.state_read()
        if read is not None:
            found["stateRead"] = read
        return found

    def state_read(self) -> dict[str, Any] | None:
        """Where the Decision Engine reads its targets' state: the agent's own Monitoring System, with the
        metric whose latest reading is the current value of each control parameter of the action space that
        its catalog entry reads back by the Monitoring System's observation (decision of 2026-12-13). None
        where the agent realizes no Monitoring System: the site then gives the state."""
        if "ms" not in realized(self.descriptor):
            return None
        metrics: dict[str, str] = {}
        for _, entry in self.actions():
            for ref in (entry.get("targets") or {}).get("parameters") or []:
                back = self.entry(ref, "ControlParameter").get("readBack") or {}
                if back.get("method") == "msObservation" and back.get("metric"):
                    metrics.setdefault(bare_ref(ref), catalog_identity(back["metric"]).rsplit("/", 1)[-1])
        return {
            "address": service_address(self.instance.name, self.instance.generation, "ms", self.site),
            "parameters": [{"parameter": ref, "metric": name} for ref, name in metrics.items()],
        }

    # Actuation

    def predicate(self, node: Any) -> Any:
        """A catalog predicate as the runtime evaluates it: each metric by its name."""
        if isinstance(node, dict):
            return {
                k: (catalog_identity(v).rsplit("/", 1)[-1] if k == "metric" else self.predicate(v))
                for k, v in node.items()
            }
        if isinstance(node, list):
            return [self.predicate(v) for v in node]
        return node

    def actuation(self) -> dict[str, Any]:
        function = self.function("act") or {}
        binding = function.get("controllerBinding") or {}
        binding_ref = bare_ref(str(binding.get("ref", "")))
        binding_entry = self.entry(binding_ref, "ControllerBinding")
        actions = []
        for action, entry in self.actions():
            declared = action.get("verification") or {}
            method = declared.get("method", "none")
            verification: dict[str, Any] = {"method": method}
            if method != "none":
                verification["window"] = declared.get("timeout")
                route = next((v for v in entry.get("verification") or [] if v.get("method") == method), None)
                if route is None or "predicate" not in route:
                    self.problems.append(
                        f"{bare_ref(action['actionType'])} has no {method} predicate in the catalog"
                    )
                else:
                    verification["predicate"] = {"all": [self.predicate(route["predicate"])]}
            operations = next(
                (
                    b.get("operations")
                    for b in entry.get("controllerBindings") or []
                    if b.get("binding") == binding_ref
                ),
                None,
            )
            if operations is None:
                self.problems.append(
                    f"{bare_ref(action['actionType'])} is not acted on through {binding_ref}"
                )
            actions.append(
                {
                    "action": bare_ref(action["actionType"]),
                    "objectClass": action["targets"]["objectClass"],
                    "parameters": self.parameters(action, entry),
                    "operations": list(operations or []),
                    "preconditions": list(action.get("preconditions") or []),
                    "verification": verification,
                    "idempotent": bool(action.get("idempotent")),
                    "rollback": action.get("rollback") == "catalog" and bool(entry.get("rollback")),
                }
            )
        failure = self.failure("act")
        domain = self.instance.name.domain
        found: dict[str, Any] = {
            "binding": binding_ref,
            "adapter": binding_entry.get("adapter", ""),
            "settings": self.settings(binding_ref, "controller binding"),
            "versions": binding.get("accepted", binding_entry.get("versions", "")),
            "audience": self.instance.name.workload_identity(self.site.trust_domain, "act"),
            "issuers": [
                {"issuer": fabric_issuer(domain), "keySet": f"{self.site.key_sets}/{domain}.jwks.json"}
            ],
            "readBack": {
                "address": service_address(self.instance.name, self.instance.generation, "ms", self.site)
            },
            "unresolvedAfter": function.get("unresolvedAfter"),
            "maxConcurrentTargets": function.get("maxConcurrentTargets"),
            "actions": actions,
        }
        for key in ("retry", "unresolved", "unverified", "terminal", "escalation"):
            if key in failure:
                found[key] = failure[key]
        return found

    def resolve(self, capability: str) -> dict[str, Any]:
        found = self.common(capability)
        if capability == "ms":
            found["monitoring"] = self.monitoring()
        elif capability == "ae":
            found["analytics"] = self.analytics()
        elif capability == "de":
            found["fabric"] = {
                "address": self.site.fabric,
                "mediationDeadline": self.placement.mediation_deadline,
            }
            gates = self.gates()
            if gates:
                found["gates"] = gates
            found["stability"] = self.stability("de")
            found["reasonCodes"] = list((self.function("de") or {}).get("reasonCodes") or [])
            found["decision"] = self.decision()
        else:
            found["stability"] = self.stability("act")
            found["actuation"] = self.actuation()
        return {key: found[key] for key in RESOLVED if key in found}


def resolve(
    descriptor: Mapping[str, Any],
    catalog: Catalog,
    instance: Instance,
    placement: Placement,
    site: Site,
    *,
    endpoints: Sequence[Mapping[str, Any]] | None,
) -> dict[str, dict[str, Any]]:
    """The runtime configuration of each capability the agent realizes, by capability, with the model
    endpoints the AI/ML domain raised for the instance, which its instantiation request names; None at the
    feasibility answer, before they are raised, where the Analytics Engine's model serving is left for the
    instantiation to give. ResolutionError with every problem otherwise."""
    capabilities = realized(descriptor)
    resolver = _Resolver(descriptor, catalog, instance, placement, site, endpoints)
    resolver.problems.extend(check_deadlines(descriptor, placement.deadlines, capabilities, placement.budget))
    found = {capability: resolver.resolve(capability) for capability in capabilities}
    if not resolver.problems:
        for capability, config in found.items():
            try:
                RuntimeConfig.model_validate(config)
            except ValueError as err:
                resolver.problems.append(f"the configuration of {capability} breaks its schema: {err}")
    if resolver.problems:
        raise ResolutionError(list(dict.fromkeys(resolver.problems)))
    return found


__all__ = [
    "CAPABILITIES",
    "Catalog",
    "IndexCatalog",
    "Instance",
    "Placement",
    "ResolutionError",
    "Site",
    "binding_name",
    "check_deadlines",
    "realized",
    "resolve",
    "service_address",
    "state_prefix",
]
