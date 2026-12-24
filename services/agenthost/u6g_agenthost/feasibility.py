"""The domain's answer to AgentFeasibilityRequest (specification Sections 16.1 and 19.2, step 3): the
placement the agent host proposes for a local agent, the latencies it implies, the checks that need the
domain's facts, and the placement it fixes for the instantiation of the generation.

- The pods: each group the descriptor declares, then each capability alone (u6g_agenthost.realization), each
  at the first tier the site offers among those every capability of the pod allows, in its first capability's
  order of preference.
- The affinities: to a source, one of the domain's sources; to a controller, one the domain reaches; to
  another capability, the same tier.
- The bindings: each declared flow on the first kind the descriptor permits that the site achieves at the
  flow's rate, freshness and delivery (u6g_agenthost.bindings.select), with the latency the site gives for
  that kind.
- The effective loop latency ([FW] 3.8, effective latency and class assignment): the capabilities' declared
  latencies, the transport of the bindings on the loop's path (its observation, insight and intent flows), the
  runtimes' overhead per cycle, and for each action type its mediation (none where an envelope or a policy
  authorizes it, else the fabric's verdict latency) and its verification (the catalog's typical latency of the
  declared method where it is verified within the transaction, its declared timeout where the catalog gives
  none, and none where it is deferred). The loop's latency is the largest over the action types.
- The class: the declared class and budget where the loop's latency lies within the declared budget; else,
  where the class policy accepts a lower class, the class whose range holds the latency, with the latency as
  the budget; else the agent is refused. A real-time agent's every action type is authorized by an envelope or
  a policy and verified later, and it runs on the Rust runtime, which the site offers where its configuration
  names that runtime's image.
- The fixed placement: each pod's tier, and each term scaled by the effective budget over the loop's latency,
  so that each capability's deadline is at least its declared latency and the loop's terms fill the budget.
  The runtime configuration of each capability is resolved with it, so that a domain fact the realization
  needs (a source, a catalog entry) refuses the agent here, at feasibility.

Every problem found is in the diagnosis, each with the reason code ADM-FEASIBILITY."""

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from pydantic import ValidationError
from u6g.generated.bus.agent_feasibility_response_schema import AgentFeasibilityResponse
from u6g.generated.descriptor.descriptor_schema import AgentDescriptor
from u6g.integrity import content_hash
from u6g.names import InstanceName
from u6g.runtime.config import duration_seconds

from u6g_agenthost.bindings import Flow, Layout, flows_of, select
from u6g_agenthost.configuration import (
    Catalog,
    Instance,
    Placement,
    ResolutionError,
    Site,
    realized,
    resolve,
)
from u6g_agenthost.objects import runtime_problem
from u6g_agenthost.ports import Links
from u6g_agenthost.realization import pods_of

CODE = "ADM-FEASIBILITY"
CLASSES = {"realTime": (0.0, 0.010), "nearRealTime": (0.010, 1.0), "nonRealTime": (1.0, math.inf)}
"""The loop budget of each latency class, from its lower bound to below its upper ([FW] 3.8)."""
LOOP = ("observation", "insight", "intent")
"""The kinds of flow on a loop's path, from the observation to the action."""
ACCEPT_LOWER = "acceptLower"


@dataclass(frozen=True)
class Facts:
    """The domain's facts the answer needs beside its site's: the tiers the site offers, the controllers the
    domain reaches, what each kind of binding achieves at the site, the runtimes' overhead per cycle and the
    fabric's verdict latency, both at the 99th percentile, in seconds, and the kinds of runtime whose image
    the site names (python, and rt where it has the Rust runtime)."""

    tiers: Sequence[str]
    controllers: Sequence[str]
    links: Links
    overhead: float
    mediation: float
    runtimes: frozenset[str]


def seconds(value: float) -> str:
    """A duration in seconds as ISO 8601, to the microsecond."""
    return f"PT{value:.6f}".rstrip("0").rstrip(".") + "S"


@dataclass
class _Answer:
    descriptor: Mapping[str, Any]
    catalog: Catalog
    site: Site
    facts: Facts
    problems: list[str]

    def problem(self, text: str) -> None:
        self.problems.append(f"{CODE}: {text}")

    def pods(self, capabilities: list[str]) -> tuple[list[dict[str, Any]], dict[str, str]]:
        """The pods with their tiers, and each capability's pod by name."""
        groups, problems = pods_of(self.descriptor, capabilities)
        for text in problems:
            self.problem(text)
        deployment = self.descriptor.get("deployment") or {}
        pods, names = [], {}
        for number, group in enumerate(groups):
            allowed = [
                tier
                for tier in (deployment.get(group[0]) or {}).get("tiers") or []
                if all(tier in ((deployment.get(c) or {}).get("tiers") or []) for c in group)
            ]
            tier = next((t for t in allowed if t in self.facts.tiers), None)
            if tier is None:
                self.problem(
                    f"no tier the pod {group} allows ({', '.join(allowed) or 'none'}) is one the site offers "
                    f"({', '.join(self.facts.tiers)})"
                )
                continue
            pods.append({"capabilities": list(group), "tier": tier})
            names.update({c: f"pod-{number}" for c in group})
        return pods, names

    def affinities(self, capabilities: list[str], pods: list[dict[str, Any]]) -> None:
        tier_of = {c: pod["tier"] for pod in pods for c in pod["capabilities"]}
        deployment = self.descriptor.get("deployment") or {}
        for capability in capabilities:
            for key, value in ((deployment.get(capability) or {}).get("affinity") or {}).items():
                if key == "source" and value not in self.site.sources.values():
                    self.problem(f"{capability} has affinity to the source {value}, which the domain lacks")
                elif key == "controller" and value not in self.facts.controllers:
                    self.problem(
                        f"{capability} has affinity to the controller {value}, which the domain lacks"
                    )
                elif key == "capability":
                    if value not in tier_of:
                        self.problem(
                            f"{capability} has affinity to {value}, which the agent does not realize"
                        )
                    elif capability in tier_of and tier_of[capability] != tier_of[value]:
                        self.problem(f"{capability} has affinity to {value}, placed at another tier")
                elif key not in ("source", "controller", "capability"):
                    self.problem(
                        f"{capability} has affinity to a {key}, which the agent host does not place by"
                    )

    def bindings(
        self, flows: list[Flow], capabilities: list[str], pods: Mapping[str, str]
    ) -> dict[str, dict[str, Any]]:
        """Each flow's binding: its kind and the latency the site gives for it. The flow's freshness bounds
        the binding's latency; the loop's budget bounds their sum, in the class assignment."""
        found = {}
        for flow in flows:
            ends = [end for end in (flow.producer, flow.consumer) if end not in capabilities]
            if ends:
                self.problem(f"flow {flow.id} joins {ends[0]}, which the agent does not realize")
                continue
            if flow.producer not in pods or flow.consumer not in pods:
                continue  # a pod without a tier is a problem already
            kind, reasons = select(flow, Layout(pods, {}), self.facts.links, math.inf)
            achievable = None if kind is None else self.facts.links.achievable(kind)
            if kind is None or achievable is None:
                self.problem(f"no kind the descriptor permits meets flow {flow.id}: " + "; ".join(reasons))
                continue
            found[flow.id] = {"kind": kind, "latencyP99": achievable.latency_p99}
        return found

    def verification(self, action: Mapping[str, Any]) -> float:
        """The verification term of an action type: none where it is deferred."""
        declared = action.get("verification") or {}
        if declared.get("timing") != "inTransaction":
            return 0.0
        entry = self.catalog.entry(str(action.get("actionType", "")).removeprefix("catalog://"))
        if entry is None:
            self.problem(f"the catalog has no action type {action.get('actionType')}")
            return 0.0
        for method in entry.get("verification") or []:
            if method.get("method") == declared.get("method") and "typicalLatency" in method:
                return duration_seconds(method["typicalLatency"])
        return duration_seconds(declared["timeout"])


def _response(**fields: Any) -> AgentFeasibilityResponse:
    return AgentFeasibilityResponse.model_validate(fields)


def answer(
    descriptor: Mapping[str, Any],
    values: Mapping[str, Any],
    instance: InstanceName,
    generation: int,
    catalog: Catalog,
    site: Site,
    facts: Facts,
) -> tuple[AgentFeasibilityResponse, Placement | None]:
    """The domain's answer, and the placement it fixes where the agent is feasible."""
    try:
        AgentDescriptor.model_validate(descriptor)
    except ValidationError as err:
        problems = [
            f"{CODE}: the descriptor at {'.'.join(str(p) for p in e['loc']) or 'its root'}: {e['msg']}"
            for e in err.errors()
        ]
        return _response(feasible=False, diagnosis=problems), None
    found = _Answer(descriptor, catalog, site, facts, [])
    if content_hash(descriptor) != (descriptor.get("integrity") or {}).get("contentHash"):
        found.problem("the descriptor's content hash is not the one it carries")
    operations = descriptor["operations"]
    declared_class, budget = operations["latencyClass"], duration_seconds(operations["loopBudget"])
    capabilities = realized(descriptor)
    pods, pod_names = found.pods(capabilities)
    found.affinities(capabilities, pods)
    flows = flows_of(descriptor)
    bindings = found.bindings(flows, capabilities, pod_names)

    declared = operations.get("capabilityLatencyP99") or {}
    latencies = {}
    for capability in capabilities:
        if capability in declared:
            latencies[capability] = duration_seconds(declared[capability])
        else:
            found.problem(f"{capability} declares no latency at the 99th percentile")
    loop_flows = [f.id for f in flows if f.kind in LOOP and f.id in bindings]
    transport = {flow: bindings[flow]["latencyP99"] for flow in loop_flows}
    base = sum(latencies.values()) + sum(transport.values()) + facts.overhead
    actions = {}
    for action in descriptor.get("actionSpace") or []:
        mediation = facts.mediation if action.get("authorization") == "mediation" else 0.0
        verification = found.verification(action)
        actions[str(action["actionType"])] = {
            "mediation": mediation,
            "verification": verification,
            "loop": base + mediation + verification,
        }
    loop = max([base, *(a["loop"] for a in actions.values())])

    lowered = False
    effective_class, effective_budget = declared_class, budget
    if declared_class == "offline":
        effective_budget = loop
    elif loop > budget + 1e-9:
        if operations.get("classPolicy") == ACCEPT_LOWER:
            effective_class = next(name for name, (low, high) in CLASSES.items() if low <= loop < high)
            effective_budget, lowered = loop, True
        else:
            policy = operations.get("classPolicy")
            held = f"the class policy {policy}" if policy else "a descriptor without a class policy"
            found.problem(
                f"the loop latency {loop:g} s exceeds the loop budget {operations['loopBudget']}, and {held} "
                "keeps the declared class"
            )
    unrun = runtime_problem(effective_class, facts.runtimes)
    if unrun is not None:
        found.problem(unrun)
    if effective_class == "realTime":
        for action in descriptor.get("actionSpace") or []:
            reference = action["actionType"]
            if action.get("authorization") == "mediation":
                found.problem(f"a real-time agent's action type {reference} is authorized by mediation")
            if (action.get("verification") or {}).get("timing") == "inTransaction":
                found.problem(
                    f"a real-time agent's action type {reference} is verified within the transaction"
                )

    scale = effective_budget / loop if loop > 0 else 1.0
    fixed = Placement(
        latency_class=effective_class,
        deadlines={c: seconds(latency * scale) for c, latency in latencies.items()},
        mediation_deadline=seconds(facts.mediation * scale),
        transport={flow: seconds(binding["latencyP99"] * scale) for flow, binding in bindings.items()},
        budget=seconds(effective_budget),
        tiers={capability: pod["tier"] for pod in pods for capability in pod["capabilities"]},
    )
    if "scope" not in values:
        found.problem("the values bound at instantiation hold no scope")
    elif not found.problems:
        try:
            resolve(
                descriptor,
                catalog,
                Instance(instance, generation, values["scope"]),
                fixed,
                site,
                endpoints=None,  # the AI/ML domain raises them once the agent is admitted
            )
        except ResolutionError as err:
            for text in err.problems:
                found.problem(text)

    proposal: dict[str, Any] = {
        "pods": pods,
        "bindings": {
            flow: {"kind": b["kind"], "latencyP99": seconds(b["latencyP99"])} for flow, b in bindings.items()
        },
        "latency": {
            "capabilities": {c: seconds(v) for c, v in latencies.items()},
            "transport": {flow: seconds(v) for flow, v in transport.items()},
            "overhead": seconds(facts.overhead),
            "actions": {
                reference: {term: seconds(v) for term, v in terms.items()}
                for reference, terms in actions.items()
            },
            "loop": seconds(loop),
        },
    }
    if found.problems:
        return _response(feasible=False, diagnosis=found.problems, **proposal), None
    return (
        _response(
            feasible=True,
            diagnosis=[],
            assignment={
                "latencyClass": effective_class,
                "budget": seconds(effective_budget),
                "lowered": lowered,
            },
            fixed={
                "latencyClass": fixed.latency_class,
                "budget": fixed.budget,
                "tiers": dict(fixed.tiers),
                "deadlines": dict(fixed.deadlines),
                "mediationDeadline": fixed.mediation_deadline,
                "transport": dict(fixed.transport),
            },
            **proposal,
        ),
        fixed,
    )


def placement_of(response: AgentFeasibilityResponse) -> Placement | None:
    """The placement a feasible answer fixed."""
    if not response.feasible or response.fixed is None:
        return None
    fixed = response.fixed
    return Placement(
        latency_class=str(fixed.latency_class),
        deadlines={str(c): str(d) for c, d in fixed.deadlines.items()},
        mediation_deadline=str(fixed.mediation_deadline),
        transport={str(f): str(d) for f, d in fixed.transport.items()},
        budget=str(fixed.budget),
        tiers={str(c): str(t) for c, t in fixed.tiers.items()},
    )
