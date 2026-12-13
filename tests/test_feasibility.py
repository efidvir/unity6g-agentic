"""Work item 1.9, the domain's answer to AgentFeasibilityRequest (u6g_agenthost.feasibility).

- The reference agent is feasible: its pods at the tiers the site offers, its flows on the kinds the site
  achieves, and its loop latency, which its in-transaction verification takes beyond its declared budget, at a
  lowered budget of its class, its policy accepting a lower class; the answer holds its schema.
- A loop within its budget keeps the declared class and budget, and the deadlines fill it.
- test_fw_3_8_the_class_assignment_holds_the_loop_latency, over generated declarations and site figures: the
  loop's latency is the largest over the action types; the declared class and budget where it lies within the
  budget, else the class whose range holds it with it as the budget where the policy accepts a lower class,
  else a refusal; each deadline at least the declared latency, the loop's terms filling the budget.
- Refusals with every problem, each ADM-FEASIBILITY's: no tier the site offers, an affinity the domain
  lacks, a flow no kind meets, a policy that keeps the declared class, a real-time agent whose actions are
  mediated, a scope missing, a descriptor that does not hold its schema or its content hash, and a source the
  resolution needs."""

import copy
import math
from dataclasses import replace
from typing import Any

from hypothesis import given, settings
from hypothesis import strategies as st
from test_agenthost import CATALOG, DESCRIPTOR, NAME, SITE
from test_contracts import validator
from test_realization import ACHIEVABLE, MEASURED, SCOPE
from u6g.generated.agenthost.placement_schema import AgentHostPlacement
from u6g.integrity import content_hash
from u6g.runtime.config import duration_seconds
from u6g_agenthost.configuration import Site
from u6g_agenthost.feasibility import CLASSES, Facts, answer, placement_of, seconds
from u6g_agenthost.memory import Faults, MemoryLinks
from u6g_agenthost.ports import Achievable

FACTS = Facts(
    tiers=["edge", "regional", "central"],
    controllers=["tfs"],
    links=MemoryLinks(Faults(), ACHIEVABLE, MEASURED),
    overhead=0.005,
    mediation=0.05,
    runtimes=frozenset({"python", "rt"}),
)
VALUES = {"scope": SCOPE}


def sealed(descriptor: dict[str, Any]) -> dict[str, Any]:
    """The descriptor with the content hash of what it now holds."""
    descriptor["integrity"]["contentHash"] = content_hash(descriptor)
    return descriptor


def changed(change: Any) -> dict[str, Any]:
    descriptor = copy.deepcopy(DESCRIPTOR)
    change(descriptor)
    return sealed(descriptor)


def test_the_reference_agent_is_feasible_at_a_lowered_budget_of_its_class() -> None:
    response, fixed = answer(DESCRIPTOR, VALUES, NAME, 4, CATALOG, SITE, FACTS)
    found = response.model_dump(by_alias=True, exclude_none=True)
    assert [
        e.message for e in validator("bus/agent-feasibility-response.schema.json").iter_errors(found)
    ] == []
    assert response.feasible and response.diagnosis == []
    assert found["pods"] == [
        {"capabilities": ["ms", "ae"], "tier": "edge"},
        {"capabilities": ["de"], "tier": "regional"},
        {"capabilities": ["act"], "tier": "regional"},
    ]
    assert {flow: b["kind"] for flow, b in found["bindings"].items()} == {
        "obs-links": "local",
        "ins-forecast": "direct",
        "int-actions": "direct",
        "out-feedback": "direct",
    }
    latency = found["latency"]
    assert sorted(latency["transport"]) == ["ins-forecast", "int-actions", "obs-links"]
    loop = 0.2 + 0.4 + 0.2 + 2.0 + 0.0001 + 0.005 + 0.005 + 0.005 + 0.05 + 10.0
    assert math.isclose(duration_seconds(latency["loop"]), loop, rel_tol=1e-6)
    for terms in latency["actions"].values():
        assert terms["mediation"] == "PT0.05S" and terms["verification"] == "PT10S"
    assert found["assignment"] == {"latencyClass": "nonRealTime", "budget": seconds(loop), "lowered": True}
    assert found["fixed"]["deadlines"] == {"ms": "PT0.2S", "ae": "PT0.4S", "de": "PT0.2S", "act": "PT2S"}
    assert found["fixed"]["tiers"] == {"ms": "edge", "ae": "edge", "de": "regional", "act": "regional"}
    AgentHostPlacement.model_validate(found["fixed"])
    assert fixed == placement_of(response) and fixed is not None and fixed.latency_class == "nonRealTime"


def test_a_loop_within_its_budget_keeps_the_declared_class_and_its_deadlines_fill_the_budget() -> None:
    def deferred(descriptor: dict[str, Any]) -> None:
        for action in descriptor["actionSpace"]:
            action["verification"]["timing"] = "deferred"

    response, fixed = answer(changed(deferred), VALUES, NAME, 4, CATALOG, SITE, FACTS)
    assert response.feasible and fixed is not None
    assert response.assignment is not None and not response.assignment.lowered
    assert (response.assignment.latency_class, response.assignment.budget) == ("nonRealTime", "PT5S")
    declared = DESCRIPTOR["operations"]["capabilityLatencyP99"]
    for capability, deadline in fixed.deadlines.items():
        assert duration_seconds(deadline) >= duration_seconds(declared[capability])
    loop_flows = ("obs-links", "ins-forecast", "int-actions")
    assert response.latency is not None
    scale = 5.0 / duration_seconds(response.latency.loop)
    filled = sum(duration_seconds(d) for d in fixed.deadlines.values())
    filled += sum(duration_seconds(fixed.transport[f]) for f in loop_flows)
    filled += duration_seconds(fixed.mediation_deadline) + 0.005 * scale
    assert math.isclose(filled, 5.0, abs_tol=1e-4)


durations = st.floats(min_value=0.0001, max_value=3.0, allow_nan=False, allow_infinity=False)


@settings(max_examples=60, deadline=None)
@given(
    capabilities=st.fixed_dictionaries({c: durations for c in ("ms", "ae", "de", "act")}),
    budget=st.floats(min_value=0.02, max_value=20.0),
    declared=st.sampled_from(["nearRealTime", "nonRealTime"]),
    policy=st.sampled_from(["acceptLower", "requireDeclared"]),
    timings=st.lists(st.sampled_from(["inTransaction", "deferred"]), min_size=2, max_size=2),
    authorizations=st.lists(st.sampled_from(["mediation", "envelope"]), min_size=2, max_size=2),
    overhead=st.floats(min_value=0.0, max_value=0.05),
    mediation=st.floats(min_value=0.0, max_value=0.5),
    direct=st.floats(min_value=0.0001, max_value=0.05),
)
def test_fw_3_8_the_class_assignment_holds_the_loop_latency(
    capabilities: dict[str, float],
    budget: float,
    declared: str,
    policy: str,
    timings: list[str],
    authorizations: list[str],
    overhead: float,
    mediation: float,
    direct: float,
) -> None:
    """[FW] 3.8, effective latency and class assignment."""
    low, high = CLASSES[declared]
    budget = min(max(budget, low), high - 0.001) if math.isfinite(high) else max(budget, low)

    def declare(descriptor: dict[str, Any]) -> None:
        operations = descriptor["operations"]
        operations.update(
            latencyClass=declared,
            loopBudget=seconds(budget),
            classPolicy=policy,
            capabilityLatencyP99={c: seconds(v) for c, v in capabilities.items()},
        )
        for action, timing, authorization in zip(
            descriptor["actionSpace"], timings, authorizations, strict=True
        ):
            action["verification"]["timing"] = timing
            action["authorization"] = authorization

    descriptor = changed(declare)
    achievable = {**ACHIEVABLE, "direct": Achievable(1000.0, direct, ACHIEVABLE["direct"].deliveries)}
    facts = replace(
        FACTS, links=MemoryLinks(Faults(), achievable, MEASURED), overhead=overhead, mediation=mediation
    )
    response, fixed = answer(descriptor, VALUES, NAME, 4, CATALOG, SITE, facts)
    assert response.latency is not None
    loops = [duration_seconds(a.loop) for a in response.latency.actions.values()]
    loop = duration_seconds(response.latency.loop)
    assert math.isclose(loop, max(loops), rel_tol=1e-6, abs_tol=2e-6)
    stated = duration_seconds(seconds(budget))
    if loop <= stated + 1e-9:
        assert response.feasible and response.assignment is not None and fixed is not None
        assert (response.assignment.latency_class, response.assignment.lowered) == (declared, False)
        assert response.assignment.budget == seconds(stated)
    elif policy == "acceptLower":
        assert response.feasible and response.assignment is not None and fixed is not None
        class_low, class_high = CLASSES[response.assignment.latency_class]
        assert class_low <= loop < class_high and response.assignment.lowered
        assert response.assignment.budget == seconds(loop)
    else:
        assert not response.feasible and fixed is None
        assert any("keeps the declared class" in p for p in response.diagnosis)
        return
    for capability, deadline in fixed.deadlines.items():
        assert duration_seconds(deadline) >= duration_seconds(seconds(capabilities[capability])) - 2e-6
    effective = duration_seconds(response.assignment.budget)
    assert sum(duration_seconds(d) for d in fixed.deadlines.values()) <= effective + 1e-5


def test_what_the_domain_cannot_realize_is_refused_with_every_problem() -> None:
    def everything(descriptor: dict[str, Any]) -> None:
        descriptor["deployment"]["ms"]["tiers"] = ["device"]
        descriptor["deployment"]["act"]["affinity"] = {"controller": "onos", "anchor": "x"}
        descriptor["operations"]["classPolicy"] = "requireDeclared"

    links = MemoryLinks(Faults(), {"local": ACHIEVABLE["local"]}, MEASURED)
    facts = replace(FACTS, links=links)
    response, fixed = answer(changed(everything), VALUES, NAME, 4, CATALOG, SITE, facts)
    assert not response.feasible and fixed is None and response.fixed is None
    problems = response.diagnosis
    assert all(p.startswith("ADM-FEASIBILITY: ") for p in problems)
    expected = [
        "no tier the pod ['ms', 'ae'] allows (none) is one the site offers (edge, regional, central)",
        "act has affinity to the controller onos, which the domain lacks",
        "act has affinity to a anchor, which the agent host does not place by",
        "no kind the descriptor permits meets flow int-actions",
        "no kind the descriptor permits meets flow out-feedback",
        "keeps the declared class",
    ]
    for text in expected:
        assert any(text in p for p in problems), (text, problems)

    def real_time(descriptor: dict[str, Any]) -> None:
        descriptor["operations"].update(
            latencyClass="realTime", loopBudget="PT0.009S", classPolicy="acceptLower"
        )

    response, _ = answer(changed(real_time), VALUES, NAME, 4, CATALOG, SITE, FACTS)
    assert response.feasible  # lowered to the class its loop latency holds, beyond the real-time range
    assert response.assignment is not None and response.assignment.latency_class == "nonRealTime"

    def mediated_real_time(descriptor: dict[str, Any]) -> None:
        descriptor["operations"].update(
            latencyClass="realTime",
            loopBudget="PT0.009S",
            capabilityLatencyP99={c: "PT0.0001S" for c in ("ms", "ae", "de", "act")},
        )
        for action in descriptor["actionSpace"]:
            action["verification"]["timing"] = "deferred"

    links = MemoryLinks(
        Faults(),
        {kind: Achievable(1e4, 0.0001, found.deliveries) for kind, found in ACHIEVABLE.items()},
        MEASURED,
    )
    quick = replace(FACTS, links=links, overhead=0.0001, mediation=0.0001)
    response, _ = answer(changed(mediated_real_time), VALUES, NAME, 4, CATALOG, SITE, quick)
    assert not response.feasible
    assert any("authorized by mediation" in p for p in response.diagnosis), response.diagnosis

    def real_time_kept(descriptor: dict[str, Any]) -> None:
        mediated_real_time(descriptor)
        for action in descriptor["actionSpace"]:
            action["authorization"] = "envelope"

    response, fixed = answer(changed(real_time_kept), VALUES, NAME, 4, CATALOG, SITE, quick)
    assert response.feasible and fixed is not None and fixed.latency_class == "realTime", response.diagnosis
    no_rt = replace(quick, runtimes=frozenset({"python"}))
    response, fixed = answer(changed(real_time_kept), VALUES, NAME, 4, CATALOG, SITE, no_rt)
    assert not response.feasible and fixed is None
    assert response.diagnosis == [
        "ADM-FEASIBILITY: an agent of the latency class realTime runs on the Rust runtime, and the site "
        "names no image of it (platform.runtimeImages.rt)"
    ]

    response, _ = answer(DESCRIPTOR, {}, NAME, 4, CATALOG, SITE, FACTS)
    assert response.diagnosis == ["ADM-FEASIBILITY: the values bound at instantiation hold no scope"]
    tampered = copy.deepcopy(DESCRIPTOR)
    tampered["operations"]["loopBudget"] = "PT6S"
    response, _ = answer(tampered, VALUES, NAME, 4, CATALOG, SITE, FACTS)
    assert response.diagnosis == ["ADM-FEASIBILITY: the descriptor's content hash is not the one it carries"]
    broken = copy.deepcopy(DESCRIPTOR)
    del broken["operations"]
    response, _ = answer(broken, VALUES, NAME, 4, CATALOG, SITE, FACTS)
    assert response.diagnosis and response.diagnosis[0].startswith(
        "ADM-FEASIBILITY: the descriptor at operations"
    )
    site = Site(**{**SITE.__dict__, "sources": {}})
    response, _ = answer(DESCRIPTOR, VALUES, NAME, 4, CATALOG, site, FACTS)
    assert not response.feasible and all(p.startswith("ADM-FEASIBILITY: ") for p in response.diagnosis)
    assert any("affinity to the source sdn-telemetry" in p for p in response.diagnosis)
