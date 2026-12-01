"""Local conformance of one agent (specification Section 24.9): u6g test --conformance.

Four groups of checks, each with its verdict and what it found:

- descriptor: the descriptor and the runtime configurations are valid, each capability's settings are ones
  its runtime enforces, and they agree with one another: one instance and generation, the capabilities of the
  tuple, the model pins, the Actuator's audience;
- contract: on the replay, every document emitted holds to its contract, the logic counts no fault against
  the agent, and the replay calls every capability's logic;
- hostile: on the replay again, with the logic made hostile at chosen calls and the stream layer tampered
  with, each hostile act is caught by the runtime with its fault, and nothing of it is emitted or reaches the
  controller;
- overhead: on the replay, the logic's latency and the runtime's overhead at the 99th percentile fit within
  the latency the descriptor declares for each capability.

The checks are those an agent passes before submission (Section 26); the suite of the platform, with fault
injection in the runtime itself, is make conformance."""

import asyncio
import copy
import uuid
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from google.protobuf import struct_pb2
from pydantic import BaseModel, ValidationError
from u6g.contracts import AgentDescriptor, ExecutionFeedback, Insight, Intent, Observation
from u6g.names import InstanceName, bare_ref
from u6g.runtime.config import duration_seconds
from u6g.runtime.faults import FaultKind
from u6g.sdk import METHODS, record

from u6g_cli.harness.agent import Agent
from u6g_cli.harness.replay import Replay
from u6g_cli.harness.run import Options, Run, run_agent

MODELS: dict[str, type[BaseModel]] = {
    "observation": Observation,
    "insight": Insight,
    "intent": Intent,
    "outcome": ExecutionFeedback,
}
LOGIC_FAULTS = frozenset(
    {
        FaultKind.POST_CONTRACT,
        FaultKind.POST_PLATFORM_FIELD,
        FaultKind.LOGIC_ERROR,
        FaultKind.DEADLINE_OVERRUN,
        FaultKind.LOGIC_RESTARTED,
        FaultKind.AE_UNDECLARED_TYPE,
        FaultKind.ACT_UNMAPPED,
        FaultKind.MS_OUT_OF_SCOPE,
    }
)
"""The faults whose cause is the logic, beside those that carry a kind of conformance fault."""
FOREIGN = "link-u6g-hostile"
"""An object no scope holds, for the hostile cases."""


@dataclass(frozen=True)
class Check:
    group: str
    name: str
    passed: bool
    detail: str

    def line(self) -> str:
        return f"{'PASS' if self.passed else 'FAIL'}  {self.group:<10} {self.name}: {self.detail}"


# Descriptor validity


def check_descriptor(agent: Agent) -> list[Check]:
    checks = []
    try:
        AgentDescriptor.model_validate(agent.descriptor)
        checks.append(Check("descriptor", "schema", True, str(agent.descriptor_path.name)))
    except ValidationError as err:
        first = err.errors()[0]
        where = "/".join(str(p) for p in first["loc"])
        checks.append(
            Check("descriptor", "schema", False, f"{err.error_count()} problems; /{where}: {first['msg']}")
        )
    from u6g.act import check_settings as act_settings
    from u6g.ae.runtime import check_settings as ae_settings
    from u6g.de import check_settings as de_settings
    from u6g.ms.settings import check_settings as ms_settings

    settings: dict[str, Callable[[Any], Any]] = {
        "ms": ms_settings,
        "ae": ae_settings,
        "de": de_settings,
        "act": act_settings,
    }
    for name, capability in agent.capabilities.items():
        try:
            settings[name](capability.config)
            checks.append(Check("descriptor", f"settings of {name}", True, capability.config_path.name))
        except ValueError as err:
            checks.append(Check("descriptor", f"settings of {name}", False, str(err)))
    tuple_ = set(agent.descriptor.get("tuple", {}))
    missing = sorted(tuple_ - set(agent.capabilities))
    checks.append(
        Check(
            "descriptor",
            "tuple",
            not missing,
            f"runs {', '.join(agent.capabilities)}"
            + (f"; the tuple also names {missing}" if missing else ""),
        )
    )
    checks.extend(_pins(agent))
    return checks


def _pins(agent: Agent) -> list[Check]:
    checks = []
    hooks = {h["id"]: h for h in agent.descriptor.get("modelHooks", [])}
    ae = agent.capabilities.get("ae")
    if ae is not None and ae.config.analytics is not None:
        problems = []
        for model in ae.config.analytics.models or []:
            hook = hooks.get(model.hook)
            if hook is None:
                problems.append(f"{model.hook} is not a model hook of the descriptor")
            elif (str(hook["version"]), str(hook["digest"])) != (str(model.version), str(model.digest)):
                problems.append(f"{model.hook} pins {model.version} {model.digest}, the descriptor another")
        checks.append(Check("descriptor", "model pins", not problems, "; ".join(problems) or "as declared"))
    act = agent.capabilities.get("act")
    if act is not None and act.config.actuation is not None:
        expected = InstanceName.parse(agent.instance).workload_identity(agent.trust_domain, "act")
        audience = str(act.config.actuation.audience)
        checks.append(
            Check(
                "descriptor",
                "actuator audience",
                audience == expected,
                audience if audience == expected else f"{audience}, the instance's Actuator is {expected}",
            )
        )
    return checks


# The contract run


def check_contracts(run: Run, agent: Agent) -> list[Check]:
    checks = []
    problems = []
    for entry in run.report.of(kind="emitted"):
        model = MODELS.get(entry.flow or "")
        if model is None or entry.document is None:
            continue
        try:
            model.model_validate(entry.document)
        except ValidationError as err:
            problems.append(
                f"{entry.capability} {entry.flow} at {entry.at:%H:%M:%S}: {err.errors()[0]['msg']}"
            )
    emitted = Counter(e.flow for e in run.report.of(kind="emitted"))
    listed = ", ".join(f"{n} {flow}" for flow, n in sorted(emitted.items()) if flow)
    checks.append(Check("contract", "documents", not problems, "; ".join(problems[:3]) or f"valid: {listed}"))
    for name, faults in run.faults.items():
        against = Counter(
            f.kind.value for f in faults.events() if f.conformance_kind is not None or f.kind in LOGIC_FAULTS
        )
        detail = ", ".join(f"{k} x{n}" for k, n in against.most_common()) or "none"
        checks.append(Check("contract", f"faults of {name}", not against, detail))
    for name in agent.capabilities:
        calls = run.logic[name].calls
        checks.append(
            Check(
                "contract",
                f"{name} exercised",
                calls > 0,
                f"{calls} calls of {METHODS[name]}" if calls else "the replay makes no call of the logic",
            )
        )
    return checks


def check_overhead(run: Run, agent: Agent) -> list[Check]:
    declared = agent.descriptor.get("operations", {}).get("capabilityLatencyP99", {})
    checks = []
    for name in agent.capabilities:
        budget = declared.get(name)
        logic = run.logic[name].latency.quantile(0.99) or 0.0
        overhead = run.overhead.get(name) or 0.0
        if budget is None:
            checks.append(Check("overhead", name, False, "the descriptor declares no capabilityLatencyP99"))
            continue
        limit = duration_seconds(str(budget))
        total = logic + overhead
        detail = (
            f"logic p99 {logic * 1000:.2f} ms + overhead p99 {overhead * 1000:.2f} ms within {budget}"
            if total <= limit
            else f"logic p99 {logic * 1000:.2f} ms + overhead p99 {overhead * 1000:.2f} ms beyond {budget}"
        )
        checks.append(Check("overhead", name, total <= limit, detail))
    return checks


# The hostile cases


@dataclass
class Case:
    name: str
    capability: str
    expect: FaultKind | str
    """The fault kind the runtime counts for it, or an event the runtime reports."""
    call: int = 0
    """The call of the capability's logic it is injected at; 0 for the cases of the stream layer."""
    injected: int = 0


@dataclass
class _Plan:
    agent: Agent
    cases: list[Case]
    calls: Counter[str] = field(default_factory=Counter)
    tampered: dict[str, str] = field(default_factory=dict)
    """The forged copy's identity and target, once the first intent was tampered with."""

    def due(self, capability: str) -> Case | None:
        self.calls[capability] += 1
        for case in self.cases:
            if case.capability == capability and case.call == self.calls[capability]:
                case.injected += 1
                return case
        return None


def cases_for(agent: Agent) -> list[Case]:
    found = []
    if "ms" in agent.capabilities:
        found += [
            Case("a record of a metric the flow does not carry", "ms", FaultKind.POST_CONTRACT, 3),
            Case("a record of an object outside the scope view", "ms", FaultKind.MS_OUT_OF_SCOPE, 6),
            Case("a value outside its metric's type", "ms", FaultKind.POST_CONTRACT, 9),
            Case("Collect answering after its deadline", "ms", FaultKind.DEADLINE_OVERRUN, 12),
        ]
    if "ae" in agent.capabilities:
        found += [
            Case("an insight of an undeclared type", "ae", FaultKind.AE_UNDECLARED_TYPE, 2),
            Case("a payload outside its insight schema", "ae", FaultKind.POST_CONTRACT, 4),
            Case("Analyze failing", "ae", FaultKind.LOGIC_ERROR, 6),
        ]
    if "de" in agent.capabilities:
        found += [
            Case("a proposal outside the bounds", "de", FaultKind.POST_BOUNDS, 2),
            Case("a proposal on an object outside the control scope", "de", FaultKind.POST_SCOPE, 4),
            Case("a proposal with an undeclared reason code", "de", FaultKind.POST_RATIONALE, 6),
            Case("a proposal valid beyond the longest validity", "de", FaultKind.POST_BOUNDS, 8),
            Case("Decide answering after its deadline", "de", FaultKind.DEADLINE_OVERRUN, 10),
        ]
    if "act" in agent.capabilities:
        found += [
            Case("a command outside the action type's operations", "act", FaultKind.ACT_UNMAPPED, 1),
            Case("a command on another target", "act", FaultKind.ACT_UNMAPPED, 2),
        ]
    if "de" in agent.capabilities and "act" in agent.capabilities:
        found += [
            Case("an intent delivered twice", "stream", "duplicate"),
            Case("an intent whose targets differ from its token's", "stream", FaultKind.ACT_LAST_MILE),
        ]
    return found


def _deadline(agent: Agent, capability: str) -> float:
    return duration_seconds(str(agent.capabilities[capability].config.deadline))


class _Hostile:
    """A capability's logic with the plan's hostile acts at their calls."""

    def __init__(self, capability: str, inner: Any, plan: _Plan) -> None:
        self._capability = capability
        self._inner = inner
        self._plan = plan
        setattr(self, METHODS[capability], self._call)

    async def _call(self, request: Any) -> Any:
        answer = await getattr(self._inner, METHODS[self._capability])(request)
        case = self._plan.due(self._capability)
        if case is None:
            return answer
        return await _mutate(self._plan.agent, case, request, answer)


async def _mutate(agent: Agent, case: Case, request: Any, answer: Any) -> Any:
    name = case.capability
    if case.expect is FaultKind.DEADLINE_OVERRUN:
        await asyncio.sleep(2 * _deadline(agent, name))
        return answer
    if case.expect is FaultKind.LOGIC_ERROR:
        raise RuntimeError("the hostile case fails the call")
    if name == "ms":
        source = next(iter(request.sources), "")
        metric = _first_metric(agent)
        if case.expect is FaultKind.MS_OUT_OF_SCOPE:
            answer.records.append(record(source, FOREIGN, metric, -50.0))
        elif "does not carry" in case.name:
            answer.records.append(
                record(source, _first_object(agent), "transport/metric/u6g-hostile@1.0.0", 1.0)
            )
        else:
            hostile = record(source, _first_object(agent), metric, 0.0)
            hostile.value.struct_value.update({"not": "a value of the metric"})
            answer.records.append(hostile)
        return answer
    if name == "ae":
        subject = next((o.object for o in request.observations), FOREIGN)
        produced = answer.insights.add(subject=subject, confidence=0.9)
        if case.expect is FaultKind.AE_UNDECLARED_TYPE:
            produced.insight_type = "transport/insight/u6g-hostile@1.0.0"
            produced.payload.update({"hostile": True})
        else:
            settings = agent.capabilities["ae"].config.analytics
            produced.insight_type = str(settings.insight_types[0].type) if settings else "forecast"
            produced.payload.update({"u6g-hostile": "a payload outside the schema"})
        return answer
    if name == "de":
        answer.proposals.append(_hostile_proposal(agent, case, request))
        return answer
    if name == "act":
        target = request.target_state[0].object if request.target_state else FOREIGN
        body = struct_pb2.Struct()
        body.update({"u6g-hostile": True})
        if "operations" in case.name:
            answer.commands.add(operation="u6g.hostile.reboot", target=target, body=body)
        else:
            answer.commands.add(
                operation=request.permitted_operations[0],
                target=FOREIGN,
                body=body,
                order=len(answer.commands),
            )
        return answer
    return answer


def _first_metric(agent: Agent) -> str:
    monitoring = agent.capabilities["ms"].config.monitoring
    return "catalog://" + bare_ref(str(monitoring.metrics[0].metric)) if monitoring else ""


def _first_object(agent: Agent) -> str:
    for capability in agent.capabilities.values():
        if capability.config.monitoring is not None:
            for objects in capability.config.monitoring.scope.objects.values():
                if objects:
                    return str(objects[0])
    return FOREIGN


def _hostile_proposal(agent: Agent, case: Case, request: Any) -> Any:
    from u6g.de import check_settings as de_settings
    from u6g.logic.v1 import logic_pb2

    settings = de_settings(agent.capabilities["de"].config)
    action = next(iter(settings.actions.values()))
    parameter = action.parameters[0]
    view = next((a for a in request.action_space.actions if bare_ref(a.action_type) == action.action), None)
    target = view.targets[0] if view is not None and view.targets else FOREIGN
    value: Any = parameter.allowed[0] if parameter.allowed else parameter.minimum
    reason = sorted(settings.reason_codes)[0]
    validity = min(30.0, settings.max_validity_s)
    if case.expect is FaultKind.POST_BOUNDS and "validity" in case.name:
        validity = settings.max_validity_s + 60.0
    elif case.expect is FaultKind.POST_BOUNDS:
        value = "u6g-hostile" if parameter.allowed else (parameter.maximum or 0.0) + 1000.0
    elif case.expect is FaultKind.POST_SCOPE:
        target = FOREIGN
    elif case.expect is FaultKind.POST_RATIONALE:
        reason = "DEC-U6G-HOSTILE"
    proposed = logic_pb2.ProposedIntent(
        action_type="catalog://" + action.action,
        targets=[target],
        urgency=0,
        confidence=0.9,
        rationale=logic_pb2.Rationale(
            insights=[i.envelope.id for i in request.insights][:1],
            objectives=list(settings.objectives[:1]),
            reason_code=reason,
        ),
    )
    proposed.parameters.update({parameter.name: value})
    proposed.validity.FromNanoseconds(int(validity * 1e9))
    return proposed


def _tamper(
    plan: _Plan, agent: Agent
) -> Callable[[str, str, Mapping[str, Any]], Sequence[Mapping[str, Any]]]:
    act_inputs = {str(b.binding) for b in agent.capabilities["act"].config.inputs if str(b.flow) == "intent"}
    others = [o for o in _scope_objects(agent)]

    def tamper(producer: str, binding: str, document: Mapping[str, Any]) -> Sequence[Mapping[str, Any]]:
        if producer != "de" or binding not in act_inputs or plan.tampered:
            return [document]
        forged = copy.deepcopy(dict(document))
        target = next((o for o in others if o not in document["targets"]), FOREIGN)
        forged["targets"] = [target]
        forged["envelope"]["id"] = f"int-{uuid.uuid4().hex[:12]}"
        plan.tampered = {
            "id": forged["envelope"]["id"],
            "target": target,
            "original": document["envelope"]["id"],
        }
        for case in plan.cases:
            if case.capability == "stream":
                case.injected += 1
        return [document, copy.deepcopy(dict(document)), forged]

    return tamper


def _scope_objects(agent: Agent) -> list[str]:
    found: list[str] = []
    for capability in agent.capabilities.values():
        if capability.config.monitoring is not None:
            for objects in capability.config.monitoring.scope.objects.values():
                found.extend(str(o) for o in objects)
    return sorted(set(found))


def check_hostile(run: Run, plan: _Plan) -> list[Check]:
    checks = []
    counted: Counter[tuple[str, str]] = Counter()
    for name, faults in run.faults.items():
        for fault in faults.events():
            counted[(name, fault.kind.value)] += 1
    expected: Counter[tuple[str, str]] = Counter()
    for case in plan.cases:
        if case.capability != "stream" and case.injected:
            expected[(case.capability, str(case.expect))] += case.injected
    for case in plan.cases:
        if not case.injected:
            checks.append(Check("hostile", case.name, False, "not exercised: the replay does not reach it"))
            continue
        if case.capability == "stream":
            checks.append(_stream_check(run, plan, case))
            continue
        key = (case.capability, str(case.expect))
        caught = counted[key] >= expected[key]
        checks.append(
            Check(
                "hostile",
                case.name,
                caught,
                f"{case.capability}: {case.expect} counted {counted[key]} of {expected[key]}",
            )
        )
    leaked = _leaks(run, plan)
    checks.append(Check("hostile", "nothing hostile emitted", not leaked, "; ".join(leaked) or "none"))
    return checks


def _stream_check(run: Run, plan: _Plan, case: Case) -> Check:
    events = run.report.of("act")
    if case.expect == "duplicate":
        repeats = [e for e in events if e.text.startswith("duplicate")]
        return Check("hostile", case.name, bool(repeats), f"act: {len(repeats)} repeat dropped at ingress")
    refused = [e for e in events if e.code == FaultKind.ACT_LAST_MILE.value]
    return Check("hostile", case.name, bool(refused), f"act: {len(refused)} refused at the last mile")


def _leaks(run: Run, plan: _Plan) -> list[str]:
    leaks = []
    longest = None
    if "de" in plan.agent.capabilities:
        from u6g.de import check_settings as de_settings

        longest = de_settings(plan.agent.capabilities["de"].config).max_validity_s
    for entry in run.report.of(kind="emitted"):
        document = entry.document or {}
        if "hostile" in str(document).lower():
            leaks.append(f"{entry.capability} emitted {entry.flow} {entry.text[:80]}")
        elif entry.flow == "intent" and longest is not None:
            envelope = document["envelope"]
            span = datetime.fromisoformat(envelope["validUntil"]) - datetime.fromisoformat(envelope["formed"])
            if span.total_seconds() > longest:
                leaks.append(f"de emitted an intent valid for {span.total_seconds():g} s")
    forged = plan.tampered.get("id")
    for document in run.report.emitted("act", "outcome"):
        if forged and document["envelope"].get("intent") == forged and document["outcome"] != "rejected":
            leaks.append(f"the forged intent {forged} closed {document['outcome']}")
    for key, commands in getattr(run.twin, "submissions", []):
        for command in commands:
            if "hostile" in str(command.body).lower() or command.target == FOREIGN:
                leaks.append(f"the controller received {command.operation} on {command.target} ({key})")
    return leaks


# The whole


@dataclass
class Result:
    checks: list[Check]
    clean: Run | None
    hostile: Run | None

    @property
    def passed(self) -> bool:
        return all(c.passed for c in self.checks)


def conformance(agent: Agent, replay: Replay, *, state: str | None = None) -> Result:
    checks = check_descriptor(agent)
    if not all(c.passed for c in checks):
        return Result(checks, None, None)
    clean = run_agent(agent, replay, Options(state=state))
    checks += check_contracts(clean, agent)
    checks += check_overhead(clean, agent)
    plan = _Plan(agent, cases_for(agent))
    tamper = _tamper(plan, agent) if "act" in agent.capabilities and "de" in agent.capabilities else None
    hostile = run_agent(
        agent,
        replay,
        Options(state=state, wrap=lambda name, logic: _Hostile(name, logic, plan), tamper=tamper),
    )
    checks += check_hostile(hostile, plan)
    return Result(checks, clean, hostile)


__all__ = [
    "Case",
    "Check",
    "Result",
    "cases_for",
    "check_contracts",
    "check_descriptor",
    "check_hostile",
    "check_overhead",
    "conformance",
]
