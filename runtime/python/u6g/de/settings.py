"""The settings of a Decision Engine (specification Section 11, Annex B.1), checked before the runtime starts.

The agent host resolves them from the descriptor: the gates and the stability controls, the reason codes the
descriptor declares, and the decision settings (the intent flow's contract, the insight types the logic
requires, the objectives in rank order, the action space, the constraints, the longest validity, the urgency
levels and the declared responses). The runtime refuses to start on settings it could not enforce: a response
with nothing to run on, a safe intent outside the action space, a bound without its range."""

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from u6g.generated.runtime.runtime_config_schema import (
    Budget,
    ConfidenceGate,
    ConstraintSetting,
    CoverageGate,
    Decision,
    ParameterSetting,
    RuntimeConfig,
    SafeIntentSetting,
    StabilityControl,
)
from u6g.names import bare_ref, catalog_identity
from u6g.runtime.config import duration_seconds

RESPONSES = ("noAction", "safeIntent", "advisory")
"""The declared responses of the gates of evidence, availability and confidence ([FW] 6.7)."""


class ConfigurationError(ValueError):
    """The runtime configuration cannot run a Decision Engine; the runtime does not start."""


def is_number(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool) and math.isfinite(value)


@dataclass(frozen=True)
class Parameter:
    """A parameter of an action type: its key in the intent's payload, the control parameter it sets, and
    its bounds: the permitted values in their order, or a range with its step."""

    name: str
    parameter: str
    """The catalog reference of the control parameter, <kind-path>@<version>."""
    allowed: tuple[str, ...] | None
    minimum: float | None
    maximum: float | None
    step: float | None

    @property
    def identity(self) -> str:
        return catalog_identity(self.parameter)

    @property
    def attribute(self) -> str:
        """The name the parameter's value carries in the state of a controlled object: the last part of its
        catalog identity, as a condition names a metric."""
        return self.identity.rsplit("/", 1)[-1]

    def position(self, value: Any) -> float | None:
        """Where a value lies on the parameter's scale: its index among the permitted values, or the number
        itself. None for a value of another form."""
        if self.allowed is not None:
            return (
                float(self.allowed.index(value)) if isinstance(value, str) and value in self.allowed else None
            )
        return float(value) if is_number(value) else None

    def problem(self, value: Any, narrowed: Sequence[Mapping[str, Any]]) -> str | None:
        """Why a value lies outside the bounds, as the authority's narrowed bounds restrict them; None where
        it lies within."""
        if self.allowed is not None:
            allowed = list(self.allowed)
            for bound in narrowed:
                if "allowed" in bound:
                    kept = {str(v) for v in bound["allowed"]}
                    allowed = [v for v in allowed if v in kept]
            if not isinstance(value, str) or value not in allowed:
                return f"{self.name} {value!r} is not among the permitted values {allowed}"
            return None
        if not is_number(value) or self.minimum is None or self.maximum is None:
            return f"{self.name} {value!r} is not a number"
        low, high = self.minimum, self.maximum
        for bound in narrowed:
            if is_number(bound.get("min")):
                low = max(low, float(bound["min"]))
            if is_number(bound.get("max")):
                high = min(high, float(bound["max"]))
        if not low <= value <= high:
            return f"{self.name} {value} lies outside [{low}, {high}]"
        if self.step is not None:
            steps = (value - self.minimum) / self.step
            if abs(steps - round(steps)) > 1e-9:
                return f"{self.name} {value} is off the step {self.step} from {self.minimum}"
        return None

    def stepped(self, value: Any, step: int) -> Any:
        """The value a number of steps away along the scale; None where the value is not on the scale or the
        steps leave the bounds."""
        position = self.position(value)
        if position is None:
            return None
        if self.allowed is not None:
            index = int(position) + step
            return self.allowed[index] if 0 <= index < len(self.allowed) else None
        if self.minimum is None or self.maximum is None:
            return None
        moved = float(value) + step * (self.step or 1.0)
        if not self.minimum <= moved <= self.maximum:
            return None
        return int(moved) if moved.is_integer() else moved


@dataclass(frozen=True)
class Action:
    """An action type of the action space, with the stability controls the runtime enforces on it."""

    action: str
    """The catalog reference of the action type, <kind-path>@<version>."""
    object_class: str
    parameters: tuple[Parameter, ...]
    stability: StabilityControl | None

    @property
    def identity(self) -> str:
        return catalog_identity(self.action)

    def parameter(self, name: str) -> Parameter | None:
        return next((p for p in self.parameters if p.name == name), None)


@dataclass(frozen=True)
class Settings:
    decision: Decision
    actions: Mapping[str, Action]
    """The action space by the catalog reference of each action type."""
    objectives: tuple[str, ...]
    constraints: tuple[ConstraintSetting, ...]
    reason_codes: frozenset[str]
    degraded_evidence: CoverageGate
    low_confidence: ConfidenceGate
    budget: Budget
    budget_window_s: float
    max_validity_s: float
    max_staleness_s: float
    mediation_deadline_s: float
    safe_intent: SafeIntentSetting | None
    intent_bindings: tuple[str, ...]
    parameters: Mapping[str, Any]
    """The descriptor's parameter block, the values a condition names as param."""

    def action(self, ref: str) -> Action | None:
        return self.actions.get(bare_ref(ref))

    @property
    def unavailable_insight(self) -> str:
        return str(self.decision.policy.unavailable_insight)

    @property
    def unresolved_conflict(self) -> str:
        return str(self.decision.policy.unresolved_conflict)


def _seconds(text: str, what: str, problems: list[str]) -> float:
    try:
        seconds = duration_seconds(text)
    except ValueError as err:
        problems.append(f"{what}: {err}")
        return 0.0
    if seconds <= 0:
        problems.append(f"{what} is zero")
    return seconds


def _parameter(action: str, setting: ParameterSetting, problems: list[str]) -> Parameter:
    where = f"{action}, parameter {setting.name}"
    allowed = tuple(str(v) for v in setting.enum) if setting.enum is not None else None
    ranged = setting.min is not None or setting.max is not None
    if allowed is not None and (ranged or setting.step is not None):
        problems.append(f"{where}: both permitted values and a range")
    elif allowed is None and (setting.min is None or setting.max is None):
        problems.append(f"{where}: a range without its min or its max")
    elif (
        allowed is None and setting.min is not None and setting.max is not None and setting.min > setting.max
    ):
        problems.append(f"{where}: the min exceeds the max")
    if allowed is not None and len(set(allowed)) != len(allowed):
        problems.append(f"{where}: the permitted values repeat")
    return Parameter(
        name=str(setting.name),
        parameter=bare_ref(str(setting.parameter)),
        allowed=allowed,
        minimum=setting.min,
        maximum=setting.max,
        step=setting.step,
    )


def check_settings(config: RuntimeConfig) -> Settings:
    """The settings of a Decision Engine, refused where the runtime could not enforce them."""
    decision = config.decision
    if config.capability != "de" or decision is None:
        raise ConfigurationError("a Decision Engine runs with the decision settings of its configuration")
    problems: list[str] = []
    gates = config.gates
    degraded = gates.degraded_evidence if gates is not None else None
    low = gates.low_confidence if gates is not None else None
    budget = gates.redecision_budget if gates is not None else None
    for name, gate in (("degradedEvidence", degraded), ("lowConfidence", low), ("redecisionBudget", budget)):
        if gate is None:
            problems.append(f"the gate {name} is missing")
    for name, behavior in (
        ("degradedEvidence", degraded.behavior if degraded is not None else None),
        ("lowConfidence", low.behavior if low is not None else None),
    ):
        if behavior is not None and behavior not in RESPONSES:
            problems.append(f"the response of {name}, {behavior!r}, is none of {', '.join(RESPONSES)}")
    if budget is not None and budget.max < 1:
        problems.append("the budget of re-decisions allows none")
    if config.fabric is None:
        problems.append("no fabric endpoint, and every intent is mediated")
    codes = frozenset(str(c) for c in config.reason_codes or [])
    if not codes:
        problems.append("the descriptor declares no reason code for a rationale to carry")

    actions: dict[str, Action] = {}
    controls = {bare_ref(str(s.action)): s for s in config.stability or []}
    for setting in decision.action_space:
        ref = bare_ref(str(setting.action))
        if ref in actions:
            problems.append(f"the action type {ref} appears twice in the action space")
        parameters = tuple(_parameter(ref, p, problems) for p in setting.parameters)
        if len({p.name for p in parameters}) != len(parameters):
            problems.append(f"{ref}: two parameters share a name")
        actions[ref] = Action(ref, str(setting.object_class), parameters, controls.get(ref))
    for ref in sorted(set(controls) - set(actions)):
        problems.append(f"a stability control names {ref}, outside the action space")

    policy = decision.policy
    responses = [
        degraded.behavior if degraded is not None else None,
        low.behavior if low is not None else None,
        policy.unavailable_insight,
        policy.unresolved_conflict,
    ]
    safe = policy.safe_intent
    if "safeIntent" in responses and safe is None:
        problems.append("a response selects the safe intent, and the descriptor declares none")
    if safe is not None:
        action = actions.get(bare_ref(str(safe.action)))
        if action is None:
            problems.append(f"the safe intent's action type {safe.action} lies outside the action space")
        elif action.parameter(str(safe.parameter)) is None:
            problems.append(f"the safe intent steps {safe.parameter}, which {action.action} does not set")
        if safe.step == 0:
            problems.append("the safe intent's step is zero")
        if str(safe.reason_code) not in codes:
            problems.append(f"the safe intent's reason code {safe.reason_code} is not declared")

    constraints = tuple(decision.constraints)
    ids = [str(c.id) for c in constraints]
    if len(set(ids)) != len(ids):
        problems.append("two constraints share an id")
    objectives = tuple(str(o) for o in decision.objectives)
    if len(set(objectives)) != len(objectives):
        problems.append("an objective appears twice")
    bindings = tuple(str(o.binding) for o in config.outputs if str(o.flow) == "intent")
    if not bindings:
        problems.append("no output binding carries the intent flow")
    flows = {str(i.flow) for i in config.inputs}
    if decision.consumes and "insight" not in flows:
        problems.append("the logic requires insights, and no input binding carries the insight flow")
    if not flows & {"insight", "observation"}:
        problems.append("no input binding carries insights or observations")
    window_s = _seconds(str(budget.window), "the budget's window", problems) if budget is not None else 0.0
    validity_s = _seconds(str(decision.max_intent_validity), "the longest validity", problems)
    staleness_s = _seconds(str(decision.max_input_staleness), "the freshness of the input", problems)
    deadline_s = (
        _seconds(str(config.fabric.mediation_deadline), "the mediation deadline", problems)
        if config.fabric is not None
        else 0.0
    )
    if problems or degraded is None or low is None or budget is None:
        raise ConfigurationError("; ".join(problems))
    return Settings(
        decision=decision,
        actions=actions,
        objectives=objectives,
        constraints=constraints,
        reason_codes=codes,
        degraded_evidence=degraded,
        low_confidence=low,
        budget=budget,
        budget_window_s=window_s,
        max_validity_s=validity_s,
        max_staleness_s=staleness_s,
        mediation_deadline_s=deadline_s,
        safe_intent=safe,
        intent_bindings=bindings,
        parameters=dict(config.descriptor.parameters),
    )
