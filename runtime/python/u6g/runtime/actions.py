"""The action space as the runtimes of the Decision Engine and the Actuator read it: the parameters of an
action type with their bounds, and what the enforced copy of the authority does to them (specification
Sections 11.3 and 12.5). The Decision Engine checks its proposals against them; the Actuator checks every
intent against them again at the last mile."""

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from google.protobuf import json_format

from u6g.authority import AuthorityView
from u6g.generated.runtime.runtime_config_schema import ParameterSetting
from u6g.names import bare_ref, catalog_identity
from u6g.runtime.config import duration_seconds


def is_number(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool) and math.isfinite(value)


def seconds(text: str, what: str, problems: list[str]) -> float:
    """A duration of the settings in seconds; a malformed or zero one is a problem of the settings."""
    try:
        found = duration_seconds(text)
    except ValueError as err:
        problems.append(f"{what}: {err}")
        return 0.0
    if found <= 0:
        problems.append(f"{what} is zero")
    return found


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


def parameter_of(action: str, setting: ParameterSetting, problems: list[str]) -> Parameter:
    """The parameter a setting declares, with the problems of its bounds added to the list."""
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


def scope_of(view: AuthorityView, object_class: str) -> frozenset[str]:
    """The objects of a class in the granted control scope."""
    snapshot = view.snapshot
    if not view.known or snapshot is None or object_class not in snapshot.control_scope.objects:
        return frozenset()
    return frozenset(snapshot.control_scope.objects[object_class].ids)


def held(view: AuthorityView, target: str, parameter: Parameter) -> bool:
    """Whether a hold withdrew the parameter of the target: <object>/<parameter> in the copy's list."""
    snapshot = view.snapshot
    if snapshot is None:
        return False
    prefix = f"{target}/"
    return any(
        entry.startswith(prefix) and catalog_identity(entry[len(prefix) :]) == parameter.identity
        for entry in snapshot.held
    )


def narrowed(view: AuthorityView, action: str, parameter: Parameter) -> list[dict[str, Any]]:
    """The bounds the authority narrows below the action space for one parameter of an action type, named
    by its catalog reference."""
    snapshot = view.snapshot
    if snapshot is None:
        return []
    return [
        json_format.MessageToDict(o.bound)
        for o in snapshot.narrowed_bounds
        if bare_ref(o.action_type) == bare_ref(action)
        and catalog_identity(o.bound.parameter) == parameter.identity
    ]


__all__ = ["Parameter", "held", "is_number", "narrowed", "parameter_of", "scope_of", "seconds"]
