"""The objective status (specification Section 16.4; [FW] 9.5, the first item of assurance): over its window,
an objective's KPI is met, at risk or not met, from the samples of the KPI within the agent's scope.

- holdBelow a target T with an at-risk margin m: met while every sample stays at or below T - m·|T|, which is
  T(1 - m) for a positive T; at risk while the worst sample lies above that and at most T; not met above T.
- holdAbove: mirrored, met while every sample stays at or above T + m·|T|; at risk while the worst lies below
  that and at least T; not met below T.
- holdWithin [min, max]: each bound as its side's hold, the met band [min + m·|min|, max - m·|max|]; at risk
  outside that band and within [min, max]; not met outside [min, max].
- minimize and maximize with a target value: as holdBelow and holdAbove of it.

An objective without its at-risk margin has no at-risk band: met up to the target and not met beyond it. A
window with no sample of the KPI is unknown: nothing shows the objective met. An objective whose target is
bound at instantiation takes the bound value (bound); one with none to compare against is refused with every
problem (ObjectiveRefused)."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any


class Status(StrEnum):
    """The objective status of [FW] 9.5, and unknown where the window holds no sample."""

    MET = "met"
    AT_RISK = "atRisk"
    NOT_MET = "notMet"
    UNKNOWN = "unknown"


class ObjectiveRefused(ValueError):
    """An objective whose status cannot be decided: every problem found."""

    def __init__(self, problems: list[str]) -> None:
        super().__init__("; ".join(problems))
        self.problems = problems


@dataclass(frozen=True)
class Sample:
    """One value of the objective's KPI: the object it was measured on and when."""

    object: str
    at: datetime
    value: float


@dataclass(frozen=True)
class Bounds:
    """What an objective holds its KPI to: at most `below`, at least `above`, and the at-risk margin."""

    below: float | None
    above: float | None
    margin: float


@dataclass(frozen=True)
class Decided:
    """An objective's status over a window, with the worst samples that decided it."""

    status: Status
    highest: Sample | None
    lowest: Sample | None
    samples: int


def bounds_of(objective: Mapping[str, Any], bound: Mapping[str, Mapping[str, float]] | None = None) -> Bounds:
    """The bounds of a descriptor's objective (its direction, target and at-risk margin), with the target
    bound at instantiation, by its KPI, where the objective's is bound then. ObjectiveRefused with every
    problem."""
    problems = []
    direction = objective.get("direction")
    target = dict(objective.get("target") or {})
    if "boundAt" in target:
        given = (bound or {}).get(str(objective.get("kpi")))
        if given is None:
            kpi, at = objective.get("kpi"), target["boundAt"]
            problems.append(f"the target of {kpi} is bound at {at}, and none is bound")
        target = dict(given or {})
    margin = objective.get("atRiskMargin", 0.0)
    if not isinstance(margin, int | float) or margin < 0:
        problems.append(f"the at-risk margin {margin!r} is no number at or above 0")
    value, low, high = target.get("value"), target.get("min"), target.get("max")
    below = above = None
    if direction in ("holdBelow", "minimize"):
        below = value
        if value is None:
            problems.append(f"a {direction} objective names the target value it holds the KPI to")
    elif direction in ("holdAbove", "maximize"):
        above = value
        if value is None:
            problems.append(f"a {direction} objective names the target value it holds the KPI to")
    elif direction == "holdWithin":
        below, above = high, low
        if low is None or high is None:
            problems.append("a holdWithin objective names the min and the max it holds the KPI within")
        elif low > high:
            problems.append(f"the min {low} lies above the max {high}")
    else:
        named = "holdBelow, holdAbove, holdWithin, minimize, maximize"
        problems.append(f"the direction {direction!r} is none of {named}")
    if problems:
        raise ObjectiveRefused(problems)
    return Bounds(
        below=float(below) if below is not None else None,
        above=float(above) if above is not None else None,
        margin=float(margin),
    )


def status_of(bounds: Bounds, samples: Iterable[Sample]) -> Decided:
    """The objective status over the samples of a window: the worst sample on each held side decides."""
    found = list(samples)
    if not found:
        return Decided(Status.UNKNOWN, None, None, 0)
    highest = max(found, key=lambda s: s.value)
    lowest = min(found, key=lambda s: s.value)
    status = Status.MET
    if bounds.below is not None:
        status = _worse(status, _side(highest.value - bounds.below, bounds.margin * abs(bounds.below)))
    if bounds.above is not None:
        status = _worse(status, _side(bounds.above - lowest.value, bounds.margin * abs(bounds.above)))
    return Decided(status, highest, lowest, len(found))


def _side(beyond: float, margin: float) -> Status:
    """A side's status from how far the worst sample lies beyond its bound, toward the side not held."""
    if beyond > 0:
        return Status.NOT_MET
    if beyond > -margin:
        return Status.AT_RISK
    return Status.MET


ORDER = (Status.MET, Status.AT_RISK, Status.NOT_MET)


def _worse(one: Status, other: Status) -> Status:
    return max(one, other, key=ORDER.index)


__all__ = ["Bounds", "Decided", "ObjectiveRefused", "Sample", "Status", "bounds_of", "status_of"]
