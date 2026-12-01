"""The checks of the post-gate (specification Section 11.3), in their order, and the stability controls
against the state store (Section 11.4).

Each proposal passes the contract, the action space and its bounds with the control scope, the constraints,
the rationale, the validity window and the stability controls; the first that fails suppresses it with its
reason code. The content of an intent formed again (a modification of the fabric, an approved
recommendation, a deferred intent submitted again, a candidate) passes the checks that depend on the
action, the targets and the state: bounds, scope, constraints and stability.

The checks hold only on what they know. A target whose state is unknown fails a constraint that names its
values, and a target whose current value is unknown fails the largest step and the reversal hold where they
are declared."""

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

from google.protobuf import json_format
from pydantic import ValidationError

from u6g.authority import AuthorityView
from u6g.common.v1 import common_pb2
from u6g.cond import evaluate
from u6g.contracts import Intent
from u6g.de.proposal import Content, Proposal, Rationale
from u6g.de.settings import Action, Parameter, Settings, is_number
from u6g.names import CATALOG_SCHEME, bare_ref, catalog_identity
from u6g.runtime.config import duration_seconds
from u6g.runtime.faults import FaultKind
from u6g.state import StateStore


@dataclass(frozen=True)
class KnownState:
    """The last known state of a controlled object: its attributes by name (the current value of each
    control parameter under the last part of the parameter's catalog identity, and its metrics), and the time
    it was observed."""

    attributes: Mapping[str, Any]
    observed: datetime | None = None


class StateSource(Protocol):
    """The state of the controlled objects (the context broker in a deployment)."""

    async def read(self, objects: Sequence[str]) -> Mapping[str, KnownState]:
        """The known state of each object; an object whose state is not known is absent."""
        ...


@dataclass(frozen=True)
class Failure:
    """A check that failed: the reason code of the step and what failed."""

    kind: FaultKind
    detail: str

    @property
    def code(self) -> str:
        return self.kind.value


def iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def ms(moment: datetime) -> int:
    return int(moment.timestamp() * 1000)


class Checks:
    """The checks of one Decision Engine, over its settings, the state store and the state source."""

    def __init__(
        self,
        settings: Settings,
        *,
        store: StateStore,
        states: StateSource,
        instance: str,
        generation: int,
    ) -> None:
        self.settings = settings
        self._store = store
        self._states = states
        self._instance = instance
        self._generation = generation
        self._constraint_ids = frozenset(str(c.id) for c in settings.constraints)
        self._values = {("param", str(k)): v for k, v in settings.parameters.items()}

    # The two sequences

    async def proposal(
        self, proposal: Proposal, view: AuthorityView, supplied: frozenset[str], now: datetime
    ) -> Failure | None:
        """The six checks of a proposal, in the order of Section 11.3; the first failure, or None."""
        failure = self.contract(proposal, now) or self.bounds(proposal.content, view)
        failure = failure or self.urgency(proposal.urgency) or self.scope(proposal.content, view)
        if failure is not None:
            return failure
        known = await self._states.read(proposal.content.targets)
        failure = self.constraints(proposal.content, known)
        if proposal.rationale is not None:
            failure = failure or self.rationale(proposal.rationale, supplied)
        failure = failure or self.validity(proposal.validity_s)
        return failure or await self.stability(proposal.content, view, known, now)

    async def content(self, content: Content, view: AuthorityView, now: datetime) -> Failure | None:
        """The checks of the content alone: bounds, scope, constraints and stability."""
        failure = self.bounds(content, view) or self.scope(content, view)
        if failure is not None:
            return failure
        known = await self._states.read(content.targets)
        return self.constraints(content, known) or await self.stability(content, view, known, now)

    # 1. The contract

    def contract(self, proposal: Proposal, now: datetime) -> Failure | None:
        """The proposal as an intent, with the platform's fields in their form, against the intent schema."""
        if proposal.rationale is None:
            return Failure(FaultKind.POST_CONTRACT, "a proposal without its rationale")
        document = proposal.document()
        document["envelope"].update(
            id="int-0",
            producer=self._instance,
            generation=self._generation,
            contract=CATALOG_SCHEME + bare_ref(str(self.settings.decision.contract)),
            formed=iso(now),
            validUntil=iso(now),
        )
        try:
            Intent.model_validate(document)
        except ValidationError as err:
            detail = "; ".join(f"/{'/'.join(map(str, e['loc']))}: {e['msg']}" for e in err.errors()[:5])
            return Failure(FaultKind.POST_CONTRACT, detail)
        return None

    # 2. The action space, its bounds and the control scope

    def bounds(self, content: Content, view: AuthorityView) -> Failure | None:
        action = self.settings.action(content.action)
        if action is None:
            return Failure(
                FaultKind.POST_BOUNDS, f"the action type {content.action} is outside the action space"
            )
        names = {p.name for p in action.parameters}
        unknown = sorted(set(content.parameters) - names)
        missing = sorted(names - set(content.parameters))
        if unknown or missing:
            return Failure(
                FaultKind.POST_BOUNDS,
                f"{action.action} sets {sorted(names)}; undeclared {unknown}, missing {missing}",
            )
        for parameter in action.parameters:
            problem = parameter.problem(
                content.parameters[parameter.name], self.narrowed(view, action, parameter)
            )
            if problem is not None:
                return Failure(FaultKind.POST_BOUNDS, problem)
        return None

    def urgency(self, urgency: int) -> Failure | None:
        levels = int(self.settings.decision.urgency_levels)
        if not 0 <= urgency < levels:
            return Failure(
                FaultKind.POST_BOUNDS, f"the urgency {urgency} lies outside the {levels} declared levels"
            )
        return None

    def scope(self, content: Content, view: AuthorityView) -> Failure | None:
        action = self.settings.action(content.action)
        if action is None:  # bounds() comes first; kept for the type checker
            return Failure(
                FaultKind.POST_BOUNDS, f"the action type {content.action} is outside the action space"
            )
        if not view.known:
            return Failure(FaultKind.POST_SCOPE, f"the authority is unknown: {view.unknown}")
        granted = self.scope_of(view, action.object_class)
        outside = [t for t in content.targets if t not in granted]
        if outside:
            return Failure(
                FaultKind.POST_SCOPE, f"targets outside the control scope of {action.object_class}: {outside}"
            )
        held = [
            f"{t}/{p.parameter}" for t in content.targets for p in action.parameters if self.held(view, t, p)
        ]
        if held:
            return Failure(FaultKind.POST_SCOPE, f"parameters withdrawn by holds: {held}")
        return None

    @staticmethod
    def scope_of(view: AuthorityView, object_class: str) -> frozenset[str]:
        """The objects of a class in the granted control scope."""
        snapshot = view.snapshot
        if not view.known or snapshot is None or object_class not in snapshot.control_scope.objects:
            return frozenset()
        return frozenset(snapshot.control_scope.objects[object_class].ids)

    @staticmethod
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

    @staticmethod
    def narrowed(view: AuthorityView, action: Action, parameter: Parameter) -> list[dict[str, Any]]:
        """The bounds the authority narrows below the action space for one parameter of an action type."""
        snapshot = view.snapshot
        if snapshot is None:
            return []
        return [
            json_format.MessageToDict(o.bound)
            for o in snapshot.narrowed_bounds
            if bare_ref(o.action_type) == action.action
            and catalog_identity(o.bound.parameter) == parameter.identity
        ]

    # 3. The constraints

    def constraints(self, content: Content, known: Mapping[str, KnownState]) -> Failure | None:
        for target in content.targets:
            values: dict[tuple[str, str], Any] = dict(self._values)
            state = known.get(target)
            if state is not None:
                for name, value in state.attributes.items():
                    values[("metric", str(name))] = value
                    values[("attribute", str(name))] = value
            for constraint in self.settings.constraints:
                result = evaluate(constraint.condition, values)
                if result is not True:
                    why = "does not hold" if result is False else "is not known to hold"
                    return Failure(
                        FaultKind.POST_CONSTRAINT, f"the constraint {constraint.id} {why} on {target}"
                    )
        return None

    # 4. The rationale

    def rationale(self, rationale: Rationale, supplied: frozenset[str]) -> Failure | None:
        problems = []
        if not rationale.insights and supplied:
            problems.append("it names no evidence")
        unsupplied = [i for i in rationale.insights if i not in supplied]
        if unsupplied:
            problems.append(f"evidence the runtime did not supply: {unsupplied}")
        if not rationale.objectives:
            problems.append("it names no objective")
        foreign = [o for o in rationale.objectives if o not in self.settings.objectives]
        if foreign:
            problems.append(f"objectives that are not the agent's: {foreign}")
        undeclared = [c for c in rationale.constraints if c not in self._constraint_ids]
        if undeclared:
            problems.append(f"undeclared constraints: {undeclared}")
        if rationale.reason_code not in self.settings.reason_codes:
            problems.append(f"the reason code {rationale.reason_code} is not declared")
        return Failure(FaultKind.POST_RATIONALE, "; ".join(problems)) if problems else None

    # 5. The validity window

    def validity(self, validity_s: float | None) -> Failure | None:
        longest = self.settings.max_validity_s
        if validity_s is None or validity_s <= 0:
            return Failure(FaultKind.POST_BOUNDS, "the proposal requests no validity")
        if validity_s > longest:
            return Failure(
                FaultKind.POST_BOUNDS, f"a validity of {validity_s} s, beyond the longest, {longest} s"
            )
        return None

    # 6. The stability controls

    async def stability(
        self, content: Content, view: AuthorityView, known: Mapping[str, KnownState], now: datetime
    ) -> Failure | None:
        """Cooldown, reversal hold, largest step and rate limit on every target, without reserving: the
        Actuator reserves at submission (Section 11.4). Raises StoreUnavailable where the store cannot be
        read."""
        action = self.settings.action(content.action)
        control = action.stability if action is not None else None
        if action is None or control is None:
            return None
        unkeyed = [t for t in content.targets if not t or ":" in t]
        if unkeyed:
            return Failure(FaultKind.POST_STABILITY, f"targets the state store cannot key: {unkeyed}")
        now_ms = ms(now)
        limits = {p.name: self.largest_step(control, view, action, p) for p in action.parameters}
        for target in content.targets:
            attributes = known[target].attributes if target in known else {}
            moves = []
            for parameter in action.parameters:
                current = parameter.position(attributes.get(parameter.attribute))
                wanted = parameter.position(content.parameters.get(parameter.name))
                moves.append((parameter, current, wanted))
            unknown = [
                p.name
                for p, current, _ in moves
                if current is None and (limits[p.name] is not None or control.reversal_hold is not None)
            ]
            if unknown:
                return Failure(
                    FaultKind.POST_STABILITY, f"the current value of {unknown} on {target} is unknown"
                )
            for parameter, current, wanted in moves:
                limit = limits[parameter.name]
                if limit is None or current is None or wanted is None:
                    continue
                if abs(wanted - current) > limit:
                    step = abs(wanted - current)
                    return Failure(
                        FaultKind.POST_STABILITY,
                        f"{parameter.name} on {target} moves {step:g}, beyond the largest step, {limit:g}",
                    )
            if control.rate_per_target is not None:
                rate = control.rate_per_target
                window_ms = int(duration_seconds(str(rate.period)) * 1000)
                allowance = await self._store.rate_check(
                    action.identity,
                    target,
                    now_ms=now_ms,
                    window_ms=window_ms,
                    largest=rate.max,
                    reserve=False,
                )
                if not allowance.allowed:
                    return Failure(
                        FaultKind.POST_STABILITY,
                        f"the rate limit on {target}, {rate.max} per {rate.period}, is reached",
                    )
            if control.cooldown is not None or control.reversal_hold is not None:
                _, current, wanted = moves[0]
                direction = (
                    0 if current is None or wanted is None else (wanted > current) - (wanted < current)
                )
                answer = await self._store.cooldown_check(
                    action.identity,
                    target,
                    now_ms=now_ms,
                    interval_ms=_ms(control.cooldown),
                    hold_ms=_ms(control.reversal_hold),
                    direction=direction,
                    record=False,
                    value=json.dumps(dict(content.parameters), sort_keys=True),
                    generation=self._generation,
                )
                if not answer.allowed:
                    until = datetime.fromtimestamp(answer.from_ms / 1000, UTC)
                    return Failure(
                        FaultKind.POST_STABILITY,
                        f"the cooldown or the reversal hold on {target} lasts until {iso(until)}",
                    )
        return None

    def largest_step(
        self, control: Any, view: AuthorityView, action: Action, parameter: Parameter
    ) -> float | None:
        """The largest change of one parameter per execution, on its scale: the action type's maxStep,
        narrowed by the step of the authority's bounds on that parameter; None where neither declares one."""
        largest: float | None = control.max_step if control is not None else None
        for bound in self.narrowed(view, action, parameter):
            if is_number(bound.get("step")):
                step = float(bound["step"])
                largest = step if largest is None else min(largest, step)
        return largest

    # The view the logic receives

    def action_space(self, view: AuthorityView) -> common_pb2.ActionSpaceView:
        """The action space of one cycle: each action type with the targets of its class in the control scope
        (a target with a parameter withdrawn by a hold left out) and the bounds as the authority narrows them;
        the step of a bound is the largest change per execution."""
        space = common_pb2.ActionSpaceView()
        for action in self.settings.actions.values():
            bounds = space.actions.add(action_type=CATALOG_SCHEME + action.action)
            granted = self.scope_of(view, action.object_class)
            bounds.targets.extend(
                sorted(t for t in granted if not any(self.held(view, t, p) for p in action.parameters))
            )
            for parameter in action.parameters:
                bound: dict[str, Any] = {"parameter": CATALOG_SCHEME + parameter.parameter}
                if parameter.allowed is not None:
                    bound["allowed"] = list(parameter.allowed)
                else:
                    bound["min"], bound["max"] = parameter.minimum, parameter.maximum
                for narrowed in self.narrowed(view, action, parameter):
                    if "allowed" in narrowed and "allowed" in bound:
                        kept = {str(v) for v in narrowed["allowed"]}
                        bound["allowed"] = [v for v in bound["allowed"] if v in kept]
                    if is_number(narrowed.get("min")) and "min" in bound:
                        bound["min"] = max(bound["min"], narrowed["min"])
                    if is_number(narrowed.get("max")) and "max" in bound:
                        bound["max"] = min(bound["max"], narrowed["max"])
                largest = self.largest_step(action.stability, view, action, parameter)
                if largest is not None:
                    bound["step"] = largest
                json_format.ParseDict(bound, bounds.parameters.add())
        return space


def _ms(duration: Any) -> int:
    return int(duration_seconds(str(duration)) * 1000) if duration is not None else 0
