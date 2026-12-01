"""The settings of an Actuator (specification Section 12, Annex B.1), checked before the runtime starts.

The agent host resolves them from the descriptor's actuation function, action space and failure policy and
from the catalog's controller binding and action types: the binding and its adapter, the accepted interface
versions, the Actuator's identity and the fabric endpoints whose tokens it accepts, the Monitoring System
that serves its reads, the actuation timeout, the targets in transaction at once, each action type with its
bounds, operations, preconditions, verification, idempotence and rollback, the retry policy and the
behaviors of the failure policy (Section 4.3). The runtime refuses to start on settings it could not
enforce: a verification without its window or predicate, an unverifiable action type without its ceiling,
a predicate naming a parameter the action type does not set."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal

from u6g.act.adapter import VersionRange
from u6g.cond import Condition, Declared, check
from u6g.cond.core import FIELDS, OPERATORS
from u6g.generated.common.defs_schema import OperandRef
from u6g.generated.runtime.runtime_config_schema import Rate, RuntimeConfig, StabilityControl
from u6g.names import bare_ref, catalog_identity
from u6g.runtime.actions import Parameter, parameter_of, seconds
from u6g.runtime.config import duration_seconds

Method = Literal["msObservation", "controllerQuery", "none"]


class ConfigurationError(ValueError):
    """The runtime configuration cannot run an Actuator; the runtime does not start."""


@dataclass(frozen=True)
class ActAction:
    """An action type as the Actuator executes it."""

    action: str
    """The catalog reference of the action type, <kind-path>@<version>."""
    object_class: str
    parameters: tuple[Parameter, ...]
    operations: frozenset[str]
    """The operations of the binding the action type may use."""
    preconditions: tuple[Condition, ...]
    method: Method
    window_s: float
    """How long verification waits after the acknowledgement; for a read-back, how long it waits for a
    reading."""
    predicate: Condition | None
    idempotent: bool
    rollback: bool
    ceiling: Rate | None
    """The catalog's ceiling of an action type declared unverifiable."""
    stability: StabilityControl | None

    @property
    def identity(self) -> str:
        return catalog_identity(self.action)

    @property
    def unverifiable(self) -> bool:
        return self.method == "none"

    def parameter(self, name: str) -> Parameter | None:
        return next((p for p in self.parameters if p.name == name), None)


@dataclass(frozen=True)
class Retry:
    max_attempts: int
    window_s: float
    backoff_s: float
    precondition: str
    """readBack: a retry after an unverified acknowledgement reads back first; direct: it submits again."""


@dataclass(frozen=True)
class ActSettings:
    binding: str
    adapter: str
    versions: VersionRange
    audience: str
    issuers: Mapping[str, str]
    """The key set file of each fabric endpoint whose tokens the Actuator accepts."""
    read_back: str
    """The address of the FlowService of the agent's Monitoring System, which serves VerifyRead."""
    unresolved_after_s: float
    max_concurrent_targets: int
    actions: Mapping[str, ActAction]
    """The action types by their catalog reference."""
    retry: Retry
    unresolved: str
    unverified: str
    terminal: str
    escalation: str
    translate_deadline_s: float
    intent_bindings: tuple[str, ...]
    outcome_bindings: tuple[str, ...]

    def action(self, ref: str) -> ActAction | None:
        return self.actions.get(bare_ref(ref))


def names(condition: Condition, kind: str) -> set[str]:
    """The operand names of a kind a condition reads: metric, feature, param or attribute."""
    found: set[str] = set()
    subject = getattr(condition, kind, None)
    if isinstance(subject, str):
        found.add(subject)
    for name in OPERATORS:
        value = getattr(condition, FIELDS.get(name, name))
        for operand in value if isinstance(value, list) else [value]:
            if isinstance(operand, OperandRef) and isinstance(getattr(operand, kind, None), str):
                found.add(str(getattr(operand, kind)))
    members = list(condition.all or []) + list(condition.any or [])
    if condition.not_ is not None:
        members.append(condition.not_)
    for member in members:
        found |= names(member, kind)
    return found


def _condition_problems(where: str, condition: Condition, parameters: tuple[Parameter, ...]) -> list[str]:
    declared = Declared(
        metric=frozenset(names(condition, "metric")),
        attribute=frozenset(names(condition, "attribute")),
        param=frozenset(p.name for p in parameters),
    )
    return [f"{where}{v.pointer}: {v.message}" for v in check(condition, declared)]


def check_settings(config: RuntimeConfig) -> ActSettings:
    """The settings of an Actuator, refused where the runtime could not enforce them."""
    actuation = config.actuation
    if config.capability != "act" or actuation is None:
        raise ConfigurationError("an Actuator runs with the actuation settings of its configuration")
    problems: list[str] = []
    flows: dict[str, list[str]] = {}
    for binding in config.inputs:
        flows.setdefault(str(binding.flow), []).append(str(binding.binding))
    outcomes = tuple(str(o.binding) for o in config.outputs if str(o.flow) == "outcome")
    if not flows.get("intent"):
        problems.append("no input binding carries the intent flow")
    if not outcomes:
        problems.append("no output binding carries the outcome flow")

    controls = {bare_ref(str(s.action)): s for s in config.stability or []}
    actions: dict[str, ActAction] = {}
    for setting in actuation.actions:
        ref = bare_ref(str(setting.action))
        where = f"{ref}: "
        if ref in actions:
            problems.append(f"the action type {ref} appears twice")
        parameters = tuple(parameter_of(ref, p, problems) for p in setting.parameters)
        if len({p.name for p in parameters}) != len(parameters):
            problems.append(f"{where}two parameters share a name")
        verification = setting.verification
        method: Method = verification.method
        window_s = 0.0
        if verification.window is not None:
            window_s = seconds(str(verification.window), f"{where}the verification window", problems)
        if method != "none":
            if verification.window is None:
                problems.append(f"{where}a verification by {method} without its window")
            if verification.predicate is None:
                problems.append(f"{where}a verification by {method} without its predicate")
        elif setting.ceiling is None:
            problems.append(f"{where}an action type declared unverifiable runs under the catalog's ceiling")
        if verification.predicate is not None:
            problems.extend(_condition_problems(f"{where}the predicate", verification.predicate, parameters))
        for i, condition in enumerate(setting.preconditions):
            problems.extend(_condition_problems(f"{where}precondition {i}", condition, parameters))
        actions[ref] = ActAction(
            action=ref,
            object_class=str(setting.object_class),
            parameters=parameters,
            operations=frozenset(str(o) for o in setting.operations),
            preconditions=tuple(setting.preconditions),
            method=method,
            window_s=window_s,
            predicate=verification.predicate,
            idempotent=setting.idempotent,
            rollback=setting.rollback,
            ceiling=setting.ceiling,
            stability=controls.get(ref),
        )
    for ref in sorted(set(controls) - set(actions)):
        problems.append(f"a stability control names {ref}, which the Actuator does not execute")

    issuers: dict[str, str] = {}
    for entry in actuation.issuers:
        if entry.issuer in issuers:
            problems.append(f"the issuer {entry.issuer} appears twice")
        issuers[entry.issuer] = entry.key_set
    try:
        versions = VersionRange.parse(str(actuation.versions))
    except ValueError as err:
        problems.append(f"the accepted versions: {err}")
        versions = VersionRange(())
    retry = actuation.retry
    retry_window_s = seconds(str(retry.window), "the retry window", problems)
    try:
        backoff_s = duration_seconds(str(retry.backoff))
    except ValueError as err:
        problems.append(f"the backoff: {err}")
        backoff_s = 0.0
    unresolved_s = seconds(str(actuation.unresolved_after), "the actuation timeout", problems)
    deadline_s = seconds(str(config.deadline), "the deadline of Translate", problems)
    if problems:
        raise ConfigurationError("; ".join(problems))
    return ActSettings(
        binding=bare_ref(str(actuation.binding)),
        adapter=actuation.adapter,
        versions=versions,
        audience=actuation.audience,
        issuers=issuers,
        read_back=actuation.read_back.address,
        unresolved_after_s=unresolved_s,
        max_concurrent_targets=actuation.max_concurrent_targets,
        actions=actions,
        retry=Retry(retry.max_attempts, retry_window_s, backoff_s, str(retry.precondition)),
        unresolved=str(actuation.unresolved),
        unverified=str(actuation.unverified),
        terminal=str(actuation.terminal),
        escalation=str(actuation.escalation),
        translate_deadline_s=deadline_s,
        intent_bindings=tuple(flows.get("intent", [])),
        outcome_bindings=outcomes,
    )


__all__ = ["ActAction", "ActSettings", "ConfigurationError", "Method", "Retry", "check_settings", "names"]
