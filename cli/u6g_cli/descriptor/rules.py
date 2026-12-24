"""The validity rules of a descriptor ([FW] 3.5.18), in its thirteen groups, checked on the descriptor with
the catalog entries it refers to and, for its signature, the publisher's keys.

Each rule has an identity (its group's prefix and a number), the clause of [FW] it comes from, and a check
that yields every violation it finds, each at the JSON Pointer of the node at fault. The vocabularies the
schema leaves open (authority modes, operating modes, techniques, bindings) are those the clauses name,
written as the descriptor writes them."""

import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

from u6g.cond import Declared, check, parse
from u6g.runtime.config import duration_seconds
from u6g_catalog.build import parse_ref

from u6g_cli.descriptor.catalog import CatalogView, is_reference
from u6g_cli.descriptor.document import escape, pointer
from u6g_cli.descriptor.integrity import IntegrityError, TrustStore, verify

CAPABILITIES = ("ms", "ae", "de", "act")
SUPPORTED_VERSIONS = ("3.0",)
INTER_DOMAIN = "inter-domain"
"""The domain of a global agent's scope: the inter-domain level of the management hierarchy."""

AUTHORITY = {"autoExecute": 3, "guardedAutoExecute": 2, "humanApproval": 1, "advisory": 1}
"""Each authority mode and the ceiling it permits ([FW] 3.4.7): 3 the closed loop with full authority, 2 with
reduced authority, 1 advisory."""
REDUCED = 2

TRIGGERS = {
    "continuous": {"periodic"},
    "eventDriven": {"onEvent", "onInput"},
    "scheduled": {"scheduled"},
    "onDemand": {"onRequest"},
}
"""The triggers of the entry capability that agree with each operating mode ([FW] 3.5.11)."""

TECHNIQUES = {
    "deterministic",
    "optimization",
    "classicalMl",
    "reinforcementLearning",
    "generative",
    "digitalTwin",
}
ADMISSIBLE = {
    "ms": {"deterministic", "optimization", "classicalMl", "generative"},
    "ae": TECHNIQUES,
    "de": TECHNIQUES,
    "act": {"deterministic"},
}
"""The techniques admissible in each capability ([FW] 3.4.6); only deterministic logic translates intents in
the Actuator ([FW] 3.5.18, mediation and actuation)."""

BUDGETS = {"realTime": (0.0, 0.010), "nearRealTime": (0.010, 1.0), "nonRealTime": (1.0, float("inf"))}
"""The loop budget of each latency class, from the lower bound to below the upper ([FW] 3.8.1); offline has
none."""

BINDINGS = {
    "observation": {"localRuntime", "dataContinuum"},
    "insight": {"localRuntime", "direct", "dataContinuum"},
    "intent": {"localRuntime", "direct"},
    "outcome": {"localRuntime", "direct"},
}
"""The bindings each flow may permit ([FW] 3.5.10): the management bus of [FW] is the direct binding within a
domain of the specification."""

FAILURE = {
    "ms": ("sourceLoss", "stalenessThreshold", "partialScope", "healthCadence"),
    "ae": ("staleInput", "minInputCoverage", "outsideValidity", "modelUnavailable", "drift"),
    "de": (
        "lowConfidence",
        "degradedEvidence",
        "unavailableInsight",
        "unresolvedConflict",
        "failedActuation",
    ),
    "act": ("retry", "unresolved", "unverified", "terminal", "escalation"),
}
"""The responses a complete failure policy declares for each capability ([FW] 3.5.14)."""

VERIFICATION = {"msObservation", "controllerQuery", "unverifiable"}
TIMINGS = {"inTransaction", "deferred"}
AUTHORIZATIONS = {"mediation", "envelope", "policy"}
TENANTS = {"verticalTenant", "endUser"}
GLOBAL_BINDING = "platform/binding/idmo-delegation"
SERVICE_KINDS = ("subscription", "controllerBinding", "modelEndpoint", "platformService")
"""The four kinds of service of an agent's tree ([FW] 3.5.20)."""
MODEL_ENDPOINT = "modelEndpoint"
EMBEDDED = "embedded"
"""The serving of a model the logic loads itself."""
"""The IDMO's delegation interface, the controller binding of a global agent's Actuator."""
DELEGATION_ACTIONS = "platform/action/delegation-"
NAME = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")


# Reading the descriptor without trusting its shape


def get(value: Any, *path: str | int) -> Any:
    for step in path:
        if isinstance(step, int) and isinstance(value, list) and -len(value) <= step < len(value):
            value = value[step]
        elif isinstance(step, str) and isinstance(value, dict):
            value = value.get(step)
        else:
            return None
    return value


def items(value: Any, *path: str | int) -> list[Any]:
    found = get(value, *path)
    return found if isinstance(found, list) else []


def mapping(value: Any, *path: str | int) -> dict[str, Any]:
    found = get(value, *path)
    return found if isinstance(found, dict) else {}


def ref_id(ref: Any) -> str | None:
    parsed = parse_ref(ref) if isinstance(ref, str) else None
    return None if parsed is None else parsed[0]


def short(ref: Any) -> str | None:
    """A catalog entry's name: the last segment of its identity, as conditions and windows name it."""
    found = ref_id(ref)
    return None if found is None else found.rsplit("/", 1)[-1]


def seconds(text: Any) -> float | None:
    try:
        return duration_seconds(text) if isinstance(text, str) else None
    except ValueError:
        return None


@dataclass(frozen=True)
class Rule:
    id: str
    group: str
    name: str
    text: str
    clause: str


@dataclass(frozen=True)
class Violation:
    rule: Rule
    pointer: str
    message: str


def mode_of(descriptor: Any, capability: str) -> str:
    """A capability's mode in the descriptor's tuple, none where it declares none."""
    found = get(descriptor, "tuple", capability, "mode")
    return found if isinstance(found, str) else "none"


def composition_of(descriptor: Any) -> str | None:
    """The composition class of the descriptor's capability modes ([FW] 3.3.6), None where they form none: the
    lint's rules and admission's classification both take it from here."""
    modes = {c: mode_of(descriptor, c) for c in CAPABILITIES}
    ms, ae, de, act = (modes[c] != "none" for c in CAPABILITIES)
    own = {c: m in ("full", "partial") for c, m in modes.items()}
    if de and act and (ms or ae):
        return "closedLoop"
    if de and not act and (ms or ae):
        return "openLoop"
    if own["ae"] and not de and not act:
        return "analytics"
    if own["ms"] and not (ae or de or act):
        return "observation"
    if own["act"] and not (ms or ae or de):
        return "actuationService"
    return None


@dataclass(frozen=True)
class Context:
    descriptor: dict[str, Any]
    catalog: CatalogView
    trust: TrustStore | None

    def mode(self, capability: str) -> str:
        return mode_of(self.descriptor, capability)

    def present(self, capability: str) -> bool:
        return self.mode(capability) != "none"

    def own(self, capability: str) -> bool:
        return self.mode(capability) in ("full", "partial")

    @property
    def composition(self) -> str | None:
        """The composition class of the modes ([FW] 3.3.6), None where they form none."""
        return composition_of(self.descriptor)

    @property
    def global_agent(self) -> bool:
        return self.descriptor.get("kind") == "GlobalAgentDescriptor"

    def metrics(self) -> dict[str, str]:
        """The observation scope's metrics by name."""
        found = {}
        for ref in items(self.descriptor, "scope", "observation", "metrics"):
            name = short(ref)
            if name is not None:
                found[name] = ref
        return found

    def actions(self) -> list[tuple[int, dict[str, Any]]]:
        return [(i, a) for i, a in enumerate(items(self.descriptor, "actionSpace")) if isinstance(a, dict)]

    def action_types(self) -> set[str]:
        return {str(a.get("actionType")) for _, a in self.actions() if isinstance(a.get("actionType"), str)}


Check = Callable[[Context], Iterator[tuple[str, str]]]
RULES: dict[str, tuple[Rule, Check]] = {}
GROUPS = {
    "STR": "structure",
    "CMP": "composition",
    "BEH": "declared behavior",
    "CON": "clean contracts",
    "ACS": "actions and scopes",
    "CND": "conditions",
    "TIM": "timing",
    "MED": "mediation and actuation",
    "TEC": "techniques and models",
    "EXT": "extensions, bindings and references",
    "INT": "integrity",
    "GLB": "global agents",
    "TMA": "tenancy, metrics and authority",
}


def rule(rule_id: str, name: str, text: str, clause: str) -> Callable[[Check], Check]:
    def register(check_: Check) -> Check:
        RULES[rule_id] = (Rule(rule_id, GROUPS[rule_id[:3]], name, text, clause), check_)
        return check_

    return register


# Structure


@rule(
    "STR-01",
    "supported-version",
    "The descriptor follows a supported version of the descriptor structure.",
    "[FW] 3.5.18, 3.5.19",
)
def _version(c: Context) -> Iterator[tuple[str, str]]:
    version = c.descriptor.get("descriptorVersion")
    if version not in SUPPORTED_VERSIONS:
        yield (
            pointer("descriptorVersion"),
            f"the structure {version!r} is not one of {list(SUPPORTED_VERSIONS)}",
        )


@rule(
    "STR-02",
    "global-kind",
    "A global agent descriptor exactly when the primary domain is the inter-domain level.",
    "[FW] 3.5.18, 3.4.2",
)
def _global_kind(c: Context) -> Iterator[tuple[str, str]]:
    inter = get(c.descriptor, "scope", "domain") == INTER_DOMAIN
    if c.global_agent != inter:
        kind = c.descriptor.get("kind")
        yield pointer("kind"), f"a {kind} with the primary domain {get(c.descriptor, 'scope', 'domain')!r}"


# Composition


@rule("CMP-01", "composition-class", "The capability modes form a composition class.", "[FW] 3.3.5, 3.3.6")
def _composition(c: Context) -> Iterator[tuple[str, str]]:
    if c.composition is None:
        modes = {cap: c.mode(cap) for cap in CAPABILITIES}
        yield pointer("tuple"), f"the modes {modes} form no composition class"


@rule(
    "CMP-02",
    "partial-subset",
    "Every partial capability lists a subset within the declared scope, insight types or action space.",
    "[FW] 3.3.5",
)
def _partial(c: Context) -> Iterator[tuple[str, str]]:
    allowed = {
        "ms": set(items(c.descriptor, "scope", "observation", "metrics"))
        | set(items(c.descriptor, "scope", "observation", "objectClasses")),
        "ae": {get(t, "type") for t in items(c.descriptor, "functions", "ae", "insightTypes")},
        "de": c.action_types(),
        "act": c.action_types(),
    }
    for cap in CAPABILITIES:
        subset = get(c.descriptor, "tuple", cap, "subset")
        if c.mode(cap) == "partial":
            if not isinstance(subset, list) or not subset:
                yield pointer("tuple", cap), "a partial capability lists its subset"
                continue
            for i, member in enumerate(subset):
                if member not in allowed[cap]:
                    yield pointer("tuple", cap, "subset", i), f"{member} lies outside what the agent declares"
        elif subset is not None:
            yield pointer("tuple", cap, "subset"), f"a {c.mode(cap)} capability lists no subset"


@rule(
    "CMP-03",
    "delegation-complete",
    "Every delegated capability names its provider and its pinned interface; a full or absent capability "
    "names none.",
    "[FW] 3.5.5",
)
def _delegation(c: Context) -> Iterator[tuple[str, str]]:
    for cap in CAPABILITIES:
        provider = get(c.descriptor, "tuple", cap, "provider")
        mode = c.mode(cap)
        if mode == "delegated":
            if not isinstance(provider, dict):
                yield pointer("tuple", cap), "a delegated capability names its provider"
            elif not get(provider, "accepted"):
                yield (
                    pointer("tuple", cap, "provider"),
                    "a delegation names the range of provider versions it accepts",
                )
        elif mode in ("full", "none") and provider is not None:
            yield pointer("tuple", cap, "provider"), f"a {mode} capability names no provider"


@rule(
    "CMP-04",
    "delegation-domain",
    "Delegations of the Monitoring System and the Actuator stay within the domain.",
    "[FW] 3.3.5",
)
def _crossing(c: Context) -> Iterator[tuple[str, str]]:
    domain = get(c.descriptor, "scope", "domain")
    for cap in ("ms", "act"):
        ref = get(c.descriptor, "tuple", cap, "provider", "ref")
        if isinstance(ref, str) and "://" in ref:
            provider_domain = ref.split("://", 1)[1].split("/", 1)[0]
            if provider_domain != domain:
                yield (
                    pointer("tuple", cap, "provider", "ref"),
                    f"a provider of the {cap} in the domain {provider_domain!r}",
                )


# Declared behavior


@rule(
    "BEH-01",
    "functions-declared",
    "Every capability the agent performs has its function declared.",
    "[FW] 3.5.9, 3.3.5",
)
def _functions(c: Context) -> Iterator[tuple[str, str]]:
    for cap in CAPABILITIES:
        if c.own(cap) and not mapping(c.descriptor, "functions", cap):
            yield pointer("functions"), f"the {cap}, performed {c.mode(cap)}, declares no function"


@rule(
    "BEH-02",
    "failure-policy-complete",
    "A complete failure policy is declared for every capability present.",
    "[FW] 3.5.14",
)
def _failure(c: Context) -> Iterator[tuple[str, str]]:
    for cap in CAPABILITIES:
        if not c.present(cap):
            continue
        declared = mapping(c.descriptor, "failurePolicy", cap)
        missing = [name for name in FAILURE[cap] if name not in declared]
        if missing:
            yield (
                pointer("failurePolicy", cap),
                f"the failure policy of the {cap} declares no {', '.join(missing)}",
            )


@rule(
    "BEH-03",
    "safe-intent",
    "A safe intent is declared where one is selected, of an action type of the action space.",
    "[FW] 3.5.14",
)
def _safe_intent(c: Context) -> Iterator[tuple[str, str]]:
    policy = mapping(c.descriptor, "failurePolicy", "de")
    selected = [k for k, v in policy.items() if v == "safeIntent"]
    safe = policy.get("safeIntent")
    if selected and not isinstance(safe, dict):
        yield (
            pointer("failurePolicy", "de"),
            f"{', '.join(selected)} selects the safe intent, which is not declared",
        )
    if isinstance(safe, dict) and safe.get("actionType") not in c.action_types():
        yield (
            pointer("failurePolicy", "de", "safeIntent", "actionType"),
            "the safe intent's action type is not in the action space",
        )


@rule(
    "BEH-04",
    "objectives",
    "Closed-loop and open-loop agents declare at least one objective, each resolving in the catalog as an "
    "objective KPI.",
    "[FW] 3.5.6, 3.5.18",
)
def _objectives(c: Context) -> Iterator[tuple[str, str]]:
    objectives = items(c.descriptor, "objectives")
    if c.composition in ("closedLoop", "openLoop") and not objectives:
        yield pointer("objectives"), f"a {c.composition} agent declares an objective"
    for i, objective in enumerate(objectives):
        kpi = get(objective, "kpi")
        if c.catalog.kind(kpi) != "ObjectiveKpi":
            yield pointer("objectives", i, "kpi"), f"{kpi} is no objective KPI of the catalog"


@rule(
    "BEH-05",
    "reason-codes",
    "The Decision Engine's reason codes are decision codes of the catalog.",
    "[FW] 3.5.9, 3.6",
)
def _reason_codes(c: Context) -> Iterator[tuple[str, str]]:
    for i, code in enumerate(items(c.descriptor, "functions", "de", "reasonCodes")):
        entry = c.catalog.code(str(code))
        if entry is None or entry.get("category") != "decision":
            yield pointer("functions", "de", "reasonCodes", i), f"{code} is no decision code of the catalog"


# Clean contracts


@rule(
    "CON-01",
    "observation-measurements",
    "The observation contract carries measurements only.",
    "[FW] 3.5.18, 3.5.9",
)
def _observation_contract(c: Context) -> Iterator[tuple[str, str]]:
    if not c.own("ms"):
        return
    ref = get(c.descriptor, "functions", "ms", "contract")
    entry = c.catalog.get(ref)
    at = pointer("functions", "ms", "contract")
    if entry is None or entry.get("kind") != "ServiceContract" or entry.get("flow") != "observation":
        yield at, f"{ref} is no observation contract of the catalog"
        return
    for carried in entry.get("carries") or []:
        if c.catalog.kind(str(carried)) != "Metric":
            yield at, f"the contract carries {carried}, which is no measurement"


ACTION_CONTENT = re.compile(
    r"^(action|actionType|intent|parameters|command|commands|config_rules|resource_key)$"
)


def _properties(schema: Any) -> Iterator[str]:
    if isinstance(schema, dict):
        for name, sub in (schema.get("properties") or {}).items():
            yield str(name)
            yield from _properties(sub)
        for key in ("items", "additionalProperties"):
            yield from _properties(schema.get(key))
        for key in ("allOf", "anyOf", "oneOf"):
            for sub in schema.get(key) or []:
                yield from _properties(sub)


@rule("CON-02", "insight-no-action", "Insight schemas carry no action content.", "[FW] 3.5.18")
def _insight_schemas(c: Context) -> Iterator[tuple[str, str]]:
    for i, spec in enumerate(items(c.descriptor, "functions", "ae", "insightTypes")):
        ref = get(spec, "schema")
        entry = c.catalog.get(ref)
        at = pointer("functions", "ae", "insightTypes", i, "schema")
        if entry is None or entry.get("kind") != "InsightType":
            yield at, f"{ref} is no insight type of the catalog"
            continue
        found = sorted({p for p in _properties(entry.get("payload")) if ACTION_CONTENT.match(p)})
        if found:
            yield at, f"the insight type's payload carries action content: {', '.join(found)}"


@rule(
    "CON-03", "intent-no-commands", "The intent schema carries no controller commands.", "[FW] 3.5.18, 3.5.8"
)
def _intent_schema(c: Context) -> Iterator[tuple[str, str]]:
    for i, action in c.actions():
        entry = c.catalog.get(action.get("actionType"))
        if entry is None:
            continue
        found = sorted(
            {
                p
                for p in _properties(entry.get("parameters"))
                if p in ("config_rules", "resource_key", "command")
            }
        )
        if found:
            yield (
                pointer("actionSpace", i, "actionType"),
                f"the action type's parameters carry controller commands: {', '.join(found)}",
            )


# Actions and scopes


@rule(
    "ACS-01",
    "action-attributes",
    "Every action type is an action type of the catalog, appears once and declares every mandatory attribute"
    " in its form.",
    "[FW] 3.5.8",
)
def _action_attributes(c: Context) -> Iterator[tuple[str, str]]:
    seen: set[str] = set()
    for i, action in c.actions():
        ref = action.get("actionType")
        entry = c.catalog.get(ref)
        if entry is None or entry.get("kind") != "ActionType":
            yield pointer("actionSpace", i, "actionType"), f"{ref} is no action type of the catalog"
            continue
        if ref in seen:
            yield pointer("actionSpace", i, "actionType"), f"{ref} appears more than once"
        seen.add(str(ref))
        verification = mapping(action, "verification")
        if verification.get("method") not in VERIFICATION:
            yield (
                pointer("actionSpace", i, "verification", "method"),
                f"the verification method is one of {sorted(VERIFICATION)}",
            )
        if verification.get("timing") not in TIMINGS:
            yield (
                pointer("actionSpace", i, "verification", "timing"),
                f"the verification timing is one of {sorted(TIMINGS)}",
            )
        if action.get("authorization") not in AUTHORIZATIONS:
            yield (
                pointer("actionSpace", i, "authorization"),
                f"the authorization path is one of {sorted(AUTHORIZATIONS)}",
            )
        known = set(mapping(entry, "parameters", "properties"))
        for name, bound in mapping(action, "bounds").items():
            if known and name not in known:
                yield pointer("actionSpace", i, "bounds", name), f"the action type has no parameter {name}"
            elif not isinstance(bound, dict) or not ({"enum"} <= set(bound) or {"min", "max"} <= set(bound)):
                yield (
                    pointer("actionSpace", i, "bounds", name),
                    "a bound is a minimum and a maximum, or an enumeration",
                )


@rule(
    "ACS-02", "within-control-scope", "Every action type lies within the control scope.", "[FW] 3.5.8, 3.5.18"
)
def _within_control(c: Context) -> Iterator[tuple[str, str]]:
    classes = set(items(c.descriptor, "scope", "control", "objectClasses"))
    parameters = set(items(c.descriptor, "scope", "control", "parameters"))
    for i, action in c.actions():
        target = get(action, "targets", "objectClass")
        if target not in classes:
            yield (
                pointer("actionSpace", i, "targets", "objectClass"),
                f"{target} is no object class of the control scope",
            )
        entry = c.catalog.get(action.get("actionType"))
        for changed in get(entry, "targets", "parameters") or []:
            if f"catalog://{changed}" not in parameters and changed not in parameters:
                yield (
                    pointer("actionSpace", i, "actionType"),
                    f"the action type changes {changed}, outside the control scope",
                )


@rule(
    "ACS-03",
    "control-within-observation",
    "The control scope lies within the observation-justified scope.",
    "[FW] 3.5.7, 3.5.18",
)
def _control_observed(c: Context) -> Iterator[tuple[str, str]]:
    observed = set(items(c.descriptor, "scope", "observation", "objectClasses"))
    for i, object_class in enumerate(items(c.descriptor, "scope", "control", "objectClasses")):
        if object_class not in observed:
            yield (
                pointer("scope", "control", "objectClasses", i),
                f"{object_class} is controlled without being observed",
            )


@rule(
    "ACS-04",
    "action-space-needs-actuator",
    "An action space belongs to an agent with a Decision Engine; an Actuator acts on an action space.",
    "[FW] 3.5.8, 3.3.6",
)
def _action_space(c: Context) -> Iterator[tuple[str, str]]:
    if c.actions() and not c.present("de") and not c.present("act"):
        yield pointer("actionSpace"), "an action space with neither Decision Engine nor Actuator"
    if c.present("act") and not c.actions():
        yield pointer("tuple", "act"), "an Actuator with an empty action space"


# Conditions


def _declared(c: Context) -> Declared:
    features: set[str] = set()
    for hook in items(c.descriptor, "modelHooks"):
        if isinstance(get(hook, "featureSet"), dict):
            features |= {str(f) for f in _condition_names(get(hook, "validity"), "feature")}
    return Declared(
        metric=frozenset(c.metrics()),
        feature=frozenset(features),
        param=frozenset(mapping(c.descriptor, "functions", "de", "parameters")),
        attribute=frozenset(
            n for n in (short(p) for p in items(c.descriptor, "scope", "control", "parameters")) if n
        ),
    )


def _condition_names(node: Any, kind: str) -> Iterator[str]:
    if isinstance(node, dict):
        if isinstance(node.get(kind), str):
            yield node[kind]
        for value in node.values():
            yield from _condition_names(value, kind)
    elif isinstance(node, list):
        for value in node:
            yield from _condition_names(value, kind)


def _conditions(c: Context) -> Iterator[tuple[str, Any]]:
    for i, action in c.actions():
        for j, condition in enumerate(items(action, "preconditions")):
            yield pointer("actionSpace", i, "preconditions", j), condition
    for i, condition in enumerate(items(c.descriptor, "functions", "de", "constraints")):
        yield pointer("functions", "de", "constraints", i), condition
    for i, hook in enumerate(items(c.descriptor, "modelHooks")):
        if get(hook, "validity") is not None:
            yield pointer("modelHooks", i, "validity"), get(hook, "validity")


@rule(
    "CND-01",
    "condition-structure",
    "Every condition follows the fixed structure, names only operands declared in the descriptor and stays "
    "within the permitted depth.",
    "[FW] 3.5.18",
)
def _condition_rules(c: Context) -> Iterator[tuple[str, str]]:
    declared = _declared(c)
    for at, raw in _conditions(c):
        try:
            condition = parse(raw)
        except Exception as err:  # the schema's message, whatever the model raises
            yield at, f"not a condition: {str(err).splitlines()[0]}"
            continue
        for violation in check(condition, declared):
            yield at + violation.pointer, violation.message


# Timing


@rule(
    "TIM-01",
    "loop-budget",
    "The loop budget lies within the range of the declared class.",
    "[FW] 3.8.1, 3.5.11",
)
def _budget(c: Context) -> Iterator[tuple[str, str]]:
    latency = get(c.descriptor, "operations", "latencyClass")
    budget = seconds(get(c.descriptor, "operations", "loopBudget"))
    if latency in BUDGETS and budget is not None:
        low, high = BUDGETS[latency]
        if not low <= budget < high:
            yield (
                pointer("operations", "loopBudget"),
                f"a budget of {budget:g} s is outside the {latency} class, from {low:g} s to below {high:g} "
                f"s",
            )


@rule(
    "TIM-02",
    "offline-no-actuation",
    "An offline agent has no action space and no Actuator.",
    "[FW] 3.8.1, 3.5.18",
)
def _offline(c: Context) -> Iterator[tuple[str, str]]:
    if get(c.descriptor, "operations", "latencyClass") == "offline" and (c.actions() or c.present("act")):
        yield pointer("operations", "latencyClass"), "an offline agent with an action space or an Actuator"


@rule(
    "TIM-03",
    "deployment-and-latency",
    "Every capability present has a deployment entry and a declared latency.",
    "[FW] 3.5.11, 3.5.12",
)
def _deployment(c: Context) -> Iterator[tuple[str, str]]:
    for cap in CAPABILITIES:
        if not c.own(cap):
            continue
        if not mapping(c.descriptor, "deployment", cap):
            yield pointer("deployment"), f"the {cap} has no deployment entry"
        if seconds(get(c.descriptor, "operations", "capabilityLatencyP99", cap)) is None:
            yield pointer("operations", "capabilityLatencyP99"), f"the {cap} declares no latency"


@rule(
    "TIM-04",
    "entry-trigger",
    "The trigger of the entry capability agrees with the operating mode.",
    "[FW] 3.5.11",
)
def _entry_trigger(c: Context) -> Iterator[tuple[str, str]]:
    mode = get(c.descriptor, "operations", "mode")
    if mode not in TRIGGERS:
        yield pointer("operations", "mode"), f"the operating mode is one of {sorted(TRIGGERS)}"
        return
    entry = next((cap for cap in ("ms", "ae", "de") if c.own(cap)), None)
    if entry is None:
        return
    trigger = get(c.descriptor, "functions", entry, "trigger")
    if trigger not in TRIGGERS[mode]:
        yield (
            pointer("functions", entry, "trigger"),
            f"the operating mode is {mode}; the entry capability, the {entry}, is triggered {trigger}",
        )


@rule(
    "TIM-05",
    "class-conditions",
    "The actions of an agent meet the conditions of its latency class.",
    "[FW] 3.8.1, 3.8.3",
)
def _class_conditions(c: Context) -> Iterator[tuple[str, str]]:
    latency = get(c.descriptor, "operations", "latencyClass")
    for i, action in c.actions():
        timing = get(action, "verification", "timing")
        method = get(action, "verification", "method")
        if latency == "realTime":
            if action.get("authorization") not in ("envelope", "policy"):
                yield (
                    pointer("actionSpace", i, "authorization"),
                    "a real-time action is covered by an envelope or a distributed policy",
                )
            if timing != "deferred":
                yield (
                    pointer("actionSpace", i, "verification", "timing"),
                    "a real-time action's verification is deferred",
                )
        if latency == "nonRealTime" and method != "unverifiable" and timing != "inTransaction":
            yield (
                pointer("actionSpace", i, "verification", "timing"),
                "a non-real-time action is verified within the transaction",
            )


# Mediation and actuation


@rule(
    "MED-01",
    "envelope-path",
    "Every action type on the envelope path is covered by the requested envelopes.",
    "[FW] 3.5.13, 3.9.2",
)
def _envelopes(c: Context) -> Iterator[tuple[str, str]]:
    requested = {get(e, "actionType") for e in items(c.descriptor, "policies", "requestedEnvelopes")}
    for i, action in c.actions():
        if action.get("authorization") == "envelope" and action.get("actionType") not in requested:
            yield (
                pointer("actionSpace", i, "authorization"),
                f"{action.get('actionType')} is on the envelope path without a requested envelope",
            )


@rule(
    "MED-02",
    "retry-idempotent",
    "A direct retry is declared only for idempotent action types.",
    "[FW] 3.5.14, 3.5.18",
)
def _retry(c: Context) -> Iterator[tuple[str, str]]:
    attempts = get(c.descriptor, "failurePolicy", "act", "retry", "maxAttempts")
    if isinstance(attempts, int) and attempts > 1:
        for i, action in c.actions():
            if action.get("idempotent") is not True:
                yield (
                    pointer("actionSpace", i, "idempotent"),
                    f"{action.get('actionType')} is retried directly and not idempotent",
                )


@rule("MED-03", "actuator-deterministic", "The Actuator's technique is deterministic.", "[FW] 3.4.6, 3.5.18")
def _actuator(c: Context) -> Iterator[tuple[str, str]]:
    technique = get(c.descriptor, "functions", "act", "technique")
    if c.own("act") and technique != "deterministic":
        yield pointer("functions", "act", "technique"), f"an Actuator translating with {technique}"


@rule(
    "MED-04",
    "authority-mode",
    "Only closed-loop agents declare an authority mode above advisory.",
    "[FW] 3.4.7",
)
def _authority_mode(c: Context) -> Iterator[tuple[str, str]]:
    mode = get(c.descriptor, "policies", "authorityMode")
    if mode not in AUTHORITY:
        yield pointer("policies", "authorityMode"), f"the authority mode is one of {sorted(AUTHORITY)}"
    elif c.composition != "closedLoop" and AUTHORITY[mode] > 1:
        yield pointer("policies", "authorityMode"), f"a {c.composition} agent declares {mode}"


# Techniques and models


@rule(
    "TEC-01",
    "technique-admissible",
    "Each capability's technique is admissible in that capability.",
    "[FW] 3.4.6",
)
def _technique(c: Context) -> Iterator[tuple[str, str]]:
    for cap in CAPABILITIES:
        technique = get(c.descriptor, "functions", cap, "technique")
        if technique is not None and technique not in ADMISSIBLE[cap]:
            yield pointer("functions", cap, "technique"), f"{technique} is not admissible in the {cap}"


@rule(
    "TEC-02",
    "generative-tools",
    "A generative Decision Engine declares only read-only tools that resolve in the catalog.",
    "[FW] 3.4.6, 3.5.18",
)
def _tools(c: Context) -> Iterator[tuple[str, str]]:
    tools = items(c.descriptor, "functions", "de", "tools")
    generative = get(c.descriptor, "functions", "de", "technique") == "generative"
    for i, tool in enumerate(tools):
        entry = c.catalog.get(tool)
        if not generative:
            yield pointer("functions", "de", "tools", i), "only a generative Decision Engine declares tools"
        elif entry is None or entry.get("readOnly") is not True:
            yield pointer("functions", "de", "tools", i), f"{tool} is no read-only entry of the catalog"


@rule(
    "TEC-03",
    "models-pinned",
    "Every model is pinned by version and digest, and every model the Analytics Engine names has its hook.",
    "[FW] 3.5.15, 3.5.18",
)
def _models(c: Context) -> Iterator[tuple[str, str]]:
    hooks = {get(h, "id"): h for h in items(c.descriptor, "modelHooks")}
    for i, name in enumerate(items(c.descriptor, "functions", "ae", "models")):
        if name not in hooks:
            yield pointer("functions", "ae", "models", i), f"the model {name} has no model hook"
    for i, hook in enumerate(items(c.descriptor, "modelHooks")):
        digest = get(hook, "digest")
        if not get(hook, "version") or not (
            isinstance(digest, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", digest)
        ):
            yield pointer("modelHooks", i), "a model is pinned by its version and its SHA-256 digest"


@rule(
    "TEC-04",
    "model-endpoints",
    "Each service of the tree is of the four kinds, and every model served at an endpoint has its model "
    "endpoint in the tree, the Analytics Engine's, naming its hook.",
    "[FW] 3.5.15, 3.5.20",
)
def _model_endpoints(c: Context) -> Iterator[tuple[str, str]]:
    hooks = items(c.descriptor, "modelHooks")
    served = {str(get(h, "id")) for h in hooks if get(h, "serving") not in (None, EMBEDDED)}
    named: dict[str, int] = {}
    for i, service in enumerate(items(c.descriptor, "serviceTree", "services")):
        kind, at = get(service, "kind"), pointer("serviceTree", "services", i)
        hook = get(service, "hook")
        if kind not in SERVICE_KINDS:
            yield at, f"{kind} is none of the kinds of service: {', '.join(SERVICE_KINDS)}"
        elif kind != MODEL_ENDPOINT:
            if hook is not None:
                yield at, f"a service of the kind {kind} names no model hook"
        elif get(service, "capability") != "ae":
            yield at, "a model endpoint is a service of the Analytics Engine"
        elif hook not in served:
            yield at, f"the model endpoint names {hook}, which is no model hook served at an endpoint"
        elif hook in named:
            yield at, f"the model hook {hook} has its model endpoint already"
        else:
            named[str(hook)] = i
    for i, hook in enumerate(hooks):
        name = str(get(hook, "id"))
        if name in served and name not in named:
            yield pointer("modelHooks", i), f"the model hook {name} has no model endpoint in the tree"


# Extensions, bindings and references


@rule(
    "EXT-01",
    "permitted-bindings",
    "The permitted bindings of every flow lie within those allowed for its kind.",
    "[FW] 3.5.10",
)
def _bindings(c: Context) -> Iterator[tuple[str, str]]:
    for i, flow in enumerate(items(c.descriptor, "interfaces", "flows")):
        allowed = BINDINGS.get(str(get(flow, "kind")), set())
        for j, binding in enumerate(items(flow, "permitted")):
            if binding not in allowed:
                yield (
                    pointer("interfaces", "flows", i, "permitted", j),
                    f"an {get(flow, 'kind')} flow is bound {binding}, of {sorted(allowed)}",
                )


def references(value: Any, at: str = "") -> Iterator[tuple[str, str]]:
    """Every catalog reference of a descriptor, with its JSON Pointer."""
    if isinstance(value, dict):
        for key, child in value.items():
            yield from references(child, f"{at}/{escape(str(key))}")
    elif isinstance(value, list):
        for index, child in enumerate(value):
            yield from references(child, f"{at}/{index}")
    elif is_reference(value):
        yield at, value


@rule(
    "EXT-02",
    "references-resolve",
    "Every reference to the catalog resolves to an existing entry version.",
    "[FW] 3.5.17, 3.5.18",
)
def _resolve(c: Context) -> Iterator[tuple[str, str]]:
    for at, ref in references(c.descriptor):
        if c.catalog.get(ref) is None:
            yield at, f"{ref} does not resolve in the catalog ({c.catalog.source})"


@rule(
    "EXT-03",
    "flows-consistent",
    "Every flow joins two capabilities the agent performs, and every exposed contract names a flow of the "
    "agent.",
    "[FW] 3.5.10",
)
def _flows(c: Context) -> Iterator[tuple[str, str]]:
    ids = set()
    for i, flow in enumerate(items(c.descriptor, "interfaces", "flows")):
        ids.add(get(flow, "id"))
        for end in ("from", "to"):
            if not c.present(str(get(flow, end))):
                yield (
                    pointer("interfaces", "flows", i, end),
                    f"the flow's {end}, the {get(flow, end)}, is absent",
                )
    for i, exposed in enumerate(items(c.descriptor, "interfaces", "exposed")):
        if get(exposed, "flow") not in ids:
            yield (
                pointer("interfaces", "exposed", i, "flow"),
                f"{get(exposed, 'flow')} is no flow of the agent",
            )


# Integrity


@rule(
    "INT-01",
    "content-hash",
    "The content hash matches the canonical form and the signature verifies against the publisher's key.",
    "[FW] 3.5.16, 3.5.18",
)
def _integrity(c: Context) -> Iterator[tuple[str, str]]:
    if c.trust is None:
        yield (
            pointer("integrity", "signature"),
            "no trust store holds the publisher's keys to verify the signature",
        )
        return
    try:
        verify(c.descriptor, c.trust)
    except IntegrityError as err:
        where = "contentHash" if "content hash" in str(err) else "signature"
        yield pointer("integrity", where), str(err)


# Global agents


@rule(
    "GLB-01",
    "global-actuator",
    "A global agent's Actuator binds the IDMO's delegation interface and its action types operate on "
    "delegations.",
    "[FW] 3.4.2, 3.5.18",
)
def _global_actuator(c: Context) -> Iterator[tuple[str, str]]:
    if not c.global_agent:
        return
    binding = ref_id(get(c.descriptor, "functions", "act", "controllerBinding", "ref"))
    if c.present("act") and binding != GLOBAL_BINDING:
        yield (
            pointer("functions", "act", "controllerBinding", "ref"),
            f"a global agent's Actuator binds {binding}",
        )
    for i, action in c.actions():
        found = ref_id(action.get("actionType")) or ""
        if not found.startswith(DELEGATION_ACTIONS):
            yield pointer("actionSpace", i, "actionType"), f"{found} is no operation on delegations"


@rule(
    "GLB-02",
    "global-class",
    "A global agent is of class closed-loop, open-loop or analytics, non-real-time or offline.",
    "[FW] 3.3.6, 3.4.2",
)
def _global_class(c: Context) -> Iterator[tuple[str, str]]:
    if not c.global_agent:
        return
    if c.composition not in ("closedLoop", "openLoop", "analytics"):
        yield pointer("tuple"), f"a global agent of the class {c.composition}"
    latency = get(c.descriptor, "operations", "latencyClass")
    if latency not in ("nonRealTime", "offline"):
        yield pointer("operations", "latencyClass"), f"a global agent of the class {latency}"


# Tenancy, metrics and authority


@rule(
    "TMA-01",
    "tenant-selector",
    "An agent of a tenant or end user includes the tenant among its selectors.",
    "[FW] 3.5.16",
)
def _tenant(c: Context) -> Iterator[tuple[str, str]]:
    if get(c.descriptor, "ownership", "stakeholderRole") in TENANTS and "tenant" not in items(
        c.descriptor, "scope", "selectors"
    ):
        yield pointer("scope", "selectors"), "an agent of a tenant or an end user selects by tenant"


@rule(
    "TMA-02",
    "metric-scope-sources",
    "Every metric lies within the observation scope, with sources its catalog entry permits.",
    "[FW] 3.5.18, 3.6",
)
def _metric_sources(c: Context) -> Iterator[tuple[str, str]]:
    classes = set(items(c.descriptor, "scope", "observation", "objectClasses"))
    sources = {ref_id(get(s, "kind")) for s in items(c.descriptor, "functions", "ms", "sources")}
    for i, ref in enumerate(items(c.descriptor, "scope", "observation", "metrics")):
        entry = c.catalog.get(ref)
        at = pointer("scope", "observation", "metrics", i)
        if entry is None or entry.get("kind") != "Metric":
            yield at, f"{ref} is no metric of the catalog"
            continue
        if entry.get("objectClass") not in classes:
            yield (
                at,
                f"{ref} is of the object class {entry.get('objectClass')}, outside the observation scope",
            )
        permitted = {ref_id(s) for s in entry.get("sources") or []}
        if c.own("ms") and not permitted & sources:
            named = sorted(str(p) for p in permitted)
            yield at, f"no source of the agent provides {ref}: its catalog entry permits {named}"


@rule(
    "TMA-03",
    "interpretable-authority",
    "An agent whose decision logic is not declared interpretable has a ceiling no higher than the closed "
    "loop with reduced authority.",
    "[FW] 3.4.7, 3.5.18",
)
def _interpretable(c: Context) -> Iterator[tuple[str, str]]:
    mode = get(c.descriptor, "policies", "authorityMode")
    if (
        get(c.descriptor, "functions", "de", "interpretable") is not True
        and AUTHORITY.get(str(mode), 0) > REDUCED
    ):
        yield pointer("policies", "authorityMode"), f"{mode} with decision logic not declared interpretable"


__all__ = ["GROUPS", "RULES", "Context", "Rule", "Violation", "composition_of", "mode_of", "references"]
