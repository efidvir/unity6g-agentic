"""The Decision Engine runtime (specification Section 11): what the platform does around Decide.

- The input set holds the latest insight of each subject and type and the latest observation of each object
  and metric. The outcomes of the agent's intents wait for the next call; a feedback message holds its cycle.
- The pre-gate, in order (Section 11.2): the authority (unknown, or a state without decisions, refuses; the
  advisory state marks the cycle), the budget of each objective, the validity of each insight's model, and
  the declared responses to degraded evidence, an unavailable insight and low confidence: noAction refuses,
  safeIntent forms the declared safe intent itself, which the post-gate and mediation take like a proposal of
  the logic, and advisory marks the cycle.
- The post-gate checks each proposal in the order of Section 11.3 (u6g.de.checks) and suppresses at the first
  failure with its reason code; a suppressed proposal of the logic counts the conformance fault
  suppressedIntent. A proposal for an objective after a failed outcome takes a unit of its budget.
- The envelope carries the contract, the times, the objective, the input quality of the evidence named and
  the budget; the logic writes none of them.
- Mediation (Section 11.5) submits every intent until the screening basis is served, and fails closed: no
  path publishes an intent without a permitting verdict and its token. Defer submits again at retry_at;
  deny, a verdict of no kind, no answer in time or an unreachable fabric apply the declared response to an
  unresolved conflict; the refusals of identity, registration, generation and form drop the intent.
- In the advisory state, or under the advisory response, each intent goes to the approval service as a
  recommendation (Section 11.7); an approval forms it again with the approval reference, and it passes the
  checks of its content and mediation.
- At the activation gate (Section 15.4) the Decision Engine runs the model check and the conflict check: the
  fabric endpoint serving, and a dry-run submission for each action type of the action space, which the
  fabric decides without effect. It ends the two checks whose messages travel the loop. A message in the
  gate's trace while the copy is admittedNotActive is the gate's: an outcome is kept for the gate alone, out
  of the logic's feedback, the flags and the budgets; an input runs a cycle of the correlated dry run, the
  logic called as on any cycle and its proposals checked, the runtime forming a probe intent where they leave
  none or a declared response would decline the cycle, each intent submitted as a dry run and published, its
  verdict carrying no token, for the Actuator to check and translate with nothing submitted. The feedback
  check passes once the Actuator's synthetic outcome came, the dry run once every intent it published was
  answered with ACT-GATE."""

import asyncio
import copy
import json
import uuid
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any

import rfc8785
from google.protobuf.message import Message
from pydantic import ValidationError

from u6g.ae.quality import DEGRADING_FLAGS, input_quality
from u6g.authority import DECIDING_STATES, AuthorityView
from u6g.authority.v1 import authority_pb2
from u6g.common.v1 import common_pb2
from u6g.contracts import ExecutionFeedback, Insight, Intent, Observation, to_message
from u6g.de.checks import Checks, Failure, KnownState, StateSource, iso, ms
from u6g.de.proposal import Content, Proposal
from u6g.de.settings import Action, Settings, check_settings
from u6g.de.transport import (
    RESOLVER_TIMEOUT,
    Approvals,
    ApprovalsUnavailable,
    Fabric,
    FabricRefused,
    FabricUnavailable,
)
from u6g.fabric.token import AFTER_MEDIATION
from u6g.fabric.v1 import fabric_pb2
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.logic.v1 import logic_pb2
from u6g.names import CATALOG_SCHEME, bare_ref, catalog_identity
from u6g.runtime.actions import Parameter
from u6g.runtime.faults import Fault, FaultKind, FaultLog
from u6g.runtime.gate import GATE_OUTCOME, Ask, Found, GateChecks, GateTrace, model_check
from u6g.runtime.logic import Logic
from u6g.runtime.pipeline import (
    Admitted,
    AuthoritySource,
    Bindings,
    GateDecision,
    Output,
    StampContext,
    parameters_struct,
)
from u6g.state import StateStore, StoreUnavailable


class DecisionSituation(StrEnum):
    """What the runtime reports, beside the faults it counts."""

    AUTHORITY_UNKNOWN = "authorityUnknown"
    AUTHORITY_STATE = "authorityState"
    BUDGET_SPENT = "budgetSpent"
    MODEL_INVALID = "modelInvalid"
    DEGRADED_EVIDENCE = "degradedEvidence"
    UNAVAILABLE_INSIGHT = "unavailableInsight"
    LOW_CONFIDENCE = "lowConfidence"
    SUPPRESSED = "suppressed"
    """A proposal, a candidate or an intent formed again failed a check of the post-gate."""
    DEFERRED = "deferred"
    """The fabric deferred the intent to a later submission, within its validity."""
    UNRESOLVED_CONFLICT = "unresolvedConflict"
    MEDIATION_REFUSED = "mediationRefused"
    RECOMMENDATION = "recommendation"
    APPROVAL = "approval"


REASON_CODES: dict[str, str] = {
    DecisionSituation.AUTHORITY_UNKNOWN: "PRE-AUTHORITY-UNKNOWN",
    DecisionSituation.AUTHORITY_STATE: "PRE-AUTHORITY-STATE",
    DecisionSituation.BUDGET_SPENT: "PRE-BUDGET",
    DecisionSituation.MODEL_INVALID: "PRE-MODEL-INVALID",
    DecisionSituation.DEGRADED_EVIDENCE: "PRE-DEGRADED-EVIDENCE",
    DecisionSituation.UNAVAILABLE_INSIGHT: "PRE-UNAVAILABLE-INSIGHT",
    DecisionSituation.LOW_CONFIDENCE: "PRE-LOW-CONFIDENCE",
}
"""The reason code of each situation of the pre-gate."""

DROPPING_REFUSALS = frozenset({"GEN-STALE", "FAB-NOT-REGISTERED", "FAB-IDENTITY", "FAB-MALFORMED"})
"""Refusals of the fabric that drop the intent: no response to a conflict changes them."""
UNCOVERED = frozenset({"FAB-UNMAPPED", "FAB-SCOPE-EXCEEDED", "FAB-EXPIRED"})
"""The verdicts of a dry run that show the registration does not cover the intent: the action type mapped to
no control parameter, the targets beyond the registered scope, or an intent that expired before the fabric
decided."""
FAILED_OUTCOMES = frozenset({"rejected", "acknowledgedUnverified", "unresolved"})
"""The outcomes after which an intent for the same objective is a re-decision (Section 11.6)."""
VERIFIED = "acknowledgedVerified"

Schedule = Callable[[float, Callable[[], Awaitable[None]]], None]
"""Runs work after a delay in seconds: the submissions again of deferred intents."""


@dataclass(frozen=True)
class DecisionEvent:
    """A situation with what the runtime did about it: noAction, safeIntent, advisory, suppressed, defer,
    abandon, dropped, recommended, removed or objectiveUnachievable."""

    situation: str
    reason_code: str
    response: str
    detail: str = ""
    intent: str | None = None
    objective: str | None = None
    """The objective whose budget of re-decisions a situation of the budget names."""


@dataclass(frozen=True)
class _Formed:
    objective: str
    validity_s: float
    quality: Mapping[str, Any]
    used: int
    explanation: Mapping[str, Any] | None


@dataclass
class _Cycle:
    supplied: tuple[Insight | Observation, ...]
    now: datetime
    advisory: str | None
    """The reason code that sends the cycle's intents to approval as recommendations, or None."""
    formed_by_runtime: bool = False
    outputs: dict[int, _Formed] = field(default_factory=dict)
    dry_run: bool = False
    """A cycle of the activation gate's correlated dry run."""

    @property
    def supplied_ids(self) -> frozenset[str]:
        return frozenset(m.envelope.id for m in self.supplied)


@dataclass
class _GateLoop:
    """What the Decision Engine saw of one run of the activation gate: the inputs in its trace, why a declared
    response would have declined a cycle, the intents of its dry run with the fabric's answers, and the
    outcomes that came back, by intent."""

    trace_id: str | None
    inputs: list[str] = field(default_factory=list)
    declined: list[str] = field(default_factory=list)
    intents: dict[str, dict[str, Any]] = field(default_factory=dict)
    outcomes: dict[str, dict[str, Any]] = field(default_factory=dict)


@dataclass(frozen=True)
class _Waiting:
    """An intent the runtime holds: deferred until its next submission, or recommended until its approval."""

    document: Mapping[str, Any]
    traceparent: str
    approved: bool
    attempt: int
    fallback: bool
    """Whether the safe intent may still answer an unresolved conflict: not for a safe intent itself."""
    reason: str = ""


def _view(authority: Any) -> AuthorityView:
    if isinstance(authority, AuthorityView):
        return authority
    return AuthorityView(snapshot=None, unknown="no copy of the authority")


def _subject(message: Insight | Observation) -> str:
    return str(message.subject if isinstance(message, Insight) else message.object)


def _until(document: Mapping[str, Any]) -> datetime:
    return datetime.fromisoformat(str(document["envelope"]["validUntil"])).astimezone(UTC)


def _schedule_on_loop(tasks: set["asyncio.Task[None]"]) -> Schedule:
    def schedule(delay: float, work: Callable[[], Awaitable[None]]) -> None:
        loop = asyncio.get_running_loop()

        def start() -> None:
            task: asyncio.Task[None] = loop.create_task(_run(work))
            tasks.add(task)
            task.add_done_callback(tasks.discard)

        loop.call_later(max(0.0, delay), start)

    return schedule


async def _run(work: Callable[[], Awaitable[None]]) -> None:
    await work()


class DecisionRuntime:
    """The pre-gate, post-gate, envelope fields, failure behavior and mediation stage of a Decision Engine,
    for the capability pipeline of work item 1.1: pre_gate, post_gate, envelope, failure_policy and
    mediation."""

    KEEP = 256
    """The cycles whose assessment is kept between the pre-gate and the mediation stage."""
    FORMED = 4096
    """The intents whose objective is kept, to attribute their outcomes."""
    RETRY_CEILING_S = 30.0

    def __init__(
        self,
        config: RuntimeConfig,
        *,
        faults: FaultLog,
        report: Callable[[DecisionEvent], None],
        store: StateStore,
        fabric: Fabric,
        states: StateSource,
        authority: AuthoritySource,
        bindings: Bindings,
        approvals: Approvals | None = None,
        wall: Callable[[], datetime] = lambda: datetime.now(UTC),
        schedule: Schedule | None = None,
    ) -> None:
        self.settings: Settings = check_settings(config)
        self._config = config
        self._instance = str(config.instance)
        self._generation = int(config.generation)
        self._faults = faults
        self._report = report
        self._store = store
        self._fabric = fabric
        self._states = states
        self._authority = authority
        self._bindings = bindings
        self._approvals = approvals
        self._wall = wall
        self._tasks: set[asyncio.Task[None]] = set()
        self._schedule = schedule or _schedule_on_loop(self._tasks)
        self.checks = Checks(
            self.settings, store=store, states=states, instance=self._instance, generation=self._generation
        )
        self._inputs: dict[tuple[str, str, str], Insight | Observation] = {}
        self._feedback: list[ExecutionFeedback] = []
        self._flagged: set[str] = set()
        self._formed: OrderedDict[str, str] = OrderedDict()
        self._invalid: OrderedDict[str, None] = OrderedDict()
        self._cycles: OrderedDict[int, _Cycle] = OrderedDict()
        self._refusals: dict[int, str] = {}
        self._waiting: dict[str, _Waiting] = {}
        self._recommended: dict[str, _Waiting] = {}
        self.gate_trace = GateTrace()
        self._loop = _GateLoop(None)
        self._loop_waiters: set[asyncio.Event] = set()
        self.pre_gate = _PreGate(self)
        self.post_gate = _PostGate(self)
        self.envelope = _Envelope(self)
        self.failure_policy = _Failures(self)
        self.mediation = _Mediation(self)

    # What the runtime holds, for the agent host and the tests

    @property
    def flagged(self) -> frozenset[str]:
        """The objectives whose last final outcome failed: their next intents are re-decisions."""
        return frozenset(self._flagged)

    @property
    def deferred(self) -> tuple[str, ...]:
        """The intents waiting for their next submission."""
        return tuple(self._waiting)

    @property
    def recommended(self) -> tuple[str, ...]:
        """The recommendations waiting for their approval."""
        return tuple(self._recommended)

    # The pre-gate

    async def admit(self, admitted: Admitted, authority: Any) -> GateDecision:
        message = admitted.message
        view = _view(authority)
        gated = self._gated(admitted.document, view)
        if isinstance(message, ExecutionFeedback):
            if gated:
                self._gate_outcome(message)
            else:
                self._on_feedback(message)
            return GateDecision.hold()
        self._remember(message)
        if gated:
            return await self._dry_cycle(admitted, view)
        if not view.known:
            return self._refuse(admitted, DecisionSituation.AUTHORITY_UNKNOWN, view.unknown or "")
        if view.state not in DECIDING_STATES:
            state = common_pb2.AuthorityState.Name(view.state)  # type: ignore[arg-type]
            return self._refuse(
                admitted, DecisionSituation.AUTHORITY_STATE, f"the authority state is {state}"
            )
        advisory = (
            REASON_CODES[DecisionSituation.AUTHORITY_STATE] if view.state == common_pb2.ADVISORY else None
        )
        now = self._wall()
        try:
            spent = [o for o in self.settings.objectives if await self._spent(o, now)]
        except StoreUnavailable as err:
            situation = DecisionSituation.BUDGET_SPENT
            return self._refuse(admitted, situation, f"the state store is unavailable: {err}")
        objectives = [o for o in self.settings.objectives if o not in spent]
        if not objectives:
            return self._refuse(admitted, DecisionSituation.BUDGET_SPENT, f"the budget of {spent} is spent")
        supplied, stale = self._supplied(now)
        for situation, response, subjects, detail in self._situations(supplied, stale):
            if response == "advisory":
                advisory = advisory or REASON_CODES[situation]
                self._event(situation, "advisory", detail)
                continue
            if response == "safeIntent":
                safe = await self._safe_response(subjects, supplied, objectives[0], view)
                if safe is not None:
                    self._event(situation, "safeIntent", detail)
                    self._keep(admitted, _Cycle(tuple(supplied), now, advisory, formed_by_runtime=True))
                    return GateDecision.respond(safe)
                detail = f"{detail}; no safe intent can be formed on {sorted(subjects)}"
            return self._refuse(admitted, situation, detail)
        request = await self._request(supplied, objectives, view)
        self._keep(admitted, _Cycle(tuple(supplied), now, advisory))
        return GateDecision.call(request)

    def _situations(
        self, supplied: Sequence[Insight | Observation], stale: Mapping[str, set[str]]
    ) -> list[tuple[DecisionSituation, str, set[str], str]]:
        """Degraded evidence, an unavailable insight and low confidence, in this order, with the declared
        response, the subjects concerned and what was found. The thresholds are evaluated apart: a model
        confident on degraded evidence is the case the framework guards against ([FW] 6.7)."""
        found: list[tuple[DecisionSituation, str, set[str], str]] = []
        degraded = [m for m in supplied if self._degraded(m)]
        if degraded:
            ids = sorted(m.envelope.id for m in degraded)
            behavior = str(self.settings.degraded_evidence.behavior)
            subjects = {_subject(m) for m in degraded}
            found.append((DecisionSituation.DEGRADED_EVIDENCE, behavior, subjects, f"degraded inputs: {ids}"))
        present = {str(m.type) for m in supplied if isinstance(m, Insight)}
        missing = [str(t) for t in self.settings.decision.consumes if str(t) not in present]
        if missing or not supplied:
            subjects = set().union(*(stale.get(t, set()) for t in missing)) if missing else set()
            what = f"no fresh insight of {missing}" if missing else "no fresh input"
            found.append(
                (DecisionSituation.UNAVAILABLE_INSIGHT, self.settings.unavailable_insight, subjects, what)
            )
        threshold = float(self.settings.low_confidence.threshold)
        low = [m for m in supplied if isinstance(m, Insight) and float(m.confidence) < threshold]
        if low:
            behavior = str(self.settings.low_confidence.behavior)
            detail = f"confidence below {threshold}: {sorted(m.envelope.id for m in low)}"
            found.append((DecisionSituation.LOW_CONFIDENCE, behavior, {str(m.subject) for m in low}, detail))
        return found

    def _degraded(self, message: Insight | Observation) -> bool:
        least = float(self.settings.degraded_evidence.min_coverage)
        if isinstance(message, Insight):
            quality = message.envelope.input_quality
            return bool(quality.degraded) or float(quality.min_coverage) < least
        coverage = message.envelope.quality.coverage
        ratio = coverage.observed / coverage.in_scope if coverage.in_scope > 0 else 0.0
        return ratio < least or bool(set(message.envelope.quality.flags) & DEGRADING_FLAGS)

    def _supplied(self, now: datetime) -> tuple[list[Insight | Observation], dict[str, set[str]]]:
        """The inputs fresh within the input flow's freshness, less the insights produced outside their
        model's validity (PRE-MODEL-INVALID, reported once each); and the subjects of the stale insights of
        each type."""
        fresh: list[Insight | Observation] = []
        stale: dict[str, set[str]] = {}
        for key in sorted(self._inputs):
            message = self._inputs[key]
            age = (now - message.envelope.times.event).total_seconds()
            if isinstance(message, Insight):
                validity = getattr(message.envelope.validity, "value", message.envelope.validity)
                if validity == "outside":
                    if message.envelope.id not in self._invalid:
                        self._invalid[message.envelope.id] = None
                        while len(self._invalid) > self.FORMED:
                            self._invalid.popitem(last=False)
                        detail = f"{message.envelope.id} on {message.subject}"
                        self._event(DecisionSituation.MODEL_INVALID, "removed", detail)
                    continue
                if age > self.settings.max_staleness_s:
                    stale.setdefault(str(message.type), set()).add(str(message.subject))
                    continue
            elif age > self.settings.max_staleness_s:
                continue
            fresh.append(message)
        return fresh, stale

    async def _request(
        self, supplied: Sequence[Insight | Observation], objectives: Sequence[str], view: AuthorityView
    ) -> logic_pb2.DecideRequest:
        request = logic_pb2.DecideRequest(parameters=parameters_struct(self._config))
        for message in supplied:
            target = request.insights if isinstance(message, Insight) else request.observations
            target.append(to_message(message))  # type: ignore[arg-type]
        for objective in objectives:
            request.objectives.add(objective=objective)
        objects = sorted(
            {o for a in self.settings.actions.values() for o in Checks.scope_of(view, a.object_class)}
        )
        known = await self._states.read(objects)
        for name in objects:
            if name in known:
                state = request.controlled_objects.add(object=name)
                state.attributes.update(dict(known[name].attributes))
                observed = known[name].observed
                if observed is not None:
                    state.observed.FromDatetime(observed)
        request.action_space.CopyFrom(self.checks.action_space(view))
        request.live_grants.extend(view.grants)
        for feedback in self._feedback:
            request.feedback.append(to_message(feedback))  # type: ignore[arg-type]
        self._feedback.clear()
        return request

    async def _safe_response(
        self,
        subjects: set[str],
        supplied: Sequence[Insight | Observation],
        objective: str,
        view: AuthorityView,
    ) -> logic_pb2.DecideResponse | None:
        """The declared safe intent on each subject of the evidence that lies in the control scope and has a
        known current value, as a response the runtime forms itself; None where it reaches no target."""
        declared = self._safe()
        safe = self.settings.safe_intent
        if declared is None or safe is None:
            return None
        action, parameter = declared
        granted = Checks.scope_of(view, action.object_class)
        targets = sorted(
            t
            for t in subjects
            if t in granted and not any(Checks.held(view, t, p) for p in action.parameters)
        )
        known = await self._states.read(targets) if targets else {}
        response = logic_pb2.DecideResponse()
        constraints = [str(c.id) for c in self.settings.constraints]
        for target in targets:
            values = self._safe_values(action, parameter, int(safe.step), known.get(target))
            evidence = sorted(m.envelope.id for m in supplied if _subject(m) == target)
            evidence = evidence or sorted(m.envelope.id for m in supplied)
            if values is None:
                continue
            proposed = response.proposals.add(
                action_type=CATALOG_SCHEME + action.action, targets=[target], urgency=0
            )
            proposed.parameters.update(values)
            proposed.validity.FromTimedelta(timedelta(seconds=self.settings.max_validity_s))
            proposed.rationale.CopyFrom(
                logic_pb2.Rationale(
                    insights=evidence,
                    objectives=[objective],
                    constraints=constraints,
                    reason_code=str(safe.reason_code),
                )
            )
        return response if response.proposals else None

    def _safe(self) -> tuple[Action, Parameter] | None:
        safe = self.settings.safe_intent
        action = self.settings.action(str(safe.action)) if safe is not None else None
        parameter = action.parameter(str(safe.parameter)) if action is not None and safe is not None else None
        return (action, parameter) if action is not None and parameter is not None else None

    @staticmethod
    def _safe_values(
        action: Action, parameter: Parameter, step: int, state: KnownState | None
    ) -> dict[str, Any] | None:
        """The parameters of the safe intent on one target: the declared parameter stepped from its current
        value, the others at theirs; None where a current value is unknown or the step leaves the bounds."""
        if state is None:
            return None
        values: dict[str, Any] = {}
        for p in action.parameters:
            current = state.attributes.get(p.attribute)
            value = p.stepped(current, step) if p.name == parameter.name else current
            if value is None:
                return None
            values[p.name] = value
        return values

    def _refuse(self, admitted: Admitted, situation: DecisionSituation, detail: str) -> GateDecision:
        self._refusals[id(admitted)] = detail
        while len(self._refusals) > self.KEEP:
            del self._refusals[next(iter(self._refusals))]
        return GateDecision.refuse(situation)

    # The post-gate

    async def check(self, response: Message, admitted: Admitted, authority: Any) -> Sequence[Output]:
        cycle = self._cycles.get(id(admitted))
        if cycle is None or not isinstance(response, logic_pb2.DecideResponse):
            return []
        view = _view(authority)
        binding = str(admitted.binding.binding)
        outputs = await self._outputs(response.proposals, cycle, view, binding, cycle.formed_by_runtime)
        if cycle.dry_run and not outputs and not cycle.formed_by_runtime:
            loop = self._gate_loop()
            loop.declined.append("the logic's proposals left no intent")
            probe = await self._probe(view, self._evidence(cycle.supplied))
            if probe is not None:
                outputs = await self._outputs(probe.proposals, cycle, view, binding, True)
        return outputs

    async def _outputs(
        self,
        proposals: Sequence[logic_pb2.ProposedIntent],
        cycle: _Cycle,
        view: AuthorityView,
        binding: str,
        formed_by_runtime: bool,
    ) -> list[Output]:
        outputs: list[Output] = []
        for proposed in proposals:
            proposal = Proposal.from_message(proposed)
            try:
                failure = await self.checks.proposal(proposal, view, cycle.supplied_ids, cycle.now)
                if failure is not None:
                    self._suppress(failure, binding, formed_by_runtime)
                    continue
                kept = []
                for candidate in proposal.candidates:
                    failure = await self.checks.content(candidate, view, cycle.now)
                    if failure is None:
                        kept.append(candidate)
                    else:
                        self._suppress(failure, binding, formed_by_runtime, "a candidate: ")
                objective = proposal.objective or ""
                used = 0 if cycle.dry_run else await self._budget(objective, cycle.now)
            except StoreUnavailable as err:
                code = FaultKind.POST_STABILITY.value
                self._event(
                    DecisionSituation.SUPPRESSED,
                    "suppressed",
                    f"the state store is unavailable: {err}",
                    code=code,
                )
                continue
            if used is None:
                continue
            named = set(proposal.rationale.insights if proposal.rationale is not None else ())
            quality = input_quality(
                [m for m in cycle.supplied if m.envelope.id in named],
                min_coverage=float(self.settings.degraded_evidence.min_coverage),
                max_staleness_s=self.settings.max_staleness_s,
                now=cycle.now,
            )
            output = Output("intent", replace(proposal, candidates=tuple(kept)).document())
            cycle.outputs[id(output)] = _Formed(
                objective, proposal.validity_s or 0.0, quality.to_json(), used, proposal.explanation
            )
            outputs.append(output)
        return outputs

    def _suppress(self, failure: Failure, binding: str, formed_by_runtime: bool, prefix: str = "") -> None:
        """A suppressed proposal of the logic counts the conformance fault suppressedIntent; one the runtime
        formed itself (the safe intent) is reported and counts nothing against the agent."""
        detail = prefix + failure.detail
        if not formed_by_runtime:
            conformance = "suppressedIntent" if failure.kind is FaultKind.POST_CONTRACT else None
            self._faults.record(Fault(failure.kind, binding, detail, conformance=conformance))
        self._event(DecisionSituation.SUPPRESSED, "suppressed", detail, code=failure.code)

    # The budget of re-decisions (Section 11.6)

    async def _spent(self, objective: str, now: datetime) -> bool:
        window_ms = int(self.settings.budget_window_s * 1000)
        count = await self._store.budget_count(objective, now_ms=ms(now), window_ms=window_ms)
        return count >= int(self.settings.budget.max)

    async def _budget(self, objective: str, now: datetime) -> int | None:
        """The re-decisions of the objective within the window once this intent is counted, or None where
        the budget is spent and the intent suppressed with PRE-BUDGET. An intent counts as a re-decision while
        the objective's last final outcome failed."""
        budget = self.settings.budget
        largest = int(budget.max)
        window_ms = int(self.settings.budget_window_s * 1000)
        situation = DecisionSituation.BUDGET_SPENT
        if objective in self._flagged:
            taken = await self._store.budget_take(
                objective, now_ms=ms(now), window_ms=window_ms, largest=largest
            )
            if not taken.allowed:
                detail = f"{objective}: {taken.count} of {largest} within {budget.window}"
                self._event(situation, "suppressed", detail, objective=objective)
                return None
            if taken.count >= largest:
                detail = f"{objective}: the budget of {largest} re-decisions within {budget.window} is spent"
                self._event(situation, "objectiveUnachievable", detail, objective=objective)
            return taken.count
        count = await self._store.budget_count(objective, now_ms=ms(now), window_ms=window_ms)
        if count >= largest:
            detail = f"{objective}: {count} of {largest} within {budget.window}"
            self._event(situation, "suppressed", detail, objective=objective)
            return None
        return count

    def _on_feedback(self, feedback: ExecutionFeedback) -> None:
        self._feedback.append(feedback)
        del self._feedback[: -self.KEEP]
        if feedback.final is False:
            return
        objective = self._formed.get(str(feedback.envelope.intent))
        if objective is None:
            return
        if str(feedback.outcome) in FAILED_OUTCOMES:
            self._flagged.add(objective)
        elif str(feedback.outcome) == VERIFIED:
            self._flagged.discard(objective)

    def _remember_formed(self, document: Mapping[str, Any]) -> None:
        envelope = document["envelope"]
        if envelope.get("objective"):
            self._formed[str(envelope["id"])] = str(envelope["objective"])
            while len(self._formed) > self.FORMED:
                self._formed.popitem(last=False)

    # The envelope

    def fields(self, output: Output, admitted: Admitted, context: StampContext) -> Mapping[str, Any]:
        formed = self._cycles[id(admitted)].outputs[id(output)]
        budget = self.settings.budget
        return {
            "contract": CATALOG_SCHEME + bare_ref(str(self.settings.decision.contract)),
            "formed": iso(context.now),
            "validUntil": iso(context.now + timedelta(seconds=formed.validity_s)),
            "objective": formed.objective,
            "inputQuality": dict(formed.quality),
            "redecision": {
                "objective": formed.objective,
                "used": formed.used,
                "max": int(budget.max),
                "window": str(budget.window),
            },
        }

    # The failure behavior

    def report_refusal(self, situation: str, admitted: Admitted, cause: BaseException | None) -> None:
        detail = self._refusals.pop(id(admitted), "") or (str(cause) if cause is not None else "")
        self._event(situation, "noAction", detail)
        cycle = self._cycles.get(id(admitted))
        if cycle is not None and cycle.dry_run:
            self._gate_loop().declined.append(f"{situation}: {detail}")
            self._wake_loop()

    # Mediation (Section 11.5)

    async def mediate_output(
        self, output: Output, document: Mapping[str, Any], admitted: Admitted, context: StampContext
    ) -> Sequence[Mapping[str, Any]]:
        cycle = self._cycles.get(id(admitted))
        formed = cycle.outputs.get(id(output)) if cycle is not None else None
        if cycle is None or formed is None:
            return []
        if cycle.dry_run:
            return await self._mediate_dry(document, context.traceparent)
        if cycle.advisory is not None:
            await self._recommend(document, formed.explanation, context.traceparent, cycle.advisory)
            return []
        return await self._mediate(
            document, context.traceparent, approved=False, attempt=0, fallback=not cycle.formed_by_runtime
        )

    async def _mediate(
        self, document: Mapping[str, Any], traceparent: str, *, approved: bool, attempt: int, fallback: bool
    ) -> list[dict[str, Any]]:
        """The documents to publish for one stamped intent: with its verdict, or modified; none while it waits
        or once it is dropped. Fails closed: only a permitting verdict with its token publishes."""
        waiting = _Waiting(document, traceparent, approved, attempt, fallback)
        intent = str(document["envelope"]["id"])
        now = self._wall()
        remaining = (_until(document) - now).total_seconds()
        if remaining <= 0:
            return await self._unresolved(waiting, "FAB-EXPIRED", "the validity ended before mediation")
        deadline = min(self.settings.mediation_deadline_s, remaining)
        submission = fabric_pb2.Submission(intent_envelope=rfc8785.dumps(dict(document)))
        try:
            verdict = await self._fabric.submit(submission, deadline)
        except FabricRefused as err:
            if err.reason in DROPPING_REFUSALS:
                situation = DecisionSituation.MEDIATION_REFUSED
                self._event(situation, "dropped", err.detail, code=err.reason or "", intent=intent)
                return []
            return await self._unresolved(waiting, err.reason or RESOLVER_TIMEOUT, err.detail)
        except FabricUnavailable as err:
            return await self._unresolved(waiting, RESOLVER_TIMEOUT, f"no verdict: {err}")
        kind = verdict.kind
        reason = verdict.reason_code or RESOLVER_TIMEOUT
        if kind == fabric_pb2.Verdict.ALLOW:
            if not verdict.token:
                return await self._unresolved(waiting, reason, "an allow without its token")
            return [self._permitted(document, verdict, "allow", traceparent)]
        if kind == fabric_pb2.Verdict.MODIFY:
            modified, problem = self._modification(document, verdict)
            if modified is None:
                return await self._unresolved(waiting, reason, problem)
            view = _view(self._authority.snapshot())
            try:
                failure = await self.checks.content(Content.of(modified), view, now)
            except StoreUnavailable as err:
                failure = Failure(FaultKind.POST_STABILITY, f"the state store is unavailable: {err}")
            if failure is not None:
                detail = f"the modification: {failure.detail}"
                self._event(
                    DecisionSituation.SUPPRESSED, "suppressed", detail, code=failure.code, intent=intent
                )
                return await self._unresolved(
                    waiting, failure.code, "a modification outside the bounds counts as a denial"
                )
            return [self._permitted(modified, verdict, "modify", traceparent)]
        if kind == fabric_pb2.Verdict.DEFER:
            retry = verdict.retry_at.ToDatetime(tzinfo=UTC) if verdict.HasField("retry_at") else None
            if retry is None or retry >= _until(document):
                return await self._unresolved(waiting, reason, "deferred beyond the validity")
            self._event(
                DecisionSituation.DEFERRED, "defer", f"until {iso(retry)}", code=reason, intent=intent
            )
            self._later(replace(waiting, attempt=attempt + 1), retry)
            return []
        what = "a denial" if kind == fabric_pb2.Verdict.DENY else "a verdict of no kind"
        return await self._unresolved(waiting, reason, what)

    def _modification(
        self, document: Mapping[str, Any], verdict: fabric_pb2.Verdict
    ) -> tuple[dict[str, Any] | None, str]:
        """The modified intent of a verdict: the same intent with another content. Anything else counts as a
        denial."""
        if not verdict.token:
            return None, "a modification without its token"
        try:
            modified = json.loads(verdict.modified_intent)
        except ValueError:
            return None, "a modification that is no intent"
        if not isinstance(modified, dict) or not isinstance(modified.get("envelope"), dict):
            return None, "a modification that is no intent"
        mine = {k: v for k, v in document["envelope"].items() if k not in AFTER_MEDIATION}
        theirs = {k: v for k, v in modified["envelope"].items() if k not in AFTER_MEDIATION}
        if mine != theirs:
            return None, "a modification of the envelope: the fabric modifies the content alone"
        return modified, ""

    def _permitted(
        self, document: Mapping[str, Any], verdict: fabric_pb2.Verdict, kind: str, traceparent: str
    ) -> dict[str, Any]:
        """The intent with what the runtime writes after mediation: the verdict with its token, a correlation
        and the trace context ([FW] 6.10)."""
        out = copy.deepcopy(dict(document))
        envelope = out["envelope"]
        envelope["verdict"] = {"kind": kind, "ref": verdict.verdict_id, "token": verdict.token}
        envelope["correlation"] = f"cor-{uuid.uuid4().hex}"
        envelope["traceparent"] = traceparent
        self._remember_formed(out)
        return out

    async def _unresolved(self, waiting: _Waiting, reason: str, detail: str) -> list[dict[str, Any]]:
        """The declared response to an unresolved conflict: defer (submit again on the next retry, within the
        validity), safeIntent (the safe intent on the same targets, mediated once) or abandon."""
        response = self.settings.unresolved_conflict
        situation = DecisionSituation.UNRESOLVED_CONFLICT
        intent = str(waiting.document["envelope"]["id"])
        if response == "defer":
            delay = min(self.settings.mediation_deadline_s * 2**waiting.attempt, self.RETRY_CEILING_S)
            retry = self._wall() + timedelta(seconds=delay)
            if retry < _until(waiting.document):
                self._event(
                    situation, "defer", f"{detail}; again at {iso(retry)}", code=reason, intent=intent
                )
                self._later(replace(waiting, attempt=waiting.attempt + 1), retry)
                return []
            detail = f"{detail}; the validity ends before the next submission"
        elif response == "safeIntent" and waiting.fallback:
            self._event(situation, "safeIntent", detail, code=reason, intent=intent)
            return await self._safe_after_conflict(waiting)
        self._event(situation, "abandon", detail, code=reason, intent=intent)
        return []

    async def _safe_after_conflict(self, waiting: _Waiting) -> list[dict[str, Any]]:
        """The safe intent on each target of an intent whose conflict stayed unresolved, mediated once. A safe
        intent formed while the authority is advisory (for an approved intent) was approved by nobody, so it
        goes to the approval service as a recommendation of its own."""
        declared = self._safe()
        safe = self.settings.safe_intent
        view = _view(self._authority.snapshot())
        if declared is None or safe is None or not view.emits_decisions:
            return []
        action, parameter = declared
        targets = [str(t) for t in waiting.document["targets"]]
        now = self._wall()
        published: list[dict[str, Any]] = []
        try:
            known = await self._states.read(targets)
            for target in targets:
                values = self._safe_values(action, parameter, int(safe.step), known.get(target))
                if values is None:
                    detail = f"no safe intent on {target}: its current value is unknown or at the bound"
                    self._event(
                        DecisionSituation.SUPPRESSED, "suppressed", detail, code=str(safe.reason_code)
                    )
                    continue
                content = Content(action.action, (target,), values)
                failure = await self.checks.content(content, view, now)
                if failure is not None:
                    detail = f"the safe intent on {target}: {failure.detail}"
                    self._event(DecisionSituation.SUPPRESSED, "suppressed", detail, code=failure.code)
                    continue
                formed = self._form_again(
                    waiting.document, content=content, reason_code=str(safe.reason_code)
                )
                if not view.closed_loop:
                    reason = REASON_CODES[DecisionSituation.AUTHORITY_STATE]
                    await self._recommend(formed, None, waiting.traceparent, reason)
                    continue
                published += await self._mediate(
                    formed, waiting.traceparent, approved=False, attempt=0, fallback=False
                )
        except StoreUnavailable as err:
            code = FaultKind.POST_STABILITY.value
            self._event(
                DecisionSituation.SUPPRESSED,
                "suppressed",
                f"the state store is unavailable: {err}",
                code=code,
            )
        return published

    def _form_again(
        self,
        document: Mapping[str, Any],
        *,
        content: Content | None = None,
        reason_code: str | None = None,
        approval: str | None = None,
    ) -> dict[str, Any]:
        """The intent formed again: a new identity and formation time, its validity kept, with another content
        and reason code (a safe intent) or with the approval reference (an approved recommendation)."""
        out = copy.deepcopy(dict(document))
        envelope = out["envelope"]
        for name in AFTER_MEDIATION:
            envelope.pop(name, None)
        envelope["id"] = f"int-{uuid.uuid4().hex}"
        envelope["formed"] = iso(self._wall())
        if reason_code is not None:
            envelope["rationale"] = {**envelope["rationale"], "reasonCode": reason_code}
        if content is not None:  # another intent: an approval of the first does not carry over
            envelope.pop("approval", None)
            out.update(content.to_json())
            out["candidates"] = []
        if approval is not None:
            envelope["approval"] = approval
        return out

    def _later(self, waiting: _Waiting, at: datetime) -> None:
        intent = str(waiting.document["envelope"]["id"])
        self._waiting[intent] = waiting

        async def again() -> None:
            await self.retry(intent)

        self._schedule((at - self._wall()).total_seconds(), again)

    async def retry(self, intent: str) -> list[dict[str, Any]]:
        """Submits a deferred intent again, once its authority and the checks of its content still hold;
        publishes what mediation permits."""
        waiting = self._waiting.pop(intent, None)
        if waiting is None:
            return []
        view = _view(self._authority.snapshot())
        if not (view.emits_decisions if waiting.approved else view.closed_loop):
            situation = (
                DecisionSituation.AUTHORITY_UNKNOWN if not view.known else DecisionSituation.AUTHORITY_STATE
            )
            self._event(situation, "dropped", "the authority changed while the intent waited", intent=intent)
            return []
        try:
            failure = await self.checks.content(Content.of(waiting.document), view, self._wall())
        except StoreUnavailable as err:
            failure = Failure(FaultKind.POST_STABILITY, f"the state store is unavailable: {err}")
        if failure is not None:
            self._event(
                DecisionSituation.SUPPRESSED, "dropped", failure.detail, code=failure.code, intent=intent
            )
            return []
        documents = await self._mediate(
            waiting.document,
            waiting.traceparent,
            approved=waiting.approved,
            attempt=waiting.attempt,
            fallback=waiting.fallback,
        )
        return await self._publish(documents)

    async def _publish(self, documents: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
        """Publishes intents outside a cycle (a deferral, an approval) on each output binding of the intent
        flow, each validated against the intent schema first."""
        published: list[dict[str, Any]] = []
        for document in documents:
            try:
                Intent.model_validate(document)
            except ValidationError as err:
                detail = "; ".join(f"/{'/'.join(map(str, e['loc']))}: {e['msg']}" for e in err.errors()[:5])
                self._faults.record(Fault(FaultKind.POST_CONTRACT, None, detail))
                continue
            for binding in self.settings.intent_bindings:
                await self._bindings.publish(binding, document)
            published.append(dict(document))
        return published

    # Advisory operation (Section 11.7)

    async def _recommend(
        self,
        document: Mapping[str, Any],
        explanation: Mapping[str, Any] | None,
        traceparent: str,
        reason: str,
    ) -> None:
        situation = DecisionSituation.RECOMMENDATION
        intent = str(document["envelope"]["id"])
        if self._approvals is None:
            self._event(
                situation,
                "dropped",
                "no approval service to take the recommendation",
                code=reason,
                intent=intent,
            )
            return
        recommendation = authority_pb2.Recommendation(
            instance=self._instance,
            generation=self._generation,
            intent_envelope=rfc8785.dumps(dict(document)),
        )
        if explanation is not None:
            recommendation.explanation.update(dict(explanation))
        try:
            ticket = await self._approvals.recommend(recommendation)
        except ApprovalsUnavailable as err:
            self._event(situation, "dropped", str(err), code=reason, intent=intent)
            return
        self._forget_ended()
        self._recommended[ticket.recommendation_id] = _Waiting(document, traceparent, True, 0, True, reason)
        self._event(situation, "recommended", ticket.recommendation_id, code=reason, intent=intent)

    def _forget_ended(self) -> None:
        """Forgets each recommendation whose validity ended without a decision reaching it, as no approval can
        follow it any more: the approval service forgets it too, and one that restarted holds it no more."""
        now = self._wall()
        for recommendation, waiting in list(self._recommended.items()):
            if now >= _until(waiting.document):
                del self._recommended[recommendation]
                intent = str(waiting.document["envelope"]["id"])
                self._event(
                    DecisionSituation.APPROVAL,
                    "dropped",
                    f"no decision on {recommendation} within the validity",
                    code=waiting.reason,
                    intent=intent,
                )

    async def on_approval(self, decision: authority_pb2.ApprovalDecision) -> list[dict[str, Any]]:
        """An approver's decision on a recommendation: an approved intent is formed again with the approval
        reference, its validity kept, and passes the checks of its content and mediation; a decline, an
        expiry or an approval after the validity ended drops it."""
        waiting = self._recommended.pop(decision.recommendation_id, None)
        if waiting is None:
            return []
        situation = DecisionSituation.APPROVAL
        intent = str(waiting.document["envelope"]["id"])
        if decision.kind != authority_pb2.ApprovalDecision.APPROVED:
            kind = authority_pb2.ApprovalDecision.Kind.Name(decision.kind)
            self._event(
                situation,
                "dropped",
                f"{kind} by {decision.approver or 'no approver'}",
                code=waiting.reason,
                intent=intent,
            )
            return []
        now = self._wall()
        if now >= _until(waiting.document):
            self._event(
                situation, "dropped", "approved after the validity ended", code=waiting.reason, intent=intent
            )
            return []
        view = _view(self._authority.snapshot())
        if not view.emits_decisions:
            self._event(
                situation, "dropped", "the authority emits no decision", code=waiting.reason, intent=intent
            )
            return []
        formed = self._form_again(waiting.document, approval=decision.approval_ref)
        try:
            Intent.model_validate(formed)
            failure = await self.checks.content(Content.of(formed), view, now)
        except ValidationError as err:
            failure = Failure(FaultKind.POST_CONTRACT, f"the approval reference: {err.errors()[0]['msg']}")
        except StoreUnavailable as err:
            failure = Failure(FaultKind.POST_STABILITY, f"the state store is unavailable: {err}")
        if failure is not None:
            self._event(
                DecisionSituation.SUPPRESSED, "dropped", failure.detail, code=failure.code, intent=intent
            )
            return []
        documents = await self._mediate(formed, waiting.traceparent, approved=True, attempt=0, fallback=True)
        return await self._publish(documents)

    async def watch_approvals(self) -> None:
        """Follows the approval service's decisions on the instance's recommendations until the stream
        ends."""
        if self._approvals is None:
            return
        async for decision in self._approvals.decisions(self._instance, self._generation):
            await self.on_approval(decision)

    # The input set

    def _remember(self, message: Any) -> None:
        if isinstance(message, Observation):
            key = ("observation", str(message.object), catalog_identity(str(message.metric)))
        elif isinstance(message, Insight):
            key = ("insight", str(message.subject), str(message.type))
        else:
            kind = type(message).__name__
            raise TypeError(
                f"a Decision Engine consumes insights, observations and outcomes; this is a {kind}"
            )
        held = self._inputs.get(key)
        if held is None or held.envelope.times.event <= message.envelope.times.event:
            self._inputs[key] = message

    def _keep(self, admitted: Admitted, cycle: _Cycle) -> None:
        self._cycles[id(admitted)] = cycle
        while len(self._cycles) > self.KEEP:
            self._cycles.popitem(last=False)

    def _event(
        self,
        situation: str,
        response: str,
        detail: str = "",
        *,
        code: str | None = None,
        intent: str | None = None,
        objective: str | None = None,
    ) -> None:
        reason = code or REASON_CODES.get(situation, situation)
        self._report(DecisionEvent(situation, reason, response, detail, intent, objective))

    # The activation gate (Section 15.4)

    def dry_run_intent(self, action: Action, target: str) -> dict[str, Any]:
        """The intent of a dry run of the conflict check: the action type on one target at the first value
        the bounds of each parameter permit, for the first objective, with a reason code the descriptor
        declares. The fabric decides it without effect and issues no token for it."""
        now = self._wall()
        objective = self.settings.objectives[0]
        return {
            "envelope": {
                "id": f"int-{uuid.uuid4().hex}",
                "producer": self._instance,
                "generation": self._generation,
                "contract": CATALOG_SCHEME + bare_ref(str(self.settings.decision.contract)),
                "formed": iso(now),
                "validUntil": iso(now + timedelta(seconds=self.settings.max_validity_s)),
                "objective": objective,
                "urgency": 0,
                "rationale": {
                    "insights": [],
                    "objectives": [objective],
                    "constraints": [],
                    "reasonCode": min(self.settings.reason_codes),
                },
            },
            "actionType": CATALOG_SCHEME + action.action,
            "targets": [target],
            "parameters": {
                p.name: p.allowed[0] if p.allowed is not None else p.minimum for p in action.parameters
            },
            "candidates": [],
        }

    async def conflict(self, ask: Ask) -> Found:
        """The conflict check (Section 15.4, item 7): the fabric endpoint serving, then a dry-run submission
        for each action type of the action space on the first object of its class in the control scope. A
        verdict of any kind shows the registration covers the intent; a refusal (FAB-NOT-REGISTERED among
        them), no verdict in time, or a verdict that shows the registration does not cover it fails."""
        loop = asyncio.get_running_loop()
        until = loop.time() + max(0.0, ask.within_s)
        evidence: dict[str, Any] = {}
        problems: list[str] = []
        try:
            health = await self._fabric.health(max(0.0, until - loop.time()))
        except (FabricRefused, FabricUnavailable) as err:
            problems.append(f"no health of the fabric endpoint: {err}")
        else:
            status = fabric_pb2.HealthReply.Status.Name(health.status)
            evidence["health"] = {"status": status, "resolver": health.resolver}
            if health.status != fabric_pb2.HealthReply.SERVING:
                problems.append(f"the fabric endpoint is {status}")
        if problems:
            return Found(False, {**evidence, "problems": problems})
        view = _view(self._authority.snapshot())
        submissions: list[dict[str, Any]] = []
        for ref, action in sorted(self.settings.actions.items()):
            targets = sorted(Checks.scope_of(view, action.object_class))
            if not targets:
                problems.append(f"{ref}: the control scope holds no object of {action.object_class}")
                continue
            document = self.dry_run_intent(action, targets[0])
            intent = document["envelope"]["id"]
            entry: dict[str, Any] = {"actionType": ref, "target": targets[0], "intent": intent}
            submission = fabric_pb2.Submission(intent_envelope=rfc8785.dumps(document), dry_run=True)
            deadline = min(self.settings.mediation_deadline_s, max(0.0, until - loop.time()))
            try:
                verdict = await self._fabric.submit(submission, deadline)
            except FabricRefused as err:
                entry["refused"] = err.reason or ""
                problems.append(f"{ref}: the fabric refused the dry run: {err}")
            except FabricUnavailable as err:
                problems.append(f"{ref}: no verdict on the dry run: {err}")
            else:
                kind = fabric_pb2.Verdict.Kind.Name(verdict.kind)
                entry.update(verdict=kind, reasonCode=verdict.reason_code, verdictId=verdict.verdict_id)
                if verdict.kind == fabric_pb2.Verdict.KIND_UNSPECIFIED:
                    problems.append(f"{ref}: a verdict of no kind on the dry run")
                elif verdict.reason_code in UNCOVERED:
                    problems.append(f"{ref}: the dry run was decided {kind} with {verdict.reason_code}")
            submissions.append(entry)
        evidence["submissions"] = submissions
        if problems:
            evidence["problems"] = problems
        return Found(not problems, evidence)

    def gate_checks(self, logic: Logic) -> GateChecks:
        """The checks of the activation gate the Decision Engine runs, over the logic the pipeline calls."""

        async def model(ask: Ask) -> Found:
            return await model_check(logic, self._config, ask, self._faults)

        checks = {
            "model": model,
            "conflict": self.conflict,
            "feedback": self.feedback_came,
            "dryRun": self.dry_run_returned,
        }
        return GateChecks(
            "de", self._instance, self._generation, checks, wall=self._wall, trace=self.gate_trace
        )

    # The gate's messages: the synthetic outcome and the correlated dry run (Section 15.4, items 8 and 9)

    def _gated(self, document: Mapping[str, Any], view: AuthorityView) -> bool:
        """Whether a message is the gate's: in the gate's trace while the copy is admittedNotActive."""
        envelope = document.get("envelope")
        trace = envelope.get("traceparent") if isinstance(envelope, Mapping) else None
        return view.known and view.state == common_pb2.ADMITTED_NOT_ACTIVE and self.gate_trace.holds(trace)

    def _gate_loop(self) -> _GateLoop:
        """What the Decision Engine saw of the gate's latest run; another run starts afresh."""
        if self._loop.trace_id != self.gate_trace.trace_id:
            self._loop = _GateLoop(self.gate_trace.trace_id)
        return self._loop

    def _wake_loop(self) -> None:
        for waiter in tuple(self._loop_waiters):
            waiter.set()

    def _gate_outcome(self, feedback: ExecutionFeedback) -> None:
        """An outcome in the gate's trace, kept for the gate alone."""
        self._gate_loop().outcomes[str(feedback.envelope.intent)] = {
            "outcome": str(feedback.envelope.id),
            "result": str(feedback.outcome),
            "reasonCode": str(feedback.reason_code),
        }
        self._wake_loop()

    async def _dry_cycle(self, admitted: Admitted, view: AuthorityView) -> GateDecision:
        """A cycle of the correlated dry run: the logic called on the input set as on any cycle; where a
        declared response would decline the cycle, the runtime's probe intent carries the chain on."""
        loop = self._gate_loop()
        message = admitted.message
        if isinstance(message, Insight | Observation):
            loop.inputs.append(str(message.envelope.id))
        now = self._wall()
        supplied, stale = self._supplied(now)
        declined = [f"{s.value}: {detail}" for s, _, _, detail in self._situations(supplied, stale)]
        if declined:
            loop.declined.extend(declined)
            probe = await self._probe(view, self._evidence(supplied))
            if probe is None:
                loop.declined.append("no probe intent: no evidence supplied, or no target in scope")
                self._wake_loop()
                return self._refuse(admitted, DecisionSituation.UNAVAILABLE_INSIGHT, "; ".join(declined))
            self._keep(admitted, _Cycle(tuple(supplied), now, None, formed_by_runtime=True, dry_run=True))
            return GateDecision.respond(probe)
        request = await self._request(supplied, list(self.settings.objectives), view)
        self._keep(admitted, _Cycle(tuple(supplied), now, None, dry_run=True))
        return GateDecision.call(request)

    def _evidence(self, supplied: Sequence[Insight | Observation]) -> list[str]:
        """The evidence a probe intent names: the inputs in the gate's trace among those supplied, or every
        input supplied where none is."""
        traced = [m for m in supplied if self.gate_trace.holds(m.envelope.traceparent)]
        return sorted(m.envelope.id for m in traced or supplied)

    async def _probe(self, view: AuthorityView, evidence: Sequence[str]) -> logic_pb2.DecideResponse | None:
        """The probe intent of a dry run: the first action type with a target in the control scope, on the
        first such target, each parameter at its current value where it lies within the bounds, otherwise at
        the first value they permit, for the first objective with a reason code the descriptor declares, on
        the evidence given; None where no target or no evidence is there."""
        if not evidence:
            return None
        for ref, action in sorted(self.settings.actions.items()):
            granted = Checks.scope_of(view, action.object_class)
            targets = sorted(
                t for t in granted if not any(Checks.held(view, t, p) for p in action.parameters)
            )
            if not targets:
                continue
            known = await self._states.read(targets[:1])
            state = known.get(targets[0])
            values: dict[str, Any] = {}
            for parameter in action.parameters:
                current = state.attributes.get(parameter.attribute) if state is not None else None
                bounds = Checks.narrowed(view, action, parameter)
                if current is not None and parameter.problem(current, bounds) is None:
                    values[parameter.name] = current
                else:
                    first = parameter.allowed[0] if parameter.allowed is not None else parameter.minimum
                    values[parameter.name] = first
            response = logic_pb2.DecideResponse()
            proposed = response.proposals.add(
                action_type=CATALOG_SCHEME + ref, targets=[targets[0]], urgency=0
            )
            proposed.parameters.update(values)
            proposed.validity.FromTimedelta(timedelta(seconds=self.settings.max_validity_s))
            proposed.rationale.CopyFrom(
                logic_pb2.Rationale(
                    insights=list(evidence),
                    objectives=[self.settings.objectives[0]],
                    constraints=[str(c.id) for c in self.settings.constraints],
                    reason_code=min(self.settings.reason_codes),
                )
            )
            return response
        return None

    async def _mediate_dry(self, document: Mapping[str, Any], traceparent: str) -> list[dict[str, Any]]:
        """A dry run's intent submitted as a dry run, which the fabric decides without effect and without a
        token; a permitting verdict publishes it for the Actuator to check and translate, any other answer
        is kept as the gate's evidence."""
        loop = self._gate_loop()
        intent = str(document["envelope"]["id"])
        entry: dict[str, Any] = {
            "actionType": bare_ref(str(document["actionType"])),
            "targets": list(document["targets"]),
        }
        loop.intents[intent] = entry
        submission = fabric_pb2.Submission(intent_envelope=rfc8785.dumps(dict(document)), dry_run=True)
        try:
            verdict = await self._fabric.submit(submission, self.settings.mediation_deadline_s)
        except FabricRefused as err:
            entry["refused"] = err.reason or err.detail
            self._wake_loop()
            return []
        except FabricUnavailable as err:
            entry["unavailable"] = str(err)
            self._wake_loop()
            return []
        kind = fabric_pb2.Verdict.Kind.Name(verdict.kind).lower()
        entry.update(verdict=kind, reasonCode=verdict.reason_code)
        if verdict.kind not in (fabric_pb2.Verdict.ALLOW, fabric_pb2.Verdict.MODIFY):
            self._wake_loop()
            return []
        out = copy.deepcopy(dict(document))
        envelope = out["envelope"]
        envelope["verdict"] = {"kind": kind, "ref": verdict.verdict_id}
        envelope["correlation"] = f"cor-{uuid.uuid4().hex}"
        envelope["traceparent"] = traceparent
        entry["published"] = True
        self._wake_loop()
        return [out]

    async def _await_loop(self, ask: Ask, done: Callable[[_GateLoop], bool]) -> _GateLoop:
        """The gate's loop as it stands once done holds of it, or once the check's time is spent."""
        loop_time = asyncio.get_running_loop()
        deadline = loop_time.time() + max(0.0, ask.within_s)
        while True:
            loop = self._gate_loop()
            remaining = deadline - loop_time.time()
            if done(loop) or remaining <= 0:
                return loop
            waiter = asyncio.Event()
            self._loop_waiters.add(waiter)
            try:
                async with asyncio.timeout(remaining):
                    await waiter.wait()
            except TimeoutError:
                pass
            finally:
                self._loop_waiters.discard(waiter)

    async def feedback_came(self, ask: Ask) -> Found:
        """The feedback route (Section 15.4, item 8): the Actuator's synthetic outcome of this run came."""
        intent = f"int-gate-{ask.gate.removeprefix('trc-')}"
        loop = await self._await_loop(ask, lambda found: intent in found.outcomes)
        outcome = loop.outcomes.get(intent)
        if outcome is None:
            problem = f"no synthetic outcome of {intent} reached the Decision Engine"
            return Found(False, {"intent": intent, "problem": problem})
        evidence: dict[str, Any] = {"intent": intent, **outcome}
        if outcome["reasonCode"] != GATE_OUTCOME:
            evidence["problem"] = f"the synthetic outcome came with {outcome['reasonCode']}"
        return Found(outcome["reasonCode"] == GATE_OUTCOME, evidence)

    async def dry_run_returned(self, ask: Ask) -> Found:
        """The correlated dry run's end (Section 15.4, item 9): every intent the dry run published answered by
        the Actuator with ACT-GATE, its last-mile check and Translate passed with nothing submitted."""

        def returned(loop: _GateLoop) -> bool:
            published = [i for i, e in loop.intents.items() if e.get("published")]
            return bool(published) and all(i in loop.outcomes for i in published)

        loop = await self._await_loop(ask, returned)
        intents: dict[str, dict[str, Any]] = {}
        for intent, entry in loop.intents.items():
            intents[intent] = dict(entry)
            if intent in loop.outcomes:
                intents[intent]["answer"] = loop.outcomes[intent]
        evidence: dict[str, Any] = {
            "inputs": list(loop.inputs),
            "declined": list(loop.declined),
            "intents": intents,
        }
        problems: list[str] = []
        published = [i for i, e in loop.intents.items() if e.get("published")]
        if not loop.inputs:
            problems.append("no input of the gate's trace reached the Decision Engine")
        elif not published:
            problems.append("the dry run published no intent")
        for intent in published:
            answer = loop.outcomes.get(intent)
            if answer is None:
                problems.append(f"no outcome of {intent} came back")
            elif answer["reasonCode"] != GATE_OUTCOME:
                problems.append(f"{intent}: the Actuator answered {answer['reasonCode']}")
        if problems:
            evidence["problems"] = problems
        return Found(not problems, evidence)


class _PreGate:
    def __init__(self, runtime: DecisionRuntime) -> None:
        self._runtime = runtime

    async def evaluate(self, admitted: Admitted, authority: Any) -> GateDecision:
        return await self._runtime.admit(admitted, authority)


class _PostGate:
    def __init__(self, runtime: DecisionRuntime) -> None:
        self._runtime = runtime

    async def evaluate(self, response: Message, admitted: Admitted, authority: Any) -> Sequence[Output]:
        return await self._runtime.check(response, admitted, authority)


class _Envelope:
    def __init__(self, runtime: DecisionRuntime) -> None:
        self._runtime = runtime

    def fields(self, output: Output, admitted: Admitted, context: StampContext) -> Mapping[str, Any]:
        return self._runtime.fields(output, admitted, context)


class _Failures:
    def __init__(self, runtime: DecisionRuntime) -> None:
        self._runtime = runtime

    async def apply(self, situation: str, admitted: Admitted, cause: BaseException | None) -> None:
        self._runtime.report_refusal(situation, admitted, cause)


class _Mediation:
    def __init__(self, runtime: DecisionRuntime) -> None:
        self._runtime = runtime

    async def mediate(
        self, output: Output, document: Mapping[str, Any], admitted: Admitted, context: StampContext
    ) -> Sequence[Mapping[str, Any]]:
        return await self._runtime.mediate_output(output, document, admitted, context)


__all__ = [
    "DROPPING_REFUSALS",
    "FAILED_OUTCOMES",
    "REASON_CODES",
    "UNCOVERED",
    "DecisionEvent",
    "DecisionRuntime",
    "DecisionSituation",
    "Schedule",
]
