"""The Actuator runtime (specification Section 12): what the platform does around Translate.

The capability pipeline's ingress checks origin, structure, generation and schema. The pre-gate puts every
intent through the last-mile check (Section 12.5, [FW] 7.7), in order:

1. a repeat of an intent already received is dropped: delivery is at least once;
2. a verdict and its token are present;
3. the authority: an unknown copy refuses with PRE-AUTHORITY-UNKNOWN; the closed-loop states execute, the
   advisory state executes an intent carrying its approval reference, and the other states refuse with
   PRE-AUTHORITY-STATE; neither counts a fault of the agent;
4. the action space and the control scope of the enforced copy: a declared action type, its parameters
   within their bounds as the authority narrows them, every target once, in the scope of its object class
   and with no parameter held, and for an action type declared unverifiable every target listed in a live
   grant; a failure refuses with ACT-LAST-MILE and counts refusedCommand;
5. the token: its signature against the key set of its issuer, its claims against this Actuator and the
   intent, and its first use, recorded in the state store; a failure refuses with ACT-LAST-MILE and counts
   refusedToken.

An intent that passes is queued on the queue of each of its targets, and the transaction engine runs one
transaction per target. Every execution feedback goes on the outcome bindings and on the domain's outcome
stream (Section 14.4). A refused intent that carries its correlation receives an execution feedback for each
target with the outcome rejected and the reason code, so the Decision Engine learns that nothing was applied.

The pipeline itself invokes no logic: Translate is a step of each transaction.

At the activation gate the Actuator runs the checks of the model, the controller, the verification path, the
rollback and the feedback route (Section 15.4, u6g.act.gate), inhibited while its copy is admittedNotActive.
An intent in the gate's trace while the copy is admittedNotActive is the correlated dry run's: the last-mile
check runs on it without its token and its authority state, Translate runs on each target with nothing
submitted, and each target's feedback answers rejected, nothing applied, with ACT-GATE where every step passed
or the code of the step that failed."""

import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

from google.protobuf.message import Message

from u6g.act.adapter import SouthboundAdapter
from u6g.act.engine import ActuationEvent, Outcome, TransactionEngine, iso, new_transaction
from u6g.act.gate import ActuatorChecks
from u6g.act.readback import ReadBack
from u6g.act.settings import ActAction, ActSettings, ConfigurationError, check_settings
from u6g.authority import CLOSED_LOOP_STATES, AuthorityView
from u6g.common.v1 import common_pb2
from u6g.contracts import Intent
from u6g.fabric.token import KeySet, LastMile, TokenRefused, check_token
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.names import bare_ref
from u6g.runtime.actions import held, narrowed, scope_of
from u6g.runtime.faults import Fault, FaultKind, FaultLog
from u6g.runtime.gate import GateChecks, GateTrace
from u6g.runtime.logic import Logic
from u6g.runtime.pipeline import Admitted, AuthoritySource, Bindings, GateDecision, Output, StampContext
from u6g.state import StateStore
from u6g.stream import OutcomeSink
from u6g.telemetry import Telemetry

SKEW_S = 5.0
"""The clock skew the token check allows, and the margin the records of first use keep beyond an expiry."""


class ActSituation(StrEnum):
    """The refusals of the last-mile check."""

    AUTHORITY_UNKNOWN = "authorityUnknown"
    AUTHORITY_STATE = "authorityState"
    NO_VERDICT = "noVerdict"
    OUTSIDE_ACTION_SPACE = "outsideActionSpace"
    TOKEN_REFUSED = "tokenRefused"  # noqa: S105 - the name of a situation


REASON_CODES: dict[str, str] = {
    ActSituation.AUTHORITY_UNKNOWN: "PRE-AUTHORITY-UNKNOWN",
    ActSituation.AUTHORITY_STATE: "PRE-AUTHORITY-STATE",
    ActSituation.NO_VERDICT: "ACT-LAST-MILE",
    ActSituation.OUTSIDE_ACTION_SPACE: "ACT-LAST-MILE",
    ActSituation.TOKEN_REFUSED: "ACT-LAST-MILE",
}
CONFORMANCE: dict[str, str] = {
    ActSituation.NO_VERDICT: "refusedToken",
    ActSituation.OUTSIDE_ACTION_SPACE: "refusedCommand",
    ActSituation.TOKEN_REFUSED: "refusedToken",
}
"""The kind of conformance fault each refusal of the last mile counts; the refusals of the authority count
none."""


@dataclass(frozen=True)
class _Refusal:
    situation: str
    detail: str


class _FirstUse:
    """Takes the token check's claim of first use, which the runtime then records in the state store, so
    that a restart remembers it."""

    def __init__(self) -> None:
        self.claimed: tuple[str, float] | None = None

    def claim(self, token_id: str, until: float) -> bool:
        self.claimed = (token_id, until)
        return True


def load_keys(issuers: Mapping[str, str]) -> dict[str, KeySet]:
    """The key set of each fabric endpoint, read from the files the mediators write."""
    keys: dict[str, KeySet] = {}
    for issuer, path in issuers.items():
        try:
            keys[issuer] = KeySet.from_jwks(json.loads(Path(path).read_text()))
        except (OSError, ValueError) as err:
            raise ConfigurationError(f"the key set of {issuer} at {path} cannot be read: {err}") from err
    return keys


def _view(authority: Any) -> AuthorityView:
    if isinstance(authority, AuthorityView):
        return authority
    return AuthorityView(snapshot=None, unknown="no copy of the authority")


class ActuatorRuntime:
    """The pre-gate, post-gate, envelope fields and failure behavior of an Actuator for the capability
    pipeline, and its transaction engine."""

    KEEP = 256
    """The refusals kept between the pre-gate and the failure behavior."""

    def __init__(
        self,
        config: RuntimeConfig,
        *,
        faults: FaultLog,
        report: Callable[[ActuationEvent], None],
        store: StateStore,
        adapter: SouthboundAdapter,
        logic: Logic,
        authority: AuthoritySource,
        bindings: Bindings,
        read_back: ReadBack,
        keys: Mapping[str, KeySet] | None = None,
        wall: Callable[[], datetime] = lambda: datetime.now(UTC),
        store_retry_s: float = 1.0,
        poll_s: float = 1.0,
        telemetry: Telemetry | None = None,
        outcomes: OutcomeSink | None = None,
    ) -> None:
        self.settings: ActSettings = check_settings(config)
        self._instance = str(config.instance)
        self._generation = int(config.generation)
        self.telemetry = telemetry or Telemetry("act", self._instance, self._generation)
        self._keys: Mapping[str, KeySet] = keys if keys is not None else load_keys(self.settings.issuers)
        self._faults = faults
        self._report = report
        self._store = store
        self._authority = authority
        self._bindings = bindings
        self._outcomes = outcomes
        self._wall = wall
        self._refusals: dict[int, _Refusal] = {}
        self.gate_trace = GateTrace()
        self.checks = ActuatorChecks(
            self.settings,
            config,
            adapter=adapter,
            read_back=read_back,
            authority=authority,
            logic=logic,
            faults=faults,
            bindings=bindings,
            outcomes=outcomes,
            wall=wall,
        )
        self.engine = TransactionEngine(
            self.settings,
            config,
            store=store,
            adapter=adapter,
            logic=logic,
            read_back=read_back,
            publish=self._publish,
            report=report,
            faults=faults,
            wall=wall,
            store_retry_s=store_retry_s,
            poll_s=poll_s,
            telemetry=self.telemetry,
        )
        self.pre_gate = _PreGate(self)
        self.post_gate = _PostGate()
        self.envelope = _Envelope()
        self.failure_policy = _Failures(self)

    async def start(self) -> list[str]:
        """Resumes the transactions the state store holds; the targets it resumed."""
        return await self.engine.resume()

    def gate_checks(self) -> GateChecks:
        """The checks of the activation gate the Actuator runs (Section 15.4)."""
        return GateChecks(
            "act",
            self._instance,
            self._generation,
            self.checks.checks(),
            wall=self._wall,
            telemetry=self.telemetry,
            trace=self.gate_trace,
        )

    # The pre-gate

    async def admit(self, admitted: Admitted, authority: Any) -> GateDecision:
        message = admitted.message
        if not isinstance(message, Intent):
            return GateDecision.hold()
        document = admitted.document
        envelope = document["envelope"]
        now = self._wall()
        until = datetime.fromisoformat(str(envelope["validUntil"])).astimezone(UTC)
        window_ms = max(1, int((until - now).total_seconds() * 1000 + SKEW_S * 1000))
        binding = str(admitted.binding.binding)
        if not await self._store.seen_once(binding, str(envelope["id"]), window_ms=window_ms):
            self._event("duplicate", "", "a repeat of an intent already received", envelope.get("id"))
            return GateDecision.hold()
        verdict = envelope.get("verdict")
        view = _view(authority)
        if self.gated(document, view):
            return await self._dry_run(admitted, document, view)
        token = verdict.get("token") if isinstance(verdict, Mapping) else None
        if not isinstance(token, str) or not token:
            return self._refuse(admitted, ActSituation.NO_VERDICT, "the intent carries no verdict and token")
        if not view.known:
            return self._refuse(admitted, ActSituation.AUTHORITY_UNKNOWN, view.unknown or "")
        if view.state not in CLOSED_LOOP_STATES and not (
            view.state == common_pb2.ADVISORY and envelope.get("approval")
        ):
            state = common_pb2.AuthorityState.Name(view.state)  # type: ignore[arg-type]
            why = f"the authority state is {state}"
            if view.state == common_pb2.ADVISORY:
                why += ", and the intent carries no approval"
            return self._refuse(admitted, ActSituation.AUTHORITY_STATE, why)
        action = self.settings.action(str(document.get("actionType", "")))
        problems = self.outside(action, document, view)
        if action is None or problems:
            return self._refuse(admitted, ActSituation.OUTSIDE_ACTION_SPACE, "; ".join(problems))
        refused = await self._check_token(token, document, view, now)
        if refused is not None:
            return self._refuse(admitted, ActSituation.TOKEN_REFUSED, refused)
        text = json.dumps(document, sort_keys=True)
        for target in document["targets"]:
            await self._store.txq_push(target, text)
        for target in document["targets"]:
            self.engine.wake(target)
        self._event("queued", "", f"on {len(document['targets'])} targets", envelope.get("id"))
        return GateDecision.hold()

    def gated(self, document: Mapping[str, Any], view: AuthorityView) -> bool:
        """Whether an intent is the correlated dry run's: in the gate's trace while the copy is
        admittedNotActive."""
        envelope = document.get("envelope")
        trace = envelope.get("traceparent") if isinstance(envelope, Mapping) else None
        return view.known and view.state == common_pb2.ADMITTED_NOT_ACTIVE and self.gate_trace.holds(trace)

    async def _dry_run(
        self, admitted: Admitted, document: Mapping[str, Any], view: AuthorityView
    ) -> GateDecision:
        """The correlated dry run's intent (Section 15.4, item 9): a permitting verdict of the fabric's dry
        run, which carries no token, the action space and the control scope of the copy, then Translate on
        each target with nothing submitted; each target's feedback answers rejected, nothing applied, with
        ACT-GATE where every step passed. A refusal at the last mile answers as any refusal does."""
        envelope = document["envelope"]
        verdict = envelope.get("verdict")
        kind = verdict.get("kind") if isinstance(verdict, Mapping) else None
        if kind not in ("allow", "modify"):
            detail = f"the dry run's intent carries no permitting verdict, {kind!r}"
            return self._refuse(admitted, ActSituation.NO_VERDICT, detail)
        action = self.settings.action(str(document.get("actionType", "")))
        problems = self.outside(action, document, view)
        if action is None or problems:
            return self._refuse(admitted, ActSituation.OUTSIDE_ACTION_SPACE, "; ".join(problems))
        for target in document["targets"]:
            code, detail = await self.engine.translate_only(document, str(target), action)
            self._event("dryRun", code, f"{target}: {detail}", envelope.get("id"))
            if not envelope.get("correlation"):
                continue
            feedback: dict[str, Any] = {
                "envelope": {
                    "id": new_transaction(),
                    "producer": self._instance,
                    "generation": self._generation,
                    "correlation": envelope["correlation"],
                    "intent": envelope["id"],
                    "traceparent": envelope["traceparent"],
                    "times": {"outcome": iso(self._wall())},
                },
                "actionType": document.get("actionType"),
                "targets": [target],
                "outcome": Outcome.REJECTED.value,
                "final": True,
                "reasonCode": code,
            }
            await self.engine.emit(feedback)
        return GateDecision.hold()

    def outside(
        self, action: ActAction | None, document: Mapping[str, Any], view: AuthorityView
    ) -> list[str]:
        """Why an intent lies outside the action space or the control scope of the enforced copy; empty
        where it lies within (Section 12.5)."""
        if action is None:
            return [f"the action type {document.get('actionType')} is not one the Actuator executes"]
        problems: list[str] = []
        parameters = document.get("parameters")
        parameters = dict(parameters) if isinstance(parameters, Mapping) else {}
        declared = {p.name for p in action.parameters}
        if set(parameters) != declared:
            found = sorted(parameters)
            problems.append(f"the parameters {found} are not those of the action type, {sorted(declared)}")
        for parameter in action.parameters:
            if parameter.name in parameters:
                bounds = narrowed(view, action.action, parameter)
                problem = parameter.problem(parameters[parameter.name], bounds)
                if problem is not None:
                    problems.append(problem)
        targets = [str(t) for t in document.get("targets", [])]
        if len(set(targets)) != len(targets):
            problems.append("a target appears twice")
        unkeyed = [t for t in targets if not t or ":" in t]
        if unkeyed:
            problems.append(f"targets the state store cannot key: {unkeyed}")
        granted = scope_of(view, action.object_class)
        outside = [t for t in targets if t not in granted]
        if outside:
            problems.append(f"targets outside the control scope of {action.object_class}: {outside}")
        withdrawn = [f"{t}/{p.parameter}" for t in targets for p in action.parameters if held(view, t, p)]
        if withdrawn:
            problems.append(f"parameters withdrawn by holds: {withdrawn}")
        if action.unverifiable:
            listed = {
                t
                for grant in view.grants
                for bounds in grant.bounds.actions
                if bare_ref(bounds.action_type) == action.action
                for t in bounds.targets
            }
            unlisted = [t for t in targets if t not in listed]
            if unlisted:
                problems.append(f"an unverifiable action type on targets no grant lists: {unlisted}")
        return problems

    async def _check_token(
        self, token: str, document: Mapping[str, Any], view: AuthorityView, now: datetime
    ) -> str | None:
        """Why the token fails the last mile; None where it passes, its first use then recorded."""
        live = {grant.id for grant in view.grants}
        first = _FirstUse()
        expected = LastMile(self.settings.audience, self._instance, self._generation, self._keys)
        try:
            claims = check_token(
                token, document, expected, now=now.timestamp(), used=first, grant_live=live.__contains__
            )
        except TokenRefused as err:
            return str(err)
        if first.claimed is None:
            return "the token's first use was not recorded"
        token_id, until = first.claimed
        window_ms = max(1, int((until - now.timestamp() + SKEW_S) * 1000))
        if not await self._store.seen_once("token", token_id, window_ms=window_ms):
            return f"the token of {claims.verdict_id} was used before"
        return None

    def _refuse(self, admitted: Admitted, situation: ActSituation, detail: str) -> GateDecision:
        conformance = CONFORMANCE.get(situation)
        if conformance is not None:
            binding = str(admitted.binding.binding)
            self._faults.record(Fault(FaultKind.ACT_LAST_MILE, binding, detail, conformance=conformance))
        self._refusals[id(admitted)] = _Refusal(situation, detail)
        while len(self._refusals) > self.KEEP:
            self._refusals.pop(next(iter(self._refusals)))
        return GateDecision.refuse(situation)

    # The failure behavior: a feedback for each target of a refused intent

    async def refused(self, situation: str, admitted: Admitted) -> None:
        refusal = self._refusals.pop(id(admitted), _Refusal(situation, ""))
        document = admitted.document
        envelope = document.get("envelope", {})
        code = REASON_CODES.get(situation, "ACT-LAST-MILE")
        self._event("refused", code, f"{situation}: {refusal.detail}", envelope.get("id"))
        if not envelope.get("correlation"):
            detail = "the intent carries no correlation for its feedback"
            self._event("unpublished", code, detail, envelope.get("id"))
            return
        for target in document.get("targets", []):
            feedback: dict[str, Any] = {
                "envelope": {
                    "id": new_transaction(),
                    "producer": self._instance,
                    "generation": self._generation,
                    "correlation": envelope["correlation"],
                    "intent": envelope["id"],
                    "times": {"outcome": iso(self._wall())},
                },
                "actionType": document.get("actionType"),
                "targets": [target],
                "outcome": Outcome.REJECTED.value,
                "final": True,
                "reasonCode": code,
            }
            if isinstance(envelope.get("traceparent"), str):
                feedback["envelope"]["traceparent"] = envelope["traceparent"]
            await self.engine.emit(feedback)

    async def _publish(self, document: Mapping[str, Any]) -> None:
        for binding in self.settings.outcome_bindings:
            await self._bindings.publish(binding, document)
        if self._outcomes is not None:
            await self._outcomes.publish(document)

    def _event(self, situation: str, code: str, detail: str, intent: Any = None) -> None:
        self._report(ActuationEvent(situation, code, detail, intent=str(intent) if intent else None))


class _PreGate:
    def __init__(self, runtime: ActuatorRuntime) -> None:
        self._runtime = runtime

    async def evaluate(self, admitted: Admitted, authority: Any) -> GateDecision:
        """The last mile (Section 12.5), a span within the pre-gate's."""
        document = admitted.document
        action = document.get("actionType")
        with self._runtime.telemetry.step(
            "u6g.act.lastmile",
            action_type=action if isinstance(action, str) else None,
            correlation=_correlation(document),
        ):
            return await self._runtime.admit(admitted, authority)


def _correlation(document: Mapping[str, Any]) -> str | None:
    envelope = document.get("envelope")
    found = envelope.get("correlation") if isinstance(envelope, Mapping) else None
    return found if isinstance(found, str) else None


class _PostGate:
    """The pipeline invokes no logic for an Actuator, so its post-gate has nothing to pass."""

    def evaluate(self, response: Message, admitted: Admitted, authority: Any) -> Sequence[Output]:
        return ()


class _Envelope:
    """The execution feedback is stamped by the transaction engine, which publishes it itself."""

    def fields(self, output: Output, admitted: Admitted, context: StampContext) -> Mapping[str, Any]:
        return {}


class _Failures:
    def __init__(self, runtime: ActuatorRuntime) -> None:
        self._runtime = runtime

    async def apply(self, situation: str, admitted: Admitted, cause: BaseException | None) -> None:
        await self._runtime.refused(situation, admitted)


__all__ = ["CONFORMANCE", "REASON_CODES", "ActSituation", "ActuatorRuntime", "load_keys"]
