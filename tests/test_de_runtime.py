"""Work item 1.6: the Decision Engine runtime, through the capability pipeline of work item 1.1, against a
real state store (work item 1.2) and the reference mediator of work item 1.14 over gRPC.

- The post-gate suppresses a proposal at the first failing check, in the order of the specification's
  Section 11.3, and counts suppressedIntent ([FW] 6.3, 6.5).
- Mediation fails closed: nothing is published without a permitting verdict and its token ([FW] 6.3.1), and
  a modification outside the bounds counts as a denial ([FW] 6.3.3).
- The budget of re-decisions counts the intents formed after failed outcomes and stops the objective's
  decisions at its maximum ([FW] 6.6).
- The pre-gate refuses in the authority states without decisions ([FW] 3.4.7) and evaluates degraded
  evidence and low confidence apart, each with its declared response ([FW] 6.4, 6.7).
- Advisory operation: recommendations, approvals and the validity they hold within (Section 11.7)."""

import asyncio
import copy
import json
import socket
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import grpc
import grpc.aio
import pytest
import yaml
from google.protobuf import json_format
from google.protobuf.message import Message
from hypothesis import given, settings
from hypothesis import strategies as st
from redis_server import Server, running
from u6g.authority import AuthorityView
from u6g.authority.v1 import authority_pb2
from u6g.common.v1 import common_pb2
from u6g.contracts import Intent
from u6g.de import (
    REASON_CODES,
    RESPONSES,
    ConfigurationError,
    DecisionEvent,
    DecisionRuntime,
    FabricRefused,
    FabricUnavailable,
    GrpcFabric,
    KnownState,
    check_settings,
)
from u6g.fabric import AFTER_MEDIATION, LastMile, LocalSigner, MemoryUsedTokens, check_token
from u6g.fabric.v1 import fabric_pb2, fabric_pb2_grpc
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.logic.v1 import logic_pb2
from u6g.names import InstanceName, catalog_identity
from u6g.runtime import CapabilityPipeline, Cycle, FaultKind, FaultLog, Inbound, Outcome
from u6g.runtime.events import EventReporter
from u6g.state import StateStore
from u6g_catalog.build import build_index, category_of, load
from u6g_mediator import CatalogActions, FabricService, Mediator, MediatorConfig

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples" / "contracts"
BASE: dict[str, Any] = yaml.safe_load((EXAMPLES / "runtime" / "runtime-config.de.yaml").read_text())
INSIGHT: dict[str, Any] = json.loads((EXAMPLES / "envelope" / "insight.json").read_text())
OUTCOME: dict[str, Any] = json.loads((EXAMPLES / "envelope" / "execution.json").read_text())
EXAMPLE_INTENT: dict[str, Any] = json.loads((EXAMPLES / "envelope" / "intent.json").read_text())
NOW = datetime(2026, 11, 21, 10, 15, 21, tzinfo=UTC)
A = str(BASE["instance"])
B = "tx-1/example.link-capacity/i-0007"
INPUT, OUTCOMES, OUTPUT = "b-0042-88e3ed9f-ae-de", "b-0042-88e3ed9f-act-de", "b-0042-88e3ed9f-de-act"
PROFILE = "transport/action/set-modulation-profile@1.1.0"
POWER = "transport/action/set-tx-power@1.0.0"
MODULATION = "transport/param/modulation-profile@1.0.0"
TX_POWER = "transport/param/tx-power@1.0.0"
LINKS = ("link-0041", "link-0042")
STATE: dict[str, Any] = {"modulation-profile": "qam-256", "tx-power": 18, "capacity": 900.0}
TOKEN = "eyJhbGciOiJFZERTQSJ9.eyJ0ZXN0Ijp0cnVlfQ.c2lnbmF0dXJl"  # noqa: S105 - the form of a token, signed by nobody
TRUST = "unity6g.example"
MEDIATOR = MediatorConfig(domain="tx-1", trust_domain=TRUST, platform_services=frozenset({"admission"}))
ACTIONS = CatalogActions(build_index(load(ROOT / "catalog")))
ADMISSION = f"spiffe://{TRUST}/s/aiml-1/admission"


def config(change: Callable[[dict[str, Any]], object] | None = None) -> RuntimeConfig:
    data = copy.deepcopy(BASE)
    if change is not None:
        change(data)
    return RuntimeConfig.model_validate(data)


def iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def insight(
    subject: str = "link-0041",
    *,
    confidence: float = 0.82,
    coverage: float = 0.9,
    degraded: bool = False,
    validity: str = "inside",
    age: float = 0.5,
    at: datetime = NOW,
) -> dict[str, Any]:
    """An insight of the forecast type as the Analytics Engine publishes it, fresh and of good quality unless
    told otherwise."""
    doc = copy.deepcopy(INSIGHT)
    envelope = doc["envelope"]
    event = at - timedelta(seconds=age)
    envelope["id"] = f"ins-{subject.removeprefix('link-')}{uuid.uuid4().hex[:8]}"
    envelope["times"] = {"event": iso(event), "produced": iso(event + timedelta(milliseconds=412))}
    envelope["inputQuality"] = {
        "minCoverage": coverage,
        "maxStalenessS": 0.4,
        "degraded": degraded,
        "contributing": ["obs-7f3c9a52"],
    }
    envelope["validity"] = validity
    doc.update(type="forecast", subject=subject, confidence=confidence)
    return doc


def outcome(intent: str, result: str = "rejected", *, final: bool = True) -> dict[str, Any]:
    doc = copy.deepcopy(OUTCOME)
    doc["envelope"].update(id=f"txn-{uuid.uuid4().hex[:12]}", intent=intent)
    doc.update(
        outcome=result,
        final=final,
        reasonCode="ACT-OK" if result == "acknowledgedVerified" else "ACT-REJECTED",
    )
    return doc


def proposal(
    target: str | Sequence[str] = "link-0041",
    *,
    action: str = PROFILE,
    parameters: Mapping[str, Any] | None = None,
    validity: float = 30.0,
    urgency: int = 1,
    confidence: float = 0.9,
    insights: Iterable[str] = (),
    objectives: Iterable[str] = ("link-availability",),
    constraints: Iterable[str] = ("min-capacity",),
    reason: str = "DEC-PREEMPT-FADE",
    rationale: bool = True,
    candidates: Iterable[logic_pb2.ProposedIntent] = (),
) -> logic_pb2.ProposedIntent:
    targets = [target] if isinstance(target, str) else list(target)
    p = logic_pb2.ProposedIntent(
        action_type="catalog://" + action, targets=targets, urgency=urgency, confidence=confidence
    )
    p.parameters.update(dict(parameters or {"profile": "qam-64"}))
    if validity:
        p.validity.FromTimedelta(timedelta(seconds=validity))
    if rationale:
        p.rationale.CopyFrom(
            logic_pb2.Rationale(
                insights=list(insights),
                objectives=list(objectives),
                constraints=list(constraints),
                reason_code=reason,
            )
        )
    p.candidates.extend(candidates)
    return p


def copy_of(
    state: common_pb2.AuthorityState.ValueType = common_pb2.CLOSED_LOOP_FULL,
    *,
    scope: Iterable[str] = LINKS,
    narrowed: Iterable[tuple[str, Mapping[str, Any]]] = (),
    held: Iterable[str] = (),
) -> authority_pb2.AuthoritySnapshot:
    """The enforced copy of instance A's authority."""
    snapshot = authority_pb2.AuthoritySnapshot(instance=A, generation=4, state=state, version=1)
    snapshot.control_scope.objects["mw-link"].ids.extend(scope)
    for action, bound in narrowed:
        override = snapshot.narrowed_bounds.add(action_type="catalog://" + action, cause="test")
        json_format.ParseDict(dict(bound), override.bound)
    snapshot.held.extend(held)
    return snapshot


class Authority:
    def __init__(self, snapshot: authority_pb2.AuthoritySnapshot | None) -> None:
        self.copy = snapshot

    def snapshot(self) -> AuthorityView:
        if self.copy is None:
            return AuthorityView(snapshot=None, unknown="no snapshot of the enforced copy yet")
        return AuthorityView(snapshot=self.copy)


class States:
    def __init__(self, objects: Mapping[str, Mapping[str, Any]] | None = None) -> None:
        self.objects = dict(objects) if objects is not None else {link: dict(STATE) for link in LINKS}

    async def read(self, objects: Sequence[str]) -> Mapping[str, KnownState]:
        return {o: KnownState(dict(self.objects[o])) for o in objects if o in self.objects}


class Logic:
    """A decision logic: by default, one proposal on each insight's subject, stepping the modulation down."""

    def __init__(
        self, answer: Callable[[logic_pb2.DecideRequest], Sequence[logic_pb2.ProposedIntent]] | None = None
    ) -> None:
        self.requests: list[logic_pb2.DecideRequest] = []
        self._answer = answer or (
            lambda r: [proposal(i.subject, insights=[i.envelope.id]) for i in r.insights]
        )

    async def invoke(self, capability: str, request: Message, deadline: float) -> Message:
        assert capability == "de" and isinstance(request, logic_pb2.DecideRequest)
        self.requests.append(request)
        return logic_pb2.DecideResponse(proposals=list(self._answer(request)))

    async def describe(self, deadline: float) -> logic_pb2.DescribeResponse:
        return logic_pb2.DescribeResponse()


class Bindings:
    def __init__(self) -> None:
        self.published: list[tuple[str, Mapping[str, Any]]] = []

    async def publish(self, binding: str, document: Mapping[str, Any]) -> None:
        self.published.append((binding, document))


Answer = fabric_pb2.Verdict | Exception | Callable[[dict[str, Any]], fabric_pb2.Verdict]


def verdict(
    kind: fabric_pb2.Verdict.Kind.ValueType, *, token: str = "", reason: str = "", retry: float | None = None
) -> fabric_pb2.Verdict:
    v = fabric_pb2.Verdict(
        kind=kind, verdict_id=f"vrd-{uuid.uuid4().hex[:8]}", reason_code=reason, token=token
    )
    if retry is not None:
        v.retry_at.FromDatetime(NOW + timedelta(seconds=retry))
    return v


def allow() -> fabric_pb2.Verdict:
    return verdict(fabric_pb2.Verdict.ALLOW, token=TOKEN, reason="FAB-NO-CONFLICT")


def modify(change: Callable[[dict[str, Any]], None]) -> Callable[[dict[str, Any]], fabric_pb2.Verdict]:
    def answer(document: dict[str, Any]) -> fabric_pb2.Verdict:
        modified = copy.deepcopy(document) | {"candidates": []}
        change(modified)
        v = verdict(fabric_pb2.Verdict.MODIFY, token=TOKEN, reason="FAB-PRIORITY")
        v.modified_intent = json.dumps(modified).encode()
        return v

    return answer


class Scripted:
    """A fabric that answers from a script; its last answer repeats."""

    def __init__(self, *answers: Answer) -> None:
        self.answers: list[Answer] = list(answers) or [allow()]
        self.submitted: list[dict[str, Any]] = []
        self.deadlines: list[float] = []

    async def health(self, deadline_s: float) -> fabric_pb2.HealthReply:
        return fabric_pb2.HealthReply(status=fabric_pb2.HealthReply.SERVING, resolver="scripted")

    async def submit(self, submission: fabric_pb2.Submission, deadline_s: float) -> fabric_pb2.Verdict:
        document = json.loads(submission.intent_envelope)
        self.submitted.append(document)
        self.deadlines.append(deadline_s)
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, Exception):
            raise answer
        if callable(answer):
            return answer(document)
        return answer


class Approvals:
    def __init__(self) -> None:
        self.recommendations: list[authority_pb2.Recommendation] = []

    async def recommend(
        self, recommendation: authority_pb2.Recommendation
    ) -> authority_pb2.RecommendationTicket:
        self.recommendations.append(recommendation)
        return authority_pb2.RecommendationTicket(recommendation_id=f"rec-{len(self.recommendations)}")

    async def decisions(
        self, instance: str, generation: int
    ) -> AsyncIterator[authority_pb2.ApprovalDecision]:
        for _ in ():
            yield authority_pb2.ApprovalDecision()


class Clock:
    def __init__(self, now: datetime = NOW) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


class Later:
    """The schedule of the submissions again: run by the test, with the clock moved to each one's time."""

    def __init__(self, clock: Clock) -> None:
        self.clock = clock
        self.pending: list[tuple[datetime, Callable[[], Awaitable[None]]]] = []

    def __call__(self, delay: float, work: Callable[[], Awaitable[None]]) -> None:
        self.pending.append((self.clock.now + timedelta(seconds=delay), work))

    async def run(self, rounds: int = 8) -> int:
        done = 0
        for _ in range(rounds):
            if not self.pending:
                break
            pending, self.pending = sorted(self.pending, key=lambda p: p[0]), []
            for at, work in pending:
                self.clock.now = max(self.clock.now, at)
                await work()
                done += 1
        return done


class Engine:
    """A Decision Engine in process: the pipeline, its runtime, the logic and what they report."""

    def __init__(
        self,
        store: StateStore,
        *,
        cfg: RuntimeConfig | None = None,
        logic: Logic | None = None,
        fabric: Any = None,
        authority: Authority | None = None,
        states: States | None = None,
        clock: Clock | None = None,
        approvals: bool = True,
        reporter: EventReporter | None = None,
    ) -> None:
        self.config = cfg or config()
        self.clock = clock or Clock()
        self.faults = FaultLog(listener=reporter.fault if reporter is not None else None)
        self.events: list[DecisionEvent] = []
        self.reporter = reporter
        self.logic = logic or Logic()
        self.fabric = fabric if fabric is not None else Scripted()
        self.authority = authority or Authority(copy_of())
        self.states = states or States()
        self.approvals = Approvals()
        self.bindings = Bindings()
        self.later = Later(self.clock)
        self.runtime = DecisionRuntime(
            self.config,
            faults=self.faults,
            report=self.report,
            store=store,
            fabric=self.fabric,
            states=self.states,
            authority=self.authority,
            bindings=self.bindings,
            approvals=self.approvals if approvals else None,
            wall=self.clock,
            schedule=self.later,
        )
        self.pipeline = CapabilityPipeline(
            self.config,
            self.logic,
            pre_gate=self.runtime.pre_gate,
            post_gate=self.runtime.post_gate,
            envelope=self.runtime.envelope,
            bindings=self.bindings,
            failure_policy=self.runtime.failure_policy,
            authority=self.authority,
            mediation=self.runtime.mediation,
            faults=self.faults,
            wall=self.clock,
        )

    def report(self, event: DecisionEvent) -> None:
        self.events.append(event)
        if self.reporter is not None:
            self.reporter.situation(event)

    async def feed(self, *documents: Mapping[str, Any], binding: str = INPUT) -> Cycle:
        cycles = [await self.pipeline.on_input(Inbound(binding, d)) for d in documents]
        return cycles[-1]

    def intents(self) -> list[Mapping[str, Any]]:
        return [d for b, d in self.bindings.published if b == OUTPUT]

    def codes(self) -> list[tuple[str, str]]:
        return [(e.reason_code, e.response) for e in self.events]

    def suppressed(self) -> list[str]:
        return [e.reason_code for e in self.events if e.situation == "suppressed"]


@pytest.fixture(scope="module")
def server() -> Iterator[Server]:
    with running() as instance:
        yield instance


def run[T](server: Server, work: Callable[[StateStore], Awaitable[T]]) -> T:
    """Runs the work with a state store of its own key space."""

    async def main() -> T:
        store = await StateStore.open(server.url, f"u6g:tx-1:tx-1-de-{uuid.uuid4().hex[:12]}:")
        try:
            return await work(store)
        finally:
            await store.close()

    return asyncio.run(main())


def ms(moment: datetime) -> int:
    return int(moment.timestamp() * 1000)


# The settings


def test_the_example_configuration_runs() -> None:
    s = check_settings(config())
    assert sorted(s.actions) == [PROFILE, POWER] and s.objectives == (
        "link-availability",
        "link-capacity-ratio",
    )
    assert s.max_validity_s == 60 and s.max_staleness_s == 5 and s.mediation_deadline_s == 0.5
    profile = s.actions[PROFILE]
    assert profile.stability is not None and profile.stability.max_step == 1
    assert profile.parameters[0].attribute == "modulation-profile"
    assert s.safe_intent is not None and s.intent_bindings == (OUTPUT,)


def _set(path: Sequence[str | int], value: Any) -> Callable[[dict[str, Any]], None]:
    def change(data: dict[str, Any]) -> None:
        node: Any = data
        for key in path[:-1]:
            node = node[key]
        node[path[-1]] = value

    return change


def _drop(path: Sequence[str | int]) -> Callable[[dict[str, Any]], None]:
    def change(data: dict[str, Any]) -> None:
        node: Any = data
        for key in path[:-1]:
            node = node[key]
        del node[path[-1]]

    return change


SAFE = ("decision", "policy", "safeIntent")
PARAMETER = ("decision", "actionSpace", 0, "parameters", 0)
POWER_PARAMETER = ("decision", "actionSpace", 1, "parameters", 0)


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (_drop(("decision",)), "decision settings"),
        (_set(("capability",), "ae"), "decision settings"),
        (_drop(SAFE), "selects the safe intent, and the descriptor declares none"),
        (_set((*SAFE, "action"), "transport/action/unknown@1.0.0"), "outside the action space"),
        (_set((*SAFE, "parameter"), "powerDbm"), "does not set"),
        (_set((*SAFE, "step"), 0), "step is zero"),
        (_set((*SAFE, "reasonCode"), "DEC-OTHER"), "is not declared"),
        (_drop(("gates", "redecisionBudget")), "redecisionBudget is missing"),
        (_set(("gates", "lowConfidence", "behavior"), "retry"), "is none of"),
        (_set(("gates", "redecisionBudget", "max"), 0), "allows none"),
        (_set((*PARAMETER, "min"), 1), "both permitted values and a range"),
        (_drop((*POWER_PARAMETER, "max")), "without its min or its max"),
        (_set((*POWER_PARAMETER, "min"), 30), "the min exceeds the max"),
        (_set(("stability", 0, "action"), "transport/action/unknown@1.0.0"), "outside the action space"),
        (_drop(("fabric",)), "no fabric endpoint"),
        (_drop(("reasonCodes",)), "no reason code"),
        (_set(("outputs",), []), "no output binding"),
    ],
)
def test_settings_the_runtime_could_not_enforce_are_refused(
    change: Callable[[dict[str, Any]], None], message: str
) -> None:
    with pytest.raises(ConfigurationError, match=message):
        check_settings(config(change))


# The post-gate ([FW] 6.3, 6.5)

CHECKS = ("contract", "bounds", "scope", "constraint", "rationale", "validity", "stability")
CODE_OF = {
    "contract": "POST-CONTRACT",
    "bounds": "POST-BOUNDS",
    "scope": "POST-SCOPE",
    "constraint": "POST-CONSTRAINT",
    "rationale": "POST-RATIONALE",
    "validity": "POST-BOUNDS",
    "stability": "POST-STABILITY",
}


@pytest.mark.property
@settings(max_examples=80, deadline=None)
@given(failing=st.sets(st.sampled_from(CHECKS)), validity=st.sampled_from([0.0, 61.0, 3600.0]))
def test_fw_6_5_the_post_gate_suppresses_at_the_first_failing_check_in_order(
    server: Server, failing: set[str], validity: float
) -> None:
    """[FW] 6.3 and 6.5: a proposal leaves within its action space, bounds, control scope and constraints,
    with a rationale of supplied evidence, a validity within the longest declared and the stability controls
    holding; the first check of Section 11.3 that fails suppresses it, with its reason code, and counts the
    conformance fault suppressedIntent."""
    evidence = insight("link-0041")
    target = "link-0099" if "scope" in failing else ("link-0042" if "constraint" in failing else "link-0041")
    profile = "qam-2048" if "bounds" in failing else ("qpsk" if "stability" in failing else "qam-64")
    answer = proposal(
        target,
        parameters={"profile": profile},
        validity=validity if "validity" in failing else 30.0,
        insights=["ins-unsupplied"] if "rationale" in failing else [evidence["envelope"]["id"]],
        rationale="contract" not in failing,
    )
    states = States({"link-0041": STATE, "link-0042": {**STATE, "capacity": 300.0}})

    async def work(store: StateStore) -> tuple[Engine, Cycle]:
        engine = Engine(store, logic=Logic(lambda r: [answer]), states=states)
        return engine, await engine.feed(evidence)

    engine, cycle = run(server, work)
    first = next((c for c in CHECKS if c in failing), None)
    if first is None:
        assert cycle.outcome is Outcome.PUBLISHED and len(engine.intents()) == 1
        assert engine.suppressed() == [] and engine.faults.conformance("suppressedIntent") == 0
    else:
        assert cycle.outcome is Outcome.QUIET and engine.intents() == [] and engine.fabric.submitted == []
        assert engine.suppressed() == [CODE_OF[first]]
        assert engine.faults.conformance("suppressedIntent") == 1


def test_the_published_intent_carries_the_envelope_the_platform_computes(server: Server) -> None:
    evidence = insight("link-0041")

    async def work(store: StateStore) -> Engine:
        engine = Engine(store)
        await engine.feed(evidence)
        return engine

    engine = run(server, work)
    (intent,) = engine.intents()
    envelope = intent["envelope"]
    assert envelope["contract"] == "catalog://transport/contract/link-intent@1.1.0"
    assert envelope["producer"] == A and envelope["generation"] == 4 and envelope["id"].startswith("int-")
    assert envelope["formed"] == iso(NOW) and envelope["validUntil"] == iso(NOW + timedelta(seconds=30))
    assert envelope["objective"] == "link-availability" and envelope["urgency"] == 1
    assert envelope["confidence"] == 0.9
    assert envelope["rationale"] == {
        "insights": [evidence["envelope"]["id"]],
        "objectives": ["link-availability"],
        "constraints": ["min-capacity"],
        "reasonCode": "DEC-PREEMPT-FADE",
    }
    quality = envelope["inputQuality"]
    assert quality["contributing"] == [evidence["envelope"]["id"]] and quality["minCoverage"] == 0.9
    assert quality["degraded"] is False and quality["maxStalenessS"] == pytest.approx(0.9)
    assert envelope["redecision"] == {"objective": "link-availability", "used": 0, "max": 3, "window": "PT1H"}
    assert envelope["verdict"]["kind"] == "allow" and envelope["verdict"]["token"] == TOKEN
    assert envelope["correlation"].startswith("cor-") and len(envelope["traceparent"]) == 55
    (submitted,) = engine.fabric.submitted
    assert (
        not set(AFTER_MEDIATION) & set(submitted["envelope"])
        and submitted["envelope"]["id"] == envelope["id"]
    )
    assert engine.fabric.deadlines == [0.5]
    Intent.model_validate(intent)


@pytest.mark.parametrize(
    ("snapshot", "action", "parameters", "code"),
    [
        (
            copy_of(
                narrowed=[(PROFILE, {"parameter": "catalog://" + MODULATION, "allowed": ["qpsk", "qam-16"]})]
            ),
            PROFILE,
            {"profile": "qam-64"},
            "POST-BOUNDS",
        ),
        (
            copy_of(narrowed=[(POWER, {"parameter": "catalog://" + TX_POWER, "max": 15})]),
            POWER,
            {"powerDbm": 17},
            "POST-BOUNDS",
        ),
        (copy_of(), POWER, {"powerDbm": 17.5}, "POST-BOUNDS"),
        (copy_of(), POWER, {"powerDbm": 17, "profile": "qpsk"}, "POST-BOUNDS"),
        (copy_of(), "transport/action/set-unknown@1.0.0", {"profile": "qam-64"}, "POST-BOUNDS"),
        (copy_of(held=[f"link-0041/{MODULATION}"]), PROFILE, {"profile": "qam-64"}, "POST-SCOPE"),
        (copy_of(scope=["link-0042"]), PROFILE, {"profile": "qam-64"}, "POST-SCOPE"),
    ],
)
def test_bounds_and_scope_as_the_authority_narrows_them(
    server: Server,
    snapshot: authority_pb2.AuthoritySnapshot,
    action: str,
    parameters: dict[str, Any],
    code: str,
) -> None:
    evidence = insight("link-0041")
    answer = proposal(
        "link-0041", action=action, parameters=parameters, insights=[evidence["envelope"]["id"]]
    )

    async def work(store: StateStore) -> Engine:
        engine = Engine(store, logic=Logic(lambda r: [answer]), authority=Authority(snapshot))
        await engine.feed(evidence)
        return engine

    engine = run(server, work)
    assert engine.intents() == [] and engine.suppressed() == [code]


def test_the_logic_sees_the_action_space_as_the_authority_narrows_it(server: Server) -> None:
    snapshot = copy_of(
        narrowed=[
            (PROFILE, {"parameter": "catalog://" + MODULATION, "allowed": ["qpsk", "qam-16", "qam-64"]})
        ],
        held=[f"link-0042/{TX_POWER}"],
    )

    async def work(store: StateStore) -> Engine:
        engine = Engine(store, authority=Authority(snapshot))
        await engine.feed(insight("link-0041"))
        return engine

    engine = run(server, work)
    (request,) = engine.logic.requests
    space = {a.action_type: a for a in request.action_space.actions}
    profile = space["catalog://" + PROFILE]
    assert list(profile.targets) == list(LINKS)
    assert [v.string_value for v in profile.parameters[0].allowed] == ["qpsk", "qam-16", "qam-64"]
    assert profile.parameters[0].step.number_value == 1
    power = space["catalog://" + POWER]
    assert list(power.targets) == ["link-0041"]
    assert (power.parameters[0].min.number_value, power.parameters[0].max.number_value) == (5, 24)
    assert [o.objective for o in request.objectives] == ["link-availability", "link-capacity-ratio"]
    assert {s.object: dict(s.attributes) for s in request.controlled_objects}["link-0041"][
        "modulation-profile"
    ] == "qam-256"
    assert json_format.MessageToDict(request.parameters) == {"risk_threshold": 0.25, "minCapacityMbps": 400}


def test_urgency_beyond_the_declared_levels_is_out_of_bounds(server: Server) -> None:
    evidence = insight()
    answer = proposal(insights=[evidence["envelope"]["id"]], urgency=3)

    async def work(store: StateStore) -> Engine:
        engine = Engine(store, logic=Logic(lambda r: [answer]))
        await engine.feed(evidence)
        return engine

    assert run(server, work).suppressed() == ["POST-BOUNDS"]


def test_a_constraint_whose_values_are_unknown_does_not_hold(server: Server) -> None:
    evidence = insight()
    states = States({"link-0041": {"modulation-profile": "qam-256", "tx-power": 18}})

    async def work(store: StateStore) -> Engine:
        engine = Engine(store, states=states)
        await engine.feed(evidence)
        return engine

    engine = run(server, work)
    assert engine.suppressed() == ["POST-CONSTRAINT"]
    assert "is not known to hold" in next(e.detail for e in engine.events if e.situation == "suppressed")


def test_a_candidate_that_fails_a_check_is_dropped_and_the_intent_keeps_the_others(server: Server) -> None:
    evidence = insight()
    good = proposal("link-0042")
    bad = proposal("link-0099")
    answer = proposal(insights=[evidence["envelope"]["id"]], candidates=[good, bad])

    async def work(store: StateStore) -> Engine:
        engine = Engine(store, logic=Logic(lambda r: [answer]))
        await engine.feed(evidence)
        return engine

    engine = run(server, work)
    (intent,) = engine.intents()
    assert intent["candidates"] == [
        {"actionType": "catalog://" + PROFILE, "targets": ["link-0042"], "parameters": {"profile": "qam-64"}}
    ]
    assert engine.suppressed() == ["POST-SCOPE"] and engine.faults.conformance("suppressedIntent") == 1


# The stability controls against the state store (Section 11.4)


async def executed(
    store: StateStore, target: str, *, ago: float, direction: int, action: str = PROFILE
) -> None:
    """The Actuator's record of an execution on a target, some seconds before now."""
    await store.cooldown_check(
        catalog_identity(action),
        target,
        now_ms=ms(NOW - timedelta(seconds=ago)),
        interval_ms=0,
        hold_ms=0,
        direction=direction,
        record=True,
        value="{}",
        generation=4,
    )


@pytest.mark.parametrize(
    ("history", "parameters", "action", "published"),
    [
        ([("cooldown", 60, -1)], {"profile": "qam-64"}, PROFILE, False),  # within the cooldown, PT5M
        ([("cooldown", 360, -1)], {"profile": "qam-64"}, PROFILE, True),  # the same direction after it
        ([("cooldown", 360, 1)], {"profile": "qam-64"}, PROFILE, False),  # a reversal within the hold, PT15M
        ([("cooldown", 960, 1)], {"profile": "qam-64"}, PROFILE, True),  # a reversal after the hold
        ([("rate", 4, 0)], {"profile": "qam-64"}, PROFILE, False),  # four executions within the hour
        ([("rate", 3, 0)], {"profile": "qam-64"}, PROFILE, True),
        ([], {"profile": "qam-16"}, PROFILE, False),  # two steps; the largest is one
        ([], {"powerDbm": 22}, POWER, False),  # four dB; the largest is three
        ([], {"powerDbm": 21}, POWER, True),
    ],
)
def test_the_stability_controls_hold_against_the_executions_recorded(
    server: Server,
    history: list[tuple[str, int, int]],
    parameters: dict[str, Any],
    action: str,
    published: bool,
) -> None:
    evidence = insight()
    answer = proposal(action=action, parameters=parameters, insights=[evidence["envelope"]["id"]])

    async def work(store: StateStore) -> Engine:
        for kind, amount, direction in history:
            if kind == "cooldown":
                await executed(store, "link-0041", ago=amount, direction=direction)
            else:
                for i in range(amount):
                    await store.rate_check(
                        catalog_identity(action),
                        "link-0041",
                        now_ms=ms(NOW - timedelta(minutes=10 * (i + 1))),
                        window_ms=3_600_000,
                        largest=10,
                        reserve=True,
                    )
        engine = Engine(store, logic=Logic(lambda r: [answer]))
        await engine.feed(evidence)
        return engine

    engine = run(server, work)
    assert (len(engine.intents()) == 1) is published
    assert engine.suppressed() == ([] if published else ["POST-STABILITY"])


@pytest.mark.parametrize(("power", "published"), [(19, True), (20, False)])
def test_the_authority_narrows_the_largest_step_of_one_parameter(
    server: Server, power: int, published: bool
) -> None:
    """A bound's step is the largest change per execution: one dB here, below the action type's three."""
    evidence = insight()
    snapshot = copy_of(narrowed=[(POWER, {"parameter": "catalog://" + TX_POWER, "step": 1})])
    answer = proposal(action=POWER, parameters={"powerDbm": power}, insights=[evidence["envelope"]["id"]])

    async def work(store: StateStore) -> Engine:
        engine = Engine(store, logic=Logic(lambda r: [answer]), authority=Authority(snapshot))
        await engine.feed(evidence)
        return engine

    engine = run(server, work)
    assert (len(engine.intents()) == 1) is published
    space = {a.action_type: a for a in engine.logic.requests[0].action_space.actions}
    assert space["catalog://" + POWER].parameters[0].step.number_value == 1
    assert space["catalog://" + PROFILE].parameters[0].step.number_value == 1


def test_an_unknown_current_value_fails_the_largest_step(server: Server) -> None:
    evidence = insight()
    states = States({"link-0041": {"tx-power": 18, "capacity": 900.0}})

    async def work(store: StateStore) -> Engine:
        engine = Engine(store, states=states)
        await engine.feed(evidence)
        return engine

    engine = run(server, work)
    assert engine.suppressed() == ["POST-STABILITY"]
    assert "is unknown" in next(e.detail for e in engine.events if e.situation == "suppressed")


# The pre-gate ([FW] 3.4.7, 6.4, 6.7)


@pytest.mark.parametrize(
    "state",
    [
        common_pb2.AUTHORITY_STATE_UNSPECIFIED,
        common_pb2.ADMITTED_NOT_ACTIVE,
        common_pb2.MONITORING_ONLY,
        common_pb2.SUSPENDED,
        common_pb2.TERMINATED,
    ],
)
def test_fw_3_4_7_a_state_without_decisions_refuses_before_the_logic(
    server: Server, state: common_pb2.AuthorityState.ValueType
) -> None:
    async def work(store: StateStore) -> tuple[Engine, Cycle]:
        engine = Engine(store, authority=Authority(copy_of(state)))
        return engine, await engine.feed(insight())

    engine, cycle = run(server, work)
    assert cycle.outcome is Outcome.REFUSED and engine.logic.requests == [] and engine.intents() == []
    assert engine.codes() == [("PRE-AUTHORITY-STATE", "noAction")]


def test_fw_3_4_7_an_unknown_authority_stops_decisions(server: Server) -> None:
    async def work(store: StateStore) -> tuple[Engine, Cycle]:
        engine = Engine(store, authority=Authority(None))
        return engine, await engine.feed(insight())

    engine, cycle = run(server, work)
    assert cycle.outcome is Outcome.REFUSED and engine.logic.requests == []
    assert engine.codes() == [("PRE-AUTHORITY-UNKNOWN", "noAction")]


@pytest.mark.property
@settings(max_examples=72, deadline=None)
@given(
    coverage=st.sampled_from([0.5, 0.9]),
    flagged=st.booleans(),
    confidence=st.sampled_from([0.5, 0.95]),
    on_degraded=st.sampled_from(RESPONSES),
    on_low=st.sampled_from(RESPONSES),
)
def test_fw_6_7_degraded_evidence_and_low_confidence_are_evaluated_apart(
    server: Server, coverage: float, flagged: bool, confidence: float, on_degraded: str, on_low: str
) -> None:
    """[FW] 6.4 and 6.7: degraded evidence and low confidence are two checks, each with its declared
    response, so that a model confident on degraded evidence still meets the first. The first response other
    than advisory decides; advisory sends the intents to approval."""

    def change(data: dict[str, Any]) -> None:
        data["gates"]["degradedEvidence"]["behavior"] = on_degraded
        data["gates"]["lowConfidence"]["behavior"] = on_low

    evidence = insight(coverage=coverage, degraded=flagged, confidence=confidence)

    async def work(store: StateStore) -> tuple[Engine, Cycle]:
        engine = Engine(store, cfg=config(change))
        return engine, await engine.feed(evidence)

    engine, cycle = run(server, work)
    situations = []
    if coverage < 0.8 or flagged:
        situations.append(("PRE-DEGRADED-EVIDENCE", on_degraded))
    if confidence < 0.6:
        situations.append(("PRE-LOW-CONFIDENCE", on_low))
    expected, advisory, deciding = [], False, None
    for code, response in situations:
        expected.append((code, response))
        if response == "advisory":
            advisory = True
            continue
        deciding = response
        break
    taken = [c for c in engine.codes() if c[1] in RESPONSES]
    assert taken == expected
    formed = engine.approvals.recommendations if advisory else engine.intents()
    if deciding == "noAction":
        assert cycle.outcome is Outcome.REFUSED and engine.logic.requests == [] and formed == []
    elif deciding == "safeIntent":
        assert engine.logic.requests == [] and len(formed) == 1
    else:
        assert len(engine.logic.requests) == 1 and len(formed) == 1


def test_fw_6_4_degraded_evidence_runs_the_declared_safe_intent(server: Server) -> None:
    evidence = insight(coverage=0.5)

    async def work(store: StateStore) -> Engine:
        engine = Engine(store)
        await engine.feed(evidence)
        return engine

    engine = run(server, work)
    assert engine.logic.requests == []
    (intent,) = engine.intents()
    assert intent["actionType"] == "catalog://" + PROFILE and intent["targets"] == ["link-0041"]
    assert intent["parameters"] == {"profile": "qam-64"}  # one step down from qam-256
    envelope = intent["envelope"]
    assert envelope["rationale"]["reasonCode"] == "DEC-SAFE-DEGRADED-EVIDENCE"
    assert envelope["rationale"]["insights"] == [evidence["envelope"]["id"]]
    assert envelope["urgency"] == 0 and envelope["validUntil"] == iso(NOW + timedelta(seconds=60))
    assert ("PRE-DEGRADED-EVIDENCE", "safeIntent") in engine.codes()


def test_a_safe_intent_at_the_bound_or_on_an_unknown_value_is_no_action(server: Server) -> None:
    states = States({"link-0041": {**STATE, "modulation-profile": "qpsk"}})

    async def work(store: StateStore) -> tuple[Engine, Cycle]:
        engine = Engine(store, states=states)
        return engine, await engine.feed(insight(coverage=0.5))

    engine, cycle = run(server, work)
    assert cycle.outcome is Outcome.REFUSED and engine.intents() == []
    assert engine.codes() == [("PRE-DEGRADED-EVIDENCE", "noAction")]


@pytest.mark.parametrize(("response", "published"), [("noAction", 0), ("safeIntent", 1)])
def test_an_insight_older_than_its_freshness_is_unavailable(
    server: Server, response: str, published: int
) -> None:
    async def work(store: StateStore) -> tuple[Engine, Cycle]:
        engine = Engine(store, cfg=config(_set(("decision", "policy", "unavailableInsight"), response)))
        return engine, await engine.feed(insight(age=10.0))

    engine, cycle = run(server, work)
    assert cycle.outcome is (Outcome.REFUSED if response == "noAction" else Outcome.PUBLISHED)
    assert engine.logic.requests == [] and len(engine.intents()) == published
    assert ("PRE-UNAVAILABLE-INSIGHT", response) in engine.codes()


def test_an_insight_outside_its_models_validity_leaves_the_evidence(server: Server) -> None:
    invalid, valid = insight("link-0041", validity="outside"), insight("link-0042")

    async def work(store: StateStore) -> tuple[Engine, Cycle, Cycle]:
        engine = Engine(store)
        first = await engine.feed(invalid)
        return engine, first, await engine.feed(valid)

    engine, first, second = run(server, work)
    assert first.outcome is Outcome.REFUSED
    assert engine.codes()[:2] == [("PRE-MODEL-INVALID", "removed"), ("PRE-UNAVAILABLE-INSIGHT", "noAction")]
    removed = next(e for e in engine.events if e.reason_code == "PRE-MODEL-INVALID")
    assert removed.detail.startswith(invalid["envelope"]["id"])
    (request,) = engine.logic.requests
    assert [i.envelope.id for i in request.insights] == [valid["envelope"]["id"]]
    assert second.outcome is Outcome.PUBLISHED


def test_an_outcome_holds_its_cycle_and_reaches_the_logic_with_the_next_call(server: Server) -> None:
    async def work(store: StateStore) -> tuple[Engine, Cycle]:
        engine = Engine(store)
        held = await engine.feed(outcome("int-a90c33f1", "acknowledgedVerified"), binding=OUTCOMES)
        await engine.feed(insight())
        return engine, held

    engine, held = run(server, work)
    assert held.outcome is Outcome.HELD
    (request,) = engine.logic.requests
    assert [f.envelope.intent for f in request.feedback] == ["int-a90c33f1"]


# The budget of re-decisions ([FW] 6.6)

STEPS = st.lists(
    st.sampled_from(
        ["intent", "rejected", "acknowledgedUnverified", "unresolved", "acknowledgedVerified", "provisional"]
    ),
    min_size=1,
    max_size=12,
)


@pytest.mark.property
@settings(max_examples=60, deadline=None)
@given(steps=STEPS)
def test_fw_6_6_intents_after_failed_outcomes_spend_the_budget_and_stop_at_its_maximum(
    server: Server, steps: list[str]
) -> None:
    """[FW] 6.6: every intent formed for an objective after a rejected, unverified or unresolved outcome
    counts as a re-decision; a verified outcome ends the count; at the maximum within the window the
    objective's decisions stop and ObjectiveUnachievable is reported. A provisional outcome changes
    nothing."""

    async def work(store: StateStore) -> tuple[Engine, list[bool], list[int], int]:
        engine = Engine(store)
        published: list[bool] = []
        used: list[int] = []
        last: str | None = None
        for step in steps:
            if step == "intent":
                before = len(engine.intents())
                await engine.feed(insight())
                published.append(len(engine.intents()) > before)
                if published[-1]:
                    last = engine.intents()[-1]["envelope"]["id"]
                    used.append(engine.intents()[-1]["envelope"]["redecision"]["used"])
            elif last is not None:
                final = step != "provisional"
                result = "rejected" if step == "provisional" else step
                await engine.feed(outcome(last, result, final=final), binding=OUTCOMES)
        count = await store.budget_count("link-availability", now_ms=ms(NOW), window_ms=3_600_000)
        return engine, published, used, count

    engine, published, used, count = run(server, work)
    flagged, spent, intent_seen = False, 0, False
    expected: list[bool] = []
    levels: list[int] = []
    for step in steps:
        if step == "intent":
            if spent >= 3:
                expected.append(False)
                continue
            if flagged:
                spent += 1
            expected.append(True)
            levels.append(spent)
            intent_seen = True
        elif intent_seen and step != "provisional":
            flagged = step != "acknowledgedVerified"
    assert published == expected and used == levels and count == spent
    assert engine.runtime.flagged == ({"link-availability"} if flagged else set())
    unachievable = [e for e in engine.events if e.response == "objectiveUnachievable"]
    assert len(unachievable) == (1 if spent >= 3 else 0)
    assert all(e.objective == "link-availability" for e in unachievable), "the objective its budget names"
    stopped = [e for e in engine.events if e.response == "suppressed"]
    assert [e.reason_code for e in stopped] == ["PRE-BUDGET"] * expected.count(False)
    assert all(e.objective == "link-availability" for e in stopped)


def test_only_the_window_resets_the_budget_and_it_outlives_the_runtime(server: Server) -> None:
    async def work(store: StateStore) -> tuple[Engine, Engine, list[int]]:
        engine = Engine(store)
        for _ in range(4):
            await engine.feed(insight())
            await engine.feed(outcome(engine.intents()[-1]["envelope"]["id"], "rejected"), binding=OUTCOMES)
        sizes = [len(engine.intents())]
        await engine.feed(insight())
        sizes.append(len(engine.intents()))
        again = Engine(store)  # a new runtime of the same instance: the count is in the store
        await again.feed(insight())
        sizes.append(len(again.intents()))
        again.clock.now = NOW + timedelta(hours=1, seconds=1)
        await again.feed(insight(at=again.clock.now))
        sizes.append(len(again.intents()))
        return engine, again, sizes

    engine, again, sizes = run(server, work)
    assert sizes == [4, 4, 0, 1]  # the first and three re-decisions; then stopped, here and after a restart
    assert [o.objective for o in again.logic.requests[0].objectives] == ["link-capacity-ratio"]
    assert ("PRE-BUDGET", "objectiveUnachievable") in engine.codes()


# Mediation ([FW] 6.3.1, 6.3.3)

BEHAVIORS: dict[str, Callable[[], Answer]] = {
    "allow": allow,
    "allow-without-token": lambda: verdict(fabric_pb2.Verdict.ALLOW, reason="FAB-NO-CONFLICT"),
    "modify": lambda: modify(lambda d: d.update(targets=["link-0042"])),
    "modify-outside-scope": lambda: modify(lambda d: d.update(targets=["link-0099"])),
    "modify-outside-bounds": lambda: modify(lambda d: d.update(parameters={"profile": "qam-2048"})),
    "modify-envelope": lambda: modify(lambda d: d["envelope"].update(urgency=2)),
    "defer": lambda: verdict(fabric_pb2.Verdict.DEFER, reason="FAB-OCCUPIED", retry=10.0),
    "defer-beyond-validity": lambda: verdict(fabric_pb2.Verdict.DEFER, reason="FAB-OCCUPIED", retry=120.0),
    "deny": lambda: verdict(fabric_pb2.Verdict.DENY, reason="FAB-PRIORITY"),
    "no-kind": lambda: verdict(fabric_pb2.Verdict.KIND_UNSPECIFIED),
    "silent": lambda: FabricUnavailable("DEADLINE_EXCEEDED: no answer"),
    "stale": lambda: FabricRefused("GEN-STALE", "FAILED_PRECONDITION: retired"),
    "unregistered": lambda: FabricRefused("FAB-NOT-REGISTERED", "FAILED_PRECONDITION"),
    "identity": lambda: FabricRefused("FAB-IDENTITY", "PERMISSION_DENIED"),
    "malformed": lambda: FabricRefused("FAB-MALFORMED", "INVALID_ARGUMENT"),
    "internal": lambda: FabricRefused(None, "INTERNAL: no reason code"),
}


@pytest.mark.property
@settings(max_examples=120, deadline=None)
@given(
    script=st.lists(st.sampled_from(sorted(BEHAVIORS)), min_size=1, max_size=4),
    response=st.sampled_from(["defer", "safeIntent", "abandon"]),
)
def test_fw_6_3_1_mediation_fails_closed(server: Server, script: list[str], response: str) -> None:
    """[FW] 6.3.1 and 6.3.3: whatever the fabric answers, an intent is published only with a permitting
    verdict and its token, after mediation wrote its correlation and trace context; a modification is the
    same intent with another content, within the agent's own bounds and scope, or it counts as a denial."""

    async def work(store: StateStore) -> Engine:
        cfg = config(_set(("decision", "policy", "unresolvedConflict"), response))
        engine = Engine(store, cfg=cfg, fabric=Scripted(*(BEHAVIORS[b]() for b in script)))
        await engine.feed(insight())
        await engine.later.run()
        return engine

    engine = run(server, work)
    submitted = {d["envelope"]["id"]: d for d in engine.fabric.submitted}
    for intent in engine.intents():
        envelope = intent["envelope"]
        assert envelope["verdict"]["kind"] in ("allow", "modify") and envelope["verdict"]["token"] == TOKEN
        assert envelope["correlation"].startswith("cor-") and envelope["traceparent"]
        assert intent["targets"][0] in LINKS and intent["parameters"] == {"profile": "qam-64"}
        mine = {k: v for k, v in envelope.items() if k not in AFTER_MEDIATION}
        assert mine == submitted[envelope["id"]]["envelope"]
        Intent.model_validate(intent)
    assert len(engine.intents()) <= len(engine.fabric.submitted)
    if script[0] in ("stale", "unregistered", "identity", "malformed"):
        assert engine.intents() == [] and engine.runtime.deferred == () and len(engine.fabric.submitted) == 1


def test_a_modification_within_the_bounds_is_published_with_its_verdict(server: Server) -> None:
    async def work(store: StateStore) -> Engine:
        engine = Engine(store, fabric=Scripted(BEHAVIORS["modify"]()))
        await engine.feed(insight())
        return engine

    engine = run(server, work)
    (intent,) = engine.intents()
    assert intent["targets"] == ["link-0042"] and intent["envelope"]["verdict"]["kind"] == "modify"


@pytest.mark.parametrize("behavior", ["modify-outside-scope", "modify-outside-bounds", "modify-envelope"])
def test_fw_6_3_3_a_modification_outside_the_agents_bounds_counts_as_a_denial(
    server: Server, behavior: str
) -> None:
    async def work(store: StateStore) -> Engine:
        cfg = config(_set(("decision", "policy", "unresolvedConflict"), "abandon"))
        engine = Engine(store, cfg=cfg, fabric=Scripted(BEHAVIORS[behavior]()))
        await engine.feed(insight())
        return engine

    engine = run(server, work)
    assert engine.intents() == []
    assert [r for c, r in engine.codes() if r == "abandon"] == ["abandon"]


def test_a_deferred_intent_is_submitted_again_at_retry_at(server: Server) -> None:
    async def work(store: StateStore) -> tuple[Engine, int]:
        engine = Engine(store, fabric=Scripted(BEHAVIORS["defer"](), allow()))
        await engine.feed(insight())
        waiting = len(engine.runtime.deferred)
        await engine.later.run()
        return engine, waiting

    engine, waiting = run(server, work)
    assert waiting == 1 and engine.runtime.deferred == ()
    first, second = engine.fabric.submitted
    assert first == second and engine.clock.now == NOW + timedelta(seconds=10)
    (intent,) = engine.intents()
    assert intent["envelope"]["id"] == first["envelope"]["id"]


@pytest.mark.parametrize("code", ["GEN-STALE", "FAB-NOT-REGISTERED", "FAB-IDENTITY", "FAB-MALFORMED"])
def test_refusals_of_generation_registration_identity_and_form_drop_the_intent(
    server: Server, code: str
) -> None:
    async def work(store: StateStore) -> Engine:
        engine = Engine(store, fabric=Scripted(FabricRefused(code, "refused")))
        await engine.feed(insight())
        return engine

    engine = run(server, work)
    assert engine.intents() == [] and engine.runtime.deferred == ()
    assert engine.codes()[-1] == (code, "dropped")


@pytest.mark.parametrize("response", ["defer", "safeIntent", "abandon"])
def test_the_declared_response_to_an_unresolved_conflict(server: Server, response: str) -> None:
    async def work(store: StateStore) -> Engine:
        cfg = config(_set(("decision", "policy", "unresolvedConflict"), response))
        engine = Engine(
            store,
            cfg=cfg,
            fabric=Scripted(verdict(fabric_pb2.Verdict.DENY, reason="FAB-PRIORITY"), allow()),
            logic=Logic(
                lambda r: [proposal(parameters={"profile": "qam-1024"}, insights=[r.insights[0].envelope.id])]
            ),
        )
        await engine.feed(insight())
        await engine.later.run()
        return engine

    engine = run(server, work)
    intents = engine.intents()
    if response == "abandon":
        assert intents == [] and len(engine.fabric.submitted) == 1
    elif response == "defer":
        (intent,) = intents
        assert intent["parameters"] == {"profile": "qam-1024"}
        assert intent["envelope"]["id"] == engine.fabric.submitted[0]["envelope"]["id"]
    else:
        (intent,) = intents
        assert intent["parameters"] == {"profile": "qam-64"}  # the safe intent: one step down from qam-256
        assert intent["envelope"]["rationale"]["reasonCode"] == "DEC-SAFE-DEGRADED-EVIDENCE"
        assert intent["envelope"]["id"] != engine.fabric.submitted[0]["envelope"]["id"]
        assert intent["envelope"]["validUntil"] == engine.fabric.submitted[0]["envelope"]["validUntil"]
    assert ("FAB-PRIORITY", response) in engine.codes()


def test_the_mediation_deadline_is_shortened_to_the_remaining_validity(server: Server) -> None:
    async def work(store: StateStore) -> Engine:
        engine = Engine(
            store, logic=Logic(lambda r: [proposal(validity=0.25, insights=[r.insights[0].envelope.id])])
        )
        await engine.feed(insight())
        return engine

    assert run(server, work).fabric.deadlines == [pytest.approx(0.25)]


# Over gRPC, with the reference mediator of work item 1.14


def de(instance: str) -> str:
    return InstanceName.parse(instance).workload_identity(TRUST, "de")


def registration(instance: str, rank: int) -> fabric_pb2.Registration:
    r = fabric_pb2.Registration(
        instance=instance,
        generation=4,
        descriptor_digest="sha256:" + "5c0d" * 16,
        policy=fabric_pb2.Registration.PRIORITY,
        band=common_pb2.PriorityBand(name=f"band-{rank}", rank=rank),
        admitting_aiml_domain="aiml-1",
    )
    for link in LINKS:
        for parameter in (MODULATION, TX_POWER):
            r.control_parameters.add(object=link, parameter="catalog://" + parameter)
    r.objective_kpis.add(
        kpi="catalog://kpi/link-availability@1.0.0",
        objects=list(LINKS),
        direction=fabric_pb2.ObjectiveKpi.HOLD_ABOVE,
    )
    return r


def occupant(validity: float) -> fabric_pb2.Submission:
    """An intent of agent B, which outranks A, on the modulation of link-0041."""
    doc = copy.deepcopy(EXAMPLE_INTENT)
    for name in AFTER_MEDIATION:
        doc["envelope"].pop(name, None)
    doc["envelope"].update(
        id=f"int-{uuid.uuid4().hex[:12]}",
        producer=B,
        formed=iso(NOW),
        validUntil=iso(NOW + timedelta(seconds=validity)),
    )
    return fabric_pb2.Submission(intent_envelope=json.dumps(doc).encode())


@dataclass
class Endpoint:
    mediator: Mediator
    service: FabricService
    fabric: GrpcFabric
    address: str

    def last_mile(self) -> LastMile:
        actuator = InstanceName.parse(A).workload_identity(TRUST, "act")
        return LastMile(actuator, A, 4, {MEDIATOR.issuer: self.service.key_set()})


@asynccontextmanager
async def endpoint(
    clock: Clock, *, registered: bool = True, port: int | None = None
) -> AsyncIterator[Endpoint]:
    """The reference mediator on a local port; the Decision Engine's identity stands in for mutual TLS."""
    mediator = Mediator(MEDIATOR, ACTIONS, wall=lambda: clock.now.timestamp())
    if registered:
        mediator.register(registration(A, 2), ADMISSION)
        mediator.register(registration(B, 1), ADMISSION)
    service = FabricService(mediator, LocalSigner.generate(), identify=lambda context: de(A))
    server = grpc.aio.server()
    fabric_pb2_grpc.add_ConflictFabricServicer_to_server(service, server)
    bound = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    address = f"127.0.0.1:{port or bound}"
    channel = grpc.aio.insecure_channel(address)
    try:
        yield Endpoint(mediator, service, GrpcFabric(channel), address)
    finally:
        await channel.close()
        await server.stop(None)


def test_over_grpc_an_allowed_intent_carries_a_token_the_actuator_accepts(server: Server) -> None:
    async def work(store: StateStore) -> tuple[Engine, Endpoint]:
        clock = Clock()
        async with endpoint(clock) as e:
            engine = Engine(store, fabric=e.fabric, clock=clock)
            await engine.feed(insight())
            return engine, e

    engine, e = run(server, work)
    (intent,) = engine.intents()
    claims = check_token(
        intent["envelope"]["verdict"]["token"],
        intent,
        e.last_mile(),
        now=NOW.timestamp(),
        used=MemoryUsedTokens(),
    )
    assert claims.verdict == "allow" and claims.verdict_id == intent["envelope"]["verdict"]["ref"]
    assert e.mediator.verdicts[(A, "allow")] == 1


def test_over_grpc_an_occupied_parameter_defers_the_intent_until_the_occupant_ends(server: Server) -> None:
    async def work(store: StateStore) -> tuple[Engine, Endpoint, int]:
        clock = Clock()
        async with endpoint(clock) as e:
            assert e.mediator.decide(occupant(validity=20), de(B)).kind == "allow"
            engine = Engine(store, fabric=e.fabric, clock=clock)
            await engine.feed(insight())
            waiting = len(engine.runtime.deferred)
            await engine.later.run()
            return engine, e, waiting

    engine, e, waiting = run(server, work)
    assert waiting == 1 and engine.clock.now == NOW + timedelta(seconds=20)
    (intent,) = engine.intents()
    assert intent["envelope"]["verdict"]["kind"] == "allow"
    assert e.mediator.verdicts[(A, "defer")] == 1 and e.mediator.verdicts[(A, "allow")] == 1


def test_over_grpc_a_free_candidate_is_published_as_the_modification(server: Server) -> None:
    def answer(request: logic_pb2.DecideRequest) -> list[logic_pb2.ProposedIntent]:
        evidence = [request.insights[0].envelope.id]
        return [proposal("link-0041", insights=evidence, candidates=[proposal("link-0042")])]

    async def work(store: StateStore) -> tuple[Engine, Endpoint]:
        clock = Clock()
        async with endpoint(clock) as e:
            e.mediator.decide(occupant(validity=90), de(B))
            engine = Engine(store, fabric=e.fabric, clock=clock, logic=Logic(answer))
            await engine.feed(insight())
            return engine, e

    engine, e = run(server, work)
    (intent,) = engine.intents()
    assert intent["targets"] == ["link-0042"] and intent["envelope"]["verdict"]["kind"] == "modify"
    claims = check_token(
        intent["envelope"]["verdict"]["token"],
        intent,
        e.last_mile(),
        now=NOW.timestamp(),
        used=MemoryUsedTokens(),
    )
    assert claims.targets == ("link-0042",)


def test_over_grpc_an_unregistered_instance_is_refused_and_the_intent_dropped(server: Server) -> None:
    async def work(store: StateStore) -> Engine:
        clock = Clock()
        async with endpoint(clock, registered=False) as e:
            engine = Engine(store, fabric=e.fabric, clock=clock)
            await engine.feed(insight())
            return engine

    engine = run(server, work)
    assert engine.intents() == [] and engine.codes()[-1] == ("FAB-NOT-REGISTERED", "dropped")


def test_an_unreachable_fabric_yields_no_action(server: Server) -> None:
    async def work(store: StateStore) -> Engine:
        clock = Clock()
        with socket.socket() as probe:  # a port nothing listens on
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        channel = grpc.aio.insecure_channel(f"127.0.0.1:{port}")
        try:
            engine = Engine(store, fabric=GrpcFabric(channel), clock=clock)
            await engine.feed(insight())
            return engine
        finally:
            await channel.close()

    engine = run(server, work)
    assert engine.intents() == [] and len(engine.runtime.deferred) == 1
    assert engine.codes()[-1] == ("FAB-RESOLVER-TIMEOUT", "defer")


# Advisory operation (Section 11.7)


def approval(
    recommendation: str = "rec-1",
    kind: authority_pb2.ApprovalDecision.Kind.ValueType = authority_pb2.ApprovalDecision.APPROVED,
) -> authority_pb2.ApprovalDecision:
    return authority_pb2.ApprovalDecision(
        recommendation_id=recommendation, kind=kind, approval_ref="apr-7c1e0d", approver="operator"
    )


def test_in_the_advisory_state_an_approved_intent_is_formed_again_and_mediated(server: Server) -> None:
    async def work(store: StateStore) -> tuple[Engine, list[dict[str, Any]]]:
        engine = Engine(store, authority=Authority(copy_of(common_pb2.ADVISORY)))
        await engine.feed(insight())
        return engine, await engine.runtime.on_approval(approval())

    engine, published = run(server, work)
    (recommendation,) = engine.approvals.recommendations
    recommended = json.loads(recommendation.intent_envelope)
    assert "verdict" not in recommended["envelope"] and recommendation.instance == A
    (intent,) = engine.intents()
    assert published == [intent]
    envelope = intent["envelope"]
    assert envelope["approval"] == "apr-7c1e0d" and envelope["id"] != recommended["envelope"]["id"]
    assert envelope["validUntil"] == recommended["envelope"]["validUntil"]
    assert engine.fabric.submitted[0]["envelope"]["approval"] == "apr-7c1e0d"
    assert ("PRE-AUTHORITY-STATE", "recommended") in engine.codes()


@pytest.mark.parametrize(
    ("decision", "later", "state"),
    [
        (approval(kind=authority_pb2.ApprovalDecision.DECLINED), 0.0, common_pb2.ADVISORY),
        (approval(kind=authority_pb2.ApprovalDecision.EXPIRED), 0.0, common_pb2.ADVISORY),
        (approval(), 31.0, common_pb2.ADVISORY),  # approved after the validity ended
        (approval(), 0.0, common_pb2.SUSPENDED),  # the authority suspended meanwhile
        (approval("rec-9"), 0.0, common_pb2.ADVISORY),  # no such recommendation
    ],
)
def test_a_declined_late_or_unauthorized_approval_publishes_nothing(
    server: Server,
    decision: authority_pb2.ApprovalDecision,
    later: float,
    state: common_pb2.AuthorityState.ValueType,
) -> None:
    async def work(store: StateStore) -> Engine:
        authority = Authority(copy_of(common_pb2.ADVISORY))
        engine = Engine(store, authority=authority)
        await engine.feed(insight())
        engine.clock.now = NOW + timedelta(seconds=later)
        authority.copy = copy_of(state)
        assert await engine.runtime.on_approval(decision) == []
        return engine

    engine = run(server, work)
    assert engine.intents() == [] and engine.fabric.submitted == []


def test_a_safe_intent_formed_for_an_approved_intent_goes_to_approval_itself(server: Server) -> None:
    """In the advisory state, an approved intent whose conflict stays unresolved under the safeIntent response
    leads to a safe intent nobody approved: it becomes a recommendation of its own, and nothing executes."""

    async def work(store: StateStore) -> Engine:
        cfg = config(_set(("decision", "policy", "unresolvedConflict"), "safeIntent"))
        deny = verdict(fabric_pb2.Verdict.DENY, reason="FAB-PRIORITY")
        engine = Engine(
            store, cfg=cfg, authority=Authority(copy_of(common_pb2.ADVISORY)), fabric=Scripted(deny)
        )
        await engine.feed(insight())
        assert await engine.runtime.on_approval(approval()) == []
        return engine

    engine = run(server, work)
    first, second = engine.approvals.recommendations
    safe = json.loads(second.intent_envelope)
    assert safe["envelope"]["rationale"]["reasonCode"] == "DEC-SAFE-DEGRADED-EVIDENCE"
    assert (
        "approval" not in safe["envelope"]
        and json.loads(first.intent_envelope)["envelope"]["id"] != safe["envelope"]["id"]
    )
    assert engine.intents() == [] and len(engine.fabric.submitted) == 1


def test_a_recommendation_left_without_a_decision_is_forgotten_once_its_validity_ended(
    server: Server,
) -> None:
    """The approval service forgets a recommendation as its validity ends, and one that restarted holds none:
    the runtime forgets those it waits for as it recommends the next."""

    async def work(store: StateStore) -> tuple[Engine, list[tuple[str, ...]]]:
        engine = Engine(store, authority=Authority(copy_of(common_pb2.ADVISORY)))
        waiting = []
        for later, subject in ((0, "link-0041"), (10, "link-0042"), (35, "link-0042")):
            engine.clock.now = NOW + timedelta(seconds=later)
            await engine.feed(insight(subject, at=engine.clock.now))
            waiting.append(engine.runtime.recommended)
        return engine, waiting

    engine, waiting = run(server, work)
    first, second, third = waiting
    assert len(first) == 1 and len(second) == 2 and third == (second[1], third[1])
    assert engine.codes().count(("PRE-AUTHORITY-STATE", "recommended")) == 3
    assert engine.codes().count(("PRE-AUTHORITY-STATE", "dropped")) == 1 and engine.intents() == []


def test_the_advisory_response_sends_the_intents_to_approval(server: Server) -> None:
    async def work(store: StateStore) -> Engine:
        engine = Engine(store, cfg=config(_set(("gates", "lowConfidence", "behavior"), "advisory")))
        await engine.feed(insight(confidence=0.5))
        return engine

    engine = run(server, work)
    assert len(engine.logic.requests) == 1 and engine.intents() == []
    assert ("PRE-LOW-CONFIDENCE", "advisory") in engine.codes()
    assert ("PRE-LOW-CONFIDENCE", "recommended") in engine.codes()


def test_without_an_approval_service_a_recommendation_is_dropped(server: Server) -> None:
    async def work(store: StateStore) -> Engine:
        engine = Engine(store, authority=Authority(copy_of(common_pb2.ADVISORY)), approvals=False)
        await engine.feed(insight())
        return engine

    engine = run(server, work)
    assert engine.intents() == [] and engine.codes()[-1] == ("PRE-AUTHORITY-STATE", "dropped")


# The codes


def test_every_code_the_runtime_raises_is_a_catalog_entry_in_the_category_of_its_family() -> None:
    index = build_index(load(ROOT / "catalog"))
    codes = set(REASON_CODES.values()) | {k.value for k in FaultKind if k.value.startswith("POST-")}
    for code in sorted(codes):
        assert index["entries"][index["reasonCodes"][code]]["entry"]["category"] == category_of(code)
    assert {category_of(c) for c in REASON_CODES.values()} == {"decision"}
