"""Work item 1.7: the Actuator runtime, through the capability pipeline of work item 1.1, against a real state
store (work item 1.2), with tokens signed as the reference mediator signs them and a simulated controller
behind the southbound adapter interface.

- The last-mile check ([FW] 7.7): every token is checked against this Actuator and the intent and used once,
  and every intent against the action space and the control scope of the enforced copy; a refusal reaches
  no controller and answers with a rejected feedback.
- One transaction per target ([FW] 7.6): the transactions of one target follow one another, and distinct
  targets run in parallel.
- Restart ([FW] Chapter 7): a transaction interrupted at any step resumes from its record, reads back before
  submitting again and reuses its idempotency key.
- Unverifiable action types ([FW] 3.5.8) close acknowledgedUnverified by construction, within the grant and
  the catalog's ceiling.
- The retry table of the specification's Section 12.3: retry, read-back, rollback and hold."""

import asyncio
import copy
import dataclasses
import json
import uuid
from collections.abc import AsyncIterator, Callable, Coroutine, Iterable, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import grpc
import grpc.aio
import pytest
import yaml
from google.protobuf import json_format, struct_pb2
from google.protobuf.message import Message
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from redis_server import Server, running
from u6g.act import (
    ActuationEvent,
    ActuatorRuntime,
    BindingFault,
    Command,
    ConfigurationError,
    ControllerVersion,
    GrpcReadBack,
    ObjectState,
    ProbeResult,
    QueryResult,
    ReadBack,
    ReadBackUnavailable,
    Reading,
    Seen,
    SubmitResult,
    VersionRange,
    check_settings,
    load_adapter,
)
from u6g.authority import AuthorityView
from u6g.authority.v1 import authority_pb2
from u6g.binding.v1 import binding_pb2, binding_pb2_grpc
from u6g.common.v1 import common_pb2
from u6g.contracts import Observation, to_message
from u6g.fabric import KeySet, LocalSigner, TokenClaims, intent_digest, issue
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.impl.v1 import semantic_pb2
from u6g.logic.v1 import logic_pb2
from u6g.ms import MonitoringRuntime, SourceRecord
from u6g.runtime import CapabilityPipeline, FaultKind, FaultLog, Inbound, Outcome
from u6g.runtime.events import EventReporter
from u6g.runtime.logic import DeadlineExceeded, LogicError
from u6g.state import StateStore

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples" / "contracts"
BASE: dict[str, Any] = yaml.safe_load((EXAMPLES / "runtime" / "runtime-config.act.yaml").read_text())
EXAMPLE_INTENT: dict[str, Any] = json.loads((EXAMPLES / "envelope" / "intent.json").read_text())
A = str(BASE["instance"])
AUDIENCE = str(BASE["actuation"]["audience"])
ISSUER = "fabric://tx-1"
INTENTS, OUTCOMES = "b-0042-88e3ed9f-de-act", "b-0042-88e3ed9f-act-de"
PROFILE = "transport/action/set-modulation-profile@1.1.0"
POWER = "transport/action/set-tx-power@1.0.0"
LINKS = ("link-0041", "link-0042", "link-0043")
ATTRIBUTE = {"profile": "modulation-profile", "powerDbm": "tx-power"}
DEVICE_ATTRIBUTE = {"modulation": "modulation-profile", "tx-power": "tx-power", "link-state": "link-state"}
"""The attribute of the device state each metric reads, as the Monitoring System's sources report it."""
DEVICE: dict[str, Any] = {"modulation-profile": "qam-256", "tx-power": 18, "link-state": "up"}
SIGNER = LocalSigner.generate()
KEYS = {ISSUER: KeySet.of(SIGNER.public_key())}


def fast(data: dict[str, Any]) -> None:
    """The example's timers shortened for the tests."""
    data["deadline"] = "PT1S"
    actuation = data["actuation"]
    actuation["unresolvedAfter"] = "PT0.3S"
    actuation["retry"] = {
        "maxAttempts": 2,
        "window": "PT5S",
        "backoff": "PT0.05S",
        "precondition": "readBack",
    }
    for action in actuation["actions"]:
        action["verification"]["window"] = "PT0.4S"


def config(change: Callable[[dict[str, Any]], object] | None = None) -> RuntimeConfig:
    data = copy.deepcopy(BASE)
    fast(data)
    if change is not None:
        change(data)
    return RuntimeConfig.model_validate(data)


def now() -> datetime:
    return datetime.now(UTC)


def iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def copy_of(
    state: common_pb2.AuthorityState.ValueType = common_pb2.CLOSED_LOOP_FULL,
    *,
    scope: Iterable[str] = LINKS,
    narrowed: Iterable[tuple[str, Mapping[str, Any]]] = (),
    held: Iterable[str] = (),
    grants: Iterable[tuple[str, str, Sequence[str]]] = (),
) -> authority_pb2.AuthoritySnapshot:
    """The enforced copy of the instance's authority, with live grants (id, action type, targets)."""
    snapshot = authority_pb2.AuthoritySnapshot(instance=A, generation=4, state=state, version=1)
    snapshot.control_scope.objects["mw-link"].ids.extend(scope)
    for action, bound in narrowed:
        override = snapshot.narrowed_bounds.add(action_type="catalog://" + action, cause="test")
        json_format.ParseDict(dict(bound), override.bound)
    snapshot.held.extend(held)
    for grant_id, action, targets in grants:
        grant = snapshot.live_grants.add(id=grant_id, kind=common_pb2.Grant.ACTION_ENVELOPE, issuer=ISSUER)
        grant.bounds.actions.add(action_type="catalog://" + action, targets=list(targets))
    return snapshot


class Authority:
    def __init__(self, snapshot: authority_pb2.AuthoritySnapshot | None) -> None:
        self.copy = snapshot

    def snapshot(self) -> AuthorityView:
        if self.copy is None:
            return AuthorityView(snapshot=None, unknown="no snapshot of the enforced copy yet")
        return AuthorityView(snapshot=self.copy)


async def intent(
    targets: str | Sequence[str] = "link-0041",
    *,
    action: str = PROFILE,
    parameters: Mapping[str, Any] | None = None,
    validity: float = 60.0,
    approval: str | None = None,
    correlation: bool = True,
    claims: Callable[[TokenClaims], TokenClaims] | None = None,
    signer: LocalSigner = SIGNER,
) -> dict[str, Any]:
    """An intent as the Decision Engine publishes it after mediation, with the token the fabric signed."""
    doc = copy.deepcopy(EXAMPLE_INTENT)
    envelope = doc["envelope"]
    moment = now()
    listed = [targets] if isinstance(targets, str) else list(targets)
    envelope.update(
        id=f"int-{uuid.uuid4().hex[:12]}",
        formed=iso(moment),
        validUntil=iso(moment + timedelta(seconds=validity)),
    )
    envelope.pop("verdict")
    if approval is not None:
        envelope["approval"] = approval
    if not correlation:
        envelope.pop("correlation")
    if parameters is None:
        parameters = {"profile": "qam-64"} if action == PROFILE else {"powerDbm": 20}
    doc.update(actionType="catalog://" + action, targets=listed, parameters=dict(parameters))
    signed = TokenClaims(
        ISSUER,
        AUDIENCE,
        A,
        4,
        f"vrd-{uuid.uuid4().hex[:12]}",
        int(moment.timestamp()),
        int((moment + timedelta(seconds=validity)).timestamp()) + 1,
        "allow",
        intent_digest(doc),
        action,
        tuple(listed),
    )
    ref = signed.verdict_id
    if claims is not None:
        signed = claims(signed)
    envelope["verdict"] = {"kind": "allow", "ref": ref, "token": await issue(signed, signer)}
    return doc


class Crash(BaseException):
    """The Actuator's process ends here: nothing after this point runs, and the state store keeps what was
    written before it."""


class Controller:
    """A controller behind the southbound adapter interface. Each submission answers by the script, one
    answer per submission: ack, reject, timeout (answered), hang (no answer), fault, silent (acknowledged
    and not applied), applyHang (applied, no answer) or crash (the Actuator stops after the controller
    applied). A submission repeated with its idempotency key applies at most once."""

    binding = "transport/binding/tfs-nbi@2.0.0"

    def __init__(self, version: str = "7.0.1") -> None:
        self.devices: dict[str, dict[str, Any]] = {link: dict(DEVICE) for link in LINKS}
        self.reported_version = version
        self.script: list[str] = []
        self.submissions: list[tuple[str, list[Command]]] = []
        self.applied_keys: list[str] = []
        self.reflects_device = False
        self.delay = 0.0
        self.in_flight: dict[str, int] = {}
        self.overlaps = 0
        self.crash_in: str | None = None
        """version, query or submit: the Actuator stops inside that call, before the controller acts."""

    async def version(self) -> ControllerVersion:
        if self.crash_in == "version":
            raise Crash
        return ControllerVersion(self.reported_version)

    async def query(self, targets: Sequence[str]) -> QueryResult:
        if self.crash_in == "query":
            raise Crash
        states = {t: ObjectState(t, dict(self.devices[t]), now()) for t in targets if t in self.devices}
        return QueryResult(states, self.reflects_device)

    async def probe(self) -> ProbeResult:
        return ProbeResult(True, "readOnly")

    async def submit(self, commands: Sequence[Command], idempotency_key: str) -> SubmitResult:
        if self.crash_in == "submit":
            raise Crash
        self.submissions.append((idempotency_key, list(commands)))
        answer = self.script.pop(0) if self.script else "ack"
        targets = {c.target for c in commands}
        for target in targets:
            self.in_flight[target] = self.in_flight.get(target, 0) + 1
            self.overlaps += self.in_flight[target] > 1
        try:
            if self.delay:
                await asyncio.sleep(self.delay)
            if answer in ("ack", "applyHang", "crash"):
                self._apply(commands, idempotency_key)
            if answer == "crash":
                raise Crash
            if answer == "reject":
                return SubmitResult("rejected", detail="refused by the test")
            if answer == "timeout":
                return SubmitResult("timeout", detail="the controller timed out")
            if answer in ("hang", "applyHang"):
                await asyncio.sleep(3600)
            if answer == "fault":
                raise BindingFault("ACT-TIMEOUT", "the controller went away")
            return SubmitResult("acknowledged", controller_ref=f"ref-{len(self.submissions)}")
        finally:
            for target in targets:
                self.in_flight[target] -= 1

    def _apply(self, commands: Sequence[Command], key: str) -> None:
        if key in self.applied_keys:
            return
        self.applied_keys.append(key)
        for command in commands:
            self.devices[command.target].update(command.body)


class Translate:
    """A Translate logic: one device.config.set of the intent's parameters on the target, or what the test
    asks for."""

    def __init__(self) -> None:
        self.requests: list[logic_pb2.TranslateRequest] = []
        self.answer: Callable[[logic_pb2.TranslateRequest], Message] | None = None
        self.crash = False

    async def invoke(self, capability: str, request: Message, deadline: float) -> Message:
        assert capability == "act" and isinstance(request, logic_pb2.TranslateRequest)
        self.requests.append(request)
        if self.crash:
            raise Crash
        if self.answer is not None:
            return self.answer(request)
        return translation(request)

    async def describe(self, deadline: float) -> logic_pb2.DescribeResponse:
        return logic_pb2.DescribeResponse()


def translation(
    request: logic_pb2.TranslateRequest, *, operation: str = "device.config.set", target: str | None = None
) -> logic_pb2.TranslateResponse:
    intent_doc = json.loads(request.intent_envelope)
    body = struct_pb2.Struct()
    body.update({ATTRIBUTE[k]: v for k, v in intent_doc["parameters"].items()})
    command = logic_pb2.Command(
        operation=operation, target=target or request.target_state[0].object, body=body, order=0
    )
    return logic_pb2.TranslateResponse(commands=[command])


class Bindings:
    def __init__(self) -> None:
        self.published: list[tuple[str, Mapping[str, Any]]] = []
        self.crash = False

    async def publish(self, binding: str, document: Mapping[str, Any]) -> None:
        if self.crash:
            self.crash = False
            raise Crash
        self.published.append((binding, document))


class Monitor:
    """The agent's Monitoring System as VerifyRead serves it: a reading of each metric of the target from the
    device's state, sampled at the next tick of its period at or after since, each with an observation's
    identity. Silent while it does not observe: the call waits and answers without a reading."""

    def __init__(self, controller: Controller, period: float = 0.04) -> None:
        self.controller = controller
        self.period = period
        self.observing = True
        self.calls: list[tuple[str, tuple[str, ...], datetime | None, float]] = []
        self.crash = False

    async def read(
        self,
        target: str,
        metrics: Sequence[str],
        *,
        since: datetime | None,
        within_s: float,
        transaction: str,
        traceparent: str | None = None,
    ) -> Reading:
        self.calls.append((target, tuple(metrics), since, within_s))
        if self.crash:
            self.crash = False
            raise Crash
        start = now()
        if not self.observing:
            await asyncio.sleep(within_s)
            return Reading({}, tuple(metrics))
        at = start if since is None else max(start, since)
        tick = (int(at.timestamp() / self.period) + (0 if since is None else 1)) * self.period
        wait = tick - start.timestamp() if since is not None else 0.0
        if wait > within_s:
            await asyncio.sleep(max(0.0, within_s))
            return Reading({}, tuple(metrics))
        await asyncio.sleep(max(0.0, wait))
        event = max(now(), since) if since is not None else now()
        device = self.controller.devices.get(target, {})
        seen = {
            m: Seen(f"obs-{uuid.uuid4().hex[:12]}", device[DEVICE_ATTRIBUTE[m]], event)
            for m in metrics
            if DEVICE_ATTRIBUTE.get(m) in device
        }
        return Reading(seen, tuple(m for m in metrics if m not in seen))

    def read_backs(self, window: float) -> int:
        """The read-backs among the calls: a reading from the moment of the call, within the whole window."""
        return sum(1 for _, _, since, within in self.calls if since is not None and within == window)


class Rig:
    """One Actuator in its pipeline, with the controller, the Monitoring System that serves its reads, and
    what was published and reported."""

    def __init__(
        self,
        cfg: RuntimeConfig,
        store: StateStore,
        controller: Controller,
        authority: Authority,
        *,
        translate: Translate | None = None,
        read_back: ReadBack | None = None,
        reporter: EventReporter | None = None,
    ) -> None:
        self.config = cfg
        self.store = store
        self.controller = controller
        self.authority = authority
        self.translate = translate or Translate()
        self.monitor = Monitor(controller)
        self.bindings = Bindings()
        self.faults = FaultLog(listener=reporter.fault if reporter is not None else None)
        self.events: list[ActuationEvent] = []
        self.reporter = reporter
        self.runtime = ActuatorRuntime(
            cfg,
            faults=self.faults,
            report=self.report,
            store=store,
            adapter=controller,
            logic=self.translate,
            authority=authority,
            bindings=self.bindings,
            read_back=read_back or self.monitor,
            keys=KEYS,
            store_retry_s=0.05,
            poll_s=0.05,
        )
        self.pipeline = CapabilityPipeline(
            cfg,
            self.translate,
            pre_gate=self.runtime.pre_gate,
            post_gate=self.runtime.post_gate,
            envelope=self.runtime.envelope,
            bindings=self.bindings,
            failure_policy=self.runtime.failure_policy,
            authority=authority,
            faults=self.faults,
        )

    def report(self, event: ActuationEvent) -> None:
        self.events.append(event)
        if self.reporter is not None:
            self.reporter.situation(event)

    @property
    def observing(self) -> bool:
        return self.monitor.observing

    @observing.setter
    def observing(self, value: bool) -> None:
        self.monitor.observing = value

    async def stop(self) -> None:
        await self.runtime.engine.stop()

    async def send(self, doc: Mapping[str, Any], binding: str = INTENTS) -> Any:
        return await self.pipeline.on_input(Inbound(binding, doc))

    async def settle(self) -> None:
        await self.runtime.engine.drain()

    def feedback(self, final: bool | None = None) -> list[Mapping[str, Any]]:
        docs = [d for b, d in self.published() if b == OUTCOMES]
        return [d for d in docs if final is None or d.get("final") is final]

    def published(self) -> list[tuple[str, Mapping[str, Any]]]:
        return list(self.bindings.published)

    def situations(self, name: str) -> list[ActuationEvent]:
        return [e for e in self.events if e.situation == name]


@pytest.fixture(scope="module")
def server() -> Iterator[Server]:
    with running() as instance:
        yield instance


def prefix() -> str:
    return f"u6g:tx-1:tx-1-act-{uuid.uuid4().hex[:12]}:"


@asynccontextmanager
async def rig(
    server: Server,
    *,
    change: Callable[[dict[str, Any]], object] | None = None,
    snapshot: authority_pb2.AuthoritySnapshot | None = None,
    controller: Controller | None = None,
    key_space: str | None = None,
    translate: Translate | None = None,
    resume: bool = False,
    read_back: ReadBack | None = None,
    reporter: EventReporter | None = None,
) -> AsyncIterator[Rig]:
    store = await StateStore.open(server.url, key_space or prefix())
    authority = Authority(snapshot if snapshot is not None else copy_of())
    made = Rig(
        config(change),
        store,
        controller or Controller(),
        authority,
        translate=translate,
        read_back=read_back,
        reporter=reporter,
    )
    try:
        if resume:
            await made.runtime.start()
        yield made
    finally:
        await made.stop()
        await store.close()


def run(work: Callable[[], Coroutine[Any, Any, None]]) -> None:
    asyncio.run(work())


# The settings


def test_the_example_configuration_runs() -> None:
    found = check_settings(RuntimeConfig.model_validate(BASE))
    assert found.binding == "transport/binding/tfs-nbi@2.0.0"
    assert set(found.actions) == {PROFILE, POWER}
    assert found.intent_bindings == (INTENTS,) and found.read_back.endswith(":8443")
    assert found.outcome_bindings == (OUTCOMES,)
    assert found.retry.max_attempts == 2 and found.retry.window_s == 120 and found.retry.backoff_s == 10
    assert found.unresolved_after_s == 30 and found.max_concurrent_targets == 8
    profile = found.actions[PROFILE]
    assert profile.operations == {"device.config.set"} and profile.method == "msObservation"
    assert profile.window_s == 20 and profile.idempotent and profile.rollback
    assert profile.stability is not None and profile.stability.rate_per_target is not None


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


def _twice(data: dict[str, Any]) -> None:
    data["actuation"]["actions"].append(copy.deepcopy(data["actuation"]["actions"][0]))


def _issuer_twice(data: dict[str, Any]) -> None:
    data["actuation"]["issuers"].append(dict(data["actuation"]["issuers"][0]))


UNENFORCEABLE: dict[str, Callable[[dict[str, Any]], object]] = {
    "no input of intents": _set(["inputs"], []),
    "no output of outcomes": _set(["outputs"], []),
    "verification without its window": _drop(["actuation", "actions", 0, "verification", "window"]),
    "verification without its predicate": _drop(["actuation", "actions", 0, "verification", "predicate"]),
    "unverifiable without a ceiling": _set(["actuation", "actions", 1, "verification"], {"method": "none"}),
    "a predicate naming another parameter": _set(
        ["actuation", "actions", 0, "verification", "predicate"],
        {"all": [{"metric": "modulation", "eq": {"param": "powerDbm"}}]},
    ),
    "a precondition naming a feature": _set(
        ["actuation", "actions", 0, "preconditions"], [{"all": [{"feature": "trend", "eq": 1}]}]
    ),
    "an action type twice": _twice,
    "a stability control outside the actions": _set(
        ["stability"],
        [{"action": "transport/action/set-channel@1.0.0", "ratePerTarget": {"max": 1, "period": "PT1H"}}],
    ),
    "an issuer twice": _issuer_twice,
    "a zero timeout": _set(["actuation", "unresolvedAfter"], "PT0S"),
    "a range without its max": _drop(["actuation", "actions", 1, "parameters", 0, "max"]),
}


@pytest.mark.parametrize("change", UNENFORCEABLE.values(), ids=UNENFORCEABLE.keys())
def test_settings_the_runtime_could_not_enforce_are_refused(
    change: Callable[[dict[str, Any]], object],
) -> None:
    data = copy.deepcopy(BASE)
    change(data)
    with pytest.raises(ConfigurationError):
        check_settings(RuntimeConfig.model_validate(data))


def test_another_capability_or_no_actuation_settings_is_refused() -> None:
    with pytest.raises(ConfigurationError):
        check_settings(config(_drop(["actuation"])))
    with pytest.raises(ConfigurationError):
        check_settings(config(_set(["capability"], "de")))


@pytest.mark.parametrize(
    ("version", "accepted"),
    [
        ("7.0", True),
        ("7.0.1", True),
        ("v7.4", True),
        ("7", True),
        ("8.0", False),
        ("6.9.9", False),
        ("x", False),
    ],
)
def test_the_controller_version_is_compared_with_the_accepted_range(version: str, accepted: bool) -> None:
    assert VersionRange.parse(">=7.0 <8.0").accepts(version) is accepted


def test_an_adapter_is_loaded_by_the_name_its_binding_gives() -> None:
    found: object = load_adapter("u6g.act.adapter:VersionRange")
    assert found is VersionRange
    for wrong in ("u6g.act.adapter", "u6g.act.adapter:NOT_THERE", ":VersionRange"):
        with pytest.raises((ValueError, ModuleNotFoundError)):
            load_adapter(wrong)


# The transaction, end to end


def test_an_intent_is_executed_verified_and_closed_with_its_feedback(server: Server) -> None:
    async def main() -> None:
        async with rig(server) as r:
            doc = await intent("link-0041")
            await r.send(doc)
            await r.settle()
            (feedback,) = r.feedback()
            envelope = feedback["envelope"]
            assert feedback["outcome"] == "acknowledgedVerified" and feedback["reasonCode"] == "ACT-OK"
            assert feedback["final"] is True and feedback["targets"] == ["link-0041"]
            assert feedback["applied"] == {"profile": "qam-64"}
            assert feedback["attempt"] == {"n": 1, "max": 2}
            assert feedback["verification"]["method"] == "msObservation"
            assert feedback["verification"]["evidence"] and all(
                e.startswith("obs-") for e in feedback["verification"]["evidence"]
            )
            assert envelope["intent"] == doc["envelope"]["id"]
            assert envelope["correlation"] == doc["envelope"]["correlation"]
            assert envelope["traceparent"] == doc["envelope"]["traceparent"]
            assert envelope["producer"] == A and envelope["generation"] == 4
            assert envelope["times"]["submitted"] <= envelope["times"]["outcome"]
            ((key, commands),) = r.controller.submissions
            assert key == f"{envelope['id']}-1"
            assert [c.to_json() for c in commands] == [
                {
                    "operation": "device.config.set",
                    "target": "link-0041",
                    "body": {"modulation-profile": "qam-64"},
                    "order": 0,
                }
            ]
            assert r.controller.devices["link-0041"]["modulation-profile"] == "qam-64"
            (request,) = r.translate.requests
            assert request.controller_binding == "catalog://transport/binding/tfs-nbi@2.0.0"
            assert request.controller_version == "7.0.1"
            assert list(request.permitted_operations) == ["device.config.set"]
            assert (
                json_format.MessageToDict(request.target_state[0].attributes)["modulation-profile"]
                == "qam-256"
            )
            last = await r.store.last("transport/action/set-modulation-profile", "link-0041")
            assert json.loads(last["value"]) == {"profile": "qam-64"} and last["direction"] == "-1"
            allowance = await r.store.rate_check(
                "transport/action/set-modulation-profile",
                "link-0041",
                now_ms=int(now().timestamp() * 1000),
                window_ms=3_600_000,
                largest=4,
                reserve=False,
            )
            assert allowance.count == 1
            assert await r.store.txq_targets() == {}
            assert r.faults.conformance("refusedToken") == r.faults.conformance("refusedCommand") == 0

    run(main)


def test_an_intent_for_several_targets_runs_one_transaction_for_each(server: Server) -> None:
    async def main() -> None:
        async with rig(server) as r:
            await r.send(await intent(["link-0041", "link-0042"]))
            await r.settle()
            found = r.feedback()
            assert sorted(f["targets"][0] for f in found) == ["link-0041", "link-0042"]
            assert len({f["envelope"]["id"] for f in found}) == 2
            assert all(f["outcome"] == "acknowledgedVerified" for f in found)

    run(main)


# The last-mile check ([FW] 7.7)


def _claims(**change: Any) -> Callable[[TokenClaims], TokenClaims]:
    return lambda c: dataclasses.replace(c, **change)


OTHER = LocalSigner.generate()
TOKEN_FAULTS: dict[str, Callable[[], Any]] = {
    "another audience": lambda: intent(
        claims=_claims(audience="spiffe://unity6g.example/d/tx-1/agent/x/act")
    ),
    "another instance": lambda: intent(claims=_claims(instance="tx-1/example.link-capacity/i-0007")),
    "another generation": lambda: intent(claims=_claims(generation=3)),
    "a denial": lambda: intent(claims=_claims(verdict="deny")),
    "a malformed verdict id": lambda: intent(claims=_claims(verdict_id="verdict-1")),
    "expired": lambda: intent(claims=_claims(expires_at=int(now().timestamp()) - 1)),
    "issued later": lambda: intent(claims=_claims(issued_at=int(now().timestamp()) + 60)),
    "another intent": lambda: intent(claims=_claims(intent="sha256:" + "0" * 64)),
    "another action": lambda: intent(claims=_claims(action=POWER)),
    "other targets": lambda: intent(claims=_claims(targets=("link-0042",))),
    "a grant not live": lambda: intent(claims=_claims(grant="grt-gone")),
    "another signer": lambda: intent(signer=OTHER),
    "another issuer": lambda: intent(claims=_claims(issuer="fabric://tx-9")),
}


MALFORMED = {"parts", "empty"}


async def _tampered(how: str) -> dict[str, Any]:
    doc = await intent()
    verdict = doc["envelope"]["verdict"]
    header, payload, signature = verdict["token"].split(".")
    if how == "signature":
        verdict["token"] = f"{header}.{payload}.{signature[:-4]}AAAA"
    elif how == "parameters":
        doc["parameters"]["profile"] = "qam-16"
    elif how == "targets":
        doc["targets"] = ["link-0042"]
    elif how == "parts":
        verdict["token"] = f"{header}.{payload}"
    elif how == "empty":
        verdict["token"] = ""
    return doc


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    case=st.one_of(
        st.sampled_from(sorted(TOKEN_FAULTS)).map(lambda k: ("claims", k)),
        st.sampled_from(["signature", "parameters", "targets", "parts", "empty"]).map(lambda k: ("doc", k)),
    )
)
def test_fw_7_7_a_token_that_does_not_match_reaches_no_controller(
    server: Server, case: tuple[str, str]
) -> None:
    """[FW] 7.7: every token is verified at the last mile against the Actuator, the instance, the generation
    and the intent; a token that fails is refused with ACT-LAST-MILE, counts refusedToken, and nothing
    reaches the controller."""

    async def main() -> None:
        async with rig(server) as r:
            kind, name = case
            doc = await (TOKEN_FAULTS[name]() if kind == "claims" else _tampered(name))
            cycle = await r.send(doc)
            await r.settle()
            assert r.controller.submissions == [] and r.translate.requests == []
            if name in MALFORMED:  # a token of another form fails the intent's schema at ingress
                assert cycle.outcome == Outcome.REJECTED and r.faults.count(FaultKind.ING_ENVELOPE) == 1
                assert r.feedback() == []
                return
            (feedback,) = r.feedback()
            assert feedback["outcome"] == "rejected" and feedback["reasonCode"] == "ACT-LAST-MILE"
            assert feedback["envelope"]["intent"] == doc["envelope"]["id"]
            assert r.faults.conformance("refusedToken") == 1
            assert r.faults.count(FaultKind.ACT_LAST_MILE, INTENTS) == 1

    run(main)


def test_fw_7_7_a_token_is_used_once_and_a_repeated_delivery_runs_once(server: Server) -> None:
    """A repeat of the same message is dropped without a feedback; the same token on a second binding of
    intents is a second use, refused, and remembered across a restart of the runtime."""

    def second_binding(data: dict[str, Any]) -> None:
        data["inputs"].append(
            {"binding": "b-0042-88e3ed9f-de2-act", "flow": "intent", "schema": data["inputs"][0]["schema"]}
        )

    async def main() -> None:
        key_space = prefix()
        doc = await intent()
        async with rig(server, change=second_binding, key_space=key_space) as r:
            await r.send(doc)
            await r.send(doc)
            await r.settle()
            assert len(r.controller.submissions) == 1
            assert [f["outcome"] for f in r.feedback()] == ["acknowledgedVerified"]
            assert len(r.situations("duplicate")) == 1 and r.faults.conformance("refusedToken") == 0
        async with rig(server, change=second_binding, key_space=key_space) as r:
            await r.send(doc, binding="b-0042-88e3ed9f-de2-act")
            await r.settle()
            assert r.controller.submissions == []
            (feedback,) = r.feedback()
            assert feedback["reasonCode"] == "ACT-LAST-MILE" and r.faults.conformance("refusedToken") == 1
            assert "used before" in r.situations("refused")[0].detail

    run(main)


def test_an_intent_without_a_verdict_is_refused(server: Server) -> None:
    async def main() -> None:
        async with rig(server) as r:
            doc = await intent()
            del doc["envelope"]["verdict"]
            await r.send(doc)
            assert r.faults.conformance("refusedToken") == 1
            assert r.feedback()[0]["reasonCode"] == "ACT-LAST-MILE"

    run(main)


BOUNDS_AND_SCOPE: dict[str, tuple[dict[str, Any], authority_pb2.AuthoritySnapshot]] = {
    "an action type not executed": (
        {"action": "transport/action/set-channel@1.0.0", "parameters": {"channel": 3}},
        copy_of(),
    ),
    "a parameter more": ({"parameters": {"profile": "qam-64", "extra": 1}}, copy_of()),
    "a parameter less": ({"action": POWER, "parameters": {}}, copy_of()),
    "a value outside the bounds": ({"parameters": {"profile": "qam-4096"}}, copy_of()),
    "a value off the step": ({"action": POWER, "parameters": {"powerDbm": 20.5}}, copy_of()),
    "a value the authority narrowed away": (
        {"parameters": {"profile": "qam-1024"}},
        copy_of(
            narrowed=[
                (
                    PROFILE,
                    {"parameter": "transport/param/modulation-profile@1.0.0", "allowed": ["qpsk", "qam-64"]},
                )
            ]
        ),
    ),
    "a target outside the scope": ({}, copy_of(scope=["link-0042"])),
    "a held parameter": ({}, copy_of(held=["link-0041/transport/param/modulation-profile@1.0.0"])),
    "a target twice": ({"targets": ["link-0041", "link-0041"]}, copy_of()),
}


@pytest.mark.parametrize(("change", "snapshot"), BOUNDS_AND_SCOPE.values(), ids=BOUNDS_AND_SCOPE.keys())
def test_fw_7_7_an_intent_outside_the_enforced_copy_is_refused_at_the_last_mile(
    server: Server, change: dict[str, Any], snapshot: authority_pb2.AuthoritySnapshot
) -> None:
    async def main() -> None:
        async with rig(server, snapshot=snapshot) as r:
            doc = await intent(
                change.get("targets", "link-0041"),
                action=change.get("action", PROFILE),
                parameters=change.get("parameters"),
            )
            await r.send(doc)
            await r.settle()
            assert r.controller.submissions == []
            assert r.faults.conformance("refusedCommand") == 1 and r.faults.conformance("refusedToken") == 0
            assert {f["reasonCode"] for f in r.feedback()} == {"ACT-LAST-MILE"}
            assert len(r.feedback()) == len(doc["targets"])

    run(main)


def test_fw_3_4_7_the_authority_decides_what_the_actuator_executes(server: Server) -> None:
    """An unknown copy and the states without execution refuse, counting no fault of the agent; the advisory
    state executes an intent that carries its approval reference."""

    async def main() -> None:
        async with rig(server, snapshot=copy_of(common_pb2.ADVISORY)) as r:
            await r.send(await intent())
            await r.send(await intent("link-0042", approval="apr-7c1e0d"))
            await r.settle()
            refused, executed = sorted(r.feedback(), key=lambda f: f["targets"][0])
            assert refused["reasonCode"] == "PRE-AUTHORITY-STATE" and refused["outcome"] == "rejected"
            assert executed["outcome"] == "acknowledgedVerified"
            r.authority.copy = copy_of(common_pb2.MONITORING_ONLY)
            await r.send(await intent("link-0043", approval="apr-7c1e0d"))
            r.authority.copy = None
            await r.send(await intent("link-0043"))
            assert [f["reasonCode"] for f in r.feedback()[2:]] == [
                "PRE-AUTHORITY-STATE",
                "PRE-AUTHORITY-UNKNOWN",
            ]
            assert r.faults.count(FaultKind.ACT_LAST_MILE) == 0

    run(main)


def test_a_refused_intent_without_its_correlation_gets_no_feedback(server: Server) -> None:
    async def main() -> None:
        async with rig(server, snapshot=copy_of(scope=[])) as r:
            await r.send(await intent(correlation=False))
            assert r.feedback() == [] and len(r.situations("unpublished")) == 1

    run(main)


# The preparation: refusals before anything reaches the controller


def test_an_intent_whose_validity_ended_in_the_queue_closes_with_act_expired(server: Server) -> None:
    async def main() -> None:
        async with rig(server) as r:
            doc = await intent(validity=0.1)
            r.controller.delay = 0.2  # the first transaction holds the target past the second's validity
            await r.send(await intent())
            await r.send(doc)
            await r.settle()
            expired = [f for f in r.feedback() if f["envelope"]["intent"] == doc["envelope"]["id"]]
            assert [(f["outcome"], f["reasonCode"]) for f in expired] == [("rejected", "ACT-EXPIRED")]
            assert "attempt" not in expired[0] and "submitted" not in expired[0]["envelope"]["times"]
            assert len(r.controller.submissions) == 1

    run(main)


def test_a_controller_outside_the_accepted_versions_receives_nothing(server: Server) -> None:
    async def main() -> None:
        async with rig(server, controller=Controller(version="8.1")) as r:
            await r.send(await intent())
            await r.settle()
            assert [f["reasonCode"] for f in r.feedback()] == ["ACT-BINDING-VERSION"]
            assert r.controller.submissions == [] and r.translate.requests == []

    run(main)


@pytest.mark.parametrize("link_state", ["down", None])
def test_a_precondition_that_does_not_hold_or_is_not_known_to_hold(
    server: Server, link_state: str | None
) -> None:
    async def main() -> None:
        controller = Controller()
        if link_state is None:
            del controller.devices["link-0041"]["link-state"]
        else:
            controller.devices["link-0041"]["link-state"] = link_state
        async with rig(server, controller=controller) as r:
            await r.send(await intent())
            await r.settle()
            (feedback,) = r.feedback()
            assert (feedback["outcome"], feedback["reasonCode"]) == ("rejected", "ACT-PRECONDITION")
            assert r.controller.submissions == []

    run(main)


def test_the_rate_allowance_is_reserved_at_submission(server: Server) -> None:
    """The fifth execution of a modulation profile on one target within the hour exceeds its rate limit;
    the reservations are the counts the Decision Engine's check reads."""

    async def main() -> None:
        async with rig(server) as r:
            profiles = ["qam-64", "qam-16", "qam-64", "qam-16", "qam-64"]
            for profile in profiles:
                await r.send(await intent(parameters={"profile": profile}))
            await r.settle()
            assert [f["reasonCode"] for f in r.feedback()] == ["ACT-OK"] * 4 + ["ACT-RATE"]
            assert len(r.controller.submissions) == 4

    run(main)


UNMAPPED: dict[str, Callable[[logic_pb2.TranslateRequest], Message]] = {
    "another operation": lambda q: translation(q, operation="service.update"),
    "another target": lambda q: translation(q, target="link-0042"),
    "no command": lambda q: logic_pb2.TranslateResponse(),
}


@pytest.mark.parametrize("answer", UNMAPPED.values(), ids=UNMAPPED.keys())
def test_a_command_outside_the_action_type_reaches_no_controller(
    server: Server, answer: Callable[[logic_pb2.TranslateRequest], Message]
) -> None:
    async def main() -> None:
        translate = Translate()
        translate.answer = answer
        async with rig(server, translate=translate) as r:
            await r.send(await intent())
            await r.settle()
            assert [f["reasonCode"] for f in r.feedback()] == ["ACT-UNMAPPED"]
            assert r.faults.conformance("unmappedCommand") == 1 and r.controller.submissions == []

    run(main)


@pytest.mark.parametrize(
    ("error", "kind"),
    [(LogicError("broken"), FaultKind.LOGIC_ERROR), (DeadlineExceeded("late"), FaultKind.DEADLINE_OVERRUN)],
)
def test_a_translation_that_fails_closes_rejected(server: Server, error: Exception, kind: FaultKind) -> None:
    async def main() -> None:
        translate = Translate()

        def fail(request: logic_pb2.TranslateRequest) -> Message:
            raise error

        translate.answer = fail
        async with rig(server, translate=translate) as r:
            await r.send(await intent())
            await r.settle()
            assert [f["reasonCode"] for f in r.feedback()] == ["ACT-UNMAPPED"]
            assert r.faults.count(kind) == 1 and r.faults.conformance("unmappedCommand") == 0

    run(main)


# The retry table of Section 12.3


def test_a_rejection_is_retried_with_a_new_idempotency_key(server: Server) -> None:
    async def main() -> None:
        async with rig(server) as r:
            r.controller.script = ["reject", "ack"]
            await r.send(await intent())
            await r.settle()
            (feedback,) = r.feedback()
            assert feedback["reasonCode"] == "ACT-OK" and feedback["attempt"] == {"n": 2, "max": 2}
            transaction = feedback["envelope"]["id"]
            assert [k for k, _ in r.controller.submissions] == [f"{transaction}-1", f"{transaction}-2"]

    run(main)


def test_rejections_beyond_the_attempts_close_rejected_with_nothing_applied(server: Server) -> None:
    async def main() -> None:
        async with rig(server) as r:
            r.controller.script = ["reject", "reject"]
            await r.send(await intent())
            await r.settle()
            (feedback,) = r.feedback()
            assert (feedback["outcome"], feedback["reasonCode"]) == ("rejected", "ACT-REJECTED")
            assert feedback["attempt"] == {"n": 2, "max": 2} and "applied" not in feedback
            assert r.controller.devices["link-0041"]["modulation-profile"] == "qam-256"
            assert await r.store.last("transport/action/set-modulation-profile", "link-0041") == {}

    run(main)


@pytest.mark.parametrize("answer", ["applyHang", "timeout", "fault"])
def test_after_no_answer_the_engine_reads_back_before_anything_else(server: Server, answer: str) -> None:
    """A command that applied is verified by the reading; one that did not is retried."""

    async def main() -> None:
        async with rig(server) as r:
            r.controller.script = [answer]
            await r.send(await intent())
            await r.settle()
            (feedback,) = r.feedback()
            assert feedback["outcome"] == "acknowledgedVerified"
            attempts = 1 if answer == "applyHang" else 2
            assert feedback["attempt"]["n"] == attempts and len(r.controller.submissions) == attempts
            assert r.controller.devices["link-0041"]["modulation-profile"] == "qam-64"

    run(main)


def _silent_from_the_submission(r: Rig) -> None:
    """The Monitoring System stops observing as the controller receives the next commands."""
    controller_submit = r.controller.submit

    async def submit(commands: Sequence[Command], idempotency_key: str) -> SubmitResult:
        r.observing = False
        r.controller.submit = controller_submit  # type: ignore[method-assign]
        return await controller_submit(commands, idempotency_key)

    r.controller.submit = submit  # type: ignore[method-assign]


def test_without_a_reading_the_target_is_held_and_its_queue_stays_blocked(server: Server) -> None:
    """A command against a state that cannot be established is retried by no policy: the target is held, a
    provisional feedback reports it unresolved, the condition escalates, and the target's queue waits while
    other targets proceed."""

    async def main() -> None:
        async with rig(server) as r:
            r.controller.script = ["hang"]
            _silent_from_the_submission(r)
            first = await intent("link-0041")
            await r.send(first)
            await r.settle()
            r.observing = True
            await r.send(await intent("link-0041"))
            await r.send(await intent("link-0042"))
            await r.settle()
            provisional = r.feedback(final=False)
            assert [(f["outcome"], f["reasonCode"]) for f in provisional] == [("unresolved", "ACT-HELD")]
            assert provisional[0]["envelope"]["intent"] == first["envelope"]["id"]
            (held,) = r.situations("held")
            assert held.escalation == "dmo-operations" and held.target == "link-0041"
            assert [f["targets"] for f in r.feedback(final=True)] == [["link-0042"]]
            assert r.runtime.engine.held == {"link-0041"}
            assert len(r.controller.submissions) == 2
            assert set(await r.store.txq_targets()) == {"link-0041"}

    run(main)


def test_an_unverified_acknowledgement_reads_back_retries_and_rolls_back(server: Server) -> None:
    """Acknowledged and not applied: the read-back shows the old value, the engine retries, and after the
    last attempt rolls back from the snapshot: the feedback reports ACT-ROLLED-BACK with the restored
    configuration."""

    async def main() -> None:
        async with rig(server) as r:
            r.controller.script = ["silent", "silent", "ack"]
            await r.send(await intent(parameters={"profile": "qam-64"}))
            await r.settle()
            (feedback,) = r.feedback()
            assert (feedback["outcome"], feedback["reasonCode"]) == (
                "acknowledgedUnverified",
                "ACT-ROLLED-BACK",
            )
            assert feedback["applied"] == {"profile": "qam-256"}
            transaction = feedback["envelope"]["id"]
            keys = [k for k, _ in r.controller.submissions]
            assert keys == [f"{transaction}-1", f"{transaction}-2", f"{transaction}-rollback"]
            assert r.controller.submissions[-1][1][0].body == {"modulation-profile": "qam-256"}
            last = await r.store.last("transport/action/set-modulation-profile", "link-0041")
            assert json.loads(last["value"]) == {"profile": "qam-256"} and last["direction"] == "0"

    run(main)


def _behavior(
    unverified: str = "retryWithReadBack",
    terminal: str = "rollback",
    idempotent: bool = True,
    unresolved: str = "readBackAndDecide",
    precondition: str = "readBack",
) -> Callable[[dict[str, Any]], None]:
    def change(data: dict[str, Any]) -> None:
        data["actuation"]["unverified"] = unverified
        data["actuation"]["terminal"] = terminal
        data["actuation"]["unresolved"] = unresolved
        data["actuation"]["retry"]["precondition"] = precondition
        data["actuation"]["actions"][0]["idempotent"] = idempotent

    return change


@pytest.mark.parametrize(
    ("change", "submissions"),
    [
        (_behavior(unverified="holdAndEscalate"), 1),
        (_behavior(idempotent=False), 1),
        (_behavior(terminal="hold"), 2),
    ],
    ids=["unverified hold", "not idempotent", "terminal hold"],
)
def test_the_declared_behavior_holds_an_unverified_target(
    server: Server, change: Callable[[dict[str, Any]], None], submissions: int
) -> None:
    async def main() -> None:
        async with rig(server, change=change) as r:
            r.controller.script = ["silent", "silent"]
            await r.send(await intent())
            await r.settle()
            assert [f["reasonCode"] for f in r.feedback()] == ["ACT-HELD"]
            assert len(r.controller.submissions) == submissions
            assert r.runtime.engine.held == {"link-0041"}

    run(main)


def test_verification_by_a_controller_whose_state_reflects_the_device(server: Server) -> None:
    def by_query(data: dict[str, Any]) -> None:
        verification = data["actuation"]["actions"][0]["verification"]
        verification["method"] = "controllerQuery"
        verification["predicate"] = {"all": [{"attribute": "modulation-profile", "eq": {"param": "profile"}}]}

    async def main() -> None:
        async with rig(server, change=by_query) as r:
            r.controller.reflects_device = True
            await r.send(await intent())
            await r.settle()
            assert [f["reasonCode"] for f in r.feedback()] == ["ACT-OK"]
            r.controller.reflects_device = False  # the query no longer verifies: held after its read-back
            await r.send(await intent(parameters={"profile": "qam-16"}))
            await r.settle()
            assert [f["reasonCode"] for f in r.feedback()][1:] == ["ACT-HELD"]

    run(main)


def test_an_unresolved_submission_holds_at_once_under_hold_and_escalate(server: Server) -> None:
    async def main() -> None:
        for behavior, read_backs in (("readBackAndDecide", 1), ("holdAndEscalate", 0)):
            async with rig(server, change=_behavior(unresolved=behavior)) as r:
                r.controller.script = ["hang"]
                _silent_from_the_submission(r)
                await r.send(await intent())
                await r.settle()
                assert [f["reasonCode"] for f in r.feedback()] == ["ACT-HELD"]
                assert len(r.situations("readBack")) == read_backs, behavior

    run(main)


def test_an_unverified_acknowledgement_rolls_back_at_once_under_rollback(server: Server) -> None:
    async def main() -> None:
        async with rig(server, change=_behavior(unverified="rollback")) as r:
            r.controller.script = ["silent", "ack"]
            await r.send(await intent())
            await r.settle()
            (feedback,) = r.feedback()
            assert feedback["reasonCode"] == "ACT-ROLLED-BACK" and feedback["attempt"]["n"] == 1
            transaction = feedback["envelope"]["id"]
            assert [k for k, _ in r.controller.submissions] == [f"{transaction}-1", f"{transaction}-rollback"]

    run(main)


@pytest.mark.parametrize(("precondition", "read_backs"), [("readBack", 2), ("direct", 0)])
def test_the_retry_precondition_decides_whether_a_retry_reads_back_first(
    server: Server, precondition: str, read_backs: int
) -> None:
    async def main() -> None:
        async with rig(server, change=_behavior(precondition=precondition)) as r:
            r.controller.script = ["silent", "silent", "ack"]
            await r.send(await intent())
            await r.settle()
            assert [f["reasonCode"] for f in r.feedback()] == ["ACT-ROLLED-BACK"]
            assert len(r.situations("readBack")) == read_backs and len(r.controller.submissions) == 3

    run(main)


# Unverifiable action types ([FW] 3.5.8)


def _unverifiable(data: dict[str, Any]) -> None:
    power = data["actuation"]["actions"][1]
    power["verification"] = {"method": "none"}
    power["ceiling"] = {"max": 2, "period": "PT1H"}


def test_fw_3_5_8_an_unverifiable_action_type_closes_unverified_within_its_grant_and_ceiling(
    server: Server,
) -> None:
    """[FW] 3.5.8: acknowledgedUnverified by construction, every execution reported as it occurs, only on
    targets a live grant lists, and within the catalog's ceiling beside the agent's own rate limit."""

    async def main() -> None:
        snapshot = copy_of(grants=[("grt-7", POWER, ["link-0041"])])
        async with rig(server, change=_unverifiable, snapshot=snapshot) as r:
            for power in (20, 21, 22):
                await r.send(await intent(action=POWER, parameters={"powerDbm": power}))
            await r.send(await intent("link-0042", action=POWER))
            await r.settle()
            on_granted = [
                (f["outcome"], f["reasonCode"]) for f in r.feedback() if f["targets"] == ["link-0041"]
            ]
            assert on_granted == [("acknowledgedUnverified", "ACT-UNVERIFIED")] * 2 + [
                ("rejected", "ACT-RATE")
            ]
            on_other = [
                (f["outcome"], f["reasonCode"]) for f in r.feedback() if f["targets"] == ["link-0042"]
            ]
            assert on_other == [("rejected", "ACT-LAST-MILE")]
            verified = [f for f in r.feedback() if f["outcome"] == "acknowledgedUnverified"]
            assert all(f["verification"] == {"method": "none", "evidence": []} for f in verified)
            assert len(r.situations("submitted")) == 2 and r.faults.conformance("refusedCommand") == 1

    run(main)


# One transaction per target ([FW] 7.6)


def _generous(data: dict[str, Any]) -> None:
    for control in data["stability"]:
        control["ratePerTarget"] = {"max": 100, "period": "PT1H"}


@settings(max_examples=12, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    plan=st.lists(
        st.tuples(st.sampled_from(LINKS), st.sampled_from(["qam-64", "qam-16", "qpsk", "qam-1024"])),
        min_size=2,
        max_size=7,
    ),
    answers=st.lists(st.sampled_from(["ack", "ack", "reject", "timeout"]), max_size=10),
    delay=st.sampled_from([0.0, 0.02, 0.05]),
)
def test_fw_7_6_the_transactions_of_one_target_follow_one_another(
    server: Server, plan: list[tuple[str, str]], answers: list[str], delay: float
) -> None:
    """[FW] 7.6: whatever arrives and however the controller answers, the transactions of one target follow
    one another, each closes with its own feedback, and no submission overlaps another on its target."""

    async def main() -> None:
        async with rig(server, change=_generous) as r:
            r.controller.delay = delay
            r.controller.script = list(answers)
            sent = []
            for target, profile in plan:
                doc = await intent(target, parameters={"profile": profile})
                sent.append((doc["envelope"]["id"], target))
                await r.send(doc)
            await r.settle()
            assert r.controller.overlaps == 0
            closed = sorted((f["envelope"]["intent"], f["targets"][0]) for f in r.feedback(final=True))
            assert closed == sorted(sent)
            for target in LINKS:
                order = [e.transaction for e in r.events if e.target == target and e.transaction]
                blocks = [t for i, t in enumerate(order) if i == 0 or order[i - 1] != t]
                assert len(blocks) == len(set(blocks)), f"transactions interleave on {target}: {order}"
            assert await r.store.txq_targets() == {}

    run(main)


def test_distinct_targets_run_in_parallel_up_to_the_limit(server: Server) -> None:
    def one_at_a_time(data: dict[str, Any]) -> None:
        data["actuation"]["maxConcurrentTargets"] = 1

    async def main() -> None:
        async with rig(server) as r:
            r.controller.delay = 0.1
            await r.send(await intent(list(LINKS)))
            await r.settle()
            assert r.runtime.engine.most_active == len(LINKS)
        async with rig(server, change=one_at_a_time) as r:
            r.controller.delay = 0.05
            await r.send(await intent(list(LINKS)))
            await r.settle()
            assert r.runtime.engine.most_active == 1 and len(r.feedback()) == len(LINKS)

    run(main)


# Restart ([FW] Chapter 7)


def _crash_verifying(r: Rig) -> None:
    """The Actuator stops in its first read after the submission: the verification."""
    controller_submit = r.controller.submit

    async def submit(commands: Sequence[Command], idempotency_key: str) -> SubmitResult:
        result = await controller_submit(commands, idempotency_key)
        r.monitor.crash = True
        return result

    r.controller.submit = submit  # type: ignore[method-assign]


def _crash_releasing(r: Rig) -> None:
    store = r.store
    original = store.txq_release

    async def stop(*args: Any, **kwargs: Any) -> Any:
        store.txq_release = original  # type: ignore[method-assign]
        raise Crash

    store.txq_release = stop  # type: ignore[method-assign]


CRASHES: dict[str, Callable[[Rig], None]] = {
    "prepared, reading the version": lambda r: setattr(r.controller, "crash_in", "version"),
    "prepared, reading the snapshot": lambda r: setattr(r.controller, "crash_in", "query"),
    "prepared, in Translate": lambda r: setattr(r.translate, "crash", True),
    "submitting, before the controller": lambda r: setattr(r.controller, "crash_in", "submit"),
    "submitting, after the controller applied": lambda r: setattr(r.controller, "script", ["crash"]),
    "verifying": _crash_verifying,
    "closing, publishing the feedback": lambda r: setattr(r.bindings, "crash", True),
    "closing, releasing the target": _crash_releasing,
    "rolling back": lambda r: setattr(r.controller, "script", ["silent", "silent", "crash"]),
}


@pytest.mark.parametrize("crash", CRASHES.values(), ids=CRASHES.keys())
def test_fw_ch7_a_transaction_interrupted_at_any_step_resumes_from_its_record(
    server: Server, crash: Callable[[Rig], None]
) -> None:
    """[FW] Chapter 7: the Actuator stops inside a step and a new one starts on the same state store. The
    transaction resumes where its record stood: it reads back before it submits again, it reuses the
    attempt's idempotency key, and it closes once, its feedback published again under the same identity."""

    async def main() -> None:
        key_space = prefix()
        controller = Controller()
        doc = await intent()
        async with rig(server, key_space=key_space, controller=controller) as first:
            crash(first)
            await first.send(doc)
            await first.settle()
            before = first.feedback(final=True)
        controller.crash_in = None
        async with rig(server, key_space=key_space, controller=controller, resume=True) as second:
            await second.settle()
            after = second.feedback(final=True)
            assert second.situations("resumed")
        closed = {f["envelope"]["id"]: f for f in before + after}
        assert len(closed) == 1, "the transaction closes once, whatever was published before the stop"
        if crash is CRASHES["closing, releasing the target"]:
            assert before == after, "the feedback is published again under the same identity"
        (feedback,) = closed.values()
        rolled_back = crash is CRASHES["rolling back"]
        expected = (
            ("acknowledgedUnverified", "ACT-ROLLED-BACK")
            if rolled_back
            else ("acknowledgedVerified", "ACT-OK")
        )
        assert (feedback["outcome"], feedback["reasonCode"]) == expected
        transaction = feedback["envelope"]["id"]
        keys = [k for k, _ in controller.submissions]
        assert all(k.startswith(transaction) for k in keys)
        if not rolled_back:
            assert set(keys) == {f"{transaction}-1"}, "the resumed submission reuses the attempt's key"
        assert len(controller.applied_keys) == len(set(controller.applied_keys))
        profile = "qam-256" if rolled_back else "qam-64"
        assert controller.devices["link-0041"]["modulation-profile"] == profile
        store = await StateStore.open(server.url, key_space)
        try:
            assert await store.txq_targets() == {} and await store.txn_get(transaction) == {}
        finally:
            await store.close()

    run(main)


def test_a_claimed_transaction_resumes_from_its_preparation(server: Server) -> None:
    async def main() -> None:
        key_space = prefix()
        store = await StateStore.open(server.url, key_space)
        try:
            doc = await intent()
            await store.txq_push("link-0041", json.dumps(doc))
            claim = await store.txq_claim("link-0041", "txn-claimed1")
            assert claim.claimed and (await store.txn_get("txn-claimed1"))["step"] == "claimed"
        finally:
            await store.close()
        async with rig(server, key_space=key_space, resume=True) as r:
            await r.settle()
            (feedback,) = r.feedback()
            assert feedback["envelope"]["id"] == "txn-claimed1" and feedback["reasonCode"] == "ACT-OK"

    run(main)


def test_a_held_target_stays_held_across_a_restart(server: Server) -> None:
    async def main() -> None:
        key_space = prefix()
        controller = Controller()
        async with rig(server, key_space=key_space, controller=controller) as first:
            controller.script = ["hang"]
            _silent_from_the_submission(first)
            await first.send(await intent())
            await first.settle()
            assert first.runtime.engine.held == {"link-0041"}
        async with rig(server, key_space=key_space, controller=controller, resume=True) as second:
            await second.send(await intent())
            await second.settle()
            assert second.feedback() == [] and second.runtime.engine.held == {"link-0041"}
            assert len(controller.submissions) == 1

    run(main)


def test_a_holder_without_its_record_is_released(server: Server) -> None:
    async def main() -> None:
        key_space = prefix()
        store = await StateStore.open(server.url, key_space)
        try:
            doc = await intent()
            await store.txq_push("link-0041", json.dumps(doc))
            await store.txq_claim("link-0041", "txn-lost1")
            await store._client.delete(store.key("txn", "txn-lost1"))
            await store.txq_push("link-0041", json.dumps(await intent()))
        finally:
            await store.close()
        async with rig(server, key_space=key_space, resume=True) as r:
            await r.settle()
            assert [e.transaction for e in r.situations("orphan")] == ["txn-lost1"]
            assert [f["reasonCode"] for f in r.feedback()] == ["ACT-OK"]

    run(main)


def test_a_controller_silent_during_preparation_closes_with_act_timeout(server: Server) -> None:
    class Silent(Controller):
        async def version(self) -> ControllerVersion:
            await asyncio.sleep(3600)
            return ControllerVersion("7.0")

    async def main() -> None:
        async with rig(server, controller=Silent()) as r:
            await r.send(await intent())
            await r.settle()
            assert [(f["outcome"], f["reasonCode"]) for f in r.feedback()] == [("rejected", "ACT-TIMEOUT")]
            assert r.controller.submissions == []

    run(main)


# VerifyRead over gRPC


class Flow(binding_pb2_grpc.FlowServiceServicer):
    """A FlowService answering VerifyRead with one reading of the example observation, or refusing."""

    def __init__(self) -> None:
        self.requests: list[binding_pb2.VerifyReadRequest] = []
        self.refuse = False

    async def VerifyRead(
        self,
        request: binding_pb2.VerifyReadRequest,
        context: grpc.aio.ServicerContext[binding_pb2.VerifyReadRequest, binding_pb2.VerifyReadResponse],
    ) -> binding_pb2.VerifyReadResponse:
        self.requests.append(request)
        if self.refuse:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "no source for the target")
        doc = json.loads((EXAMPLES / "envelope" / "observation.json").read_text())
        doc.update(
            object=request.target, metric="catalog://transport/metric/modulation@1.1.0", value="qam-64"
        )
        doc.update(kind="state", unit="1", aggregation="last")
        reading = to_message(Observation.model_validate(doc))
        assert isinstance(reading, semantic_pb2.Observation)
        return binding_pb2.VerifyReadResponse(readings=[reading], missing=["link-state"])

    async def GateCheck(
        self,
        request: binding_pb2.GateCheckRequest,
        context: grpc.aio.ServicerContext[binding_pb2.GateCheckRequest, binding_pb2.GateCheckResponse],
    ) -> binding_pb2.GateCheckResponse:
        await context.abort(
            grpc.StatusCode.UNIMPLEMENTED, "this Monitoring System of the tests serves reads alone"
        )


def test_the_read_back_client_calls_verify_read_on_the_monitoring_system() -> None:
    async def main() -> None:
        server = grpc.aio.server()
        flow = Flow()  # type: ignore[abstract]
        binding_pb2_grpc.add_FlowServiceServicer_to_server(flow, server)
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        try:
            async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
                client = GrpcReadBack(channel, instance=A, generation=4)
                since = now()
                reading = await client.read(
                    "link-0041",
                    ["modulation", "link-state"],
                    since=since,
                    within_s=0.5,
                    transaction="txn-1",
                    traceparent="00-4bf92f3577b34da6a3ce929d0e0e4736-5e1a9c0d2b7f4e83-01",
                )
                assert reading.seen["modulation"].value == "qam-64"
                assert reading.seen["modulation"].id == "obs-7f3c9a52" and reading.missing == ("link-state",)
                (request,) = flow.requests
                assert (request.instance, request.generation, request.target) == (A, 4, "link-0041")
                assert list(request.metrics) == ["modulation", "link-state"]
                assert abs((request.since.ToDatetime(UTC) - since).total_seconds()) < 0.001
                assert (
                    request.within.ToTimedelta() == timedelta(seconds=0.5) and request.transaction == "txn-1"
                )
                latest = await client.read(
                    "link-0041", ["modulation"], since=None, within_s=0.0, transaction="txn-1"
                )
                assert not flow.requests[-1].HasField("since") and latest.seen
                flow.refuse = True
                with pytest.raises(ReadBackUnavailable, match="UNAVAILABLE"):
                    await client.read(
                        "link-0041", ["modulation"], since=None, within_s=0.0, transaction="txn-1"
                    )
        finally:
            await server.stop(None)

    run(main)


# The Actuator and its Monitoring System


MS_BASE: dict[str, Any] = yaml.safe_load((EXAMPLES / "runtime" / "runtime-config.ms.yaml").read_text())


class Shaper:
    """A Collect logic shaping JSON records one for one, each naming its batch."""

    async def invoke(self, capability: str, request: Message, deadline: float) -> Message:
        assert capability == "ms" and isinstance(request, logic_pb2.CollectRequest)
        records = []
        for index, batch in enumerate(request.pushed):
            for item in json.loads(batch.data):
                record = logic_pb2.Record(
                    source=batch.source, object=item["object"], metric=item["metric"], source_ref=str(index)
                )
                record.value.string_value = item["value"]
                record.event_time.FromDatetime(datetime.fromisoformat(item["event"]))
                records.append(record)
        return logic_pb2.CollectResponse(records=records)

    async def describe(self, deadline: float) -> logic_pb2.DescribeResponse:
        return logic_pb2.DescribeResponse()


def test_the_actuator_verifies_through_verify_read_on_its_monitoring_system(server: Server) -> None:
    """The whole read path: a source samples the simulated devices every 40 ms, the Monitoring System shapes
    its records through Collect and serves VerifyRead over gRPC, and the Actuator's preconditions,
    verification and evidence come from it; the evidence is what the Monitoring System published."""

    async def main() -> None:
        data = copy.deepcopy(MS_BASE)
        data["monitoring"]["scope"]["objects"] = {"mw-link": list(LINKS)}
        published: list[Mapping[str, Any]] = []

        class Out:
            async def publish(self, binding: str, document: Mapping[str, Any]) -> None:
                published.append(document)

        ms = MonitoringRuntime(
            RuntimeConfig.model_validate(data),
            logic=Shaper(),
            bindings=Out(),
            faults=FaultLog(),
            report=lambda e: None,
        )
        ms.begin(now())
        controller = Controller()

        async def sample() -> None:
            while True:
                items = [
                    {
                        "object": link,
                        "metric": "catalog://" + metric,
                        "value": str(state[attribute]),
                        "event": now().isoformat(),
                    }
                    for link, state in controller.devices.items()
                    for metric, attribute in (
                        ("transport/metric/modulation@1.1.0", "modulation-profile"),
                        ("transport/metric/link-state@1.1.0", "link-state"),
                    )
                ]
                ms.ingest(SourceRecord("sdn-device-state", json.dumps(items).encode()))
                await asyncio.sleep(0.04)

        grpc_server = grpc.aio.server()
        binding_pb2_grpc.add_FlowServiceServicer_to_server(ms.servicer(), grpc_server)
        port = grpc_server.add_insecure_port("127.0.0.1:0")
        await grpc_server.start()
        sampler = asyncio.get_running_loop().create_task(sample())
        try:
            async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
                reads = GrpcReadBack(channel, instance=A, generation=4)
                async with rig(server, controller=controller, read_back=reads) as r:
                    await r.send(await intent("link-0041"))
                    await r.send(await intent("link-0042", parameters={"profile": "qam-16"}))
                    await r.settle()
                    outcomes = {f["targets"][0]: f for f in r.feedback()}
                    assert {t: f["reasonCode"] for t, f in outcomes.items()} == {
                        "link-0041": "ACT-OK",
                        "link-0042": "ACT-OK",
                    }
                    ids = {d["envelope"]["id"] for d in published}
                    for feedback in outcomes.values():
                        evidence = set(feedback["verification"]["evidence"])
                        assert evidence and evidence <= ids, (
                            "the evidence is what the Monitoring System published"
                        )
        finally:
            sampler.cancel()
            await asyncio.gather(sampler, return_exceptions=True)
            await grpc_server.stop(None)

    run(main)
