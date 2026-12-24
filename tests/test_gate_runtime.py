"""Work item 1.10, the runtime's side of the activation gate (u6g.runtime.gate and each capability's checks):
what each runtime runs when the gate runner asks on its flow port, FlowService.GateCheck.

- The answering every runtime shares: a request for another instance or generation is refused as VerifyRead
  refuses one, a request without its deadline, gate or trace context as malformed, a check the runtime does
  not run with UNIMPLEMENTED; a check that raises or overruns fails with the check's code before the
  deadline; every answer names the gate's run and carries its evidence.
- The Monitoring System: live observation over the latest windows of every metric, waiting within the
  check's time for windows to close; [FW] 9.3 over generated window coverages (a property test); the model
  check of the build.
- The Analytics Engine: the model check over the build, the models the logic loads, those the model gateway
  serves and the feature set.
- The Decision Engine: the conflict check against the reference mediator over gRPC, the endpoint's health
  and a dry run per action type, which fails where the agent is not registered.
- The Actuator: the controller, the verification path and the rollback, against a simulated controller and
  Monitoring System.
- The gate's messages: the run a runtime notes from its checks; the feedback route's synthetic outcome on the
  outcome binding and the outcome stream, and its arrival at the Decision Engine; the correlated dry run, its
  start at the Monitoring System, its cycle at the Decision Engine mediated as dry runs, with the probe intent
  where the cycle leaves none, and its intent checked and translated by the Actuator with nothing submitted;
  [FW] 9.3 over generated dry runs' intents, no submission and no queue whatever comes (a property test).
- Over gRPC, the agent host's gate runner against the four runtimes' flow ports, their bindings wired in the
  process: every check passes under one trace, nothing reaches the controller, and the gate takes its
  ceiling's outcome."""

import asyncio
import copy
import json
import time
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from typing import Any

import grpc
import grpc.aio
import pytest
from google.protobuf import json_format
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from redis_server import Server, running
from test_act_runtime import KEYS as ACT_KEYS
from test_act_runtime import POWER, PROFILE, Controller, Monitor, Translate, now, translation
from test_act_runtime import config as act_config
from test_act_runtime import copy_of as act_copy
from test_act_runtime import intent as signed_intent
from test_ae_runtime import Logic as AeLogic
from test_ae_runtime import config as ae_config
from test_de_runtime import Authority as DeAuthority
from test_de_runtime import Clock as DeClock
from test_de_runtime import Engine as DeEngine
from test_de_runtime import Logic as DeLogic
from test_de_runtime import copy_of as de_copy
from test_de_runtime import endpoint
from test_de_runtime import insight as de_insight
from test_de_runtime import outcome as de_outcome
from test_gate import NAME, gated
from test_ms_runtime import DEVICE_STATE, LINK_STATE, LINKS, MODULATION, T0, Rig
from test_ms_runtime import config as ms_config
from test_realization import NOW
from u6g.act import ActuatorChecks, ActuatorRuntime, BindingFault, ControllerVersion, ProbeResult
from u6g.act import check_settings as act_settings
from u6g.ae import AnalyticsRuntime
from u6g.authority import AuthorityView
from u6g.binding.v1 import binding_pb2, binding_pb2_grpc
from u6g.common.v1 import common_pb2
from u6g.contracts import ExecutionFeedback, Intent
from u6g.de import FabricRefused, FabricUnavailable
from u6g.errors import reason_of
from u6g.fabric.v1 import fabric_pb2
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.logic.v1 import logic_pb2
from u6g.ms import MonitoringRuntime
from u6g.runtime import CapabilityPipeline, FaultKind, FaultLog, Inbound, canonical_digest
from u6g.runtime.gate import CHECKS, Ask, Found, GateChecks, GateServicer, Refused, trace_id_of
from u6g.runtime.logic import LogicError
from u6g.state import StateStore
from u6g.stream import StreamUnavailable
from u6g_agenthost.gate import FlowRuntimes, GateRunner

GATE = "trc-" + "a1" * 16
TRACE = f"00-{'a1' * 16}-{'b2' * 8}-01"
A = "tx-1/example.link-assurance/0042-88e3ed9f"


def asked(check: str, deadline: float = 2.0) -> Ask:
    return Ask(check, deadline, GATE, TRACE)


def request(check: str, *, deadline: float | None = 2.0, **fields: Any) -> binding_pb2.GateCheckRequest:
    found = binding_pb2.GateCheckRequest(
        instance=fields.pop("instance", A),
        generation=fields.pop("generation", 4),
        check=check,
        gate=fields.pop("gate", GATE),
        traceparent=fields.pop("traceparent", TRACE),
    )
    if deadline is not None:
        found.deadline.FromNanoseconds(round(deadline * 1e9))
    return found


def build(config: RuntimeConfig, **change: Any) -> logic_pb2.DescribeResponse:
    """The description of the build the descriptor pins, with what the test changes."""
    fields: dict[str, Any] = {
        "image_digest": str(config.logic.image),
        "parameters_digest": canonical_digest(config.descriptor.parameters),
        "sdk_version": "0.4.0",
    }
    fields.update(change)
    return logic_pb2.DescribeResponse(**fields)


class Described:
    """A logic as the model check sees it: Describe answers with a build, fails or does not answer."""

    def __init__(
        self, answer: logic_pb2.DescribeResponse | None = None, *, fail: bool = False, hang: bool = False
    ) -> None:
        self.answer = answer or logic_pb2.DescribeResponse()
        self.fail = fail
        self.hang = hang

    async def invoke(self, capability: str, request: Any, deadline: float) -> Any:
        raise AssertionError("the gate's checks invoke no capability method")

    async def describe(self, deadline: float) -> logic_pb2.DescribeResponse:
        if self.hang:
            await asyncio.sleep(3600)
        if self.fail:
            raise LogicError("UNAVAILABLE: the logic's socket is closed")
        return self.answer


def evidence(answer: binding_pb2.GateCheckResponse) -> dict[str, Any]:
    found: dict[str, Any] = json_format.MessageToDict(answer.evidence)
    return found


# The answering every runtime shares


async def _passes(ask: Ask) -> Found:
    return Found(True, {"seen": 3, "when": datetime(2026, 12, 11, 12, 0, tzinfo=UTC)})


async def _raises(ask: Ask) -> Found:
    raise RuntimeError("the adapter broke")


async def _hangs(ask: Ask) -> Found:
    await asyncio.sleep(3600)
    return Found(True)


def shared(capability: str = "de") -> GateChecks:
    checks = {"model": _passes, "conflict": _raises, "feedback": _hangs}
    return GateChecks(capability, A, 4, checks, wall=lambda: datetime(2026, 12, 11, 12, 0, 1, tzinfo=UTC))


REFUSED: dict[str, tuple[binding_pb2.GateCheckRequest, grpc.StatusCode, str | None, str]] = {
    "another instance": (
        request("model", instance="tx-1/example.link-capacity/i-0007"),
        grpc.StatusCode.PERMISSION_DENIED,
        "ING-ORIGIN",
        "a check for tx-1/example.link-capacity/i-0007, which this runtime does not serve",
    ),
    "another generation": (
        request("model", generation=3),
        grpc.StatusCode.FAILED_PRECONDITION,
        "GEN-STALE",
        "generation 3, the runtime runs 4",
    ),
    "no deadline": (
        request("model", deadline=None),
        grpc.StatusCode.INVALID_ARGUMENT,
        "ING-SCHEMA",
        "no deadline",
    ),
    "a deadline of zero": (
        request("model", deadline=0.0),
        grpc.StatusCode.INVALID_ARGUMENT,
        "ING-SCHEMA",
        "no deadline",
    ),
    "a malformed gate": (
        request("model", gate="trc-1"),
        grpc.StatusCode.INVALID_ARGUMENT,
        "ING-SCHEMA",
        "the gate 'trc-1' is no run of the gate, trc-<32 hex>",
    ),
    "no trace context": (
        request("model", traceparent=""),
        grpc.StatusCode.INVALID_ARGUMENT,
        "ING-SCHEMA",
        "the trace context '' is no W3C traceparent",
    ),
    "no such check": (
        request("everything"),
        grpc.StatusCode.UNIMPLEMENTED,
        None,
        "'everything' is no check of the activation gate",
    ),
    "another runtime's check": (
        request("controller"),
        grpc.StatusCode.UNIMPLEMENTED,
        None,
        "the runtime of de runs no check controller of the activation gate",
    ),
}


@pytest.mark.parametrize(("sent", "code", "reason", "message"), REFUSED.values(), ids=REFUSED.keys())
def test_a_request_the_runtime_runs_no_check_for_is_refused(
    sent: binding_pb2.GateCheckRequest, code: grpc.StatusCode, reason: str | None, message: str
) -> None:
    with pytest.raises(Refused) as refused:
        shared().ask(sent)
    assert (refused.value.code, refused.value.reason, refused.value.message) == (code, reason, message)


def test_the_checks_are_the_specifications_and_a_runtime_names_no_other() -> None:
    assert list(CHECKS) == [
        "liveObservation",
        "model",
        "controller",
        "verification",
        "rollback",
        "conflict",
        "feedback",
        "dryRun",
    ]
    assert set(CHECKS.values()) == {
        f"GATE-{c}"
        for c in (
            "LIVE-OBSERVATION",
            "MODEL",
            "CONTROLLER",
            "VERIFICATION",
            "ROLLBACK",
            "CONFLICT",
            "FEEDBACK",
            "DRY-RUN",
        )
    }
    with pytest.raises(ValueError, match="authority"):
        GateChecks("act", A, 4, {"authority": _passes})


def test_an_answer_names_the_gate_and_carries_the_evidence_and_the_time() -> None:
    answer = asyncio.run(shared().answer(request("model")))
    assert answer.passed and answer.reason_code == ""
    assert evidence(answer) == {"gate": GATE, "seen": 3.0, "when": "2026-12-11 12:00:00+00:00"}
    assert answer.at.ToDatetime(tzinfo=UTC) == datetime(2026, 12, 11, 12, 0, 1, tzinfo=UTC)


def test_a_check_that_raises_or_overruns_fails_with_its_code_before_the_deadline() -> None:
    gate = shared()
    raised = asyncio.run(gate.answer(request("conflict")))
    assert (raised.passed, raised.reason_code) == (False, "GATE-CONFLICT")
    assert evidence(raised)["problem"] == "RuntimeError: the adapter broke"
    started = time.monotonic()
    late = asyncio.run(gate.answer(request("feedback", deadline=0.5)))
    elapsed = time.monotonic() - started
    assert (late.passed, late.reason_code) == (False, "GATE-FEEDBACK")
    assert evidence(late)["problem"].startswith("no result within 0.400 s")
    assert 0.4 <= elapsed < 0.5, "the answer leaves the deadline's margin for its way back"


def test_over_grpc_the_flow_port_answers_and_refuses_with_its_reason_codes() -> None:
    async def scenario() -> list[str]:
        server = grpc.aio.server()
        binding_pb2_grpc.add_FlowServiceServicer_to_server(GateServicer(shared()), server)
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        seen: list[str] = []
        try:
            async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
                stub = binding_pb2_grpc.FlowServiceStub(channel)
                answer = await stub.GateCheck(request("model"), timeout=2)
                seen.append(f"{answer.passed} {answer.reason_code!r}")
                for sent in (request("model", generation=3), request("dryRun")):
                    try:
                        await stub.GateCheck(sent, timeout=2)
                    except grpc.aio.AioRpcError as err:
                        seen.append(f"{err.code().name} {reason_of(err)}")
                try:
                    await stub.VerifyRead(binding_pb2.VerifyReadRequest(instance=A, generation=4), timeout=2)
                except grpc.aio.AioRpcError as err:
                    seen.append(err.code().name)
        finally:
            await server.stop(None)
        return seen

    assert asyncio.run(scenario()) == [
        "True ''",
        "FAILED_PRECONDITION GEN-STALE",
        "UNIMPLEMENTED None",
        "UNIMPLEMENTED",
    ]


# The Monitoring System: live observation and the model check

SOURCES = {MODULATION: DEVICE_STATE, LINK_STATE: DEVICE_STATE}
"""The source of each metric that does not come from sdn-telemetry."""


def minute_state(data: dict[str, Any]) -> None:
    """The link state in windows of a minute: a metric whose windows close less often than the others'."""
    for metric in data["monitoring"]["metrics"]:
        if metric["metric"] == LINK_STATE:
            metric["window"] = "PT60S"


VALUES = {"rsl": -41.5, "mse": -30.2, "modulation": "qam-256", "capacity": 870.0, "link-state": "up"}


def metrics_of(rig: Rig) -> dict[str, str]:
    """The metrics of the rig's flow by name, with their catalog references."""
    return {m.name: m.metric for m in rig.runtime.settings.metrics.values()}


async def observe(
    rig: Rig,
    steps: int,
    *,
    start: datetime = T0,
    leave: Callable[[int, str, str], bool] = lambda step, name, link: False,
    close: bool = True,
) -> None:
    """Records of every metric for every link in each ten seconds from start, each boundary closed; leave
    names the records the sources do not deliver. Without close, the last step's records are shaped and its
    boundary left open."""
    for step in range(steps):
        event = start + timedelta(seconds=10 * step + 1)
        for name, metric in metrics_of(rig).items():
            for link in LINKS:
                if leave(step, name, link):
                    continue
                value = VALUES.get(name, 2.0)
                rig.record(link, metric, value, event=event, source=SOURCES.get(metric, "sdn-telemetry"))
        if close or step < steps - 1:
            await rig.close(start + timedelta(seconds=10 * (step + 1)))
        else:
            await rig.runtime.collect(rig.clock.now)


def test_live_observation_passes_on_the_latest_windows_of_every_metric_at_the_minimum() -> None:
    async def scenario() -> Found:
        rig = Rig(minute_state)
        await observe(rig, 12)
        return await rig.runtime.live_observation(asked("liveObservation"))

    found = asyncio.run(scenario())
    assert found.passed and "problems" not in found.evidence
    assert (found.evidence["minCoverage"], found.evidence["windows"]) == (0.8, 2)
    assert set(found.evidence["metrics"]) == {"rsl", "mse", "modulation", "capacity", "link-state"}
    assert found.evidence["metrics"]["rsl"] == [
        {"start": "2026-12-01T10:01:40.000Z", "inScope": 3, "observed": 3, "published": True},
        {"start": "2026-12-01T10:01:50.000Z", "inScope": 3, "observed": 3, "published": True},
    ]
    assert [w["start"] for w in found.evidence["metrics"]["link-state"]] == [
        "2026-12-01T10:00:00.000Z",
        "2026-12-01T10:01:00.000Z",
    ]


def test_live_observation_fails_below_the_minimum_and_on_too_few_windows() -> None:
    async def scenario() -> tuple[Found, Found]:
        fresh = Rig()
        early = await fresh.runtime.live_observation(asked("liveObservation", 0.3))
        thin = Rig()
        await observe(
            thin, 12, leave=lambda step, name, link: step == 11 and name == "rsl" and link == LINKS[2]
        )
        return early, await thin.runtime.live_observation(asked("liveObservation", 0.3))

    early, thin = asyncio.run(scenario())
    assert not early.passed and "rsl: 0 of 2 windows closed" in early.evidence["problems"]
    assert len(early.evidence["problems"]) == 5
    assert not thin.passed
    assert thin.evidence["problems"] == ["rsl: the window 2026-12-01T10:01:50.000Z is 2 of 3 observed"]


def test_live_observation_waits_for_windows_to_close_within_its_time() -> None:
    async def scenario() -> tuple[Found, float]:
        rig = Rig(minute_state)
        await observe(rig, 12, close=False)
        check = asyncio.get_running_loop().create_task(
            rig.runtime.live_observation(asked("liveObservation", 5))
        )
        await asyncio.sleep(0.05)
        assert not check.done(), "link-state has one window closed of the two the check asks for"
        started = time.monotonic()
        await rig.close(T0 + timedelta(seconds=120))  # the boundary alone, with no record waiting
        found = await check
        return found, time.monotonic() - started

    found, waited = asyncio.run(scenario())
    assert found.passed and waited < 1.0


def test_a_window_of_gaps_alone_is_no_live_observation() -> None:
    async def scenario() -> Found:
        rig = Rig(one_metric(0.0, 2))
        await observe(rig, 2)
        rig.runtime.set_alive("sdn-telemetry", False)
        await observe(rig, 2, start=T0 + timedelta(seconds=20), leave=lambda step, name, link: True)
        return await rig.runtime.live_observation(asked("liveObservation", 0.3))

    found = asyncio.run(scenario())
    assert [w["published"] for w in found.evidence["metrics"]["rsl"]] == [True, True], "gaps published"
    assert not found.passed and found.evidence["problems"] == [
        "rsl: the window 2026-12-01T10:00:20.000Z is 0 of 3 observed"
    ]


def test_a_window_whose_publication_halts_is_no_live_observation() -> None:
    def halting(data: dict[str, Any]) -> None:
        data["monitoring"]["policy"]["sourceLoss"] = "haltPublication"

    async def scenario() -> Found:
        rig = Rig(halting)
        await observe(rig, 10)
        rig.runtime.set_alive("sdn-telemetry", False)
        await observe(rig, 2, start=T0 + timedelta(seconds=100))
        return await rig.runtime.live_observation(asked("liveObservation", 0.3))

    found = asyncio.run(scenario())
    assert not found.passed
    assert "rsl: the window 2026-12-01T10:01:40.000Z is unpublished" in found.evidence["problems"]
    assert not any(p.startswith("link-state") for p in found.evidence["problems"])


def one_metric(minimum: float, windows: int) -> Callable[[dict[str, Any]], None]:
    def change(data: dict[str, Any]) -> None:
        data["monitoring"]["metrics"] = data["monitoring"]["metrics"][:1]
        data["monitoring"]["liveObservation"] = {"minCoverage": minimum, "windows": windows}

    return change


@pytest.mark.property
@given(
    observed=st.lists(st.sets(st.sampled_from(LINKS)), min_size=0, max_size=5),
    minimum=st.sampled_from([0.0, 0.3, 0.5, 0.8, 1.0]),
    windows=st.sampled_from([2, 3]),
)
@settings(max_examples=60, deadline=None)
def test_fw_9_3_live_observation_passes_only_where_the_latest_windows_meet_the_minimum(
    observed: list[set[str]], minimum: float, windows: int
) -> None:
    """[FW] 9.3: the gate enables an agent on the platform's own evidence, so live observation passes exactly
    where the latest windows, as many as the check asks for, each observed an object and reached the
    minimum coverage of the scope view."""

    async def scenario() -> Found:
        rig = Rig(one_metric(minimum, windows))
        await observe(rig, len(observed), leave=lambda step, name, link: link not in observed[step])
        return await rig.runtime.live_observation(asked("liveObservation", 0.0))

    found = asyncio.run(scenario())
    latest = observed[-windows:]
    expected = len(observed) >= windows and all(
        len(w) >= 1 and len(w) >= minimum * len(LINKS) for w in latest
    )
    assert found.passed is expected
    assert len(found.evidence["metrics"]["rsl"]) == min(len(observed), windows)


def test_the_model_check_compares_the_build_with_the_descriptors_pins() -> None:
    cfg = ms_config()
    other = "sha256:" + "9" * 64

    async def scenario(logic: Described, deadline: float = 2.0) -> tuple[Found, FaultLog]:
        rig = Rig()
        faults = FaultLog()
        runtime = MonitoringRuntime(
            cfg, logic=logic, bindings=rig.bindings, faults=faults, report=rig.events.append
        )
        return await runtime.model(asked("model", deadline)), faults

    found, faults = asyncio.run(scenario(Described(build(cfg))))
    assert found.passed and found.evidence["imageDigest"] == str(cfg.logic.image)
    assert faults.count(FaultKind.GATE_MODEL) == 0
    found, faults = asyncio.run(scenario(Described(build(cfg, image_digest=other))))
    assert not found.passed and found.evidence["mismatches"] == [
        f"image {other}, the descriptor pins {cfg.logic.image}"
    ]
    assert faults.count(FaultKind.GATE_MODEL) == 1
    found, _ = asyncio.run(scenario(Described(fail=True)))
    assert found.evidence["mismatches"] == [
        "no description of the build: UNAVAILABLE: the logic's socket is closed"
    ]
    found, _ = asyncio.run(scenario(Described(hang=True), 0.3))
    assert found.evidence["mismatches"] == ["no description of the build: TimeoutError"]


# The Analytics Engine: the model check

PINNED = "sha256:9b1ec76c91a3cfea2ad8b620dee021c7576a7df723dcfaaeb3756a9d0c0d47e8"
HOOK = "link-fade-forecaster"


class Gateway:
    """The model gateway and the feature gateway as the gate asks them."""

    def __init__(
        self, models: Mapping[str, str] | None = None, features: Mapping[str, int] | None = None
    ) -> None:
        self.models = dict(models or {})
        self.features = dict(features or {})

    async def model(self, hook: str) -> str | None:
        return self.models.get(hook)

    async def feature_set(self, service: str) -> int | None:
        return self.features.get(service)


SERVING = Gateway({HOOK: PINNED}, {"link-fade-v3": 3})
MODEL_CASES: dict[str, tuple[Sequence[tuple[str, str]], Gateway | None, list[str]]] = {
    "the model loaded as pinned": ([(HOOK, PINNED)], Gateway(features={"link-fade-v3": 3}), []),
    "the model served as pinned": ([], SERVING, []),
    "the model loaded at another digest": (
        [(HOOK, "sha256:" + "1" * 64)],
        SERVING,
        [f"the logic loaded sha256:{'1' * 64} for the model {HOOK}, the descriptor pins {PINNED}"],
    ),
    "a model the descriptor does not pin": (
        [(HOOK, PINNED), ("other", PINNED)],
        SERVING,
        ["the logic loaded the model other, which the descriptor does not pin"],
    ),
    "no gateway": (
        [],
        None,
        [
            f"the logic loads no model {HOOK}, and no model gateway serves one",
            "no feature gateway serves the feature set link-fade-v3",
        ],
    ),
    "another model served": (
        [],
        Gateway({HOOK: "sha256:" + "2" * 64}, {"link-fade-v3": 3}),
        [f"the model gateway serves sha256:{'2' * 64} for {HOOK}, the descriptor pins {PINNED}"],
    ),
    "another version of the feature set": (
        [(HOOK, PINNED)],
        Gateway(features={"link-fade-v3": 2}),
        ["the feature gateway serves version 2 of link-fade-v3, the descriptor pins version 3"],
    ),
}


@pytest.mark.parametrize(("loaded", "gateway", "mismatches"), MODEL_CASES.values(), ids=MODEL_CASES.keys())
def test_the_analytics_model_check_takes_loaded_models_by_digest_and_served_ones_from_the_gateway(
    loaded: Sequence[tuple[str, str]], gateway: Gateway | None, mismatches: list[str]
) -> None:
    cfg = ae_config()
    faults = FaultLog()
    runtime = AnalyticsRuntime(cfg, faults=faults, report=lambda e: None, gateway=gateway)
    answer = build(cfg, models=[logic_pb2.ModelInUse(hook=h, digest=d) for h, d in loaded])
    gate = runtime.gate_checks(Described(answer))
    found = asyncio.run(gate.answer(request("model")))
    assert found.passed is (mismatches == [])
    assert evidence(found).get("mismatches", []) == mismatches
    assert faults.count(FaultKind.GATE_MODEL) == (1 if mismatches else 0)


# The Decision Engine: the conflict check


@pytest.fixture(scope="module")
def server() -> Iterator[Server]:
    with running() as instance:
        yield instance


def with_store[T](server: Server, work: Callable[[StateStore], Awaitable[T]]) -> T:
    async def main() -> T:
        store = await StateStore.open(server.url, f"u6g:tx-1:tx-1-gate-{time.monotonic_ns()}:")
        try:
            return await work(store)
        finally:
            await store.close()

    return asyncio.run(main())


GATED_DE = de_copy(common_pb2.ADMITTED_NOT_ACTIVE)


def test_the_conflict_check_against_the_reference_mediator(server: Server) -> None:
    async def work(store: StateStore) -> tuple[Found, Found, int, int]:
        clock = DeClock()
        async with endpoint(clock) as e:
            engine = DeEngine(store, fabric=e.fabric, clock=clock, authority=DeAuthority(GATED_DE))
            found = await engine.runtime.conflict(asked("conflict"))
            counted, held = sum(e.mediator.verdicts.values()), len(e.mediator.occupancies())
        async with endpoint(clock, registered=False) as e:
            engine = DeEngine(store, fabric=e.fabric, clock=clock, authority=DeAuthority(GATED_DE))
            unregistered = await engine.runtime.conflict(asked("conflict"))
        return found, unregistered, counted, held

    found, unregistered, counted, held = with_store(server, work)
    assert found.passed, found.evidence
    assert found.evidence["health"] == {"status": "SERVING", "resolver": "reference"}
    submissions = found.evidence["submissions"]
    assert [(s["actionType"], s["target"], s["verdict"], s["reasonCode"]) for s in submissions] == [
        ("transport/action/set-modulation-profile@1.1.0", "link-0041", "ALLOW", "FAB-NO-CONFLICT"),
        ("transport/action/set-tx-power@1.0.0", "link-0041", "ALLOW", "FAB-NO-CONFLICT"),
    ]
    assert (counted, held) == (0, 0), "a dry run is decided without effect: no verdict counted, nothing held"
    assert not unregistered.passed
    assert [s["refused"] for s in unregistered.evidence["submissions"]] == ["FAB-NOT-REGISTERED"] * 2


class FakeFabric:
    """A fabric endpoint whose health and verdicts the test sets; it keeps every submission."""

    def __init__(
        self,
        status: fabric_pb2.HealthReply.Status.ValueType = fabric_pb2.HealthReply.SERVING,
        answer: fabric_pb2.Verdict | Exception | None = None,
    ) -> None:
        self.status = status
        self.answer = answer or fabric_pb2.Verdict(
            kind=fabric_pb2.Verdict.DENY, verdict_id="vrd-1", reason_code="FAB-PRIORITY"
        )
        self.submitted: list[fabric_pb2.Submission] = []

    async def health(self, deadline_s: float) -> fabric_pb2.HealthReply:
        return fabric_pb2.HealthReply(status=self.status, resolver="adapter")

    async def submit(self, submission: fabric_pb2.Submission, deadline_s: float) -> fabric_pb2.Verdict:
        self.submitted.append(submission)
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


CONFLICT_CASES: dict[str, tuple[FakeFabric, Sequence[str], str | None]] = {
    "a denial by priority": (FakeFabric(), LINKS, None),
    "an endpoint degraded": (
        FakeFabric(fabric_pb2.HealthReply.DEGRADED),
        LINKS,
        "the fabric endpoint is DEGRADED",
    ),
    "no verdict": (
        FakeFabric(answer=FabricUnavailable("DEADLINE_EXCEEDED")),
        LINKS,
        "no verdict on the dry run",
    ),
    "a refusal": (FakeFabric(answer=FabricRefused("FAB-IDENTITY", "PERMISSION_DENIED")), LINKS, "refused"),
    "an unmapped action type": (
        FakeFabric(answer=fabric_pb2.Verdict(kind=fabric_pb2.Verdict.DENY, reason_code="FAB-UNMAPPED")),
        LINKS,
        "decided DENY with FAB-UNMAPPED",
    ),
    "a verdict of no kind": (FakeFabric(answer=fabric_pb2.Verdict()), LINKS, "a verdict of no kind"),
    "no object in the control scope": (FakeFabric(), (), "the control scope holds no object of mw-link"),
}


@pytest.mark.parametrize(("fabric", "scope", "problem"), CONFLICT_CASES.values(), ids=CONFLICT_CASES.keys())
def test_the_conflict_check_fails_where_the_binding_cannot_be_shown(
    server: Server, fabric: FakeFabric, scope: Sequence[str], problem: str | None
) -> None:
    fabric.submitted.clear()

    async def work(store: StateStore) -> Found:
        authority = DeAuthority(de_copy(common_pb2.ADMITTED_NOT_ACTIVE, scope=scope))
        engine = DeEngine(store, fabric=fabric, authority=authority)
        return await engine.runtime.conflict(asked("conflict"))

    found = with_store(server, work)
    assert found.passed is (problem is None), found.evidence
    if problem is not None:
        assert any(problem in p for p in found.evidence["problems"]), found.evidence["problems"]
    for submission in fabric.submitted:
        intent = Intent.model_validate(json.loads(submission.intent_envelope))
        assert submission.dry_run and intent.envelope.producer == A and intent.targets == ["link-0041"]


# The Actuator: the controller, the verification path and the rollback

GATED_ACT = act_copy(common_pb2.ADMITTED_NOT_ACTIVE)


class ActAuthority:
    def __init__(self, snapshot: Any) -> None:
        self.copy = snapshot

    def snapshot(self) -> AuthorityView:
        return AuthorityView(snapshot=self.copy)


class Taken:
    """Bindings that take every document, or refuse those of the bindings named."""

    def __init__(self, refusing: Sequence[str] = ()) -> None:
        self.refusing = set(refusing)
        self.published: list[tuple[str, Mapping[str, Any]]] = []

    async def publish(self, binding: str, document: Mapping[str, Any]) -> None:
        if binding in self.refusing:
            raise ConnectionError(f"{binding} takes nothing")
        self.published.append((binding, document))


class Stream:
    """The domain's outcome stream as an Actuator reaches it; down, it takes nothing."""

    topic = "u6g.outcomes.tx-1"

    def __init__(self, down: bool = False) -> None:
        self.down = down
        self.records: list[Mapping[str, Any]] = []

    async def publish(self, document: Mapping[str, Any]) -> None:
        if self.down:
            raise StreamUnavailable(f"{self.topic}: the stream layer is down")
        self.records.append(document)


def actuator(
    controller: Controller | None = None,
    *,
    change: Callable[[dict[str, Any]], object] | None = None,
    monitor: Monitor | None = None,
    snapshot: Any = GATED_ACT,
    bindings: Taken | None = None,
    outcomes: Stream | None = None,
) -> ActuatorChecks:
    cfg = act_config(change)
    controller = controller or Controller()
    return ActuatorChecks(
        act_settings(cfg),
        cfg,
        adapter=controller,
        read_back=monitor or Monitor(controller),
        authority=ActAuthority(snapshot),
        logic=Described(build(cfg)),
        faults=FaultLog(),
        bindings=bindings or Taken(),
        outcomes=outcomes,
        wall=now,
    )


class Unreachable(Controller):
    async def probe(self) -> ProbeResult:
        return ProbeResult(False, "readOnly", "no route to the controller")


class Faulty(Controller):
    async def version(self) -> ControllerVersion:
        raise BindingFault("ACT-TIMEOUT", "the controller went away")


def test_the_controller_check_takes_the_version_in_range_and_a_controller_probe_reaches() -> None:
    found = asyncio.run(actuator().controller(asked("controller")))
    assert found.passed and found.evidence == {
        "binding": "transport/binding/tfs-nbi@2.0.0",
        "versions": ">=7.0 <8.0",
        "version": "7.0.1",
        "reachable": True,
        "rollbackRoute": "readOnly",
    }
    for controller, problem in (
        (Controller("8.1.0"), "the controller reports version 8.1.0, the descriptor accepts >=7.0 <8.0"),
        (Unreachable(), "probe() does not reach the controller: no route to the controller"),
        (Faulty(), "version(): ACT-TIMEOUT: the controller went away"),
    ):
        found = asyncio.run(actuator(controller).controller(asked("controller")))
        assert not found.passed and found.evidence["problems"] == [problem]


def by_query(data: dict[str, Any]) -> None:
    for action in data["actuation"]["actions"]:
        action["verification"]["method"] = "controllerQuery"
        action["verification"]["predicate"] = {"all": [{"attribute": "tx-power", "gt": 0}]}


def unverifiable(data: dict[str, Any]) -> None:
    for action in data["actuation"]["actions"]:
        action["verification"] = {"method": "none"}
        action["ceiling"] = {"max": 2, "period": "PT1H"}


def test_the_verification_check_reads_back_each_verifiable_action_type() -> None:
    found = asyncio.run(actuator().verification(asked("verification")))
    assert found.passed, found.evidence
    actions = found.evidence["actions"]
    assert [(a["actionType"], a["method"], a["target"], list(a["read"])) for a in actions] == [
        ("transport/action/set-modulation-profile@1.1.0", "msObservation", "link-0041", ["modulation"]),
        ("transport/action/set-tx-power@1.0.0", "msObservation", "link-0041", ["tx-power"]),
    ]
    controller = Controller()
    silent = Monitor(controller)
    silent.observing = False
    found = asyncio.run(actuator(controller, monitor=silent).verification(asked("verification", 1.0)))
    assert not found.passed
    assert found.evidence["problems"][0] == (
        "transport/action/set-modulation-profile@1.1.0: the read-back of link-0041 holds no modulation"
    )
    controller = Controller()
    found = asyncio.run(actuator(controller, change=by_query).verification(asked("verification")))
    assert not found.passed and "holds no state that reflects the device" in found.evidence["problems"][0]
    controller.reflects_device = True
    found = asyncio.run(actuator(controller, change=by_query).verification(asked("verification")))
    assert found.passed and found.evidence["actions"][0]["read"] == {"tx-power": 18}
    found = asyncio.run(actuator(change=unverifiable).verification(asked("verification")))
    assert found.passed and [a["method"] for a in found.evidence["actions"]] == ["none", "none"]


def test_the_rollback_check_reads_the_state_a_rollback_would_restore() -> None:
    found = asyncio.run(actuator().rollback(asked("rollback")))
    assert found.passed and found.evidence["route"] == "readOnly"
    assert [a["restores"] for a in found.evidence["actions"]] == [
        {"modulation-profile": "qam-256"},
        {"tx-power": 18},
    ]
    controller = Controller()
    for device in controller.devices.values():
        del device["tx-power"]
    found = asyncio.run(actuator(controller).rollback(asked("rollback")))
    assert not found.passed and found.evidence["problems"] == [
        "transport/action/set-tx-power@1.0.0: the state of link-0041 holds no tx-power to restore"
    ]

    def without_rollback(data: dict[str, Any]) -> None:
        for action in data["actuation"]["actions"]:
            action["rollback"] = False

    found = asyncio.run(actuator(change=without_rollback).rollback(asked("rollback")))
    assert found.passed and found.evidence == {"actions": []}
    found = asyncio.run(
        actuator(snapshot=act_copy(common_pb2.ADMITTED_NOT_ACTIVE, scope=())).rollback(asked("rollback"))
    )
    assert not found.passed and len(found.evidence["problems"]) == 2


def test_the_actuators_checks_run_through_its_runtime(server: Server) -> None:
    async def work(store: StateStore) -> list[tuple[str, bool]]:
        cfg = act_config()
        controller = Controller()
        runtime = ActuatorRuntime(
            cfg,
            faults=FaultLog(),
            report=lambda e: None,
            store=store,
            adapter=controller,
            logic=Described(build(cfg)),
            authority=ActAuthority(GATED_ACT),
            bindings=_Bindings(),
            read_back=Monitor(controller),
            keys={},
        )
        gate = runtime.gate_checks()
        return [
            (c, (await gate.answer(request(c))).passed)
            for c in ("model", "controller", "verification", "rollback")
        ]

    assert with_store(server, work) == [
        ("model", True),
        ("controller", True),
        ("verification", True),
        ("rollback", True),
    ]


class _Bindings:
    async def publish(self, binding: str, document: Mapping[str, Any]) -> None:
        raise AssertionError("an Actuator under the gate publishes nothing")


# The gate's messages: the run a runtime notes, the feedback route and the correlated dry run

RUN = GATE.removeprefix("trc-")
ELSEWHERE = f"00-{'c3' * 16}-{'b2' * 8}-01"
"""The trace context of a message outside the gate's run."""


def test_a_runtime_notes_the_run_it_was_asked_a_check_in() -> None:
    gate = shared()
    assert not gate.trace.holds(TRACE)
    with pytest.raises(Refused):
        gate.ask(request("model", instance="tx-1/example.link-capacity/i-0007"))
    assert gate.trace.gate is None, "a refused request notes nothing"
    gate.ask(request("model"))
    assert gate.trace.holds(TRACE) and gate.trace.run == RUN and not gate.trace.holds(ELSEWHERE)
    gate.ask(request("model", gate="trc-" + "c3" * 16, traceparent=ELSEWHERE))
    assert gate.trace.holds(ELSEWHERE) and not gate.trace.holds(TRACE), "a new run replaces the last"
    assert not gate.trace.holds("00-nonsense") and not gate.trace.holds(None)


def test_the_feedback_route_puts_a_synthetic_outcome_on_the_binding_and_the_stream() -> None:
    bindings, stream = Taken(), Stream()
    found = asyncio.run(actuator(bindings=bindings, outcomes=stream).feedback(asked("feedback")))
    assert found.passed and found.evidence == {
        "outcome": f"txn-gate-{RUN}",
        "bindings": ["b-0042-88e3ed9f-act-de"],
        "stream": "u6g.outcomes.tx-1",
    }
    ((binding, document),) = bindings.published
    assert binding == "b-0042-88e3ed9f-act-de" and stream.records == [document]
    feedback = ExecutionFeedback.model_validate(document)
    envelope = feedback.envelope
    assert (envelope.intent, envelope.correlation, envelope.traceparent) == (
        f"int-gate-{RUN}",
        f"cor-gate-{RUN}",
        TRACE,
    )
    assert (feedback.outcome, feedback.reason_code, feedback.final) == ("rejected", "ACT-GATE", True)
    for taken, outcomes, problem in (
        (Taken(), None, "no outcome stream"),
        (Taken(), Stream(down=True), "the stream layer is down"),
        (Taken(["b-0042-88e3ed9f-act-de"]), Stream(), "b-0042-88e3ed9f-act-de takes nothing"),
    ):
        found = asyncio.run(actuator(bindings=taken, outcomes=outcomes).feedback(asked("feedback")))
        assert not found.passed and problem in " ".join(found.evidence["problems"]), found.evidence


async def act_intent(
    *,
    kind: str = "allow",
    trace: str = TRACE,
    target: str = "link-0041",
    power: int | None = None,
) -> dict[str, Any]:
    """An intent of the correlated dry run as the Decision Engine publishes it: a dry run's verdict, with no
    token, in the trace given."""
    parameters = {"powerDbm": power} if power is not None else None
    doc = await signed_intent(target, action=POWER if power is not None else PROFILE, parameters=parameters)
    envelope = doc["envelope"]
    envelope["verdict"] = {"kind": kind, "ref": envelope["verdict"]["ref"]}
    envelope["traceparent"] = trace
    return doc


class Actuator:
    """An Actuator in its pipeline against a real state store, its run of the gate noted."""

    def __init__(
        self,
        store: StateStore,
        *,
        controller: Controller | None = None,
        snapshot: Any = GATED_ACT,
        translate: Translate | None = None,
    ) -> None:
        cfg = act_config()
        self.controller = controller or Controller()
        self.translate = translate or Built(cfg)
        self.bindings = Taken()
        self.stream = Stream()
        self.faults = FaultLog()
        authority = ActAuthority(snapshot)
        self.runtime = ActuatorRuntime(
            cfg,
            faults=self.faults,
            report=lambda e: None,
            store=store,
            adapter=self.controller,
            logic=self.translate,
            authority=authority,
            bindings=self.bindings,
            read_back=Monitor(self.controller),
            keys=ACT_KEYS,
            outcomes=self.stream,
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
        )
        self.runtime.gate_checks().ask(request("model"))

    async def answers(self, doc: Mapping[str, Any]) -> list[str]:
        """The reason codes of the feedback the intent receives."""
        before = len(self.bindings.published)
        await self.pipeline.on_input(Inbound("b-0042-88e3ed9f-de-act", doc))
        return [str(d["reasonCode"]) for _, d in self.bindings.published[before:]]


def unmapped(request_: logic_pb2.TranslateRequest) -> logic_pb2.TranslateResponse:
    return translation(request_, operation="device.reboot")


def test_the_dry_runs_intent_is_checked_and_translated_with_nothing_submitted(server: Server) -> None:
    async def work(store: StateStore) -> dict[str, Any]:
        found: dict[str, Any] = {}
        a = Actuator(store)
        found["gate"] = await a.answers(await act_intent())
        found["translated"] = len(a.translate.requests)
        found["submitted"] = a.controller.submissions
        found["queued"] = sorted(await store.txq_targets())
        found["stream"] = [d["reasonCode"] for d in a.stream.records]
        found["version"] = await Actuator(store, controller=Controller("8.1.0")).answers(await act_intent())
        odd = Built(act_config())
        odd.answer = unmapped
        found["unmapped"] = await Actuator(store, translate=odd).answers(await act_intent())
        found["outside"] = await Actuator(store).answers(await act_intent(target="link-0099"))
        found["denied"] = await Actuator(store).answers(await act_intent(kind="deny"))
        elsewhere = await signed_intent()
        elsewhere["envelope"]["traceparent"] = ELSEWHERE
        found["elsewhere"] = await Actuator(store).answers(elsewhere)
        active = Actuator(store, snapshot=act_copy(common_pb2.CLOSED_LOOP_FULL))
        found["active"] = await active.answers(await act_intent())
        found["active submitted"] = active.controller.submissions
        return found

    found = with_store(server, work)
    assert found["gate"] == ["ACT-GATE"] and found["translated"] == 1 and found["stream"] == ["ACT-GATE"]
    assert found["submitted"] == [] and found["queued"] == [], "nothing submitted, nothing queued"
    assert found["version"] == ["ACT-BINDING-VERSION"] and found["unmapped"] == ["ACT-UNMAPPED"]
    assert found["outside"] == ["ACT-LAST-MILE"] and found["denied"] == ["ACT-LAST-MILE"]
    assert found["elsewhere"] == ["PRE-AUTHORITY-STATE"], "outside the gate's trace the copy's state refuses"
    assert found["active"] == ["ACT-LAST-MILE"] and found["active submitted"] == [], (
        "an active copy wants tokens"
    )


@pytest.mark.property
@given(
    kind=st.sampled_from(["allow", "modify", "deny", "defer"]),
    target=st.sampled_from(["link-0041", "link-0043", "link-0099"]),
    power=st.integers(0, 30),
)
@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
def test_fw_9_3_the_dry_run_reaches_no_controller_and_passes_only_a_whole_intent(
    server: Server, kind: str, target: str, power: int
) -> None:
    """[FW] 9.3: the gate proves the agent without effect; an Actuator under the gate submits nothing to its
    controller and queues nothing, whatever the dry run's intent, and answers ACT-GATE exactly where the
    intent has a permitting verdict and lies within the action space and the control scope."""

    async def work(store: StateStore) -> tuple[list[str], int, list[str]]:
        a = Actuator(store)
        answers = await a.answers(await act_intent(kind=kind, target=target, power=power))
        return answers, len(a.controller.submissions), sorted(await store.txq_targets())

    answers, submitted, queued = with_store(server, work)
    whole = kind in ("allow", "modify") and target in ("link-0041", "link-0043") and 5 <= power <= 24
    assert answers == ["ACT-GATE" if whole else "ACT-LAST-MILE"]
    assert submitted == 0 and queued == []


def gate_insight(*, trace: str = TRACE, **change: Any) -> dict[str, Any]:
    doc = de_insight(**change)
    doc["envelope"]["traceparent"] = trace
    return doc


def gate_outcome(intent: str, code: str = "ACT-GATE", *, trace: str = TRACE) -> dict[str, Any]:
    doc = de_outcome(intent)
    doc["envelope"].update(traceparent=trace, correlation=f"cor-{RUN[:12]}")
    doc.update(outcome="rejected", final=True, reasonCode=code)
    return doc


def allow() -> fabric_pb2.Verdict:
    return fabric_pb2.Verdict(
        kind=fabric_pb2.Verdict.ALLOW, verdict_id="vrd-dry0", reason_code="FAB-NO-CONFLICT"
    )


def deciding(store: StateStore, fabric: FakeFabric, logic: DeLogic | None = None) -> DeEngine:
    engine = DeEngine(store, fabric=fabric, authority=DeAuthority(GATED_DE), logic=logic)
    engine.runtime.gate_checks(Described()).ask(request("model"))
    return engine


def test_the_dry_runs_cycle_mediates_without_effect_and_ends_with_the_actuators_answer(
    server: Server,
) -> None:
    async def work(store: StateStore) -> tuple[Any, ...]:
        fabric = FakeFabric(answer=allow())
        engine = deciding(store, fabric)
        await engine.feed(gate_insight())
        (published,) = engine.intents()
        early = await engine.runtime.dry_run_returned(asked("dryRun", 0.3))
        await engine.feed(gate_outcome(published["envelope"]["id"]), binding="b-0042-88e3ed9f-act-de")
        found = await engine.runtime.dry_run_returned(asked("dryRun"))
        return fabric, engine, published, early, found

    fabric, engine, published, early, found = with_store(server, work)
    (submission,) = fabric.submitted
    assert submission.dry_run, "the fabric decides the dry run without effect and without a token"
    envelope = published["envelope"]
    assert envelope["verdict"] == {"kind": "allow", "ref": "vrd-dry0"} and envelope["correlation"].startswith(
        "cor-"
    )
    assert trace_id_of(envelope["traceparent"]) == RUN and len(engine.logic.requests) == 1
    assert not early.passed and early.evidence["problems"] == [f"no outcome of {envelope['id']} came back"]
    assert found.passed and found.evidence["declined"] == [], found.evidence
    assert found.evidence["intents"][envelope["id"]]["answer"]["reasonCode"] == "ACT-GATE"
    assert engine.runtime.flagged == frozenset(), "the gate's outcome flags no objective"


def test_the_dry_run_forms_its_probe_where_the_cycle_leaves_no_intent(server: Server) -> None:
    async def work(store: StateStore) -> tuple[Found, Found, int]:
        silent = deciding(store, FakeFabric(answer=allow()), DeLogic(lambda r: []))
        await silent.feed(gate_insight())
        (probe,) = silent.intents()
        await silent.feed(gate_outcome(probe["envelope"]["id"]), binding="b-0042-88e3ed9f-act-de")
        quiet = await silent.runtime.dry_run_returned(asked("dryRun"))
        unsure = deciding(store, FakeFabric(answer=allow()))
        await unsure.feed(gate_insight(confidence=0.3))
        (formed,) = unsure.intents()
        await unsure.feed(gate_outcome(formed["envelope"]["id"]), binding="b-0042-88e3ed9f-act-de")
        declined = await unsure.runtime.dry_run_returned(asked("dryRun"))
        return quiet, declined, len(unsure.logic.requests)

    quiet, declined, called = with_store(server, work)
    assert quiet.passed and quiet.evidence["declined"] == ["the logic's proposals left no intent"]
    assert declined.passed and declined.evidence["declined"][0].startswith("lowConfidence")
    assert called == 0, "a declined cycle calls no logic; the probe carries the chain"


def test_the_dry_run_fails_where_the_fabric_permits_nothing_or_no_input_comes(server: Server) -> None:
    async def work(store: StateStore) -> tuple[Found, Found, Found, list[str], Found]:
        denied = deciding(store, FakeFabric())
        await denied.feed(gate_insight())
        refused = await denied.runtime.dry_run_returned(asked("dryRun", 0.3))
        idle = await deciding(store, FakeFabric()).runtime.dry_run_returned(asked("dryRun", 0.3))
        failing = deciding(store, FakeFabric(answer=allow()))
        await failing.feed(gate_insight())
        (formed,) = failing.intents()
        await failing.feed(
            gate_outcome(formed["envelope"]["id"], "ACT-UNMAPPED"), binding="b-0042-88e3ed9f-act-de"
        )
        unmapped_ = await failing.runtime.dry_run_returned(asked("dryRun", 0.3))
        outside = deciding(store, FakeFabric(answer=allow()))
        await outside.feed(gate_insight(trace=ELSEWHERE))
        stale = deciding(store, FakeFabric(answer=allow()))
        await stale.feed(gate_insight(age=30.0))
        old = await stale.runtime.dry_run_returned(asked("dryRun", 0.3))
        return refused, idle, unmapped_, [e.reason_code for e in outside.events], old

    refused, idle, unmapped_, codes, old = with_store(server, work)
    assert not refused.passed and refused.evidence["problems"] == ["the dry run published no intent"]
    assert [i["verdict"] for i in refused.evidence["intents"].values()] == ["deny"]
    assert not idle.passed and idle.evidence["problems"] == [
        "no input of the gate's trace reached the Decision Engine"
    ]
    assert not unmapped_.passed and unmapped_.evidence["problems"][0].endswith(
        "the Actuator answered ACT-UNMAPPED"
    )
    assert codes == ["PRE-AUTHORITY-STATE"], "outside the gate's trace the copy's state refuses"
    assert not old.passed and old.evidence["declined"][-1].startswith("no probe intent: no evidence supplied")
    assert old.evidence["problems"] == ["the dry run published no intent"], "a stale input carries no probe"


def test_the_gates_trace_marks_no_cycle_once_the_copy_is_active(server: Server) -> None:
    async def work(store: StateStore) -> tuple[FakeFabric, DeEngine]:
        fabric = FakeFabric(answer=allow())
        engine = DeEngine(store, fabric=fabric, authority=DeAuthority(de_copy(common_pb2.CLOSED_LOOP_FULL)))
        engine.runtime.gate_checks(Described()).ask(request("model"))
        await engine.feed(gate_insight())
        return fabric, engine

    fabric, engine = with_store(server, work)
    (submission,) = fabric.submitted
    assert not submission.dry_run, "an active agent's intent is mediated as any intent"
    assert engine.intents() == [], "a verdict without a token publishes nothing outside the dry run"


def test_the_feedback_route_ends_when_the_synthetic_outcome_came(server: Server) -> None:
    async def work(store: StateStore) -> tuple[Found, Found, Found]:
        engine = deciding(store, FakeFabric())
        early = await engine.runtime.feedback_came(asked("feedback", 0.3))
        await engine.feed(gate_outcome(f"int-gate-{RUN}"), binding="b-0042-88e3ed9f-act-de")
        came = await engine.runtime.feedback_came(asked("feedback"))
        other = deciding(store, FakeFabric())
        await other.feed(gate_outcome(f"int-gate-{RUN}", "ACT-REJECTED"), binding="b-0042-88e3ed9f-act-de")
        return early, came, await other.runtime.feedback_came(asked("feedback"))

    early, came, rejected = with_store(server, work)
    assert (
        not early.passed
        and early.evidence["problem"] == f"no synthetic outcome of int-gate-{RUN} reached the Decision Engine"
    )
    assert came.passed and came.evidence["reasonCode"] == "ACT-GATE"
    assert (
        not rejected.passed and rejected.evidence["problem"] == "the synthetic outcome came with ACT-REJECTED"
    )


def test_the_dry_run_starts_with_the_latest_reading_in_the_gates_trace() -> None:
    async def scenario() -> tuple[Found, Found, Mapping[str, Any]]:
        rig = Rig()
        await observe(rig, 2)
        started = await rig.runtime.dry_run(asked("dryRun"))
        observation = rig.observations()[-1]
        return started, await Rig().runtime.dry_run(asked("dryRun")), observation

    started, empty, observation = asyncio.run(scenario())
    assert started.passed and (started.evidence["object"], started.evidence["metric"]) == ("link-0041", "rsl")
    assert observation["envelope"]["id"] == started.evidence["observation"]
    assert trace_id_of(observation["envelope"]["traceparent"]) == RUN and observation["aggregation"] == "last"
    assert (
        not empty.passed and empty.evidence["problem"] == "no reading of a metric in scope starts the cycle"
    )


# Over gRPC: the agent host's gate runner against the four runtimes' flow ports, the loop wired in the process


class Loop:
    """The bindings of the four capabilities in the process: a document published on a binding goes to the
    pipeline that consumes it, as a task of its own, and every publication is kept."""

    def __init__(self) -> None:
        self.routes: dict[str, CapabilityPipeline] = {}
        self.published: list[tuple[str, Mapping[str, Any]]] = []
        self.tasks: set[asyncio.Task[Any]] = set()

    async def publish(self, binding: str, document: Mapping[str, Any]) -> None:
        self.published.append((binding, document))
        consumer = self.routes.get(binding)
        if consumer is not None:
            inbound = Inbound(binding, copy.deepcopy(dict(document)))
            task = asyncio.get_running_loop().create_task(consumer.on_input(inbound))
            self.tasks.add(task)
            task.add_done_callback(self.tasks.discard)


class Built(Translate):
    """The Actuator's Translate whose Describe reports the build the descriptor pins."""

    def __init__(self, config: RuntimeConfig) -> None:
        super().__init__()
        self.config = config

    async def describe(self, deadline: float) -> logic_pb2.DescribeResponse:
        return build(self.config)


def test_the_gate_runner_passes_an_agent_whose_four_runtimes_run_every_check(server: Server) -> None:
    """The reference agent realized against the stand-ins, its gate run by the agent host's gate runner over
    gRPC against a Monitoring System, an Analytics Engine, a Decision Engine with the reference mediator and
    an Actuator with its simulated controller, their bindings wired in the process: every check passes, the
    feedback route's synthetic outcome and the correlated dry run's cycle reach the Decision Engine under the
    gate's trace, the controller receives no submission, and the gate takes its ceiling's outcome."""
    w, copies, _, _ = gated()

    async def work(store: StateStore) -> tuple[dict[str, Any], Loop, Controller, Stream, Any]:
        loop = Loop()
        rig = Rig()
        await observe(rig, 13, close=False)
        ms_cfg = ms_config()
        setattr(rig.logic, "describe", Described(build(ms_cfg)).describe)  # noqa: B010 - the rig's logic
        setattr(rig.bindings, "publish", loop.publish)  # noqa: B010 - the loop takes the rig's observations
        at = rig.clock
        ae_cfg = ae_config()
        analytics = AnalyticsRuntime(
            ae_cfg, faults=FaultLog(), report=lambda e: None, gateway=SERVING, wall=at
        )
        loop.routes["b-0042-88e3ed9f-ms-ae"] = CapabilityPipeline(
            ae_cfg,
            AeLogic(),
            pre_gate=analytics.pre_gate,
            post_gate=analytics.post_gate,
            envelope=analytics.envelope,
            bindings=loop,
            failure_policy=analytics.failure_policy,
            authority=DeAuthority(GATED_DE),
            wall=at,
        )
        loaded = build(ae_cfg, models=[logic_pb2.ModelInUse(hook=HOOK, digest=PINNED)])
        clock = DeClock(at.now)
        act_cfg = act_config()
        controller = Controller()
        stream = Stream()
        translate = Built(act_cfg)
        act_authority = ActAuthority(GATED_ACT)
        actuator_runtime = ActuatorRuntime(
            act_cfg,
            faults=FaultLog(),
            report=lambda e: None,
            store=store,
            adapter=controller,
            logic=translate,
            authority=act_authority,
            bindings=loop,
            read_back=Monitor(controller),
            keys={},
            outcomes=stream,
        )
        loop.routes["b-0042-88e3ed9f-de-act"] = CapabilityPipeline(
            act_cfg,
            translate,
            pre_gate=actuator_runtime.pre_gate,
            post_gate=actuator_runtime.post_gate,
            envelope=actuator_runtime.envelope,
            bindings=loop,
            failure_policy=actuator_runtime.failure_policy,
            authority=act_authority,
        )
        async with AsyncExitStack() as stack:
            e = await stack.enter_async_context(endpoint(clock))
            engine = DeEngine(store, fabric=e.fabric, clock=clock, authority=DeAuthority(GATED_DE))
            setattr(engine.bindings, "publish", loop.publish)  # noqa: B010 - the loop takes its intents
            loop.routes["b-0042-88e3ed9f-ae-de"] = engine.pipeline
            loop.routes["b-0042-88e3ed9f-act-de"] = engine.pipeline
            gates = {
                "ms": rig.runtime.gate_checks(),
                "ae": analytics.gate_checks(Described(loaded)),
                "de": engine.runtime.gate_checks(Described(build(engine.config))),
                "act": actuator_runtime.gate_checks(),
            }
            ports: dict[str, int] = {}
            for capability, gate in gates.items():
                flow = grpc.aio.server()
                binding_pb2_grpc.add_FlowServiceServicer_to_server(GateServicer(gate), flow)
                ports[capability] = flow.add_insecure_port("127.0.0.1:0")
                await flow.start()
                stack.push_async_callback(flow.stop, None)
            runtimes = FlowRuntimes(
                lambda instance, generation, capability: f"127.0.0.1:{ports[capability]}", None
            )
            runner = GateRunner(w.cluster, "u6g-agents", copies, runtimes, w.reports, lambda: NOW, 5.0)
            result = await runner.run(NAME, 4)
            await asyncio.gather(*loop.tasks)
            return result, loop, controller, stream, e.mediator

    result, loop, controller, stream, mediator = with_store(server, work)
    checks = [(c["check"], c.get("capability", ""), c["passed"]) for c in result["checks"]]
    assert checks == [
        ("liveObservation", "ms", True),
        ("model", "ms", True),
        ("model", "ae", True),
        ("model", "de", True),
        ("model", "act", True),
        ("authority", "", True),
        ("controller", "act", True),
        ("verification", "act", True),
        ("rollback", "act", True),
        ("conflict", "de", True),
        ("feedback", "act", True),
        ("feedback", "de", True),
        ("dryRun", "ms", True),
        ("dryRun", "de", True),
    ], [c.get("evidence") for c in result["checks"] if not c["passed"]]
    assert (result["outcome"], result["state"]) == ("full", "closedLoopFull") and "failedCheck" not in result
    answered = [c for c in result["checks"] if c.get("capability")]
    assert {c["evidence"]["gate"] for c in answered} == {result["gate"]}, "the evidence names the run"
    run = result["gate"].removeprefix("trc-")
    traced = {b for b, d in loop.published if trace_id_of(d["envelope"].get("traceparent")) == run}
    assert traced == {
        "b-0042-88e3ed9f-ms-ae",
        "b-0042-88e3ed9f-ae-de",
        "b-0042-88e3ed9f-de-act",
        "b-0042-88e3ed9f-act-de",
    }, "one trace, the loop"
    dry = next(c for c in result["checks"] if (c["check"], c.get("capability")) == ("dryRun", "de"))
    (intent,) = dry["evidence"]["intents"].values()
    assert intent["verdict"] == "allow" and intent["answer"]["reasonCode"] == "ACT-GATE"
    assert dry["evidence"]["declined"] == [], "the logic formed the dry run's intent"
    assert controller.submissions == [], "nothing reaches the controller"
    assert sum(mediator.verdicts.values()) == 0 and mediator.occupancies() == (), (
        "the fabric decided dry runs"
    )
    assert [d["reasonCode"] for d in stream.records] == ["ACT-GATE", "ACT-GATE"], (
        "both outcomes on the stream"
    )
