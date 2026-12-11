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
- Over gRPC, the agent host's gate runner against the four runtimes' flow ports: the checks this work runs
  pass, and the gate stops at the first check the runtimes do not run yet."""

import asyncio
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
from hypothesis import given, settings
from hypothesis import strategies as st
from redis_server import Server, running
from test_act_runtime import Controller, Monitor
from test_act_runtime import config as act_config
from test_act_runtime import copy_of as act_copy
from test_ae_runtime import config as ae_config
from test_de_runtime import Authority as DeAuthority
from test_de_runtime import Clock as DeClock
from test_de_runtime import Engine as DeEngine
from test_de_runtime import copy_of as de_copy
from test_de_runtime import endpoint
from test_gate import NAME, gated
from test_ms_runtime import ERRORED, LINKS, T0, Rig
from test_ms_runtime import config as ms_config
from test_realization import NOW
from u6g.act import ActuatorChecks, ActuatorRuntime, BindingFault, ControllerVersion, ProbeResult
from u6g.act import check_settings as act_settings
from u6g.ae import AnalyticsRuntime
from u6g.authority import AuthorityView
from u6g.binding.v1 import binding_pb2, binding_pb2_grpc
from u6g.common.v1 import common_pb2
from u6g.contracts import Intent
from u6g.de import FabricRefused, FabricUnavailable
from u6g.errors import reason_of
from u6g.fabric.v1 import fabric_pb2
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.logic.v1 import logic_pb2
from u6g.ms import MonitoringRuntime
from u6g.runtime import FaultKind, FaultLog, canonical_digest
from u6g.runtime.gate import CHECKS, Ask, Found, GateChecks, GateServicer, Refused
from u6g.runtime.logic import LogicError
from u6g.state import StateStore
from u6g_agenthost.gate import FlowRuntimes, GateRunner

GATE = "trc-" + "a1" * 16
TRACE = f"00-{'a1' * 16}-{'b2' * 8}-01"
A = "tx-1/example.link-assurance/i-0042"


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

SOURCES = {ERRORED: "radio-counters"}
"""The source of each metric that does not come from sdn-telemetry."""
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
        rig = Rig()
        await observe(rig, 12)
        return await rig.runtime.live_observation(asked("liveObservation"))

    found = asyncio.run(scenario())
    assert found.passed and "problems" not in found.evidence
    assert (found.evidence["minCoverage"], found.evidence["windows"]) == (0.8, 2)
    assert set(found.evidence["metrics"]) == {
        "rsl",
        "mse",
        "modulation",
        "capacity",
        "link-state",
        "errored-seconds",
    }
    assert found.evidence["metrics"]["rsl"] == [
        {"start": "2026-12-01T10:01:40.000Z", "inScope": 3, "observed": 3, "published": True},
        {"start": "2026-12-01T10:01:50.000Z", "inScope": 3, "observed": 3, "published": True},
    ]
    assert [w["start"] for w in found.evidence["metrics"]["errored-seconds"]] == [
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
    assert len(early.evidence["problems"]) == 6
    assert not thin.passed
    assert thin.evidence["problems"] == ["rsl: the window 2026-12-01T10:01:50.000Z is 2 of 3 observed"]


def test_live_observation_waits_for_windows_to_close_within_its_time() -> None:
    async def scenario() -> tuple[Found, float]:
        rig = Rig()
        await observe(rig, 12, close=False)
        check = asyncio.get_running_loop().create_task(
            rig.runtime.live_observation(asked("liveObservation", 5))
        )
        await asyncio.sleep(0.05)
        assert not check.done(), "errored-seconds has one window closed of the two the check asks for"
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
    assert not any(p.startswith("errored-seconds") for p in found.evidence["problems"])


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


def actuator(
    controller: Controller | None = None,
    *,
    change: Callable[[dict[str, Any]], object] | None = None,
    monitor: Monitor | None = None,
    snapshot: Any = GATED_ACT,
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


# Over gRPC: the agent host's gate runner against the four runtimes' flow ports


def test_the_gate_runner_reaches_the_four_runtimes_and_stops_at_the_first_check_they_do_not_run(
    server: Server,
) -> None:
    """The reference agent realized against the stand-ins, its gate run by the agent host's gate runner over
    gRPC against a Monitoring System, an Analytics Engine, a Decision Engine with the reference mediator and
    an Actuator with its simulated controller: every check the runtimes run passes, and the gate fails at
    the feedback route, which no runtime runs yet, leaving the agent admitted but not active."""
    w, copies, _, _ = gated()

    async def work(store: StateStore) -> dict[str, Any]:
        rig = Rig()
        await observe(rig, 12)
        ms_cfg = ms_config()
        setattr(rig.logic, "describe", Described(build(ms_cfg)).describe)  # noqa: B010 - the rig's logic
        ae_cfg = ae_config()
        analytics = AnalyticsRuntime(ae_cfg, faults=FaultLog(), report=lambda e: None, gateway=SERVING)
        loaded = build(ae_cfg, models=[logic_pb2.ModelInUse(hook=HOOK, digest=PINNED)])
        clock = DeClock()
        act_cfg = act_config()
        controller = Controller()
        actuator_runtime = ActuatorRuntime(
            act_cfg,
            faults=FaultLog(),
            report=lambda e: None,
            store=store,
            adapter=controller,
            logic=Described(build(act_cfg)),
            authority=ActAuthority(GATED_ACT),
            bindings=_Bindings(),
            read_back=Monitor(controller),
            keys={},
        )
        async with AsyncExitStack() as stack:
            e = await stack.enter_async_context(endpoint(clock))
            engine = DeEngine(store, fabric=e.fabric, clock=clock, authority=DeAuthority(GATED_DE))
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
            runtimes = FlowRuntimes(lambda instance, capability: f"127.0.0.1:{ports[capability]}", None)
            runner = GateRunner(w.cluster, "u6g-agents", copies, runtimes, w.reports, lambda: NOW, 5.0)
            return await runner.run(NAME, 4)

    result = with_store(server, work)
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
        ("feedback", "act", False),
    ], [c.get("evidence") for c in result["checks"] if not c["passed"]]
    failed = result["checks"][-1]
    assert failed["reasonCode"] == "GATE-FEEDBACK" and "UNIMPLEMENTED" in failed["evidence"]["problem"]
    answered = [c for c in result["checks"] if c.get("capability") and c["passed"]]
    assert {c["evidence"]["gate"] for c in answered} == {result["gate"]}, "the evidence names the run"
    assert (result["outcome"], result["state"], result["failedCheck"]) == (
        "failed",
        "admittedNotActive",
        "feedback",
    )
