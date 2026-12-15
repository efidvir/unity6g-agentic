"""Work item 1.10, the activation gate (u6g_agenthost.gate), on the reference agent realized against the
stand-ins: the gate runner reaches the runtimes through the runtimes' stand-in (u6g_agenthost.memory) and,
over gRPC, through FlowService.GateCheck on a flow port served in the process.

- The nine checks run in order, the runtimes' checks with one gate identity, one trace and the deadline; a
  gate whose checks pass takes the outcome its ceiling bounds, records it in the AgentInstance and reports it.
- A failed check stops the gate, which leaves the copy admitted but not active; a runtime that gives no answer
  in time, or answers with another code, fails its check with the check's code; the authority check fails
  where a hold withdrew part of the scope.
- The gate refuses a generation it does not hold, and one that is not Gating; a generation that ended while
  its gate ran, deleted, replaced or out of Gating, takes no result, recorded or published.
- The alerts' counters: each gate recorded by its outcome, and each failed one by the check that failed.
- [FW] 9.3: over generated sets of failing and silent checks, decisions are enabled only where every check
  passed, and the gate stops at the first failed check in order (a property test).
- Over gRPC: the runtime's answer, a runtime that answers too late, and one that cannot be reached."""

import asyncio
import dataclasses
import logging
from collections.abc import Callable
from typing import Any

import grpc
import grpc.aio
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint
from test_copies import INSTANCE, spec
from test_realization import GRANT, KEYS, NOW, REQUEST, RESOURCE, SIGNER, World, found, world
from u6g.binding.v1 import binding_pb2, binding_pb2_grpc
from u6g.names import InstanceName
from u6g_agenthost.copies import Copies
from u6g_agenthost.gate import CHECKS, OUTCOMES, FlowRuntimes, GateRefused, GateRunner
from u6g_agenthost.grant import sign_grant
from u6g_agenthost.memory import MemoryRuntimes
from u6g_agenthost.realization import realize

NAME = InstanceName.parse(INSTANCE)
ASKED = [(c.name, capability) for c in CHECKS for capability in c.capabilities]
"""The runtimes' checks, in the order the gate asks them, for an agent of the four capabilities."""


def gated(
    runtimes: MemoryRuntimes | None = None, *, ceiling: str = "closedLoopFull"
) -> tuple[World, Copies, GateRunner, MemoryRuntimes]:
    """The reference agent realized under a grant of the ceiling given, and its gate runner."""
    w = world()
    grant = asyncio.run(sign_grant(dataclasses.replace(GRANT, ceiling=ceiling), SIGNER))
    asyncio.run(realize(w.host, dataclasses.replace(REQUEST, grant=grant)))
    copies = Copies(w.cluster, "u6g-agents", KEYS, w.reports, lambda: NOW)
    runtimes = runtimes or MemoryRuntimes(lambda: NOW)
    return (
        w,
        copies,
        GateRunner(w.cluster, "u6g-agents", copies, runtimes, w.reports, lambda: NOW, 5.0),
        runtimes,
    )


def checks_of(result: dict[str, Any]) -> list[tuple[str, str]]:
    return [(c["check"], c.get("capability", "")) for c in result["checks"]]


def test_the_nine_checks_run_in_order_and_a_gate_that_passes_takes_its_ceilings_outcome() -> None:
    w, _, runner, runtimes = gated()
    result = asyncio.run(runner.run(NAME, 4))
    assert checks_of(result) == [
        ("liveObservation", "ms"),
        ("model", "ms"),
        ("model", "ae"),
        ("model", "de"),
        ("model", "act"),
        ("authority", ""),
        ("controller", "act"),
        ("verification", "act"),
        ("rollback", "act"),
        ("conflict", "de"),
        ("feedback", "act"),
        ("feedback", "de"),
        ("dryRun", "ms"),
        ("dryRun", "de"),
    ]
    assert all(c["passed"] for c in result["checks"])
    assert (result["outcome"], result["state"]) == ("full", "closedLoopFull") and "failedCheck" not in result
    requests = [request for _, _, request in runtimes.asked]
    assert [(r.check, capability) for _, capability, r in runtimes.asked] == ASKED
    assert {r.gate for r in requests} == {result["gate"]} and result["gate"].startswith("trc-")
    assert {r.traceparent for r in requests} == {requests[0].traceparent}
    assert requests[0].traceparent.split("-")[1] == result["gate"].removeprefix("trc-")
    assert {(r.instance, r.generation, r.deadline.ToNanoseconds()) for r in requests} == {
        (INSTANCE, 4, 5 * 10**9)
    }
    body = found(w, "AgentInstance", RESOURCE)
    assert body["status"]["gate"] == {"outcome": "full", "at": result["at"], "evidence": result["gate"]}
    assert w.reports.events[-1] == ("gateResult", INSTANCE, 4, result)
    assert spec(w)["state"] == "admittedNotActive"  # the registry's record decides the first state


@pytest.mark.parametrize(
    ("ceiling", "outcome"),
    [("closedLoopReduced", "restricted"), ("advisory", "advisory"), ("monitoringOnly", "observationOnly")],
)
def test_the_ceiling_bounds_the_outcome_of_a_gate_that_passes(ceiling: str, outcome: str) -> None:
    _, _, runner, _ = gated(ceiling=ceiling)
    result = asyncio.run(runner.run(NAME, 4))
    assert (result["outcome"], result["state"]) == (outcome, ceiling)


def test_a_failed_check_stops_the_gate_and_leaves_the_agent_admitted_but_not_active() -> None:
    runtimes = MemoryRuntimes(lambda: NOW, failing={("act", "controller"): "GATE-CONTROLLER"})
    w, _, runner, runtimes = gated(runtimes)
    result = asyncio.run(runner.run(NAME, 4))
    assert checks_of(result)[-1] == ("controller", "act")
    assert result["checks"][-1]["reasonCode"] == "GATE-CONTROLLER" and not result["checks"][-1]["passed"]
    assert (result["outcome"], result["state"], result["failedCheck"]) == (
        "failed",
        "admittedNotActive",
        "controller",
    )
    assert ("verification", "act") not in [(r.check, capability) for _, capability, r in runtimes.asked]
    assert found(w, "AgentInstance", RESOURCE)["status"]["gate"]["failedCheck"] == "controller"
    assert spec(w)["state"] == "admittedNotActive"


def test_a_runtime_that_gives_no_answer_in_time_or_another_code_fails_its_check_with_the_checks_code() -> (
    None
):
    runtimes = MemoryRuntimes(lambda: NOW, silent={("ms", "liveObservation")})
    _, _, runner, _ = gated(runtimes)
    result = asyncio.run(runner.run(NAME, 4))
    [check] = result["checks"]
    assert (check["check"], check["reasonCode"], result["failedCheck"]) == (
        "liveObservation",
        "GATE-LIVE-OBSERVATION",
        "liveObservation",
    )
    assert check["evidence"]["problem"] == f"the ms runtime of {INSTANCE} gave no answer within 5 s"
    runtimes = MemoryRuntimes(lambda: NOW, failing={("de", "conflict"): "FAB-NOT-REGISTERED"})
    _, _, runner, _ = gated(runtimes)
    result = asyncio.run(runner.run(NAME, 4))
    assert result["checks"][-1]["reasonCode"] == "GATE-CONFLICT" and result["failedCheck"] == "conflict"


def test_the_authority_check_fails_where_a_hold_withdrew_part_of_the_scope() -> None:
    _, copies, runner, runtimes = gated()
    asyncio.run(copies.withdraw(INSTANCE, 4, "link-0041/transport/param/tx-power@1.0.0", "HOLD-MANUAL"))
    result = asyncio.run(runner.run(NAME, 4))
    authority = result["checks"][-1]
    assert (authority["check"], authority["reasonCode"], result["failedCheck"]) == (
        "authority",
        "GATE-AUTHORITY",
        "authority",
    )
    assert authority["evidence"]["problems"] == [
        "the control scope holds what holds withdrew: link-0041/transport/param/tx-power@1.0.0"
    ]
    assert ("controller", "act") not in [(r.check, capability) for _, capability, r in runtimes.asked]


def test_the_gate_refuses_a_generation_it_does_not_hold_and_one_that_is_not_gating() -> None:
    w, _, runner, _ = gated()
    with pytest.raises(GateRefused) as refused:
        asyncio.run(runner.run(NAME, 5))
    assert refused.value.reasons == [f"{INSTANCE} holds generation 4, and no generation 5"]
    asyncio.run(w.cluster.status("AgentInstance", "u6g-agents", RESOURCE, {"phase": "Running"}))
    with pytest.raises(GateRefused) as refused:
        asyncio.run(runner.run(NAME, 4))
    assert refused.value.reasons == [f"generation 4 of {INSTANCE} is Running; the gate runs on Gating"]
    with pytest.raises(GateRefused):
        asyncio.run(runner.run(InstanceName.parse("tx-1/example.link-assurance/i-0043"), 4))


class Ending(MemoryRuntimes):
    """Runtimes during whose first check the instance's generation ends, as the end given makes it end."""

    def __init__(self) -> None:
        super().__init__(lambda: NOW)
        self.end: Callable[[], Any] | None = None

    async def gate_check(self, *args: Any, **kwargs: Any) -> Any:
        end, self.end = self.end, None
        if end is not None:
            await end()
        return await super().gate_check(*args, **kwargs)


def test_a_generation_that_ended_while_its_gate_ran_takes_no_result(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="u6g_agenthost.gate")
    cases = (
        ("deleted", "the agent host holds no instance"),
        ("replaced", "holds generation 5 now"),
        ("terminating", "is Terminating now"),
    )
    for case, said in cases:
        runtimes = Ending()
        w, _, runner, _ = gated(runtimes)

        async def end(w: World = w, case: str = case) -> None:
            if case == "deleted":
                await w.cluster.delete("AgentInstance", "u6g-agents", RESOURCE)
            elif case == "replaced":
                found(w, "AgentInstance", RESOURCE)["spec"]["generation"] = 5
            else:
                await w.cluster.status("AgentInstance", "u6g-agents", RESOURCE, {"phase": "Terminating"})

        runtimes.end = end
        caplog.clear()
        result = asyncio.run(runner.run(NAME, 4))
        assert result["checks"], case
        assert [e for e in w.reports.events if e[0] == "gateResult"] == [], case
        if case != "deleted":
            assert "gate" not in (found(w, "AgentInstance", RESOURCE).get("status") or {}), case
        assert "is left" in caplog.text and said in caplog.text, (case, caplog.text)


# [FW] 9.3

CASES = st.sets(st.sampled_from(ASKED), max_size=4)


@pytest.mark.property
@settings(max_examples=30, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(CASES, CASES)
def test_fw_9_3_decisions_are_enabled_only_where_every_check_passed(
    failing: set[tuple[str, str]], silent: set[tuple[str, str]]
) -> None:
    """[FW] 9.3: nine checks run in order, and the emission of decisions is enabled last: the gate's outcome
    sets an authority state above admittedNotActive only where every check passed; otherwise it stops at the
    first check that failed, in order, and leaves the agent admitted but not active."""
    runtimes = MemoryRuntimes(
        lambda: NOW,
        failing={(capability, check): "GATE-ANY" for check, capability in failing},
        silent={(capability, check) for check, capability in silent},
    )
    w, _, runner, runtimes = gated(runtimes)
    result = asyncio.run(runner.run(NAME, 4))
    first = next((asked for asked in ASKED if asked in failing | silent), None)
    if first is None:
        assert (result["outcome"], result["state"]) == ("full", "closedLoopFull")
        assert all(c["passed"] for c in result["checks"]) and len(result["checks"]) == len(ASKED) + 1
    else:
        assert (result["outcome"], result["state"], result["failedCheck"]) == (
            "failed",
            "admittedNotActive",
            first[0],
        )
        assert checks_of(result)[-1] == first and [c["passed"] for c in result["checks"]].count(False) == 1
        assert [(r.check, capability) for _, capability, r in runtimes.asked][-1] == first
    assert result["state"] in ("admittedNotActive", *OUTCOMES)
    assert spec(w)["state"] == "admittedNotActive"


# Over gRPC


class FlowPort(binding_pb2_grpc.FlowServiceServicer):
    """A runtime's flow port that answers each check after the delay given."""

    def __init__(self, delay: float) -> None:
        self.delay = delay
        self.asked: list[binding_pb2.GateCheckRequest] = []

    async def GateCheck(
        self, request: binding_pb2.GateCheckRequest, context: "grpc.aio.ServicerContext[Any, Any]"
    ) -> binding_pb2.GateCheckResponse:
        self.asked.append(request)
        await asyncio.sleep(self.delay)
        answer = binding_pb2.GateCheckResponse(passed=request.check != "rollback", reason_code="")
        if not answer.passed:
            answer.reason_code = "GATE-ROLLBACK"
        answer.evidence.update({"check": request.check})
        answer.at.FromSeconds(NOW)
        return answer

    async def VerifyRead(
        self, request: binding_pb2.VerifyReadRequest, context: "grpc.aio.ServicerContext[Any, Any]"
    ) -> binding_pb2.VerifyReadResponse:
        await context.abort(grpc.StatusCode.UNIMPLEMENTED, "a flow port of the tests serves the gate alone")


def at(target: str) -> Callable[[InstanceName, str], str]:
    """The address of every runtime: the target given."""
    return lambda instance, capability: target


def test_the_runtimes_are_reached_on_their_flow_ports_over_grpc() -> None:
    async def scenario() -> list[str]:
        server = grpc.aio.server()
        port = FlowPort(0.0)  # type: ignore[abstract]
        binding_pb2_grpc.add_FlowServiceServicer_to_server(port, server)
        bound = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        late = grpc.aio.server()
        binding_pb2_grpc.add_FlowServiceServicer_to_server(FlowPort(2.0), late)  # type: ignore[abstract]
        late_port = late.add_insecure_port("127.0.0.1:0")
        await late.start()
        seen: list[str] = []
        try:
            request = binding_pb2.GateCheckRequest(instance=INSTANCE, generation=4, check="rollback")
            runtimes = FlowRuntimes(at(f"127.0.0.1:{bound}"), None)
            answer = await runtimes.gate_check(NAME, "act", request, 5.0)
            seen.append(f"{answer.passed} {answer.reason_code} {dict(answer.evidence)}")
            assert port.asked[0].check == "rollback"
            for target, within in ((f"127.0.0.1:{late_port}", 0.3), ("127.0.0.1:9", 1.0)):
                runtimes = FlowRuntimes(at(target), None)
                try:
                    await runtimes.gate_check(NAME, "act", request, within)
                except (TimeoutError, ConnectionError) as err:
                    seen.append(type(err).__name__)
        finally:
            await server.stop(None)
            await late.stop(None)
        return seen

    assert asyncio.run(scenario()) == [
        "False GATE-ROLLBACK {'check': 'rollback'}",
        "TimeoutError",
        "ConnectionError",
    ]


def counted(reader: InMemoryMetricReader, name: str) -> list[tuple[dict[str, Any], float]]:
    """The points of a counter the reader holds, with their attributes."""
    data = reader.get_metrics_data()
    assert data is not None
    found = [
        (dict(p.attributes or {}), p.value)
        for r in data.resource_metrics
        for s in r.scope_metrics
        for m in s.metrics
        if m.name == name
        for p in m.data.data_points
        if isinstance(p, NumberDataPoint)
    ]
    return sorted(found, key=str)


def test_the_alerts_count_each_gate_recorded_by_outcome_and_each_failed_one_by_its_check() -> None:
    reader = InMemoryMetricReader()
    meters = MeterProvider(metric_readers=[reader])
    failing = MemoryRuntimes(lambda: NOW, failing={("act", "controller"): "GATE-CONTROLLER"})
    for runtimes in (failing, None):
        w, copies, _, used = gated(runtimes)
        runner = GateRunner(
            w.cluster, "u6g-agents", copies, used, w.reports, lambda: NOW, 5.0, meter_provider=meters
        )
        asyncio.run(runner.run(NAME, 4))
    gate = {"u6g.instance": INSTANCE, "u6g.domain": "tx-1", "u6g.generation": 4}
    assert counted(reader, "u6g_gate_results_total") == sorted(
        [({**gate, "outcome": "failed"}, 1), ({**gate, "outcome": "full"}, 1)], key=str
    )
    assert counted(reader, "u6g_gate_failures_total") == [({**gate, "check": "controller"}, 1)]
