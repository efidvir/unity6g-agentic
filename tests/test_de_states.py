"""Item 1.6: the Decision Engine reads its targets' current state through its agent's Monitoring System
(decision of 2026-12-13), by ReadState on the Monitoring System's flow port.

- The Monitoring System answers the latest reading it holds of each metric of each target at once, publishing
  none, to the Decision Engine of its own instance and generation alone.
- The Decision Engine's client gives each target with readings its metrics by name and each control
  parameter's current value under the parameter's attribute, observed at the oldest reading's event.
- An unanswered read leaves every target unknown, and the post-gate's constraints then fail ([FW] 6.5)."""

import asyncio
import logging
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import grpc
import grpc.aio
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from test_de_runtime import config as de_config
from test_ms_runtime import DEVICE_STATE, LINKS, MODULATION, RSL, T0, A, Rig, run
from u6g.binding.flows import DIRECT, LOCAL, FlowPort
from u6g.binding.v1 import binding_pb2, binding_pb2_grpc
from u6g.de import Checks, Content, GrpcStateRead, KnownState, check_settings, known_states
from u6g.errors import reason_of
from u6g.runtime import FaultKind
from u6g.runtime.gate import GateServicer

CAPACITY = "transport/metric/capacity@1.2.0"
LINK_STATE = "transport/metric/link-state@1.1.0"
PARAMETERS = {"modulation-profile": "modulation"}
"""The reference agent's control parameter whose catalog entry reads it back through the modulation."""
SET_PROFILE = "transport/action/set-modulation-profile@1.1.0"


@asynccontextmanager
async def serving(port: Any) -> AsyncIterator[grpc.aio.Channel]:
    """A FlowService on a local port, and a channel to it."""
    server = grpc.aio.server()
    binding_pb2_grpc.add_FlowServiceServicer_to_server(port, server)
    number = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        async with grpc.aio.insecure_channel(f"127.0.0.1:{number}") as channel:
            yield channel
    finally:
        await server.stop(None)


def client(channel: grpc.aio.Channel, *, instance: str = A, generation: int = 4) -> GrpcStateRead:
    return GrpcStateRead(
        channel, instance=instance, generation=generation, parameters=PARAMETERS, timeout_s=2.0
    )


def at(seconds: float) -> datetime:
    return T0 + timedelta(seconds=seconds)


def checks() -> Checks:
    """The post-gate checks of the reference agent's Decision Engine; the constraints read no state store."""
    return Checks(
        check_settings(de_config()), store=cast(Any, None), states=cast(Any, None), instance=A, generation=4
    )


# The Monitoring System


def test_read_state_answers_the_latest_readings_held_at_once_and_publishes_none() -> None:
    async def main() -> None:
        r = Rig()
        r.record("link-0041", MODULATION, "qam-256", event=at(1), source=DEVICE_STATE)
        r.record("link-0041", MODULATION, "qam-64", event=at(3), source=DEVICE_STATE)
        r.record("link-0041", MODULATION, "qam-1024", event=at(2), source=DEVICE_STATE)
        r.record("link-0042", RSL, -45.5, event=at(2))
        held = await r.runtime.read_state(["link-0041", "link-0042", "link-0057", "link-9999"])
        assert sorted(held) == [
            ("link-0041", "modulation", "qam-64", at(3)),
            ("link-0042", "rsl", -45.5, at(2)),
        ]
        named = await r.runtime.read_state(["link-0041", "link-0042"], ["rsl", "no-such-metric"])
        assert named == [("link-0042", "rsl", -45.5, at(2))]
        assert r.observations() == [], "the state is read and nothing is published"

    run(main)


def test_read_state_serves_the_decision_engine_of_its_own_instance_and_generation_alone() -> None:
    async def main() -> None:
        r = Rig()
        r.record("link-0041", MODULATION, "qam-64", event=at(1), source=DEVICE_STATE)
        async with serving(FlowPort(r.runtime.servicer(), None, DIRECT)) as channel:
            stub = binding_pb2_grpc.FlowServiceStub(channel)
            request = binding_pb2.ReadStateRequest(instance=A, generation=4, targets=["link-0041"])
            (reading,) = (await stub.ReadState(request)).readings
            assert (reading.target, reading.metric, reading.value.string_value) == (
                "link-0041",
                "modulation",
                "qam-64",
            )
            assert reading.event.ToDatetime(tzinfo=UTC) == at(1)
            refusals = [
                (A, 3, grpc.StatusCode.FAILED_PRECONDITION, "GEN-STALE"),
                ("tx-1/example.link-capacity/i-0007", 4, grpc.StatusCode.PERMISSION_DENIED, "ING-ORIGIN"),
            ]
            for instance, generation, code, reason in refusals:
                with pytest.raises(grpc.aio.AioRpcError) as refused:
                    await stub.ReadState(
                        binding_pb2.ReadStateRequest(
                            instance=instance, generation=generation, targets=["link-0041"]
                        )
                    )
                assert refused.value.code() == code and reason_of(refused.value) == reason
        async with serving(GateServicer(r.runtime.gate_checks())) as channel:
            with pytest.raises(grpc.aio.AioRpcError) as refused:
                await binding_pb2_grpc.FlowServiceStub(channel).ReadState(request)
            assert refused.value.code() == grpc.StatusCode.UNIMPLEMENTED, "a runtime of another capability"
        async with serving(FlowPort(None, None, LOCAL)) as channel:
            with pytest.raises(grpc.aio.AioRpcError) as refused:
                await binding_pb2_grpc.FlowServiceStub(channel).ReadState(request)
            assert refused.value.code() == grpc.StatusCode.UNIMPLEMENTED, "a binding's socket"

    run(main)


# The Decision Engine's client


def test_the_client_gives_the_state_the_post_gate_checks_hold_on() -> None:
    async def main() -> None:
        r = Rig()
        r.record("link-0041", MODULATION, "qam-256", event=at(1), source=DEVICE_STATE)
        r.record("link-0041", CAPACITY, 510, event=at(2))
        r.record("link-0041", LINK_STATE, "up", event=at(4), source=DEVICE_STATE)
        r.record("link-0042", CAPACITY, 380, event=at(3))
        async with serving(FlowPort(r.runtime.servicer(), None, DIRECT)) as channel:
            known = await client(channel).read(["link-0041", "link-0042", "link-0057"])
        assert known == {
            "link-0041": KnownState(
                {
                    "modulation": "qam-256",
                    "modulation-profile": "qam-256",
                    "capacity": 510,
                    "link-state": "up",
                },
                at(1),
            ),
            "link-0042": KnownState({"capacity": 380}, at(3)),
        }
        gate = checks()
        content = Content(SET_PROFILE, ("link-0041",), {"profile": "qam-64"})
        assert gate.constraints(content, known) is None
        lower = gate.constraints(Content(SET_PROFILE, ("link-0042",), {"profile": "qam-64"}), known)
        unknown = gate.constraints(Content(SET_PROFILE, ("link-0057",), {"profile": "qam-64"}), known)
        assert lower is not None and lower.detail == "the constraint min-capacity does not hold on link-0042"
        assert unknown is not None and unknown.kind == FaultKind.POST_CONSTRAINT
        assert unknown.detail == "the constraint min-capacity is not known to hold on link-0057"

    run(main)


@pytest.mark.property
def test_fw_6_5_an_unanswered_read_leaves_the_targets_unknown_and_the_constraints_fail(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """[FW] 6.5: the checks hold only on what they know; a state the Monitoring System does not give, whether
    it refuses the read, serves no reads or cannot be reached, fails the constraints that name it."""

    async def main() -> list[Mapping[str, KnownState]]:
        r = Rig()
        r.record("link-0041", CAPACITY, 510, event=at(2))
        found = []
        async with serving(FlowPort(r.runtime.servicer(), None, DIRECT)) as channel:
            found.append(await client(channel, generation=3).read(["link-0041"]))
            other = client(channel, instance="tx-1/example.link-capacity/i-0007")
            found.append(await other.read(["link-0041"]))
            assert (await client(channel).read(["link-0041"])).keys() == {"link-0041"}
        async with serving(GateServicer(r.runtime.gate_checks())) as channel:
            found.append(await client(channel).read(["link-0041"]))
        async with grpc.aio.insecure_channel("127.0.0.1:9") as channel:
            found.append(await client(channel).read(["link-0041"]))
        return found

    with caplog.at_level(logging.WARNING, logger="u6g.de.states"):
        found = asyncio.run(main())
    assert found == [{}, {}, {}, {}]
    reasons = [r.getMessage() for r in caplog.records]
    assert len(reasons) == 4 and "GEN-STALE" in reasons[0] and "ING-ORIGIN" in reasons[1]
    content = Content(SET_PROFILE, ("link-0041",), {"profile": "qam-64"})
    failure = checks().constraints(content, found[0])
    assert failure is not None and failure.kind == FaultKind.POST_CONSTRAINT


GAUGES = {RSL: st.floats(-90, -20), CAPACITY: st.floats(0, 2000)}
STATES = {
    MODULATION: st.sampled_from(["qpsk", "qam-16", "qam-64", "qam-256", "qam-1024"]),
    LINK_STATE: st.sampled_from(["up", "down"]),
}
SOURCES = {
    RSL: "sdn-telemetry",
    CAPACITY: "sdn-telemetry",
    MODULATION: DEVICE_STATE,
    LINK_STATE: DEVICE_STATE,
}
READING = st.sampled_from(sorted({**GAUGES, **STATES})).flatmap(
    lambda metric: st.tuples(
        st.sampled_from(LINKS), st.just(metric), {**GAUGES, **STATES}[metric], st.integers(0, 9_999)
    )
)


def name_of(metric: str) -> str:
    return metric.split("@", 1)[0].rsplit("/", 1)[-1]


@pytest.mark.property
@settings(max_examples=40, deadline=None)
@given(
    readings=st.lists(READING, max_size=16, unique_by=lambda r: (r[0], r[1], r[3])),
    parameters=st.dictionaries(
        st.sampled_from(["modulation-profile", "link-up", "tx-power"]),
        st.sampled_from(["modulation", "link-state", "rsl", "capacity", "mse"]),
    ),
)
def test_fw_6_5_the_state_the_checks_use_is_exactly_what_the_monitoring_system_holds(
    readings: list[tuple[str, str, Any, int]], parameters: dict[str, str]
) -> None:
    """[FW] 6.5: the constraints, the largest step and the reversal hold are checked on the state of each
    target: the latest reading the Monitoring System holds of each of its metrics, whatever their order of
    arrival, each control parameter's current value being its read-back metric's, observed at the oldest of
    those readings; a target without a reading is unknown."""
    latest: dict[tuple[str, str], tuple[Any, datetime]] = {}
    for target, metric, value, offset in readings:
        event = T0 + timedelta(milliseconds=offset)
        key = (target, name_of(metric))
        if key not in latest or event > latest[key][1]:
            latest[key] = (value, event)
    expected = {}
    for target in LINKS:
        held = {metric: kept for (t, metric), kept in latest.items() if t == target}
        if held:
            attributes = {metric: value for metric, (value, _) in held.items()}
            attributes.update({a: held[m][0] for a, m in parameters.items() if m in held})
            expected[target] = KnownState(attributes, min(event for _, event in held.values()))

    async def main() -> Mapping[str, KnownState]:
        r = Rig()
        for target, metric, value, offset in readings:
            event = T0 + timedelta(milliseconds=offset)
            r.record(target, metric, value, event=event, source=SOURCES[metric])
        async with serving(FlowPort(r.runtime.servicer(), None, DIRECT)) as channel:
            reader = GrpcStateRead(channel, instance=A, generation=4, parameters=parameters, timeout_s=2.0)
            return await reader.read([*LINKS, "link-9999"])

    assert asyncio.run(main()) == expected


def test_known_states_takes_each_parameter_from_its_read_back_metric() -> None:
    readings = [
        ("link-0041", "modulation", "qam-64", at(2)),
        ("link-0041", "rsl", -50.0, at(1)),
        ("link-0042", "rsl", -61.5, at(5)),
    ]
    found = known_states(readings, {"modulation-profile": "modulation", "tx-power": "tx-power"})
    assert found == {
        "link-0041": KnownState(
            {"modulation": "qam-64", "rsl": -50.0, "modulation-profile": "qam-64"}, at(1)
        ),
        "link-0042": KnownState({"rsl": -61.5}, at(5)),
    }
    assert known_states([], PARAMETERS) == {}
