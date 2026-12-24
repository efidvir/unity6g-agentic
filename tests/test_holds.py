"""Item 1.10, the holds (u6g_agenthost.holds; specification Section 15.6, Annex A.4's Hold, Annex C's family
HOLD-), on the reference agent realized against the stand-ins.

- A hold withdraws its entry, <object>/<parameter> or the object of a target, from every copy whose control
  scope holds the object, at once, and its status names the instances affected; applying it again changes
  nothing; a hold of an object no agent's scope holds affects none.
- A Hold that does not hold its form is refused with every problem.
- A release restores the entry to each copy affected, unless another standing hold withdraws it, and records
  who released the hold and when; a hold applied late, once released, withdraws nothing.
- A Hold's spec is fixed once placed: the API server refuses a change of it.
- A copy realized while a hold stands takes the hold's entry at its creation and joins the instances affected.
- An Actuator's TARGET_HELD holds its target across the agents, named for its transaction, and the
  TARGET_RELEASED of that transaction releases it, through the agent host's AuthorityService too; another
  capability's, or one without its target and transaction, holds nothing.
- The operator applies a Hold it finds and releases one being deleted, and the holds board follows the Holds
  it sees.
- The holds board's gauges: each standing hold's start and the instances it affects, and each manual hold's
  review interval, with its kind, object, parameter, holder and reason code; a Hold released, being deleted,
  deleted or without its form is off them. A manual hold names its review interval, of fixed length and above
  zero, and only a manual hold names one.
- [FW] 3.10: over generated sequences of holds, releases and realizations, every standing hold's entry is
  withdrawn from every copy whose scope holds its object, and an entry no standing hold withdraws is withdrawn
  from none; and so with holds placed and released while the agent is realized, at generated interleavings
  (property tests)."""

import asyncio
import copy
import dataclasses
import uuid
from datetime import UTC, datetime
from typing import Any

import grpc
import grpc.aio
import pytest
from google.protobuf import timestamp_pb2
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from kube_standin import KubeStandin
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint
from test_copies import INSTANCE, Interleaved, realized
from test_operator import AGENTS, operated, operator_of, until
from test_realization import GEN, NOW, REQUEST, World, found, world
from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g_agenthost.copies import Copies
from u6g_agenthost.crds import IMMUTABLE_HOLD, definition
from u6g_agenthost.holds import API_VERSION, HoldRefused, Holds, entry_of, instrument
from u6g_agenthost.realization import realize
from u6g_agenthost.service import Events

POWER = "transport/param/tx-power@1.0.0"
MODULATION = "transport/param/modulation-profile@1.0.0"
NAMESPACE = "u6g-agents"


def hold(
    name: str,
    obj: str = "link-0041",
    parameter: str | None = POWER,
    *,
    kind: str = "manual",
    holder: dict[str, str] | None = None,
    code: str | None = None,
) -> dict[str, Any]:
    """A Hold of the namespace; a manual one reviewed every eight hours."""
    spec: dict[str, Any] = {
        "kind": kind,
        "object": obj,
        "holder": holder or {"person": "operator-1"},
        "cause": {"text": "maintenance", "reasonCode": code or f"HOLD-{kind.upper()}"},
        "start": "2026-12-11T10:00:00Z",
    }
    if parameter is not None:
        spec["parameter"] = parameter
    if kind == "manual":
        spec["reviewInterval"] = "PT8H"
    return {
        "apiVersion": API_VERSION,
        "kind": "Hold",
        "metadata": {"name": name, "namespace": NAMESPACE},
        "spec": spec,
    }


def held_of(w: World) -> list[str]:
    held: list[str] = found(w, "AuthorityCopy", GEN)["spec"]["controlScope"]["held"]
    return held


def status_of(w: World, name: str) -> dict[str, Any]:
    status: dict[str, Any] = w.cluster.objects[("Hold", NAMESPACE, name)].get("status", {})
    return status


async def placed(w: World, holds: Holds, *bodies: dict[str, Any]) -> list[list[str]]:
    found_affected = []
    for body in bodies:
        await w.cluster.apply(body)
        stored = await w.cluster.get("Hold", NAMESPACE, body["metadata"]["name"])
        assert stored is not None
        found_affected.append(await holds.apply(stored))
    return found_affected


def holds_of(w: World, copies: Copies) -> Holds:
    return Holds(w.cluster, copies, NAMESPACE, lambda: NOW, w.host.holding)


def test_a_hold_withdraws_its_entry_from_every_copy_whose_scope_holds_its_object() -> None:
    w, copies = realized()
    holds = holds_of(w, copies)

    async def scenario() -> list[Any]:
        affected = await placed(w, holds, hold("hold-power"), hold("hold-far", "link-0099"))
        version = found(w, "AuthorityCopy", GEN)["spec"]["version"]
        again = await holds.apply(await w.cluster.get("Hold", NAMESPACE, "hold-power") or {})
        return [affected, version, again, found(w, "AuthorityCopy", GEN)["spec"]["version"]]

    affected, version, again, after = asyncio.run(scenario())
    assert affected == [[INSTANCE], []] and again == [INSTANCE] and after == version == 2
    assert held_of(w) == [f"link-0041/{POWER}"]
    assert status_of(w, "hold-power") == {"affected": [INSTANCE]} and status_of(w, "hold-far") == {
        "affected": []
    }
    copy_spec = found(w, "AuthorityCopy", GEN)["spec"]
    assert copy_spec["cause"] == "HOLD-MANUAL"


def reviewed(body: dict[str, Any], interval: str | None) -> dict[str, Any]:
    """The Hold with the review interval given, or without one."""
    spec = {k: v for k, v in body["spec"].items() if k != "reviewInterval"}
    if interval is not None:
        spec["reviewInterval"] = interval
    return {**body, "spec": spec}


def test_a_hold_without_its_form_is_refused_with_every_problem() -> None:
    w, copies = realized()
    holds = holds_of(w, copies)
    cases = [
        (hold("h1", kind="temporary"), ["the kind 'temporary' is none of reserved, manual, target"]),
        (hold("h2", ""), ["the hold names no object"]),
        (hold("h3", parameter=None), ["a manual hold names the parameter it withdraws"]),
        (
            hold("h4", kind="target", holder={"person": "operator-1"}),
            [
                "a target hold holds the whole object, and names no parameter",
                "a target hold is held by the Actuator's transaction, txn-...",
            ],
        ),
        (
            hold("h5", holder={"person": "a", "function": "b"}),
            ["the holder is one of a person, a function or a transaction"],
        ),
        (hold("h6", code="HOLD-TARGET"), ["the cause's reason code 'HOLD-TARGET' is none of HOLD-MANUAL"]),
        (
            hold("h7", kind="reserved", code="DEM-LIFECYCLE"),
            ["the cause's reason code 'DEM-LIFECYCLE' is none of HOLD-DETECTED, HOLD-RESERVED"],
        ),
        (
            reviewed(hold("h9"), None),
            ["a manual hold names its review interval, an ISO 8601 duration, found None"],
        ),
        (
            reviewed(hold("h10"), "P1M"),
            ["a manual hold names its review interval, an ISO 8601 duration, found 'P1M'"],
        ),
        (
            reviewed(hold("h11"), "PT0S"),
            ["a manual hold names its review interval, an ISO 8601 duration, found 'PT0S'"],
        ),
        (
            reviewed(hold("h12", parameter=None, kind="target", holder={"transaction": "txn-0041"}), "PT1H"),
            ["a review interval belongs to a manual hold"],
        ),
    ]
    for body, expected in cases:
        with pytest.raises(HoldRefused) as refused:
            asyncio.run(holds.apply(body))
        assert refused.value.problems == expected, body["metadata"]["name"]
    assert held_of(w) == []
    assert asyncio.run(placed(w, holds, hold("h8", kind="reserved", code="HOLD-DETECTED"))) == [[INSTANCE]]


def test_a_release_restores_the_entry_where_no_other_standing_hold_withdraws_it() -> None:
    w, copies = realized()
    holds = holds_of(w, copies)

    async def scenario() -> list[Any]:
        await placed(w, holds, hold("hold-a"), hold("hold-b"), hold("hold-m", parameter=MODULATION))
        steps: list[Any] = []
        for name, by in (("hold-a", "operator-1"), ("hold-b", "operator-2")):
            body = await w.cluster.get("Hold", NAMESPACE, name)
            assert body is not None
            steps.append((await holds.release(body, by), list(held_of(w))))
        steps.append((await holds.apply(hold("hold-b")), list(held_of(w))))
        return steps

    steps = asyncio.run(scenario())
    assert steps == [
        ([], [f"link-0041/{MODULATION}", f"link-0041/{POWER}"]),
        ([INSTANCE], [f"link-0041/{MODULATION}"]),
        ([], [f"link-0041/{MODULATION}"]),
    ]
    assert status_of(w, "hold-b") == {
        "affected": [INSTANCE],
        "released": {"by": "operator-2", "at": "2026-11-30T00:53:20Z"},
    }


def test_a_release_restores_the_entry_to_the_copy_of_every_generation_it_affected() -> None:
    """Two generations of one instance hold copies side by side while one replaces the other ([FW] 9.6.1): a
    hold withdraws its entry from both, and its release gives it back to both."""
    w, copies = realized()
    beside = copy.deepcopy(found(w, "AuthorityCopy", GEN))
    beside["metadata"]["name"] = GEN.replace("-g4", "-g5")
    beside["metadata"]["labels"]["agents.unity6g.io/generation"] = "5"
    beside["spec"]["generation"] = 5
    w.cluster.objects[("AuthorityCopy", NAMESPACE, beside["metadata"]["name"])] = beside
    holds = holds_of(w, copies)

    def held_by_generation() -> list[list[str]]:
        return [
            list(found(w, "AuthorityCopy", name)["spec"]["controlScope"]["held"])
            for name in (GEN, GEN.replace("-g4", "-g5"))
        ]

    async def scenario() -> list[Any]:
        await placed(w, holds, hold("hold-power"))
        withdrawn = held_by_generation()
        body = await w.cluster.get("Hold", NAMESPACE, "hold-power")
        assert body is not None
        return [withdrawn, await holds.release(body, "operator-1"), held_by_generation()]

    withdrawn, restored, after = asyncio.run(scenario())
    assert withdrawn == [[f"link-0041/{POWER}"]] * 2
    assert restored == [INSTANCE] and after == [[], []]


def test_a_holds_spec_is_fixed_once_placed() -> None:
    """A hold changes by its release and another hold, so the copies withdraw what the Hold names."""
    schema = definition("Hold")["spec"]["versions"][0]["schema"]["openAPIV3Schema"]
    rules = schema["properties"]["spec"]["x-kubernetes-validations"]
    assert rules == [{"rule": "self == oldSelf", "message": IMMUTABLE_HOLD}]


def test_a_copy_realized_while_a_hold_stands_takes_it_at_its_creation() -> None:
    w = world()

    async def scenario() -> None:
        await w.cluster.apply(hold("hold-power"))
        await w.cluster.apply(hold("hold-elsewhere", "link-0099"))
        released = hold("hold-released", parameter=MODULATION)
        await w.cluster.apply(released)
        await w.cluster.status("Hold", NAMESPACE, "hold-released", {"released": {"by": "o", "at": "x"}})
        await realize(w.host, REQUEST)

    asyncio.run(scenario())
    assert held_of(w) == [f"link-0041/{POWER}"]
    assert status_of(w, "hold-power") == {"affected": [INSTANCE]}
    assert status_of(w, "hold-elsewhere") == {}


def target_event(
    kind: "authority_pb2.RuntimeEvent.Kind.ValueType", transaction: str, target: str = "link-0042"
) -> authority_pb2.RuntimeEvent:
    event = authority_pb2.RuntimeEvent(
        instance=INSTANCE, generation=4, capability="act", kind=kind, id=f"evt-{uuid.uuid4().hex}"
    )
    event.reason_code = "ACT-HELD" if kind == authority_pb2.RuntimeEvent.TARGET_HELD else ""
    stamp = timestamp_pb2.Timestamp()
    stamp.FromSeconds(int(NOW))
    event.at.CopyFrom(stamp)
    event.detail.update({"target": target, "transaction": transaction, "detail": "no reading establishes it"})
    return event


def test_an_actuators_held_target_is_held_across_the_agents_until_its_transaction_releases_it() -> None:
    """Section 15.6: target holds of an Actuator whose target's state is unknown, through the AuthorityService
    the Actuator reports to."""
    w, copies = realized()
    holds = holds_of(w, copies)
    transaction = "txn-" + uuid.uuid4().hex
    name = "hold-" + transaction.removeprefix("txn-")

    async def scenario() -> list[Any]:
        server, target = await serve_holding(copies, holds)
        steps = []
        try:
            async with grpc.aio.insecure_channel(target) as channel:
                stub = authority_pb2_grpc.AuthorityServiceStub(channel)
                for kind in (authority_pb2.RuntimeEvent.TARGET_HELD, authority_pb2.RuntimeEvent.TARGET_HELD):
                    await stub.ReportEvent(target_event(kind, transaction), timeout=5)
                steps.append(list(held_of(w)))
                other = "txn-" + uuid.uuid4().hex
                await stub.ReportEvent(
                    target_event(authority_pb2.RuntimeEvent.TARGET_RELEASED, other), timeout=5
                )
                steps.append(list(held_of(w)))
                await stub.ReportEvent(
                    target_event(authority_pb2.RuntimeEvent.TARGET_RELEASED, transaction), timeout=5
                )
                steps.append(list(held_of(w)))
        finally:
            await server.stop(None)
        return steps

    steps = asyncio.run(scenario())
    assert steps == [["link-0042"], ["link-0042"], []]
    body = w.cluster.objects[("Hold", NAMESPACE, name)]
    assert body["spec"] == {
        "kind": "target",
        "object": "link-0042",
        "holder": {"transaction": transaction},
        "cause": {"text": "no reading establishes it", "reasonCode": "HOLD-TARGET"},
        "start": "2026-11-30T00:53:20Z",
    }
    assert body["status"]["released"]["by"] == f"{INSTANCE}/act"


def test_a_held_target_holds_only_as_an_actuators_with_its_target_and_transaction() -> None:
    w, copies = realized()
    holds = holds_of(w, copies)
    transaction = "txn-" + uuid.uuid4().hex
    events = []
    for capability in ("ms", "ae", "de"):
        event = target_event(authority_pb2.RuntimeEvent.TARGET_HELD, transaction)
        event.capability = capability
        events.append(event)
    events += [
        target_event(authority_pb2.RuntimeEvent.TARGET_HELD, transaction, target=""),
        target_event(authority_pb2.RuntimeEvent.TARGET_HELD, "transaction-7"),
    ]

    async def scenario() -> None:
        for event in events:
            await holds.event(event)

    asyncio.run(scenario())
    assert held_of(w) == []
    assert [key for key in w.cluster.objects if key[0] == "Hold"] == []


async def serve_holding(copies: Copies, holds: Holds) -> tuple[grpc.aio.Server, str]:
    from u6g_agenthost.demotion import DemotionEngine
    from u6g_agenthost.realized import Realized
    from u6g_agenthost.service import AuthorityServicer

    server = grpc.aio.server()
    demotion = DemotionEngine(copies, copies.cluster, copies.namespace, copies.clock)
    realized = Realized(copies.cluster, copies.namespace, "unity6g.example")
    authority_pb2_grpc.add_AuthorityServiceServicer_to_server(
        AuthorityServicer(copies, Events(), demotion, holds, realized), server
    )
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    return server, f"127.0.0.1:{port}"


def test_the_operator_applies_a_hold_it_finds_and_releases_one_being_deleted() -> None:
    async def scenario() -> list[list[str]]:
        server = KubeStandin(strimzi=True)
        await server.start()
        w = world()
        agent_host, cluster, login = await operated(server, w)
        steps: list[list[str]] = []

        def held() -> list[str]:
            copy_ = server.find("AuthorityCopy", AGENTS, GEN)
            return list(copy_["spec"]["controlScope"]["held"]) if copy_ is not None else []

        try:
            await agent_host.realize(REQUEST)
            async with operator_of(agent_host, login):
                body = hold("hold-power")
                body["metadata"]["namespace"] = AGENTS
                await cluster.apply(body)
                await until(lambda: held() == [f"link-0041/{POWER}"], "the hold applied")
                board = agent_host.holds.standing
                await until(lambda: board.get("hold-power", ({}, 0))[1] == 1, "the hold on the board")
                steps.append(held())
                await cluster.delete("Hold", AGENTS, "hold-power")
                await until(lambda: server.find("Hold", AGENTS, "hold-power") is None, "the hold deleted")
                await until(lambda: "hold-power" not in board, "the hold off the board")
                steps.append(held())
        finally:
            await cluster.close()
            await server.stop()
        return steps

    assert asyncio.run(scenario()) == [[f"link-0041/{POWER}"], []]


def test_the_holds_board_reads_each_standing_hold_with_its_start_holder_and_agents() -> None:
    w, copies = realized()
    holds = holds_of(w, copies)
    reader = InMemoryMetricReader()
    instrument(holds, MeterProvider(metric_readers=[reader]).get_meter("u6g.test"), "tx-1")
    manual = {**hold("hold-power"), "status": {"affected": [INSTANCE]}}
    target = hold("hold-0041", parameter=None, kind="target", holder={"transaction": "txn-0041"})
    released = {
        **hold("hold-done"),
        "status": {"released": {"by": "operator-1", "at": "2026-12-11T11:00:00Z"}},
    }
    unformed = hold("hold-bad", parameter=None)
    bodies: list[dict[str, Any]] = [target, manual, released, unformed, {"metadata": {}}]
    for body in bodies:
        holds.seen({"type": "ADDED", "object": body})

    def values(name: str) -> list[tuple[dict[str, Any], float]]:
        data = reader.get_metrics_data()
        if data is None:  # no hold stands: no data point at all
            return []
        found = [
            (dict(p.attributes or {}), p.value)
            for r in data.resource_metrics
            for s in r.scope_metrics
            for m in s.metrics
            if m.name == name
            for p in m.data.data_points
            if isinstance(p, NumberDataPoint)
        ]
        return sorted(found, key=lambda point: str(point[0]["u6g.hold"]))

    start = datetime(2026, 12, 11, 10, 0, tzinfo=UTC).timestamp()
    on_target = {
        "u6g.domain": "tx-1",
        "u6g.hold": "hold-0041",
        "kind": "target",
        "object": "link-0041",
        "holder": "transaction:txn-0041",
        "reason_code": "HOLD-TARGET",
    }
    on_power = {
        "u6g.domain": "tx-1",
        "u6g.hold": "hold-power",
        "kind": "manual",
        "object": "link-0041",
        "parameter": POWER,
        "holder": "person:operator-1",
        "reason_code": "HOLD-MANUAL",
    }
    assert values("u6g_hold_start_seconds") == [(on_target, start), (on_power, start)]
    assert values("u6g_hold_affected") == [(on_target, 0), (on_power, 1)]
    assert values("u6g_hold_review_seconds") == [(on_power, 8 * 3600)]
    holds.seen({"type": "DELETED", "object": manual})
    leaving = {**target, "metadata": {**target["metadata"], "deletionTimestamp": "2026-12-11T12:00:00Z"}}
    holds.seen({"type": "MODIFIED", "object": leaving})
    assert values("u6g_hold_start_seconds") == [] and holds.standing == {}


# [FW] 3.10

STEPS = st.lists(
    st.one_of(
        st.tuples(
            st.just("hold"),
            st.sampled_from(["link-0041", "link-0042", "link-0099"]),
            st.sampled_from([POWER, MODULATION, None]),
        ),
        st.tuples(st.just("release"), st.integers(min_value=0, max_value=7), st.none()),
    ),
    max_size=12,
)


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(steps=STEPS, realized_at=st.integers(min_value=0, max_value=12))
def test_fw_3_10_every_standing_hold_is_withdrawn_from_every_scope_that_holds_its_object(
    steps: list[tuple[str, Any, Any]], realized_at: int
) -> None:
    """[FW] 3.10: a held parameter is withdrawn from every agent's scope while the hold stands, whenever the
    agent was realized, and returns once no standing hold withdraws it."""
    w = world()
    copies = Copies(w.cluster, NAMESPACE, {}, w.reports, lambda: NOW)
    holds = holds_of(w, copies)
    placed_names: list[str] = []

    async def scenario() -> None:
        for index, (step, first, second) in enumerate(steps):
            if index == realized_at:
                await realize(w.host, REQUEST)
            if step == "hold":
                name = f"hold-{index}"
                kind = "target" if second is None else "manual"
                holder = {"transaction": f"txn-{index:032x}"} if kind == "target" else None
                body = hold(name, first, second, kind=kind, holder=holder)
                await placed(w, holds, body)
                placed_names.append(name)
            elif placed_names:
                stored = await w.cluster.get("Hold", NAMESPACE, placed_names[first % len(placed_names)])
                if stored is not None and not (stored.get("status") or {}).get("released"):
                    await holds.release(stored, "operator-1")
        if realized_at >= len(steps):
            await realize(w.host, REQUEST)

    asyncio.run(scenario())
    standing = [
        o
        for (k, _, _), o in w.cluster.objects.items()
        if k == "Hold" and not o.get("status", {}).get("released")
    ]
    scope = {"link-0041", "link-0042", "link-0057"}
    expected = sorted({entry_of(h["spec"]) for h in standing if h["spec"]["object"] in scope})
    assert sorted(held_of(w)) == expected
    for body in standing:
        affected = body.get("status", {}).get("affected", [])
        assert affected == ([INSTANCE] if body["spec"]["object"] in scope else []), body["metadata"]["name"]


@settings(max_examples=80, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    placed_holds=st.lists(
        st.tuples(
            st.sampled_from(["link-0041", "link-0042", "link-0099"]),
            st.sampled_from([POWER, MODULATION, None]),
            st.booleans(),
        ),
        min_size=1,
        max_size=4,
    ),
    plan=st.lists(st.integers(min_value=0, max_value=4), max_size=80),
)
def test_fw_3_10_holds_placed_and_released_while_an_agent_is_realized_reach_its_copy(
    placed_holds: list[tuple[str, str | None, bool]], plan: list[int]
) -> None:
    """[FW] 3.10: holds placed, and some released, while an agent is realized, at any interleaving of their
    changes with the realization, leave each standing hold's entry withdrawn from the agent's copy, and an
    entry no standing hold withdraws withdrawn from none."""
    w = world()
    cluster = Interleaved(w.cluster, plan)
    host = dataclasses.replace(w.host, cluster=cluster)
    copies = Copies(cluster, NAMESPACE, {}, w.reports, lambda: NOW)
    holds = Holds(cluster, copies, NAMESPACE, lambda: NOW, host.holding)

    async def placing(index: int, obj: str, parameter: str | None, released: bool) -> None:
        kind = "target" if parameter is None else "manual"
        holder = {"transaction": f"txn-{index:032x}"} if kind == "target" else None
        body = hold(f"hold-{index}", obj, parameter, kind=kind, holder=holder)
        await cluster.apply(body)
        await holds.apply(body)
        if released:
            await holds.release(body, "operator-1")

    async def scenario() -> None:
        await asyncio.gather(
            realize(host, REQUEST), *(placing(i, *placed) for i, placed in enumerate(placed_holds))
        )

    asyncio.run(scenario())
    standing = [
        o
        for (k, _, _), o in w.cluster.objects.items()
        if k == "Hold" and not o.get("status", {}).get("released")
    ]
    scope = {"link-0041", "link-0042", "link-0057"}
    assert sorted(held_of(w)) == sorted(
        {entry_of(h["spec"]) for h in standing if h["spec"]["object"] in scope}
    )
    for body in standing:
        affected = body.get("status", {}).get("affected", [])
        assert affected == ([INSTANCE] if body["spec"]["object"] in scope else []), body["metadata"]["name"]
