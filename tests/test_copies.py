"""Work item 1.10, the enforced copies (u6g_agenthost.copies) and the agent host's AuthorityService
(u6g_agenthost.service), on the reference agent realized against the stand-ins.

- The copy is served as its snapshot, and the runtime's client watches it over gRPC: a signed record raises
  it, a demotion lowers it at once, a hold withdraws a parameter, and each change reaches the runtime.
- A signed authority record of the admitting AI/ML domain is the only way up; records that do not hold are
  refused with every reason.
- Lowering applies at once; raising locally is refused.
- Holds withdraw parameters and objects from the control scope, and their release returns them.
- A live grant ends at once.
- A watch of another generation is refused with PRE-AUTHORITY-UNKNOWN; events are counted and acknowledged,
  a repeat once, and an event without its form is refused with ING-SCHEMA.
- [FW] 3.4.7: over generated sequences of changes, the copy rises only by a signed decision and every change
  applied increases its version by one (a property test).
- A change made meanwhile by another writer is kept: the copy is replaced at the version read, and the change
  is tried again on the newer copy; watchers are woken when the operator sees such a change.
- [FW] 3.4.7: a record racing a termination, at generated interleavings, leaves the copy suspended once
  the instance is Terminating (a property test).
- The dashboards' gauge u6g_authority_state holds the state of each copy the agent host holds, as its own
  changes and the cluster's events give it, a copy deleted no more."""

import asyncio
import dataclasses
import itertools
from collections.abc import Callable, Coroutine, Mapping
from typing import Any

import grpc
import grpc.aio
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint
from test_agenthost import NAME, SITE
from test_realization import GEN, KEYS, NOW, REQUEST, SIGNER, World, found, world
from u6g import jws
from u6g.authority.client import AuthorityClient
from u6g.authority.states import rank
from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g.common.v1 import common_pb2
from u6g.errors import reason_of
from u6g.fabric.token import KeySet, LocalSigner, Signer
from u6g.jws import RECORD
from u6g_agenthost import service
from u6g_agenthost.approvals import Approvals, ApprovalServicer
from u6g_agenthost.copies import Copies, CopyRefused, instrument, snapshot_of
from u6g_agenthost.demotion import DemotionEngine
from u6g_agenthost.eventstream import EventStream
from u6g_agenthost.holds import Holds
from u6g_agenthost.memory import Injected, MemoryCluster
from u6g_agenthost.realization import realize, terminate
from u6g_agenthost.realized import Realized
from u6g_agenthost.service import AuthorityServicer, Events

INSTANCE = str(NAME)
POWER = "link-0041/transport/param/tx-power@1.0.0"
ENVELOPE = {
    "id": "grt-env-7",
    "kind": "actionEnvelope",
    "validUntil": "2026-12-08T10:00:00Z",
    "issuer": "fabric://tx-1",
    "bounds": {
        "actions": [
            {
                "actionType": "transport/action/set-tx-power@1.0.0",
                "targets": ["link-0041"],
                "parameters": [{"parameter": "transport/param/tx-power@1.0.0", "min": 5, "max": 20}],
            }
        ]
    },
}


def realized() -> tuple[World, Copies]:
    w = world()
    asyncio.run(realize(w.host, REQUEST))
    return w, Copies(w.cluster, "u6g-agents", KEYS, w.reports, lambda: NOW)


async def record(seq: int, state: str, signer: Signer = SIGNER, **claims: Any) -> str:
    """An authority record of the admitting AI/ML domain."""
    body = {
        "iss": "aiml-1",
        "jti": f"rec-0042-{seq}",
        "sub": INSTANCE,
        "gen": 4,
        "seq": seq,
        "state": state,
        "cause": "evaluation ev-0042-1",
        "iat": NOW,
        **claims,
    }
    return await jws.sign(body, signer, RECORD)


def spec(w: World) -> dict[str, Any]:
    copy: dict[str, Any] = found(w, "AuthorityCopy", GEN)["spec"]
    return copy


# The snapshot


def test_the_copy_is_served_as_its_snapshot() -> None:
    _, copies = realized()
    snapshot = asyncio.run(copies.snapshot(INSTANCE, 4))
    assert snapshot.instance == INSTANCE and snapshot.generation == 4
    assert (
        snapshot.state == common_pb2.ADMITTED_NOT_ACTIVE and snapshot.ceiling == common_pb2.CLOSED_LOOP_FULL
    )
    assert (snapshot.band.name, snapshot.band.rank) == ("standard", 2)
    assert list(snapshot.control_scope.objects["mw-link"].ids) == ["link-0041", "link-0042", "link-0057"]
    assert snapshot.control_scope.version == snapshot.scope_view_version == 37
    assert snapshot.lease.ToNanoseconds() == 5_000_000_000 and snapshot.version == 1
    assert [(o.action_type, o.bound.parameter, o.cause) for o in snapshot.narrowed_bounds] == [
        ("transport/action/set-tx-power@1.0.0", "transport/param/tx-power@1.0.0", "the site's licence")
    ]
    assert snapshot.narrowed_bounds[0].bound.max.number_value == 20
    assert list(snapshot.held) == [] and list(snapshot.live_grants) == []


# Up only by a signed record, down at once


def test_a_signed_record_of_the_admitting_domain_raises_the_copy() -> None:
    w, copies = realized()
    token = asyncio.run(record(1, "advisory"))
    assert asyncio.run(copies.apply_record(token)) == 2
    copy = spec(w)
    assert (copy["state"], copy["version"], copy["cause"]) == ("advisory", 2, "evaluation ev-0042-1")
    assert copy["lastRaise"]["record"] == "rec-0042-1" and copy["lastRaise"]["signature"] == token
    assert copy["changed"] == "2026-11-30T00:53:20Z"
    assert w.reports.events[-1] == (
        "authorityChanged",
        INSTANCE,
        4,
        {
            "from": "admittedNotActive",
            "to": "advisory",
            "cause": "evaluation ev-0042-1",
            "version": 2,
            "at": "2026-11-30T00:53:20Z",
        },
    )
    asyncio.run(copies.apply_record(asyncio.run(record(2, "closedLoopFull", liveGrants=[ENVELOPE]))))
    snapshot = asyncio.run(copies.snapshot(INSTANCE, 4))
    assert snapshot.state == common_pb2.CLOSED_LOOP_FULL and snapshot.version == 3
    assert [g.id for g in snapshot.live_grants] == ["grt-env-7"]
    assert snapshot.live_grants[0].kind == common_pb2.Grant.ACTION_ENVELOPE
    assert list(snapshot.live_grants[0].bounds.actions[0].targets) == ["link-0041"]


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ("another key", "the key"),
        ("another AI/ML domain named", "the record is issued by 'aiml-2', where 'aiml-1' admitted"),
        ("a key of another AI/ML domain", "the key"),
        ("a seq that does not follow", "the record's seq 1 does not follow the last applied, 1"),
        ("above the ceiling", "the record decides closedLoopFull, above the ceiling advisory"),
        ("terminated", "the record decides 'terminated'"),
        (
            "another generation",
            "the agent host holds no generation 5 of tx-1/example.link-assurance/0042-88e3ed9f",
        ),
        ("another instance", "the agent host holds no generation 4 of tx-1/example.link-assurance/i-0043"),
        ("a grant in its place", "the document is a 'u6g-grant+jwt'"),
        ("no cause", "the record names its identity and its cause"),
    ],
)
def test_a_record_that_does_not_hold_is_refused_and_changes_nothing(change: str, expected: str) -> None:
    w, copies = realized()
    asyncio.run(copies.apply_record(asyncio.run(record(1, "advisory"))))
    other = LocalSigner.generate()
    tokens: dict[str, Callable[[], Coroutine[Any, Any, str]]] = {
        "another key": lambda: record(2, "closedLoopReduced", signer=other),
        "another AI/ML domain named": lambda: record(2, "closedLoopReduced", iss="aiml-2"),
        "a key of another AI/ML domain": lambda: record(2, "closedLoopReduced", signer=other, iss="aiml-2"),
        "a seq that does not follow": lambda: record(1, "closedLoopReduced"),
        "above the ceiling": lambda: record(2, "closedLoopFull", ceiling="advisory"),
        "terminated": lambda: record(2, "terminated"),
        "another generation": lambda: record(2, "closedLoopReduced", gen=5),
        "another instance": lambda: record(2, "closedLoopReduced", sub="tx-1/example.link-assurance/i-0043"),
        "a grant in its place": lambda: jws.sign(
            {"iss": "aiml-1", "sub": INSTANCE, "gen": 4, "seq": 2, "state": "closedLoopFull"},
            SIGNER,
            "u6g-grant+jwt",
        ),
        "no cause": lambda: record(2, "closedLoopReduced", cause=None, jti=""),
    }
    keys = {**KEYS, "aiml-2": KeySet.of(other.public_key())}
    copies = Copies(w.cluster, "u6g-agents", keys, w.reports, lambda: NOW)
    before = dict(spec(w))
    with pytest.raises(CopyRefused) as raised:
        asyncio.run(copies.apply_record(asyncio.run(tokens[change]())))
    assert any(r.startswith(expected) for r in raised.value.reasons), raised.value.reasons
    assert spec(w) == before


def test_lowering_applies_at_once_and_raising_locally_is_refused() -> None:
    w, copies = realized()
    with pytest.raises(CopyRefused) as raised:
        asyncio.run(copies.lower(INSTANCE, 4, "advisory", "DEM-FAULT-RATE"))
    assert raised.value.reasons == [
        "admittedNotActive to advisory is no lowering: raising takes a signed authority record"
    ]
    asyncio.run(copies.apply_record(asyncio.run(record(1, "closedLoopFull"))))
    assert asyncio.run(copies.lower(INSTANCE, 4, "closedLoopReduced", "DEM-UNVERIFIED")) == 3
    assert asyncio.run(copies.lower(INSTANCE, 4, "suspended", "DEM-LIFECYCLE")) == 4
    with pytest.raises(CopyRefused):
        asyncio.run(copies.lower(INSTANCE, 4, "closedLoopReduced", "DEM-LIFECYCLE"))
    assert (spec(w)["state"], spec(w)["cause"]) == ("suspended", "DEM-LIFECYCLE")
    assert [e[3]["to"] for e in w.reports.events if e[0] == "authorityChanged"] == [
        "closedLoopFull",
        "closedLoopReduced",
        "suspended",
    ]


def test_holds_withdraw_scope_and_their_release_returns_it() -> None:
    w, copies = realized()
    assert asyncio.run(copies.withdraw(INSTANCE, 4, POWER, "HOLD-MANUAL")) == 2
    assert asyncio.run(copies.withdraw(INSTANCE, 4, POWER, "HOLD-MANUAL")) == 2
    assert asyncio.run(copies.withdraw(INSTANCE, 4, "link-0042", "HOLD-TARGET")) == 3
    snapshot = asyncio.run(copies.snapshot(INSTANCE, 4))
    assert list(snapshot.held) == [POWER]
    assert list(snapshot.control_scope.objects["mw-link"].ids) == ["link-0041", "link-0057"]
    assert spec(w)["controlScope"]["held"] == ["link-0041/transport/param/tx-power@1.0.0", "link-0042"]
    assert asyncio.run(copies.restore(INSTANCE, 4, "link-0042", "HOLD-TARGET")) == 4
    assert asyncio.run(copies.restore(INSTANCE, 4, "link-0042", "HOLD-TARGET")) == 4
    snapshot = asyncio.run(copies.snapshot(INSTANCE, 4))
    assert list(snapshot.control_scope.objects["mw-link"].ids) == ["link-0041", "link-0042", "link-0057"]
    assert snapshot.state == common_pb2.ADMITTED_NOT_ACTIVE
    assert not [e for e in w.reports.events if e[0] == "authorityChanged"]


def test_the_dashboards_gauge_holds_the_state_of_each_copy_held() -> None:
    _, copies = realized()
    reader = InMemoryMetricReader()
    instrument(copies, MeterProvider(metric_readers=[reader]).get_meter("u6g.test"))

    def gauge() -> list[tuple[dict[str, Any], int | float]]:
        data = reader.get_metrics_data()
        assert data is not None
        return [
            (dict(p.attributes or {}), p.value)
            for rm in data.resource_metrics
            for sm in rm.scope_metrics
            for m in sm.metrics
            if m.name == "u6g_authority_state"
            for p in m.data.data_points
            if isinstance(p, NumberDataPoint)
        ]

    asyncio.run(copies.apply_record(asyncio.run(record(1, "closedLoopFull"))))
    held = {"u6g.instance": INSTANCE, "u6g.domain": "tx-1", "u6g.generation": 4}
    assert gauge() == [(held | {"state": "closedLoopFull"}, 1)]
    other = "tx-1/example.link-assurance/i-0043"
    copies.seen(
        {"type": "ADDED", "object": {"spec": {"instance": other, "generation": 2, "state": "advisory"}}}
    )
    copies.seen(
        {
            "type": "MODIFIED",
            "object": {"spec": {"instance": INSTANCE, "generation": 4, "state": "suspended"}},
        }
    )
    assert sorted(gauge(), key=lambda p: str(p[0]["u6g.instance"])) == [
        (held | {"state": "suspended"}, 1),
        ({"u6g.instance": other, "u6g.domain": "tx-1", "u6g.generation": 2, "state": "advisory"}, 1),
    ]
    copies.seen(
        {"type": "DELETED", "object": {"spec": {"instance": other, "generation": 2, "state": "advisory"}}}
    )
    copies.seen({"type": "MODIFIED", "object": {"metadata": {"name": "no-spec"}}})
    assert gauge() == [(held | {"state": "suspended"}, 1)]


def test_a_live_grant_ends_at_once() -> None:
    w, copies = realized()
    asyncio.run(copies.apply_record(asyncio.run(record(1, "closedLoopFull", liveGrants=[ENVELOPE]))))
    assert asyncio.run(copies.end_grant(INSTANCE, 4, "grt-env-7", "FAB-EXPIRED")) == 3
    assert asyncio.run(copies.end_grant(INSTANCE, 4, "grt-env-7", "FAB-EXPIRED")) == 3
    assert spec(w)["liveGrants"] == [] and spec(w)["state"] == "closedLoopFull"


def test_a_record_is_refused_once_the_instance_is_terminating() -> None:
    w, copies = realized()
    asyncio.run(w.cluster.status("AgentInstance", "u6g-agents", GEN, {"phase": "Terminating"}))
    before = dict(spec(w))
    with pytest.raises(CopyRefused) as raised:
        asyncio.run(copies.apply_record(asyncio.run(record(1, "advisory"))))
    assert raised.value.reasons == [f"{INSTANCE} is being terminated, and its copy rises no more"]
    assert spec(w) == before
    assert asyncio.run(copies.lower(INSTANCE, 4, "suspended", "DEM-LIFECYCLE")) == 2


class Meanwhile:
    """The cluster of a world where another writer changes the copy once, between a read of it and the
    replacement that follows."""

    def __init__(self, cluster: MemoryCluster, change: Callable[[], Coroutine[Any, Any, Any]]) -> None:
        self.cluster = cluster
        self.change: Callable[[], Coroutine[Any, Any, Any]] | None = change

    def __getattr__(self, name: str) -> Any:
        return getattr(self.cluster, name)

    async def replace(self, obj: Mapping[str, Any]) -> None:
        if self.change is not None:
            change, self.change = self.change, None
            await change()
        await self.cluster.replace(obj)


def test_a_change_made_meanwhile_by_another_writer_is_kept() -> None:
    w, copies = realized()
    asyncio.run(copies.apply_record(asyncio.run(record(1, "advisory"))))
    other = Copies(w.cluster, "u6g-agents", KEYS, w.reports, lambda: NOW)
    racing = Copies(
        Meanwhile(w.cluster, lambda: other.lower(INSTANCE, 4, "monitoringOnly", "DEM-FAULT-RATE")),
        "u6g-agents",
        KEYS,
        w.reports,
        lambda: NOW,
    )
    assert asyncio.run(racing.withdraw(INSTANCE, 4, POWER, "HOLD-MANUAL")) == 4
    assert (spec(w)["state"], spec(w)["controlScope"]["held"]) == ("monitoringOnly", [POWER])
    assert [e[3]["to"] for e in w.reports.events if e[0] == "authorityChanged"] == [
        "advisory",
        "monitoringOnly",
    ]


def test_watchers_read_their_copies_again_when_notified() -> None:
    w, copies = realized()
    other = Copies(w.cluster, "u6g-agents", KEYS, w.reports, lambda: NOW)

    async def run() -> list[int]:
        versions: list[int] = []

        async def watch() -> None:
            async for snapshot in copies.watch(INSTANCE, 4, 1):
                versions.append(snapshot.version)
                if len(versions) == 2:
                    return

        watching = asyncio.ensure_future(watch())
        await until(lambda: versions == [1])
        await other.lower(INSTANCE, 4, "suspended", "DEM-LIFECYCLE")
        await asyncio.sleep(0.05)
        assert versions == [1], "another writer's change wakes no watcher by itself"
        await copies.notify()
        await asyncio.wait_for(watching, 5)
        return versions

    assert asyncio.run(run()) == [1, 2]


# The service


async def serve(
    copies: Copies,
    events: Events,
    approvals: Approvals | None = None,
    stream: EventStream | None = None,
    restarts: Callable[[str, int, str], None] | None = None,
) -> tuple[grpc.aio.Server, str]:
    """The agent host's AuthorityService over the copies, its events going to the stream where one is given,
    a runtime's ask to restart its logic to the restarts where they are given, and its ApprovalService where
    approvals are given."""
    server = grpc.aio.server()
    demotion = DemotionEngine(copies, copies.cluster, copies.namespace, copies.clock)
    holds = Holds(copies.cluster, copies, copies.namespace, copies.clock, asyncio.Lock())
    realized = Realized(copies.cluster, copies.namespace, SITE.trust_domain)
    authority_pb2_grpc.add_AuthorityServiceServicer_to_server(
        AuthorityServicer(copies, events, demotion, holds, realized, stream=stream, restarts=restarts), server
    )
    if approvals is not None:
        authority_pb2_grpc.add_ApprovalServiceServicer_to_server(ApprovalServicer(approvals), server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    return server, f"127.0.0.1:{port}"


async def until(test: Callable[[], bool], within: float = 5.0) -> None:
    """Returns once the test holds, polling it every 10 ms; AssertionError beyond the time given."""
    for _ in range(int(within / 0.01)):
        if test():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("the runtime's copy did not change in time")


def test_the_runtime_watches_its_copy_over_the_service() -> None:
    _, copies = realized()

    async def run() -> None:
        server, target = await serve(copies, Events())
        client = AuthorityClient(target, instance=INSTANCE, capability="de", generation=4)
        watching = asyncio.ensure_future(client.run())
        try:
            await until(lambda: client.snapshot().known)
            assert client.snapshot().state == common_pb2.ADMITTED_NOT_ACTIVE
            assert not client.snapshot().emits_decisions
            await copies.apply_record(await record(1, "advisory"))
            await until(lambda: client.snapshot().state == common_pb2.ADVISORY)
            assert client.snapshot().emits_decisions and not client.snapshot().closed_loop
            await copies.withdraw(INSTANCE, 4, POWER, "HOLD-MANUAL")
            await until(lambda: list(client.snapshot().snapshot.held) == [POWER])  # type: ignore[union-attr]
            await copies.lower(INSTANCE, 4, "suspended", "DEM-FAULT-RATE")
            await until(lambda: client.snapshot().state == common_pb2.SUSPENDED)
            assert client.snapshot().snapshot.version == 4  # type: ignore[union-attr]
        finally:
            await client.stop()
            await watching
            await server.stop(None)

    asyncio.run(run())


def test_a_watch_of_another_generation_or_instance_is_refused() -> None:
    _, copies = realized()

    async def run() -> list[tuple[grpc.StatusCode, str | None]]:
        server, target = await serve(copies, Events())
        found_errors = []
        try:
            async with grpc.aio.insecure_channel(target) as channel:
                stub = authority_pb2_grpc.AuthorityServiceStub(channel)
                for instance, generation in ((INSTANCE, 3), ("tx-1/example.link-assurance/i-0043", 4)):
                    call = stub.WatchAuthority(
                        authority_pb2.WatchRequest(instance=instance, capability="de", generation=generation)
                    )
                    with pytest.raises(grpc.aio.AioRpcError) as raised:
                        await call.read()
                    found_errors.append((raised.value.code(), reason_of(raised.value)))
        finally:
            await server.stop(None)
        return found_errors

    assert asyncio.run(run()) == [(grpc.StatusCode.FAILED_PRECONDITION, "PRE-AUTHORITY-UNKNOWN")] * 2


def runtime_event(
    event_id: str = "evt-1", *, timed: bool = True, **fields: Any
) -> authority_pb2.RuntimeEvent:
    """A conformance fault of the reference agent's Analytics Engine, with the fields given."""
    event = authority_pb2.RuntimeEvent(
        instance=INSTANCE,
        generation=4,
        capability="ae",
        kind=authority_pb2.RuntimeEvent.CONFORMANCE_FAULT,
        reason_code="AE-UNDECLARED-TYPE",
        id=event_id,
    )
    if timed:
        event.at.FromNanoseconds(int(NOW * 1e9))
    for name, value in fields.items():
        setattr(event, name, value)
    return event


def test_runtime_events_are_counted_once_and_acknowledged_with_the_copys_version() -> None:
    """A runtime sends each event until it is acknowledged: a repeat of an event kept, by its id, is
    acknowledged and counts once."""
    _, copies = realized()
    events = Events()

    async def run() -> list[int]:
        server, target = await serve(copies, events)
        try:
            async with grpc.aio.insecure_channel(target) as channel:
                stub = authority_pb2_grpc.AuthorityServiceStub(channel)
                sent = [runtime_event("evt-1"), runtime_event("evt-2"), runtime_event("evt-2")]
                return [int((await stub.ReportEvent(e)).version) for e in sent]
        finally:
            await server.stop(None)

    assert asyncio.run(run()) == [1, 1, 1]
    assert events.count(INSTANCE, 4, authority_pb2.RuntimeEvent.CONFORMANCE_FAULT) == 2
    assert [e.id for e in events.latest[(INSTANCE, 4)]] == ["evt-1", "evt-2"]


def test_fw_3_11_a_runtimes_ask_to_restart_its_logic_goes_to_the_restart_of_its_generation() -> None:
    """[FW] 3.11: a runtime asks the agent host to restart its logic after overruns in a row
    (LOGIC_RESTARTED), and the agent host raises the instance's next generation for it: the ask goes to the
    restarts, once for each event, with the generation and the capability that asked; the other kinds go
    nowhere."""
    _, copies = realized()
    asked: list[tuple[str, int, str]] = []

    async def run() -> None:
        server, target = await serve(copies, Events(), restarts=lambda *ask: asked.append(ask))
        try:
            async with grpc.aio.insecure_channel(target) as channel:
                stub = authority_pb2_grpc.AuthorityServiceStub(channel)
                restart = authority_pb2.RuntimeEvent.LOGIC_RESTARTED
                for event in (
                    runtime_event("evt-1"),
                    runtime_event("evt-2", kind=restart, capability="de", reason_code="DEC-OVERRUN"),
                    runtime_event("evt-2", kind=restart, capability="de", reason_code="DEC-OVERRUN"),
                ):
                    await stub.ReportEvent(event)
        finally:
            await server.stop(None)

    asyncio.run(run())
    assert asked == [(INSTANCE, 4, "the de runtime asked a restart of its logic")]


def test_the_events_kept_bound_the_repeats_recognized(monkeypatch: pytest.MonkeyPatch) -> None:
    """The ids of the latest events kept stand for the repeats recognized, so memory stays bounded."""
    monkeypatch.setattr(service, "KEPT", 2)
    events = Events()
    sent = ["evt-1", "evt-2", "evt-1", "evt-3", "evt-1"]
    assert [events.record(runtime_event(i)) for i in sent] == [True, True, False, True, True]
    assert events.kept_ids[(INSTANCE, 4)] == {"evt-3", "evt-1"}
    assert [e.id for e in events.latest[(INSTANCE, 4)]] == ["evt-3", "evt-1"]


def test_an_event_without_its_form_is_refused_with_every_field_missing() -> None:
    _, copies = realized()
    events = Events()
    cases = [
        runtime_event(""),
        runtime_event(capability="logic"),
        runtime_event(kind=authority_pb2.RuntimeEvent.KIND_UNSPECIFIED),
        runtime_event(kind=99),
        runtime_event(timed=False),
        runtime_event("", capability="", kind=authority_pb2.RuntimeEvent.KIND_UNSPECIFIED, timed=False),
    ]

    async def run() -> list[tuple[grpc.StatusCode, str | None, str]]:
        server, target = await serve(copies, events)
        found_errors = []
        try:
            async with grpc.aio.insecure_channel(target) as channel:
                stub = authority_pb2_grpc.AuthorityServiceStub(channel)
                for event in cases:
                    with pytest.raises(grpc.aio.AioRpcError) as raised:
                        await stub.ReportEvent(event)
                    err = raised.value
                    found_errors.append((err.code(), reason_of(err), err.details() or ""))
        finally:
            await server.stop(None)
        return found_errors

    found = asyncio.run(run())
    assert {(code, reason) for code, reason, _ in found} == {(grpc.StatusCode.INVALID_ARGUMENT, "ING-SCHEMA")}
    assert [detail for _, _, detail in found] == [
        "the event carries no id",
        "the capability 'logic' is none of ms, ae, de, act",
        "the event names no kind",
        "the kind 99 is none of the kinds of event",
        "the event carries no time",
        "the event carries no id; the capability '' is none of ms, ae, de, act; the event names no kind; "
        "the event carries no time",
    ]
    assert events.counts == {} and events.latest == {}


# [FW] 3.4.7

STEPS = st.lists(
    st.one_of(
        st.tuples(
            st.just("lower"), st.sampled_from(["suspended", "monitoringOnly", "advisory", "closedLoopFull"])
        ),
        st.tuples(
            st.just("record"),
            st.sampled_from(["monitoringOnly", "advisory", "closedLoopReduced", "closedLoopFull"]),
        ),
        st.tuples(st.just("forged"), st.sampled_from(["closedLoopFull"])),
        st.tuples(st.just("stale"), st.sampled_from(["closedLoopFull"])),
        st.tuples(st.just("withdraw"), st.sampled_from([POWER, "link-0057"])),
        st.tuples(st.just("restore"), st.sampled_from([POWER, "link-0057"])),
    ),
    min_size=1,
    max_size=12,
)


@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(STEPS)
def test_fw_3_4_7_the_copy_rises_only_by_a_signed_decision_and_lowers_at_once(
    steps: list[tuple[str, str]],
) -> None:
    """[FW] 3.4.7: the authority state rises only by a decision of the admitting AI/ML domain, a signed record
    that follows the last one applied; a demotion lowers it at once. Every change applied increases the
    version by one, and a refused one changes nothing."""
    w, copies = realized()
    forger = LocalSigner.generate()

    async def run() -> None:
        seq = 0
        for kind, value in steps:
            before = dict(spec(w))
            applied = True
            try:
                if kind == "lower":
                    await copies.lower(INSTANCE, 4, value, "DEM-FAULT-RATE")
                elif kind == "record":
                    seq += 1
                    await copies.apply_record(await record(seq, value))
                elif kind == "forged":
                    await copies.apply_record(await record(seq + 1, value, signer=forger))
                elif kind == "stale":
                    await copies.apply_record(await record(seq, value))
                elif kind == "withdraw":
                    applied = value not in (before.get("controlScope") or {}).get("held", [])
                    await copies.withdraw(INSTANCE, 4, value, "HOLD-MANUAL")
                else:
                    applied = value in (before.get("controlScope") or {}).get("held", [])
                    await copies.restore(INSTANCE, 4, value, "HOLD-MANUAL")
            except CopyRefused:
                applied = False
                if kind == "record":
                    seq -= 1
            after = spec(w)
            if kind in ("forged", "stale"):
                assert not applied, kind
            if applied:
                assert after["version"] == before["version"] + 1
            else:
                assert after == before, (kind, value)
            if rank(after["state"]) > rank(before["state"]):
                assert kind == "record" and applied
            if kind == "lower" and applied:
                assert after["state"] == value

    asyncio.run(run())
    assert snapshot_of(found(w, "AuthorityCopy", GEN)).version == spec(w)["version"]


class Interleaved:
    """The cluster of a world, each call of which first lets the other tasks run as many times as the plan
    says, so that procedures running together interleave at generated points."""

    def __init__(self, cluster: MemoryCluster, plan: list[int]) -> None:
        self.cluster = cluster
        self.plan = list(plan)

    async def _turn(self) -> None:
        for _ in range(self.plan.pop(0) if self.plan else 0):
            await asyncio.sleep(0)

    async def apply(self, obj: Mapping[str, Any]) -> None:
        await self._turn()
        await self.cluster.apply(obj)

    async def replace(self, obj: Mapping[str, Any]) -> None:
        await self._turn()
        await self.cluster.replace(obj)

    async def delete(self, kind: str, namespace: str, name: str) -> None:
        await self._turn()
        await self.cluster.delete(kind, namespace, name)

    async def status(
        self, kind: str, namespace: str, name: str, status: Mapping[str, Any], at: str | None = None
    ) -> None:
        await self._turn()
        await self.cluster.status(kind, namespace, name, status, at)

    async def get(self, kind: str, namespace: str, name: str) -> dict[str, Any] | None:
        await self._turn()
        return await self.cluster.get(kind, namespace, name)

    async def listed(self, kind: str, namespace: str) -> list[dict[str, Any]]:
        await self._turn()
        return await self.cluster.listed(kind, namespace)

    async def labelled(self, selector: Mapping[str, str]) -> list[dict[str, Any]]:
        return await self.cluster.labelled(selector)

    async def ready(self, kind: str, namespace: str, name: str, within: float) -> None:
        await self.cluster.ready(kind, namespace, name, within)


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    st.lists(st.integers(min_value=0, max_value=3), max_size=40),
    st.sampled_from(["advisory", "closedLoopReduced", "closedLoopFull"]),
)
def test_fw_3_4_7_a_record_racing_a_termination_leaves_its_copy_suspended(
    plan: list[int], state: str
) -> None:
    """[FW] 3.4.7: the copy is lowered at once and raised only by a signed decision, and a termination
    suspends it. A record applied while the instance is being terminated, at any interleaving of the two, is
    applied before the suspension or refused: once the instance is Terminating its copy only goes down, every
    change applied increases the version by one, and each change of state starts where the last one ended."""
    w, _ = realized()
    w.faults.always.add("settle")
    cluster = Interleaved(w.cluster, plan)
    host = dataclasses.replace(w.host, cluster=cluster)
    copies = Copies(cluster, "u6g-agents", KEYS, w.reports, lambda: NOW)

    async def run() -> tuple[object, object]:
        token = await record(1, state)
        return await asyncio.gather(
            copies.apply_record(token), terminate(host, NAME, 4), return_exceptions=True
        )

    raised, terminated = asyncio.run(run())
    assert isinstance(terminated, Injected), terminated
    assert isinstance(raised, (int, CopyRefused)), raised
    assert found(w, "AgentInstance", GEN)["status"]["phase"] == "Terminating"
    assert spec(w)["state"] == "suspended" and spec(w)["cause"] == "DEM-LIFECYCLE"
    changes = [e[3] for e in w.reports.events if e[0] == "authorityChanged"]
    assert [c["to"] for c in changes] in ([state, "suspended"], ["suspended"])
    assert (
        [c["version"] for c in changes]
        == list(range(2, 2 + len(changes)))
        == [*range(2, spec(w)["version"] + 1)]
    )
    assert all(a["to"] == b["from"] for a, b in itertools.pairwise(changes))
