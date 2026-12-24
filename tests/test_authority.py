"""Work item 1.3: the authority client and its lease. Every transition of the runtime's copy of the enforced
authority, over WatchAuthority on a real Unix domain socket, with the copy's state machine under a property
test, and the file that stands in for the agent host until it exists."""

import asyncio
import json
import tempfile
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import grpc
import grpc.aio
import pytest
from google.protobuf import json_format
from hypothesis import given, settings
from hypothesis import strategies as st
from u6g.authority import AuthorityClient, AuthorityCopy, FileAuthority
from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g.common.v1 import common_pb2

INSTANCE = "tx-1/example.link-assurance/0042-88e3ed9f"
GENERATION = 4
LEASE = 0.2

FULL = common_pb2.CLOSED_LOOP_FULL
REDUCED = common_pb2.CLOSED_LOOP_REDUCED
ADVISORY = common_pb2.ADVISORY
MONITORING = common_pb2.MONITORING_ONLY
SUSPENDED = common_pb2.SUSPENDED
STATES = [
    common_pb2.ADMITTED_NOT_ACTIVE,
    MONITORING,
    ADVISORY,
    REDUCED,
    FULL,
    SUSPENDED,
    common_pb2.TERMINATED,
]


def snap(
    state: common_pb2.AuthorityState.ValueType = FULL,
    version: int = 1,
    *,
    generation: int = GENERATION,
    instance: str = INSTANCE,
    lease: float = LEASE,
    grants: tuple[common_pb2.Grant, ...] = (),
) -> authority_pb2.AuthoritySnapshot:
    s = authority_pb2.AuthoritySnapshot(
        instance=instance, generation=generation, state=state, ceiling=FULL, version=version
    )
    s.lease.FromNanoseconds(int(lease * 1e9))
    s.live_grants.extend(grants)
    return s


def grant(ident: str, valid_until: float | None) -> common_pb2.Grant:
    g = common_pb2.Grant(id=ident, kind=common_pb2.Grant.ACTION_ENVELOPE, max_executions=4)
    if valid_until is not None:
        g.valid_until.FromNanoseconds(int(valid_until * 1e9))
    return g


class Clock:
    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def copy(clock: Clock, events: list[authority_pb2.RuntimeEvent] | None = None) -> AuthorityCopy:
    return AuthorityCopy(
        instance=INSTANCE,
        capability="de",
        generation=GENERATION,
        events=events.append if events is not None else None,
        clock=clock,
        wall=clock,
    )


# The copy's transitions, on a clock the test moves


def test_before_the_first_snapshot_the_authority_is_unknown_and_nothing_is_reported() -> None:
    events: list[authority_pb2.RuntimeEvent] = []
    view = copy(Clock(), events).view()
    assert not view.known and not view.emits_decisions and view.grants == ()
    assert events == []


@pytest.mark.parametrize(
    ("state", "decides", "closed"),
    [
        (FULL, True, True),
        (REDUCED, True, True),
        (ADVISORY, True, False),
        (MONITORING, False, False),
        (SUSPENDED, False, False),
        (common_pb2.ADMITTED_NOT_ACTIVE, False, False),
        (common_pb2.TERMINATED, False, False),
    ],
)
def test_the_state_of_the_copy_decides_what_the_decision_engine_may_emit(
    state: common_pb2.AuthorityState.ValueType, decides: bool, closed: bool
) -> None:
    c = copy(Clock())
    c.receive(snap(state))
    view = c.view()
    assert view.known and view.emits_decisions is decides and view.closed_loop is closed


def test_a_copy_without_a_state_is_unknown() -> None:
    c = copy(Clock())
    c.receive(snap(common_pb2.AUTHORITY_STATE_UNSPECIFIED))
    assert not c.view().known


def test_a_demotion_applies_to_the_next_read() -> None:
    c = copy(Clock())
    c.receive(snap(FULL, 1))
    assert c.view().emits_decisions
    c.receive(snap(MONITORING, 2))
    assert not c.view().emits_decisions


def test_an_older_version_is_ignored() -> None:
    c = copy(Clock())
    c.receive(snap(MONITORING, 5))
    c.receive(snap(FULL, 4))
    assert c.view().state == MONITORING and c.version == 5


def test_the_lease_keeps_the_copy_after_a_loss_and_ends_it_once() -> None:
    clock, events = Clock(), list[authority_pb2.RuntimeEvent]()
    c = copy(clock, events)
    c.receive(snap(FULL, 3))
    c.stream_lost()
    clock.now += LEASE * 0.9
    assert c.view().emits_decisions
    clock.now += LEASE * 0.2
    assert not c.view().known and not c.view().emits_decisions
    assert [e.kind for e in events] == [authority_pb2.RuntimeEvent.AUTHORITY_UNKNOWN]
    assert "lease" in str(events[0].detail["reason"]) and events[0].generation == GENERATION


def test_the_copy_is_known_again_when_the_stream_returns_and_a_later_loss_is_reported_again() -> None:
    clock, events = Clock(), list[authority_pb2.RuntimeEvent]()
    c = copy(clock, events)
    c.receive(snap(FULL, 3))
    c.stream_lost()
    clock.now += LEASE * 2
    assert not c.view().known
    c.receive(snap(FULL, 3))
    assert c.view().emits_decisions
    c.stream_lost()
    clock.now += LEASE * 2
    assert not c.view().known
    assert len(events) == 2


def test_a_snapshot_of_another_generation_makes_the_authority_unknown() -> None:
    events: list[authority_pb2.RuntimeEvent] = []
    c = copy(Clock(), events)
    c.receive(snap(FULL, 1))
    c.receive(snap(FULL, 2, generation=GENERATION + 1))
    view = c.view()
    assert not view.known and "generation 5" in (view.unknown or "")
    assert [e.kind for e in events] == [authority_pb2.RuntimeEvent.AUTHORITY_UNKNOWN]


def test_a_snapshot_of_another_instance_makes_the_authority_unknown() -> None:
    c = copy(Clock())
    c.receive(snap(FULL, 1, instance="tx-1/example.link-assurance/i-0099"))
    assert not c.view().known


def test_a_grant_ends_at_its_expiry_measured_locally() -> None:
    clock = Clock()
    c = copy(clock)
    c.receive(snap(FULL, 1, grants=(grant("grt-a", clock.now + 10), grant("grt-b", None))))
    assert [g.id for g in c.view().grants] == ["grt-a", "grt-b"]
    clock.now += 10
    assert [g.id for g in c.view().grants] == ["grt-b"]
    assert c.view().emits_decisions


STEP = st.one_of(
    st.tuples(st.just("snapshot"), st.sampled_from(STATES), st.booleans()),
    st.tuples(st.just("lose"), st.none(), st.none()),
    st.tuples(st.just("wait"), st.floats(0.0, 3 * LEASE), st.none()),
)


@pytest.mark.property
@settings(max_examples=300, deadline=None)
@given(steps=st.lists(STEP, max_size=25))
def test_fw_3_4_7_no_decision_is_emitted_unless_the_copy_is_current_and_its_state_permits_it(
    steps: list[tuple[str, Any, Any]],
) -> None:
    """[FW] 3.4.7 and 3.5.22: the runtime emits decisions only in the advisory and closed-loop states of its
    current copy; before the first snapshot, after a snapshot of another generation and beyond the lease of a
    lost stream, its authority is unknown and nothing is emitted."""
    clock = Clock()
    c = copy(clock)
    state: int | None = None
    foreign = False
    lost_at: float | None = None
    version = 0
    for kind, a, b in steps:
        if kind == "snapshot":
            version += 1
            own = bool(b)
            c.receive(snap(a, version, generation=GENERATION if own else GENERATION + 1))
            lost_at = None
            if own:
                state, foreign = a, False
            else:
                foreign = True
        elif kind == "lose":
            c.stream_lost()
            lost_at = clock.now if lost_at is None else lost_at
        else:
            clock.now += a
        current = state is not None and not foreign and (lost_at is None or clock.now - lost_at <= LEASE)
        expected = current and state in (ADVISORY, REDUCED, FULL)
        assert c.view().emits_decisions is expected


# WatchAuthority over the shared socket


class Host(authority_pb2_grpc.AuthorityServiceServicer):
    """The agent host's side, fed from a queue: a snapshot is sent, None ends the current stream."""

    def __init__(self) -> None:
        self.queue: asyncio.Queue[authority_pb2.AuthoritySnapshot | None] = asyncio.Queue()
        self.requests: list[authority_pb2.WatchRequest] = []
        self.events: list[authority_pb2.RuntimeEvent] = []

    async def WatchAuthority(self, request: authority_pb2.WatchRequest, context: Any) -> Any:
        self.requests.append(request)
        while True:
            item = await self.queue.get()
            if item is None:
                return
            yield item

    async def ReportEvent(self, request: authority_pb2.RuntimeEvent, context: Any) -> authority_pb2.Ack:
        self.events.append(request)
        return authority_pb2.Ack()


async def until(predicate: Callable[[], bool], within: float = 3.0) -> None:
    """Wait until predicate holds, polling the client's copy as a cycle would read it."""
    deadline = asyncio.get_running_loop().time() + within
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise TimeoutError("the condition did not hold in time")
        await asyncio.sleep(0.01)


@pytest.fixture
def socket() -> Iterator[str]:
    with tempfile.TemporaryDirectory(prefix="u6g-") as folder:
        yield f"{folder}/agenthost.sock"


async def _serve(host: Host, socket: str) -> grpc.aio.Server:
    server = grpc.aio.server()
    authority_pb2_grpc.add_AuthorityServiceServicer_to_server(host, server)
    server.add_insecure_port(f"unix://{socket}")
    await server.start()
    return server


def test_the_copy_follows_the_stream_through_every_transition(socket: str) -> None:
    async def scenario() -> None:
        host = Host()  # type: ignore[abstract]
        server = await _serve(host, socket)
        events: list[authority_pb2.RuntimeEvent] = []
        client = AuthorityClient(
            f"unix://{socket}",
            instance=INSTANCE,
            capability="de",
            generation=GENERATION,
            events=events.append,
            retry=(0.02, 0.05),
        )
        watching = asyncio.create_task(client.run())
        try:
            assert not client.snapshot().known

            await host.queue.put(snap(FULL, 1))
            await until(lambda: client.snapshot().emits_decisions)

            await host.queue.put(snap(MONITORING, 2))
            await until(lambda: client.snapshot().state == MONITORING)
            assert not client.snapshot().emits_decisions

            await host.queue.put(snap(FULL, 3))
            await until(lambda: client.snapshot().closed_loop)

            # The agent host goes away: the copy stands for the lease, then is unknown and reported once.
            await server.stop(None)
            await asyncio.sleep(LEASE * 0.5)
            assert client.snapshot().emits_decisions
            await until(lambda: not client.snapshot().known, within=LEASE * 4)
            assert [e.kind for e in events] == [authority_pb2.RuntimeEvent.AUTHORITY_UNKNOWN]

            # It comes back: the client reconnects, naming the version it holds.
            server = await _serve(host, socket)
            await host.queue.put(snap(FULL, 3))
            await until(lambda: client.snapshot().emits_decisions)
            assert client.requests[-1].known_version == 3 and host.requests[-1].known_version == 3

            # A snapshot of another generation: this runtime's authority ends.
            await host.queue.put(snap(FULL, 4, generation=GENERATION + 1))
            await until(lambda: not client.snapshot().known)
            assert len(events) == 2
        finally:
            await client.stop()
            await asyncio.wait_for(watching, 2)
            await server.stop(None)

    asyncio.run(scenario())


def test_an_agent_host_that_is_not_there_leaves_the_authority_unknown(socket: str) -> None:
    async def scenario() -> None:
        client = AuthorityClient(
            f"unix://{socket}", instance=INSTANCE, capability="de", generation=GENERATION, retry=(0.02, 0.05)
        )
        watching = asyncio.create_task(client.run())
        await asyncio.sleep(0.2)
        assert not client.snapshot().known and len(client.requests) >= 2
        await client.stop()
        await asyncio.wait_for(watching, 2)

    asyncio.run(scenario())


# The file that stands in for the agent host


def write(path: Path, snapshot: authority_pb2.AuthoritySnapshot) -> None:
    path.write_text(json.dumps(json_format.MessageToDict(snapshot)))


def test_the_file_stands_for_the_copy_until_the_agent_host_exists(tmp_path: Path) -> None:
    path = tmp_path / "authority.json"
    events: list[authority_pb2.RuntimeEvent] = []
    source = FileAuthority(
        path, instance=INSTANCE, capability="de", generation=GENERATION, events=events.append
    )
    assert not source.snapshot().known
    write(path, snap(FULL, 1))
    assert source.snapshot().emits_decisions
    write(path, snap(SUSPENDED, 2, lease=0.5))
    assert not source.snapshot().emits_decisions and source.snapshot().known
    write(path, snap(FULL, 3, generation=GENERATION + 1))
    assert not source.snapshot().known
    path.write_text("{ not json")
    assert not source.snapshot().known
    path.unlink()
    assert not source.snapshot().known
    assert events and all(e.kind == authority_pb2.RuntimeEvent.AUTHORITY_UNKNOWN for e in events)


def test_the_file_may_be_yaml(tmp_path: Path) -> None:
    path = tmp_path / "authority.yaml"
    path.write_text(
        f"instance: {INSTANCE}\ngeneration: '{GENERATION}'\nstate: CLOSED_LOOP_REDUCED\nversion: '7'\n"
    )
    view = FileAuthority(path, instance=INSTANCE, capability="de", generation=GENERATION).snapshot()
    assert view.known and view.state == REDUCED and view.closed_loop
