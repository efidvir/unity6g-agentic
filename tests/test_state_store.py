"""Work item 1.2: the state store layer. Property tests of the rate limit, the budget of re-decisions,
the cooldown and the reversal hold under concurrent replicas; the other scripts of guide Annex F.8; and
limits that survive a restart of the store. Against a real server of the Redis protocol, started by the
tests: Valkey, or Redis where Valkey is absent (guide Annex C)."""

import asyncio
import os
import shutil
import socket
import subprocess
import tempfile
import time
import uuid
from collections.abc import Awaitable, Callable, Iterator
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from u6g.state import SCRIPTS, Claim, StateStore, StoreUnavailable, script

BINARY = shutil.which("valkey-server") or shutil.which("redis-server")
ACTION = "transport/action/set-modulation-profile@1.1.0"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class Server:
    """A server of the Redis protocol with append-only persistence, in a directory of its own."""

    def __init__(self, directory: str) -> None:
        self.directory = directory
        self.port = _free_port()
        self.process: subprocess.Popen[bytes] | None = None
        self.start()

    @property
    def url(self) -> str:
        return f"redis://127.0.0.1:{self.port}/0"

    def start(self) -> None:
        assert BINARY is not None
        options = ["--port", str(self.port), "--bind", "127.0.0.1", "--dir", self.directory, "--save", ""]
        options += ["--appendonly", "yes", "--appendfsync", "always", "--protected-mode", "no"]
        command = [BINARY, *options]  # the server found on the PATH, with the tests' own options
        self.process = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)  # noqa: S603
        deadline = time.monotonic() + 10
        while True:
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=0.2).close()
                return
            except OSError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.02)

    def stop(self) -> None:
        if self.process is not None:
            self.process.terminate()  # the server writes its append-only file and exits
            self.process.wait(timeout=10)
            self.process = None

    def restart(self) -> None:
        self.stop()
        self.start()


@pytest.fixture(scope="module")
def server() -> Iterator[Server]:
    if BINARY is None:
        if os.environ.get("CI"):
            pytest.fail("the pipeline installs a server of the Redis protocol")
        pytest.skip("no server of the Redis protocol on this machine")
    with tempfile.TemporaryDirectory(prefix="u6g-state-") as directory:
        instance = Server(directory)
        try:
            yield instance
        finally:
            instance.stop()


def prefix() -> str:
    return f"u6g:tx-1:tx-1-test-{uuid.uuid4().hex[:12]}:"


def run[T](server: Server, work: Callable[[Callable[[], Awaitable[StateStore]]], Awaitable[T]]) -> T:
    """Runs the work with a factory of replicas: stores of one instance on connections of their own."""
    key = prefix()

    async def main() -> T:
        opened: list[StateStore] = []

        async def replica() -> StateStore:
            store = await StateStore.open(server.url, key)
            opened.append(store)
            return store

        try:
            return await work(replica)
        finally:
            for store in opened:
                await store.close()

    return asyncio.run(main())


def within_limit(accepted: list[int], window: int, largest: int) -> bool:
    """No window (t - window, t] holds more than the largest number of accepted times."""
    return all(sum(1 for u in accepted if t - window < u <= t) <= largest for t in accepted)


BATCHES = st.lists(
    st.tuples(st.integers(0, 3000), st.integers(1, 6), st.integers(1, 3)), min_size=1, max_size=8
)


# Limits under concurrent replicas


@pytest.mark.property
@given(batches=BATCHES, window=st.integers(5_000, 60_000), largest=st.integers(1, 5))
@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
def test_fw_3_5_8_the_rate_limit_holds_under_concurrent_replicas(
    server: Server, batches: list[tuple[int, int, int]], window: int, largest: int
) -> None:
    """Replicas reserve at the same instant and in bursts; no window ever admits more than the limit, and the
    first burst admits exactly as many as the limit allows."""

    async def work(replica: Callable[[], Awaitable[StateStore]]) -> None:
        stores = [await replica() for _ in range(6)]
        now, accepted = int(time.time() * 1000), []
        for i, (advance, replicas, calls) in enumerate(batches):
            now += advance
            answers = await asyncio.gather(
                *(
                    stores[r].rate_check(
                        ACTION, "link-0041", now_ms=now, window_ms=window, largest=largest, reserve=True
                    )
                    for r in range(replicas)
                    for _ in range(calls)
                )
            )
            taken = sum(a.allowed for a in answers)
            accepted += [now] * taken
            if i == 0:
                assert taken == min(replicas * calls, largest)
        assert within_limit(accepted, window, largest)

    run(server, work)


@pytest.mark.property
@given(batches=BATCHES, window=st.integers(5_000, 60_000), largest=st.integers(1, 5))
@settings(max_examples=30, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
def test_fw_6_6_the_budget_of_redecisions_holds_under_concurrent_replicas(
    server: Server, batches: list[tuple[int, int, int]], window: int, largest: int
) -> None:
    async def work(replica: Callable[[], Awaitable[StateStore]]) -> None:
        stores = [await replica() for _ in range(6)]
        now, taken = int(time.time() * 1000), []
        for advance, replicas, calls in batches:
            now += advance
            answers = await asyncio.gather(
                *(
                    stores[r].budget_take("link-availability", now_ms=now, window_ms=window, largest=largest)
                    for r in range(replicas)
                    for _ in range(calls)
                )
            )
            taken += [now] * sum(a.allowed for a in answers)
        assert within_limit(taken, window, largest)

    run(server, work)


def cooldown_model(steps: list[tuple[int, int, bool]], interval: int, hold: int) -> list[bool]:
    """The rule of the cooldown and the reversal hold, as a reference."""
    last: tuple[int, int] | None = None
    now, answers = 0, []
    for advance, direction, record in steps:
        now += advance
        allowed = True
        if last is not None:
            frm = last[0] + interval
            if last[1] != 0 and direction != 0 and last[1] != direction:
                frm = max(frm, last[0] + hold)
            allowed = now >= frm
        if allowed and record:
            last = (now, direction)
        answers.append(allowed)
    return answers


@pytest.mark.property
@given(
    steps=st.lists(
        st.tuples(st.integers(0, 4000), st.sampled_from([-1, 0, 1]), st.booleans()), min_size=1, max_size=20
    ),
    interval=st.integers(0, 3000),
    hold=st.integers(0, 9000),
)
@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
def test_fw_6_3_4_the_cooldown_and_the_reversal_hold_follow_their_rule(
    server: Server, steps: list[tuple[int, int, bool]], interval: int, hold: int
) -> None:
    async def work(replica: Callable[[], Awaitable[StateStore]]) -> list[bool]:
        store = await replica()
        start, now, answers = int(time.time() * 1000), 0, []
        for advance, direction, record in steps:
            now += advance
            answer = await store.cooldown_check(
                ACTION,
                "link-0041",
                now_ms=start + now,
                interval_ms=interval,
                hold_ms=hold,
                direction=direction,
                record=record,
                value="qam-64",
                generation=4,
            )
            answers.append(answer.allowed)
        return answers

    assert run(server, work) == cooldown_model(steps, interval, hold)


def test_fw_6_3_4_replicas_checking_at_once_record_one_execution(server: Server) -> None:
    async def work(replica: Callable[[], Awaitable[StateStore]]) -> list[bool]:
        stores = [await replica() for _ in range(8)]
        now = int(time.time() * 1000)
        answers = await asyncio.gather(
            *(
                s.cooldown_check(
                    ACTION,
                    "link-0041",
                    now_ms=now,
                    interval_ms=30_000,
                    hold_ms=300_000,
                    direction=1,
                    record=True,
                    value="qam-64",
                    generation=4,
                )
                for s in stores
            )
        )
        return [a.allowed for a in answers]

    assert sorted(run(server, work)) == [False] * 7 + [True]


def test_the_check_at_egress_reserves_nothing(server: Server) -> None:
    async def work(replica: Callable[[], Awaitable[StateStore]]) -> list[tuple[bool, int]]:
        store = await replica()
        now = int(time.time() * 1000)
        out = []
        for _ in range(5):
            a = await store.rate_check(
                ACTION, "link-0041", now_ms=now, window_ms=60_000, largest=1, reserve=False
            )
            out.append((a.allowed, a.count))
        return out

    assert run(server, work) == [(True, 0)] * 5


# Limits that survive a restart


def test_limits_survive_a_restart_of_the_store(server: Server) -> None:
    key = prefix()
    now = int(time.time() * 1000)

    async def before() -> None:
        store = await StateStore.open(server.url, key)
        for _ in range(2):
            assert (
                await store.rate_check(
                    ACTION, "link-0041", now_ms=now, window_ms=600_000, largest=2, reserve=True
                )
            ).allowed
        assert (
            await store.budget_take("link-availability", now_ms=now, window_ms=600_000, largest=1)
        ).allowed
        await store.cooldown_check(
            ACTION,
            "link-0041",
            now_ms=now,
            interval_ms=60_000,
            hold_ms=0,
            direction=1,
            record=True,
            value="qam-64",
            generation=4,
        )
        await store.close()

    async def after() -> tuple[bool, bool, int, dict[str, str]]:
        store = await StateStore.open(server.url, key)
        rate = await store.rate_check(
            ACTION, "link-0041", now_ms=now + 1, window_ms=600_000, largest=2, reserve=True
        )
        budget = await store.budget_take("link-availability", now_ms=now + 1, window_ms=600_000, largest=1)
        cooldown = await store.cooldown_check(
            ACTION,
            "link-0041",
            now_ms=now + 1,
            interval_ms=60_000,
            hold_ms=0,
            direction=1,
            record=False,
            value="qam-32",
            generation=5,
        )
        last = await store.last(ACTION, "link-0041")
        await store.close()
        return rate.allowed, budget.allowed, cooldown.from_ms, last

    asyncio.run(before())
    server.restart()
    rate, budget, from_ms, last = asyncio.run(after())
    assert (rate, budget, from_ms) == (False, False, now + 60_000)
    assert last == {"time": str(now), "value": "qam-64", "direction": "1", "generation": "4"}


def test_a_lost_store_suspends_and_its_return_restores_the_scripts(server: Server) -> None:
    """The call that meets the lost connection fails closed; the next one reconnects and loads the scripts the
    restarted server no longer holds."""
    key = prefix()

    async def work() -> bool:
        store = await StateStore.open(server.url, key)
        await store.seen_once("b-0042-ms-ae", "obs-1", window_ms=60_000)
        server.restart()
        try:
            with pytest.raises(StoreUnavailable):
                await store.seen_once("b-0042-ms-ae", "obs-2", window_ms=60_000)
            return await store.seen_once("b-0042-ms-ae", "obs-2", window_ms=60_000)
        finally:
            await store.close()

    assert asyncio.run(work()) is True


# The other scripts of Annex F.8


def test_a_repeated_message_runs_once(server: Server) -> None:
    async def work(replica: Callable[[], Awaitable[StateStore]]) -> tuple[list[bool], bool]:
        stores = [await replica() for _ in range(5)]
        first = await asyncio.gather(
            *(s.seen_once("b-0042-ms-ae", "obs-7f3c9a52", window_ms=50) for s in stores)
        )
        await asyncio.sleep(0.12)
        again = await stores[0].seen_once("b-0042-ms-ae", "obs-7f3c9a52", window_ms=50)
        return list(first), again

    first, again = run(server, work)
    assert sorted(first) == [False] * 4 + [True] and again is True


def test_one_transaction_at_a_time_for_each_target(server: Server) -> None:
    async def work(replica: Callable[[], Awaitable[StateStore]]) -> list[Any]:
        stores = [await replica() for _ in range(5)]
        await stores[0].txq_push("link-0041", "int-a90c33f1")
        await stores[0].txq_push("link-0041", "int-b11e0d42")
        claims = await asyncio.gather(*(s.txq_claim("link-0041", f"txn-{i}") for i, s in enumerate(stores)))
        holder = next(f"txn-{i}" for i, c in enumerate(claims) if c.claimed)
        out: list[Any] = [sorted(c.claimed for c in claims), next(c.intent for c in claims if c.claimed)]
        out.append({c.holder for c in claims if not c.claimed} == {holder})
        out.append(await stores[0].txq_release("link-0041", "txn-elsewhere"))
        out.append(await stores[0].txq_release("link-0041", holder))
        out.append(await stores[1].txq_claim("link-0041", "txn-9"))
        await stores[1].txq_release("link-0041", "txn-9")
        out.append(await stores[1].txq_claim("link-0041", "txn-10"))
        return out

    assert run(server, work) == [
        [False, False, False, False, True],
        "int-a90c33f1",
        True,
        False,
        True,
        Claim(True, intent="int-b11e0d42"),
        Claim(False),
    ]


def test_the_logic_writes_its_state_at_the_version_it_read(server: Server) -> None:
    async def work(replica: Callable[[], Awaitable[StateStore]]) -> list[Any]:
        stores = [await replica() for _ in range(4)]
        puts = await asyncio.gather(
            *(s.logic_put("ae", "model-state", f"v{i}".encode(), 0) for i, s in enumerate(stores))
        )
        value, version = await stores[0].logic_get("ae", "model-state")
        stale = await stores[0].logic_put("ae", "model-state", b"late", 0)
        return [sorted(ok for ok, _ in puts), version, value is not None and value.startswith(b"v"), stale]

    assert run(server, work) == [[False, False, False, True], 1, True, (False, 1)]


def test_two_instances_share_no_key(server: Server) -> None:
    async def work() -> list[bool]:
        one, two = await StateStore.open(server.url, prefix()), await StateStore.open(server.url, prefix())
        now = int(time.time() * 1000)
        out = []
        for store in (one, two):
            a = await store.rate_check(
                ACTION, "link-0041", now_ms=now, window_ms=60_000, largest=1, reserve=True
            )
            out.append(a.allowed)
        await one.close()
        await two.close()
        return out

    assert asyncio.run(work()) == [True, True]


def test_prefixes_and_keys_keep_their_form() -> None:
    for bad in ("u6g:tx-1:", "tx-1:tx-1-a:", "u6g:TX:tx-1-a:", "u6g:tx-1:tx-1-a"):
        with pytest.raises(ValueError):
            StateStore(None, bad)  # type: ignore[arg-type]
    store = StateStore(None, "u6g:tx-1:tx-1-link-assurance-i-0042:")  # type: ignore[arg-type]
    assert (
        store.key("rate", ACTION, "link-0041")
        == f"u6g:tx-1:tx-1-link-assurance-i-0042:rate:{ACTION}:link-0041"
    )
    with pytest.raises(ValueError):
        store.key("rate", "a:b")


def test_every_script_of_annex_f8_is_packaged() -> None:
    for name in SCRIPTS:
        assert script(name).startswith(f"-- u6g/state/scripts/{name}.lua")
