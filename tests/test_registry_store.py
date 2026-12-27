"""Item 1.12: the registry's stores (u6g_registry.store), the one in the process and the one on PostgreSQL
(u6g_registry.postgres; Section 16.2; decision log 2026-12-13), held to one contract.

- An entry is admitted at a generation above the one held, with the transition that admitted it; the same or
  an earlier generation is refused, writing nothing; each generation keeps an entry of its own, the earlier
  beside the later ([FW] 9.6.1), and the entries are each instance's.
- A change of a generation writes its entry, its transition and its record at once, the other generations'
  entries left as they are; a change refused writes nothing, and one of a generation the registry does not
  hold, or that writes another entry, is refused.
- The outbox keeps its records in the order they were written until each is marked published, by its
  instance, generation and seq, a mark again no error; the history keeps every transition of every generation
  as written.
- On PostgreSQL alone: what is written outlives the pool that wrote it; the changes of one instance made at
  once across two pools follow one another, each record with its own seq, and admissions made at once keep
  the instance's latest generation (Section 16.2)."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from postgres_server import Server, running
from test_lifecycle import MOMENT
from test_registry import ENTRY, INSTANCE
from u6g.generated.registry.authority_transition_schema import AuthorityTransition
from u6g.generated.registry.registry_entry_schema import RegistryEntry
from u6g_registry.memory import MemoryStore
from u6g_registry.postgres import PostgresStore
from u6g_registry.store import RegistryRefused, Store, Written


@pytest.fixture(scope="module")
def database() -> Iterator[Server]:
    with running() as server:
        yield server


def transition(
    to: str, *, generation: int = 4, record: int | None = None, start: str = "admittedNotActive"
) -> AuthorityTransition:
    found: dict[str, Any] = {
        "instance": INSTANCE,
        "generation": generation,
        "from": start,
        "to": to,
        "cause": "a test",
        "evidence": {},
        "decider": "evaluation",
        "at": MOMENT,
    }
    if record is not None:
        found["record"] = record
    return AuthorityTransition.model_validate(found)


def raise_to(to: str) -> Callable[[RegistryEntry], Written]:
    """A change that raises the entry to a state, issuing the record of the next seq."""

    def change(entry: RegistryEntry) -> Written:
        seq = entry.seq + 1
        changed = entry.model_copy(update={"state": to, "seq": seq})
        record = {"seq": seq, "to": to, "instance": entry.instance, "gen": entry.generation}
        return Written(
            changed, transition(to, generation=entry.generation, record=seq, start=entry.state), record
        )

    return change


def refused(entry: RegistryEntry) -> Written:
    raise RegistryRefused(["the test refuses it"])


Opened = Callable[[], Awaitable[Store]]


@asynccontextmanager
async def store_of(kind: str, database: Server | None) -> AsyncIterator[Store]:
    if kind == "memory":
        yield MemoryStore()
        return
    assert database is not None
    store = PostgresStore(database.dsn)
    await store.start()
    try:
        async with store.pool.acquire() as connection:
            await connection.execute("TRUNCATE registry_entries, registry_history, registry_outbox")
        yield store
    finally:
        await store.stop()


@pytest.fixture(params=["memory", "postgres"])
def kind(request: pytest.FixtureRequest) -> str:
    return str(request.param)


def server_for(kind: str, request: pytest.FixtureRequest) -> Server | None:
    return request.getfixturevalue("database") if kind == "postgres" else None


def test_an_entry_is_admitted_above_the_generation_held_and_refused_otherwise(
    kind: str, request: pytest.FixtureRequest
) -> None:
    async def scenario() -> None:
        async with store_of(kind, server_for(kind, request)) as store:
            assert await store.entry(INSTANCE) is None and await store.entries() == []
            await store.admit(ENTRY, transition("admittedNotActive"))
            assert await store.entry(INSTANCE) == ENTRY
            for generation in (4, 3):
                with pytest.raises(RegistryRefused, match=f"holds {INSTANCE} at generation 4 already"):
                    await store.admit(
                        ENTRY.model_copy(update={"generation": generation}), transition("advisory")
                    )
            later = ENTRY.model_copy(update={"generation": 5})
            await store.admit(later, transition("admittedNotActive", generation=5))
            assert await store.entries() == [ENTRY, later] == await store.entries(INSTANCE)
            assert await store.entry(INSTANCE) == later and await store.entry(INSTANCE, 4) == ENTRY
            assert await store.entry(INSTANCE, 3) is None
            assert [t.generation for t in await store.history(INSTANCE)] == [4, 5]
            other = ENTRY.model_copy(update={"instance": f"{INSTANCE}0"})
            await store.admit(other, transition("admittedNotActive"))
            assert await store.entries() == [ENTRY, later, other]
            assert await store.entry(other.instance) == other and await store.entries(other.instance) == [
                other
            ]

    asyncio.run(scenario())


def test_a_change_writes_the_entry_its_transition_and_its_record_at_once(
    kind: str, request: pytest.FixtureRequest
) -> None:
    async def scenario() -> None:
        async with store_of(kind, server_for(kind, request)) as store:
            with pytest.raises(RegistryRefused, match=f"holds no generation 4 of {INSTANCE}"):
                await store.change(INSTANCE, 4, raise_to("advisory"))
            await store.admit(ENTRY, transition("admittedNotActive"))
            written = await store.change(INSTANCE, 4, raise_to("advisory"))
            assert written.entry.state == "advisory" and written.entry.seq == 1
            with pytest.raises(RegistryRefused, match="the test refuses it"):
                await store.change(INSTANCE, 4, refused)
            await store.change(INSTANCE, 4, raise_to("closedLoopReduced"))
            held = await store.entry(INSTANCE)
            assert held is not None and (held.state, held.seq) == ("closedLoopReduced", 2)
            history = await store.history(INSTANCE)
            assert [(t.from_, t.to, t.record) for t in history] == [
                ("admittedNotActive", "admittedNotActive", None),
                ("admittedNotActive", "advisory", 1),
                ("advisory", "closedLoopReduced", 2),
            ]
            pending = await store.pending()
            assert [(p.instance, p.generation, p.domain, p.seq) for p in pending] == [
                (INSTANCE, 4, ENTRY.domain, 1),
                (INSTANCE, 4, ENTRY.domain, 2),
            ]
            assert pending[1].claims == {"seq": 2, "to": "closedLoopReduced", "instance": INSTANCE, "gen": 4}
            await store.admit(
                ENTRY.model_copy(update={"generation": 5}), transition("admittedNotActive", generation=5)
            )
            await store.change(INSTANCE, 5, raise_to("advisory"))
            await store.change(INSTANCE, 4, raise_to("advisory"))  # the incumbent's entry, beside
            replacement, incumbent = await store.entry(INSTANCE, 5), await store.entry(INSTANCE, 4)
            assert replacement is not None and (replacement.state, replacement.seq) == ("advisory", 1)
            assert incumbent is not None and (incumbent.state, incumbent.seq) == ("advisory", 3)
            with pytest.raises(RegistryRefused, match="writes another entry"):
                await store.change(
                    INSTANCE, 4, lambda e: raise_to("advisory")(e.model_copy(update={"generation": 5}))
                )
            await store.published(INSTANCE, 5, 1)  # the record of seq 1 of generation 5, and that one alone
            assert [(p.generation, p.seq) for p in await store.pending()] == [(4, 1), (4, 2), (4, 3)]
            await store.published(INSTANCE, 4, 1)
            await store.published(INSTANCE, 4, 1)
            assert [(p.generation, p.seq) for p in await store.pending()] == [(4, 2), (4, 3)]

    asyncio.run(scenario())


def test_on_postgresql_what_is_written_outlives_the_pool_that_wrote_it(database: Server) -> None:
    async def scenario() -> tuple[RegistryEntry | None, list[int]]:
        async with store_of("postgres", database) as first:
            await first.admit(ENTRY, transition("admittedNotActive"))
            await first.change(INSTANCE, 4, raise_to("advisory"))
        second = PostgresStore(database.dsn)
        await second.start()
        try:
            return await second.entry(INSTANCE), [p.seq for p in await second.pending()]
        finally:
            await second.stop()

    held, pending = asyncio.run(scenario())
    assert held is not None and held.state == "advisory" and pending == [1]


@pytest.mark.property
@settings(max_examples=8, deadline=None)
@given(changes=st.integers(min_value=2, max_value=12))
def test_16_2_changes_of_one_instance_made_at_once_across_pools_follow_one_another(
    database: Server, changes: int
) -> None:
    """Section 16.2: the registry's records of an instance follow the order of their seq; changes made at once
    by two processes sharing the database follow one another, each written whole, each record its own seq."""

    async def scenario() -> tuple[RegistryEntry | None, list[int], int]:
        async with store_of("postgres", database) as first:
            other = PostgresStore(database.dsn)
            await other.start()
            try:
                await first.admit(ENTRY, transition("admittedNotActive"))
                stores = [first, other]
                await asyncio.gather(
                    *(
                        stores[n % 2].change(INSTANCE, 4, raise_to(("advisory", "monitoringOnly")[n % 2]))
                        for n in range(changes)
                    )
                )
                held = await first.entry(INSTANCE)
                return held, [p.seq for p in await first.pending()], len(await first.history(INSTANCE))
            finally:
                await other.stop()

    held, seqs, transitions = asyncio.run(scenario())
    assert held is not None and held.seq == changes
    assert seqs == list(range(1, changes + 1)) and transitions == changes + 1


@pytest.mark.property
@settings(max_examples=8, deadline=None)
@given(generations=st.permutations(range(5, 17)))
def test_16_2_admissions_of_one_instance_made_at_once_across_pools_keep_its_latest_generation(
    database: Server, generations: list[int]
) -> None:
    """Section 16.2: an instance's entry holds its latest generation; admissions made at once by two processes
    sharing the database follow one another, each written whole above the generation held, or refused."""

    async def scenario() -> tuple[RegistryEntry | None, list[int], list[int], int]:
        async with store_of("postgres", database) as first:
            other = PostgresStore(database.dsn)
            await other.start()
            stores = [first, other]

            async def admit(n: int, generation: int) -> bool:
                entry = ENTRY.model_copy(update={"generation": generation})
                try:
                    await stores[n % 2].admit(entry, transition("admittedNotActive", generation=generation))
                except RegistryRefused:
                    return False
                return True

            try:
                taken = await asyncio.gather(*(admit(n, g) for n, g in enumerate(generations)))
                held = await first.entry(INSTANCE)
                kept = [e.generation for e in await first.entries(INSTANCE)]
                return held, [t.generation for t in await first.history(INSTANCE)], kept, sum(taken)
            finally:
                await other.stop()

    held, history, kept, admitted = asyncio.run(scenario())
    assert held is not None and held.generation == max(generations)
    assert history == sorted(set(history)) == kept and len(history) == admitted
