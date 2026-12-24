"""Admission's records (u6g_admission.records), the ones in the process and the ones on PostgreSQL
(u6g_admission.postgres; Section 16.1; decision log 2026-12-13), held to one contract.

- A request is taken once under its identity, with the time it was first taken: a request taken again, of the
  same content or of other content, is answered with the one held and its time; identities are apart.
- A record kept replaces the one kept; an identity without a request or a record has none.
- On PostgreSQL alone: what is kept outlives the pool that wrote it, beside the registry's store on the same
  database, and takes of one identity made at once across two pools keep one request with one time (Section
  16.1)."""

import asyncio
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from postgres_server import Server, running
from test_admission import request_of
from u6g.generated.admission.instantiation_record_schema import InstantiationRecord
from u6g_admission.postgres import PostgresRecords
from u6g_admission.records import MemoryRecords, Records
from u6g_registry.postgres import PostgresStore


@pytest.fixture(scope="module")
def database() -> Iterator[Server]:
    with running() as server:
        yield server


def record_of(state: str, request_id: str = "req-0042", **changes: Any) -> InstantiationRecord:
    found: dict[str, Any] = {
        "id": request_id,
        "instance": "tx-1/example.link-assurance/req-0042-1c0e1d2a",
        "generation": 1,
        "state": state,
        "steps": [],
        "diagnosis": [],
    }
    return InstantiationRecord.model_validate(found | changes)


@asynccontextmanager
async def records_of(kind: str, database: Server | None, *, empty: bool = True) -> AsyncIterator[Records]:
    if kind == "memory":
        yield MemoryRecords()
        return
    assert database is not None
    store = PostgresStore(database.dsn)
    await store.start()
    records = PostgresRecords(store)
    await records.start()
    try:
        if empty:
            async with store.pool.acquire() as connection:
                await connection.execute("TRUNCATE admission_requests, admission_records")
        yield records
    finally:
        await store.stop()


@pytest.fixture(params=["memory", "postgres"])
def kind(request: pytest.FixtureRequest) -> str:
    return str(request.param)


def server_for(kind: str, request: pytest.FixtureRequest) -> Server | None:
    return request.getfixturevalue("database") if kind == "postgres" else None


def test_a_request_is_taken_once_under_its_identity_with_the_time_it_was_first_taken(
    kind: str, request: pytest.FixtureRequest
) -> None:
    async def scenario() -> None:
        async with records_of(kind, server_for(kind, request)) as records:
            asked = request_of()
            assert await records.request(asked.id) is None
            assert await records.take(asked, 100) == (asked, 100)
            assert await records.take(asked, 200) == (asked, 100)
            assert await records.take(request_of(tier="gold"), 300) == (asked, 100)
            assert await records.request(asked.id) == asked
            other = request_of(id="req-0043", tier="gold")
            assert await records.take(other, 400) == (other, 400)
            assert await records.request("req-0043") == other and await records.request("req-0099") is None

    asyncio.run(scenario())


def test_a_record_kept_replaces_the_one_kept(kind: str, request: pytest.FixtureRequest) -> None:
    async def scenario() -> None:
        async with records_of(kind, server_for(kind, request)) as records:
            assert await records.record("req-0042") is None
            await records.keep(record_of("inProgress"))
            assert await records.record("req-0042") == record_of("inProgress")
            admitted = record_of("admitted", ceiling="closedLoopFull")
            await records.keep(admitted)
            await records.keep(record_of("inProgress", "req-0043"))
            assert await records.record("req-0042") == admitted
            assert await records.record("req-0043") == record_of("inProgress", "req-0043")

    asyncio.run(scenario())


def test_on_postgresql_what_is_kept_outlives_the_pool_that_wrote_it(database: Server) -> None:
    async def scenario() -> tuple[Any, Any, Any]:
        async with records_of("postgres", database) as first:
            await first.take(request_of(), 100)
            await first.keep(record_of("refused"))
        async with records_of("postgres", database, empty=False) as second:
            return (
                await second.request("req-0042"),
                await second.record("req-0042"),
                await second.take(request_of(), 500),
            )

    held, kept, again = asyncio.run(scenario())
    assert held == request_of() and kept == record_of("refused") and again == (request_of(), 100)


@pytest.mark.property
@settings(max_examples=8, deadline=None)
@given(tiers=st.lists(st.sampled_from(["standard", "premium", "gold"]), min_size=2, max_size=12))
def test_16_1_takes_of_one_identity_made_at_once_across_pools_keep_one_request_with_one_time(
    database: Server, tiers: list[str]
) -> None:
    """Section 16.1: a request's identity makes it idempotent; the takes of one identity made at once by two
    processes sharing the database are each answered with one request, the first kept, and one time."""

    async def scenario() -> tuple[list[Any], Any]:
        async with (
            records_of("postgres", database) as first,
            records_of("postgres", database, empty=False) as other,
        ):
            both = [first, other]
            answers = await asyncio.gather(
                *(both[n % 2].take(request_of(tier=tier), 100 + n) for n, tier in enumerate(tiers))
            )
            return list(answers), await first.request("req-0042")

    answers, held = asyncio.run(scenario())
    assert held is not None and all(answer == answers[0] for answer in answers)
    assert answers[0][0] == held and answers[0][0].tier in tiers and 100 <= answers[0][1] < 100 + len(tiers)
