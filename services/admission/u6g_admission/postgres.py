"""Admission's records on the AI/ML domain's PostgreSQL (u6g_admission.records; specification Section 16.1;
decision log 2026-12-13: asyncpg), through the pool of the registry's store on the same database: the requests
taken, each with the time it was first taken, and their records as they stand, in two tables start creates
where the database lacks them. A request is taken once: the first of the processes that take one identity at
once keeps it, and the others are answered with it."""

import json
from collections.abc import Sequence

from u6g.generated.admission.instantiation_record_schema import InstantiationRecord
from u6g.generated.admission.instantiation_request_schema import InstantiationRequest
from u6g_registry.postgres import PostgresStore

TABLES: Sequence[str] = (
    """CREATE TABLE IF NOT EXISTS admission_requests (
        id TEXT PRIMARY KEY,
        request JSONB NOT NULL,
        taken BIGINT NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS admission_records (
        id TEXT PRIMARY KEY,
        record JSONB NOT NULL
    )""",
)
"""The records' tables, created where the database lacks them."""


def _document(model: InstantiationRequest | InstantiationRecord) -> str:
    return json.dumps(model.model_dump(mode="json", by_alias=True, exclude_none=True))


class PostgresRecords:
    """Admission's records on PostgreSQL, through the started store's pool."""

    def __init__(self, store: PostgresStore) -> None:
        self.store = store

    async def start(self) -> None:
        """Creates the tables the database lacks; the store is started first."""
        async with self.store.pool.acquire() as connection, connection.transaction():
            for statement in TABLES:
                await connection.execute(statement)

    async def take(self, request: InstantiationRequest, at: int) -> tuple[InstantiationRequest, int]:
        async with self.store.pool.acquire() as connection, connection.transaction():
            await connection.execute(
                """INSERT INTO admission_requests (id, request, taken) VALUES ($1, $2::jsonb, $3)
                ON CONFLICT (id) DO NOTHING""",
                request.id,
                _document(request),
                at,
            )
            row = await connection.fetchrow(
                "SELECT request::text AS request, taken FROM admission_requests WHERE id = $1", request.id
            )
        return InstantiationRequest.model_validate(json.loads(row["request"])), int(row["taken"])

    async def request(self, request_id: str) -> InstantiationRequest | None:
        found = await self.store.pool.fetchval(
            "SELECT request::text FROM admission_requests WHERE id = $1", request_id
        )
        return None if found is None else InstantiationRequest.model_validate(json.loads(found))

    async def keep(self, record: InstantiationRecord) -> None:
        await self.store.pool.execute(
            """INSERT INTO admission_records (id, record) VALUES ($1, $2::jsonb)
            ON CONFLICT (id) DO UPDATE SET record = EXCLUDED.record""",
            record.id,
            _document(record),
        )

    async def record(self, request_id: str) -> InstantiationRecord | None:
        found = await self.store.pool.fetchval(
            "SELECT record::text FROM admission_records WHERE id = $1", request_id
        )
        return None if found is None else InstantiationRecord.model_validate(json.loads(found))


__all__ = ["TABLES", "PostgresRecords"]
