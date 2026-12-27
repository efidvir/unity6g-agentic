"""The registry's store on the AI/ML domain's PostgreSQL (u6g_registry.store; specification Section 16.2;
decision log 2026-12-13: asyncpg), the store the domain's process keeps its registry in where its
configuration names it.

Each change runs in one transaction, which takes the instance's advisory lock first, so that the changes of
one instance follow one another across the processes that share the database: the entry, its history and the
outbox change together, or none of them. Each generation's entry is kept in its JSON form under the instance
and the generation, the incumbent's beside its replacement's, the history and the outbox in the order they
were written; a record leaves the pending ones once the relay published it. start creates the tables where the
database lacks them; the password comes from the file the domain's secret is placed in at run time, and the
configuration names the file alone."""

import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from u6g.generated.registry.authority_transition_schema import AuthorityTransition
from u6g.generated.registry.registry_entry_schema import RegistryEntry

from u6g_registry.store import Change, Pending, RegistryRefused, Written

TABLES: Sequence[str] = (
    """CREATE TABLE IF NOT EXISTS registry_entries (
        instance TEXT NOT NULL,
        generation BIGINT NOT NULL,
        entry JSONB NOT NULL,
        PRIMARY KEY (instance, generation)
    )""",
    """CREATE TABLE IF NOT EXISTS registry_history (
        id BIGSERIAL PRIMARY KEY,
        instance TEXT NOT NULL,
        transition JSONB NOT NULL
    )""",
    "CREATE INDEX IF NOT EXISTS registry_history_instance ON registry_history (instance, id)",
    """CREATE TABLE IF NOT EXISTS registry_outbox (
        id BIGSERIAL PRIMARY KEY,
        instance TEXT NOT NULL,
        generation BIGINT NOT NULL,
        domain TEXT NOT NULL,
        seq BIGINT NOT NULL,
        claims JSONB NOT NULL,
        published BOOLEAN NOT NULL,
        UNIQUE (instance, generation, seq)
    )""",
    "CREATE INDEX IF NOT EXISTS registry_outbox_pending ON registry_outbox (id) WHERE NOT published",
)
"""The store's tables, created where the database lacks them."""
LOCK = "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"
"""The instance's lock for the length of a transaction."""


def _document(model: RegistryEntry | AuthorityTransition) -> str:
    return json.dumps(model.model_dump(mode="json", by_alias=True, exclude_none=True))


class PostgresStore:
    """The registry's store on PostgreSQL, through a pool of asyncpg's connections."""

    def __init__(self, dsn: str, *, password_file: Path | None = None, pool_size: int = 4) -> None:
        if not dsn:
            raise ValueError("the store names its database")
        self.dsn = dsn
        self.password_file = password_file
        self.pool_size = pool_size
        self._pool: Any = None

    async def start(self) -> None:
        """Opens the pool and creates the tables the database lacks."""
        import asyncpg

        password = self.password_file.read_text().strip() if self.password_file is not None else None
        self._pool = await asyncpg.create_pool(
            self.dsn, password=password, min_size=1, max_size=self.pool_size
        )
        async with self._pool.acquire() as connection, connection.transaction():
            for statement in TABLES:
                await connection.execute(statement)

    async def stop(self) -> None:
        pool, self._pool = self._pool, None
        if pool is not None:
            await pool.close()

    @property
    def pool(self) -> Any:
        if self._pool is None:
            raise RuntimeError("the store is not started")
        return self._pool

    async def admit(self, entry: RegistryEntry, transition: AuthorityTransition) -> None:
        async with self.pool.acquire() as connection, connection.transaction():
            await connection.execute(LOCK, entry.instance)
            held = await connection.fetchval(
                "SELECT max(generation) FROM registry_entries WHERE instance = $1", entry.instance
            )
            if held is not None and held >= entry.generation:
                raise RegistryRefused([f"the registry holds {entry.instance} at generation {held} already"])
            await connection.execute(
                "INSERT INTO registry_entries (instance, generation, entry) VALUES ($1, $2, $3::jsonb)",
                entry.instance,
                entry.generation,
                _document(entry),
            )
            await connection.execute(
                "INSERT INTO registry_history (instance, transition) VALUES ($1, $2::jsonb)",
                entry.instance,
                _document(transition),
            )

    async def entry(self, instance: str, generation: int | None = None) -> RegistryEntry | None:
        if generation is None:
            found = await self.pool.fetchval(
                """SELECT entry::text FROM registry_entries WHERE instance = $1
                ORDER BY generation DESC LIMIT 1""",
                instance,
            )
        else:
            found = await self.pool.fetchval(
                "SELECT entry::text FROM registry_entries WHERE instance = $1 AND generation = $2",
                instance,
                generation,
            )
        return None if found is None else RegistryEntry.model_validate(json.loads(found))

    async def entries(self, instance: str | None = None) -> list[RegistryEntry]:
        if instance is None:
            rows = await self.pool.fetch(
                "SELECT entry::text AS entry FROM registry_entries ORDER BY instance, generation"
            )
        else:
            rows = await self.pool.fetch(
                """SELECT entry::text AS entry FROM registry_entries WHERE instance = $1
                ORDER BY generation""",
                instance,
            )
        return [RegistryEntry.model_validate(json.loads(row["entry"])) for row in rows]

    async def change(self, instance: str, generation: int, change: Change) -> Written:
        async with self.pool.acquire() as connection, connection.transaction():
            await connection.execute(LOCK, instance)
            found = await connection.fetchval(
                "SELECT entry::text FROM registry_entries WHERE instance = $1 AND generation = $2",
                instance,
                generation,
            )
            if found is None:
                raise RegistryRefused([f"the registry holds no generation {generation} of {instance}"])
            written = change(RegistryEntry.model_validate(json.loads(found)))
            entry = written.entry
            if (entry.instance, entry.generation) != (instance, generation):
                raise RegistryRefused(
                    [f"a change of generation {generation} of {instance} writes another entry"]
                )
            await connection.execute(
                """UPDATE registry_entries SET entry = $3::jsonb
                WHERE instance = $1 AND generation = $2""",
                instance,
                generation,
                _document(entry),
            )
            await connection.execute(
                "INSERT INTO registry_history (instance, transition) VALUES ($1, $2::jsonb)",
                instance,
                _document(written.transition),
            )
            if written.record is not None:
                record = dict(written.record)
                await connection.execute(
                    """INSERT INTO registry_outbox (instance, generation, domain, seq, claims, published)
                    VALUES ($1, $2, $3, $4, $5::jsonb, FALSE)""",
                    entry.instance,
                    entry.generation,
                    entry.domain,
                    int(record["seq"]),
                    json.dumps(record),
                )
        return written

    async def history(self, instance: str) -> list[AuthorityTransition]:
        rows = await self.pool.fetch(
            "SELECT transition::text AS transition FROM registry_history WHERE instance = $1 ORDER BY id",
            instance,
        )
        return [AuthorityTransition.model_validate(json.loads(row["transition"])) for row in rows]

    async def pending(self) -> list[Pending]:
        rows = await self.pool.fetch(
            """SELECT instance, generation, domain, seq, claims::text AS claims FROM registry_outbox
            WHERE NOT published ORDER BY id"""
        )
        return [
            Pending(
                row["instance"],
                int(row["generation"]),
                row["domain"],
                int(row["seq"]),
                json.loads(row["claims"]),
            )
            for row in rows
        ]

    async def published(self, instance: str, generation: int, seq: int) -> None:
        await self.pool.execute(
            """UPDATE registry_outbox SET published = TRUE
            WHERE instance = $1 AND generation = $2 AND seq = $3""",
            instance,
            generation,
            seq,
        )


__all__ = ["TABLES", "PostgresStore"]
