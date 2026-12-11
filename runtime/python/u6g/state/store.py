"""The state store layer (guide Sections 3.5 and 7.4, Annex F.8): the runtime's safety state in Valkey,
spoken to through the Redis protocol.

Every key lives under the instance's prefix, u6g:<domain>:<instance resource name>:, so two instances share
nothing. Every check and its update run as one of the Lua scripts of Annex F.8, loaded when the store opens
and called by their digest, so that a check and its update cannot interleave across replicas. The state
survives restarts of the runtime and of the store, which keeps an append-only file: the limits an instance
reached hold for its next generation, which records its number in each record it writes."""

import re
import uuid
from dataclasses import dataclass
from importlib import resources
from typing import Any

from valkey.asyncio import Valkey
from valkey.exceptions import ConnectionError as ValkeyConnectionError
from valkey.exceptions import NoScriptError
from valkey.exceptions import TimeoutError as ValkeyTimeoutError

SCRIPTS = (
    "rate_check",
    "budget_take",
    "cooldown_check",
    "txq_claim",
    "txq_release",
    "seen_once",
    "logic_put",
)
_PREFIX = re.compile(r"^u6g:[a-z0-9]+(?:-[a-z0-9]+)*:[a-z0-9]+(?:-[a-z0-9]+)*:$")


class StoreUnavailable(Exception):
    """The state store cannot be reached. A runtime that cannot read its counters cannot enforce them, so the
    emission of decisions stops until the store answers again (guide Section 3.5). The call is not repeated: a
    script whose answer was lost may have run, and a repeat could turn a first delivery into a repeat."""


@dataclass(frozen=True)
class Allowance:
    """The answer of a sliding-window limit: allowed or not, with the count the window held."""

    allowed: bool
    count: int


@dataclass(frozen=True)
class Cooldown:
    """The answer of the cooldown and the reversal hold: allowed, or the time from which an execution is."""

    allowed: bool
    from_ms: int


@dataclass(frozen=True)
class Claim:
    """The answer of the queue of a target: the claimed intent, or the transaction that holds the target."""

    claimed: bool
    intent: str | None = None
    holder: str | None = None


def script(name: str) -> str:
    return resources.files("u6g.state").joinpath("scripts", f"{name}.lua").read_text()


class StateStore:
    """The key space of one instance in the state store."""

    def __init__(self, client: Valkey, prefix: str) -> None:
        if not _PREFIX.match(prefix):
            raise ValueError(f"not a prefix of Annex F.8: {prefix!r}")
        self._client: Any = client  # the client's own annotations of awaitables are loose
        self.prefix = prefix
        self._digests: dict[str, str] = {}

    @classmethod
    async def open(cls, url: str, prefix: str) -> "StateStore":
        store = cls(Valkey.from_url(url), prefix)
        await store.load()
        return store

    async def load(self) -> None:
        """Loads the scripts; their digests are what every check calls."""
        for name in SCRIPTS:
            self._digests[name] = await self._read("script_load", script(name))

    async def close(self) -> None:
        await self._client.aclose()

    async def ping(self) -> None:
        """Asks the store whether it answers; StoreUnavailable where it does not."""
        await self._read("ping")

    def key(self, *parts: str) -> str:
        for part in parts:
            if not part or ":" in part:
                raise ValueError(f"a part of a key is not empty and holds no colon: {part!r}")
        return self.prefix + ":".join(parts)

    async def _run(self, name: str, keys: list[str], args: list[str | int | bytes]) -> Any:
        try:
            try:
                return await self._client.evalsha(self._digests[name], len(keys), *keys, *args)
            except NoScriptError:
                await self.load()  # the store restarted and lost its script cache; the script did not run
                return await self._client.evalsha(self._digests[name], len(keys), *keys, *args)
        except (ValkeyConnectionError, ValkeyTimeoutError) as err:
            raise StoreUnavailable(str(err)) from err

    async def _read(self, command: str, *args: Any, **options: Any) -> Any:
        try:
            return await getattr(self._client, command)(*args, **options)
        except (ValkeyConnectionError, ValkeyTimeoutError) as err:
            raise StoreUnavailable(str(err)) from err

    # Rate limit per action and target, and the budget of re-decisions

    async def rate_check(
        self, action: str, target: str, *, now_ms: int, window_ms: int, largest: int, reserve: bool
    ) -> Allowance:
        """The egress gate checks without reserving; the Actuator reserves at submission (Section 7.4)."""
        member = f"{now_ms}:{uuid.uuid4().hex}"
        args: list[str | int | bytes] = [now_ms, window_ms, largest, 1 if reserve else 0, member]
        allowed, count = await self._run("rate_check", [self.key("rate", action, target)], args)
        return Allowance(bool(allowed), int(count))

    async def budget_take(self, objective: str, *, now_ms: int, window_ms: int, largest: int) -> Allowance:
        member = f"{now_ms}:{uuid.uuid4().hex}"
        args: list[str | int | bytes] = [now_ms, window_ms, largest, member]
        taken, count = await self._run("budget_take", [self.key("redecide", objective)], args)
        return Allowance(bool(taken), int(count))

    async def budget_count(self, objective: str, *, now_ms: int, window_ms: int) -> int:
        """The re-decisions of an objective within the window, read without taking one: the pre-gate's look
        at the budget (specification Section 11.2). The members the window left are not counted, whether
        or not a take has removed them yet."""
        key = self.key("redecide", objective)
        return int(await self._read("zcount", key, f"({now_ms - window_ms}", "+inf"))

    # Cooldown and reversal hold

    async def cooldown_check(
        self,
        action: str,
        target: str,
        *,
        now_ms: int,
        interval_ms: int,
        hold_ms: int,
        direction: int,
        record: bool,
        value: str,
        generation: int,
    ) -> Cooldown:
        if direction not in (-1, 0, 1):
            raise ValueError("a direction is -1, 0 or 1")
        args: list[str | int | bytes] = [
            now_ms,
            interval_ms,
            hold_ms,
            direction,
            1 if record else 0,
            value,
            generation,
        ]
        allowed, from_ms = await self._run("cooldown_check", [self.key("last", action, target)], args)
        return Cooldown(bool(allowed), int(from_ms))

    async def last(self, action: str, target: str) -> dict[str, str]:
        """The record of the last execution on a target: time, value, direction and generation."""
        record = await self._read("hgetall", self.key("last", action, target))
        return {k.decode(): v.decode() for k, v in record.items()}

    # The queue of each target

    async def txq_push(self, target: str, intent: str) -> str:
        entry = await self._read("xadd", self.key("txq", target), {"intent": intent})
        return entry.decode() if isinstance(entry, bytes) else str(entry)

    async def txq_claim(self, target: str, transaction: str) -> Claim:
        """Claims the head of the target's queue for a transaction, recording the transaction with the claimed
        intent; or answers with the transaction holding the target, or with nothing queued."""
        keys = [self.key("txq", target), self.key("txq", target, "open"), self.key("txn", transaction)]
        claimed, detail = await self._run("txq_claim", keys, [transaction])
        if claimed:
            fields = dict(zip(detail[::2], detail[1::2], strict=True))
            return Claim(True, intent=fields[b"intent"].decode())
        return Claim(False, holder=detail.decode() if isinstance(detail, bytes) else None)

    async def txq_release(self, target: str, transaction: str) -> bool:
        """Releases the target for the transaction that holds it, and removes the transaction's record."""
        keys = [self.key("txq", target, "open"), self.key("txn", transaction)]
        return bool(await self._run("txq_release", keys, [transaction]))

    async def txq_targets(self) -> dict[str, str | None]:
        """The targets with a transaction holding them or an intent queued, each with its holder: where the
        transaction engine resumes after a restart."""
        seen: set[str] = set()
        cursor = 0
        while True:
            cursor, keys = await self._read("scan", cursor, match=f"{self.prefix}txq:*", count=256)
            for key in keys:
                name = key.decode() if isinstance(key, bytes) else str(key)
                seen.add(name[len(self.prefix) + len("txq:") :].split(":", 1)[0])
            if int(cursor) == 0:
                break
        found: dict[str, str | None] = {}
        for target in sorted(seen):
            holder = await self._read("get", self.key("txq", target, "open"))
            if holder is not None:
                found[target] = holder.decode() if isinstance(holder, bytes) else str(holder)
            elif int(await self._read("xlen", self.key("txq", target))) > 0:
                found[target] = None
        return found

    # The record of a transaction (specification Section 12: a restart resumes each open transaction)

    async def txn_get(self, transaction: str) -> dict[str, str]:
        """The record of a transaction: the claimed intent, and the fields the engine wrote at each step."""
        raw = await self._read("hgetall", self.key("txn", transaction))
        return {
            (k.decode() if isinstance(k, bytes) else str(k)): (v.decode() if isinstance(v, bytes) else str(v))
            for k, v in raw.items()
        }

    async def txn_put(self, transaction: str, fields: dict[str, str]) -> None:
        """Writes fields of a transaction's record before the engine acts on them."""
        await self._read("hset", self.key("txn", transaction), mapping=fields)

    # Deliveries, and the logic's own state

    async def seen_once(self, binding: str, message_id: str, *, window_ms: int) -> bool:
        """True for the first delivery of a message within the duplicate window, False for a repeat."""
        return bool(await self._run("seen_once", [self.key("seen", binding, message_id)], [window_ms]))

    async def logic_get(self, capability: str, key: str) -> tuple[bytes | None, int]:
        value, version = await self._read("hmget", self.key("logic", capability, key), ["value", "version"])
        return value, int(version or 0)

    async def logic_put(
        self, capability: str, key: str, value: bytes, expected_version: int
    ) -> tuple[bool, int]:
        """Writes the logic's state at the version it read; False with the stored version on a conflict."""
        written, version = await self._run(
            "logic_put", [self.key("logic", capability, key)], [value, expected_version]
        )
        return bool(written), int(version)
