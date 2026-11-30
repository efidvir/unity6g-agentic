"""The runtime's copy of the agent's authority, and its lease (guide Sections 3.7 and 10.6, Annex F.3).

The agent host serves the enforced copy of the instance's registry entry on WatchAuthority: the current
snapshot first, then every change. Every cycle reads the latest snapshot from memory, so a demotion or a
suspension applies to the next cycle, and a grant ends at its expiry, measured locally.

The copy is known while the stream holds, and for the lease after the stream is lost. Beyond the lease, on a
snapshot of another generation or instance, or before the first snapshot, the authority is unknown: the
runtime emits no decision and reports AUTHORITY_UNKNOWN once per loss ([FW] 3.4.7 and 3.5.22)."""

import asyncio
import contextlib
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import grpc
import grpc.aio
import yaml
from google.protobuf import json_format, struct_pb2, timestamp_pb2

from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g.common.v1 import common_pb2

AuthorityState = common_pb2.AuthorityState
DECIDING_STATES = frozenset(
    {common_pb2.ADVISORY, common_pb2.CLOSED_LOOP_REDUCED, common_pb2.CLOSED_LOOP_FULL}
)
"""The states in which the Decision Engine emits: recommendations in the advisory state, intents above it."""
CLOSED_LOOP_STATES = frozenset({common_pb2.CLOSED_LOOP_REDUCED, common_pb2.CLOSED_LOOP_FULL})

EventSink = Callable[[authority_pb2.RuntimeEvent], None]


@dataclass(frozen=True)
class AuthorityView:
    """What one cycle reads: the copy with its expired grants removed, or the reason it is unknown."""

    snapshot: authority_pb2.AuthoritySnapshot | None
    unknown: str | None = None

    @property
    def known(self) -> bool:
        return self.unknown is None and self.snapshot is not None

    @property
    def state(self) -> int:
        if self.known and self.snapshot is not None:
            return self.snapshot.state
        return common_pb2.AUTHORITY_STATE_UNSPECIFIED

    @property
    def emits_decisions(self) -> bool:
        return self.known and self.state in DECIDING_STATES

    @property
    def closed_loop(self) -> bool:
        return self.known and self.state in CLOSED_LOOP_STATES

    @property
    def grants(self) -> tuple[common_pb2.Grant, ...]:
        return tuple(self.snapshot.live_grants) if self.known and self.snapshot is not None else ()


def _expired(grant: common_pb2.Grant, now: float) -> bool:
    if not grant.HasField("valid_until"):
        return False
    return bool(grant.valid_until.ToNanoseconds() <= int(now * 1e9))


class AuthorityCopy:
    """The state behind a source of the enforced copy: the latest snapshot, the lease, the transitions."""

    def __init__(
        self,
        *,
        instance: str,
        capability: str,
        generation: int,
        events: EventSink | None,
        clock: Callable[[], float],
        wall: Callable[[], float],
    ) -> None:
        self.instance = instance
        self.capability = capability
        self.generation = generation
        self._events = events
        self._clock = clock
        self._wall = wall
        self._latest: authority_pb2.AuthoritySnapshot | None = None
        self._refused: str | None = None
        self._lost_at: float | None = None
        self._reported = False

    @property
    def version(self) -> int:
        return self._latest.version if self._latest is not None else 0

    def receive(self, snapshot: authority_pb2.AuthoritySnapshot) -> None:
        """A snapshot from the agent host: kept if it is of this instance and generation and not older."""
        self._lost_at = None
        if snapshot.instance != self.instance:
            self._refused = f"a snapshot of the instance {snapshot.instance or '(none)'}"
        elif snapshot.generation != self.generation:
            self._refused = (
                f"a snapshot of generation {snapshot.generation}, the runtime is of {self.generation}"
            )
        elif self._latest is not None and snapshot.version < self._latest.version:
            return
        else:
            self._refused = None
            self._latest = snapshot
        self.view()

    def stream_lost(self) -> None:
        """The stream to the agent host broke or ended; the lease starts now."""
        if self._lost_at is None:
            self._lost_at = self._clock()

    def lease_seconds(self) -> float | None:
        if self._latest is None or not self._latest.HasField("lease"):
            return None
        return self._latest.lease.ToNanoseconds() / 1e9

    def view(self) -> AuthorityView:
        unknown = self._unknown()
        if unknown is not None:
            if self._latest is not None or self._refused is not None:
                self.report(unknown)
            return AuthorityView(snapshot=None, unknown=unknown)
        self._reported = False
        latest = self._latest
        if latest is None:  # excluded by _unknown; kept for the type checker
            return AuthorityView(snapshot=None, unknown="no snapshot of the enforced copy yet")
        live = [g for g in latest.live_grants if not _expired(g, self._wall())]
        if len(live) == len(latest.live_grants):
            return AuthorityView(snapshot=latest)
        current = authority_pb2.AuthoritySnapshot()
        current.CopyFrom(latest)
        del current.live_grants[:]
        current.live_grants.extend(live)
        return AuthorityView(snapshot=current)

    def _unknown(self) -> str | None:
        if self._refused is not None:
            return self._refused
        if self._latest is None:
            return "no snapshot of the enforced copy yet"
        if self._latest.state == common_pb2.AUTHORITY_STATE_UNSPECIFIED:
            return "the copy holds no authority state"
        if self._lost_at is not None:
            lease = self.lease_seconds() or 0.0
            lost_for = self._clock() - self._lost_at
            if lost_for > lease:
                return f"the stream lost for {lost_for:.3f} s, beyond the lease of {lease:.3f} s"
        return None

    def report(self, reason: str) -> None:
        """Report AUTHORITY_UNKNOWN once for each time the copy becomes unknown."""
        if self._reported or self._events is None:
            self._reported = True
            return
        self._reported = True
        at = timestamp_pb2.Timestamp()
        at.FromNanoseconds(int(self._wall() * 1e9))
        detail = struct_pb2.Struct()
        detail.update({"reason": reason})
        self._events(
            authority_pb2.RuntimeEvent(
                instance=self.instance,
                generation=self.generation,
                capability=self.capability,
                kind=authority_pb2.RuntimeEvent.AUTHORITY_UNKNOWN,
                at=at,
                detail=detail,
            )
        )


class AuthorityClient:
    """WatchAuthority on the agent host, held open and reopened, with the copy and its lease in memory."""

    def __init__(
        self,
        target: str,
        *,
        instance: str,
        capability: str,
        generation: int,
        events: EventSink | None = None,
        clock: Callable[[], float] = time.monotonic,
        wall: Callable[[], float] = time.time,
        retry: tuple[float, float] = (0.05, 2.0),
        credentials: grpc.ChannelCredentials | None = None,
    ) -> None:
        self._copy = AuthorityCopy(
            instance=instance,
            capability=capability,
            generation=generation,
            events=events,
            clock=clock,
            wall=wall,
        )
        self._target = target
        self._credentials = credentials
        self._retry = retry
        self._stopping = asyncio.Event()
        self._lease_check: asyncio.TimerHandle | None = None
        self.requests: list[authority_pb2.WatchRequest] = []

    def snapshot(self) -> AuthorityView:
        """The copy as the current cycle reads it."""
        return self._copy.view()

    async def run(self) -> None:
        """Watch until stopped: reconnect after every loss, with a doubling delay up to the retry ceiling."""
        delay, ceiling = self._retry
        while not self._stopping.is_set():
            received = await self._watch_once()
            self._lost()
            if received:
                delay = self._retry[0]
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stopping.wait(), delay)
            delay = min(delay * 2, ceiling)

    async def stop(self) -> None:
        self._stopping.set()
        if self._lease_check is not None:
            self._lease_check.cancel()

    async def _watch_once(self) -> bool:
        channel = (
            grpc.aio.secure_channel(self._target, self._credentials)
            if self._credentials is not None
            else grpc.aio.insecure_channel(self._target)
        )
        received = False
        request = authority_pb2.WatchRequest(
            instance=self._copy.instance,
            capability=self._copy.capability,
            generation=self._copy.generation,
            known_version=self._copy.version,
        )
        self.requests.append(request)
        try:
            stub = authority_pb2_grpc.AuthorityServiceStub(channel)
            call = stub.WatchAuthority(request)
            stopping = asyncio.ensure_future(self._stopping.wait())
            try:
                while True:
                    read = asyncio.ensure_future(call.read())
                    done, _ = await asyncio.wait({read, stopping}, return_when=asyncio.FIRST_COMPLETED)
                    if stopping in done:
                        read.cancel()
                        call.cancel()
                        break
                    message = read.result()
                    if message is grpc.aio.EOF:
                        break
                    if isinstance(message, authority_pb2.AuthoritySnapshot):
                        received = True
                        self._copy.receive(message)
            finally:
                stopping.cancel()
        except grpc.aio.AioRpcError:
            pass
        finally:
            await channel.close()
        return received

    def _lost(self) -> None:
        self._copy.stream_lost()
        lease = self._copy.lease_seconds()
        if lease is not None and not self._stopping.is_set():
            loop = asyncio.get_running_loop()
            if self._lease_check is not None:
                self._lease_check.cancel()
            self._lease_check = loop.call_later(lease + 0.001, self._copy.view)


class FileAuthority:
    """The enforced copy read from a file, while no agent host serves it (STATE.md, work item 1.3).

    The file holds an AuthoritySnapshot in its JSON or YAML form and is read again whenever it changes. It
    carries no lease: the copy stands while the file stands, and is unknown while the file is missing or
    unreadable, or holds another instance or generation."""

    def __init__(
        self,
        path: Path,
        *,
        instance: str,
        capability: str,
        generation: int,
        events: EventSink | None = None,
        wall: Callable[[], float] = time.time,
    ) -> None:
        self._path = path
        self._copy = AuthorityCopy(
            instance=instance,
            capability=capability,
            generation=generation,
            events=events,
            clock=time.monotonic,
            wall=wall,
        )
        self._read: tuple[int, int] | None = None
        self._broken: str | None = None

    def snapshot(self) -> AuthorityView:
        try:
            stat = self._path.stat()
        except OSError as err:
            return self._unknown(f"no copy at {self._path}: {err.strerror}")
        stamp = (stat.st_mtime_ns, stat.st_size)
        if stamp != self._read:
            self._read = stamp
            try:
                data: Any = yaml.safe_load(self._path.read_text())
                snapshot = json_format.ParseDict(data, authority_pb2.AuthoritySnapshot())
            except (OSError, yaml.YAMLError, json_format.ParseError, TypeError) as err:
                self._broken = f"the copy at {self._path} is unreadable: {err}"
            else:
                self._broken = None
                self._copy.receive(snapshot)
        if self._broken is not None:
            return self._unknown(self._broken)
        return self._copy.view()

    def _unknown(self, reason: str) -> AuthorityView:
        self._copy.report(reason)
        return AuthorityView(snapshot=None, unknown=reason)
