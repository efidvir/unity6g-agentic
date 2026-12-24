"""The runtime's view of the bindings the agent host realized for its capability (decision of 2026-12-13;
Annex A.4).

The agent host serves them on WatchBindings: the current set first, then every change, each binding with its
kind, its endpoint or stream, the workload identity of the capability at its other end and the producing end's
generation its binding record holds (u6g_agenthost.realized). The runtime holds the latest set the agent host
sent, for the stream lost too: a binding stays as the agent host realized it until a later set changes it. A
set of another instance, generation or capability is no set of the runtime's and changes nothing; a binding of
a kind the runtime does not know, or without its record's generation, is left out of the set, with a warning.
Each set the runtime takes moves its binding records forward, and the runtime refreshes them on
GetBindings, which answers the current set alone, before it takes a message of a newer generation than a
record holds ([FW] 3.11; u6g.runtime.records).

Each set that differs from the one held goes to the process (sets()), which hands it to its binding layer; the
bindings its configuration names that the set lacks keep it from being ready (u6g.process). The set's version
increases with every binding realized, the first time or again; the set the agent host sends first on each
watch is its current one, which the runtime takes whatever its version, so a set shrunk at termination, or
numbered again after every Binding of the instance went, reaches it too."""

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass

import grpc
import grpc.aio

from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g.identity import Credentials, channel_of
from u6g.runtime.records import BindingRecords

logger = logging.getLogger(__name__)

KINDS = {
    authority_pb2.RealizedBinding.LOCAL: "local",
    authority_pb2.RealizedBinding.DIRECT: "direct",
    authority_pb2.RealizedBinding.DATA_CONTINUUM: "dataContinuum",
}
"""The kinds of binding, as the Binding resource names them (Annex A.4)."""


@dataclass(frozen=True)
class RealizedBinding:
    """One binding as the runtime opens it: a local binding's socket or a direct one's endpoint, or the stream
    of one over the Data Continuum, and the workload identity of the capability at its other end."""

    binding: str
    flow: str
    kind: str
    endpoint: str | None
    stream: str | None
    peer: str


@dataclass(frozen=True)
class RealizedSet:
    """The capability's bindings realized so far, by name, their version, and the producing end's generation
    the record of each holds ([FW] 3.11)."""

    version: int
    bindings: Mapping[str, RealizedBinding]
    generations: Mapping[str, int]

    @classmethod
    def of(cls, message: authority_pb2.RealizedBindings) -> "RealizedSet":
        found = {}
        generations = {}
        for binding in message.bindings:
            kind = KINDS.get(binding.kind)
            if kind is None:
                logger.warning(
                    "the binding %s is of a kind %d the runtime does not know", binding.binding, binding.kind
                )
                continue
            if binding.generation == 0:
                logger.warning("the binding %s comes without its record's generation", binding.binding)
                continue
            where = binding.WhichOneof("realized")
            found[binding.binding] = RealizedBinding(
                binding=binding.binding,
                flow=binding.flow,
                kind=kind,
                endpoint=binding.endpoint if where == "endpoint" else None,
                stream=binding.stream if where == "stream" else None,
                peer=binding.peer,
            )
            generations[binding.binding] = binding.generation
        return cls(version=message.version, bindings=found, generations=generations)

    def lacks(self, names: list[str]) -> list[str]:
        """The names given that the set does not hold, in their order."""
        return [name for name in names if name not in self.bindings]


class BindingsClient:
    """WatchBindings on the agent host, held open and opened again, with the latest set in memory; each set
    taken moves the binding records given forward."""

    def __init__(
        self,
        target: str,
        *,
        instance: str,
        capability: str,
        generation: int,
        retry: tuple[float, float] = (0.05, 2.0),
        refresh_s: float = 2.0,
        records: BindingRecords | None = None,
        credentials: Credentials | grpc.ChannelCredentials | None = None,
    ) -> None:
        self.instance = instance
        self.capability = capability
        self.generation = generation
        self._target = target
        self._credentials = credentials
        self._retry = retry
        self._refresh_s = refresh_s
        self._records = records
        self._latest: RealizedSet | None = None
        self._changes = 0
        self._changed = asyncio.Condition()
        self._stopping = asyncio.Event()
        self.requests: list[authority_pb2.WatchBindingsRequest] = []

    def current(self) -> RealizedSet | None:
        """The latest set the agent host sent; None before the first."""
        return self._latest

    async def sets(self) -> AsyncIterator[RealizedSet]:
        """Each set that changed what the runtime holds, the latest where several came meanwhile, from the one
        held now; ends once the client stops."""
        seen = 0
        while True:
            async with self._changed:
                while self._changes == seen and not self._stopping.is_set():
                    await self._changed.wait()
                if self._stopping.is_set():
                    return
                seen, found = self._changes, self._latest
            if found is not None:
                yield found

    async def run(self) -> None:
        """Watch until stopped: watch again after every loss, with a doubling delay up to the retry
        ceiling."""
        first, ceiling = self._retry
        delay = first
        while not self._stopping.is_set():
            received = await self._watch_once()
            if received:
                delay = first
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stopping.wait(), delay)
            delay = min(delay * 2, ceiling)

    async def refresh(self) -> RealizedSet | None:
        """The current set, asked of the agent host on GetBindings within refresh_s and taken as a set the
        watch sent; None where the agent host did not answer it."""
        channel = channel_of(self._target, self._credentials)
        request = self._request()
        try:
            stub = authority_pb2_grpc.AuthorityServiceStub(channel)
            message = await stub.GetBindings(request, timeout=self._refresh_s)
        except grpc.aio.AioRpcError as err:
            logger.warning("the refresh of the bindings: %s %s", err.code().name, err.details())
            return None
        finally:
            await channel.close()
        await self.receive(message)
        return self._latest

    async def stop(self) -> None:
        self._stopping.set()
        async with self._changed:
            self._changed.notify_all()

    async def receive(self, message: authority_pb2.RealizedBindings) -> bool:
        """A set from the agent host: taken where it is the runtime's and differs from the one held; whether
        it was taken."""
        if (message.instance, message.generation, message.capability) != (
            self.instance,
            self.generation,
            self.capability,
        ):
            logger.warning(
                "a set of the bindings of %s generation %d, %s, is not this runtime's",
                message.instance,
                message.generation,
                message.capability,
            )
            return False
        found = RealizedSet.of(message)
        if self._records is not None:
            self._records.take(found.generations)
        if found == self._latest:
            return False
        async with self._changed:
            self._latest = found
            self._changes += 1
            self._changed.notify_all()
        return True

    async def _watch_once(self) -> bool:
        channel = channel_of(self._target, self._credentials)
        received = False
        request = self._request()
        try:
            call = authority_pb2_grpc.AuthorityServiceStub(channel).WatchBindings(request)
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
                    if isinstance(message, authority_pb2.RealizedBindings):
                        received = True
                        await self.receive(message)
            finally:
                stopping.cancel()
        except grpc.aio.AioRpcError as err:
            logger.info("the watch of the bindings: %s %s", err.code().name, err.details())
        finally:
            await channel.close()
        return received

    def _request(self) -> authority_pb2.WatchBindingsRequest:
        request = authority_pb2.WatchBindingsRequest(
            instance=self.instance, capability=self.capability, generation=self.generation
        )
        self.requests.append(request)
        return request


__all__ = ["KINDS", "BindingsClient", "RealizedBinding", "RealizedSet"]
