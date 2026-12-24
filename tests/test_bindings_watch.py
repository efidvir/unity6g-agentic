"""Item 1.10, the bindings the agent host realized as the runtimes watch them on WatchBindings (decision of
2026-12-13; u6g_agenthost.realized, u6g.authority.bindings; docs/design/runtime-process.md).

- The binding manager gives each realization of a binding a version above every other binding's of the
  instance, whatever their generation.
- Each capability's set holds the bindings of the instance's generation it produces or consumes, from the
  moment their realization is written, each with its kind, its endpoint or stream and the workload identity of
  the capability at its other end, and the highest of their versions.
- Over the AuthorityService: the current set first, then a binding realized again within the generation; the
  watch ends once the agent host holds the generation no more, the runtime keeping its last set; a watch
  without its form is refused with ING-SCHEMA, one of a generation the agent host does not hold with
  GEN-STALE.
- [FW] 8.1.2: whatever the stream loses, the runtime ends with the set the agent host realized last, the sets
  it takes rising in version.
- A process is not ready while the agent host has not realized a binding its configuration names, and is once
  it has, its binding layer following each set.
- [FW] 3.11: GetBindings answers the current set, each binding with the generation its record holds, refused
  as a watch is; the runtime refreshes its records on it, and a process asks it before it takes a message of a
  newer generation than a record holds, discarding one the refreshed record does not hold."""

import asyncio
import contextlib
import shutil
import tempfile
import time
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import grpc
import grpc.aio
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from test_ae_runtime import BASE as AE_BASE
from test_ae_runtime import observation
from test_agenthost import NAME, SITE
from test_copies import INSTANCE, realized, until
from test_realization import GEN, REQUEST, RESOURCE, World, world
from test_runtime_process import (
    Analyst,
    Gateway,
    MemoryBindings,
    Plaintext,
    configured,
    environ,
    logic_serving,
    pinned,
)
from u6g.authority.bindings import BindingsClient, RealizedBinding, RealizedSet
from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g.errors import reason_of
from u6g.process import RuntimeProcess, Systems, read_configuration, read_environment
from u6g.runtime.records import BindingRecords
from u6g_agenthost import objects
from u6g_agenthost.bindings import Manager
from u6g_agenthost.copies import Copies
from u6g_agenthost.demotion import DemotionEngine
from u6g_agenthost.holds import Holds
from u6g_agenthost.realization import realize
from u6g_agenthost.realized import Realized
from u6g_agenthost.record import Record
from u6g_agenthost.service import AuthorityServicer, Events

NAMESPACE = SITE.namespace
Binding = authority_pb2.RealizedBinding


@pytest.fixture
def sockets() -> Iterator[Path]:
    """A directory of a short path, as a socket's path is limited in length."""
    found = Path(tempfile.mkdtemp(prefix="u6g-"))
    try:
        yield found
    finally:
        shutil.rmtree(found)


def identity(capability: str) -> str:
    return NAME.workload_identity(SITE.trust_domain, capability)


async def _saved() -> None:
    return None


def manager(w: World) -> Manager:
    """The binding manager of the reference agent's generation 4, as a realization holds it."""
    return Manager(
        NAME, 4, w.host.site, w.host.platform, w.cluster, w.links, Record.new(NAME, 4, []), _saved, 1.0
    )


async def realize_again(w: World, flow: str, realized_as: dict[str, str]) -> int:
    """The binding of a flow realized again within the generation, as the binding manager writes it."""
    version = await manager(w).next_version()
    await w.cluster.status(
        "Binding",
        NAMESPACE,
        objects.of_generation(NAME, 4, flow),
        {"realized": realized_as, "version": version},
    )
    return version


@asynccontextmanager
async def serving(
    copies: Copies, events: Events | None = None, cuts: list[int] | None = None
) -> AsyncIterator[tuple[str, Realized]]:
    """The agent host's AuthorityService, each watch of the bindings ended after the number of sets cuts
    gives in turn where cuts are given, as a network that loses the stream."""
    async with service(copies, events, cuts) as (target, servicer):
        yield target, servicer.realized


@asynccontextmanager
async def service(
    copies: Copies, events: Events | None = None, cuts: list[int] | None = None
) -> AsyncIterator[tuple[str, "Cutting"]]:
    realized_bindings = Realized(copies.cluster, copies.namespace, SITE.trust_domain)
    servicer = Cutting(copies, events or Events(), realized_bindings, list(cuts or []))
    server = grpc.aio.server()
    authority_pb2_grpc.add_AuthorityServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        yield f"127.0.0.1:{port}", servicer
    finally:
        await server.stop(None)


class Cutting(AuthorityServicer):
    """The AuthorityService, each set it sends kept by capability and version, and each refresh by
    capability and generation."""

    def __init__(self, copies: Copies, events: Events, realized_bindings: Realized, cuts: list[int]) -> None:
        super().__init__(
            copies,
            events,
            DemotionEngine(copies, copies.cluster, copies.namespace, copies.clock),
            Holds(copies.cluster, copies, copies.namespace, copies.clock, asyncio.Lock()),
            realized_bindings,
        )
        self.cuts = cuts
        self.sent: list[tuple[str, int]] = []
        self.fetched: list[tuple[str, int]] = []

    async def GetBindings(
        self, request: authority_pb2.WatchBindingsRequest, context: "grpc.aio.ServicerContext[Any, Any]"
    ) -> authority_pb2.RealizedBindings:
        self.fetched.append((request.capability, request.generation))
        return await super().GetBindings(request, context)

    async def WatchBindings(
        self, request: authority_pb2.WatchBindingsRequest, context: "grpc.aio.ServicerContext[Any, Any]"
    ) -> AsyncIterator[authority_pb2.RealizedBindings]:
        allowed = self.cuts.pop(0) if self.cuts else None
        sent = 0
        async for found in super().WatchBindings(request, context):
            if allowed is not None and sent >= allowed:
                return
            sent += 1
            self.sent.append((found.capability, found.version))
            yield found


@asynccontextmanager
async def following(client: BindingsClient) -> AsyncIterator[list[RealizedSet]]:
    """The client watching, and the sets it takes as it takes them."""
    taken: list[RealizedSet] = []

    async def follow() -> None:
        async for found in client.sets():
            taken.append(found)

    tasks = [asyncio.ensure_future(client.run()), asyncio.ensure_future(follow())]
    try:
        yield taken
    finally:
        await client.stop()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task


def test_the_binding_manager_versions_each_realization_above_the_instance_s_others() -> None:
    """A Binding of the instance's earlier generation, version 9, is left: the realization of generation 4
    versions its four bindings from 10, in the order it binds them."""
    w = world()
    left = objects.binding_resource(
        NAME,
        3,
        NAMESPACE,
        flow="old-links",
        binding="b-0042-88e3ed9f-ms-ae",
        kind="local",
        producer={"capability": "ms"},
        consumer={"capability": "ae"},
        schema={"subject": "transport/contract/link-observation", "version": "2.1.0"},
        delivery="atMostOnce",
        demands={"latencyP99": "PT0.05S"},
    )

    async def scenario() -> int:
        await w.cluster.apply(left)
        await w.cluster.status("Binding", NAMESPACE, left["metadata"]["name"], {"version": 9})
        await realize(w.host, REQUEST)
        return await manager(w).next_version()

    following_version = asyncio.run(scenario())
    found = {
        o["metadata"]["labels"][objects.BINDING]: o["status"]["version"]
        for o in w.cluster.objects.values()
        if o["kind"] == "Binding" and o["metadata"]["labels"][objects.GENERATION] == "4"
    }
    assert found == {
        "b-0042-88e3ed9f-ms-ae": 10,
        "b-0042-88e3ed9f-ae-de": 11,
        "b-0042-88e3ed9f-de-act": 12,
        "b-0042-88e3ed9f-act-de": 13,
    }
    assert following_version == 14


def test_each_capability_s_set_holds_the_bindings_it_produces_or_consumes() -> None:
    w, _ = realized()
    bindings = Realized(w.cluster, NAMESPACE, SITE.trust_domain)

    async def sets() -> dict[str, authority_pb2.RealizedBindings]:
        return {c: await bindings.bindings(INSTANCE, 4, c) for c in ("ms", "ae", "de", "act")}

    found = asyncio.run(sets())
    observations = Binding(
        binding="b-0042-88e3ed9f-ms-ae",
        flow="obs-links",
        kind=Binding.LOCAL,
        endpoint="unix:///run/u6g/flows/b-0042-88e3ed9f-ms-ae.sock",
        generation=4,
    )
    insights = Binding(
        binding="b-0042-88e3ed9f-ae-de",
        flow="ins-forecast",
        kind=Binding.DIRECT,
        endpoint=f"{GEN}-ae.u6g-agents.svc:8443",
        generation=4,
    )
    intents = Binding(
        binding="b-0042-88e3ed9f-de-act",
        flow="int-actions",
        kind=Binding.DIRECT,
        endpoint=f"{GEN}-act.u6g-agents.svc:8443",
        generation=4,
    )
    feedback = Binding(
        binding="b-0042-88e3ed9f-act-de",
        flow="out-feedback",
        kind=Binding.DIRECT,
        endpoint=f"{GEN}-act.u6g-agents.svc:8443",
        generation=4,
    )

    def peer(binding: authority_pb2.RealizedBinding, capability: str) -> authority_pb2.RealizedBinding:
        found = authority_pb2.RealizedBinding()
        found.CopyFrom(binding)
        found.peer = identity(capability)
        return found

    assert found["ms"] == authority_pb2.RealizedBindings(
        instance=INSTANCE, generation=4, capability="ms", bindings=[peer(observations, "ae")], version=1
    )
    assert found["ae"] == authority_pb2.RealizedBindings(
        instance=INSTANCE,
        generation=4,
        capability="ae",
        bindings=[peer(insights, "de"), peer(observations, "ms")],
        version=2,
    )
    assert list(found["de"].bindings) == [peer(feedback, "act"), peer(insights, "ae"), peer(intents, "act")]
    assert found["de"].version == 4
    assert list(found["act"].bindings) == [peer(feedback, "de"), peer(intents, "de")]
    assert found["act"].version == 4

    # A binding over the Data Continuum has its stream; one whose realization is not written yet, and one of
    # another generation, are not in the set.
    stream = f"u6g.flow.{RESOURCE}.g4.obs-links"
    observed = w.cluster.objects[("Binding", NAMESPACE, objects.of_generation(NAME, 4, "obs-links"))]
    observed["spec"]["kind"] = "dataContinuum"
    observed["status"]["realized"] = {"stream": stream}
    del w.cluster.objects[("Binding", NAMESPACE, objects.of_generation(NAME, 4, "ins-forecast"))]["status"][
        "version"
    ]
    w.cluster.objects[("Binding", NAMESPACE, objects.of_generation(NAME, 4, "out-feedback"))]["metadata"][
        "labels"
    ][objects.GENERATION] = "3"
    ae, de = (
        asyncio.run(bindings.bindings(INSTANCE, 4, "ae")),
        asyncio.run(bindings.bindings(INSTANCE, 4, "de")),
    )
    assert [(b.binding, b.kind, b.WhichOneof("realized"), b.stream) for b in ae.bindings] == [
        ("b-0042-88e3ed9f-ms-ae", Binding.DATA_CONTINUUM, "stream", stream)
    ]
    assert ae.version == 1
    assert [b.binding for b in de.bindings] == ["b-0042-88e3ed9f-de-act"]
    assert de.version == 3


def test_a_binding_realized_again_reaches_the_runtime_within_its_generation() -> None:
    w, copies = realized()

    async def scenario() -> tuple[
        list[RealizedSet], RealizedSet | None, list[authority_pb2.WatchBindingsRequest]
    ]:
        async with serving(copies) as (target, bindings):
            client = BindingsClient(
                target, instance=INSTANCE, capability="de", generation=4, retry=(0.01, 0.05)
            )
            async with following(client) as taken:
                await until(lambda: len(taken) == 1)
                again = await realize_again(w, "ins-forecast", {"endpoint": "forecasts.u6g-agents.svc:8443"})
                await bindings.notify()
                await until(lambda: len(taken) == 2)
                assert taken[1].version == again == 5
                # The agent host holds generation 4 of the instance no more: the watch ends, the watches
                # that follow are refused, and the runtime keeps its last set.
                del w.cluster.objects[("AgentInstance", NAMESPACE, GEN)]
                await bindings.notify()
                await until(lambda: len(client.requests) >= 3)
                return taken, client.current(), client.requests

    taken, current, requests = asyncio.run(scenario())
    assert [s.version for s in taken] == [4, 5]
    assert sorted(taken[0].bindings) == [
        "b-0042-88e3ed9f-act-de",
        "b-0042-88e3ed9f-ae-de",
        "b-0042-88e3ed9f-de-act",
    ]
    insights = taken[1].bindings["b-0042-88e3ed9f-ae-de"]
    assert (insights.kind, insights.endpoint, insights.stream, insights.peer) == (
        "direct",
        "forecasts.u6g-agents.svc:8443",
        None,
        identity("ae"),
    )
    assert taken[1].bindings["b-0042-88e3ed9f-de-act"] == taken[0].bindings["b-0042-88e3ed9f-de-act"]
    assert current == taken[1]
    assert {(r.instance, r.capability, r.generation) for r in requests} == {(INSTANCE, "de", 4)}


def test_the_watch_sends_the_current_set_then_each_later_version_once() -> None:
    """The Actuator's set: a binding of others realized again, or a wake without a change, sends nothing;
    one of the Actuator's realized again sends its new version."""
    w, copies = realized()

    async def scenario() -> tuple[list[tuple[str, int]], list[tuple[str, int]]]:
        async with service(copies) as (target, servicer):
            client = BindingsClient(target, instance=INSTANCE, capability="act", generation=4)
            async with following(client) as taken:
                await until(lambda: len(taken) == 1)
                await realize_again(w, "obs-links", {"endpoint": "unix:///run/u6g/flows/again.sock"})
                await servicer.realized.notify()
                await servicer.realized.notify()
                await asyncio.sleep(0.2)
                quiet = list(servicer.sent)
                await realize_again(w, "int-actions", {"endpoint": "actions.u6g-agents.svc:8443"})
                await servicer.realized.notify()
                await until(lambda: len(taken) == 2)
                await asyncio.sleep(0.1)
                return quiet, list(servicer.sent)

    quiet, sent = asyncio.run(scenario())
    assert quiet == [("act", 4)]
    assert sent == [("act", 4), ("act", 6)]


def test_the_runtime_takes_its_own_sets_each_binding_as_its_kind_realized_it() -> None:
    """A set of another instance, generation or capability changes nothing, nor does the set held sent
    again; a binding of a kind the runtime does not know is left out, and so is one without its record's
    generation. Each set taken moves the binding records forward to the generation each binding's record
    holds."""
    records = BindingRecords({"b-0042-88e3ed9f-ae-de": 4})
    client = BindingsClient("127.0.0.1:1", instance=INSTANCE, capability="de", generation=4, records=records)
    own = authority_pb2.RealizedBindings(
        instance=INSTANCE,
        generation=4,
        capability="de",
        version=7,
        bindings=[
            Binding(
                binding="b-0042-88e3ed9f-ae-de",
                flow="ins-forecast",
                kind=Binding.DATA_CONTINUUM,
                stream=f"u6g.flow.{RESOURCE}.g4.ins-forecast",
                peer=identity("ae"),
                generation=6,
            ),
            Binding(
                binding="b-0042-88e3ed9f-de-act",
                flow="int-actions",
                endpoint="actions.u6g-agents.svc:8443",
                generation=4,
            ),
            Binding(
                binding="b-0042-88e3ed9f-act-de",
                flow="out-feedback",
                kind=Binding.DIRECT,
                endpoint="feedback.u6g-agents.svc:8443",
                peer=identity("act"),
            ),
        ],
    )

    def changed(**fields: Any) -> authority_pb2.RealizedBindings:
        found = authority_pb2.RealizedBindings()
        found.CopyFrom(own)
        for key, value in fields.items():
            setattr(found, key, value)
        return found

    async def scenario() -> tuple[list[bool], RealizedSet | None, bool]:
        foreign = [
            changed(instance="tx-1/example.link-assurance/i-0099"),
            changed(generation=5),
            changed(capability="act"),
        ]
        refused = [await client.receive(m) for m in foreign]
        assert records.record("b-0042-88e3ed9f-ae-de") == 4, "a set of another runtime moves nothing"
        held = client.current()
        taken = await client.receive(own)
        again = await client.receive(own)
        return [*refused, held is None, taken, not again], client.current(), True

    results, current, _ = asyncio.run(scenario())
    assert results == [False, False, False, True, True, True]
    assert current == RealizedSet(
        7,
        {
            "b-0042-88e3ed9f-ae-de": RealizedBinding(
                "b-0042-88e3ed9f-ae-de",
                "ins-forecast",
                "dataContinuum",
                None,
                f"u6g.flow.{RESOURCE}.g4.ins-forecast",
                identity("ae"),
            )
        },
        {"b-0042-88e3ed9f-ae-de": 6},
    )
    assert records.record("b-0042-88e3ed9f-ae-de") == 6


def test_a_watch_the_agent_host_cannot_serve_is_refused() -> None:
    _, copies = realized()
    Request = authority_pb2.WatchBindingsRequest
    cases = [
        (
            Request(instance="tx-1", capability="logic"),
            grpc.StatusCode.INVALID_ARGUMENT,
            "ING-SCHEMA",
            [
                "the instance 'tx-1' is no instance",
                "the capability 'logic' is none of",
                "names no generation",
            ],
        ),
        (
            Request(instance=INSTANCE, capability="de", generation=5),
            grpc.StatusCode.FAILED_PRECONDITION,
            "GEN-STALE",
            [f"the agent host holds no generation 5 of {INSTANCE}"],
        ),
        (
            Request(instance="tx-1/example.link-assurance/i-0099", capability="de", generation=4),
            grpc.StatusCode.FAILED_PRECONDITION,
            "GEN-STALE",
            ["the agent host holds no generation 4 of tx-1/example.link-assurance/i-0099"],
        ),
    ]

    async def scenario() -> list[tuple[grpc.StatusCode, str | None, str]]:
        found = []
        async with serving(copies) as (target, _), grpc.aio.insecure_channel(target) as channel:
            stub = authority_pb2_grpc.AuthorityServiceStub(channel)
            for request, *_ in cases:
                with pytest.raises(grpc.aio.AioRpcError) as raised:
                    async for _ in stub.WatchBindings(request):
                        pass
                found.append((raised.value.code(), reason_of(raised.value), raised.value.details() or ""))
                with pytest.raises(grpc.aio.AioRpcError) as raised:
                    await stub.GetBindings(request)
                found.append((raised.value.code(), reason_of(raised.value), raised.value.details() or ""))
        return found

    found = asyncio.run(scenario())
    for (_, code, reason, phrases), (found_code, found_reason, details) in zip(
        [case for case in cases for _ in range(2)], found, strict=True
    ):
        assert (found_code, found_reason) == (code, reason)
        assert all(phrase in details for phrase in phrases), details


def test_fw_3_11_get_bindings_answers_the_current_records_which_the_runtime_refreshes() -> None:
    """[FW] 3.11: GetBindings answers the set the agent host holds now, each binding with the generation its
    record holds, without waiting for a watch; the client takes it as a set the watch sent, and a refresh of a
    generation the agent host no longer holds answers nothing and leaves the set held."""
    w, copies = realized()

    async def scenario() -> tuple[
        RealizedSet | None, RealizedSet | None, RealizedSet | None, RealizedSet | None
    ]:
        async with serving(copies) as (target, _):
            client = BindingsClient(target, instance=INSTANCE, capability="de", generation=4)
            first = await client.refresh()
            await realize_again(w, "ins-forecast", {"endpoint": "forecasts.u6g-agents.svc:8443"})
            second = await client.refresh()
            del w.cluster.objects[("AgentInstance", NAMESPACE, GEN)]
            gone = await client.refresh()
            return first, second, gone, client.current()

    first, second, gone, held = asyncio.run(scenario())
    assert first is not None and second is not None
    assert first.generations == {
        "b-0042-88e3ed9f-act-de": 4,
        "b-0042-88e3ed9f-ae-de": 4,
        "b-0042-88e3ed9f-de-act": 4,
    }
    assert second.version > first.version
    assert second.bindings["b-0042-88e3ed9f-ae-de"].endpoint == "forecasts.u6g-agents.svc:8443"
    assert gone is None and held == second


def test_fw_3_11_a_process_refreshes_its_records_before_it_takes_a_newer_generation(sockets: Path) -> None:
    """[FW] 3.11: the process's binding records follow the sets the agent host realized. An observation of a
    newer generation than its binding's record makes the process ask GetBindings first; the agent host's
    record holds generation 4, so the observation is discarded with GEN-STALE. One of an older generation is
    discarded without asking."""
    _, copies = realized()
    layer = MemoryBindings()

    async def scenario() -> tuple[list[Any], int, int | None, list[tuple[str, int]]]:
        async with service(copies) as (target, servicer):
            env = read_environment(environ(sockets, "ae"))
            configured(AE_BASE, sockets, authority={"address": target, "lease": "PT5S"})
            systems = Systems(identity=Plaintext(), bindings=layer, gateway=Gateway())
            process = RuntimeProcess(
                env, read_configuration(env), systems, retry=(0.01, 0.05), readiness_s=0.02
            )
            async with logic_serving(Analyst(), "ae", sockets / "logic.sock", pinned(AE_BASE, models=True)):
                await process.start()
                try:
                    await until(lambda: process.ready)
                    outcomes = []
                    for generation in (5, 3):
                        document = observation()
                        document["envelope"]["generation"] = generation
                        cycle = await layer.feed("b-0042-88e3ed9f-ms-ae", document)
                        outcomes.append(
                            (cycle.outcome.value, [f.kind.value for f in cycle.faults]) if cycle else None
                        )
                    refreshes = process.records.refreshes
                    record = process.records.record("b-0042-88e3ed9f-ms-ae")
                finally:
                    await process.stop(5)
        return outcomes, refreshes, record, servicer.fetched

    outcomes, refreshes, record, fetched = asyncio.run(scenario())
    assert outcomes == [("discarded", ["GEN-STALE"]), ("discarded", ["GEN-STALE"])]
    assert refreshes == 1 and record == 4 and fetched == [("ae", 4)]


FLOWS = ("obs-links", "ins-forecast", "int-actions", "out-feedback")


@settings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    steps=st.lists(st.tuples(st.sampled_from(FLOWS), st.booleans()), min_size=1, max_size=6),
    cuts=st.lists(st.integers(min_value=0, max_value=2), max_size=8),
)
def test_fw_8_1_2_the_runtime_ends_with_the_bindings_the_agent_host_realized_last_whatever_the_stream_loses(
    steps: list[tuple[str, bool]], cuts: list[int]
) -> None:
    """[FW] 8.1.2: the agent host realizes the bindings and the runtime opens those it realized. Each step
    realizes the binding of a flow again, at an endpoint of its own or on a stream, while the network ends the
    watches after as many sets as cuts gives: the Decision Engine's runtime ends with the set the agent host
    holds last, and the sets it takes rise in version."""
    w, copies = realized()

    async def scenario() -> tuple[list[RealizedSet], RealizedSet | None, RealizedSet]:
        async with serving(copies, cuts=cuts) as (target, bindings):
            client = BindingsClient(
                target, instance=INSTANCE, capability="de", generation=4, retry=(0.005, 0.02)
            )
            async with following(client) as taken:
                for index, (flow, on_stream) in enumerate(steps):
                    realized_as = (
                        {"stream": f"u6g.flow.{RESOURCE}.{flow}.{index}"}
                        if on_stream
                        else {"endpoint": f"{flow}-{index}.u6g-agents.svc:8443"}
                    )
                    await realize_again(w, flow, realized_as)
                    await bindings.notify()
                last = RealizedSet.of(await bindings.bindings(INSTANCE, 4, "de"))
                await until(lambda: client.current() == last and bool(taken) and taken[-1] == last)
                return taken, client.current(), last

    taken, current, last = asyncio.run(scenario())
    assert current == last
    versions = [s.version for s in taken]
    assert versions == sorted(set(versions)), versions


UNREALIZED = "the agent host has not realized the bindings b-0042-88e3ed9f-ae-de"


def test_a_process_is_ready_once_the_agent_host_realized_its_bindings(sockets: Path) -> None:
    """The Analytics Engine's input is realized and its output not yet: the process is not ready for that
    alone; once the agent host realized the output, the process is ready, its binding layer having followed
    both sets. Stopping, the process takes no more sets, at once, and then closes the bindings: a binding
    realized again afterwards reaches no closed layer."""
    w, copies = realized()
    forecasts = ("Binding", NAMESPACE, objects.of_generation(NAME, 4, "ins-forecast"))
    written = w.cluster.objects[forecasts]["status"]
    held = {key: written.pop(key) for key in ("realized", "version")}
    layer = MemoryBindings()

    async def scenario() -> tuple[tuple[str, ...], float]:
        async with serving(copies) as (target, bindings):
            env = read_environment(environ(sockets, "ae"))
            configured(AE_BASE, sockets, authority={"address": target, "lease": "PT5S"})
            systems = Systems(identity=Plaintext(), bindings=layer, gateway=Gateway())
            process = RuntimeProcess(
                env, read_configuration(env), systems, retry=(0.01, 0.05), readiness_s=0.02
            )
            async with logic_serving(Analyst(), "ae", sockets / "logic.sock", pinned(AE_BASE, models=True)):
                await process.start()
                try:
                    await until(lambda: process.readiness == (UNREALIZED,))
                    waiting = process.readiness
                    await w.cluster.status("Binding", NAMESPACE, forecasts[2], held)
                    await bindings.notify()
                    await until(lambda: process.ready)
                finally:
                    started = time.monotonic()
                    await process.stop(5)
                    took = time.monotonic() - started
                await realize_again(w, "obs-links", {"endpoint": "unix:///run/u6g/flows/again.sock"})
                await bindings.notify()
                await asyncio.sleep(0.2)
        return waiting, took

    waiting, took = asyncio.run(scenario())
    assert waiting == (UNREALIZED,)
    assert [sorted(s.bindings) for s in layer.followed] == [
        ["b-0042-88e3ed9f-ms-ae"],
        ["b-0042-88e3ed9f-ae-de", "b-0042-88e3ed9f-ms-ae"],
    ]
    assert [s.version for s in layer.followed] == [1, 2]
    assert layer.closed and took < 2.5, took
