"""Item 1.10, the process that hosts a runtime in its pod (u6g.process; docs/design/runtime-process.md).

- The pod's environment: every variable missing or malformed is refused, each named; the configuration is
  refused where it cannot be read, does not hold its schema, or names another instance, capability or
  generation than the environment.
- The process hosts an Analytics Engine or a Decision Engine; another capability, a Decision Engine without
  the state of its targets, and a configuration without the fabric's address are refused.
- An Analytics Engine's process, against the agent host's AuthorityService: ready once its copy is known, the
  logic's build is the one pinned and its bindings are open, each change of readiness reported to the agent
  host; the activation gate's model check over its flow port; a logic of another build keeps it from being
  ready, the build compared once; stop takes no more inputs, reports it not ready and sends every event it
  holds.
- A Decision Engine's process, against the agent host and the reference mediator: an insight delivered on its
  binding leaves as an intent with the fabric's verdict and token, and a proposal outside its bounds reaches
  the agent host as a conformance fault."""

import asyncio
import contextlib
import copy
import shutil
import tempfile
import uuid
from collections.abc import AsyncIterator, Iterator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import grpc
import grpc.aio
import pytest
import yaml
from google.protobuf import json_format
from redis_server import Server, running
from test_ae_runtime import BASE as AE_BASE
from test_copies import INSTANCE, realized, record, serve, until
from test_de_runtime import BASE as DE_BASE
from test_de_runtime import Clock, States, endpoint, insight, proposal
from test_realization import RESOURCE, found
from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g.binding.v1 import binding_pb2, binding_pb2_grpc
from u6g.logic.v1 import logic_pb2
from u6g.process import (
    VARIABLES,
    Environment,
    ProcessRefused,
    RuntimeProcess,
    Systems,
    read_configuration,
    read_environment,
)
from u6g.runtime import Fault, FaultKind, Inbound
from u6g.runtime.pipeline import Bindings, Cycle
from u6g.sdk.logic import Build
from u6g.sdk.logic import serve as serve_logic
from u6g_agenthost.demotion import DemotionEngine
from u6g_agenthost.service import AuthorityServicer, Events

Event = authority_pb2.RuntimeEvent
FEATURES = (
    str(AE_BASE["analytics"]["featureSet"]["service"]),
    int(AE_BASE["analytics"]["featureSet"]["version"]),
)
MODELS = [(str(m["hook"]), str(m["digest"])) for m in AE_BASE["analytics"]["models"]]


def detail(event: Any) -> dict[str, Any]:
    found: dict[str, Any] = json_format.MessageToDict(event.detail)
    return found


@pytest.fixture(scope="module")
def server() -> Iterator[Server]:
    with running() as instance:
        yield instance


@pytest.fixture
def sockets() -> Iterator[Path]:
    """A directory of a short path, as a socket's path is limited in length."""
    found = Path(tempfile.mkdtemp(prefix="u6g-"))
    try:
        yield found
    finally:
        shutil.rmtree(found)


def environ(directory: Path, capability: str, **changes: str) -> dict[str, str]:
    """The environment the agent host gives a runtime container of the reference agent."""
    found = {
        "U6G_CONFIG": str(directory / "runtime.yaml"),
        "U6G_INSTANCE": INSTANCE,
        "U6G_CAPABILITY": capability,
        "U6G_GENERATION": "4",
        "U6G_PORT": "8443",
        "U6G_LOGIC_SOCKET": str(directory / "logic.sock"),
        "U6G_GATEWAY_SOCKET": str(directory / "runtime.sock"),
        "SPIFFE_ENDPOINT_SOCKET": "/run/spire/agent.sock",
        "OTEL_EXPORTER_OTLP_ENDPOINT": "http://otel-collector.u6g-system.svc:4317",
        "U6G_LOG_LEVEL": "info",
    }
    found.update(changes)
    return found


# The environment and the configuration


def test_every_variable_missing_is_named() -> None:
    with pytest.raises(ProcessRefused) as refused:
        read_environment({"U6G_CAPABILITY": "ae"})
    assert refused.value.problems == [f"{name} is not set" for name in VARIABLES if name != "U6G_CAPABILITY"]


def test_every_variable_malformed_is_named(sockets: Path) -> None:
    bad = environ(
        sockets,
        "logic",
        U6G_INSTANCE="tx-1/link-assurance",
        U6G_GENERATION="0",
        U6G_PORT="70000",
        U6G_LOGIC_SOCKET="run/u6g/logic.sock",
        U6G_LOG_LEVEL="verbose",
    )
    with pytest.raises(ProcessRefused) as refused:
        read_environment(bad)
    problems = refused.value.problems
    assert problems[0].startswith("U6G_INSTANCE 'tx-1/link-assurance': ")
    assert problems[1:] == [
        "U6G_CAPABILITY 'logic' is none of ms, ae, de, act",
        "U6G_GENERATION '0' is not a whole number from 1",
        "U6G_PORT '70000' is not a whole number from 1 to 65535",
        "U6G_LOGIC_SOCKET 'run/u6g/logic.sock' is not the absolute path of a socket",
        "U6G_LOG_LEVEL 'verbose' is none of debug, info, warning, error",
    ]


def test_the_environment_read() -> None:
    env = read_environment(environ(Path("/etc/u6g"), "de", U6G_PORT="8444"))
    assert env == Environment(
        config=Path("/etc/u6g/runtime.yaml"),
        instance=INSTANCE,
        capability="de",
        generation=4,
        port=8444,
        logic_socket="/etc/u6g/logic.sock",
        gateway_socket="/etc/u6g/runtime.sock",
        spiffe_socket="/run/spire/agent.sock",
        collector="http://otel-collector.u6g-system.svc:4317",
        log_level="info",
    )


def test_a_configuration_unread_out_of_its_schema_or_of_another_deployment_is_refused(sockets: Path) -> None:
    env = read_environment(environ(sockets, "ae"))
    with pytest.raises(ProcessRefused, match=r"the configuration .*runtime\.yaml: .*No such file"):
        read_configuration(env)
    data = copy.deepcopy(AE_BASE)
    del data["deadline"]
    data["generation"] = "four"
    env.config.write_text(yaml.safe_dump(data))
    with pytest.raises(ProcessRefused) as refused:
        read_configuration(env)
    assert any("/deadline: Field required" in p for p in refused.value.problems)
    assert any("/generation: " in p for p in refused.value.problems)
    other = copy.deepcopy(AE_BASE)
    other.update(instance="tx-1/example.link-assurance/i-0043", capability="de", generation=5)
    env.config.write_text(yaml.safe_dump(other))
    with pytest.raises(ProcessRefused) as refused:
        read_configuration(env)
    assert refused.value.problems == [
        "the configuration names the instance 'tx-1/example.link-assurance/i-0043', the environment "
        f"{INSTANCE!r}",
        "the configuration names the capability 'de', the environment 'ae'",
        "the configuration names the generation 5, the environment 4",
    ]


# The site's systems, as the tests give them


class Plaintext:
    """An identity without TLS, for the tests alone: the flow port on a free local port."""

    def channel_credentials(self) -> grpc.ChannelCredentials | None:
        return None

    def serve_port(self, server: grpc.aio.Server, address: str) -> int:
        return server.add_insecure_port("127.0.0.1:0")


class MemoryBindings:
    """The bindings of one runtime in memory: each input fed to the pipeline, each output kept."""

    def __init__(self) -> None:
        self.deliver: Any = None
        self.published: list[tuple[str, Mapping[str, Any]]] = []
        self.closed = False

    async def open(self, config: Any, deliver: Any) -> Bindings:
        self.deliver = deliver
        return self

    async def publish(self, binding: str, document: Mapping[str, Any]) -> None:
        self.published.append((binding, document))

    async def feed(self, binding: str, document: Mapping[str, Any]) -> Cycle | None:
        found: Cycle | None = await self.deliver(Inbound(binding, document))
        return found

    async def close(self) -> None:
        self.closed = True


class Gateway:
    """The model and feature gateways: the logic loads its models; the feature set is the one pinned."""

    async def model(self, hook: str) -> str | None:
        return None

    async def feature_set(self, service: str) -> int | None:
        return FEATURES[1] if service == FEATURES[0] else None


def configured(base: Mapping[str, Any], directory: Path, **changes: Any) -> Path:
    data = copy.deepcopy(dict(base))
    data.update(changes)
    path = directory / "runtime.yaml"
    path.write_text(yaml.safe_dump(data))
    return path


@asynccontextmanager
async def logic_serving(logic: Any, capability: str, socket: Path, build: Build) -> AsyncIterator[None]:
    task = asyncio.ensure_future(serve_logic(logic, capability, socket=str(socket), build=build))
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


def test_the_process_hosts_an_analytics_or_a_decision_engine(sockets: Path) -> None:
    systems = Systems(identity=Plaintext(), bindings=MemoryBindings())
    for capability, base in (("ms", AE_BASE), ("act", AE_BASE)):
        env = read_environment(environ(sockets, capability))
        with pytest.raises(ProcessRefused, match=f"the process hosts ae, de; the {capability} follows"):
            RuntimeProcess(env, read_configuration_of(base, env, sockets), systems)
    env = read_environment(environ(sockets, "de"))
    config = read_configuration_of(DE_BASE, env, sockets, fabric=None)
    with pytest.raises(ProcessRefused) as refused:
        RuntimeProcess(env, config, systems)
    assert refused.value.problems == [
        "a Decision Engine needs the current state of its targets: the site gives none",
        "a Decision Engine needs the fabric's address: the configuration names none",
    ]


def read_configuration_of(base: Mapping[str, Any], env: Environment, directory: Path, **changes: Any) -> Any:
    configured(base, directory, capability=env.capability, **changes)
    return read_configuration(env)


class Analyst:
    """An Analytics Engine's logic that answers nothing; the process's tests look at its build alone."""

    async def analyze(self, request: logic_pb2.AnalyzeRequest) -> logic_pb2.AnalyzeResponse:
        return logic_pb2.AnalyzeResponse()


def pinned(base: Mapping[str, Any], *, models: bool = False) -> Build:
    return Build(
        image_digest=str(base["logic"]["image"]),
        parameters=dict(base["descriptor"]["parameters"]),
        models=MODELS if models else (),
    )


def readiness(events: Events) -> list[tuple[str, str]]:
    kept = list(events.latest.get((INSTANCE, 4), ()))
    return [
        (detail(e)["ready"], detail(e).get("reasons", "")) for e in kept if e.kind == Event.READINESS_CHANGED
    ]


def test_an_analytics_engines_process_is_ready_answers_the_gate_and_stops(sockets: Path) -> None:
    _, copies = realized()
    events = Events()
    bindings = MemoryBindings()

    async def scenario() -> tuple[binding_pb2.GateCheckResponse, bool]:
        host, target = await serve(copies, events)
        env = read_environment(environ(sockets, "ae"))
        configured(AE_BASE, sockets, authority={"address": target, "lease": "PT5S"})
        systems = Systems(identity=Plaintext(), bindings=bindings, gateway=Gateway())
        process = RuntimeProcess(env, read_configuration(env), systems, retry=(0.01, 0.05), readiness_s=0.05)
        try:
            async with logic_serving(Analyst(), "ae", sockets / "logic.sock", pinned(AE_BASE, models=True)):
                await process.start()
                await until(lambda: process.ready)
                await until(lambda: len(readiness(events)) == 1)
                async with grpc.aio.insecure_channel(f"127.0.0.1:{process.port}") as channel:
                    stub = binding_pb2_grpc.FlowServiceStub(channel)
                    ask = binding_pb2.GateCheckRequest(
                        instance=INSTANCE,
                        generation=4,
                        check="model",
                        gate="trc-" + uuid.uuid4().hex,
                        traceparent=f"00-{uuid.uuid4().hex}-{uuid.uuid4().hex[:16]}-01",
                    )
                    ask.deadline.FromSeconds(2)
                    answer = await stub.GateCheck(ask, timeout=5)
                sent = await process.stop(5)
                assert await bindings.feed("b-0042-ms-ae", {}) is None
        finally:
            await host.stop(None)
        return answer, sent

    answer, sent = asyncio.run(scenario())
    assert answer.passed, answer.evidence
    assert sent and bindings.closed
    assert readiness(events) == [("true", ""), ("false", "stopping")]


def test_before_it_starts_the_process_is_not_ready_for_each_reason(sockets: Path) -> None:
    env = read_environment(environ(sockets, "ae"))
    configured(AE_BASE, sockets)
    process = RuntimeProcess(
        env, read_configuration(env), Systems(identity=Plaintext(), bindings=MemoryBindings())
    )
    assert not asyncio.run(process.check_readiness())
    assert process.readiness == (
        "the authority is unknown: no client",
        "the logic is not reached yet",
        "the bindings are not open",
    )


def test_a_copy_the_agent_host_does_not_hold_keeps_the_process_from_being_ready(sockets: Path) -> None:
    """The agent host holds the reference agent's generation 4 alone: a process of generation 5 is not
    ready, and the events it reports wait for a copy, unsent at the end of the grace."""
    _, copies = realized()
    events = Events()

    async def scenario() -> tuple[tuple[str, ...], bool, int]:
        host, target = await serve(copies, events)
        env = read_environment(environ(sockets, "ae", U6G_GENERATION="5"))
        configured(AE_BASE, sockets, generation=5, authority={"address": target, "lease": "PT5S"})
        systems = Systems(identity=Plaintext(), bindings=MemoryBindings(), gateway=Gateway())
        process = RuntimeProcess(env, read_configuration(env), systems, retry=(0.01, 0.05), readiness_s=0.02)
        try:
            async with logic_serving(Analyst(), "ae", sockets / "logic.sock", pinned(AE_BASE, models=True)):
                await process.start()
                await until(
                    lambda: (
                        process.readiness[:1]
                        == ("the authority is unknown: no snapshot of the enforced copy yet",)
                    )
                )
                found = process.readiness
                process.faults.record(
                    Fault(FaultKind.POST_PLATFORM_FIELD, "b-0042-ms-ae", "a platform field set")
                )
                sent = await process.stop(0.3)
        finally:
            await host.stop(None)
        return found, sent, process.reporter.pending if process.reporter else -1

    found, sent, pending = asyncio.run(scenario())
    assert found == ("the authority is unknown: no snapshot of the enforced copy yet",)
    assert not sent and pending == 1 and events.counts == {}


async def serve_on(copies: Any, events: Events, port: int) -> tuple[grpc.aio.Server, str]:
    """The agent host's AuthorityService on the port given, as it comes back after a restart."""
    server = grpc.aio.server()
    demotion = DemotionEngine(copies, copies.cluster, copies.namespace, copies.clock)
    authority_pb2_grpc.add_AuthorityServiceServicer_to_server(
        AuthorityServicer(copies, events, demotion), server
    )
    bound = server.add_insecure_port(f"127.0.0.1:{port}")
    await server.start()
    return server, f"127.0.0.1:{bound}"


def test_a_copy_lost_beyond_its_lease_makes_the_process_unready_and_is_reported_on_return(
    sockets: Path,
) -> None:
    """[FW] 3.4.7 in the process: the agent host out of reach beyond the copy's lease makes the authority
    unknown, the process not ready; once the agent host returns, AUTHORITY_UNKNOWN reaches it, and the process
    is ready again."""
    w, copies = realized()
    found(w, "AuthorityCopy", RESOURCE)["spec"]["lease"] = "PT0.3S"
    events = Events()

    async def scenario() -> tuple[str, ...]:
        host, target = await serve_on(copies, events, 0)
        port = int(target.rsplit(":", 1)[1])
        env = read_environment(environ(sockets, "ae"))
        configured(AE_BASE, sockets, authority={"address": target, "lease": "PT5S"})
        systems = Systems(identity=Plaintext(), bindings=MemoryBindings(), gateway=Gateway())
        process = RuntimeProcess(env, read_configuration(env), systems, retry=(0.01, 0.05), readiness_s=0.02)
        try:
            async with logic_serving(Analyst(), "ae", sockets / "logic.sock", pinned(AE_BASE, models=True)):
                await process.start()
                await until(lambda: process.ready)
                await host.stop(None)
                await until(lambda: not process.ready)
                lost = process.readiness
                host, _ = await serve_on(copies, events, port)
                await until(lambda: process.ready)
                await until(lambda: len(readiness(events)) == 3)
                await process.stop(5)
        finally:
            await host.stop(None)
        return lost

    lost = asyncio.run(scenario())
    assert len(lost) == 1 and lost[0].startswith("the authority is unknown: the stream lost for ")
    assert lost[0].endswith("beyond the lease of 0.300 s")
    kept = list(events.latest[(INSTANCE, 4)])
    unknown = [e for e in kept if e.kind == Event.AUTHORITY_UNKNOWN]
    assert len(unknown) == 1 and unknown[0].capability == "ae"
    assert [r for r, _ in readiness(events)] == ["true", "false", "true", "false"]


def test_a_logic_of_another_build_keeps_the_process_from_being_ready(sockets: Path) -> None:
    _, copies = realized()
    events = Events()
    calls: list[int] = []

    class Counted(Build):
        def describe(self, fallback_active: bool = False) -> logic_pb2.DescribeResponse:
            calls.append(1)
            return super().describe(fallback_active)

    async def scenario() -> tuple[tuple[str, ...], int]:
        host, target = await serve(copies, events)
        env = read_environment(environ(sockets, "ae"))
        configured(AE_BASE, sockets, authority={"address": target, "lease": "PT5S"})
        systems = Systems(identity=Plaintext(), bindings=MemoryBindings(), gateway=Gateway())
        process = RuntimeProcess(env, read_configuration(env), systems, retry=(0.01, 0.05), readiness_s=0.02)
        other = Counted(
            image_digest="sha256:" + "0" * 64, parameters=dict(AE_BASE["descriptor"]["parameters"])
        )
        try:
            async with logic_serving(Analyst(), "ae", sockets / "logic.sock", other):
                await process.start()
                await until(lambda: any("the logic's build" in r for r in process.readiness))
                await asyncio.sleep(0.2)
                found = process.readiness
                await process.stop(5)
        finally:
            await host.stop(None)
        return found, process.faults.count(FaultKind.GATE_MODEL)

    found, model_faults = asyncio.run(scenario())
    assert found == (
        f"the logic's build: image sha256:{'0' * 64}, the descriptor pins {AE_BASE['logic']['image']}",
    )
    assert len(calls) == 1 and model_faults == 1 and readiness(events) == []


def test_a_decision_engines_process_mediates_an_intent_and_reports_a_fault(
    server: Server, sockets: Path
) -> None:
    _, copies = realized()
    events = Events()
    bindings = MemoryBindings()
    now = datetime.now(UTC)
    answers = [proposal("link-0041"), proposal("link-0041", parameters={"profile": "qam-2048"})]

    class Decider:
        async def decide(self, request: logic_pb2.DecideRequest) -> logic_pb2.DecideResponse:
            found = answers.pop(0)
            found.rationale.insights[:] = [i.envelope.id for i in request.insights]
            return logic_pb2.DecideResponse(proposals=[found])

    async def scenario() -> list[Cycle | None]:
        await copies.apply_record(await record(1, "closedLoopFull"))
        host, target = await serve(copies, events)
        env = read_environment(environ(sockets, "de"))
        try:
            async with endpoint(Clock(now)) as fabric:
                configured(
                    DE_BASE,
                    sockets,
                    authority={"address": target, "lease": "PT5S"},
                    fabric={"address": fabric.address, "mediationDeadline": "PT0.5S"},
                    state={"url": server.url, "prefix": f"u6g:tx-1:tx-1-de-{uuid.uuid4().hex[:12]}:"},
                )
                systems = Systems(identity=Plaintext(), bindings=bindings, states=States())
                process = RuntimeProcess(
                    env, read_configuration(env), systems, retry=(0.01, 0.05), readiness_s=0.05
                )
                async with logic_serving(Decider(), "de", sockets / "logic.sock", pinned(DE_BASE)):
                    await process.start()
                    await until(lambda: process.ready)
                    cycles = [
                        await bindings.feed("b-0042-ae-de", insight("link-0041", at=now)) for _ in range(2)
                    ]
                    await process.stop(5)
        finally:
            await host.stop(None)
        return cycles

    cycles = asyncio.run(scenario())
    assert all(c is not None for c in cycles)
    [(binding, intent)] = bindings.published
    assert binding == "b-0042-de-act" and intent["parameters"] == {"profile": "qam-64"}
    assert intent["envelope"]["verdict"]["kind"] == "allow" and intent["envelope"]["verdict"]["token"]
    faults = [e for e in events.latest[(INSTANCE, 4)] if e.kind == Event.CONFORMANCE_FAULT]
    assert [(e.capability, e.reason_code, detail(e)["conformance"]) for e in faults] == [
        ("de", "POST-BOUNDS", "suppressedIntent")
    ]
