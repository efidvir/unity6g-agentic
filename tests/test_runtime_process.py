"""Item 1.10, the process that hosts a runtime in its pod (u6g.process; docs/design/runtime-process.md).

- The pod's environment: every variable missing or malformed is refused, each named; the configuration is
  refused where it cannot be read, does not hold its schema, or names another instance, capability or
  generation than the environment.
- What each capability needs of its configuration and of the site is refused where it lacks: a Monitoring
  System's monitoring settings and the adapters of its sources, a Decision Engine's state of its targets and
  fabric's address, an Actuator's actuation settings and controller adapter.
- An Analytics Engine's process, against the agent host's AuthorityService: ready once its copy is known, the
  logic's build is the one pinned and its bindings are open, each change of readiness reported to the agent
  host; the activation gate's model check over its flow port; a logic of another build keeps it from being
  ready, the build compared once; stop takes no more inputs, reports it not ready and sends every event it
  holds.
- A Decision Engine's process, against the agent host and the reference mediator: an insight delivered on its
  binding leaves as an intent with the fabric's verdict and token, and a proposal outside its bounds reaches
  the agent host as a conformance fault; advisory, its intent waits at the agent host's approval service and
  leaves once an approver approves it, with the approval's reference.
- A Monitoring System's process and an Actuator's process together: the Monitoring System opens its sources
  and serves VerifyRead on its flow port; an intent delivered to the Actuator is executed on the controller
  and verified through the Monitoring System's process, its outcome published with the observations as its
  evidence and its closure reported to the agent host."""

import asyncio
import contextlib
import copy
import dataclasses
import itertools
import json
import shutil
import tempfile
import time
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
from cryptography.hazmat.primitives import serialization
from google.protobuf import json_format
from redis_server import Server, running
from test_act_runtime import BASE as ACT_BASE
from test_act_runtime import ISSUER, KEYS, LINKS, MS_BASE, Controller, Translate
from test_act_runtime import intent as signed_intent
from test_ae_runtime import BASE as AE_BASE
from test_agenthost import SITE
from test_copies import INSTANCE, realized, record, serve, until
from test_de_runtime import BASE as DE_BASE
from test_de_runtime import Clock, States, endpoint, insight, proposal
from test_identity import Authority, WorkloadStandin
from test_identity import agent as workload_agent
from test_ms_runtime import DEVICE_STATE, MODULATION
from test_ms_runtime import Rig as MonitoringRig
from test_realization import RESOURCE, found
from u6g.authority.bindings import RealizedSet
from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g.binding.flows import DIRECT, FlowPort
from u6g.binding.v1 import binding_pb2, binding_pb2_grpc
from u6g.de import ApprovalsUnavailable
from u6g.fabric.v1 import fabric_pb2, fabric_pb2_grpc
from u6g.generated.agenthost.agenthost_config_schema import AgentHostTls
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.identity import WorkloadIdentity
from u6g.logic.v1 import logic_pb2
from u6g.ms import Liveness, SourceRecord
from u6g.process import (
    VARIABLES,
    Environment,
    ProcessRefused,
    RuntimeProcess,
    Systems,
    parameter_metrics,
    read_configuration,
    read_environment,
    state_read,
)
from u6g.runtime import Fault, FaultKind, Inbound
from u6g.runtime.pipeline import Bindings, Cycle
from u6g.sdk.logic import Build
from u6g.sdk.logic import serve as serve_logic
from u6g_agenthost.approvals import Approvals, Recommended
from u6g_agenthost.demotion import DemotionEngine
from u6g_agenthost.holds import Holds
from u6g_agenthost.realized import Realized
from u6g_agenthost.service import AuthorityServicer, Events
from u6g_agenthost.tls import ServerCredentials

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
        "SPIFFE_ENDPOINT_SOCKET": "unix:///run/spire/agent.sock",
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
        SPIFFE_ENDPOINT_SOCKET="/run/spire/agent.sock",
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
        "SPIFFE_ENDPOINT_SOCKET: the endpoint '/run/spire/agent.sock' is neither unix:///<path> nor "
        "tcp://<IP address>:<port>",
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
        spiffe_socket="unix:///run/spire/agent.sock",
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

    version = 0

    def channel_credentials(self) -> grpc.ChannelCredentials | None:
        return None

    def serve_port(self, server: grpc.aio.Server, address: str) -> int:
        return server.add_insecure_port("127.0.0.1:0")


class MemoryBindings:
    """The bindings of one runtime in memory: each input fed to the pipeline, each output kept, each set of
    the realized bindings followed kept."""

    def __init__(self) -> None:
        self.deliver: Any = None
        self.published: list[tuple[str, Mapping[str, Any]]] = []
        self.followed: list[RealizedSet] = []
        self.closed = False

    async def open(self, config: Any, deliver: Any, report: Any) -> Bindings:
        self.deliver = deliver
        return self

    async def follow(self, realized: RealizedSet) -> None:
        self.followed.append(realized)

    def flows(self) -> None:
        return None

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


def test_what_a_capability_needs_is_refused_where_it_lacks(sockets: Path) -> None:
    systems = Systems(identity=Plaintext(), bindings=MemoryBindings())
    cases: list[tuple[str, Mapping[str, Any], dict[str, Any], list[str]]] = [
        (
            "ms",
            MS_BASE,
            {},
            [
                "a Monitoring System needs the adapters of its sources "
                "['sdn-telemetry', 'sdn-device-state']: the site gives none"
            ],
        ),
        (
            "ms",
            MS_BASE,
            {"monitoring": None},
            ["a Monitoring System needs its monitoring settings: the configuration has none"],
        ),
        (
            "de",
            DE_BASE,
            {"fabric": None},
            ["a Decision Engine needs the fabric's address: the configuration names none"],
        ),
        (
            "de",
            DE_BASE,
            {
                "fabric": None,
                "decision": {k: v for k, v in DE_BASE["decision"].items() if k != "stateRead"},
            },
            [
                "a Decision Engine needs the current state of its targets: the site gives none and the"
                " configuration names no Monitoring System to read it from",
                "a Decision Engine needs the fabric's address: the configuration names none",
            ],
        ),
        (
            "act",
            ACT_BASE,
            {},
            ["an Actuator needs the adapter of its controller binding: the site gives none"],
        ),
        (
            "act",
            ACT_BASE,
            {"actuation": None},
            [
                "an Actuator needs its actuation settings: the configuration has none",
                "an Actuator needs the adapter of its controller binding: the site gives none",
            ],
        ),
    ]
    for capability, base, changes, expected in cases:
        env = read_environment(environ(sockets, capability))
        with pytest.raises(ProcessRefused) as refused:
            RuntimeProcess(env, read_configuration_of(base, env, sockets, **changes), systems)
        assert refused.value.problems == expected, capability
    env = dataclasses.replace(read_environment(environ(sockets, "ae")), capability="logic")
    with pytest.raises(ProcessRefused, match=r"the process hosts ms, ae, de, act; the logic follows"):
        RuntimeProcess(env, read_configuration_of(AE_BASE, env, sockets, capability="ae"), systems)


def read_configuration_of(base: Mapping[str, Any], env: Environment, directory: Path, **changes: Any) -> Any:
    """The configuration of the base with the changes, read as the process reads it, of the environment's
    capability unless the changes name one; a change to None leaves the field out."""
    data = {"capability": env.capability, **changes}
    configured(base, directory, **{k: v for k, v in data.items() if v is not None})
    if any(v is None for v in data.values()):
        written = yaml.safe_load((directory / "runtime.yaml").read_text())
        for name in (k for k, v in data.items() if v is None):
            written.pop(name, None)
        (directory / "runtime.yaml").write_text(yaml.safe_dump(written))
    if data["capability"] != env.capability:
        return RuntimeConfig.model_validate(yaml.safe_load((directory / "runtime.yaml").read_text()))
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
                assert await bindings.feed("b-0042-88e3ed9f-ms-ae", {}) is None
        finally:
            await host.stop(None)
        return answer, sent

    answer, sent = asyncio.run(scenario())
    assert answer.passed, answer.evidence
    assert sent and bindings.closed
    assert readiness(events) == [("true", ""), ("false", "stopping")]


def test_a_process_holds_mutual_tls_with_the_agent_host_through_its_svid(
    sockets: Path, tmp_path: Path
) -> None:
    """The runtime's identity from the Workload API (u6g.identity): the AuthorityService of the agent host
    takes the runtime's SVID for its watch and its events, over mutual TLS with the agent host's files; a
    runtime of another trust domain is refused at the handshake and stays not ready."""
    _, copies = realized()
    domain = Authority()
    key, certificate = domain.issue("spiffe://example.org/ns/u6g-system/sa/agenthost")
    files = {
        "certificate": certificate.public_bytes(serialization.Encoding.PEM),
        "key": key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
        ),
        "ca": domain.certificate.public_bytes(serialization.Encoding.PEM),
    }
    for name, content in files.items():
        (tmp_path / f"{name}.pem").write_bytes(content)
    tls = AgentHostTls(
        certificate=str(tmp_path / "certificate.pem"),
        key=str(tmp_path / "key.pem"),
        ca=str(tmp_path / "ca.pem"),
    )

    async def scenario(trusted: Authority) -> tuple[bool, list[str]]:
        events = Events()
        server = grpc.aio.server()
        authority_pb2_grpc.add_AuthorityServiceServicer_to_server(
            AuthorityServicer(
                copies,
                events,
                DemotionEngine(copies, copies.cluster, copies.namespace, copies.clock),
                Holds(copies.cluster, copies, copies.namespace, copies.clock, asyncio.Lock()),
                Realized(copies.cluster, copies.namespace, SITE.trust_domain),
            ),
            server,
        )
        port = server.add_secure_port("localhost:0", ServerCredentials(tls).credentials())
        await server.start()
        standin = WorkloadStandin()  # type: ignore[abstract]
        agent_server = await workload_agent(tmp_path / f"agent-{id(trusted)}.sock", standin)
        identity = WorkloadIdentity(f"unix://{tmp_path / f'agent-{id(trusted)}.sock'}", retry=(0.01, 0.05))
        await standin.answers.put(trusted.answer(f"spiffe://example.org/ns/u6g-agents/sa/{RESOURCE}/c/ae"))
        await identity.start(5)
        env = read_environment(environ(sockets, "ae"))
        configured(AE_BASE, sockets, authority={"address": f"localhost:{port}", "lease": "PT5S"})
        systems = Systems(identity=identity, bindings=MemoryBindings(), gateway=Gateway())
        process = RuntimeProcess(env, read_configuration(env), systems, retry=(0.01, 0.05), readiness_s=0.02)
        try:
            async with logic_serving(Analyst(), "ae", sockets / "logic.sock", pinned(AE_BASE, models=True)):
                await process.start()
                with contextlib.suppress(AssertionError):
                    await until(lambda: process.ready, 3.0)
                ready = process.ready
                await process.stop(1.0)
        finally:
            await identity.stop()
            await agent_server.stop(None)
            await server.stop(None)
        return ready, [r for r, _ in readiness(events)]

    ready, seen = asyncio.run(scenario(domain))
    assert ready and seen[:1] == ["true"]
    ready, seen = asyncio.run(scenario(Authority("example.org")))  # another authority: no trust in common
    assert not ready and seen == []


def test_a_process_that_stops_stays_not_ready_while_its_events_wait(sockets: Path) -> None:
    """The agent host out of reach as the process stops: the reporter holds its events for the whole grace,
    while the readiness is looked at again and again, and the process stays not ready, stopping."""
    _, copies = realized()
    events = Events()

    async def scenario() -> tuple[bool, tuple[str, ...], list[bool]]:
        host, target = await serve(copies, events)
        env = read_environment(environ(sockets, "ae"))
        configured(AE_BASE, sockets, authority={"address": target, "lease": "PT5S"})
        systems = Systems(identity=Plaintext(), bindings=MemoryBindings(), gateway=Gateway())
        process = RuntimeProcess(env, read_configuration(env), systems, retry=(0.01, 0.05), readiness_s=0.01)
        try:
            async with logic_serving(Analyst(), "ae", sockets / "logic.sock", pinned(AE_BASE, models=True)):
                await process.start()
                await until(lambda: process.ready)
                await host.stop(None)
                sent = await process.stop(0.4)
        finally:
            await host.stop(None)
        return sent, process.readiness, list(process._readiness.changes)

    sent, reasons, changes = asyncio.run(scenario())
    assert not sent and reasons == ("stopping",) and changes == [True, False]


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
        "the agent host has not realized the bindings b-0042-88e3ed9f-ms-ae, b-0042-88e3ed9f-ae-de",
    )


def test_a_copy_the_agent_host_does_not_hold_keeps_the_process_from_being_ready(sockets: Path) -> None:
    """The agent host holds the reference agent's generation 4 alone: a process of generation 5 is not
    ready, its copy unknown and its bindings unrealized, and the events it reports wait for a copy, unsent at
    the end of the grace."""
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
                    Fault(FaultKind.POST_PLATFORM_FIELD, "b-0042-88e3ed9f-ms-ae", "a platform field set")
                )
                sent = await process.stop(0.3)
        finally:
            await host.stop(None)
        return found, sent, process.reporter.pending if process.reporter else -1

    found, sent, pending = asyncio.run(scenario())
    assert found == (
        "the authority is unknown: no snapshot of the enforced copy yet",
        "the agent host has not realized the bindings b-0042-88e3ed9f-ms-ae, b-0042-88e3ed9f-ae-de",
    )
    assert not sent and pending == 1 and events.counts == {}


async def serve_on(copies: Any, events: Events, port: int) -> tuple[grpc.aio.Server, str]:
    """The agent host's AuthorityService on the port given, as it comes back after a restart."""
    server = grpc.aio.server()
    demotion = DemotionEngine(copies, copies.cluster, copies.namespace, copies.clock)
    holds = Holds(copies.cluster, copies, copies.namespace, copies.clock, asyncio.Lock())
    realized = Realized(copies.cluster, copies.namespace, SITE.trust_domain)
    authority_pb2_grpc.add_AuthorityServiceServicer_to_server(
        AuthorityServicer(copies, events, demotion, holds, realized), server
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
    found(w, "AuthorityCopy", f"{RESOURCE}-g4")["spec"]["lease"] = "PT0.3S"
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
    changes = [e.reason_code for e in kept if e.kind == Event.READINESS_CHANGED]
    assert changes == ["", "DEM-FAIL-CLOSED", "", ""]  # the stream lost; then ready, then stopping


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
                        await bindings.feed("b-0042-88e3ed9f-ae-de", insight("link-0041", at=now))
                        for _ in range(2)
                    ]
                    await process.stop(5)
        finally:
            await host.stop(None)
        return cycles

    cycles = asyncio.run(scenario())
    assert all(c is not None for c in cycles)
    [(binding, intent)] = bindings.published
    assert binding == "b-0042-88e3ed9f-de-act" and intent["parameters"] == {"profile": "qam-64"}
    assert intent["envelope"]["verdict"]["kind"] == "allow" and intent["envelope"]["verdict"]["token"]
    faults = [e for e in events.latest[(INSTANCE, 4)] if e.kind == Event.CONFORMANCE_FAULT]
    assert [(e.capability, e.reason_code, detail(e)["conformance"]) for e in faults] == [
        ("de", "POST-BOUNDS", "suppressedIntent")
    ]


def test_the_configuration_names_the_monitoring_system_and_the_read_back_of_each_parameter() -> None:
    config = RuntimeConfig.model_validate(DE_BASE)
    read = state_read(config)
    assert read is not None and read.address == "tx-1-link-assurance-0042-88e3ed9f-g4-ms.u6g-agents.svc:8443"
    assert parameter_metrics(read) == {"modulation-profile": "modulation", "tx-power": "tx-power"}
    decision = {k: v for k, v in DE_BASE["decision"].items() if k != "stateRead"}
    assert state_read(RuntimeConfig.model_validate({**DE_BASE, "decision": decision})) is None


def test_a_decision_engines_process_checks_on_the_state_its_monitoring_system_holds(
    server: Server, sockets: Path
) -> None:
    """Item 1.6 (decision of 2026-12-13): where the site gives no state, the Decision Engine reads its
    targets' state through ReadState on the Monitoring System its configuration names, and its post-gate
    checks on it: the constraint on the capacity each link holds, and the largest step from the modulation
    profile its modulation reads back."""
    _, copies = realized()
    events = Events()
    bindings = MemoryBindings()
    now = datetime.now(UTC)
    monitoring = MonitoringRig(at=now)
    for link, capacity in (("link-0041", 510), ("link-0042", 380)):
        monitoring.record(link, MODULATION, "qam-256", event=now, source=DEVICE_STATE, lag=0)
        monitoring.record(link, "transport/metric/capacity@1.2.0", capacity, event=now, lag=0)

    class Decider:
        """One proposal on the subject of each insight it has not yet answered."""

        def __init__(self) -> None:
            self.answered: set[str] = set()

        async def decide(self, request: logic_pb2.DecideRequest) -> logic_pb2.DecideResponse:
            found = []
            for evidence in request.insights:
                if evidence.subject not in self.answered:
                    self.answered.add(evidence.subject)
                    found.append(proposal(evidence.subject, insights=[evidence.envelope.id]))
            return logic_pb2.DecideResponse(proposals=found)

    async def scenario() -> list[Cycle | None]:
        await copies.apply_record(await record(1, "closedLoopFull"))
        host, target = await serve(copies, events)
        flow = grpc.aio.server()
        binding_pb2_grpc.add_FlowServiceServicer_to_server(
            FlowPort(monitoring.runtime.servicer(), None, DIRECT), flow
        )
        port = flow.add_insecure_port("127.0.0.1:0")
        await flow.start()
        env = read_environment(environ(sockets, "de"))
        decision = copy.deepcopy(DE_BASE["decision"])
        decision["stateRead"]["address"] = f"127.0.0.1:{port}"
        try:
            async with endpoint(Clock(now)) as fabric:
                configured(
                    DE_BASE,
                    sockets,
                    authority={"address": target, "lease": "PT5S"},
                    fabric={"address": fabric.address, "mediationDeadline": "PT0.5S"},
                    state={"url": server.url, "prefix": f"u6g:tx-1:tx-1-de-{uuid.uuid4().hex[:12]}:"},
                    decision=decision,
                )
                systems = Systems(identity=Plaintext(), bindings=bindings)
                process = RuntimeProcess(
                    env, read_configuration(env), systems, retry=(0.01, 0.05), readiness_s=0.05
                )
                async with logic_serving(Decider(), "de", sockets / "logic.sock", pinned(DE_BASE)):
                    await process.start()
                    await until(lambda: process.ready)
                    cycles = [
                        await bindings.feed("b-0042-88e3ed9f-ae-de", insight(link, at=now))
                        for link in ("link-0041", "link-0042")
                    ]
                    await process.stop(5)
        finally:
            await flow.stop(None)
            await host.stop(None)
        return cycles

    cycles = asyncio.run(scenario())
    assert all(c is not None for c in cycles)
    [(binding, intent)] = bindings.published
    assert binding == "b-0042-88e3ed9f-de-act" and intent["targets"] == ["link-0041"]
    assert intent["parameters"] == {"profile": "qam-64"} and intent["envelope"]["verdict"]["kind"] == "allow"
    faults = [e for e in events.latest[(INSTANCE, 4)] if e.kind == Event.CONFORMANCE_FAULT]
    assert [(e.capability, e.reason_code, detail(e)["conformance"]) for e in faults] == [
        ("de", "POST-CONSTRAINT", "suppressedIntent")
    ]
    assert monitoring.observations() == [], "the state is read and nothing is published"


def test_a_decision_engines_process_that_loses_its_store_or_its_fabric_is_not_ready_and_says_so(
    server: Server, sockets: Path
) -> None:
    """The loss of the state store or of the fabric binding stops the decisions in the runtime and leaves the
    copy as it is: the process turns not ready with DEM-FAIL-CLOSED, the fabric's loss reported once as a
    BINDING_FAULT, and the store's return makes it ready again."""
    _, copies = realized()
    events = Events()
    now = datetime.now(UTC)

    class Silent:
        async def decide(self, request: logic_pb2.DecideRequest) -> logic_pb2.DecideResponse:
            return logic_pb2.DecideResponse()

    async def scenario() -> list[tuple[str, ...]]:
        await copies.apply_record(await record(1, "closedLoopFull"))
        host, target = await serve(copies, events)
        env = read_environment(environ(sockets, "de"))
        seen: list[tuple[str, ...]] = []
        try:
            async with logic_serving(Silent(), "de", sockets / "logic.sock", pinned(DE_BASE)):
                async with endpoint(Clock(now)) as fabric:
                    configured(
                        DE_BASE,
                        sockets,
                        authority={"address": target, "lease": "PT5S"},
                        fabric={"address": fabric.address, "mediationDeadline": "PT0.5S"},
                        state={"url": server.url, "prefix": f"u6g:tx-1:tx-1-de-{uuid.uuid4().hex[:12]}:"},
                    )
                    systems = Systems(identity=Plaintext(), bindings=MemoryBindings(), states=States())
                    process = RuntimeProcess(
                        env, read_configuration(env), systems, retry=(0.01, 0.05), readiness_s=0.05
                    )
                    await process.start()
                    await until(lambda: process.ready)
                    await asyncio.to_thread(server.stop)
                    await until(lambda: not process.ready)
                    seen.append(process.readiness)
                    await asyncio.to_thread(server.start)
                    await until(lambda: process.ready)
                await until(lambda: not process.ready)
                seen.append(process.readiness)
                await asyncio.sleep(0.3)  # the checks go on while the fabric is away
                await process.stop(5)
        finally:
            if server.process is None:
                server.start()
            await host.stop(None)
        return seen

    store_lost, fabric_lost = asyncio.run(scenario())
    assert len(store_lost) == 1 and store_lost[0].startswith("the state store does not answer: ")
    assert len(fabric_lost) == 1 and fabric_lost[0].startswith("the fabric does not answer: ")
    kept = list(events.latest[(INSTANCE, 4)])
    changes = [(detail(e)["ready"], e.reason_code) for e in kept if e.kind == Event.READINESS_CHANGED]
    assert changes == [
        ("true", ""),
        ("false", "DEM-FAIL-CLOSED"),
        ("true", ""),
        ("false", "DEM-FAIL-CLOSED"),
    ]
    faults = [e for e in kept if e.kind == Event.BINDING_FAULT]
    assert [(e.reason_code, detail(e)["binding"]) for e in faults] == [("DEM-FAIL-CLOSED", "fabric")]
    assert detail(faults[0])["detail"] == fabric_lost[0]


class Degraded(fabric_pb2_grpc.ConflictFabricServicer):
    """A fabric endpoint that answers Health degraded."""

    async def Health(self, request: Any, context: Any) -> fabric_pb2.HealthReply:
        return fabric_pb2.HealthReply(status=fabric_pb2.HealthReply.DEGRADED, resolver="reference")


def test_a_decision_engines_process_whose_fabric_is_degraded_is_not_ready(
    server: Server, sockets: Path
) -> None:
    _, copies = realized()

    class Silent:
        async def decide(self, request: logic_pb2.DecideRequest) -> logic_pb2.DecideResponse:
            return logic_pb2.DecideResponse()

    async def scenario() -> tuple[str, ...]:
        await copies.apply_record(await record(1, "closedLoopFull"))
        host, target = await serve(copies, Events())
        fabric = grpc.aio.server()
        fabric_pb2_grpc.add_ConflictFabricServicer_to_server(Degraded(), fabric)  # type: ignore[abstract]
        port = fabric.add_insecure_port("127.0.0.1:0")
        await fabric.start()
        env = read_environment(environ(sockets, "de"))
        configured(
            DE_BASE,
            sockets,
            authority={"address": target, "lease": "PT5S"},
            fabric={"address": f"127.0.0.1:{port}", "mediationDeadline": "PT0.5S"},
            state={"url": server.url, "prefix": f"u6g:tx-1:tx-1-de-{uuid.uuid4().hex[:12]}:"},
        )
        systems = Systems(identity=Plaintext(), bindings=MemoryBindings(), states=States())
        process = RuntimeProcess(env, read_configuration(env), systems, retry=(0.01, 0.05), readiness_s=0.05)
        try:
            async with logic_serving(Silent(), "de", sockets / "logic.sock", pinned(DE_BASE)):
                await process.start()
                await until(lambda: process.readiness == ("the fabric is DEGRADED",))
                await process.stop(5)
        finally:
            await fabric.stop(None)
            await host.stop(None)
        return process.readiness

    assert asyncio.run(scenario()) == ("the fabric is DEGRADED",)


def test_an_advisory_decision_engines_process_publishes_its_intent_once_an_approver_approves_it(
    server: Server, sockets: Path
) -> None:
    """Section 11.7 end to end: an advisory Decision Engine's process recommends its intent to the agent
    host's approval service, an approver approves it there, and the process, following the decisions, sends
    the intent out formed again with the approval's reference and mediated."""
    _, copies = realized()
    approvals = Approvals(copies, time.time)
    bindings = MemoryBindings()
    now = datetime.now(UTC)

    class Decider:
        async def decide(self, request: logic_pb2.DecideRequest) -> logic_pb2.DecideResponse:
            found = proposal("link-0041")
            found.rationale.insights[:] = [i.envelope.id for i in request.insights]
            return logic_pb2.DecideResponse(proposals=[found])

    async def scenario() -> tuple[Recommended, authority_pb2.ApprovalDecision]:
        await copies.apply_record(await record(1, "advisory"))
        host, target = await serve(copies, Events(), approvals)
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
                    await bindings.feed("b-0042-88e3ed9f-ae-de", insight("link-0041", at=now))
                    await until(lambda: approvals.waiting() != [])
                    assert bindings.published == []
                    (waiting,) = approvals.waiting()
                    decision = approvals.decide(waiting.id, approved=True, approver="operator-1")
                    await until(lambda: bindings.published != [])
                    await process.stop(5)
        finally:
            await host.stop(None)
        return waiting, decision

    waiting, decision = asyncio.run(scenario())
    [(binding, intent)] = bindings.published
    assert binding == "b-0042-88e3ed9f-de-act" and intent["envelope"]["approval"] == decision.approval_ref
    assert intent["envelope"]["verdict"]["kind"] == "allow" and intent["envelope"]["verdict"]["token"]
    assert "approval" not in waiting.document["envelope"] and waiting.instance == INSTANCE
    assert intent["envelope"]["validUntil"] == waiting.document["envelope"]["validUntil"]


def test_a_decision_engines_process_watches_the_decisions_again_once_a_watch_ends_or_fails(
    sockets: Path,
) -> None:
    """After a failed watch the next waits a delay that doubles up to the ceiling; after a watch that ended,
    the first delay."""
    env = read_environment(environ(sockets, "de"))
    configured(DE_BASE, sockets, fabric={"address": "127.0.0.1:1", "mediationDeadline": "PT0.5S"})
    process = RuntimeProcess(
        env,
        read_configuration(env),
        Systems(identity=Plaintext(), bindings=MemoryBindings(), states=States()),
        retry=(0.05, 0.2),
    )
    started: list[float] = []

    class Watching:
        async def watch_approvals(self) -> None:
            started.append(asyncio.get_running_loop().time())
            if len(started) <= 4:
                raise ApprovalsUnavailable("UNAVAILABLE: the agent host restarts")
            if len(started) == 6:
                await asyncio.Event().wait()

    async def scenario() -> list[float]:
        watching = asyncio.ensure_future(process._watch_decisions(Watching()))  # type: ignore[arg-type]
        await until(lambda: len(started) == 6)
        watching.cancel()
        return [later - earlier for earlier, later in itertools.pairwise(started)]

    gaps = asyncio.run(scenario())
    assert all(gap >= wait - 0.005 for gap, wait in zip(gaps, (0.05, 0.1, 0.2, 0.2, 0.05), strict=True))
    assert gaps[3] < 0.4 and gaps[4] < 0.2


# A Monitoring System's process and an Actuator's process together


class Devices:
    """The source sdn-device-state over the controller's devices: each link's modulation and state every
    40 ms."""

    kind = "transport/source/sdn-device-state@2.0.0"

    def __init__(self, controller: Controller) -> None:
        self.controller = controller
        self.opened: list[Any] = []
        self.closed: list[str] = []

    async def open(self, source: Any, scope: Any, creds: Any) -> str:
        self.opened.append((source.name, sorted(scope.objects["mw-link"].ids)))
        return str(source.name)

    async def records(self, session: str) -> AsyncIterator[SourceRecord]:
        while True:
            items = [
                {
                    "object": link,
                    "metric": "catalog://" + metric,
                    "value": str(state[attribute]),
                    "event": datetime.now(UTC).isoformat(),
                }
                for link, state in self.controller.devices.items()
                for metric, attribute in (
                    ("transport/metric/modulation@1.1.0", "modulation-profile"),
                    ("transport/metric/link-state@1.1.0", "link-state"),
                )
            ]
            yield SourceRecord(session, json.dumps(items).encode())
            await asyncio.sleep(0.04)

    async def liveness(self, session: str) -> Liveness:
        return Liveness(True)

    async def close(self, session: str) -> None:
        self.closed.append(session)


class Quiet(Devices):
    """The source sdn-telemetry, alive and without records."""

    kind = "transport/source/sdn-monitoring@1.0.0"

    async def records(self, session: str) -> AsyncIterator[SourceRecord]:
        await asyncio.Event().wait()
        yield SourceRecord(session, b"[]")


class Collector:
    """A Collect logic shaping the JSON records one for one."""

    async def collect(self, request: logic_pb2.CollectRequest) -> logic_pb2.CollectResponse:
        records = []
        for index, batch in enumerate(request.pushed):
            for item in json.loads(batch.data):
                record = logic_pb2.Record(
                    source=batch.source, object=item["object"], metric=item["metric"], source_ref=str(index)
                )
                record.value.string_value = item["value"]
                record.event_time.FromDatetime(datetime.fromisoformat(item["event"]))
                records.append(record)
        return logic_pb2.CollectResponse(records=records)


class Stream:
    """The domain's outcome stream."""

    topic = "u6g.outcomes.tx-1"

    def __init__(self) -> None:
        self.published: list[Mapping[str, Any]] = []

    async def publish(self, document: Mapping[str, Any]) -> None:
        self.published.append(document)


class Translator:
    """The Actuator's Translate over the logic's socket."""

    def __init__(self) -> None:
        self.logic = Translate()

    async def translate(self, request: logic_pb2.TranslateRequest) -> Any:
        return await self.logic.invoke("act", request, 1.0)


def test_an_actuators_process_verifies_through_its_monitoring_systems_process(
    server: Server, sockets: Path
) -> None:
    """The whole read path between two processes: the Monitoring System's opens its sources within its scope
    and serves VerifyRead on its flow port; the Actuator's executes an intent on the controller and verifies
    it through the Monitoring System's flow port, its outcome published on its binding and the domain's
    outcome stream with the Monitoring System's observations as its evidence, and its closure reported to the
    agent host as TRANSACTION_CLOSED."""
    _, copies = realized()
    events = Events()
    controller = Controller()
    devices = Devices(controller)
    observed, acted, stream = MemoryBindings(), MemoryBindings(), Stream()
    (sockets / "ms").mkdir()
    (sockets / "act").mkdir()

    def outcomes() -> list[Mapping[str, Any]]:
        return [d for b, d in acted.published if b == "b-0042-88e3ed9f-act-de" and d.get("final")]

    async def scenario() -> tuple[Mapping[str, Any], set[str]]:
        await copies.apply_record(await record(1, "closedLoopFull"))
        host, target = await serve(copies, events)
        authority = {"address": target, "lease": "PT5S"}
        monitoring = copy.deepcopy(MS_BASE["monitoring"])
        monitoring["scope"]["objects"] = {"mw-link": list(LINKS)}
        ms_env = read_environment(environ(sockets / "ms", "ms"))
        configured(MS_BASE, sockets / "ms", authority=authority, monitoring=monitoring)
        ms_systems = Systems(
            identity=Plaintext(),
            bindings=observed,
            sources={"sdn-telemetry": Quiet(controller), "sdn-device-state": devices},
        )
        ms = RuntimeProcess(
            ms_env, read_configuration(ms_env), ms_systems, retry=(0.01, 0.05), readiness_s=0.05
        )
        keys = sockets / "fabric.jwks.json"
        keys.write_text(json.dumps(KEYS[ISSUER].to_jwks()))
        act_env = read_environment(environ(sockets / "act", "act"))
        try:
            async with (
                logic_serving(Collector(), "ms", sockets / "ms" / "logic.sock", pinned(MS_BASE)),
                logic_serving(Translator(), "act", sockets / "act" / "logic.sock", pinned(ACT_BASE)),
            ):
                await ms.start()
                actuation = copy.deepcopy(ACT_BASE["actuation"])
                actuation["readBack"] = {"address": f"127.0.0.1:{ms.port}"}
                actuation["issuers"] = [{"issuer": ISSUER, "keySet": str(keys)}]
                configured(
                    ACT_BASE,
                    sockets / "act",
                    authority=authority,
                    actuation=actuation,
                    state={"url": server.url, "prefix": f"u6g:tx-1:tx-1-act-{uuid.uuid4().hex[:12]}:"},
                )
                act_systems = Systems(
                    identity=Plaintext(), bindings=acted, adapter=controller, outcomes=stream
                )
                act = RuntimeProcess(
                    act_env, read_configuration(act_env), act_systems, retry=(0.01, 0.05), readiness_s=0.05
                )
                await act.start()
                await until(lambda: ms.ready and act.ready)
                await acted.feed("b-0042-88e3ed9f-de-act", await signed_intent("link-0041"))
                await until(lambda: len(outcomes()) == 1, within=10)
                await act.stop(5)
                await ms.stop(5)
        finally:
            await host.stop(None)
        return outcomes()[0], {d["envelope"]["id"] for _, d in observed.published}

    feedback, observations = asyncio.run(scenario())
    assert devices.opened == [("sdn-device-state", sorted(LINKS))] and devices.closed == ["sdn-device-state"]
    assert (feedback["outcome"], feedback["reasonCode"]) == ("acknowledgedVerified", "ACT-OK")
    assert [d for d in stream.published if d.get("final")] == [feedback]
    evidence = set(feedback["verification"]["evidence"])
    assert evidence and evidence <= observations
    assert controller.devices["link-0041"]["modulation-profile"] == "qam-64"
    kept = list(events.latest[(INSTANCE, 4)])
    closed = [e for e in kept if e.kind == Event.TRANSACTION_CLOSED]
    assert [(e.capability, e.reason_code, detail(e)["outcome"]) for e in closed] == [
        ("act", "ACT-OK", "acknowledgedVerified")
    ]
    ready = {(e.capability, detail(e)["ready"]) for e in kept if e.kind == Event.READINESS_CHANGED}
    assert ready == {("ms", "true"), ("ms", "false"), ("act", "true"), ("act", "false")}
