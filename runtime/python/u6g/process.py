"""The process that hosts a capability's runtime in its pod (specification Section 15;
docs/design/runtime-process.md).

The agent host gives the runtime container its environment, the runtime configuration at the path U6G_CONFIG
names, the volume of sockets it shares with the logic container and the node's SPIRE socket. The process reads
the environment and the configuration, refusing them with every problem found, and starts in this order:

1. the reporter of events (u6g.runtime.events), so that whatever follows can report;
2. the authority client on the configuration's authority address, its AUTHORITY_UNKNOWN going to the reporter;
3. the logic client on the logic's socket;
4. the capability's runtime and its pipeline, the fault log handing each fault to the reporter and the
   runtime's situations going to it too;
5. the flow port on U6G_PORT: the FlowService with GateCheck;
6. the bindings, each input delivered to the pipeline and each output published on its binding, the binding
   layer following each set of the bindings the agent host realized for the capability, which the process
   watches on WatchBindings from the start (u6g.authority.bindings; decision of 2026-12-13). Each set moves
   the binding records the pipeline fences generations by, which refresh on GetBindings before a message of a
   newer generation is taken ([FW] 3.11; u6g.runtime.records).

The site's systems come as ports (Systems): the identity that gives the clients' credentials and serves the
flow port, the binding layer, a Monitoring System's source adapters and their credentials, a Decision Engine's
current state of its targets where its agent realizes no Monitoring System, an Actuator's controller adapter
and its domain's outcome stream. A Decision Engine reaches its fabric on the configuration's fabric address
and its approval service on the agent host's, whose decisions it follows from its start, and reads its
targets' state through ReadState on the Monitoring System the configuration names (u6g.de.states; decision of
2026-12-13); an Actuator reads back through the Monitoring System the configuration names. A Monitoring System
opens its sources as it starts and serves VerifyRead and ReadState on its flow port; an Actuator resumes the
transactions its state store holds.

The process is ready once its copy is known, its state store answers and its fabric serves where the
capability has them, the logic answered Describe with the build the descriptor pins, and its bindings are
open, the binding layer following a set that holds every binding the configuration names; each change of
readiness goes to the agent host as READINESS_CHANGED, with DEM-FAIL-CLOSED where the
copy's stream, the state store or the fabric binding was lost, and the fabric's loss also as a BINDING_FAULT,
once each time. stop takes no more sets of the realized bindings, lets the binding layer end the one it is
following, and closes the bindings, so that no input arrives and the cycles in flight end, then the flow
port, gives the reporter the rest of the grace to send what it holds, and closes the rest in the reverse order
of the start.

The identity is u6g.identity.WorkloadIdentity, from the node's SPIRE agent; every channel the process opens
follows its rotation (u6g.identity.channel_of). The adapters come from the configuration's settings of each
source and of the controller binding (u6g.runtime.adapters); the image's entrypoint follows."""

import asyncio
import contextlib
import logging
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

import grpc
import grpc.aio
import yaml
from pydantic import ValidationError

from u6g.act import ActuatorRuntime, GrpcReadBack, SouthboundAdapter
from u6g.act import check_settings as actuation_settings
from u6g.ae import AnalyticsRuntime, FeatureSource, ModelGateway
from u6g.ae.features import FeatureReads
from u6g.ae.models import ServedModels
from u6g.authority.bindings import BindingsClient, RealizedSet
from u6g.authority.client import AuthorityClient
from u6g.authority.v1 import authority_pb2
from u6g.binding.flows import DIRECT, FlowPort, Flows, Report
from u6g.binding.v1 import binding_pb2_grpc
from u6g.de import (
    ApprovalsUnavailable,
    DecisionRuntime,
    FabricRefused,
    FabricUnavailable,
    GrpcApprovals,
    GrpcFabric,
    GrpcStateRead,
    StateSource,
)
from u6g.fabric.v1 import fabric_pb2
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig, StateRead
from u6g.identity import channel_of, target_of
from u6g.ms import Credentials, FlowServicer, MonitoringRuntime, SourceAdapter
from u6g.names import InstanceName, catalog_identity
from u6g.runtime import CapabilityPipeline, Fault, FaultKind, FaultLog, Inbound
from u6g.runtime.config import duration_seconds
from u6g.runtime.events import CAPABILITIES, EventReporter, Origin
from u6g.runtime.gate import GateServicer
from u6g.runtime.gateway import RuntimeGatewayServicer, serve_gateway
from u6g.runtime.logic import BuildCheck, LogicClient, LogicError, check_build
from u6g.runtime.pipeline import Bindings, Cycle
from u6g.runtime.records import BindingRecords
from u6g.state import StateStore, StoreUnavailable
from u6g.stream import OutcomeSink

VARIABLES = (
    "U6G_CONFIG",
    "U6G_INSTANCE",
    "U6G_CAPABILITY",
    "U6G_GENERATION",
    "U6G_PORT",
    "U6G_LOGIC_SOCKET",
    "U6G_GATEWAY_SOCKET",
    "SPIFFE_ENDPOINT_SOCKET",
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "U6G_LOG_LEVEL",
)
"""The pod's environment, every variable the agent host sets (specification Annex B)."""
LOG_LEVELS = ("debug", "info", "warning", "error")
HOSTED = CAPABILITIES
"""The capabilities the process hosts."""
READINESS_S = 1.0
"""How often the process looks at its readiness."""
FAIL_CLOSED = "DEM-FAIL-CLOSED"
"""The reason code of a process that is not ready as it lost its copy's stream, its state store or its fabric
binding: its decisions stop in the runtime, and its copy stays as it is."""

logger = logging.getLogger(__name__)


class ProcessRefused(ValueError):
    """An environment or a configuration the process does not start with: every problem found."""

    def __init__(self, problems: list[str]) -> None:
        super().__init__("; ".join(problems))
        self.problems = problems


@dataclass(frozen=True)
class Environment:
    """The pod's environment, as the agent host sets it."""

    config: Path
    instance: str
    capability: str
    generation: int
    port: int
    logic_socket: str
    gateway_socket: str
    spiffe_socket: str
    collector: str
    log_level: str


def read_environment(environ: Mapping[str, str]) -> Environment:
    """The pod's environment; ProcessRefused with every variable missing or malformed."""
    problems = [f"{name} is not set" for name in VARIABLES if not environ.get(name)]
    if problems:
        raise ProcessRefused(problems)
    instance, capability = environ["U6G_INSTANCE"], environ["U6G_CAPABILITY"]
    try:
        InstanceName.parse(instance)
    except ValueError as err:
        problems.append(f"U6G_INSTANCE {instance!r}: {err}")
    if capability not in CAPABILITIES:
        problems.append(f"U6G_CAPABILITY {capability!r} is none of {', '.join(CAPABILITIES)}")
    numbers: dict[str, int] = {}
    for name, highest in (("U6G_GENERATION", None), ("U6G_PORT", 65535)):
        text = environ[name]
        if text.isdigit() and int(text) >= 1 and (highest is None or int(text) <= highest):
            numbers[name] = int(text)
        else:
            bound = "from 1" if highest is None else f"from 1 to {highest}"
            problems.append(f"{name} {text!r} is not a whole number {bound}")
    for name in ("U6G_LOGIC_SOCKET", "U6G_GATEWAY_SOCKET"):
        if not environ[name].startswith("/"):
            problems.append(f"{name} {environ[name]!r} is not the absolute path of a socket")
    try:
        target_of(environ["SPIFFE_ENDPOINT_SOCKET"])
    except ValueError as err:
        problems.append(f"SPIFFE_ENDPOINT_SOCKET: {err}")
    if environ["U6G_LOG_LEVEL"] not in LOG_LEVELS:
        problems.append(f"U6G_LOG_LEVEL {environ['U6G_LOG_LEVEL']!r} is none of {', '.join(LOG_LEVELS)}")
    if problems:
        raise ProcessRefused(problems)
    return Environment(
        config=Path(environ["U6G_CONFIG"]),
        instance=instance,
        capability=capability,
        generation=numbers["U6G_GENERATION"],
        port=numbers["U6G_PORT"],
        logic_socket=environ["U6G_LOGIC_SOCKET"],
        gateway_socket=environ["U6G_GATEWAY_SOCKET"],
        spiffe_socket=environ["SPIFFE_ENDPOINT_SOCKET"],
        collector=environ["OTEL_EXPORTER_OTLP_ENDPOINT"],
        log_level=environ["U6G_LOG_LEVEL"],
    )


def read_configuration(env: Environment) -> RuntimeConfig:
    """The runtime configuration the environment names; ProcessRefused with every problem: a file that cannot
    be read, a configuration that does not hold its schema, or one of another instance, capability or
    generation than the environment's."""
    try:
        data = yaml.safe_load(env.config.read_text())
    except (OSError, yaml.YAMLError) as err:
        raise ProcessRefused([f"the configuration {env.config}: {err}"]) from err
    try:
        config = RuntimeConfig.model_validate(data)
    except ValidationError as err:
        problems = [f"/{'/'.join(map(str, e['loc']))}: {e['msg']}" for e in err.errors()]
        raise ProcessRefused([f"the configuration {env.config} {p}" for p in problems]) from err
    problems = []
    for name, found, expected in (
        ("instance", str(config.instance), env.instance),
        ("capability", str(config.capability), env.capability),
        ("generation", int(config.generation), env.generation),
    ):
        if found != expected:
            problems.append(f"the configuration names the {name} {found!r}, the environment {expected!r}")
    if problems:
        raise ProcessRefused(problems)
    return config


# The site's systems


class Identity(Protocol):
    """The runtime's identity: the credentials of its clients, and the port it serves its flows on
    (u6g.identity.WorkloadIdentity, from the Workload API)."""

    @property
    def version(self) -> int:
        """Changes when the credentials do: a client's channel opens again with the new ones."""
        ...

    def channel_credentials(self) -> grpc.ChannelCredentials | None:
        """The credentials of a client's channel as they stand; None for a channel without TLS."""
        ...

    def serve_port(self, server: grpc.aio.Server, address: str) -> int:
        """Adds the flow port to the server, answering the port bound."""
        ...


Deliver = Callable[[Inbound], Awaitable[Cycle | None]]


class BindingLayer(Protocol):
    """The bindings the binding manager realized for the capability (u6g.binding.flows): open delivers each
    input message to deliver, and answers the side that publishes the outputs, each failure of a binding going
    to report; follow takes each set of the realized bindings, opening each binding it does not hold open,
    opening again each whose realization changed and closing each the set left; flows serves the bindings the
    runtime serves on its flow port, where the layer serves any; close stops the inputs and waits for the
    deliveries in flight."""

    async def open(self, config: RuntimeConfig, deliver: Deliver, report: Report) -> Bindings: ...

    async def follow(self, realized: RealizedSet) -> None: ...

    def flows(self) -> Flows | None: ...

    async def close(self) -> None: ...


@dataclass
class Systems:
    """What the site gives the process beside its environment and configuration."""

    identity: Identity
    bindings: BindingLayer
    sources: Mapping[str, SourceAdapter] | None = None
    """A Monitoring System's source adapters, by the names its configuration gives its sources."""
    credentials: Credentials | None = None
    """The read-only credentials of a Monitoring System's sources, from OpenBao."""
    states: StateSource | None = None
    """The current state of the targets, for a Decision Engine whose configuration names no Monitoring System
    to read it from; where given, it is the state the Decision Engine reads."""
    features: FeatureSource | None = None
    """The feature gateway, for an Analytics Engine where it reads features."""
    gateway: ModelGateway | None = None
    """The model and feature gateways' confirmation for the activation gate, for an Analytics Engine."""
    feature_reads: FeatureReads | None = None
    """The reads of the feature set the descriptor pins, which the logic's GetFeatures goes through, for an
    Analytics Engine that pins one."""
    models: ServedModels | None = None
    """The models the AI/ML domain serves outside the logic, which the logic's Infer goes through, for an
    Analytics Engine with such models."""
    adapter: SouthboundAdapter | None = None
    """An Actuator's adapter of its controller binding."""
    outcomes: OutcomeSink | None = None
    """An Actuator's domain outcome stream."""


def state_read(config: RuntimeConfig) -> StateRead | None:
    """The Monitoring System a Decision Engine reads its targets' state from, where the configuration names
    one."""
    return config.decision.state_read if config.decision is not None else None


def parameter_metrics(read: StateRead) -> dict[str, str]:
    """The metric that reads back each control parameter, under the parameter's attribute: the last part of
    its catalog identity."""
    return {catalog_identity(str(p.parameter)).rsplit("/", 1)[-1]: str(p.metric) for p in read.parameters}


def needs(capability: str, config: RuntimeConfig, systems: Systems) -> list[str]:
    """What the capability needs of its configuration and of the site that it lacks."""
    problems = []
    if capability not in HOSTED:
        problems.append(f"the process hosts {', '.join(HOSTED)}; the {capability} follows")
    if capability == "ms":
        declared = [str(s.name) for s in (config.monitoring.sources if config.monitoring is not None else [])]
        given = set(systems.sources or {})
        missing = [name for name in declared if name not in given]
        if config.monitoring is None:
            problems.append("a Monitoring System needs its monitoring settings: the configuration has none")
        if missing:
            problems.append(
                f"a Monitoring System needs the adapters of its sources {missing}: the site gives none"
            )
    if capability == "de" and systems.states is None and state_read(config) is None:
        problems.append(
            "a Decision Engine needs the current state of its targets: the site gives none and the"
            " configuration names no Monitoring System to read it from"
        )
    if capability == "de" and config.fabric is None:
        problems.append("a Decision Engine needs the fabric's address: the configuration names none")
    if capability == "act" and config.actuation is None:
        problems.append("an Actuator needs its actuation settings: the configuration has none")
    if capability == "act" and systems.adapter is None:
        problems.append("an Actuator needs the adapter of its controller binding: the site gives none")
    return problems


class _Outputs:
    """The pipeline's side of the outputs, published once the bindings are open; refused before."""

    def __init__(self) -> None:
        self.bindings: Bindings | None = None

    async def publish(self, binding: str, document: Mapping[str, Any]) -> None:
        if self.bindings is None:
            raise RuntimeError(f"the binding {binding} is not open")
        await self.bindings.publish(binding, document)


@dataclass
class _Readiness:
    ready: bool = False
    reasons: tuple[str, ...] = ("starting",)
    changes: list[bool] = field(default_factory=list)


class RuntimeProcess:
    """One capability's runtime in its pod, started and stopped in the order of the module's docstring."""

    def __init__(
        self,
        env: Environment,
        config: RuntimeConfig,
        systems: Systems,
        *,
        wall: Callable[[], float] = time.time,
        retry: tuple[float, float] = (0.05, 2.0),
        readiness_s: float = READINESS_S,
    ) -> None:
        problems = needs(env.capability, config, systems)
        if problems:
            raise ProcessRefused(problems)
        self.env = env
        self.config = config
        self.systems = systems
        self.origin = Origin(env.instance, env.generation, env.capability)
        self._wall = wall
        self._retry = retry
        self._readiness_s = readiness_s
        self._outputs = _Outputs()
        self._channels: list[grpc.aio.Channel] = []
        self._tasks: list[asyncio.Task[None]] = []
        self._readiness = _Readiness()
        self._build: BuildCheck | None = None
        self._accepting = False
        self._stopping = False
        self.faults = FaultLog()
        self.reporter: EventReporter | None = None
        self.authority: AuthorityClient | None = None
        self.realized: BindingsClient | None = None
        self.records = BindingRecords.of(config, refresh=self._refreshed)
        """The binding records of the capability's inputs, moved by each set of the realized bindings the
        client takes."""
        self._followed: RealizedSet | None = None
        self._following: asyncio.Task[None] | None = None
        self.logic: LogicClient | None = None
        self.store: StateStore | None = None
        self._fabric: GrpcFabric | None = None
        self._fabric_lost = False
        self.runtime: MonitoringRuntime | AnalyticsRuntime | DecisionRuntime | ActuatorRuntime | None = None
        self.pipeline: CapabilityPipeline | None = None
        self.server: grpc.aio.Server | None = None
        self.port: int | None = None
        self.gateway: grpc.aio.Server | None = None
        """The runtime's gateway on the gateway socket, the logic's route out."""

    @property
    def ready(self) -> bool:
        return self._readiness.ready

    @property
    def readiness(self) -> tuple[str, ...]:
        """Why the process is not ready; empty once it is."""
        return self._readiness.reasons

    def _channel(self, address: str) -> grpc.aio.Channel:
        channel = channel_of(address, self.systems.identity)
        self._channels.append(channel)
        return channel

    # Starting

    async def start(self) -> None:
        config, env = self.config, self.env
        credentials = self.systems.identity
        address = str(config.authority.address)
        self.reporter = EventReporter(address, self.origin, credentials=credentials, retry=self._retry)
        self._tasks.append(asyncio.ensure_future(self.reporter.run()))
        self.authority = AuthorityClient(
            address,
            instance=env.instance,
            capability=env.capability,
            generation=env.generation,
            events=self.reporter.report,
            retry=self._retry,
            credentials=credentials,
        )
        self._tasks.append(asyncio.ensure_future(self.authority.run()))
        self.realized = BindingsClient(
            address,
            instance=env.instance,
            capability=env.capability,
            generation=env.generation,
            retry=self._retry,
            records=self.records,
            credentials=credentials,
        )
        self._tasks.append(asyncio.ensure_future(self.realized.run()))
        self.gateway = await self._serve_gateway()
        self.logic = LogicClient(env.logic_socket)
        servicer = await self._assemble(self.reporter, self.authority, self.logic)
        self.server = grpc.aio.server()
        port = FlowPort(servicer, self.systems.bindings.flows(), DIRECT)
        binding_pb2_grpc.add_FlowServiceServicer_to_server(port, self.server)
        self.port = self.systems.identity.serve_port(self.server, f"[::]:{env.port}")
        await self.server.start()
        self._accepting = True
        self._outputs.bindings = await self.systems.bindings.open(config, self._deliver, self._binding_fault)
        self._following = asyncio.ensure_future(self._follow_bindings(self.realized))
        self._tasks.append(self._following)
        self._tasks.append(asyncio.ensure_future(self._watch_readiness()))
        logger.info("%s of %s generation %d started", env.capability, env.instance, env.generation)

    async def _serve_gateway(self) -> grpc.aio.Server:
        """The runtime's gateway on its socket: the feature set the descriptor pins, where the capability
        reads one, and the models served outside the logic, where it calls them."""
        analytics = self.config.analytics
        pinned = analytics.feature_set if analytics is not None else None
        store = analytics.feature_store if analytics is not None else None
        reads = self.systems.feature_reads
        within = duration_seconds(str(store.refresh)) if store is not None else 0.0
        servicer = RuntimeGatewayServicer(
            reads, str(pinned.service) if pinned is not None else None, within, models=self.systems.models
        )
        try:
            return await serve_gateway(servicer, self.env.gateway_socket)
        except (RuntimeError, OSError) as err:
            socket = self.env.gateway_socket
            raise ProcessRefused(
                [f"U6G_GATEWAY_SOCKET: the socket {socket} cannot be served: {err}"]
            ) from err

    async def _assemble(
        self, reporter: EventReporter, authority: AuthorityClient, logic: LogicClient
    ) -> GateServicer:
        """The capability's runtime and pipeline, and the servicer of its flow port."""
        config, systems = self.config, self.systems
        faults = self.faults = FaultLog(listener=reporter.fault)
        if self.env.capability == "ms":
            monitoring = MonitoringRuntime(
                config,
                logic=logic,
                bindings=self._outputs,
                faults=faults,
                report=reporter.situation,
                sources=systems.sources,
                credentials=systems.credentials,
            )
            self.runtime = monitoring
            await monitoring.start()
            return FlowServicer(monitoring)
        if self.env.capability == "act":
            adapter = systems.adapter
            if adapter is None:
                raise ProcessRefused(["an Actuator needs the adapter of its controller binding"])
            self.store = await StateStore.open(str(config.state.url), str(config.state.prefix))
            reads = self._channel(actuation_settings(config).read_back)
            actuation = ActuatorRuntime(
                config,
                faults=faults,
                report=reporter.situation,
                store=self.store,
                adapter=adapter,
                logic=logic,
                authority=authority,
                bindings=self._outputs,
                read_back=GrpcReadBack(reads, instance=self.env.instance, generation=self.env.generation),
                outcomes=systems.outcomes,
            )
            self.runtime = actuation
            self.pipeline = CapabilityPipeline(
                config,
                logic,
                pre_gate=actuation.pre_gate,
                post_gate=actuation.post_gate,
                envelope=actuation.envelope,
                bindings=self._outputs,
                failure_policy=actuation.failure_policy,
                authority=authority,
                records=self.records,
                faults=faults,
            )
            resumed = await actuation.start()
            if resumed:
                logger.info("the Actuator resumed the transactions of %s", ", ".join(sorted(resumed)))
            return GateServicer(actuation.gate_checks())
        if self.env.capability == "ae":
            analytics = AnalyticsRuntime(
                config,
                faults=faults,
                report=reporter.situation,
                features=systems.features,
                gateway=systems.gateway,
            )
            self.runtime = analytics
            self.pipeline = CapabilityPipeline(
                config,
                logic,
                pre_gate=analytics.pre_gate,
                post_gate=analytics.post_gate,
                envelope=analytics.envelope,
                bindings=self._outputs,
                failure_policy=analytics.failure_policy,
                authority=authority,
                records=self.records,
                faults=faults,
            )
            return GateServicer(analytics.gate_checks(logic))
        states, fabric, read = systems.states, config.fabric, state_read(config)
        if states is None and read is not None:
            states = GrpcStateRead(
                self._channel(str(read.address)),
                instance=self.env.instance,
                generation=self.env.generation,
                parameters=parameter_metrics(read),
                timeout_s=duration_seconds(str(config.deadline)),
            )
        if states is None or fabric is None:
            raise ProcessRefused(
                ["a Decision Engine needs the state of its targets and the fabric's address"]
            )
        self.store = await StateStore.open(str(config.state.url), str(config.state.prefix))
        decision = DecisionRuntime(
            config,
            faults=faults,
            report=reporter.situation,
            store=self.store,
            fabric=self._fabric_of(str(fabric.address)),
            states=states,
            authority=authority,
            bindings=self._outputs,
            approvals=GrpcApprovals(self._channel(str(config.authority.address))),
        )
        self.runtime = decision
        self._tasks.append(asyncio.ensure_future(self._watch_decisions(decision)))
        self.pipeline = CapabilityPipeline(
            config,
            logic,
            pre_gate=decision.pre_gate,
            post_gate=decision.post_gate,
            envelope=decision.envelope,
            bindings=self._outputs,
            failure_policy=decision.failure_policy,
            authority=authority,
            mediation=decision.mediation,
            records=self.records,
            faults=faults,
        )
        return GateServicer(decision.gate_checks(logic))

    async def _watch_decisions(self, decision: DecisionRuntime) -> None:
        """Follows the approval service's decisions on the instance's recommendations, watching again once the
        stream ends, and after a failed watch after a delay that doubles up to the ceiling."""
        first, ceiling = self._retry
        delay = first
        while True:
            try:
                await decision.watch_approvals()
            except ApprovalsUnavailable as err:
                logger.info("the approval service's decisions: %s; watched again in %.2f s", err, delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, ceiling)
                continue
            delay = first
            await asyncio.sleep(delay)

    async def _follow_bindings(self, realized: BindingsClient) -> None:
        """Hands each set of the realized bindings to the binding layer, as the agent host sends them."""
        async for found in realized.sets():
            await self.systems.bindings.follow(found)
            self._followed = found
            logger.info(
                "%s follows the bindings of version %d: %s",
                self.env.capability,
                found.version,
                ", ".join(sorted(found.bindings)) or "none",
            )

    async def _refreshed(self) -> Mapping[str, int] | None:
        """The binding records as the agent host holds them now, on GetBindings; None before the client of
        the realized bindings starts and where the agent host did not answer."""
        found = await self.realized.refresh() if self.realized is not None else None
        return found.generations if found is not None else None

    def _binding_fault(self, binding: str, detail: str) -> None:
        """A failure of one of the bindings, to the agent host as a BINDING_FAULT."""
        if self.reporter is None:
            return
        fault = authority_pb2.RuntimeEvent.BINDING_FAULT
        detail_of = {"binding": binding, "detail": detail}
        self.reporter.report(self.origin.event(fault, "", self._wall(), detail_of))

    def _unrealized(self) -> list[str]:
        """The bindings the configuration names that the set the binding layer follows lacks."""
        named = [str(b.binding) for b in self.config.inputs] + [str(b.binding) for b in self.config.outputs]
        return named if self._followed is None else self._followed.lacks(named)

    async def _deliver(self, inbound: Inbound) -> Cycle | None:
        """One input message through the pipeline; none once the process stops taking inputs."""
        if not self._accepting or self.pipeline is None:
            return None
        return await self.pipeline.on_input(inbound)

    # Readiness

    async def _watch_readiness(self) -> None:
        while True:
            await self.check_readiness()
            await asyncio.sleep(self._readiness_s)

    async def check_readiness(self) -> bool:
        """Looks at the readiness, reporting READINESS_CHANGED where it changed. A process that stops stays
        not ready, whatever a look begun before the stop finds."""
        reasons: list[str] = []
        view = self.authority.snapshot() if self.authority is not None else None
        if view is None or not view.known:
            reasons.append(f"the authority is unknown: {view.unknown if view is not None else 'no client'}")
        closed = bool(reasons)
        if self.store is not None:
            try:
                await self.store.ping()
            except StoreUnavailable as err:
                reasons.append(f"the state store does not answer: {err}")
                closed = True
        fabric = await self._check_fabric()
        if fabric:
            reasons.append(fabric)
            closed = True
        build = await self._check_build()
        if build:
            reasons.append(build)
        if self._outputs.bindings is None:
            reasons.append("the bindings are not open")
        unrealized = self._unrealized()
        if unrealized:
            reasons.append(f"the agent host has not realized the bindings {', '.join(unrealized)}")
        ready = not reasons
        if self._stopping:
            return False
        if ready != self._readiness.ready or (not ready and tuple(reasons) != self._readiness.reasons):
            changed = ready != self._readiness.ready
            self._readiness = _Readiness(ready, tuple(reasons), self._readiness.changes)
            if changed:
                self._readiness.changes.append(ready)
                self._report_readiness(ready, reasons, FAIL_CLOSED if closed else "")
        return ready

    def _fabric_of(self, address: str) -> GrpcFabric:
        self._fabric = GrpcFabric(self._channel(address))
        return self._fabric

    async def _check_fabric(self) -> str:
        """Why the fabric binding fails, empty where it serves or the capability has none; each time it stops
        serving, a BINDING_FAULT goes to the agent host."""
        if self._fabric is None or self.config.fabric is None:
            return ""
        deadline = duration_seconds(str(self.config.fabric.mediation_deadline))
        try:
            reply = await self._fabric.health(deadline)
            status = fabric_pb2.HealthReply.Status.Name(reply.status)
            found = "" if reply.status == fabric_pb2.HealthReply.SERVING else f"the fabric is {status}"
        except (FabricUnavailable, FabricRefused) as err:
            found = f"the fabric does not answer: {err}"
        if found and not self._fabric_lost and self.reporter is not None:
            detail = {"binding": "fabric", "detail": found}
            fault = authority_pb2.RuntimeEvent.BINDING_FAULT
            self.reporter.report(self.origin.event(fault, FAIL_CLOSED, self._wall(), detail))
        self._fabric_lost = bool(found)
        return found

    async def _check_build(self) -> str:
        """Asks the logic for its build until it answers, and compares the answer with the descriptor's pins
        once: a build of another digest stays, as the pod's image does. Empty where the build passed."""
        if self._build is not None:
            return "" if self._build.passed else "the logic's build: " + "; ".join(self._build.mismatches)
        if self.logic is None:
            return "the logic is not reached yet"
        deadline = duration_seconds(str(self.config.deadline))
        try:
            answer = await asyncio.wait_for(self.logic.describe(deadline), deadline)
        except (LogicError, TimeoutError) as err:
            return f"the logic does not answer Describe: {err}"
        self._build = check_build(answer, self.config)
        if not self._build.passed:
            self.faults.record(Fault(FaultKind.GATE_MODEL, None, "; ".join(self._build.mismatches)))
        return await self._check_build()

    def _report_readiness(self, ready: bool, reasons: list[str], code: str = "") -> None:
        if self.reporter is None:
            return
        detail = {"ready": "true" if ready else "false", "reasons": "; ".join(reasons)}
        event = self.origin.event(authority_pb2.RuntimeEvent.READINESS_CHANGED, code, self._wall(), detail)
        self.reporter.report(event)
        logger.info("%s ready: %s %s", self.env.capability, ready, "; ".join(reasons))

    # Stopping

    async def stop(self, grace_s: float) -> bool:
        """Stops in the reverse order of the start within the grace; True where the reporter sent every event
        it held."""
        loop = asyncio.get_running_loop()
        until = loop.time() + grace_s
        self._stopping = True
        self._accepting = False
        if self.realized is not None:
            await self.realized.stop()
        if self._following is not None:
            await asyncio.wait({self._following}, timeout=max(0.0, until - loop.time()))
            self._following.cancel()
        await self.systems.bindings.close()
        if isinstance(self.runtime, MonitoringRuntime):
            await self.runtime.stop()
        elif isinstance(self.runtime, ActuatorRuntime):
            await self.runtime.engine.stop()
        if self.ready:
            self._readiness = _Readiness(False, ("stopping",), self._readiness.changes)
            self._readiness.changes.append(False)
            self._report_readiness(False, ["stopping"])
        if self.server is not None:
            await self.server.stop(max(0.0, until - asyncio.get_running_loop().time()) / 2)
        if self.gateway is not None:
            await self.gateway.stop(max(0.0, until - asyncio.get_running_loop().time()) / 2)
        sent = True
        if self.reporter is not None:
            sent = await self.reporter.drain(max(0.0, until - asyncio.get_running_loop().time()))
        if self.authority is not None:
            await self.authority.stop()
        if self.reporter is not None:
            await self.reporter.stop()
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        if self.logic is not None:
            await self.logic.close()
        if self.store is not None:
            await self.store.close()
        for channel in self._channels:
            await channel.close()
        logger.info(
            "%s of %s generation %d stopped", self.env.capability, self.env.instance, self.env.generation
        )
        return sent


__all__ = [
    "HOSTED",
    "VARIABLES",
    "BindingLayer",
    "Deliver",
    "Environment",
    "Identity",
    "ProcessRefused",
    "RuntimeProcess",
    "Systems",
    "read_configuration",
    "read_environment",
]
