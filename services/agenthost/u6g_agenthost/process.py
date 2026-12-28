"""The agent host's process (specification Section 15): python -m u6g_agenthost run --config <file> reads its
configuration (schemas/agenthost/agenthost-config.schema.json), refusing it with every problem found, builds
the domain's systems and serves, in one event loop:

- the operator (u6g_agenthost.operator), Kopf over the agents' namespace, with its liveness endpoint;
- the AuthorityService (u6g_agenthost.service) on its address, with mutual TLS where the configuration gives
  the files, and beside it the ApprovalService (u6g_agenthost.approvals), its recommendations expiring as
  their validity ends;
- the endpoint on the bus (u6g_agenthost.lifecycle): the feasibility request, the requests to start and stop
  an agent, and the reports.

The files the configuration names (the AI/ML domains' key sets, the catalog, the TLS files) are read before
anything connects, and every problem found in them refuses the configuration with the problems of its form.
Renewed TLS files are read again once they hold together: the AuthorityService's at its next handshake, the
bus's clients' at their next connection (u6g_agenthost.tls).
The operator starts first, so that a realization the agent host stopped during is reported by it; then the
agents' topics, the bus, the service and the bus's endpoint, which gives the answers a stop left owed. SIGTERM
and SIGINT stop them in the reverse order, the endpoint's procedures first, the operator last, once the others
have stopped: Kopf cancels, as it ends, every task of the event loop begun after its start.

Each system the agent host acts on is the one the configuration names: the bus's administration for the
agents' topics, the OCI registry (u6g_agenthost.registry) or files (u6g_agenthost.files) for the admitted
descriptors, the agent host's own feasibility answers or files for the placements, and the stand-ins of
u6g_agenthost.memory for the systems whose site side follows, which keep what they hold in memory alone. The
feasibility answers take the domain's facts from the configuration: the tiers the site offers, the controllers
the domain reaches, the fabric's verdict latency and the runtimes' overhead."""

import asyncio
import contextlib
import io
import json
import logging
import re
import signal
import ssl
import tarfile
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

import grpc
import grpc.aio
import yaml
from opentelemetry import metrics
from pydantic import ValidationError
from u6g import telemetry
from u6g.authority.v1 import authority_pb2_grpc
from u6g.fabric.token import KeySet
from u6g.generated.agenthost.agenthost_config_schema import (
    AgentHostBasicAuth,
    AgentHostCatalogSnapshot,
    AgentHostConfig,
    AgentHostDirectory,
    AgentHostEventStream,
    AgentHostFlowLinks,
    AgentHostRegistry,
    AgentHostSpire,
)
from u6g.generated.bus.message_schema import BusMessage
from u6g.runtime.config import duration_seconds
from u6g.stream import KafkaProducer
from u6g_adapters_idmo.bus import Handler, ManagementBus
from u6g_adapters_idmo.kafka import KafkaBus, KafkaTopics

from u6g_agenthost import holds, operator, tls
from u6g_agenthost.approvals import Approvals, ApprovalServicer
from u6g_agenthost.configuration import IndexCatalog, Site
from u6g_agenthost.copies import Copies, instrument
from u6g_agenthost.demotion import DemotionEngine
from u6g_agenthost.eventstream import EventStream, MemoryEventStream, StreamEvents, events_of
from u6g_agenthost.feasibility import Facts
from u6g_agenthost.files import DirectoryDescriptors, DirectoryPlacements
from u6g_agenthost.gate import FlowRuntimes, GateRunner, service_address
from u6g_agenthost.kube import KubeCluster, Login, Namespaces, connection
from u6g_agenthost.lifecycle import AnsweredPlacements, Answers, BusReports, Lifecycle
from u6g_agenthost.links import FlowLinks
from u6g_agenthost.memory import (
    Faults,
    MemoryBus,
    MemoryFabric,
    MemoryIdentities,
    MemoryLinks,
    MemorySecrets,
    MemoryServices,
    MemoryTransactions,
)
from u6g_agenthost.objects import RUNTIME_PORT, Platform
from u6g_agenthost.operator import AgentHost
from u6g_agenthost.ports import Achievable, Bus, Descriptors, Identities, Links
from u6g_agenthost.realization import Host, Timeouts
from u6g_agenthost.registry import DescriptorRefused, RegistryDescriptors, credentials
from u6g_agenthost.service import AuthorityServicer, Events
from u6g_agenthost.spire import SpireIdentities, check_target, spiffe_id_of
from u6g_agenthost.tls import ClientContext, ServerCredentials

GRACE = 5.0
"""The seconds the AuthorityService gives its open calls at a stop."""

logger = logging.getLogger(__name__)


class Loader(yaml.SafeLoader):
    """YAML's safe loader, reading the numbers of YAML 1.2's core schema: 5e-05 is a number, as Helm's toYaml
    writes the small ones (the agent host's chart), where YAML 1.1 reads a string."""


Loader.add_implicit_resolver(
    "tag:yaml.org,2002:float",
    re.compile(r"^[-+]?(\.[0-9]+|[0-9]+(\.[0-9]*)?)([eE][-+]?[0-9]+)?$"),
    list("-+.0123456789"),
)


class ConfigRefused(ValueError):
    """A configuration the agent host cannot start with: every problem found."""

    def __init__(self, problems: list[str]) -> None:
        super().__init__("; ".join(problems))
        self.problems = problems


class Client(ManagementBus, Protocol):
    """The bus's client the process starts and stops."""

    async def start(self) -> None: ...

    async def stop(self) -> None: ...


class Topics(Bus, Protocol):
    """The agents' topics on the bus, with the administration the process starts and stops."""

    async def start(self) -> None: ...

    async def stop(self) -> None: ...


class Forward:
    """The bus's handler, which gives each message to the endpoint once it is built; a message read before
    that is read again."""

    def __init__(self) -> None:
        self.to: Handler | None = None

    async def __call__(self, topic: str, message: BusMessage) -> None:
        if self.to is None:
            raise RuntimeError("the endpoint on the bus is not built yet")
        await self.to(topic, message)


class SiteFaults(Faults):
    """The stand-ins of a site: no fault injected, and no log kept of their changes."""

    def check(self, change: str) -> None:
        return None


def load(path: Path) -> AgentHostConfig:
    """The configuration at path; ConfigRefused with every problem found otherwise."""
    try:
        raw = yaml.load(path.read_text(), Loader=Loader)  # noqa: S506 - a safe loader
    except (OSError, yaml.YAMLError) as err:
        raise ConfigRefused([f"{path}: {err}"]) from err
    try:
        config = AgentHostConfig.model_validate(raw)
    except ValidationError as err:
        raise ConfigRefused(
            [f"{'.'.join(str(p) for p in e['loc']) or 'the whole'}: {e['msg']}" for e in err.errors()]
        ) from err
    problems = []
    for name, value in (
        ("site.lease", config.site.lease),
        ("site.mediation", config.site.mediation),
        ("platform.overhead", config.platform.overhead),
        ("operator.retry", config.operator.retry),
        ("operator.sweepInterval", config.operator.sweep_interval),
        ("timeouts.ready", config.timeouts.ready),
        ("timeouts.probe", config.timeouts.probe),
        ("timeouts.settle", config.timeouts.settle),
    ):
        try:
            duration_seconds(value)
        except ValueError as err:
            problems.append(f"{name}: {err}")
    if config.site.feature_store is not None and config.site.feature_store_reach is None:
        problems.append("site.featureStoreReach: the site names its feature store, and not how pods reach it")
    if config.site.model_registry is not None and config.site.model_serving_reach is None:
        problems.append(
            "site.modelServingReach: the site names the AI/ML domain's Model Registry, and not how pods "
            "reach its model serving"
        )
    if problems:
        raise ConfigRefused(problems)
    return config


def site_of(config: AgentHostConfig) -> Site:
    found = config.site
    return Site(
        domain=found.domain,
        trust_domain=found.trust_domain,
        namespace=found.namespace,
        authority=found.authority,
        lease=found.lease,
        fabric=found.fabric,
        state=found.state,
        telemetry=found.telemetry,
        stream_layer=found.stream_layer,
        sampling=found.sampling,
        sources=dict(found.sources),
        adapters={ref: dict(settings) for ref, settings in found.adapters.items()},
        runtime_port=found.runtime_port,
        key_sets=found.key_sets,
        feature_store=(
            found.feature_store.model_dump(by_alias=True, mode="json")
            if found.feature_store is not None
            else None
        ),
        feature_store_reach=[dict(rule) for rule in found.feature_store_reach or []],
        model_registry=found.model_registry,
        model_serving_reach=[dict(rule) for rule in found.model_serving_reach or []],
    )


def facts_of(config: AgentHostConfig, links: Links) -> Facts:
    """The domain's facts its feasibility answers take: the site's tiers and controllers, its links, the
    runtimes' overhead, the fabric's verdict latency, and the kinds of runtime whose image the site names."""
    return Facts(
        tiers=list(config.site.tiers),
        controllers=list(config.site.controllers),
        links=links,
        overhead=duration_seconds(config.platform.overhead),
        mediation=duration_seconds(config.site.mediation),
        runtimes=frozenset(platform_of(config).runtime_images),
    )


def platform_of(config: AgentHostConfig) -> Platform:
    found = config.platform
    images = {"python": found.runtime_images.python}
    if found.runtime_images.rt is not None:
        images["rt"] = found.runtime_images.rt
    return Platform(
        runtime_images=images,
        runtime_resources={"cpu": found.runtime_resources.cpu, "memory": found.runtime_resources.memory},
        spiffe_socket=found.spiffe_socket,
        collector=found.collector,
        log_level=found.log_level,
        logic_seccomp=found.logic_seccomp,
        isolation=found.isolation,
        tier_label=found.tier_label,
        system_namespace=found.system_namespace,
        stream_cluster=found.stream_cluster,
        stream_namespace=found.stream_namespace,
        stream_partitions=found.stream_partitions,
        stream_retention=found.stream_retention,
    )


def timeouts_of(config: AgentHostConfig) -> Timeouts:
    found = config.timeouts
    return Timeouts(
        ready=duration_seconds(found.ready),
        probe=duration_seconds(found.probe),
        settle=duration_seconds(found.settle),
    )


def keys_of(config: AgentHostConfig) -> dict[str, KeySet]:
    """Each AI/ML domain's key set, from its file; ConfigRefused with every file that cannot be read."""
    keys, problems = {}, []
    for registry, found in config.aiml_domains.items():
        try:
            keys[registry] = KeySet.from_jwks(json.loads(Path(found.key_set).read_text()))
        except (OSError, ValueError, KeyError, TypeError) as err:
            problems.append(f"aimlDomains.{registry}.keySet {found.key_set}: {type(err).__name__}: {err}")
    if problems:
        raise ConfigRefused(problems)
    return keys


def catalog_of(config: AgentHostConfig) -> IndexCatalog:
    """The catalog: the signed snapshot once its signature verifies, or the catalog as code once it builds
    without findings."""
    from u6g_catalog.build import load as load_catalog
    from u6g_catalog.snapshot import verify

    source = config.catalog
    if isinstance(source, AgentHostCatalogSnapshot):
        try:
            snapshot = Path(source.snapshot).read_bytes()
            signature = json.loads(Path(source.signature).read_text())
            verify(snapshot, signature, Path(source.key).read_bytes())
            with tarfile.open(fileobj=io.BytesIO(snapshot), mode="r:gz") as tar:
                member = tar.extractfile("index.json")
                if member is None:
                    raise ValueError("the snapshot holds no index.json")
                index = json.loads(member.read())
        except (OSError, ValueError, tarfile.TarError) as err:
            raise ConfigRefused([f"catalog: {err}"]) from err
        return IndexCatalog({ref: record["entry"] for ref, record in index["entries"].items()})
    catalog = load_catalog(Path(source.directory))
    if catalog.findings:
        first = catalog.findings[0]
        problem = f"the catalog at {source.directory} has {len(catalog.findings)} findings: {first.message}"
        raise ConfigRefused([f"catalog: {problem} ({first.path})"])
    return IndexCatalog(catalog.entries)


@dataclass
class Materials:
    """What the files the configuration names give, read before anything connects."""

    keys: dict[str, KeySet]
    """Each AI/ML domain's key set, by its registry."""
    catalog: IndexCatalog
    bus_tls: ssl.SSLContext | None
    """The TLS of the bus's clients, where the configuration gives its files."""
    authority_tls: grpc.ServerCredentials | None
    """The AuthorityService's mutual TLS, where the configuration gives its files."""


def materials_of(config: AgentHostConfig) -> Materials:
    """The key sets, the catalog and the TLS files; ConfigRefused with every problem found otherwise."""
    problems: list[str] = []
    keys: dict[str, KeySet] = {}
    catalog: IndexCatalog | None = None
    bus_tls: ssl.SSLContext | None = None
    authority_tls: grpc.ServerCredentials | None = None
    try:
        keys = keys_of(config)
    except ConfigRefused as err:
        problems += err.problems
    try:
        catalog = catalog_of(config)
    except ConfigRefused as err:
        problems += err.problems
    if config.bus.tls is not None:
        try:
            bus_tls = ClientContext(config.bus.tls)
        except (OSError, ValueError) as err:  # ssl.SSLError is an OSError
            problems.append(f"bus.tls: {err}")
    if config.authority.tls is not None:
        try:
            authority_tls = ServerCredentials(config.authority.tls).credentials()
        except (OSError, ValueError) as err:
            problems.append(f"authority.tls: {err}")
    named = config.systems.descriptors
    if isinstance(named, AgentHostRegistry) and isinstance(named.auth, AgentHostBasicAuth):
        try:
            credentials(named.auth)  # read again at each pull, so that renewed ones serve
        except DescriptorRefused as err:
            problems.append(f"systems.descriptors.auth: {err}")
    spire = config.systems.identities
    if isinstance(spire, AgentHostSpire):
        try:
            check_target(spire.server, spire.tls)
            spiffe_id_of(spire.parent_id)
            if spire.tls is not None:
                tls.read(spire.tls)  # read again at each call, so that renewed ones serve
        except (ValueError, tls.TlsRefused) as err:
            problems.append(f"systems.identities: {err}")
    if problems or catalog is None:
        raise ConfigRefused(problems)
    return Materials(keys, catalog, bus_tls, authority_tls)


@dataclass
class Systems:
    """The systems the agent host acts on, as the configuration names them."""

    topics: Bus
    identities: Identities
    """The SPIRE server's entry service, or the stand-in."""
    services: MemoryServices
    links: Links
    """The probes over the runtimes' flow ports, or the stand-in's measurements."""
    secrets: MemorySecrets
    fabric: MemoryFabric
    transactions: MemoryTransactions
    descriptors: Descriptors
    """The OCI registry the descriptors are pulled from, or their files."""
    placements: DirectoryPlacements | None
    """The placements in files; None where the agent host's own feasibility answers fix them."""
    events: EventStream
    """The domain's topic of runtime events on the site's stream layer, or the stand-in."""


def systems_of(config: AgentHostConfig, topics: Topics | None) -> Systems:
    """The systems; the agents' topics are the ones given where the configuration puts them on the bus."""
    named = config.systems
    faults = SiteFaults()
    if named.topics.kind == "bus":
        if topics is None:
            raise ConfigRefused(["systems.topics: the bus's administration is not given"])
        on_bus: Bus = topics
    else:
        on_bus = MemoryBus(faults)
    achievable = {
        kind: Achievable(found.rate, found.latency_p99, frozenset(found.deliveries))
        for kind, found in named.links.achievable.items()
    }
    links: Links = (
        FlowLinks(achievable, service_address(config.site.namespace, RUNTIME_PORT), config.authority.tls)
        if isinstance(named.links, AgentHostFlowLinks)
        else MemoryLinks(faults, achievable, dict(named.links.measured))
    )
    return Systems(
        topics=on_bus,
        identities=(
            SpireIdentities(named.identities.server, named.identities.parent_id, named.identities.tls)
            if isinstance(named.identities, AgentHostSpire)
            else MemoryIdentities(faults)
        ),
        services=MemoryServices(faults, named.services.reach),
        links=links,
        secrets=MemorySecrets(faults, []),
        fabric=MemoryFabric(faults, []),
        transactions=MemoryTransactions(faults, []),
        descriptors=(
            RegistryDescriptors(named.descriptors)
            if isinstance(named.descriptors, AgentHostRegistry)
            else DirectoryDescriptors(Path(named.descriptors.path))
        ),
        placements=(
            DirectoryPlacements(Path(named.placements.path))
            if isinstance(named.placements, AgentHostDirectory)
            else None
        ),
        events=(
            StreamEvents(
                KafkaProducer(
                    config.site.stream_layer,
                    client_id=f"u6g-agenthost-{config.site.domain}",
                    delivery="atLeastOnce",
                ),
                events_of(config.site.domain),
            )
            if isinstance(named.events, AgentHostEventStream)
            else MemoryEventStream()
        ),
    )


@dataclass
class Process:
    """The agent host's parts, built and not yet started."""

    config: AgentHostConfig
    agent_host: AgentHost
    lifecycle: Lifecycle
    bus: Client
    topics: Topics | None
    cluster: KubeCluster
    login: Login
    server: grpc.aio.Server
    port: int
    """The port the AuthorityService and the ApprovalService are bound to."""
    approvals: Approvals
    events: EventStream
    """Where the AuthorityService's events go, published while the agent host serves."""


async def build(
    config: AgentHostConfig,
    materials: Materials,
    *,
    login: Login,
    bus: Client,
    forward: Forward,
    topics: Topics | None,
    clock: Callable[[], float] = time.time,
) -> Process:
    """The agent host's parts from its configuration and its files, the bus's client handing its messages to
    forward."""
    site, platform = site_of(config), platform_of(config)
    keys, catalog = materials.keys, materials.catalog
    systems = systems_of(config, topics)
    cluster = await KubeCluster.connect(Namespaces(site.namespace, platform.stream_namespace), login)
    reports = BusReports(
        bus,
        Answers(cluster, site.namespace),
        domain_id=config.bus.domain_id,
        site_domain=site.domain,
        clock=clock,
    )
    host = Host(
        site=site,
        platform=platform,
        catalog=catalog,
        keys=keys,
        cluster=cluster,
        identities=systems.identities,
        bus=systems.topics,
        services=systems.services,
        links=systems.links,
        secrets=systems.secrets,
        fabric=systems.fabric,
        transactions=systems.transactions,
        reports=reports,
        timeouts=timeouts_of(config),
        clock=clock,
    )
    copies = Copies(cluster, site.namespace, keys, reports, clock)
    agent_host = AgentHost(
        host,
        copies,
        retry=duration_seconds(config.operator.retry),
        sweep_interval=duration_seconds(config.operator.sweep_interval),
    )
    facts = facts_of(config, systems.links)
    placements = systems.placements or AnsweredPlacements(reports.answers)
    runtimes = FlowRuntimes(service_address(site.namespace, RUNTIME_PORT), config.authority.tls)
    gate = GateRunner(
        cluster,
        site.namespace,
        copies,
        runtimes,
        reports,
        clock,
        duration_seconds(config.timeouts.gate_check),
    )
    lifecycle = Lifecycle(agent_host, reports, systems.descriptors, placements, facts, gate)
    forward.to = lifecycle.received
    server = grpc.aio.server()
    demotion = DemotionEngine(copies, cluster, site.namespace, clock)
    authority_pb2_grpc.add_AuthorityServiceServicer_to_server(
        AuthorityServicer(
            copies,
            Events(),
            demotion,
            agent_host.holds,
            agent_host.realized,
            stream=systems.events,
            restarts=lifecycle.restart_asked,
        ),
        server,
    )
    approvals = Approvals(copies, clock)
    authority_pb2_grpc.add_ApprovalServiceServicer_to_server(ApprovalServicer(approvals), server)
    secure = materials.authority_tls
    port = (
        server.add_insecure_port(config.authority.listen)
        if secure is None
        else server.add_secure_port(config.authority.listen, secure)
    )
    return Process(
        config, agent_host, lifecycle, bus, topics, cluster, login, server, port, approvals, systems.events
    )


async def _cancelled(task: "asyncio.Task[None]") -> None:
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def serve(process: Process, *, stop: asyncio.Event, ready: asyncio.Event | None = None) -> None:
    """Serves until stop is set, or the operator ends by itself, which stops the rest. The operator has a stop
    of its own, set once the other parts have stopped: Kopf cancels, as it ends, every task of the event loop
    begun after its start, theirs among them."""
    started, halt = asyncio.Event(), asyncio.Event()
    running = asyncio.create_task(
        operator.run(
            process.agent_host,
            process.login,
            stop_flag=halt,
            ready_flag=started,
            liveness=process.config.operator.liveness,
        ),
        name="operator",
    )
    waiting, stopping = asyncio.create_task(started.wait()), asyncio.create_task(stop.wait())
    stops: list[Callable[[], Awaitable[None]]] = []
    try:
        await asyncio.wait({running, waiting, stopping}, return_when=asyncio.FIRST_COMPLETED)
        if running.done():
            raise RuntimeError("the operator ended before it was ready") from running.exception()
        if not stop.is_set():
            if process.topics is not None:
                await process.topics.start()
                stops.append(process.topics.stop)
            await process.bus.start()
            stops.append(process.bus.stop)
            process.approvals.start()
            stops.append(process.approvals.stop)
            if isinstance(process.events, StreamEvents):
                publishing = asyncio.create_task(process.events.run(), name="runtime events")
                stops.append(lambda: _cancelled(publishing))
            await process.server.start()
            stops.append(lambda: process.server.stop(GRACE))
            stops.append(process.lifecycle.stop)
            await process.lifecycle.start()
            logger.info("the agent host serves the domain %s", process.config.site.domain)
            if ready is not None:
                ready.set()
            await asyncio.wait({running, stopping}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        waiting.cancel()
        stopping.cancel()
        for stopping_one in reversed(stops):
            try:
                await stopping_one()
            except Exception:  # each part stops whatever another's stop met
                logger.exception("a part of the agent host did not stop cleanly")
        halt.set()
        with contextlib.suppress(Exception):  # an operator that ended by itself is reported below
            await running
        await process.cluster.close()
    if running.done() and not running.cancelled() and running.exception() is not None:
        raise RuntimeError("the operator ended") from running.exception()


def clients_of(
    config: AgentHostConfig, materials: Materials, forward: Forward
) -> tuple[KafkaBus, KafkaTopics | None]:
    """The bus's client and, where the agents' topics are on the bus, its administration."""
    context = materials.bus_tls
    bus = KafkaBus(
        config.bus.bootstrap,
        group=config.bus.group,
        client_id=config.bus.client_id,
        handler=forward,
        ssl_context=context,
    )
    named = config.systems.topics
    topics = (
        KafkaTopics(
            config.bus.bootstrap,
            client_id=config.bus.client_id,
            replication=named.replication,
            ssl_context=context,
        )
        if named.kind == "bus"
        else None
    )
    return bus, topics


def run(path: Path, *, out: Callable[[str], None] = print) -> int:
    """Runs the agent host until SIGTERM or SIGINT: 0 after a stop, 2 where the configuration is refused."""
    try:
        config = load(path)
        materials = materials_of(config)
    except ConfigRefused as err:
        for problem in err.problems:
            out(f"the configuration {path}: {problem}")
        return 2
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    exported = telemetry.exporting(
        config.platform.collector,
        "u6g-agenthost",
        {"u6g.domain": config.site.domain},
        sampling=float(config.site.sampling),
    )
    telemetry.install(exported)

    async def main() -> None:
        forward = Forward()
        bus, topics = clients_of(config, materials, forward)
        process = await build(config, materials, login=connection, bus=bus, forward=forward, topics=topics)
        meter = metrics.get_meter("u6g.agenthost")
        instrument(process.agent_host.copies, meter)
        holds.instrument(process.agent_host.holds, meter, config.site.domain)
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
        await serve(process, stop=stop)

    try:
        asyncio.run(main())
    except ConfigRefused as err:
        for problem in err.problems:
            out(f"the configuration {path}: {problem}")
        return 2
    finally:
        exported.shutdown()
    return 0
