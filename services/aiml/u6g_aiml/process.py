"""The framework's process in an AI/ML domain (specification Sections 16.1 and 16.2): python -m u6g_aiml run
--config <file> reads its configuration (schemas/aiml/aiml-config.schema.json), refusing it with every problem
found, then serves in one event loop:

- admission (u6g_admission), its descriptors pulled from the OCI registry the configuration names alone, its
  exchange with the DMOs on the bus in the consumer groups u6g-admission.<domain>.<topic>;
- the registry (u6g_registry) and its relay, the agents' topics read in the groups
  u6g-registry.<domain>.<topic>;
- the HTTP interface (u6g_aiml.app) on the address the configuration gives;
- where the configuration names features, the stand-in feature service (u6g_aiml.features): the feature
  server's and the registry server's interfaces on their addresses, the domains' observation topics read on
  the bus's stream layer;
- where the configuration names evaluation, the evaluation service (u6g_aiml.evaluation, u6g_eval.service):
  the domains' outcome, event and verdict streams read on the bus's stream layer into its logs, each instance
  the registry holds active or suspended evaluated each period, its report published on the agent's topic
  and its promotion decided by the registry.

The files the configuration names, the signing key, the trust store, the catalog, the bus's TLS files and the
store's password, are read before anything connects, and every problem found in them refuses the
configuration, as does the scenario of the feature service. The public key set of the signing key is written
where the configuration says, for the agent hosts of the DMOs. The registry's store and admission's records of
the requests are on the domain's PostgreSQL (u6g_registry.postgres, u6g_admission.postgres), their tables
created where the database lacks them, or in the process where the configuration says inProcess. The trust
service and the fabric's endpoint are the stand-ins of u6g_admission.memory until their clients. SIGTERM and
SIGINT stop the HTTP interfaces, then the relay and the reading of the observations, then the bus's clients
and the store."""

import asyncio
import contextlib
import json
import logging
import signal
import ssl
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlparse

import yaml
from opentelemetry import metrics
from pydantic import ValidationError
from u6g import telemetry
from u6g.fabric.token import KeySet, LocalSigner
from u6g.generated.agenthost.agenthost_config_schema import AgentHostBasicAuth, AgentHostCatalogSnapshot
from u6g.generated.aiml.aiml_config_schema import (
    AimlArgoWorkflow,
    AimlConfig,
    AimlFeature2,
    AimlFeatures,
    AimlPostgresStore,
)
from u6g.generated.bus.message_schema import BusMessage
from u6g.integrity import IntegrityError, TrustStore
from u6g.runtime.config import duration_seconds
from u6g_adapters_idmo.bus import Handler, ManagementBus, TopicReader
from u6g_adapters_idmo.kafka import KafkaBus
from u6g_admission.admission import Admission, Policy
from u6g_admission.exchange import BusDomains
from u6g_admission.memory import MemoryFabric, MemoryTrust
from u6g_admission.oci import OciDescriptors
from u6g_admission.ports import Assessment
from u6g_admission.postgres import PostgresRecords
from u6g_admission.records import MemoryRecords, Records
from u6g_catalog.oci import ArtifactReference
from u6g_catalog.oci import Registry as OciClient
from u6g_cli.descriptor.catalog import CatalogError, CatalogView
from u6g_eval.service import instrument
from u6g_registry.memory import MemoryStore
from u6g_registry.postgres import PostgresStore
from u6g_registry.registry import Registry
from u6g_registry.relay import Relay
from u6g_registry.store import Store

from u6g_aiml.evaluation import Evaluation, evaluation_of, kafka_records, keep_reading
from u6g_aiml.features import FeatureService, Observed, Scenario, ScenarioRefused, TopicEnds, follow
from u6g_aiml.workflows import Account, ArgoWorkflows

logger = logging.getLogger(__name__)


class ConfigRefused(ValueError):
    """A configuration the process cannot start with: every problem found."""

    def __init__(self, problems: list[str]) -> None:
        super().__init__("; ".join(problems))
        self.problems = problems


class Bus(ManagementBus, TopicReader, Protocol):
    """A client of the bus the process stops at its end."""

    async def stop(self) -> None: ...


class Forward:
    """A bus's handler, which gives each message to its reader once it is built."""

    def __init__(self) -> None:
        self.to: Handler | None = None

    async def __call__(self, topic: str, message: BusMessage) -> None:
        if self.to is None:
            raise RuntimeError("the reader of the bus is not built yet")
        await self.to(topic, message)


def load(path: Path) -> AimlConfig:
    """The configuration at path; ConfigRefused with every problem found otherwise."""
    try:
        raw = yaml.safe_load(path.read_text())
    except (OSError, yaml.YAMLError) as err:
        raise ConfigRefused([f"{path}: {err}"]) from err
    try:
        config = AimlConfig.model_validate(raw)
    except ValidationError as err:
        raise ConfigRefused(
            [f"{'.'.join(str(p) for p in e['loc']) or 'the whole'}: {e['msg']}" for e in err.errors()]
        ) from err
    problems = []
    durations = [
        ("policy.validity", config.policy.validity),
        ("timeouts.feasibility", config.timeouts.feasibility),
        ("timeouts.relay", config.timeouts.relay),
    ]
    if config.features is not None:
        durations.append(("features.maxAge", config.features.max_age))
        topics = config.features.observations
        if len(set(topics)) != len(topics):
            problems.append(f"features.observations: a topic named twice in {topics}")
    for name, value in durations:
        try:
            if duration_seconds(value) <= 0:
                problems.append(f"{name}: {value} is no positive duration")
        except ValueError as err:
            problems.append(f"{name}: {err}")
    if problems:
        raise ConfigRefused(problems)
    return config


@dataclass
class Materials:
    """What the files the configuration names give, read before anything connects."""

    signer: LocalSigner
    trust_store: TrustStore
    catalog: CatalogView
    bus_tls: ssl.SSLContext | None
    scenario: Scenario | None = None
    """The feature service's scenario, where the configuration names features."""


def materials_of(config: AimlConfig) -> Materials:
    """The signing key, the trust store, the catalog, the bus's TLS and the feature service's scenario;
    ConfigRefused with every problem."""
    problems: list[str] = []
    signer: LocalSigner | None = None
    trust_store: TrustStore | None = None
    catalog: CatalogView | None = None
    bus_tls: ssl.SSLContext | None = None
    try:
        signer = LocalSigner.from_pem(Path(config.signing_key).read_bytes())
    except (OSError, ValueError, TypeError) as err:
        problems.append(f"signingKey {config.signing_key}: {err}")
    try:
        trust_store = TrustStore.load(Path(config.trust_store))
    except IntegrityError as err:
        problems.append(f"trustStore: {err}")
    try:
        catalog = catalog_of(config)
    except (OSError, ValueError, CatalogError) as err:
        problems.append(f"catalog: {err}")
    if config.bus.tls is not None:
        try:
            bus_tls = ssl.create_default_context(cafile=config.bus.tls.ca)
            bus_tls.load_cert_chain(config.bus.tls.certificate, config.bus.tls.key)
        except (OSError, ValueError) as err:  # ssl.SSLError is an OSError
            problems.append(f"bus.tls: {err}")
    if isinstance(config.store, AimlPostgresStore):
        try:
            if not Path(config.store.password_file).read_text().strip():
                problems.append(f"store.passwordFile {config.store.password_file}: the file is empty")
        except (OSError, UnicodeDecodeError) as err:
            problems.append(f"store.passwordFile {config.store.password_file}: {err}")
    scenario: Scenario | None = None
    if config.features is not None:
        try:
            scenario = Scenario.load(Path(config.features.scenario))
        except ScenarioRefused as err:
            problems += [f"features.scenario: {problem}" for problem in err.problems]
        else:
            problems += unknown_series(config.features, scenario)
    if problems or signer is None or trust_store is None or catalog is None:
        raise ConfigRefused(problems)
    return Materials(signer, trust_store, catalog, bus_tls, scenario)


def unknown_series(features: AimlFeatures, scenario: Scenario) -> list[str]:
    """The features of the scenario whose series the scenario does not hold."""
    return [
        f"features.services.{service}.features.{name}: the scenario holds no series {feature.scenario}"
        for service, found in features.services.items()
        for name, feature in found.features.items()
        if isinstance(feature, AimlFeature2) and feature.scenario not in scenario.series
    ]


def catalog_of(config: AimlConfig) -> CatalogView:
    """The catalog: its signed snapshot once the signature verifies, or the catalog as code, a directory that
    holds entries and builds without findings."""
    source = config.catalog
    if isinstance(source, AgentHostCatalogSnapshot):
        return CatalogView.from_snapshot(
            Path(source.snapshot).read_bytes(),
            json.loads(Path(source.signature).read_text()),
            Path(source.key).read_bytes(),
        )
    root = Path(source.directory)
    if not root.is_dir():
        raise CatalogError(f"{root} is no directory")
    catalog = CatalogView.from_directory(root)
    if not catalog.entries:
        raise CatalogError(f"the catalog at {root} holds no entries")
    return catalog


def client_of(config: AimlConfig) -> Callable[[ArtifactReference], OciClient]:
    """A client of the configured registry for an artifact's repository, its credentials read from their files
    at each pull, so that renewed ones serve."""
    url, auth = config.descriptors.url.rstrip("/"), config.descriptors.auth

    def client(reference: ArtifactReference) -> OciClient:
        if isinstance(auth, AgentHostBasicAuth):
            username = Path(auth.username).read_text().rstrip("\r\n")
            password = Path(auth.password).read_text().rstrip("\r\n")
            return OciClient(url, reference.repository, username=username, password=password)
        return OciClient(url, reference.repository)

    return client


def registry_name(url: str) -> str:
    """The registry an artifact reference names, the host and port of the registry's URL."""
    return urlparse(url).netloc


def store_of(config: AimlConfig) -> Store:
    """The registry's store the configuration names: the domain's PostgreSQL, started with the process, or the
    process's own."""
    if isinstance(config.store, AimlPostgresStore):
        return PostgresStore(config.store.dsn, password_file=Path(config.store.password_file))
    return MemoryStore()


@dataclass
class Parts:
    """The process's parts, built and wired, before anything starts."""

    admission: Admission
    registry: Registry
    relay: Relay
    domains: BusDomains
    registry_bus: Bus
    admission_bus: Bus
    store: Store
    records: Records
    evaluation: Evaluation | None


def parts_of(
    config: AimlConfig,
    materials: Materials,
    bus_of: Callable[[str, Handler], Bus],
    clock: Callable[[], float] = time.time,
    descriptors: Any = None,
    store: Store | None = None,
    records_of: Callable[[str, float], Any] | None = None,
) -> Parts:
    """The parts: bus_of(group, handler) gives a client of the bus in a group; descriptors and store, where
    given, stand for the configured registry's and the configured store, and records_of(topic, since_s) for
    the records of the stream layer evaluation reads."""
    domain = config.domain
    to_registry, to_domains = Forward(), Forward()
    registry_bus = bus_of(f"u6g-registry.{domain}", to_registry)
    admission_bus = bus_of(f"u6g-admission.{domain}", to_domains)
    store = store if store is not None else store_of(config)
    records = PostgresRecords(store) if isinstance(store, PostgresStore) else MemoryRecords()
    pause = duration_seconds(config.timeouts.relay)
    relay = Relay(store, registry_bus, registry_bus, materials.signer, domain, clock, pause)
    registry = Registry(store, registry_bus, relay, domain, clock)
    domains = BusDomains(admission_bus, domain, clock, duration_seconds(config.timeouts.feasibility))
    to_registry.to, to_domains.to = registry.received, domains.received
    policy = config.policy
    descriptors = descriptors or OciDescriptors(
        client_of(config), frozenset({registry_name(config.descriptors.url)})
    )
    admission = Admission(
        issuer=domain,
        signer=materials.signer,
        descriptors=descriptors,
        catalog=materials.catalog,
        trust_store=materials.trust_store,
        trust=MemoryTrust({org: Assessment(True, a.limit, ()) for org, a in config.trust.items()}),
        domains=domains,
        fabric=MemoryFabric(),
        registry=registry,
        policy=Policy(
            bands={tier: band.model_dump(mode="json") for tier, band in policy.bands.items()},
            narrowed_bounds={d: [dict(b) for b in bounds] for d, bounds in policy.narrowed_bounds.items()},
            demotion=policy.demotion.model_dump(mode="json", by_alias=True, exclude_none=True),
            validity=int(duration_seconds(policy.validity)),
            promotion=(
                policy.promotion.model_dump(mode="json", by_alias=True, exclude_none=True)
                if policy.promotion is not None
                else None
            ),
        ),
        platform=dict(config.platform),
        clock=clock,
        records=records,
    )

    def wall() -> datetime:
        return datetime.fromtimestamp(clock(), UTC)

    evaluation = evaluation_of(
        config,
        registry,
        descriptors,
        materials.catalog,
        records_of or kafka_records(config, materials.bus_tls),
        wall,
    )
    return Parts(admission, registry, relay, domains, registry_bus, admission_bus, store, records, evaluation)


def write_key_set(config: AimlConfig, materials: Materials) -> None:
    """The public key set of the signing key, for the agent hosts that verify its grants and records."""
    document = KeySet.of(materials.signer.public_key()).to_jwks()
    Path(config.key_set_out).write_text(json.dumps(document, indent=2) + "\n")


async def workflows_of(config: AimlConfig) -> ArgoWorkflows | None:
    """The workflows of config.workflow, their template checked; None where the steps run in the process.
    ValueError where the pod carries no service account, WorkflowRefused where the template is not given."""
    if not isinstance(config.workflow, AimlArgoWorkflow):
        return None
    account = Account.in_cluster()
    workflows = ArgoWorkflows(account, config.workflow.namespace, config.workflow.template, account.client())
    try:
        await workflows.check()
    except BaseException:
        await workflows.aclose()
        raise
    logger.info("admission runs each request as a workflow of %s", config.workflow.template)
    return workflows


async def run(config: AimlConfig, materials: Materials) -> None:
    """Serves until SIGTERM or SIGINT."""
    import uvicorn

    from u6g_aiml.app import create_app

    class Server(uvicorn.Server):
        """The HTTP server, which leaves the signals to the process."""

        @contextlib.contextmanager
        def capture_signals(self) -> Iterator[None]:
            yield

    made: list[KafkaBus] = []

    def kafka(group: str, handler: Handler) -> KafkaBus:
        bus = KafkaBus(
            config.bus.bootstrap,
            group=group,
            client_id=f"{config.bus.client_id}.{group}",
            handler=handler,
            ssl_context=materials.bus_tls,
        )
        made.append(bus)
        return bus

    exported = telemetry.exporting(
        config.telemetry.endpoint,
        "u6g-aiml",
        {"u6g.domain": config.domain},
        sampling=float(config.telemetry.sampling),
    )
    telemetry.install(exported)
    parts = parts_of(config, materials, kafka)
    write_key_set(config, materials)
    postgres = parts.store if isinstance(parts.store, PostgresStore) else None
    if postgres is not None:
        await postgres.start()
        if isinstance(parts.records, PostgresRecords):
            await parts.records.start()
        logger.info("the registry's store and admission's records are on the domain's PostgreSQL")
    for bus in made:
        await bus.start()
    await parts.registry.start()
    relay = asyncio.create_task(parts.relay.run(), name="relay")
    workflows = await workflows_of(config)
    host, port = config.listen.rsplit(":", 1)
    evaluation = parts.evaluation
    app = create_app(
        parts.admission, parts.registry, None if evaluation is None else evaluation.service, workflows
    )
    server = Server(uvicorn.Config(app, host=host, port=int(port), log_config=None))
    stopping = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stopping.set)
    servers = [server]
    tasks = [relay]
    if evaluation is not None:
        instrument(evaluation.service, metrics.get_meter("u6g.aiml"))
        for topic, reader in evaluation.readers.items():
            tasks.append(asyncio.create_task(keep_reading(reader, topic), name=f"evaluation {topic}"))
        tasks.append(asyncio.create_task(evaluation.service.run(evaluation.period_s), name="evaluation"))
        logger.info("evaluation reads %s", ", ".join(evaluation.readers))
    features = config.features
    if features is not None and materials.scenario is not None:
        observed = Observed()
        service = FeatureService(features, materials.scenario, observed)
        topics = TopicEnds(
            config.bus.bootstrap,
            features.observations,
            client_id=f"{config.bus.client_id}.features",
            ssl_context=materials.bus_tls,
        )
        tasks.append(asyncio.create_task(follow(observed, topics), name="observations"))
        for address, served in ((features.online, service.online()), (features.registry, service.registry())):
            at, on = address.rsplit(":", 1)
            servers.append(Server(uvicorn.Config(served, host=at, port=int(on), log_config=None)))
            logger.info("the feature service serves on %s", address)
    serving = [asyncio.create_task(s.serve(), name="http") for s in servers]
    logger.info("the AI/ML domain %s serves on %s", config.domain, config.listen)
    await asyncio.wait([*serving, asyncio.create_task(stopping.wait())], return_when=asyncio.FIRST_COMPLETED)
    for each in servers:
        each.should_exit = True
    for task in serving:
        with contextlib.suppress(asyncio.CancelledError):
            await task
    for task in tasks:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    for bus in made:
        await bus.stop()
    if postgres is not None:
        await postgres.stop()
    if workflows is not None:
        await workflows.aclose()
    exported.shutdown()


__all__ = [
    "ConfigRefused",
    "Materials",
    "Parts",
    "client_of",
    "load",
    "materials_of",
    "parts_of",
    "registry_name",
    "run",
    "store_of",
    "unknown_series",
    "workflows_of",
    "write_key_set",
]
