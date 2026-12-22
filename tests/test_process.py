"""Work item 1.9, the agent host's process (u6g_agenthost.process): its configuration, the systems it names,
and the operator, the AuthorityService and the endpoint on the bus served together.

- The configuration (schemas/agenthost/agenthost-config.schema.json) is refused with every problem found: its
  form and durations of no fixed length; then, together and before anything connects, key sets that cannot
  be read, a catalog snapshot that does not verify, and TLS files that are missing or do not hold together.
- The admitted descriptors and the fixed placements are read from files (u6g_agenthost.files), and refused
  where they cannot be read or do not hold; the agents' topics are made and removed through the bus's
  administration (stand-ins of aiokafka's admin client).
- The AuthorityService's mutual TLS requires the runtime's certificate, takes renewed files without a
  restart, and keeps the current ones while the files do not hold together.
- The whole agent host, against a stand-in of the API server and the bus in the process: a request on the down
  topic realizes the reference agent, the runtime's client watches its copy on the AuthorityService, Kopf
  answers the liveness probe, a termination on the agent's topic is confirmed and its AgentInstance goes,
  and a stop ends the four parts."""

import asyncio
import contextlib
import datetime
import json
import os
import socket
import ssl
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, ClassVar

import aiohttp
import aiokafka.admin
import grpc
import grpc.aio
import pytest
import rfc8785
import yaml
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from kube_standin import KubeStandin
from oci_standin import OciRegistry, SyncAsgi
from test_agenthost import DESCRIPTOR, NAME, PLACEMENT, SITE
from test_contracts import validator
from test_lifecycle import DOMAIN, GROUP, request, termination
from test_mediator import intent
from test_operator import login_of
from test_realization import ACHIEVABLE, KEYS, MEASURED, NOW, PLATFORM, REACH, REQUEST, RESOURCE
from u6g.authority.client import AuthorityClient
from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g.common.v1 import common_pb2
from u6g.de import ApprovalsUnavailable, GrpcApprovals
from u6g.generated.agenthost.agenthost_config_schema import (
    AgentHostBasicAuth,
    AgentHostConfig,
    AgentHostRegistry,
    AgentHostTls,
)
from u6g.generated.bus.message_schema import BusMessage
from u6g_adapters_idmo import topics
from u6g_adapters_idmo.bus import BusUnavailable
from u6g_adapters_idmo.kafka import KafkaTopics
from u6g_adapters_idmo.memory import MemoryBroker
from u6g_adapters_idmo.memory import MemoryBus as BusClient
from u6g_agenthost.copies import Copies
from u6g_agenthost.demotion import DemotionEngine
from u6g_agenthost.files import DirectoryDescriptors, DirectoryPlacements, FileRefused
from u6g_agenthost.holds import Holds
from u6g_agenthost.lifecycle import AnsweredPlacements
from u6g_agenthost.memory import Faults, MemoryCluster, MemoryLinks, MemoryReports
from u6g_agenthost.process import (
    ConfigRefused,
    Forward,
    build,
    catalog_of,
    facts_of,
    load,
    materials_of,
    platform_of,
    run,
    serve,
    site_of,
)
from u6g_agenthost.realized import Realized
from u6g_agenthost.registry import DescriptorRefused, RegistryDescriptors
from u6g_agenthost.service import AuthorityServicer, Events
from u6g_agenthost.tls import ClientContext, ServerCredentials, TlsRefused, client_context
from u6g_catalog.oci import DESCRIPTOR as DESCRIPTOR_TYPE
from u6g_catalog.oci import EMPTY, Blob, Registry

ROOT = Path(__file__).resolve().parents[1]
DOWN, AGENT = topics.domain_down(DOMAIN), topics.agent(RESOURCE)


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def config_of(tmp: Path) -> dict[str, Any]:
    """A configuration that holds, as a mapping, with the files it names written under tmp."""
    keys = tmp / "aiml-1.jwks.json"
    keys.write_text(json.dumps(KEYS["aiml-1"].to_jwks()))
    descriptors, placements = tmp / "descriptors", tmp / "placements"
    descriptors.mkdir(exist_ok=True)
    placements.mkdir(exist_ok=True)
    digest = REQUEST.descriptor_ref.rpartition("@")[2]
    (descriptors / f"{digest.replace(':', '-')}.yaml").write_text(yaml.safe_dump(DESCRIPTOR, sort_keys=False))
    placement = {
        "latencyClass": PLACEMENT.latency_class,
        "budget": PLACEMENT.budget,
        "tiers": dict(PLACEMENT.tiers),
        "deadlines": dict(PLACEMENT.deadlines),
        "mediationDeadline": PLACEMENT.mediation_deadline,
        "transport": dict(PLACEMENT.transport),
    }
    (placements / f"{RESOURCE}-g4.yaml").write_text(yaml.safe_dump(placement))
    stand_in = {"kind": "inProcess"}
    return {
        "site": {
            "domain": SITE.domain,
            "trustDomain": SITE.trust_domain,
            "namespace": SITE.namespace,
            "authority": SITE.authority,
            "lease": SITE.lease,
            "fabric": SITE.fabric,
            "state": SITE.state,
            "telemetry": SITE.telemetry,
            "streamLayer": SITE.stream_layer,
            "sampling": SITE.sampling,
            "sources": dict(SITE.sources),
            "adapters": {ref: dict(settings) for ref, settings in SITE.adapters.items()},
            "featureStore": dict(SITE.feature_store or {}),
            "featureStoreReach": [dict(rule) for rule in SITE.feature_store_reach],
            "runtimePort": SITE.runtime_port,
            "keySets": SITE.key_sets,
            "tiers": ["edge", "regional", "central"],
            "controllers": ["tfs"],
            "mediation": "PT0.05S",
        },
        "platform": {
            "runtimeImages": dict(PLATFORM.runtime_images),
            "runtimeResources": dict(PLATFORM.runtime_resources),
            "spiffeSocket": PLATFORM.spiffe_socket,
            "collector": PLATFORM.collector,
            "logLevel": PLATFORM.log_level,
            "logicSeccomp": PLATFORM.logic_seccomp,
            "isolation": PLATFORM.isolation,
            "tierLabel": PLATFORM.tier_label,
            "systemNamespace": PLATFORM.system_namespace,
            "streamCluster": PLATFORM.stream_cluster,
            "streamNamespace": PLATFORM.stream_namespace,
            "streamPartitions": PLATFORM.stream_partitions,
            "streamRetention": PLATFORM.stream_retention,
            "overhead": "PT0.005S",
        },
        "aimlDomains": {"aiml-1": {"keySet": str(keys)}},
        "catalog": {"directory": str(ROOT / "catalog")},
        "bus": {
            "domainId": DOMAIN,
            "bootstrap": "bus.u6g-idmo.svc:9093",
            "group": GROUP,
            "clientId": "u6g-agenthost-tx-1",
            "tls": None,
        },
        "authority": {"listen": "127.0.0.1:0", "tls": None},
        "systems": {
            "topics": stand_in,
            "identities": stand_in,
            "services": {"kind": "inProcess", "reach": REACH},
            "links": {
                "kind": "inProcess",
                "achievable": {
                    kind: {"rate": a.rate, "latencyP99": a.latency_p99, "deliveries": sorted(a.deliveries)}
                    for kind, a in ACHIEVABLE.items()
                },
                "measured": dict(MEASURED),
            },
            "secrets": stand_in,
            "fabric": stand_in,
            "transactions": stand_in,
            "descriptors": {"kind": "directory", "path": str(descriptors)},
            "placements": {"kind": "directory", "path": str(placements)},
            "events": {"kind": "inProcess"},
        },
        "operator": {
            "retry": "PT0.2S",
            "sweepInterval": "PT60S",
            "liveness": f"http://127.0.0.1:{free_port()}/healthz",
        },
        "timeouts": {"ready": "PT60S", "probe": "PT5S", "settle": "PT30S", "gateCheck": "PT120S"},
    }


def written(tmp: Path, config: dict[str, Any]) -> Path:
    path = tmp / "agenthost.yaml"
    path.write_text(yaml.safe_dump(config))
    return path


async def until(test: Callable[[], bool], what: str, within: float = 20.0) -> None:
    for _ in range(int(within / 0.02)):
        if test():
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"{what} did not happen within {within:g} s")


# The configuration


def test_a_configuration_that_holds_is_read_and_validates_against_its_schema(tmp_path: Path) -> None:
    path = written(tmp_path, config_of(tmp_path))
    config = load(path)
    assert config.bus.domain_id == DOMAIN and config.systems.topics.kind == "inProcess"
    schema = validator("agenthost/agenthost-config.schema.json")
    assert [e.message for e in schema.iter_errors(yaml.safe_load(path.read_text()))] == []
    placement = yaml.safe_load((tmp_path / "placements" / f"{RESOURCE}-g4.yaml").read_text())
    assert [e.message for e in validator("agenthost/placement.schema.json").iter_errors(placement)] == []


def test_a_site_without_the_rust_runtime_offers_its_python_runtime_alone(tmp_path: Path) -> None:
    """platform.runtimeImages.rt may be left out: the platform then holds the Python runtime's image alone,
    and the feasibility answers take the Python runtime as the only one the site runs."""
    config = config_of(tmp_path)
    images = dict(config["platform"]["runtimeImages"])
    both = AgentHostConfig.model_validate(config)
    assert platform_of(both).runtime_images == images
    assert facts_of(both, MemoryLinks(Faults(), {}, {})).runtimes == {"python", "rt"}
    del config["platform"]["runtimeImages"]["rt"]
    schema = validator("agenthost/agenthost-config.schema.json")
    assert [e.message for e in schema.iter_errors(config)] == []
    python = AgentHostConfig.model_validate(config)
    assert platform_of(python).runtime_images == {"python": images["python"]}
    assert facts_of(python, MemoryLinks(Faults(), {}, {})).runtimes == {"python"}
    del config["platform"]["runtimeImages"]["python"]
    assert [e.json_path for e in schema.iter_errors(config)] == ["$.platform.runtimeImages"]


def test_a_configuration_is_refused_with_every_problem(tmp_path: Path) -> None:
    config = config_of(tmp_path)
    del config["systems"]
    config["extra"] = 1
    config["bus"]["tls"] = {"certificate": "/etc/u6g/tls/tls.crt"}
    with pytest.raises(ConfigRefused) as refused:
        load(written(tmp_path, config))
    problems = refused.value.problems
    assert any(p.startswith("systems:") for p in problems)
    assert any(p.startswith("extra:") for p in problems)
    assert any(p.startswith("bus.tls") for p in problems)
    config = config_of(tmp_path)
    config["site"]["lease"] = "P1M"
    config["timeouts"]["settle"] = "P1Y"
    with pytest.raises(ConfigRefused) as refused:
        load(written(tmp_path, config))
    assert [p.split(":")[0] for p in refused.value.problems] == ["site.lease", "timeouts.settle"]
    config = config_of(tmp_path)
    del config["site"]["featureStoreReach"]  # a feature store its readers cannot reach
    with pytest.raises(ConfigRefused) as refused:
        load(written(tmp_path, config))
    assert refused.value.problems == [
        "site.featureStoreReach: the site names its feature store, and not how pods reach it"
    ]
    del config["site"]["featureStore"]  # a site without a feature store names no reach of it
    assert load(written(tmp_path, config)).site.feature_store_reach is None
    config["site"]["modelServing"] = {  # a model serving its callers cannot reach
        "registry": "http://model-registry.u6g-aiml:8080",
        "endpoints": [{"model": "mlflow://aiml-1/m", "inference": "http://m.u6g-aiml", "name": "m"}],
    }
    with pytest.raises(ConfigRefused) as refused:
        load(written(tmp_path, config))
    assert refused.value.problems == [
        "site.modelServingReach: the site names its model serving, and not how pods reach it"
    ]
    config["site"]["modelServingReach"] = [{"ports": [{"protocol": "TCP", "port": 8080}]}]
    site = site_of(load(written(tmp_path, config)))
    assert site.model_serving is not None and site.model_serving["endpoints"][0]["name"] == "m"
    assert site.model_serving_reach == [{"ports": [{"protocol": "TCP", "port": 8080}]}]


def test_a_refused_configuration_ends_the_agent_host_with_its_problems(tmp_path: Path) -> None:
    config = config_of(tmp_path)
    del config["catalog"]
    printed: list[str] = []
    assert run(written(tmp_path, config), out=printed.append) == 2
    assert printed and all(line.startswith(f"the configuration {tmp_path}") for line in printed)
    assert any("catalog" in line for line in printed)
    assert run(tmp_path / "absent.yaml", out=printed.append) == 2


def test_the_files_the_configuration_names_are_refused_together_with_every_problem(tmp_path: Path) -> None:
    from u6g_catalog.build import build_index
    from u6g_catalog.build import load as load_catalog
    from u6g_catalog.snapshot import archive, keygen, sign

    config = config_of(tmp_path)
    catalog = load_catalog(ROOT / "catalog")
    snapshot = archive(catalog, build_index(catalog))
    private, public = keygen()
    (tmp_path / "catalog.tar.gz").write_bytes(snapshot)
    (tmp_path / "catalog.sig.json").write_text(json.dumps(sign(snapshot, private)))
    (tmp_path / "catalog.pub.pem").write_bytes(public)
    config["catalog"] = {
        "snapshot": str(tmp_path / "catalog.tar.gz"),
        "signature": str(tmp_path / "catalog.sig.json"),
        "key": str(tmp_path / "catalog.pub.pem"),
    }
    found = catalog_of(AgentHostConfig.model_validate(config))
    assert found.entry("transport/contract/link-observation@2.2.0") is not None
    assert len(list(found.entries())) == len(catalog.entries)
    (tmp_path / "authority").mkdir()
    authority = Authority(tmp_path / "authority", "trust-1").write(1_000_000)
    config["authority"]["tls"] = authority.model_dump()
    assert materials_of(AgentHostConfig.model_validate(config)).authority_tls is not None
    config["aimlDomains"]["aiml-2"] = {"keySet": str(tmp_path / "absent.jwks.json")}
    (tmp_path / "catalog.tar.gz").write_bytes(snapshot + b"\0")
    absent = tmp_path / "absent"
    config["bus"]["tls"] = {"certificate": f"{absent}.crt", "key": f"{absent}.key", "ca": f"{absent}.ca"}
    (tmp_path / "other.key").write_bytes(pem(ec.generate_private_key(ec.SECP256R1())))
    config["authority"]["tls"] = {
        "certificate": authority.certificate,
        "key": str(tmp_path / "other.key"),
        "ca": authority.ca,
    }
    with pytest.raises(ConfigRefused) as refused:
        materials_of(AgentHostConfig.model_validate(config))
    problems = refused.value.problems
    assert len(problems) == 4
    assert problems[0].startswith(f"aimlDomains.aiml-2.keySet {tmp_path}/absent.jwks.json: FileNotFoundError")
    assert problems[1] == "catalog: the snapshot differs from the one signed"
    assert problems[2] == (
        f"bus.tls: certificate {absent}.crt: No such file or directory; key {absent}.key: No such file or "
        f"directory; ca {absent}.ca: No such file or directory"
    )
    assert problems[3] == (
        f"authority.tls: key {tmp_path}/other.key: not the key of the certificate {authority.certificate}"
    )
    printed: list[str] = []
    assert run(written(tmp_path, config), out=printed.append) == 2
    assert [line.split(": ", 1)[1] for line in printed] == problems


def test_tls_files_that_do_not_hold_together_are_refused(tmp_path: Path) -> None:
    tls = Authority(tmp_path, "trust-1").write(1_000_000)
    assert client_context(tls).verify_mode.name == "CERT_REQUIRED"
    Path(tls.ca).write_text("no certificate")
    Path(tls.key).write_bytes(
        ec.generate_private_key(ec.SECP256R1()).private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.BestAvailableEncryption(b"secret"),
        )
    )
    with pytest.raises(TlsRefused) as refused:
        client_context(tls)
    assert str(refused.value).startswith(f"key {tls.key}: Password was not given")
    assert f"; ca {tls.ca}: " in str(refused.value)
    with pytest.raises(TlsRefused, match=r"^certificate .*; key .*; ca "):
        ServerCredentials(tls.model_copy(update={"certificate": tls.ca})).credentials()


# The files


def test_the_descriptors_and_the_placements_are_read_from_their_files(tmp_path: Path) -> None:
    config = config_of(tmp_path)

    async def scenario() -> None:
        descriptors = DirectoryDescriptors(Path(config["systems"]["descriptors"]["path"]))
        assert await descriptors.fetch(REQUEST.descriptor_ref) == DESCRIPTOR
        with pytest.raises(FileRefused, match="holds no descriptor sha256:bbbb"):
            await descriptors.fetch("oci://harbor.u6g.lab/example/other@sha256:" + "b" * 64)
        with pytest.raises(FileRefused, match="names no digest"):
            await descriptors.fetch("oci://harbor.u6g.lab/example/other:latest")
        other = "sha256:" + "c" * 64
        (Path(config["systems"]["descriptors"]["path"]) / f"{other.replace(':', '-')}.yaml").write_text(
            "kind: [AgentDescriptor\n"
        )
        with pytest.raises(FileRefused, match="while parsing a flow sequence"):
            await descriptors.fetch("oci://harbor.u6g.lab/example/other@" + other)
        placements = DirectoryPlacements(Path(config["systems"]["placements"]["path"]))
        assert await placements.fixed(str(NAME), 4) == PLACEMENT
        assert await placements.fixed(str(NAME), 5) is None
        (Path(config["systems"]["placements"]["path"]) / f"{RESOURCE}-g6.yaml").write_text(
            "latencyClass: soon\n"
        )
        with pytest.raises(FileRefused, match="latencyClass"):
            await placements.fixed(str(NAME), 6)
        (Path(config["systems"]["placements"]["path"]) / f"{RESOURCE}-g7.yaml").write_bytes(b"\xff\xfe")
        with pytest.raises(FileRefused, match="codec can't decode"):
            await placements.fixed(str(NAME), 7)

    asyncio.run(scenario())


def test_the_descriptors_are_pulled_from_the_registry_by_their_reference(tmp_path: Path) -> None:
    """Specification Section 3.2: oci://<registry>/<repository>@sha256:<hex>, from the registry the
    configuration names and from no other, with credentials read from their files at each pull."""
    standin = OciRegistry(credentials=("agenthost", "s3cret"))
    publisher = Registry(
        "http://registry",
        "example/link-assurance",
        username="agenthost",
        password="s3cret",  # noqa: S106 - the stand-in's
        transport=SyncAsgi(standin.app),
    )
    layer = Blob(DESCRIPTOR_TYPE, rfc8785.dumps(DESCRIPTOR))
    digest = publisher.push_artifact(DESCRIPTOR_TYPE, [layer], "1.4.2")["digest"]
    other = publisher.push_artifact("application/vnd.example.other+json", [Blob(EMPTY, b"{}")], "other")
    reference = f"oci://registry/example/link-assurance@{digest}"
    user, secret = tmp_path / "username", tmp_path / "password"
    user.write_text("agenthost\n")
    secret.write_text("s3cret\n")
    auth = AgentHostBasicAuth(kind="basic", username=str(user), password=str(secret))
    registry = AgentHostRegistry(kind="registry", url="http://registry", auth=auth)
    descriptors = RegistryDescriptors(registry, transport=lambda: SyncAsgi(standin.app))

    async def scenario() -> None:
        assert await descriptors.fetch(reference) == DESCRIPTOR
        refused = {
            f"oci://elsewhere.example/example/link-assurance@{digest}": (
                "is in the registry elsewhere.example; the agent host pulls from registry"
            ),
            "oci://registry/example/link-assurance@sha256:" + "0" * 64: "holds no manifest",
            f"oci://registry/example/link-assurance@{other['digest']}": "is no descriptor artifact",
            "sha256:" + "0" * 64: "is no artifact reference",
        }
        for wrong, expected in refused.items():
            with pytest.raises(DescriptorRefused, match=expected):
                await descriptors.fetch(wrong)
        secret.write_text("stale\n")
        with pytest.raises(DescriptorRefused, match="token service answered 401"):
            await descriptors.fetch(reference)
        secret.write_text("s3cret\n")  # renewed: read at the next pull
        assert await descriptors.fetch(reference) == DESCRIPTOR
        user.unlink()
        with pytest.raises(DescriptorRefused, match="the registry's username"):
            await descriptors.fetch(reference)

    asyncio.run(scenario())
    config = config_of(tmp_path)
    config["systems"]["descriptors"] = registry.model_dump(by_alias=True)
    with pytest.raises(ConfigRefused) as raised:
        materials_of(load(written(tmp_path, config)))
    assert [p for p in raised.value.problems if p.startswith("systems.descriptors")] == [
        f"systems.descriptors.auth: the registry's username {user}: [Errno 2] No such file or directory: "
        f"'{user}'"
    ]


# The agents' topics on the bus


class AdminStandin:
    """aiokafka's admin client, answering each request with the error codes the test sets."""

    made: ClassVar[list["AdminStandin"]] = []
    codes: ClassVar[dict[str, int]] = {}

    def __init__(self, **config: Any) -> None:
        self.config = config
        self.created: list[tuple[str, int, int]] = []
        self.deleted: list[str] = []
        AdminStandin.made.append(self)

    async def start(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def create_topics(self, new_topics: list[aiokafka.admin.NewTopic]) -> Any:
        self.created += [(t.name, t.num_partitions, t.replication_factor) for t in new_topics]
        return type(
            "Answer", (), {"topic_errors": [(t.name, self.codes.get(t.name, 0), None) for t in new_topics]}
        )

    async def delete_topics(self, names: list[str]) -> Any:
        self.deleted += names
        return type("Answer", (), {"topic_error_codes": [(n, self.codes.get(n, 0)) for n in names]})


def test_the_agents_topics_are_made_and_removed_through_the_bus_administration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(aiokafka.admin, "AIOKafkaAdminClient", AdminStandin)
    AdminStandin.made = []

    async def scenario() -> None:
        topics_on_bus = KafkaTopics("bus.u6g-idmo.svc:9093", client_id="u6g-agenthost-tx-1", replication=3)
        await topics_on_bus.start()
        admin = AdminStandin.made[0]
        assert admin.config["security_protocol"] == "PLAINTEXT"
        AdminStandin.codes = {
            "unity6g.agent.exists": 36,
            "unity6g.agent.gone": 3,
            "unity6g.agent.refused": 29,
        }
        await topics_on_bus.open_topic(AGENT, {"partitionKey": "instance"})
        await topics_on_bus.open_topic("unity6g.agent.exists", {})
        with pytest.raises(BusUnavailable, match=r"TopicAuthorizationFailedError \(29\)"):
            await topics_on_bus.open_topic("unity6g.agent.refused", {})
        await topics_on_bus.delete_topic("unity6g.agent.gone")
        with pytest.raises(BusUnavailable, match=r"unity6g\.agent\.exists: TopicAlreadyExistsError \(36\)"):
            await topics_on_bus.delete_topic("unity6g.agent.exists")
        assert admin.created[0] == (AGENT, 1, 3)
        await topics_on_bus.stop()

    asyncio.run(scenario())


# The AuthorityService's mutual TLS


def certificate(
    name: str,
    key: ec.EllipticCurvePrivateKey,
    issuer: tuple[str, ec.EllipticCurvePrivateKey] | None,
    *,
    server: bool,
) -> bytes:
    """A certificate for the tests: a CA where issuer is None, else one the issuer signs."""
    now = datetime.datetime.now(datetime.UTC)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
    issuer_name = (
        subject if issuer is None else x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, issuer[0])])
    )
    builder = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer_name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=1))
        .not_valid_after(now + datetime.timedelta(hours=1))
        .add_extension(x509.BasicConstraints(ca=issuer is None, path_length=None), critical=True)
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
    )
    if issuer is None:
        usage = dict.fromkeys(
            (
                "digital_signature",
                "content_commitment",
                "key_encipherment",
                "data_encipherment",
                "key_agreement",
                "encipher_only",
                "decipher_only",
            ),
            False,
        )
        builder = builder.add_extension(
            x509.KeyUsage(key_cert_sign=True, crl_sign=True, **usage), critical=True
        )
    else:
        builder = builder.add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(issuer[1].public_key()), critical=False
        )
    if server:
        builder = builder.add_extension(
            x509.SubjectAlternativeName([x509.DNSName("localhost")]), critical=False
        )
    signer = key if issuer is None else issuer[1]
    return builder.sign(signer, hashes.SHA256()).public_bytes(serialization.Encoding.PEM)


def pem(key: ec.EllipticCurvePrivateKey) -> bytes:
    return key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )


class Authority:
    """A CA, a server's certificate and a runtime's, written as files."""

    def __init__(self, tmp: Path, name: str) -> None:
        self.ca_key, self.server_key, self.client_key = (
            ec.generate_private_key(ec.SECP256R1()) for _ in range(3)
        )
        self.ca = certificate(name, self.ca_key, None, server=False)
        self.server = certificate("localhost", self.server_key, (name, self.ca_key), server=True)
        self.client = certificate("runtime", self.client_key, (name, self.ca_key), server=False)
        self.tmp = tmp

    def write(self, stamp: float) -> AgentHostTls:
        files = {"certificate": self.server, "key": pem(self.server_key), "ca": self.ca}
        for name, content in files.items():
            (self.tmp / name).write_bytes(content)
            os.utime(self.tmp / name, (stamp, stamp))
        return AgentHostTls(**{name: str(self.tmp / name) for name in files})

    def runtime(self) -> grpc.ChannelCredentials:
        return grpc.ssl_channel_credentials(self.ca, pem(self.client_key), self.client)


def test_the_authority_service_requires_the_runtimes_certificate_and_takes_renewed_files(
    tmp_path: Path,
) -> None:
    first, second = Authority(tmp_path, "trust-1"), Authority(tmp_path, "trust-2")
    tls = first.write(1_000_000)

    async def report(credentials: grpc.ChannelCredentials, port: int) -> grpc.StatusCode:
        async with grpc.aio.secure_channel(f"localhost:{port}", credentials) as channel:
            stub = authority_pb2_grpc.AuthorityServiceStub(channel)
            try:
                event = authority_pb2.RuntimeEvent(
                    instance=str(NAME),
                    generation=4,
                    capability="de",
                    kind=authority_pb2.RuntimeEvent.CONFORMANCE_FAULT,
                    id="evt-1",
                )
                event.at.FromNanoseconds(1_000_000 * 10**9)
                await stub.ReportEvent(event, timeout=5)
            except grpc.aio.AioRpcError as err:
                return err.code()
            return grpc.StatusCode.OK

    async def scenario() -> None:
        server = grpc.aio.server()
        cluster = MemoryCluster(Faults())
        copies = Copies(cluster, SITE.namespace, KEYS, MemoryReports(), lambda: NOW)
        demotion = DemotionEngine(copies, cluster, SITE.namespace, lambda: NOW)
        holds = Holds(cluster, copies, SITE.namespace, lambda: NOW, asyncio.Lock())
        realized = Realized(cluster, SITE.namespace, SITE.trust_domain)
        authority_pb2_grpc.add_AuthorityServiceServicer_to_server(
            AuthorityServicer(copies, Events(), demotion, holds, realized), server
        )
        port = server.add_secure_port("127.0.0.1:0", ServerCredentials(tls).credentials())
        await server.start()
        held = grpc.StatusCode.FAILED_PRECONDITION  # the service answers: it holds no copy of the instance
        try:
            assert await report(grpc.ssl_channel_credentials(first.ca), port) == grpc.StatusCode.UNAVAILABLE
            assert await report(first.runtime(), port) == held
            (tmp_path / "certificate").write_text("-----BEGIN CERTIFICATE-----\n")  # being replaced
            os.utime(tmp_path / "certificate", (1_500_000, 1_500_000))
            assert await report(first.runtime(), port) == held
            second.write(2_000_000)
            assert await report(first.runtime(), port) == grpc.StatusCode.UNAVAILABLE
            assert await report(second.runtime(), port) == held
        finally:
            await server.stop(0)

    asyncio.run(scenario())


def test_the_bus_clients_take_renewed_files_at_their_next_connection(tmp_path: Path) -> None:
    """The bus's clients' mutual TLS (Section 22.2): each new connection presents the certificate the files
    hold, read again once one of them changed; files being replaced leave the current one presenting."""
    ca_key, server_key = (ec.generate_private_key(ec.SECP256R1()) for _ in range(2))
    ca = certificate("bus", ca_key, None, server=False)
    (tmp_path / "server.crt").write_bytes(certificate("localhost", server_key, ("bus", ca_key), server=True))
    (tmp_path / "server.key").write_bytes(pem(server_key))
    broker = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH, cadata=ca.decode())
    broker.load_cert_chain(tmp_path / "server.crt", tmp_path / "server.key")
    broker.verify_mode = ssl.CERT_REQUIRED

    def files(name: str, stamp: float) -> AgentHostTls:
        key = ec.generate_private_key(ec.SECP256R1())
        issued = certificate(name, key, ("bus", ca_key), server=False)
        found = {"certificate": issued, "key": pem(key), "ca": ca}
        for file, content in found.items():
            (tmp_path / file).write_bytes(content)
            os.utime(tmp_path / file, (stamp, stamp))
        return AgentHostTls(**{file: str(tmp_path / file) for file in found})

    async def scenario() -> None:
        async def answer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            subject = dict(pair for rdn in writer.get_extra_info("peercert")["subject"] for pair in rdn)
            writer.write(f"{subject['commonName']}\n".encode())
            await writer.drain()
            writer.close()

        server = await asyncio.start_server(answer, "127.0.0.1", 0, ssl=broker)
        port = server.sockets[0].getsockname()[1]
        context = ClientContext(files("agenthost-1", 1_000_000))

        async def presented() -> str:
            reader, writer = await asyncio.open_connection(
                "127.0.0.1", port, ssl=context, server_hostname="localhost"
            )
            try:
                return (await reader.readline()).decode().strip()
            finally:
                writer.close()
                with contextlib.suppress(ConnectionError, ssl.SSLError):
                    await writer.wait_closed()

        try:
            assert await presented() == "agenthost-1"
            (tmp_path / "certificate").write_text("-----BEGIN CERTIFICATE-----\n")  # being replaced
            os.utime(tmp_path / "certificate", (1_500_000, 1_500_000))
            assert await presented() == "agenthost-1"
            files("agenthost-2", 2_000_000)
            assert await presented() == "agenthost-2"
        finally:
            server.close()
            await server.wait_closed()

    asyncio.run(scenario())


# The whole agent host


def test_the_agent_host_serves_the_bus_the_authority_service_and_the_operator_together(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        api = KubeStandin(strimzi=True)
        await api.start()
        broker = MemoryBroker()
        config = AgentHostConfig.model_validate(config_of(tmp_path))
        forward = Forward()
        bus = BusClient(broker, group=GROUP, handler=forward)
        process = await build(
            config,
            materials_of(config),
            login=login_of(api),
            bus=bus,
            forward=forward,
            topics=None,
            clock=lambda: NOW,
        )
        stop, ready = asyncio.Event(), asyncio.Event()
        serving = asyncio.create_task(serve(process, stop=stop, ready=ready))
        try:
            await asyncio.wait_for(ready.wait(), 20)

            async def ignore(topic: str, message: BusMessage) -> None:
                return None

            requester = BusClient(broker, group="aiml-1", handler=ignore)
            await requester.publish(DOWN, request())

            def states(topic: str) -> list[str]:
                return [
                    (m.payload or {}).get("payload", {}).get("state", m.message_type)
                    for m in broker.messages(topic)
                    if (m.payload or {}).get("sender", {}).get("id") == DOMAIN
                ]

            await until(lambda: "realized" in states(AGENT), "the realization")
            client = AuthorityClient(
                f"127.0.0.1:{process.port}", instance=str(NAME), capability="de", generation=4
            )
            watching = asyncio.ensure_future(client.run())
            await until(lambda: client.snapshot().known, "the runtime's copy")
            assert client.snapshot().state == common_pb2.ADMITTED_NOT_ACTIVE
            await client.stop()
            watching.cancel()
            async with grpc.aio.insecure_channel(f"127.0.0.1:{process.port}") as channel:
                doc = intent(str(NAME), generation=4, formed=NOW, validity=60.0)
                recommended = authority_pb2.Recommendation(
                    instance=str(NAME), generation=4, intent_envelope=json.dumps(doc).encode()
                )
                with pytest.raises(ApprovalsUnavailable, match=r"^PRE-AUTHORITY-STATE: "):
                    await GrpcApprovals(channel).recommend(recommended)
            async with aiohttp.ClientSession() as session:
                async with session.get(config.operator.liveness) as answer:
                    assert answer.status == 200
            before = len(states(AGENT))
            await requester.publish(AGENT, termination())
            try:
                await until(lambda: "AgentTermination" in states(AGENT)[before:], "the confirmation")
            except AssertionError as err:  # what the agent's topic holds tells why, where the runner is slow
                raise AssertionError(f"{err}; the agent's topic holds {states(AGENT)}") from err
            await until(lambda: api.find("AgentInstance", SITE.namespace, RESOURCE) is None, "the deletion")
            assert api.find("ConfigMap", SITE.namespace, f"rc-{RESOURCE}-g4") is None
        finally:
            stop.set()
            await asyncio.wait_for(serving, 30)
            await api.stop()
        assert serving.exception() is None

    asyncio.run(scenario())


def test_a_stop_before_the_operator_is_ready_ends_the_agent_host_without_an_error(tmp_path: Path) -> None:
    async def scenario() -> None:
        api = KubeStandin(strimzi=True)
        await api.start()
        mapping = config_of(tmp_path)
        mapping["systems"]["placements"] = {"kind": "answers"}
        config = AgentHostConfig.model_validate(mapping)
        forward = Forward()
        bus = BusClient(MemoryBroker(), group=GROUP, handler=forward)
        process = await build(
            config, materials_of(config), login=login_of(api), bus=bus, forward=forward, topics=None
        )
        assert isinstance(process.lifecycle.placements, AnsweredPlacements)  # the answers fix the placements
        stop = asyncio.Event()
        stop.set()
        try:
            await asyncio.wait_for(serve(process, stop=stop), 30)
        finally:
            await api.stop()
        assert not bus.reading

    asyncio.run(scenario())


class SlowTopics:
    """The bus's administration standing in: a task of its own from its start, ended by its stop, which takes
    a second and asks the operator's liveness endpoint meanwhile."""

    def __init__(self, liveness: str) -> None:
        self.liveness = liveness
        self.end = asyncio.Event()
        self.task: asyncio.Task[bool] | None = None
        self.answered: int | str = ""
        self.ended = ""

    async def start(self) -> None:
        self.task = asyncio.create_task(self.end.wait())

    async def stop(self) -> None:
        await asyncio.sleep(1.0)
        try:
            async with aiohttp.ClientSession() as session, session.get(self.liveness) as answer:
                self.answered = answer.status
        except aiohttp.ClientError as err:
            self.answered = type(err).__name__
        self.end.set()
        assert self.task is not None
        try:
            await self.task
            self.ended = "by its stop"
        except asyncio.CancelledError:
            self.ended = "cancelled"

    async def open_topic(self, name: str, policy: Mapping[str, Any]) -> None:
        return None

    async def delete_topic(self, name: str) -> None:
        return None


def test_the_operator_stops_once_the_other_parts_have_stopped(tmp_path: Path) -> None:
    async def scenario() -> None:
        api = KubeStandin(strimzi=True)
        await api.start()
        mapping = config_of(tmp_path)
        mapping["systems"]["topics"] = {"kind": "bus", "replication": 1}
        config = AgentHostConfig.model_validate(mapping)
        forward = Forward()
        bus = BusClient(MemoryBroker(), group=GROUP, handler=forward)
        administration = SlowTopics(config.operator.liveness)
        process = await build(
            config, materials_of(config), login=login_of(api), bus=bus, forward=forward, topics=administration
        )
        stop, ready = asyncio.Event(), asyncio.Event()
        serving = asyncio.create_task(serve(process, stop=stop, ready=ready))
        try:
            await asyncio.wait_for(ready.wait(), 20)
            stop.set()
            await asyncio.wait_for(serving, 30)
        finally:
            await api.stop()
        assert (administration.answered, administration.ended) == (200, "by its stop")

    asyncio.run(scenario())
