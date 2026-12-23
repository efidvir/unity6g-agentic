"""Work item 0.5, the registration of a published version in the catalog (u6g_catalog.register) and u6g
publish, which publishes the descriptor and registers its version (specification Section 4.4).

- A published version is registered once its checks pass: the reference resolves to a descriptor artifact by
  its digest, the artifact holds the descriptor of that identity and version in its publisher's repository,
  valid against its schema, its content hash and signature verify, and its catalog references resolve.
- Each check refuses with its status: 400 for a request of another form, 409 for another artifact of a
  registered version, 422 for an artifact that fails a check, 502 for a registry that does not answer.
- [FW] 3.5.19: a registered version is immutable (a property test over sequences of registrations).
- The service's routes, and u6g publish over TCP against a registry and a catalog service, with verify,
  resolve and lint against the published artifact and the service."""

import asyncio
import json
import re
import tempfile
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from hypothesis import given, settings
from hypothesis import strategies as st
from oci_standin import OciRegistry, SyncAsgi
from test_descriptor_images import with_images
from u6g.integrity import private_jwk
from u6g_catalog.app import create_app
from u6g_catalog.build import build_index, load
from u6g_catalog.oci import ArtifactReference, Blob, Registry, registry_url
from u6g_catalog.register import Register, Registrar, RegistrationError, precedence, resolver
from u6g_cli.descriptor import Document, LocalSigner, TrustStore, parse, sign
from u6g_cli.descriptor.publish import DESCRIPTOR, publish
from u6g_cli.main import main

ROOT = Path(__file__).resolve().parents[1]
REFERENCE = ROOT / "examples" / "contracts" / "descriptor" / "link-assurance.yaml"
TRUST = ROOT / "examples" / "contracts" / "keys" / "publishers.json"
INDEX = build_index(load(ROOT / "catalog"))
DOMAIN = "unity6g.example"
KEY = Ed25519PrivateKey.generate()
SIGNER = LocalSigner("example-publisher", KEY)
TEST_TRUST = TrustStore({DOMAIN: {"example": {"example-publisher": KEY.public_key()}}})
NOW = datetime(2026, 12, 7, 12, 0, tzinfo=UTC)


def reference() -> dict[str, Any]:
    value: dict[str, Any] = yaml.safe_load(REFERENCE.read_text())
    return value


def variant(version: str, change: Callable[[dict[str, Any]], Any] | None = None) -> Document:
    """The reference at another version, changed where asked, signed with the test key."""
    value = reference()
    value["identity"]["version"] = version
    if change is not None:
        change(value)
    return Document(sign(value, SIGNER), {})


def client_of(standin: OciRegistry) -> Callable[[ArtifactReference], Registry]:
    return lambda ref: Registry("http://registry", ref.repository, transport=SyncAsgi(standin.app))


def registrar(root: Path, standin: OciRegistry, trust: TrustStore) -> Registrar:
    return Registrar(
        Register(root), trust, resolver(INDEX), client_of(standin), frozenset({"registry"}), clock=lambda: NOW
    )


OTHER = "sha256:" + "1" * 64
"""A digest of another artifact in the same repository."""


def published(standin: OciRegistry, document: Document, trust: TrustStore) -> str:
    registry = Registry("http://registry", "example/link-assurance", transport=SyncAsgi(standin.app))
    return str(publish(document, registry, trust).artifact)


def pushed_untagged(standin: OciRegistry, value: dict[str, Any], repository: str) -> str:
    """A descriptor artifact pushed by its digest alone, as nothing but the registry checks it."""
    import rfc8785

    registry = Registry("http://registry", repository, transport=SyncAsgi(standin.app))
    done = registry.push_artifact(DESCRIPTOR, [Blob(DESCRIPTOR, rfc8785.dumps(value))])
    return f"oci://registry/{repository}@{done['digest']}"


# The register


def test_a_published_version_is_registered_once_its_checks_pass(tmp_path: Path) -> None:
    standin = OciRegistry()
    artifact = published(standin, parse(REFERENCE.read_text()), TrustStore.load(TRUST))
    checks = registrar(tmp_path / "register", standin, TrustStore.load(TRUST))
    status, record = checks.add("example.link-assurance", "1.4.2", artifact)
    assert status == 201
    assert record == {
        "id": "example.link-assurance",
        "version": "1.4.2",
        "kind": "LocalAgentDescriptor",
        "name": "Wireless link assurance",
        "publisher": "example",
        "domain": "transport",
        "trustDomain": DOMAIN,
        "artifact": artifact,
        "contentHash": reference()["integrity"]["contentHash"],
        "kid": "example-publisher",
        "registered": "2026-12-07T12:00:00Z",
    }
    pulls = len(standin.requests)
    assert checks.add("example.link-assurance", "1.4.2", artifact) == (200, record)
    assert len(standin.requests) == pulls, "a version registered with that artifact is answered as it stands"
    held = tmp_path / "register" / "example.link-assurance" / "1.4.2.json"
    assert json.loads(held.read_text()) == record
    assert checks.register.versions("example.link-assurance") == ["1.4.2"]
    assert checks.register.records() == [record]
    assert list((tmp_path / "register" / "example.link-assurance").iterdir()) == [held]


def unreachable(_: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("connection refused")


REFUSALS: list[tuple[str, int, str]] = [
    ("an identity of another form", 400, "is no descriptor identity"),
    ("a version of another form", 400, "is no version"),
    ("a version with build metadata", 400, "is no version"),
    ("a reference of another form", 400, "no artifact reference"),
    (
        "a registry the catalog does not pull from",
        422,
        "the catalog pulls from registry; the reference names",
    ),
    ("another artifact for a registered version", 409, "is registered with"),
    ("a digest the registry does not hold", 422, "holds no manifest"),
    ("the artifact of another version", 422, "holds example.link-assurance@1.4.2; the registration names"),
    ("another publisher's repository", 422, "in the repository example/link-assurance; the reference names"),
    ("an artifact that is no descriptor artifact", 422, "is no descriptor artifact"),
    ("a descriptor that its schema refuses", 422, "holds no valid descriptor: /operations"),
    ("a signature the trust domain's key does not verify", 422, "does not verify"),
    ("a reference the catalog does not hold", 422, "holds no entry for 1 of its references: .*rsl@9.9.9"),
    ("a registry that does not answer", 502, "ConnectError"),
]


@pytest.mark.parametrize(("case", "status", "message"), REFUSALS, ids=[r[0] for r in REFUSALS])
def test_what_registration_refuses(tmp_path: Path, case: str, status: int, message: str) -> None:
    standin = OciRegistry()
    trust = TrustStore.load(TRUST)
    artifact = original = published(standin, parse(REFERENCE.read_text()), trust)
    checks = registrar(tmp_path / "register", standin, trust)
    agent, version = "example.link-assurance", "1.4.2"
    if case == "an identity of another form":
        agent = "Example.Link-Assurance"
    elif case == "a version of another form":
        version = "1.4"
    elif case == "a version with build metadata":
        version = "1.4.2+build.7"
    elif case == "a reference of another form":
        artifact = artifact.replace("oci://", "https://")
    elif case == "a registry the catalog does not pull from":
        artifact = artifact.replace("oci://registry/", "oci://mirror/")
    elif case == "another artifact for a registered version":
        checks.add(agent, version, artifact)
        artifact = artifact.split("@")[0] + "@" + OTHER
    elif case == "a digest the registry does not hold":
        artifact = artifact[: -len("0" * 64)] + "0" * 64
    elif case == "the artifact of another version":
        version = "1.4.3"
    elif case == "another publisher's repository":
        artifact = pushed_untagged(standin, reference(), "another/link-assurance")
    elif case == "an artifact that is no descriptor artifact":
        manifest = json.loads(standin.manifests[ArtifactReference.parse(artifact).digest])
        layer = manifest["layers"][0]["digest"]
        registry = Registry("http://registry", "example/link-assurance", transport=SyncAsgi(standin.app))
        done = registry.push_artifact(
            "application/vnd.example+json", [Blob(DESCRIPTOR, standin.blobs[layer])]
        )
        artifact = f"oci://registry/example/link-assurance@{done['digest']}"
    elif case == "a descriptor that its schema refuses":
        value = sign({k: v for k, v in reference().items() if k != "operations"}, SIGNER)
        artifact = pushed_untagged(standin, value, "example/link-assurance")
        checks = registrar(tmp_path / "register", standin, TEST_TRUST)
    elif case == "a signature the trust domain's key does not verify":
        checks = registrar(tmp_path / "register", standin, TEST_TRUST)
    elif case == "a reference the catalog does not hold":
        document = variant(
            "1.5.0",
            lambda v: v["scope"]["observation"]["metrics"].append("catalog://transport/metric/rsl@9.9.9"),
        )
        artifact = published(standin, document, TEST_TRUST)
        checks, version = registrar(tmp_path / "register", standin, TEST_TRUST), "1.5.0"
    elif case == "a registry that does not answer":
        checks = Registrar(
            Register(tmp_path / "register"),
            trust,
            resolver(INDEX),
            lambda ref: Registry(
                "http://registry", ref.repository, transport=httpx.MockTransport(unreachable)
            ),
            frozenset({"registry"}),
        )
    with pytest.raises(RegistrationError, match=message) as refused:
        checks.add(agent, version, artifact)
    assert refused.value.status == status
    held = [record["artifact"] for record in checks.register.records()]
    assert held == ([original] if case == "another artifact for a registered version" else [])


# [FW] 3.5.19


ARTIFACTS: dict[str, tuple[str, str]] = {}
"""Three artifacts in one registry: two of the version 2.0.0 with other content, one of 2.1.0."""
STANDIN = OciRegistry()


def loop_budget(budget: str) -> Callable[[dict[str, Any]], None]:
    def change(value: dict[str, Any]) -> None:
        value["operations"]["loopBudget"] = budget

    return change


def artifacts() -> dict[str, tuple[str, str]]:
    if not ARTIFACTS:
        for name, version, budget in (("a", "2.0.0", "PT5S"), ("b", "2.0.0", "PT6S"), ("c", "2.1.0", "PT5S")):
            document = variant(version, loop_budget(budget))
            ARTIFACTS[name] = (version, pushed_untagged(STANDIN, document.value, "example/link-assurance"))
    return ARTIFACTS


@settings(max_examples=40, deadline=None)
@given(attempts=st.lists(st.sampled_from(["a", "b", "c"]), min_size=1, max_size=6))
def test_fw_3_5_19_a_registered_version_is_immutable(attempts: list[str]) -> None:
    """Over generated sequences of registrations of three artifacts, two of one version: the first artifact
    registered for a version stays its artifact; the same artifact again is answered as it stands (200),
    another one refused (409), and the record written first stays as it was written."""
    found = artifacts()
    with tempfile.TemporaryDirectory() as root:
        checks = registrar(Path(root), STANDIN, TEST_TRUST)
        first: dict[str, str] = {}
        written: dict[str, str] = {}
        for name in attempts:
            version, artifact = found[name]
            if version not in first:
                status, record = checks.add("example.link-assurance", version, artifact)
                assert status == 201 and record["artifact"] == artifact
                first[version] = artifact
                written[version] = (Path(root) / "example.link-assurance" / f"{version}.json").read_text()
            elif first[version] == artifact:
                assert checks.add("example.link-assurance", version, artifact)[0] == 200
            else:
                with pytest.raises(RegistrationError) as refused:
                    checks.add("example.link-assurance", version, artifact)
                assert refused.value.status == 409
            for v, text in written.items():
                assert (Path(root) / "example.link-assurance" / f"{v}.json").read_text() == text
        assert checks.register.versions("example.link-assurance") == sorted(first, key=precedence)


def test_versions_are_ordered_by_their_precedence() -> None:
    ordered = [
        "1.0.0-alpha",
        "1.0.0-alpha.1",
        "1.0.0-alpha.beta",
        "1.0.0-beta.2",
        "1.0.0-beta.11",
        "1.0.0",
        "1.2.0",
    ]
    assert sorted(reversed(ordered), key=precedence) == ordered


# The service


def test_the_service_registers_and_answers(tmp_path: Path) -> None:
    standin = OciRegistry()
    trust = TrustStore.load(TRUST)
    artifact = published(standin, parse(REFERENCE.read_text()), trust)
    app = create_app(INDEX, registrar=registrar(tmp_path / "register", standin, trust))

    async def run() -> None:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://c") as client:
            put = await client.put("/v1/agents/example.link-assurance@1.4.2", json={"artifact": artifact})
            assert put.status_code == 201 and put.json()["artifact"] == artifact
            again = await client.put("/v1/agents/example.link-assurance@1.4.2", json={"artifact": artifact})
            assert again.status_code == 200 and again.json() == put.json()
            other = artifact.split("@")[0] + "@" + OTHER
            conflict = await client.put("/v1/agents/example.link-assurance@1.4.2", json={"artifact": other})
            assert conflict.status_code == 409 and "is registered with" in conflict.json()["message"]
            for path, body in (
                ("/v1/agents/example.link-assurance", {"artifact": artifact}),
                ("/v1/agents/example.link-assurance@1.4.2", {"artifact": artifact, "force": True}),
                ("/v1/agents/example.link-assurance@1.4.2", {"digest": "sha256:0"}),
            ):
                assert (await client.put(path, json=body)).status_code == 400
            assert (await client.put("/v1/agents/a@1.0.0", content=b"{")).status_code == 400
            listed = (await client.get("/v1/agents")).json()["agents"]
            assert listed == [put.json()]
            assert (await client.get("/v1/agents", params={"publisher": "another"})).json()["agents"] == []
            assert len((await client.get("/v1/agents", params={"domain": "transport"})).json()["agents"]) == 1
            versions = (await client.get("/v1/agents/example.link-assurance")).json()
            assert versions == {"id": "example.link-assurance", "versions": ["1.4.2"], "latest": "1.4.2"}
            assert (await client.get("/v1/agents/example.link-assurance@1.4.2")).json() == put.json()
            assert (await client.get("/v1/agents/example.link-assurance@9.9.9")).status_code == 404
            assert (await client.get("/v1/agents/example.nothing")).status_code == 404
            assert (await client.get("/v1/health")).json()["registered"] == 1
        plain = httpx.ASGITransport(app=create_app(INDEX))
        async with httpx.AsyncClient(transport=plain, base_url="http://c") as client:
            assert (await client.get("/v1/agents")).status_code == 404
            assert "registered" not in (await client.get("/v1/health")).json()

    asyncio.run(run())


# u6g publish over TCP


@contextmanager
def served(app: Any) -> Iterator[str]:
    """An application on a port of its own, served by uvicorn in a thread; its address."""
    import uvicorn
    from u6g_faultproxy.__main__ import bind

    listener = bind(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(app, lifespan="off", log_level="warning"))
    thread = threading.Thread(target=lambda: asyncio.run(server.serve(sockets=[listener])))
    thread.start()
    try:
        for _ in range(500):
            if server.started:
                break
            time.sleep(0.01)
        yield f"http://127.0.0.1:{listener.getsockname()[1]}"
    finally:
        server.should_exit = True
        thread.join(timeout=30)


def over_http(reference: ArtifactReference) -> Registry:
    return Registry(registry_url(reference.registry, plain_http=True), reference.repository)


def test_u6g_publish_registers_the_version_over_tcp(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    standin = OciRegistry()
    trust = tmp_path / "publishers.json"
    trust.write_text(json.dumps(TEST_TRUST.to_json()))
    key = tmp_path / "example-publisher.jwk"
    key.write_text(json.dumps(private_jwk(KEY, "example-publisher")))
    agent = tmp_path / "agent"
    agent.mkdir()
    descriptor = tmp_path / "link-assurance.yaml"
    (agent / "u6g-agent.yaml").write_text(f"descriptor: {descriptor}\n")
    sbom = tmp_path / "ms.spdx.json"
    sbom.write_text('{"spdxVersion": "SPDX-2.3"}')
    with served(standin.app) as registry:
        host = registry.removeprefix("http://")
        value = sign(with_images(standin, reference(), host), SIGNER)  # the images in the registry
        descriptor.write_text(yaml.safe_dump(value, sort_keys=False))
        allowed = frozenset({host})
        catalog = Registrar(Register(tmp_path / "register"), TEST_TRUST, resolver(INDEX), over_http, allowed)
        refusing = Registrar(
            Register(tmp_path / "other"), TrustStore.load(TRUST), resolver(INDEX), over_http, allowed
        )
        with (
            served(create_app(INDEX, registrar=catalog)) as service,
            served(create_app(INDEX, registrar=refusing)) as other,
        ):
            args = ["publish", str(agent), "--registry", host, "--plain-http", "--catalog", service]
            args += ["--trust", str(trust), "--key", str(key)]
            assert main([*args, "--sbom", f"link-assurance-ms={sbom}"]) == 0
            first = capsys.readouterr().out.splitlines()
            assert main(args) == 0
            second = capsys.readouterr().out.splitlines()
            refused = [*args[:-6], "--catalog", other, "--trust", str(trust), "--key", str(key)]
            assert main(refused) == 2
            assert "refused example.link-assurance@1.4.2 (422)" in capsys.readouterr().err
            images = [value["deployment"][c]["artifact"] for c in ("ms", "ae", "de", "act")]
            assert first[:4] == [f"signed the image {image}" for image in images]
            assert second[:4] == [f"the image {image} is signed already" for image in images]
            artifact = first[4].split(" ")[1].rstrip(",")
            assert first[4] == f"published {artifact}, tagged {host}/example/link-assurance:1.4.2"
            assert artifact.startswith(f"oci://{host}/example/link-assurance@sha256:")
            assert sum(line.startswith("attached ") for line in first) == 2
            when = r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ"
            added = rf"registered example\.link-assurance@1\.4\.2 in {re.escape(service)} on {when}"
            assert re.fullmatch(added, first[-1])
            assert second[4] == first[4] and sum(line.startswith("already attached ") for line in second) == 1
            assert second[-1].startswith("already registered example.link-assurance@1.4.2")

            assert main(["descriptor", "verify", artifact, "--trust", str(trust), "--plain-http"]) == 0
            verified = capsys.readouterr().out.strip()
            content = value["integrity"]["contentHash"]
            assert verified == f"verified {artifact}: {content}, signed with example-publisher"
            assert main(["descriptor", "verify", artifact, "--trust", str(trust)]) == 2  # TLS on a plain port
            capsys.readouterr()
            assert main(["descriptor", "resolve", str(REFERENCE), "--catalog", service]) == 0
            resolved = capsys.readouterr().out.splitlines()
            rsl = INDEX["entries"]["transport/metric/rsl@1.3.0"]["digest"]
            assert (
                f"/scope/observation/metrics/0: catalog://transport/metric/rsl@1.3.0 Metric {rsl}" in resolved
            )
            assert resolved[-1] == f"every reference resolves in {service}"
            assert (
                main(["descriptor", "lint", str(REFERENCE), "--catalog", service, "--trust", str(TRUST)]) == 0
            )
            capsys.readouterr()
            broken = tmp_path / "broken.yaml"
            broken.write_text(REFERENCE.read_text().replace("rsl@1.3.0", "rsl@9.9.9"))
            assert main(["descriptor", "resolve", str(broken), "--catalog", service]) == 1
            assert main(["descriptor", "lint", str(broken), "--catalog", service]) == 1
            assert "EXT-02" in capsys.readouterr().out

    empty = tmp_path / "empty"
    empty.mkdir()
    nowhere = ["--registry", "r", "--catalog", "http://c", "--trust", str(TRUST), "--key", str(key)]
    assert main(["publish", str(empty), *nowhere]) == 2
    assert "holds neither an agent file u6g-agent.yaml nor descriptor.yaml" in capsys.readouterr().err
    (empty / "u6g-agent.yaml").write_text("catalog: ../catalog\n")
    assert main(["publish", str(empty), *nowhere]) == 2
    assert "names no descriptor" in capsys.readouterr().err
    assert main(["descriptor", "resolve", str(REFERENCE), "--catalog", "http://127.0.0.1:9"]) == 2
    assert "the catalog at http://127.0.0.1:9: ConnectError" in capsys.readouterr().err


def test_publish_takes_an_agent_s_descriptor_yaml(tmp_path: Path) -> None:
    from u6g_cli.descriptor.commands import descriptor_in

    (tmp_path / "descriptor.yaml").write_text(REFERENCE.read_text())
    assert descriptor_in(tmp_path) == tmp_path / "descriptor.yaml"
    assert descriptor_in(REFERENCE) == REFERENCE
