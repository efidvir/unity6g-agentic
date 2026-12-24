"""Item 1.10, the runtimes' registration entries in SPIRE (u6g_agenthost.spire; specification Section 22; the
owner's decision of 2026-12-13), against a stand-in of SPIRE's entry service.

- An entry registered with its parent, selectors and DNS names; registered again, the entry SPIRE holds; the
  entry of an identity with the selectors given removed, page after page, the identity's other entries, as
  other generations' are, left; an identity without entries removed without a call to delete.
- The admin socket without TLS, the server's address over mutual TLS with the agent host's files; a target and
  files that do not go together, files that cannot be read, and the server's refusals, each named.
- The configuration's SPIRE server checked with every problem, and the realization of the reference agent
  registering its four runtimes in SPIRE and termination removing them.
- Section 22: whatever the realizations and terminations, SPIRE ends holding one entry for each identity
  registered and not removed since."""

import asyncio
import shutil
import tempfile
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any

import grpc
import grpc.aio
import pytest
from cryptography.hazmat.primitives import serialization
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from test_agenthost import NAME
from test_identity import Authority
from test_process import config_of
from test_realization import REQUEST, RESOURCE, world
from u6g.generated.agenthost.agenthost_config_schema import AgentHostConfig, AgentHostTls
from u6g.vendor.spire.api.server.entry.v1 import entry_pb2, entry_pb2_grpc
from u6g.vendor.spire.api.types import entry_pb2 as types
from u6g.vendor.spire.api.types import status_pb2
from u6g_agenthost import spire
from u6g_agenthost.process import ConfigRefused, materials_of, systems_of
from u6g_agenthost.realization import realize, terminate
from u6g_agenthost.spire import IdentityRefused, SpireIdentities, check_target, selector_of, spiffe_id_of

TRUST = "unity6g.example"
PARENT = f"spiffe://{TRUST}/u6g/agents-nodes"
AE = f"spiffe://{TRUST}/d/tx-1/agent/link-assurance-0042-88e3ed9f/ae"
SELECTORS = ["k8s:ns:u6g-agents", f"k8s:sa:{RESOURCE}-g4-ms-ae", "k8s:container-name:ae-runtime"]
DNS = [f"{RESOURCE}-g4-ae.u6g-agents.svc"]


@pytest.fixture
def sockets() -> Iterator[Path]:
    """A directory of a short path, as a socket's path is limited in length."""
    found = Path(tempfile.mkdtemp(prefix="u6g-"))
    try:
        yield found
    finally:
        shutil.rmtree(found)


def key_of(entry: types.Entry) -> tuple[str, str, frozenset[tuple[str, str]]]:
    selectors = frozenset((s.type, s.value) for s in entry.selectors)
    return entry.spiffe_id.SerializeToString().hex(), entry.parent_id.SerializeToString().hex(), selectors


class EntryStandin(entry_pb2_grpc.EntryServicer):
    """SPIRE's entry service: entries by their id, a similar entry (the same SPIFFE ID, parent and selectors)
    answered ALREADY_EXISTS, the pages of ListEntries, and refusals on demand."""

    def __init__(self) -> None:
        self.entries: dict[str, types.Entry] = {}
        self.refuse_create = 0
        self.refuse_delete = 0
        self.vanish = False
        """An entry listed then deleted by another caller before the removal deletes it."""
        self.calls: list[str] = []

    async def BatchCreateEntry(
        self, request: entry_pb2.BatchCreateEntryRequest, context: Any
    ) -> entry_pb2.BatchCreateEntryResponse:
        self.calls.append("create")
        results = []
        for entry in request.entries:
            Result = entry_pb2.BatchCreateEntryResponse.Result
            if self.refuse_create:
                status = status_pb2.Status(code=self.refuse_create, message="caller is not an admin")
                results.append(Result(status=status))
                continue
            held = next((e for e in self.entries.values() if key_of(e) == key_of(entry)), None)
            if held is not None:
                results.append(Result(status=status_pb2.Status(code=6, message="similar entry"), entry=held))
                continue
            created = types.Entry()
            created.CopyFrom(entry)
            created.id = str(uuid.uuid4())
            self.entries[created.id] = created
            results.append(Result(status=status_pb2.Status(code=0), entry=created))
        return entry_pb2.BatchCreateEntryResponse(results=results)

    async def ListEntries(
        self, request: entry_pb2.ListEntriesRequest, context: Any
    ) -> entry_pb2.ListEntriesResponse:
        self.calls.append("list")
        wanted = request.filter.by_spiffe_id
        found = sorted((e for e in self.entries.values() if e.spiffe_id == wanted), key=lambda e: e.id)
        if request.filter.HasField("by_selectors"):  # MATCH_EXACT, the one match the agent host asks
            exactly = {(s.type, s.value) for s in request.filter.by_selectors.selectors}
            found = [e for e in found if {(s.type, s.value) for s in e.selectors} == exactly]
        if request.page_token:  # pages by the entries' ids: an entry deleted meanwhile moves no other
            found = [e for e in found if e.id > request.page_token]
        page = found[: request.page_size]
        more = len(found) > request.page_size
        if self.vanish and page:
            self.entries.pop(page[0].id)
            self.vanish = False
        return entry_pb2.ListEntriesResponse(entries=page, next_page_token=page[-1].id if more else "")

    async def BatchDeleteEntry(
        self, request: entry_pb2.BatchDeleteEntryRequest, context: Any
    ) -> entry_pb2.BatchDeleteEntryResponse:
        self.calls.append("delete")
        results = []
        Result = entry_pb2.BatchDeleteEntryResponse.Result
        for found in request.ids:
            if self.refuse_delete:
                status = status_pb2.Status(code=self.refuse_delete, message="datastore unavailable")
            elif self.entries.pop(found, None) is None:
                status = status_pb2.Status(code=5, message="not found")
            else:
                status = status_pb2.Status(code=0)
            results.append(Result(status=status, id=found))
        return entry_pb2.BatchDeleteEntryResponse(results=results)


@asynccontextmanager
async def admin_socket(path: Path) -> AsyncIterator[EntryStandin]:
    """The stand-in on an admin socket, as SPIRE serves its local callers."""
    standin = EntryStandin()  # type: ignore[abstract]
    server = grpc.aio.server()
    entry_pb2_grpc.add_EntryServicer_to_server(standin, server)
    server.add_insecure_port(f"unix://{path}")
    await server.start()
    try:
        yield standin
    finally:
        await server.stop(None)


def pem(key: Any) -> bytes:
    found: bytes = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )
    return found


@asynccontextmanager
async def over_tls(directory: Path) -> AsyncIterator[tuple[EntryStandin, int, AgentHostTls]]:
    """The stand-in at an address over mutual TLS, and the agent host's files of the same trust domain."""
    domain = Authority(TRUST)
    server_key, server_certificate = domain.issue(f"spiffe://{TRUST}/spire/server", names=("localhost",))
    key, certificate = domain.issue(f"spiffe://{TRUST}/ns/u6g-system/sa/agenthost")
    ca = domain.certificate.public_bytes(serialization.Encoding.PEM)
    for name, content in (
        ("tls.crt", certificate.public_bytes(serialization.Encoding.PEM)),
        ("tls.key", pem(key)),
        ("ca.crt", ca),
    ):
        (directory / name).write_bytes(content)
    files = AgentHostTls(
        certificate=str(directory / "tls.crt"), key=str(directory / "tls.key"), ca=str(directory / "ca.crt")
    )
    standin = EntryStandin()  # type: ignore[abstract]
    server = grpc.aio.server()
    entry_pb2_grpc.add_EntryServicer_to_server(standin, server)
    credentials = grpc.ssl_server_credentials(
        [(pem(server_key), server_certificate.public_bytes(serialization.Encoding.PEM))],
        root_certificates=ca,
        require_client_auth=True,
    )
    port = server.add_secure_port("localhost:0", credentials)
    await server.start()
    try:
        yield standin, port, files
    finally:
        await server.stop(None)


def selectors_of(entry: types.Entry) -> list[str]:
    return [f"{s.type}:{s.value}" for s in entry.selectors]


# The entry service


def test_an_entry_is_registered_once_and_every_entry_of_its_identity_removed(
    sockets: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(spire, "PAGE", 2)

    async def scenario() -> tuple[str, str, list[types.Entry], int, list[str]]:
        async with admin_socket(sockets / "api.sock") as standin:
            identities = SpireIdentities(f"unix://{sockets / 'api.sock'}", PARENT, None)
            first = await identities.register(AE, SELECTORS, DNS)
            again = await identities.register(AE, SELECTORS, DNS)
            held = list(standin.entries.values())
            for n in range(4):  # entries of the same identity on other pods, as an earlier attempt left them
                await identities.register(AE, [*SELECTORS[:2], f"k8s:pod-name:other-{n}"], DNS)
            await identities.register(
                f"spiffe://{TRUST}/d/tx-1/agent/link-assurance-0042-88e3ed9f/de", SELECTORS, []
            )
            standin.vanish = True  # an entry deleted by another caller between the list and the delete
            await identities.remove(AE, SELECTORS)
            left = len(standin.entries)
            standin.calls.clear()
            await identities.remove(AE, SELECTORS)
            return first, again, held, left, standin.calls

    first, again, held, left, calls = asyncio.run(scenario())
    assert first == again and len(held) == 1
    (entry,) = held
    assert (entry.spiffe_id.trust_domain, entry.spiffe_id.path) == (
        TRUST,
        "/d/tx-1/agent/link-assurance-0042-88e3ed9f/ae",
    )
    assert (entry.parent_id.trust_domain, entry.parent_id.path) == (TRUST, "/u6g/agents-nodes")
    assert selectors_of(entry) == SELECTORS and list(entry.dns_names) == DNS
    assert left == 5  # the Decision Engine's entry and the identity's entries on other pods stay
    assert calls == ["list"]  # nothing left to delete


def test_the_server_over_mutual_tls_with_the_agent_hosts_files(sockets: Path) -> None:
    async def scenario() -> tuple[int, str]:
        async with over_tls(sockets) as (standin, port, files):
            identities = SpireIdentities(f"localhost:{port}", PARENT, files)
            await identities.register(AE, SELECTORS, DNS)
            count = len(standin.entries)
            missing = files.model_copy(update={"key": str(sockets / "absent.key")})
            with pytest.raises(ConnectionError) as raised:
                await SpireIdentities(f"localhost:{port}", PARENT, missing).register(AE, SELECTORS, DNS)
            return count, str(raised.value)

    count, refused = asyncio.run(scenario())
    assert count == 1 and refused.startswith("the agent host's TLS files: ")


def test_the_servers_refusals_and_the_forms_it_takes_are_named(sockets: Path) -> None:
    async def scenario() -> list[str]:
        found = []
        async with admin_socket(sockets / "api.sock") as standin:
            identities = SpireIdentities(f"unix://{sockets / 'api.sock'}", PARENT, None)
            standin.refuse_create = 7
            with pytest.raises(IdentityRefused) as raised:
                await identities.register(AE, SELECTORS, DNS)
            found.append(str(raised.value))
            standin.refuse_create = 0
            await identities.register(AE, SELECTORS, DNS)
            standin.refuse_delete = 14
            with pytest.raises(IdentityRefused) as raised:
                await identities.remove(AE, SELECTORS)
            found.append(str(raised.value))
        return found

    created, removed = asyncio.run(scenario())
    assert created == f"the SPIRE server did not register {AE}: code 7 caller is not an admin"
    assert removed.startswith(f"the SPIRE server did not remove the entries of {AE}: ")
    assert removed.endswith(": code 14 datastore unavailable")
    for text in ("http://example.org/a", "spiffe:///a", "spiffe://example.org:8080/a", "spiffe://a/b?c=d"):
        with pytest.raises(ValueError, match="is no SPIFFE ID"):
            spiffe_id_of(text)
    assert spiffe_id_of(PARENT).path == "/u6g/agents-nodes"
    for text in ("k8s", "k8s:", ":ns:x"):
        with pytest.raises(ValueError, match="is no selector"):
            selector_of(text)
    assert (selector_of("k8s:ns:u6g-agents").type, selector_of("k8s:ns:u6g-agents").value) == (
        "k8s",
        "ns:u6g-agents",
    )
    files = AgentHostTls(certificate="c", key="k", ca="a")
    with pytest.raises(ValueError, match="takes no TLS files"):
        check_target("unix:///run/spire/api.sock", files)
    with pytest.raises(ValueError, match="takes the agent host's TLS files"):
        check_target("spire-server.spire.svc:8081", None)


# The configuration and the realization


def test_the_configured_spire_server_is_checked_with_every_problem(tmp_path: Path) -> None:
    config = config_of(tmp_path)
    config["systems"]["identities"] = {
        "kind": "spire",
        "server": "unix:///run/spire/server/api.sock",
        "parentId": PARENT,
        "tls": None,
    }
    named = AgentHostConfig.model_validate(config)
    materials_of(named)
    identities = systems_of(named, None).identities
    assert isinstance(identities, SpireIdentities)
    assert (identities.target, identities.parent.path, identities.files) == (
        "unix:///run/spire/server/api.sock",
        "/u6g/agents-nodes",
        None,
    )
    tls = {
        "certificate": str(tmp_path / "absent.crt"),
        "key": str(tmp_path / "a.key"),
        "ca": str(tmp_path / "a"),
    }
    for server, files, expected in (
        ("unix:///run/spire/server/api.sock", tls, "takes no TLS files"),
        ("spire-server.spire.svc:8081", None, "takes the agent host's TLS files"),
        ("spire-server.spire.svc:8081", tls, "systems.identities: "),
    ):
        config["systems"]["identities"].update(server=server, tls=files)
        with pytest.raises(ConfigRefused) as raised:
            materials_of(AgentHostConfig.model_validate(config))
        assert len(raised.value.problems) == 1 and raised.value.problems[0].startswith("systems.identities: ")
        assert expected in raised.value.problems[0]
    config["systems"]["identities"].update(server="unix:///run/spire/server/api.sock", tls=None, parentId="x")
    with pytest.raises(ValueError, match="parentId"):
        AgentHostConfig.model_validate(config)


def test_the_realization_registers_its_runtimes_in_spire_and_termination_removes_them(sockets: Path) -> None:
    async def scenario() -> tuple[dict[str, tuple[list[str], list[str]]], int]:
        async with admin_socket(sockets / "api.sock") as standin:
            w = world()
            host = replace(w.host, identities=SpireIdentities(f"unix://{sockets / 'api.sock'}", PARENT, None))
            await realize(host, REQUEST)
            held = {
                f"spiffe://{e.spiffe_id.trust_domain}{e.spiffe_id.path}": (selectors_of(e), list(e.dns_names))
                for e in standin.entries.values()
            }
            await terminate(host, NAME, 4)
            return held, len(standin.entries)

    held, left = asyncio.run(scenario())
    capabilities = ("ms", "ae", "de", "act")
    assert sorted(held) == sorted(NAME.workload_identity(TRUST, c) for c in capabilities)
    assert held[NAME.workload_identity(TRUST, "ae")] == (SELECTORS, DNS)
    assert held[NAME.workload_identity(TRUST, "act")][1] == [f"{RESOURCE}-g4-act.u6g-agents.svc"]
    assert left == 0


OPERATION = st.tuples(st.sampled_from(["register", "remove"]), st.sampled_from(["ms", "ae", "de"]))


@settings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(st.lists(OPERATION, min_size=1, max_size=12))
def test_22_spire_holds_one_entry_for_each_identity_registered_and_not_removed_since(
    operations: list[tuple[str, str]],
) -> None:
    """Section 22, each runtime's identity a registration entry of the domain's SPIRE server: over generated
    sequences of registrations, repeats among them, and removals, the server ends holding one entry for each
    identity registered and not removed since, with its selectors and DNS names."""

    async def scenario(path: Path) -> dict[str, list[types.Entry]]:
        async with admin_socket(path) as standin:
            identities = SpireIdentities(f"unix://{path}", PARENT, None)
            for operation, capability in operations:
                identity = NAME.workload_identity(TRUST, capability)
                selectors = [f"k8s:container-name:{capability}-runtime"]
                if operation == "register":
                    await identities.register(
                        identity, selectors, [f"{RESOURCE}-{capability}.u6g-agents.svc"]
                    )
                else:
                    await identities.remove(identity, selectors)
            found: dict[str, list[types.Entry]] = {}
            for entry in standin.entries.values():
                found.setdefault(entry.spiffe_id.path.rsplit("/", 1)[1], []).append(entry)
            return found

    directory = Path(tempfile.mkdtemp(prefix="u6g-"))
    try:
        found = asyncio.run(scenario(directory / "api.sock"))
    finally:
        shutil.rmtree(directory)
    expected = set()
    for operation, capability in operations:
        if operation == "register":
            expected.add(capability)
        else:
            expected.discard(capability)
    assert set(found) == expected
    for capability, entries in found.items():
        (entry,) = entries
        assert selectors_of(entry) == [f"k8s:container-name:{capability}-runtime"]
        assert list(entry.dns_names) == [f"{RESOURCE}-{capability}.u6g-agents.svc"]
