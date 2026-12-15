"""The framework's process in an AI/ML domain (u6g_aiml; specification Sections 16.1 and 16.2): its
configuration, the files it names, and the HTTP interface over admission and the registry, with the agent host
of test_lifecycle as the DMO.

- A configuration loads, its files give the signing key, the trust store and the catalog, and the public key
  set the process writes verifies the grants it signs; one with problems is refused with every problem, in its
  form, its durations and its files; python -m u6g_aiml check says which. The registry's store is the one the
  configuration names, the domain's PostgreSQL with its password's file, which is read before anything
  connects, or the process's own.
- The HTTP interface end to end, on the bus in the process: POST /v1/instantiations answers 202 with the
  record in progress at its Location, GET follows the steps to admitted, the registry's entry holds the
  classification, the agent host realizes the agent and its gate passes, the registry's record raises the copy
  and the history shows both transitions; the request again is answered 200 with its record, its identity with
  other content 409, a request of another form 422 with its problems, an unknown request or instance 404; a
  request the bus stopped runs again when it is posted again; a publisher the trust service does not know is
  refused through it; GET /v1/keys gives the key set that verifies the grants."""

import asyncio
import copy
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from test_admission import CATALOG, TRUST_STORE, AnsweringDomains
from test_agenthost import DESCRIPTOR, NAME
from test_lifecycle import DOMAIN, bench_of, quiet, stopped, until
from test_realization import GRANT, KEYS, NOW, REQUEST, SIGNER
from test_registry import copy_state
from u6g import jws
from u6g.fabric.token import KeySet
from u6g_adapters_idmo.bus import Handler
from u6g_adapters_idmo.memory import MemoryBroker, MemoryBus
from u6g_admission.memory import MemoryDescriptors
from u6g_admission.postgres import PostgresRecords
from u6g_admission.records import MemoryRecords
from u6g_aiml.__main__ import main
from u6g_aiml.app import create_app
from u6g_aiml.process import (
    ConfigRefused,
    Materials,
    load,
    materials_of,
    parts_of,
    registry_name,
    store_of,
    write_key_set,
)
from u6g_registry.memory import MemoryStore
from u6g_registry.postgres import PostgresStore

ROOT = Path(__file__).resolve().parents[1]
INSTANCE = str(NAME)
BODY = {
    "id": "req-0042",
    "descriptorRef": REQUEST.descriptor_ref,
    "domain": DOMAIN,
    "instance": INSTANCE,
    "generation": 4,
    "tier": "standard",
    "values": dict(REQUEST.values),
}


def config_of(
    tmp_path: Path, key: Ed25519PrivateKey | None = None, changes: dict[str, Any] | None = None
) -> Path:
    """A configuration written to tmp_path, with its signing key, and the changes given."""
    pem = (key or Ed25519PrivateKey.generate()).private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )
    (tmp_path / "aiml.pem").write_bytes(pem)
    found: dict[str, Any] = {
        "domain": "aiml-1",
        "listen": "0.0.0.0:8080",
        "signingKey": str(tmp_path / "aiml.pem"),
        "keySetOut": str(tmp_path / "aiml-1.jwks.json"),
        "bus": {"bootstrap": "kafka.u6g-aeros.svc:9092", "clientId": "u6g-aiml-1", "tls": None},
        "descriptors": {"kind": "registry", "url": "https://harbor.u6g.lab", "auth": {"kind": "anonymous"}},
        "catalog": {"directory": str(ROOT / "catalog")},
        "trustStore": str(ROOT / "examples" / "contracts" / "keys" / "publishers.json"),
        "trust": {"example": {"limit": "closedLoopFull"}},
        "fabric": {"kind": "inProcess"},
        "store": {"kind": "inProcess"},
        "policy": {
            "bands": {"standard": {"name": "standard", "rank": 2}},
            "narrowedBounds": {DOMAIN: [dict(b) for b in GRANT.narrowed_bounds]},
            "demotion": copy.deepcopy(dict(GRANT.demotion)),
            "validity": "PT24H",
        },
        "platform": {"platform/runtime": "1.2.0", "platform/fabric": "1.0.0"},
        "timeouts": {"feasibility": "PT5S", "relay": "PT0.05S"},
        "features": None,
    }
    for key_path, value in (changes or {}).items():
        *parents, last = key_path.split(".")
        held = found
        for part in parents:
            held = held[part]
        if value is None:
            held.pop(last, None)
        else:
            held[last] = value
    path = tmp_path / "aiml-config.yaml"
    path.write_text(yaml.safe_dump(found))
    return path


# The configuration


def test_a_configuration_loads_and_the_key_set_it_writes_verifies_its_grants(tmp_path: Path) -> None:
    key = Ed25519PrivateKey.generate()
    config = load(config_of(tmp_path, key))
    materials = materials_of(config)
    assert registry_name(config.descriptors.url) == "harbor.u6g.lab"
    write_key_set(config, materials)
    keys = {"aiml-1": KeySet.from_jwks(json.loads(Path(config.key_set_out).read_text()))}
    token = asyncio.run(jws.sign({"iss": "aiml-1", "jti": "grt-1"}, materials.signer, jws.GRANT))
    assert jws.verify(token, keys, "aiml-1", jws.GRANT)["jti"] == "grt-1"


def test_the_example_configuration_holds() -> None:
    config = load(ROOT / "examples" / "aiml" / "aiml-config.yaml")
    assert config.domain == "aiml-1" and registry_name(config.descriptors.url) == "harbor.u6g.lab"


def test_admission_grants_the_promotion_criteria_the_policy_names(tmp_path: Path) -> None:
    criteria = {
        "window": "PT12H",
        "minFinalOutcomes": 3,
        "maxUnverifiedShare": 0.1,
        "maxUnresolvedConflictRate": 0,
    }
    for changes, expected in (({"policy.promotion": criteria}, criteria), ({}, None)):
        config = load(config_of(tmp_path, changes=changes))
        materials = Materials(SIGNER, TRUST_STORE, CATALOG, None)
        parts = parts_of(config, materials, lambda group, handler: None, lambda: NOW)  # type: ignore[arg-type,return-value]
        assert parts.admission.policy.promotion == expected


def test_a_configuration_with_problems_is_refused_with_every_problem(tmp_path: Path) -> None:
    path = config_of(
        tmp_path,
        changes={"listen": "8080", "policy.validity": "a day", "timeouts.relay": None, "store": None},
    )
    with pytest.raises(ConfigRefused) as refused:
        load(path)
    assert sorted(p.split(":")[0] for p in refused.value.problems) == [
        "listen",
        "policy.validity",
        "store",
        "timeouts.relay",
    ]
    path = config_of(tmp_path, changes={"timeouts.feasibility": "PT0S"})
    with pytest.raises(ConfigRefused, match=r"timeouts\.feasibility: PT0S is no positive duration"):
        load(path)
    missing = config_of(
        tmp_path,
        changes={"trustStore": str(tmp_path / "none.json"), "catalog": {"directory": str(tmp_path / "none")}},
    )
    (tmp_path / "aiml.pem").write_text("no key")
    with pytest.raises(ConfigRefused) as unread:
        materials_of(load(missing))
    assert sorted(p.split(" ")[0].rstrip(":") for p in unread.value.problems) == [
        "catalog",
        "signingKey",
        "trustStore",
    ]
    assert f"catalog: {tmp_path / 'none'} is no directory" in unread.value.problems
    (tmp_path / "empty").mkdir()
    empty = config_of(tmp_path, changes={"catalog": {"directory": str(tmp_path / "empty")}})
    with pytest.raises(ConfigRefused, match="holds no entries"):
        materials_of(load(empty))


def test_the_registrys_store_is_the_one_the_configuration_names(tmp_path: Path) -> None:
    assert isinstance(store_of(load(config_of(tmp_path))), MemoryStore)
    password = tmp_path / "store-password"
    password.write_text("s3cret\n")
    dsn = "postgresql://u6g_registry@postgres.u6g-aiml.svc:5432/u6g_registry"
    postgres = {"kind": "postgres", "dsn": dsn, "passwordFile": str(password)}
    config = load(config_of(tmp_path, changes={"store": postgres}))
    store = store_of(config)
    assert isinstance(store, PostgresStore)
    assert store.dsn == dsn and store.password_file == password
    parts = parts_of(config, materials_of(config), lambda group, handler: None, lambda: NOW)  # type: ignore[arg-type,return-value]
    assert isinstance(parts.store, PostgresStore) and parts.store.dsn == dsn
    assert isinstance(parts.records, PostgresRecords) and parts.records.store is parts.store
    in_process = parts_of(load(config_of(tmp_path)), materials_of(config), lambda g, h: None)  # type: ignore[arg-type,return-value]
    assert isinstance(in_process.records, MemoryRecords) and isinstance(in_process.store, MemoryStore)
    for written, said in ((None, "No such file"), ("  \n", "the file is empty")):
        password.unlink(missing_ok=True)
        if written is not None:
            password.write_text(written)
        with pytest.raises(ConfigRefused) as refused:
            materials_of(config)
        (problem,) = refused.value.problems
        assert problem.startswith(f"store.passwordFile {password}: ") and said in problem, problem
    with pytest.raises(ConfigRefused) as unaddressed:
        load(config_of(tmp_path, changes={"store": postgres | {"dsn": "postgresql://user:pw@db/u6g"}}))
    found = unaddressed.value.problems  # a password in the address is refused: the file holds it
    assert all(p.startswith("store") for p in found) and any(".dsn:" in p for p in found), found


def test_python_m_u6g_aiml_check_says_whether_the_configuration_holds(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["check", "--config", str(config_of(tmp_path))]) == 0
    assert "the configuration of the AI/ML domain aiml-1 holds" in capsys.readouterr().out
    assert main(["check", "--config", str(config_of(tmp_path, changes={"domain": "AI ML"}))]) == 1
    assert "domain:" in capsys.readouterr().err


# The HTTP interface


def test_the_http_interface_admits_an_agent_that_the_registrys_record_raises(tmp_path: Path) -> None:
    config = load(config_of(tmp_path))
    body = {
        "id": "req-0042",
        "descriptorRef": REQUEST.descriptor_ref,
        "domain": DOMAIN,
        "instance": INSTANCE,
        "generation": 4,
        "tier": "standard",
        "values": dict(REQUEST.values),
    }

    async def scenario() -> None:
        b = await bench_of(answered=True)
        buses: list[MemoryBus] = []

        def bus_of(group: str, handler: Handler) -> MemoryBus:
            buses.append(MemoryBus(b.broker, group=group, handler=handler))
            return buses[-1]

        materials = Materials(SIGNER, TRUST_STORE, CATALOG, None)
        descriptors = MemoryDescriptors.published({REQUEST.descriptor_ref: DESCRIPTOR})
        parts = parts_of(config, materials, bus_of, lambda: NOW, descriptors)
        await parts.registry.start()
        relay = asyncio.create_task(parts.relay.run())
        app = create_app(parts.admission, parts.registry)
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://aiml") as c:
                taken = await c.post("/v1/instantiations", json=body)
                assert taken.status_code == 202 and taken.headers["location"] == "/v1/instantiations/req-0042"
                assert taken.json()["state"] == "inProgress"
                states: list[str] = []

                async def admitted() -> bool:
                    states.append((await c.get("/v1/instantiations/req-0042")).json()["state"])
                    return states[-1] != "inProgress"

                for _ in range(500):
                    if await admitted():
                        break
                    await asyncio.sleep(0.01)
                assert states[-1] == "admitted"
                record = (await c.get("/v1/instantiations/req-0042")).json()
                assert record["ceiling"] == "closedLoopFull" and record["grant"]["ref"] == "grt-req-0042"
                entry = (await c.get(f"/v1/entries/{INSTANCE}")).json()
                assert entry["classification"]["composition"] == "closedLoop" and entry["writer"] == "aiml-1"
                await until(
                    lambda: copy_state(b) == "closedLoopFull", "the copy raised by the registry's record"
                )
                await quiet(b)
                history = (await c.get(f"/v1/history/{INSTANCE}")).json()
                assert [(t["to"], t["decider"]) for t in history] == [
                    ("admittedNotActive", "admission"),
                    ("closedLoopFull", "activation gate"),
                ]
                again = await c.post("/v1/instantiations", json=body)
                assert again.status_code == 200 and again.json() == record
                other = await c.post("/v1/instantiations", json=body | {"tier": "gold"})
                assert other.status_code == 409 and "taken with other content" in other.json()["message"]
                wrong = await c.post("/v1/instantiations", json={"id": "req-0043", "tier": "standard"})
                assert wrong.status_code == 422 and len(wrong.json()["problems"]) == 5
                assert (await c.get("/v1/instantiations/req-0099")).status_code == 404
                assert (await c.get("/v1/entries/tx-1/example.link-assurance/i-0099")).status_code == 404
                assert (await c.get("/v1/history/tx-1/example.link-assurance/i-0099")).status_code == 404
                keys = {"aiml-1": KeySet.from_jwks((await c.get("/v1/keys")).json())}
                assert (
                    jws.verify(record["grant"]["signature"], keys, "aiml-1", jws.GRANT)["jti"]
                    == "grt-req-0042"
                )
                health = (await c.get("/v1/health")).json()
                assert health == {"status": "ok", "domain": "aiml-1", "running": 0}
                assert jws.verify(record["grant"]["signature"], KEYS, "aiml-1", jws.GRANT)["sub"] == INSTANCE
        finally:
            relay.cancel()
            for bus in buses:
                await bus.stop()
            await stopped(b)

    asyncio.run(scenario())


def test_a_request_the_bus_stopped_runs_again_when_it_is_posted_again(tmp_path: Path) -> None:
    config = load(config_of(tmp_path))

    async def scenario() -> None:
        broker = MemoryBroker()

        async def ignore(topic: str, message: Any) -> None:
            return None

        def bus_of(group: str, handler: Handler) -> MemoryBus:
            return MemoryBus(broker, group=group, handler=ignore)

        materials = Materials(SIGNER, TRUST_STORE, CATALOG, None)
        descriptors = MemoryDescriptors.published({REQUEST.descriptor_ref: DESCRIPTOR})
        parts = parts_of(config, materials, bus_of, lambda: NOW, descriptors)
        domains = AnsweringDomains(failing=1)
        parts.admission.domains = domains
        app = create_app(parts.admission, parts.registry)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://aiml") as c:
            first = await c.post("/v1/instantiations", json=BODY)
            assert first.status_code == 202
            await until(lambda: not parts.admission.running("req-0042"), "the run the bus stopped")
            stopped_at = (await c.get("/v1/instantiations/req-0042")).json()
            assert stopped_at["state"] == "inProgress" and domains.sent == []
            again = await c.post("/v1/instantiations", json=BODY)
            assert again.status_code == 200
            await until(lambda: not parts.admission.running("req-0042"), "the run again")
            assert (await c.get("/v1/instantiations/req-0042")).json()["state"] == "admitted"
            assert [r.grant.ref for r in domains.sent] == ["grt-req-0042"]

    asyncio.run(scenario())


def test_an_unknown_publisher_is_refused_through_the_http_interface(tmp_path: Path) -> None:
    config = load(config_of(tmp_path, changes={"trust": {}}))

    async def scenario() -> None:
        broker = MemoryBroker()

        async def ignore(topic: str, message: Any) -> None:
            return None

        def bus_of(group: str, handler: Handler) -> MemoryBus:
            return MemoryBus(broker, group=group, handler=ignore)

        materials = Materials(SIGNER, TRUST_STORE, CATALOG, None)
        descriptors = MemoryDescriptors.published({REQUEST.descriptor_ref: DESCRIPTOR})
        parts = parts_of(config, materials, bus_of, lambda: NOW, descriptors)
        app = create_app(parts.admission, parts.registry)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://aiml") as c:
            body = {
                "id": "req-0050",
                "descriptorRef": REQUEST.descriptor_ref,
                "domain": DOMAIN,
                "instance": INSTANCE,
                "generation": 4,
                "tier": "standard",
                "values": dict(REQUEST.values),
            }
            await c.post("/v1/instantiations", json=body)
            await until(lambda: not parts.admission.running("req-0050"), "the refusal")
            record = (await c.get("/v1/instantiations/req-0050")).json()
            assert record["state"] == "refused"
            assert [d["code"] for d in record["diagnosis"]] == ["ADM-TRUST"]

    asyncio.run(scenario())
