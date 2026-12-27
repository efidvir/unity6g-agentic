"""The framework's process in an AI/ML domain (u6g_aiml; specification Sections 16.1 and 16.2): its
configuration, the files it names, and the HTTP interface over admission and the registry, with the agent host
of test_lifecycle as the DMO.

- A configuration loads, its files give the signing key, the trust store and the catalog, and the public key
  set the process writes verifies the grants it signs; one with problems is refused with every problem, in its
  form, its durations and its files; python -m u6g_aiml check says which. The registry's store is the one the
  configuration names, the domain's PostgreSQL with its password's file, which is read before anything
  connects, or the process's own.
- Evaluation, where the configuration names it: the readers of each domain's outcome, event and verdict
  streams, POST /v1/evaluations evaluating an instance at once with the objectives its descriptor declares,
  each unknown without its samples, its report on the agent's topic, GET /v1/evaluations/{id} and
  GET /v1/assurance/{instance} answering it, and what evaluation does not evaluate refused; a domain without
  evaluation answers 404; a descriptor of another hash refused; a reader that lost the stream layer reads
  again.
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
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from test_admission import CATALOG, IMAGES_KEY, TRUST_STORE, AnsweringDomains
from test_agenthost import DESCRIPTOR, NAME
from test_lifecycle import DOMAIN, bench_of, quiet, stopped, until
from test_realization import GRANT, KEYS, NOW, REQUEST, SIGNER
from test_registry import ENTRY, copy_state
from u6g import jws
from u6g.fabric.token import KeySet
from u6g.generated.aiml.aiml_config_schema import AimlEvaluation
from u6g.generated.registry.registry_entry_schema import RegistryEntry
from u6g.integrity import content_hash
from u6g.names import InstanceName
from u6g.stream import StreamRecord, StreamUnavailable
from u6g_adapters_idmo import topics
from u6g_adapters_idmo.bus import Handler
from u6g_adapters_idmo.memory import MemoryBroker, MemoryBus
from u6g_admission.memory import MemoryDescriptors, MemoryServing
from u6g_admission.ports import Fetched
from u6g_admission.postgres import PostgresRecords
from u6g_admission.records import MemoryRecords
from u6g_aiml.__main__ import main
from u6g_aiml.app import create_app
from u6g_aiml.evaluation import DeclaredObjectives, SampledObjectives, keep_reading, objective_names, plans_of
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
from u6g_eval.objectives import Status
from u6g_eval.samples import ObservationLog, Observed
from u6g_registry.memory import MemoryStore
from u6g_registry.postgres import PostgresStore

ROOT = Path(__file__).resolve().parents[1]
INSTANCE = str(NAME)
ADMITTED = InstanceName.assigned("tx-1", "example.link-assurance", "aiml-1", "req-0042")
"""The instance the domain assigns the request req-0042 ([FW] 9.1)."""
BODY = {
    "id": "req-0042",
    "descriptorRef": REQUEST.descriptor_ref,
    "domain": DOMAIN,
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
    (tmp_path / "publishers.json").write_text(json.dumps(TRUST_STORE.to_json()))
    found: dict[str, Any] = {
        "domain": "aiml-1",
        "listen": "0.0.0.0:8080",
        "signingKey": str(tmp_path / "aiml.pem"),
        "keySetOut": str(tmp_path / "aiml-1.jwks.json"),
        "bus": {"bootstrap": "kafka.u6g-aeros.svc:9092", "clientId": "u6g-aiml-1", "tls": None},
        "descriptors": {"kind": "registry", "url": "https://harbor.u6g.lab", "auth": {"kind": "anonymous"}},
        "catalog": {"directory": str(ROOT / "catalog")},
        "trustStore": str(tmp_path / "publishers.json"),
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
        "serving": None,
        "evaluation": None,
        "telemetry": {"endpoint": "http://otel-collector.u6g-system.svc:4317", "sampling": 0.1},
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


def test_admission_raises_the_model_endpoints_on_the_servers_the_configuration_names(tmp_path: Path) -> None:
    """The stand-in model serving of the configuration's servers (A-57), and none where it is null."""
    model, inference = "mlflow://aiml-1/link-fade-forecaster", "http://link-fade-predictor.u6g-aiml"
    servers = {"servers": [{"model": model, "inference": inference}]}
    materials = Materials(SIGNER, TRUST_STORE, CATALOG, None)
    for changes, expected in (({"serving": servers}, {model: inference}), ({}, None)):
        config = load(config_of(tmp_path, changes=changes))
        parts = parts_of(config, materials, lambda group, handler: None, lambda: NOW)  # type: ignore[arg-type,return-value]
        serving = parts.admission.serving
        assert (serving.servers if isinstance(serving, MemoryServing) else serving) == expected
    with pytest.raises(ConfigRefused) as refused:
        load(config_of(tmp_path, changes={"serving": {"servers": []}}))
    assert refused.value.problems[0].startswith("serving")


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
    body = dict(BODY)

    async def scenario() -> None:
        b = await bench_of(answered=True)
        buses: list[MemoryBus] = []

        def bus_of(group: str, handler: Handler) -> MemoryBus:
            buses.append(MemoryBus(b.broker, group=group, handler=handler))
            return buses[-1]

        materials = Materials(SIGNER, TRUST_STORE, CATALOG, None)
        descriptors = MemoryDescriptors.published({REQUEST.descriptor_ref: DESCRIPTOR}, signer=IMAGES_KEY)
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
                assert (record["instance"], record["generation"]) == (str(ADMITTED), 1)
                entry = (await c.get(f"/v1/entries/{ADMITTED}")).json()
                assert entry["classification"]["composition"] == "closedLoop" and entry["writer"] == "aiml-1"
                await until(
                    lambda: copy_state(b, ADMITTED.resource_name, 1) == "closedLoopFull",
                    "the copy raised by the registry's record",
                )
                await quiet(b)
                history = (await c.get(f"/v1/history/{ADMITTED}")).json()
                assert [(t["to"], t["decider"]) for t in history] == [
                    ("admittedNotActive", "admission"),
                    ("closedLoopFull", "activation gate"),
                ]
                again = await c.post("/v1/instantiations", json=body)
                assert again.status_code == 200 and again.json() == record
                other = await c.post("/v1/instantiations", json=body | {"tier": "gold"})
                assert other.status_code == 409 and "taken with other content" in other.json()["message"]
                wrong = await c.post("/v1/instantiations", json={"id": "req-0043", "tier": "standard"})
                assert wrong.status_code == 422 and wrong.json()["problems"] == [
                    "descriptorRef: Field required",
                    "domain: Field required",
                    "values: Field required",
                ]
                named = await c.post(
                    "/v1/instantiations", json=body | {"instance": INSTANCE, "generation": 4}
                )
                assert named.status_code == 422 and named.json()["problems"] == [  # [FW] 9.1: the DMO's
                    "instance: Extra inputs are not permitted",
                    "generation: Extra inputs are not permitted",
                ]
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
                claims = jws.verify(record["grant"]["signature"], KEYS, "aiml-1", jws.GRANT)
                assert claims["sub"] == "req-0042" and "gen" not in claims  # [FW] 9.1: the request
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
        descriptors = MemoryDescriptors.published({REQUEST.descriptor_ref: DESCRIPTOR}, signer=IMAGES_KEY)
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
            assert [r.grant.ref for _, _, r in domains.sent] == ["grt-req-0042"]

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
        descriptors = MemoryDescriptors.published({REQUEST.descriptor_ref: DESCRIPTOR}, signer=IMAGES_KEY)
        parts = parts_of(config, materials, bus_of, lambda: NOW, descriptors)
        app = create_app(parts.admission, parts.registry)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://aiml") as c:
            body = BODY | {"id": "req-0050"}
            await c.post("/v1/instantiations", json=body)
            await until(lambda: not parts.admission.running("req-0050"), "the refusal")
            record = (await c.get("/v1/instantiations/req-0050")).json()
            assert record["state"] == "refused"
            assert [d["code"] for d in record["diagnosis"]] == ["ADM-TRUST"]

    asyncio.run(scenario())


class NoRecords:
    """A stream that holds no record yet: its reading waits."""

    def __init__(self) -> None:
        self.asked = 0

    async def records(self) -> Any:
        self.asked += 1
        await asyncio.Event().wait()
        yield StreamRecord(b"", b"", ())


EVALUATION = {
    "domains": [DOMAIN],
    "window": "PT15M",
    "period": "PT5M",
    "keep": "PT1H",
    "plans": [{"object": "link-0041", "kpi": "kpi/link-capacity-ratio", "value": 1000}],
}


def test_the_http_interface_evaluates_an_instance_at_once_and_answers_its_assurance(tmp_path: Path) -> None:
    config = load(config_of(tmp_path, changes={"evaluation": EVALUATION}))

    async def scenario() -> None:
        broker = MemoryBroker()

        async def ignore(topic: str, message: Any) -> None:
            return None

        def bus_of(group: str, handler: Handler) -> MemoryBus:
            return MemoryBus(broker, group=group, handler=ignore)

        streams: dict[str, tuple[NoRecords, float]] = {}

        def records_of(topic: str, since_s: float) -> NoRecords:
            streams[topic] = (NoRecords(), since_s)
            return streams[topic][0]

        materials = Materials(SIGNER, TRUST_STORE, CATALOG, None)
        descriptors = MemoryDescriptors.published({REQUEST.descriptor_ref: DESCRIPTOR}, signer=IMAGES_KEY)
        parts = parts_of(config, materials, bus_of, lambda: NOW, descriptors, records_of=records_of)
        evaluation = parts.evaluation
        assert evaluation is not None and evaluation.period_s == 300.0
        streamed = ("events", "observations", "outcomes", "verdicts")
        assert sorted(evaluation.readers) == [f"u6g.{s}.{DOMAIN}" for s in streamed]
        assert {topic: since for topic, (_, since) in streams.items()} == dict.fromkeys(
            evaluation.readers, 3600.0
        )
        await parts.registry.admit(ENTRY)
        app = create_app(parts.admission, parts.registry, evaluation.service)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://aiml") as c:
            body = {"instance": INSTANCE, "generation": 4}
            inactive = await c.post("/v1/evaluations", json=body)
            assert inactive.status_code == 409
            assert inactive.json()["problems"] == [
                f"{INSTANCE} is admittedNotActive, which evaluation does not evaluate"
            ]
            await parts.registry.decide(
                INSTANCE, 4, "advisory", cause="the gate", evidence={}, decider="gate"
            )
            taken = await c.post("/v1/evaluations", json=body)
            assert taken.status_code == 200, taken.text
            found = taken.json()
            assert taken.headers["location"] == f"/v1/evaluations/{found['id']}"
            assert (found["instance"], found["generation"], found["promotion"]) == (INSTANCE, 4, None)
            assert found["report"]["state"] == "restricted"
            assert found["report"]["objectives"] == [
                {"kpi": "link-availability", "status": "unknown"},
                {"kpi": "link-capacity-ratio", "status": "unknown"},
            ]
            assert (await c.get(f"/v1/evaluations/{found['id']}")).json() == found
            assert (await c.get(f"/v1/assurance/{INSTANCE}")).json() == found
            reports = [
                m
                for m in broker.messages(topics.agent(NAME.resource_name))
                if m.message_type == "AssuranceReport"
            ]
            assert len(reports) == 1
            other = await c.post("/v1/evaluations", json=body | {"generation": 3})
            assert other.status_code == 409 and "holds no generation 3 of" in other.json()["message"]
            wrong = await c.post("/v1/evaluations", json={"instance": INSTANCE})
            assert wrong.status_code == 422 and wrong.json()["problems"] == ["generation: Field required"]
            assert (await c.get("/v1/evaluations/evl-none")).status_code == 404
            assert (await c.get("/v1/assurance/tx-1/other/i-1")).status_code == 404
        without = create_app(parts.admission, parts.registry)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=without), base_url="http://aiml") as c:
            assert (await c.post("/v1/evaluations", json=body)).status_code == 404
            assert (await c.get(f"/v1/assurance/{INSTANCE}")).status_code == 404

    asyncio.run(scenario())


def test_the_declared_objectives_are_the_descriptors_each_unknown_and_fetched_once_per_hash() -> None:
    class Counting(MemoryDescriptors):
        fetched = 0

        async def fetch(self, ref: str) -> Fetched:
            Counting.fetched += 1
            return await super().fetch(ref)

    async def scenario() -> None:
        descriptors = Counting({REQUEST.descriptor_ref: Fetched(dict(DESCRIPTOR), ())}, {})
        declared = DeclaredObjectives(descriptors)
        moment = datetime.fromtimestamp(NOW, UTC)
        for _ in range(2):
            found = await declared.statuses(ENTRY, moment, moment)
            assert found == {"link-availability": Status.UNKNOWN, "link-capacity-ratio": Status.UNKNOWN}
        assert Counting.fetched == 1
        other = RegistryEntry.model_validate(
            ENTRY.model_dump(mode="json", by_alias=True, exclude_none=True)
            | {"descriptor": {"ref": REQUEST.descriptor_ref, "contentHash": "sha256:" + "c" * 64}}
        )
        with pytest.raises(ValueError, match="hashes to sha256:"):
            await declared.statuses(other, moment, moment)

    asyncio.run(scenario())
    assert objective_names({"objectives": [{"kpi": "catalog://kpi/link-availability@1.0.0"}]}) == [
        "link-availability"
    ]
    assert objective_names({}) == []


def test_a_reader_that_lost_the_stream_layer_reads_again() -> None:
    class Losing:
        runs = 0

        async def run(self) -> None:
            Losing.runs += 1
            if Losing.runs == 1:
                raise StreamUnavailable("the stream layer is away")
            await asyncio.Event().wait()

    async def scenario() -> None:
        reading = asyncio.create_task(keep_reading(Losing(), "u6g.outcomes.tx-1", pause_s=0.01))
        await until(lambda: Losing.runs == 2, "the second reading")
        reading.cancel()

    asyncio.run(scenario())


def test_the_sampled_objectives_take_the_samples_their_kpis_name_from_the_scopes_objects() -> None:
    """Each objective's status over the window from the samples its KPI's entry names, of the objects of the
    entry's control scope, with the site's plans; unknown where the KPI's entry names no samples (version
    1.0.0) and where the target is bound at instantiation, which no request carries yet."""
    sampled = copy.deepcopy(dict(DESCRIPTOR))
    for objective in sampled["objectives"]:
        objective["kpi"] = objective["kpi"].replace("@1.0.0", "@1.1.0")
    entry = RegistryEntry.model_validate(
        ENTRY.model_dump(mode="json", by_alias=True, exclude_none=True)
        | {"descriptor": {"ref": REQUEST.descriptor_ref, "contentHash": content_hash(sampled)}}
    )
    end = datetime.fromtimestamp(NOW, UTC)
    start = end - timedelta(minutes=15)
    capacity = "transport/metric/capacity"

    async def statuses(descriptor: dict[str, Any], values: dict[str, float]) -> dict[str, Status]:
        log = ObservationLog(3600.0, wall=lambda: end)
        for name, value in values.items():
            log.add(capacity, Observed(name, end, value))
        log.add(capacity, Observed("link-0099", end, 1.0))  # beyond the scope
        plans = plans_of(
            load_evaluation(
                {
                    "plans": [
                        {"object": "link-0041", "kpi": "kpi/link-capacity-ratio", "value": 1000},
                        {"object": "link-0042", "kpi": "kpi/link-capacity-ratio", "value": 500},
                    ]
                }
            )
        )
        descriptors = MemoryDescriptors({REQUEST.descriptor_ref: Fetched(descriptor, ())}, {})
        objectives = SampledObjectives(descriptors, CATALOG, log, plans)
        found = await objectives.statuses(entry if descriptor is sampled else ENTRY, start, end)
        return dict(found)

    met = asyncio.run(statuses(sampled, {"link-0041": 900.0, "link-0042": 400.0}))
    assert met == {"link-availability": Status.UNKNOWN, "link-capacity-ratio": Status.MET}
    risky = asyncio.run(statuses(sampled, {"link-0041": 900.0, "link-0042": 310.0}))
    assert risky["link-capacity-ratio"] == Status.AT_RISK
    missed = asyncio.run(statuses(sampled, {"link-0041": 500.0}))
    assert missed["link-capacity-ratio"] == Status.NOT_MET
    unplanned = asyncio.run(statuses(sampled, {"link-0057": 500.0}))
    assert unplanned["link-capacity-ratio"] == Status.UNKNOWN
    unsampled = asyncio.run(statuses(dict(DESCRIPTOR), {"link-0041": 900.0}))
    assert unsampled == {"link-availability": Status.UNKNOWN, "link-capacity-ratio": Status.UNKNOWN}


def load_evaluation(changes: dict[str, Any]) -> AimlEvaluation:
    """The evaluation settings of the tests, with the changes given."""
    return AimlEvaluation.model_validate(EVALUATION | changes)


def test_a_plan_given_twice_is_refused() -> None:
    twice = {"object": "link-0041", "kpi": "kpi/link-capacity-ratio", "value": 1000}
    with pytest.raises(ValueError, match="given twice"):
        plans_of(load_evaluation({"plans": [twice, twice | {"value": 900}]}))
