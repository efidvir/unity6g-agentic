"""Item 1.10, an Analytics Engine's feature gateway (u6g.ae.features, u6g.runtime.gateway; decision of
2026-12-13; docs/design/runtime-process.md).

- Feast's answers read: the values of get-online-features by entity and feature, those PRESENT alone, the join
  key's column left out, and an answer whose columns do not hold together refused; the version of a feature
  service from its tag version in the registry server's record.
- The reads go to the feature store the configuration names: the feature service and the entities under the
  join key; another status, or no answer, refused as unavailable.
- The runtime's own reads: a subject's values from the last read, read again at each refresh for every subject
  asked for, and dropped after three reads without them.
- The activation gate's model check: the feature set passes at the pinned version alone, the feature gateway's
  failure named (Section 15.4, item 2).
- The logic's GetFeatures on the gateway socket, and the refusals of the gateway; the process serves the
  gateway, refusing a socket that cannot be served; the entrypoint gives an Analytics Engine its feature
  gateway and closes it.
- The agent host writes the site's feature store into an Analytics Engine's configuration that pins a feature
  set, and refuses the realization where the site names none."""

import asyncio
import copy
import json
import shutil
import tempfile
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import grpc
import grpc.aio
import httpx
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from test_ae_runtime import config as ae_config
from test_agenthost import CATALOG, CONFIGS, DESCRIPTOR, INSTANCE, PLACEMENT, SITE
from test_gate_runtime import HOOK, PINNED, Described, build, evidence, request
from test_runtime_process import environ
from u6g import entrypoint
from u6g.ae import AnalyticsRuntime
from u6g.ae.features import STALE_READS, FeatureGateway, FeaturesRefused, values_of, version_of
from u6g.ae.models import Gateways
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.identity import WorkloadIdentity
from u6g.logic.v1 import logic_pb2, logic_pb2_grpc
from u6g.process import ProcessRefused, RuntimeProcess, Systems, read_environment
from u6g.runtime import FaultLog
from u6g.runtime.gateway import RuntimeGatewayServicer, serve_gateway
from u6g_agenthost.configuration import ResolutionError, resolve

STORE = CONFIGS["ae"]["analytics"]["featureStore"]
SERVICE = "link-fade-v3"
LINKS = ["link-0041", "link-0042", "link-0057"]


@pytest.fixture
def sockets() -> Iterator[Path]:
    """A directory of a short path, as a socket's path is limited in length."""
    found = Path(tempfile.mkdtemp(prefix="u6g-"))
    try:
        yield found
    finally:
        shutil.rmtree(found)


def answer(values: dict[str, list[Any]], statuses: dict[str, list[str]] | None = None) -> dict[str, Any]:
    """get-online-features' answer for the links, a column for each feature after the join key's."""
    names = ["link_id", *values]
    columns = [LINKS, *values.values()]
    return {
        "metadata": {"feature_names": names},
        "results": [
            {
                "values": column,
                "statuses": (statuses or {}).get(name, ["PRESENT"] * len(column)),
                "event_timestamps": ["2026-12-13T12:00:00Z"] * len(column),
            }
            for name, column in zip(names, columns, strict=True)
        ],
    }


FEATURES = answer(
    {"rain-rate-mm-h": [12.5, 0.0, 3.0], "rsl-dbm-mean-10s": [-52.0, -48.5, -60.25]},
    {"rain-rate-mm-h": ["PRESENT", "PRESENT", "NOT_FOUND"]},
)
TABLE = {
    "link-0041": {"rain-rate-mm-h": 12.5, "rsl-dbm-mean-10s": -52.0},
    "link-0042": {"rain-rate-mm-h": 0.0, "rsl-dbm-mean-10s": -48.5},
    "link-0057": {"rsl-dbm-mean-10s": -60.25},
}
"""What the stand-in's feature service holds, by link."""


class FeatureStoreStandin:
    """Feast's feature server and registry server as the gateway asks them: the values the table holds for
    the entities a request names, NOT_FOUND for the others."""

    def __init__(self, record: Any = None, status: int = 200) -> None:
        self.record = record if record is not None else {"spec": {"name": SERVICE, "tags": {"version": "3"}}}
        self.status = status
        self.requests: list[httpx.Request] = []
        self.fail = False

    def online(self, entities: list[str]) -> dict[str, Any]:
        names = ["link_id", "rain-rate-mm-h", "rsl-dbm-mean-10s"]
        results: list[dict[str, list[Any]]] = [{"values": entities, "statuses": ["PRESENT"] * len(entities)}]
        for name in names[1:]:
            held = [TABLE.get(entity, {}).get(name) for entity in entities]
            statuses = ["NOT_FOUND" if value is None else "PRESENT" for value in held]
            results.append({"values": held, "statuses": statuses})
        return {"metadata": {"feature_names": names}, "results": results}

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.fail:
            raise httpx.ConnectError("no route to the feature store", request=request)
        if request.url.path == "/get-online-features":
            entities = json.loads(request.content)["entities"]["link_id"]
            return httpx.Response(self.status, json=self.online(entities))
        if request.url.path == f"/api/v1/feature_services/{SERVICE}":
            return httpx.Response(self.status, json=self.record)
        return httpx.Response(404, json={"detail": "not found"})

    def gateway(self, store: dict[str, Any] | None = None) -> FeatureGateway:
        found = RuntimeConfig.model_validate(CONFIGS["ae"]).analytics
        assert found is not None and found.feature_store is not None and found.feature_set is not None
        chosen = found.feature_store.model_copy(update=store or {})
        return FeatureGateway(chosen, found.feature_set, transport=httpx.MockTransport(self.handle))


# Feast's answers


def test_the_values_of_an_answer_are_those_present_by_entity_and_feature() -> None:
    found = values_of(FEATURES, LINKS, "link_id")
    assert found == {
        "link-0041": {"rain-rate-mm-h": 12.5, "rsl-dbm-mean-10s": -52.0},
        "link-0042": {"rain-rate-mm-h": 0.0, "rsl-dbm-mean-10s": -48.5},
        "link-0057": {"rsl-dbm-mean-10s": -60.25},
    }
    short = copy.deepcopy(FEATURES)
    short["results"][1]["values"].pop()
    unnamed = copy.deepcopy(FEATURES)
    unnamed["metadata"]["feature_names"].pop()
    for refused, why in (
        (short, "answers 2 values for 3 entities"),
        (unnamed, "feature names and results do not match"),
        ({"results": []}, "the answer lacks"),
        ([], "the answer lacks"),
    ):
        with pytest.raises(FeaturesRefused, match=why):
            values_of(refused, LINKS, "link_id")


def test_the_version_of_a_feature_service_is_its_tag_version() -> None:
    assert version_of({"spec": {"tags": {"version": "3"}}}) == 3
    assert version_of({"featureService": {"spec": {"tags": {"version": "4"}}}}) == 4
    assert version_of({"name": SERVICE, "tags": {"version": 5}}) == 5
    records: list[Any] = [{"spec": {"tags": {}}}, {"spec": {"tags": {"version": "v3"}}}, {}, None, []]
    for record in records:
        assert version_of(record) is None


# The reads


def test_the_gateway_reads_the_feature_service_by_its_entities_from_the_configured_store() -> None:
    store = FeatureStoreStandin()

    async def scenario() -> tuple[dict[str, Any], list[str]]:
        gateway = store.gateway()
        try:
            found = await gateway.online(SERVICE, LINKS, 2.0)
            failures = []
            for status, fail in ((503, False), (200, True)):
                store.status, store.fail = status, fail
                with pytest.raises(FeaturesRefused) as refused:
                    await gateway.online(SERVICE, LINKS, 2.0)
                failures.append(str(refused.value))
        finally:
            await gateway.aclose()
        return found, failures

    found, failures = asyncio.run(scenario())
    assert found["link-0041"] == {"rain-rate-mm-h": 12.5, "rsl-dbm-mean-10s": -52.0}
    first = store.requests[0]
    assert str(first.url) == f"{STORE['online']}/get-online-features" and first.method == "POST"
    assert json.loads(first.content) == {"feature_service": SERVICE, "entities": {"link_id": LINKS}}
    assert failures[0].startswith("the feature server answered 503")
    assert failures[1].startswith("the feature server gave no answer")


def test_the_runtime_reads_the_features_of_the_subjects_asked_for_at_each_refresh() -> None:
    store = FeatureStoreStandin()

    async def scenario() -> list[dict[str, Any]]:
        gateway = store.gateway()
        seen = [dict(gateway("link-0041"))]
        await gateway.refresh()
        seen.append(dict(gateway("link-0041")))
        seen.append(dict(gateway("link-0057")))
        await gateway.refresh()
        seen.append(dict(gateway("link-0057")))
        store.fail = True
        for _ in range(STALE_READS - 1):
            await gateway.refresh()
        seen.append(dict(gateway("link-0041")))
        await gateway.refresh()
        seen.append(dict(gateway("link-0041")))
        await gateway.aclose()
        return seen

    first, read, asked, partial, held, dropped = asyncio.run(scenario())
    assert first == {} and asked == {} and held == read and dropped == {}
    assert read == {"rain-rate-mm-h": 12.5, "rsl-dbm-mean-10s": -52.0}
    assert partial == {"rsl-dbm-mean-10s": -60.25}
    bodies = [json.loads(r.content) for r in store.requests if r.url.path == "/get-online-features"]
    assert bodies[0]["entities"] == {"link_id": ["link-0041"]}
    assert bodies[1]["entities"] == {"link_id": ["link-0041", "link-0057"]}


def test_the_refresh_runs_until_the_gateway_closes() -> None:
    store = FeatureStoreStandin()

    async def scenario() -> tuple[int, int]:
        gateway = store.gateway({"refresh": "PT0.05S"})
        gateway("link-0042")
        await gateway.start()
        await asyncio.sleep(0.3)
        await gateway.aclose()
        reads = len(store.requests)
        await asyncio.sleep(0.15)
        return reads, len(store.requests)

    reads, later = asyncio.run(scenario())
    assert reads >= 3 and later == reads


# The activation gate


VERSIONS = {
    "the pinned version": ({"spec": {"tags": {"version": "3"}}}, 200, []),
    "another version": (
        {"spec": {"tags": {"version": "2"}}},
        200,
        ["the feature gateway serves version 2 of link-fade-v3, the descriptor pins version 3"],
    ),
    "no version": (
        {"spec": {"tags": {}}},
        200,
        ["the feature gateway serves no version of link-fade-v3, the descriptor pins version 3"],
    ),
    "no such service": (
        {"detail": "none"},
        404,
        ["the feature gateway serves no version of link-fade-v3, the descriptor pins version 3"],
    ),
    "a registry that fails": (
        {"detail": "down"},
        503,
        [
            "the feature gateway could not read the feature set link-fade-v3: "
            "the registry server answered 503: "
        ],
    ),
}


def model_check(record: Any, status: int, fail: bool = False) -> tuple[bool, list[str], list[httpx.Request]]:
    store = FeatureStoreStandin(record=record, status=status)
    store.fail = fail

    async def scenario() -> tuple[bool, list[str]]:
        gateway = store.gateway()
        cfg = ae_config()
        runtime = AnalyticsRuntime(cfg, faults=FaultLog(), report=lambda e: None, gateway=gateway)
        answer = build(cfg, models=[logic_pb2.ModelInUse(hook=HOOK, digest=PINNED)])
        try:
            found = await runtime.gate_checks(Described(answer)).answer(request("model"))
        finally:
            await gateway.aclose()
        return found.passed, evidence(found).get("mismatches", [])

    passed, mismatches = asyncio.run(scenario())
    return passed, mismatches, store.requests


@pytest.mark.parametrize(("record", "status", "mismatches"), VERSIONS.values(), ids=VERSIONS.keys())
def test_the_model_check_takes_the_feature_sets_version_from_the_registry(
    record: Any, status: int, mismatches: list[str]
) -> None:
    passed, found, requests = model_check(record, status)
    assert passed is (mismatches == [])
    assert [m[: len(n)] for m, n in zip(found, mismatches, strict=True)] == mismatches
    assert len(requests) == 1 and requests[0].url.params["project"] == STORE["project"]
    assert str(requests[0].url).startswith(f"{STORE['registry']}/api/v1/feature_services/{SERVICE}?")


RECORDS = st.one_of(
    st.integers(1, 6).map(lambda v: ({"spec": {"tags": {"version": str(v)}}}, 200, v)),
    st.integers(1, 6).map(lambda v: ({"featureService": {"spec": {"tags": {"version": v}}}}, 200, v)),
    st.sampled_from(["v3", "3.0", "", "three"]).map(
        lambda t: ({"spec": {"tags": {"version": t}}}, 200, None)
    ),
    st.sampled_from([404, 500, 503]).map(lambda s: ({"detail": "x"}, s, None)),
)


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(RECORDS, st.booleans())
def test_15_4_the_model_check_passes_the_feature_set_at_the_pinned_version_alone(
    found: tuple[Any, int, int | None], fail: bool
) -> None:
    """Section 15.4, item 2: over generated records of the registry, with or without a connection, the feature
    set passes the model check when the registry answers the pinned version, 3, and fails otherwise, naming
    what it found."""
    record, status, version = found
    passed, mismatches, _ = model_check(record, status, fail)
    assert passed is (version == 3 and not fail)
    assert passed or len(mismatches) == 1


# The logic's gateway


def test_the_logic_reads_its_feature_set_through_the_gateway_socket(sockets: Path) -> None:
    store = FeatureStoreStandin()

    async def scenario() -> list[Any]:
        gateway = store.gateway()
        servers = [
            await serve_gateway(RuntimeGatewayServicer(gateway, SERVICE, 2.0), str(sockets / "runtime.sock")),
            await serve_gateway(RuntimeGatewayServicer(None, SERVICE, 2.0), str(sockets / "none.sock")),
            await serve_gateway(RuntimeGatewayServicer(None, None, 2.0), str(sockets / "ms.sock")),
        ]
        found: list[Any] = []

        async def ask(socket: str, call: Callable[[Any], Any]) -> None:
            async with grpc.aio.insecure_channel(f"unix://{sockets / socket}") as channel:
                try:
                    found.append(await call(logic_pb2_grpc.RuntimeGatewayStub(channel)))
                except grpc.aio.AioRpcError as err:
                    found.append((err.code(), err.details()))

        def features(service: str, *entities: str) -> Callable[[Any], Any]:
            request = logic_pb2.FeatureRequest(feature_service=service, entities=list(entities))
            return lambda stub: stub.GetFeatures(request, timeout=3)

        await ask("runtime.sock", features(SERVICE, "link-0041", "link-0057"))
        await ask("runtime.sock", features("link-fade-v2", "link-0041"))
        await ask("runtime.sock", features(SERVICE))
        store.status = 500
        await ask("runtime.sock", features(SERVICE, "link-0041"))
        await ask("none.sock", features(SERVICE, "link-0041"))
        await ask("ms.sock", features(SERVICE, "link-0041"))
        await ask("runtime.sock", lambda stub: stub.Infer(logic_pb2.InferRequest(hook=HOOK), timeout=3))
        for server in servers:
            await server.stop(None)
        await gateway.aclose()
        return found

    read, *refused = asyncio.run(scenario())
    assert [(v.entity, v.feature, v.value.number_value) for v in read.values] == [
        ("link-0041", "rain-rate-mm-h", 12.5),
        ("link-0041", "rsl-dbm-mean-10s", -52.0),
        ("link-0057", "rsl-dbm-mean-10s", -60.25),
    ]
    assert [code for code, _ in refused] == [
        grpc.StatusCode.PERMISSION_DENIED,
        grpc.StatusCode.INVALID_ARGUMENT,
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.UNIMPLEMENTED,
        grpc.StatusCode.UNIMPLEMENTED,
        grpc.StatusCode.UNIMPLEMENTED,
    ]
    assert refused[0][1] == "the descriptor pins the feature set link-fade-v3, not link-fade-v2"
    assert refused[2][1].startswith("the feature store: the feature server answered 500")
    assert refused[3][1] == "the site gives the runtime no feature gateway for the feature set link-fade-v3"
    assert refused[4][1] == "the capability reads no feature set"
    assert refused[5][1] == "the capability calls no model outside its logic"


def test_the_process_serves_its_gateway_and_refuses_a_socket_it_cannot_serve(sockets: Path) -> None:
    store = FeatureStoreStandin()

    async def scenario() -> tuple[logic_pb2.FeatureResponse, list[str]]:
        gateway = store.gateway()
        systems = Systems(identity=None, bindings=None, feature_reads=gateway)  # type: ignore[arg-type]
        config = RuntimeConfig.model_validate(CONFIGS["ae"])
        process = RuntimeProcess(read_environment(environ(sockets, "ae")), config, systems)
        server = await process._serve_gateway()
        async with grpc.aio.insecure_channel(f"unix://{sockets / 'runtime.sock'}") as channel:
            request = logic_pb2.FeatureRequest(feature_service=SERVICE, entities=["link-0042"])
            found = await logic_pb2_grpc.RuntimeGatewayStub(channel).GetFeatures(request, timeout=3)
        await server.stop(None)
        missing = str(sockets / "absent" / "runtime.sock")
        stranded = RuntimeProcess(
            read_environment(environ(sockets, "ae", U6G_GATEWAY_SOCKET=missing)), config, systems
        )
        with pytest.raises(ProcessRefused) as refused:
            await stranded._serve_gateway()
        await gateway.aclose()
        return found, refused.value.problems

    found, problems = asyncio.run(scenario())
    assert {(v.feature, v.value.number_value) for v in found.values} == {
        ("rain-rate-mm-h", 0.0),
        ("rsl-dbm-mean-10s", -48.5),
    }
    assert len(problems) == 1 and problems[0].startswith("U6G_GATEWAY_SOCKET: the socket ")
    assert "absent/runtime.sock cannot be served" in problems[0]


def test_the_entrypoint_gives_an_analytics_engine_its_feature_gateway_and_closes_it() -> None:
    config = RuntimeConfig.model_validate(CONFIGS["ae"])
    bare = copy.deepcopy(CONFIGS["ae"])
    del bare["analytics"]["featureSet"], bare["analytics"]["featureStore"]
    identity = WorkloadIdentity("unix:///run/spire/agent.sock")

    async def scenario() -> tuple[Systems, Systems, bool]:
        systems = await entrypoint.systems_of("ae", config, identity)
        running = (
            isinstance(systems.feature_reads, FeatureGateway) and systems.feature_reads._task is not None
        )
        await entrypoint.close(systems)
        plain = await entrypoint.systems_of("ae", RuntimeConfig.model_validate(bare), identity)
        return systems, plain, running

    systems, plain, running = asyncio.run(scenario())
    gateway = systems.feature_reads
    assert running and isinstance(gateway, FeatureGateway)
    assert systems.features is gateway and isinstance(systems.gateway, Gateways)
    assert systems.gateway.features is gateway and systems.gateway.models is None and systems.models is None
    assert gateway._task is None and gateway._client.is_closed
    assert plain.features is None and plain.gateway is None and plain.feature_reads is None


def test_a_feature_set_without_its_feature_store_is_refused() -> None:
    from u6g.ae import ConfigurationError, check_settings

    bare = copy.deepcopy(CONFIGS["ae"])
    del bare["analytics"]["featureStore"]
    with pytest.raises(ConfigurationError, match="the feature set link-fade-v3 needs the feature store"):
        check_settings(RuntimeConfig.model_validate(bare))


# The agent host


def test_the_agent_host_writes_the_sites_feature_store_and_refuses_a_feature_set_without_one() -> None:
    from dataclasses import replace

    found = resolve(DESCRIPTOR, CATALOG, INSTANCE, PLACEMENT, SITE, endpoints=[])
    assert found["ae"]["analytics"]["featureStore"] == STORE
    with pytest.raises(ResolutionError) as refused:
        resolve(DESCRIPTOR, CATALOG, INSTANCE, PLACEMENT, replace(SITE, feature_store=None), endpoints=[])
    assert (
        "the Analytics Engine pins the feature set link-fade-v3 version 3, and the site names no feature "
        "store" in refused.value.problems
    )
