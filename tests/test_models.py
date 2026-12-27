"""The model gateway of an Analytics Engine (u6g.ae.models; specification Section 15.4; A-5, A-39 and A-53
of STATE.md's register): the models the AI/ML domain serves outside the logic, on the Open Inference
Protocol, with the digests its Model Registry records.

- A hook served outside the logic has its endpoint where the site's serving names one, its registered model
  the reference's path, its digest the artifact's OCI digest or its custom property.
- The gate's model check reads the digest of the version the endpoint serves, once per version, and finds
  none where the endpoint serves another version, names none or the registry records none.
- An inference goes to the pinned version as the logic sent it, and answers the endpoint's response with the
  pinned digest and its latency; another version or digest is refused, as is a serving that fails.
- Infer on the gateway socket, with its refusals; the settings check and the entrypoint; and the property test
  naming [FW] 9.3 over generated versions and digests."""

import asyncio
import copy
import itertools
import json
from pathlib import Path
from typing import Any

import grpc
import grpc.aio
import httpx
import pytest
import yaml
from hypothesis import given, settings
from hypothesis import strategies as st
from u6g import entrypoint
from u6g.ae import ConfigurationError, check_settings
from u6g.ae.models import (
    API,
    Gateways,
    ModelsRefused,
    PinRefused,
    ServedModels,
    digest_of,
    registered_name,
    served_of,
)
from u6g.generated.common.defs_schema import ModelServing
from u6g.generated.runtime.runtime_config_schema import ModelPin, RuntimeConfig
from u6g.identity import WorkloadIdentity
from u6g.logic.v1 import logic_pb2, logic_pb2_grpc
from u6g.runtime.gateway import RuntimeGatewayServicer, serve_gateway

ROOT = Path(__file__).resolve().parents[1]
BASE: dict[str, Any] = yaml.safe_load(
    (ROOT / "examples" / "contracts" / "runtime" / "runtime-config.ae.yaml").read_text()
)
HOOK = "link-fade-forecaster"
MODEL = "mlflow://aiml-1/link-fade-forecaster"
PINNED = "sha256:9b1ec76c91a3cfea2ad8b620dee021c7576a7df723dcfaaeb3756a9d0c0d47e8"
OTHER = "sha256:" + "0" * 64
INFERENCE = "http://serving.example"
SERVING: dict[str, Any] = {
    "registry": "http://registry.example",
    "endpoints": [
        {"hook": HOOK, "model": MODEL, "inference": INFERENCE, "name": "link-fade", "digest": PINNED}
    ],
}
"""The instance's own endpoint of its hook, which the AI/ML domain raised for it ([FW] 3.5.20)."""
REQUEST = json.dumps(
    {"inputs": [{"name": "x", "datatype": "FP32", "shape": [1, 2], "data": [0.5, -48.5]}]}
).encode()


def pin(**changes: Any) -> ModelPin:
    found = {"hook": HOOK, "model": MODEL, "version": "7", "digest": PINNED, "serving": "kserve"} | changes
    return ModelPin.model_validate(found)


class Serving:
    """KServe's Open Inference Protocol and Kubeflow's Model Registry, as the tests need them."""

    def __init__(self) -> None:
        self.versions: list[str] | None = ["7"]
        self.answered: str | None = "7"
        self.status = 200
        self.recorded: list[str] = [PINNED]
        self.down = False
        self.body = b""
        self.seen: list[tuple[str, str, dict[str, str]]] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        self.seen.append((request.method, request.url.path, params))
        if self.down:
            raise httpx.ConnectError("refused", request=request)
        path = request.url.path
        if request.url.host == "serving.example":
            if self.status != 200:
                return httpx.Response(self.status, text="the predictor is down")
            if request.method == "GET" and path == "/v2/models/link-fade/versions/7":
                metadata: dict[str, Any] = {"name": "link-fade", "platform": "triton"}
                if self.versions is not None:
                    metadata["versions"] = self.versions
                return httpx.Response(200, json=metadata)
            if request.method == "POST" and path == "/v2/models/link-fade/versions/7/infer":
                self.body = request.content
                answer: dict[str, Any] = {
                    "model_name": "link-fade",
                    "outputs": [{"name": "fade", "datatype": "FP32", "shape": [1], "data": [0.25]}],
                }
                if self.answered is not None:
                    answer["model_version"] = self.answered
                return httpx.Response(200, json=answer)
            return httpx.Response(404, json={"error": "no such model"})
        if path == f"{API}/registered_model" and params == {"name": "link-fade-forecaster"}:
            return httpx.Response(200, json={"id": "3", "name": "link-fade-forecaster"})
        if path == f"{API}/model_version" and params == {"name": "7", "parentResourceId": "3"}:
            return httpx.Response(200, json={"id": "8", "name": "7", "registeredModelId": "3"})
        if path == f"{API}/model_versions/8/artifacts":
            items = [
                {"artifactType": "model-artifact", "uri": f"oci://models.example/link-fade@{d}"}
                for d in self.recorded
            ]
            items.append(
                {"artifactType": "doc-artifact", "uri": f"oci://reports.example/rep-77c0e4d2@{OTHER}"}
            )
            return httpx.Response(200, json={"items": items, "size": len(items), "pageSize": 100})
        return httpx.Response(404, json={"code": "not found"})

    def gateway(self, *pins: ModelPin, clock: Any = None) -> ServedModels:
        options: dict[str, Any] = {"transport": httpx.MockTransport(self.handle)}
        if clock is not None:
            options["clock"] = clock
        return ServedModels(ModelServing.model_validate(SERVING), list(pins or [pin()]), **options)

    def registry_reads(self) -> int:
        return sum(1 for _, path, _ in self.seen if path.startswith(API))


def test_a_hook_is_served_where_the_site_s_serving_names_its_endpoint() -> None:
    serving = ModelServing.model_validate(SERVING)
    found, problems = served_of([pin(), pin(hook="local", serving="embedded")], serving)
    assert set(found) == {HOOK} and problems == []
    assert found[HOOK].url("/infer") == f"{INFERENCE}/v2/models/link-fade/versions/7/infer"
    own = "tx-1-link-assurance-0042-88e3ed9f-g1-link-fade-forecaster"  # the name of the generation's endpoint
    renamed = ModelServing.model_validate(
        {**SERVING, "endpoints": [{**SERVING["endpoints"][0], "name": own}]}
    )
    assert (
        served_of([pin()], renamed)[0][HOOK].url("/infer") == f"{INFERENCE}/v2/models/{own}/versions/7/infer"
    )
    assert served_of([pin()], None)[1] == [
        f"the model {HOOK} is served outside the logic, and no model serving is given"
    ]
    other = pin(hook="other-forecaster")
    assert served_of([other], serving)[1] == [
        f"the model serving has no endpoint of the hook other-forecaster, which pins {MODEL}"
    ]
    with pytest.raises(ValueError, match="no endpoint of the hook other-forecaster"):
        ServedModels(serving, [other])
    assert registered_name(MODEL) == "link-fade-forecaster"
    assert digest_of({"uri": f"oci://models.example/link-fade@{PINNED}"}) == PINNED
    assert (
        digest_of({"uri": "s3://models/link-fade/7", "customProperties": {"digest": {"string_value": OTHER}}})
        == OTHER
    )
    assert digest_of({"uri": "s3://models/link-fade/7"}) is None


def test_the_gate_reads_the_digest_of_the_version_the_endpoint_serves() -> None:
    async def scenario() -> list[Any]:
        found: list[Any] = []
        serving = Serving()
        gateway = serving.gateway()
        found.append(await gateway.model(HOOK))
        found.append(serving.registry_reads())
        found.append(await gateway.model(HOOK))
        found.append(serving.registry_reads())  # read once per version
        found.append(await gateway.model("other"))
        for change in ("another version", "no versions", "no such model"):
            serving = Serving()
            if change == "another version":
                serving.versions = ["6"]
            elif change == "no versions":
                serving.versions = None
            gateway = serving.gateway(pin(version="9") if change == "no such model" else pin())
            found.append(await gateway.model(HOOK))
        serving = Serving()
        serving.recorded = []
        found.append(await serving.gateway().model(HOOK))
        for change in ("two digests", "a failed endpoint", "a serving out of reach"):
            serving = Serving()
            if change == "two digests":
                serving.recorded = [PINNED, OTHER]
            elif change == "a failed endpoint":
                serving.status = 500
            else:
                serving.down = True
            try:
                found.append(await serving.gateway().model(HOOK))
            except ModelsRefused as err:
                found.append(str(err))
        return found

    found = asyncio.run(scenario())
    assert found[:5] == [PINNED, 3, PINNED, 3, None]
    assert found[5:9] == [None, None, None, None]
    assert "records 2 digests" in found[9]
    assert found[10].endswith("answered 500: the predictor is down")
    assert "gave no answer" in found[11]


def test_an_inference_goes_to_the_pinned_version_and_answers_its_digest() -> None:
    async def scenario() -> list[Any]:
        found: list[Any] = []
        serving = Serving()
        ticks = itertools.count(10.0, 0.25)
        gateway = serving.gateway(clock=lambda: next(ticks))
        inferred = await gateway.infer(HOOK, REQUEST, 2.0)
        found += [
            serving.body,
            json.loads(inferred.body)["outputs"][0]["data"],
            inferred.digest,
            inferred.latency_s,
        ]
        found.append([(m, p) for m, p, _ in serving.seen if not p.startswith(API)])
        serving.answered = None
        found.append((await gateway.infer(HOOK, REQUEST, 2.0)).digest)
        for change in ("another version", "another digest", "a failed endpoint", "no JSON"):
            serving = Serving()
            if change == "another version":
                serving.answered = "6"
            elif change == "another digest":
                serving.recorded = [OTHER]
            elif change == "a failed endpoint":
                serving.status = 503
            gateway = serving.gateway()
            if change == "no JSON":
                gateway._client = httpx.AsyncClient(
                    transport=httpx.MockTransport(lambda request: httpx.Response(200, content=b"{"))
                )
            try:
                await gateway.infer(HOOK, REQUEST, 2.0)
                found.append("answered")
            except PinRefused as err:
                found.append(("pin", str(err)))
            except ModelsRefused as err:
                found.append(("serving", str(err)))
        return found

    found = asyncio.run(scenario())
    assert (
        found[0] == REQUEST and found[1] == [0.25] and found[2] == PINNED and found[3] == pytest.approx(0.25)
    )
    assert found[4] == [("POST", "/v2/models/link-fade/versions/7/infer")]
    assert found[5] == PINNED  # a response that names no version
    assert found[6] == ("pin", f"the endpoint of {HOOK} answered with version 6, the descriptor pins 7")
    assert found[7] == (
        "pin",
        f"the Model Registry records {OTHER} for {MODEL} 7, the descriptor pins {PINNED}",
    )
    assert found[8][0] == "serving" and "answered 503" in found[8][1]
    assert found[9][0] == "serving" and "answered no JSON" in found[9][1]


def test_the_logic_infers_through_the_gateway_socket(tmp_path: Path) -> None:
    serving = Serving()

    async def scenario() -> list[Any]:
        gateway = serving.gateway()
        sockets = tmp_path
        servers = [
            await serve_gateway(
                RuntimeGatewayServicer(None, None, 2.0, models=gateway), str(sockets / "ae.sock")
            ),
            await serve_gateway(RuntimeGatewayServicer(None, None, 2.0), str(sockets / "plain.sock")),
        ]
        found: list[Any] = []

        async def ask(socket: str, request: logic_pb2.InferRequest, deadline: float | None = 3) -> None:
            async with grpc.aio.insecure_channel(f"unix://{sockets / socket}") as channel:
                try:
                    found.append(
                        await logic_pb2_grpc.RuntimeGatewayStub(channel).Infer(request, timeout=deadline)
                    )
                except grpc.aio.AioRpcError as err:
                    found.append((err.code(), err.details()))

        await ask("ae.sock", logic_pb2.InferRequest(hook=HOOK, tensors=REQUEST))
        await ask("ae.sock", logic_pb2.InferRequest(hook="other", tensors=REQUEST))
        await ask("ae.sock", logic_pb2.InferRequest(hook=HOOK, tensors=REQUEST), deadline=None)
        generate = logic_pb2.GenerateRequest(messages=[logic_pb2.ChatMessage(role="user", content="fade?")])
        await ask("ae.sock", logic_pb2.InferRequest(hook=HOOK, generate=generate))
        serving.answered = "6"
        await ask("ae.sock", logic_pb2.InferRequest(hook=HOOK, tensors=REQUEST))
        serving.status = 503
        await ask("ae.sock", logic_pb2.InferRequest(hook=HOOK, tensors=REQUEST))
        await ask("plain.sock", logic_pb2.InferRequest(hook=HOOK, tensors=REQUEST))
        for server in servers:
            await server.stop(None)
        await gateway.aclose()
        return found

    answered, *refused = asyncio.run(scenario())
    assert json.loads(answered.tensors)["model_name"] == "link-fade" and answered.model_digest == PINNED
    assert serving.body == REQUEST and answered.HasField("latency")
    assert [code for code, _ in refused] == [
        grpc.StatusCode.PERMISSION_DENIED,
        grpc.StatusCode.INVALID_ARGUMENT,
        grpc.StatusCode.UNIMPLEMENTED,
        grpc.StatusCode.FAILED_PRECONDITION,
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.UNIMPLEMENTED,
    ]
    assert refused[0][1] == "the descriptor pins no model other served outside the logic"
    assert refused[1][1] == "an inference call carries its deadline"
    assert refused[2][1] == "the gateway of language models follows"
    assert refused[3][1] == f"the endpoint of {HOOK} answered with version 6, the descriptor pins 7"
    assert refused[4][1].startswith("the model serving: the endpoint of link-fade-forecaster answered 503")
    assert refused[5][1] == "the capability calls no model outside its logic"


def served_config(serving: dict[str, Any] | None) -> dict[str, Any]:
    """The reference Analytics Engine's configuration with its model served at an endpoint."""
    found = copy.deepcopy(BASE)
    found["analytics"]["models"][0]["serving"] = "kserve"
    if serving is not None:
        found["analytics"]["modelServing"] = serving
    return found


def test_a_model_served_outside_the_logic_needs_its_serving_and_endpoint() -> None:
    check_settings(RuntimeConfig.model_validate(BASE))  # embedded: the logic loads it, with no serving
    check_settings(RuntimeConfig.model_validate(served_config(SERVING)))
    with pytest.raises(
        ConfigurationError, match=f"the model {HOOK} is served outside the logic, and no model"
    ):
        check_settings(RuntimeConfig.model_validate(served_config(None)))
    elsewhere = copy.deepcopy(SERVING)
    elsewhere["endpoints"][0]["hook"] = "other-forecaster"
    with pytest.raises(ConfigurationError, match=f"the model serving has no endpoint of the hook {HOOK}"):
        check_settings(RuntimeConfig.model_validate(served_config(elsewhere)))
    for field, value in (("model", "mlflow://aiml-1/other-forecaster"), ("digest", OTHER)):
        another = copy.deepcopy(SERVING)
        another["endpoints"][0][field] = value
        with pytest.raises(ConfigurationError, match=f"the endpoint of the hook {HOOK} serves"):
            check_settings(RuntimeConfig.model_validate(served_config(another)))


def test_the_entrypoint_gives_an_analytics_engine_its_served_models_and_closes_them() -> None:
    identity = WorkloadIdentity("unix:///run/spire/agent.sock")
    bare = served_config(SERVING)
    del bare["analytics"]["featureSet"], bare["analytics"]["featureStore"]

    async def scenario() -> tuple[Any, ...]:
        systems = await entrypoint.systems_of(
            "ae", RuntimeConfig.model_validate(served_config(SERVING)), identity
        )
        await entrypoint.close(systems)
        alone = await entrypoint.systems_of("ae", RuntimeConfig.model_validate(bare), identity)
        await entrypoint.close(alone)
        unserved = await entrypoint.systems_of(
            "ae", RuntimeConfig.model_validate(served_config(None)), identity
        )
        await entrypoint.close(unserved)
        return systems, alone, unserved

    systems, alone, unserved = asyncio.run(scenario())
    assert isinstance(systems.models, ServedModels) and systems.models._client.is_closed
    assert isinstance(systems.gateway, Gateways) and systems.gateway.models is systems.models
    assert systems.gateway.features is systems.feature_reads
    assert (
        isinstance(alone.gateway, Gateways) and alone.gateway.features is None and alone.feature_reads is None
    )
    assert unserved.models is None and isinstance(unserved.gateway, Gateways)


@settings(max_examples=60, deadline=None)
@given(
    versions=st.one_of(st.none(), st.lists(st.sampled_from(["6", "7", "8"]), max_size=3)),
    answered=st.one_of(st.none(), st.sampled_from(["6", "7", "8"])),
    recorded=st.lists(st.sampled_from([PINNED, OTHER]), max_size=2, unique=True),
)
def test_fw_9_3_the_model_check_and_each_inference_hold_to_the_pinned_version_and_digest(
    versions: list[str] | None, answered: str | None, recorded: list[str]
) -> None:
    """The gate confirms a served model only where the endpoint names the pinned version and the registry
    records the pinned digest alone, the digest it reads being the registry's; an inference answers only
    where its response names the pinned version or none and the registry records the pinned digest alone."""
    serving = Serving()
    serving.versions, serving.answered, serving.recorded = versions, answered, recorded

    async def scenario() -> tuple[Any, Any]:
        gateway = serving.gateway()
        try:
            confirmed: Any = await gateway.model(HOOK)
        except ModelsRefused:
            confirmed = "refused"
        try:
            inferred: Any = (await serving.gateway().infer(HOOK, REQUEST, 2.0)).digest
        except ModelsRefused:
            inferred = "refused"
        await gateway.aclose()
        return confirmed, inferred

    confirmed, inferred = asyncio.run(scenario())
    alone = recorded == [PINNED]
    lists = versions is not None and "7" in versions
    if lists and len(recorded) > 1:
        assert confirmed == "refused"
    else:
        assert confirmed == (recorded[0] if lists and recorded else None)
    assert (confirmed == PINNED) == (lists and alone)
    assert inferred == (PINNED if alone and answered in (None, "7") else "refused")
