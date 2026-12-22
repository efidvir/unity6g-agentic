"""The model gateway of an Analytics Engine (specification Section 15.4; A-5, A-39 and A-53 of the register):
the models the descriptor's hooks pin and the AI/ML domain serves outside the logic, at the endpoints of its
model serving on the Open Inference Protocol, with the digests its Model Registry records
(analytics.modelServing).

infer(hook, request, within)
    The logic's request of the Open Inference Protocol, posted as it is to the pinned version at the hook's
    endpoint, <inference>/v2/models/<name>/versions/<version>/infer, within the call's deadline. The answer is
    the endpoint's response with the digest of the pinned version; a response that names another version
    (model_version), or a version the registry records with another digest than the pin's, is refused
    (PinRefused), as the insight would come of a model other than the pinned one.
model(hook)
    The digest of the version the hook's endpoint serves, for the activation gate's model check, within
    GATE_S: the endpoint's metadata of the pinned version (<inference>/v2/models/<name>/versions/<version>)
    names the versions it serves, and where they include the pinned one, the digest is that version's as the
    Model Registry records it. None where the endpoint knows no such model or version, names none or names
    others, or where the registry records no digest for it: the gate then finds a difference.

The Model Registry's record of a version: the registered model by the name the reference's path gives
(registered_model?name=), its version by name (model_version?name=&parentResourceId=), and the version's model
artifact (model_versions/<id>/artifacts), whose digest is the one its URI carries after @ (an OCI reference by
digest), else its custom property digest. A version's digest is read once and kept, as a version in the
registry is immutable (R-2).

An endpoint or a registry that gives no answer, or one other than those above, is refused (ModelsRefused); a
hook served by the logic itself (embedded) has no endpoint here, and its digest comes through Describe."""

import json
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote, urlsplit

import httpx

from u6g.ae.features import FeatureGateway
from u6g.ae.runtime import GatewayUnavailable
from u6g.generated.common.defs_schema import ModelServing
from u6g.generated.runtime.runtime_config_schema import ModelPin

GATE_S = 5.0
"""How long the activation gate's model check waits for an endpoint and for the Model Registry."""
EMBEDDED = "embedded"
"""The serving of a model the logic loads itself."""
API = "/api/model_registry/v1alpha3"
DIGEST = re.compile(r"@(sha256:[0-9a-f]{64})$")


class ModelsRefused(GatewayUnavailable):
    """A model serving or a Model Registry that gave no answer, or one that does not hold together."""


class PinRefused(ModelsRefused):
    """A response of a version, or a version of a digest, other than the pinned one."""


@dataclass(frozen=True)
class Served:
    """A hook served at an endpoint: its pin, the endpoint's base URL and the model's name there."""

    pin: ModelPin
    inference: str
    name: str

    def url(self, tail: str = "") -> str:
        version = quote(str(self.pin.version), safe="")
        return f"{self.inference.rstrip('/')}/v2/models/{quote(self.name, safe='')}/versions/{version}{tail}"


@dataclass(frozen=True)
class Inferred:
    """An endpoint's response, as its bytes, the digest of the version it came of and the time it took."""

    body: bytes
    digest: str
    latency_s: float


def registered_name(model: str) -> str:
    """The registered model's name a reference gives, its path: link-fade-forecaster of
    mlflow://aiml-1/link-fade-forecaster."""
    return urlsplit(model).path.strip("/")


def served_of(pins: Sequence[ModelPin], serving: ModelServing | None) -> tuple[dict[str, Served], list[str]]:
    """The endpoint of each hook served outside the logic, and the problems of those without one."""
    endpoints = {str(e.model): e for e in serving.endpoints} if serving is not None else {}
    found: dict[str, Served] = {}
    problems = []
    for pin in pins:
        if str(pin.serving) == EMBEDDED:
            continue
        if serving is None:
            problems.append(
                f"the model {pin.hook} is served outside the logic, and no model serving is given"
            )
            continue
        endpoint = endpoints.get(str(pin.model))
        if endpoint is None:
            problems.append(
                f"the model serving has no endpoint for {pin.model}, which the hook {pin.hook} pins"
            )
            continue
        found[str(pin.hook)] = Served(pin, str(endpoint.inference), str(endpoint.name))
    return found, problems


def digest_of(artifact: Mapping[str, Any]) -> str | None:
    """The digest a model artifact of the Model Registry carries: after @ in its URI, else its custom property
    digest."""
    found = DIGEST.search(str(artifact.get("uri") or ""))
    if found is not None:
        return found.group(1)
    value = ((artifact.get("customProperties") or {}).get("digest") or {}).get("string_value")
    return str(value) if value else None


class ServedModels:
    """The model serving of the runtime configuration, for an Analytics Engine with models served outside its
    logic: the logic's Infer and the activation gate's model check."""

    def __init__(
        self,
        serving: ModelServing,
        pins: Sequence[ModelPin],
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        clock: Any = time.monotonic,
    ) -> None:
        self.registry = str(serving.registry).rstrip("/")
        self.served, problems = served_of(pins, serving)
        if problems:
            raise ValueError("; ".join(problems))
        self._client = httpx.AsyncClient(transport=transport)
        self._clock = clock
        self._digests: dict[str, str] = {}

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _get(self, url: str, within: float, params: Mapping[str, str] | None = None) -> Any:
        """The JSON of a GET, None for a 404; ModelsRefused for no answer or another status."""
        try:
            answer = await self._client.get(url, params=params, timeout=within)
        except httpx.HTTPError as err:
            raise ModelsRefused(f"{url} gave no answer: {err!r}") from err
        if answer.status_code == httpx.codes.NOT_FOUND:
            return None
        if answer.status_code != httpx.codes.OK:
            raise ModelsRefused(f"{url} answered {answer.status_code}: {answer.text[:200]}")
        try:
            return answer.json()
        except ValueError as err:
            raise ModelsRefused(f"{url} answered no JSON: {err}") from err

    async def recorded(self, served: Served, within: float) -> str | None:
        """The digest the Model Registry records for the pinned version of the hook, None where it records
        none."""
        hook = str(served.pin.hook)
        if hook in self._digests:
            return self._digests[hook]
        model = await self._get(
            f"{self.registry}{API}/registered_model", within, {"name": registered_name(str(served.pin.model))}
        )
        if not isinstance(model, Mapping) or not model.get("id"):
            return None
        version = await self._get(
            f"{self.registry}{API}/model_version",
            within,
            {"name": str(served.pin.version), "parentResourceId": str(model["id"])},
        )
        if not isinstance(version, Mapping) or not version.get("id"):
            return None
        listed = await self._get(
            f"{self.registry}{API}/model_versions/{quote(str(version['id']), safe='')}/artifacts", within
        )
        items = listed.get("items") if isinstance(listed, Mapping) else None
        artifacts = [
            a for a in items or [] if isinstance(a, Mapping) and a.get("artifactType") == "model-artifact"
        ]
        digests = {d for d in (digest_of(a) for a in artifacts) if d is not None}
        if len(digests) != 1:
            if len(digests) > 1:
                raise ModelsRefused(
                    f"the version {served.pin.version} of {served.pin.model} records {len(digests)} digests"
                )
            return None
        (digest,) = digests
        self._digests[hook] = digest
        return digest

    async def model(self, hook: str) -> str | None:
        within = GATE_S
        served = self.served.get(hook)
        if served is None:
            return None
        metadata = await self._get(served.url(), within)
        if not isinstance(metadata, Mapping):
            return None
        versions = metadata.get("versions")
        if not isinstance(versions, list) or str(served.pin.version) not in [str(v) for v in versions]:
            return None
        return await self.recorded(served, within)

    async def infer(self, hook: str, request: bytes, within: float) -> Inferred:
        """The endpoint's response to the logic's request; KeyError for a hook the gateway does not serve."""
        served = self.served[hook]
        started = self._clock()
        try:
            answer = await self._client.post(
                served.url("/infer"),
                content=request,
                headers={"content-type": "application/json"},
                timeout=within,
            )
        except httpx.HTTPError as err:
            raise ModelsRefused(f"the endpoint of {hook} gave no answer: {err!r}") from err
        latency = self._clock() - started
        if answer.status_code != httpx.codes.OK:
            raise ModelsRefused(f"the endpoint of {hook} answered {answer.status_code}: {answer.text[:200]}")
        try:
            found = json.loads(answer.content)
        except ValueError as err:
            raise ModelsRefused(f"the endpoint of {hook} answered no JSON: {err}") from err
        named = found.get("model_version") if isinstance(found, Mapping) else None
        if named is not None and str(named) != str(served.pin.version):
            pinned = served.pin.version
            raise PinRefused(
                f"the endpoint of {hook} answered with version {named}, the descriptor pins {pinned}"
            )
        digest = await self.recorded(served, within)
        if digest is None:
            raise ModelsRefused(
                f"the Model Registry records no digest of {served.pin.model} {served.pin.version}"
            )
        if digest != str(served.pin.digest):
            raise PinRefused(
                f"the Model Registry records {digest} for {served.pin.model} {served.pin.version}, the "
                f"descriptor pins {served.pin.digest}"
            )
        return Inferred(answer.content, digest, latency)


@dataclass(frozen=True)
class Gateways:
    """The model and feature gateways' answers for the activation gate's model check
    (u6g.ae.runtime.ModelGateway): the served models' digests and the feature set's version, None where the
    capability has neither gateway."""

    models: ServedModels | None
    features: FeatureGateway | None

    async def model(self, hook: str) -> str | None:
        return await self.models.model(hook) if self.models is not None else None

    async def feature_set(self, service: str) -> int | None:
        return await self.features.feature_set(service) if self.features is not None else None


__all__ = [
    "API",
    "EMBEDDED",
    "GATE_S",
    "Gateways",
    "Inferred",
    "ModelsRefused",
    "PinRefused",
    "Served",
    "ServedModels",
    "digest_of",
    "registered_name",
    "served_of",
]
