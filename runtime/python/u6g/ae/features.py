"""The feature gateway of an Analytics Engine (decision of 2026-12-13): the feature store of the admitting
AI/ML domain, on Feast's HTTP interfaces, as the runtime configuration names it (analytics.featureStore).

online(service, entities, within)
    The values of the feature service's features for each entity, from the feature server's
    get-online-features: one value for each feature and entity whose status is PRESENT, the join key's column
    left out. The logic's GetFeatures (u6g.runtime.gateway) goes through it.
the runtime's reads (FeatureSource)
    The Analytics Engine's validity check reads a subject's features synchronously: the gateway answers with
    the values its last read gave, and reads the features of every subject asked for at the store's refresh.
    A subject asked for the first time has none until the next read; the values of a subject the store stops
    answering for go after STALE_READS reads without them.
feature_set(service)
    The version of the feature service, from the tag version of its record in the registry server; None where
    the registry holds no such service or its tag is not a whole number. The activation gate's model check
    compares it with the descriptor's pin (Section 15.4, item 2).
model(hook)
    The model gateway's side follows with the AI/ML domain's serving: it names no model, so a model served
    outside the logic fails the model check until then. An embedded model is checked through the logic's
    Describe.

An answer that does not hold together is refused (FeaturesRefused), as is an answer other than 200; neither
changes what the gateway holds."""

import asyncio
import contextlib
import logging
from collections.abc import Mapping, Sequence
from typing import Any, Protocol
from urllib.parse import quote

import httpx

from u6g.ae.runtime import GatewayUnavailable
from u6g.generated.common.defs_schema import FeatureSetRef, FeatureStore
from u6g.runtime.config import duration_seconds

PRESENT = "PRESENT"
"""The status of a value the feature server holds for an entity."""
STALE_READS = 3
"""How many reads without a subject's values the gateway keeps the values it held."""

logger = logging.getLogger("u6g.ae.features")


class FeaturesRefused(GatewayUnavailable):
    """An answer of the feature store that cannot be taken, or none: its status, a form that does not hold,
    or the connection's failure."""


class FeatureReads(Protocol):
    """The reads of a feature service's values, by entity."""

    async def online(
        self, service: str, entities: Sequence[str], within: float
    ) -> dict[str, dict[str, Any]]: ...


def values_of(answer: Any, entities: Sequence[str], key: str) -> dict[str, dict[str, Any]]:
    """The values of get-online-features' answer by entity and feature, those PRESENT alone; FeaturesRefused
    where the answer's columns do not hold together."""
    try:
        names = answer["metadata"]["feature_names"]
        results = answer["results"]
    except (KeyError, TypeError) as err:
        raise FeaturesRefused(f"the answer lacks {err}") from err
    if not isinstance(names, list) or not isinstance(results, list) or len(names) != len(results):
        raise FeaturesRefused("the answer's feature names and results do not match")
    found: dict[str, dict[str, Any]] = {entity: {} for entity in entities}
    for name, result in zip(names, results, strict=True):
        if not isinstance(name, str) or not isinstance(result, Mapping):
            raise FeaturesRefused("a feature of the answer has no name or no result")
        values, statuses = result.get("values"), result.get("statuses")
        if not isinstance(values, list) or not isinstance(statuses, list):
            raise FeaturesRefused(f"the feature {name} has no values or no statuses")
        if len(values) != len(entities) or len(statuses) != len(entities):
            raise FeaturesRefused(
                f"the feature {name} answers {len(values)} values for {len(entities)} entities"
            )
        if name == key:
            continue
        for entity, value, status in zip(entities, values, statuses, strict=True):
            if status == PRESENT:
                found[entity][name] = value
    return found


def version_of(record: Any) -> int | None:
    """The tag version of a feature service's record in the registry server, wherever the record holds its
    spec; None where it names none that is a whole number."""
    for holder in (
        record,
        (record or {}).get("spec"),
        ((record or {}).get("featureService") or {}).get("spec"),
    ):
        tags = holder.get("tags") if isinstance(holder, Mapping) else None
        if isinstance(tags, Mapping) and "version" in tags:
            text = str(tags["version"])
            return int(text) if text.isdigit() else None
    return None


class FeatureGateway:
    """The feature store of the runtime configuration, for an Analytics Engine: its FeatureSource, its
    ModelGateway for the activation gate, and the reads of the logic's GetFeatures."""

    def __init__(
        self,
        store: FeatureStore,
        pinned: FeatureSetRef,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.store = store
        self.pinned = pinned
        self.refresh_s = duration_seconds(str(store.refresh))
        self._client = httpx.AsyncClient(transport=transport)
        self._values: dict[str, dict[str, Any]] = {}
        self._misses: dict[str, int] = {}
        self._wanted: set[str] = set()
        self._task: asyncio.Task[None] | None = None

    # FeatureSource

    def __call__(self, subject: str) -> Mapping[str, Any]:
        self._wanted.add(subject)
        return dict(self._values.get(subject, {}))

    # The reads

    async def online(self, service: str, entities: Sequence[str], within: float) -> dict[str, dict[str, Any]]:
        body = {"feature_service": service, "entities": {str(self.store.entity_key): list(entities)}}
        url = f"{str(self.store.online).rstrip('/')}/get-online-features"
        try:
            answer = await self._client.post(url, json=body, timeout=within)
        except httpx.HTTPError as err:
            raise FeaturesRefused(f"the feature server gave no answer: {err!r}") from err
        if answer.status_code != httpx.codes.OK:
            raise FeaturesRefused(f"the feature server answered {answer.status_code}: {answer.text[:200]}")
        try:
            found = answer.json()
        except ValueError as err:
            raise FeaturesRefused(f"the feature server's answer is no JSON: {err}") from err
        return values_of(found, entities, str(self.store.entity_key))

    async def refresh(self) -> None:
        """One read of the pinned feature service for every subject asked for; a failed read counts as one
        without values for each of them."""
        subjects = sorted(self._wanted)
        if not subjects:
            return
        try:
            found = await self.online(str(self.pinned.service), subjects, self.refresh_s)
        except FeaturesRefused as err:
            logger.warning("the feature set %s was not read: %s", self.pinned.service, err)
            found = {}
        for subject in subjects:
            values = found.get(subject)
            if values:
                self._values[subject] = values
                self._misses[subject] = 0
                continue
            self._misses[subject] = self._misses.get(subject, 0) + 1
            if self._misses[subject] >= STALE_READS:
                self._values.pop(subject, None)

    async def _refreshing(self) -> None:
        while True:
            await self.refresh()
            await asyncio.sleep(self.refresh_s)

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.ensure_future(self._refreshing())

    async def aclose(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        await self._client.aclose()

    # ModelGateway

    async def feature_set(self, service: str) -> int | None:
        url = f"{str(self.store.registry).rstrip('/')}/api/v1/feature_services/{quote(service, safe='')}"
        try:
            answer = await self._client.get(
                url, params={"project": str(self.store.project)}, timeout=self.refresh_s
            )
        except httpx.HTTPError as err:
            raise FeaturesRefused(f"the registry server gave no answer: {err!r}") from err
        if answer.status_code == httpx.codes.NOT_FOUND:
            return None
        if answer.status_code != httpx.codes.OK:
            raise FeaturesRefused(f"the registry server answered {answer.status_code}: {answer.text[:200]}")
        try:
            return version_of(answer.json())
        except ValueError as err:
            raise FeaturesRefused(f"the registry server's answer is no JSON: {err}") from err

    async def model(self, hook: str) -> str | None:
        return None


__all__ = [
    "PRESENT",
    "STALE_READS",
    "FeatureGateway",
    "FeatureReads",
    "FeaturesRefused",
    "values_of",
    "version_of",
]
