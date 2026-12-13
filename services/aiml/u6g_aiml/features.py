"""The stand-in feature service of the minimal AI/ML domain (decision of 2026-12-13), on Feast's HTTP
interfaces until Feast: those the Analytics Engines' feature gateway reads (u6g.ae.features), as the
configuration's features name them (schemas/aiml/aiml-config.schema.json, AimlFeatures).

The feature server: POST /get-online-features with {"feature_service": <name>, "entities": {<join key>:
[...]}} answers {"metadata": {"feature_names": [<join key>, <feature>...]}, "results": [{"values", "statuses",
"event_timestamps"}...]}, the join key's column first, then one column a feature of the service in the
configuration's order, one row an entity asked. A value is PRESENT where its source holds one no older than
maxAge, OUTSIDE_MAX_AGE where it is older, and NOT_FOUND, its value null, where it holds none. A service the
configuration does not name answers 404, a request of another form 400. GET /health answers 200.

The registry server: GET /api/v1/feature_services/<name>?project=<project> answers the service's record, its
spec with its name, project, features and the tag version; another name or project answers 404.

A feature of a metric takes the latest window of the metric observed of the entity, the observation's object,
read from the domains' observation topics from their ends at the start (the stream layer's records,
docs/design/data-continuum.md): its value at the window's end. A window that ends before the one held stays
out, and so does a record that is no observation. A feature of the scenario takes the scenario's series for
the entity at the request's time: its points joined by straight lines, the first point's value before it and
the last point's after it, repeating every period where the scenario has one."""

import asyncio
import itertools
import json
import logging
import math
import ssl
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

import yaml
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route
from u6g.generated.aiml.aiml_config_schema import AimlFeature, AimlFeature2, AimlFeatures
from u6g.runtime.config import duration_seconds
from u6g.stream import StreamRecord, StreamUnavailable

logger = logging.getLogger(__name__)

PRESENT, OUTSIDE_MAX_AGE, NOT_FOUND = "PRESENT", "OUTSIDE_MAX_AGE", "NOT_FOUND"
CATALOG = "catalog://"
RETRY_S = 5.0
"""The pause before the observation topics are read again after the stream layer failed."""


class ScenarioRefused(ValueError):
    """A scenario file that cannot be followed: every problem found."""

    def __init__(self, problems: list[str]) -> None:
        super().__init__("; ".join(problems))
        self.problems = problems


def _instant(text: Any) -> datetime | None:
    try:
        found = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except ValueError:
        return None
    return found if found.tzinfo is not None else None


@dataclass(frozen=True)
class Scenario:
    """The series of a scenario, each entity's points as (seconds from the start, value), repeating every
    period where it has one."""

    start: datetime
    period_s: float | None
    series: Mapping[str, Mapping[str, Sequence[tuple[float, float]]]]

    @classmethod
    def load(cls, path: Path) -> "Scenario":
        try:
            raw = yaml.safe_load(path.read_text())
        except (OSError, yaml.YAMLError) as err:
            raise ScenarioRefused([f"{path}: {err}"]) from err
        return cls.of(raw)

    @classmethod
    def of(cls, raw: Any) -> "Scenario":
        """The scenario a file holds; ScenarioRefused with every problem found."""
        if not isinstance(raw, Mapping) or set(raw) != {"start", "period", "series"}:
            raise ScenarioRefused(["the scenario holds start, period and series, and nothing else"])
        problems = []
        start = _instant(raw["start"])
        if start is None:
            problems.append(f"start: {raw['start']!r} is no time with its zone")
        period_s: float | None = None
        if raw["period"] is not None:
            try:
                period_s = duration_seconds(str(raw["period"]))
            except ValueError as err:
                problems.append(f"period: {err}")
            else:
                if period_s <= 0:
                    problems.append(f"period: {raw['period']} is no positive duration")
        series: dict[str, dict[str, list[tuple[float, float]]]] = {}
        if not isinstance(raw["series"], Mapping) or not raw["series"]:
            problems.append("series: the scenario names its series, each with the points of its entities")
        else:
            for name, entities in raw["series"].items():
                if not isinstance(entities, Mapping) or not entities:
                    problems.append(f"series.{name}: no entities")
                    continue
                for entity, points in entities.items():
                    found = _points(points, period_s)
                    if isinstance(found, str):
                        problems.append(f"series.{name}.{entity}: {found}")
                    else:
                        series.setdefault(str(name), {})[str(entity)] = found
        if problems or start is None:
            raise ScenarioRefused(problems)
        return cls(start, period_s, series)

    def value(self, name: str, entity: str, at: datetime) -> float | None:
        """The series' value for the entity at the moment, None where the series names no such entity."""
        points = self.series.get(name, {}).get(entity)
        if points is None:
            return None
        elapsed = (at - self.start).total_seconds()
        if self.period_s is not None:
            elapsed %= self.period_s
        if elapsed <= points[0][0]:
            return points[0][1]
        for (t0, v0), (t1, v1) in itertools.pairwise(points):
            if elapsed <= t1:
                return v0 + (v1 - v0) * (elapsed - t0) / (t1 - t0)
        return points[-1][1]


def _points(points: Any, period_s: float | None) -> list[tuple[float, float]] | str:
    """The points of an entity, or why they do not hold: pairs of seconds and a number, the seconds rising and
    within the period."""
    if not isinstance(points, list) or not points:
        return "no points"
    found: list[tuple[float, float]] = []
    for point in points:
        if (
            not isinstance(point, list)
            or len(point) != 2
            or not all(isinstance(n, int | float) and not isinstance(n, bool) for n in point)
            or not all(math.isfinite(n) for n in point)
        ):
            return f"{point!r} is no pair of seconds and a number"
        found.append((float(point[0]), float(point[1])))
    seconds = [t for t, _ in found]
    if seconds[0] < 0 or any(b <= a for a, b in itertools.pairwise(seconds)):
        return "the seconds start at 0 or later and rise from point to point"
    if period_s is not None and seconds[-1] > period_s:
        return f"the last point, at {seconds[-1]:g} s, lies beyond the period of {period_s:g} s"
    return found


@dataclass(frozen=True)
class Held:
    value: Any
    at: datetime


@dataclass
class Observed:
    """The latest window of each metric observed of each object, by the metric's identity without its
    version."""

    latest: dict[tuple[str, str], Held] = field(default_factory=dict)

    def take(self, record: StreamRecord) -> bool:
        """Takes an observation record's window where it is the latest of its object and metric; False where
        it is not, or the record is no observation with its object, metric, value and window."""
        try:
            document = json.loads(record.value)
            metric = str(document["metric"]).removeprefix(CATALOG).split("@", 1)[0]
            name, value = str(document["object"]), document["value"]
            end = _instant(document["envelope"]["times"]["windowEnd"])
        except (ValueError, KeyError, TypeError):
            return False
        if end is None:
            return False
        held = self.latest.get((metric, name))
        if held is not None and held.at >= end:
            return False
        self.latest[(metric, name)] = Held(value, end)
        return True


class ObservationRecords(Protocol):
    """The records of the domains' observation topics, from their ends; StreamUnavailable where the stream
    layer fails."""

    def records(self) -> AsyncIterator[StreamRecord]: ...


class TopicEnds:
    """The records of topics of the stream layer from their ends at the start, through a Kafka consumer
    (aiokafka) of each of their partitions, apart from any consumer group; TLS where a context is given."""

    def __init__(
        self,
        bootstrap: str,
        topics: Sequence[str],
        *,
        client_id: str,
        ssl_context: ssl.SSLContext | None = None,
        request_timeout_s: float = 10.0,
    ) -> None:
        if not topics or not all(topics):
            raise ValueError("the reader names its topics")
        self.topics = list(topics)
        self._options: dict[str, Any] = {
            "bootstrap_servers": bootstrap,
            "client_id": client_id,
            "group_id": None,
            "enable_auto_commit": False,
            "auto_offset_reset": "latest",
            "request_timeout_ms": int(request_timeout_s * 1000),
            "security_protocol": "SSL" if ssl_context is not None else "PLAINTEXT",
            "ssl_context": ssl_context,
        }

    async def records(self) -> AsyncIterator[StreamRecord]:
        from aiokafka import AIOKafkaConsumer, TopicPartition
        from aiokafka.errors import KafkaError

        consumer = AIOKafkaConsumer(**self._options)
        try:
            await consumer.start()
            await consumer.topics()  # the consumer's first metadata may be older than the topics
            assigned = []
            for topic in self.topics:
                partitions = consumer.partitions_for_topic(topic)
                if not partitions:
                    raise StreamUnavailable(f"{topic}: the stream layer holds no such topic")
                assigned += [TopicPartition(topic, p) for p in sorted(partitions)]
            consumer.assign(assigned)
            await consumer.seek_to_end(*assigned)
            async for message in consumer:
                headers = tuple((str(k), bytes(v)) for k, v in message.headers or ())
                yield StreamRecord(bytes(message.key or b""), bytes(message.value or b""), headers)
        except KafkaError as err:
            raise StreamUnavailable(f"{', '.join(self.topics)}: {type(err).__name__}: {err}") from err
        finally:
            await consumer.stop()


@dataclass(frozen=True)
class Value:
    """A feature's value for an entity, with its status and its time, None where the source holds none."""

    value: Any
    status: str
    at: datetime | None


EPOCH = "1970-01-01T00:00:00Z"
"""The time Feast gives a value without one: the join key's and those NOT_FOUND."""


def iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _refused(status: int, detail: str) -> JSONResponse:
    return JSONResponse(status_code=status, content={"detail": detail})


class FeatureService:
    """The feature server's and the registry server's interfaces over the observed windows and the
    scenario."""

    def __init__(
        self,
        settings: AimlFeatures,
        scenario: Scenario,
        observed: Observed | None = None,
        *,
        wall: Callable[[], datetime] | None = None,
    ) -> None:
        self.settings = settings
        self.scenario = scenario
        self.observed = observed or Observed()
        self.max_age = timedelta(seconds=duration_seconds(str(settings.max_age)))
        self._wall = wall or (lambda: datetime.now(UTC))

    def value(self, feature: AimlFeature, entity: str, now: datetime) -> Value:
        """A feature's value for an entity at the moment, with its status."""
        if isinstance(feature, AimlFeature2):
            found = self.scenario.value(feature.scenario, entity, now)
            return Value(None, NOT_FOUND, None) if found is None else Value(found, PRESENT, now)
        held = self.observed.latest.get((feature.metric, entity))
        if held is None:
            return Value(None, NOT_FOUND, None)
        return Value(held.value, PRESENT if now - held.at <= self.max_age else OUTSIDE_MAX_AGE, held.at)

    def answer(self, service: str, entities: Sequence[str]) -> dict[str, Any] | None:
        """get-online-features' answer for the service and the entities, None where no such service is
        served."""
        found = self.settings.services.get(service)
        if found is None:
            return None
        now = self._wall()
        results: list[dict[str, Any]] = [
            {
                "values": list(entities),
                "statuses": [PRESENT] * len(entities),
                "event_timestamps": [EPOCH] * len(entities),
            }
        ]
        for feature in found.features.values():
            values = [self.value(feature, entity, now) for entity in entities]
            results.append(
                {
                    "values": [v.value for v in values],
                    "statuses": [v.status for v in values],
                    "event_timestamps": [EPOCH if v.at is None else iso(v.at) for v in values],
                }
            )
        return {
            "metadata": {"feature_names": [self.settings.entity_key, *found.features]},
            "results": results,
        }

    def record(self, service: str, project: str | None) -> dict[str, Any] | None:
        """The registry server's record of the service, None where the project serves no such service."""
        found = self.settings.services.get(service)
        if found is None or project != self.settings.project:
            return None
        return {
            "spec": {
                "name": service,
                "project": self.settings.project,
                "features": [{"name": name} for name in found.features],
                "tags": {"version": str(found.version)},
            },
            "meta": {},
        }

    def online(self) -> Starlette:
        return Starlette(
            routes=[
                Route("/get-online-features", self._online, methods=["POST"]),
                Route("/health", self._health, methods=["GET"]),
            ]
        )

    def registry(self) -> Starlette:
        return Starlette(routes=[Route("/api/v1/feature_services/{name}", self._record, methods=["GET"])])

    async def _health(self, _request: Request) -> JSONResponse:
        return JSONResponse({})

    async def _online(self, request: Request) -> JSONResponse:
        try:
            body = await request.json()
        except ValueError:
            return _refused(400, "the request is no JSON")
        key = self.settings.entity_key
        if not isinstance(body, dict) or set(body) != {"feature_service", "entities"}:
            return _refused(400, "the request names its feature_service and its entities, and nothing else")
        service, entities = body["feature_service"], body["entities"]
        if not isinstance(service, str) or not isinstance(entities, dict) or set(entities) != {key}:
            return _refused(400, f"the request names a feature service and its entities under {key} alone")
        names = entities[key]
        if not isinstance(names, list) or not all(isinstance(n, str) and n for n in names):
            return _refused(400, f"the entities under {key} are a list of identities")
        found = self.answer(service, names)
        if found is None:
            return _refused(404, f"no feature service {service}")
        return JSONResponse(found)

    async def _record(self, request: Request) -> JSONResponse:
        name = request.path_params["name"]
        found = self.record(name, request.query_params.get("project"))
        if found is None:
            return _refused(404, f"no feature service {name} in the project {self.settings.project}")
        return JSONResponse(found)


async def follow(observed: Observed, source: ObservationRecords, *, retry_s: float = RETRY_S) -> None:
    """Takes the observation records as they come, and reads the topics again after the stream layer
    failed, until cancelled."""
    while True:
        try:
            async for record in source.records():
                observed.take(record)
        except StreamUnavailable as err:
            logger.warning("the observation topics were not read: %s", err)
        await asyncio.sleep(retry_s)


__all__ = [
    "EPOCH",
    "NOT_FOUND",
    "OUTSIDE_MAX_AGE",
    "PRESENT",
    "FeatureService",
    "Held",
    "ObservationRecords",
    "Observed",
    "Scenario",
    "ScenarioRefused",
    "TopicEnds",
    "Value",
    "follow",
    "iso",
]
