"""The stand-in feature service of the minimal AI/ML domain (u6g_aiml.features; decision of 2026-12-13), on
Feast's HTTP interfaces until Feast.

- The scenario: its series joined by straight lines and repeating every period; a file with problems refused
  with every problem; the example's holds.
- The observed windows: the latest window of each metric and object, an older one left out, a record that is
  no observation left out.
- The feature server: a row an entity asked and a column a feature, PRESENT within the maximum age,
  OUTSIDE_MAX_AGE beyond it, NOT_FOUND without a value; a request of another form 400, another service 404.
  The registry server: the service's record with its tag version, another name or project 404.
- The Analytics Engine's feature gateway (u6g.ae.features) reads both, end to end.
- The observations follow the topics from their ends through Kafka, and again after the stream layer fails.
- The process: a configuration whose scenario or series do not hold is refused with every problem."""

import asyncio
import json
from collections.abc import AsyncIterator, Coroutine, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import aiokafka
import httpx
import pytest
import yaml
from aiokafka.structs import TopicPartition
from hypothesis import example, given, settings
from hypothesis import strategies as st
from test_aiml import config_of
from test_eval_outcomes import ConsumerStandin
from u6g.ae.features import FeatureGateway
from u6g.generated.aiml.aiml_config_schema import AimlFeatures
from u6g.generated.common.defs_schema import FeatureSetRef, FeatureStore
from u6g.stream import StreamRecord, StreamUnavailable, observation_record
from u6g_aiml.features import (
    EPOCH,
    NOT_FOUND,
    OUTSIDE_MAX_AGE,
    PRESENT,
    FeatureService,
    Observed,
    Scenario,
    ScenarioRefused,
    TopicEnds,
    follow,
    iso,
)
from u6g_aiml.process import ConfigRefused, load, materials_of

ROOT = Path(__file__).resolve().parents[1]
T0 = datetime(2026, 12, 14, 8, 0, tzinfo=UTC)
RSL = "catalog://transport/metric/rsl@1.3.0"
SETTINGS = AimlFeatures.model_validate(
    yaml.safe_load((ROOT / "examples" / "aiml" / "aiml-config.yaml").read_text())["features"]
)
SCENARIO = Scenario.load(ROOT / "examples" / "aiml" / "scenario.yaml")
ONLINE, REGISTRY = "http://aiml-1.u6g-aiml.svc:6566", "http://aiml-1.u6g-aiml.svc:6572"


def run(work: Coroutine[Any, Any, None]) -> None:
    asyncio.run(work)


class Wall:
    def __init__(self, now: datetime = T0) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


def observation(link: str, value: Any, end: datetime, metric: str = RSL) -> StreamRecord:
    """The record of an observation of a 10 s window ending at end, as a Monitoring System publishes it."""
    document = {
        "envelope": {
            "id": f"obs-{link}-{end.timestamp():.0f}",
            "producer": "tx-1/example.link-assurance/0042-88e3ed9f",
            "contract": "catalog://transport/contract/link-observation@2.2.0",
            "generation": 4,
            "times": {
                "event": iso(end),
                "windowStart": iso(end - timedelta(seconds=10)),
                "windowEnd": iso(end),
                "ingest": iso(end),
            },
        },
        "object": link,
        "metric": metric,
        "kind": "gauge",
        "unit": "dBm",
        "aggregation": "mean",
        "value": value,
    }
    return observation_record("obs-links", document, end)


def service(wall: Wall | None = None, observed: Observed | None = None) -> FeatureService:
    return FeatureService(SETTINGS, SCENARIO, observed, wall=wall or Wall())


class Routes(httpx.AsyncBaseTransport):
    """The feature server's and the registry server's interfaces, by the port a request names."""

    def __init__(self, found: FeatureService) -> None:
        self.by_port = {
            6566: httpx.ASGITransport(found.online()),
            6572: httpx.ASGITransport(found.registry()),
        }

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return await self.by_port[request.url.port or 80].handle_async_request(request)


async def post(found: FeatureService, body: Any) -> httpx.Response:
    async with httpx.AsyncClient(transport=Routes(found)) as client:
        return await client.post(f"{ONLINE}/get-online-features", json=body)


# The scenario


def test_the_scenario_joins_its_points_and_repeats_every_period() -> None:
    rain = [
        SCENARIO.value("rain-rate-mm-h", "link-0041", T0 + timedelta(seconds=s)) for s in (0, 120, 210, 300)
    ]
    assert rain == [0.0, 0.0, 22.5, 45.0]
    assert SCENARIO.value("rain-rate-mm-h", "link-0041", T0 + timedelta(minutes=20, seconds=210)) == 22.5
    assert SCENARIO.value("rain-rate-mm-h", "link-0041", T0 + timedelta(seconds=600)) == 0.0  # after the last
    assert SCENARIO.value("rain-rate-mm-h", "link-0099", T0) is None
    assert SCENARIO.value("wind", "link-0041", T0) is None
    once = Scenario.of({"start": "2026-12-14T08:00:00Z", "period": None, "series": {"x": {"a": [[10, 1.0]]}}})
    assert [once.value("x", "a", T0 + timedelta(seconds=s)) for s in (-60, 0, 10, 3600)] == [
        1.0,
        1.0,
        1.0,
        1.0,
    ]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ({"start": "08:00", "period": None, "series": {"x": {"a": [[0, 1]]}}}, ["start: '08:00' is no time"]),
        ({"start": "2026-12-14T08:00:00", "period": None, "series": {"x": {"a": [[0, 1]]}}}, ["start: "]),
        (
            {"start": "2026-12-14T08:00:00Z", "period": "PT0S", "series": {"x": {"a": [[0, 1]]}}},
            ["period: PT0S"],
        ),
        ({"start": "2026-12-14T08:00:00Z", "period": "soon", "series": {"x": {"a": [[0, 1]]}}}, ["period: "]),
        ({"start": "2026-12-14T08:00:00Z", "period": None, "series": {}}, ["series: the scenario names"]),
        ({"start": "2026-12-14T08:00:00Z", "period": None, "series": {"x": {}}}, ["series.x: no entities"]),
        (
            {"start": "2026-12-14T08:00:00Z", "period": None, "series": {"x": {"a": []}}},
            ["series.x.a: no points"],
        ),
        (
            {"start": "2026-12-14T08:00:00Z", "period": None, "series": {"x": {"a": [[0, "wet"]]}}},
            ["series.x.a: [0, 'wet'] is no pair"],
        ),
        (
            {"start": "2026-12-14T08:00:00Z", "period": None, "series": {"x": {"a": [[5, 1], [5, 2]]}}},
            ["series.x.a: the seconds start at 0 or later and rise"],
        ),
        (
            {"start": "2026-12-14T08:00:00Z", "period": "PT1M", "series": {"x": {"a": [[0, 1], [90, 2]]}}},
            ["series.x.a: the last point, at 90 s, lies beyond the period of 60 s"],
        ),
        ({"start": "2026-12-14T08:00:00Z", "series": {}}, ["the scenario holds start, period and series"]),
        (
            {"start": "now", "period": "PT0S", "series": {"x": {"a": [[-1, 1]]}}},
            ["start: ", "period: PT0S", "series.x.a: the seconds start at 0"],
        ),
    ],
)
def test_a_scenario_with_problems_is_refused_with_every_problem(raw: Any, expected: list[str]) -> None:
    with pytest.raises(ScenarioRefused) as refused:
        Scenario.of(raw)
    assert len(refused.value.problems) == len(expected)
    for problem, start in zip(refused.value.problems, expected, strict=True):
        assert problem.startswith(start), problem


# The observed windows


def test_the_latest_window_of_each_metric_and_object_is_held() -> None:
    observed = Observed()
    assert observed.take(observation("link-0041", -45.2, T0))
    assert observed.take(observation("link-0041", -46.0, T0 + timedelta(seconds=10)))
    assert not observed.take(observation("link-0041", -40.0, T0))  # an earlier window comes late
    assert not observed.take(observation("link-0041", -40.0, T0 + timedelta(seconds=10)))  # the same again
    assert observed.take(observation("link-0042", -48.0, T0))
    mse = "catalog://transport/metric/mse@1.1.0"
    assert observed.take(observation("link-0041", -39.9, T0, metric=mse))
    assert {key: held.value for key, held in observed.latest.items()} == {
        ("transport/metric/rsl", "link-0041"): -46.0,
        ("transport/metric/rsl", "link-0042"): -48.0,
        ("transport/metric/mse", "link-0041"): -39.9,
    }
    for value in (b"{not json", b"[]", json.dumps({"object": "link-0041", "metric": RSL}).encode()):
        assert not observed.take(StreamRecord(b"", value, ()))
    gap = json.loads(observation("link-0041", -40.0, T0 + timedelta(seconds=20)).value)
    del gap["value"]  # a window without a value: a gap
    assert not observed.take(StreamRecord(b"", json.dumps(gap).encode(), ()))


# The feature server and the registry server


def test_the_feature_server_answers_a_row_an_entity_and_a_column_a_feature() -> None:
    async def main() -> None:
        wall = Wall(T0 + timedelta(seconds=210))
        observed = Observed()
        observed.take(observation("link-0041", -45.5, wall.now - timedelta(seconds=20)))
        observed.take(observation("link-0057", -50.0, wall.now - timedelta(seconds=31)))
        answer = await post(
            service(wall, observed),
            {
                "feature_service": "link-fade-v3",
                "entities": {"link_id": ["link-0041", "link-0057", "link-0099"]},
            },
        )
        assert answer.status_code == 200
        found = answer.json()
        assert found["metadata"] == {"feature_names": ["link_id", "rain-rate-mm-h", "rsl-dbm-mean-10s"]}
        key, rain, rsl = found["results"]
        assert key == {
            "values": ["link-0041", "link-0057", "link-0099"],
            "statuses": [PRESENT] * 3,
            "event_timestamps": [EPOCH] * 3,
        }
        assert rain["values"] == [22.5, 0.0, None]
        assert rain["statuses"] == [PRESENT, PRESENT, NOT_FOUND]
        assert rain["event_timestamps"] == [iso(wall.now), iso(wall.now), EPOCH]
        assert rsl["values"] == [-45.5, -50.0, None]
        assert rsl["statuses"] == [PRESENT, OUTSIDE_MAX_AGE, NOT_FOUND]  # maxAge PT30S
        assert rsl["event_timestamps"] == [
            iso(wall.now - timedelta(seconds=20)),
            iso(wall.now - timedelta(seconds=31)),
            EPOCH,
        ]

    run(main())


@pytest.mark.parametrize(
    ("body", "status", "detail"),
    [
        ("{not json", 400, "the request is no JSON"),
        ([], 400, "names its feature_service and its entities"),
        ({"feature_service": "link-fade-v3"}, 400, "names its feature_service and its entities"),
        (
            {"feature_service": "link-fade-v3", "entities": {"link_id": []}, "full_feature_names": True},
            400,
            "names its feature_service and its entities",
        ),
        ({"feature_service": "link-fade-v3", "entities": {"site_id": ["s"]}}, 400, "under link_id alone"),
        ({"feature_service": 3, "entities": {"link_id": ["link-0041"]}}, 400, "under link_id alone"),
        (
            {"feature_service": "link-fade-v3", "entities": {"link_id": "link-0041"}},
            400,
            "a list of identities",
        ),
        ({"feature_service": "link-fade-v3", "entities": {"link_id": [""]}}, 400, "a list of identities"),
        (
            {"feature_service": "link-fade-v2", "entities": {"link_id": ["link-0041"]}},
            404,
            "no feature service",
        ),
    ],
)
def test_a_request_of_another_form_or_service_is_refused(body: Any, status: int, detail: str) -> None:
    async def main() -> None:
        async with httpx.AsyncClient(transport=Routes(service())) as client:
            if isinstance(body, str):
                answer = await client.post(f"{ONLINE}/get-online-features", content=body)
            else:
                answer = await client.post(f"{ONLINE}/get-online-features", json=body)
            assert answer.status_code == status and detail in answer.json()["detail"]
            assert (await client.get(f"{ONLINE}/health")).status_code == 200

    run(main())


def test_the_registry_server_gives_the_services_record_with_its_version() -> None:
    async def main() -> None:
        async with httpx.AsyncClient(transport=Routes(service())) as client:
            url = f"{REGISTRY}/api/v1/feature_services/link-fade-v3"
            answer = await client.get(url, params={"project": "unity6g"})
            assert answer.status_code == 200
            assert answer.json() == {
                "spec": {
                    "name": "link-fade-v3",
                    "project": "unity6g",
                    "features": [{"name": "rain-rate-mm-h"}, {"name": "rsl-dbm-mean-10s"}],
                    "tags": {"version": "3"},
                },
                "meta": {},
            }
            assert (await client.get(url, params={"project": "other"})).status_code == 404
            assert (await client.get(url)).status_code == 404
            other = f"{REGISTRY}/api/v1/feature_services/link-fade-v2"
            assert (await client.get(other, params={"project": "unity6g"})).status_code == 404

    run(main())


def test_the_analytics_engines_feature_gateway_reads_the_stand_in() -> None:
    async def main() -> None:
        wall = Wall(T0 + timedelta(seconds=300))
        observed = Observed()
        observed.take(observation("link-0041", -58.4, wall.now - timedelta(seconds=5)))
        store = FeatureStore.model_validate(
            {
                "online": ONLINE,
                "registry": REGISTRY,
                "project": "unity6g",
                "entityKey": "link_id",
                "refresh": "PT10S",
            }
        )
        gateway = FeatureGateway(
            store, FeatureSetRef(service="link-fade-v3", version=3), transport=Routes(service(wall, observed))
        )
        try:
            found = await gateway.online("link-fade-v3", ["link-0041", "link-0042", "link-0099"], 5.0)
            assert found == {
                "link-0041": {"rain-rate-mm-h": 45.0, "rsl-dbm-mean-10s": -58.4},
                "link-0042": {"rain-rate-mm-h": 0.0},
                "link-0099": {},
            }
            assert await gateway.feature_set("link-fade-v3") == 3
            assert await gateway.feature_set("link-fade-v2") is None
        finally:
            await gateway.aclose()

    run(main())


ENTITIES = st.lists(st.sampled_from(["link-0041", "link-0042", "link-0057", "link-0099"]), max_size=6)
AGES = st.dictionaries(st.sampled_from(["link-0041", "link-0042", "link-0057"]), st.integers(0, 60))


@settings(max_examples=60, deadline=None)
@given(ENTITIES, AGES, st.integers(0, 1200))
@example(["link-0041", "link-0042"], {"link-0041": 30, "link-0042": 31}, 0)  # each side of maxAge
def test_each_answer_holds_a_row_an_entity_and_a_value_present_only_within_its_age(
    entities: Sequence[str], ages: dict[str, int], second: int
) -> None:
    """Over generated entities, windows of generated ages and moments of the scenario, each column holds a row
    an entity asked, in its order, and a value is PRESENT only where its source holds one within maxAge: the
    validity check of an Analytics Engine reads the values PRESENT alone (u6g.ae.features)."""
    wall = Wall(T0 + timedelta(seconds=second))
    observed = Observed()
    for link, age in ages.items():
        observed.take(observation(link, -50.0, wall.now - timedelta(seconds=age)))
    found = service(wall, observed).answer("link-fade-v3", list(entities))
    assert found is not None
    key, rain, rsl = found["results"]
    assert key["values"] == list(entities)
    for column in (key, rain, rsl):
        assert (
            len(column["values"])
            == len(column["statuses"])
            == len(column["event_timestamps"])
            == len(entities)
        )
    for entity, status, value in zip(entities, rsl["statuses"], rsl["values"], strict=True):
        held = ages.get(entity)
        expected = NOT_FOUND if held is None else PRESENT if held <= 30 else OUTSIDE_MAX_AGE
        assert status == expected and (value is None) == (held is None)
    for entity, status in zip(entities, rain["statuses"], strict=True):
        assert status == (NOT_FOUND if entity == "link-0099" else PRESENT)


# The observations


class Records:
    """Observation records in rounds, each round read until the stream layer fails, as given."""

    def __init__(self, rounds: Sequence[Sequence[StreamRecord]]) -> None:
        self.rounds = list(rounds)
        self.reads = 0

    async def records(self) -> AsyncIterator[StreamRecord]:
        self.reads += 1
        if not self.rounds:
            await asyncio.Event().wait()  # the topics stay quiet
        for record in self.rounds.pop(0):
            yield record
        raise StreamUnavailable("u6g.observations.tx-1: the broker went away")


def test_the_observations_are_followed_and_read_again_after_the_stream_layer_fails() -> None:
    async def main() -> None:
        observed = Observed()
        source = Records(
            [
                [observation("link-0041", -45.0, T0)],
                [observation("link-0041", -47.0, T0 + timedelta(seconds=10))],
            ]
        )
        following = asyncio.create_task(follow(observed, source, retry_s=0.01))
        for _ in range(200):
            if source.reads == 3:
                break
            await asyncio.sleep(0.01)
        following.cancel()
        with pytest.raises(asyncio.CancelledError):
            await following
        assert source.reads == 3
        assert observed.latest[("transport/metric/rsl", "link-0041")].value == -47.0

    run(main())


def test_the_topics_are_read_from_their_ends_apart_from_any_group(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(aiokafka, "AIOKafkaConsumer", ConsumerStandin)
    topic = "u6g.observations.tx-1"
    ConsumerStandin.made, ConsumerStandin.topic, ConsumerStandin.failing = [], topic, False
    early = observation("link-0041", -45.0, T0)
    ConsumerStandin.held = {0: [(0, early)], 1: []}

    async def first() -> list[StreamRecord]:
        found = []
        reader = TopicEnds("kafka:9092", [topic], client_id="u6g-aiml-1.features")
        async for record in reader.records():
            found.append(record)
        return found

    assert asyncio.run(first()) == []  # read from the ends: the record held before is left
    consumer = ConsumerStandin.made[0]
    assert consumer.config["group_id"] is None and consumer.config["enable_auto_commit"] is False
    assert consumer.assigned == [TopicPartition(topic, 0), TopicPartition(topic, 1)]
    assert consumer.positions == {TopicPartition(topic, 0): 1, TopicPartition(topic, 1): 0}
    assert consumer.stopped
    ConsumerStandin.topic = "u6g.observations.tx-2"
    with pytest.raises(
        StreamUnavailable, match=r"u6g\.observations\.tx-1: the stream layer holds no such topic"
    ):
        asyncio.run(first())
    with pytest.raises(ValueError, match="names its topics"):
        TopicEnds("kafka:9092", [], client_id="u6g-aiml-1.features")


# The process


def test_a_configuration_whose_feature_service_does_not_hold_is_refused_with_every_problem(
    tmp_path: Path,
) -> None:
    features = yaml.safe_load((ROOT / "examples" / "aiml" / "aiml-config.yaml").read_text())["features"]
    features["scenario"] = str(ROOT / "examples" / "aiml" / "scenario.yaml")
    config = load(config_of(tmp_path, changes={"features": features}))
    assert materials_of(config).scenario == SCENARIO
    wrong = dict(features, maxAge="PT0S", observations=["u6g.observations.tx-1"] * 2)
    with pytest.raises(ConfigRefused) as refused:
        load(config_of(tmp_path, changes={"features": wrong}))
    assert sorted(p.split(":")[0] for p in refused.value.problems) == [
        "features.maxAge",
        "features.observations",
    ]
    services = {"link-fade-v3": {"version": 3, "features": {"wind": {"scenario": "wind-speed"}}}}
    unknown = dict(features, services=services)
    with pytest.raises(ConfigRefused) as refused:
        materials_of(load(config_of(tmp_path, changes={"features": unknown})))
    assert refused.value.problems == [
        "features.services.link-fade-v3.features.wind: the scenario holds no series wind-speed"
    ]
    (tmp_path / "scenario.yaml").write_text(yaml.safe_dump({"start": "now", "period": None, "series": {}}))
    missing = dict(features, scenario=str(tmp_path / "scenario.yaml"))
    with pytest.raises(ConfigRefused) as refused:
        materials_of(load(config_of(tmp_path, changes={"features": missing})))
    assert [p.split(":")[0] for p in refused.value.problems] == ["features.scenario", "features.scenario"]
