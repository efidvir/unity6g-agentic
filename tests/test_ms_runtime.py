"""Work item 1.4: the Monitoring System runtime, with a Collect logic that shapes the records of simulated
sources, a scripted clock, and VerifyRead in process and over gRPC with the Actuator's client.

- Windows are tumbling and aligned to UTC; each closes at its boundary and is published once, unchanged; a
  record of a closed window is late, counted with its window's identity ([FW] 4.3.2).
- Loss is computed against the expected count of the patterns that have one, and absent for the others
  ([FW] 4.3.3); coverage counts the objects in scope, those observed and the identities missing.
- Staleness, delivery latency and jitter, the flags, the post-gate of derivations and scope, the declared
  responses to a lost source, and VerifyRead."""

import asyncio
import copy
import json
from collections.abc import Callable, Coroutine, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import grpc
import grpc.aio
import pytest
import yaml
from google.protobuf import timestamp_pb2
from google.protobuf.message import Message
from hypothesis import given, settings
from hypothesis import strategies as st
from u6g.act import GrpcReadBack, ReadBackUnavailable
from u6g.binding.v1 import binding_pb2_grpc
from u6g.contracts import Observation
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.logic.v1 import logic_pb2
from u6g.ms import (
    ConfigurationError,
    Credentials,
    Liveness,
    MonitoringEvent,
    MonitoringRuntime,
    ScopeView,
    SourceDecl,
    SourceRecord,
    StaticScope,
    check_settings,
    next_boundary,
    window_start,
)
from u6g.runtime import FaultKind, FaultLog
from u6g.runtime.logic import DeadlineExceeded, LogicError

ROOT = Path(__file__).resolve().parents[1]
BASE: dict[str, Any] = yaml.safe_load(
    (ROOT / "examples/contracts/runtime/runtime-config.ms.yaml").read_text()
)
A = str(BASE["instance"])
OUT = "b-0042-88e3ed9f-ms-ae"
LINKS = ("link-0041", "link-0042", "link-0057")
T0 = datetime(2026, 12, 1, 10, 0, 0, tzinfo=UTC)
RSL = "transport/metric/rsl@1.3.0"
MODULATION = "transport/metric/modulation@1.1.0"
LINK_STATE = "transport/metric/link-state@1.1.0"
DEVICE_STATE = "sdn-device-state"
"""The source of the modulation and the link state, the device service's reading of the devices."""


def config(change: Callable[[dict[str, Any]], object] | None = None) -> RuntimeConfig:
    data = copy.deepcopy(BASE)
    if change is not None:
        change(data)
    return RuntimeConfig.model_validate(data)


class Clock:
    def __init__(self, at: datetime = T0) -> None:
        self.now = at

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> datetime:
        self.now += timedelta(seconds=seconds)
        return self.now


class Shaper:
    """A Collect logic: each raw batch holds a JSON list of records, {object, metric, value, event}, which it
    shapes one for one, naming each by the batch's position; or what the test asks for."""

    def __init__(self) -> None:
        self.requests: list[logic_pb2.CollectRequest] = []
        self.fail: Exception | None = None
        self.extra: list[logic_pb2.Record] = []

    async def invoke(self, capability: str, request: Message, deadline: float) -> Message:
        assert capability == "ms" and isinstance(request, logic_pb2.CollectRequest)
        self.requests.append(request)
        if self.fail is not None:
            raise self.fail
        records = list(self.extra)
        for index, batch in enumerate(request.pushed):
            for position, item in enumerate(json.loads(batch.data)):
                record = logic_pb2.Record(
                    source=batch.source,
                    object=item["object"],
                    metric="catalog://" + item["metric"],
                    source_ref=f"{index}:{position}",
                )
                if isinstance(item["value"], str):
                    record.value.string_value = item["value"]
                elif isinstance(item["value"], bool):
                    record.value.bool_value = item["value"]
                else:
                    record.value.number_value = float(item["value"])
                if item.get("event") is not None:
                    stamp = timestamp_pb2.Timestamp()
                    stamp.FromDatetime(datetime.fromisoformat(item["event"]))
                    record.event_time.CopyFrom(stamp)
                records.append(record)
        return logic_pb2.CollectResponse(records=records)

    async def describe(self, deadline: float) -> logic_pb2.DescribeResponse:
        return logic_pb2.DescribeResponse()


class Bindings:
    def __init__(self) -> None:
        self.published: list[tuple[str, Mapping[str, Any]]] = []

    async def publish(self, binding: str, document: Mapping[str, Any]) -> None:
        self.published.append((binding, document))


class Rig:
    def __init__(
        self, change: Callable[[dict[str, Any]], object] | None = None, *, at: datetime = T0
    ) -> None:
        self.clock = Clock(at)
        self.logic = Shaper()
        self.bindings = Bindings()
        self.faults = FaultLog()
        self.events: list[MonitoringEvent] = []
        cfg = config(change)
        settings_ = check_settings(cfg)
        self.scope = StaticScope(ScopeView(settings_.view, settings_.tags, settings_.objects))
        self.runtime = MonitoringRuntime(
            cfg,
            logic=self.logic,
            bindings=self.bindings,
            faults=self.faults,
            report=self.events.append,
            scope=self.scope,
            wall=self.clock,
        )
        self.runtime.begin(at)

    def record(
        self,
        target: str,
        metric: str,
        value: Any,
        *,
        event: datetime | None,
        source: str = "sdn-telemetry",
        lag: float = 0.05,
    ) -> None:
        """A record acquired lag seconds after its event (at the clock where it has none)."""
        if event is not None:
            self.clock.now = max(self.clock.now, event + timedelta(seconds=lag))
        item = {
            "object": target,
            "metric": metric,
            "value": value,
            "event": event.isoformat() if event else None,
        }
        self.runtime.ingest(SourceRecord(source, json.dumps([item]).encode(), "application/json", None))

    async def close(self, at: datetime) -> list[dict[str, Any]]:
        self.clock.now = at
        return await self.runtime.tick(at)

    def observations(self) -> list[Mapping[str, Any]]:
        return [d for b, d in self.bindings.published if b == OUT]


def run(work: Callable[[], Coroutine[Any, Any, None]]) -> None:
    asyncio.run(work())


def find(docs: Sequence[Mapping[str, Any]], target: str, metric: str) -> list[Mapping[str, Any]]:
    return [d for d in docs if d["object"] == target and d["metric"] == "catalog://" + metric]


# The settings


def test_the_example_configuration_runs() -> None:
    found = check_settings(config())
    assert set(found.sources) == {"sdn-telemetry", DEVICE_STATE} and found.outputs == (OUT,)
    assert found.by_name["rsl"].window_s == 10 and found.by_name["link-state"].window_s == 10
    assert found.sources[DEVICE_STATE].interval_s == 5 and found.policy.source_loss == "gapIndicator"
    assert found.objects["mw-link"] == LINKS and found.view == 37


def _set(path: Sequence[str | int], value: Any) -> Callable[[dict[str, Any]], None]:
    def change(data: dict[str, Any]) -> None:
        node: Any = data
        for key in path[:-1]:
            node = node[key]
        node[path[-1]] = value

    return change


def _drop(path: Sequence[str | int]) -> Callable[[dict[str, Any]], None]:
    def change(data: dict[str, Any]) -> None:
        node: Any = data
        for key in path[:-1]:
            node = node[key]
        del node[path[-1]]

    return change


def _same_name(data: dict[str, Any]) -> None:
    twin = dict(data["monitoring"]["metrics"][0], metric="transport/metric/rsl@2.0.0")
    data["monitoring"]["metrics"].append(twin)


UNENFORCEABLE: dict[str, Callable[[dict[str, Any]], object]] = {
    "no output of observations": _set(["outputs"], []),
    "a metric of an undeclared source": _set(["monitoring", "metrics", 0, "source"], "gnmi"),
    "a poll without its interval": _drop(["monitoring", "sources", 1, "interval"]),
    "two metrics of one name": _same_name,
    "a mean of a state": _set(["monitoring", "metrics", 2, "aggregation"], "mean"),
    "no object of the class": _set(["monitoring", "scope", "objects"], {"mw-radio": ["r-1"]}),
    "a zero window": _set(["monitoring", "metrics", 0, "window"], "PT0S"),
}


@pytest.mark.parametrize("change", UNENFORCEABLE.values(), ids=UNENFORCEABLE.keys())
def test_settings_the_runtime_could_not_enforce_are_refused(
    change: Callable[[dict[str, Any]], object],
) -> None:
    with pytest.raises(ConfigurationError):
        check_settings(config(change))


# Windows aligned to UTC (Section 9.2)


@given(
    moment=st.datetimes(
        min_value=datetime(2020, 1, 1), max_value=datetime(2035, 1, 1), timezones=st.just(UTC)
    ),
    length=st.sampled_from([0.5, 1.0, 10.0, 15.0, 60.0, 900.0]),
)
def test_windows_are_tumbling_and_aligned_to_utc(moment: datetime, length: float) -> None:
    start = window_start(moment, length)
    assert start <= moment < start + timedelta(seconds=length)
    elapsed = (start - datetime(1970, 1, 1, tzinfo=UTC)).total_seconds()
    assert abs(elapsed / length - round(elapsed / length)) < 1e-6
    assert window_start(start + timedelta(seconds=length), length) == start + timedelta(seconds=length)
    assert next_boundary(moment, [length]) == start + timedelta(seconds=length)


# One window, its value and its quality (Section 9.3)


def test_a_window_is_published_at_its_boundary_with_its_value_and_quality() -> None:
    async def main() -> None:
        r = Rig()
        for i, value in enumerate([-41.0, -42.0, -43.0, -44.0]):
            r.record("link-0041", RSL, value, event=T0 + timedelta(seconds=1 + 2 * i), lag=0.05 + 0.01 * i)
        r.record("link-0042", RSL, -50.0, event=T0 + timedelta(seconds=9.5), lag=0.2)
        assert await r.close(T0 + timedelta(seconds=9.9)) == []
        docs = await r.close(T0 + timedelta(seconds=10))
        (first,) = find(docs, "link-0041", RSL)
        (second,) = find(docs, "link-0042", RSL)
        assert first["value"] == -42.5 and first["aggregation"] == "mean" and first["unit"] == "dBm"
        envelope = first["envelope"]
        assert envelope["times"]["windowStart"] == "2026-12-01T10:00:00.000Z"
        assert envelope["times"]["windowEnd"] == envelope["times"]["event"] == "2026-12-01T10:00:10.000Z"
        assert envelope["scope"] == {
            "view": 37,
            "tags": {"region": "north", "site": "site-a", "technology": "mw"},
        }
        assert envelope["sources"] == ["sdn-telemetry"] and envelope["pattern"] == "periodicStream"
        quality = envelope["quality"]
        assert quality["coverage"] == {"inScope": 3, "observed": 2, "missing": ["link-0057"]}
        assert quality["loss"] == 0.6  # 4 of the 10 records a periodic stream of one second owes the window
        assert quality["latencyMs"] == {"p50": 60.0, "p99": 80.0, "max": 80.0} and quality["jitterMs"] == 20.0
        assert quality["flags"] == []
        assert "stale" not in second["envelope"]["quality"]["flags"]
        assert all(Observation.model_validate(d) for d in docs)
        assert r.observations() == docs

    run(main)


def test_an_observation_whose_latest_record_is_older_than_its_period_and_the_threshold_is_stale() -> None:
    """The telemetry stream owes a record every second and the threshold is 5 s: stale beyond 6 s."""

    async def main() -> None:
        r = Rig()
        r.record("link-0041", RSL, -41.0, event=T0 + timedelta(seconds=3.5))  # 6.5 s before the boundary
        r.record("link-0042", RSL, -41.0, event=T0 + timedelta(seconds=4.5))  # 5.5 s before it
        docs = await r.close(T0 + timedelta(seconds=10))
        assert find(docs, "link-0041", RSL)[0]["envelope"]["quality"]["flags"] == ["stale"]
        assert find(docs, "link-0042", RSL)[0]["envelope"]["quality"]["flags"] == []

    run(main)


def test_a_polled_record_is_stale_only_beyond_its_poll_period_and_the_threshold() -> None:
    """The device state is polled every 5 s: with a threshold of 2 s, the latest poll of a window is on time
    up to 7 s before its end."""

    async def main() -> None:
        r = Rig(_set(["monitoring", "policy", "staleness"], "PT2S"))
        r.record("link-0041", LINK_STATE, "up", event=T0 + timedelta(seconds=3.5), source=DEVICE_STATE)
        r.record("link-0042", LINK_STATE, "up", event=T0 + timedelta(seconds=2.5), source=DEVICE_STATE)
        docs = await r.close(T0 + timedelta(seconds=10))
        assert find(docs, "link-0041", LINK_STATE)[0]["envelope"]["quality"]["flags"] == []
        assert find(docs, "link-0042", LINK_STATE)[0]["envelope"]["quality"]["flags"] == ["stale"]

    run(main)


@settings(max_examples=60, deadline=None)
@given(
    pattern=st.sampled_from(["periodicStream", "poll", "onChange", "event"]),
    interval=st.sampled_from([1.0, 5.0, 15.0]),
    age=st.floats(min_value=0.01, max_value=9.99, allow_nan=False),
)
def test_fw_4_3_2_an_observation_is_stale_once_its_source_is_late_beyond_the_threshold(
    pattern: str, interval: float, age: float
) -> None:
    """[FW] 4.3.2: the marker stale says the source is late: the latest record of a window is older at its end
    than the period its pattern owes a record in, if any, and the staleness threshold together."""

    def with_pattern(data: dict[str, Any]) -> None:
        source = data["monitoring"]["sources"][0]
        source["pattern"] = pattern
        source["interval"] = f"PT{interval:g}S"
        data["monitoring"]["policy"]["staleness"] = "PT2S"

    async def main() -> None:
        r = Rig(with_pattern)
        r.record("link-0041", RSL, -41.0, event=T0 + timedelta(seconds=10 - age), lag=0.0)
        (doc,) = find(await r.close(T0 + timedelta(seconds=10)), "link-0041", RSL)
        period = interval if pattern in ("periodicStream", "poll") else 0.0
        assert ("stale" in doc["envelope"]["quality"]["flags"]) == (age > period + 2.0)

    run(main)


def test_a_record_without_its_event_time_holds_its_acquisition_time_and_is_flagged() -> None:
    async def main() -> None:
        r = Rig()
        r.clock.now = T0 + timedelta(seconds=8)
        r.record("link-0041", MODULATION, "qam-64", event=None, source=DEVICE_STATE)
        (doc,) = await r.close(T0 + timedelta(seconds=10))
        assert doc["value"] == "qam-64" and doc["envelope"]["quality"]["flags"] == ["clockOffset"]
        assert doc["envelope"]["quality"]["latencyMs"]["max"] == 0.0

    run(main)


# [FW] 4.3.3: loss against the expected count


@given(
    counts=st.lists(st.integers(min_value=0, max_value=14), min_size=3, max_size=3),
    pattern=st.sampled_from(["periodicStream", "poll", "onChange", "event"]),
)
def test_fw_4_3_3_loss_is_counted_against_the_expected_count_of_the_pattern(
    counts: list[int], pattern: str
) -> None:
    """[FW] 4.3.3: a window's loss is its shortfall against the expected count of a periodic stream or a poll,
    at least zero; on-change and event sources have none to count against, and carry no loss."""

    def with_pattern(data: dict[str, Any]) -> None:
        source = data["monitoring"]["sources"][0]
        source["pattern"] = pattern
        if pattern in ("onChange", "event"):
            source.pop("interval")

    async def main() -> None:
        r = Rig(with_pattern)
        for link, count in zip(LINKS, counts, strict=True):
            for i in range(count):
                r.record(link, RSL, -40.0 - i, event=T0 + timedelta(seconds=0.6 * i + 0.1))
        docs = await r.close(T0 + timedelta(seconds=10))
        for link, count in zip(LINKS, counts, strict=True):
            found = find(docs, link, RSL)
            assert len(found) == (1 if count else 0)
            if not found:
                continue
            quality = found[0]["envelope"]["quality"]
            if pattern in ("onChange", "event"):
                assert "loss" not in quality
            else:
                assert quality["loss"] == round(max(0.0, 1 - count / 10), 4)
            assert quality["coverage"]["observed"] == sum(1 for c in counts if c)
            assert quality["coverage"]["inScope"] == 3
            assert sorted(quality["coverage"]["missing"]) == sorted(
                lk for lk, c in zip(LINKS, counts, strict=True) if not c
            )

    run(main)


# [FW] 4.3.2: a window is published once, and late records are counted


@settings(max_examples=60, deadline=None)
@given(
    arrivals=st.lists(
        st.tuples(
            st.sampled_from(LINKS),
            st.integers(min_value=0, max_value=39_000).map(lambda ms: ms / 1000),
            st.integers(min_value=0, max_value=25_000).map(lambda ms: ms / 1000),
        ),
        min_size=1,
        max_size=25,
    ),
    boundaries=st.lists(st.integers(min_value=1, max_value=4), min_size=1, max_size=4, unique=True),
)
def test_fw_4_3_2_each_window_is_published_once_and_late_records_are_counted(
    arrivals: list[tuple[str, float, float]], boundaries: list[int]
) -> None:
    """[FW] 4.3.2: records arrive with delays across the boundaries; every window closes once, at its
    boundary, and is published once, unchanged; a record that arrives after its window closed is counted late
    with its window's identity."""

    async def main() -> None:
        r = Rig()
        schedule = sorted(
            [(event + delay, "record", (link, event)) for link, event, delay in arrivals]
            + [(10.0 * b, "close", None) for b in boundaries],
            key=lambda item: (item[0], item[1] == "record"),
        )
        closed_until = 0.0
        late = 0
        for at, kind, what in schedule:
            if kind == "close":
                r.clock.now = T0 + timedelta(seconds=at)
                await r.close(T0 + timedelta(seconds=at))
                closed_until = max(closed_until, at)
            else:
                assert what is not None
                link, event = what
                r.clock.now = T0 + timedelta(seconds=at)
                item = {
                    "object": link,
                    "metric": RSL,
                    "value": -40.0,
                    "event": (T0 + timedelta(seconds=event)).isoformat(),
                }
                r.runtime.ingest(
                    SourceRecord("sdn-telemetry", json.dumps([item]).encode(), "application/json", None)
                )
        published = r.observations()
        keys = [(d["object"], d["envelope"]["times"]["windowStart"]) for d in published]
        assert len(keys) == len(set(keys)), "a window is published once"
        for doc in published:
            start = datetime.fromisoformat(doc["envelope"]["times"]["windowStart"])
            assert (start - T0).total_seconds() + 10 <= closed_until
        # every record shaped at a boundary after its own window's end is late
        shaped_at = sorted(10.0 * b for b in boundaries)
        for _, event, delay in arrivals:
            arrival = event + delay
            shaping = next((b for b in shaped_at if b > arrival), None)
            if shaping is None:
                continue
            window_end = (int(event // 10) + 1) * 10.0
            if window_end <= max([b for b in shaped_at if b < shaping], default=0.0):
                late += 1
        assert r.faults.count(FaultKind.MS_LATE) == late
        lates = [e for e in r.events if e.situation == "late"]
        assert len(lates) == late and all(e.reason_code == "MS-LATE" for e in lates)

    run(main)


def test_the_next_observation_after_a_late_record_carries_the_flag_late() -> None:
    async def main() -> None:
        r = Rig()
        r.record("link-0041", RSL, -40.0, event=T0 + timedelta(seconds=5))
        await r.close(T0 + timedelta(seconds=10))
        r.record(
            "link-0041", RSL, -45.0, event=T0 + timedelta(seconds=7), lag=4.0
        )  # its window closed at 10 s
        r.record("link-0041", RSL, -41.0, event=T0 + timedelta(seconds=15))
        docs = await r.close(T0 + timedelta(seconds=20))
        (doc,) = find(docs, "link-0041", RSL)
        assert doc["value"] == -41.0 and doc["envelope"]["quality"]["flags"] == ["late"]
        assert r.faults.count(FaultKind.MS_LATE) == 1

    run(main)


# The post-gate: derivations and scope


def test_records_outside_the_flow_or_the_scope_are_refused() -> None:
    async def main() -> None:
        r = Rig()
        r.logic.extra = [
            logic_pb2.Record(
                source="sdn-telemetry", object="link-0041", metric="catalog://transport/metric/snir@1.0.0"
            ),
            logic_pb2.Record(source="gnmi", object="link-0041", metric="catalog://" + RSL),
            logic_pb2.Record(source="sdn-telemetry", object="link-0099", metric="catalog://" + RSL),
        ]
        r.logic.extra[0].value.number_value = 20.0
        r.logic.extra[1].value.number_value = -40.0
        r.logic.extra[2].value.number_value = -40.0
        r.record("link-0041", RSL, "strong", event=T0 + timedelta(seconds=1))  # a word where a number belongs
        r.record("link-0042", RSL, -40.0, event=T0 + timedelta(seconds=9))
        docs = await r.close(T0 + timedelta(seconds=10))
        assert [d["object"] for d in docs] == ["link-0042"]
        assert r.faults.count(FaultKind.POST_CONTRACT) == 3
        assert (
            r.faults.count(FaultKind.MS_OUT_OF_SCOPE) == 1 and r.faults.conformance("outOfScopeRecord") == 1
        )

    run(main)


def test_a_derivation_declared_as_a_metric_of_the_flow_is_windowed_like_the_others() -> None:
    def with_derivation(data: dict[str, Any]) -> None:
        data["monitoring"]["metrics"].append(
            {
                "metric": "transport/metric/snir@1.0.0",
                "objectClass": "mw-link",
                "type": "gauge",
                "unit": "dB",
                "aggregation": "min",
                "source": "sdn-telemetry",
                "window": "PT10S",
            }
        )

    async def main() -> None:
        r = Rig(with_derivation)
        for i, value in enumerate([21.0, 18.5, 19.0]):
            r.record("link-0041", "transport/metric/snir@1.0.0", value, event=T0 + timedelta(seconds=7 + i))
        (doc,) = await r.close(T0 + timedelta(seconds=10))
        assert doc["value"] == 18.5 and doc["aggregation"] == "min"

    run(main)


def test_an_observation_against_a_superseded_scope_view_is_flagged() -> None:
    async def main() -> None:
        r = Rig()
        r.record("link-0041", RSL, -40.0, event=T0 + timedelta(seconds=6))
        await r.runtime.collect(r.clock.now)
        r.scope.update(ScopeView(38, {"region": "north"}, {"mw-link": ("link-0041", "link-0042")}))
        r.record("link-0057", RSL, -40.0, event=T0 + timedelta(seconds=8))  # left the scope with view 38
        docs = await r.close(T0 + timedelta(seconds=10))
        (doc,) = docs
        assert (
            doc["envelope"]["quality"]["flags"] == ["supersededScope"]
            and doc["envelope"]["scope"]["view"] == 37
        )
        assert r.faults.count(FaultKind.MS_OUT_OF_SCOPE) == 1
        r.record("link-0041", RSL, -40.0, event=T0 + timedelta(seconds=17))
        (later,) = await r.close(T0 + timedelta(seconds=20))
        assert later["envelope"]["scope"]["view"] == 38 and later["envelope"]["quality"]["flags"] == []
        assert later["envelope"]["quality"]["coverage"]["inScope"] == 2

    run(main)


# Collect within its deadline


@pytest.mark.parametrize(
    ("error", "kind"),
    [(LogicError("broken"), FaultKind.LOGIC_ERROR), (DeadlineExceeded("late"), FaultKind.DEADLINE_OVERRUN)],
)
def test_a_collect_that_fails_leaves_its_batches_waiting(error: Exception, kind: FaultKind) -> None:
    async def main() -> None:
        r = Rig()
        r.record("link-0041", RSL, -40.0, event=T0 + timedelta(seconds=12))
        r.logic.fail = error
        assert await r.close(T0 + timedelta(seconds=10)) == []
        assert r.faults.count(kind) == 1
        r.logic.fail = None
        docs = await r.close(T0 + timedelta(seconds=20))
        assert [d["value"] for d in docs] == [-40.0]

    run(main)


# The failure policy: a lost source


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        (
            "gapIndicator",
            {"link-0041": (-40.0, []), "link-0042": (None, ["gap"]), "link-0057": (None, ["gap"])},
        ),
        (
            "degradeToCached",
            {"link-0041": (-40.0, []), "link-0042": (-52.0, ["stale"]), "link-0057": (None, ["gap"])},
        ),
        ("reducedSampling", {"link-0041": (-40.0, [])}),
        ("haltPublication", {}),
    ],
)
def test_the_declared_response_to_a_lost_source(response: str, expected: Mapping[str, Any]) -> None:
    async def main() -> None:
        r = Rig(_set(["monitoring", "policy", "sourceLoss"], response))
        r.record("link-0042", RSL, -52.0, event=T0 + timedelta(seconds=5))
        await r.close(T0 + timedelta(seconds=10))
        r.bindings.published.clear()
        r.runtime.set_alive("sdn-telemetry", False)
        r.runtime.set_alive("sdn-telemetry", False)
        r.record("link-0041", RSL, -40.0, event=T0 + timedelta(seconds=19))
        docs = await r.close(T0 + timedelta(seconds=20))
        found = {
            d["object"]: (d.get("value"), d["envelope"]["quality"]["flags"])
            for d in docs
            if d["metric"] == "catalog://" + RSL
        }
        assert found == dict(expected)
        assert r.faults.count(FaultKind.MS_SOURCE_SILENT) == 1
        gaps = [d for d in docs if "gap" in d["envelope"]["quality"]["flags"]]
        assert all("value" not in d and d["envelope"]["quality"]["loss"] == 1.0 for d in gaps)
        r.runtime.set_alive("sdn-telemetry", True)
        assert [e.situation for e in r.events if e.source == "sdn-telemetry"] == [
            "sourceLost",
            "sourceRegained",
        ]

    run(main)


class FakeSource:
    """A source adapter: records pushed by the test, liveness as the test sets it."""

    kind = "transport/source/sdn-monitoring@1.0.0"

    def __init__(self) -> None:
        self.queue: asyncio.Queue[SourceRecord] = asyncio.Queue()
        self.alive = True
        self.opened: list[tuple[SourceDecl, Any]] = []
        self.closed = 0

    async def open(self, source: SourceDecl, scope: Any, creds: Credentials) -> str:
        self.opened.append((source, scope))
        return f"session-{source.name}"

    async def records(self, session: Any) -> Any:
        while True:
            yield await self.queue.get()

    async def liveness(self, session: Any) -> Liveness:
        return Liveness(self.alive)

    async def close(self, session: Any) -> None:
        self.closed += 1


def test_the_runtime_acquires_from_its_sources_and_closes_its_windows_on_the_clock() -> None:
    def short(data: dict[str, Any]) -> None:
        for metric in data["monitoring"]["metrics"]:
            metric["window"] = "PT0.2S"
        data["monitoring"]["policy"]["healthCadence"] = "PT0.05S"
        data["monitoring"]["sources"][0]["interval"] = "PT0.05S"
        data["monitoring"]["sources"][1]["interval"] = "PT0.05S"

    async def main() -> None:
        sources = {"sdn-telemetry": FakeSource(), DEVICE_STATE: FakeSource()}
        logic, bindings, faults = Shaper(), Bindings(), FaultLog()
        events: list[MonitoringEvent] = []
        runtime = MonitoringRuntime(
            config(short),
            logic=logic,
            bindings=bindings,
            faults=faults,
            report=events.append,
            sources=sources,
        )
        await runtime.start()
        try:
            decl, scope = sources["sdn-telemetry"].opened[0]
            assert decl.pattern == "periodicStream" and decl.interval_s == 0.05 and scope.version == 37
            for _ in range(3):
                item = {
                    "object": "link-0041",
                    "metric": RSL,
                    "value": -40.0,
                    "event": datetime.now(UTC).isoformat(),
                }
                await sources["sdn-telemetry"].queue.put(
                    SourceRecord("sdn-telemetry", json.dumps([item]).encode())
                )
                await asyncio.sleep(0.03)
            sources[DEVICE_STATE].alive = False
            await asyncio.sleep(0.5)
            published = [d for _, d in bindings.published]
            assert any(d["object"] == "link-0041" for d in published)
            assert faults.count(FaultKind.MS_SOURCE_SILENT) == 1 and runtime.lost == {DEVICE_STATE}
            gaps = [d for d in published if d["metric"] == "catalog://" + LINK_STATE]
            assert gaps and all(d["envelope"]["quality"]["flags"] == ["gap"] for d in gaps)
        finally:
            await runtime.stop()
        assert sources["sdn-telemetry"].closed == 1 and sources[DEVICE_STATE].closed == 1

    run(main)


# VerifyRead (Section 9.6)


def test_verify_read_answers_the_latest_reading_at_or_after_the_moment_and_publishes_it_once() -> None:
    async def main() -> None:
        r = Rig()
        r.record("link-0041", MODULATION, "qam-256", event=T0 + timedelta(seconds=1), source=DEVICE_STATE)
        docs, missing = await r.runtime.verify_read(
            "link-0041", ["modulation", "link-state"], since=None, within_s=0
        )
        assert [d["value"] for d in docs] == ["qam-256"] and missing == ["link-state"]
        (reading,) = docs
        times = reading["envelope"]["times"]
        assert times["event"] == times["windowStart"] == times["windowEnd"] == "2026-12-01T10:00:01.000Z"
        assert reading["aggregation"] == "last" and "loss" not in reading["envelope"]["quality"]
        again, _ = await r.runtime.verify_read("link-0041", ["modulation"], since=None, within_s=0)
        assert again[0]["envelope"]["id"] == reading["envelope"]["id"]
        assert len(r.observations()) == 1, "a reading is published once, as the evidence it is"

        since = T0 + timedelta(seconds=3)

        async def later() -> None:
            await asyncio.sleep(0.05)
            event = T0 + timedelta(seconds=4)
            r.record("link-0041", MODULATION, "qam-64", event=event, source=DEVICE_STATE)

        task = asyncio.get_running_loop().create_task(later())
        fresh, missing = await r.runtime.verify_read("link-0041", ["modulation"], since=since, within_s=2)
        await task
        assert [d["value"] for d in fresh] == ["qam-64"] and missing == []
        none, missing = await r.runtime.verify_read("link-0042", ["modulation"], since=since, within_s=0.05)
        assert none == [] and missing == ["modulation"]
        await r.close(T0 + timedelta(seconds=10))
        windowed = find(r.observations(), "link-0041", MODULATION)
        assert [d["aggregation"] for d in windowed].count("last") == 3  # two readings, then the window

    run(main)


def test_verify_read_over_grpc_serves_the_actuators_client() -> None:
    async def main() -> None:
        r = Rig(at=datetime.now(UTC))
        server = grpc.aio.server()
        binding_pb2_grpc.add_FlowServiceServicer_to_server(r.runtime.servicer(), server)
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        try:
            async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
                client = GrpcReadBack(channel, instance=A, generation=4)
                r.clock.now = datetime.now(UTC)
                r.record(
                    "link-0041",
                    MODULATION,
                    "qam-64",
                    event=r.clock.now - timedelta(seconds=0.1),
                    source=DEVICE_STATE,
                    lag=0,
                )
                reading = await client.read(
                    "link-0041",
                    ["modulation"],
                    since=r.clock.now - timedelta(seconds=1),
                    within_s=1,
                    transaction="txn-1",
                )
                assert reading.seen["modulation"].value == "qam-64"
                assert reading.seen["modulation"].id == r.observations()[-1]["envelope"]["id"]
                stale = GrpcReadBack(channel, instance=A, generation=3)
                with pytest.raises(ReadBackUnavailable, match="GEN-STALE"):
                    await stale.read("link-0041", ["modulation"], since=None, within_s=0, transaction="txn-1")
                other = GrpcReadBack(channel, instance="tx-1/example.link-capacity/i-0007", generation=4)
                with pytest.raises(ReadBackUnavailable, match="ING-ORIGIN"):
                    await other.read("link-0041", ["modulation"], since=None, within_s=0, transaction="txn-1")
        finally:
            await server.stop(None)

    run(main)


def test_a_record_of_an_undeclared_source_is_refused_at_ingress() -> None:
    r = Rig()
    r.runtime.ingest(SourceRecord("gnmi", b"[]"))
    assert r.faults.count(FaultKind.ING_ORIGIN) == 1
