"""Work item 1.5: the Analytics Engine runtime. Input quality computed from the envelopes consumed ([FW]
5.2.1), each declared response of the failure policy ([FW] 5.6), the validity state stamped on every insight
([FW] 5.3.1), and the post-gate of the insight types, through the capability pipeline of work item 1.1 with
the example configuration of an Analytics Engine."""

import asyncio
import copy
import json
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from google.protobuf.message import Message
from hypothesis import given, settings
from hypothesis import strategies as st
from u6g.ae import (
    AnalyticsEvent,
    AnalyticsRuntime,
    ConfigurationError,
    ModelHealth,
    check_settings,
    input_quality,
)
from u6g.contracts import Observation
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.logic.v1 import logic_pb2
from u6g.runtime import CONFORMANCE_FAULTS, CapabilityPipeline, FaultKind, FaultLog, Inbound, Outcome

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples" / "contracts"
BASE: dict[str, Any] = yaml.safe_load((EXAMPLES / "runtime" / "runtime-config.ae.yaml").read_text())
OBSERVATION: dict[str, Any] = json.loads((EXAMPLES / "envelope" / "observation.json").read_text())
NOW = datetime(2026, 11, 21, 10, 15, 21, tzinfo=UTC)
INPUT = "b-0042-88e3ed9f-ms-ae"
RSL_INSIDE = {"all": [{"metric": "rsl", "between": [-75, -25]}]}
PREVIOUS = {"version": "6", "digest": "sha256:" + "6" * 64}


def config(policy: Mapping[str, Any] | None = None, **analytics: Any) -> RuntimeConfig:
    data = copy.deepcopy(BASE)
    data["analytics"]["policy"].update(policy or {})
    data["analytics"]["models"][0]["validity"] = RSL_INSIDE
    data["analytics"]["models"][0]["previous"] = PREVIOUS
    data["analytics"].update(analytics)
    return RuntimeConfig.model_validate(data)


def iso(moment: datetime) -> str:
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def observation(
    obj: str = "link-0041",
    *,
    value: float | None = -41.7,
    age: float = 0.5,
    observed: int = 3,
    in_scope: int = 3,
    flags: Sequence[str] = (),
    view: int = 37,
    ident: str | None = None,
) -> dict[str, Any]:
    doc = copy.deepcopy(OBSERVATION)
    envelope = doc["envelope"]
    event = NOW - timedelta(seconds=age)
    envelope["id"] = ident or f"obs-{obj.replace('link-', '')}{int(age * 1000):05d}"
    envelope["times"].update(
        event=iso(event), windowStart=iso(event - timedelta(seconds=10)), windowEnd=iso(event)
    )
    envelope["times"]["ingest"] = iso(event + timedelta(milliseconds=87))
    envelope["quality"]["coverage"] = {"inScope": in_scope, "observed": observed, "missing": []}
    envelope["quality"]["flags"] = list(flags)
    envelope["scope"]["view"] = view
    doc["object"] = obj
    if value is None:
        doc.pop("value")
    else:
        doc["value"] = value
    return doc


def produced(
    subject: str = "link-0041",
    *,
    kind: str = "forecast",
    payload: Mapping[str, Any] | None = None,
    confidence: float = 0.82,
    used: Sequence[str] = (),
) -> logic_pb2.ProducedInsight:
    p = logic_pb2.ProducedInsight(
        insight_type=kind, subject=subject, confidence=confidence, used_inputs=list(used)
    )
    p.payload.update(dict(payload or {"p_outage_15min": 0.31, "horizon": "PT15M"}))
    return p


class Logic:
    def __init__(
        self, answer: Callable[[logic_pb2.AnalyzeRequest], logic_pb2.AnalyzeResponse] | None = None
    ) -> None:
        self.requests: list[logic_pb2.AnalyzeRequest] = []
        self._answer = answer or (
            lambda r: logic_pb2.AnalyzeResponse(
                insights=[produced(s) for s in sorted({o.object for o in r.observations})]
            )
        )

    async def invoke(self, capability: str, request: Message, deadline: float) -> Message:
        assert capability == "ae" and isinstance(request, logic_pb2.AnalyzeRequest)
        self.requests.append(request)
        response = self._answer(request)
        response.model_time.FromMilliseconds(38)
        return response

    async def describe(self, deadline: float) -> logic_pb2.DescribeResponse:
        return logic_pb2.DescribeResponse()


class Bindings:
    def __init__(self) -> None:
        self.published: list[tuple[str, Mapping[str, Any]]] = []

    async def publish(self, binding: str, document: Mapping[str, Any]) -> None:
        self.published.append((binding, document))


class Authority:
    def snapshot(self) -> None:
        return None


class Engine:
    """An Analytics Engine in process: the pipeline, its runtime, the logic and what they report."""

    def __init__(
        self,
        cfg: RuntimeConfig | None = None,
        logic: Logic | None = None,
        features: Callable[[str], Mapping[str, Any]] | None = None,
    ) -> None:
        self.config = cfg or config()
        self.faults = FaultLog()
        self.events: list[AnalyticsEvent] = []
        self.logic = logic or Logic()
        self.bindings = Bindings()
        self.runtime = AnalyticsRuntime(
            self.config, faults=self.faults, report=self.events.append, features=features, wall=lambda: NOW
        )
        self.pipeline = CapabilityPipeline(
            self.config,
            self.logic,
            pre_gate=self.runtime.pre_gate,
            post_gate=self.runtime.post_gate,
            envelope=self.runtime.envelope,
            bindings=self.bindings,
            failure_policy=self.runtime.failure_policy,
            authority=Authority(),
            faults=self.faults,
            wall=lambda: NOW,
        )

    def feed(self, *documents: Mapping[str, Any]) -> Outcome:
        outcome = Outcome.QUIET
        for document in documents:
            outcome = asyncio.run(self.pipeline.on_input(Inbound(INPUT, document))).outcome
        return outcome

    def insights(self) -> list[Mapping[str, Any]]:
        return [d for _, d in self.bindings.published]

    def situations(self) -> list[tuple[str, str]]:
        return [(e.reason_code, e.response) for e in self.events]


# Input quality ([FW] 5.2.1)


@pytest.mark.property
@given(
    windows=st.lists(
        st.tuples(
            st.integers(1, 6), st.integers(0, 6), st.floats(0, 5), st.sets(st.sampled_from(["gap", "late"]))
        ),
        min_size=1,
        max_size=6,
    )
)
@settings(max_examples=200)
def test_fw_5_2_1_input_quality_is_computed_from_the_envelopes_consumed(
    windows: list[tuple[int, int, float, set[str]]],
) -> None:
    messages = [
        Observation.model_validate(
            observation(f"link-{i:04d}", in_scope=n, observed=min(k, n), age=age, flags=sorted(flags))
        )
        for i, (n, k, age, flags) in enumerate(windows)
    ]
    quality = input_quality(messages, min_coverage=0.6, max_staleness_s=2.0, now=NOW)
    coverage = min(min(k, n) / n for n, k, _, _ in windows)
    staleness = max((NOW - m.envelope.times.event).total_seconds() for m in messages)
    assert quality.min_coverage == coverage and quality.max_staleness_s == staleness
    assert quality.thin == (coverage < 0.6) and quality.stale == (staleness > 2.0)
    assert quality.degraded == (coverage < 0.6 or staleness > 2.0 or any("gap" in f for *_, f in windows))
    assert set(quality.contributing) == {m.envelope.id for m in messages}


def test_the_published_insight_carries_the_quality_of_the_inputs_supplied() -> None:
    engine = Engine()
    assert (
        engine.feed(observation("link-0041", observed=2), observation("link-0042", age=1.0))
        == Outcome.PUBLISHED
    )
    last = engine.insights()[-2:]
    for insight in last:
        quality = insight["envelope"]["inputQuality"]
        assert quality["minCoverage"] == pytest.approx(2 / 3) and quality["maxStalenessS"] == 1.0
        assert sorted(quality["contributing"]) == sorted(
            o.envelope.id for o in engine.logic.requests[-1].observations
        )
        assert quality["degraded"] is False


def test_the_logic_may_name_the_inputs_it_used_within_what_was_supplied() -> None:
    def answer(request: logic_pb2.AnalyzeRequest) -> logic_pb2.AnalyzeResponse:
        first = request.observations[0].envelope.id
        return logic_pb2.AnalyzeResponse(
            insights=[produced("link-0041", used=[first]), produced("link-0042", used=["obs-elsewhere"])]
        )

    engine = Engine(logic=Logic(answer))
    engine.feed(observation("link-0041", age=0.2), observation("link-0042", age=1.5))
    first, second = engine.insights()[-2:]
    assert first["envelope"]["inputQuality"]["contributing"] == [
        engine.logic.requests[-1].observations[0].envelope.id
    ]
    assert len(second["envelope"]["inputQuality"]["contributing"]) == 2


def test_an_observation_of_a_newer_scope_view_supersedes_the_older_views() -> None:
    engine = Engine()
    engine.feed(observation("link-0057", view=36), observation("link-0041", view=37))
    assert [o.object for o in engine.logic.requests[-1].observations] == ["link-0041"]


# The declared responses ([FW] 5.6)


def test_thin_input_stops_the_call_and_reports_no_insight() -> None:
    engine = Engine()
    assert engine.feed(observation(observed=1)) == Outcome.REFUSED
    assert engine.logic.requests == [] and engine.insights() == []
    assert engine.situations() == [("AE-THIN-INPUT", "noInsight")]


@pytest.mark.parametrize(
    ("policy", "outcome", "confidence", "fallback"),
    [
        ({"staleInput": "noInsight"}, Outcome.REFUSED, None, None),
        ({"staleInput": "lowerConfidence", "confidenceFactor": 0.5}, Outcome.PUBLISHED, 0.41, False),
        ({"staleInput": "fallback"}, Outcome.PUBLISHED, 0.82, True),
    ],
)
def test_stale_input(
    policy: dict[str, Any], outcome: Outcome, confidence: float | None, fallback: bool | None
) -> None:
    engine = Engine(config(policy))
    assert engine.feed(observation(age=3.0)) == outcome
    assert engine.situations()[0][0] == "AE-STALE-INPUT"
    if outcome == Outcome.PUBLISHED:
        (insight,) = engine.insights()
        assert insight["confidence"] == pytest.approx(confidence)
        assert (
            insight["envelope"]["fallback"] is fallback and engine.logic.requests[-1].use_fallback is fallback
        )
        assert ("model" in insight["envelope"]) is not fallback
        assert insight["envelope"]["inputQuality"]["degraded"] is True


def test_outside_validity_flagged_or_withheld() -> None:
    flagged = Engine()
    flagged.feed(observation("link-0041", value=-41.7), observation("link-0042", value=-80.0))
    assert {i["subject"]: i["envelope"]["validity"] for i in flagged.insights()[-2:]} == {
        "link-0041": "inside",
        "link-0042": "outside",
    }
    withheld = Engine(config({"outsideValidity": "noInsight"}))
    withheld.feed(observation("link-0041", value=-41.7), observation("link-0042", value=-80.0))
    assert [i["subject"] for i in withheld.insights()[-1:]] == ["link-0041"]
    assert ("AE-VALIDITY", "noInsight") in withheld.situations()
    alone = Engine(config({"outsideValidity": "noInsight"}))
    assert alone.feed(observation("link-0042", value=-80.0)) == Outcome.REFUSED and alone.logic.requests == []


def test_a_condition_without_its_values_does_not_hold() -> None:
    rain = {"all": [{"feature": "rain-rate-mm-h", "lt": 80}]}
    data = copy.deepcopy(BASE)
    data["analytics"]["models"][0]["validity"] = rain
    cfg = RuntimeConfig.model_validate(data)
    unknown = Engine(cfg)
    unknown.feed(observation())
    assert unknown.insights()[0]["envelope"]["validity"] == "outside"
    known = Engine(cfg, features=lambda subject: {"rain-rate-mm-h": 12.0})
    known.feed(observation())
    assert known.insights()[0]["envelope"]["validity"] == "inside"


@pytest.mark.parametrize(
    ("response", "outcome", "fallback", "version"),
    [
        ("noInsight", Outcome.REFUSED, None, None),
        ("fallback", Outcome.PUBLISHED, True, None),
        ("previousModel", Outcome.PUBLISHED, False, "6"),
    ],
)
def test_an_unavailable_model(
    response: str, outcome: Outcome, fallback: bool | None, version: str | None
) -> None:
    engine = Engine(config({"modelUnavailable": response}))
    engine.runtime.health = ModelHealth(available=False, drifted=False)
    assert engine.feed(observation()) == outcome
    assert engine.situations() == [("AE-MODEL-UNAVAILABLE", response)]
    if outcome == Outcome.PUBLISHED:
        envelope = engine.insights()[0]["envelope"]
        assert envelope["fallback"] is fallback
        assert envelope.get("model", {}).get("version") == version


@pytest.mark.parametrize(
    ("response", "outcome", "fallback"),
    [
        ("signal", Outcome.PUBLISHED, False),
        ("signalAndFallback", Outcome.PUBLISHED, True),
        ("signalAndWithdraw", Outcome.REFUSED, None),
    ],
)
def test_drift_is_signalled_with_the_declared_response(
    response: str, outcome: Outcome, fallback: bool | None
) -> None:
    engine = Engine(config({"drift": response}))
    engine.runtime.health = ModelHealth(available=True, drifted=True)
    assert engine.feed(observation()) == outcome
    assert engine.situations()[0] == ("AE-DRIFT", response)
    if outcome == Outcome.PUBLISHED:
        assert engine.insights()[0]["envelope"]["fallback"] is fallback


RESPONSES = st.fixed_dictionaries(
    {
        "staleInput": st.sampled_from(["noInsight", "lowerConfidence", "fallback"]),
        "outsideValidity": st.sampled_from(["noInsight", "publishFlagged"]),
        "modelUnavailable": st.sampled_from(["noInsight", "fallback", "previousModel"]),
        "drift": st.sampled_from(["signal", "signalAndFallback", "signalAndWithdraw"]),
    }
)


def expected(policy: Mapping[str, str], stale: bool, unavailable: bool, drifted: bool, outside: bool) -> Any:
    """The decision table of guide Section 6.7, taken in the order model, drift, staleness, validity."""
    fallback, factor, version = False, None, "7"
    if unavailable:
        if policy["modelUnavailable"] == "noInsight":
            return "AE-MODEL-UNAVAILABLE"
        fallback = policy["modelUnavailable"] == "fallback"
        version = "6" if policy["modelUnavailable"] == "previousModel" else version
    if drifted:
        if policy["drift"] == "signalAndWithdraw":
            return "AE-DRIFT"
        fallback = fallback or policy["drift"] == "signalAndFallback"
    if stale:
        if policy["staleInput"] == "noInsight":
            return "AE-STALE-INPUT"
        fallback = fallback or policy["staleInput"] == "fallback"
        factor = 0.5 if policy["staleInput"] == "lowerConfidence" else None
    if outside and policy["outsideValidity"] == "noInsight":
        return "AE-VALIDITY"
    return fallback, factor, None if fallback else version, "outside" if outside else "inside"


@pytest.mark.property
@given(
    policy=RESPONSES,
    stale=st.booleans(),
    unavailable=st.booleans(),
    drifted=st.booleans(),
    outside=st.booleans(),
)
@settings(max_examples=200, deadline=None)
def test_fw_5_6_each_declared_response_applies(
    policy: dict[str, str], stale: bool, unavailable: bool, drifted: bool, outside: bool
) -> None:
    engine = Engine(config({**policy, "confidenceFactor": 0.5}))
    engine.runtime.health = ModelHealth(available=not unavailable, drifted=drifted)
    outcome = engine.feed(observation(age=3.0 if stale else 0.5, value=-80.0 if outside else -41.7))
    want = expected(policy, stale, unavailable, drifted, outside)
    if isinstance(want, str):
        assert outcome == Outcome.REFUSED and engine.insights() == [] and engine.logic.requests == []
        assert engine.events[-1].reason_code == want and engine.events[-1].response == "noInsight"
        return
    fallback, factor, version, validity = want
    (insight,) = engine.insights()
    envelope = insight["envelope"]
    assert engine.logic.requests[-1].use_fallback is fallback and envelope["fallback"] is fallback
    assert envelope.get("model", {}).get("version") == version and envelope["validity"] == validity
    assert insight["confidence"] == pytest.approx(0.82 * (factor or 1.0))


# The post-gate and the envelope


def test_an_undeclared_insight_type_is_dropped_and_counted() -> None:
    engine = Engine(logic=Logic(lambda r: logic_pb2.AnalyzeResponse(insights=[produced(kind="remedy")])))
    assert engine.feed(observation()) == Outcome.QUIET
    assert engine.faults.count(FaultKind.AE_UNDECLARED_TYPE) == 1
    assert CONFORMANCE_FAULTS[FaultKind.AE_UNDECLARED_TYPE] == "undeclaredInsightType"


def test_a_payload_outside_its_schema_or_a_confidence_outside_one_is_refused() -> None:
    bad = [produced(payload={"p_outage_15min": 2.0, "horizon": "PT15M"}), produced(confidence=1.5)]
    engine = Engine(logic=Logic(lambda r: logic_pb2.AnalyzeResponse(insights=bad)))
    assert engine.feed(observation()) == Outcome.QUIET
    assert engine.faults.count(FaultKind.POST_CONTRACT) == 2


def test_the_insight_type_may_be_named_by_its_catalog_reference() -> None:
    ref = "catalog://transport/insight/link-fade-forecast@1.3.0"
    engine = Engine(logic=Logic(lambda r: logic_pb2.AnalyzeResponse(insights=[produced(kind=ref)])))
    engine.feed(observation())
    assert engine.insights()[0]["type"] == "forecast"


def test_the_envelope_is_the_platforms() -> None:
    engine = Engine()
    engine.feed(observation())
    (insight,) = engine.insights()
    envelope = insight["envelope"]
    assert envelope["contract"] == "catalog://transport/contract/link-forecast@1.3.0"
    assert envelope["producer"] == "tx-1/example.link-assurance/0042-88e3ed9f" and envelope["generation"] == 4
    assert envelope["times"] == {"event": iso(NOW - timedelta(seconds=0.5)), "produced": iso(NOW)}
    assert envelope["model"] == {
        "hook": "link-fade-forecaster",
        "version": "7",
        "digest": "sha256:9b1ec76c91a3cfea2ad8b620dee021c7576a7df723dcfaaeb3756a9d0c0d47e8",
    }
    assert envelope["featureSet"] == {"service": "link-fade-v3", "version": 3}
    assert (
        envelope["inferenceLatencyMs"] == 38
        and envelope["validity"] == "inside"
        and envelope["fallback"] is False
    )
    assert envelope["id"].startswith("ins-")


# The configuration


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda d: d["analytics"].update(fallbackDeclared=False), "declares none"),
        (lambda d: d["analytics"]["policy"].update(staleInput="lowerConfidence"), "confidenceFactor"),
        (lambda d: d["analytics"]["policy"].update(modelUnavailable="previousModel"), "previous version"),
        (
            lambda d: d["analytics"]["models"].append(copy.deepcopy(d["analytics"]["models"][0])),
            "one model hook",
        ),
        (lambda d: d.update(capability="de"), "analytics settings"),
    ],
)
def test_a_configuration_whose_response_has_nothing_to_run_on_is_refused(
    change: Callable[[dict[str, Any]], None], message: str
) -> None:
    data = copy.deepcopy(BASE)
    change(data)
    with pytest.raises(ConfigurationError, match=message):
        check_settings(RuntimeConfig.model_validate(data))


def test_the_example_configuration_runs() -> None:
    settings_ = check_settings(RuntimeConfig.model_validate(BASE))
    assert settings_.policy.model_unavailable == "fallback" and settings_.fallback_declared


def test_the_codes_of_the_situations_are_catalog_entries_in_the_category_runtime() -> None:
    from u6g.ae import REASON_CODES
    from u6g_catalog.build import build_index, load

    index = build_index(load(ROOT / "catalog"))
    for code in [*REASON_CODES.values(), "AE-UNDECLARED-TYPE"]:
        assert index["entries"][index["reasonCodes"][code]]["entry"]["category"] == "runtime"
