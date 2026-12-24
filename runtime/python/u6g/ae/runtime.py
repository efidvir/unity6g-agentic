"""The Analytics Engine runtime (guide Chapter 6): what the platform does around Analyze.

- The input set holds the latest observation of each object and metric, and the latest insight of each
  subject and type a delegated provider sends; an observation of a newer scope view supersedes those of the
  older views.
- Input quality is computed from the envelopes of the input set (Section 6.2). Thin input stops the call.
- The five declared responses of Section 6.7 decide the call: stale input, thin input, outside validity, an
  unavailable model and drift. Only the runtime selects the fallback, by the flag of the request, and stamps
  it on every insight produced under it.
- The validity conditions of the model are evaluated before inference for every subject of the input set,
  with the condition evaluator of work item 0.3, from the values of the observations, the features and the
  descriptor's parameters. A condition whose values are not known does not hold: the subject is outside.
- The post-gate accepts the declared insight types alone, validates each payload against its schema, keeps
  the subset of inputs the logic names where it lies within what was supplied, and applies the confidence
  rule of stale input.
- The envelope carries the contract, the times, the model, the feature set, the input quality, the validity
  state, the fallback flag and the time spent in the model; the logic writes none of them.

A response that reports that no insight is available publishes nothing and reports the situation with its
reason code; the consumer's runtime finds the insight unavailable from its freshness.

At the activation gate the Analytics Engine runs the model check (specification Section 15.4, item 2): the
build Describe reports against the descriptor's pins, each model the logic loads by its digest, each model an
endpoint serves by the digest the model gateway reports, and the feature set by the version the feature
gateway reports."""

from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Protocol

import jsonschema
from google.protobuf import json_format
from google.protobuf.message import Message

from u6g.ae.quality import InputQuality, input_quality
from u6g.cond import holds
from u6g.contracts import Insight, Observation, to_message
from u6g.generated.common.defs_schema import ModelEndpoint, ModelServing
from u6g.generated.runtime.runtime_config_schema import Analytics, ModelPin, RuntimeConfig
from u6g.logic.v1 import logic_pb2
from u6g.names import CATALOG_SCHEME, bare_ref, catalog_identity
from u6g.runtime.config import duration_seconds
from u6g.runtime.faults import Fault, FaultKind, FaultLog
from u6g.runtime.gate import Ask, Found, GateChecks, model_check
from u6g.runtime.logic import Logic
from u6g.runtime.pipeline import Admitted, GateDecision, Output, StampContext, parameters_struct


class AnalyticsSituation(StrEnum):
    """The situations of the failure policy of an Analytics Engine (guide Section 6.7)."""

    THIN_INPUT = "thinInput"
    STALE_INPUT = "staleInput"
    OUTSIDE_VALIDITY = "outsideValidity"
    MODEL_UNAVAILABLE = "modelUnavailable"
    DRIFT = "drift"


REASON_CODES: dict[str, str] = {
    AnalyticsSituation.THIN_INPUT: "AE-THIN-INPUT",
    AnalyticsSituation.STALE_INPUT: "AE-STALE-INPUT",
    AnalyticsSituation.OUTSIDE_VALIDITY: "AE-VALIDITY",
    AnalyticsSituation.MODEL_UNAVAILABLE: "AE-MODEL-UNAVAILABLE",
    AnalyticsSituation.DRIFT: "AE-DRIFT",
}
"""The reason code each situation is reported with."""


class ConfigurationError(ValueError):
    """The runtime configuration cannot run an Analytics Engine; the runtime does not start."""


@dataclass(frozen=True)
class AnalyticsEvent:
    """A situation of the failure policy, with the response the runtime took."""

    situation: str
    reason_code: str
    response: str
    detail: str = ""


@dataclass(frozen=True)
class ModelHealth:
    """The health of the pinned model as the model gateway and the drift monitor report it."""

    available: bool
    drifted: bool


FeatureSource = Callable[[str], Mapping[str, Any]]
"""The feature values of a subject, from the feature gateway (guide Section 6.4)."""


class GatewayUnavailable(Exception):
    """A model or feature gateway that could not answer, with what it met."""


class ModelGateway(Protocol):
    """What the runtime's model gateway and feature gateway confirm at the activation gate: the digest of the
    model the endpoint of a hook serves, and the version of a feature set the feature service serves; None
    where they serve none, GatewayUnavailable where they cannot answer."""

    async def model(self, hook: str) -> str | None: ...

    async def feature_set(self, service: str) -> int | None: ...


EMBEDDED = "embedded"
"""The serving of a model the logic loads itself, with no endpoint."""


def endpoints_of(
    pins: Sequence[ModelPin], serving: ModelServing | None
) -> tuple[dict[str, ModelEndpoint], list[str]]:
    """The instance's own endpoint of each hook served outside the logic, and the problems of those without
    one or with one of another model or digest than the hook pins ([FW] 3.5.15, 3.5.20)."""
    endpoints = {str(e.hook): e for e in serving.endpoints} if serving is not None else {}
    found: dict[str, ModelEndpoint] = {}
    problems = []
    for pin in pins:
        if str(pin.serving) == EMBEDDED:
            continue
        if serving is None:
            problems.append(
                f"the model {pin.hook} is served outside the logic, and no model serving is given"
            )
            continue
        endpoint = endpoints.get(str(pin.hook))
        if endpoint is None:
            problems.append(
                f"the model serving has no endpoint of the hook {pin.hook}, which pins {pin.model}"
            )
        elif (str(endpoint.model), str(endpoint.digest)) != (str(pin.model), str(pin.digest)):
            problems.append(
                f"the endpoint of the hook {pin.hook} serves {endpoint.model} at {endpoint.digest}, where "
                f"the hook pins {pin.model} at {pin.digest}"
            )
        else:
            found[str(pin.hook)] = endpoint
    return found, problems


def check_settings(config: RuntimeConfig) -> Analytics:
    """The settings of an Analytics Engine, refused where a response has nothing to run on."""
    settings = config.analytics
    if config.capability != "ae" or settings is None:
        raise ConfigurationError("an Analytics Engine runs with the analytics settings of its configuration")
    policy = settings.policy
    runs_fallback = (
        "fallback" in (policy.stale_input, policy.model_unavailable) or policy.drift == "signalAndFallback"
    )
    problems = []
    if runs_fallback and not settings.fallback_declared:
        problems.append("a response runs the fallback, and the descriptor declares none")
    if policy.stale_input == "lowerConfidence" and policy.confidence_factor is None:
        problems.append("lowerConfidence needs its confidenceFactor")
    models = settings.models or []
    if policy.model_unavailable == "previousModel" and not all(m.previous is not None for m in models):
        problems.append("previousModel needs the previous version of every model hook")
    if len(models) > 1:
        problems.append(
            "one model hook per Analytics Engine: an insight does not name the hook that produced it"
        )
    if settings.feature_set is not None and settings.feature_store is None:
        problems.append(
            f"the feature set {settings.feature_set.service} needs the feature store it is read from"
        )
    problems += endpoints_of(models, settings.model_serving)[1]
    if problems:
        raise ConfigurationError("; ".join(problems))
    return settings


def metric_name(ref: str) -> str:
    """The name a condition gives a metric: the last part of its catalog identity."""
    return catalog_identity(ref).rsplit("/", 1)[-1]


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


@dataclass
class _Cycle:
    supplied: dict[str, Observation | Insight]
    quality: InputQuality
    validity: dict[str, str]
    fallback: bool
    factor: float | None
    model: dict[str, str] | None
    event: datetime
    model_ms: float | None = None
    outputs: dict[int, tuple[str, str, InputQuality]] = field(default_factory=dict)


class AnalyticsRuntime:
    """The pre-gate, post-gate, envelope fields and failure behavior of an Analytics Engine, for the
    capability pipeline of work item 1.1 (pre_gate, post_gate, envelope, failure_policy)."""

    KEEP = 256
    """The cycles whose assessment is kept between the pre-gate and egress."""

    def __init__(
        self,
        config: RuntimeConfig,
        *,
        faults: FaultLog,
        report: Callable[[AnalyticsEvent], None],
        features: FeatureSource | None = None,
        health: ModelHealth = ModelHealth(available=True, drifted=False),
        gateway: ModelGateway | None = None,
        wall: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.settings = check_settings(config)
        self.health = health
        self._gateway = gateway
        self._config = config
        self._policy = self.settings.policy
        self._max_staleness = duration_seconds(str(self._policy.max_input_staleness))
        self._types = {t.type: t for t in self.settings.insight_types}
        self._by_ref = {catalog_identity(t.insight_type): t.type for t in self.settings.insight_types}
        self._schemas = {
            t.type: jsonschema.Draft202012Validator(t.payload) for t in self.settings.insight_types
        }
        self._model: ModelPin | None = self.settings.models[0] if self.settings.models else None
        self._parameters = {("param", k): v for k, v in config.descriptor.parameters.items()}
        self._faults = faults
        self._report = report
        self._features = features
        self._wall = wall
        self._inputs: dict[tuple[str, str, str], Observation | Insight] = {}
        self._cycles: OrderedDict[int, _Cycle] = OrderedDict()
        self.pre_gate = _PreGate(self)
        self.post_gate = _PostGate(self)
        self.envelope = _Envelope(self)
        self.failure_policy = _Failures(self)

    # The pre-gate

    def admit(self, admitted: Admitted) -> GateDecision:
        self._remember(admitted.message)
        now = self._wall()
        supplied = dict(sorted((m.envelope.id, m) for m in self._inputs.values()))
        quality = input_quality(
            supplied.values(),
            min_coverage=self._policy.min_input_coverage,
            max_staleness_s=self._max_staleness,
            now=now,
        )
        if quality.thin:
            return GateDecision.refuse(AnalyticsSituation.THIN_INPUT)
        fallback, factor = False, None
        model = self._pinned(self._model)
        if not self.health.available:
            unavailable = self._policy.model_unavailable
            if unavailable == "noInsight":
                return GateDecision.refuse(AnalyticsSituation.MODEL_UNAVAILABLE)
            fallback = unavailable == "fallback"
            previous = self._model.previous if self._model is not None else None
            if unavailable == "previousModel" and self._model is not None and previous is not None:
                model = {"hook": self._model.hook, "version": previous.version, "digest": previous.digest}
            self._event(AnalyticsSituation.MODEL_UNAVAILABLE, unavailable)
        if self.health.drifted:
            self._event(AnalyticsSituation.DRIFT, self._policy.drift)
            if self._policy.drift == "signalAndWithdraw":
                return GateDecision.refuse(AnalyticsSituation.DRIFT)
            fallback = fallback or self._policy.drift == "signalAndFallback"
        if quality.stale:
            stale = self._policy.stale_input
            if stale == "noInsight":
                return GateDecision.refuse(AnalyticsSituation.STALE_INPUT)
            fallback = fallback or stale == "fallback"
            factor = self._policy.confidence_factor if stale == "lowerConfidence" else None
            self._event(AnalyticsSituation.STALE_INPUT, stale, f"{quality.max_staleness_s:.3f} s")
        subjects = sorted({self._subject(m) for m in supplied.values()})
        validity = {s: self._validity(s, supplied.values()) for s in subjects}
        if self._policy.outside_validity == "noInsight" and "inside" not in validity.values():
            return GateDecision.refuse(AnalyticsSituation.OUTSIDE_VALIDITY)
        request = logic_pb2.AnalyzeRequest(use_fallback=fallback, parameters=parameters_struct(self._config))
        for message in supplied.values():
            target = request.observations if isinstance(message, Observation) else request.insights
            target.append(to_message(message))  # type: ignore[arg-type]
        event = max(m.envelope.times.event for m in supplied.values())
        model = None if fallback else model
        self._keep(admitted, _Cycle(supplied, quality, validity, fallback, factor, model, event))
        return GateDecision.call(request)

    # The post-gate

    def check(self, response: Message, admitted: Admitted) -> Sequence[Output]:
        cycle = self._cycles.get(id(admitted))
        if cycle is None or not isinstance(response, logic_pb2.AnalyzeResponse):
            return []
        if response.HasField("model_time"):
            cycle.model_ms = response.model_time.ToNanoseconds() / 1e6
        outputs = []
        for produced in response.insights:
            kind = self._types.get(produced.insight_type) and produced.insight_type
            kind = kind or self._by_ref.get(catalog_identity(produced.insight_type))
            binding = str(admitted.binding.binding)
            if kind is None:
                detail = f"undeclared insight type {produced.insight_type!r}"
                self._faults.record(Fault(FaultKind.AE_UNDECLARED_TYPE, binding, detail))
                continue
            payload = json_format.MessageToDict(produced.payload)
            errors = sorted(e.message for e in self._schemas[kind].iter_errors(payload))
            confidence = (
                produced.confidence * cycle.factor if cycle.factor is not None else produced.confidence
            )
            if errors or not 0.0 <= confidence <= 1.0:
                detail = "; ".join(errors) or f"confidence {confidence} outside [0, 1]"
                self._faults.record(Fault(FaultKind.POST_CONTRACT, binding, detail))
                continue
            validity = cycle.validity.get(produced.subject) or self._validity(
                produced.subject, cycle.supplied.values()
            )
            if validity == "outside" and self._policy.outside_validity == "noInsight":
                self._event(AnalyticsSituation.OUTSIDE_VALIDITY, "noInsight", produced.subject)
                continue
            used = set(produced.used_inputs)
            quality = cycle.quality
            if used and used <= set(cycle.supplied):
                quality = input_quality(
                    (cycle.supplied[i] for i in sorted(used)),
                    min_coverage=self._policy.min_input_coverage,
                    max_staleness_s=self._max_staleness,
                    now=self._wall(),
                )
            document = {
                "type": kind,
                "subject": produced.subject,
                "payload": payload,
                "confidence": confidence,
            }
            output = Output("insight", document)
            cycle.outputs[id(output)] = (kind, validity, quality)
            outputs.append(output)
        return outputs

    # The envelope

    def fields(self, output: Output, admitted: Admitted, context: StampContext) -> Mapping[str, Any]:
        cycle = self._cycles[id(admitted)]
        kind, validity, quality = cycle.outputs[id(output)]
        fields: dict[str, Any] = {
            "contract": CATALOG_SCHEME + bare_ref(self._types[kind].contract),
            "times": {"event": _iso(cycle.event), "produced": _iso(context.now)},
            "inputQuality": quality.to_json(),
            "validity": validity,
            "fallback": cycle.fallback,
        }
        if cycle.model is not None:
            fields["model"] = cycle.model
        if self.settings.feature_set is not None:
            fields["featureSet"] = self.settings.feature_set.model_dump(mode="json", by_alias=True)
        if cycle.model_ms is not None:
            fields["inferenceLatencyMs"] = cycle.model_ms
        return fields

    # Reports

    def report_no_insight(self, situation: str, cause: BaseException | None) -> None:
        reason = REASON_CODES.get(situation, situation)
        self._report(AnalyticsEvent(situation, reason, "noInsight", str(cause) if cause is not None else ""))

    def _event(self, situation: AnalyticsSituation, response: str, detail: str = "") -> None:
        self._report(AnalyticsEvent(situation, REASON_CODES[situation], response, detail))

    # The input set

    def _remember(self, message: Any) -> None:
        if isinstance(message, Observation):
            view = message.envelope.scope.view
            if view is not None:
                superseded = [
                    k
                    for k, m in self._inputs.items()
                    if isinstance(m, Observation)
                    and m.envelope.scope.view is not None
                    and m.envelope.scope.view < view
                ]
                for key in superseded:
                    del self._inputs[key]
            key = ("observation", message.object, catalog_identity(message.metric))
        elif isinstance(message, Insight):
            key = ("insight", message.subject, message.type)
        else:
            raise TypeError(
                f"an Analytics Engine consumes observations and insights, not {type(message).__name__}"
            )
        held = self._inputs.get(key)
        if held is None or held.envelope.times.event <= message.envelope.times.event:
            self._inputs[key] = message

    @staticmethod
    def _subject(message: Observation | Insight) -> str:
        return message.object if isinstance(message, Observation) else message.subject

    def _validity(self, subject: str, inputs: Any) -> str:
        if self._model is None or self._model.validity is None:
            return "inside"
        values: dict[tuple[str, str], Any] = dict(self._parameters)
        for message in inputs:
            if isinstance(message, Observation) and message.object == subject and message.value is not None:
                values[("metric", metric_name(message.metric))] = message.value
        if self._features is not None:
            values.update({("feature", k): v for k, v in self._features(subject).items()})
        return "inside" if holds(self._model.validity, values) else "outside"

    @staticmethod
    def _pinned(model: ModelPin | None) -> dict[str, str] | None:
        if model is None:
            return None
        return {"hook": model.hook, "version": model.version, "digest": model.digest}

    def _keep(self, admitted: Admitted, cycle: _Cycle) -> None:
        self._cycles[id(admitted)] = cycle
        while len(self._cycles) > self.KEEP:
            self._cycles.popitem(last=False)

    # The activation gate (Section 15.4)

    async def models_of(self, answer: logic_pb2.DescribeResponse) -> list[str]:
        """The models and the feature set against the descriptor's pins: a model the logic loads by the
        digest Describe reports, one an endpoint serves by the digest the model gateway reports, the feature
        set by the version the feature gateway reports. A model the logic loads and the descriptor does not
        pin is a difference too."""
        loaded = {m.hook: m.digest for m in answer.models}
        pinned = {m.hook: str(m.digest) for m in self.settings.models or []}
        problems = [
            f"the logic loaded the model {hook}, which the descriptor does not pin"
            for hook in loaded
            if hook not in pinned
        ]
        for hook, digest in pinned.items():
            if hook in loaded:
                if loaded[hook] != digest:
                    problems.append(
                        f"the logic loaded {loaded[hook]} for the model {hook}, the descriptor pins {digest}"
                    )
                continue
            if self._gateway is None:
                problems.append(f"the logic loads no model {hook}, and no model gateway serves one")
                continue
            try:
                served = await self._gateway.model(hook)
            except GatewayUnavailable as err:
                problems.append(f"the model gateway could not answer for {hook}: {err}")
                continue
            if served != digest:
                found = served or "no model"
                problems.append(f"the model gateway serves {found} for {hook}, the descriptor pins {digest}")
        feature = self.settings.feature_set
        if feature is not None:
            if self._gateway is None:
                problems.append(f"no feature gateway serves the feature set {feature.service}")
            else:
                try:
                    version = await self._gateway.feature_set(str(feature.service))
                except GatewayUnavailable as err:
                    problems.append(
                        f"the feature gateway could not read the feature set {feature.service}: {err}"
                    )
                    return problems
                if version != feature.version:
                    found = "no version" if version is None else f"version {version}"
                    problems.append(
                        f"the feature gateway serves {found} of {feature.service}, the descriptor pins "
                        f"version {feature.version}"
                    )
        return problems

    def gate_checks(self, logic: Logic) -> GateChecks:
        """The checks of the activation gate the Analytics Engine runs, over the logic the pipeline calls."""

        async def model(ask: Ask) -> Found:
            return await model_check(logic, self._config, ask, self._faults, self.models_of)

        instance, generation = str(self._config.instance), int(self._config.generation)
        return GateChecks("ae", instance, generation, {"model": model}, wall=self._wall)


class _PreGate:
    def __init__(self, runtime: AnalyticsRuntime) -> None:
        self._runtime = runtime

    def evaluate(self, admitted: Admitted, authority: Any) -> GateDecision:
        return self._runtime.admit(admitted)


class _PostGate:
    def __init__(self, runtime: AnalyticsRuntime) -> None:
        self._runtime = runtime

    def evaluate(self, response: Message, admitted: Admitted, authority: Any) -> Sequence[Output]:
        return self._runtime.check(response, admitted)


class _Envelope:
    def __init__(self, runtime: AnalyticsRuntime) -> None:
        self._runtime = runtime

    def fields(self, output: Output, admitted: Admitted, context: StampContext) -> Mapping[str, Any]:
        return self._runtime.fields(output, admitted, context)


class _Failures:
    def __init__(self, runtime: AnalyticsRuntime) -> None:
        self._runtime = runtime

    async def apply(self, situation: str, admitted: Admitted, cause: BaseException | None) -> None:
        self._runtime.report_no_insight(situation, cause)


__all__ = [
    "REASON_CODES",
    "AnalyticsEvent",
    "AnalyticsRuntime",
    "AnalyticsSituation",
    "ConfigurationError",
    "FeatureSource",
    "GatewayUnavailable",
    "ModelGateway",
    "ModelHealth",
    "check_settings",
    "metric_name",
]
