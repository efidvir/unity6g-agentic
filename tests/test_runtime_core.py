"""Work item 1.1: the runtime core. The five stages around the logic, the deadline, the generation fence,
the refusal of the platform's fields, and the Describe check of the activation gate, over the logic service
on a real Unix domain socket as well as in process.

A Decision Engine is the capability under test, with the runtime configuration and the envelopes of the
guide's examples; its two gates and its envelope fields are minimal stand-ins for those of work item 1.6."""

import asyncio
import copy
import json
import tempfile
import time
from collections.abc import Mapping, Sequence
from datetime import timedelta
from pathlib import Path
from typing import Any

import grpc
import grpc.aio
import pytest
import yaml
from google.protobuf import json_format
from google.protobuf.message import Message
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from u6g.contracts import Intent, platform_fields
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.logic.v1 import logic_pb2, logic_pb2_grpc
from u6g.runtime import (
    CONFORMANCE_FAULTS,
    Admitted,
    BindingRecords,
    CapabilityPipeline,
    DeadlineExceeded,
    FaultKind,
    GateDecision,
    Inbound,
    LogicClient,
    LogicError,
    Outcome,
    Output,
    Situation,
    StampContext,
    canonical_digest,
    check_build,
    duration_seconds,
    parameters_struct,
)
from u6g_catalog.build import build_index, category_of, load

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples" / "contracts"
CONFIG = RuntimeConfig.model_validate(
    yaml.safe_load((EXAMPLES / "runtime" / "runtime-config.de.yaml").read_text())
)
INSIGHT: dict[str, Any] = json.loads((EXAMPLES / "envelope" / "insight.json").read_text())
INTENT: dict[str, Any] = json.loads((EXAMPLES / "envelope" / "intent.json").read_text())
INPUT = "b-0042-88e3ed9f-ae-de"
OUTPUT = "b-0042-88e3ed9f-de-act"
DEADLINE = "PT0.05S"


def config(deadline: str = DEADLINE) -> RuntimeConfig:
    return CONFIG.model_copy(update={"deadline": deadline})


def proposal() -> logic_pb2.ProposedIntent:
    """The proposal behind the example intent, as a Decision Engine's logic returns it."""
    p = logic_pb2.ProposedIntent(
        action_type=INTENT["actionType"],
        targets=INTENT["targets"],
        urgency=INTENT["envelope"]["urgency"],
        confidence=0.82,
        rationale=logic_pb2.Rationale(**_snake(INTENT["envelope"]["rationale"])),
    )
    p.parameters.update(INTENT["parameters"])
    p.validity.FromTimedelta(timedelta(seconds=60))
    return p


def _snake(rationale: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "insights": rationale["insights"],
        "objectives": rationale["objectives"],
        "constraints": rationale["constraints"],
        "reason_code": rationale["reasonCode"],
    }


# Stand-ins for what each capability plugs in


class FakeLogic:
    def __init__(self, delay: float = 0.0, error: Exception | None = None, proposals: int = 1) -> None:
        self.delay, self.error, self.proposals = delay, error, proposals
        self.requests: list[Message] = []

    async def invoke(self, capability: str, request: Message, deadline: float) -> Message:
        assert capability == "de"
        self.requests.append(request)
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.error is not None:
            raise self.error
        return logic_pb2.DecideResponse(proposals=[proposal() for _ in range(self.proposals)])

    async def describe(self, deadline: float) -> logic_pb2.DescribeResponse:
        return logic_pb2.DescribeResponse()


class PreGate:
    def __init__(self, decision: GateDecision | None = None) -> None:
        self.decision = decision

    def evaluate(self, admitted: Admitted, authority: Any) -> GateDecision:
        if self.decision is not None:
            return self.decision
        return GateDecision.call(logic_pb2.DecideRequest(parameters=parameters_struct(CONFIG)))


class PostGate:
    """Each proposal becomes an intent output: the content the logic is responsible for."""

    def __init__(self, extra: Mapping[str, Any] | None = None, flow: str = "intent") -> None:
        self.extra, self.flow = extra or {}, flow

    def evaluate(self, response: Message, admitted: Admitted, authority: Any) -> Sequence[Output]:
        assert isinstance(response, logic_pb2.DecideResponse)
        outputs = []
        for p in response.proposals:
            body = json_format.MessageToDict(p.parameters)
            document: dict[str, Any] = {
                "actionType": p.action_type,
                "targets": list(p.targets),
                "parameters": body,
                "candidates": [],
                "envelope": {
                    "urgency": p.urgency,
                    "confidence": round(p.confidence, 6),
                    "rationale": INTENT["envelope"]["rationale"],
                },
            }
            _merge(document, self.extra)
            outputs.append(Output(self.flow, document))
        return outputs


def _merge(into: dict[str, Any], extra: Mapping[str, Any]) -> None:
    for key, value in extra.items():
        if isinstance(value, Mapping) and isinstance(into.get(key), dict):
            _merge(into[key], value)
        else:
            into[key] = copy.deepcopy(value)


class EnvelopeFields:
    def __init__(self, contract: str = INTENT["envelope"]["contract"]) -> None:
        self.contract = contract

    def fields(self, output: Output, admitted: Admitted, context: StampContext) -> Mapping[str, Any]:
        formed = context.now
        return {
            "contract": self.contract,
            "formed": formed.isoformat().replace("+00:00", "Z"),
            "validUntil": (formed + timedelta(seconds=60)).isoformat().replace("+00:00", "Z"),
            "traceparent": context.traceparent,
        }


class Bindings:
    def __init__(self) -> None:
        self.published: list[tuple[str, Mapping[str, Any]]] = []

    async def publish(self, binding: str, document: Mapping[str, Any]) -> None:
        self.published.append((binding, document))


class Policy:
    def __init__(self) -> None:
        self.applied: list[str] = []

    async def apply(self, situation: str, admitted: Admitted, cause: BaseException | None) -> None:
        self.applied.append(situation)


class Authority:
    def snapshot(self) -> Any:
        return {"state": "full"}


def pipeline(
    logic: Any | None = None,
    *,
    pre: PreGate | None = None,
    post: PostGate | None = None,
    envelope: EnvelopeFields | None = None,
    deadline: str = DEADLINE,
    mediation: Any = None,
    records: BindingRecords | None = None,
) -> tuple[CapabilityPipeline, Bindings, Policy]:
    bindings, policy = Bindings(), Policy()
    p = CapabilityPipeline(
        config(deadline),
        logic if logic is not None else FakeLogic(),
        pre_gate=pre or PreGate(),
        post_gate=post or PostGate(),
        envelope=envelope or EnvelopeFields(),
        bindings=bindings,
        failure_policy=policy,
        authority=Authority(),
        mediation=mediation,
        records=records,
    )
    return p, bindings, policy


def run(coro: Any) -> Any:
    return asyncio.run(coro)


def insight(**envelope: Any) -> dict[str, Any]:
    document = copy.deepcopy(INSIGHT)
    document["envelope"].update(envelope)
    return document


# The five stages


def test_a_valid_insight_passes_the_five_stages_and_one_intent_is_published() -> None:
    logic = FakeLogic()
    p, bindings, policy = pipeline(logic)
    cycle = run(p.on_input(Inbound(INPUT, insight())))
    assert cycle.outcome is Outcome.PUBLISHED and cycle.faults == () and policy.applied == []
    [(binding, document)] = bindings.published
    assert binding == OUTPUT
    intent = Intent.model_validate(document)
    envelope = document["envelope"]
    assert envelope["id"].startswith("int-") and envelope["producer"] == str(CONFIG.instance)
    assert envelope["generation"] == CONFIG.generation
    assert intent.action_type == INTENT["actionType"]
    [request] = logic.requests
    assert isinstance(request, logic_pb2.DecideRequest)
    assert request.call.invocation_id == cycle.invocation and request.call.generation == CONFIG.generation
    assert request.call.traceparent == envelope["traceparent"]
    assert json_format.MessageToDict(request.parameters) == CONFIG.descriptor.parameters


def test_every_cycle_gets_its_own_identities() -> None:
    p, bindings, _ = pipeline()
    first = run(p.on_input(Inbound(INPUT, insight())))
    second = run(p.on_input(Inbound(INPUT, insight())))
    assert first.invocation != second.invocation
    assert bindings.published[0][1]["envelope"]["id"] != bindings.published[1][1]["envelope"]["id"]


def test_a_message_on_an_undeclared_binding_is_rejected_before_the_logic() -> None:
    logic = FakeLogic()
    p, bindings, _ = pipeline(logic)
    cycle = run(p.on_input(Inbound("b-0099-elsewhere", insight())))
    assert cycle.outcome is Outcome.REJECTED and logic.requests == [] and bindings.published == []
    assert p.faults.count(FaultKind.ING_ORIGIN, "b-0099-elsewhere") == 1


MANDATORY = [
    ("type",),
    ("subject",),
    ("payload",),
    ("envelope",),
    ("envelope", "producer"),
    ("envelope", "generation"),
    ("envelope", "contract"),
    ("envelope", "times"),
]


@pytest.mark.property
@settings(max_examples=40, deadline=None)
@given(path=st.sampled_from(MANDATORY))
def test_fw_3_3_4_a_message_missing_a_mandatory_structure_is_rejected_where_it_arrives(
    path: tuple[str, ...],
) -> None:
    """[FW] 3.3.4: a message missing a mandatory structure is rejected at the boundary where it arrives."""
    document = insight()
    node = document
    for key in path[:-1]:
        node = node[key]
    del node[path[-1]]
    logic = FakeLogic()
    p, bindings, _ = pipeline(logic)
    cycle = run(p.on_input(Inbound(INPUT, document)))
    assert cycle.outcome is Outcome.REJECTED and logic.requests == [] and bindings.published == []
    kind = FaultKind.ING_ENVELOPE if path[0] == "envelope" else FaultKind.ING_SCHEMA
    assert p.faults.count(kind, INPUT) == 1
    assert p.faults.count(FaultKind.ING_ENVELOPE) + p.faults.count(FaultKind.ING_SCHEMA) == 1


class Refreshes:
    """The agent host's records on GetBindings: the input's at the generation given, or no answer; slow by
    the delay given."""

    def __init__(self, generation: int | None, delay: float = 0.0) -> None:
        self.generation = generation
        self.delay = delay
        self.asked = 0

    async def __call__(self) -> Mapping[str, int] | None:
        self.asked += 1
        await asyncio.sleep(self.delay)
        return None if self.generation is None else {INPUT: self.generation}


@pytest.mark.property
@settings(max_examples=120, deadline=None)
@given(
    record=st.integers(1, 40),
    generation=st.integers(1, 40),
    refreshed=st.one_of(st.none(), st.integers(1, 40)),
)
def test_fw_3_11_a_message_is_fenced_by_its_binding_record_refreshed_before_a_newer_generation(
    record: int, generation: int, refreshed: int | None
) -> None:
    """[FW] 3.11, 3.3.4: a message of an older generation than its binding record is discarded and one of the
    generation it holds taken, neither asking anything; before one of a newer generation is taken the record
    is refreshed from the agent host, and the message is taken where the refreshed record holds its
    generation, discarded otherwise. The record moves only forward."""
    logic, refresh = FakeLogic(), Refreshes(refreshed)
    records = BindingRecords({INPUT: record}, refresh)
    p, bindings, _ = pipeline(logic, records=records)
    cycle = run(p.on_input(Inbound(INPUT, insight(generation=generation))))
    newer = generation > record
    held = max(record, refreshed) if newer and refreshed is not None else record
    assert refresh.asked == int(newer) and records.record(INPUT) == held
    if generation == held:
        assert cycle.outcome is Outcome.PUBLISHED and len(logic.requests) == 1
    else:
        assert cycle.outcome is Outcome.DISCARDED and logic.requests == [] and bindings.published == []
        assert p.faults.count(FaultKind.GEN_STALE, INPUT) == 1


def test_a_pipeline_without_the_process_s_records_fences_by_the_configuration_s_generation() -> None:
    """The records of a pipeline given none: each input at the configuration's generation, the instance's
    own, and no refresh, so that a newer generation is discarded as an older one is."""
    own = int(CONFIG.generation)
    outcomes = []
    for generation in (own - 1, own, own + 1):
        p, _, _ = pipeline()
        outcomes.append(run(p.on_input(Inbound(INPUT, insight(generation=generation)))).outcome)
    assert outcomes == [Outcome.DISCARDED, Outcome.PUBLISHED, Outcome.DISCARDED]
    assert p.records.record(INPUT) == own and p.records.record("b-unknown") is None


def test_messages_of_a_newer_generation_wait_for_one_refresh() -> None:
    """Two messages of a newer generation arriving while the records are refreshed share the refresh, and
    both are taken once it holds their generation; a refresh that fails leaves the record."""

    async def scenario() -> tuple[list[Outcome], int, int]:
        refresh = Refreshes(9, delay=0.05)
        logic = FakeLogic()
        p, _, _ = pipeline(logic, records=BindingRecords({INPUT: 4}, refresh))
        first = insight(generation=9, id="ins-1")
        second = insight(generation=9, id="ins-2")
        cycles = await asyncio.gather(p.on_input(Inbound(INPUT, first)), p.on_input(Inbound(INPUT, second)))
        return [c.outcome for c in cycles], refresh.asked, len(logic.requests)

    outcomes, asked, invoked = run(scenario())
    assert outcomes == [Outcome.PUBLISHED, Outcome.PUBLISHED] and asked == 1 and invoked == 2

    async def failing() -> None:
        raise OSError("the agent host is unreachable")

    records = BindingRecords({INPUT: 4}, failing)
    assert run(records.check(INPUT, 5)) == (
        "generation 5, newer than the binding record, which holds 4 once refreshed"
    )
    assert records.refreshes == 1 and records.record(INPUT) == 4


def test_the_binding_record_only_moves_forward() -> None:
    p, _, _ = pipeline()
    p.fence(INPUT, 6)
    p.fence(INPUT, 3)
    assert run(p.on_input(Inbound(INPUT, insight(generation=5)))).outcome is Outcome.DISCARDED


def test_a_refusing_pre_gate_applies_the_declared_behavior_and_leaves_the_logic_alone() -> None:
    logic = FakeLogic()
    p, bindings, policy = pipeline(logic, pre=PreGate(GateDecision.refuse("degradedEvidence")))
    cycle = run(p.on_input(Inbound(INPUT, insight())))
    assert cycle.outcome is Outcome.REFUSED and policy.applied == ["degradedEvidence"]
    assert logic.requests == [] and bindings.published == []


def test_a_held_input_invokes_nothing() -> None:
    logic = FakeLogic()
    p, _, policy = pipeline(logic, pre=PreGate(GateDecision.hold()))
    cycle = run(p.on_input(Inbound(INPUT, insight())))
    assert cycle.outcome is Outcome.HELD and policy.applied == [] and logic.requests == []


# The deadline


@pytest.mark.property
@settings(max_examples=5, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(overrun=st.floats(2.0, 20.0))
def test_fw_3_7_3_an_invocation_past_its_deadline_is_abandoned_and_is_an_error_of_the_logic(
    overrun: float,
) -> None:
    """[FW] 3.7.3: an invocation that exceeds its deadline is abandoned by the runtime and treated as an error
    of the logic; the Decision Engine emits no intent in that cycle."""
    deadline = duration_seconds(DEADLINE)
    p, bindings, policy = pipeline(FakeLogic(delay=deadline * overrun))
    started = time.perf_counter()
    cycle = run(p.on_input(Inbound(INPUT, insight())))
    elapsed = time.perf_counter() - started
    assert cycle.outcome is Outcome.FAILED and bindings.published == []
    assert policy.applied == [Situation.DEADLINE_EXCEEDED]
    assert p.faults.count(FaultKind.DEADLINE_OVERRUN, INPUT) == 1
    assert elapsed < deadline + 0.25


def test_repeated_overruns_ask_for_a_restart_of_the_logic() -> None:
    p, _, _ = pipeline(FakeLogic(delay=0.2))
    for _ in range(3):
        run(p.on_input(Inbound(INPUT, insight())))
    assert p.faults.count(FaultKind.DEADLINE_OVERRUN) == 3
    assert p.faults.count(FaultKind.LOGIC_RESTARTED) == 1


def test_an_answer_in_time_resets_the_count_of_overruns() -> None:
    logic = FakeLogic(delay=0.2)
    p, _, _ = pipeline(logic)
    for delay in (0.2, 0.2, 0.0, 0.2, 0.2):
        logic.delay = delay
        run(p.on_input(Inbound(INPUT, insight())))
    assert p.faults.count(FaultKind.LOGIC_RESTARTED) == 0


@pytest.mark.parametrize("error", [LogicError("UNAVAILABLE: no logic"), DeadlineExceeded("late")])
def test_a_failing_logic_applies_the_declared_behavior(error: Exception) -> None:
    p, bindings, policy = pipeline(FakeLogic(error=error))
    cycle = run(p.on_input(Inbound(INPUT, insight())))
    assert cycle.outcome is Outcome.FAILED and bindings.published == []
    expected = Situation.DEADLINE_EXCEEDED if isinstance(error, DeadlineExceeded) else Situation.LOGIC_ERROR
    assert policy.applied == [expected]


# Egress


PLATFORM_POINTERS = platform_fields(Intent)


ABSENT_FROM_EXAMPLE: dict[str, Any] = {"/envelope/approval": "apr-7c1e0d"}
"""Platform fields the example intent does not carry, with a value of their form: the approval reference is
carried by an intent formed again after a recommendation of the advisory state."""


def _document_with(pointer: str) -> dict[str, Any]:
    keys = pointer.strip("/").split("/")
    value: Any = INTENT
    if pointer in ABSENT_FROM_EXAMPLE:
        value = ABSENT_FROM_EXAMPLE[pointer]
    else:
        for key in keys:
            value = value[key]
    extra: dict[str, Any] = {}
    node = extra
    for key in keys[:-1]:
        node = node.setdefault(key, {})
    node[keys[-1]] = copy.deepcopy(value)
    return extra


def test_the_intent_has_platform_fields_to_refuse() -> None:
    assert "/envelope/id" in PLATFORM_POINTERS and "/envelope/verdict" in PLATFORM_POINTERS


@pytest.mark.property
@settings(max_examples=40, deadline=None)
@given(pointer=st.sampled_from(PLATFORM_POINTERS))
def test_fw_3_3_4_a_field_computed_by_the_platform_is_accepted_only_from_the_platform(pointer: str) -> None:
    """[FW] 3.3.4: a field computed by the platform is accepted only from the platform."""
    p, bindings, _ = pipeline(post=PostGate(extra=_document_with(pointer)))
    cycle = run(p.on_input(Inbound(INPUT, insight())))
    assert cycle.outcome is Outcome.QUIET and bindings.published == []
    assert p.faults.count(FaultKind.POST_PLATFORM_FIELD, INPUT) == 1


def test_an_output_of_a_flow_without_an_output_binding_is_refused() -> None:
    p, bindings, _ = pipeline(post=PostGate(flow="insight"))
    cycle = run(p.on_input(Inbound(INPUT, insight())))
    assert cycle.outcome is Outcome.QUIET and bindings.published == []
    assert p.faults.count(FaultKind.POST_CONTRACT, INPUT) == 1


def test_a_stamped_message_that_fails_its_schema_stays_unpublished() -> None:
    p, bindings, _ = pipeline(envelope=EnvelopeFields(contract="not a catalog reference"))
    cycle = run(p.on_input(Inbound(INPUT, insight())))
    assert cycle.outcome is Outcome.QUIET and bindings.published == []
    assert p.faults.count(FaultKind.POST_CONTRACT, INPUT) == 1


def test_no_proposal_publishes_nothing() -> None:
    p, bindings, policy = pipeline(FakeLogic(proposals=0))
    cycle = run(p.on_input(Inbound(INPUT, insight())))
    assert cycle.outcome is Outcome.QUIET and bindings.published == [] and policy.applied == []


# What a Decision Engine plugs in beside the gates (specification Section 11)


class AwaitingPreGate(PreGate):
    async def evaluate(self, admitted: Admitted, authority: Any) -> GateDecision:  # type: ignore[override]
        await asyncio.sleep(0)
        return super().evaluate(admitted, authority)


class AwaitingPostGate(PostGate):
    async def evaluate(  # type: ignore[override]
        self, response: Message, admitted: Admitted, authority: Any
    ) -> Sequence[Output]:
        await asyncio.sleep(0)
        return super().evaluate(response, admitted, authority)


class Stage:
    """A mediation stage that answers each stamped output with what a function of it returns."""

    def __init__(self, answer: Any) -> None:
        self.answer = answer
        self.seen: list[Mapping[str, Any]] = []

    async def mediate(
        self, output: Output, document: Mapping[str, Any], admitted: Admitted, context: StampContext
    ) -> Sequence[Mapping[str, Any]]:
        self.seen.append(document)
        return list(self.answer(copy.deepcopy(dict(document))))


def test_gates_that_answer_with_awaitables_are_awaited() -> None:
    p, bindings, _ = pipeline(pre=AwaitingPreGate(), post=AwaitingPostGate())
    cycle = run(p.on_input(Inbound(INPUT, insight())))
    assert cycle.outcome is Outcome.PUBLISHED and len(bindings.published) == 1


def test_a_response_formed_in_the_logics_place_passes_post_gate_and_egress_without_the_logic() -> None:
    logic = FakeLogic()
    response = logic_pb2.DecideResponse(proposals=[proposal()])
    p, bindings, policy = pipeline(logic, pre=PreGate(GateDecision.respond(response)))
    cycle = run(p.on_input(Inbound(INPUT, insight())))
    assert cycle.outcome is Outcome.PUBLISHED and logic.requests == [] and policy.applied == []
    [(_, document)] = bindings.published
    Intent.model_validate(document)
    assert p.logic_latency.quantile(0.5) is None, "no call of the logic is counted"


def _with_verdict(document: dict[str, Any]) -> list[dict[str, Any]]:
    document["envelope"]["verdict"] = INTENT["envelope"]["verdict"]
    return [document]


@pytest.mark.parametrize(
    ("answer", "outcome", "published", "refused"),
    [
        (lambda d: [], Outcome.QUIET, 0, 0),  # deferred, recommended or dropped
        (_with_verdict, Outcome.PUBLISHED, 1, 0),
        (lambda d: [d, d], Outcome.PUBLISHED, 2, 0),  # the intent and another the stage formed
        (lambda d: [d | {"targets": []}], Outcome.QUIET, 0, 1),  # a document that fails its schema
    ],
)
def test_the_mediation_stage_decides_what_is_published_and_the_pipeline_validates_it(
    answer: Any, outcome: Outcome, published: int, refused: int
) -> None:
    stage = Stage(answer)
    p, bindings, _ = pipeline(mediation=stage)
    cycle = run(p.on_input(Inbound(INPUT, insight())))
    assert cycle.outcome is outcome and len(bindings.published) == published
    assert p.faults.count(FaultKind.POST_CONTRACT, INPUT) == refused
    [seen] = stage.seen
    assert "verdict" not in seen["envelope"], "the stage receives the intent as stamped, before mediation"


# The overhead of the runtime


def test_the_overhead_of_a_cycle_is_measured_apart_from_the_logic() -> None:
    p, _, _ = pipeline(FakeLogic(delay=0.01), deadline="PT1S")
    cycle = run(p.on_input(Inbound(INPUT, insight())))
    assert cycle.logic_seconds >= 0.01 and cycle.overhead_seconds < cycle.logic_seconds
    assert len(p.logic_latency) == 1 and len(p.overhead) == 1


def test_the_overhead_stays_within_one_millisecond_at_the_99th_percentile() -> None:
    """Guide Section 3.8 and work item 1.1: ingress validation, both gates, the egress stamp and a local
    publication stay below one millisecond per cycle at the 99th percentile. The lab node is the reference;
    here the bound guards against regressions on any machine that runs the checks."""
    p, _, _ = pipeline(deadline="PT1S")

    async def cycles() -> None:
        for _ in range(2000):
            await p.on_input(Inbound(INPUT, insight()))

    run(cycles())
    p99 = p.overhead.quantile(0.99)
    assert p99 is not None and p99 < 0.001, f"overhead p99 {p99} s"


# Configuration and digests


@pytest.mark.parametrize(
    ("text", "seconds"),
    [("PT2S", 2.0), ("PT0.5S", 0.5), ("PT1M30S", 90.0), ("P1DT2H", 93600.0), ("P2W", 1209600.0)],
)
def test_durations_of_fixed_length(text: str, seconds: float) -> None:
    assert duration_seconds(text) == seconds


@pytest.mark.parametrize("text", ["P1Y", "P2M", "P", "PT", "2S", "PT-1S"])
def test_durations_without_a_fixed_length_are_refused(text: str) -> None:
    with pytest.raises(ValueError):
        duration_seconds(text)


def test_the_digest_of_a_parameter_block_ignores_order_and_spacing() -> None:
    assert canonical_digest({"b": 1, "a": [1.0, "x"]}) == canonical_digest(
        json.loads('{"a":[1,"x"],  "b":1}')
    )
    assert canonical_digest({"a": 1}) != canonical_digest({"a": 2})


# The names of the faults

# Guide Table F-5, the reason codes of the families the runtime raises, as the guide lists them.
TABLE_F_5 = {
    "GEN-STALE",
    "ING-SCHEMA",
    "ING-ENVELOPE",
    "ING-ORIGIN",
    "PRE-AUTHORITY-STATE",
    "PRE-DEGRADED-EVIDENCE",
    "PRE-MODEL-INVALID",
    "PRE-BUDGET",
    "PRE-AUTHORITY-UNKNOWN",
    "POST-CONTRACT",
    "POST-BOUNDS",
    "POST-SCOPE",
    "POST-RATIONALE",
    "POST-STABILITY",
    "POST-PLATFORM-FIELD",
    "AE-UNDECLARED-TYPE",
    "AE-ACTION-SHAPED",
    "AE-VALIDITY",
    "MS-OUT-OF-SCOPE",
    "MS-SOURCE-SILENT",
    "MS-LATE",
    "AE-FALLBACK",
    "GATE-LIVE-OBSERVATION",
    "GATE-MODEL",
    "GATE-AUTHORITY",
    "GATE-CONTROLLER",
    "GATE-VERIFICATION",
    "GATE-ROLLBACK",
    "GATE-CONFLICT",
    "GATE-FEEDBACK",
    "GATE-DRY-RUN",
}
# Guide Table F-6, the kinds of conformance fault, row by row.
TABLE_F_6 = {
    "outOfScopeRecord",
    "undeclaredInsightType",
    "actionShapedInsight",
    "fallbackBreach",
    "suppressedIntent",
    "scopeExceeded",
    "unmappedCommand",
    "refusedCommand",
    "refusedToken",
    "missingFeedback",
    "undeclaredTraffic",
    "platformFieldSet",
    "gatewayRefused",
    "deadlineOverrun",
    "logicRestarted",
}
# The faults the guide names neither as a reason code nor as a kind of conformance fault.
# Guide Annex F.10, the codes of the transaction engine that the guide reserves.
ACTUATION = {
    "ACT-OK",
    "ACT-UNVERIFIED",
    "ACT-REJECTED",
    "ACT-TIMEOUT",
    "ACT-HELD",
    "ACT-ROLLED-BACK",
    "ACT-LAST-MILE",
    "ACT-BINDING-VERSION",
}
RUNTIME_OWN = {"logicError"}
# The codes of the change requests of items 1.6 and 1.7 (STATE.md, decision log), which the specification's
# Annex C takes in with its next version.
CHANGE_REQUESTS = {"POST-CONSTRAINT", "PRE-UNAVAILABLE-INSIGHT", "PRE-LOW-CONFIDENCE", "ACT-UNMAPPED"}


def test_every_fault_is_named_as_the_guide_names_it() -> None:
    """The codes are the guide's and entries of the catalog, in the category of their family (decision of
    2026-12-01); the conformance kinds are those of Table F-6."""
    named = TABLE_F_5 | ACTUATION | TABLE_F_6 | RUNTIME_OWN | CHANGE_REQUESTS
    assert [k.value for k in FaultKind if k.value not in named] == []
    assert set(CONFORMANCE_FAULTS.values()) <= TABLE_F_6
    assert {k for k in FaultKind if k.value in TABLE_F_6} <= set(CONFORMANCE_FAULTS)
    index = build_index(load(ROOT / "catalog"))
    codes = {k.value for k in FaultKind if k.value in TABLE_F_5 | ACTUATION | CHANGE_REQUESTS}
    assert ACTUATION | {"ACT-EXPIRED", "ACT-PRECONDITION", "ACT-RATE", "ACT-UNMAPPED"} <= set(
        index["reasonCodes"]
    )
    assert codes - set(index["reasonCodes"]) == set()
    for code in codes:
        assert index["entries"][index["reasonCodes"][code]]["entry"]["category"] == category_of(code)


# The logic service over the shared socket, and the Describe check of the gate


def answer(
    image: str | None = None, parameters: Mapping[str, Any] | None = None
) -> logic_pb2.DescribeResponse:
    return logic_pb2.DescribeResponse(
        image_digest=image if image is not None else str(CONFIG.logic.image),
        parameters_digest=canonical_digest(
            parameters if parameters is not None else CONFIG.descriptor.parameters
        ),
        source_revision="c0ffee1",
        sdk_version="0.1.0",
    )


def test_a_build_matching_the_pins_passes() -> None:
    check = check_build(answer(), CONFIG)
    assert check.passed and check.mismatches == ()


def test_another_image_fails_the_gate() -> None:
    other = "sha256:" + "0" * 64
    check = check_build(answer(image=other), CONFIG)
    assert not check.passed and "image" in check.mismatches[0]


def test_another_parameter_block_fails_the_gate() -> None:
    check = check_build(answer(parameters={"risk_threshold": 0.9}), CONFIG)
    assert not check.passed and "parameters" in check.mismatches[0]


class Servicer(logic_pb2_grpc.LogicServiceServicer):
    def __init__(self, describe: logic_pb2.DescribeResponse, delay: float = 0.0) -> None:
        self.describe, self.delay = describe, delay

    async def Decide(self, request: Any, context: Any) -> logic_pb2.DecideResponse:
        if self.delay:
            await asyncio.sleep(self.delay)
        return logic_pb2.DecideResponse(proposals=[proposal()])

    async def Describe(self, request: Any, context: Any) -> logic_pb2.DescribeResponse:
        return self.describe

    async def Collect(self, request: Any, context: Any) -> logic_pb2.CollectResponse:
        raise NotImplementedError("a Decision Engine's logic")

    async def Analyze(self, request: Any, context: Any) -> logic_pb2.AnalyzeResponse:
        raise NotImplementedError("a Decision Engine's logic")

    async def Translate(self, request: Any, context: Any) -> logic_pb2.TranslateResponse:
        raise NotImplementedError("a Decision Engine's logic")


async def _serve(servicer: Servicer, socket: str, work: Any) -> Any:
    server = grpc.aio.server()
    logic_pb2_grpc.add_LogicServiceServicer_to_server(servicer, server)
    server.add_insecure_port(f"unix://{socket}")
    await server.start()
    client = LogicClient(socket)
    try:
        return await work(client)
    finally:
        await client.close()
        await server.stop(None)


def over_the_socket(servicer: Servicer, work: Any) -> Any:
    """Serve the logic on a socket of a fresh folder, as the logic container does, and run work against it."""
    with tempfile.TemporaryDirectory(prefix="u6g-") as folder:
        return run(_serve(servicer, f"{folder}/logic.sock", work))


def test_the_gate_reads_the_build_through_describe_over_the_socket() -> None:
    async def work(client: LogicClient) -> tuple[bool, bool]:
        good, _, _ = pipeline(client)
        first = await good.check_build()
        return first.passed, good.faults.count(FaultKind.GATE_MODEL) == 0

    assert over_the_socket(Servicer(answer()), work) == (True, True)


def test_a_logic_describing_another_build_fails_the_gate_over_the_socket() -> None:
    async def work(client: LogicClient) -> tuple[bool, int]:
        p, _, _ = pipeline(client)
        check = await p.check_build()
        return check.passed, p.faults.count(FaultKind.GATE_MODEL)

    other = answer(image="sha256:" + "f" * 64)
    assert over_the_socket(Servicer(other), work) == (False, 1)


def test_a_cycle_over_the_socket_publishes_and_a_late_logic_is_abandoned() -> None:
    async def work(client: LogicClient) -> tuple[Outcome, int]:
        p, bindings, _ = pipeline(client, deadline="PT1S")
        cycle = await p.on_input(Inbound(INPUT, insight()))
        return cycle.outcome, len(bindings.published)

    assert over_the_socket(Servicer(answer()), work) == (Outcome.PUBLISHED, 1)

    async def late(client: LogicClient) -> tuple[Outcome, list[str]]:
        p, _, policy = pipeline(client, deadline="PT0.05S")
        cycle = await p.on_input(Inbound(INPUT, insight()))
        return cycle.outcome, policy.applied

    outcome, applied = over_the_socket(Servicer(answer(), delay=0.5), late)
    assert outcome is Outcome.FAILED and applied == [Situation.DEADLINE_EXCEEDED]


def test_a_logic_that_is_not_there_is_an_error_of_the_logic() -> None:
    async def work(socket: str) -> tuple[Outcome, list[str]]:
        client = LogicClient(socket)
        p, _, policy = pipeline(client, deadline="PT0.2S")
        try:
            cycle = await p.on_input(Inbound(INPUT, insight()))
        finally:
            await client.close()
        return cycle.outcome, policy.applied

    with tempfile.TemporaryDirectory(prefix="u6g-") as folder:
        outcome, applied = run(work(f"{folder}/absent.sock"))
    assert outcome is Outcome.FAILED and applied in ([Situation.LOGIC_ERROR], [Situation.DEADLINE_EXCEEDED])
