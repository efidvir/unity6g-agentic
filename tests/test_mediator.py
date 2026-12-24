"""Work item 1.14: the reference mediator, domain endpoint. The four verdicts in scripted cases, the
precedence of [FW] Section 10.5.2, the registry as the only source of authority ([FW] Section 10.5.1), and
the token of guide Section 13.6 checked at the last mile ([FW] Section 7.7), in process and over mutual TLS
between SPIFFE identities."""

import asyncio
import base64
import copy
import datetime
import functools
import itertools
import json
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable, Coroutine, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import grpc
import grpc.aio
import pytest
import u6g_mediator.__main__ as entry
import yaml
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.x509.oid import NameOID
from hypothesis import HealthCheck, assume, given, settings
from hypothesis import strategies as st
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import HistogramDataPoint, InMemoryMetricReader, NumberDataPoint
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from u6g import telemetry
from u6g.common.v1 import common_pb2
from u6g.de.transport import FabricRefused, GrpcFabric
from u6g.errors import ServiceError, error_info, reason_of
from u6g.fabric import (
    AFTER_MEDIATION,
    KeySet,
    LastMile,
    LocalSigner,
    MemoryUsedTokens,
    TokenClaims,
    TokenRefused,
    check_token,
    intent_digest,
    issue,
    read_claims,
)
from u6g.fabric.v1 import fabric_pb2, fabric_pb2_grpc
from u6g.names import InstanceName
from u6g_catalog.build import build_index, load
from u6g_mediator import CatalogActions, Decision, FabricService, Mediator, MediatorConfig, serve
from u6g_mediator.__main__ import load_settings

ROOT = Path(__file__).resolve().parents[1]
EXAMPLE: dict[str, Any] = json.loads(
    (ROOT / "examples" / "contracts" / "envelope" / "intent.json").read_text()
)
ACTIONS = CatalogActions(build_index(load(ROOT / "catalog")))
TRUST = "unity6g.example"
CONFIG = MediatorConfig(
    domain="tx-1", trust_domain=TRUST, platform_services=frozenset({"admission", "agenthost"})
)
ADMISSION = f"spiffe://{TRUST}/s/aiml-1/admission"

A = "tx-1/example.link-assurance/0042-88e3ed9f"
B = "tx-1/example.link-capacity/i-0007"
C = "tx-1/example.energy-saver/i-0003"
PROFILE = "catalog://transport/action/set-modulation-profile@1.1.0"
POWER = "catalog://transport/action/set-tx-power@1.0.0"
PARAMETERS = (
    "catalog://transport/param/modulation-profile@1.0.0",
    "catalog://transport/param/tx-power@1.0.0",
)
LINKS = ("link-0041", "link-0042")
T0 = 1_795_000_000.0


def de(instance: str) -> str:
    return InstanceName.parse(instance).workload_identity(TRUST, "de")


def act(instance: str) -> str:
    return InstanceName.parse(instance).workload_identity(TRUST, "act")


def iso(t: float) -> str:
    return (
        datetime.datetime.fromtimestamp(t, datetime.UTC)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


class Clock:
    def __init__(self, now: float = T0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def registration(
    instance: str,
    *,
    rank: int = 2,
    generation: int = 4,
    objects: Iterable[str] = LINKS,
) -> fabric_pb2.Registration:
    r = fabric_pb2.Registration(
        instance=instance,
        generation=generation,
        descriptor_digest="sha256:" + "5c0d" * 16,
        policy=fabric_pb2.Registration.PRIORITY,
        band=common_pb2.PriorityBand(name=f"band-{rank}", rank=rank),
        admitting_aiml_domain="aiml-1",
    )
    for o in objects:
        for p in PARAMETERS:
            r.control_parameters.add(object=o, parameter=p)
    r.objective_kpis.add(
        kpi="catalog://kpi/link-availability@1.0.0",
        objects=list(objects),
        direction=fabric_pb2.ObjectiveKpi.HOLD_ABOVE,
    )
    return r


def intent(
    instance: str = A,
    *,
    targets: Iterable[str] = ("link-0041",),
    action: str = PROFILE,
    parameters: Mapping[str, Any] | None = None,
    formed: float = T0,
    validity: float = 60.0,
    urgency: int = 1,
    generation: int = 4,
    candidates: Iterable[str] = (),
) -> dict[str, Any]:
    """An intent as the Decision Engine forms it, before mediation."""
    doc = copy.deepcopy(EXAMPLE)
    envelope = doc["envelope"]
    for name in AFTER_MEDIATION:
        envelope.pop(name, None)
    envelope.update(
        id=f"int-{uuid.uuid4().hex[:12]}",
        producer=instance,
        generation=generation,
        formed=iso(formed),
        validUntil=iso(formed + validity),
        urgency=urgency,
    )
    doc.update(
        actionType=action,
        targets=list(targets),
        parameters=dict(parameters or {"profile": "qam-64"}),
        candidates=[
            {"actionType": PROFILE, "targets": [t], "parameters": {"profile": "qam-32"}} for t in candidates
        ],
    )
    return doc


def submission(doc: Mapping[str, Any], *, dry_run: bool = False) -> fabric_pb2.Submission:
    return fabric_pb2.Submission(intent_envelope=json.dumps(doc).encode(), dry_run=dry_run)


def published(doc: Mapping[str, Any], decision_kind: str, token: str) -> dict[str, Any]:
    """The intent as the runtime publishes it after mediation, with its verdict, correlation and trace."""
    out = copy.deepcopy(dict(doc))
    out["envelope"]["verdict"] = {"kind": decision_kind, "ref": "vrd-0", "token": token}
    out["envelope"]["correlation"] = "cor-8d21c5aa"
    out["envelope"]["traceparent"] = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    return out


def mediator(clock: Clock, ranks: Mapping[str, int] | None = None) -> Mediator:
    m = Mediator(CONFIG, ACTIONS, wall=clock)
    for instance, rank in (ranks or {A: 2, B: 1}).items():
        m.register(registration(instance, rank=rank), ADMISSION)
    return m


def outcome(doc: Mapping[str, Any]) -> dict[str, Any]:
    return {"envelope": {"producer": doc["envelope"]["producer"], "intent": doc["envelope"]["id"]}}


# The four verdicts in scripted cases


def test_an_intent_nobody_contests_is_allowed_and_occupies_its_pairs() -> None:
    clock = Clock()
    m = mediator(clock)
    doc = intent(A)
    d = m.decide(submission(doc), de(A))
    assert (d.kind, d.reason, d.modified) == ("allow", "FAB-NO-CONFLICT", False)
    assert d.intent == doc and d.retry_at is None
    (occupancy,) = m.occupancies()
    assert occupancy.pairs == {("link-0041", "transport/param/modulation-profile")}
    assert occupancy.until == T0 + 60 and m.verdicts[(A, "allow")] == 1


def test_an_outranked_intent_is_deferred_to_the_end_of_the_occupancy() -> None:
    clock = Clock()
    m = mediator(clock)
    assert m.decide(submission(intent(B, validity=30)), de(B)).kind == "allow"
    d = m.decide(submission(intent(A, validity=60)), de(A))
    assert (d.kind, d.reason, d.retry_at, d.intent) == ("defer", "FAB-OCCUPIED", T0 + 30, None)
    assert len(m.occupancies()) == 1


def test_an_outranked_intent_whose_validity_ends_first_is_denied() -> None:
    clock = Clock()
    m = mediator(clock)
    m.decide(submission(intent(B, validity=90)), de(B))
    d = m.decide(submission(intent(A, validity=60)), de(A))
    assert (d.kind, d.reason, d.retry_at) == ("deny", "FAB-PRIORITY", None)


def test_an_outranked_intent_with_a_free_candidate_is_modified_to_it() -> None:
    clock = Clock()
    m = mediator(clock)
    m.decide(submission(intent(B)), de(B))
    doc = intent(A, candidates=["link-0041", "link-0042"])
    d = m.decide(submission(doc), de(A))
    assert (d.kind, d.reason, d.modified) == ("modify", "FAB-PRIORITY", True)
    assert d.intent is not None and d.intent["targets"] == ["link-0042"]
    assert d.intent["parameters"] == {"profile": "qam-32"} and d.intent["candidates"] == []
    assert d.intent["envelope"] == doc["envelope"]
    assert {o.pairs for o in m.occupancies() if o.instance == A} == {
        frozenset({("link-0042", "transport/param/modulation-profile")})
    }


def test_the_candidates_of_the_submission_come_before_those_the_intent_lists() -> None:
    clock = Clock()
    m = mediator(clock)
    m.decide(submission(intent(B)), de(B))
    doc = intent(A, candidates=["link-0041"])
    alternative = copy.deepcopy(doc) | {"targets": ["link-0042"], "candidates": []}
    request = submission(doc)
    request.candidates.add(intent_envelope=json.dumps(alternative).encode(), preference=1)
    d = m.decide(request, de(A))
    assert d.kind == "modify" and d.intent == alternative


def test_an_intent_that_outranks_the_occupant_is_allowed_by_priority() -> None:
    clock = Clock()
    m = mediator(clock, {A: 1, B: 2})
    m.decide(submission(intent(B)), de(B))
    d = m.decide(submission(intent(A)), de(A))
    assert (d.kind, d.reason) == ("allow", "FAB-PRIORITY")


@pytest.mark.parametrize(
    ("a", "b", "a_first"),
    [
        ({"urgency": 2}, {"urgency": 1}, True),
        ({"urgency": 1}, {"urgency": 2}, False),
        ({"formed": T0 - 1}, {"formed": T0}, True),
        ({"formed": T0 + 1}, {"formed": T0}, False),
        ({}, {}, True),  # the same band, urgency and formation: the identity of the instance decides
    ],
)
def test_ties_within_a_band(a: dict[str, Any], b: dict[str, Any], a_first: bool) -> None:
    clock = Clock()
    m = mediator(clock, {A: 2, B: 2})
    m.decide(submission(intent(B, validity=30, **b)), de(B))
    d = m.decide(submission(intent(A, validity=60, **a)), de(A))
    assert d.kind == ("allow" if a_first else "defer")


def test_distinct_parameters_of_one_target_do_not_conflict() -> None:
    clock = Clock()
    m = mediator(clock)
    m.decide(submission(intent(B)), de(B))
    d = m.decide(submission(intent(A, action=POWER, parameters={"powerDbm": 20})), de(A))
    assert (d.kind, d.reason) == ("allow", "FAB-NO-CONFLICT")


def test_an_agent_does_not_conflict_with_its_own_intents() -> None:
    clock = Clock()
    m = mediator(clock)
    assert m.decide(submission(intent(A)), de(A)).reason == "FAB-NO-CONFLICT"
    assert m.decide(submission(intent(A)), de(A)).reason == "FAB-NO-CONFLICT"


def test_the_occupancy_ends_when_the_outcome_arrives() -> None:
    clock = Clock()
    m = mediator(clock)
    held = intent(B, validity=90)
    m.decide(submission(held), de(B))
    assert m.decide(submission(intent(A)), de(A)).kind == "deny"
    assert m.on_outcome(outcome(held)) == 1
    assert m.decide(submission(intent(A)), de(A)).reason == "FAB-NO-CONFLICT"


def test_the_occupancy_ends_with_the_validity_of_the_intent() -> None:
    clock = Clock()
    m = mediator(clock)
    m.decide(submission(intent(B, validity=30)), de(B))
    clock.now = T0 + 30
    d = m.decide(submission(intent(A, formed=clock.now)), de(A))
    assert (d.kind, d.reason) == ("allow", "FAB-NO-CONFLICT")


def test_a_submission_beyond_the_registered_scope_is_a_fault_kept_out_of_arbitration() -> None:
    clock = Clock()
    m = mediator(clock)
    for doc in (intent(A, targets=["link-0099"]), intent(A, candidates=["link-0099"])):
        d = m.decide(submission(doc), de(A))
        assert (d.kind, d.reason, d.fault) == ("deny", "FAB-SCOPE-EXCEEDED", "scopeExceeded")
    assert m.faults[(A, "scopeExceeded")] == 2 and m.occupancies() == ()


def test_an_action_type_the_fabric_cannot_map_is_denied() -> None:
    clock = Clock()
    m = mediator(clock)
    d = m.decide(submission(intent(A, action="catalog://transport/action/unknown@1.0.0")), de(A))
    assert (d.kind, d.reason) == ("deny", "FAB-UNMAPPED")


def test_an_intent_past_its_validity_is_denied() -> None:
    clock = Clock(T0 + 61)
    m = mediator(clock)
    assert m.decide(submission(intent(A)), de(A)).reason == "FAB-EXPIRED"


def test_a_dry_run_decides_without_effect() -> None:
    clock = Clock()
    m = mediator(clock)
    d = m.decide(submission(intent(A), dry_run=True), de(A))
    assert d.kind == "allow" and m.occupancies() == () and not m.verdicts


# Registration and generations


def test_registration_is_a_call_of_the_platform_alone() -> None:
    m = Mediator(CONFIG, ACTIONS, wall=Clock())
    for caller in (
        de(A),
        None,
        f"spiffe://{TRUST}/s/aiml-1/catalog",
        "spiffe://other.example/s/aiml-1/admission",
    ):
        with pytest.raises(ServiceError) as err:
            m.register(registration(A), caller)
        assert (err.value.code, err.value.reason) == (grpc.StatusCode.PERMISSION_DENIED, "FAB-IDENTITY")
    result = m.register(registration(A), f"spiffe://{TRUST}/s/tx-1/agenthost")
    assert result.status == fabric_pb2.RegistrationResult.COMPLETE
    assert result.registration_id == "tx-1-link-assurance-0042-88e3ed9f-g4"


@pytest.mark.parametrize(
    "spoil",
    [
        lambda r: setattr(r, "policy", fabric_pb2.Registration.POLICY_UNSPECIFIED),
        lambda r: r.ClearField("band"),
        lambda r: setattr(r, "admitting_aiml_domain", ""),
        lambda r: setattr(r, "descriptor_digest", "md5:0"),
        lambda r: setattr(r, "instance", "not an instance"),
        lambda r: setattr(r, "generation", 0),
        lambda r: r.control_parameters.add(object="", parameter="transport/param/tx-power@1.0.0"),
        lambda r: r.objective_kpis.add(kpi="catalog://kpi/link-availability@1.0.0"),
    ],
)
def test_a_registration_with_a_field_absent_or_invalid_is_refused(spoil: Callable[[Any], None]) -> None:
    m = Mediator(CONFIG, ACTIONS, wall=Clock())
    r = registration(A)
    spoil(r)
    with pytest.raises(ServiceError) as err:
        m.register(r, ADMISSION)
    assert (err.value.code, err.value.reason) == (grpc.StatusCode.INVALID_ARGUMENT, "FAB-MALFORMED")


def test_a_submission_of_a_retired_or_unregistered_generation_is_refused() -> None:
    clock = Clock()
    m = mediator(clock)
    cases = [(intent(A, generation=3), "GEN-STALE"), (intent(A, generation=5), "FAB-NOT-REGISTERED")]
    cases.append((intent(C), "FAB-NOT-REGISTERED"))
    for doc, reason in cases:
        with pytest.raises(ServiceError) as err:
            m.decide(submission(doc), de(doc["envelope"]["producer"]))
        assert (err.value.code, err.value.reason) == (grpc.StatusCode.FAILED_PRECONDITION, reason)


def test_retirement_releases_the_occupancies_and_makes_the_generation_stale() -> None:
    clock = Clock()
    m = mediator(clock)
    m.decide(submission(intent(A)), de(A))
    assert m.retire(A, 4, ADMISSION) == (0, 1)
    with pytest.raises(ServiceError) as err:
        m.decide(submission(intent(A)), de(A))
    assert err.value.reason == "GEN-STALE"
    with pytest.raises(ServiceError):
        m.register(registration(A, generation=4), ADMISSION)
    m.register(registration(A, generation=5), ADMISSION)
    assert m.decide(submission(intent(A, generation=5)), de(A)).kind == "allow"
    m.deregister(A, ADMISSION)
    assert m.registration(A) is None and m.occupancies() == ()


def refusal(m: Mediator, doc: Mapping[str, Any], *, dry_run: bool = False) -> str | None:
    """The reason code of the refusal of a submission, or None where it is decided."""
    try:
        m.decide(submission(doc, dry_run=dry_run), de(doc["envelope"]["producer"]))
    except ServiceError as err:
        return err.reason
    return None


def test_fw_9_6_1_a_replacement_is_registered_beside_the_incumbent_and_in_force_at_its_switch() -> None:
    """[FW] 9.6.1, Section 19.6: the replacement's registration is complete beside the incumbent's, which
    keeps deciding alone; the replacement's gate decides its dry runs against its own registration, and its
    submissions with effect wait for the switch, the incumbent's retirement, after which the incumbent's are
    refused."""
    clock = Clock()
    m = mediator(clock)
    result = m.register(registration(A, generation=5, objects=["link-0041"]), ADMISSION)
    assert result.status == fabric_pb2.RegistrationResult.COMPLETE and result.registration_id.endswith("-g5")
    assert (m.registration(A).generation, m.replacement(A).generation) == (4, 5)  # type: ignore[union-attr]
    assert m.decide(submission(intent(A)), de(A)).kind == "allow"
    gate = m.decide(submission(intent(A, generation=5), dry_run=True), de(A))
    assert (gate.kind, gate.generation) == ("allow", 5)
    beyond = m.decide(submission(intent(A, generation=5, targets=["link-0042"]), dry_run=True), de(A))
    assert (beyond.kind, beyond.reason) == ("deny", "FAB-SCOPE-EXCEEDED"), "the replacement's own scope"
    assert refusal(m, intent(A, generation=5)) == "FAB-NOT-REGISTERED"
    assert m.faults == Counter() and len(m.occupancies()) == 1

    assert m.retire(A, 4, ADMISSION) == (0, 1)
    assert m.registration(A).generation == 5 and m.replacement(A) is None  # type: ignore[union-attr]
    assert refusal(m, intent(A)) == "GEN-STALE"
    assert m.decide(submission(intent(A, generation=5)), de(A)).kind == "allow"
    with pytest.raises(ServiceError) as again:
        m.register(registration(A, generation=4), ADMISSION)
    assert again.value.reason == "GEN-STALE"


def test_a_replacement_retired_before_its_switch_leaves_the_incumbent_in_force() -> None:
    """A replacement that fails its gate is terminated, and the incumbent keeps its authority and continues
    (Section 19.6): the replacement's retirement withdraws its registration alone, and its generation is
    refused from then on; a new attempt registers a newer one."""
    clock = Clock()
    m = mediator(clock)
    m.register(registration(A, generation=5), ADMISSION)
    assert m.retire(A, 5, ADMISSION) == (0, 0)
    assert m.registration(A).generation == 4 and m.replacement(A) is None  # type: ignore[union-attr]
    assert m.decide(submission(intent(A)), de(A)).kind == "allow"
    assert refusal(m, intent(A, generation=5), dry_run=True) == "GEN-STALE"
    with pytest.raises(ServiceError) as again:
        m.register(registration(A, generation=5), ADMISSION)
    assert again.value.reason == "GEN-STALE"
    m.register(registration(A, generation=6), ADMISSION)
    assert m.replacement(A).generation == 6  # type: ignore[union-attr]
    with pytest.raises(ServiceError) as older:
        m.register(registration(A, generation=5), ADMISSION)
    assert older.value.reason == "GEN-STALE"


def test_every_generation_up_to_a_withdrawn_replacement_is_retired_but_the_one_in_force() -> None:
    clock = Clock()
    m = mediator(clock)
    m.register(registration(A, generation=7), ADMISSION)
    m.retire(A, 7, ADMISSION)
    with pytest.raises(ServiceError) as below:
        m.register(registration(A, generation=6), ADMISSION)
    assert below.value.reason == "GEN-STALE"
    assert refusal(m, intent(A, generation=6), dry_run=True) == "GEN-STALE"
    assert m.decide(submission(intent(A)), de(A)).kind == "allow"
    m.register(registration(A, generation=4), ADMISSION)
    assert m.registration(A).generation == 4, "the one in force registered again"  # type: ignore[union-attr]
    m.register(registration(A, generation=8), ADMISSION)
    assert m.replacement(A).generation == 8  # type: ignore[union-attr]


def test_deregistration_ends_the_incumbent_and_its_replacement() -> None:
    clock = Clock()
    m = mediator(clock)
    m.register(registration(A, generation=5), ADMISSION)
    m.deregister(A, ADMISSION)
    assert m.registration(A) is None and m.replacement(A) is None
    for generation in (4, 5):
        assert refusal(m, intent(A, generation=generation), dry_run=True) == "GEN-STALE"
    m.register(registration(A, generation=6), ADMISSION)
    assert m.registration(A).generation == 6 and m.replacement(A) is None  # type: ignore[union-attr]


HANDOVER = st.lists(
    st.one_of(
        st.tuples(st.just("register"), st.integers(min_value=4, max_value=8)),
        st.tuples(st.just("retire"), st.integers(min_value=4, max_value=8)),
        st.tuples(st.just("submit"), st.integers(min_value=4, max_value=8)),
        st.tuples(st.just("dry run"), st.integers(min_value=4, max_value=8)),
        st.tuples(st.just("deregister"), st.just(0)),
    ),
    max_size=30,
)


@settings(max_examples=300, deadline=None)
@given(HANDOVER)
def test_fw_9_6_1_at_no_moment_do_two_generations_of_an_instance_act(steps: list[tuple[str, int]]) -> None:
    """[FW] 9.6.1: over generated registrations, retirements, submissions and dry runs of the generations of
    one instance, a submission with effect is decided for the generation in force alone, a replacement's
    generation is newer than the incumbent's, a retirement of the incumbent puts the replacement in force
    and a retirement of the replacement leaves the incumbent in force, and a generation retired is refused
    from then on."""
    clock = Clock()
    m = mediator(clock, {A: 2})
    retired: set[int] = set()
    for kind, generation in steps:
        clock.now += 1
        before, staged = m.registration(A), m.replacement(A)
        if kind == "register":
            newest = max((r.generation for r in (before, staged) if r is not None), default=0)
            try:
                m.register(registration(A, generation=generation), ADMISSION)
            except ServiceError as err:
                assert err.reason == "GEN-STALE"
                assert generation in retired or generation < newest
            else:
                assert generation not in retired and generation >= newest
        elif kind == "retire":
            m.retire(A, generation, ADMISSION)
            if staged is not None and generation == staged.generation:
                assert before is not None and m.registration(A) == before and m.replacement(A) is None
                retired.update(range(before.generation + 1, generation + 1))
            else:
                retired.update(range(1, generation + 1))
                if before is not None and before.generation <= generation and staged is not None:
                    if staged.generation > generation:
                        assert m.registration(A) == staged and m.replacement(A) is None
        elif kind == "deregister":
            m.deregister(A, ADMISSION)
            retired.update(r.generation for r in (before, staged) if r is not None)
            retired.update(range(1, max([0, *retired]) + 1))
            assert m.registration(A) is None and m.replacement(A) is None
        else:
            reason = refusal(m, intent(A, generation=generation, formed=clock.now), dry_run=kind == "dry run")
            current = m.registration(A)
            if reason is None:
                assert generation not in retired
                if kind == "submit":
                    assert current is not None and generation == current.generation
                else:
                    assert generation in {r.generation for r in (current, m.replacement(A)) if r is not None}
            elif generation in retired:
                assert reason == "GEN-STALE"
        current, staged = m.registration(A), m.replacement(A)
        if staged is not None:
            assert current is not None and staged.generation > current.generation
        assert all(o.generation == current.generation for o in m.occupancies() if current is not None)


def test_a_malformed_intent_is_refused() -> None:
    m = mediator(Clock())
    broken = intent(A)
    del broken["envelope"]["validUntil"]
    for data in (b"{", json.dumps(broken).encode()):
        with pytest.raises(ServiceError) as err:
            m.decide(fabric_pb2.Submission(intent_envelope=data), de(A))
        assert (err.value.code, err.value.reason) == (grpc.StatusCode.INVALID_ARGUMENT, "FAB-MALFORMED")


# Properties of [FW] Chapter 10

OTHER_CALLERS = st.one_of(
    st.sampled_from(
        [de(B), act(A), ADMISSION, "spiffe://other.example/d/tx-1/agent/link-assurance-0042-88e3ed9f/de"]
    ),
    st.text(max_size=40),
    st.none(),
)


@pytest.mark.property
@given(caller=OTHER_CALLERS)
@settings(max_examples=60, suppress_health_check=[HealthCheck.too_slow])
def test_fw_10_5_1_the_claims_of_a_submission_confer_nothing(caller: str | None) -> None:
    """Authority comes from the registry and the caller's identity: an intent that names another producer
    than the caller is refused, and changes nothing."""
    assume(caller != de(A))
    m = mediator(Clock())
    with pytest.raises(ServiceError) as err:
        m.decide(submission(intent(A)), caller)
    assert (err.value.code, err.value.reason) == (grpc.StatusCode.PERMISSION_DENIED, "FAB-IDENTITY")
    assert m.occupancies() == () and not m.verdicts


@pytest.mark.property
@given(
    ranks=st.tuples(st.integers(0, 3), st.integers(0, 3)),
    urgencies=st.tuples(st.integers(0, 2), st.integers(0, 2)),
    shift=st.sampled_from([-1.0, 0.0, 1.0]),
)
@settings(max_examples=200)
def test_fw_10_5_2_precedence_is_the_band_then_the_urgency_then_the_formation(
    ranks: tuple[int, int], urgencies: tuple[int, int], shift: float
) -> None:
    """A newcomer is allowed over an occupant exactly when it precedes it: a lower band rank, then a higher
    urgency, then an earlier formation, then the identity of the instance."""
    m = mediator(Clock(), {A: ranks[0], B: ranks[1]})
    assert m.decide(submission(intent(B, urgency=urgencies[1], validity=30)), de(B)).kind == "allow"
    d = m.decide(submission(intent(A, urgency=urgencies[0], formed=T0 + shift, validity=60)), de(A))
    precedes = (ranks[0], -urgencies[0], T0 + shift, A) < (ranks[1], -urgencies[1], T0, B)
    assert (d.kind, d.reason) == (("allow", "FAB-PRIORITY") if precedes else ("defer", "FAB-OCCUPIED"))


STEP = st.tuples(
    st.sampled_from([A, B, C]),
    st.sampled_from(LINKS),
    st.integers(0, 2),
    st.sampled_from([10.0, 30.0, 90.0]),
    st.sampled_from([0.0, 5.0, 20.0]),
    st.booleans(),
    st.booleans(),
)
RANKS = {A: 1, B: 2, C: 2}


def replay(
    steps: list[tuple[str, str, int, float, float, bool, bool]],
) -> list[tuple[str, str, float | None]]:
    clock = Clock()
    m = Mediator(CONFIG, ACTIONS, wall=clock)
    for instance, rank in RANKS.items():
        m.register(
            registration(instance, rank=rank, objects=LINKS if instance != C else ("link-0041",)), ADMISSION
        )
    seen: list[tuple[str, str, float | None]] = []
    for instance, link, urgency, validity, advance, with_candidate, report in steps:
        clock.now += advance
        other = [x for x in LINKS if x != link]
        doc = intent(
            instance,
            targets=[link],
            urgency=urgency,
            validity=validity,
            formed=clock.now,
            candidates=other if with_candidate else (),
        )
        everything = m.occupancies()
        before = [o for o in everything if o.until > clock.now and o.instance != instance]
        d = m.decide(submission(doc), de(instance))
        mine = (RANKS[instance], -urgency, clock.now, instance)
        assert d.kind in ("allow", "modify", "defer", "deny")
        if d.permits:
            assert d.intent is not None and d.retry_at is None
            pairs = {(t, "transport/param/modulation-profile") for t in d.intent["targets"]}
            assert not [o for o in before if o.pairs & pairs and o.precedence < mine]
        else:
            assert d.intent is None
        if d.kind == "defer":
            assert d.retry_at is not None and clock.now < d.retry_at < d.valid_until
        if d.fault is not None:
            assert m.occupancies() == everything
        if report and d.permits:
            m.on_outcome(outcome(doc))
        seen.append((d.kind, d.reason, d.retry_at))
    return seen


@pytest.mark.property
@given(steps=st.lists(STEP, min_size=1, max_size=25))
@settings(max_examples=150, suppress_health_check=[HealthCheck.too_slow])
def test_fw_10_5_2_verdicts_are_deterministic_and_no_permitted_intent_is_outranked_on_its_pairs(
    steps: list[tuple[str, str, int, float, float, bool, bool]],
) -> None:
    assert replay(steps) == replay(steps)


# The token and the last-mile check


class Context:
    """A servicer context in process: the caller's identity, the call's metadata, and abort as gRPC raises
    it."""

    def __init__(self, identity: str | None, metadata: tuple[tuple[str, str], ...] = ()) -> None:
        self.identity = identity
        self.metadata = metadata

    def auth_context(self) -> dict[str, list[bytes]]:
        return {"peer_spiffe_id": [self.identity.encode()]} if self.identity else {}

    def invocation_metadata(self) -> tuple[tuple[str, str], ...]:
        return self.metadata

    async def abort(self, code: grpc.StatusCode, details: str = "", trailing_metadata: Any = ()) -> None:
        raise grpc.aio.AbortError(f"{code}: {details}")


def run[T](work: Coroutine[Any, Any, T]) -> T:
    return asyncio.run(work)


@dataclass
class Fabric:
    clock: Clock
    service: FabricService
    used: MemoryUsedTokens
    key: Ed25519PrivateKey

    def last_mile(self, instance: str = A, generation: int = 4) -> LastMile:
        return LastMile(act(instance), instance, generation, {CONFIG.issuer: self.service.key_set()})

    def submit(self, doc: Mapping[str, Any], instance: str = A) -> fabric_pb2.Verdict:
        return run(self.service.Submit(submission(doc), Context(de(instance))))  # type: ignore[arg-type]

    def check(self, token: str, doc: Mapping[str, Any], **expected: Any) -> TokenClaims:
        return check_token(token, doc, self.last_mile(**expected), now=self.clock.now, used=self.used)


def fabric(ranks: Mapping[str, int] | None = None) -> Fabric:
    clock, key = Clock(), Ed25519PrivateKey.generate()
    return Fabric(clock, FabricService(mediator(clock, ranks), LocalSigner(key)), MemoryUsedTokens(), key)


def test_an_allowed_intent_carries_a_token_the_actuator_accepts_once() -> None:
    f = fabric()
    doc = intent(A)
    verdict = f.submit(doc)
    assert verdict.kind == fabric_pb2.Verdict.ALLOW and verdict.resolving_authority == "fabric://tx-1"
    claims = read_claims(verdict.token)
    assert claims.to_json() == {
        "iss": "fabric://tx-1",
        "aud": "spiffe://unity6g.example/d/tx-1/agent/link-assurance-0042-88e3ed9f/act",
        "sub": A,
        "gen": 4,
        "jti": verdict.verdict_id,
        "iat": int(T0),
        "exp": int(T0 + 60),
        "verdict": "allow",
        "intent": intent_digest(doc),
        "action": "transport/action/set-modulation-profile@1.1.0",
        "targets": ["link-0041"],
    }
    assert f.check(verdict.token, published(doc, "allow", verdict.token)) == claims
    with pytest.raises(TokenRefused, match="used before"):
        f.check(verdict.token, published(doc, "allow", verdict.token))


def test_a_modified_intent_is_bound_by_its_token_and_the_original_is_not() -> None:
    f = fabric()
    f.submit(intent(B), B)
    doc = intent(A, candidates=["link-0042"])
    verdict = f.submit(doc)
    assert verdict.kind == fabric_pb2.Verdict.MODIFY
    modified = json.loads(verdict.modified_intent)
    assert modified["targets"] == ["link-0042"] and read_claims(verdict.token).verdict == "modify"
    with pytest.raises(TokenRefused, match="intent"):
        f.check(verdict.token, doc)
    f.check(verdict.token, published(modified, "modify", verdict.token))


def test_deferred_and_denied_verdicts_carry_no_token() -> None:
    f = fabric()
    f.submit(intent(B, validity=30), B)
    deferred = f.submit(intent(A, validity=60))
    assert deferred.kind == fabric_pb2.Verdict.DEFER and deferred.token == ""
    assert deferred.retry_at.ToSeconds() == int(T0 + 30) and deferred.reason_code == "FAB-OCCUPIED"
    denied = f.submit(intent(A, validity=20))
    assert denied.kind == fabric_pb2.Verdict.DENY and denied.token == ""


def _resigned(
    token: str, change: Callable[[dict[str, Any], dict[str, Any]], None], key: Ed25519PrivateKey
) -> str:
    """The token with its header and payload changed, signed again by the given key."""

    def dec(part: str) -> dict[str, Any]:
        return json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))  # type: ignore[no-any-return]

    def enc(value: Mapping[str, Any]) -> str:
        return base64.urlsafe_b64encode(json.dumps(value).encode()).rstrip(b"=").decode()

    header, payload, _ = token.split(".")
    h, p = dec(header), dec(payload)
    change(h, p)
    signing_input = f"{enc(h)}.{enc(p)}"
    signature = key.sign(signing_input.encode())
    return f"{signing_input}.{base64.urlsafe_b64encode(signature).rstrip(b'=').decode()}"


@pytest.mark.parametrize(
    ("expected", "advance", "match"),
    [
        ({"instance": B}, 0.0, "audience"),
        ({"generation": 5}, 0.0, "generation"),
        ({}, 60.0, "expiry"),
    ],
)
def test_a_token_for_another_actuator_generation_or_time_is_refused(
    expected: dict[str, Any], advance: float, match: str
) -> None:
    f = fabric()
    doc = intent(A)
    verdict = f.submit(doc)
    f.clock.now += advance
    with pytest.raises(TokenRefused, match=match):
        f.check(verdict.token, doc, **expected)


def test_a_token_from_an_unknown_key_or_issuer_or_with_another_signature_is_refused() -> None:
    f = fabric()
    doc = intent(A)
    token = f.submit(doc).token
    other = Ed25519PrivateKey.generate()
    with pytest.raises(TokenRefused, match="not known"):
        check_token(
            token,
            doc,
            LastMile(act(A), A, 4, {CONFIG.issuer: KeySet.of(other.public_key())}),
            now=T0,
            used=MemoryUsedTokens(),
        )
    with pytest.raises(TokenRefused, match="not known"):
        check_token(
            token,
            doc,
            LastMile(act(A), A, 4, {"fabric://tx-2": f.service.key_set()}),
            now=T0,
            used=MemoryUsedTokens(),
        )
    forged = _resigned(token, lambda h, p: None, other)
    with pytest.raises(TokenRefused, match="signature"):
        f.check(forged, doc)


@pytest.mark.parametrize(
    "change",
    [
        lambda h, p: h.update(alg="none"),
        lambda h, p: h.update(alg="HS256"),
        lambda h, p: h.update(crit=["exp"]),
        lambda h, p: p.update(bounds={"profile": "qam-4096"}),
        lambda h, p: p.pop("exp"),
        lambda h, p: p.update(gen="4"),
        lambda h, p: p.update(verdict="defer"),
        lambda h, p: p.update(grant="grt-1"),
    ],
)
def test_a_token_with_another_algorithm_or_malformed_claims_is_refused(
    change: Callable[[dict[str, Any], dict[str, Any]], None],
) -> None:
    f = fabric()
    doc = intent(A)
    token = _resigned(f.submit(doc).token, change, f.key)
    with pytest.raises(TokenRefused):
        f.check(token, doc)


def test_a_token_naming_a_grant_needs_the_grant_live() -> None:
    signer = LocalSigner.generate()
    doc = intent(A)
    claims = TokenClaims(
        "fabric://tx-1",
        act(A),
        A,
        4,
        "vrd-1",
        int(T0),
        int(T0 + 60),
        "allow",
        intent_digest(doc),
        "transport/action/set-modulation-profile@1.1.0",
        ("link-0041",),
        "grt-7",
    )
    token = run(issue(claims, signer))
    expected = LastMile(act(A), A, 4, {"fabric://tx-1": KeySet.of(signer.public_key())})
    with pytest.raises(TokenRefused, match="grant"):
        check_token(token, doc, expected, now=T0, used=MemoryUsedTokens(), grant_live=lambda g: False)
    assert check_token(
        token, doc, expected, now=T0, used=MemoryUsedTokens(), grant_live=lambda g: g == "grt-7"
    )


MUTATIONS: dict[str, Callable[[dict[str, Any]], None]] = {
    "parameters": lambda d: d["parameters"].update(profile="qam-4096"),
    "targets": lambda d: d.update(targets=["link-0042"]),
    "action": lambda d: d.update(actionType=POWER),
    "generation": lambda d: d["envelope"].update(generation=5),
    "producer": lambda d: d["envelope"].update(producer=B),
    "validity": lambda d: d["envelope"].update(validUntil=iso(T0 + 3600)),
    "urgency": lambda d: d["envelope"].update(urgency=2),
    "candidates": lambda d: d.update(
        candidates=[{"actionType": PROFILE, "targets": ["x"], "parameters": {}}]
    ),
}


@pytest.mark.property
@given(names=st.sets(st.sampled_from(sorted(MUTATIONS)), min_size=1))
@settings(max_examples=60, suppress_health_check=[HealthCheck.too_slow])
def test_fw_7_7_a_token_permits_only_the_intent_it_was_issued_for(names: set[str]) -> None:
    """The last-mile check relies on no upstream role: any change to the intent after its verdict fails it."""
    f = fabric()
    doc = intent(A)
    token = f.submit(doc).token
    changed = copy.deepcopy(doc)
    for name in names:
        MUTATIONS[name](changed)
    with pytest.raises(TokenRefused):
        f.check(token, changed)
    f.check(token, published(doc, "allow", token))


def test_the_digest_leaves_out_what_the_runtime_writes_after_mediation_and_ignores_layout() -> None:
    doc = intent(A)
    assert intent_digest(published(doc, "allow", "a.b.c")) == intent_digest(doc)
    reordered = json.loads(json.dumps(doc, sort_keys=True, indent=3))
    assert intent_digest(reordered) == intent_digest(doc)
    assert intent_digest(intent(A, parameters={"profile": "qam-32"})) != intent_digest(doc)


def test_the_key_set_round_trips_as_jwks_and_holds_ed25519_keys_alone() -> None:
    signer = LocalSigner.generate()
    keys = KeySet.of(signer.public_key())
    document = keys.to_jwks()
    (jwk,) = document["keys"]
    assert (jwk["kty"], jwk["crv"], jwk["alg"], jwk["kid"]) == ("OKP", "Ed25519", "EdDSA", signer.key_id)
    assert KeySet.from_jwks(document).get(signer.key_id) is not None
    for bad in (
        {"keys": [{"kty": "RSA", "kid": "k", "n": "x", "e": "AQAB"}]},
        {"keys": [jwk | {"alg": "ES256"}]},
        {},
    ):
        with pytest.raises(ValueError):
            KeySet.from_jwks(bad)


# The service over mutual TLS


class Pki:
    """A certificate authority of the test and X.509 SVIDs it issues."""

    def __init__(self) -> None:
        self._key = ec.generate_private_key(ec.SECP256R1())
        self._name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "u6g test authority")])
        now = datetime.datetime.now(datetime.UTC)
        self.root = (
            x509.CertificateBuilder()
            .subject_name(self._name)
            .issuer_name(self._name)
            .public_key(self._key.public_key())
            .serial_number(1)
            .not_valid_before(now - datetime.timedelta(minutes=5))
            .not_valid_after(now + datetime.timedelta(hours=1))
            .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
            .sign(self._key, hashes.SHA256())
            .public_bytes(serialization.Encoding.PEM)
        )

    @functools.cache  # noqa: B019
    def svid(self, identity: str, dns: str | None = None) -> tuple[bytes, bytes]:
        key = ec.generate_private_key(ec.SECP256R1())
        names: list[x509.GeneralName] = [x509.UniformResourceIdentifier(identity)]
        if dns is not None:
            names.insert(0, x509.DNSName(dns))
        now = datetime.datetime.now(datetime.UTC)
        cert = (
            x509.CertificateBuilder()
            .subject_name(x509.Name([]))
            .issuer_name(self._name)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(minutes=5))
            .not_valid_after(now + datetime.timedelta(hours=1))
            .add_extension(x509.SubjectAlternativeName(names), critical=True)
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .sign(self._key, hashes.SHA256())
        )
        pem = key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
        )
        return pem, cert.public_bytes(serialization.Encoding.PEM)


PKI = Pki()


async def over_tls[T](work: Callable[[Callable[[str], Any], Fabric], Awaitable[T]]) -> T:
    clock, signing = Clock(), Ed25519PrivateKey.generate()
    f = Fabric(
        clock,
        FabricService(Mediator(CONFIG, ACTIONS, wall=clock), LocalSigner(signing)),
        MemoryUsedTokens(),
        signing,
    )
    key, cert = PKI.svid(f"spiffe://{TRUST}/s/tx-1/mediator", dns="localhost")
    credentials = grpc.ssl_server_credentials(
        [(key, cert)], root_certificates=PKI.root, require_client_auth=True
    )
    server, port = serve(f.service, "localhost:0", credentials)
    await server.start()
    channels: list[grpc.aio.Channel] = []

    def stub(identity: str) -> Any:
        k, c = PKI.svid(identity)
        channel = grpc.aio.secure_channel(f"localhost:{port}", grpc.ssl_channel_credentials(PKI.root, k, c))
        channels.append(channel)
        return fabric_pb2_grpc.ConflictFabricStub(channel)

    try:
        return await work(stub, f)
    finally:
        for channel in channels:
            await channel.close()
        await server.stop(None)


def test_over_mutual_tls_the_platform_registers_and_the_decision_engine_gets_a_verdict_and_token() -> None:
    async def work(stub: Callable[[str], Any], f: Fabric) -> None:
        result = await stub(ADMISSION).Register(registration(A))
        assert result.status == fabric_pb2.RegistrationResult.COMPLETE
        doc = intent(A)
        verdict = await stub(de(A)).Submit(submission(doc))
        assert verdict.kind == fabric_pb2.Verdict.ALLOW
        f.check(verdict.token, published(doc, "allow", verdict.token))
        health = await stub(de(A)).Health(fabric_pb2.HealthRequest())
        assert health.status == fabric_pb2.HealthReply.SERVING and health.resolver == "reference"
        assert health.verdict_p99["domain"].ToNanoseconds() > 0

    run(over_tls(work))


def test_over_mutual_tls_refusals_carry_their_reason_code() -> None:
    async def work(stub: Callable[[str], Any], f: Fabric) -> list[tuple[grpc.StatusCode, str | None, str]]:
        await stub(ADMISSION).Register(registration(A))
        calls = [
            stub(de(B)).Submit(submission(intent(A))),
            stub(de(A)).Register(registration(A, generation=5)),
            stub(de(A)).Submit(submission(intent(A, generation=3))),
            stub(de(A)).Submit(fabric_pb2.Submission(intent_envelope=b"{}")),
        ]
        out = []
        for call in calls:
            with pytest.raises(grpc.aio.AioRpcError) as err:
                await call
            info = error_info(err.value.trailing_metadata())
            out.append((err.value.code(), reason_of(err.value), info.domain if info else ""))
        with pytest.raises(grpc.aio.AioRpcError) as unimplemented:
            await stub(de(A)).Screening(fabric_pb2.ScreeningRequest(instance=A, generation=4))
        assert unimplemented.value.code() == grpc.StatusCode.UNIMPLEMENTED
        return out

    assert run(over_tls(work)) == [
        (grpc.StatusCode.PERMISSION_DENIED, "FAB-IDENTITY", "u6g-mediator"),
        (grpc.StatusCode.PERMISSION_DENIED, "FAB-IDENTITY", "u6g-mediator"),
        (grpc.StatusCode.FAILED_PRECONDITION, "GEN-STALE", "u6g-mediator"),
        (grpc.StatusCode.INVALID_ARGUMENT, "FAB-MALFORMED", "u6g-mediator"),
    ]


def test_every_code_the_mediator_raises_is_an_entry_of_the_catalog() -> None:
    """The FAB- codes are entries of the catalog in the category mediation, and GEN-STALE in lifecycle."""
    import u6g_mediator.mediator as module

    codes = {v for k, v in vars(module).items() if k.startswith(("FAB_", "GEN_")) and isinstance(v, str)}
    index = build_index(load(ROOT / "catalog"))
    assert codes - set(index["reasonCodes"]) == set()
    category = {c: index["entries"][index["reasonCodes"][c]]["entry"]["category"] for c in codes}
    assert category == {c: "lifecycle" if c == "GEN-STALE" else "mediation" for c in codes}


SETTINGS = """
domain: tx-1
trustDomain: unity6g.example
platformServices: [admission, agenthost]
listen: 0.0.0.0:7443
tls: {certificate: /run/svid/tls.crt, key: /run/svid/tls.key, trustBundle: /run/svid/bundle.pem}
catalogIndex: /etc/u6g/catalog/index.json
signingKey: /run/u6g/fabric/key.pem
keySetOut: /run/u6g/fabric/jwks.json
streamLayer: u6g-stream-kafka-bootstrap.u6g-aeros.svc:9092
telemetry: {endpoint: "http://otel-collector.u6g-system.svc:4317", sampling: 0.1}
"""


def test_the_settings_name_every_field() -> None:
    text = SETTINGS
    settings_ = load_settings(text)
    assert settings_.config == CONFIG and settings_.listen == "0.0.0.0:7443"
    assert settings_.stream_layer == "u6g-stream-kafka-bootstrap.u6g-aeros.svc:9092"
    assert (settings_.collector, settings_.sampling) == ("http://otel-collector.u6g-system.svc:4317", 0.1)
    data = yaml.safe_load(text)
    spoils: list[Callable[[dict[str, Any]], object]] = [
        lambda d: d.pop("signingKey"),
        lambda d: d.pop("streamLayer"),
        lambda d: d["tls"].pop("key"),
        lambda d: d.update(extra=1),
        lambda d: d.pop("telemetry"),
        lambda d: d["telemetry"].pop("sampling"),
        lambda d: d["telemetry"].pop("endpoint"),
        lambda d: d["telemetry"].update(extra=1),
        lambda d: d["telemetry"].update(endpoint="otel-collector.u6g-system.svc:4317"),
        lambda d: d["telemetry"].update(endpoint="http://otel-collector.u6g-system.svc:4317/v1"),
        lambda d: d["telemetry"].update(sampling=1.5),
        lambda d: d["telemetry"].update(sampling=-0.1),
        lambda d: d["telemetry"].update(sampling=True),
        lambda d: d["telemetry"].update(sampling="0.1"),
    ]
    for spoil in spoils:
        changed = copy.deepcopy(data)
        spoil(changed)
        with pytest.raises(ValueError):
            load_settings(yaml.safe_dump(changed))


def test_the_endpoint_exports_its_telemetry_while_it_serves(monkeypatch: pytest.MonkeyPatch) -> None:
    """The process exports to its settings' Collector at their ratio, as the service u6g-fabric with the
    endpoint's domain, installs the export before it serves, and stops the export when serving ends, on a
    failure as well."""
    calls: list[Any] = []

    class Exported:
        def shutdown(self) -> None:
            calls.append("shutdown")

    def exporting(
        endpoint: str, service: str, attributes: Mapping[str, Any], *, sampling: float | None = None
    ) -> Exported:
        calls.append(("exporting", endpoint, service, dict(attributes), sampling))
        return Exported()

    async def serve_endpoint(settings: entry.Settings) -> None:
        calls.append("serve")
        raise RuntimeError("the endpoint stopped")

    monkeypatch.setattr(telemetry, "exporting", exporting)
    monkeypatch.setattr(telemetry, "install", lambda found: calls.append(("install", found)))
    monkeypatch.setattr(entry, "serve_endpoint", serve_endpoint)
    with pytest.raises(RuntimeError, match="stopped"):
        run(entry.run(load_settings(SETTINGS)))
    collector = "http://otel-collector.u6g-system.svc:4317"
    assert calls[0] == ("exporting", collector, "u6g-fabric", {"u6g.domain": "tx-1"}, 0.1)
    assert calls[1][0] == "install" and isinstance(calls[1][1], Exported)
    assert calls[2:] == ["serve", "shutdown"]


def points(reader: InMemoryMetricReader) -> dict[str, list[tuple[dict[str, Any], Any]]]:
    """The data points of each metric the reader holds, with their attributes."""
    found: dict[str, list[tuple[dict[str, Any], Any]]] = {}
    data = reader.get_metrics_data()
    for resource in data.resource_metrics if data is not None else ():
        for scope in resource.scope_metrics:
            for metric in scope.metrics:
                found[metric.name] = [(dict(p.attributes or {}), p) for p in metric.data.data_points]
    return found


def test_the_fabrics_dashboard_reads_its_verdict_latency_registrations_and_faults() -> None:
    """Section 23.2's verdict latency per mode, with the verdict's kind and a dry run's left out; 1 for each
    instance registered, with its generation, until it retires; the conformance faults the endpoint detected,
    by instance and kind; through a meter read in memory."""
    clock, key, reader = Clock(), Ed25519PrivateKey.generate(), InMemoryMetricReader()
    ticks = itertools.count()
    service = FabricService(
        mediator(clock),
        LocalSigner(key),
        clock=lambda: next(ticks) * 0.25,
        meter_provider=MeterProvider(metric_readers=[reader]),
    )
    f = Fabric(clock, service, MemoryUsedTokens(), key)
    assert f.submit(intent(A)).kind == fabric_pb2.Verdict.ALLOW
    run(service.Submit(submission(intent(B), dry_run=True), Context(de(B))))  # type: ignore[arg-type]
    for _ in range(2):
        assert f.submit(intent(B, targets=["link-0099"]), B).reason_code == "FAB-SCOPE-EXCEEDED"
    found = points(reader)
    latency = {
        p[0]["u6g.verdict"]: (p[0], p[1].count, p[1].sum)
        for p in found["u6g_fabric_verdict_latency_seconds"]
        if isinstance(p[1], HistogramDataPoint)
    }
    endpoint = {"u6g.domain": "tx-1", "u6g.mode": "domain"}
    assert latency == {
        "allow": ({**endpoint, "u6g.verdict": "allow"}, 1, 0.25),
        "deny": ({**endpoint, "u6g.verdict": "deny"}, 2, 0.5),
    }

    def values(name: str) -> list[tuple[dict[str, Any], float]]:
        return sorted(
            ((a, p.value) for a, p in points(reader)[name] if isinstance(p, NumberDataPoint)),
            key=lambda found: str(found[0]["u6g.instance"]),
        )

    assert values("u6g_fabric_registrations") == [
        ({"u6g.instance": A, "u6g.domain": "tx-1", "u6g.generation": 4}, 1),
        ({"u6g.instance": B, "u6g.domain": "tx-1", "u6g.generation": 4}, 1),
    ]
    assert values("u6g_conformance_faults_total") == [
        ({"u6g.instance": B, "u6g.domain": "tx-1", "u6g.kind": "scopeExceeded"}, 2)
    ]
    service.mediator.retire(B, 4, ADMISSION)
    assert [a["u6g.instance"] for a, _ in values("u6g_fabric_registrations")] == [A]


def test_the_endpoints_span_of_a_submission_joins_the_trace_the_mediation_client_sends() -> None:
    """Over gRPC: the Decision Engine's client (u6g.de.transport.GrpcFabric) sends the trace context current
    at the call, and the endpoint's span u6g.fabric.submit is its child, with the endpoint's domain and mode,
    the instance, its generation and the verdict; a call made outside any span starts a trace of its own, and
    a refused one carries the refusal's reason code."""
    exporter = InMemorySpanExporter()
    tracers = TracerProvider()
    tracers.add_span_processor(SimpleSpanProcessor(exporter))
    service = FabricService(
        mediator(Clock()),
        LocalSigner(Ed25519PrivateKey.generate()),
        identify=lambda _: de(A),
        tracer_provider=tracers,
    )

    async def work() -> tuple[int, int]:
        server = grpc.aio.server()
        fabric_pb2_grpc.add_ConflictFabricServicer_to_server(service, server)
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        channel = grpc.aio.insecure_channel(f"127.0.0.1:{port}")
        try:
            client = GrpcFabric(channel)
            with tracers.get_tracer("u6g.test").start_as_current_span("u6g.mediate") as mediate:
                await client.submit(submission(intent(A)), 5.0)
            await client.submit(submission(intent(A, targets=("link-0042",))), 5.0)
            with pytest.raises(FabricRefused):
                await client.submit(submission(intent(A, generation=3)), 5.0)
            found = mediate.get_span_context()
            return found.trace_id, found.span_id
        finally:
            await channel.close()
            await server.stop(None)

    trace_id, span_id = run(work())
    joined, alone, refused = [s for s in exporter.get_finished_spans() if s.name == "u6g.fabric.submit"]
    assert joined.parent is not None and (joined.parent.trace_id, joined.parent.span_id) == (
        trace_id,
        span_id,
    )
    assert joined.context is not None and joined.context.trace_id == trace_id
    assert dict(joined.attributes or {}) == {
        "u6g.domain": "tx-1",
        "u6g.mode": "domain",
        "u6g.instance": A,
        "u6g.generation": 4,
        "u6g.verdict": "allow",
        "u6g.reason": "FAB-NO-CONFLICT",
    }
    assert alone.parent is None and alone.context is not None and alone.context.trace_id != trace_id
    assert dict(refused.attributes or {})["u6g.reason"] == "GEN-STALE"


def test_decisions_name_their_instance_and_generation() -> None:
    d = mediator(Clock()).decide(submission(intent(A)), de(A))
    assert isinstance(d, Decision) and (d.instance, d.generation) == (A, 4)
