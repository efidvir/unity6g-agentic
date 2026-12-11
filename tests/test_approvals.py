"""Item 1.10, the approval service's runtimes' side (u6g_agenthost.approvals; specification Section 11.7,
Annex A's ApprovalService), on the reference agent realized against the stand-ins.

- A recommendation of an authority that emits decisions is kept until its intent's validity ends and answered
  with its ticket; the same intent again answers the same ticket.
- A recommendation without its form is refused with every problem; of an instance or generation the agent host
  does not hold, or of an authority that emits no decision, with its reason, over gRPC too.
- An approver approves or declines a recommendation that waits, once; an undecided one expires as its
  validity ends, one whose validity ended on arrival at once, and the expiries fall due as the service runs.
- WatchDecisions sends the decisions made before the watch, then each as it is made, of the instance's
  generation alone, and again to a watch that starts again; a watch of an instance not held is refused.
- End to end, an advisory Decision Engine's process recommends its intent, an approver approves it, and the
  intent goes out mediated with its approval's reference (tests/test_runtime_process.py).
- [FW] 3.4.7: over generated recommendations, decisions and passings of time, each recommendation is decided
  once, outside the agent: by an approver while its validity lasts, or by its expiry as it ends; and each
  watch receives each decision once (a property test)."""

import asyncio
import contextlib
import copy
import json
import re
import time
from datetime import UTC, datetime
from typing import Any

import grpc
import grpc.aio
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from test_copies import INSTANCE, realized, record
from test_mediator import intent
from test_realization import NOW
from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g.de import ApprovalsUnavailable, GrpcApprovals
from u6g.errors import reason_of
from u6g_agenthost.approvals import Approvals, ApprovalServicer, NotWaiting, RecommendationRefused
from u6g_agenthost.copies import Copies

GENERATION = 4
Decision = authority_pb2.ApprovalDecision


class Clock:
    def __init__(self) -> None:
        self.now = float(NOW)

    def __call__(self) -> float:
        return self.now


def document(validity: float = 60.0, formed: float = NOW, **changes: Any) -> dict[str, Any]:
    """An intent of the reference agent as its Decision Engine forms it, before mediation."""
    doc = intent(INSTANCE, generation=GENERATION, formed=formed, validity=validity)
    doc["envelope"].update(changes)
    return doc


def recommendation(
    doc: dict[str, Any] | None = None, *, instance: str = INSTANCE, generation: int = GENERATION
) -> authority_pb2.Recommendation:
    found = doc if doc is not None else document()
    return authority_pb2.Recommendation(
        instance=instance, generation=generation, intent_envelope=json.dumps(found).encode()
    )


def approvals_at(state: str) -> tuple[Copies, Approvals, Clock]:
    """The reference agent's copy at the state, and the approval service over it."""
    _, copies = realized()
    if state != "admittedNotActive":
        asyncio.run(copies.apply_record(asyncio.run(record(1, state))))
    clock = Clock()
    return copies, Approvals(copies, clock), clock


def test_a_recommendation_is_kept_until_its_validity_ends_and_answered_with_its_ticket() -> None:
    _, approvals, _ = approvals_at("advisory")
    doc = document()
    explained = recommendation(doc)
    explained.explanation.update({"drivers": ["rain fade"]})

    async def scenario() -> list[authority_pb2.RecommendationTicket]:
        return [
            await approvals.recommend(explained),
            await approvals.recommend(recommendation(doc)),
            await approvals.recommend(recommendation()),
        ]

    first, again, other = asyncio.run(scenario())
    assert re.fullmatch(r"rec-[0-9a-f]{32}", first.recommendation_id) and again == first
    assert other.recommendation_id != first.recommendation_id
    assert first.expires.ToDatetime(tzinfo=UTC) == datetime.fromtimestamp(NOW + 60, UTC)
    waiting = approvals.waiting(INSTANCE)
    assert [w.id for w in waiting] == [first.recommendation_id, other.recommendation_id]
    assert waiting[0].intent == doc["envelope"]["id"] and waiting[0].document == doc
    assert waiting[0].explanation == {"drivers": ["rain fade"]} and waiting[1].explanation is None
    assert approvals.waiting("tx-1/example.other/i-0001") == []


def test_a_recommendation_without_its_form_is_refused_with_every_problem() -> None:
    _, approvals, _ = approvals_at("advisory")
    targetless = document()
    del targetless["targets"]
    verdict = copy.deepcopy(document())
    verdict["envelope"]["verdict"] = {"kind": "allow", "ref": "vrd-0", "token": "a.b.c"}
    cases: list[tuple[authority_pb2.Recommendation, list[str]]] = [
        (
            authority_pb2.Recommendation(intent_envelope=b"[1]"),
            [
                "the recommendation names no instance",
                "the recommendation names no generation",
                "the intent is no JSON object",
            ],
        ),
        (recommendation(targetless), ["the intent's targets: Field required"]),
        (
            recommendation(document(producer="tx-1/example.link-capacity/i-0007")),
            [f"the intent's producer tx-1/example.link-capacity/i-0007 is not the instance {INSTANCE}"],
        ),
        (recommendation(document(generation=5)), ["the intent's generation 5 is not the generation 4"]),
        (
            recommendation(document(approval="apr-7c1e0d")),
            ["the intent carries an approval already"],
        ),
        (recommendation(verdict), ["the intent carries a verdict: it was mediated"]),
    ]
    for request, expected in cases:
        with pytest.raises(RecommendationRefused) as refused:
            asyncio.run(approvals.recommend(request))
        assert (refused.value.code, refused.value.reason) == (grpc.StatusCode.INVALID_ARGUMENT, "ING-SCHEMA")
        assert refused.value.problems == expected
    with pytest.raises(RecommendationRefused) as refused:
        asyncio.run(approvals.recommend(authority_pb2.Recommendation(instance=INSTANCE, generation=4)))
    assert refused.value.problems[0].startswith("the intent is no JSON document: ")
    assert approvals.waiting() == []


async def serving(approvals: Approvals) -> tuple[grpc.aio.Server, str]:
    server = grpc.aio.server()
    authority_pb2_grpc.add_ApprovalServiceServicer_to_server(ApprovalServicer(approvals), server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    return server, f"127.0.0.1:{port}"


@pytest.mark.parametrize(
    ("state", "request_", "expected"),
    [
        ("admittedNotActive", recommendation(), (grpc.StatusCode.FAILED_PRECONDITION, "PRE-AUTHORITY-STATE")),
        ("suspended", recommendation(), (grpc.StatusCode.FAILED_PRECONDITION, "PRE-AUTHORITY-STATE")),
        ("monitoringOnly", recommendation(), (grpc.StatusCode.FAILED_PRECONDITION, "PRE-AUTHORITY-STATE")),
        (
            "advisory",
            recommendation(document(generation=5), generation=5),
            (grpc.StatusCode.FAILED_PRECONDITION, "PRE-AUTHORITY-UNKNOWN"),
        ),
        (
            "advisory",
            authority_pb2.Recommendation(instance=INSTANCE, generation=4, intent_envelope=b"{}"),
            (grpc.StatusCode.INVALID_ARGUMENT, "ING-SCHEMA"),
        ),
    ],
)
def test_a_recommendation_of_an_authority_that_emits_no_decision_or_not_held_is_refused(
    state: str, request_: authority_pb2.Recommendation, expected: tuple[grpc.StatusCode, str]
) -> None:
    _, approvals, _ = approvals_at(state)

    async def scenario() -> tuple[grpc.StatusCode, str | None]:
        server, target = await serving(approvals)
        try:
            async with grpc.aio.insecure_channel(target) as channel:
                stub = authority_pb2_grpc.ApprovalServiceStub(channel)
                with pytest.raises(grpc.aio.AioRpcError) as raised:
                    await stub.Recommend(request_, timeout=5)
                return raised.value.code(), reason_of(raised.value)
        finally:
            await server.stop(None)

    assert asyncio.run(scenario()) == expected
    assert approvals.waiting() == []


@pytest.mark.parametrize("state", ["advisory", "closedLoopReduced", "closedLoopFull"])
def test_each_authority_that_emits_decisions_recommends(state: str) -> None:
    """A closed loop recommends under a situation's advisory response, as the advisory state does always."""
    _, approvals, _ = approvals_at(state)
    asyncio.run(approvals.recommend(recommendation()))
    assert len(approvals.waiting()) == 1


def test_an_approver_decides_a_recommendation_that_waits_once() -> None:
    _, approvals, clock = approvals_at("advisory")

    async def scenario() -> list[str]:
        return [(await approvals.recommend(recommendation())).recommendation_id for _ in range(2)]

    approved_one, declined_one = asyncio.run(scenario())
    clock.now += 10
    approved = approvals.decide(approved_one, approved=True, approver="operator-1")
    declined = approvals.decide(declined_one, approved=False, approver="operator-2")
    assert approved.kind == Decision.APPROVED and re.fullmatch(r"apr-[0-9a-f]{32}", approved.approval_ref)
    assert (approved.recommendation_id, approved.approver) == (approved_one, "operator-1")
    assert approved.at.ToDatetime(tzinfo=UTC) == datetime.fromtimestamp(NOW + 10, UTC)
    assert (declined.kind, declined.approval_ref, declined.approver) == (Decision.DECLINED, "", "operator-2")
    assert approvals.waiting() == []
    for recommendation_id in (approved_one, declined_one, "rec-0"):
        with pytest.raises(NotWaiting):
            approvals.decide(recommendation_id, approved=True, approver="operator-1")
    with pytest.raises(ValueError, match="names who decided"):
        approvals.decide(approved_one, approved=True, approver="")


def test_a_recommendation_undecided_as_its_validity_ends_expires() -> None:
    _, approvals, clock = approvals_at("advisory")

    async def scenario() -> list[str]:
        return [
            (await approvals.recommend(recommendation(document(validity=30.0)))).recommendation_id,
            (await approvals.recommend(recommendation(document(validity=60.0)))).recommendation_id,
        ]

    short, long = asyncio.run(scenario())
    clock.now += 29.9
    assert approvals.expire() == []
    clock.now += 0.1
    (expired,) = approvals.expire()
    assert (expired.recommendation_id, expired.kind, expired.approver) == (short, Decision.EXPIRED, "")
    with pytest.raises(NotWaiting):
        approvals.decide(short, approved=True, approver="operator-1")
    assert [w.id for w in approvals.waiting()] == [long]
    clock.now += 40
    with pytest.raises(NotWaiting):
        approvals.decide(long, approved=True, approver="operator-1")
    assert approvals.waiting() == []

    async def replayed() -> list[Decision]:
        watched = approvals.decisions(INSTANCE, GENERATION)
        with contextlib.suppress(TimeoutError):
            return [await asyncio.wait_for(anext(watched), 0.2)]
        return []

    assert asyncio.run(replayed()) == []  # forgotten as their validity ended


def test_a_recommendation_whose_validity_ended_on_arrival_expires_at_once() -> None:
    _, approvals, clock = approvals_at("advisory")
    clock.now += 61

    async def scenario() -> tuple[str, list[Decision]]:
        watched: list[Decision] = []

        async def watch() -> None:
            async for decision in approvals.decisions(INSTANCE, GENERATION):
                watched.append(decision)

        watching = asyncio.ensure_future(watch())
        await asyncio.sleep(0)
        ticket = await approvals.recommend(recommendation())
        for _ in range(3):
            await asyncio.sleep(0)
        watching.cancel()
        return ticket.recommendation_id, watched

    recommendation_id, watched = asyncio.run(scenario())
    assert [(d.recommendation_id, d.kind) for d in watched] == [(recommendation_id, Decision.EXPIRED)]
    assert approvals.waiting() == []


def test_the_expiries_fall_due_as_the_service_runs() -> None:
    _, copies = realized()
    asyncio.run(copies.apply_record(asyncio.run(record(1, "advisory"))))
    approvals = Approvals(copies, time.time)
    soon = intent(INSTANCE, generation=GENERATION, formed=time.time(), validity=0.3)

    async def scenario() -> list[Decision]:
        approvals.start()
        await asyncio.sleep(0.05)  # the service waits, with nothing to expire, until a recommendation arrives
        try:
            watched = approvals.decisions(INSTANCE, GENERATION)
            ticket = await approvals.recommend(recommendation(soon))
            decision = await asyncio.wait_for(anext(watched), 5)
            assert decision.recommendation_id == ticket.recommendation_id
            return [decision]
        finally:
            await approvals.stop()

    (decision,) = asyncio.run(scenario())
    assert decision.kind == Decision.EXPIRED and approvals.waiting() == []


async def read(call: Any) -> Decision:
    found = await asyncio.wait_for(call.read(), 5)
    assert isinstance(found, Decision)
    return found


def test_a_watch_receives_the_decisions_before_it_then_each_as_made_and_again_when_it_starts_again() -> None:
    _, approvals, _ = approvals_at("advisory")

    async def scenario() -> list[list[tuple[str, int]]]:
        server, target = await serving(approvals)
        tickets = [(await approvals.recommend(recommendation())).recommendation_id for _ in range(3)]
        approvals.decide(tickets[0], approved=False, approver="operator-1")
        seen: list[list[tuple[str, int]]] = []
        try:
            async with grpc.aio.insecure_channel(target) as channel:
                stub = authority_pb2_grpc.ApprovalServiceStub(channel)
                for later in (tickets[1], tickets[2]):
                    call = stub.WatchDecisions(
                        authority_pb2.WatchDecisionsRequest(instance=INSTANCE, generation=GENERATION)
                    )
                    first = await read(call)
                    approvals.decide(later, approved=True, approver="operator-2")
                    found = [first]
                    while len(found) < 2 + (later == tickets[2]):
                        found.append(await read(call))
                    seen.append([(d.recommendation_id, d.kind) for d in found])
                    call.cancel()
                other = stub.WatchDecisions(
                    authority_pb2.WatchDecisionsRequest(instance=INSTANCE, generation=5)
                )
                with pytest.raises(grpc.aio.AioRpcError) as raised:
                    await other.read()
                seen.append([(str(reason_of(raised.value)), raised.value.code().value[0])])
                with pytest.raises(ApprovalsUnavailable, match=r"^PRE-AUTHORITY-UNKNOWN: "):
                    async for _ in GrpcApprovals(channel).decisions(INSTANCE, 5):
                        pass
        finally:
            await server.stop(None)
        return seen

    first, second, refused = asyncio.run(scenario())
    assert [k for _, k in first] == [Decision.DECLINED, Decision.APPROVED]
    assert [k for _, k in second] == [Decision.DECLINED, Decision.APPROVED, Decision.APPROVED]
    assert first == second[:2] and approvals.waiting() == []
    assert refused == [("PRE-AUTHORITY-UNKNOWN", grpc.StatusCode.FAILED_PRECONDITION.value[0])]


# [FW] 3.4.7

STEPS = st.lists(
    st.one_of(
        st.tuples(st.just("recommend"), st.sampled_from([20.0, 40.0, 60.0])),
        st.tuples(st.just("approve"), st.integers(min_value=0, max_value=5)),
        st.tuples(st.just("decline"), st.integers(min_value=0, max_value=5)),
        st.tuples(st.just("wait"), st.sampled_from([5.0, 15.0, 30.0])),
        st.tuples(st.just("watch"), st.none()),
    ),
    max_size=20,
)


@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(steps=STEPS)
def test_fw_3_4_7_each_recommendation_is_decided_once_outside_the_agent_within_its_validity(
    steps: list[tuple[str, Any]],
) -> None:
    """[FW] 3.4.7: an advisory agent does not actuate; what it emits is a recommendation, and the party that
    decides whether anything follows lies outside it. Each recommendation is decided once: by an approver
    while its validity lasts, or by its expiry as it ends; and each watch receives each decision once."""
    _, approvals, clock = approvals_at("advisory")
    tickets: list[tuple[str, float]] = []
    made: dict[str, tuple[int, float]] = {}

    async def scenario() -> list[list[Decision]]:
        watches: list[list[Decision]] = []
        tasks = []

        async def watch(into: list[Decision]) -> None:
            async for decision in approvals.decisions(INSTANCE, GENERATION):
                into.append(decision)

        for step, value in steps:
            if step == "recommend":
                formed = document(validity=float(value), formed=clock.now)
                ticket = await approvals.recommend(recommendation(formed))
                tickets.append((ticket.recommendation_id, clock.now + float(value)))
            elif step in ("approve", "decline") and tickets:
                recommendation_id, _ = tickets[int(value) % len(tickets)]
                try:
                    decision = approvals.decide(
                        recommendation_id, approved=step == "approve", approver="operator-1"
                    )
                except NotWaiting:
                    continue
                made[recommendation_id] = (decision.kind, clock.now)
            elif step == "wait":
                clock.now += float(value)
                for decision in approvals.expire():
                    made[decision.recommendation_id] = (decision.kind, clock.now)
            elif step == "watch":
                watches.append([])
                tasks.append(asyncio.ensure_future(watch(watches[-1])))
            await asyncio.sleep(0)
        clock.now += 61
        for decision in approvals.expire():
            made[decision.recommendation_id] = (decision.kind, clock.now)
        await asyncio.sleep(0)
        for task in tasks:
            task.cancel()
        return watches

    watches = asyncio.run(scenario())
    ends = dict(tickets)
    assert set(made) == set(ends)
    for recommendation_id, (kind, at) in made.items():
        if kind == Decision.EXPIRED:
            assert at >= ends[recommendation_id]
        else:
            assert at < ends[recommendation_id]
    for watched in watches:
        ids = [d.recommendation_id for d in watched]
        assert len(ids) == len(set(ids))
        assert all(made[d.recommendation_id][0] == d.kind for d in watched)
