"""Item 1.10, the runtimes' events sent to their agent host on ReportEvent (u6g.runtime.events; specification
Sections 15.3 and 15.5, Annex A and Annex C.3).

- Each fault goes as its events: a conformance fault of Annex C.3 as CONFORMANCE_FAULT with its kind, a
  deadline overrun and a restart of the logic as their own kind beside it, a message refused as
  REJECTED_MESSAGE; the rest stays in the runtime. The table decides every kind of fault.
- Each capability's situations go as their kind of event where they have one, with their fields.
- The reporter sends the events in order, each until it is acknowledged, under one identity across its sends;
  an event refused for its form is dropped, and events the agent host cannot count yet wait; a full queue
  drops its oldest event waiting, and the event being sent goes on; drain waits for the acknowledgements; the
  authority client's AUTHORITY_UNKNOWN goes the same way.
- [FW] 9.4: over generated losses of sends and of acknowledgements, the agent host counts each event once, in
  the order reported (a property test).
- End to end, against the agent host's AuthorityService: a Decision Engine whose logic proposes outside its
  bounds is reduced at 5 conformance faults and suspended at 20, and stops deciding once its copy says so; an
  Actuator's unverified closures lower the copy with DEM-UNVERIFIED."""

import asyncio
import re
import time
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from typing import Any

import grpc
import grpc.aio
import pytest
from google.protobuf import json_format
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from redis_server import Server, running
from test_act_runtime import POWER
from test_act_runtime import copy_of as act_copy
from test_act_runtime import intent as signed_intent
from test_act_runtime import rig as act_rig
from test_copies import INSTANCE, realized, record, serve, spec, until
from test_de_runtime import Engine as DeEngine
from test_de_runtime import Logic as DeLogic
from test_de_runtime import insight, proposal
from u6g.act import ActuationEvent
from u6g.ae import AnalyticsEvent
from u6g.authority.client import AuthorityClient, AuthorityCopy
from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g.common.v1 import common_pb2
from u6g.de import DecisionEvent
from u6g.logic.v1 import logic_pb2
from u6g.ms import MonitoringEvent
from u6g.runtime import Fault, FaultKind
from u6g.runtime.events import EventReporter, Origin, event_of_situation, events_of_fault
from u6g.state import StateStore
from u6g_agenthost.demotion import DemotionEngine
from u6g_agenthost.holds import Holds
from u6g_agenthost.realized import Realized
from u6g_agenthost.service import AuthorityServicer, Events

Event = authority_pb2.RuntimeEvent
ORIGIN = Origin(INSTANCE, 4, "de")
AT = 1_765_000_000.0


def detail(event: Any) -> dict[str, Any]:
    found: dict[str, Any] = json_format.MessageToDict(event.detail)
    return found


@pytest.fixture(scope="module")
def server() -> Iterator[Server]:
    with running() as instance:
        yield instance


# Which events

FAULT_EVENTS = [
    (FaultKind.ING_ORIGIN, None, [Event.REJECTED_MESSAGE]),
    (FaultKind.ING_ENVELOPE, None, [Event.REJECTED_MESSAGE]),
    (FaultKind.ING_SCHEMA, None, [Event.REJECTED_MESSAGE]),
    (FaultKind.GEN_STALE, None, [Event.REJECTED_MESSAGE]),
    (FaultKind.DEADLINE_OVERRUN, None, [Event.CONFORMANCE_FAULT, Event.DEADLINE_OVERRUN]),
    (FaultKind.LOGIC_RESTARTED, None, [Event.CONFORMANCE_FAULT, Event.LOGIC_RESTARTED]),
    (FaultKind.LOGIC_ERROR, None, []),
    (FaultKind.POST_PLATFORM_FIELD, None, [Event.CONFORMANCE_FAULT]),
    (FaultKind.POST_CONTRACT, None, [Event.REJECTED_MESSAGE]),
    (FaultKind.POST_CONTRACT, "suppressedIntent", [Event.CONFORMANCE_FAULT]),
    (FaultKind.GATE_MODEL, None, []),
    (FaultKind.AE_UNDECLARED_TYPE, None, [Event.CONFORMANCE_FAULT]),
    (FaultKind.POST_BOUNDS, None, [Event.CONFORMANCE_FAULT]),
    (FaultKind.POST_SCOPE, None, [Event.CONFORMANCE_FAULT]),
    (FaultKind.POST_CONSTRAINT, None, [Event.CONFORMANCE_FAULT]),
    (FaultKind.POST_RATIONALE, None, [Event.CONFORMANCE_FAULT]),
    (FaultKind.POST_STABILITY, None, [Event.CONFORMANCE_FAULT]),
    (FaultKind.MS_OUT_OF_SCOPE, None, [Event.CONFORMANCE_FAULT]),
    (FaultKind.MS_SOURCE_SILENT, None, []),
    (FaultKind.MS_LATE, None, []),
    (FaultKind.ACT_LAST_MILE, "refusedToken", [Event.CONFORMANCE_FAULT]),
    (FaultKind.ACT_LAST_MILE, "refusedCommand", [Event.CONFORMANCE_FAULT]),
    (FaultKind.ACT_UNMAPPED, None, [Event.CONFORMANCE_FAULT]),
]


def test_the_table_decides_every_kind_of_fault() -> None:
    assert {kind for kind, _, _ in FAULT_EVENTS} == set(FaultKind)


def test_a_fault_carries_its_name_as_its_reason_code_where_the_name_is_one() -> None:
    unnamed = {FaultKind.DEADLINE_OVERRUN, FaultKind.LOGIC_RESTARTED, FaultKind.LOGIC_ERROR}
    assert {kind for kind in FaultKind if kind.reason_code is None} == unnamed
    assert all(kind.reason_code == kind.value for kind in set(FaultKind) - unnamed)


@pytest.mark.parametrize(
    ("kind", "conformance", "expected"),
    FAULT_EVENTS,
    ids=[f"{kind.value}-{conformance}" for kind, conformance, _ in FAULT_EVENTS],
)
def test_c_3_each_fault_goes_as_its_events(
    kind: FaultKind, conformance: str | None, expected: list[int]
) -> None:
    """Annex C.3: a fault with a kind of conformance fault counts against the agent as CONFORMANCE_FAULT, its
    kind in the detail; an overrun, a restart and a refused message go as their own kind as well."""
    fault = Fault(kind, "binding-1", "what failed", "inv-1", at=AT, conformance=conformance)
    found = events_of_fault(fault, ORIGIN)
    assert [e.kind for e in found] == expected
    shown = {"fault": kind.value, "binding": "binding-1", "detail": "what failed", "invocation": "inv-1"}
    if fault.conformance_kind is not None:
        shown["conformance"] = fault.conformance_kind
    for event in found:
        assert (event.instance, event.generation, event.capability) == (INSTANCE, 4, "de")
        assert event.reason_code == (kind.reason_code or "")
        assert event.at.ToNanoseconds() == int(AT * 1e9) and event.id == ""
        assert detail(event) == shown


SITUATION_EVENTS: list[tuple[str, Any, int | None]] = [
    (
        "ms",
        MonitoringEvent("sourceLost", "MS-SOURCE-SILENT", "haltPublication", source="tfs-1"),
        Event.BINDING_FAULT,
    ),
    ("ms", MonitoringEvent("sourceRegained", source="tfs-1"), None),
    (
        "ms",
        MonitoringEvent("outOfScope", "MS-OUT-OF-SCOPE", "link-0099 lies outside", object="link-0099"),
        None,
    ),
    (
        "ms",
        MonitoringEvent("late", "MS-LATE", "2026-12-11T10:00:00Z", metric="rsl", object="link-0041"),
        None,
    ),
    ("ms", MonitoringEvent("halted", "MS-SOURCE-SILENT", "2026-12-11T10:00:00Z", metric="rsl"), None),
    ("ms", MonitoringEvent("verifyRead", "", "link-0041: 2 metrics", object="link-0041"), None),
    ("ae", AnalyticsEvent("thinInput", "AE-THIN-INPUT", "noInsight", "coverage 0.4"), None),
    ("ae", AnalyticsEvent("modelUnavailable", "AE-MODEL-UNAVAILABLE", "lastKnown"), None),
    (
        "de",
        DecisionEvent("suppressed", "POST-BOUNDS", "suppressed", "qam-2048 beyond", "int-1"),
        Event.SUPPRESSED_INTENT,
    ),
    (
        "de",
        DecisionEvent("suppressed", "POST-SCOPE", "dropped", "link-0099", "int-2"),
        Event.SUPPRESSED_INTENT,
    ),
    (
        "de",
        DecisionEvent("budgetSpent", "PRE-BUDGET", "suppressed", "o-1: 3 of 3 within PT1H"),
        Event.SUPPRESSED_INTENT,
    ),
    (
        "de",
        DecisionEvent("budgetSpent", "PRE-BUDGET", "objectiveUnachievable", "o-1: the budget of 3 is spent"),
        Event.BUDGET_EXHAUSTED,
    ),
    ("de", DecisionEvent("budgetSpent", "PRE-BUDGET", "noAction", "the budget of ['o-1'] is spent"), None),
    ("de", DecisionEvent("authorityUnknown", "PRE-AUTHORITY-UNKNOWN", "noAction", "no snapshot"), None),
    (
        "de",
        DecisionEvent("unresolvedConflict", "FAB-RESOLVER-TIMEOUT", "abandon", "no verdict"),
        Event.MEDIATION_UNRESOLVED,
    ),
    ("de", DecisionEvent("deferred", "FAB-DEFER", "defer", "until 10:00:05Z", "int-3"), None),
    (
        "act",
        ActuationEvent("refused", "ACT-LAST-MILE", "tokenRefused: expired", intent="int-4"),
        Event.REJECTED_MESSAGE,
    ),
    (
        "act",
        ActuationEvent(
            "held",
            "ACT-HELD",
            "no reading",
            intent="int-5",
            target="link-0041",
            transaction="txn-1",
            escalation="noc",
        ),
        Event.TARGET_HELD,
    ),
    (
        "act",
        ActuationEvent("orphan", "", "released", target="link-0041", transaction="txn-2"),
        Event.TARGET_RELEASED,
    ),
    (
        "act",
        ActuationEvent(
            "closed",
            "ACT-UNVERIFIED",
            "the action type is declared unverifiable",
            intent="int-6",
            target="link-0041",
            transaction="txn-3",
            outcome="acknowledgedUnverified",
        ),
        Event.TRANSACTION_CLOSED,
    ),
    ("act", ActuationEvent("submitted", "", "attempt 1 of 2", intent="int-6", transaction="txn-3"), None),
    ("act", ActuationEvent("duplicate", "", "a repeat", intent="int-6"), None),
    ("act", ActuationEvent("queued", "", "on 1 targets", intent="int-7"), None),
    ("act", ActuationEvent("dryRun", "ACT-GATE", "link-0041: 1 commands translated", intent="int-8"), None),
    ("act", ActuationEvent("storeUnavailable", "", "connection refused", target="link-0041"), None),
]


@pytest.mark.parametrize(
    ("capability", "situation", "expected"),
    SITUATION_EVENTS,
    ids=[f"{c}-{s.situation}-{getattr(s, 'response', '')}" for c, s, _ in SITUATION_EVENTS],
)
def test_each_situation_goes_as_its_kind_of_event_with_its_fields(
    capability: str, situation: Any, expected: int | None
) -> None:
    found = event_of_situation(situation, Origin(INSTANCE, 4, capability), AT)
    if expected is None:
        assert found is None
        return
    assert found is not None and found.kind == expected and found.capability == capability
    assert found.reason_code == situation.reason_code and found.at.ToNanoseconds() == int(AT * 1e9)
    fields = {k: v for k, v in vars(situation).items() if k != "reason_code" and v not in (None, "")}
    assert detail(found) == fields


# How they travel


class Agent(authority_pb2_grpc.AuthorityServiceServicer):
    """An agent host answering ReportEvent as its script says: ok, unavailable, refused (the event's form),
    unknown (no copy of the generation yet), or held (the answer waits for its release)."""

    def __init__(self, *script: str) -> None:
        self.script = list(script)
        self.received: list[Any] = []
        self.release = asyncio.Event()

    async def WatchAuthority(self, request: Any, context: Any) -> Any:
        await context.abort(grpc.StatusCode.UNIMPLEMENTED, "events only")
        yield authority_pb2.AuthoritySnapshot()

    async def ReportEvent(self, request: Any, context: Any) -> authority_pb2.Ack:
        self.received.append(request)
        answer = self.script.pop(0) if self.script else "ok"
        if answer == "held":
            await self.release.wait()
        elif answer == "unavailable":
            await context.abort(grpc.StatusCode.UNAVAILABLE, "the agent host is restarting")
        elif answer == "refused":
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "the event carries no time")
        elif answer == "unknown":
            await context.abort(grpc.StatusCode.FAILED_PRECONDITION, "no copy of the generation yet")
        return authority_pb2.Ack(version=1)

    def details(self) -> list[str]:
        return [detail(e)["detail"] for e in self.received]


@asynccontextmanager
async def serving(servicer: authority_pb2_grpc.AuthorityServiceServicer) -> AsyncIterator[str]:
    server = grpc.aio.server()
    authority_pb2_grpc.add_AuthorityServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        yield f"127.0.0.1:{port}"
    finally:
        await server.stop(None)


@asynccontextmanager
async def reporting(reporter: EventReporter) -> AsyncIterator[EventReporter]:
    task = asyncio.ensure_future(reporter.run())
    try:
        yield reporter
    finally:
        await reporter.stop()
        await task


def reporter_of(target: str, **options: Any) -> EventReporter:
    return EventReporter(target, ORIGIN, retry=(0.001, 0.004), **options)


def bounds(n: int) -> Fault:
    """A proposal outside its bounds, a conformance fault: one event."""
    return Fault(FaultKind.POST_BOUNDS, "insights", f"proposal {n}")


def test_the_events_go_in_order_each_until_acknowledged_under_one_identity() -> None:
    agent = Agent("unavailable", "ok", "unknown", "unknown", "ok", "ok")  # type: ignore[abstract]

    async def scenario() -> EventReporter:
        async with serving(agent) as target, reporting(reporter_of(target)) as reporter:
            for n in range(3):
                reporter.fault(bounds(n))
            assert await reporter.drain(5)
            return reporter

    reporter = asyncio.run(scenario())
    assert agent.details() == ["proposal 0"] * 2 + ["proposal 1"] * 3 + ["proposal 2"]
    ids = [e.id for e in agent.received]
    assert ids[0] == ids[1] and ids[2] == ids[3] == ids[4] and len(set(ids)) == 3
    assert all(re.fullmatch(r"evt-[0-9a-f]{32}", i) for i in ids)
    assert (reporter.sent, reporter.dropped, reporter.pending) == (3, 0, 0)


def test_an_event_refused_for_its_form_is_dropped_and_the_next_goes() -> None:
    agent = Agent("refused", "ok")  # type: ignore[abstract]

    async def scenario() -> EventReporter:
        async with serving(agent) as target, reporting(reporter_of(target)) as reporter:
            reporter.fault(bounds(0))
            reporter.fault(bounds(1))
            assert await reporter.drain(5)
            return reporter

    reporter = asyncio.run(scenario())
    assert agent.details() == ["proposal 0", "proposal 1"]
    assert (reporter.sent, reporter.dropped, reporter.pending) == (1, 1, 0)


def test_a_full_queue_drops_its_oldest_event_waiting_and_the_event_being_sent_goes_on() -> None:
    agent = Agent("held")  # type: ignore[abstract]

    async def scenario() -> EventReporter:
        async with serving(agent) as target:
            waiting = reporter_of(target, keep=2)
            for n in range(3):
                waiting.fault(bounds(n))
            assert (waiting.pending, waiting.dropped) == (2, 1)
            async with reporting(waiting) as reporter:
                await until(lambda: len(agent.received) == 1)
                reporter.fault(bounds(3))
                reporter.fault(bounds(4))
                assert (reporter.pending, reporter.dropped) == (3, 2)
                agent.release.set()
                assert await reporter.drain(5)
                return reporter

    reporter = asyncio.run(scenario())
    assert agent.details() == ["proposal 1", "proposal 3", "proposal 4"]
    assert (reporter.sent, reporter.dropped, reporter.pending) == (3, 2, 0)


def test_drain_returns_once_the_time_passes_while_the_agent_host_is_out_of_reach() -> None:
    async def scenario() -> tuple[bool, int, float]:
        async with reporting(EventReporter("127.0.0.1:1", ORIGIN, retry=(0.01, 0.02))) as reporter:
            reporter.fault(bounds(0))
            started = time.monotonic()
            drained = await reporter.drain(0.3)
            return drained, reporter.pending, time.monotonic() - started

    drained, pending, waited = asyncio.run(scenario())
    assert not drained and pending == 1 and 0.3 <= waited < 2


def test_the_authority_clients_authority_unknown_goes_the_same_way() -> None:
    agent = Agent()  # type: ignore[abstract]

    async def scenario() -> None:
        async with serving(agent) as target, reporting(reporter_of(target)) as reporter:
            copy = AuthorityCopy(
                instance=INSTANCE,
                capability="de",
                generation=4,
                events=reporter.report,
                clock=time.monotonic,
                wall=lambda: AT,
            )
            copy.receive(authority_pb2.AuthoritySnapshot(instance=INSTANCE, generation=3, version=1))
            copy.view()
            assert await reporter.drain(5)

    asyncio.run(scenario())
    [event] = agent.received
    assert event.kind == Event.AUTHORITY_UNKNOWN and event.capability == "de" and event.id.startswith("evt-")
    assert detail(event) == {"reason": "a snapshot of generation 3, the runtime is of 4"}


def test_a_reporter_of_another_capability_is_refused() -> None:
    with pytest.raises(ValueError, match="the capability 'logic' is none of ms, ae, de, act"):
        EventReporter("127.0.0.1:1", Origin(INSTANCE, 4, "logic"))


# [FW] 9.4


class Lossy(AuthorityServicer):
    """The agent host's AuthorityService behind a network that loses sends ("before") and acknowledgements
    ("after"), one fate for each call in turn."""

    def __init__(self, copies: Any, events: Events, fates: list[str]) -> None:
        super().__init__(
            copies,
            events,
            DemotionEngine(copies, copies.cluster, copies.namespace, copies.clock),
            Holds(copies.cluster, copies, copies.namespace, copies.clock, asyncio.Lock()),
            Realized(copies.cluster, copies.namespace, "unity6g.example"),
        )
        self.fates = list(fates)

    async def ReportEvent(self, request: Any, context: Any) -> authority_pb2.Ack:
        fate = self.fates.pop(0) if self.fates else "ok"
        if fate == "before":
            await context.abort(grpc.StatusCode.UNAVAILABLE, "the send is lost")
        ack = await super().ReportEvent(request, context)
        if fate == "after":
            await context.abort(grpc.StatusCode.UNAVAILABLE, "the acknowledgement is lost")
        return ack


KINDS = {
    "conformanceFault": Event.CONFORMANCE_FAULT,
    "deadlineOverrun": Event.DEADLINE_OVERRUN,
    "suppressedIntent": Event.SUPPRESSED_INTENT,
    "transactionClosed": Event.TRANSACTION_CLOSED,
}


@settings(max_examples=30, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    kinds=st.lists(st.sampled_from(sorted(KINDS)), min_size=1, max_size=10),
    fates=st.lists(st.sampled_from(["ok", "before", "after"]), max_size=30),
)
def test_fw_9_4_the_agent_host_counts_each_event_once_whatever_the_network_loses(
    kinds: list[str], fates: list[str]
) -> None:
    """[FW] 9.4: demotion is automatic on the thresholds the grant declares, which takes each event of the
    runtimes counted once: whatever sends and acknowledgements the network loses, each event reported reaches
    the agent host's count once, in the order reported."""
    _, copies = realized()
    events = Events()

    async def scenario() -> None:
        async with (
            serving(Lossy(copies, events, fates)) as target,
            reporting(reporter_of(target)) as reporter,
        ):
            for n, kind in enumerate(kinds):
                reporter.report(ORIGIN.event(KINDS[kind], "", time.time(), {"n": str(n)}))
            assert await reporter.drain(20)

    asyncio.run(scenario())
    kept = events.latest[(INSTANCE, 4)]
    assert [detail(e)["n"] for e in kept] == [str(n) for n in range(len(kinds))]
    assert len({e.id for e in kept}) == len(kinds)
    for kind, value in KINDS.items():
        assert events.count(INSTANCE, 4, value) == kinds.count(kind)


# End to end, against the agent host's AuthorityService


def outside_bounds(request: logic_pb2.DecideRequest) -> list[logic_pb2.ProposedIntent]:
    """A logic that proposes a profile beyond its bounds on each insight's subject."""
    return [
        proposal(i.subject, parameters={"profile": "qam-2048"}, insights=[i.envelope.id])
        for i in request.insights
    ]


def test_15_5_a_decision_engine_proposing_outside_its_bounds_is_lowered_by_its_agent_host(
    server: Server,
) -> None:
    """Section 15.5 end to end: each proposal the post-gate suppresses reaches the agent host as a conformance
    fault; the reference agent's grant reduces the authority at 5 within the window and suspends the agent at
    20, each at once, and the Decision Engine watching the copy stops deciding once it is suspended."""
    w, copies = realized()
    events = Events()
    states: list[int] = []

    async def scenario() -> None:
        await copies.apply_record(await record(1, "closedLoopFull"))
        host, target = await serve(copies, events)
        reporter = reporter_of(target)
        client = AuthorityClient(
            target, instance=INSTANCE, capability="de", generation=4, events=reporter.report
        )
        tasks = [asyncio.ensure_future(reporter.run()), asyncio.ensure_future(client.run())]
        store = await StateStore.open(server.url, f"u6g:tx-1:tx-1-de-{uuid.uuid4().hex[:12]}:")
        try:
            await until(lambda: client.snapshot().state == common_pb2.CLOSED_LOOP_FULL)
            engine = DeEngine(store, logic=DeLogic(outside_bounds), authority=client, reporter=reporter)  # type: ignore[arg-type]
            for _ in range(5):
                await engine.feed(insight("link-0041"))
            await until(lambda: client.snapshot().state == common_pb2.CLOSED_LOOP_REDUCED)
            states.append(client.snapshot().state)
            for _ in range(15):
                await engine.feed(insight("link-0041"))
            await until(lambda: client.snapshot().state == common_pb2.SUSPENDED)
            states.append(client.snapshot().state)
            called = len(engine.logic.requests)
            await engine.feed(insight("link-0041"))
            assert len(engine.logic.requests) == called and engine.intents() == []
            assert (engine.events[-1].situation, engine.events[-1].response) == ("authorityState", "noAction")
            assert await reporter.drain(5)
        finally:
            await reporter.stop()
            await client.stop()
            await asyncio.gather(*tasks)
            await store.close()
            await host.stop(None)

    asyncio.run(scenario())
    assert states == [common_pb2.CLOSED_LOOP_REDUCED, common_pb2.SUSPENDED]
    assert (spec(w)["state"], spec(w)["cause"]) == ("suspended", "DEM-FAULT-RATE")
    assert events.count(INSTANCE, 4, Event.CONFORMANCE_FAULT) == 20
    assert events.count(INSTANCE, 4, Event.SUPPRESSED_INTENT) == 20
    faults = [e for e in events.latest[(INSTANCE, 4)] if e.kind == Event.CONFORMANCE_FAULT]
    assert {(e.reason_code, detail(e)["conformance"]) for e in faults} == {
        ("POST-BOUNDS", "suppressedIntent")
    }
    assert all(e.traceparent for e in faults)


def _unverifiable(data: dict[str, Any]) -> None:
    power = data["actuation"]["actions"][1]
    power["verification"] = {"method": "none"}
    power["ceiling"] = {"max": 5, "period": "PT1H"}


def test_15_5_an_actuators_unverified_closures_lower_the_copy_with_dem_unverified(server: Server) -> None:
    """Section 15.5 end to end: each closure goes as TRANSACTION_CLOSED with its outcome; the reference
    agent's grant reduces the authority at 3 unverified outcomes."""
    w, copies = realized()
    events = Events()

    async def scenario() -> None:
        await copies.apply_record(await record(1, "closedLoopFull"))
        host, target = await serve(copies, events)
        async with reporting(
            EventReporter(target, Origin(INSTANCE, 4, "act"), retry=(0.001, 0.004))
        ) as reporter:
            try:
                snapshot = act_copy(grants=[("grt-7", POWER, ["link-0041"])])
                async with act_rig(server, change=_unverifiable, snapshot=snapshot, reporter=reporter) as r:
                    for power in (20, 21, 22):
                        await r.send(await signed_intent(action=POWER, parameters={"powerDbm": power}))
                    await r.settle()
                assert await reporter.drain(5)
            finally:
                await host.stop(None)

    asyncio.run(scenario())
    assert (spec(w)["state"], spec(w)["cause"]) == ("closedLoopReduced", "DEM-UNVERIFIED")
    closed = [e for e in events.latest[(INSTANCE, 4)] if e.kind == Event.TRANSACTION_CLOSED]
    assert [(e.reason_code, detail(e)["outcome"], detail(e)["target"]) for e in closed] == [
        ("ACT-UNVERIFIED", "acknowledgedUnverified", "link-0041")
    ] * 3
