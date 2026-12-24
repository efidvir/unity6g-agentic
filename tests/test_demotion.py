"""Work item 1.10, the demotion engine (u6g_agenthost.demotion) and the thresholds the grant declares
(u6g_agenthost.grant), on the reference agent realized against the stand-ins, its copy raised to the closed
loop at full authority by a signed record.

- A grant names its demotion thresholds; a grant without them, or with ones that do not hold, is refused with
  every reason.
- Conformance faults beyond the rate reduce the authority and then suspend the agent, each lowering at once
  with DEM-FAULT-RATE and reported; deadline overruns lower with DEM-LATENCY, unverified outcomes with
  DEM-UNVERIFIED, and other events count for nothing.
- Events count within the window alone; a copy lowered already stays as it is; an event of another generation
  or instance lowers nothing; ReportEvent acknowledges with the lowered copy's version, and a repeat of an
  event counted lowers nothing.
- Section 15.5: over generated sequences of events, the copy is lowered at once to the lowest state whose
  threshold holds, and the events never raise it (a property test).
- The alert's counter: each lowering by its trigger and state, and nothing for an event that lowers
  nothing."""

import asyncio
import bisect
import itertools
from collections.abc import Callable
from typing import Any

import grpc
import grpc.aio
import pytest
from google.protobuf import timestamp_pb2
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint
from test_copies import INSTANCE, realized, record, serve, spec
from test_realization import GRANT, KEYS, NOW, SIGNER, World
from u6g import jws
from u6g.authority.states import rank
from u6g.authority.v1 import authority_pb2, authority_pb2_grpc
from u6g_agenthost.copies import Copies
from u6g_agenthost.demotion import CAUSES, DemotionEngine
from u6g_agenthost.grant import GRANT as GRANT_TYPE
from u6g_agenthost.grant import GrantRefused, verify_grant
from u6g_agenthost.service import Events

Event = authority_pb2.RuntimeEvent
IDS = itertools.count(1)
FAULT, OVERRUN, BINDING = Event.CONFORMANCE_FAULT, Event.DEADLINE_OVERRUN, Event.BINDING_FAULT
THRESHOLDS = GRANT.demotion["thresholds"]


def event(
    kind: "authority_pb2.RuntimeEvent.Kind.ValueType",
    offset: float,
    *,
    reason: str = "",
    generation: int = 4,
    instance: str = INSTANCE,
) -> Any:
    at = timestamp_pb2.Timestamp()
    at.FromNanoseconds(round((NOW + offset) * 1e9))
    return Event(
        instance=instance,
        generation=generation,
        capability="de",
        kind=kind,
        reason_code=reason,
        at=at,
        id=f"evt-{next(IDS)}",
    )


def unverified(offset: float) -> Any:
    return event(Event.TRANSACTION_CLOSED, offset, reason="ACT-UNVERIFIED")


def raised() -> tuple[World, Copies, DemotionEngine]:
    """The reference agent's copy at the closed loop with full authority, and the engine over it."""
    w, copies = realized()
    asyncio.run(copies.apply_record(asyncio.run(record(1, "closedLoopFull"))))
    return w, copies, DemotionEngine(copies, w.cluster, "u6g-agents", lambda: NOW)


def run(engine: DemotionEngine, events: list[Any]) -> list[int | None]:
    async def each() -> list[int | None]:
        return [await engine.event(e) for e in events]

    return asyncio.run(each())


# The grant's thresholds


def verified(claims: dict[str, Any]) -> list[str]:
    """The reasons a grant of these claims is refused, none where it is verified."""
    token = asyncio.run(jws.sign(claims, SIGNER, GRANT_TYPE))
    try:
        verify_grant(
            {"registry": "aiml-1", "ref": "grt-0042", "signature": token},
            KEYS,
            request="0042",
            instance=INSTANCE,
            generation=4,
            descriptor=GRANT.descriptor,
            now=NOW,
        )
    except GrantRefused as err:
        return err.reasons
    return []


@pytest.mark.parametrize(
    ("demotion", "expected"),
    [
        (None, ["the grant's demotion is an object with its window and its thresholds"]),
        (
            {"window": "P1M", "thresholds": []},
            ["the grant's demotion window 'P1M' is not a duration of fixed length above zero"],
        ),
        (
            {"window": "PT0S", "thresholds": []},
            ["the grant's demotion window 'PT0S' is not a duration of fixed length above zero"],
        ),
        ({"window": "PT1H"}, ["the grant's demotion thresholds are a list"]),
        (
            {
                "window": "PT1H",
                "thresholds": [{"trigger": "divergence", "count": True, "state": "terminated"}],
            },
            [
                "the grant's demotion threshold 0 counts 'divergence', none of conformanceFaults, "
                "deadlineOverruns, unverifiedOutcomes",
                "the grant's demotion threshold 0 has the count True; a whole number above 0 is due",
                "the grant's demotion threshold 0 lowers to 'terminated', none of closedLoopReduced, "
                "advisory, monitoringOnly, suspended",
            ],
        ),
        (
            {
                "window": "PT1H",
                "thresholds": [{"trigger": "conformanceFaults", "count": 0, "state": "advisory"}],
            },
            ["the grant's demotion threshold 0 has the count 0; a whole number above 0 is due"],
        ),
    ],
)
def test_a_grant_without_its_demotion_thresholds_or_with_ones_that_do_not_hold_is_refused(
    demotion: dict[str, Any] | None, expected: list[str]
) -> None:
    claims = GRANT.claims()
    assert verified(claims) == []
    if demotion is None:
        del claims["demotion"]
    else:
        claims["demotion"] = demotion
    assert verified(claims) == expected


def test_an_empty_list_of_thresholds_is_a_grant_whose_copy_no_event_lowers() -> None:
    claims = GRANT.claims() | {"demotion": {"window": "PT1H", "thresholds": []}}
    assert verified(claims) == []


# The engine


def test_conformance_faults_beyond_the_rate_reduce_the_authority_then_suspend_the_agent() -> None:
    w, _, engine = raised()
    versions = run(engine, [event(FAULT, i) for i in range(4)])
    assert versions == [None] * 4 and spec(w)["state"] == "closedLoopFull"
    [version] = run(engine, [event(FAULT, 4)])
    assert (spec(w)["state"], spec(w)["cause"], spec(w)["version"]) == (
        "closedLoopReduced",
        "DEM-FAULT-RATE",
        3,
    )
    assert version == 3
    assert w.reports.events[-1][3]["to"] == "closedLoopReduced"
    assert w.reports.events[-1][3]["cause"] == "DEM-FAULT-RATE"
    assert run(engine, [event(FAULT, 5 + i) for i in range(14)]) == [None] * 14
    [version] = run(engine, [event(FAULT, 19)])
    assert (spec(w)["state"], spec(w)["cause"], version) == ("suspended", "DEM-FAULT-RATE", 4)


def test_the_alert_counts_each_lowering_by_its_trigger_and_state() -> None:
    w, copies, _ = raised()
    reader = InMemoryMetricReader()
    engine = DemotionEngine(
        copies, w.cluster, "u6g-agents", lambda: NOW, meter_provider=MeterProvider(metric_readers=[reader])
    )
    run(engine, [event(FAULT, i) for i in range(5)] + [event(BINDING, 5)])
    run(engine, [event(FAULT, 6 + i) for i in range(15)])  # the twentieth fault suspends the agent
    data = reader.get_metrics_data()
    assert data is not None
    found = sorted(
        (
            (dict(p.attributes or {}), p.value)
            for r in data.resource_metrics
            for s in r.scope_metrics
            for m in s.metrics
            if m.name == "u6g_demotions_total"
            for p in m.data.data_points
            if isinstance(p, NumberDataPoint)
        ),
        key=str,
    )
    lowered = {
        "u6g.instance": INSTANCE,
        "u6g.domain": "tx-1",
        "u6g.generation": 4,
        "trigger": "conformanceFaults",
    }
    assert found == sorted(
        [({**lowered, "state": "closedLoopReduced"}, 1), ({**lowered, "state": "suspended"}, 1)], key=str
    )


@pytest.mark.parametrize(
    ("events", "state", "cause"),
    [
        ([event(OVERRUN, i) for i in range(10)], "closedLoopReduced", "DEM-LATENCY"),
        ([unverified(i) for i in range(3)], "closedLoopReduced", "DEM-UNVERIFIED"),
        ([event(BINDING, i) for i in range(40)], "closedLoopFull", "evaluation ev-0042-1"),
        ([event(OVERRUN, i) for i in range(9)], "closedLoopFull", "evaluation ev-0042-1"),
    ],
)
def test_each_trigger_lowers_with_its_reason_code_and_other_events_count_for_nothing(
    events: list[Any], state: str, cause: str
) -> None:
    w, _, engine = raised()
    run(engine, events)
    assert (spec(w)["state"], spec(w)["cause"]) == (state, cause)


def test_events_count_within_the_window_alone() -> None:
    w, _, engine = raised()
    run(engine, [event(FAULT, i) for i in range(4)] + [event(FAULT, 3601 + i) for i in range(4)])
    assert spec(w)["state"] == "closedLoopFull"
    run(engine, [event(FAULT, 3605)])
    assert spec(w)["state"] == "closedLoopReduced"


def test_a_copy_lowered_already_stays_as_it_is() -> None:
    w, copies, engine = raised()
    asyncio.run(copies.lower(INSTANCE, 4, "advisory", "DEM-DIVERGENCE"))
    before = dict(spec(w))
    assert run(engine, [event(FAULT, i) for i in range(5)]) == [None] * 5
    assert spec(w) == before
    run(engine, [event(FAULT, 5 + i) for i in range(15)])
    assert (spec(w)["state"], spec(w)["cause"]) == ("suspended", "DEM-FAULT-RATE")


def test_an_event_of_another_generation_or_instance_lowers_nothing() -> None:
    w, _, engine = raised()
    other = "tx-1/example.link-assurance/i-0043"
    run(
        engine,
        [event(FAULT, i, generation=3) for i in range(20)]
        + [event(FAULT, i, instance=other) for i in range(20)],
    )
    assert spec(w)["state"] == "closedLoopFull"


def test_report_event_acknowledges_with_the_lowered_copys_version() -> None:
    w, copies, _ = raised()

    async def scenario() -> list[int]:
        server, target = await serve(copies, Events())
        try:
            async with grpc.aio.insecure_channel(target) as channel:
                stub = authority_pb2_grpc.AuthorityServiceStub(channel)
                return [(await stub.ReportEvent(event(FAULT, i), timeout=5)).version for i in range(5)]
        finally:
            await server.stop(None)

    assert asyncio.run(scenario()) == [2, 2, 2, 2, 3]
    assert (spec(w)["state"], spec(w)["cause"]) == ("closedLoopReduced", "DEM-FAULT-RATE")


def test_a_repeat_of_an_event_counted_lowers_nothing() -> None:
    """A runtime sends an event again where its acknowledgement was lost: the repeat counts for nothing, here
    as the fifth conformance fault, at which the reference agent's grant reduces the authority."""
    w, copies, _ = raised()

    async def scenario() -> list[int]:
        server, target = await serve(copies, Events())
        try:
            async with grpc.aio.insecure_channel(target) as channel:
                stub = authority_pb2_grpc.AuthorityServiceStub(channel)
                sent = [event(FAULT, i) for i in range(4)]
                return [(await stub.ReportEvent(e, timeout=5)).version for e in [*sent, sent[-1]]]
        finally:
            await server.stop(None)

    assert asyncio.run(scenario()) == [2] * 5
    assert spec(w)["state"] == "closedLoopFull"


# Section 15.5

KINDS: dict[str, Callable[[float], Any]] = {
    "conformanceFaults": lambda at: event(FAULT, at),
    "deadlineOverruns": lambda at: event(OVERRUN, at),
    "unverifiedOutcomes": unverified,
    "other": lambda at: event(BINDING, at),
}
EVENTS = st.lists(
    st.tuples(st.sampled_from(sorted(KINDS)), st.floats(min_value=0, max_value=1800, allow_nan=False)),
    max_size=60,
)


@pytest.mark.property
@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(EVENTS)
def test_15_5_the_copy_is_lowered_at_once_to_the_lowest_state_whose_threshold_holds(
    steps: list[tuple[str, float]],
) -> None:
    """Section 15.5: demotion is automatic on the thresholds the grant declares and takes effect at once; the
    copy holds, after each event, the lowest of its state before and the states whose thresholds the event's
    trigger holds over the window that ends with its latest event, and the events never raise it."""
    w, _, engine = raised()
    window = 3600.0
    expected = "closedLoopFull"
    times: dict[str, list[float]] = {trigger: [] for trigger in KINDS}
    at = 0.0
    for kind, step in steps:
        at += step
        [version] = run(engine, [KINDS[kind](at)])
        if kind in CAUSES:
            bisect.insort(times[kind], at)
            del times[kind][: bisect.bisect_left(times[kind], times[kind][-1] - window)]
            holding = [
                t["state"] for t in THRESHOLDS if t["trigger"] == kind and len(times[kind]) >= t["count"]
            ]
            lowest = min([expected, *holding], key=rank)
            if rank(lowest) < rank(expected):
                expected = lowest
                assert version == spec(w)["version"] and spec(w)["cause"] == CAUSES[kind]
            else:
                assert version is None
        assert spec(w)["state"] == expected
