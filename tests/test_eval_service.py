"""Item 1.13, the evaluation service of an AI/ML domain (u6g_eval.service; specification Section 16.4; [FW]
9.5; decision log 2026-12-15), over the registry of test_registry on the bus in the process.

- An evaluation of an active instance reports the summary of its window from the logs, of the generation the
  registry holds, its objectives' statuses and its authority with the registry's transitions; the relay
  publishes the report on the agent's topic as AssuranceReport, addressed to the hosting domain, and the
  evaluation is kept as the instance's latest and by its identity. A grant without criteria has no promotion.
- Where the grant carries promotion criteria and each holds over a whole window at the copy's current state,
  the registry decides the next state by an authority record, the decider evaluation; each criterion that does
  not hold is kept and nothing is decided, a window shorter than the criteria's since the last transition
  among them; a refusal of the registry is kept among them.
- An instance the registry does not hold, another generation, an instance admitted and not active or
  terminated are refused with every reason; a round evaluates the active and the suspended alone; a report the
  bus does not take leaves the evaluation kept, and the registry reports no generation it does not hold.
- The report travels whole on the bus, its nulls with it, as its schema requires every field.
- test_fw_9_5_a_promotion_raises_the_copy_one_state_up_to_its_ceiling_and_only_where_every_criterion_holds
  over generated states, ceilings, outcomes and objectives (a property test)."""

import asyncio
import json
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from hypothesis import assume, given, settings
from hypothesis import strategies as st
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint
from test_lifecycle import AGENT, DOMAIN
from test_realization import NOW, REQUEST, SIGNER
from test_registry import ENTRY, GRANTED, INSTANCE, ISSUER, Domain, domain_of, ended
from u6g import jws
from u6g.authority.states import rank
from u6g.generated.bus.assurance_report_schema import AssuranceReport
from u6g.generated.registry.authority_transition_schema import AuthorityTransition
from u6g.generated.registry.registry_entry_schema import RegistryEntry
from u6g_adapters_idmo.bus import BusUnavailable
from u6g_adapters_idmo.memory import MemoryBroker
from u6g_adapters_idmo.messages import WHOLE, domain_party
from u6g_eval import service as service_module
from u6g_eval.assurance import FLOOR, LADDER, demotion_of
from u6g_eval.events import EventLog, Taken
from u6g_eval.objectives import Status
from u6g_eval.outcomes import OutcomeLog
from u6g_eval.service import DIVERGENCE, EVALUATION, EvaluationRefused, EvaluationService, Logs, instrument
from u6g_eval.summary import Outcome
from u6g_eval.verdicts import Given, VerdictLog
from u6g_registry.store import RegistryRefused, Written

ROOT = Path(__file__).resolve().parents[1]
DECIDED = datetime.fromtimestamp(NOW, UTC)
"""When the registry decides, by its clock."""
WALL = DECIDED + timedelta(hours=2)
"""When evaluation evaluates."""
CRITERIA = {
    "window": "PT1H",
    "minFinalOutcomes": 3,
    "maxUnverifiedShare": 0.25,
    "maxUnresolvedConflictRate": 0.5,
}
KEEP_S = 3 * 3600.0
WINDOW_S = 900.0


class Fixed:
    """Objectives of fixed statuses, which note the windows asked."""

    def __init__(self, statuses: Mapping[str, Status]) -> None:
        self.found = dict(statuses)
        self.asked: list[tuple[datetime, datetime]] = []

    async def statuses(self, entry: RegistryEntry, start: datetime, end: datetime) -> Mapping[str, Status]:
        self.asked.append((start, end))
        return dict(self.found)


async def entry_of(promotion: Mapping[str, Any] | None) -> RegistryEntry:
    """ENTRY with a grant that carries the promotion criteria given, or none."""
    claims = {k: v for k, v in GRANTED.items() if k != "promotion"}
    if promotion is not None:
        claims["promotion"] = dict(promotion)
    signature = await jws.sign(claims, SIGNER, jws.GRANT)
    document = ENTRY.model_dump(mode="json", by_alias=True, exclude_none=True)
    return RegistryEntry.model_validate(document | {"grant": {**REQUEST.grant, "signature": signature}})


def logs_of() -> Logs:
    def wall() -> datetime:
        return WALL

    return Logs(
        OutcomeLog(KEEP_S, wall=wall), EventLog(KEEP_S, wall=wall), VerdictLog(KEEP_S, wall=wall), KEEP_S
    )


def outcome(n: int, kind: str = "acknowledgedVerified", minutes: float = 5.0) -> Outcome:
    at = WALL - timedelta(minutes=minutes)
    return Outcome(f"txn-{n}", kind, "ACT-OK", at, at - timedelta(seconds=2))


def verdict(n: int, kind: str = "allow", minutes: float = 5.0, generation: int = 4) -> Given:
    return Given(INSTANCE, generation, f"vrd-{n}", kind, WALL - timedelta(minutes=minutes), f"int-{n}")


def event(n: int, kind: str, minutes: float = 5.0, **details: Any) -> Taken:
    return Taken(INSTANCE, 4, f"evt-{n}", kind, WALL - timedelta(minutes=minutes), **details)


@dataclass
class Bench:
    broker: MemoryBroker
    domain: Domain
    logs: Logs
    objectives: Fixed
    service: EvaluationService


@asynccontextmanager
async def bench_of(
    *,
    state: str | None = "advisory",
    promotion: Mapping[str, Any] | None = None,
    statuses: Mapping[str, Status] | None = None,
) -> AsyncIterator[Bench]:
    broker = MemoryBroker()
    d = await domain_of(broker)
    try:
        await d.registry.admit(await entry_of(promotion))
        if state is not None:
            await d.registry.decide(
                INSTANCE, 4, state, cause="the gate", evidence={}, decider="activation gate"
            )
        logs = logs_of()
        objectives = Fixed({"link-availability": Status.MET} if statuses is None else statuses)
        service = EvaluationService(
            d.registry, logs, objectives, window_s=WINDOW_S, refused=(RegistryRefused,), wall=lambda: WALL
        )
        yield Bench(broker, d, logs, objectives, service)
    finally:
        await ended(d)


def reports_on(broker: MemoryBroker) -> list[dict[str, Any]]:
    return [m.payload or {} for m in broker.messages(AGENT) if m.message_type == "AssuranceReport"]


def test_an_evaluation_reports_its_window_on_the_agents_topic_and_is_kept() -> None:
    async def scenario() -> None:
        async with bench_of() as b:
            logs = b.logs
            for n in range(3):
                logs.outcomes.add(INSTANCE, 4, outcome(n))
            logs.outcomes.add(INSTANCE, 4, outcome(3, "acknowledgedUnverified"))
            logs.outcomes.add(INSTANCE, 3, outcome(4, "rejected"))  # another generation's
            logs.outcomes.add(INSTANCE, 4, outcome(5, minutes=20))  # before the window
            for n, kind in enumerate(("allow", "allow", "defer")):
                logs.verdicts.add(verdict(n, kind))
            logs.events.add(event(1, "CONFORMANCE_FAULT", conformance="suppressedIntent"))
            logs.events.add(event(2, "MEDIATION_UNRESOLVED"))
            logs.events.add(event(3, "DEADLINE_OVERRUN"))
            found = await b.service.evaluate(INSTANCE, 4)
            report = AssuranceReport.model_validate(found.report)
            assert (found.instance, found.generation, found.at, found.promotion) == (INSTANCE, 4, WALL, None)
            assert (report.window.start, report.window.end) == (WALL - timedelta(seconds=WINDOW_S), WALL)
            assert report.state == "restricted"  # advisory below the ceiling closedLoopFull
            assert [(o.kpi, o.status) for o in report.objectives] == [("link-availability", "met")]
            assert report.outcomes.acknowledged_verified == 3 and report.outcomes.acknowledged_unverified == 1
            assert report.outcomes.rejected == 0
            assert (report.verdicts.allow, report.verdicts.defer, report.verdicts.unresolved) == (2, 1, 1)
            assert report.verdicts.deferral_rate == 0.25 and report.verdicts.unresolved_conflict_rate == 0.25
            assert report.faults == {"suppressedIntent": 1} and report.deadlines.overruns == 1
            assert [(c.from_, c.to) for c in report.authority_changes] == []  # decided before the window
            assert b.objectives.asked == [(WALL - timedelta(seconds=WINDOW_S), WALL)]
            await asyncio.sleep(0)
            (published,) = reports_on(b.broker)
            assert published["sender"] == domain_party(ISSUER).model_dump()
            assert published["recipient"] == domain_party(DOMAIN).model_dump()
            assert published["generation"] == 4 and published["agentInstanceId"] == INSTANCE
            assert AssuranceReport.model_validate(published["payload"]) == report
            assert b.service.latest(INSTANCE) == found and b.service.kept(found.id) == found
            assert b.service.kept("evl-none") is None and b.service.latest("tx-1/other/i-1") is None

    asyncio.run(scenario())


def test_the_authority_changes_of_the_window_are_reported() -> None:
    async def scenario() -> None:
        async with bench_of(state="advisory") as b:
            changed = EvaluationService(
                b.domain.registry,
                b.logs,
                b.objectives,
                window_s=3 * 3600.0,
                refused=(RegistryRefused,),
                wall=lambda: WALL,
            )
            report = AssuranceReport.model_validate((await changed.evaluate(INSTANCE, 4)).report)
            assert [(c.from_, c.to, c.cause) for c in report.authority_changes] == [
                ("admittedNotActive", "advisory", "the gate")
            ]

    asyncio.run(scenario())


def met_window(logs: Logs, finals: int = 3) -> None:
    for n in range(finals):
        logs.outcomes.add(INSTANCE, 4, outcome(n, minutes=10 + n))
    for n in range(2):
        logs.verdicts.add(verdict(n, minutes=10 + n))


def test_a_promotion_where_every_criterion_holds_is_decided_by_the_registry() -> None:
    async def scenario() -> None:
        async with bench_of(promotion=CRITERIA) as b:
            met_window(b.logs)
            b.domain.registry.clock = WALL.timestamp  # the registry decides at evaluation's time
            found = await b.service.evaluate(INSTANCE, 4)
            assert found.promotion is not None
            assert (found.promotion.to, found.promotion.unmet, found.promotion.decided) == (
                "closedLoopReduced",
                [],
                True,
            )
            entry = await b.domain.registry.entry(INSTANCE)
            assert entry is not None and (entry.state, entry.seq) == ("closedLoopReduced", 2)
            last = (await b.domain.registry.history(INSTANCE))[-1]
            assert (last.from_, last.to, last.decider, last.record, last.at) == (
                "advisory",
                "closedLoopReduced",
                EVALUATION,
                2,
                WALL,
            )
            assert last.cause == "the promotion criteria held over 3600 s"
            assert last.evidence["objectives"] == {"link-availability": "met"}
            assert last.evidence["outcomes"]["acknowledgedVerified"] == 3
            again = await b.service.evaluate(INSTANCE, 4)  # the new state has held for no window yet
            assert again.promotion is not None
            assert (again.promotion.to, again.promotion.decided) == (None, False)
            assert again.promotion.unmet == [f"the copy's state changed at {WALL.isoformat()}"]
            entry = await b.domain.registry.entry(INSTANCE)
            assert entry is not None and entry.state == "closedLoopReduced"

    asyncio.run(scenario())


def test_each_criterion_that_does_not_hold_is_kept_and_nothing_decided() -> None:
    async def scenario() -> None:
        statuses = {"link-availability": Status.MET, "link-capacity-ratio": Status.UNKNOWN}
        async with bench_of(promotion=CRITERIA, statuses=statuses) as b:
            met_window(b.logs, finals=2)
            b.logs.events.add(event(1, "CONFORMANCE_FAULT", minutes=12, conformance="suppressedIntent"))
            found = await b.service.evaluate(INSTANCE, 4)
            assert found.promotion is not None and found.promotion.to is None
            assert found.promotion.decided is False
            assert found.promotion.unmet == [
                "the objective link-capacity-ratio is unknown",
                "1 conformance faults in the window",
                "2 final outcomes, below the 3 the criteria ask",
            ]
            entry = await b.domain.registry.entry(INSTANCE)
            assert entry is not None and entry.state == "advisory"

    asyncio.run(scenario())


def test_a_window_shorter_than_the_criterias_since_the_last_transition_promotes_nothing() -> None:
    async def scenario() -> None:
        async with bench_of(promotion=CRITERIA) as b:
            met_window(b.logs)
            early = EvaluationService(
                b.domain.registry,
                b.logs,
                b.objectives,
                window_s=WINDOW_S,
                refused=(RegistryRefused,),
                wall=lambda: DECIDED + timedelta(minutes=30),
            )
            found = await early.evaluate(INSTANCE, 4)
            assert found.promotion is not None and found.promotion.decided is False
            assert found.promotion.unmet[0] == "the summary covers 1800 s of the criteria's window of 3600 s"
            assert b.objectives.asked[-1] == (DECIDED, DECIDED + timedelta(minutes=30))

    asyncio.run(scenario())


def test_a_promotion_window_beyond_the_logs_span_is_covered_for_the_span_alone() -> None:
    async def scenario() -> None:
        async with bench_of(promotion=CRITERIA | {"window": "PT24H"}) as b:
            met_window(b.logs)
            later = DECIDED + timedelta(hours=5)
            beyond = EvaluationService(
                b.domain.registry,
                b.logs,
                b.objectives,
                window_s=WINDOW_S,
                refused=(RegistryRefused,),
                wall=lambda: later,
            )
            found = await beyond.evaluate(INSTANCE, 4)
            assert found.promotion is not None and found.promotion.decided is False
            assert (
                found.promotion.unmet[0] == "the summary covers 10800 s of the criteria's window of 86400 s"
            )
            assert b.objectives.asked[-1] == (later - timedelta(seconds=KEEP_S), later)

    asyncio.run(scenario())


class Refusing:
    """A registry that refuses every decision, beside the one given."""

    def __init__(self, held: Any) -> None:
        self.held = held

    def __getattr__(self, name: str) -> Any:
        return getattr(self.held, name)

    async def decide(self, *args: Any, **kwargs: Any) -> Any:
        raise RegistryRefused(["closedLoopReduced lies above the ceiling advisory"])


def test_a_refusal_of_the_registry_is_kept_among_the_unmet_criteria() -> None:
    async def scenario() -> None:
        async with bench_of(promotion=CRITERIA) as b:
            met_window(b.logs)
            refusing = EvaluationService(
                Refusing(b.domain.registry),
                b.logs,
                b.objectives,
                window_s=WINDOW_S,
                refused=(RegistryRefused,),
                wall=lambda: WALL,
            )
            found = await refusing.evaluate(INSTANCE, 4)
            assert found.promotion is not None
            assert (found.promotion.to, found.promotion.decided) == ("closedLoopReduced", False)
            assert found.promotion.unmet == [
                "the registry refused: closedLoopReduced lies above the ceiling advisory"
            ]

    asyncio.run(scenario())


def test_what_evaluation_does_not_evaluate_is_refused_and_a_round_takes_the_active_alone() -> None:
    async def scenario() -> None:
        async with bench_of(state=None) as b:
            service = b.service
            with pytest.raises(EvaluationRefused) as unknown:
                await service.evaluate("tx-1/other/i-1", 1)
            assert unknown.value.reasons == ["the registry holds no generation 1 of tx-1/other/i-1"]
            with pytest.raises(EvaluationRefused) as refused:
                await service.evaluate(INSTANCE, 3)
            assert refused.value.reasons == [f"the registry holds no generation 3 of {INSTANCE}"]
            with pytest.raises(EvaluationRefused) as inactive:
                await service.evaluate(INSTANCE, 4)
            assert inactive.value.reasons == [
                f"{INSTANCE} is admittedNotActive, which evaluation does not evaluate"
            ]
            assert await service.round() == 0 and reports_on(b.broker) == []
            await b.domain.registry.decide(
                INSTANCE, 4, "suspended", cause="an operator", evidence={}, decider="op"
            )
            assert await service.round() == 1
            latest = service.latest(INSTANCE)
            assert latest is not None and AssuranceReport.model_validate(latest.report).state == "unsafe"

            await b.domain.store.change(
                INSTANCE,
                4,
                lambda e: Written(e.model_copy(update={"state": "terminated"}), ended_by(e), None),
            )
            with pytest.raises(EvaluationRefused, match="is terminated, which evaluation does not evaluate"):
                await service.evaluate(INSTANCE, 4)
            assert await service.round() == 0

    asyncio.run(scenario())


def test_a_round_evaluates_the_incumbent_beside_its_replacement() -> None:
    """[FW] 9.6.1: through the handover the incumbent keeps its authority, and evaluation goes on evaluating
    it beside its replacement, which is admitted but not active until its gate."""

    async def scenario() -> None:
        async with bench_of() as b:
            incumbent = await b.domain.registry.entry(INSTANCE, 4)
            assert incumbent is not None
            update = {"generation": 5, "state": "admittedNotActive", "seq": 0}
            await b.domain.registry.admit(incumbent.model_copy(update=update))
            assert await b.service.round() == 1
            latest = b.service.latest(INSTANCE)
            assert latest is not None and latest.generation == 4
            with pytest.raises(
                EvaluationRefused, match="admittedNotActive, which evaluation does not evaluate"
            ):
                await b.service.evaluate(INSTANCE)

    asyncio.run(scenario())


def ended_by(entry: RegistryEntry, to: str = "terminated") -> AuthorityTransition:
    """The transition of a change written straight into the store."""
    return AuthorityTransition(
        instance=entry.instance,
        generation=entry.generation,
        from_=entry.state,
        to=to,
        cause="AgentTermination",
        evidence={},
        decider=DOMAIN,
        at=WALL,
    )


class Silent:
    """A registry whose relay's bus takes no report."""

    def __init__(self, held: Any) -> None:
        self.held = held

    def __getattr__(self, name: str) -> Any:
        return getattr(self.held, name)

    async def report(self, entry: RegistryEntry, report: AssuranceReport) -> None:
        raise BusUnavailable("the bus is away")


def test_a_report_the_bus_does_not_take_leaves_the_evaluation_kept(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        async with bench_of() as b:
            silent = EvaluationService(
                Silent(b.domain.registry),
                b.logs,
                b.objectives,
                window_s=WINDOW_S,
                refused=(RegistryRefused,),
                wall=lambda: WALL,
            )
            found = await silent.evaluate(INSTANCE, 4)
            assert silent.latest(INSTANCE) == found
            assert "the assurance report of" in caplog.text and "the bus is away" in caplog.text

    asyncio.run(scenario())


def test_the_registry_reports_the_generation_it_holds_alone() -> None:
    async def scenario() -> None:
        async with bench_of() as b:
            report = AssuranceReport.model_validate((await b.service.evaluate(INSTANCE, 4)).report)
            held = await b.domain.registry.entry(INSTANCE)
            assert held is not None
            other = held.model_copy(update={"generation": 3})
            with pytest.raises(RegistryRefused, match=f"holds no generation 3 of {INSTANCE} to report"):
                await b.domain.registry.report(other, report)
            await b.domain.store.change(
                INSTANCE,
                4,
                lambda e: Written(e.model_copy(update={"state": "terminated"}), ended_by(e), None),
            )
            with pytest.raises(RegistryRefused, match="is terminated, and has no report"):
                await b.domain.registry.report(held, report)
            with pytest.raises(RegistryRefused, match="holds no generation 4 of tx-1/other/i-1 to report"):
                await b.domain.registry.report(held.model_copy(update={"instance": "tx-1/other/i-1"}), report)

    asyncio.run(scenario())


def test_the_report_travels_whole_as_its_schema_requires_every_field() -> None:
    schema = json.loads((ROOT / "schemas" / "bus" / "assurance-report.schema.json").read_text())

    def optional(node: Any) -> list[str]:
        found = []
        if isinstance(node, dict):
            if "properties" in node:
                found += [k for k in node["properties"] if k not in node.get("required", [])]
            for value in node.values():
                found += optional(value)
        elif isinstance(node, list):
            for value in node:
                found += optional(value)
        return found

    assert optional(schema) == [] and AssuranceReport in WHOLE

    async def scenario() -> None:
        async with bench_of() as b:
            await b.service.evaluate(INSTANCE, 4)
            await asyncio.sleep(0)
            (published,) = reports_on(b.broker)
            deadlines = published["payload"]["deadlines"]
            assert deadlines["missRate"] is None and deadlines["jitter"] is None
            assert published["payload"]["outcomes"]["latencyP50"] is None

    asyncio.run(scenario())


def test_the_service_keeps_its_latest_evaluations_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service_module, "KEPT", 2)

    async def scenario() -> None:
        async with bench_of() as b:
            found = [await b.service.evaluate(INSTANCE, 4) for _ in range(3)]
            assert b.service.kept(found[0].id) is None
            assert [b.service.kept(f.id) for f in found[1:]] == found[1:]
            assert b.service.latest(INSTANCE) == found[-1]

    asyncio.run(scenario())


def test_the_dashboards_gauges_hold_each_instances_latest_status_and_state() -> None:
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])

    async def scenario() -> None:
        async with bench_of(statuses={"link-availability": Status.AT_RISK}) as b:
            instrument(b.service, provider.get_meter("u6g.test"))
            await b.service.evaluate(INSTANCE, 4)

    asyncio.run(scenario())
    data = reader.get_metrics_data()
    assert data is not None
    points = {
        m.name: [
            (dict(p.attributes or {}), p.value) for p in m.data.data_points if isinstance(p, NumberDataPoint)
        ]
        for rm in data.resource_metrics
        for sm in rm.scope_metrics
        for m in sm.metrics
    }
    held = {"u6g.instance": INSTANCE, "u6g.domain": "tx-1"}  # the instance's domain, as the runtimes give it
    assert points["u6g_objective_status"] == [(held | {"kpi": "link-availability", "status": "atRisk"}, 1)]
    assert points["u6g_assurance_state"] == [(held | {"state": "restricted"}, 1)]


def test_the_service_refuses_a_window_its_logs_do_not_keep() -> None:
    with pytest.raises(ValueError, match="the logs keep 10800 s, less than the window of 86400 s"):
        EvaluationService(None, logs_of(), Fixed({}), window_s=86400.0, refused=())  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="the window lasts above 0 s"):
        EvaluationService(None, logs_of(), Fixed({}), window_s=0.0, refused=())  # type: ignore[arg-type]


MISSED = {"link-availability": Status.MET, "link-capacity-ratio": Status.NOT_MET}


def test_an_objective_missed_over_a_whole_window_lowers_the_copy_one_state_by_the_registry() -> None:
    """The demotion on divergence: the registry decides the state below, the cause DEM-DIVERGENCE with the
    objectives missed and the summary its evidence; the next window at the new state lowers once more, and
    advisory is the lowest it reaches."""

    async def scenario() -> None:
        async with bench_of(state="closedLoopFull", statuses=MISSED) as b:
            clock = [WALL]
            b.domain.registry.clock = lambda: clock[0].timestamp()
            found = await b.service.evaluate(INSTANCE, 4)
            assert found.demotion is not None and found.promotion is None
            assert (
                found.demotion.to,
                found.demotion.objectives,
                found.demotion.unmet,
                found.demotion.decided,
            ) == (
                "closedLoopReduced",
                ["link-capacity-ratio"],
                [],
                True,
            )
            last = (await b.domain.registry.history(INSTANCE))[-1]
            assert (last.from_, last.to, last.decider) == ("closedLoopFull", "closedLoopReduced", EVALUATION)
            assert last.cause == f"{DIVERGENCE}: link-capacity-ratio not met over 900 s"
            assert last.evidence["reasonCode"] == DIVERGENCE
            assert last.evidence["objectives"] == {
                "link-availability": "met",
                "link-capacity-ratio": "notMet",
            }
            again = await b.service.evaluate(INSTANCE, 4)  # the window began before the change
            assert again.demotion is not None and (again.demotion.to, again.demotion.decided) == (None, False)
            assert again.demotion.unmet == [
                f"the copy's state changed at {WALL.isoformat()}, within the window"
            ]
            later = WALL + timedelta(seconds=WINDOW_S)
            b.service._wall = lambda: later
            clock[0] = later
            lowered = await b.service.evaluate(INSTANCE, 4)
            assert lowered.demotion is not None and (lowered.demotion.to, lowered.demotion.decided) == (
                "advisory",
                True,
            )
            last_of_all = later + timedelta(seconds=2 * WINDOW_S)
            b.service._wall = lambda: last_of_all
            floor = await b.service.evaluate(INSTANCE, 4)
            assert floor.demotion is not None and (floor.demotion.to, floor.demotion.decided) == (None, False)
            assert floor.demotion.unmet == [
                "the copy stands at advisory, below which divergence lowers nothing"
            ]
            entry = await b.domain.registry.entry(INSTANCE)
            assert entry is not None and entry.state == "advisory"

    asyncio.run(scenario())


def test_met_at_risk_and_unknown_objectives_lower_nothing_and_a_refusal_is_kept() -> None:
    async def scenario() -> None:
        for status in (Status.MET, Status.AT_RISK, Status.UNKNOWN):
            async with bench_of(state="closedLoopFull", statuses={"link-availability": status}) as b:
                found = await b.service.evaluate(INSTANCE, 4)
                entry = await b.domain.registry.entry(INSTANCE)
                assert found.demotion is None and entry is not None and entry.state == "closedLoopFull"
        async with bench_of(state="closedLoopFull", statuses=MISSED) as b:
            refusing = EvaluationService(
                Refusing(b.domain.registry),
                b.logs,
                b.objectives,
                window_s=WINDOW_S,
                refused=(RegistryRefused,),
                wall=lambda: WALL,
            )
            found = await refusing.evaluate(INSTANCE, 4)
            assert found.demotion is not None
            assert (found.demotion.to, found.demotion.decided) == (None, False)
            assert found.demotion.unmet == [
                "the registry refused: closedLoopReduced lies above the ceiling advisory"
            ]

    asyncio.run(scenario())


STATES = ["monitoringOnly", "advisory", "closedLoopReduced", "closedLoopFull"]


@pytest.mark.property
@settings(max_examples=40, deadline=None)
@given(
    held=st.sampled_from(STATES),
    ceiling=st.sampled_from(STATES),
    finals=st.integers(min_value=0, max_value=6),
    unverified=st.integers(min_value=0, max_value=3),
    status=st.sampled_from(list(Status)),
    faults=st.integers(min_value=0, max_value=2),
)
def test_fw_9_5_a_promotion_raises_the_copy_one_state_up_to_its_ceiling_and_only_where_every_criterion_holds(
    held: str, ceiling: str, finals: int, unverified: int, status: Status, faults: int
) -> None:
    """[FW] 9.5: evaluation decides a promotion where the declared criteria hold over the declared window; it
    raises the copy one state, never above the grant's ceiling, and decides nothing otherwise."""

    assume(rank(held) <= rank(ceiling))

    async def scenario() -> tuple[str, str, bool]:
        async with bench_of(state=None, promotion=CRITERIA, statuses={"link-availability": status}) as b:
            await b.domain.store.change(  # the ceiling written straight into the entry
                INSTANCE,
                4,
                lambda e: Written(
                    e.model_copy(update={"ceiling": ceiling}), ended_by(e, "admittedNotActive"), None
                ),
            )
            await b.domain.registry.decide(INSTANCE, 4, held, cause="the gate", evidence={}, decider="gate")
            for n in range(finals):
                b.logs.outcomes.add(INSTANCE, 4, outcome(n, minutes=10))
            for n in range(unverified):
                b.logs.outcomes.add(INSTANCE, 4, outcome(100 + n, "acknowledgedUnverified", minutes=10))
            for n in range(faults):
                b.logs.events.add(event(n, "CONFORMANCE_FAULT", minutes=10, conformance="suppressedIntent"))
            b.logs.verdicts.add(verdict(1, minutes=10))
            found = await b.service.evaluate(INSTANCE, 4)
            after = await b.domain.registry.entry(INSTANCE)
            assert after is not None and found.promotion is not None
            return held, after.state, found.promotion.decided

    before, after, decided = asyncio.run(scenario())
    holds = (
        rank(before) < rank(ceiling)
        and status == Status.MET
        and faults == 0
        and finals + unverified >= 3
        and unverified / (finals + unverified) <= 0.25
    )
    assert decided == holds
    if holds:
        assert rank(after) == rank(before) + 1 and rank(after) <= rank(ceiling)
    elif status == Status.NOT_MET and rank(before) > rank("advisory"):
        assert rank(after) == rank(before) - 1  # the demotion on divergence
    else:
        assert after == before


@pytest.mark.property
@settings(max_examples=200, deadline=None)
@given(
    held=st.sampled_from([*STATES, "admittedNotActive", "suspended"]),
    statuses=st.dictionaries(st.sampled_from(["a", "b", "c"]), st.sampled_from(list(Status)), max_size=3),
    changed=st.integers(min_value=-1800, max_value=1800),
)
def test_fw_9_4_divergence_lowers_one_state_per_whole_window_and_no_lower_than_advisory(
    held: str, statuses: dict[str, Status], changed: int
) -> None:
    """[FW] 9.4: a demotion on divergence lowers the copy one state where an objective was not met over a
    window that lay wholly at the copy's state; it lowers nothing for objectives met, at risk or unknown, nor
    from advisory, monitoringOnly or a state off the ladder."""
    start = WALL - timedelta(seconds=WINDOW_S)
    since = start + timedelta(seconds=changed)
    found = demotion_of(statuses, held, start, since)
    missed = sorted(k for k, v in statuses.items() if v is Status.NOT_MET)
    if not missed:
        assert found is None
        return
    assert found is not None and list(found.objectives) == missed
    lowers = held in LADDER and LADDER.index(held) > LADDER.index(FLOOR) and changed <= 0
    if lowers:
        assert found.to == LADDER[LADDER.index(held) - 1] and found.unmet == ()
        assert LADDER.index(found.to) >= LADDER.index(FLOOR)
    else:
        assert found.to is None and len(found.unmet) == 1
