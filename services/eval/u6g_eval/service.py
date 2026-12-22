"""The evaluation service of an AI/ML domain (specification Section 16.4; [FW] 9.5; decision log 2026-12-13
and 2026-12-15), which runs in the domain's process beside admission and the registry.

An evaluation of an instance, at the generation the registry holds and over its window, the last window_s up
to the evaluation's time, takes:

- the summary (u6g_eval.summary) from the logs the readers fill: the instance's final outcomes, the fabric's
  verdicts on its submissions with those left unresolved, and its conformance faults and overruns, of that
  generation;
- the status of each objective it declares, from Objectives: unknown while the samples of its KPI are not
  read;
- the authority (u6g_eval.assurance.Authority): the state the registry holds, the grant's ceiling, and the
  registry's transitions as the authority changes;
- the assurance report (u6g_eval.assurance.report_of), which the registry's relay publishes on the agent's
  topic; a report the bus does not take is logged, and the next evaluation reports again;
- where an objective was not met over the window, the demotion on divergence
  (u6g_eval.assurance.demotion_of): where the window lay at the copy's current state and the copy stands
  above advisory, the registry decides the state one below by an authority record, the decider evaluation,
  the cause DEM-DIVERGENCE with the objectives missed, and the summary its evidence with the reason code; a
  refusal of the registry is kept among what stopped it;
- where the grant carries promotion criteria, the promotion (u6g_eval.assurance.promotion_of) over the
  criteria's window at the copy's current state, since the generation's last transition and within the span
  the logs keep: where every criterion holds, the registry decides the next state by an authority record, the
  decider evaluation and the summary its evidence, so that each state is held through a whole window before
  the next; a refusal of the registry is kept among the criteria that do not hold.

The service evaluates each instance the registry holds in a state of the ladder or suspended, every period
(run), and one instance at once (evaluate, POST /v1/evaluations); it keeps each instance's latest evaluation
and the last KEPT evaluations by their identity. An instance admitted and not active has no window yet, and a
terminated one none any more. Evaluation decides a promotion and a demotion on divergence; the agent host's
demotion engine lowers the copy on the grant's thresholds at once."""

import asyncio
import logging
import uuid
from collections import OrderedDict
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from u6g.generated.bus.assurance_report_schema import AssuranceReport
from u6g.generated.eval.evaluation_schema import Evaluation
from u6g.generated.registry.authority_transition_schema import AuthorityTransition
from u6g.generated.registry.registry_entry_schema import RegistryEntry
from u6g.jws import claims_of

from u6g_eval.assurance import (
    LADDER,
    Authority,
    AuthorityChange,
    Criteria,
    Demotion,
    Promotion,
    demotion_of,
    promotion_of,
    report_of,
)
from u6g_eval.events import EventLog
from u6g_eval.objectives import Status
from u6g_eval.outcomes import OutcomeLog
from u6g_eval.summary import Summary, summary_of
from u6g_eval.verdicts import VerdictLog

logger = logging.getLogger(__name__)

EVALUATION = "evaluation"
"""The decider of the transitions evaluation decides."""
DIVERGENCE = "DEM-DIVERGENCE"
"""The reason code of a demotion on divergence (catalog://platform/reason/dem-divergence)."""
EVALUATED = (*LADDER, "suspended")
"""The states of the instances the service evaluates each period."""
KEPT = 1000
"""The evaluations kept by their identity, the latest ones."""


class EvaluationRefused(Exception):
    """An evaluation that cannot run: the registry holds no such instance, holds another generation, or the
    instance is in no state evaluation evaluates."""

    def __init__(self, reasons: list[str]) -> None:
        super().__init__("; ".join(reasons))
        self.reasons = reasons


class Registry(Protocol):
    """What evaluation reaches of the registry (u6g_registry.registry.Registry)."""

    async def entry(self, instance: str) -> RegistryEntry | None: ...

    async def entries(self) -> list[RegistryEntry]: ...

    async def history(self, instance: str) -> list[AuthorityTransition]: ...

    async def decide(
        self,
        instance: str,
        generation: int,
        state: str,
        *,
        cause: str,
        evidence: dict[str, Any],
        decider: str,
    ) -> AuthorityTransition: ...

    async def report(self, entry: RegistryEntry, report: AssuranceReport) -> None: ...


class Objectives(Protocol):
    async def statuses(self, entry: RegistryEntry, start: datetime, end: datetime) -> Mapping[str, Status]:
        """The status of each objective the instance declares over [start, end)."""
        ...


@dataclass(frozen=True)
class Logs:
    """The logs the readers fill, and the span they keep."""

    outcomes: OutcomeLog
    events: EventLog
    verdicts: VerdictLog
    keep_s: float


def _changes(history: list[AuthorityTransition], generation: int) -> tuple[AuthorityChange, ...]:
    """The changes of the generation's authority state, the admission that created its entry left out."""
    return tuple(
        AuthorityChange(t.from_, t.to, t.cause, t.at)
        for t in history
        if t.generation == generation and t.from_ is not None
    )


def _evidence(summary: Summary, objectives: Mapping[str, Status]) -> dict[str, Any]:
    return {
        "window": {"start": summary.start.isoformat(), "end": summary.end.isoformat()},
        "objectives": {kpi: status.value for kpi, status in sorted(objectives.items())},
        "outcomes": dict(summary.outcomes),
        "unverified": summary.unverified,
        "unresolved": summary.unresolved,
        "conformanceFaults": dict(summary.conformance_faults),
        "unresolvedConflictRate": summary.unresolved_conflict_rate,
    }


class EvaluationService:
    """Evaluates the instances of an AI/ML domain's registry over the logs given."""

    def __init__(
        self,
        registry: Registry,
        logs: Logs,
        objectives: Objectives,
        *,
        window_s: float,
        refused: tuple[type[Exception], ...],
        wall: Callable[[], datetime] | None = None,
    ) -> None:
        if not window_s > 0:
            raise ValueError(f"the window lasts above 0 s, found {window_s}")
        if logs.keep_s < window_s:
            raise ValueError(f"the logs keep {logs.keep_s:g} s, less than the window of {window_s:g} s")
        self.registry = registry
        self.logs = logs
        self.objectives = objectives
        self.window = timedelta(seconds=window_s)
        self.refused = refused
        """The exceptions by which the registry refuses a decision, kept among the unmet criteria."""
        self._wall = wall or (lambda: datetime.now(UTC))
        self._latest: dict[str, Evaluation] = {}
        self._kept: OrderedDict[str, Evaluation] = OrderedDict()

    def latest(self, instance: str) -> Evaluation | None:
        """The latest evaluation of an instance (GET /v1/assurance/{instance})."""
        return self._latest.get(instance)

    def kept(self, evaluation_id: str) -> Evaluation | None:
        """An evaluation by its identity (GET /v1/evaluations/{id})."""
        return self._kept.get(evaluation_id)

    def _summary(self, entry: RegistryEntry, start: datetime, end: datetime) -> Summary:
        instance, generation = entry.instance, entry.generation
        logs = self.logs
        verdicts = logs.verdicts.within(instance, start, end, generation)
        verdicts += logs.events.unresolved(instance, start, end, generation)
        return summary_of(
            start,
            end,
            logs.outcomes.within(instance, start, end, generation),
            verdicts,
            logs.events.faults(instance, start, end, generation),
        )

    async def evaluate(self, instance: str, generation: int | None = None) -> Evaluation:
        """Evaluates the instance now, at the generation given or, in the service's own rounds, the one the
        registry holds; EvaluationRefused with every reason where it cannot run."""
        entry = await self.registry.entry(instance)
        reasons = []
        if entry is None:
            reasons.append(f"the registry holds no instance {instance}")
        else:
            if generation is not None and entry.generation != generation:
                reasons.append(
                    f"the registry holds {instance} at generation {entry.generation}, not {generation}"
                )
            if entry.state not in EVALUATED:
                reasons.append(f"{instance} is {entry.state}, which evaluation does not evaluate")
        if entry is None or reasons:
            raise EvaluationRefused(reasons)
        end = self._wall()
        start = end - self.window
        summary = self._summary(entry, start, end)
        objectives = dict(await self.objectives.statuses(entry, start, end))
        history = [t for t in await self.registry.history(instance) if t.generation == entry.generation]
        authority = Authority(entry.state, entry.ceiling, _changes(history, entry.generation))
        spent = self.logs.events.spent(instance, start, end, entry.generation)
        report = report_of(objectives, summary, authority, spent=spent)
        since = history[-1].at if history else entry.admitted
        demotion = await self._demotion(entry, objectives, summary, authority, start, since)
        promotion = await self._promotion(entry, since, end, authority)
        evaluation = Evaluation.model_validate(
            {
                "id": f"evl-{uuid.uuid4().hex}",
                "instance": instance,
                "generation": entry.generation,
                "at": end,
                "report": report.model_dump(mode="json", by_alias=True),  # its nulls are its schema's
                "demotion": demotion,
                "promotion": promotion,
            }
        )
        try:
            await self.registry.report(entry, report)
        except Exception as err:  # the next evaluation reports again
            logger.warning("the assurance report of %s was not published: %s", instance, err)
        self._latest[instance] = evaluation
        self._kept[evaluation.id] = evaluation
        while len(self._kept) > KEPT:
            self._kept.popitem(last=False)
        return evaluation

    async def _demotion(
        self,
        entry: RegistryEntry,
        objectives: Mapping[str, Status],
        summary: Summary,
        authority: Authority,
        start: datetime,
        since: datetime,
    ) -> dict[str, Any] | None:
        """The demotion on divergence over the window, decided by the registry where it lowers the copy; None
        where no objective was not met."""
        demotion: Demotion | None = demotion_of(objectives, authority.held, start, since)
        if demotion is None:
            return None
        found = {"to": demotion.to, "objectives": list(demotion.objectives), "unmet": list(demotion.unmet)}
        if demotion.to is None:
            return found | {"decided": False}
        window = self.window.total_seconds()
        try:
            await self.registry.decide(
                entry.instance,
                entry.generation,
                demotion.to,
                cause=f"{DIVERGENCE}: {', '.join(demotion.objectives)} not met over {window:g} s",
                evidence=_evidence(summary, objectives) | {"reasonCode": DIVERGENCE},
                decider=EVALUATION,
            )
        except self.refused as err:
            return found | {"to": None, "unmet": [f"the registry refused: {err}"], "decided": False}
        logger.info("evaluation demotes %s from %s to %s", entry.instance, authority.held, demotion.to)
        return found | {"decided": True}

    async def _promotion(
        self, entry: RegistryEntry, since: datetime, end: datetime, authority: Authority
    ) -> dict[str, Any] | None:
        """The promotion where the grant carries criteria, over their window at the copy's current state:
        from the latest of the window's start, the span the logs keep and the last transition (since);
        decided by the registry where every criterion holds. None where the grant carries no criteria."""
        claimed = claims_of(str(entry.grant.signature)).get("promotion")
        if claimed is None:
            return None
        criteria = Criteria.of(claimed)
        start = max(end - timedelta(seconds=min(criteria.window_s, self.logs.keep_s)), since)
        if start >= end:
            return {
                "to": None,
                "unmet": [f"the copy's state changed at {since.isoformat()}"],
                "decided": False,
            }
        span = (end - start).total_seconds()
        summary = self._summary(entry, start, end)
        objectives = dict(await self.objectives.statuses(entry, start, end))
        promotion: Promotion = promotion_of(criteria, objectives, summary, authority)
        if promotion.to is None:
            return {"to": None, "unmet": list(promotion.unmet), "decided": False}
        try:
            await self.registry.decide(
                entry.instance,
                entry.generation,
                promotion.to,
                cause=f"the promotion criteria held over {span:g} s",
                evidence=_evidence(summary, objectives),
                decider=EVALUATION,
            )
        except self.refused as err:
            return {"to": promotion.to, "unmet": [f"the registry refused: {err}"], "decided": False}
        logger.info("evaluation promotes %s from %s to %s", entry.instance, authority.held, promotion.to)
        return {"to": promotion.to, "unmet": [], "decided": True}

    async def round(self) -> int:
        """Evaluates each instance the registry holds in a state evaluation evaluates; the number evaluated.
        An evaluation that fails is logged, and the round goes on."""
        evaluated = 0
        for entry in await self.registry.entries():
            if entry.state not in EVALUATED:
                continue
            try:
                await self.evaluate(entry.instance)
            except Exception:
                logger.exception("the evaluation of %s stopped", entry.instance)
                continue
            evaluated += 1
        return evaluated

    async def run(self, period_s: float) -> None:
        """Evaluates the registry's instances each period, until cancelled."""
        while True:
            await asyncio.sleep(period_s)
            await self.round()


GAUGES = ("u6g_objective_status", "u6g_assurance_state")
"""The gauges of the dashboards (observability/grafana) evaluation gives."""


def instrument(service: EvaluationService, meter: Any) -> None:
    """The gauges of the dashboards, from each instance's latest evaluation: u6g_objective_status, 1 for each
    objective's status with its kpi, and u6g_assurance_state, 1 for the instance's assurance state; each with
    the instance and its domain."""
    from opentelemetry.metrics import CallbackOptions, Observation

    def attributes(evaluation: Evaluation) -> dict[str, Any]:
        return {"u6g.instance": evaluation.instance, "u6g.domain": evaluation.instance.split("/", 1)[0]}

    def objectives(options: CallbackOptions) -> Iterator[Observation]:
        for evaluation in list(service._latest.values()):
            for objective in evaluation.report["objectives"]:
                found = {"kpi": objective["kpi"], "status": objective["status"]}
                yield Observation(1, attributes(evaluation) | found)

    def states(options: CallbackOptions) -> Iterator[Observation]:
        for evaluation in list(service._latest.values()):
            yield Observation(1, attributes(evaluation) | {"state": evaluation.report["state"]})

    meter.create_observable_gauge(
        GAUGES[0], callbacks=[objectives], description="Each objective's status, 1 where it holds"
    )
    meter.create_observable_gauge(
        GAUGES[1], callbacks=[states], description="Each instance's assurance state, 1 where it holds"
    )


__all__ = [
    "EVALUATED",
    "EVALUATION",
    "GAUGES",
    "KEPT",
    "EvaluationRefused",
    "EvaluationService",
    "Logs",
    "Objectives",
    "Registry",
    "instrument",
]
