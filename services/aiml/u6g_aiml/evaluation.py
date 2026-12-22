"""Evaluation in the AI/ML domain's process (u6g_eval.service; specification Section 16.4; decision log
2026-12-15): what the configuration's evaluation names, built and wired.

- The logs keep the span config.evaluation.keep; the readers follow each domain's streams on the stream layer
  of config.bus, u6g.outcomes.<domain>, u6g.events.<domain>, u6g.verdicts.<domain> and
  u6g.observations.<domain>, each read again from the span's first record at its start
  (u6g_eval.outcomes.KafkaRecords), and each started again after a loss of the stream layer.
- The objectives of an instance are those its descriptor declares, the descriptor fetched by the registry's
  entry through admission's descriptors and checked against the entry's content hash, once per hash. Each
  objective's status over the window comes from the samples of its KPI (u6g_eval.samples): the observations
  of the metric its catalog entry names, of the objects of the entry's control scope, formed as the entry
  says, with the site's plans of config.evaluation.plans (the owner's ruling of 2026-12-22). An objective is
  unknown where its KPI's entry names no samples, where its target is bound at instantiation (no request
  carries the bound value yet) and where no object gives a value; each such objective is logged once."""

import asyncio
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol

from u6g.generated.aiml.aiml_config_schema import AimlConfig, AimlEvaluation
from u6g.generated.registry.registry_entry_schema import RegistryEntry
from u6g.integrity import content_hash
from u6g.names import catalog_identity
from u6g.runtime.config import duration_seconds
from u6g.stream import StreamUnavailable
from u6g_admission.ports import Descriptors
from u6g_eval.events import EventLog, EventReader
from u6g_eval.objectives import ObjectiveRefused, Status, bounds_of, status_of
from u6g_eval.outcomes import KafkaRecords, OutcomeLog, OutcomeReader, Records
from u6g_eval.samples import ObservationLog, ObservationReader, metric_of, samples_of
from u6g_eval.service import EvaluationService, Logs, Registry
from u6g_eval.verdicts import VerdictLog, VerdictReader
from u6g_registry.store import RegistryRefused

logger = logging.getLogger(__name__)

PAUSE_S = 5.0
"""The pause before a reader whose stream layer was lost reads again."""
STREAMS = ("outcomes", "events", "verdicts")
"""The streams of each domain evaluation reads, u6g.<stream>.<domain>."""


def objective_names(descriptor: Mapping[str, Any]) -> list[str]:
    """The names of the objectives a descriptor declares, each its KPI's, as the runtimes name them."""
    return [catalog_identity(str(o["kpi"])).rsplit("/", 1)[-1] for o in descriptor.get("objectives") or []]


class DeclaredObjectives:
    """The objectives each instance's descriptor declares, each unknown while its KPI's samples are not
    read."""

    def __init__(self, descriptors: Descriptors) -> None:
        self.descriptors = descriptors
        self._names: dict[str, list[str]] = {}

    async def statuses(self, entry: RegistryEntry, start: datetime, end: datetime) -> Mapping[str, Status]:
        digest = str(entry.descriptor.content_hash)
        names = self._names.get(digest)
        if names is None:
            fetched = await self.descriptors.fetch(str(entry.descriptor.ref))
            found = content_hash(fetched.descriptor)
            if found != digest:
                raise ValueError(
                    f"the descriptor of {entry.instance} hashes to {found}, where the entry holds {digest}"
                )
            names = self._names[digest] = objective_names(fetched.descriptor)
        return dict.fromkeys(names, Status.UNKNOWN)


class Catalog(Protocol):
    def get(self, ref: Any) -> Mapping[str, Any] | None:
        """The entry of a catalog reference, or None."""
        ...


class SampledObjectives(DeclaredObjectives):
    """The objectives each instance's descriptor declares, each with its status over the window from the
    samples of its KPI."""

    def __init__(
        self,
        descriptors: Descriptors,
        catalog: Catalog,
        log: ObservationLog,
        plans: Mapping[str, Mapping[str, float]],
    ) -> None:
        super().__init__(descriptors)
        self.catalog = catalog
        self.log = log
        self.plans = plans
        """The site's plan of each object, by the KPI's catalog identity."""
        self._objectives: dict[str, list[Mapping[str, Any]]] = {}
        self._told: set[str] = set()

    async def statuses(self, entry: RegistryEntry, start: datetime, end: datetime) -> Mapping[str, Status]:
        objectives = await self._declared(entry)
        objects = sorted(
            {str(o) for ids in entry.control_scope.values() if isinstance(ids, list) for o in ids}
        )
        found: dict[str, Status] = {}
        for objective in objectives:
            kpi = str(objective.get("kpi"))
            name = catalog_identity(kpi).rsplit("/", 1)[-1]
            samples = (self.catalog.get(kpi) or {}).get("samples")
            if not samples:
                self._tell(f"{kpi}: its entry names no samples, and its objectives stay unknown")
                found[name] = Status.UNKNOWN
                continue
            try:
                bounds = bounds_of(objective)
            except ObjectiveRefused as err:
                self._tell(
                    f"the objective on {kpi} of {entry.instance} stays unknown: {'; '.join(err.problems)}"
                )
                found[name] = Status.UNKNOWN
                continue
            observed = self.log.within(metric_of(str(samples["metric"])), objects, start, end)
            plans = self.plans.get(catalog_identity(kpi), {})
            values = samples_of(str(samples["formation"]), observed, start, end, plans)
            found[name] = status_of(bounds, values).status
        return found

    async def _declared(self, entry: RegistryEntry) -> list[Mapping[str, Any]]:
        digest = str(entry.descriptor.content_hash)
        objectives = self._objectives.get(digest)
        if objectives is None:
            fetched = await self.descriptors.fetch(str(entry.descriptor.ref))
            found = content_hash(fetched.descriptor)
            if found != digest:
                raise ValueError(
                    f"the descriptor of {entry.instance} hashes to {found}, where the entry holds {digest}"
                )
            objectives = self._objectives[digest] = list(fetched.descriptor.get("objectives") or [])
        return objectives

    def _tell(self, said: str) -> None:
        if said not in self._told:
            self._told.add(said)
            logger.warning("evaluation: %s", said)


class Reader(Protocol):
    async def run(self) -> None: ...


@dataclass
class Evaluation:
    """The evaluation service of the process, its logs and its readers, each named by its topic."""

    service: EvaluationService
    logs: Logs
    readers: dict[str, Reader]
    period_s: float


def plans_of(settings: AimlEvaluation) -> dict[str, dict[str, float]]:
    """The site's plan of each object, by the KPI's catalog identity; ValueError for a plan given twice."""
    plans: dict[str, dict[str, float]] = {}
    for plan in settings.plans:
        held = plans.setdefault(plan.kpi, {})
        if plan.object in held:
            raise ValueError(f"evaluation.plans: the plan of {plan.object} for {plan.kpi} is given twice")
        held[plan.object] = float(plan.value)
    return plans


def evaluation_of(
    config: AimlConfig,
    registry: Registry,
    descriptors: Descriptors,
    catalog: Catalog,
    records_of: Callable[[str, float], Records],
    wall: Callable[[], datetime] | None = None,
) -> Evaluation | None:
    """The evaluation the configuration names, or None where it names none; records_of(topic, since_s) gives
    the records of a stream."""
    settings: AimlEvaluation | None = config.evaluation
    if settings is None:
        return None
    keep_s = duration_seconds(settings.keep)
    logs = Logs(
        OutcomeLog(keep_s, wall=wall), EventLog(keep_s, wall=wall), VerdictLog(keep_s, wall=wall), keep_s
    )
    observed = ObservationLog(keep_s, wall=wall)
    service = EvaluationService(
        registry,
        logs,
        SampledObjectives(descriptors, catalog, observed, plans_of(settings)),
        window_s=duration_seconds(settings.window),
        refused=(RegistryRefused,),
        wall=wall,
    )
    readers: dict[str, Reader] = {}
    for domain in settings.domains:
        outcomes, events, verdicts = (f"u6g.{stream}.{domain}" for stream in STREAMS)
        readers[outcomes] = OutcomeReader(records_of(outcomes, keep_s), logs.outcomes)
        readers[events] = EventReader(records_of(events, keep_s), logs.events)
        readers[verdicts] = VerdictReader(records_of(verdicts, keep_s), logs.verdicts)
        observations = f"u6g.observations.{domain}"
        readers[observations] = ObservationReader(records_of(observations, keep_s), observed)
    return Evaluation(service, logs, readers, duration_seconds(settings.period))


def kafka_records(config: AimlConfig, ssl_context: Any) -> Callable[[str, float], Records]:
    """The records of a stream on the stream layer of config.bus, from the span's first record."""

    def records_of(topic: str, since_s: float) -> Records:
        return KafkaRecords(
            config.bus.bootstrap,
            topic,
            since_s=since_s,
            client_id=f"{config.bus.client_id}.evaluation",
            ssl_context=ssl_context,
        )

    return records_of


async def keep_reading(reader: Reader, topic: str, pause_s: float = PAUSE_S) -> None:
    """Runs a reader again after each end of its records and each loss of the stream layer, until
    cancelled."""
    while True:
        try:
            await reader.run()
        except StreamUnavailable as err:
            logger.warning("evaluation's reading of %s waits for the stream layer: %s", topic, err)
        await asyncio.sleep(pause_s)


__all__ = [
    "PAUSE_S",
    "STREAMS",
    "Catalog",
    "DeclaredObjectives",
    "Evaluation",
    "SampledObjectives",
    "evaluation_of",
    "kafka_records",
    "keep_reading",
    "objective_names",
    "plans_of",
]
