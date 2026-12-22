"""The assurance of an agent (specification Section 16.4; [FW] 9.4 and 9.5; decision log 2026-12-13 and
2026-12-22): the promotion evaluation decides where the grant's criteria hold over their window, the demotion
on divergence, the assurance state the five items of [FW] 9.5 give, and the AssuranceReport of one instance
over one window, which the registry's relay publishes on the agent's topic for the requester.

A promotion raises the enforced copy one state along LADDER, up to the grant's ceiling, where over the window
every objective is met, the runtimes report no conformance fault, the final outcomes are at least the
criteria's least, and the share of the unverified and unresolved outcomes and the unresolved-conflict rate are
at most their bounds. A criterion over nothing holds nothing: a window without a verdict of the fabric shows
no unresolved-conflict rate, and promotes nothing. Evaluation recommends; the owning DMO, or the owning AI/ML
domain for a global agent, applies the lifecycle operation.

A demotion on divergence (DEM-DIVERGENCE) lowers the copy one state along LADDER where an objective the
instance declares was not met over the whole window at the copy's current state, and down to FLOOR at the
lowest: an objective at risk or unknown lowers nothing, a window that began before the copy's last change
lowers nothing, so that each state is held through a whole window before the next, and below advisory only
the agent host's thresholds and an operator lower the copy. An objective missed for a cause outside the agent,
the weather of a radio link or the traffic, thus leaves it observed and its intents approved by an operator,
and the promotion criteria raise it again (the owner left the threshold to the implementation, 2026-12-22).

The assurance state is the first that holds of: failed, an objective not met whose budget of re-decisions
was spent within the window; unsafe, the copy suspended; restricted, the copy below the grant's ceiling;
degraded, an objective at risk or not met; observe, an outcome unverified or unresolved or a conformance
fault; healthy."""

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any

from u6g.generated.bus.assurance_report_schema import AssuranceReport
from u6g.runtime.config import duration_seconds

from u6g_eval.objectives import Status
from u6g_eval.summary import Summary, percentile

LADDER = ("monitoringOnly", "advisory", "closedLoopReduced", "closedLoopFull")
"""The authority states evaluation promotes along, each to the next. admittedNotActive is the activation
gate's to leave, suspended and terminated an operator's."""
FLOOR = "advisory"
"""The lowest state a divergence lowers the copy to, where the agent's intents wait for an operator's
approval."""


class AssuranceState(StrEnum):
    HEALTHY = "healthy"
    OBSERVE = "observe"
    DEGRADED = "degraded"
    RESTRICTED = "restricted"
    UNSAFE = "unsafe"
    FAILED = "failed"


@dataclass(frozen=True)
class AuthorityChange:
    """A change of the enforced copy's authority state (AuthorityStateChange)."""

    source: str
    target: str
    cause: str
    at: datetime


@dataclass(frozen=True)
class Authority:
    """Where the agent's authority stands: the state its copy holds, its grant's ceiling, and the changes of
    the copy's state."""

    held: str
    ceiling: str
    changes: Sequence[AuthorityChange] = ()


@dataclass(frozen=True)
class Criteria:
    """The promotion criteria of a grant (GrantClaims.promotion)."""

    window_s: float
    min_final_outcomes: int
    max_unverified_share: float
    max_unresolved_conflict_rate: float

    @classmethod
    def of(cls, promotion: Mapping[str, Any]) -> "Criteria":
        """The criteria as the grant's claims write them; ValueError naming each that is missing."""
        names = ("window", "minFinalOutcomes", "maxUnverifiedShare", "maxUnresolvedConflictRate")
        missing = [name for name in names if promotion.get(name) is None]
        if missing:
            raise ValueError(f"the promotion criteria lack {', '.join(missing)}")
        return cls(
            duration_seconds(str(promotion["window"])),
            int(promotion["minFinalOutcomes"]),
            float(promotion["maxUnverifiedShare"]),
            float(promotion["maxUnresolvedConflictRate"]),
        )


@dataclass(frozen=True)
class Promotion:
    """Evaluation's decision on a promotion: the state the copy rises to, or None with each criterion that
    does not hold."""

    to: str | None
    unmet: tuple[str, ...]


@dataclass(frozen=True)
class Demotion:
    """Evaluation's decision on a divergence: the state the copy falls to, or None with what stopped it, and
    the objectives not met."""

    to: str | None
    objectives: tuple[str, ...]
    unmet: tuple[str, ...]


def demotion_of(
    objectives: Mapping[str, Status], held: str, start: datetime, since: datetime
) -> Demotion | None:
    """The demotion on divergence over the window that began at start, the copy holding held since its last
    change; None where no objective was not met."""
    missed = tuple(sorted(kpi for kpi, status in objectives.items() if status is Status.NOT_MET))
    if not missed:
        return None
    if _rank(held) <= _rank(FLOOR):
        return Demotion(None, missed, (f"the copy stands at {held}, below which divergence lowers nothing",))
    if start < since:
        return Demotion(
            None, missed, (f"the copy's state changed at {since.isoformat()}, within the window",)
        )
    return Demotion(LADDER[_rank(held) - 1], missed, ())


def _rank(state: str) -> int:
    """A state's place on the ladder, admittedNotActive below it; -2 for suspended and terminated."""
    if state in LADDER:
        return LADDER.index(state)
    return -1 if state == "admittedNotActive" else -2


def _finals(summary: Summary) -> int:
    return sum(summary.outcomes.values())


def promotion_of(
    criteria: Criteria, objectives: Mapping[str, Status], summary: Summary, authority: Authority
) -> Promotion:
    """The promotion the criteria give over the summary's window: the next state up to the ceiling where
    every criterion holds."""
    unmet = []
    held, ceiling = authority.held, authority.ceiling
    if held not in LADDER:
        unmet.append(f"the copy is {held}, which evaluation does not promote")
    elif _rank(held) >= _rank(ceiling):
        unmet.append(f"the copy stands at {held}, the grant's ceiling {ceiling} reached")
    covered = (summary.end - summary.start).total_seconds()
    if covered < criteria.window_s:
        unmet.append(f"the summary covers {covered:g} s of the criteria's window of {criteria.window_s:g} s")
    if not objectives:
        unmet.append("the agent declares no objective to be met")
    for kpi, status in sorted(objectives.items()):
        if status != Status.MET:
            unmet.append(f"the objective {kpi} is {status.value}")
    faults = sum(summary.conformance_faults.values())
    if faults:
        unmet.append(f"{faults} conformance faults in the window")
    finals = _finals(summary)
    if finals < criteria.min_final_outcomes:
        unmet.append(f"{finals} final outcomes, below the {criteria.min_final_outcomes} the criteria ask")
    elif (summary.unverified + summary.unresolved) / finals > criteria.max_unverified_share:
        share = (summary.unverified + summary.unresolved) / finals
        unmet.append(f"the unverified share {share:g} above {criteria.max_unverified_share:g}")
    rate = summary.unresolved_conflict_rate
    if rate is None:
        unmet.append("no verdict of the fabric in the window shows the unresolved-conflict rate")
    elif rate > criteria.max_unresolved_conflict_rate:
        unmet.append(f"the unresolved-conflict rate {rate:g} above {criteria.max_unresolved_conflict_rate:g}")
    if unmet:
        return Promotion(None, tuple(unmet))
    return Promotion(LADDER[_rank(held) + 1], ())


def assurance_of(
    objectives: Mapping[str, Status],
    summary: Summary,
    authority: Authority,
    *,
    spent: Collection[str] = (),
) -> AssuranceState:
    """The assurance state over the summary's window; spent names the objectives whose budget of re-decisions
    was spent within it (PRE-BUDGET)."""
    statuses = set(objectives.values())
    if any(objectives.get(kpi) == Status.NOT_MET for kpi in spent):
        return AssuranceState.FAILED
    if authority.held == "suspended":
        return AssuranceState.UNSAFE
    if _rank(authority.held) < _rank(authority.ceiling):
        return AssuranceState.RESTRICTED
    if statuses & {Status.AT_RISK, Status.NOT_MET}:
        return AssuranceState.DEGRADED
    if summary.unverified or summary.unresolved or summary.conformance_faults:
        return AssuranceState.OBSERVE
    return AssuranceState.HEALTHY


def _iso(moment: datetime) -> str:
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def report_of(
    objectives: Mapping[str, Status],
    summary: Summary,
    authority: Authority,
    *,
    spent: Collection[str] = (),
    cycles: int | None = None,
    latencies: Sequence[float] | None = None,
) -> AssuranceReport:
    """The AssuranceReport of the summary's window. cycles are the agent's cycles in the window and latencies
    their latencies in seconds, where the runtimes' events give them; the miss rate and the jitter are null
    otherwise."""
    if cycles is not None and cycles < summary.deadline_overruns:
        overruns = summary.deadline_overruns
        raise ValueError(f"{overruns} overruns in {cycles} cycles: more overruns than cycles")
    p50 = percentile(list(latencies), 50) if latencies else None
    p99 = percentile(list(latencies), 99) if latencies else None
    changes = [c for c in authority.changes if summary.start <= c.at < summary.end]
    document = {
        "window": {"start": _iso(summary.start), "end": _iso(summary.end)},
        "state": assurance_of(objectives, summary, authority, spent=spent).value,
        "objectives": [{"kpi": kpi, "status": status.value} for kpi, status in sorted(objectives.items())],
        "outcomes": {
            **summary.outcomes,
            "latencyP50": summary.latency_p50_s,
            "latencyP99": summary.latency_p99_s,
        },
        "verdicts": {
            **summary.verdicts,
            "deferralRate": summary.deferral_rate,
            "unresolvedConflictRate": summary.unresolved_conflict_rate,
        },
        "faults": dict(summary.conformance_faults),
        "deadlines": {
            "overruns": summary.deadline_overruns,
            "missRate": summary.deadline_overruns / cycles if cycles else None,
            "jitter": p99 - p50 if p50 is not None and p99 is not None else None,
        },
        "authorityChanges": [
            {"from": c.source, "to": c.target, "cause": c.cause, "at": _iso(c.at)}
            for c in sorted(changes, key=lambda c: c.at)
        ],
    }
    return AssuranceReport.model_validate(document)


__all__ = [
    "LADDER",
    "AssuranceState",
    "Authority",
    "AuthorityChange",
    "Criteria",
    "Promotion",
    "assurance_of",
    "promotion_of",
    "report_of",
]
