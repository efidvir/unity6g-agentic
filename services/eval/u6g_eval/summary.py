"""The outcome summary of a window (specification Section 16.4; [FW] 9.5, the second and fifth items of
assurance): the final outcomes by kind, those acknowledged but unverified and those unresolved counted apart,
as they are the outcomes that would otherwise present as success; the time from submission to outcome; the
fabric's verdicts, with the rates of deferrals and of unresolved conflicts; and the conformance faults and
deadline overruns of the agent's runtimes.

- An outcome counts in the window its outcome time falls in, [start, end). One marked provisional (final
  false) counts for nothing, as its final outcome follows; nor does the activation gate's synthetic outcome
  (ACT-GATE), as nothing was applied.
- A verdict counts at its time, one per submission: allow, modify, defer, deny, or unresolved where the fabric
  gave none within the mediation deadline or could not be reached. The deferral rate is the deferrals over the
  submissions, the unresolved-conflict rate the unresolved over the submissions; a deny is a conflict resolved
  against the agent, and counts among the verdicts.
- A runtime event counts at the time it occurred: each conformance fault by its kind of Annex C.3, and each
  deadline overrun.

A rate or a latency over nothing is None: nothing shows it. The latencies are the nearest-rank percentiles 50
and 99 of the outcomes whose submission time is known."""

import math
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from u6g.contracts import ExecutionFeedback

OUTCOMES = ("acknowledgedVerified", "acknowledgedUnverified", "rejected", "unresolved")
"""The outcomes of an execution (specification Section 5.3)."""
VERDICTS = ("allow", "modify", "defer", "deny", "unresolved")
"""The fabric's verdicts on a submission, and unresolved where it gave none."""
GATE = "ACT-GATE"
"""The reason code of the activation gate's synthetic outcome, with nothing applied."""


@dataclass(frozen=True)
class Outcome:
    """A final outcome of an execution, from the execution feedback the Actuator published."""

    transaction: str
    kind: str
    reason_code: str
    at: datetime
    submitted: datetime | None

    @classmethod
    def of(cls, feedback: Mapping[str, Any]) -> "Outcome | None":
        """The outcome an execution feedback carries; None for one provisional or of the gate. ValueError for
        a document that is no execution feedback, or one of an outcome of no kind of Section 5.3."""
        found = ExecutionFeedback.model_validate(feedback)
        if found.final is False or found.reason_code == GATE:
            return None
        if found.outcome not in OUTCOMES:
            raise ValueError(f"the outcome {found.outcome} is none of {', '.join(OUTCOMES)}")
        times = found.envelope.times
        return cls(
            transaction=str(found.envelope.id),
            kind=str(found.outcome),
            reason_code=str(found.reason_code),
            at=times.outcome,
            submitted=times.submitted,
        )


@dataclass(frozen=True)
class Verdict:
    """The fabric's verdict on one submission of the agent's, or unresolved where it gave none."""

    at: datetime
    kind: str


@dataclass(frozen=True)
class RuntimeFault:
    """A conformance fault, by its kind of Annex C.3, or a deadline overrun of one of the agent's runtimes."""

    at: datetime
    kind: str
    """The conformance fault's kind, for example suppressedIntent, or deadlineOverrun."""


@dataclass(frozen=True)
class Summary:
    """The outcome summary of a window [start, end)."""

    start: datetime
    end: datetime
    outcomes: dict[str, int]
    unverified: int
    unresolved: int
    latency_p50_s: float | None
    latency_p99_s: float | None
    verdicts: dict[str, int]
    submissions: int
    deferral_rate: float | None
    unresolved_conflict_rate: float | None
    conformance_faults: dict[str, int]
    deadline_overruns: int


def percentile(values: list[float], rank: float) -> float | None:
    """The nearest-rank percentile of the values; None for no value."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(1, math.ceil(rank / 100 * len(ordered))) - 1]


def summary_of(
    start: datetime,
    end: datetime,
    outcomes: Iterable[Outcome],
    verdicts: Iterable[Verdict] = (),
    faults: Iterable[RuntimeFault] = (),
) -> Summary:
    """The outcome summary of the window [start, end) from the outcomes, verdicts and runtime faults given."""
    if end <= start:
        raise ValueError(f"the window ends at {end.isoformat()}, at or before its start {start.isoformat()}")
    within = [o for o in outcomes if start <= o.at < end]
    counted = Counter(o.kind for o in within)
    latencies = [(o.at - o.submitted).total_seconds() for o in within if o.submitted is not None]
    decided = [v for v in verdicts if start <= v.at < end]
    unknown = sorted({v.kind for v in decided} - set(VERDICTS))
    if unknown:
        raise ValueError(f"the verdicts {', '.join(unknown)} are none of {', '.join(VERDICTS)}")
    by_verdict = Counter(v.kind for v in decided)
    submissions = len(decided)
    met = [f for f in faults if start <= f.at < end]
    return Summary(
        start=start,
        end=end,
        outcomes={kind: counted[kind] for kind in OUTCOMES},
        unverified=counted["acknowledgedUnverified"],
        unresolved=counted["unresolved"],
        latency_p50_s=percentile(latencies, 50),
        latency_p99_s=percentile(latencies, 99),
        verdicts={kind: by_verdict[kind] for kind in VERDICTS},
        submissions=submissions,
        deferral_rate=by_verdict["defer"] / submissions if submissions else None,
        unresolved_conflict_rate=by_verdict["unresolved"] / submissions if submissions else None,
        conformance_faults=dict(sorted(Counter(f.kind for f in met if f.kind != "deadlineOverrun").items())),
        deadline_overruns=sum(1 for f in met if f.kind == "deadlineOverrun"),
    )


__all__ = [
    "GATE",
    "OUTCOMES",
    "VERDICTS",
    "Outcome",
    "RuntimeFault",
    "Summary",
    "Verdict",
    "percentile",
    "summary_of",
]
