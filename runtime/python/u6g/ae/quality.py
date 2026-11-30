"""Input quality, computed by the runtime from the envelopes an inference consumed (guide Section 6.2, [FW]
Section 5.2.1).

The coverage of an observation is the share of its scope observed in the window; that of a delegated insight
is the coverage its own input quality reports, folded in on the same terms. The staleness of an input is the
age of its event time, plus the staleness a delegated insight reports. The input is degraded where the lowest
coverage falls below the declared minimum, the greatest staleness exceeds the declared maximum, or an input
carries a marker of a gap, of staleness or of a superseded scope, or is an insight on degraded input."""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from u6g.contracts import Insight, Observation

DEGRADING_FLAGS = frozenset({"gap", "stale", "supersededScope", "degraded"})
"""The markers that degrade the input: those of an observation's window, and degraded, which stands for a
delegated insight whose own input was degraded."""


@dataclass(frozen=True)
class InputQuality:
    min_coverage: float
    max_staleness_s: float
    degraded: bool
    contributing: tuple[str, ...]
    thin: bool
    """The lowest coverage lies below the declared minimum."""
    stale: bool
    """The greatest staleness exceeds the declared maximum, or an input is marked stale."""

    def to_json(self) -> dict[str, Any]:
        return {
            "minCoverage": self.min_coverage,
            "maxStalenessS": self.max_staleness_s,
            "degraded": self.degraded,
            "contributing": list(self.contributing),
        }


def _coverage(message: Observation | Insight) -> float:
    if isinstance(message, Observation):
        coverage = message.envelope.quality.coverage
        return coverage.observed / coverage.in_scope if coverage.in_scope > 0 else 0.0
    return float(message.envelope.input_quality.min_coverage)


def _staleness(message: Observation | Insight, now: datetime) -> float:
    age = max(0.0, (now - message.envelope.times.event).total_seconds())
    if isinstance(message, Insight) and message.envelope.input_quality.max_staleness_s is not None:
        age += float(message.envelope.input_quality.max_staleness_s)
    return age


def _flags(message: Observation | Insight) -> set[str]:
    if isinstance(message, Observation):
        return set(message.envelope.quality.flags)
    return {"degraded"} if message.envelope.input_quality.degraded else set()


def input_quality(
    inputs: Iterable[Observation | Insight],
    *,
    min_coverage: float,
    max_staleness_s: float,
    now: datetime,
) -> InputQuality:
    """The input quality of a set of inputs against the declared thresholds; an empty set is thin."""
    messages = list(inputs)
    if not messages:
        return InputQuality(0.0, 0.0, True, (), thin=True, stale=False)
    coverage = min(_coverage(m) for m in messages)
    staleness = max(_staleness(m, now) for m in messages)
    flags = set().union(*(_flags(m) for m in messages))
    thin = coverage < min_coverage
    stale = staleness > max_staleness_s or "stale" in flags
    degraded = thin or stale or bool(flags & DEGRADING_FLAGS)
    contributing = tuple(sorted(m.envelope.id for m in messages))
    return InputQuality(coverage, staleness, degraded, contributing, thin=thin, stale=stale)
