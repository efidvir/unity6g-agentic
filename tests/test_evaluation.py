"""Item 1.13, evaluation's first part (services/eval; specification Section 16.4; [FW] 9.5): the objective
status and the outcome summary of a window.

- The objective status: holdBelow, holdAbove and holdWithin with their at-risk bands at the edges of each
  band; minimize and maximize with a target value as the holds of it; no band without a margin; a negative
  target; unknown without a sample; a target bound at instantiation; objectives that cannot be decided
  refused with every problem.
- The outcome summary: the final outcomes of a window by kind, the unverified and the unresolved apart, a
  provisional outcome and the gate's synthetic one left out; the percentiles of the time from submission to
  outcome; the verdicts with the rates of deferrals and of unresolved conflicts; the conformance faults by
  kind and the overruns; the window's bounds; what it refuses.
- [FW] 9.5: over generated samples, the status of a KPI held above mirrors that of one held below, and a
  sample more only keeps it or makes it worse; over generated records, the summary counts each record of the
  window once and none outside it (property tests)."""

import copy
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from u6g_eval.objectives import Bounds, ObjectiveRefused, Sample, Status, bounds_of, status_of
from u6g_eval.summary import OUTCOMES, VERDICTS, Outcome, RuntimeFault, Verdict, percentile, summary_of

ROOT = Path(__file__).resolve().parents[1]
EXECUTION: dict[str, Any] = json.loads(
    (ROOT / "examples" / "contracts" / "envelope" / "execution.json").read_text()
)
T0 = datetime(2026, 12, 11, 10, 0, tzinfo=UTC)
LATENCY = "transport/kpi/link-latency@1.0.0"


def objective(direction: str, target: dict[str, Any], margin: float | None = None) -> dict[str, Any]:
    found: dict[str, Any] = {"kpi": LATENCY, "direction": direction, "target": target, "window": "PT1H"}
    if margin is not None:
        found["atRiskMargin"] = margin
    return found


def samples(*values: float) -> list[Sample]:
    return [Sample(f"link-00{41 + i % 3}", T0 + timedelta(seconds=i), v) for i, v in enumerate(values)]


def status(bounds: Bounds, *values: float) -> Status:
    return status_of(bounds, samples(*values)).status


# The objective status


def test_a_kpi_held_below_is_met_at_risk_or_not_met_at_the_edges_of_its_band() -> None:
    bounds = bounds_of(objective("holdBelow", {"value": 100}, 0.1))
    assert bounds == Bounds(below=100.0, above=None, margin=0.1)
    assert status(bounds, 20, 90) == Status.MET  # at T(1 - m) still met
    assert status(bounds, 20, 90.5) == Status.AT_RISK
    assert status(bounds, 20, 100) == Status.AT_RISK  # at most T
    assert status(bounds, 20, 100.5) == Status.NOT_MET
    decided = status_of(bounds, samples(20, 100.5, 50))
    assert (decided.highest, decided.samples) == (samples(20, 100.5)[1], 3)


def test_a_kpi_held_above_mirrors_one_held_below() -> None:
    bounds = bounds_of(objective("holdAbove", {"value": 200}, 0.05))
    assert status(bounds, 500, 210) == Status.MET
    assert status(bounds, 500, 209) == Status.AT_RISK
    assert status(bounds, 500, 200) == Status.AT_RISK
    assert status(bounds, 500, 199) == Status.NOT_MET


def test_a_kpi_held_within_is_decided_by_its_worse_side() -> None:
    bounds = bounds_of(objective("holdWithin", {"min": 10, "max": 20}, 0.1))
    assert bounds == Bounds(below=20.0, above=10.0, margin=0.1)
    assert status(bounds, 11, 18) == Status.MET
    assert status(bounds, 10.5, 18) == Status.AT_RISK
    assert status(bounds, 11, 19) == Status.AT_RISK
    assert status(bounds, 9.9, 15) == Status.NOT_MET
    assert status(bounds, 15, 20.1) == Status.NOT_MET


def test_minimize_and_maximize_with_a_target_are_the_holds_of_it() -> None:
    assert bounds_of(objective("minimize", {"value": 5}, 0.2)) == bounds_of(
        objective("holdBelow", {"value": 5}, 0.2)
    )
    assert bounds_of(objective("maximize", {"value": 5})) == bounds_of(objective("holdAbove", {"value": 5}))


def test_without_a_margin_there_is_no_band_at_risk_and_without_a_sample_nothing_is_known() -> None:
    bounds = bounds_of(objective("holdBelow", {"value": 100}))
    assert (status(bounds, 100), status(bounds, 100.01)) == (Status.MET, Status.NOT_MET)
    decided = status_of(bounds, [])
    assert (decided.status, decided.highest, decided.samples) == (Status.UNKNOWN, None, 0)


def test_a_negative_target_keeps_its_band_on_the_held_side() -> None:
    bounds = bounds_of(objective("holdBelow", {"value": -10}, 0.1))
    assert (status(bounds, -11), status(bounds, -10.5), status(bounds, -9.5)) == (
        Status.MET,
        Status.AT_RISK,
        Status.NOT_MET,
    )


def test_a_target_bound_at_instantiation_takes_the_value_bound() -> None:
    bound_objective = objective("holdWithin", {"boundAt": "instantiation"}, 0.1)
    bounds = bounds_of(bound_objective, {LATENCY: {"min": 1, "max": 3}})
    assert bounds == Bounds(below=3.0, above=1.0, margin=0.1)
    with pytest.raises(ObjectiveRefused) as refused:
        bounds_of(bound_objective, {})
    assert refused.value.problems == [
        f"the target of {LATENCY} is bound at instantiation, and none is bound",
        "a holdWithin objective names the min and the max it holds the KPI within",
    ]


@pytest.mark.parametrize(
    ("given", "problems"),
    [
        (
            objective("upward", {"value": 1}, -0.5),
            [
                "the at-risk margin -0.5 is no number at or above 0",
                "the direction 'upward' is none of holdBelow, holdAbove, holdWithin, minimize, maximize",
            ],
        ),
        (
            objective("holdBelow", {"min": 1}),
            ["a holdBelow objective names the target value it holds the KPI to"],
        ),
        (
            objective("maximize", {"max": 1}),
            ["a maximize objective names the target value it holds the KPI to"],
        ),
        (objective("holdWithin", {"min": 5, "max": 1}), ["the min 5 lies above the max 1"]),
    ],
)
def test_an_objective_that_cannot_be_decided_is_refused_with_every_problem(
    given: dict[str, Any], problems: list[str]
) -> None:
    with pytest.raises(ObjectiveRefused) as refused:
        bounds_of(given)
    assert refused.value.problems == problems


# The outcome summary


def feedback(
    outcome: str = "acknowledgedVerified",
    *,
    at: datetime = T0,
    took: float | None = 2.0,
    final: bool | None = None,
    reason: str = "ACT-OK",
    transaction: str = "txn-c41b7e05",
) -> dict[str, Any]:
    doc = copy.deepcopy(EXECUTION)
    doc["envelope"]["id"] = transaction
    times: dict[str, str] = {"outcome": at.isoformat().replace("+00:00", "Z")}
    if took is not None:
        times["submitted"] = (at - timedelta(seconds=took)).isoformat().replace("+00:00", "Z")
    doc["envelope"]["times"] = times
    doc["outcome"], doc["reasonCode"] = outcome, reason
    if final is not None:
        doc["final"] = final
    return doc


def test_an_outcome_is_read_from_its_feedback_and_a_provisional_one_or_the_gates_left_out() -> None:
    read = Outcome.of(feedback("acknowledgedUnverified", at=T0, took=1.5, reason="ACT-UNVERIFIED"))
    assert read == Outcome(
        "txn-c41b7e05", "acknowledgedUnverified", "ACT-UNVERIFIED", T0, T0 - timedelta(seconds=1.5)
    )
    assert Outcome.of(feedback(final=True)) is not None
    assert Outcome.of(feedback(final=False)) is None
    assert Outcome.of(feedback("rejected", reason="ACT-GATE")) is None
    with pytest.raises(ValueError, match="none of acknowledgedVerified"):
        Outcome.of(feedback("acknowledgedPartly"))
    with pytest.raises(ValueError, match="validation error"):
        Outcome.of({"envelope": {}})


def test_the_summary_of_a_window_counts_its_outcomes_verdicts_and_faults() -> None:
    end = T0 + timedelta(hours=1)
    found = [
        Outcome.of(feedback("acknowledgedVerified", at=T0, took=1.0)),
        Outcome.of(feedback("acknowledgedVerified", at=T0 + timedelta(minutes=1), took=3.0)),
        Outcome.of(feedback("acknowledgedUnverified", at=T0 + timedelta(minutes=2), took=None)),
        Outcome.of(feedback("unresolved", at=T0 + timedelta(minutes=3), took=30.0)),
        Outcome.of(feedback("rejected", at=end, took=1.0)),  # the next window's
        Outcome.of(feedback("rejected", at=T0 - timedelta(seconds=1), took=1.0)),  # the last window's
    ]
    outcomes = [o for o in found if o is not None]
    verdicts = [
        Verdict(T0 + timedelta(seconds=i), kind)
        for i, kind in enumerate(
            ["allow", "allow", "modify", "defer", "deny", "unresolved", "allow", "defer"]
        )
    ]
    faults = [
        RuntimeFault(T0, "suppressedIntent"),
        RuntimeFault(T0 + timedelta(seconds=5), "suppressedIntent"),
        RuntimeFault(T0 + timedelta(seconds=6), "deadlineOverrun"),
        RuntimeFault(end, "refusedCommand"),  # the next window's
    ]
    summary = summary_of(T0, end, outcomes, verdicts, faults)
    assert summary.outcomes == {
        "acknowledgedVerified": 2,
        "acknowledgedUnverified": 1,
        "rejected": 0,
        "unresolved": 1,
    }
    assert (summary.unverified, summary.unresolved) == (1, 1)
    assert (summary.latency_p50_s, summary.latency_p99_s) == (3.0, 30.0)
    assert summary.verdicts == {"allow": 3, "modify": 1, "defer": 2, "deny": 1, "unresolved": 1}
    assert (summary.submissions, summary.deferral_rate, summary.unresolved_conflict_rate) == (8, 0.25, 0.125)
    assert (summary.conformance_faults, summary.deadline_overruns) == ({"suppressedIntent": 2}, 1)


def test_a_window_with_nothing_in_it_shows_no_rate_and_no_latency() -> None:
    summary = summary_of(T0, T0 + timedelta(minutes=5), [])
    assert summary.outcomes == dict.fromkeys(OUTCOMES, 0) and summary.verdicts == dict.fromkeys(VERDICTS, 0)
    assert (summary.latency_p50_s, summary.deferral_rate, summary.unresolved_conflict_rate) == (
        None,
        None,
        None,
    )


def test_the_summary_refuses_an_empty_window_and_a_verdict_of_no_kind() -> None:
    with pytest.raises(ValueError, match="at or before its start"):
        summary_of(T0, T0, [])
    with pytest.raises(ValueError, match="the verdicts approve are none of allow"):
        summary_of(T0, T0 + timedelta(minutes=1), [], [Verdict(T0, "approve")])


def test_the_percentiles_are_nearest_rank() -> None:
    values = [float(v) for v in range(1, 101)]
    assert (percentile(values, 50), percentile(values, 99), percentile([7.0], 99)) == (50.0, 99.0, 7.0)
    assert percentile([], 50) is None


# [FW] 9.5

VALUES = st.lists(st.floats(min_value=-1e6, max_value=1e6, allow_nan=False), min_size=1, max_size=20)


@settings(max_examples=200, deadline=None)
@given(
    values=VALUES,
    target=st.floats(min_value=-1e5, max_value=1e5, allow_nan=False),
    margin=st.floats(min_value=0, max_value=0.5, allow_nan=False),
    more=st.floats(min_value=-1e6, max_value=1e6, allow_nan=False),
)
def test_fw_9_5_the_status_held_above_mirrors_held_below_and_a_sample_more_only_keeps_or_worsens_it(
    values: list[float], target: float, margin: float, more: float
) -> None:
    """[FW] 9.5: the objective status is met, at risk or not met against the declared objective; a KPI held
    above is the mirror of one held below, and a worse sample in the window can only make the status worse."""
    below = Bounds(below=target, above=None, margin=margin)
    above = Bounds(below=None, above=-target, margin=margin)
    assert status(below, *values) == status(above, *[-v for v in values])
    order = [Status.MET, Status.AT_RISK, Status.NOT_MET]
    for bounds in (below, Bounds(below=target + 1, above=target - 1, margin=margin)):
        assert order.index(status(bounds, *values, more)) >= order.index(status(bounds, *values))


RECORDS = st.lists(
    st.tuples(
        st.integers(min_value=-120, max_value=240),
        st.sampled_from(["outcome", "verdict", "fault"]),
        st.integers(min_value=0, max_value=4),
    ),
    max_size=40,
)


@settings(max_examples=150, deadline=None)
@given(records=RECORDS)
def test_fw_9_5_the_summary_counts_each_record_of_its_window_once_and_none_outside_it(
    records: list[tuple[int, str, int]],
) -> None:
    """[FW] 9.5: the outcome summary, with the counts of unverified and unresolved outcomes and the rates of
    deferrals and unresolved conflicts, is that of the window's records and of no other."""
    start, end = T0, T0 + timedelta(seconds=120)
    outcomes: list[Outcome] = []
    verdicts: list[Verdict] = []
    faults: list[RuntimeFault] = []
    for offset, kind, pick in records:
        at = T0 + timedelta(seconds=offset)
        if kind == "outcome":
            outcomes.append(
                Outcome(f"txn-{len(outcomes)}", OUTCOMES[pick % 4], "ACT-OK", at, at - timedelta(seconds=1))
            )
        elif kind == "verdict":
            verdicts.append(Verdict(at, VERDICTS[pick]))
        else:
            faults.append(RuntimeFault(at, ["suppressedIntent", "deadlineOverrun"][pick % 2]))
    summary = summary_of(start, end, outcomes, verdicts, faults)
    inside = [o for o in outcomes if start <= o.at < end]
    assert sum(summary.outcomes.values()) == len(inside)
    assert summary.unverified == sum(1 for o in inside if o.kind == "acknowledgedUnverified")
    decided = [v for v in verdicts if start <= v.at < end]
    assert summary.submissions == len(decided) == sum(summary.verdicts.values())
    if decided:
        assert summary.deferral_rate == sum(1 for v in decided if v.kind == "defer") / len(decided)
    else:
        assert summary.deferral_rate is None and summary.unresolved_conflict_rate is None
    met = [f for f in faults if start <= f.at < end]
    assert sum(summary.conformance_faults.values()) + summary.deadline_overruns == len(met)
    assert summary.latency_p99_s in (None, 1.0)
