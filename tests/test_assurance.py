"""Item 1.13: the promotion the grant's criteria give, the assurance state of [FW] 9.5 and the AssuranceReport
of one instance over one window (u6g_eval.assurance; Section 16.4; decision log 2026-12-13).

- A promotion raises the copy one state up to the grant's ceiling where every criterion holds over the window,
  and names each criterion that does not otherwise: an objective not met, a conformance fault, too few final
  outcomes, an unverified share or an unresolved-conflict rate above its bound, a window shorter than the
  criteria's, no verdict of the fabric, the ceiling reached, a copy off the ladder.
- The assurance state is the first rule that holds, failed down to healthy; a worse item worsens the state or
  keeps it ([FW] 9.5).
- The report holds the five items over its window, the authority changes within it in their order, and the
  miss rate and the jitter where the cycles are known."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from u6g_eval.assurance import (
    LADDER,
    AssuranceState,
    Authority,
    AuthorityChange,
    Criteria,
    assurance_of,
    promotion_of,
    report_of,
)
from u6g_eval.objectives import Status
from u6g_eval.summary import Outcome, RuntimeFault, Summary, Verdict, summary_of

START = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
END = START + timedelta(hours=24)
CRITERIA = Criteria.of(
    {"window": "PT24H", "minFinalOutcomes": 4, "maxUnverifiedShare": 0.25, "maxUnresolvedConflictRate": 0.1}
)
MET = {"link-availability": Status.MET, "link-capacity-ratio": Status.MET}
ADVISORY = Authority("advisory", "closedLoopFull")


def outcome(n: int, kind: str = "acknowledgedVerified", latency_s: float = 2.0) -> Outcome:
    at = START + timedelta(minutes=10 * n)
    return Outcome(
        transaction=f"txn-{n}", kind=kind, reason_code="", at=at, submitted=at - timedelta(seconds=latency_s)
    )


def summary(
    outcomes: list[Outcome] | None = None,
    verdicts: list[str] | None = None,
    faults: Sequence[str] = (),
    end: datetime = END,
) -> Summary:
    found = outcomes if outcomes is not None else [outcome(n) for n in range(1, 6)]
    kinds = verdicts if verdicts is not None else ["allow"] * 10
    given = [Verdict(START + timedelta(minutes=n), kind) for n, kind in enumerate(kinds)]
    runtime = [RuntimeFault(START + timedelta(minutes=n), kind) for n, kind in enumerate(faults)]
    return summary_of(START, end, found, given, runtime)


def test_a_promotion_raises_the_copy_one_state_where_every_criterion_holds() -> None:
    assert promotion_of(CRITERIA, MET, summary(), ADVISORY).to == "closedLoopReduced"
    assert promotion_of(CRITERIA, MET, summary(), Authority("monitoringOnly", "advisory")).to == "advisory"
    bounded = summary([outcome(1), outcome(2), outcome(3), outcome(4, "acknowledgedUnverified")])
    assert promotion_of(CRITERIA, MET, bounded, ADVISORY).to == "closedLoopReduced", "a share at its bound"


@pytest.mark.parametrize(
    ("objectives", "window", "authority", "unmet"),
    [
        (
            {**MET, "link-availability": Status.AT_RISK},
            summary(),
            ADVISORY,
            ["the objective link-availability is atRisk"],
        ),
        (
            {**MET, "link-capacity-ratio": Status.UNKNOWN},
            summary(),
            ADVISORY,
            ["the objective link-capacity-ratio is unknown"],
        ),
        ({}, summary(), ADVISORY, ["the agent declares no objective to be met"]),
        (MET, summary(faults=["suppressedIntent"]), ADVISORY, ["1 conformance faults in the window"]),
        (
            MET,
            summary([outcome(1), outcome(2), outcome(3)]),
            ADVISORY,
            ["3 final outcomes, below the 4 the criteria ask"],
        ),
        (
            MET,
            summary([outcome(1), outcome(2), outcome(3, "unresolved"), outcome(4, "acknowledgedUnverified")]),
            ADVISORY,
            ["the unverified share 0.5 above 0.25"],
        ),
        (
            MET,
            summary(verdicts=["allow"] * 8 + ["unresolved"] * 2),
            ADVISORY,
            ["the unresolved-conflict rate 0.2 above 0.1"],
        ),
        (
            MET,
            summary(verdicts=[]),
            ADVISORY,
            ["no verdict of the fabric in the window shows the unresolved-conflict rate"],
        ),
        (
            MET,
            summary(end=START + timedelta(hours=1)),
            ADVISORY,
            ["the summary covers 3600 s of the criteria's window of 86400 s"],
        ),
        (
            MET,
            summary(),
            Authority("closedLoopFull", "closedLoopFull"),
            ["the copy stands at closedLoopFull, the grant's ceiling closedLoopFull reached"],
        ),
        (
            MET,
            summary(),
            Authority("advisory", "advisory"),
            ["the copy stands at advisory, the grant's ceiling advisory reached"],
        ),
        (
            MET,
            summary(),
            Authority("suspended", "closedLoopFull"),
            ["the copy is suspended, which evaluation does not promote"],
        ),
        (
            MET,
            summary(),
            Authority("admittedNotActive", "closedLoopFull"),
            ["the copy is admittedNotActive, which evaluation does not promote"],
        ),
    ],
)
def test_a_criterion_that_does_not_hold_keeps_the_copy_and_is_named(
    objectives: dict[str, Status], window: Summary, authority: Authority, unmet: list[str]
) -> None:
    found = promotion_of(CRITERIA, objectives, window, authority)
    assert found.to is None and list(found.unmet) == unmet


def test_criteria_without_what_they_hold_are_refused() -> None:
    with pytest.raises(ValueError, match="the promotion criteria lack minFinalOutcomes, maxUnverifiedShare"):
        Criteria.of({"window": "PT1H", "maxUnresolvedConflictRate": 0.1})


@pytest.mark.parametrize(
    ("objectives", "window", "authority", "spent", "state"),
    [
        ({**MET, "link-availability": Status.NOT_MET}, summary(), ADVISORY, {"link-availability"}, "failed"),
        (
            {**MET, "link-availability": Status.NOT_MET},
            summary(),
            Authority("suspended", "closedLoopFull"),
            (),
            "unsafe",
        ),
        (MET, summary(), Authority("suspended", "closedLoopFull"), (), "unsafe"),
        ({**MET, "link-availability": Status.NOT_MET}, summary(), ADVISORY, (), "restricted"),
        (
            {**MET, "link-availability": Status.NOT_MET},
            summary(),
            Authority("advisory", "advisory"),
            (),
            "degraded",
        ),
        (
            {**MET, "link-capacity-ratio": Status.AT_RISK},
            summary(),
            Authority("advisory", "advisory"),
            {"link-capacity-ratio"},
            "degraded",
        ),
        (MET, summary(faults=["suppressedIntent"]), Authority("advisory", "advisory"), (), "observe"),
        (MET, summary([outcome(1, "unresolved")]), Authority("advisory", "advisory"), (), "observe"),
        (MET, summary(faults=["deadlineOverrun"]), Authority("advisory", "advisory"), (), "healthy"),
        (
            {**MET, "link-capacity-ratio": Status.UNKNOWN},
            summary(),
            Authority("advisory", "advisory"),
            (),
            "healthy",
        ),
    ],
)
def test_the_assurance_state_is_the_first_rule_that_holds(
    objectives: dict[str, Status], window: Summary, authority: Authority, spent: set[str], state: str
) -> None:
    assert assurance_of(objectives, window, authority, spent=spent) == AssuranceState(state)


SEVERITY = list(AssuranceState)
STATES = [*LADDER, "suspended", "admittedNotActive"]
WORSE = {Status.MET: [Status.AT_RISK, Status.NOT_MET], Status.AT_RISK: [Status.NOT_MET], Status.NOT_MET: []}


@pytest.mark.property
@settings(max_examples=300, deadline=None)
@given(
    statuses=st.lists(st.sampled_from([Status.MET, Status.AT_RISK, Status.NOT_MET]), min_size=1, max_size=3),
    unverified=st.integers(0, 2),
    faults=st.integers(0, 2),
    held=st.sampled_from(STATES),
    ceiling=st.sampled_from(LADDER),
    spent=st.booleans(),
    worsen=st.sampled_from(["objective", "outcome", "fault", "authority", "budget"]),
    which=st.integers(0, 2),
)
def test_fw_9_5_a_worse_item_worsens_the_assurance_state_or_keeps_it(
    statuses: list[Status],
    unverified: int,
    faults: int,
    held: str,
    ceiling: str,
    spent: bool,
    worsen: str,
    which: int,
) -> None:
    """[FW] 9.5: the state the five items give is the first rule that holds, failed down to healthy; whatever
    item turns worse (an objective's status, an outcome unverified, a conformance fault, the copy lowered or
    suspended, the budget spent), the state turns worse or stays."""
    objectives = {f"kpi-{i}": s for i, s in enumerate(statuses)}
    kinds = ["acknowledgedUnverified" if n <= unverified else "acknowledgedVerified" for n in range(1, 4)]
    outcomes = [outcome(n, kind) for n, kind in enumerate(kinds, start=1)]

    def state(
        objectives: dict[str, Status], extra: int, more_faults: int, held: str, spent: bool
    ) -> AssuranceState:
        unresolved = [outcome(10 + n, "unresolved") for n in range(extra)]
        window = summary([*outcomes, *unresolved], faults=["suppressedIntent"] * more_faults)
        budget = set(objectives) if spent else set()
        return assurance_of(objectives, window, Authority(held, ceiling), spent=budget)

    before = state(objectives, 0, faults, held, spent)
    after_objectives, extra, more_faults, after_held, after_spent = dict(objectives), 0, faults, held, spent
    if worsen == "objective":
        kpi = f"kpi-{which % len(statuses)}"
        choices = WORSE[objectives[kpi]]
        if choices:
            after_objectives[kpi] = choices[-1]
    elif worsen == "outcome":
        extra = 1
    elif worsen == "fault":
        more_faults += 1
    elif worsen == "authority" and held in LADDER:
        after_held = "suspended" if held == LADDER[0] else LADDER[LADDER.index(held) - 1]
    elif worsen == "budget":
        after_spent = True
    after = state(after_objectives, extra, more_faults, after_held, after_spent)
    assert SEVERITY.index(after) >= SEVERITY.index(before), (before, after)


def test_the_report_holds_the_five_items_over_its_window() -> None:
    changes = [
        AuthorityChange("closedLoopFull", "advisory", "DEM-CONFORMANCE", START + timedelta(hours=3)),
        AuthorityChange("advisory", "closedLoopReduced", "EVAL-PROMOTION", START + timedelta(hours=9)),
        AuthorityChange("monitoringOnly", "closedLoopFull", "GATE-PASSED", START - timedelta(hours=1)),
    ]
    window = summary(
        [outcome(1), outcome(2, latency_s=4.0), outcome(3, "acknowledgedUnverified")],
        verdicts=["allow", "allow", "defer", "unresolved"],
        faults=["suppressedIntent", "deadlineOverrun", "deadlineOverrun"],
    )
    report = report_of(
        {"link-availability": Status.AT_RISK, "link-capacity-ratio": Status.MET},
        window,
        Authority("closedLoopReduced", "closedLoopFull", list(reversed(changes))),
        cycles=40,
        latencies=[0.1, 0.2, 0.25, 0.9],
    )
    document = report.model_dump(mode="json", by_alias=True)
    assert document["window"] == {"start": "2026-12-15T00:00:00Z", "end": "2026-12-16T00:00:00Z"}
    assert document["state"] == "restricted"
    assert document["objectives"] == [
        {"kpi": "link-availability", "status": "atRisk"},
        {"kpi": "link-capacity-ratio", "status": "met"},
    ]
    assert document["outcomes"] == {
        "acknowledgedVerified": 2,
        "acknowledgedUnverified": 1,
        "rejected": 0,
        "unresolved": 0,
        "latencyP50": 2.0,
        "latencyP99": 4.0,
    }
    assert document["verdicts"] == {
        "allow": 2,
        "modify": 0,
        "defer": 1,
        "deny": 0,
        "unresolved": 1,
        "deferralRate": 0.25,
        "unresolvedConflictRate": 0.25,
    }
    assert document["faults"] == {"suppressedIntent": 1}
    assert document["deadlines"] == {"overruns": 2, "missRate": 0.05, "jitter": pytest.approx(0.7)}
    assert [(c["from"], c["to"], c["at"]) for c in document["authorityChanges"]] == [
        ("closedLoopFull", "advisory", "2026-12-15T03:00:00Z"),
        ("advisory", "closedLoopReduced", "2026-12-15T09:00:00Z"),
    ], "the changes within the window, in their order"
    quiet = report_of({}, summary_of(START, END, []), Authority("advisory", "advisory")).model_dump(
        mode="json", by_alias=True
    )
    assert quiet["state"] == "healthy" and quiet["deadlines"] == {
        "overruns": 0,
        "missRate": None,
        "jitter": None,
    }
    assert quiet["outcomes"]["latencyP50"] is None and quiet["verdicts"]["deferralRate"] is None
    with pytest.raises(ValueError, match="2 overruns in 0 cycles: more overruns than cycles"):
        report_of(MET, window, ADVISORY, cycles=0)
    assert report_of(MET, window, ADVISORY, cycles=2).deadlines.miss_rate == 1.0
