"""The authority states (specification Section 15.2; [FW] 3.4.7) in the order of what they let an agent do,
from the lowest: the ladder the DMOs' enforced copies and the registries of the AI/ML domains share."""

LADDER = (
    "terminated",
    "suspended",
    "admittedNotActive",
    "monitoringOnly",
    "advisory",
    "closedLoopReduced",
    "closedLoopFull",
)
"""The authority states from the lowest: a state lower than another lets the agent do less."""
RECORDED = LADDER[1:]
"""The states an authority record decides: every state but terminated, which a termination sets."""


def rank(state: str) -> int:
    """The place of a state on the ladder; ValueError for a name that is none."""
    return LADDER.index(state)
