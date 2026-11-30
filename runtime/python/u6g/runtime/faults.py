"""What the runtime records when a message, a call or an output fails its checks.

Each fault is counted against the binding it concerns and kept as an event for the agent host, which decides
what follows (guide Section 3.9). The kinds are the runtime's own; the reason codes of the catalog name the
outcomes of decisions, verdicts and transactions, and stay apart from them."""

import time
from collections import Counter, deque
from collections.abc import Iterator
from dataclasses import dataclass, field
from enum import StrEnum


class FaultKind(StrEnum):
    INGRESS_STRUCTURE = "ingress.structure"
    """A mandatory structure is missing or the schema fails: rejected where it arrives ([FW] 3.3.4)."""
    INGRESS_ORIGIN = "ingress.origin"
    """The message arrived on a binding the configuration does not declare as an input."""
    INGRESS_STALE_GENERATION = "ingress.stale-generation"
    """The message is of an older generation than the binding record: discarded ([FW] 3.3.4)."""
    LOGIC_DEADLINE = "logic.deadline"
    """The logic did not answer within its deadline: abandoned, an error of the logic ([FW] 3.7.3)."""
    LOGIC_ERROR = "logic.error"
    """The logic failed or answered with something other than its contract."""
    LOGIC_RESTART = "logic.restart"
    """The logic overran its deadline repeatedly; the runtime asks for its container to be restarted."""
    EGRESS_PLATFORM_FIELD = "egress.platform-field"
    """The logic set a field the platform computes: refused and dropped ([FW] 3.3.4)."""
    EGRESS_UNBOUND = "egress.unbound"
    """The output's flow has no declared output binding."""
    EGRESS_INVALID = "egress.invalid"
    """The stamped message fails its schema: a fault of the platform; the message stays unpublished."""
    GATE_BUILD = "gate.build"
    """Describe answered with another build than the descriptor pins: a failed activation gate."""


@dataclass(frozen=True)
class Fault:
    kind: FaultKind
    binding: str | None
    detail: str
    invocation: str | None = None
    at: float = field(default_factory=time.time)


class FaultLog:
    """The faults of one capability runtime: counts by kind and binding, and the latest events in order."""

    def __init__(self, keep: int = 1024) -> None:
        self._counts: Counter[tuple[FaultKind, str | None]] = Counter()
        self._events: deque[Fault] = deque(maxlen=keep)

    def record(self, fault: Fault) -> Fault:
        self._counts[(fault.kind, fault.binding)] += 1
        self._events.append(fault)
        return fault

    def count(self, kind: FaultKind, binding: str | None = None) -> int:
        """The faults of a kind, on one binding or, with binding None, on all of them."""
        if binding is not None:
            return self._counts[(kind, binding)]
        return sum(n for (k, _), n in self._counts.items() if k == kind)

    def events(self) -> Iterator[Fault]:
        return iter(tuple(self._events))
