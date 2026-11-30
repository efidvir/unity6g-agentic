"""What the runtime records when a message, a call or an output fails its checks.

Each fault is counted against the binding it concerns and kept as an event for the agent host, which decides
what follows (guide Section 3.9)."""

import time
from collections import Counter, deque
from collections.abc import Iterator
from dataclasses import dataclass, field
from enum import StrEnum


class FaultKind(StrEnum):
    """What the runtime records, named as guide Annex F.10 names it: the reason code where the guide reserves
    one, otherwise the kind of conformance fault of its Table F-6, and a name of the runtime's own where the
    guide has neither."""

    ING_ORIGIN = "ING-ORIGIN"
    """The message arrived on a binding the configuration does not declare as an input."""
    ING_ENVELOPE = "ING-ENVELOPE"
    """A mandatory structure of the envelope is missing or malformed: rejected at ingress ([FW] 3.3.4)."""
    ING_SCHEMA = "ING-SCHEMA"
    """The message fails its schema outside the envelope: rejected at ingress ([FW] 3.3.4)."""
    GEN_STALE = "GEN-STALE"
    """The message is of an older generation than the binding record: discarded ([FW] 3.3.4)."""
    DEADLINE_OVERRUN = "deadlineOverrun"
    """The logic did not answer within its deadline: abandoned, an error of the logic ([FW] 3.7.3)."""
    LOGIC_RESTARTED = "logicRestarted"
    """The logic overran its deadline repeatedly; the runtime asks for its container to be restarted."""
    LOGIC_ERROR = "logicError"
    """The logic failed or answered with something other than its contract."""
    POST_PLATFORM_FIELD = "POST-PLATFORM-FIELD"
    """The logic set a field the platform computes: refused ([FW] 3.3.4)."""
    POST_CONTRACT = "POST-CONTRACT"
    """An output of a flow without an output binding, or a stamped message that fails its schema."""
    GATE_MODEL = "GATE-MODEL"
    """Describe answered with another build than the descriptor pins: the gate's model check fails."""
    AE_UNDECLARED_TYPE = "AE-UNDECLARED-TYPE"
    """An Analytics Engine's logic returned an insight of a type its descriptor does not declare: dropped."""


CONFORMANCE_FAULTS: dict[FaultKind, str] = {
    FaultKind.POST_PLATFORM_FIELD: "platformFieldSet",
    FaultKind.DEADLINE_OVERRUN: "deadlineOverrun",
    FaultKind.LOGIC_RESTARTED: "logicRestarted",
    FaultKind.AE_UNDECLARED_TYPE: "undeclaredInsightType",
}
"""The faults that count against the agent itself, with their kind of conformance fault (guide Table F-6)."""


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
