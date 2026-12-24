"""What the runtime records when a message, a call or an output fails its checks.

Each fault is counted against the binding it concerns and kept as an event for the agent host, which decides
what follows (guide Section 3.9): the log hands each fault to its listener as it records it, the process that
hosts the runtime sending it on ReportEvent (u6g.runtime.events)."""

import re
import time
from collections import Counter, deque
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from enum import StrEnum

REASON_CODE = re.compile(r"^[A-Z]+(-[A-Z0-9]+)+$")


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
    """The message is of an older generation than the binding record, or of a newer one the refreshed record
    does not hold: discarded ([FW] 3.3.4, 3.11)."""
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
    POST_BOUNDS = "POST-BOUNDS"
    """A Decision Engine's proposal outside its action space: an undeclared action type or parameter, a value
    outside its bounds as the authority narrows them, an urgency outside the declared levels, or a validity
    beyond the longest declared (specification Section 11.3)."""
    POST_SCOPE = "POST-SCOPE"
    """A proposal for a target outside the granted control scope, or for a parameter a hold withdrew."""
    POST_CONSTRAINT = "POST-CONSTRAINT"
    """A declared constraint does not hold, or is not known to hold, over the state of a target."""
    POST_RATIONALE = "POST-RATIONALE"
    """The rationale names evidence not supplied, an objective not the agent's, an undeclared constraint or
    an undeclared reason code ([FW] 6.5)."""
    POST_STABILITY = "POST-STABILITY"
    """A cooldown, reversal hold, largest step or rate limit refuses the proposal, against the state store."""
    MS_OUT_OF_SCOPE = "MS-OUT-OF-SCOPE"
    """A record about an object outside the granted scope view: dropped (specification Section 9.7)."""
    MS_SOURCE_SILENT = "MS-SOURCE-SILENT"
    """A source stopped reporting liveness; counted once for each loss."""
    MS_LATE = "MS-LATE"
    """A record arrived after its window closed: counted with its window's identity ([FW] 4.3.2)."""
    ACT_LAST_MILE = "ACT-LAST-MILE"
    """An intent failed the Actuator's last-mile check: its token counts refusedToken, its action type, bounds
    or scope refusedCommand ([FW] 7.7, specification Section 12.5)."""
    ACT_UNMAPPED = "ACT-UNMAPPED"
    """Translate gave no command, or a command outside the operations of the action type or on another
    target; nothing was submitted (specification Section 12.1)."""

    @property
    def reason_code(self) -> str | None:
        """The fault's reason code of Annex C where its name is one; None for the names of conformance faults
        and the runtime's own names."""
        return self.value if REASON_CODE.match(self.value) else None


CONFORMANCE_FAULTS: dict[FaultKind, str] = {
    FaultKind.POST_PLATFORM_FIELD: "platformFieldSet",
    FaultKind.DEADLINE_OVERRUN: "deadlineOverrun",
    FaultKind.LOGIC_RESTARTED: "logicRestarted",
    FaultKind.AE_UNDECLARED_TYPE: "undeclaredInsightType",
    FaultKind.POST_BOUNDS: "suppressedIntent",
    FaultKind.POST_SCOPE: "suppressedIntent",
    FaultKind.POST_CONSTRAINT: "suppressedIntent",
    FaultKind.POST_RATIONALE: "suppressedIntent",
    FaultKind.POST_STABILITY: "suppressedIntent",
    FaultKind.ACT_UNMAPPED: "unmappedCommand",
    FaultKind.MS_OUT_OF_SCOPE: "outOfScopeRecord",
}
"""The faults that count against the agent itself, with their kind of conformance fault (specification Annex
C.3)."""


@dataclass(frozen=True)
class Fault:
    kind: FaultKind
    binding: str | None
    detail: str
    invocation: str | None = None
    at: float = field(default_factory=time.time)
    conformance: str | None = None
    """The kind of conformance fault where the capability counts one its kind alone does not imply: a
    Decision Engine's proposal suppressed for its contract counts suppressedIntent (Section 11.3), and an
    intent the Actuator refuses at the last mile counts refusedToken or refusedCommand (Section 12.5)."""

    @property
    def conformance_kind(self) -> str | None:
        return self.conformance or CONFORMANCE_FAULTS.get(self.kind)


class FaultLog:
    """The faults of one capability runtime: counts by kind and binding, and the latest events in order, each
    handed to the listener as it is recorded."""

    def __init__(self, keep: int = 1024, *, listener: Callable[[Fault], None] | None = None) -> None:
        self._counts: Counter[tuple[FaultKind, str | None]] = Counter()
        self._conformance: Counter[str] = Counter()
        self._events: deque[Fault] = deque(maxlen=keep)
        self._listener = listener

    def record(self, fault: Fault) -> Fault:
        self._counts[(fault.kind, fault.binding)] += 1
        if fault.conformance_kind is not None:
            self._conformance[fault.conformance_kind] += 1
        self._events.append(fault)
        if self._listener is not None:
            self._listener(fault)
        return fault

    def conformance(self, kind: str) -> int:
        """The conformance faults of a kind, such as suppressedIntent, that count against the agent."""
        return self._conformance[kind]

    def count(self, kind: FaultKind, binding: str | None = None) -> int:
        """The faults of a kind, on one binding or, with binding None, on all of them."""
        if binding is not None:
            return self._counts[(kind, binding)]
        return sum(n for (k, _), n in self._counts.items() if k == kind)

    def events(self) -> Iterator[Fault]:
        return iter(tuple(self._events))
