"""The runtime of a capability: envelopes, the five stages, the logic service, deadlines (guide Chapter 3).

The pieces each capability plugs in (its two gates, the envelope fields of its flows and its failure behavior)
come with the capability's own runtime; this package holds what the four share."""

from u6g.runtime.config import CONFIG_PATH, duration_seconds, load_config
from u6g.runtime.digest import canonical_digest
from u6g.runtime.faults import CONFORMANCE_FAULTS, Fault, FaultKind, FaultLog
from u6g.runtime.latency import SlidingQuantile
from u6g.runtime.logic import (
    CAPABILITY_METHOD,
    LOGIC_SOCKET,
    BuildCheck,
    DeadlineExceeded,
    Logic,
    LogicClient,
    LogicError,
    check_build,
)
from u6g.runtime.pipeline import (
    FLOW_MODELS,
    ID_PREFIX,
    Admitted,
    AuthoritySource,
    Bindings,
    CapabilityPipeline,
    Cycle,
    EnvelopeFields,
    FailurePolicy,
    GateDecision,
    Inbound,
    Mediation,
    Outcome,
    Output,
    PostGate,
    PreGate,
    Situation,
    StampContext,
    new_traceparent,
    parameters_struct,
)
from u6g.runtime.records import BindingRecords

__all__ = [
    "CAPABILITY_METHOD",
    "CONFIG_PATH",
    "CONFORMANCE_FAULTS",
    "FLOW_MODELS",
    "ID_PREFIX",
    "LOGIC_SOCKET",
    "Admitted",
    "AuthoritySource",
    "BindingRecords",
    "Bindings",
    "BuildCheck",
    "CapabilityPipeline",
    "Cycle",
    "DeadlineExceeded",
    "EnvelopeFields",
    "FailurePolicy",
    "Fault",
    "FaultKind",
    "FaultLog",
    "GateDecision",
    "Inbound",
    "Logic",
    "LogicClient",
    "LogicError",
    "Mediation",
    "Outcome",
    "Output",
    "PostGate",
    "PreGate",
    "Situation",
    "SlidingQuantile",
    "StampContext",
    "canonical_digest",
    "check_build",
    "duration_seconds",
    "load_config",
    "new_traceparent",
    "parameters_struct",
]
