"""The classes and the ceiling admission finds (specification Section 16.1, its steps of classification and
ceiling; [FW] 3.3.6, 3.4.1 and 3.4.7).

- The composition class comes from the capability modes, as the toolchain's lint finds it
  (u6g_cli.descriptor.rules.composition_of): closed loop, a Decision Engine and an Actuator with a Monitoring
  System or an Analytics Engine; open loop, a Decision Engine without an Actuator; analytics, an Analytics
  Engine of its own alone; observation, a Monitoring System of its own alone; an actuation service, an
  Actuator of its own alone. Modes that form none of these form no class.
- The scope class comes from the kind of descriptor: local or global.
- The conformance class comes from the extension fields and types a descriptor uses; the descriptor schema and
  the catalog of this version hold none, so every descriptor they admit is normative.
- The ceiling is the lowest of the composition class's, the authority mode's, that of a Decision Engine whose
  logic is not declared interpretable, that of an extension agent, and the trust service's limit."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from u6g.authority.states import rank
from u6g_cli.descriptor.rules import composition_of, mode_of

COMPOSITION_CEILING = {
    "closedLoop": "closedLoopFull",
    "openLoop": "advisory",
    "analytics": "monitoringOnly",
    "observation": "monitoringOnly",
    "actuationService": "closedLoopFull",
}
"""The ceiling each composition class sets ([FW] 3.3.6). An actuation service executes the mediated intents of
the agents that delegate their Actuator to it, within those agents' authority."""
MODE_CEILING = {
    "autoExecute": "closedLoopFull",
    "guardedAutoExecute": "closedLoopReduced",
    "humanApproval": "advisory",
    "advisory": "advisory",
}
"""The ceiling each authority mode permits ([FW] 3.4.7)."""
UNINTERPRETED = "closedLoopReduced"
"""The ceiling of an agent whose decision logic is not declared interpretable ([FW] 3.4.7)."""
EXTENSION = "advisory"
"""The ceiling of an agent of extension conformance until its promotion ([FW] 3.4.7)."""


def scope_of(descriptor: Mapping[str, Any]) -> str:
    """The scope class of the kind of descriptor ([FW] 3.4.2)."""
    return "global" if descriptor.get("kind") == "GlobalAgentDescriptor" else "local"


def conformance_of(descriptor: Mapping[str, Any]) -> str:
    """The conformance class ([FW] 3.4.1): normative, since the descriptor schema and the catalog of this
    version hold no extension field or type for a descriptor to use."""
    return "normative"


@dataclass(frozen=True)
class Ceiling:
    """An instance's ceiling, and each ceiling it is the lowest of, by its source."""

    state: str
    ceilings: dict[str, str]


def ceiling_of(
    descriptor: Mapping[str, Any], composition: str, conformance: str, trust_limit: str
) -> Ceiling:
    """The ceiling of an instance of the descriptor ([FW] 3.4.7; Section 16.1): the descriptor's authority
    mode is one of MODE_CEILING's, as its rules require."""
    ceilings = {
        "composition": COMPOSITION_CEILING[composition],
        "authorityMode": MODE_CEILING[str((descriptor.get("policies") or {}).get("authorityMode"))],
        "trust": trust_limit,
    }
    de = (descriptor.get("functions") or {}).get("de") or {}
    if mode_of(descriptor, "de") != "none" and de.get("interpretable") is not True:
        ceilings["interpretability"] = UNINTERPRETED
    if conformance == "extension":
        ceilings["conformance"] = EXTENSION
    return Ceiling(min(ceilings.values(), key=rank), ceilings)


__all__ = [
    "COMPOSITION_CEILING",
    "EXTENSION",
    "MODE_CEILING",
    "UNINTERPRETED",
    "Ceiling",
    "ceiling_of",
    "composition_of",
    "conformance_of",
    "mode_of",
    "scope_of",
]
