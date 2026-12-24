"""The admission grant (specification Sections 16.1 and 19.2): what the admitting AI/ML domain grants the
agent an admission request asks for, signed with that domain's key. The grant names the request; the identity
and the generations of the instance are the DMO's to assign ([FW] 9.1), and the grant holds for each of them.

The grant travels in the instantiation request and the AgentInstance as {registry, ref, signature}: the
registry is the admitting AI/ML domain, the ref the grant's identity, grt-…, and the signature a JSON Web
Signature in its compact form, EdDSA over Ed25519 (RFC 7515, RFC 8037), whose payload is the grant itself:

    iss         the admitting AI/ML domain          jti         the grant's identity, grt-<request>
    sub         the admission request it answers
    descriptor  the admitted descriptor's content hash
    ceiling     the highest authority state         band        the priority band, {name, rank}
    controlScope    the scope view bound to identities the agent may act on
    narrowedBounds  the bounds narrowed below the action space
    demotion    the thresholds that lower the enforced copy at once (Section 15.5; [FW] 9.4)
    iat, exp    when it was issued and until when it holds

The demotion thresholds are the admitting AI/ML domain's decision, as the owner approved on 2026-12-08:
{"window": <ISO 8601 duration>, "thresholds": [{"trigger", "count", "state"}]}, each threshold holding once
the count of its trigger's events within the window reaches its count, and lowering the copy to its state
(u6g_agenthost.demotion). The triggers are conformanceFaults, deadlineOverruns and unverifiedOutcomes; the
states a threshold lowers to are closedLoopReduced, advisory, monitoringOnly and suspended. An empty list of
thresholds is the AI/ML domain's decision that no event lowers the copy.

The agent host verifies the signature against the AI/ML domain's key set, named by the key's thumbprint
(RFC 7638), and checks every claim against the instance it is about to realize: the request is the one its
own feasibility answer assigned the instance to."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from u6g import jws
from u6g.fabric.token import KeySet, Signer
from u6g.runtime.config import duration_seconds

from u6g_agenthost.crds import AUTHORITY_STATES

SKEW = 5.0
"""The seconds by which the clocks of the AI/ML domain and the agent host may differ."""
GRANT = jws.GRANT
TRIGGERS = ("conformanceFaults", "deadlineOverruns", "unverifiedOutcomes")
"""What a demotion threshold counts: the runtimes' conformance faults, their deadline overruns, and the
Actuator's outcomes it could not verify (Section 15.5)."""
DEMOTED = ("closedLoopReduced", "advisory", "monitoringOnly", "suspended")
"""The states a demotion threshold may lower the copy to."""


@dataclass(frozen=True)
class Threshold:
    """A demotion threshold: once the count of its trigger's events within the window reaches its count, the
    copy is lowered to its state."""

    trigger: str
    count: int
    state: str


@dataclass(frozen=True)
class Demotion:
    """The demotion thresholds a grant declares, over one window."""

    window: float
    thresholds: tuple[Threshold, ...]


def demotion_problems(claim: Any) -> list[str]:
    """What does not hold of a grant's demotion claim, every problem."""
    if not isinstance(claim, dict):
        return ["the grant's demotion is an object with its window and its thresholds"]
    problems = []
    window = claim.get("window")
    try:
        seconds = duration_seconds(window) if isinstance(window, str) else 0.0
    except ValueError:
        seconds = 0.0
    if seconds <= 0:
        problems.append(
            f"the grant's demotion window {window!r} is not a duration of fixed length above zero"
        )
    thresholds = claim.get("thresholds")
    if not isinstance(thresholds, list):
        return [*problems, "the grant's demotion thresholds are a list"]
    for i, threshold in enumerate(thresholds):
        if not isinstance(threshold, dict):
            problems.append(f"the grant's demotion threshold {i} is an object")
            continue
        named = f"the grant's demotion threshold {i}"
        if threshold.get("trigger") not in TRIGGERS:
            problems.append(f"{named} counts {threshold.get('trigger')!r}, none of {', '.join(TRIGGERS)}")
        count = threshold.get("count")
        if not isinstance(count, int) or isinstance(count, bool) or count < 1:
            problems.append(f"{named} has the count {count!r}; a whole number above 0 is due")
        if threshold.get("state") not in DEMOTED:
            problems.append(f"{named} lowers to {threshold.get('state')!r}, none of {', '.join(DEMOTED)}")
    return problems


def demotion_of(claim: Mapping[str, Any]) -> Demotion:
    """The demotion thresholds of a claim that holds (demotion_problems)."""
    return Demotion(
        window=duration_seconds(claim["window"]),
        thresholds=tuple(Threshold(t["trigger"], t["count"], t["state"]) for t in claim["thresholds"]),
    )


class GrantRefused(Exception):
    """A grant the agent host does not accept, with every reason found."""

    def __init__(self, reasons: list[str]) -> None:
        super().__init__("; ".join(reasons))
        self.reasons = reasons


@dataclass(frozen=True)
class Grant:
    """The claims of a verified grant."""

    registry: str
    ref: str
    request: str
    instance: str
    generation: int
    descriptor: str
    ceiling: str
    band: Mapping[str, Any]
    control_scope: Mapping[str, Any]
    narrowed_bounds: list[Mapping[str, Any]]
    demotion: Mapping[str, Any]
    issued: int
    expires: int

    def claims(self) -> dict[str, Any]:
        return {
            "iss": self.registry,
            "jti": self.ref,
            "sub": self.request,
            "descriptor": self.descriptor,
            "ceiling": self.ceiling,
            "band": dict(self.band),
            "controlScope": dict(self.control_scope),
            "narrowedBounds": [dict(b) for b in self.narrowed_bounds],
            "demotion": {
                "window": self.demotion["window"],
                "thresholds": [dict(t) for t in self.demotion["thresholds"]],
            },
            "iat": self.issued,
            "exp": self.expires,
        }


async def sign_grant(grant: Grant, signer: Signer) -> dict[str, str]:
    """The grant as the request and the AgentInstance carry it: {registry, ref, signature}."""
    signature = await jws.sign(grant.claims(), signer, GRANT)
    return {"registry": grant.registry, "ref": grant.ref, "signature": signature}


def verify_grant(
    grant: Mapping[str, Any],
    keys: Mapping[str, KeySet],
    *,
    request: str,
    instance: str,
    generation: int,
    descriptor: str,
    now: float,
) -> Grant:
    """The claims of a grant whose signature verifies against its AI/ML domain's keys and whose claims name
    the request and the descriptor, issued and not expired, for the instance and generation the DMO assigned
    to that request; GrantRefused otherwise, with every claim that does not hold."""
    registry, ref, token = grant.get("registry"), grant.get("ref"), grant.get("signature")
    if not isinstance(registry, str) or not isinstance(ref, str) or not isinstance(token, str):
        raise GrantRefused(["a grant names its registry, its reference and its signature"])
    try:
        payload = jws.verify(token, keys, registry, GRANT)
    except jws.SignatureRefused as err:
        raise GrantRefused(err.reasons) from err
    reasons: list[str] = []
    expected = {"iss": registry, "jti": f"grt-{request}", "sub": request, "descriptor": descriptor}
    if ref != expected["jti"]:
        reasons.append(
            f"the grant's reference is {ref!r}, where the request's {expected['jti']!r} is expected"
        )
    for claim, value in expected.items():
        if payload.get(claim) != value:
            reasons.append(f"the grant's {claim} is {payload.get(claim)!r}, where {value!r} is expected")
    if payload.get("ceiling") not in AUTHORITY_STATES:
        reasons.append(f"the grant's ceiling {payload.get('ceiling')!r} is not an authority state")
    band = payload.get("band")
    if (
        not isinstance(band, dict)
        or not isinstance(band.get("name"), str)
        or not isinstance(band.get("rank"), int)
    ):
        reasons.append("the grant's band has a name and a rank")
    if not isinstance(payload.get("controlScope"), dict):
        reasons.append("the grant's control scope is an object")
    if not isinstance(payload.get("narrowedBounds"), list):
        reasons.append("the grant's narrowed bounds are a list")
    reasons += demotion_problems(payload.get("demotion"))
    issued, expires = payload.get("iat"), payload.get("exp")
    if not isinstance(issued, int) or not isinstance(expires, int):
        reasons.append("the grant states when it was issued and until when it holds")
    else:
        if issued > now + SKEW:
            reasons.append("the grant is issued in the future")
        if expires <= now - SKEW:
            reasons.append("the grant has expired")
    if reasons:
        raise GrantRefused(reasons)
    return Grant(
        registry=registry,
        ref=ref,
        request=request,
        instance=instance,
        generation=generation,
        descriptor=descriptor,
        ceiling=payload["ceiling"],
        band=payload["band"],
        control_scope=payload["controlScope"],
        narrowed_bounds=list(payload["narrowedBounds"]),
        demotion=payload["demotion"],
        issued=payload["iat"],
        expires=payload["exp"],
    )
