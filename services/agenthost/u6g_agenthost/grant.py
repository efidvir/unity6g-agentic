"""The admission grant (specification Sections 16.1 and 19.2): what the admitting AI/ML domain grants one
generation of an instance, signed with that domain's key.

The grant travels in the instantiation request and the AgentInstance as {registry, ref, signature}: the
registry is the admitting AI/ML domain, the ref the grant's identity, grt-…, and the signature a JSON Web
Signature in its compact form, EdDSA over Ed25519 (RFC 7515, RFC 8037), whose payload is the grant itself:

    iss         the admitting AI/ML domain          jti         the grant's identity, grt-…
    sub         the instance's identity             gen         its generation
    descriptor  the admitted descriptor's content hash
    ceiling     the highest authority state         band        the priority band, {name, rank}
    controlScope    the scope view bound to identities the agent may act on
    narrowedBounds  the bounds narrowed below the action space
    iat, exp    when it was issued and until when it holds

The agent host verifies the signature against the AI/ML domain's key set, named by the key's thumbprint
(RFC 7638), and checks every claim against the instance it is about to realize."""

import base64
import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from cryptography.exceptions import InvalidSignature
from u6g.fabric.token import ALGORITHM, KeySet, Signer

from u6g_agenthost.crds import AUTHORITY_STATES

SKEW = 5.0
"""The seconds by which the clocks of the AI/ML domain and the agent host may differ."""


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
    instance: str
    generation: int
    descriptor: str
    ceiling: str
    band: Mapping[str, Any]
    control_scope: Mapping[str, Any]
    narrowed_bounds: list[Mapping[str, Any]]
    issued: int
    expires: int

    def claims(self) -> dict[str, Any]:
        return {
            "iss": self.registry,
            "jti": self.ref,
            "sub": self.instance,
            "gen": self.generation,
            "descriptor": self.descriptor,
            "ceiling": self.ceiling,
            "band": dict(self.band),
            "controlScope": dict(self.control_scope),
            "narrowedBounds": [dict(b) for b in self.narrowed_bounds],
            "iat": self.issued,
            "exp": self.expires,
        }


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _unb64(text: str) -> bytes:
    if not text or any(
        c not in "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_" for c in text
    ):
        raise GrantRefused(["a part of the signature is not base64url"])
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def _part(value: Mapping[str, Any]) -> str:
    return _b64(json.dumps(value, separators=(",", ":"), sort_keys=True).encode("utf-8"))


def _object(part: str) -> dict[str, Any]:
    try:
        value = json.loads(_unb64(part))
    except (ValueError, UnicodeDecodeError) as err:
        raise GrantRefused(["a part of the signature is not JSON"]) from err
    if not isinstance(value, dict):
        raise GrantRefused(["a part of the signature is not a JSON object"])
    return value


async def sign_grant(grant: Grant, signer: Signer) -> dict[str, str]:
    """The grant as the request and the AgentInstance carry it: {registry, ref, signature}."""
    header = {"alg": ALGORITHM, "kid": signer.key_id, "typ": "u6g-grant+jwt"}
    signing_input = f"{_part(header)}.{_part(grant.claims())}"
    signature = await signer.sign(signing_input.encode("ascii"))
    return {"registry": grant.registry, "ref": grant.ref, "signature": f"{signing_input}.{_b64(signature)}"}


def verify_grant(
    grant: Mapping[str, Any],
    keys: Mapping[str, KeySet],
    *,
    instance: str,
    generation: int,
    descriptor: str,
    now: float,
) -> Grant:
    """The claims of a grant whose signature verifies against its AI/ML domain's keys and whose claims name
    this instance, generation and descriptor, issued and not expired; GrantRefused otherwise, with every
    claim that does not hold."""
    registry, ref, token = grant.get("registry"), grant.get("ref"), grant.get("signature")
    if not isinstance(registry, str) or not isinstance(ref, str) or not isinstance(token, str):
        raise GrantRefused(["a grant names its registry, its reference and its signature"])
    parts = token.split(".")
    if len(parts) != 3:
        raise GrantRefused(["the grant's signature has three parts"])
    header, payload = _object(parts[0]), _object(parts[1])
    if header.get("alg") != ALGORITHM or "crit" in header:
        raise GrantRefused(["the grant is not signed with EdDSA"])
    key_set = keys.get(registry)
    if key_set is None:
        raise GrantRefused([f"the agent host holds no keys of the AI/ML domain {registry}"])
    kid = header.get("kid")
    key = key_set.get(kid) if isinstance(kid, str) else None
    if key is None:
        raise GrantRefused([f"the key {kid!r} is not a key of {registry}"])
    try:
        key.verify(_unb64(parts[2]), f"{parts[0]}.{parts[1]}".encode("ascii"))
    except InvalidSignature as err:
        raise GrantRefused(["the grant's signature does not verify"]) from err
    reasons = []
    expected = {"iss": registry, "jti": ref, "sub": instance, "gen": generation, "descriptor": descriptor}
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
        instance=instance,
        generation=generation,
        descriptor=descriptor,
        ceiling=payload["ceiling"],
        band=payload["band"],
        control_scope=payload["controlScope"],
        narrowed_bounds=list(payload["narrowedBounds"]),
        issued=payload["iat"],
        expires=payload["exp"],
    )
