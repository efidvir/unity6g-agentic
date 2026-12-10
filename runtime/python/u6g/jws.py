"""Compact JSON Web Signatures, EdDSA over Ed25519 (RFC 7515, RFC 8037), as the AI/ML domains sign and the
agent hosts verify: grants and authority records (specification Section 22). The header names the key by its
RFC 7638 thumbprint and the type of document, and the payload is the document's claims."""

import base64
import json
from collections.abc import Mapping
from typing import Any

from cryptography.exceptions import InvalidSignature

from u6g.fabric.token import ALGORITHM, KeySet, Signer

GRANT = "u6g-grant+jwt"
"""The type of a grant (specification Section 16.1)."""
RECORD = "u6g-authority-record+jwt"
"""The type of an authority record (specification Sections 15.2 and 16.2)."""
_B64URL = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_")


class SignatureRefused(Exception):
    """A signed document the agent host does not accept, with every reason found."""

    def __init__(self, reasons: list[str]) -> None:
        super().__init__("; ".join(reasons))
        self.reasons = reasons


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _unb64(text: str) -> bytes:
    if not text or any(c not in _B64URL for c in text):
        raise SignatureRefused(["a part of the signature is not base64url"])
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def _part(value: Mapping[str, Any]) -> str:
    return _b64(json.dumps(value, separators=(",", ":"), sort_keys=True).encode("utf-8"))


def _object(part: str) -> dict[str, Any]:
    try:
        value = json.loads(_unb64(part))
    except (ValueError, UnicodeDecodeError) as err:
        raise SignatureRefused(["a part of the signature is not JSON"]) from err
    if not isinstance(value, dict):
        raise SignatureRefused(["a part of the signature is not a JSON object"])
    return value


def claims_of(token: str) -> dict[str, Any]:
    """The claims of a compact JWS read apart from its verification, to know what it concerns before it is
    verified (which keys, which copy); SignatureRefused where it holds no claims."""
    parts = token.split(".")
    if len(parts) != 3:
        raise SignatureRefused(["the signature has three parts"])
    return _object(parts[1])


async def sign(claims: Mapping[str, Any], signer: Signer, typ: str) -> str:
    """The claims signed in the compact form, the header naming the signer's key and the type."""
    header = {"alg": ALGORITHM, "kid": signer.key_id, "typ": typ}
    signing_input = f"{_part(header)}.{_part(claims)}"
    signature = await signer.sign(signing_input.encode("ascii"))
    return f"{signing_input}.{_b64(signature)}"


def verify(token: str, keys: Mapping[str, KeySet], issuer: str, typ: str) -> dict[str, Any]:
    """The claims of a document of the type given whose signature verifies against a key of the issuer;
    SignatureRefused otherwise. The claims themselves are the caller's to check."""
    parts = token.split(".")
    if len(parts) != 3:
        raise SignatureRefused(["the signature has three parts"])
    header, payload = _object(parts[0]), _object(parts[1])
    if header.get("alg") != ALGORITHM or "crit" in header:
        raise SignatureRefused(["the document is not signed with EdDSA"])
    if header.get("typ") != typ:
        raise SignatureRefused([f"the document is a {header.get('typ')!r}, where a {typ} is expected"])
    key_set = keys.get(issuer)
    if key_set is None:
        raise SignatureRefused([f"the agent host holds no keys of the AI/ML domain {issuer}"])
    kid = header.get("kid")
    key = key_set.get(kid) if isinstance(kid, str) else None
    if key is None:
        raise SignatureRefused([f"the key {kid!r} is not a key of {issuer}"])
    try:
        key.verify(_unb64(parts[2]), f"{parts[0]}.{parts[1]}".encode("ascii"))
    except InvalidSignature as err:
        raise SignatureRefused(["the signature does not verify"]) from err
    return payload
