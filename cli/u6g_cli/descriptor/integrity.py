"""The integrity of a descriptor ([FW] 3.5.16): the content hash over its canonical form, and the publisher's
signature over that hash, a detached JSON Web Signature with Ed25519 (specification, the descriptor
toolchain).

- The canonical form is RFC 8785's form of the descriptor without integrity.contentHash and
  integrity.signature, the two values computed from it; the content hash is SHA-256 over it, written
  sha256:<64 hexadecimal digits> (u6g.runtime.canonical_digest).
- The signature is a JWS (RFC 7515) in the compact form with its payload detached: the protected header
  {"alg":"EdDSA","kid":<the key's identity>} (RFC 8037), the payload the content hash as written, and the
  signature over BASE64URL(header) "." BASE64URL(payload). The payload part of the compact form is empty.
- The key that verifies it is the one registered for the publisher in the agent's trust domain
  (ownership.trustDomain): a trust store lists each trust domain's keys as JWKs (RFC 8037, OKP Ed25519) by
  their kid.

A signer holds the private key: a JWK file for development and tests, or a key of OpenBao's transit engine,
which signs without the key leaving it (specification: OpenBao, the transit engine for every signing key)."""

import base64
import copy
import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

import httpx
import rfc8785
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from u6g.runtime.digest import canonical_digest

UNSIGNED = ("contentHash", "signature")
ALGORITHM = "EdDSA"


class IntegrityError(ValueError):
    """A signature, key or trust store the toolchain cannot use, with what is wrong."""


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def unb64url(text: str) -> bytes:
    try:
        return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
    except (ValueError, TypeError) as err:
        raise IntegrityError(f"not base64url: {text[:20]!r}") from err


def unsigned(descriptor: Mapping[str, Any]) -> dict[str, Any]:
    """The descriptor without the values computed from its canonical form."""
    found = copy.deepcopy(dict(descriptor))
    integrity = found.get("integrity")
    if isinstance(integrity, dict):
        for name in UNSIGNED:
            integrity.pop(name, None)
    return found


def canonical_form(descriptor: Mapping[str, Any]) -> bytes:
    return rfc8785.dumps(unsigned(descriptor))


def content_hash(descriptor: Mapping[str, Any]) -> str:
    return canonical_digest(unsigned(descriptor))


# Keys


def public_jwk(key: Ed25519PublicKey, kid: str) -> dict[str, str]:
    raw = key.public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
    return {"kty": "OKP", "crv": "Ed25519", "kid": kid, "x": b64url(raw)}


def private_jwk(key: Ed25519PrivateKey, kid: str) -> dict[str, str]:
    raw = key.private_bytes(
        serialization.Encoding.Raw, serialization.PrivateFormat.Raw, serialization.NoEncryption()
    )
    return {**public_jwk(key.public_key(), kid), "d": b64url(raw)}


def _okp(jwk: Any) -> tuple[str, bytes, bytes | None]:
    if not isinstance(jwk, Mapping) or jwk.get("kty") != "OKP" or jwk.get("crv") != "Ed25519":
        raise IntegrityError("a key is a JWK of kty OKP and crv Ed25519")
    kid, x = jwk.get("kid"), jwk.get("x")
    if not isinstance(kid, str) or not kid or not isinstance(x, str):
        raise IntegrityError("a key names its kid and its public part x")
    d = jwk.get("d")
    return kid, unb64url(x), None if d is None else unb64url(str(d))


@dataclass(frozen=True)
class TrustStore:
    """The publishers' keys of each trust domain, by kid."""

    domains: Mapping[str, Mapping[str, Ed25519PublicKey]]

    @classmethod
    def parse(cls, data: Any) -> "TrustStore":
        """{"trustDomains": {"<domain>": {"keys": [JWK, ...]}}}."""
        domains = data.get("trustDomains") if isinstance(data, Mapping) else None
        if not isinstance(domains, Mapping):
            raise IntegrityError("a trust store holds trustDomains, each with its keys")
        found: dict[str, dict[str, Ed25519PublicKey]] = {}
        for domain, entry in domains.items():
            keys = entry.get("keys") if isinstance(entry, Mapping) else None
            if not isinstance(keys, list):
                raise IntegrityError(f"the trust domain {domain} lists no keys")
            for jwk in keys:
                kid, x, _ = _okp(jwk)
                try:
                    found.setdefault(str(domain), {})[kid] = Ed25519PublicKey.from_public_bytes(x)
                except ValueError as err:
                    raise IntegrityError(f"the key {kid} of {domain} is no Ed25519 key") from err
        return cls(found)

    @classmethod
    def load(cls, path: Path) -> "TrustStore":
        try:
            return cls.parse(json.loads(path.read_text()))
        except (OSError, json.JSONDecodeError) as err:
            raise IntegrityError(f"{path}: {err}") from err

    def key(self, domain: str, kid: str) -> Ed25519PublicKey:
        keys = self.domains.get(domain)
        if keys is None:
            raise IntegrityError(f"the trust store holds no keys for the trust domain {domain!r}")
        if kid not in keys:
            raise IntegrityError(f"the trust domain {domain} registers no key {kid!r}")
        return keys[kid]


# Signers


class Signer(Protocol):
    @property
    def kid(self) -> str: ...

    def sign(self, data: bytes) -> bytes: ...


@dataclass(frozen=True)
class LocalSigner:
    """A private key held in a JWK file: for development and tests."""

    kid: str
    key: Ed25519PrivateKey

    @classmethod
    def from_jwk(cls, jwk: Any) -> "LocalSigner":
        kid, _, d = _okp(jwk)
        if d is None:
            raise IntegrityError(f"the key {kid} holds no private part d")
        return cls(kid, Ed25519PrivateKey.from_private_bytes(d))

    @classmethod
    def load(cls, path: Path) -> "LocalSigner":
        try:
            return cls.from_jwk(json.loads(path.read_text()))
        except (OSError, json.JSONDecodeError) as err:
            raise IntegrityError(f"{path}: {err}") from err

    def sign(self, data: bytes) -> bytes:
        return self.key.sign(data)


@dataclass
class TransitSigner:
    """A key of OpenBao's transit engine: POST /v1/<mount>/sign/<key> signs the input with the key's latest
    version, and the key never leaves OpenBao. The token comes from OpenBao's own login at run time."""

    kid: str
    address: str
    key_name: str
    token: str
    mount: str = "transit"
    transport: httpx.BaseTransport | None = None
    timeout_s: float = 10.0

    def sign(self, data: bytes) -> bytes:
        url = f"{self.address.rstrip('/')}/v1/{self.mount}/sign/{self.key_name}"
        body = {"input": base64.b64encode(data).decode()}
        try:
            with httpx.Client(transport=self.transport, timeout=self.timeout_s) as client:
                answer = client.post(url, json=body, headers={"X-Vault-Token": self.token})
        except httpx.HTTPError as err:
            raise IntegrityError(f"OpenBao: {type(err).__name__}: {err}") from err
        if answer.status_code != 200:
            raise IntegrityError(f"OpenBao answered {answer.status_code} to the signing of {self.key_name}")
        signature = answer.json().get("data", {}).get("signature", "")
        prefix, _, encoded = str(signature).rpartition(":")
        if not prefix.startswith("vault:v") or not encoded:
            raise IntegrityError(f"OpenBao answered the signature {str(signature)[:24]!r}")
        return base64.b64decode(encoded)


# The signature


def sign_detached(payload: bytes, signer: Signer) -> str:
    header = b64url(rfc8785.dumps({"alg": ALGORITHM, "kid": signer.kid}))
    signature = signer.sign(f"{header}.{b64url(payload)}".encode())
    return f"{header}..{b64url(signature)}"


def verify_detached(jws: str, payload: bytes, key_of: Any) -> str:
    """The kid of a detached JWS that verifies over the payload with the key key_of(kid) gives; raises
    IntegrityError otherwise."""
    parts = jws.split(".")
    if len(parts) != 3 or parts[1] != "":
        raise IntegrityError("the signature is a compact JWS whose payload is detached")
    try:
        header = json.loads(unb64url(parts[0]))
    except json.JSONDecodeError as err:
        raise IntegrityError("the signature's header is no JSON") from err
    if not isinstance(header, dict) or header.get("alg") != ALGORITHM or not header.get("kid"):
        raise IntegrityError(f"the signature's header names the algorithm {ALGORITHM} and a kid")
    if set(header) - {"alg", "kid"}:
        raise IntegrityError(f"the signature's header holds {sorted(set(header) - {'alg', 'kid'})}")
    kid = str(header["kid"])
    key: Ed25519PublicKey = key_of(kid)
    try:
        key.verify(unb64url(parts[2]), f"{parts[0]}.{b64url(payload)}".encode())
    except InvalidSignature as err:
        raise IntegrityError(f"the signature does not verify with the key {kid}") from err
    return kid


def sign(descriptor: Mapping[str, Any], signer: Signer) -> dict[str, Any]:
    """The descriptor with its content hash and its publisher's signature over it."""
    signed = copy.deepcopy(dict(descriptor))
    digest = content_hash(signed)
    integrity = signed.setdefault("integrity", {})
    if not isinstance(integrity, dict):
        raise IntegrityError("the descriptor's integrity is an object")
    integrity["contentHash"] = digest
    integrity["signature"] = sign_detached(digest.encode(), signer)
    return signed


def verify(descriptor: Mapping[str, Any], trust: TrustStore) -> str:
    """The kid of the publisher's key when the content hash matches the canonical form and the signature
    verifies with the key registered in the descriptor's trust domain; raises IntegrityError otherwise."""
    integrity = descriptor.get("integrity")
    if not isinstance(integrity, Mapping):
        raise IntegrityError("the descriptor carries no integrity")
    written, computed = integrity.get("contentHash"), content_hash(descriptor)
    if written != computed:
        raise IntegrityError(f"the content hash is {written}; the canonical form's is {computed}")
    domain = (descriptor.get("ownership") or {}).get("trustDomain")
    if not isinstance(domain, str) or not domain:
        raise IntegrityError("the descriptor names no trust domain, whose keys verify its signature")
    return verify_detached(
        str(integrity.get("signature", "")), computed.encode(), lambda kid: trust.key(domain, kid)
    )


__all__ = [
    "ALGORITHM",
    "IntegrityError",
    "LocalSigner",
    "Signer",
    "TransitSigner",
    "TrustStore",
    "canonical_form",
    "content_hash",
    "private_jwk",
    "public_jwk",
    "sign",
    "sign_detached",
    "verify",
    "verify_detached",
]
