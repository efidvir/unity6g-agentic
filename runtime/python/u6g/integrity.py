"""The integrity of a descriptor ([FW] 3.5.16), as every party checks it: the descriptor toolchain before it
publishes, the catalog when it registers a published version, admission before any other check
(specification Sections 3.4 and 4.5).

- The canonical form is RFC 8785's form of the descriptor without integrity.contentHash and
  integrity.signature, the two values computed from it; the content hash is SHA-256 over it, written
  sha256:<64 hexadecimal digits> (u6g.runtime.canonical_digest).
- The signature is a JWS (RFC 7515) in the compact form with its payload detached: the protected header
  {"alg":"EdDSA","kid":<the key's identity>} (RFC 8037), the payload the content hash as written, and the
  signature over BASE64URL(header) "." BASE64URL(payload). The payload part of the compact form is empty.
- The key that verifies it is one registered for the publisher, identity.publisher.org, in the agent's trust
  domain, ownership.trustDomain ([FW] 3.5.16): a trust store lists each trust domain's publishers and each
  publisher's keys as JWKs (RFC 8037, OKP Ed25519) by their kid, as the trust domain's key registry holds
  them. A key of one publisher verifies no descriptor of another.

Signing stays with the toolchain (u6g_cli.descriptor.integrity), which holds the publisher's key or reaches
it in OpenBao's transit engine."""

import base64
import copy
import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import rfc8785
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

from u6g.runtime.digest import canonical_digest

UNSIGNED = ("contentHash", "signature")
ALGORITHM = "EdDSA"


class IntegrityError(ValueError):
    """A signature, key or trust store that cannot be used, with what is wrong."""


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
    return {"kty": "OKP", "crv": "Ed25519", "kid": kid, "x": b64url(raw(key))}


def private_jwk(key: Ed25519PrivateKey, kid: str) -> dict[str, str]:
    raw = key.private_bytes(
        serialization.Encoding.Raw, serialization.PrivateFormat.Raw, serialization.NoEncryption()
    )
    return {**public_jwk(key.public_key(), kid), "d": b64url(raw)}


def okp(jwk: Any) -> tuple[str, bytes, bytes | None]:
    """The kid, the public part and the private part, where present, of an Ed25519 JWK."""
    if not isinstance(jwk, Mapping) or jwk.get("kty") != "OKP" or jwk.get("crv") != "Ed25519":
        raise IntegrityError("a key is a JWK of kty OKP and crv Ed25519")
    kid, x = jwk.get("kid"), jwk.get("x")
    if not isinstance(kid, str) or not kid or not isinstance(x, str):
        raise IntegrityError("a key names its kid and its public part x")
    d = jwk.get("d")
    return kid, unb64url(x), None if d is None else unb64url(str(d))


@dataclass(frozen=True)
class TrustStore:
    """The publishers' keys of each trust domain: domain, then publisher, then kid."""

    domains: Mapping[str, Mapping[str, Mapping[str, Ed25519PublicKey]]]

    @classmethod
    def parse(cls, data: Any) -> "TrustStore":
        """{"trustDomains": {"<domain>": {"publishers": {"<org>": {"keys": [JWK, ...]}}}}}."""
        domains = data.get("trustDomains") if isinstance(data, Mapping) else None
        if not isinstance(domains, Mapping):
            raise IntegrityError("a trust store holds trustDomains, each with its publishers")
        found: dict[str, dict[str, dict[str, Ed25519PublicKey]]] = {}
        for domain, entry in domains.items():
            publishers = entry.get("publishers") if isinstance(entry, Mapping) else None
            if not isinstance(publishers, Mapping) or not publishers:
                raise IntegrityError(f"the trust domain {domain} lists no publishers")
            for org, held in publishers.items():
                keys = held.get("keys") if isinstance(held, Mapping) else None
                if not isinstance(keys, list) or not keys:
                    raise IntegrityError(f"the publisher {org} of {domain} lists no keys")
                for jwk in keys:
                    kid, x, _ = okp(jwk)
                    try:
                        key = Ed25519PublicKey.from_public_bytes(x)
                    except ValueError as err:
                        raise IntegrityError(f"the key {kid} of {org} in {domain} is no Ed25519 key") from err
                    found.setdefault(str(domain), {}).setdefault(str(org), {})[kid] = key
        return cls(found)

    @classmethod
    def load(cls, path: Path) -> "TrustStore":
        try:
            return cls.parse(json.loads(path.read_text()))
        except (OSError, json.JSONDecodeError) as err:
            raise IntegrityError(f"{path}: {err}") from err

    def to_json(self) -> dict[str, Any]:
        """The trust store in the form parse reads."""
        return {
            "trustDomains": {
                domain: {
                    "publishers": {
                        org: {"keys": [public_jwk(key, kid) for kid, key in sorted(keys.items())]}
                        for org, keys in sorted(publishers.items())
                    }
                }
                for domain, publishers in sorted(self.domains.items())
            }
        }

    def with_key(self, domain: str, org: str, kid: str, key: Ed25519PublicKey) -> "TrustStore":
        """The trust store with a publisher's key added; a kid it holds for the publisher with another key is
        refused."""
        held = self.domains.get(domain, {}).get(org, {}).get(kid)
        if held is not None and raw(held) != raw(key):
            raise IntegrityError(
                f"the publisher {org} of {domain} registers the key {kid} with another value"
            )
        domains = {d: {o: dict(k) for o, k in p.items()} for d, p in self.domains.items()}
        domains.setdefault(domain, {}).setdefault(org, {})[kid] = key
        return TrustStore(domains)

    def key(self, domain: str, org: str, kid: str) -> Ed25519PublicKey:
        publishers = self.domains.get(domain)
        if publishers is None:
            raise IntegrityError(f"the trust store holds no keys for the trust domain {domain!r}")
        keys = publishers.get(org)
        if keys is None:
            raise IntegrityError(f"the trust domain {domain} registers no key for the publisher {org!r}")
        if kid not in keys:
            raise IntegrityError(
                f"the trust domain {domain} registers no key {kid!r} for the publisher {org}"
            )
        return keys[kid]


def raw(key: Ed25519PublicKey) -> bytes:
    return key.public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)


# The signature


def verify_detached(jws: str, payload: bytes, key_of: Callable[[str], Ed25519PublicKey]) -> str:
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
    key = key_of(kid)
    try:
        key.verify(unb64url(parts[2]), f"{parts[0]}.{b64url(payload)}".encode())
    except InvalidSignature as err:
        raise IntegrityError(f"the signature does not verify with the key {kid}") from err
    return kid


def verify(descriptor: Mapping[str, Any], trust: TrustStore) -> str:
    """The kid of the publisher's key when the content hash matches the canonical form and the signature
    verifies with the key registered in the descriptor's trust domain; raises IntegrityError otherwise."""
    integrity = descriptor.get("integrity")
    if not isinstance(integrity, Mapping):
        raise IntegrityError("the descriptor carries no integrity")
    written, computed = integrity.get("contentHash"), content_hash(descriptor)
    if written != computed:
        raise IntegrityError(f"the content hash is {written}; the canonical form's is {computed}")
    ownership = descriptor.get("ownership")
    domain = ownership.get("trustDomain") if isinstance(ownership, Mapping) else None
    if not isinstance(domain, str) or not domain:
        raise IntegrityError("the descriptor names no trust domain, whose keys verify its signature")
    identity = descriptor.get("identity")
    publisher = identity.get("publisher") if isinstance(identity, Mapping) else None
    org = publisher.get("org") if isinstance(publisher, Mapping) else None
    if not isinstance(org, str) or not org:
        raise IntegrityError("the descriptor names no publisher, whose keys verify its signature")
    return verify_detached(
        str(integrity.get("signature", "")), computed.encode(), lambda kid: trust.key(domain, org, kid)
    )


__all__ = [
    "ALGORITHM",
    "UNSIGNED",
    "IntegrityError",
    "TrustStore",
    "b64url",
    "canonical_form",
    "content_hash",
    "okp",
    "private_jwk",
    "public_jwk",
    "raw",
    "unb64url",
    "unsigned",
    "verify",
    "verify_detached",
]
