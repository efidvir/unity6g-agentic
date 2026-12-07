"""The signing of a descriptor ([FW] 3.5.16) by the toolchain: the content hash over its canonical form and
the publisher's detached JWS over that hash (specification Section 4.4, u6g descriptor sign). The canonical
form, the trust store and the verification every party shares are u6g.integrity's, re-exported here.

A signer holds the private key or reaches it. Its key is named as the specification's forms name a signing
key, openbao://<mount>/keys/<name>: a key of OpenBao's transit engine, which signs without the key leaving it,
at the address OpenBao's own clients take from BAO_ADDR and with the token they take from BAO_TOKEN; the
key's name is its kid. A path names a JWK file, for development and tests."""

import base64
import copy
import json
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

import httpx
import rfc8785
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from u6g.integrity import (
    ALGORITHM,
    UNSIGNED,
    IntegrityError,
    TrustStore,
    b64url,
    canonical_form,
    content_hash,
    okp,
    private_jwk,
    public_jwk,
    unb64url,
    unsigned,
    verify,
    verify_detached,
)

KEY_REFERENCE = re.compile(
    r"^openbao://(?P<mount>[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*)/keys/(?P<name>[A-Za-z0-9_.-]+)$"
)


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
        kid, _, d = okp(jwk)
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
    version, and the key stays in OpenBao. The token comes from OpenBao's own login at run time."""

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


def signer_for(
    key: str, environ: Mapping[str, str] | None = None, transport: httpx.BaseTransport | None = None
) -> Signer:
    """The signer of a key named openbao://<mount>/keys/<name>, or of a JWK file's path."""
    if key.startswith("openbao://"):
        found = KEY_REFERENCE.match(key)
        if found is None:
            raise IntegrityError(f"{key!r} is no key of the form openbao://<mount>/keys/<name>")
        env = os.environ if environ is None else environ
        address, token = env.get("BAO_ADDR"), env.get("BAO_TOKEN")
        if not address or not token:
            raise IntegrityError(f"the key {key} is reached at BAO_ADDR with the token in BAO_TOKEN")
        name = found["name"]
        return TransitSigner(name, address, name, token, mount=found["mount"], transport=transport)
    return LocalSigner.load(Path(key))


# The signature


def sign_detached(payload: bytes, signer: Signer) -> str:
    header = b64url(rfc8785.dumps({"alg": ALGORITHM, "kid": signer.kid}))
    signature = signer.sign(f"{header}.{b64url(payload)}".encode())
    return f"{header}..{b64url(signature)}"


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


__all__ = [
    "ALGORITHM",
    "KEY_REFERENCE",
    "UNSIGNED",
    "IntegrityError",
    "LocalSigner",
    "Signer",
    "TransitSigner",
    "TrustStore",
    "b64url",
    "canonical_form",
    "content_hash",
    "private_jwk",
    "public_jwk",
    "sign",
    "sign_detached",
    "signer_for",
    "unb64url",
    "unsigned",
    "verify",
    "verify_detached",
]
