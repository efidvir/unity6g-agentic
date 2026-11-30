"""The conflict-resolution token (guide Section 13.6) and its check at the last mile (Section 8.6).

A verdict that permits action carries a JSON Web Token signed with EdDSA over Ed25519 (RFC 7515, RFC 8037).
It binds the verdict to one intent, by the digest of the intent as allowed or modified, to one instance and
generation, and to the Actuator of that instance as its audience; it expires with the intent's validity.
The fabric publishes its public keys as a key set (RFC 7517), named by their thumbprints (RFC 7638). The
Actuator verifies the signature against the key set of the issuer, checks every claim against the intent it
is about to execute, and uses a token once."""

import base64
import hashlib
import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

from u6g.names import bare_ref
from u6g.runtime.digest import canonical_digest

ALGORITHM = "EdDSA"
PERMITTING = ("allow", "modify")
AFTER_MEDIATION = ("verdict", "correlation", "traceparent")
"""The envelope fields the runtime writes after mediation (guide Section 7.11); the digest leaves them out."""

_CLAIMS = ("iss", "aud", "sub", "gen", "jti", "iat", "exp", "verdict", "intent", "action", "targets")
_OPTIONAL_CLAIMS = ("grant",)
_VERDICT_ID = re.compile(r"^vrd-[0-9a-z]+(?:-[0-9a-z]+)*$")
_DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")
_B64URL = re.compile(r"^[A-Za-z0-9_-]*$")


class TokenRefused(Exception):
    """The token fails the last-mile check; the command is refused (reason code ACT-LAST-MILE, conformance
    fault refusedToken)."""


def intent_digest(intent: Mapping[str, Any]) -> str:
    """The digest that binds a verdict to an intent: sha256 over the canonical form of RFC 8785 of the intent
    as allowed or modified, without the envelope fields written after mediation."""
    envelope = intent.get("envelope")
    if not isinstance(envelope, Mapping):
        raise ValueError("the intent has no envelope")
    document = dict(intent)
    document["envelope"] = {k: v for k, v in envelope.items() if k not in AFTER_MEDIATION}
    return canonical_digest(document)


@dataclass(frozen=True)
class TokenClaims:
    """The claims of guide Section 13.6."""

    issuer: str
    audience: str
    instance: str
    generation: int
    verdict_id: str
    issued_at: int
    expires_at: int
    verdict: str
    intent: str
    action: str
    targets: tuple[str, ...]
    grant: str | None = None

    def to_json(self) -> dict[str, Any]:
        claims: dict[str, Any] = {
            "iss": self.issuer,
            "aud": self.audience,
            "sub": self.instance,
            "gen": self.generation,
            "jti": self.verdict_id,
            "iat": self.issued_at,
            "exp": self.expires_at,
            "verdict": self.verdict,
            "intent": self.intent,
            "action": self.action,
            "targets": list(self.targets),
        }
        if self.grant is not None:
            claims["grant"] = self.grant
        return claims

    @classmethod
    def from_json(cls, payload: Mapping[str, Any]) -> "TokenClaims":
        """The claims of a payload, refused when one is missing, of the wrong type or not of the token."""
        unknown = sorted(set(payload) - set(_CLAIMS) - set(_OPTIONAL_CLAIMS))
        missing = [name for name in _CLAIMS if name not in payload]
        if unknown or missing:
            raise TokenRefused(f"claims missing {missing} or unknown {unknown}")
        text = {name: payload[name] for name in ("iss", "aud", "sub", "jti", "verdict", "intent", "action")}
        integers = {name: payload[name] for name in ("gen", "iat", "exp")}
        targets, grant = payload["targets"], payload.get("grant")
        if not all(isinstance(v, str) and v for v in text.values()):
            raise TokenRefused("a text claim is empty or not text")
        if not all(isinstance(v, int) and not isinstance(v, bool) for v in integers.values()):
            raise TokenRefused("a numeric claim is not an integer")
        if not isinstance(targets, list) or not targets or not all(isinstance(t, str) and t for t in targets):
            raise TokenRefused("the targets are not a list of identities")
        if grant is not None and not (isinstance(grant, str) and grant):
            raise TokenRefused("the grant is not an identity")
        return cls(
            issuer=text["iss"],
            audience=text["aud"],
            instance=text["sub"],
            generation=integers["gen"],
            verdict_id=text["jti"],
            issued_at=integers["iat"],
            expires_at=integers["exp"],
            verdict=text["verdict"],
            intent=text["intent"],
            action=text["action"],
            targets=tuple(targets),
            grant=grant,
        )


def _b64encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64decode(text: str) -> bytes:
    if not _B64URL.match(text):
        raise TokenRefused("a part is not base64url")
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def _b64json(value: Mapping[str, Any]) -> str:
    return _b64encode(json.dumps(value, separators=(",", ":"), sort_keys=True).encode("utf-8"))


def _json_object(part: str) -> dict[str, Any]:
    try:
        value = json.loads(_b64decode(part))
    except (ValueError, UnicodeDecodeError) as err:
        raise TokenRefused("a part is not JSON") from err
    if not isinstance(value, dict):
        raise TokenRefused("a part is not a JSON object")
    return value


def _raw(key: Ed25519PublicKey) -> bytes:
    return key.public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)


def thumbprint(key: Ed25519PublicKey) -> str:
    """The thumbprint of RFC 7638 of a public key, which names it in the key set."""
    members = {"crv": "Ed25519", "kty": "OKP", "x": _b64encode(_raw(key))}
    canonical = json.dumps(members, separators=(",", ":"), sort_keys=True).encode("ascii")
    return _b64encode(hashlib.sha256(canonical).digest())


class Signer(Protocol):
    """A signing key of the fabric: held locally, or in the transit engine of OpenBao."""

    @property
    def key_id(self) -> str: ...

    def public_key(self) -> Ed25519PublicKey: ...

    async def sign(self, data: bytes) -> bytes: ...


class LocalSigner:
    """A signing key held in the process: for development, tests and a lab without OpenBao."""

    def __init__(self, key: Ed25519PrivateKey) -> None:
        self._key = key
        self._key_id = thumbprint(key.public_key())

    @classmethod
    def generate(cls) -> "LocalSigner":
        return cls(Ed25519PrivateKey.generate())

    @classmethod
    def from_pem(cls, data: bytes) -> "LocalSigner":
        key = serialization.load_pem_private_key(data, password=None)
        if not isinstance(key, Ed25519PrivateKey):
            raise ValueError("the signing key is not an Ed25519 key")
        return cls(key)

    @property
    def key_id(self) -> str:
        return self._key_id

    def public_key(self) -> Ed25519PublicKey:
        return self._key.public_key()

    async def sign(self, data: bytes) -> bytes:
        return self._key.sign(data)


class KeySet:
    """The public keys of one issuer, by key identity."""

    def __init__(self, keys: Mapping[str, Ed25519PublicKey]) -> None:
        self._keys = dict(keys)

    @classmethod
    def of(cls, *keys: Ed25519PublicKey) -> "KeySet":
        return cls({thumbprint(k): k for k in keys})

    @classmethod
    def from_jwks(cls, document: Mapping[str, Any]) -> "KeySet":
        """The key set of a JWKS document; a key other than Ed25519 for EdDSA is refused."""
        entries = document.get("keys")
        if not isinstance(entries, list):
            raise ValueError("a key set has a list of keys")
        keys: dict[str, Ed25519PublicKey] = {}
        for jwk in entries:
            if not isinstance(jwk, dict) or jwk.get("kty") != "OKP" or jwk.get("crv") != "Ed25519":
                raise ValueError("the fabric's keys are Ed25519 keys")
            if jwk.get("alg", ALGORITHM) != ALGORITHM or jwk.get("use", "sig") != "sig":
                raise ValueError("the fabric's keys sign with EdDSA")
            kid, x = jwk.get("kid"), jwk.get("x")
            if not isinstance(kid, str) or not kid or not isinstance(x, str):
                raise ValueError("a key has its identity and its public part")
            raw = base64.urlsafe_b64decode(x + "=" * (-len(x) % 4))
            if len(raw) != 32:
                raise ValueError("an Ed25519 public key has 32 bytes")
            keys[kid] = Ed25519PublicKey.from_public_bytes(raw)
        return cls(keys)

    def to_jwks(self) -> dict[str, Any]:
        return {
            "keys": [
                {
                    "kty": "OKP",
                    "crv": "Ed25519",
                    "x": _b64encode(_raw(k)),
                    "kid": kid,
                    "alg": ALGORITHM,
                    "use": "sig",
                }
                for kid, k in sorted(self._keys.items())
            ]
        }

    def get(self, key_id: str) -> Ed25519PublicKey | None:
        return self._keys.get(key_id)

    def __len__(self) -> int:
        return len(self._keys)


async def issue(claims: TokenClaims, signer: Signer) -> str:
    """The compact serialization of the token, signed by the fabric's current key."""
    header = {"alg": ALGORITHM, "kid": signer.key_id, "typ": "JWT"}
    signing_input = f"{_b64json(header)}.{_b64json(claims.to_json())}"
    signature = await signer.sign(signing_input.encode("ascii"))
    return f"{signing_input}.{_b64encode(signature)}"


def read_claims(token: str) -> TokenClaims:
    """The claims of a token without verifying it: for records and traces, never for a decision."""
    parts = token.split(".")
    if len(parts) != 3:
        raise TokenRefused("a token has three parts")
    return TokenClaims.from_json(_json_object(parts[1]))


class UsedTokens(Protocol):
    """The record of the tokens an Actuator has used, kept in the state store."""

    def claim(self, token_id: str, until: float) -> bool:
        """Records the token as used until its expiry; False when it was used before."""
        ...


class MemoryUsedTokens:
    """The record of used tokens in the process."""

    def __init__(self) -> None:
        self._used: dict[str, float] = {}

    def claim(self, token_id: str, until: float) -> bool:
        if token_id in self._used:
            return False
        self._used[token_id] = until
        return True


@dataclass(frozen=True)
class LastMile:
    """What the Actuator of one instance expects of every token: its own identity as the audience, its
    instance and current generation, and the key sets of the fabric endpoints it accepts verdicts from."""

    audience: str
    instance: str
    generation: int
    issuers: Mapping[str, KeySet]


def check_token(
    token: str,
    intent: Mapping[str, Any],
    expected: LastMile,
    *,
    now: float,
    used: UsedTokens,
    grant_live: Callable[[str], bool] | None = None,
    skew: float = 5.0,
) -> TokenClaims:
    """The last-mile check of a token against the intent about to be executed ([FW] Section 7.7).

    The signature is verified against the issuer's key set; the claims must name this Actuator, this
    instance and generation, a permitting verdict, the digest, action type and targets of the intent, and
    an expiry still ahead; a token naming a grant needs the grant live; and the token is used once. Any
    failure raises TokenRefused, and nothing reaches the controller."""
    parts = token.split(".")
    if len(parts) != 3:
        raise TokenRefused("a token has three parts")
    header, payload = _json_object(parts[0]), _json_object(parts[1])
    if header.get("alg") != ALGORITHM or "crit" in header:
        raise TokenRefused("the token is not signed with EdDSA")
    issuer, key_id = payload.get("iss"), header.get("kid")
    keys = expected.issuers.get(issuer) if isinstance(issuer, str) else None
    key = keys.get(key_id) if keys is not None and isinstance(key_id, str) else None
    if key is None:
        raise TokenRefused("the issuer or its key is not known")
    try:
        key.verify(_b64decode(parts[2]), f"{parts[0]}.{parts[1]}".encode("ascii"))
    except InvalidSignature as err:
        raise TokenRefused("the signature does not verify") from err
    claims = TokenClaims.from_json(payload)
    envelope = intent.get("envelope")
    if not isinstance(envelope, Mapping):
        raise TokenRefused("the intent has no envelope")
    checks = {
        "audience": claims.audience == expected.audience,
        "instance": claims.instance == expected.instance == envelope.get("producer"),
        "generation": claims.generation == expected.generation == envelope.get("generation"),
        "verdict": claims.verdict in PERMITTING and bool(_VERDICT_ID.match(claims.verdict_id)),
        "expiry": now < claims.expires_at and claims.issued_at <= now + skew,
        "intent": bool(_DIGEST.match(claims.intent)) and claims.intent == intent_digest(intent),
        "action": claims.action == bare_ref(str(intent.get("actionType", ""))),
        "targets": list(claims.targets) == intent.get("targets"),
        "grant": claims.grant is None or (grant_live is not None and grant_live(claims.grant)),
    }
    failed = [name for name, passed in checks.items() if not passed]
    if failed:
        raise TokenRefused(f"the token does not match: {', '.join(failed)}")
    if not used.claim(claims.verdict_id, claims.expires_at):
        raise TokenRefused("the token was used before")
    return claims
