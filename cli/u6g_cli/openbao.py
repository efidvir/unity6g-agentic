"""A client of OpenBao for the toolchain: the transit engine's keys and signatures, ACL policies and identity
entities (specification Section 22: OpenBao, the transit engine for every signing key). OpenBao is reached at
BAO_ADDR with the token in BAO_TOKEN, as OpenBao's own clients take them."""

import base64
import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import httpx
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from u6g.integrity import IntegrityError


@dataclass
class OpenBao:
    """OpenBao at an address, with a token."""

    address: str
    token: str
    transport: httpx.BaseTransport | None = None
    timeout_s: float = 10.0

    @classmethod
    def from_environ(
        cls, environ: Mapping[str, str] | None = None, transport: httpx.BaseTransport | None = None
    ) -> "OpenBao":
        env = os.environ if environ is None else environ
        address, token = env.get("BAO_ADDR"), env.get("BAO_TOKEN")
        if not address or not token:
            raise IntegrityError("OpenBao is reached at BAO_ADDR with the token in BAO_TOKEN")
        return cls(address, token, transport)

    def call(self, method: str, path: str, body: Mapping[str, Any] | None = None) -> httpx.Response:
        url = f"{self.address.rstrip('/')}/v1/{path}"
        try:
            with httpx.Client(transport=self.transport, timeout=self.timeout_s) as client:
                return client.request(method, url, json=body, headers={"X-Vault-Token": self.token})
        except httpx.HTTPError as err:
            raise IntegrityError(f"OpenBao: {type(err).__name__}: {err}") from err

    def _expect(self, answer: httpx.Response, what: str, *accepted: int) -> httpx.Response:
        if answer.status_code not in accepted:
            raise IntegrityError(f"OpenBao answered {answer.status_code} to {what}")
        return answer

    # The transit engine

    def transit_key(self, mount: str, name: str) -> dict[str, Any] | None:
        """The description of a transit key, or None where the engine holds none of that name."""
        answer = self.call("GET", f"{mount}/keys/{name}")
        if answer.status_code == 404:
            return None
        found: dict[str, Any] = self._expect(answer, f"the reading of the key {name}", 200).json()["data"]
        return found

    def create_transit_key(self, mount: str, name: str) -> None:
        """An Ed25519 key of the transit engine, which stays in it."""
        self._expect(
            self.call("POST", f"{mount}/keys/{name}", {"type": "ed25519"}),
            f"the creation of the key {name}",
            200,
            204,
        )

    def public_key(self, mount: str, name: str) -> tuple[int, Ed25519PublicKey]:
        """The latest version of an Ed25519 transit key and its public key."""
        found = self.transit_key(mount, name)
        if found is None:
            raise IntegrityError(f"the transit engine {mount} holds no key {name}")
        if found.get("type") != "ed25519":
            kind = found.get("type")
            raise IntegrityError(f"the key {name} is of the type {kind}; a publisher signs with ed25519")
        version = int(found["latest_version"])
        encoded = found["keys"][str(version)]["public_key"]
        try:
            return version, Ed25519PublicKey.from_public_bytes(base64.b64decode(encoded))
        except ValueError as err:
            raise IntegrityError(f"the public key of {name} is no Ed25519 key") from err

    def sign(self, mount: str, name: str, data: bytes) -> bytes:
        """A signature of the key's latest version; the key stays in OpenBao."""
        answer = self._expect(
            self.call("POST", f"{mount}/sign/{name}", {"input": base64.b64encode(data).decode()}),
            f"the signing of {name}",
            200,
        )
        signature = answer.json().get("data", {}).get("signature", "")
        prefix, _, encoded = str(signature).rpartition(":")
        if not prefix.startswith("vault:v") or not encoded:
            raise IntegrityError(f"OpenBao answered the signature {str(signature)[:24]!r}")
        return base64.b64decode(encoded)

    # Policies and identities

    def put_policy(self, name: str, policy: str) -> None:
        self._expect(
            self.call("PUT", f"sys/policies/acl/{name}", {"policy": policy}), f"the policy {name}", 200, 204
        )

    def put_entity(self, name: str, policies: list[str], metadata: Mapping[str, str]) -> None:
        """An identity entity of that name, created or brought to these policies and metadata."""
        body = {"policies": policies, "metadata": dict(metadata)}
        self._expect(self.call("POST", f"identity/entity/name/{name}", body), f"the entity {name}", 200, 204)


__all__ = ["OpenBao"]
