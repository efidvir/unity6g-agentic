"""A stand-in of OpenBao for the tests of the toolchain: the part of its API the toolchain uses, in memory, as
an httpx transport.

- Every request carries the token in X-Vault-Token, or is refused (403).
- The transit engine at its mount: GET /v1/<mount>/keys/<name> (404 when absent; the type, the latest
  version and each version's public key, base64), POST /v1/<mount>/keys/<name> with {"type": "ed25519"} (204;
  a key of that name is left as it is), POST /v1/<mount>/sign/<name> with {"input": base64} (the signature of
  the latest version, vault:v<n>:base64), and POST /v1/<mount>/keys/<name>/rotate (204, a new version).
- PUT /v1/sys/policies/acl/<name> with {"policy": hcl} (204) and POST /v1/identity/entity/name/<name> with the
  entity's policies and metadata (200 when created, 204 when updated)."""

import base64
import json
import re
import uuid
from typing import Any

import httpx
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

KEYS = re.compile(
    r"^/v1/(?P<mount>[a-z0-9/_-]+?)/(?P<op>keys|sign)/(?P<name>[A-Za-z0-9_.-]+)(?P<rotate>/rotate)?$"
)


class OpenBaoStandin:
    def __init__(self, token: str = "s.token", mount: str = "transit") -> None:  # noqa: S107 - the stand-in's
        self.token = token
        self.mount = mount
        self.keys: dict[str, list[Ed25519PrivateKey]] = {}
        self.types: dict[str, str] = {}
        self.policies: dict[str, str] = {}
        self.entities: dict[str, dict[str, Any]] = {}
        self.requests: list[tuple[str, str]] = []
        self.transport = httpx.MockTransport(self.handle)

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        self.requests.append((request.method, path))
        if request.headers.get("X-Vault-Token") != self.token:
            return httpx.Response(403, json={"errors": ["permission denied"]})
        body = json.loads(request.content) if request.content else {}
        if path.startswith("/v1/sys/policies/acl/") and request.method == "PUT":
            self.policies[path.rsplit("/", 1)[1]] = body["policy"]
            return httpx.Response(204)
        if path.startswith("/v1/identity/entity/name/") and request.method == "POST":
            name = path.rsplit("/", 1)[1]
            known = name in self.entities
            self.entities.setdefault(name, {"id": str(uuid.uuid4())}).update(body)
            if known:
                return httpx.Response(204)
            return httpx.Response(200, json={"data": {"id": self.entities[name]["id"], "name": name}})
        found = KEYS.match(path)
        if found is None or found["mount"] != self.mount:
            return httpx.Response(404, json={"errors": []})
        name = found["name"]
        if found["op"] == "keys" and found["rotate"] and request.method == "POST":
            self.keys[name].append(Ed25519PrivateKey.generate())
            return httpx.Response(204)
        if found["op"] == "keys" and request.method == "GET":
            if name not in self.keys:
                return httpx.Response(404, json={"errors": []})
            return httpx.Response(200, json={"data": self.describe(name)})
        if found["op"] == "keys" and request.method == "POST":
            if name not in self.keys:
                self.keys[name] = [Ed25519PrivateKey.generate()]
                self.types[name] = body.get("type", "aes256-gcm96")
            return httpx.Response(204)
        if found["op"] == "sign" and request.method == "POST":
            if name not in self.keys:
                return httpx.Response(400, json={"errors": ["signing key not found"]})
            version = len(self.keys[name])
            signature = self.keys[name][-1].sign(base64.b64decode(body["input"]))
            encoded = base64.b64encode(signature).decode()
            return httpx.Response(
                200, json={"data": {"signature": f"vault:v{version}:{encoded}", "key_version": version}}
            )
        return httpx.Response(405, json={"errors": []})

    def describe(self, name: str) -> dict[str, Any]:
        keys = {}
        for version, private in enumerate(self.keys[name], start=1):
            public = private.public_key().public_bytes(
                serialization.Encoding.Raw, serialization.PublicFormat.Raw
            )
            keys[str(version)] = {"name": "ed25519", "public_key": base64.b64encode(public).decode()}
        return {"type": self.types[name], "name": name, "latest_version": len(self.keys[name]), "keys": keys}


__all__ = ["OpenBaoStandin"]
