"""A client of the OCI distribution API (v1.1) for the descriptor toolchain: blobs, manifests by tag and
digest, and the referrers of a manifest, with the token authentication registries such as Harbor ask for.

It writes artifacts as ORAS writes them: an image manifest with its artifactType, the empty configuration, one
layer per file, and the subject of a referrer, so that ORAS and the registry's interface read them alike."""

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urljoin

import httpx

MANIFEST = "application/vnd.oci.image.manifest.v1+json"
INDEX = "application/vnd.oci.image.index.v1+json"
EMPTY = "application/vnd.oci.empty.v1+json"
EMPTY_BLOB = b"{}"
CHALLENGE = re.compile(r'(\w+)="([^"]*)"')


class RegistryError(RuntimeError):
    """A registry that refuses or answers outside the distribution API, with what it answered."""


def digest(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


@dataclass(frozen=True)
class Blob:
    media_type: str
    data: bytes
    annotations: Mapping[str, str] = field(default_factory=dict)

    @property
    def descriptor(self) -> dict[str, Any]:
        found: dict[str, Any] = {
            "mediaType": self.media_type,
            "digest": digest(self.data),
            "size": len(self.data),
        }
        if self.annotations:
            found["annotations"] = dict(self.annotations)
        return found


def manifest(
    artifact_type: str,
    layers: list[Blob],
    *,
    subject: Mapping[str, Any] | None = None,
    annotations: Mapping[str, str] | None = None,
) -> bytes:
    """An OCI image manifest of an artifact, in the canonical form the registry stores by its digest."""
    body: dict[str, Any] = {
        "schemaVersion": 2,
        "mediaType": MANIFEST,
        "artifactType": artifact_type,
        "config": Blob(EMPTY, EMPTY_BLOB).descriptor,
        "layers": [layer.descriptor for layer in layers],
    }
    if subject is not None:
        body["subject"] = dict(subject)
    if annotations:
        body["annotations"] = dict(annotations)
    return json.dumps(body, sort_keys=True, separators=(",", ":")).encode()


class Registry:
    """One repository of a registry: https://<host>/v2/<repository>/..."""

    def __init__(
        self,
        url: str,
        repository: str,
        *,
        username: str | None = None,
        password: str | None = None,
        transport: httpx.BaseTransport | None = None,
        timeout_s: float = 30.0,
    ) -> None:
        if not re.fullmatch(r"[a-z0-9]+(?:[._-][a-z0-9]+)*(?:/[a-z0-9]+(?:[._-][a-z0-9]+)*)*", repository):
            raise RegistryError(f"{repository!r} is no repository name of the distribution API")
        self.base = url.rstrip("/")
        self.repository = repository
        self._basic = httpx.BasicAuth(username, password) if username and password else None
        self._token: str | None = None
        self._client = httpx.Client(transport=transport, timeout=timeout_s, follow_redirects=True)

    def close(self) -> None:
        self._client.close()

    def _url(self, path: str) -> str:
        return f"{self.base}/v2/{self.repository}/{path}"

    def _authenticate(self, challenge: str) -> None:
        """The token of a Bearer challenge, asked of its realm with the basic credentials where given."""
        scheme, _, rest = challenge.partition(" ")
        params = dict(CHALLENGE.findall(rest))
        if scheme.lower() != "bearer" or "realm" not in params:
            raise RegistryError(f"the registry asks for {scheme} authentication")
        query = {k: v for k, v in params.items() if k in ("service", "scope")}
        answer = self._client.get(params["realm"], params=query, auth=self._basic or httpx.USE_CLIENT_DEFAULT)
        if answer.status_code != 200:
            raise RegistryError(f"the registry's token service answered {answer.status_code}")
        body = answer.json()
        token = body.get("token") or body.get("access_token")
        if not isinstance(token, str) or not token:
            raise RegistryError("the registry's token service answered no token")
        self._token = token

    def request(
        self, method: str, url: str, *, headers: Mapping[str, str] | None = None, **options: Any
    ) -> httpx.Response:
        """A request with the credentials the registry asks for: basic, or the token its challenge names."""
        for attempt in (0, 1):
            sent = dict(headers or {})
            auth: httpx.Auth | None = self._basic
            if self._token is not None:
                sent["Authorization"] = f"Bearer {self._token}"
                auth = None
            try:
                answer = self._client.request(method, url, headers=sent, auth=auth, **options)
            except httpx.HTTPError as err:
                raise RegistryError(f"{method} {url}: {type(err).__name__}: {err}") from err
            challenge = answer.headers.get("www-authenticate", "")
            if answer.status_code == 401 and attempt == 0 and challenge.lower().startswith("bearer"):
                self._authenticate(challenge)
                continue
            return answer
        return answer

    def has_blob(self, blob_digest: str) -> bool:
        return self.request("HEAD", self._url(f"blobs/{blob_digest}")).status_code == 200

    def push_blob(self, data: bytes) -> str:
        found = digest(data)
        if self.has_blob(found):
            return found
        started = self.request("POST", self._url("blobs/uploads/"))
        location = started.headers.get("location")
        if started.status_code != 202 or not location:
            raise RegistryError(f"the registry answered {started.status_code} to an upload")
        upload = urljoin(f"{self.base}/", location)
        separator = "&" if "?" in upload else "?"
        done = self.request(
            "PUT",
            f"{upload}{separator}digest={found}",
            content=data,
            headers={"Content-Type": "application/octet-stream"},
        )
        if done.status_code != 201:
            raise RegistryError(f"the registry answered {done.status_code} to the blob {found}")
        return found

    def manifest(self, reference: str) -> tuple[str, int, dict[str, Any]] | None:
        """The digest, the size and the manifest of a tag or digest; None where the registry has none."""
        answer = self.request("GET", self._url(f"manifests/{reference}"), headers={"Accept": MANIFEST})
        if answer.status_code == 404:
            return None
        if answer.status_code != 200:
            raise RegistryError(f"the registry answered {answer.status_code} for the manifest {reference}")
        return digest(answer.content), len(answer.content), answer.json()

    def push_manifest(self, body: bytes, reference: str) -> str:
        answer = self.request(
            "PUT", self._url(f"manifests/{reference}"), content=body, headers={"Content-Type": MANIFEST}
        )
        if answer.status_code != 201:
            raise RegistryError(f"the registry answered {answer.status_code} to the manifest {reference}")
        return digest(body)

    def referrers(self, subject: str, artifact_type: str | None = None) -> list[dict[str, Any]]:
        params = {"artifactType": artifact_type} if artifact_type else {}
        answer = self.request(
            "GET", self._url(f"referrers/{subject}"), params=params, headers={"Accept": INDEX}
        )
        if answer.status_code == 404:
            raise RegistryError("the registry offers no referrers API (OCI distribution 1.1)")
        if answer.status_code != 200:
            raise RegistryError(f"the registry answered {answer.status_code} for the referrers of {subject}")
        found = answer.json().get("manifests") or []
        return [m for m in found if artifact_type is None or m.get("artifactType") == artifact_type]

    def push_artifact(
        self,
        artifact_type: str,
        layers: list[Blob],
        reference: str | None = None,
        *,
        subject: Mapping[str, Any] | None = None,
        annotations: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        """The descriptor of the artifact pushed: its blobs, then its manifest, by tag or by its digest."""
        self.push_blob(EMPTY_BLOB)
        for layer in layers:
            self.push_blob(layer.data)
        body = manifest(artifact_type, layers, subject=subject, annotations=annotations)
        self.push_manifest(body, reference or digest(body))
        return {
            "mediaType": MANIFEST,
            "digest": digest(body),
            "size": len(body),
            "artifactType": artifact_type,
        }


__all__ = ["EMPTY", "INDEX", "MANIFEST", "Blob", "Registry", "RegistryError", "digest", "manifest"]
