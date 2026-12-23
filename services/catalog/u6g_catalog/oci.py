"""A client of the OCI distribution API (v1.1) for descriptors: blobs, manifests by tag and digest, and the
referrers of a manifest, with the token authentication registries such as Harbor ask for. The descriptor
toolchain pushes with it (u6g publish); the catalog pulls with it when it registers a published version.

It writes artifacts as ORAS writes them: an image manifest with its artifactType, the empty configuration,
one layer per file, and the subject of a referrer, so that ORAS and the registry's interface read them alike.
What it pulls by digest it checks against that digest, whatever the registry answers.

A descriptor artifact is named oci://<registry>/<publisher>/<descriptor-name>@sha256:<hex> (specification
Section 3.2): the repository is the publisher's organization and the last part of the descriptor's identity,
and the digest is the manifest's."""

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
IMAGES = (
    MANIFEST,
    INDEX,
    "application/vnd.docker.distribution.manifest.v2+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
)
"""The media types of an image's manifest, as the builders push them."""
EMPTY = "application/vnd.oci.empty.v1+json"
EMPTY_BLOB = b"{}"
DESCRIPTOR = "application/vnd.unity6g.agent-descriptor.v3+json"
"""The media type of a descriptor artifact, and of its one layer: the descriptor in RFC 8785's form."""
CHALLENGE = re.compile(r'(\w+)="([^"]*)"')
COMPONENT = r"[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*"
REPOSITORY = re.compile(rf"^{COMPONENT}(?:/{COMPONENT})*$")
DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")
REFERENCE = re.compile(
    r"^oci://(?P<registry>[A-Za-z0-9.-]+(?::[0-9]+)?)/(?P<repository>[^@]+)@(?P<digest>sha256:[0-9a-f]{64})$"
)


class RegistryError(RuntimeError):
    """A registry that refuses or answers outside the distribution API, with what it answered."""


class RegistryUnreachable(RegistryError):
    """A registry, or its token service, that answers nothing: refused, timed out, or not found by its
    name."""


def digest(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


@dataclass(frozen=True)
class ArtifactReference:
    """oci://<registry>/<repository>@sha256:<hex>"""

    registry: str
    repository: str
    digest: str

    @classmethod
    def parse(cls, text: str) -> "ArtifactReference":
        found = REFERENCE.match(text)
        if found is None or REPOSITORY.match(found["repository"]) is None:
            raise RegistryError(
                f"{text!r} is no artifact reference oci://<registry>/<repository>@sha256:<hex>"
            )
        return cls(found["registry"], found["repository"], found["digest"])

    def __str__(self) -> str:
        return f"oci://{self.registry}/{self.repository}@{self.digest}"


def descriptor_repository(descriptor: Mapping[str, Any]) -> str:
    """The repository of a descriptor's artifact: <publisher>/<descriptor-name>, the publisher's organization
    and the last part of the descriptor's identity."""
    identity = descriptor.get("identity")
    publisher = identity.get("publisher") if isinstance(identity, Mapping) else None
    org = publisher.get("org") if isinstance(publisher, Mapping) else None
    agent = identity.get("id") if isinstance(identity, Mapping) else None
    if not isinstance(org, str) or not isinstance(agent, str):
        raise RegistryError("the descriptor names no identity.id and identity.publisher.org")
    repository = f"{org}/{agent.rsplit('.', 1)[-1]}"
    if not REPOSITORY.match(repository):
        raise RegistryError(f"{repository!r} is no repository name of the distribution API")
    return repository


def registry_url(registry: str, plain_http: bool = False) -> str:
    """The base URL of a registry named by its host and port, over HTTPS unless it is reached in plain
    HTTP."""
    return f"{'http' if plain_http else 'https'}://{registry}"


def registry_host(url: str) -> str:
    """The host and port a registry's base URL names, as an artifact reference writes them."""
    return url.split("://", 1)[-1].rstrip("/")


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
    """One repository of a registry: <url>/v2/<repository>/..."""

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
        if not REPOSITORY.match(repository):
            raise RegistryError(f"{repository!r} is no repository name of the distribution API")
        self.base = url.rstrip("/")
        self.repository = repository
        self._credentials = (username, password)
        self._transport, self._timeout_s = transport, timeout_s
        self._basic = httpx.BasicAuth(username, password) if username and password else None
        self._token: str | None = None
        self._client = httpx.Client(transport=transport, timeout=timeout_s, follow_redirects=True)

    def at(self, repository: str) -> "Registry":
        """A client of another repository of the same registry, with the same credentials."""
        username, password = self._credentials
        return Registry(
            self.base,
            repository,
            username=username,
            password=password,
            transport=self._transport,
            timeout_s=self._timeout_s,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "Registry":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @property
    def host(self) -> str:
        return registry_host(self.base)

    def _url(self, path: str) -> str:
        return f"{self.base}/v2/{self.repository}/{path}"

    def _authenticate(self, challenge: str) -> None:
        """The token of a Bearer challenge, asked of its realm with the basic credentials where given."""
        scheme, _, rest = challenge.partition(" ")
        params = dict(CHALLENGE.findall(rest))
        if scheme.lower() != "bearer" or "realm" not in params:
            raise RegistryError(f"the registry asks for {scheme} authentication")
        query = {k: v for k, v in params.items() if k in ("service", "scope")}
        try:
            answer = self._client.get(
                params["realm"], params=query, auth=self._basic or httpx.USE_CLIENT_DEFAULT
            )
        except httpx.HTTPError as err:
            raise RegistryUnreachable(f"the registry's token service: {type(err).__name__}: {err}") from err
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
                raise RegistryUnreachable(f"{method} {url}: {type(err).__name__}: {err}") from err
            challenge = answer.headers.get("www-authenticate", "")
            if answer.status_code == 401 and attempt == 0 and challenge.lower().startswith("bearer"):
                self._authenticate(challenge)
                continue
            return answer
        return answer

    def has_blob(self, blob_digest: str) -> bool:
        return self.request("HEAD", self._url(f"blobs/{blob_digest}")).status_code == 200

    def blob(self, blob_digest: str) -> bytes:
        """A blob by its digest, checked against it."""
        answer = self.request("GET", self._url(f"blobs/{blob_digest}"))
        if answer.status_code != 200:
            raise RegistryError(f"the registry answered {answer.status_code} for the blob {blob_digest}")
        if digest(answer.content) != blob_digest:
            raise RegistryError(f"the registry answered other bytes than the blob {blob_digest}")
        return answer.content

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

    def has_manifest(self, reference: str) -> bool:
        """Whether the repository holds a manifest of a tag or digest, of any of the image's media types."""
        accept = {"Accept": ", ".join(IMAGES)}
        answer = self.request("HEAD", self._url(f"manifests/{reference}"), headers=accept)
        if answer.status_code not in (200, 404):
            raise RegistryError(f"the registry answered {answer.status_code} for the manifest {reference}")
        return answer.status_code == 200

    def manifest(self, reference: str) -> tuple[str, int, dict[str, Any]] | None:
        """The digest, the size and the manifest of a tag or digest; None where the registry has none. A
        manifest asked for by its digest is checked against it."""
        answer = self.request("GET", self._url(f"manifests/{reference}"), headers={"Accept": MANIFEST})
        if answer.status_code == 404:
            return None
        if answer.status_code != 200:
            raise RegistryError(f"the registry answered {answer.status_code} for the manifest {reference}")
        found = digest(answer.content)
        if DIGEST.match(reference) and found != reference:
            raise RegistryError(f"the registry answered other bytes than the manifest {reference}")
        try:
            body = answer.json()
        except json.JSONDecodeError as err:
            raise RegistryError(f"the manifest {reference} is no JSON") from err
        if not isinstance(body, dict):
            raise RegistryError(f"the manifest {reference} is no object")
        return found, len(answer.content), body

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

    def pull_descriptor(self, manifest_digest: str) -> dict[str, Any]:
        """The descriptor an artifact of this repository holds, by the manifest's digest: the manifest is a
        descriptor artifact with one layer of the descriptor's media type, and the layer a JSON object."""
        found = self.manifest(manifest_digest)
        if found is None:
            raise RegistryError(f"{self.host}/{self.repository} holds no manifest {manifest_digest}")
        body = found[2]
        layers = body.get("layers")
        if body.get("artifactType") != DESCRIPTOR or not isinstance(layers, list) or len(layers) != 1:
            raise RegistryError(
                f"the manifest {manifest_digest} is no descriptor artifact: {DESCRIPTOR} with one layer"
            )
        layer = layers[0]
        if not isinstance(layer, dict) or layer.get("mediaType") != DESCRIPTOR:
            raise RegistryError(f"the layer of {manifest_digest} is not of the media type {DESCRIPTOR}")
        data = self.blob(str(layer.get("digest")))
        try:
            value = json.loads(data)
        except (json.JSONDecodeError, UnicodeDecodeError) as err:
            raise RegistryError(f"the descriptor of {manifest_digest} is no JSON") from err
        if not isinstance(value, dict):
            raise RegistryError(f"the descriptor of {manifest_digest} is no object")
        return value


__all__ = [
    "DESCRIPTOR",
    "EMPTY",
    "IMAGES",
    "INDEX",
    "MANIFEST",
    "ArtifactReference",
    "Blob",
    "Registry",
    "RegistryError",
    "RegistryUnreachable",
    "descriptor_repository",
    "digest",
    "manifest",
    "registry_host",
    "registry_url",
]
