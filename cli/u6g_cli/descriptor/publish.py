"""u6g publish: the signed descriptor pushed as an OCI artifact, its signature, bills of materials and
provenance attached as its referrers, and its version registered in the catalog (specification Sections 3.2
and 4.4).

- The descriptor artifact is oci://<registry>/<publisher>/<descriptor-name>@sha256:<hex>: the repository is
  the publisher's organization and the last part of the descriptor's identity, the digest the manifest's. Its
  type and the media type of its one layer are application/vnd.unity6g.agent-descriptor.v3+json, the layer the
  descriptor in RFC 8785's form; the manifest is tagged with the version and annotated with the identity, the
  version and the content hash. The same descriptor gives the same artifact, however it was written.
- A published version is immutable: the tag of a version whose content hash differs is refused.
- Each referrer names the descriptor's manifest as its subject: the signature (application/jose, the detached
  JWS), each bill of materials (application/spdx+json, annotated with its artifact) and the provenance
  (application/vnd.in-toto+json). A referrer already attached is left as it is.
- Only a descriptor whose content hash and signature verify against the trust store is published, and its
  version is registered in the catalog once it is published (u6g_catalog.register)."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import rfc8785
from u6g_catalog.oci import (
    DESCRIPTOR,
    MANIFEST,
    ArtifactReference,
    Blob,
    Registry,
    RegistryError,
    descriptor_repository,
)

from u6g_cli.descriptor.document import Document
from u6g_cli.descriptor.integrity import TrustStore, verify

SIGNATURE = "application/vnd.unity6g.agent-descriptor.signature.v1"
JOSE = "application/jose"
SBOM = "application/spdx+json"
PROVENANCE = "application/vnd.in-toto+json"
CONTENT_HASH = "io.unity6g.descriptor.content-hash"
ARTIFACT = "io.unity6g.sbom.artifact"
KEY = "io.unity6g.key"
TITLE = "org.opencontainers.image.title"
VERSION = "org.opencontainers.image.version"
STRUCTURE = "3"
"""The major version of the descriptor structure the media type names (v3)."""


class PublishError(RuntimeError):
    """A publication refused: a version published with other content, or a descriptor no artifact can
    carry."""


@dataclass(frozen=True)
class Published:
    artifact: ArtifactReference
    tag: str
    subject: dict[str, Any]
    attached: list[dict[str, Any]]
    kept: list[dict[str, Any]]


def repository(descriptor: Mapping[str, Any]) -> str:
    """The repository a descriptor is published in: <publisher>/<descriptor-name>."""
    try:
        return descriptor_repository(descriptor)
    except RegistryError as err:
        raise PublishError(str(err)) from err


def publish(
    document: Document,
    registry: Registry,
    trust: TrustStore,
    *,
    sboms: Mapping[str, bytes] | None = None,
    provenance: bytes | None = None,
) -> Published:
    kid = verify(document.value, trust)
    value = document.value
    structure = str(value.get("descriptorVersion", "")).split(".")[0]
    if structure != STRUCTURE:
        raise PublishError(f"the artifact {DESCRIPTOR} carries a descriptor of structure {STRUCTURE}.x")
    if registry.repository != repository(value):
        raise PublishError(f"{value['identity']['id']} is published in {repository(value)}")
    identity, integrity = value["identity"], value["integrity"]
    version, content = str(identity["version"]), str(integrity["contentHash"])
    if "+" in version:
        raise PublishError(f"the version {version} carries build metadata, which an OCI tag cannot hold")
    existing = registry.manifest(version)
    if existing is not None:
        found, size, body = existing
        published = (body.get("annotations") or {}).get(CONTENT_HASH)
        if published != content:
            raise PublishError(
                f"{identity['id']} {version} is published with the content hash {published}; a changed "
                "descriptor is a new version"
            )
        subject: dict[str, Any] = {"mediaType": MANIFEST, "digest": found, "size": size}
    else:
        name = registry.repository.rsplit("/", 1)[-1]
        layer = Blob(DESCRIPTOR, rfc8785.dumps(value), {TITLE: f"{name}-{version}.json"})
        annotations = {TITLE: str(identity["id"]), VERSION: version, CONTENT_HASH: content}
        pushed = registry.push_artifact(DESCRIPTOR, [layer], version, annotations=annotations)
        subject = {k: pushed[k] for k in ("mediaType", "digest", "size")}
    present = registry.referrers(str(subject["digest"]))

    attached, kept = [], []

    def attach(artifact_type: str, blob: Blob, key: str) -> None:
        for referrer in present:
            if referrer.get("artifactType") == artifact_type and (referrer.get("annotations") or {}).get(
                key
            ) == blob.annotations.get(key):
                kept.append(referrer)
                return
        attached.append(
            registry.push_artifact(artifact_type, [blob], subject=subject, annotations=dict(blob.annotations))
        )

    signature = str(integrity["signature"]).encode()
    attach(SIGNATURE, Blob(JOSE, signature, {CONTENT_HASH: content, KEY: kid}), CONTENT_HASH)
    for name, data in sorted((sboms or {}).items()):
        attach(SBOM, Blob(SBOM, data, {ARTIFACT: name}), ARTIFACT)
    if provenance is not None:
        attach(PROVENANCE, Blob(PROVENANCE, provenance, {CONTENT_HASH: content}), CONTENT_HASH)
    artifact = ArtifactReference(registry.host, registry.repository, str(subject["digest"]))
    return Published(artifact, f"{registry.host}/{registry.repository}:{version}", subject, attached, kept)


__all__ = [
    "ARTIFACT",
    "CONTENT_HASH",
    "DESCRIPTOR",
    "PROVENANCE",
    "SBOM",
    "SIGNATURE",
    "PublishError",
    "Published",
    "publish",
    "repository",
]
