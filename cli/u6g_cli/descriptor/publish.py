"""u6g publish: the signed descriptor pushed as an OCI artifact, its signature, bills of materials and
provenance attached as its referrers (specification, the descriptor toolchain).

- The descriptor is an artifact of type application/vnd.unity6g.agent.descriptor.v1, its one layer the source
  as written, tagged with its version and annotated with its identity, version and content hash. A published
  version is immutable: the tag of a version whose content hash differs is refused, and the same content is
  published once, whatever its spacing.
- Each referrer names the descriptor's manifest as its subject: the signature (application/jose, the detached
  JWS), each bill of materials (application/spdx+json, annotated with its artifact) and the provenance
  (application/vnd.in-toto+json). A referrer already attached is left as it is.
- Only a descriptor whose content hash and signature verify against the trust store is published."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from u6g_cli.descriptor.document import Document
from u6g_cli.descriptor.integrity import TrustStore, verify
from u6g_cli.descriptor.oci import MANIFEST, Blob, Registry

DESCRIPTOR = "application/vnd.unity6g.agent.descriptor.v1"
DESCRIPTOR_LAYER = "application/vnd.unity6g.agent.descriptor.v1+yaml"
SIGNATURE = "application/vnd.unity6g.agent.descriptor.signature.v1"
JOSE = "application/jose"
SBOM = "application/spdx+json"
PROVENANCE = "application/vnd.in-toto+json"
CONTENT_HASH = "io.unity6g.descriptor.content-hash"
ARTIFACT = "io.unity6g.sbom.artifact"
TITLE = "org.opencontainers.image.title"
VERSION = "org.opencontainers.image.version"


class PublishError(RuntimeError):
    """A publication refused: a version published with other content."""


@dataclass(frozen=True)
class Published:
    reference: str
    subject: dict[str, Any]
    attached: list[dict[str, Any]]
    kept: list[dict[str, Any]]


def publish(
    document: Document,
    source: bytes,
    registry: Registry,
    trust: TrustStore,
    *,
    sboms: Mapping[str, bytes] | None = None,
    provenance: bytes | None = None,
) -> Published:
    kid = verify(document.value, trust)
    identity = document.value["identity"]
    integrity = document.value["integrity"]
    version, content = str(identity["version"]), str(integrity["contentHash"])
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
        layer = Blob(DESCRIPTOR_LAYER, source, {TITLE: f"{identity['id']}-{version}.yaml"})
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
    attach(SIGNATURE, Blob(JOSE, signature, {CONTENT_HASH: content, "io.unity6g.key": kid}), CONTENT_HASH)
    for name, data in sorted((sboms or {}).items()):
        attach(SBOM, Blob(SBOM, data, {ARTIFACT: name}), ARTIFACT)
    if provenance is not None:
        attach(PROVENANCE, Blob(PROVENANCE, provenance, {CONTENT_HASH: content}), CONTENT_HASH)
    host = registry.base.split("://", 1)[-1]
    return Published(f"{host}/{registry.repository}:{version}", subject, attached, kept)


__all__ = [
    "CONTENT_HASH",
    "DESCRIPTOR",
    "PROVENANCE",
    "SBOM",
    "SIGNATURE",
    "PublishError",
    "Published",
    "publish",
]
