"""cosign's signatures of images over the OCI distribution API (specification Section 22.4; A-54 of STATE.md's
register), which u6g publish writes for each logic image a descriptor names (u6g_cli.descriptor.images) and
admission reads at its fetch (u6g_admission.images, u6g_admission.oci).

An image's signatures lie in its repository, in the signature manifest tagged sha256-<hex>.sig after the
image's digest: an OCI image manifest whose layers are each a simple-signing payload naming the image's digest
and repository (application/vnd.dev.cosign.simplesigning.v1+json), the layer's annotation
dev.cosignproject.cosign/signature holding the signature over it in base64, and whose configuration lists the
layers' digests as an image's configuration does. cosign signs so with a key, without the transparency log,
and appends a layer to the manifest that stands for each signature more."""

import base64
import binascii
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from u6g_catalog.oci import MANIFEST, Registry, digest

COSIGN = "cosign container image signature"
"""The critical type of cosign's simple-signing payload."""
ANNOTATION = "dev.cosignproject.cosign/signature"
"""The layer annotation that holds a signature, base64."""
SIMPLE_SIGNING = "application/vnd.dev.cosign.simplesigning.v1+json"
"""The media type of a layer that is a simple-signing payload."""
CONFIG = "application/vnd.oci.image.config.v1+json"
CAPABILITIES = ("ms", "ae", "de", "act")
"""The capabilities whose deployment names a logic image."""
IMAGE = re.compile(
    r"^(?:oci://)?(?P<registry>[^/\s]+)/(?P<repository>[a-z0-9]+(?:[._-][a-z0-9]+)*"
    r"(?:/[a-z0-9]+(?:[._-][a-z0-9]+)*)*)@(?P<digest>sha256:[0-9a-f]{64})$"
)
EPOCH = "0001-01-01T00:00:00Z"


@dataclass(frozen=True)
class Image:
    """An image by its digest: <registry>/<repository>@sha256:<hex>."""

    registry: str
    repository: str
    digest: str

    @classmethod
    def parse(cls, text: str) -> "Image | None":
        found = IMAGE.match(text)
        return cls(found["registry"], found["repository"], found["digest"]) if found else None

    @property
    def reference(self) -> str:
        """The repository as cosign's payload names it, <registry>/<repository>."""
        return f"{self.registry}/{self.repository}"

    @property
    def tag(self) -> str:
        """The tag of the image's signature manifest."""
        return f"sha256-{self.digest.removeprefix('sha256:')}.sig"


def images_of(descriptor: Mapping[str, Any]) -> list[tuple[str, str]]:
    """Each logic image the descriptor's deployment names, as (pointer, artifact)."""
    deployment = descriptor.get("deployment")
    if not isinstance(deployment, Mapping):
        return []
    found = []
    for capability in CAPABILITIES:
        placed = deployment.get(capability)
        if isinstance(placed, Mapping) and isinstance(placed.get("artifact"), str):
            found.append((f"/deployment/{capability}/artifact", str(placed["artifact"])))
    return found


def payload_of(image: Image) -> bytes:
    """cosign's simple-signing payload of an image."""
    payload = {
        "critical": {
            "identity": {"docker-reference": image.reference},
            "image": {"docker-manifest-digest": image.digest},
            "type": COSIGN,
        },
        "optional": None,
    }
    return json.dumps(payload, separators=(",", ":")).encode()


def names(payload: bytes, image: Image) -> bool:
    """Whether a simple-signing payload names the image's digest and repository."""
    try:
        critical = json.loads(payload).get("critical")
    except (ValueError, AttributeError):
        return False
    if not isinstance(critical, Mapping) or critical.get("type") != COSIGN:
        return False
    named = (critical.get("image") or {}).get("docker-manifest-digest")
    reference = (critical.get("identity") or {}).get("docker-reference")
    return named == image.digest and reference == image.reference


def signatures(client: Registry, image: Image) -> list[tuple[bytes, bytes]]:
    """The payloads and signatures of the image's signature manifest in the client's repository, each layer
    with a signature in base64; empty where the repository holds no signature manifest of the image."""
    held = client.manifest(image.tag)
    found = []
    for layer in (held[2].get("layers") or []) if held is not None else []:
        signature = (layer.get("annotations") or {}).get(ANNOTATION)
        if not isinstance(signature, str):
            continue
        try:
            raw = base64.b64decode(signature, validate=True)
        except (binascii.Error, ValueError):
            continue
        found.append((client.blob(str(layer.get("digest"))), raw))
    return found


def attach(client: Registry, image: Image, payload: bytes, signature: bytes) -> str:
    """Adds a signature over the payload to the image's signature manifest in the client's repository, as
    cosign does: a layer appended to the manifest that stands, or a manifest of its own; the manifest's
    digest."""
    held = client.manifest(image.tag)
    layers = [dict(layer) for layer in (held[2].get("layers") or [])] if held is not None else []
    layers.append(
        {
            "mediaType": SIMPLE_SIGNING,
            "digest": client.push_blob(payload),
            "size": len(payload),
            "annotations": {ANNOTATION: base64.b64encode(signature).decode()},
        }
    )
    config = json.dumps(
        {
            "architecture": "",
            "created": EPOCH,
            "history": [{"created": EPOCH} for _ in layers],
            "os": "",
            "rootfs": {"type": "layers", "diff_ids": [str(layer["digest"]) for layer in layers]},
            "config": {},
        },
        separators=(",", ":"),
    ).encode()
    body = {
        "schemaVersion": 2,
        "mediaType": MANIFEST,
        "config": {"mediaType": CONFIG, "digest": client.push_blob(config), "size": len(config)},
        "layers": layers,
    }
    raw = json.dumps(body, separators=(",", ":")).encode()
    client.push_manifest(raw, image.tag)
    return digest(raw)


__all__ = [
    "ANNOTATION",
    "CAPABILITIES",
    "COSIGN",
    "SIMPLE_SIGNING",
    "Image",
    "attach",
    "images_of",
    "names",
    "payload_of",
    "signatures",
]
