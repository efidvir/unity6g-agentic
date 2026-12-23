"""The images' own signatures at admission's fetch (specification Sections 16.1 and 22.4; decision log
2026-12-22; A-54 of STATE.md's register). Each logic image the descriptor's deployment names by its digest
carries, in its repository, cosign's signature manifest tagged sha256-<hex>.sig: each of its layers is a
simple-signing payload, and the layer's annotation dev.cosignproject.cosign/signature holds the signature over
it. An image is signed where one of them verifies with a key the trust store registers for the descriptor's
publisher in its trust domain, the publisher's Ed25519 key of OpenBao's transit engine that signs the
descriptor, without the transparency log as a private deployment signs, and its payload names the image's
digest and repository. An image without such a signature is refused under ADM-SIGNATURE, at its artifact.
The runtime's images are the platform's, which the site's admission control verifies at deployment."""

import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from u6g.integrity import TrustStore

from u6g_admission.ports import ImageSigned

COSIGN = "cosign container image signature"
"""The critical type of cosign's simple-signing payload."""
ANNOTATION = "dev.cosignproject.cosign/signature"
"""The layer annotation that holds a signature, base64."""
CAPABILITIES = ("ms", "ae", "de", "act")
IMAGE = re.compile(
    r"^(?:oci://)?(?P<registry>[^/\s]+)/(?P<repository>[a-z0-9]+(?:[._-][a-z0-9]+)*"
    r"(?:/[a-z0-9]+(?:[._-][a-z0-9]+)*)*)@(?P<digest>sha256:[0-9a-f]{64})$"
)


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


def signed_with(image: Image, key: Ed25519PrivateKey) -> ImageSigned:
    """An image's signature as cosign signs it with an Ed25519 key, for the stand-ins and the tests."""
    payload = payload_of(image)
    return ImageSigned(payload, key.sign(payload))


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


def publisher_keys(descriptor: Mapping[str, Any], trust: TrustStore) -> list[Ed25519PublicKey]:
    """The keys the trust store registers for the descriptor's publisher in its trust domain."""
    ownership = descriptor.get("ownership")
    identity = descriptor.get("identity")
    domain = ownership.get("trustDomain") if isinstance(ownership, Mapping) else None
    publisher = identity.get("publisher") if isinstance(identity, Mapping) else None
    org = publisher.get("org") if isinstance(publisher, Mapping) else None
    return list(trust.domains.get(str(domain), {}).get(str(org), {}).values())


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


def verifies(signed: ImageSigned, image: Image, keys: Sequence[Ed25519PublicKey]) -> bool:
    """Whether the signature verifies with one of the keys over a payload naming the image."""
    if not names(signed.payload, image):
        return False
    for key in keys:
        try:
            key.verify(signed.signature, signed.payload)
        except InvalidSignature:
            continue
        return True
    return False


def image_problems(
    descriptor: Mapping[str, Any],
    signatures: Mapping[str, Sequence[ImageSigned]],
    keys: Sequence[Ed25519PublicKey],
) -> list[tuple[str, str]]:
    """What the images the signatures were read for lack, as (pointer, message)."""
    found = []
    for pointer, artifact in images_of(descriptor):
        image = Image.parse(artifact)
        if image is None:
            found.append((pointer, f"{artifact} names no image by its digest"))
            continue
        if artifact not in signatures:
            continue
        held = signatures[artifact]
        if not held:
            found.append((pointer, f"no cosign signature of {artifact} is in its repository, at {image.tag}"))
        elif not any(verifies(signed, image, keys) for signed in held):
            found.append(
                (pointer, f"no signature of {artifact} verifies with a key of its publisher over its digest")
            )
    return found


__all__ = [
    "ANNOTATION",
    "COSIGN",
    "Image",
    "image_problems",
    "images_of",
    "names",
    "payload_of",
    "publisher_keys",
    "signed_with",
    "verifies",
]
