"""The images' own signatures at admission's fetch (specification Sections 16.1 and 22.4; decision log
2026-12-22; A-54 of STATE.md's register). Each logic image the descriptor's deployment names by its digest
carries, in its repository, cosign's signature manifest tagged sha256-<hex>.sig: each of its layers is a
simple-signing payload, and the layer's annotation dev.cosignproject.cosign/signature holds the signature over
it. An image is signed where one of them verifies with a key the trust store registers for the descriptor's
publisher in its trust domain, the publisher's Ed25519 key of OpenBao's transit engine that signs the
descriptor, without the transparency log as a private deployment signs, and its payload names the image's
digest and repository. An image without such a signature is refused under ADM-SIGNATURE, at its artifact.
The runtime's images are the platform's, which the site's admission control verifies at deployment. The format
is cosign's (u6g_catalog.cosign), which u6g publish writes."""

from collections.abc import Mapping, Sequence
from typing import Any

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from u6g.integrity import TrustStore
from u6g_catalog.cosign import ANNOTATION, COSIGN, Image, images_of, names, payload_of

from u6g_admission.ports import ImageSigned


def signed_with(image: Image, key: Ed25519PrivateKey) -> ImageSigned:
    """An image's signature as cosign signs it with an Ed25519 key, for the stand-ins and the tests."""
    payload = payload_of(image)
    return ImageSigned(payload, key.sign(payload))


def publisher_keys(descriptor: Mapping[str, Any], trust: TrustStore) -> list[Ed25519PublicKey]:
    """The keys the trust store registers for the descriptor's publisher in its trust domain."""
    ownership = descriptor.get("ownership")
    identity = descriptor.get("identity")
    domain = ownership.get("trustDomain") if isinstance(ownership, Mapping) else None
    publisher = identity.get("publisher") if isinstance(identity, Mapping) else None
    org = publisher.get("org") if isinstance(publisher, Mapping) else None
    return list(trust.domains.get(str(domain), {}).get(str(org), {}).values())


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
