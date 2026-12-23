"""u6g publish's signatures of the logic images a descriptor names (specification Section 22.4; decision log
2026-12-23; A-54 of STATE.md's register): before the descriptor is pushed, each image its deployment names by
its digest is signed as cosign signs it with a key (u6g_catalog.cosign), with the publisher's key that signs
the descriptor, a key of OpenBao's transit engine or a JWK file, and its signature added to the image's
signature manifest in the image's repository, where admission reads it at its fetch.

- The key is one the trust store registers for the descriptor's publisher in its trust domain, by its kid, and
  each signature verifies with it before it is pushed, so that what admission verifies is what is pushed.
- Each image lies in the registry the descriptor is published to, as admission pulls the images from the
  registries it pulls the descriptors from, and is in its repository already: the build pushes the image
  before its descriptor names it.
- An image whose signature manifest holds a signature with the key over its payload is left as it is; another
  image's signature is appended to its manifest, beside the signatures that stand.
- Every image is checked and every signature made and verified before the first is pushed, so that a refused
  publication leaves the registry as it found it."""

from collections.abc import Mapping
from contextlib import ExitStack
from dataclasses import dataclass, field
from typing import Any

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from u6g_catalog.cosign import Image, attach, images_of, names, payload_of, signatures
from u6g_catalog.oci import Registry

from u6g_cli.descriptor.integrity import IntegrityError, Signer, TrustStore
from u6g_cli.descriptor.publish import PublishError


class ImagesRefused(PublishError):
    """An image u6g publish does not sign, with the pointer of its artifact in the descriptor."""


@dataclass(frozen=True)
class ImagesSigned:
    """The images signed now, and those whose signature with the key stood, by their artifacts."""

    signed: list[str] = field(default_factory=list)
    kept: list[str] = field(default_factory=list)


def publisher_key(descriptor: Mapping[str, Any], trust: TrustStore, kid: str) -> Ed25519PublicKey:
    """The key the trust store registers for the descriptor's publisher by the kid; ImagesRefused where it
    registers none."""
    ownership, identity = descriptor.get("ownership"), descriptor.get("identity")
    domain = ownership.get("trustDomain") if isinstance(ownership, Mapping) else None
    publisher = identity.get("publisher") if isinstance(identity, Mapping) else None
    org = publisher.get("org") if isinstance(publisher, Mapping) else None
    try:
        return trust.key(str(domain), str(org), kid)
    except IntegrityError as err:
        raise ImagesRefused(
            f"the key {kid} is no key the trust store registers for the publisher {org} of {domain}, with "
            f"which admission verifies the images: {err}"
        ) from err


def verifies(key: Ed25519PublicKey, payload: bytes, signature: bytes) -> bool:
    try:
        key.verify(signature, payload)
    except InvalidSignature:
        return False
    return True


def sign_images(
    descriptor: Mapping[str, Any], registry: Registry, trust: TrustStore, signer: Signer
) -> ImagesSigned:
    """Signs each logic image the descriptor names, in the registry's repositories of the images: every image
    is checked and every signature made and verified before the first is pushed."""
    key = publisher_key(descriptor, trust, signer.kid)
    done = ImagesSigned()
    with ExitStack() as stack:
        clients: dict[str, Registry] = {}
        checked: list[tuple[str, str, Image]] = []
        for pointer, artifact in images_of(descriptor):
            image = Image.parse(artifact)
            if image is None:
                raise ImagesRefused(f"{pointer}: {artifact} names no image by its digest")
            if image.registry != registry.host:
                raise ImagesRefused(
                    f"{pointer}: the image {artifact} lies in {image.registry}, and the descriptor is "
                    f"published to {registry.host}, the registry admission pulls both from"
                )
            if image.repository not in clients:
                clients[image.repository] = stack.enter_context(registry.at(image.repository))
            if not clients[image.repository].has_manifest(image.digest):
                raise ImagesRefused(
                    f"{pointer}: {artifact} is not in its repository; the image is pushed before its "
                    "descriptor"
                )
            checked.append((pointer, artifact, image))
        made: list[tuple[str, Image, bytes, bytes]] = []
        for pointer, artifact, image in checked:
            payload = payload_of(image)
            held = signatures(clients[image.repository], image)
            if any(names(found, image) and verifies(key, found, raw) for found, raw in held):
                done.kept.append(artifact)
                continue
            signature = signer.sign(payload)
            if not verifies(key, payload, signature):
                raise ImagesRefused(
                    f"{pointer}: the key {signer.kid} signed {artifact} with a signature that its key in the "
                    "trust store does not verify"
                )
            made.append((artifact, image, payload, signature))
        for artifact, image, payload, signature in made:
            attach(clients[image.repository], image, payload, signature)
            done.signed.append(artifact)
    return done


__all__ = ["ImagesRefused", "ImagesSigned", "publisher_key", "sign_images"]
