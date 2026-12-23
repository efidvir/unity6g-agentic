"""The images' own signatures at admission's fetch (u6g_admission.images; specification Sections 16.1 and
22.4; decision log 2026-12-22): cosign's simple-signing payload naming an image's digest and repository, its
signature verifying with a key of the descriptor's publisher.

- An image reference by its digest names its repository and its signature's tag; a payload names its image.
- Admission refuses, under ADM-SIGNATURE at the image's artifact, an image without a signature, one signed by
  a key its publisher does not hold, one whose payload names another image, and an artifact by no digest.
- The property test naming [FW] 3.5.16: an image is signed only by a key of its own publisher over a payload
  naming its own digest and repository."""

import asyncio
import copy
import json
from typing import Any

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from hypothesis import given, settings
from hypothesis import strategies as st
from test_admission import IMAGES_KEY, TRUST_STORE, admission_of, broken, refused, request_of
from test_agenthost import DESCRIPTOR
from test_realization import REQUEST
from u6g_admission.images import COSIGN, Image, images_of, names, payload_of, signed_with, verifies
from u6g_admission.memory import MemoryDescriptors, published_referrers
from u6g_admission.ports import Fetched, ImageSigned

AE = (
    "harbor.u6g.lab/example/link-assurance-ae@sha256:"
    + "67521ecb7fe5a2df78ec0e29c6213e0a92ff80997a7fa8878f7e0f2191f2ad14"
)


def test_an_image_names_its_repository_its_signature_tag_and_its_payload() -> None:
    image = Image.parse(AE)
    assert image is not None and (image.registry, image.repository) == (
        "harbor.u6g.lab",
        "example/link-assurance-ae",
    )
    assert image.tag == "sha256-67521ecb7fe5a2df78ec0e29c6213e0a92ff80997a7fa8878f7e0f2191f2ad14.sig"
    assert Image.parse("oci://" + AE) == image
    assert Image.parse("harbor.u6g.lab/example/link-assurance-ae:1.4.2") is None
    critical = json.loads(payload_of(image))["critical"]
    assert critical == {
        "identity": {"docker-reference": "harbor.u6g.lab/example/link-assurance-ae"},
        "image": {"docker-manifest-digest": image.digest},
        "type": COSIGN,
    }
    assert names(payload_of(image), image)
    other = Image(image.registry, image.repository, "sha256:" + "0" * 64)
    assert not names(payload_of(other), image)
    assert not names(payload_of(Image(image.registry, "example/other", image.digest)), image)
    assert not names(b"not json", image) and not names(b"[]", image)
    typed = json.loads(payload_of(image))
    typed["critical"]["type"] = "atomic container signature"
    assert not names(json.dumps(typed).encode(), image)
    assert [a for _, a in images_of(DESCRIPTOR)][1] == AE


STRANGER = Ed25519PrivateKey.generate()
"""A key the trust domain registers for another publisher."""
STORE = TRUST_STORE.with_key("unity6g.example", "stranger", "stranger-key", STRANGER.public_key())


def admitted_with(images: dict[str, tuple[ImageSigned, ...]]) -> Any:
    artifacts = MemoryDescriptors(
        {REQUEST.descriptor_ref: Fetched(dict(DESCRIPTOR), published_referrers(DESCRIPTOR))}, images
    )
    return asyncio.run(admission_of(artifacts=artifacts, trust_store=STORE).admit(request_of()))


def test_admission_refuses_an_image_unsigned_or_signed_otherwise() -> None:
    signed = MemoryDescriptors.published({REQUEST.descriptor_ref: DESCRIPTOR}, signer=IMAGES_KEY).images
    assert admitted_with(signed).state == "admitted"
    image = Image.parse(AE)
    assert image is not None
    cases = {
        "no signature": ((), "no cosign signature of"),
        "another key": (
            (signed_with(image, Ed25519PrivateKey.generate()),),
            "verifies with a key of its publisher",
        ),
        "another publisher's key": ((signed_with(image, STRANGER),), "verifies with a key of its publisher"),
        "another image": (
            (signed_with(Image(image.registry, image.repository, "sha256:" + "0" * 64), IMAGES_KEY),),
            "verifies with a key of its publisher",
        ),
    }
    for case, (held, said) in cases.items():
        found = admitted_with({**signed, AE: held})
        assert refused(found) == ("fetch", ["ADM-SIGNATURE"]), case
        assert broken(found) == [(None, "/deployment/ae/artifact")], case
        assert said in found.diagnosis[0].message, case
    alone = {**signed, AE: (ImageSigned(b"{}", b""), signed[AE][0])}
    assert admitted_with(alone).state == "admitted"  # one signature that verifies suffices


@settings(max_examples=60, deadline=None)
@given(
    own=st.booleans(),
    digest=st.sampled_from(["67521ecb7fe5a2df78ec0e29c6213e0a92ff80997a7fa8878f7e0f2191f2ad14", "0" * 64]),
    repository=st.sampled_from(["example/link-assurance-ae", "example/other"]),
)
def test_fw_3_5_16_an_image_is_signed_only_by_its_own_publisher_over_its_own_digest(
    own: bool, digest: str, repository: str
) -> None:
    """[FW] 3.5.16: a signature counts for an image only where a key of the descriptor's own publisher signed
    a payload naming the image's own digest and repository."""
    image = Image.parse(AE)
    assert image is not None
    publisher, stranger = Ed25519PrivateKey.generate(), Ed25519PrivateKey.generate()
    signed = signed_with(
        Image(image.registry, repository, f"sha256:{digest}"), publisher if own else stranger
    )
    holds = own and digest == image.digest.removeprefix("sha256:") and repository == image.repository
    assert verifies(signed, image, [publisher.public_key()]) == holds
    tampered = ImageSigned(copy.copy(signed.payload) + b" ", signed.signature)
    assert not verifies(tampered, image, [publisher.public_key()])
