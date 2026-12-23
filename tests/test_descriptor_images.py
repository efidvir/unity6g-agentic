"""u6g publish's signatures of the logic images a descriptor names (u6g_cli.descriptor.images, the format of
u6g_catalog.cosign; specification Section 22.4, decision log 2026-12-23).

- Each image the descriptor names is signed with the publisher's key in its repository's signature manifest,
  as cosign signs it, and admission's fetch reads and verifies it: a descriptor u6g publish signed and
  published is admitted over the OCI registry.
- Published again, each image is left as it is; a signature of another key stands beside the publisher's.
- Refused, with the image's pointer: an image of another registry, one not in its repository, an artifact that
  names no digest, a key the trust store does not register for the publisher, and a signer whose signature the
  trust store's key does not verify; nothing is pushed then.
- [FW] 3.5.16: what publish signs verifies at admission with the publisher's keys alone, over generated
  images.
"""

import asyncio
import copy
import json
from typing import Any

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from hypothesis import given, settings
from hypothesis import strategies as st
from oci_standin import OciRegistry, SyncAsgi
from test_admission import (
    PUBLISHER,
    PUBLISHER_KEY,
    STEPS,
    TEST_STORE,
    admission_of,
    request_of,
)
from test_agenthost import DESCRIPTOR
from u6g.integrity import TrustStore
from u6g_admission.images import image_problems, publisher_keys
from u6g_admission.oci import OciDescriptors
from u6g_admission.ports import ImageSigned
from u6g_catalog.cosign import ANNOTATION, Image, attach, names, payload_of, signatures
from u6g_catalog.oci import ArtifactReference, Registry
from u6g_cli.descriptor import Document, LocalSigner, sign
from u6g_cli.descriptor.images import ImagesRefused, sign_images
from u6g_cli.descriptor.publish import publish

CAPABILITIES = ("ms", "ae", "de", "act")


def client_on(standin: OciRegistry, repository: str = "example/link-assurance") -> Registry:
    return Registry("http://registry", repository, transport=SyncAsgi(standin.app))


def with_images(standin: OciRegistry, value: dict[str, Any], host: str = "registry") -> dict[str, Any]:
    """The descriptor with its four images held in the stand-in, its bills of materials naming their
    digests."""
    changed = copy.deepcopy(value)
    for capability in CAPABILITIES:
        name = f"link-assurance-{capability}"
        found = standin.image(f"example/{name}", name)
        changed["deployment"][capability]["artifact"] = f"{host}/example/{name}@{found}"
        for entry in changed["integrity"]["sbom"]:
            if entry["artifact"] == name:
                entry["ref"] = found
    return changed


def boms(value: dict[str, Any]) -> dict[str, bytes]:
    return {
        str(e["artifact"]): b'{"spdxVersion": "SPDX-2.3", "name": "%s"}' % str(e["artifact"]).encode()
        for e in value["integrity"]["sbom"]
    }


def layers(standin: OciRegistry, artifact: str) -> list[tuple[bytes, bytes]]:
    image = Image.parse(artifact)
    assert image is not None
    with client_on(standin, image.repository) as client:
        return signatures(client, image)


def test_each_image_is_signed_with_the_publishers_key_and_admission_admits_what_publish_published() -> None:
    standin = OciRegistry()
    value = sign(with_images(standin, DESCRIPTOR), PUBLISHER)
    with client_on(standin) as registry:
        done = sign_images(value, registry, TEST_STORE, PUBLISHER)
        published = publish(Document(value, {}), registry, TEST_STORE, sboms=boms(value))
    artifacts = [value["deployment"][c]["artifact"] for c in CAPABILITIES]
    assert done.signed == artifacts and done.kept == []
    for artifact in artifacts:
        ((payload, signature),) = layers(standin, artifact)
        image = Image.parse(artifact)
        assert image is not None and payload == payload_of(image) and names(payload, image)
        PUBLISHER_KEY.public_key().verify(signature, payload)
    found = {a: [ImageSigned(p, s) for p, s in layers(standin, a)] for a in artifacts}
    assert image_problems(value, found, publisher_keys(value, TEST_STORE)) == []

    def client_of(ref: ArtifactReference) -> Registry:
        return client_on(standin, ref.repository)

    async def scenario() -> None:
        oci = OciDescriptors(client_of, frozenset({"registry"}))
        admission = admission_of(artifacts=oci, trust_store=TEST_STORE)
        admitted = await admission.admit(request_of(descriptorRef=str(published.artifact)))
        assert admitted.state == "admitted" and [s.step for s in admitted.steps] == STEPS

    asyncio.run(scenario())


def test_an_image_signed_already_is_left_and_another_keys_signature_stands_beside() -> None:
    standin = OciRegistry()
    value = sign(with_images(standin, DESCRIPTOR), PUBLISHER)
    other = Ed25519PrivateKey.generate()
    first = Image.parse(value["deployment"]["ms"]["artifact"])
    second = Image.parse(value["deployment"]["ae"]["artifact"])
    assert first is not None and second is not None
    with client_on(standin, first.repository) as client:  # a signature of another key, pushed before
        attach(client, first, payload_of(first), other.sign(payload_of(first)))
    with client_on(standin, second.repository) as client:  # the publisher's signature over another image
        attach(client, second, payload_of(first), PUBLISHER.sign(payload_of(first)))
    with client_on(standin) as registry:
        done = sign_images(value, registry, TEST_STORE, PUBLISHER)
        assert len(done.signed) == 4
        again = sign_images(value, registry, TEST_STORE, PUBLISHER)
    assert again.signed == [] and again.kept == done.signed
    held = layers(standin, value["deployment"]["ms"]["artifact"])
    assert len(held) == 2 and held[0][1] == other.sign(payload_of(first))
    PUBLISHER_KEY.public_key().verify(held[1][1], held[1][0])
    assert [payload for payload, _ in layers(standin, value["deployment"]["ae"]["artifact"])] == [
        payload_of(first),
        payload_of(second),
    ]
    with client_on(standin, first.repository) as client:
        manifest = client.manifest(first.tag)
        assert manifest is not None
        config = json.loads(client.blob(manifest[2]["config"]["digest"]))
    assert [layer["mediaType"] for layer in manifest[2]["layers"]] == [
        "application/vnd.dev.cosign.simplesigning.v1+json"
    ] * 2
    assert all(ANNOTATION in layer["annotations"] for layer in manifest[2]["layers"])
    assert manifest[2]["config"]["mediaType"] == "application/vnd.oci.image.config.v1+json"
    assert config["rootfs"] == {"type": "layers", "diff_ids": [m["digest"] for m in manifest[2]["layers"]]}


def test_the_images_are_signed_with_the_registrys_credentials_in_their_repositories() -> None:
    standin = OciRegistry(credentials=("publisher", "s3cret"))
    value = sign(with_images(standin, DESCRIPTOR), PUBLISHER)
    transport = SyncAsgi(standin.app)
    password = "s3cret"  # noqa: S105 - the stand-in's
    with Registry(
        "http://registry",
        "example/link-assurance",
        username="publisher",
        password=password,
        transport=transport,
    ) as r:
        assert len(sign_images(value, r, TEST_STORE, PUBLISHER).signed) == 4
    signed_in = {
        path.split("/manifests/")[0]
        for method, path in standin.requests
        if method == "PUT" and "/manifests/" in path
    }
    assert signed_in == {f"/v2/example/link-assurance-{c}" for c in CAPABILITIES}


def test_what_publish_cannot_sign_is_refused_with_the_images_pointer_and_nothing_pushed() -> None:
    standin = OciRegistry()
    local = with_images(standin, DESCRIPTOR)
    before = dict(standin.manifests)

    def refused(change: Any, store: TrustStore = TEST_STORE, signer: Any = PUBLISHER) -> str:
        value = copy.deepcopy(local)
        change(value)
        with client_on(standin) as registry, pytest.raises(ImagesRefused) as caught:
            sign_images(sign(value, PUBLISHER), registry, store, signer)
        return str(caught.value)

    def away(value: dict[str, Any]) -> None:
        placed = value["deployment"]["de"]
        placed["artifact"] = "harbor.u6g.lab/" + placed["artifact"].split("/", 1)[1]

    def absent(value: dict[str, Any]) -> None:
        placed = value["deployment"]["ae"]
        placed["artifact"] = placed["artifact"].rsplit("@", 1)[0] + "@sha256:" + "e" * 64

    def tagged(value: dict[str, Any]) -> None:
        placed = value["deployment"]["act"]
        placed["artifact"] = placed["artifact"].rsplit("@", 1)[0] + ":1.4.2"

    said = refused(away)
    assert said.startswith("/deployment/de/artifact: the image harbor.u6g.lab/example/link-assurance-de")
    assert "is published to registry" in said
    assert refused(absent).startswith(
        "/deployment/ae/artifact: registry/example/link-assurance-ae@sha256:eee"
    )
    assert "names no image by its digest" in refused(tagged)
    stranger = LocalSigner("stranger", Ed25519PrivateKey.generate())
    assert "the key stranger is no key the trust store registers for the publisher example" in refused(
        lambda v: None, signer=stranger
    )
    impostor = LocalSigner("test-publisher", Ed25519PrivateKey.generate())
    assert "a signature that its key in the trust store does not verify" in refused(
        lambda v: None, signer=impostor
    )
    assert all(not tag.endswith(".sig") for _, tag in standin.tags)
    assert standin.manifests == before


@settings(max_examples=40, deadline=None)
@given(
    repository=st.from_regex(r"\A[a-z0-9]{1,8}(/[a-z0-9]{1,8}){0,2}\Z"),
    hexdigits=st.text(alphabet="0123456789abcdef", min_size=64, max_size=64),
)
def test_fw_3_5_16_what_publish_signs_verifies_at_admission_with_the_publishers_keys_alone(
    repository: str, hexdigits: str
) -> None:
    image = Image("registry", repository, f"sha256:{hexdigits}")
    signature = PUBLISHER.sign(payload_of(image))
    signed = [ImageSigned(payload_of(image), signature)]
    value = copy.deepcopy(DESCRIPTOR)
    value["deployment"]["ms"]["artifact"] = f"registry/{repository}@sha256:{hexdigits}"
    for capability in CAPABILITIES[1:]:
        del value["deployment"][capability]["artifact"]
    found = {value["deployment"]["ms"]["artifact"]: signed}
    assert image_problems(value, found, publisher_keys(value, TEST_STORE)) == []
    stranger = Ed25519PrivateKey.generate().public_key()
    assert image_problems(value, found, [stranger]) == [
        (
            "/deployment/ms/artifact",
            f"no signature of {value['deployment']['ms']['artifact']} verifies with a key of its publisher "
            "over its digest",
        )
    ]
    moved = Image("registry", repository + "x", image.digest)
    assert not names(payload_of(image), moved)
