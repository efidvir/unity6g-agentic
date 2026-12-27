"""Stand-ins of what admission reaches, for the tests and the development kit: the descriptor artifacts in the
process, a trust service answering the assessments it is given, and a fabric endpoint recording each
registration."""

from collections.abc import Mapping, Sequence
from typing import Any

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from u6g.names import InstanceName
from u6g_cli.descriptor.publish import ARTIFACT, CONTENT_HASH, SBOM, SIGNATURE

from u6g_admission.images import Image, images_of, signed_with
from u6g_admission.ports import (
    Assessment,
    DescriptorMissing,
    FabricRefused,
    Fetched,
    ImageSigned,
    Referrer,
    ServingRefused,
)


def published_referrers(descriptor: Mapping[str, Any]) -> tuple[Referrer, ...]:
    """The referrers u6g publish attaches to a descriptor: its signature, and a bill of materials for each
    artifact its integrity lists."""
    integrity = descriptor.get("integrity") or {}
    found = [Referrer(SIGNATURE, {CONTENT_HASH: str(integrity.get("contentHash"))})]
    found += [Referrer(SBOM, {ARTIFACT: str(entry["artifact"])}) for entry in integrity.get("sbom") or []]
    return tuple(found)


class MemoryDescriptors:
    """The descriptor artifacts by their references, each with its referrers, and the images' signatures by
    their artifacts; an image it was not given has no signature."""

    def __init__(
        self, artifacts: Mapping[str, Fetched], images: Mapping[str, tuple[ImageSigned, ...]]
    ) -> None:
        self.artifacts = dict(artifacts)
        self.images = dict(images)

    @classmethod
    def published(
        cls, descriptors: Mapping[str, Mapping[str, Any]], *, signer: Ed25519PrivateKey
    ) -> "MemoryDescriptors":
        """The descriptors as u6g publish leaves them, with the referrers it attaches, and each logic image
        signed with the publisher's key as cosign signs it."""
        images = {
            artifact: (signed_with(image, signer),)
            for d in descriptors.values()
            for _, artifact in images_of(d)
            if (image := Image.parse(artifact)) is not None
        }
        return cls({ref: Fetched(dict(d), published_referrers(d)) for ref, d in descriptors.items()}, images)

    async def fetch(self, ref: str) -> Fetched:
        found = self.artifacts.get(ref)
        if found is None:
            raise DescriptorMissing(f"the platform's registries hold no artifact {ref}")
        return Fetched(dict(found.descriptor), found.referrers)

    async def signatures(self, artifact: str) -> tuple[ImageSigned, ...]:
        return self.images.get(artifact, ())


class MemoryTrust:
    """The trust service's assessments by publisher, identity.publisher.org; a publisher it was not given is
    untrusted."""

    def __init__(self, publishers: Mapping[str, Assessment]) -> None:
        self.publishers = dict(publishers)

    async def assess(self, descriptor: Mapping[str, Any]) -> Assessment:
        org = ((descriptor.get("identity") or {}).get("publisher") or {}).get("org")
        found = self.publishers.get(str(org))
        if found is None:
            return Assessment(False, "admittedNotActive", (f"the trust service knows no publisher {org!r}",))
        return found


class MemoryServing:
    """The stand-in model serving of the minimal AI/ML domain (A-57): the endpoint it raises for a
    generation's model hook serves the model under <instance resource name>-g<generation>-<hook> at the
    model's inference server, and reports the hook's pinned digest as the one it serves; a model without its
    server is refused."""

    def __init__(self, servers: Mapping[str, str]) -> None:
        self.servers = dict(servers)
        self.raised: dict[str, list[dict[str, Any]]] = {}

    async def raise_endpoints(
        self, instance: str, generation: int, hooks: Sequence[Mapping[str, Any]]
    ) -> list[dict[str, Any]]:
        reasons = [
            f"the model serving has no inference server for {h['registry']}, which the hook {h['id']} pins"
            for h in hooks
            if h["registry"] not in self.servers
        ]
        if reasons:
            raise ServingRefused(reasons)
        name = InstanceName.parse(instance).resource_name
        found = [
            {
                "hook": h["id"],
                "model": h["registry"],
                "inference": self.servers[h["registry"]],
                "name": f"{name}-g{generation}-{h['id']}",
                "digest": h["digest"],
            }
            for h in hooks
        ]
        self.raised[f"{instance}/{generation}"] = found
        return [dict(e) for e in found]


class MemoryFabric:
    """The fabric's domain endpoint: each registration recorded once per generation and grant; those of the
    instances given refused."""

    def __init__(self, refusing: Mapping[str, list[str]] | None = None) -> None:
        self.refusing = dict(refusing or {})
        self.registered: list[tuple[str, int, dict[str, Any]]] = []

    async def register(
        self, instance: str, generation: int, descriptor: Mapping[str, Any], grant: Mapping[str, Any]
    ) -> dict[str, Any]:
        if instance in self.refusing:
            raise FabricRefused(self.refusing[instance])
        held = (instance, generation, dict(grant))
        if held not in self.registered:
            self.registered.append(held)
        return {"version": self.registered.index(held) + 1, "instance": instance}
