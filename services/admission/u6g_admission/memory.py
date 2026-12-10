"""Stand-ins of what admission reaches, for the tests and the development kit: the descriptor artifacts in the
process, a trust service answering the assessments it is given, and a fabric endpoint recording each
registration."""

from collections.abc import Mapping
from typing import Any

from u6g_cli.descriptor.publish import ARTIFACT, CONTENT_HASH, SBOM, SIGNATURE

from u6g_admission.ports import Assessment, DescriptorMissing, FabricRefused, Fetched, Referrer


def published_referrers(descriptor: Mapping[str, Any]) -> tuple[Referrer, ...]:
    """The referrers u6g publish attaches to a descriptor: its signature, and a bill of materials for each
    artifact its integrity lists."""
    integrity = descriptor.get("integrity") or {}
    found = [Referrer(SIGNATURE, {CONTENT_HASH: str(integrity.get("contentHash"))})]
    found += [Referrer(SBOM, {ARTIFACT: str(entry["artifact"])}) for entry in integrity.get("sbom") or []]
    return tuple(found)


class MemoryDescriptors:
    """The descriptor artifacts by their references, each with its referrers."""

    def __init__(self, artifacts: Mapping[str, Fetched]) -> None:
        self.artifacts = dict(artifacts)

    @classmethod
    def published(cls, descriptors: Mapping[str, Mapping[str, Any]]) -> "MemoryDescriptors":
        """The descriptors as u6g publish leaves them, with the referrers it attaches."""
        return cls({ref: Fetched(dict(d), published_referrers(d)) for ref, d in descriptors.items()})

    async def fetch(self, ref: str) -> Fetched:
        found = self.artifacts.get(ref)
        if found is None:
            raise DescriptorMissing(f"the platform's registries hold no artifact {ref}")
        return Fetched(dict(found.descriptor), found.referrers)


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
