"""The descriptor artifacts in the platform's registries (specification Sections 3.2 and 16.1, the step of
fetch and verification): the descriptor by its manifest's digest and the referrers that name the manifest as
their subject, over the OCI distribution API (u6g_catalog.oci), from the registries named when admission
starts alone. The client checks what it pulls against its digest; the descriptor's own checks, its content
hash, its signature and its referrers, are admission's."""

import asyncio
from collections.abc import Callable

from u6g_catalog.oci import ArtifactReference, Registry, RegistryError, descriptor_repository

from u6g_admission.ports import DescriptorMissing, Fetched, Referrer


class OciDescriptors:
    """The descriptors of the registries named, each reached by the client client_of gives for a reference."""

    def __init__(
        self, client_of: Callable[[ArtifactReference], Registry], registries: frozenset[str]
    ) -> None:
        self.client_of = client_of
        self.registries = registries

    async def fetch(self, ref: str) -> Fetched:
        return await asyncio.to_thread(self._fetch, ref)

    def _fetch(self, ref: str) -> Fetched:
        try:
            reference = ArtifactReference.parse(ref)
        except RegistryError as err:
            raise DescriptorMissing(str(err)) from err
        if reference.registry not in self.registries:
            raise DescriptorMissing(
                f"admission pulls from {', '.join(sorted(self.registries))}; the reference names "
                f"{reference.registry}"
            )
        try:
            with self.client_of(reference) as client:
                descriptor = client.pull_descriptor(reference.digest)
                listed = client.referrers(reference.digest)
            repository = descriptor_repository(descriptor)
        except RegistryError as err:
            raise DescriptorMissing(f"{reference}: {err}") from err
        if repository != reference.repository:
            raise DescriptorMissing(
                f"{reference} holds a descriptor its publisher publishes in the repository {repository}"
            )
        referrers = tuple(
            Referrer(
                str(found.get("artifactType")),
                {str(k): str(v) for k, v in (found.get("annotations") or {}).items()},
            )
            for found in listed
        )
        return Fetched(descriptor, referrers)
