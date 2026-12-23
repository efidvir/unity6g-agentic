"""The descriptor artifacts in the platform's registries (specification Sections 3.2 and 16.1, the step of
fetch and verification): the descriptor by its manifest's digest and the referrers that name the manifest as
their subject, and each image's cosign signatures from the signature manifest its repository tags
sha256-<hex>.sig (u6g_admission.images), over the OCI distribution API (u6g_catalog.oci), from the registries
named when admission starts alone. The client checks what it pulls against its digest; the descriptor's own
checks, its content hash, its signature and its referrers, and the images' signatures are admission's."""

import asyncio
import base64
import binascii
from collections.abc import Callable

from u6g_catalog.oci import ArtifactReference, Registry, RegistryError, descriptor_repository

from u6g_admission.images import ANNOTATION, Image
from u6g_admission.ports import DescriptorMissing, Fetched, ImageSigned, Referrer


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

    async def signatures(self, artifact: str) -> tuple[ImageSigned, ...]:
        return await asyncio.to_thread(self._signatures, artifact)

    def _signatures(self, artifact: str) -> tuple[ImageSigned, ...]:
        image = Image.parse(artifact)
        if image is None:
            raise DescriptorMissing(f"{artifact} names no image by its digest")
        if image.registry not in self.registries:
            raise DescriptorMissing(
                f"admission pulls from {', '.join(sorted(self.registries))}; the image names {image.registry}"
            )
        found: list[ImageSigned] = []
        try:
            with self.client_of(ArtifactReference(image.registry, image.repository, image.digest)) as client:
                held = client.manifest(image.tag)
                for layer in (held[2].get("layers") or []) if held is not None else []:
                    signature = (layer.get("annotations") or {}).get(ANNOTATION)
                    if not isinstance(signature, str):
                        continue
                    try:
                        raw = base64.b64decode(signature, validate=True)
                    except (binascii.Error, ValueError):
                        continue
                    found.append(ImageSigned(client.blob(str(layer.get("digest"))), raw))
        except RegistryError as err:
            raise DescriptorMissing(f"{artifact}: {err}") from err
        return tuple(found)
