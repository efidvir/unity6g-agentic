"""The admitted descriptors from the OCI registry (specification Section 3.2), for
u6g_agenthost.ports.Descriptors.

A request names its descriptor by the artifact's reference, oci://<registry>/<repository>@sha256:<hex>. The
agent host pulls it from the registry its configuration names, and from no other: the descriptor artifact's
manifest by its digest, then its one layer, each checked against its digest whatever the registry answers
(u6g_catalog.oci). The grant names the descriptor's content hash, which the realization checks, so the pull
needs no signature of its own.

The credentials, where the registry asks for them, are read from their files at each pull, so that renewed
ones serve without a restart; a registry with a token service takes them there. A reference to another
registry, a registry that refuses or does not answer, an artifact that is no descriptor and credentials that
cannot be read refuse the request with the problem (DescriptorRefused)."""

import asyncio
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
from u6g.generated.agenthost.agenthost_config_schema import AgentHostBasicAuth, AgentHostRegistry
from u6g_catalog.oci import ArtifactReference, Registry, RegistryError, registry_host


class DescriptorRefused(LookupError):
    """A descriptor the registry does not give: the reference, the registry's answer, or the credentials."""


def credentials(auth: AgentHostBasicAuth) -> tuple[str, str]:
    """The user and its secret from their files, each without its last line break."""
    found = []
    for field, path in (("username", auth.username), ("password", auth.password)):
        try:
            value = Path(path).read_text().rstrip("\r\n")
        except (OSError, UnicodeDecodeError) as err:
            raise DescriptorRefused(f"the registry's {field} {path}: {err}") from err
        if not value:
            raise DescriptorRefused(f"the registry's {field} {path} is empty")
        found.append(value)
    return found[0], found[1]


class RegistryDescriptors:
    """The admitted descriptors, pulled by their reference from the registry the configuration names."""

    def __init__(
        self,
        registry: AgentHostRegistry,
        *,
        transport: Callable[[], httpx.BaseTransport] | None = None,
    ) -> None:
        self.url = registry.url
        self.host = registry_host(registry.url)
        self.auth = registry.auth
        self.transport = transport
        """A transport for each pull, for the tests; the network otherwise."""

    def _pull(self, reference: ArtifactReference) -> dict[str, Any]:
        username, password = (
            credentials(self.auth) if isinstance(self.auth, AgentHostBasicAuth) else (None, None)
        )
        transport = None if self.transport is None else self.transport()
        with Registry(
            self.url, reference.repository, username=username, password=password, transport=transport
        ) as client:
            return client.pull_descriptor(reference.digest)

    async def fetch(self, reference: str) -> dict[str, Any]:
        try:
            found = ArtifactReference.parse(reference)
        except RegistryError as err:
            raise DescriptorRefused(str(err)) from err
        if found.registry != self.host:
            raise DescriptorRefused(
                f"{reference} is in the registry {found.registry}; the agent host pulls from {self.host}"
            )
        try:
            return await asyncio.to_thread(self._pull, found)
        except RegistryError as err:
            raise DescriptorRefused(f"{reference}: {err}") from err
