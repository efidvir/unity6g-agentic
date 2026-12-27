"""What admission reaches beyond its process (specification Sections 16.1 and 20.7): the descriptors and their
referrers by their artifacts' references, the images' signatures in their repositories, the trust service's
assessment, the fabric's registration and the DMOs over the bus. u6g_admission.memory holds a stand-in of
each; u6g_admission.oci reaches the platform's registries, and u6g_admission.exchange the DMOs over the
bus."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from u6g.generated.bus.agent_feasibility_response_schema import AgentFeasibilityResponse
from u6g.generated.bus.agent_instantiation_request_schema import AgentInstantiationRequest


class DescriptorMissing(LookupError):
    """A descriptor the platform's registries do not give, with the reason."""


class FabricRefused(Exception):
    """A registration the fabric's domain endpoint refused, with its reasons."""

    def __init__(self, reasons: list[str]) -> None:
        super().__init__("; ".join(reasons))
        self.reasons = reasons


class DomainSilent(Exception):
    """A DMO that gave no answer in time, or a bus that did not take the request."""


@dataclass(frozen=True)
class Referrer:
    """An artifact that names the descriptor's manifest as its subject (Section 3.2, u6g publish): its
    artifact type and its annotations."""

    artifact_type: str
    annotations: Mapping[str, str]


@dataclass(frozen=True)
class Fetched:
    """A descriptor artifact by its digest: the descriptor it holds and its referrers."""

    descriptor: dict[str, Any]
    referrers: tuple[Referrer, ...]


@dataclass(frozen=True)
class ImageSigned:
    """A signature of an image as cosign writes it (u6g_admission.images): the simple-signing payload and the
    signature over it."""

    payload: bytes
    signature: bytes


@dataclass(frozen=True)
class Assessment:
    """The trust service's assessment of a descriptor's publisher and artifacts: whether they are trusted, and
    the highest authority state it allows the agent ([FW] 3.4.7, the trust limit of the ceiling)."""

    trusted: bool
    limit: str
    reasons: tuple[str, ...]


class Descriptors(Protocol):
    async def fetch(self, ref: str) -> Fetched:
        """The descriptor the artifact holds, and its referrers; DescriptorMissing where the platform's
        registries give none."""
        ...

    async def signatures(self, artifact: str) -> tuple[ImageSigned, ...]:
        """The cosign signatures of the image the artifact names by its digest, from its repository's
        signature manifest, none where it has none; DescriptorMissing where the image lies outside the
        platform's registries or they cannot be read."""
        ...


class Trust(Protocol):
    async def assess(self, descriptor: Mapping[str, Any]) -> Assessment:
        """The trust service's assessment of the descriptor's publisher and artifacts ([TRUST])."""
        ...


class Fabric(Protocol):
    async def register(
        self, instance: str, generation: int, descriptor: Mapping[str, Any], grant: Mapping[str, Any]
    ) -> dict[str, Any]:
        """Registers the agent with the fabric's domain endpoint, which reads the requested envelopes from the
        descriptor, and answers its screening basis (Section 18.3); FabricRefused with the endpoint's
        reasons. A registration of the same generation under the same grant again is the same one."""
        ...


@dataclass(frozen=True)
class Feasibility:
    """The DMO's answer to a feasibility request, with the identity and generation it assigned the instance
    ([FW] 9.1), None where it assigned none."""

    answer: AgentFeasibilityResponse
    instance: str | None
    generation: int | None


class ServingRefused(Exception):
    """Model endpoints the AI/ML domain's model serving cannot raise, with the reasons."""

    def __init__(self, reasons: list[str]) -> None:
        super().__init__("; ".join(reasons))
        self.reasons = reasons


class Serving(Protocol):
    async def raise_endpoints(
        self, instance: str, generation: int, hooks: Sequence[Mapping[str, Any]]
    ) -> list[dict[str, Any]]:
        """The model endpoints the AI/ML domain raises for the generation of the instance, one for each model
        hook given, which its descriptor serves at an endpoint: the instance's own ([FW] 3.5.20) and each
        generation's apart, so that a replacement's model serves beside the incumbent's ([FW] 5.4, 9.6.1), in
        the form of schemas/common/defs.schema.json's ModelEndpoint; the same generation and hooks again give
        the same endpoints. ServingRefused with every hook it cannot serve."""
        ...


class Domains(Protocol):
    async def feasibility(
        self,
        domain: str,
        request: str,
        descriptor_ref: str,
        values: Mapping[str, Any],
        replaces: Mapping[str, Any] | None = None,
    ) -> Feasibility:
        """The DMO's answer to AgentFeasibilityRequest for the admission request (Section 19.2, step 3), with
        the identity and generation the DMO assigned, and for a replacement the generation it replaces
        ([FW] 9.6.1); DomainSilent where none came in time."""
        ...

    async def instantiate(
        self, domain: str, instance: str, generation: int, request: AgentInstantiationRequest
    ) -> None:
        """Sends AgentInstantiationRequest to the DMO (Section 19.2, step 5); DomainSilent where the bus did
        not take it."""
        ...
