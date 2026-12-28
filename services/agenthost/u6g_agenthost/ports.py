"""What the agent host acts on while it realizes and terminates an agent (specification Sections 14, 15 and
19): the domain's cluster, the SPIRE server, the bus, the DMO's services, the platform's measurements of its
bindings, the fabric endpoint, the Actuator's transactions and the reports of the procedure; and what a
request from the bus needs: the registry of the admitted descriptors and the placements the feasibility
answers fixed. Each is reached through one of these interfaces, so that the realization runs alike against the
site's systems and against stand-ins (u6g_agenthost.memory).

Every call that creates something is matched by one that removes it, and removing what is absent is no error,
so that a procedure stopped at any point can run again."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from u6g.binding.v1 import binding_pb2
from u6g.names import InstanceName

from u6g_agenthost.configuration import Placement


class NotReady(Exception):
    """A workload not ready within the time the realization allows it."""


class ProbeFailed(Exception):
    """A probe message that did not arrive, did not validate, or arrived late."""


class Conflict(Exception):
    """A replacement, or a change of a status at the resource version read, refused because the object
    changed after it was read."""


@dataclass(frozen=True)
class Achievable:
    """What one kind of binding achieves at the site, by the platform's own measurements: the rate it carries
    in messages a second, its latency's 99th percentile in seconds, and the delivery guarantees it offers."""

    rate: float
    latency_p99: float
    deliveries: frozenset[str]


@dataclass(frozen=True)
class Probe:
    """The probe of an opened binding (Section 14.3): the runtime at its calling end sends one message over
    it, the consumer's of a stream and the Decision Engine's of intents; over the Data Continuum the
    producer's runtime sends a probe record on the stream, which the consumer's awaits."""

    instance: InstanceName
    generation: int
    binding: str
    """The binding's name, as the runtime configurations give it."""
    resource: str
    """The name of its Binding resource."""
    kind: str
    """local, direct or dataContinuum."""
    caller: str
    """The capability at the binding's calling end."""
    version: int
    """The version of the binding's realization (its Binding's status.version), which the runtimes take on
    WatchBindings before the probe can arrive."""
    sender: str | None = None
    """Over the Data Continuum, the capability whose runtime sends the probe record: the producer's."""


class Cluster(Protocol):
    """The Kubernetes API of the domain's cluster: the agents' namespace, and the stream layer's for the
    topics and users its operators watch. An object is named by its kind, its namespace and its name; each
    object read carries its resource version (metadata.resourceVersion), which every change of it renews."""

    async def apply(self, obj: Mapping[str, Any]) -> None:
        """Creates the object, or replaces it, by its kind, namespace and name."""
        ...

    async def replace(self, obj: Mapping[str, Any]) -> None:
        """Replaces the object as it was read, at the resource version it carries: Conflict where it changed
        since, LookupError where it is gone. The status stays as it is."""
        ...

    async def delete(self, kind: str, namespace: str, name: str) -> None:
        """Removes the object; an absent object is no error."""
        ...

    async def status(
        self, kind: str, namespace: str, name: str, status: Mapping[str, Any], at: str | None = None
    ) -> None:
        """Merges the fields given into the status of a custom resource, through its status subresource;
        with the resource version it was read at, only while the object holds that version: Conflict where
        it changed since. LookupError where it is gone."""
        ...

    async def get(self, kind: str, namespace: str, name: str) -> dict[str, Any] | None: ...

    async def listed(self, kind: str, namespace: str) -> list[dict[str, Any]]:
        """Every object of the kind in the namespace, whoever created it."""
        ...

    async def labelled(self, selector: Mapping[str, str]) -> list[dict[str, Any]]:
        """Every object, of any kind the agent host creates and in the namespaces it acts in, whose labels
        hold the selector."""
        ...

    async def ready(self, kind: str, namespace: str, name: str, within: float) -> None:
        """Returns once the workload is ready; NotReady when it is not within the time given."""
        ...


class Identities(Protocol):
    """The registration entries of the SPIRE server of the domain's trust domain (Section 22)."""

    async def register(self, spiffe_id: str, selectors: Sequence[str], dns_names: Sequence[str]) -> str:
        """Creates the entry, with the DNS names its SVID names for the peers that dial it, or finds the one
        held for this identity and these selectors; its identity."""
        ...

    async def remove(self, spiffe_id: str, selectors: Sequence[str]) -> None:
        """Removes the entry of the identity with these selectors, one generation's, which leaves the other
        generations' entries of the identity; none is no error."""
        ...


class Bus(Protocol):
    """The service-based management bus at the inter-domain site (Section 14.1)."""

    async def open_topic(self, name: str, policy: Mapping[str, Any]) -> None: ...

    async def delete_topic(self, name: str) -> None: ...


class Services(Protocol):
    """The DMO's services an agent's tree needs: source subscriptions, controller bindings and platform
    services ([FW] 3.5.20). A service is named by the instance, the generation and its place in the tree."""

    async def instantiate(self, name: str, service: Mapping[str, Any]) -> list[dict[str, Any]]:
        """Instantiates the service; the egress rules of a network policy (Kubernetes' form) that let the
        capability's runtime reach it, none where it needs no connection."""
        ...

    async def release(self, name: str) -> None:
        """Releases the service; an unknown one is no error."""
        ...


class Links(Protocol):
    """The platform's measurements of each kind of binding at the site, and the probe of an opened binding."""

    def achievable(self, kind: str) -> Achievable | None:
        """What the kind achieves at the site, None where the site offers it not."""
        ...

    async def probe(self, probe: Probe, within: float) -> float:
        """Sends an authenticated message over the binding within the time given and returns its latency in
        seconds once it arrived and validated; ProbeFailed otherwise."""
        ...


class Secrets(Protocol):
    """OpenBao, which issues the runtimes' credentials, each lease bound to the instance's generation (Section
    22)."""

    async def revoke(self, instance: str, generation: int) -> None:
        """Revokes every lease of the generation; none is no error."""
        ...


class Fabric(Protocol):
    """The domain endpoint of the conflict fabric (Section 18)."""

    async def register(
        self, instance: str, generation: int, descriptor: Mapping[str, Any], grant: Mapping[str, Any]
    ) -> None:
        """Registers a generation the DMO raised beside the one in force, as admission registers a
        replacement's: its dry runs decided against it, its submissions with effect refused until the switch
        retires the incumbent ([FW] 9.6.1)."""
        ...

    async def deregister(self, instance: str) -> None:
        """Ends the instance at the endpoint: every registration of it."""
        ...

    async def retire(self, instance: str, generation: int) -> None:
        """Ends a generation: the incumbent's, which puts a replacement's registration in force, or a
        replacement's before its switch, the incumbent's staying in force ([FW] 9.6.1)."""
        ...


class Transactions(Protocol):
    """The Actuator's open transactions (Section 12)."""

    async def settle(self, instance: str, generation: int, within: float) -> list[str]:
        """Lets the open transactions finish verification or their permitted rollback within the time given;
        the identities of those left unresolved."""
        ...


class Reports(Protocol):
    """The reports of the procedures: AgentInstantiationStatus and AgentTermination on the agent's topic, and
    the resolved configuration to the registry (Section 19)."""

    async def progress(
        self, instance: str, generation: int, step: str, operation: Mapping[str, Any] | None = None
    ) -> None:
        """A step of the realization completed; the first of a generation the DMO raised names the operation
        it was raised for."""
        ...

    async def realized(self, instance: str, generation: int, record: Mapping[str, Any]) -> None: ...

    async def failed(self, instance: str, generation: int, diagnosis: Sequence[str]) -> None: ...

    async def terminated(self, instance: str, generation: int, confirmation: Mapping[str, Any]) -> None: ...

    async def authority_changed(self, instance: str, generation: int, change: Mapping[str, Any]) -> None:
        """AuthorityStateChange on the agent's topic, and the authority record to the registry (Section
        19)."""
        ...

    async def gate_result(self, instance: str, generation: int, result: Mapping[str, Any]) -> None:
        """ActivationGateResult on the agent's topic, to the instantiation's requester (Section 19.2, step
        7)."""
        ...


class Runtimes(Protocol):
    """The capability runtimes of the instances the agent host holds, as the gate runner reaches them: a call
    on each runtime's flow port, FlowService.GateCheck (Section 15.4)."""

    async def gate_check(
        self, instance: InstanceName, capability: str, request: binding_pb2.GateCheckRequest, within: float
    ) -> binding_pb2.GateCheckResponse:
        """The runtime's answer to one check; TimeoutError where it gives none within the time given, and
        ConnectionError where it cannot be reached."""
        ...


class Descriptors(Protocol):
    """The OCI registry of the admitted descriptors (Section 3.2)."""

    async def fetch(self, reference: str) -> dict[str, Any]:
        """The descriptor oci://<registry>/<publisher>/<descriptor-name>@sha256:<hex>, its digest verified;
        LookupError where the registry holds no such descriptor."""
        ...


class Placements(Protocol):
    """The placements the domain's feasibility answers fixed (Section 19.2), by instance and generation."""

    async def fixed(self, instance: str, generation: int) -> Placement | None: ...
