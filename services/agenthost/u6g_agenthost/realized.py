"""The bindings the binding manager realized, as the runtimes watch them on WatchBindings (decision of
2026-12-13; sequence 19.2, step 6; Annex A.4).

A runtime opens the bindings the agent host realized for it, and no other ([FW] 8.1.2). The binding manager
keeps what each flow's kind realized in its Binding resource (status.realized): the socket of a local binding
on the pod's shared volume, the serving runtime's Service of a direct one, the stream of one over the Data
Continuum (u6g_agenthost.bindings). A runtime watches its capability's: every Binding of the instance's
generation whose producer or consumer is the capability, from the moment its realization is written, before
the probe, each with its kind, its endpoint or stream, the workload identity of the capability at its other
end and the producing end's generation its record holds, the instance's own, as both ends are the instance's
capabilities. A runtime asks for the current set on GetBindings to refresh its binding records before it takes
a message of a newer generation ([FW] 3.11).

Each realization of a binding has a version above every other binding's of the instance (status.version), and
the set of a capability the highest of its bindings', so the set's version increases with every binding
realized, the first time or again, and holds across the agent host's restarts, the resources being the
cluster's. A binding closed at termination leaves the set without a version of its own; the generation's
runtimes go with it. A watch sends the current set, then each later one, until the agent host holds the
generation no more. The operator wakes the watchers at every change of a Binding, whoever made it
(u6g_agenthost.operator)."""

import asyncio
from collections.abc import AsyncIterator, Mapping
from typing import Any

from u6g.authority.v1 import authority_pb2
from u6g.names import InstanceName

from u6g_agenthost.objects import BINDING, GENERATION, INSTANCE
from u6g_agenthost.ports import Cluster

KINDS = {
    "local": authority_pb2.RealizedBinding.LOCAL,
    "direct": authority_pb2.RealizedBinding.DIRECT,
    "dataContinuum": authority_pb2.RealizedBinding.DATA_CONTINUUM,
}
"""The kinds of a Binding resource a runtime opens, as WatchBindings names them."""


class BindingsRefused(Exception):
    """A watch of a generation the agent host does not hold."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def realized_of(
    resource: Mapping[str, Any], name: InstanceName, capability: str, trust_domain: str
) -> tuple[authority_pb2.RealizedBinding, int] | None:
    """A Binding resource as the runtime of the capability opens it, with its version; None for a binding
    of other capabilities, one not realized yet and one of a kind no runtime opens."""
    spec, status = resource["spec"], resource.get("status") or {}
    realized = status.get("realized") or {}
    producer = (spec.get("producer") or {}).get("capability")
    consumer = (spec.get("consumer") or {}).get("capability")
    if capability not in (producer, consumer) or spec.get("kind") not in KINDS or "version" not in status:
        return None
    peer = consumer if capability == producer else producer
    labels = resource["metadata"].get("labels") or {}
    found = authority_pb2.RealizedBinding(
        binding=labels.get(BINDING, ""),
        flow=spec["flow"],
        kind=KINDS[spec["kind"]],
        peer=name.workload_identity(trust_domain, peer) if peer else "",
        generation=int(labels[GENERATION]),
    )
    if realized.get("stream"):
        found.stream = realized["stream"]
    elif realized.get("endpoint"):
        found.endpoint = realized["endpoint"]
    else:
        return None
    return found, int(status["version"])


class Realized:
    """The realized bindings of the instances one agent host holds, read from their Binding resources."""

    def __init__(self, cluster: Cluster, namespace: str, trust_domain: str) -> None:
        self.cluster = cluster
        self.namespace = namespace
        self.trust_domain = trust_domain
        self._changed = asyncio.Condition()

    async def held(self, instance: str, generation: int) -> InstanceName:
        """The instance's name, where the agent host holds the generation; BindingsRefused otherwise."""
        try:
            name = InstanceName.parse(instance)
        except ValueError as err:
            raise BindingsRefused(str(err)) from err
        found = await self.cluster.get("AgentInstance", self.namespace, name.resource_name)
        if found is None:
            raise BindingsRefused(f"the agent host holds no instance {instance}")
        held = found["spec"]["generation"]
        if held != generation:
            raise BindingsRefused(
                f"the agent host holds generation {held} of {instance}; {generation} is asked"
            )
        return name

    async def bindings(
        self, instance: str, generation: int, capability: str
    ) -> authority_pb2.RealizedBindings:
        """The capability's bindings realized so far, by name, and their version."""
        name = await self.held(instance, generation)
        found: list[authority_pb2.RealizedBinding] = []
        version = 0
        for resource in await self.cluster.listed("Binding", self.namespace):
            labels = resource["metadata"].get("labels") or {}
            if labels.get(INSTANCE) != name.resource_name or labels.get(GENERATION) != str(generation):
                continue
            realized = realized_of(resource, name, capability, self.trust_domain)
            if realized is not None:
                found.append(realized[0])
                version = max(version, realized[1])
        return authority_pb2.RealizedBindings(
            instance=instance,
            generation=generation,
            capability=capability,
            bindings=sorted(found, key=lambda b: b.binding),
            version=version,
        )

    async def watch(
        self, instance: str, generation: int, capability: str
    ) -> AsyncIterator[authority_pb2.RealizedBindings]:
        """The capability's set now, then each later version, until the agent host holds the generation no
        more."""
        sent = -1
        while True:
            async with self._changed:
                try:
                    current = await self.bindings(instance, generation, capability)
                except BindingsRefused:
                    return
                if current.version <= sent:
                    await self._changed.wait()
                    continue
            sent = current.version
            yield current

    async def notify(self) -> None:
        """Wakes the watchers to read their bindings again: a Binding changed in the cluster, as the operator
        sees it."""
        async with self._changed:
            self._changed.notify_all()


__all__ = ["KINDS", "BindingsRefused", "Realized", "realized_of"]
