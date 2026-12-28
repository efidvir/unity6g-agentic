"""Stand-ins of the systems the agent host acts on (u6g_agenthost.ports), held in the process: for the tests,
the development kit and a site that lacks one of them. Each holds what was created in it, so that what an
instance left behind can be listed, and each change it makes passes a shared plan of faults first, so that any
change can be made to fail."""

import copy
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any

from u6g.binding.v1 import binding_pb2
from u6g.names import InstanceName

from u6g_agenthost.configuration import Placement
from u6g_agenthost.ports import Achievable, Conflict, NotReady, Probe


class Injected(Exception):
    """A failure a plan of faults injected."""


class Faults:
    """Which changes fail: the changes of the positions given fail once each (at, counting every change of
    every stand-in from 1), and every change whose description holds one of the texts given fails each time
    (always). Every change is logged, failed or not."""

    def __init__(self, at: Iterable[int] = (), always: Iterable[str] = ()) -> None:
        self.at = set(at)
        self.always = set(always)
        self.count = 0
        self.log: list[str] = []

    def check(self, change: str) -> None:
        self.count += 1
        self.log.append(change)
        if self.count in self.at or any(text in change for text in self.always):
            raise Injected(change)


class MemoryCluster:
    """A Kubernetes API in memory: objects by kind, namespace and name, the status of each kept apart from its
    spec, and a resource version that every change renews."""

    def __init__(self, faults: Faults, not_ready: Iterable[str] = ()) -> None:
        self.faults = faults
        self.objects: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.not_ready = set(not_ready)
        self.version = 0

    def _store(self, key: tuple[str, str, str], obj: Mapping[str, Any]) -> None:
        found = copy.deepcopy(dict(obj))
        found.pop("status", None)
        if key in self.objects and "status" in self.objects[key]:
            found["status"] = self.objects[key]["status"]
        self.objects[key] = found
        self._renew(key)

    def _renew(self, key: tuple[str, str, str]) -> None:
        self.version += 1
        self.objects[key]["metadata"]["resourceVersion"] = str(self.version)

    async def apply(self, obj: Mapping[str, Any]) -> None:
        key = (obj["kind"], obj["metadata"]["namespace"], obj["metadata"]["name"])
        self.faults.check(f"apply {key[0]}/{key[2]}")
        self._store(key, obj)

    async def replace(self, obj: Mapping[str, Any]) -> None:
        key = (obj["kind"], obj["metadata"]["namespace"], obj["metadata"]["name"])
        self.faults.check(f"replace {key[0]}/{key[2]}")
        if key not in self.objects:
            raise LookupError(f"no {key[0]} {key[2]} in {key[1]}")
        held, read = self.objects[key]["metadata"]["resourceVersion"], obj["metadata"].get("resourceVersion")
        if read != held:
            raise Conflict(f"{key[0]} {key[2]} is at {held}, read at {read}")
        self._store(key, obj)

    async def delete(self, kind: str, namespace: str, name: str) -> None:
        self.faults.check(f"delete {kind}/{name}")
        self.objects.pop((kind, namespace, name), None)

    async def status(
        self, kind: str, namespace: str, name: str, status: Mapping[str, Any], at: str | None = None
    ) -> None:
        self.faults.check(f"status {kind}/{name}")
        if (kind, namespace, name) not in self.objects:
            raise LookupError(f"no {kind} {name} in {namespace}")
        held = self.objects[(kind, namespace, name)]["metadata"]["resourceVersion"]
        if at is not None and at != held:
            raise Conflict(f"{kind} {name} is at {held}, read at {at}")
        self.objects[(kind, namespace, name)].setdefault("status", {}).update(copy.deepcopy(dict(status)))
        self._renew((kind, namespace, name))

    async def get(self, kind: str, namespace: str, name: str) -> dict[str, Any] | None:
        found = self.objects.get((kind, namespace, name))
        return copy.deepcopy(found) if found is not None else None

    async def listed(self, kind: str, namespace: str) -> list[dict[str, Any]]:
        return [
            copy.deepcopy(o) for (k, n, _), o in sorted(self.objects.items()) if (k, n) == (kind, namespace)
        ]

    async def labelled(self, selector: Mapping[str, str]) -> list[dict[str, Any]]:
        return [
            copy.deepcopy(o)
            for o in self.objects.values()
            if all(o["metadata"].get("labels", {}).get(k) == v for k, v in selector.items())
        ]

    async def ready(self, kind: str, namespace: str, name: str, within: float) -> None:
        self.faults.check(f"ready {kind}/{name}")
        if (kind, namespace, name) not in self.objects or name in self.not_ready:
            raise NotReady(f"{kind} {name} within {within:g} s")


class MemoryIdentities:
    """A SPIRE server's registration entries."""

    def __init__(self, faults: Faults) -> None:
        self.faults = faults
        self.entries: dict[str, list[list[str]]] = {}
        """The selectors of each of the identity's entries, one entry for each generation."""
        self.dns_names: dict[str, list[list[str]]] = {}

    async def register(self, spiffe_id: str, selectors: Sequence[str], dns_names: Sequence[str]) -> str:
        self.faults.check(f"register {spiffe_id}")
        held = self.entries.setdefault(spiffe_id, [])
        if list(selectors) not in held:
            held.append(list(selectors))
            self.dns_names.setdefault(spiffe_id, []).append(list(dns_names))
        return f"entry-{held.index(list(selectors)) + 1}"

    async def remove(self, spiffe_id: str, selectors: Sequence[str]) -> None:
        self.faults.check(f"remove {spiffe_id}")
        held = self.entries.get(spiffe_id, [])
        if list(selectors) in held:
            index = held.index(list(selectors))
            del held[index]
            del self.dns_names[spiffe_id][index]
        if not held:
            self.entries.pop(spiffe_id, None)
            self.dns_names.pop(spiffe_id, None)


class MemoryBus:
    """The bus's topics and their policies."""

    def __init__(self, faults: Faults) -> None:
        self.faults = faults
        self.topics: dict[str, dict[str, Any]] = {}

    async def open_topic(self, name: str, policy: Mapping[str, Any]) -> None:
        self.faults.check(f"open topic {name}")
        self.topics[name] = dict(policy)

    async def delete_topic(self, name: str) -> None:
        self.faults.check(f"delete topic {name}")
        self.topics.pop(name, None)


class MemoryServices:
    """The DMO's services of the agents' trees; each kind of service lets the runtime reach what it names."""

    def __init__(self, faults: Faults, reach: Mapping[str, list[dict[str, Any]]]) -> None:
        self.faults = faults
        self.reach = reach
        self.services: dict[str, dict[str, Any]] = {}

    async def instantiate(self, name: str, service: Mapping[str, Any]) -> list[dict[str, Any]]:
        self.faults.check(f"instantiate {name}")
        self.services[name] = dict(service)
        return copy.deepcopy(self.reach.get(service["kind"], []))

    async def release(self, name: str) -> None:
        self.faults.check(f"release {name}")
        self.services.pop(name, None)


class MemoryLinks:
    """What each kind of binding achieves at the site, and probes that measure a latency of each kind."""

    def __init__(
        self, faults: Faults, achievable: Mapping[str, Achievable], measured: Mapping[str, float]
    ) -> None:
        self.faults = faults
        self.table = dict(achievable)
        self.measured = dict(measured)
        self.probed: list[str] = []
        """The Binding resources probed, by name."""
        self.probes: list[Probe] = []

    def achievable(self, kind: str) -> Achievable | None:
        return self.table.get(kind)

    async def probe(self, probe: Probe, within: float) -> float:
        self.faults.check(f"probe {probe.resource}")
        self.probed.append(probe.resource)
        self.probes.append(probe)
        return self.measured[probe.kind]


class MemorySecrets:
    """OpenBao's leases, by instance and generation."""

    def __init__(self, faults: Faults, leases: Iterable[tuple[str, int]]) -> None:
        self.faults = faults
        self.leases = set(leases)

    async def revoke(self, instance: str, generation: int) -> None:
        self.faults.check(f"revoke {instance}")
        self.leases.discard((instance, generation))


class MemoryFabric:
    """The fabric endpoint's registrations, by instance and generation."""

    def __init__(self, faults: Faults, registered: Iterable[tuple[str, int]]) -> None:
        self.faults = faults
        self.registered = set(registered)
        self.retired: set[tuple[str, int]] = set()

    async def register(
        self, instance: str, generation: int, descriptor: Mapping[str, Any], grant: Mapping[str, Any]
    ) -> None:
        self.faults.check(f"register {instance}")
        self.registered.add((instance, generation))

    async def deregister(self, instance: str) -> None:
        self.faults.check(f"deregister {instance}")
        self.registered = {r for r in self.registered if r[0] != instance}

    async def retire(self, instance: str, generation: int) -> None:
        self.faults.check(f"retire {instance}")
        self.registered.discard((instance, generation))
        self.retired.add((instance, generation))


class MemoryTransactions:
    """The Actuator's open transactions; those named stay unresolved."""

    def __init__(self, faults: Faults, unresolved: Iterable[str]) -> None:
        self.faults = faults
        self.unresolved = list(unresolved)

    async def settle(self, instance: str, generation: int, within: float) -> list[str]:
        self.faults.check(f"settle {instance}")
        return list(self.unresolved)


class MemoryReports:
    """The reports, in the order made."""

    def __init__(self) -> None:
        self.events: list[tuple[Any, ...]] = []

    async def progress(
        self, instance: str, generation: int, step: str, operation: Mapping[str, Any] | None = None
    ) -> None:
        if operation is None:
            self.events.append(("progress", instance, generation, step))
        else:
            self.events.append(("progress", instance, generation, step, dict(operation)))

    async def realized(self, instance: str, generation: int, record: Mapping[str, Any]) -> None:
        self.events.append(("realized", instance, generation, copy.deepcopy(dict(record))))

    async def failed(self, instance: str, generation: int, diagnosis: Sequence[str]) -> None:
        self.events.append(("failed", instance, generation, list(diagnosis)))

    async def terminated(self, instance: str, generation: int, confirmation: Mapping[str, Any]) -> None:
        self.events.append(("terminated", instance, generation, dict(confirmation)))

    async def authority_changed(self, instance: str, generation: int, change: Mapping[str, Any]) -> None:
        self.events.append(("authorityChanged", instance, generation, dict(change)))

    async def gate_result(self, instance: str, generation: int, result: Mapping[str, Any]) -> None:
        self.events.append(("gateResult", instance, generation, copy.deepcopy(dict(result))))


class MemoryRuntimes:
    """The capability runtimes as the gate runner reaches them: each check passes with the evidence of the
    stand-in, unless the check of a capability is set to fail with its reason code, or to stay silent; every
    request is kept, in order."""

    def __init__(
        self,
        clock: Callable[[], float],
        failing: Mapping[tuple[str, str], str] | None = None,
        silent: set[tuple[str, str]] | None = None,
    ) -> None:
        self.clock = clock
        self.failing = dict(failing or {})
        self.silent = set(silent or ())
        self.asked: list[tuple[str, str, binding_pb2.GateCheckRequest]] = []

    async def gate_check(
        self, instance: InstanceName, capability: str, request: binding_pb2.GateCheckRequest, within: float
    ) -> binding_pb2.GateCheckResponse:
        self.asked.append((str(instance), capability, request))
        if (capability, request.check) in self.silent:
            raise TimeoutError(f"the {capability} runtime of {instance} gave no answer within {within:g} s")
        failure = self.failing.get((capability, request.check))
        response = binding_pb2.GateCheckResponse(passed=failure is None, reason_code=failure or "")
        response.evidence.update({"runtime": capability, "check": request.check, "standIn": True})
        response.at.FromNanoseconds(round(self.clock() * 1e9))
        return response


class MemoryDescriptors:
    """The admitted descriptors, by reference."""

    def __init__(self, descriptors: Mapping[str, Mapping[str, Any]]) -> None:
        self.descriptors = {ref: copy.deepcopy(dict(d)) for ref, d in descriptors.items()}

    async def fetch(self, reference: str) -> dict[str, Any]:
        if reference not in self.descriptors:
            raise LookupError(f"the registry holds no descriptor {reference}")
        return copy.deepcopy(self.descriptors[reference])


class MemoryPlacements:
    """The placements fixed, by instance and generation."""

    def __init__(self, placements: Mapping[tuple[str, int], Placement]) -> None:
        self.placements = dict(placements)

    async def fixed(self, instance: str, generation: int) -> Placement | None:
        return self.placements.get((instance, generation))
