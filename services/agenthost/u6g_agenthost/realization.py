"""Realization of a local agent, all or nothing, and its termination (specification Sections 15.7 and 19.2;
[FW] 3.5.20 and 3.5.1).

Sequence 19.2, step 6: the agent host verifies the grant, creates the AgentInstance, opens the agent's
topic, assigns the identity and the generation, realizes the service tree, deploys the capabilities, binds the
flows and creates the enforced copy; it reports progress and returns the resolved configuration to the
registry. A failure in step 6 leaves nothing behind: everything the step created is removed.

Everything the realization creates is first written to the resolved configuration (u6g_agenthost.record),
which the cluster keeps as the ConfigMap rc-<resource name>-g<generation>. When a step fails, the entries
close in the reverse order of their creation, then the record and the AgentInstance go. An entry that cannot
close stays in the record with its error, the AgentInstance stays Failed, and sweep() closes them later: a
procedure that stops leaves a state from which it can be run again (Section 19). A new realization of the
instance closes what earlier attempts left first, of each generation, and keeps its own generation's
AgentInstance; while an AgentInstance of the instance is being removed, the instance waits to be realized
again.

Each generation's objects are its own, named by its generation (u6g_agenthost.objects), so that a new
generation can be realized and gated beside the one in service ([FW] 9.6.1); the generations share the
instance's topic, its workload identities, a SPIRE entry of each generation selecting its own pods, and its
KafkaUsers (u6g_agenthost.bindings.records_beside).

Termination suspends emission (the enforced copy, through u6g_agenthost.copies), lets open transactions finish
verification or their permitted rollback and reports those left unresolved, releases the controller bindings,
closes every entry of the resolved configuration, deregisters the agent from the fabric where no other
generation of it holds a record, retires the generation and publishes AgentTermination; the agent's topic goes
once every participating domain has confirmed, for a local agent its own domain, and once no other
generation's record holds it. The resolved configuration is then empty."""

import asyncio
import contextlib
import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from u6g.fabric.token import KeySet
from u6g.integrity import content_hash
from u6g.names import InstanceName
from u6g.runtime.config import duration_seconds

from u6g_agenthost import objects
from u6g_agenthost.bindings import BindingFailed, Flow, Layout, Manager, flows_of, records_beside
from u6g_agenthost.configuration import (
    Catalog,
    Instance,
    Placement,
    ResolutionError,
    Site,
    realized,
    resolve,
)
from u6g_agenthost.copies import Copies
from u6g_agenthost.grant import Grant, GrantRefused, verify_grant
from u6g_agenthost.holds import join
from u6g_agenthost.objects import Platform
from u6g_agenthost.ports import (
    Bus,
    Cluster,
    Fabric,
    Identities,
    Links,
    NotReady,
    Reports,
    Secrets,
    Services,
    Transactions,
)
from u6g_agenthost.record import FAILED, OPEN, Entry, Record, record_id

STEPS = (
    "grantVerified",
    "instanceCreated",
    "topicOpened",
    "identitiesAssigned",
    "serviceTreeRealized",
    "capabilitiesDeployed",
    "flowsBound",
    "copyCreated",
)
"""The progress AgentInstantiationStatus reports, one step after another."""
RUNNING = ("Gating", "Running", "Suspended", "Terminating", "Terminated")
"""The phases of an instance whose realization is complete."""
IN_SERVICE = ("Gating", "Running", "Suspended")
"""The phases of a generation a replacement may be realized beside ([FW] 9.6.1)."""
RAISED = ("restart", "move")
"""The operations for which the DMO raises an instance's next generation of its own ([FW] 3.11), each
realized beside the generation it replaces through the handover of a replacement ([FW] 9.6.1)."""
MODEL_ENDPOINT = "modelEndpoint"
"""The kind of service the AI/ML domain raises for the instance and the request carries ([FW] 3.5.20); the DMO
realizes the others."""


@dataclass(frozen=True)
class Request:
    """AgentInstantiationRequest as the agent host acts on it (Annex A): the admitted descriptor by digest,
    the grant and the values bound at instantiation, with the placement the domain's feasibility answer
    fixed, the identity and generation it assigned the instance, and the admission request it assigned them
    to ([FW] 9.1); the model endpoints the AI/ML domain raised for the instance ([FW] 3.5.20); and the
    operation the generation is raised for, {"kind": "none"} for an instantiation, or the restart or move of
    the generation it replaces, with its reference and cause, which the first report names ([FW] 3.11)."""

    instance: InstanceName
    generation: int
    admission: str
    descriptor_ref: str
    descriptor: Mapping[str, Any]
    grant: Mapping[str, str]
    owner: Mapping[str, str]
    values: Mapping[str, Any]
    placement: Placement
    endpoints: Sequence[Mapping[str, Any]]
    operation: Mapping[str, Any]


@dataclass(frozen=True)
class Timeouts:
    """The seconds the procedures allow: a workload to become ready, a probe to arrive, open transactions to
    settle at termination."""

    ready: float
    probe: float
    settle: float


@dataclass
class Host:
    """The agent host of one domain: what it knows of its site and its platform, the AI/ML domains' keys it
    verifies grants with, and the systems it acts on."""

    site: Site
    platform: Platform
    catalog: Catalog
    keys: Mapping[str, KeySet]
    cluster: Cluster
    identities: Identities
    bus: Bus
    services: Services
    links: Links
    secrets: Secrets
    fabric: Fabric
    transactions: Transactions
    reports: Reports
    timeouts: Timeouts
    clock: Callable[[], float]
    holding: asyncio.Lock = field(default_factory=asyncio.Lock)
    """The holds change the copies under it, and a new copy takes the standing holds under it
    (u6g_agenthost.holds): one process of the agent host serves a namespace, and under it a hold placed or
    released while a copy is created reaches the copy."""


class RealizationFailed(Exception):
    """A realization that did not complete: its diagnosis, and what it left with the reason, nothing when
    nothing was left behind; sweep() removes what was left."""

    def __init__(self, diagnosis: list[str], left: list[str]) -> None:
        super().__init__("; ".join(diagnosis))
        self.diagnosis = diagnosis
        self.left = left


class TerminationIncomplete(Exception):
    """A termination that left entries open, each with its error; running it again closes them."""

    def __init__(self, left: list[str]) -> None:
        super().__init__("; ".join(left))
        self.left = left


def described(entries: Sequence[Entry]) -> list[str]:
    return [f"{e.kind} {e.name}: {e.error}" for e in entries]


def agent_topic(instance: InstanceName) -> str:
    """The agent's topic on the bus (Section 14.1)."""
    return f"unity6g.agent.{instance.resource_name}"


def service_name(instance: InstanceName, generation: int, index: int) -> str:
    """The name of a service of the tree, by its place in the tree."""
    return objects.name_of(instance, f"g{generation}", f"s{index}")


def now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def pods_of(descriptor: Mapping[str, Any], capabilities: Sequence[str]) -> tuple[list[list[str]], list[str]]:
    """The pods of the agent: each group the deployment declares, then each capability in no group alone, the
    capabilities of a pod in the tuple's order; and the problems of the groups."""
    problems = []
    deployment = descriptor.get("deployment") or {}
    placed: set[str] = set()
    pods = []
    for group in deployment.get("groups") or []:
        members = [c for c in capabilities if c in group]
        for capability in group:
            if capability not in capabilities:
                problems.append(
                    f"the pod group {list(group)} names {capability}, which the agent does not realize"
                )
            elif capability in placed:
                problems.append(f"{capability} is in two pod groups")
        placed.update(members)
        if members:
            pods.append(members)
    pods += [[c] for c in capabilities if c not in placed]
    for pod in pods:
        missing = [
            f"deployment.{c}.{field}"
            for c in pod
            for field in ("tiers", "replicas", "resources", "state", "artifact")
            if field not in (deployment.get(c) or {})
        ]
        if missing:
            problems.append("the descriptor declares no " + ", ".join(missing))
            continue
        if len({deployment[c]["replicas"] for c in pod}) > 1:
            problems.append(f"the capabilities of the pod {objects.pod_name(pod)} declare different replicas")
        if not set.intersection(*(set(deployment[c]["tiers"]) for c in pod)):
            problems.append(f"the capabilities of the pod {objects.pod_name(pod)} share no tier")
    return pods, problems


def layout_of(pods: Sequence[Sequence[str]]) -> Layout:
    return Layout(
        pods={c: objects.pod_name(p) for p in pods for c in p},
        ports={c: objects.RUNTIME_PORT + i for p in pods for i, c in enumerate(p)},
    )


def tier_problems(
    descriptor: Mapping[str, Any], pods: Sequence[Sequence[str]], placement: Placement
) -> list[str]:
    """Each pod at the one tier the placement gives its capabilities, a tier each of them allows: the tier
    where the latencies the placement allots were found."""
    problems = []
    deployment = descriptor.get("deployment") or {}
    held = {c for pod in pods for c in pod}
    for capability in placement.tiers:
        if capability not in held:
            problems.append(f"the placement gives a tier to {capability}, which the agent does not realize")
    for pod in pods:
        if any("tiers" not in (deployment.get(c) or {}) for c in pod):
            continue  # a problem of the pod already
        missing = [c for c in pod if c not in placement.tiers]
        if missing:
            problems.append(f"the placement gives {', '.join(missing)} no tier")
            continue
        tiers = sorted({placement.tiers[c] for c in pod})
        if len(tiers) > 1:
            problems.append(f"the placement puts the pod {objects.pod_name(pod)} at {' and '.join(tiers)}")
            continue
        refusing = [c for c in pod if tiers[0] not in deployment[c]["tiers"]]
        if refusing:
            problems.append(
                f"the placement puts the pod {objects.pod_name(pod)} at {tiers[0]}, which "
                f"{', '.join(refusing)} does not allow"
            )
    return problems


def flow_problems(flows: Sequence[Flow], capabilities: Sequence[str], placement: Placement) -> list[str]:
    problems = []
    for flow in flows:
        for end in (flow.producer, flow.consumer):
            if end not in capabilities:
                problems.append(
                    f"flow {flow.id} joins {end}, which the agent does not realize: bindings to capabilities "
                    "realized elsewhere come with global agents"
                )
        if flow.id not in placement.transport:
            problems.append(f"the placement allots flow {flow.id} no latency")
    return problems


class _Procedure:
    """One realization or termination of one generation of an instance, over its resolved configuration."""

    def __init__(self, host: Host, instance: InstanceName, generation: int, record: Record) -> None:
        self.host = host
        self.instance = instance
        self.generation = generation
        self.record = record
        self.manager = Manager(
            instance,
            generation,
            host.site,
            host.platform,
            host.cluster,
            host.links,
            record,
            self.save,
            host.timeouts.probe,
        )

    @property
    def namespace(self) -> str:
        return self.host.site.namespace

    async def save(self) -> None:
        await self.host.cluster.apply(objects.record_map(self.record, self.namespace))

    async def open(
        self, kind: str, name: str, detail: Mapping[str, Any], act: Callable[[], Awaitable[Any]]
    ) -> None:
        """Writes the entry, then creates what it names."""
        entry = self.record.opening(kind, name, detail)
        await self.save()
        await act()
        entry.state = OPEN

    async def create(self, kind: str, obj: Mapping[str, Any]) -> None:
        name = obj["metadata"]["name"]

        async def apply() -> None:
            await self.host.cluster.apply(obj)

        await self.open(kind, name, {"object": [obj["kind"], obj["metadata"]["namespace"], name]}, apply)

    async def close(self, entry: Entry) -> None:
        if entry.kind == "topic":  # shared by the instance's generations, it goes with the last of them
            beside = await records_beside(
                self.host.cluster, self.host.site.namespace, self.instance, self.generation
            )
            if not any(record.of_kind("topic") for record in beside):
                await self.host.bus.delete_topic(entry.name)
        elif entry.kind == "identity":
            await self.host.identities.remove(entry.name, entry.detail["selectors"])
        elif entry.kind == "service":
            await self.host.services.release(entry.name)
        elif entry.kind == "binding":
            await self.manager.close(entry)
        else:
            kind, namespace, name = entry.detail["object"]
            await self.host.cluster.delete(kind, namespace, name)

    async def close_all(self, entries: Sequence[Entry]) -> list[Entry]:
        """Closes the entries given, in the order given; those that cannot close stay with their error."""
        left = []
        for entry in entries:
            try:
                await self.close(entry)
            except Exception as err:  # whatever stops a closing, the entry keeps it as its error
                entry.state = FAILED
                entry.error = f"BND-CLOSE: {err}" if entry.kind == "binding" else str(err)
                left.append(entry)
            else:
                self.record.closed(entry)
        return left


async def generations_of(host: Host, instance: InstanceName) -> list[dict[str, Any]]:
    """The AgentInstances of the instance's generations the agent host holds, the oldest first."""
    found = [
        held
        for held in await host.cluster.listed("AgentInstance", host.site.namespace)
        if (held["metadata"].get("labels") or {}).get(objects.INSTANCE) == instance.resource_name
    ]
    return sorted(found, key=lambda held: int(held["spec"]["generation"]))


def beside_problems(name: str, generation: int, held: Sequence[Mapping[str, Any]]) -> list[str]:
    """Why the generation cannot be realized beside what the agent host holds of the instance: a
    generation as new as it, realized or being removed, or an older one other than a single generation in
    service, which a replacement is realized beside ([FW] 9.6.1); nothing where it can."""
    problems = []
    realized = [h for h in held if (h.get("status") or {}).get("phase") in RUNNING]
    older = [h for h in realized if int(h["spec"]["generation"]) < generation]
    for existing in realized:
        if (
            existing not in older
            or len(older) > 1
            or (existing.get("status") or {}).get("phase") not in IN_SERVICE
        ):
            problems.append(f"{name} is realized already, at generation {existing['spec']['generation']}")
    for existing in held:
        if existing["metadata"].get("deletionTimestamp"):
            problems.append(
                f"{name} is being removed, and can be realized again once its AgentInstance is gone"
            )
    return problems


async def _load(host: Host, instance: InstanceName, generation: int) -> Record | None:
    found = await host.cluster.get("ConfigMap", host.site.namespace, record_id(instance, generation))
    if found is None:
        return None
    return Record.from_json(json.loads(found["data"]["record.json"]))


async def _clear(host: Host, instance: InstanceName, generation: int) -> list[str]:
    """Closes every entry of a generation's record, then revokes its leases and removes the record. What is
    still left, nothing once nothing is."""
    try:
        record = await _load(host, instance, generation)
    except Exception as err:  # the record could not be read: nothing is closed this time
        return [f"the record {record_id(instance, generation)}: {err}"]
    if record is not None:
        procedure = _Procedure(host, instance, generation, record)
        left = await procedure.close_all(list(record.closing_order()))
        if left:
            with contextlib.suppress(Exception):
                await procedure.save()
            return described(left)
    try:
        await host.secrets.revoke(str(instance), generation)
        await host.cluster.delete("ConfigMap", host.site.namespace, record_id(instance, generation))
    except Exception as err:  # the next sweep removes them
        return [f"the leases or the record {record_id(instance, generation)}: {err}"]
    return []


async def sweep(host: Host, instance: InstanceName, generation: int) -> list[str]:
    """Closes what a failed or stopped realization left: every entry of its record, then the record and the
    AgentInstance. What is still left, nothing once nothing is; running it again closes the rest."""
    left = await _clear(host, instance, generation)
    if left:
        return left
    return await _drop_instance(host, instance, generation)


async def _drop_instance(host: Host, instance: InstanceName, generation: int) -> list[str]:
    """The generation's AgentInstance removed; why not, where it could not be."""
    held = objects.generation_name(instance, generation)
    try:
        await host.cluster.delete("AgentInstance", host.site.namespace, held)
    except Exception as err:  # the next sweep removes it
        return [f"the AgentInstance {held}: {err}"]
    return []


CLASSES = ("realTime", "nearRealTime", "nonRealTime", "offline")
"""The latency classes from the fastest loop to the slowest ([FW] 3.8)."""
ACCEPT_LOWER = "acceptLower"


def assignment(descriptor: Mapping[str, Any], placement: Placement) -> tuple[list[str], list[str]]:
    """The placement's class and budget against the declaration ([FW] 3.8): the problems, and the warning a
    lowering leaves in the resolved configuration. A lowered agent runs in a slower class than it declares,
    or with a longer loop budget, which its class policy accepts; an offline agent has no loop budget to
    exceed."""
    operations = descriptor["operations"]
    declared, budget = operations["latencyClass"], operations["loopBudget"]
    effective = placement.latency_class
    if effective not in CLASSES:
        return [f"the placement's latency class {effective} is none of {', '.join(CLASSES)}"], []
    slower = CLASSES.index(effective) - CLASSES.index(declared)
    if slower < 0:
        return [f"the placement's latency class {effective} is faster than the declared {declared}"], []
    longer = duration_seconds(placement.budget) > duration_seconds(budget) + 1e-9
    if declared == "offline" or not (slower or longer):
        return [], []
    policy = operations.get("classPolicy")
    if policy != ACCEPT_LOWER:
        held = f"its class policy {policy}" if policy else "a descriptor without a class policy"
        return [
            f"the placement lowers the agent to {effective} with the loop budget {placement.budget}, which "
            f"{held} does not accept ([FW] 3.8)"
        ], []
    return [], [
        f"the agent is lowered to {effective} with the loop budget {placement.budget}, declared {declared} "
        f"with {budget}, as its class policy accepts ([FW] 3.8)"
    ]


def domain_reach(analytics: Mapping[str, Any], site: Site) -> list[dict[str, Any]]:
    """What the pod of an Analytics Engine reaches of the AI/ML domain, as the egress rules the site gives:
    its feature store where the engine reads a feature set, the model endpoints raised for the instance where
    it calls a model served outside the logic."""
    found = [dict(rule) for rule in site.feature_store_reach] if "featureStore" in analytics else []
    if "modelServing" in analytics:
        found += [dict(rule) for rule in site.model_serving_reach]
    return found


async def realize(host: Host, request: Request) -> Record:
    """Realizes one generation of a local agent, all or nothing: its resolved configuration, every entry open;
    RealizationFailed with the diagnosis otherwise, having removed everything it created."""
    instance, generation = request.instance, request.generation
    name, namespace = str(instance), host.site.namespace
    descriptor = request.descriptor
    problems = []
    digest = content_hash(descriptor)
    if digest != (descriptor.get("integrity") or {}).get("contentHash"):
        problems.append("the descriptor's content hash is not the one it carries")
    grant: Grant | None = None
    try:
        grant = verify_grant(
            request.grant,
            host.keys,
            request=request.admission,
            instance=name,
            generation=generation,
            descriptor=digest,
            now=host.clock(),
        )
    except GrantRefused as err:
        problems += err.reasons
    capabilities = realized(descriptor)
    configs: dict[str, dict[str, Any]] = {}
    try:
        configs = resolve(
            descriptor,
            host.catalog,
            Instance(instance, generation, request.values["scope"]),
            request.placement,
            host.site,
            endpoints=request.endpoints,
        )
    except ResolutionError as err:
        problems += err.problems
    pods, pod_problems = pods_of(descriptor, capabilities)
    flows = flows_of(descriptor)
    problems += pod_problems + tier_problems(descriptor, pods, request.placement)
    problems += flow_problems(flows, capabilities, request.placement)
    class_problems, warnings = assignment(descriptor, request.placement)
    problems += class_problems
    unrun = objects.runtime_problem(request.placement.latency_class, host.platform.runtime_images)
    if unrun is not None:
        problems.append(unrun)
    held = await generations_of(host, instance)
    problems += beside_problems(name, generation, held)
    if problems or grant is None:
        await host.reports.failed(name, generation, problems)
        raise RealizationFailed(problems, [])
    for existing in held:  # what earlier attempts left, swept first; the generation in service stays
        if (existing.get("status") or {}).get("phase") in RUNNING:
            continue
        earlier = int(existing["spec"]["generation"])
        left = await _clear(host, instance, earlier)
        if not left and earlier != generation:
            left = await _drop_instance(host, instance, earlier)
        if left:
            diagnosis = [f"{name} keeps what an earlier attempt left: {thing}" for thing in left]
            await host.reports.failed(name, generation, diagnosis)
            raise RealizationFailed(diagnosis, left)
    raised = request.operation if request.operation.get("kind") in RAISED else None
    await host.reports.progress(name, generation, "grantVerified", raised)
    record = Record.new(instance, generation, warnings)
    procedure = _Procedure(host, instance, generation, record)
    step = "instanceCreated"
    try:
        for step, run in _steps(procedure, request, grant, configs, pods, flows):
            await run()
            await host.reports.progress(name, generation, step)
        step = "realized"
        for entry in record.entries:
            entry.state = OPEN
        await procedure.save()
        await host.cluster.status(
            "AgentInstance",
            namespace,
            objects.generation_name(instance, generation),
            {
                "phase": "Gating",
                "conditions": [
                    {"type": "Realized", "status": "True", "reason": "Realized", "lastTransitionTime": now()}
                ],
            },
        )
    except Exception as err:  # whatever stops a step, everything the realization created goes
        diagnosis = [_diagnosis(step, err)]
        entries = await procedure.close_all(list(record.closing_order()))
        if entries:
            await _keep(procedure, diagnosis)
            left = described(entries)
        else:
            left = await _forget(procedure)
        await host.reports.failed(name, generation, diagnosis)
        raise RealizationFailed(diagnosis, left) from err
    await host.reports.realized(name, generation, record.to_json())
    return record


def _diagnosis(step: str, err: Exception) -> str:
    if isinstance(err, BindingFailed):
        return f"{err.code}: {err.message}"
    if isinstance(err, NotReady):
        return f"{step}: a workload was not ready in time: {err}"
    return f"{step}: {type(err).__name__}: {err}"


async def _keep(procedure: _Procedure, diagnosis: list[str]) -> None:
    """What could not be closed stays in the record, and the AgentInstance stays Failed for sweep(). Where
    even that fails, the record the cluster holds still names every entry, as each was written before what it
    names was created, and sweep() closes the ones already closed again at no cost."""
    with contextlib.suppress(Exception):
        await procedure.save()
        await procedure.host.cluster.status(
            "AgentInstance",
            procedure.namespace,
            objects.generation_name(procedure.instance, procedure.generation),
            {
                "phase": "Failed",
                "conditions": [
                    {
                        "type": "Realized",
                        "status": "False",
                        "reason": diagnosis[0].split(":", 1)[0],
                        "lastTransitionTime": now(),
                    }
                ],
            },
        )


async def _forget(procedure: _Procedure) -> list[str]:
    """Everything is closed: the record and the AgentInstance go too; what could not go, sweep() removes."""
    host = procedure.host
    try:
        await host.secrets.revoke(str(procedure.instance), procedure.generation)
        await host.cluster.delete("ConfigMap", procedure.namespace, procedure.record.id)
        await host.cluster.delete(
            "AgentInstance",
            procedure.namespace,
            objects.generation_name(procedure.instance, procedure.generation),
        )
    except Exception as err:  # sweep() removes them later
        return [f"the leases, the record {procedure.record.id} or the AgentInstance: {err}"]
    return []


def _steps(
    procedure: _Procedure,
    request: Request,
    grant: Grant,
    configs: Mapping[str, Mapping[str, Any]],
    pods: Sequence[Sequence[str]],
    flows: Sequence[Flow],
) -> list[tuple[str, Callable[[], Awaitable[None]]]]:
    host, instance, generation = procedure.host, procedure.instance, procedure.generation
    namespace, site, platform = host.site.namespace, host.site, host.platform
    descriptor = request.descriptor
    layout = layout_of(pods)
    capabilities = [c for p in pods for c in p]

    async def create_instance() -> None:
        await host.cluster.apply(
            objects.agent_instance(
                instance,
                generation,
                namespace,
                descriptor_ref=request.descriptor_ref,
                descriptor=descriptor,
                grant=request.grant,
                owner=request.owner,
                values=request.values,
                endpoints=request.endpoints,
                operation=request.operation,
            )
        )
        await host.cluster.status(
            "AgentInstance",
            namespace,
            objects.generation_name(instance, generation),
            {
                "phase": "Realizing",
                "authorityState": "admittedNotActive",
                "ceiling": grant.ceiling,
                "resolvedConfiguration": {"ref": procedure.record.id},
                "conditions": [],
            },
        )
        await procedure.save()

    async def open_topic() -> None:
        topic = agent_topic(instance)
        policy = {
            "owner": site.domain,
            "producers": [site.domain],
            "consumers": [grant.registry],
            "partitionKey": "instance",
            "delivery": "exactlyOnce",
        }

        async def act() -> None:
            await host.bus.open_topic(topic, policy)

        await procedure.open("topic", topic, {"policy": policy}, act)

    async def assign_identities() -> None:
        for pod in pods:
            for capability in pod:
                spiffe = instance.workload_identity(site.trust_domain, capability)
                selectors = [
                    f"k8s:ns:{namespace}",
                    f"k8s:sa:{objects.of_generation(instance, generation, objects.pod_name(pod))}",
                    f"k8s:container-name:{capability}-runtime",
                ]
                dns_names = [f"{objects.of_generation(instance, generation, capability)}.{namespace}.svc"]

                async def act(
                    spiffe: str = spiffe, selectors: list[str] = selectors, dns_names: list[str] = dns_names
                ) -> None:
                    await host.identities.register(spiffe, selectors, dns_names)

                await procedure.open(
                    "identity",
                    spiffe,
                    {"capability": capability, "selectors": selectors, "dnsNames": dns_names},
                    act,
                )

    reach: dict[str, list[dict[str, Any]]] = {}

    async def realize_tree() -> None:
        tree = descriptor.get("serviceTree") or {}
        for index, service in enumerate(tree.get("services") or []):
            if service.get("kind") == MODEL_ENDPOINT:
                continue  # raised by the AI/ML domain; the Analytics Engine reaches it by domain_reach
            name = service_name(instance, generation, index)

            async def act(name: str = name, service: Mapping[str, Any] = service) -> None:
                rules = await host.services.instantiate(name, service)
                pod = layout.pods.get(str(service.get("capability")))
                if pod is not None:
                    reach.setdefault(pod, []).extend(rules)

            await procedure.open("service", name, {"service": dict(service)}, act)
        rules = domain_reach(configs.get("ae", {}).get("analytics") or {}, site)
        pod = layout.pods.get("ae")
        if rules and pod is not None:
            reach.setdefault(pod, []).extend(rules)

    async def deploy() -> None:
        for pod in pods:
            await procedure.create(
                "account", objects.service_account(instance, generation, namespace, objects.pod_name(pod))
            )
        for capability in capabilities:
            await procedure.create(
                "configuration",
                objects.runtime_config(instance, generation, namespace, capability, configs[capability]),
            )
        for pod in pods:
            await procedure.create(
                "workload",
                objects.workload(
                    instance,
                    generation,
                    namespace,
                    pod,
                    descriptor=descriptor,
                    latency_class=request.placement.latency_class,
                    tier=request.placement.tiers[pod[0]],
                    platform=platform,
                ),
            )
        await procedure.create("policy", objects.baseline_policy(instance, generation, namespace, platform))
        for pod in pods:
            rules = reach.get(objects.pod_name(pod))
            if rules:
                await procedure.create(
                    "policy",
                    objects.reach_policy(instance, generation, namespace, objects.pod_name(pod), rules),
                )
        if "act" in layout.pods and "ms" in layout.pods:
            for policy in objects.call_policies(
                instance,
                generation,
                namespace,
                "read-back",
                caller_pod=layout.pods["act"],
                server_pod=layout.pods["ms"],
                port=layout.ports["ms"],
            ):
                await procedure.create("policy", policy)
        for capability in capabilities:
            await procedure.create(
                "endpoint",
                objects.endpoint(
                    instance,
                    generation,
                    namespace,
                    capability,
                    layout.pods[capability],
                    layout.ports[capability],
                ),
            )
            await procedure.create(
                "capability",
                objects.capability_resource(
                    instance,
                    generation,
                    namespace,
                    capability,
                    layout.pods[capability],
                    descriptor=descriptor,
                    latency_class=request.placement.latency_class,
                    deadline=request.placement.deadlines[capability],
                    platform=platform,
                ),
            )
        for pod in pods:
            await host.cluster.ready(
                "Deployment",
                namespace,
                objects.of_generation(instance, generation, objects.pod_name(pod)),
                host.timeouts.ready,
            )
        for capability in capabilities:
            await host.cluster.status(
                "Capability",
                namespace,
                objects.of_generation(instance, generation, capability),
                {"ready": True},
            )

    async def bind() -> None:
        for flow in flows:
            await procedure.manager.bind(flow, layout, configs, request.placement.transport[flow.id])
            await procedure.save()

    async def create_copy() -> None:
        async with host.holding:
            held = await join(host.cluster, namespace, str(instance), grant.control_scope)
            await procedure.create(
                "authorityCopy",
                objects.authority_copy(
                    instance, generation, namespace, grant, request.values["scope"], site.lease, held
                ),
            )

    return list(
        zip(
            STEPS[1:],
            [create_instance, open_topic, assign_identities, realize_tree, deploy, bind, create_copy],
            strict=True,
        )
    )


async def terminate(host: Host, instance: InstanceName, generation: int) -> Record:
    """Terminates one generation of a local agent (Section 19): its resolved configuration, empty;
    TerminationIncomplete when entries are left, each with its error, which running it again closes."""
    record = await _load(host, instance, generation)
    if record is None:
        raise TerminationIncomplete(
            [f"{instance} holds no resolved configuration {record_id(instance, generation)}"]
        )
    name = str(instance)
    procedure = _Procedure(host, instance, generation, record)
    namespace = host.site.namespace
    held = objects.generation_name(instance, generation)
    await host.cluster.status("AgentInstance", namespace, held, {"phase": "Terminating"})
    copies = Copies(host.cluster, namespace, host.keys, host.reports, host.clock)
    await copies.suspend(name, generation, "DEM-LIFECYCLE")
    unresolved = await host.transactions.settle(name, generation, host.timeouts.settle)
    controllers = [
        e
        for e in record.closing_order()
        if e.kind == "service" and e.detail["service"]["kind"] == "controllerBinding"
    ]
    left = await procedure.close_all(controllers)
    topic = record.of_kind("topic")
    left += await procedure.close_all(
        [e for e in record.closing_order() if e.kind != "topic" and e not in left]
    )
    await host.secrets.revoke(name, generation)
    beside = await records_beside(host.cluster, namespace, instance, generation)
    if not any(other.entries for other in beside):  # the last generation the agent host holds
        await host.fabric.deregister(name)
    await host.fabric.retire(name, generation)
    confirmation = {
        "instance": name,
        "generation": generation,
        "domains": {host.site.domain: "deactivated"},
        "unresolved": unresolved,
        "complete": not left,
    }
    await host.reports.terminated(name, generation, confirmation)
    if not left:
        left = await procedure.close_all(topic)
    await procedure.save()
    if left:
        raise TerminationIncomplete(described(left))
    await host.cluster.status(
        "AgentInstance", namespace, held, {"phase": "Terminated", "authorityState": "terminated"}
    )
    return record
