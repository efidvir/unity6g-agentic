"""The agent host's operator (specification Section 15): Kopf over the API group agents.unity6g.io, in the
agents' namespace.

AgentHost holds the domain's systems (u6g_agenthost.realization.Host), the enforced copies it serves
(u6g_agenthost.copies.Copies) and a lock for each instance, under which every procedure of the instance runs:
its realization, its termination and what the handlers do. The handlers:

- An AgentInstance being deleted: its realized generation is terminated (Section 19), and what anything else
  left is swept; the record then goes, and Kopf lets the deletion finish. Where something could not be
  closed, the deletion waits and the handler runs again.
- An AgentInstance the operator finds, as it starts or as the AgentInstance appears: once no procedure of
  the instance runs in the agent host, a realization that stopped with the agent host turns Failed and is
  reported so, and what it created is swept (all or nothing, [FW] 3.5.20); a termination that stopped runs
  again ([FW] 3.5.1).
- An AgentInstance Failed: what its realization could not close is swept at an interval, and once nothing is
  left the AgentInstance goes.
- Every change of an AuthorityCopy, whoever made it: the runtimes watching the copy read it again, and the
  status of its generation's AgentInstance follows the copy as it then stands (following): its authorityState
  the copy's state, and, once the gate has passed, its phase Running while the copy holds authority and
  Suspended while it is suspended. The status is written at the resource version read, so that a phase another
  writer set meanwhile, Terminating among them, stays.
- Every change of a Binding, whoever made it: the runtimes watching their bindings read them again
  (u6g_agenthost.realized).
- A Hold the operator finds, as it starts or as the Hold appears: its entry is withdrawn from every copy whose
  control scope holds its object, unless it was released (u6g_agenthost.holds); a Hold being deleted is
  released, each copy restored where no other standing hold withdraws the entry.
- Every change of a Hold, whoever made it: the holds board's gauges follow the standing holds
  (u6g_agenthost.holds.instrument).

Kopf keeps its state in annotations under agents.unity6g.io and its finalizer agents.unity6g.io/agent-host,
and writes no status: the status of each resource is the agent host's alone. One process of the operator runs
in the namespace (standalone)."""

import asyncio
import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import kopf
from u6g.authority.states import rank
from u6g.names import InstanceName

from u6g_agenthost import realization
from u6g_agenthost.copies import Copies
from u6g_agenthost.holds import HoldRefused, Holds, standing
from u6g_agenthost.kube import Login
from u6g_agenthost.objects import generation_name
from u6g_agenthost.ports import Conflict
from u6g_agenthost.realization import IN_SERVICE, Host, Request, TerminationIncomplete, sweep, terminate
from u6g_agenthost.realized import Realized
from u6g_agenthost.record import Record, record_id

GROUP = "agents.unity6g.io"
VERSION = "v1alpha1"
FINALIZER = f"{GROUP}/agent-host"
REALIZED = ("Gating", "Running", "Suspended", "Terminating")
"""The phases of an instance whose generation is realized and not yet terminated."""
STOPPED = "agentHostStopped"
"""The reason of a realization the agent host stopped during."""
ATTEMPTS = 8
"""How often the status of an AgentInstance is read again where it changed while it was followed."""

logger = logging.getLogger(__name__)


def instance_of(body: Mapping[str, Any]) -> InstanceName:
    """The instance an AgentInstance holds a generation of: the identity the DMO assigned it ([FW] 9.1),
    which with the generation must be what its name derives from."""
    instance = InstanceName.parse(str(body["spec"]["instance"]))
    if generation_name(instance, int(body["spec"]["generation"])) != body["metadata"]["name"]:
        raise ValueError(
            f"the AgentInstance {body['metadata']['name']} holds generation {body['spec']['generation']} of "
            f"the instance {instance}"
        )
    return instance


def phase_of(body: Mapping[str, Any]) -> str | None:
    found = (body.get("status") or {}).get("phase")
    return str(found) if found is not None else None


def following(current: Mapping[str, Any], state: str) -> dict[str, Any]:
    """The change of an AgentInstance's status that its generation's enforced copy, at the state given, asks
    for (Annex A.4): its authorityState the copy's state; and, in service with its gate passed, its phase
    Suspended while the copy is suspended and Running while the copy holds authority above
    admittedNotActive. A generation Terminated or Failed keeps its status; one Pending, Realizing or
    Terminating, or one whose gate has not passed, keeps its phase, which its realization, its gate and its
    termination set. Nothing where nothing changes."""
    status = current.get("status") or {}
    phase = status.get("phase")
    if phase in ("Terminated", "Failed"):
        return {}
    change: dict[str, Any] = {}
    if status.get("authorityState") != state:
        change["authorityState"] = state
    passed = (status.get("gate") or {}).get("outcome") not in (None, "failed")
    if phase in IN_SERVICE and passed:
        if state == "suspended":
            change["phase"] = "Suspended"
        elif rank(state) > rank("admittedNotActive"):
            change["phase"] = "Running"
        if change.get("phase") == phase:
            del change["phase"]
    return change


@dataclass
class AgentHost:
    """The agent host of one domain: its systems, the copies it serves, and the time it lets pass before a
    handler that left something runs again (retry) and between two sweeps of a Failed instance
    (sweep_interval), in seconds."""

    host: Host
    copies: Copies
    retry: float
    sweep_interval: float
    locks: dict[str, asyncio.Lock] = field(default_factory=dict)
    holds: Holds = field(init=False)
    realized: Realized = field(init=False)

    def __post_init__(self) -> None:
        host = self.host
        self.holds = Holds(host.cluster, self.copies, host.site.namespace, host.clock, host.holding)
        self.realized = Realized(host.cluster, host.site.namespace, host.site.trust_domain)

    @property
    def namespace(self) -> str:
        return self.host.site.namespace

    def lock(self, instance: InstanceName) -> asyncio.Lock:
        return self.locks.setdefault(str(instance), asyncio.Lock())

    async def realize(self, request: Request) -> Record:
        """Realizes a generation of a local agent (u6g_agenthost.realization.realize) under its lock."""
        async with self.lock(request.instance):
            return await realization.realize(self.host, request)

    async def terminate(self, instance: InstanceName, generation: int) -> Record:
        """Terminates a generation of a local agent (u6g_agenthost.realization.terminate) under its lock."""
        async with self.lock(instance):
            return await terminate(self.host, instance, generation)

    async def _current(self, instance: InstanceName, generation: int) -> dict[str, Any] | None:
        return await self.host.cluster.get(
            "AgentInstance", self.namespace, generation_name(instance, generation)
        )

    async def removed(self, body: Mapping[str, Any]) -> None:
        """An AgentInstance being deleted: a realized generation is terminated, and the record goes with it;
        of anything else, what a realization left is swept. kopf.TemporaryError where something is left."""
        instance = instance_of(body)
        async with self.lock(instance):
            current = await self._current(instance, int(body["spec"]["generation"])) or dict(body)
            phase, generation = phase_of(current), int(current["spec"]["generation"])
            if phase in REALIZED:
                try:
                    await terminate(self.host, instance, generation)
                except TerminationIncomplete as err:
                    raise kopf.TemporaryError(
                        f"the termination of {instance} left {err}", delay=self.retry
                    ) from err
            if phase in (*REALIZED, "Terminated"):
                await self.host.cluster.delete("ConfigMap", self.namespace, record_id(instance, generation))
                return
            left = await sweep(self.host, instance, generation)
            if left:
                raise kopf.TemporaryError(f"{instance} left {'; '.join(left)}", delay=self.retry)

    async def found(self, body: Mapping[str, Any]) -> None:
        """An AgentInstance the operator finds: under the instance's lock, so once no procedure of the
        instance runs here, a realization still Realizing stopped with the agent host: it turns Failed, is
        reported, and what it created is swept; a termination still Terminating stopped, and runs again."""
        instance = instance_of(body)
        async with self.lock(instance):
            current = await self._current(instance, int(body["spec"]["generation"]))
            if current is None or current["metadata"].get("deletionTimestamp"):
                return
            phase, generation = phase_of(current), int(current["spec"]["generation"])
            if phase == "Terminating":
                try:
                    await terminate(self.host, instance, generation)
                except TerminationIncomplete as err:
                    raise kopf.TemporaryError(
                        f"the termination of {instance} left {err}", delay=self.retry
                    ) from err
            elif phase in (None, "Realizing"):
                diagnosis = [
                    f"{STOPPED}: the agent host stopped during the realization of generation {generation}"
                ]
                await self.host.cluster.status(
                    "AgentInstance",
                    self.namespace,
                    generation_name(instance, generation),
                    {
                        "phase": "Failed",
                        "conditions": [
                            {
                                "type": "Realized",
                                "status": "False",
                                "reason": STOPPED,
                                "lastTransitionTime": realization.now(),
                            }
                        ],
                    },
                )
                await self.host.reports.failed(str(instance), generation, diagnosis)
                left = await sweep(self.host, instance, generation)
                if left:
                    logger.warning("%s left %s; it is swept again", instance, "; ".join(left))

    async def followed(self, body: Mapping[str, Any]) -> None:
        """An AuthorityCopy changed: the status of its generation's AgentInstance follows the copy as both
        stand now (following), written at the resource version read and read again where it changed
        meanwhile, so that a phase another writer set, Terminating among them, stays. A copy that holds no
        instance's generation, or whose AgentInstance is gone, changes nothing."""
        spec = body.get("spec") or {}
        instance, generation = spec.get("instance"), spec.get("generation")
        if not isinstance(instance, str) or not isinstance(generation, int):
            return
        try:
            name = generation_name(InstanceName.parse(instance), generation)
        except ValueError:
            return
        cluster = self.host.cluster
        for _ in range(ATTEMPTS):
            copy = await cluster.get("AuthorityCopy", self.namespace, name)
            current = await cluster.get("AgentInstance", self.namespace, name)
            if copy is None or current is None:
                return
            change = following(current, str(copy["spec"]["state"]))
            if not change:
                return
            try:
                await cluster.status(
                    "AgentInstance", self.namespace, name, change, current["metadata"]["resourceVersion"]
                )
            except Conflict:
                continue
            except LookupError:
                return
            return
        logger.warning(
            "the status of %s changed meanwhile, %d times; it follows its copy's next change", name, ATTEMPTS
        )

    async def swept(self, body: Mapping[str, Any]) -> None:
        """A Failed AgentInstance: what its realization left is swept, and once nothing is left the
        AgentInstance goes."""
        instance = instance_of(body)
        async with self.lock(instance):
            current = await self._current(instance, int(body["spec"]["generation"]))
            if (
                current is None
                or phase_of(current) != "Failed"
                or current["metadata"].get("deletionTimestamp")
            ):
                return
            left = await sweep(self.host, instance, int(current["spec"]["generation"]))
            if left:
                logger.warning("%s left %s; it is swept again", instance, "; ".join(left))


async def held(agent_host: AgentHost, body: Mapping[str, Any]) -> None:
    """A Hold found: applied where it stands; one that does not hold its form is logged with every problem
    and left."""
    if not standing(body):
        return
    try:
        await agent_host.holds.apply(body)
    except HoldRefused as refused:
        logger.warning("the hold %s is not applied: %s", body["metadata"]["name"], refused)


def registry_of(agent_host: AgentHost, login: Login) -> kopf.OperatorRegistry:
    """The operator's handlers, Kopf logging in with the agent host's own login."""
    registry = kopf.OperatorRegistry()

    @kopf.on.login(registry=registry)
    async def logged_in(**_: Any) -> kopf.ConnectionInfo:
        return await login()

    @kopf.on.delete(GROUP, VERSION, "agentinstances", registry=registry, backoff=agent_host.retry)
    async def removed(body: kopf.Body, **_: Any) -> None:
        await agent_host.removed(body)

    @kopf.on.resume(GROUP, VERSION, "agentinstances", id="found", registry=registry, backoff=agent_host.retry)
    @kopf.on.create(
        GROUP, VERSION, "agentinstances", id="appeared", registry=registry, backoff=agent_host.retry
    )
    async def found(body: kopf.Body, **_: Any) -> None:
        await agent_host.found(body)

    def failed(status: kopf.Status, **_: Any) -> bool:
        return status.get("phase") == "Failed"

    @kopf.timer(
        GROUP,
        VERSION,
        "agentinstances",
        registry=registry,
        interval=agent_host.sweep_interval,
        when=failed,
    )
    async def swept(body: kopf.Body, **_: Any) -> None:
        await agent_host.swept(body)

    @kopf.on.event(GROUP, VERSION, "authoritycopies", registry=registry)
    async def copy_changed(event: kopf.RawEvent, **_: Any) -> None:
        agent_host.copies.seen(event)
        await agent_host.copies.notify()
        if event.get("type") != "DELETED":
            await agent_host.followed(event.get("object") or {})

    @kopf.on.event(GROUP, VERSION, "bindings", registry=registry)
    async def binding_changed(**_: Any) -> None:
        await agent_host.realized.notify()

    @kopf.on.event(GROUP, VERSION, "holds", registry=registry)
    async def hold_changed(event: kopf.RawEvent, **_: Any) -> None:
        agent_host.holds.seen(event)

    @kopf.on.resume(GROUP, VERSION, "holds", id="held", registry=registry, backoff=agent_host.retry)
    @kopf.on.create(GROUP, VERSION, "holds", id="placed", registry=registry, backoff=agent_host.retry)
    async def hold_found(body: kopf.Body, **_: Any) -> None:
        await held(agent_host, body)

    @kopf.on.delete(GROUP, VERSION, "holds", registry=registry, backoff=agent_host.retry)
    async def hold_removed(body: kopf.Body, **_: Any) -> None:
        await agent_host.holds.release(body, "the Hold's deletion")

    return registry


def settings_of() -> kopf.OperatorSettings:
    """Kopf's state in annotations under the group, its finalizer named for the agent host, and no scanning
    of the cluster's other resources and namespaces."""
    settings = kopf.OperatorSettings()
    settings.persistence.finalizer = FINALIZER
    settings.persistence.progress_storage = kopf.AnnotationsProgressStorage(prefix=GROUP)
    settings.persistence.diffbase_storage = kopf.AnnotationsDiffBaseStorage(prefix=GROUP)
    settings.scanning.disabled = True
    return settings


async def run(
    agent_host: AgentHost,
    login: Login,
    *,
    stop_flag: asyncio.Event,
    ready_flag: asyncio.Event | None = None,
    liveness: str | None = None,
) -> None:
    """Runs the operator in the agents' namespace until the stop flag is set, answering the liveness probe on
    the URL given."""
    await kopf.operator(
        registry=registry_of(agent_host, login),
        settings=settings_of(),
        namespaces=[agent_host.namespace],
        standalone=True,
        stop_flag=stop_flag,
        ready_flag=ready_flag,
        liveness_endpoint=liveness,
    )
