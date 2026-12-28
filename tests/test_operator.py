"""Work items 1.9 and 1.10 on a cluster: the agent host's side of the Kubernetes API (u6g_agenthost.kube) and
its operator (u6g_agenthost.operator), run by Kopf, against a stand-in of the API server (kube_standin).

- The cluster over the API: server-side apply, replacement at the version read (Conflict), the status
  subresource merged, and merged at the version read (Conflict), deletion, lists by label in the namespaces
  the agent host acts in, a kind the cluster does not serve, readiness, and a login renewed after 401.
- The reference agent realizes over the API object for object as against the stand-ins in memory, and its
  termination leaves its AgentInstance and its empty record.
- The operator: an AgentInstance deleted is terminated and its record goes before the deletion finishes, while
  the runtime watching its copy sees it suspended and then gone; the authority states the dashboards read
  follow the copies the operator sees, and the deleted copy leaves them; a realization the agent host stopped
  during turns Failed, is reported and swept when the operator starts; what a failed realization left is
  swept at an interval until the AgentInstance goes.
- A failed instance realized again keeps its AgentInstance; an AgentInstance being removed is not realized
  again until it is gone.
- The status of an AgentInstance follows its copy (Annex A.4): its authorityState the copy's state, and its
  phase Running and Suspended once the gate has passed, as the operator sees the copy change; a status changed
  meanwhile is read again and its change kept, and a phase another writer set meanwhile stays, Terminating
  among them ([FW] 3.4.7, over generated interleavings); a copy followed once it or its AgentInstance is gone
  changes nothing."""

import asyncio
import contextlib
import dataclasses
import json
from collections.abc import Callable, Mapping
from copy import deepcopy
from typing import Any

import kopf
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from kube_standin import KubeStandin
from test_agenthost import NAME, SITE
from test_copies import Interleaved, record
from test_realization import GEN, KEYS, NOW, PLATFORM, REQUEST, RESOURCE, World, found, world
from u6g.authority.states import LADDER, rank
from u6g.common.v1 import common_pb2
from u6g_agenthost.copies import Copies
from u6g_agenthost.kube import KubeCluster, Login, Namespaces
from u6g_agenthost.memory import Injected, MemoryTransactions
from u6g_agenthost.objects import INSTANCE
from u6g_agenthost.operator import FINALIZER, STOPPED, AgentHost, following, instance_of, run
from u6g_agenthost.ports import Conflict, NotReady
from u6g_agenthost.realization import RealizationFailed, Timeouts, realize, terminate

AGENTS = SITE.namespace
NAMESPACES = Namespaces(AGENTS, PLATFORM.stream_namespace)
OF_INSTANCE = f"{INSTANCE}={RESOURCE}"


def login_of(server: KubeStandin, logins: list[str] | None = None) -> Login:
    """Logs in to the stand-in with the token it holds at the time."""

    async def login() -> kopf.ConnectionInfo:
        if logins is not None:
            logins.append(server.token)
        return kopf.ConnectionInfo(server=server.url, token=server.token)

    return login


async def until(test: Callable[[], bool], what: str, within: float = 15.0) -> None:
    for _ in range(int(within / 0.02)):
        if test():
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"{what} did not happen within {within:g} s")


def phase(server: KubeStandin) -> str | None:
    held = server.find("AgentInstance", AGENTS, GEN)
    return None if held is None else (held.get("status") or {}).get("phase")


def authority(server: KubeStandin) -> str | None:
    held = server.find("AgentInstance", AGENTS, GEN)
    return None if held is None else (held.get("status") or {}).get("authorityState")


def finalized(server: KubeStandin) -> bool:
    found = server.find("AgentInstance", AGENTS, GEN)
    return found is not None and FINALIZER in found["metadata"].get("finalizers", [])


def emptied(w: World) -> bool:
    """Nothing of the instance is left in the stand-ins of the other systems."""
    return not w.identities.entries and not w.bus.topics and not w.services.services


# The cluster over the API


def test_the_cluster_over_the_api_applies_replaces_patches_lists_and_deletes() -> None:
    def map_of(name: str, namespace: str, data: dict[str, str]) -> dict[str, Any]:
        return {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": name, "namespace": namespace, "labels": {"part": "test"}},
            "data": data,
        }

    def topic_of(name: str, namespace: str) -> dict[str, Any]:
        return {
            "apiVersion": "kafka.strimzi.io/v1beta2",
            "kind": "KafkaTopic",
            "metadata": {"name": name, "namespace": namespace, "labels": {"part": "test"}},
            "spec": {"partitions": 1},
        }

    async def scenario() -> None:
        server = KubeStandin(strimzi=True)
        await server.start()
        logins: list[str] = []
        cluster = await KubeCluster.connect(NAMESPACES, login_of(server, logins))
        try:
            await cluster.apply(map_of("a", AGENTS, {"k": "1"}))
            read = await cluster.get("ConfigMap", AGENTS, "a")
            assert read is not None and read["kind"] == "ConfigMap" and read["data"] == {"k": "1"}
            await cluster.apply(map_of("a", AGENTS, {"k": "2"}))
            fresh = await cluster.get("ConfigMap", AGENTS, "a")
            assert fresh is not None and fresh["data"] == {"k": "2"}
            fresh["data"] = {"k": "3"}
            await cluster.replace(fresh)
            with pytest.raises(Conflict):
                await cluster.replace(read)
            assert server.find("ConfigMap", AGENTS, "a")["data"] == {"k": "3"}  # type: ignore[index]

            instance = {
                "apiVersion": "agents.unity6g.io/v1alpha1",
                "kind": "AgentInstance",
                "metadata": {"name": "i", "namespace": AGENTS},
                "spec": {"generation": 1},
                "status": {"phase": "ignored"},
            }
            await cluster.apply(instance)
            await cluster.status("AgentInstance", AGENTS, "i", {"phase": "Realizing", "ref": {"a": 1}})
            await cluster.status("AgentInstance", AGENTS, "i", {"phase": "Gating", "ref": {"b": 2}})
            await cluster.apply({**instance, "spec": {"generation": 2}})
            read_i = await cluster.get("AgentInstance", AGENTS, "i")
            assert read_i is not None and read_i["status"] == {"phase": "Gating", "ref": {"a": 1, "b": 2}}
            assert read_i["spec"] == {"generation": 2} and read_i["metadata"]["generation"] == 2
            at = read_i["metadata"]["resourceVersion"]
            await cluster.status("AgentInstance", AGENTS, "i", {"phase": "Running"}, at)
            with pytest.raises(Conflict):
                await cluster.status("AgentInstance", AGENTS, "i", {"phase": "Suspended"}, at)
            assert server.find("AgentInstance", AGENTS, "i")["status"]["phase"] == "Running"  # type: ignore[index]

            await cluster.apply(map_of("b", PLATFORM.stream_namespace, {}))
            await cluster.apply(map_of("c", "elsewhere", {}))
            await cluster.apply(topic_of("t", PLATFORM.stream_namespace))
            await cluster.apply(topic_of("u", AGENTS))
            listed = await cluster.labelled({"part": "test"})
            assert sorted((o["kind"], o["metadata"]["name"]) for o in listed) == [
                ("ConfigMap", "a"),
                ("KafkaTopic", "t"),
            ]

            await cluster.delete("ConfigMap", AGENTS, "a")
            await cluster.delete("ConfigMap", AGENTS, "a")
            assert await cluster.get("ConfigMap", AGENTS, "a") is None
            with pytest.raises(LookupError):
                await cluster.replace(fresh)
            with pytest.raises(LookupError):
                await cluster.status("AgentInstance", AGENTS, "absent", {"phase": "Gating"})

            workload = {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {"name": "ready", "namespace": AGENTS},
                "spec": {"replicas": 2},
            }
            await cluster.apply(workload)
            await cluster.ready("Deployment", AGENTS, "ready", 1.0)
            server.stuck.add("stuck")
            await cluster.apply({**workload, "metadata": {"name": "stuck", "namespace": AGENTS}})
            with pytest.raises(NotReady):
                await cluster.ready("Deployment", AGENTS, "stuck", 0.3)

            server.token = "renewed"  # noqa: S105 - the stand-in's
            assert await cluster.get("ConfigMap", PLATFORM.stream_namespace, "b") is not None
            assert logins == ["standin-token", "renewed"]
        finally:
            await cluster.close()
            await server.stop()

    asyncio.run(scenario())


def _comparable(obj: Any) -> Any:
    """What two realizations share: the objects without their times, the record read as JSON."""
    if isinstance(obj, dict):
        found = {k: _comparable(v) for k, v in obj.items() if k not in ("at", "lastTransitionTime")}
        if "record.json" in found:
            found["record.json"] = _comparable(json.loads(found["record.json"]))
        return found
    if isinstance(obj, list):
        return [_comparable(v) for v in obj]
    return obj


def _content(obj: dict[str, Any], kept_status: bool) -> dict[str, Any]:
    meta = obj["metadata"]
    found = {k: v for k, v in obj.items() if k not in ("metadata", "status", "kind", "apiVersion")}
    found["labels"], found["annotations"] = meta.get("labels"), meta.get("annotations")
    if kept_status:
        found["status"] = obj.get("status")
    return _comparable(found)  # type: ignore[no-any-return]


def test_the_reference_agent_realizes_and_terminates_over_the_api_as_in_memory() -> None:
    reference = world()
    asyncio.run(realize(reference.host, REQUEST))
    written_by_host = ("AgentInstance", "Capability", "Binding", "AuthorityCopy")
    expected = {
        (kind, ns, name): _content(o, kind in written_by_host)
        for (kind, ns, name), o in reference.cluster.objects.items()
    }

    async def scenario() -> None:
        server = KubeStandin(strimzi=True)
        await server.start()
        w = world()
        cluster = await KubeCluster.connect(NAMESPACES, login_of(server))
        host = dataclasses.replace(w.host, cluster=cluster)
        try:
            record = await realize(host, REQUEST)
            held = {
                (o["kind"], key[2], key[3]): _content(o, o["kind"] in written_by_host)
                for key, o in server.objects.items()
                if o["kind"] != "Event"
            }
            assert sorted(held) == sorted(expected)
            for key, content in expected.items():
                assert held[key] == content, key
            assert len(record.entries) == 37
            assert (await terminate(host, NAME, 4)).empty
            assert server.named(OF_INSTANCE) == [f"AgentInstance/{GEN}", f"ConfigMap/rc-{RESOURCE}-g4"]
            assert phase(server) == "Terminated" and emptied(w)
        finally:
            await cluster.close()
            await server.stop()

    asyncio.run(scenario())


# The operator


class Settling(MemoryTransactions):
    """Open transactions that settle once the test lets them."""

    def __init__(self, w: World) -> None:
        super().__init__(w.faults, [])
        self.released = asyncio.Event()

    async def settle(self, instance: str, generation: int, within: float) -> list[str]:
        await self.released.wait()
        return await super().settle(instance, generation, within)


async def operated(
    server: KubeStandin, w: World, *, ready: float = 60.0, sweep_interval: float = 0.2
) -> tuple[AgentHost, KubeCluster, Login]:
    login = login_of(server)
    cluster = await KubeCluster.connect(NAMESPACES, login)
    host = dataclasses.replace(
        w.host, cluster=cluster, timeouts=Timeouts(ready=ready, probe=5.0, settle=30.0)
    )
    copies = Copies(cluster, AGENTS, KEYS, w.reports, lambda: NOW)
    return AgentHost(host, copies, retry=0.2, sweep_interval=sweep_interval), cluster, login


@contextlib.asynccontextmanager
async def operator_of(agent_host: AgentHost, login: Login) -> Any:
    stop, ready = asyncio.Event(), asyncio.Event()
    task = asyncio.ensure_future(run(agent_host, login, stop_flag=stop, ready_flag=ready))
    try:
        await asyncio.wait_for(ready.wait(), 15)
        yield task
    finally:
        stop.set()
        await asyncio.wait_for(task, 15)


def test_the_operator_terminates_an_agent_instance_deleted_and_its_watchers_see_the_copy_suspended() -> None:
    async def scenario() -> None:
        server = KubeStandin(strimzi=True)
        await server.start()
        w = world()
        settling = Settling(w)
        agent_host, cluster, login = await operated(server, w)
        agent_host.host = dataclasses.replace(agent_host.host, transactions=settling)
        try:
            await agent_host.realize(REQUEST)
            async with operator_of(agent_host, login):
                await until(lambda: finalized(server), "the finalizer")
                seen: list[int] = []

                async def watch() -> None:
                    async for snapshot in agent_host.copies.watch(str(NAME), 4, 1):
                        seen.append(snapshot.state)

                watching = asyncio.ensure_future(watch())
                await until(lambda: seen == [common_pb2.ADMITTED_NOT_ACTIVE], "the first snapshot")
                held = (
                    agent_host.copies.held
                )  # the dashboards' authority states, as the operator sees the copies
                await until(
                    lambda: held.get((str(NAME), 4)) == "admittedNotActive", "the copy the operator saw"
                )
                await cluster.delete("AgentInstance", AGENTS, GEN)
                await until(lambda: phase(server) == "Terminating", "the termination")
                await until(
                    lambda: seen[-1:] == [common_pb2.SUSPENDED], "the suspension reaching the watcher"
                )
                settling.released.set()
                await until(lambda: server.find("AgentInstance", AGENTS, GEN) is None, "the deletion")
                await until(lambda: (str(NAME), 4) not in held, "the copy's deletion the operator saw")
                await asyncio.wait_for(watching, 10)
            assert seen == [common_pb2.ADMITTED_NOT_ACTIVE, common_pb2.SUSPENDED]
            assert server.named(OF_INSTANCE) == [] and emptied(w)
            changes = [e[3] for e in w.reports.events if e[0] == "authorityChanged"]
            assert [(c["to"], c["cause"]) for c in changes] == [("suspended", "DEM-LIFECYCLE")]
            assert [e[3]["complete"] for e in w.reports.events if e[0] == "terminated"] == [True]
        finally:
            await cluster.close()
            await server.stop()

    asyncio.run(scenario())


def test_a_realization_the_agent_host_stopped_during_is_reported_and_swept_when_it_starts() -> None:
    async def scenario() -> None:
        server = KubeStandin(strimzi=True)
        await server.start()
        w = world()
        agent_host, cluster, login = await operated(server, w)
        try:
            server.stuck.add(f"{GEN}-act")
            realizing = asyncio.ensure_future(agent_host.realize(REQUEST))
            await until(lambda: server.find("Deployment", AGENTS, f"{GEN}-act") is not None, "the pods")
            realizing.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await realizing
            assert phase(server) == "Realizing" and w.identities.entries
            server.stuck.clear()
            async with operator_of(agent_host, login):
                await until(lambda: server.find("AgentInstance", AGENTS, GEN) is None, "the sweep")
            assert server.named(OF_INSTANCE) == [] and emptied(w)
            assert (
                "failed",
                str(NAME),
                4,
                [f"{STOPPED}: the agent host stopped during the realization of generation 4"],
            ) in w.reports.events
        finally:
            await cluster.close()
            await server.stop()

    asyncio.run(scenario())


def failed_realization(server: KubeStandin, agent_host: AgentHost) -> Any:
    """Realizes with the act pod held back and the Capability resources refusing deletion: the realization
    fails and leaves its four capabilities, the AgentInstance Failed."""
    server.stuck.add(f"{GEN}-act")
    server.refuse.update(("DELETE", "Capability", f"{GEN}-{c}") for c in ("act", "de", "ae", "ms"))

    async def attempt() -> RealizationFailed:
        with pytest.raises(RealizationFailed) as raised:
            await agent_host.realize(REQUEST)
        assert [line.split(":", 1)[0] for line in raised.value.left] == [
            f"capability {GEN}-{c}" for c in ("act", "de", "ae", "ms")
        ]
        assert phase(server) == "Failed"
        server.stuck.clear()
        server.refuse.clear()
        return raised.value

    return attempt()


def test_what_a_failed_realization_left_is_swept_at_an_interval_until_the_agent_instance_goes() -> None:
    async def scenario() -> None:
        server = KubeStandin(strimzi=True)
        await server.start()
        w = world()
        agent_host, cluster, login = await operated(server, w, ready=0.3)
        try:
            await failed_realization(server, agent_host)
            async with operator_of(agent_host, login):
                await until(lambda: server.find("AgentInstance", AGENTS, GEN) is None, "the sweep")
            assert server.named(OF_INSTANCE) == [] and emptied(w)
        finally:
            await cluster.close()
            await server.stop()

    asyncio.run(scenario())


def test_a_failed_instance_realized_again_keeps_its_agent_instance() -> None:
    """The earlier attempt's entries are closed and its AgentInstance is kept: deleting it would leave Kopf's
    finalizer to sweep, at its own time, an AgentInstance the new realization has taken over."""

    async def scenario() -> None:
        server = KubeStandin(strimzi=True)
        await server.start()
        w = world()
        agent_host, cluster, _ = await operated(server, w, ready=0.3)
        try:
            await failed_realization(server, agent_host)
            before = server.find("AgentInstance", AGENTS, GEN)
            assert before is not None
            record = await agent_host.realize(REQUEST)
            after = server.find("AgentInstance", AGENTS, GEN)
            assert after is not None and after["metadata"]["uid"] == before["metadata"]["uid"]
            assert "deletionTimestamp" not in after["metadata"] and phase(server) == "Gating"
            assert after["status"]["conditions"][0]["reason"] == "Realized"
            assert len(record.entries) == 37
            assert (
                "DELETE",
                f"/apis/agents.unity6g.io/v1alpha1/namespaces/{AGENTS}/agentinstances/{GEN}",
            ) not in [(method, path.split("?")[0]) for method, path in server.requests]
        finally:
            await cluster.close()
            await server.stop()

    asyncio.run(scenario())


def test_an_agent_instance_being_removed_is_not_realized_again() -> None:
    async def scenario() -> None:
        server = KubeStandin(strimzi=True)
        await server.start()
        w = world()
        agent_host, cluster, _ = await operated(server, w, ready=0.3)
        try:
            await failed_realization(server, agent_host)
            held = server.objects[("agents.unity6g.io", "agentinstances", AGENTS, GEN)]
            held["metadata"]["finalizers"] = ["test.unity6g.io/hold"]
            await cluster.delete("AgentInstance", AGENTS, GEN)
            kept = server.named(OF_INSTANCE)
            with pytest.raises(RealizationFailed) as raised:
                await agent_host.realize(REQUEST)
            assert raised.value.diagnosis == [
                f"{NAME} is being removed, and can be realized again once its AgentInstance is gone"
            ]
            assert raised.value.left == [] and server.named(OF_INSTANCE) == kept
        finally:
            await cluster.close()
            await server.stop()

    asyncio.run(scenario())


def test_an_agent_instance_holds_the_identity_and_the_generation_its_name_derives_from() -> None:
    """The identity the DMO assigned ([FW] 9.1) and the generation, which the AgentInstance holds, name it."""
    spec = {"instance": str(NAME), "generation": 4}
    assert instance_of({"metadata": {"name": GEN}, "spec": spec}) == NAME
    for name in ("tx-1-link-assurance-0043-1-g4", f"{RESOURCE}-g5", RESOURCE):
        with pytest.raises(ValueError, match="holds generation 4 of the instance"):
            instance_of({"metadata": {"name": name}, "spec": spec})


# The status of an AgentInstance


PHASES = [
    None,
    "Pending",
    "Realizing",
    "Gating",
    "Running",
    "Suspended",
    "Terminating",
    "Terminated",
    "Failed",
]
GATES = [None, "failed", "full", "restricted", "advisory", "observationOnly"]


@settings(max_examples=400, deadline=None)
@given(
    st.sampled_from(PHASES),
    st.sampled_from([None, *LADDER]),
    st.sampled_from(GATES),
    st.sampled_from(LADDER),
)
def test_the_status_of_a_generation_follows_its_copy_once_its_gate_has_passed(
    phase_held: str | None, held: str | None, outcome: str | None, state: str
) -> None:
    """Annex A.4's status: authorityState follows the copy's state while the generation is neither Terminated
    nor Failed; the phase of a generation in service whose gate has passed is Suspended while the copy is
    suspended and Running while the copy holds authority above admittedNotActive; any other phase stays, and
    a change once applied asks for nothing more."""
    given_status = {"phase": phase_held, "authorityState": held, "gate": outcome and {"outcome": outcome}}
    status = {k: v for k, v in given_status.items() if v is not None}
    change = following({"status": status}, state)
    if phase_held in ("Terminated", "Failed"):
        assert change == {}
        return
    assert change.get("authorityState", held) == state
    assert ("authorityState" in change) == (held != state)
    expected = phase_held
    if phase_held in ("Gating", "Running", "Suspended") and outcome not in (None, "failed"):
        if state == "suspended":
            expected = "Suspended"
        elif rank(state) > rank("admittedNotActive"):
            expected = "Running"
    assert change.get("phase", phase_held) == expected
    assert ("phase" in change) == (expected != phase_held)
    assert following({"status": {**status, **change}}, state) == {}


def test_the_status_of_an_agent_instance_follows_its_copy_as_the_operator_sees_it() -> None:
    """The copy raised before the gate has passed changes the authority state alone; with the gate passed the
    generation turns Running, Suspended while its copy is suspended and Running again as a record raises it;
    its termination's Terminating then stays, the authority state suspended, until Terminated."""

    async def scenario() -> None:
        server = KubeStandin(strimzi=True)
        await server.start()
        w = world()
        settling = Settling(w)
        agent_host, cluster, login = await operated(server, w)
        agent_host.host = dataclasses.replace(agent_host.host, transactions=settling)
        copies = agent_host.copies
        try:
            await agent_host.realize(REQUEST)
            async with operator_of(agent_host, login):
                await until(lambda: finalized(server), "the finalizer")
                await copies.apply_record(await record(1, "monitoringOnly"))
                await until(lambda: authority(server) == "monitoringOnly", "the state before the gate")
                assert phase(server) == "Gating"
                gate = {"outcome": "full", "at": "2026-11-30T00:53:20Z", "evidence": "trc-0042"}
                await cluster.status("AgentInstance", AGENTS, GEN, {"gate": gate})
                await copies.apply_record(await record(2, "advisory"))
                await until(lambda: (phase(server), authority(server)) == ("Running", "advisory"), "Running")
                await copies.lower(str(NAME), 4, "suspended", "DEM-FAULT-RATE")
                await until(
                    lambda: (phase(server), authority(server)) == ("Suspended", "suspended"), "Suspended"
                )
                await copies.apply_record(await record(3, "closedLoopReduced"))
                await until(
                    lambda: (phase(server), authority(server)) == ("Running", "closedLoopReduced"),
                    "raised again",
                )
                await cluster.delete("AgentInstance", AGENTS, GEN)
                await until(
                    lambda: (phase(server), authority(server)) == ("Terminating", "suspended"),
                    "the termination",
                )
                settling.released.set()
                await until(lambda: server.find("AgentInstance", AGENTS, GEN) is None, "the deletion")
            statuses = [
                ((o.get("status") or {}).get("phase"), (o.get("status") or {}).get("authorityState"))
                for _, event, _, o in server.events
                if o["kind"] == "AgentInstance" and o["metadata"]["name"] == GEN and event != "DELETED"
            ]
            phases = [p for i, (p, _) in enumerate(statuses) if i == 0 or statuses[i - 1][0] != p]
            assert phases == [
                None,
                "Realizing",
                "Gating",
                "Running",
                "Suspended",
                "Running",
                "Terminating",
                "Terminated",
            ]
            assert statuses[-1] == ("Terminated", "terminated")
        finally:
            await cluster.close()
            await server.stop()

    asyncio.run(scenario())


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    st.lists(st.integers(min_value=0, max_value=3), max_size=40),
    st.sampled_from(["advisory", "closedLoopReduced", "closedLoopFull"]),
)
def test_fw_3_4_7_the_status_followed_while_a_termination_runs_stays_terminating(
    plan: list[int], state: str
) -> None:
    """[FW] 3.4.7: once the instance is Terminating its copy only goes down, since no record raises the copy
    of a generation Terminating. The status follower, at any interleaving with a termination, leaves the
    phase Terminating once the termination has set it, and the authority state follows the suspended copy."""
    w = world()
    asyncio.run(realize(w.host, REQUEST))
    w.faults.always.add("settle")
    cluster = Interleaved(w.cluster, plan)
    host = dataclasses.replace(w.host, cluster=cluster)
    copies = Copies(w.cluster, SITE.namespace, KEYS, w.reports, lambda: NOW)
    agent_host = AgentHost(host, copies, retry=0.2, sweep_interval=0.2)
    gate = {"outcome": "full", "at": "2026-11-30T00:53:20Z", "evidence": "trc-0042"}
    asyncio.run(w.cluster.status("AgentInstance", SITE.namespace, GEN, {"gate": gate}))
    asyncio.run(copies.apply_record(asyncio.run(record(1, state))))
    body = found(w, "AuthorityCopy", GEN)

    async def run_both() -> tuple[object, object]:
        return await asyncio.gather(
            agent_host.followed(body), terminate(host, NAME, 4), return_exceptions=True
        )

    followed, terminated = asyncio.run(run_both())
    assert followed is None and isinstance(terminated, Injected), (followed, terminated)
    assert found(w, "AgentInstance", GEN)["status"]["phase"] == "Terminating"
    asyncio.run(agent_host.followed(found(w, "AuthorityCopy", GEN)))
    status = found(w, "AgentInstance", GEN)["status"]
    assert (status["phase"], status["authorityState"]) == ("Terminating", "suspended")


class StatusMeanwhile:
    """The cluster of a world where another writer changes the AgentInstance's status once, between the
    follower's read of it and the write that follows."""

    def __init__(self, cluster: Any, change: dict[str, Any]) -> None:
        self.cluster = cluster
        self.change: dict[str, Any] | None = change

    def __getattr__(self, name: str) -> Any:
        return getattr(self.cluster, name)

    async def status(
        self, kind: str, namespace: str, name: str, status: Mapping[str, Any], at: str | None = None
    ) -> None:
        if self.change is not None:
            change, self.change = self.change, None
            await self.cluster.status(kind, namespace, name, change)
        await self.cluster.status(kind, namespace, name, status, at)


@pytest.mark.parametrize(
    ("meanwhile", "expected"),
    [
        ({"conditions": [{"type": "BindingsHealthy", "status": "True"}]}, "Running"),
        ({"phase": "Terminating"}, "Terminating"),
    ],
)
def test_a_status_changed_meanwhile_is_read_again_and_its_change_kept(
    meanwhile: dict[str, Any], expected: str
) -> None:
    w = world()
    asyncio.run(realize(w.host, REQUEST))
    copies = Copies(w.cluster, SITE.namespace, KEYS, w.reports, lambda: NOW)
    gate = {"outcome": "full", "at": "2026-11-30T00:53:20Z", "evidence": "trc-0042"}
    asyncio.run(w.cluster.status("AgentInstance", SITE.namespace, GEN, {"gate": gate}))
    asyncio.run(copies.apply_record(asyncio.run(record(1, "advisory"))))
    host = dataclasses.replace(w.host, cluster=StatusMeanwhile(w.cluster, meanwhile))
    agent_host = AgentHost(host, copies, retry=0.2, sweep_interval=0.2)
    asyncio.run(agent_host.followed(found(w, "AuthorityCopy", GEN)))
    status = found(w, "AgentInstance", GEN)["status"]
    assert (status["phase"], status["authorityState"]) == (expected, "advisory")
    assert all(status[k] == v for k, v in meanwhile.items() if k != "phase")


@pytest.mark.parametrize("gone", ["AuthorityCopy", "AgentInstance"])
def test_a_copy_followed_once_its_copy_or_its_agent_instance_is_gone_changes_nothing(gone: str) -> None:
    w = world()
    asyncio.run(realize(w.host, REQUEST))
    copies = Copies(w.cluster, SITE.namespace, KEYS, w.reports, lambda: NOW)
    asyncio.run(copies.apply_record(asyncio.run(record(1, "advisory"))))
    body = found(w, "AuthorityCopy", GEN)
    asyncio.run(w.cluster.delete(gone, SITE.namespace, GEN))
    before = deepcopy(w.cluster.objects)
    agent_host = AgentHost(w.host, copies, retry=0.2, sweep_interval=0.2)
    asyncio.run(agent_host.followed(body))
    asyncio.run(agent_host.followed({"spec": {"instance": "not an instance", "generation": 4}}))
    asyncio.run(agent_host.followed({"spec": {}}))
    assert w.cluster.objects == before
