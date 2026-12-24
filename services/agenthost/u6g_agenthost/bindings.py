"""The binding manager (specification Section 14.3; [FW] 8.1.2). Agents open no topic or binding themselves:
for each declared flow the agent host

1. selects the first kind the descriptor permits whose achievable rate, freshness, delivery and latency meet
   the flow's demands, by the platform's own measurements (BND-NO-KIND when none does);
2. opens what the kind needs: nothing beyond the pod's shared volume for a local binding, the network policies
   between the two runtimes for a direct one, the generation's stream u6g.flow.<resource name>.g<generation>.
   <flow> with its access lists for one over the Data Continuum;
3. checks schema compatibility between the producer's version and the consumer's pinned range (BND-SCHEMA);
4. probes with an authenticated message that must arrive, validate and meet the latency demand (BND-PROBE),
   sent by the runtime at the binding's calling end over the realization of its version
   (u6g_agenthost.links);
5. records the binding in the resolved configuration with its measured status.

What a binding's kind realized goes into its Binding resource before the probe, with a version above every
other binding's of the instance, and reaches the runtimes at its ends on WatchBindings
(u6g_agenthost.realized), so that they open it for the probe to arrive.

At termination each binding closes and leaves the record; one that cannot close stays with its error
(BND-CLOSE) and is closed by a later attempt. The runtimes of every generation of an instance share each
capability's workload identity, so the capability's user on the stream layer holds what the open bindings of
every generation of the instance need, each generation's from its own record."""

import json
import re
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from u6g.names import InstanceName
from u6g.runtime.config import duration_seconds

from u6g_agenthost import objects
from u6g_agenthost.configuration import Site, binding_name
from u6g_agenthost.objects import Platform
from u6g_agenthost.ports import Cluster, Links, Probe, ProbeFailed
from u6g_agenthost.record import OPEN, Entry, Record, record_id

PERMITTED = {"localRuntime": "local", "direct": "direct", "dataContinuum": "dataContinuum"}
"""The descriptor's names of the kinds of binding, and the Binding resource's (Annex A.4)."""
_RATE = re.compile(r"^(?P<count>[0-9]+(?:\.[0-9]+)?)/(?P<unit>s|min|h)$")
_PER = {"s": 1.0, "min": 60.0, "h": 3600.0}
_VERSION = re.compile(r"^(?P<major>0|[1-9][0-9]*)\.(?P<minor>0|[1-9][0-9]*)\.(?P<patch>0|[1-9][0-9]*)$")
_RANGE = re.compile(r"^>=(?P<major>[0-9]+)\.(?P<minor>[0-9]+) <(?P<next>[0-9]+)$")


class BindingFailed(Exception):
    """A flow the binding manager cannot bind, with the reason code of Annex C and the diagnosis."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class Flow:
    """A declared flow (descriptor interfaces.flows) and its demands."""

    id: str
    kind: str
    producer: str
    consumer: str
    permitted: tuple[str, ...]
    rate: str | None
    freshness: str | None
    delivery: str
    publish_on: str | None

    @classmethod
    def of(cls, declared: Mapping[str, Any]) -> "Flow":
        return cls(
            id=declared["id"],
            kind=declared["kind"],
            producer=declared["from"],
            consumer=declared["to"],
            permitted=tuple(declared["permitted"]),
            rate=declared.get("maxRate"),
            freshness=declared.get("freshness"),
            delivery=declared["delivery"],
            publish_on=declared.get("publishOn"),
        )


def flows_of(descriptor: Mapping[str, Any]) -> list[Flow]:
    return [Flow.of(f) for f in (descriptor.get("interfaces") or {}).get("flows") or []]


def per_second(rate: str) -> float:
    """A rate as the descriptor writes it, <count>/<s|min|h>, in messages a second."""
    match = _RATE.match(rate)
    if match is None:
        raise ValueError(f"not a rate: {rate!r}")
    return float(match["count"]) / _PER[match["unit"]]


def accepts_of(version: str) -> str:
    """The range a consumer pinned at a version accepts: the later versions of the same major version, which a
    compatible change leaves readable ([FW] 8.6)."""
    match = _VERSION.match(version)
    if match is None:
        raise ValueError(f"not a version: {version!r}")
    major = int(match["major"])
    return f">={major}.{match['minor']} <{major + 1}"


def compatible(version: str, accepts: str) -> bool:
    """Whether the producer's version lies in the consumer's range."""
    found, bounds = _VERSION.match(version), _RANGE.match(accepts)
    if found is None or bounds is None:
        return False
    major, minor = int(found["major"]), int(found["minor"])
    low = (int(bounds["major"]), int(bounds["minor"]))
    return (major, minor) >= low and major < int(bounds["next"])


@dataclass(frozen=True)
class Layout:
    """Where the capabilities run: each one's pod, and the port its runtime serves on inside it."""

    pods: Mapping[str, str]
    ports: Mapping[str, int]


def select(flow: Flow, layout: Layout, links: Links, latency: float) -> tuple[str | None, list[str]]:
    """The first kind the descriptor permits that meets the flow's demands, and why each earlier one fell
    short."""
    reasons = []
    for permitted in flow.permitted:
        kind = PERMITTED.get(permitted)
        if kind is None:
            reasons.append(f"{permitted} is not a kind of binding")
            continue
        if kind == "local" and layout.pods[flow.producer] != layout.pods[flow.consumer]:
            reasons.append(f"local: {flow.producer} and {flow.consumer} run in different pods")
            continue
        achievable = links.achievable(kind)
        if achievable is None:
            reasons.append(f"{kind}: the site offers no such binding")
            continue
        unmet = []
        if flow.rate is not None and achievable.rate < per_second(flow.rate):
            unmet.append(f"rate {achievable.rate:g}/s below {flow.rate}")
        if achievable.latency_p99 > latency:
            unmet.append(f"latency {achievable.latency_p99:g} s beyond {latency:g} s")
        if flow.freshness is not None and achievable.latency_p99 > duration_seconds(flow.freshness):
            unmet.append(f"latency {achievable.latency_p99:g} s beyond the freshness {flow.freshness}")
        if flow.delivery not in achievable.deliveries:
            unmet.append(f"no {flow.delivery} delivery")
        if unmet:
            reasons.append(f"{kind}: " + ", ".join(unmet))
            continue
        return kind, reasons
    return None, reasons


def serving(flow: Flow) -> tuple[str, str]:
    """Which runtime of a direct binding serves the flow and which calls (Section 14.2): observations,
    insights and feedback are server streams of the producer's runtime, which the consumer's subscribes to;
    intents are unary calls of the producer's runtime to the consumer's."""
    if flow.kind == "intent":
        return flow.consumer, flow.producer
    return flow.producer, flow.consumer


def stream_of(instance: InstanceName, generation: int, flow: str) -> str:
    """The stream of a flow of one generation on the domain's stream layer (Section 14.4)."""
    return f"u6g.flow.{instance.resource_name}.g{generation}.{flow}"


def group_of(instance: InstanceName, generation: int, capability: str) -> str:
    """The group a generation's runtime of the capability reads its streams in, as the runtime names it
    (u6g.binding.flows)."""
    return objects.of_generation(instance, generation, capability)


def outcomes_of(domain: str) -> str:
    """The domain's stream of execution envelopes, keyed by instance (Section 14.4)."""
    return f"u6g.outcomes.{domain}"


def _acl(kind: str, name: str, operations: Sequence[str]) -> dict[str, Any]:
    return {
        "resource": {"type": kind, "name": name, "patternType": "literal"},
        "operations": list(operations),
        "host": "*",
    }


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _seconds(value: float) -> str:
    return f"PT{value:.6f}".rstrip("0").rstrip(".") + "S"


@dataclass
class Manager:
    """The binding manager of one realization or termination."""

    instance: InstanceName
    generation: int
    site: Site
    platform: Platform
    cluster: Cluster
    links: Links
    record: Record
    save: Callable[[], Awaitable[None]]
    probe_within: float

    async def bind(
        self,
        flow: Flow,
        layout: Layout,
        configs: Mapping[str, Mapping[str, Any]],
        latency: str,
    ) -> Entry:
        """Binds one flow, recording it in the resolved configuration before it opens anything."""
        name = binding_name(self.instance, flow.producer, flow.consumer)
        kind, reasons = select(flow, layout, self.links, duration_seconds(latency))
        if kind is None:
            raise BindingFailed(
                "BND-NO-KIND", f"no kind the descriptor permits meets flow {flow.id}: " + "; ".join(reasons)
            )
        schema = next((i["schema"] for i in configs[flow.consumer]["inputs"] if i["binding"] == name), None)
        if schema is None:
            raise BindingFailed("BND-SCHEMA", f"{flow.consumer} takes no input over {name}")
        subject, _, version = schema.partition("@")
        demands = {"latencyP99": latency}
        if flow.rate is not None:
            demands["rate"] = flow.rate
        if flow.freshness is not None:
            demands["freshness"] = flow.freshness
        resource = objects.binding_resource(
            self.instance,
            self.generation,
            self.site.namespace,
            flow=flow.id,
            binding=name,
            kind=kind,
            producer={"capability": flow.producer},
            consumer={"capability": flow.consumer},
            schema={"subject": subject, "version": version, "accepts": accepts_of(version)},
            delivery=flow.delivery,
            demands=demands,
        )
        opened: list[dict[str, Any]] = [resource]
        acls: list[dict[str, Any]] = []
        realized: dict[str, Any] = {}
        pods = (layout.pods[flow.producer], layout.pods[flow.consumer])
        if kind == "local":
            realized["endpoint"] = f"unix://{objects.FLOWS}/{name}.sock"
        elif kind == "direct":
            server, caller = serving(flow)
            service = objects.of_generation(self.instance, self.generation, server)
            realized["endpoint"] = f"{service}.{self.site.namespace}.svc:{objects.RUNTIME_PORT}"
            opened += objects.call_policies(
                self.instance,
                self.generation,
                self.site.namespace,
                flow.id,
                caller_pod=layout.pods[caller],
                server_pod=layout.pods[server],
                port=layout.ports[server],
            )
        else:
            topic = stream_of(self.instance, self.generation, flow.id)
            realized["stream"] = topic
            opened.append(objects.kafka_topic(self.instance, self.generation, flow.id, topic, self.platform))
            opened.append(
                objects.stream_policy(
                    self.instance, self.generation, self.site.namespace, flow.id, pods, self.platform
                )
            )
            group = group_of(self.instance, self.generation, flow.consumer)
            acls.append({"capability": flow.producer, "acl": _acl("topic", topic, ["Write", "Describe"])})
            acls.append({"capability": flow.consumer, "acl": _acl("topic", topic, ["Read", "Describe"])})
            acls.append({"capability": flow.consumer, "acl": _acl("group", group, ["Read"])})
        if flow.publish_on == "dataContinuum":
            outcomes = outcomes_of(self.site.domain)
            acls.append({"capability": flow.producer, "acl": _acl("topic", outcomes, ["Write", "Describe"])})
            if kind != "dataContinuum":
                opened.append(
                    objects.stream_policy(
                        self.instance, self.generation, self.site.namespace, flow.id, [pods[0]], self.platform
                    )
                )
        entry = self.record.opening(
            "binding",
            resource["metadata"]["name"],
            {
                "flow": flow.id,
                "binding": name,
                "kind": kind,
                "objects": [[o["kind"], o["metadata"]["namespace"], o["metadata"]["name"]] for o in opened],
                "acls": acls,
            },
        )
        await self.save()
        for obj in opened:
            await self.cluster.apply(obj)
        await self.stream_users()
        numbered = await self.next_version()
        await self.cluster.status(
            "Binding",
            self.site.namespace,
            resource["metadata"]["name"],
            {"state": "Checking", "realized": realized, "version": numbered},
        )
        if not compatible(version, accepts_of(version)):
            raise BindingFailed("BND-SCHEMA", f"{subject}@{version} lies outside {accepts_of(version)}")
        await self.cluster.status(
            "Binding", self.site.namespace, resource["metadata"]["name"], {"state": "Probing"}
        )
        probe = Probe(
            instance=self.instance,
            generation=self.generation,
            binding=name,
            resource=resource["metadata"]["name"],
            kind=kind,
            caller=serving(flow)[1],
            version=numbered,
            sender=flow.producer if kind == "dataContinuum" else None,
        )
        try:
            measured = await self.links.probe(probe, self.probe_within)
        except ProbeFailed as err:
            raise BindingFailed("BND-PROBE", f"the probe of flow {flow.id} over {kind}: {err}") from err
        if measured > duration_seconds(latency):
            raise BindingFailed(
                "BND-PROBE", f"the probe of flow {flow.id} took {measured:g} s, beyond its demand {latency}"
            )
        status = {
            "state": "Recorded",
            "realized": realized,
            "measured": {"latencyP99": _seconds(measured), "at": _now()},
        }
        await self.cluster.status("Binding", self.site.namespace, resource["metadata"]["name"], status)
        entry.detail["realized"] = realized
        entry.detail["measured"] = status["measured"]
        entry.state = OPEN
        return entry

    async def next_version(self) -> int:
        """The version of a binding's realization: above every other binding's of the instance, whatever their
        generation."""
        held = [
            int((found.get("status") or {}).get("version") or 0)
            for found in await self.cluster.listed("Binding", self.site.namespace)
            if (found["metadata"].get("labels") or {}).get(objects.INSTANCE) == self.instance.resource_name
        ]
        return max(held, default=0) + 1

    async def close(self, entry: Entry) -> None:
        """Closes one binding: its Binding resource, what its kind opened, and its part of the access
        lists. Raises whatever stops it; the caller keeps the entry with its error."""
        for kind, namespace, name in reversed(entry.detail["objects"]):
            await self.cluster.delete(kind, namespace, name)
        await self.stream_users(leaving=entry)

    async def stream_users(self, leaving: Entry | None = None) -> None:
        """The access lists of the capabilities on the stream layer: each capability's user holds what the
        bindings of this record need, and those of the records of the instance's other generations, and a
        capability that needs nothing has none."""
        own = [e for e in self.record.of_kind("binding") if e is not leaving]
        needed: dict[str, list[dict[str, Any]]] = {}
        for entry in [*own, *await self.bindings_beside()]:
            for grant in entry.detail["acls"]:
                needed.setdefault(grant["capability"], [])
                if grant["acl"] not in needed[grant["capability"]]:
                    needed[grant["capability"]].append(grant["acl"])
        for capability in sorted({c for e in self.record.of_kind("binding") for c in _capabilities(e)}):
            name = objects.name_of(self.instance, capability)
            if needed.get(capability):
                await self.cluster.apply(
                    objects.kafka_user(
                        self.instance,
                        capability,
                        self.instance.workload_identity(self.site.trust_domain, capability),
                        needed[capability],
                        self.platform,
                    )
                )
            else:
                await self.cluster.delete("KafkaUser", self.platform.stream_namespace, name)

    async def bindings_beside(self) -> list[Entry]:
        """The binding entries of the records of the instance's other generations, as the cluster holds
        them."""
        beside = await records_beside(self.cluster, self.site.namespace, self.instance, self.generation)
        return [entry for record in beside for entry in record.of_kind("binding")]


async def records_beside(
    cluster: Cluster, namespace: str, instance: InstanceName, generation: int
) -> list[Record]:
    """The records of the instance's other generations, as the cluster holds them: what each of them still
    holds of what the generations of an instance share, its topic on the bus and its access lists on the
    stream layer ([FW] 9.6.1)."""
    found: list[Record] = []
    for held in await cluster.listed("ConfigMap", namespace):
        held_labels = held["metadata"].get("labels") or {}
        other = held_labels.get(objects.GENERATION)
        if held_labels.get(objects.INSTANCE) != instance.resource_name or other is None:
            continue
        if int(other) == generation or held["metadata"]["name"] != record_id(instance, int(other)):
            continue
        found.append(Record.from_json(json.loads(held["data"]["record.json"])))
    return found


def _capabilities(entry: Entry) -> set[str]:
    return {g["capability"] for g in entry.detail["acls"]}
