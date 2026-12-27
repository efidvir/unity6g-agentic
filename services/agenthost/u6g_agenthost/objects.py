"""The Kubernetes objects the agent host creates for one generation of an instance (specification Sections 14,
15 and 22, Annexes A.4 and B.3), each labelled with the instance and the generation so that what an instance
holds in the cluster can always be listed.

Names: the resource name being <domain>-<descriptor-name>-<local-id>, a generation's AgentInstance and
AuthorityCopy are named <instance resource name>-g<generation>, and every other object of the generation
<instance resource name>-g<generation>-<suffix>, so that two generations of an instance stand side by side
while one replaces the other ([FW] 3.11, 9.6.1): the service account and the workload of a pod are named
after the capabilities it holds (ms-ae), a capability's Capability and Service after the capability, a
Binding and its network policies after the flow. The runtime configurations keep their names,
<instance resource name>-<capability>-g<generation> (de-g4). The Kafka user of a capability serves every
generation of the instance, whose runtimes share its workload identity: <instance resource name>-<capability>,
labelled with the instance alone."""

import json
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import yaml
from u6g.names import InstanceName

from u6g_agenthost.crds import API_VERSION
from u6g_agenthost.grant import Grant
from u6g_agenthost.record import Record

INSTANCE = "agents.unity6g.io/instance"
GENERATION = "agents.unity6g.io/generation"
CAPABILITY = "agents.unity6g.io/capability"
POD = "agents.unity6g.io/pod"
BINDING = "agents.unity6g.io/binding"
"""The label of a Binding resource that names its binding as the runtime configurations do."""
MANAGED = {"app.kubernetes.io/managed-by": "u6g-agenthost", "app.kubernetes.io/part-of": "unity6g"}
STRIMZI = "kafka.strimzi.io/v1beta2"
RUNTIME_PORT = 8443
CONFIG_DIR = "/etc/u6g"
SOCKETS = "/run/u6g"
FLOWS = "/run/u6g/flows"
SCRATCH = "/scratch"
LOGIC_STATE = {"stateful": "persisted", "statefulRetained": "retained", "stateless": "none"}


@dataclass(frozen=True)
class Platform:
    """What the agent host puts into every pod and policy: the runtime's images by kind, and the values the
    chart gives the site (Annex B.3, Section 22)."""

    runtime_images: Mapping[str, str]
    """The runtime's image of each kind the site offers, python always and rt where the site has the Rust
    runtime, by digest: <repository>@sha256:<hex>."""
    runtime_resources: Mapping[str, str]
    spiffe_socket: str
    collector: str
    """The node's Collector, OTEL_EXPORTER_OTLP_ENDPOINT."""
    log_level: str
    logic_seccomp: str
    """The localhost seccomp profile of the logic container, refusing sockets of the Internet families."""
    isolation: str
    """runc, or gvisor where the trust domain requires stronger isolation."""
    tier_label: str
    """The node label that names a node's tier."""
    system_namespace: str
    """The namespace of the platform's services the runtimes reach: the agent host, the fabric endpoint, the
    state store and the Collector."""
    stream_cluster: str
    """The Strimzi cluster of the domain's stream layer."""
    stream_namespace: str
    stream_partitions: int
    stream_retention: str
    """The retention of a flow's stream in milliseconds, the site's."""


def labels(
    instance: InstanceName, generation: int, *, capability: str | None = None, pod: str | None = None
) -> dict[str, str]:
    found = {**MANAGED, INSTANCE: instance.resource_name, GENERATION: str(generation)}
    if capability is not None:
        found[CAPABILITY] = capability
    if pod is not None:
        found[POD] = pod
    return found


def metadata(name: str, namespace: str, found_labels: Mapping[str, str]) -> dict[str, Any]:
    return {"name": name, "namespace": namespace, "labels": dict(found_labels)}


def name_of(instance: InstanceName, *parts: str) -> str:
    return "-".join((instance.resource_name, *parts))


def generation_name(instance: InstanceName, generation: int) -> str:
    """The name of a generation's AgentInstance and AuthorityCopy, <resource name>-g<generation>, which
    begins the name of every other object of the generation."""
    return f"{instance.resource_name}-g{generation}"


def of_generation(instance: InstanceName, generation: int, *parts: str) -> str:
    """The name of an object of a generation: <resource name>-g<generation>-<parts>."""
    return "-".join((generation_name(instance, generation), *parts))


def instance_labels(instance: InstanceName) -> dict[str, str]:
    """The labels of an object every generation of the instance shares."""
    return {**MANAGED, INSTANCE: instance.resource_name}


def config_name(instance: InstanceName, capability: str, generation: int) -> str:
    return name_of(instance, capability, f"g{generation}")


def pod_name(capabilities: Sequence[str]) -> str:
    return "-".join(capabilities)


def digest_of(reference: str) -> str:
    return reference.rpartition("@")[2]


def agent_instance(
    instance: InstanceName,
    generation: int,
    namespace: str,
    *,
    descriptor_ref: str,
    descriptor: Mapping[str, Any],
    grant: Mapping[str, str],
    owner: Mapping[str, str],
    values: Mapping[str, Any],
    endpoints: Sequence[Mapping[str, Any]],
    operation: Mapping[str, Any],
) -> dict[str, Any]:
    """The AgentInstance of one generation: with the model endpoints the AI/ML domain raised for the instance,
    which a generation the DMO raises for a restart or a move carries over, and the operation the generation
    was raised for, {"kind": "none"} for an instantiation."""
    identity = descriptor["identity"]
    return {
        "apiVersion": API_VERSION,
        "kind": "AgentInstance",
        "metadata": metadata(generation_name(instance, generation), namespace, labels(instance, generation)),
        "spec": {
            "instance": str(instance),
            "descriptor": {
                "ref": descriptor_ref,
                "id": identity["id"],
                "version": identity["version"],
                "digest": descriptor["integrity"]["contentHash"],
            },
            "grant": dict(grant),
            "owner": dict(owner),
            "values": dict(values),
            "generation": generation,
            "endpoints": [dict(e) for e in endpoints],
            "operation": dict(operation),
        },
    }


def record_map(record: Record, namespace: str) -> dict[str, Any]:
    """The resolved configuration as the ConfigMap rc-<resource name>-g<generation>."""
    return {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": metadata(record.id, namespace, labels(record.instance, record.generation)),
        "data": {"record.json": json.dumps(record.to_json(), sort_keys=True, separators=(",", ":"))},
    }


def service_account(instance: InstanceName, generation: int, namespace: str, pod: str) -> dict[str, Any]:
    """The service account of a pod, by which SPIRE attests its runtimes. Its token reaches the runtime
    containers alone, through a projected volume."""
    return {
        "apiVersion": "v1",
        "kind": "ServiceAccount",
        "metadata": metadata(
            of_generation(instance, generation, pod), namespace, labels(instance, generation, pod=pod)
        ),
        "automountServiceAccountToken": False,
    }


def runtime_config(
    instance: InstanceName, generation: int, namespace: str, capability: str, config: Mapping[str, Any]
) -> dict[str, Any]:
    """The runtime configuration of a capability, the ConfigMap mounted at /etc/u6g/runtime.yaml (Annex B)."""
    return {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": metadata(
            config_name(instance, capability, generation),
            namespace,
            labels(instance, generation, capability=capability),
        ),
        "immutable": True,
        "data": {"runtime.yaml": yaml.safe_dump(dict(config), sort_keys=False, width=110)},
    }


def runtime_kind(latency_class: str) -> str:
    """The runtime a capability runs under: the Rust runtime in the real-time class, Python otherwise."""
    return "rt" if latency_class == "realTime" else "python"


def runtime_problem(latency_class: str, kinds: Collection[str]) -> str | None:
    """Why an agent of the latency class cannot run at a site offering the runtimes of these kinds; None where
    it can."""
    kind = runtime_kind(latency_class)
    if kind in kinds:
        return None
    runtime = "the Rust runtime" if kind == "rt" else "the Python runtime"
    return (
        f"an agent of the latency class {latency_class} runs on {runtime}, and the site names no image of it "
        f"(platform.runtimeImages.{kind})"
    )


def _env(pairs: Sequence[tuple[str, str]]) -> list[dict[str, str]]:
    return [{"name": k, "value": v} for k, v in pairs]


def _containers(
    instance: InstanceName,
    generation: int,
    capability: str,
    port: int,
    deployment: Mapping[str, Any],
    platform: Platform,
    kind: str,
    shared_flows: bool,
) -> list[dict[str, Any]]:
    locked = {
        "allowPrivilegeEscalation": False,
        "readOnlyRootFilesystem": True,
        "runAsNonRoot": True,
        "capabilities": {"drop": ["ALL"]},
    }
    mounts = [
        {"name": f"{capability}-config", "mountPath": CONFIG_DIR, "readOnly": True},
        {"name": f"{capability}-sockets", "mountPath": SOCKETS},
        {"name": "spire", "mountPath": "/run/spire", "readOnly": True},
        {"name": "token", "mountPath": "/var/run/secrets/u6g", "readOnly": True},
    ]
    if shared_flows:
        mounts.append({"name": "flows", "mountPath": FLOWS})
    runtime = {
        "name": f"{capability}-runtime",
        "image": platform.runtime_images[kind],
        "env": _env(
            [
                ("U6G_CONFIG", f"{CONFIG_DIR}/runtime.yaml"),
                ("U6G_INSTANCE", str(instance)),
                ("U6G_CAPABILITY", capability),
                ("U6G_GENERATION", str(generation)),
                ("U6G_PORT", str(port)),
                ("U6G_LOGIC_SOCKET", f"{SOCKETS}/logic.sock"),
                ("U6G_GATEWAY_SOCKET", f"{SOCKETS}/runtime.sock"),
                ("SPIFFE_ENDPOINT_SOCKET", platform.spiffe_socket),
                ("OTEL_EXPORTER_OTLP_ENDPOINT", platform.collector),
                ("U6G_LOG_LEVEL", platform.log_level),
            ]
        ),
        "ports": [{"name": f"{capability}-flows", "containerPort": port, "protocol": "TCP"}],
        "resources": {
            "requests": dict(platform.runtime_resources),
            "limits": dict(platform.runtime_resources),
        },
        "securityContext": locked,
        "volumeMounts": mounts,
    }
    resources = {k: deployment["resources"][k] for k in ("cpu", "memory") if k in deployment["resources"]}
    logic = {
        "name": f"{capability}-logic",
        "image": deployment["artifact"],
        "env": _env(
            [
                ("U6G_LOGIC_SOCKET", f"{SOCKETS}/logic.sock"),
                ("U6G_GATEWAY_SOCKET", f"{SOCKETS}/runtime.sock"),
                ("U6G_SCRATCH", SCRATCH),
            ]
        ),
        "resources": {"requests": resources, "limits": resources},
        "securityContext": {
            **locked,
            "seccompProfile": {"type": "Localhost", "localhostProfile": platform.logic_seccomp},
        },
        "volumeMounts": [
            {"name": f"{capability}-sockets", "mountPath": SOCKETS},
            {"name": f"{capability}-scratch", "mountPath": SCRATCH},
        ],
    }
    return [runtime, logic]


def workload(
    instance: InstanceName,
    generation: int,
    namespace: str,
    capabilities: Sequence[str],
    *,
    descriptor: Mapping[str, Any],
    latency_class: str,
    tier: str,
    platform: Platform,
) -> dict[str, Any]:
    """The Deployment of one pod, on the nodes of the tier its placement gives it: a runtime container and a
    logic container for each capability it holds. The
    logic container has no network, identity or credential (Section 22): a seccomp profile refusing sockets of
    the Internet families, a read-only root file system with one scratch volume, every Linux capability
    dropped, and no service account token. A pod holding several capabilities gives their runtimes a volume
    for the local bindings between them."""
    pod = pod_name(capabilities)
    deployments = descriptor["deployment"]
    shared = len(capabilities) > 1
    containers: list[dict[str, Any]] = []
    volumes: list[dict[str, Any]] = [
        {"name": "spire", "csi": {"driver": "csi.spiffe.io", "readOnly": True}},
        {
            "name": "token",
            "projected": {"sources": [{"serviceAccountToken": {"path": "token", "expirationSeconds": 3600}}]},
        },
    ]
    if shared:
        volumes.append({"name": "flows", "emptyDir": {"medium": "Memory"}})
    for index, capability in enumerate(capabilities):
        containers += _containers(
            instance,
            generation,
            capability,
            RUNTIME_PORT + index,
            deployments[capability],
            platform,
            runtime_kind(latency_class),
            shared,
        )
        volumes += [
            {
                "name": f"{capability}-config",
                "configMap": {"name": config_name(instance, capability, generation)},
            },
            {"name": f"{capability}-sockets", "emptyDir": {"medium": "Memory"}},
            {"name": f"{capability}-scratch", "emptyDir": {}},
        ]
    selector = {INSTANCE: instance.resource_name, GENERATION: str(generation), POD: pod}
    spec: dict[str, Any] = {
        "serviceAccountName": of_generation(instance, generation, pod),
        "automountServiceAccountToken": False,
        "securityContext": {"runAsNonRoot": True, "seccompProfile": {"type": "RuntimeDefault"}},
        "affinity": {
            "nodeAffinity": {
                "requiredDuringSchedulingIgnoredDuringExecution": {
                    "nodeSelectorTerms": [
                        {
                            "matchExpressions": [
                                {"key": platform.tier_label, "operator": "In", "values": [tier]}
                            ]
                        }
                    ]
                }
            }
        },
        "containers": containers,
        "volumes": volumes,
    }
    if platform.isolation == "gvisor":
        spec["runtimeClassName"] = "gvisor"
    return {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": metadata(
            of_generation(instance, generation, pod), namespace, labels(instance, generation, pod=pod)
        ),
        "spec": {
            "replicas": deployments[capabilities[0]]["replicas"],
            "strategy": {"type": "Recreate"},
            "selector": {"matchLabels": selector},
            "template": {"metadata": {"labels": labels(instance, generation, pod=pod)}, "spec": spec},
        },
    }


def endpoint(
    instance: InstanceName, generation: int, namespace: str, capability: str, pod: str, target_port: int
) -> dict[str, Any]:
    """The Service of a capability's runtime: <resource name>-g<generation>-<capability>.<namespace>.svc:8443,
    whatever port the runtime serves on inside its pod."""
    return {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": metadata(
            of_generation(instance, generation, capability),
            namespace,
            labels(instance, generation, capability=capability),
        ),
        "spec": {
            "selector": {INSTANCE: instance.resource_name, GENERATION: str(generation), POD: pod},
            "ports": [{"name": "flows", "port": RUNTIME_PORT, "targetPort": target_port, "protocol": "TCP"}],
        },
    }


def capability_resource(
    instance: InstanceName,
    generation: int,
    namespace: str,
    capability: str,
    pod: str,
    *,
    descriptor: Mapping[str, Any],
    latency_class: str,
    deadline: str,
    platform: Platform,
) -> dict[str, Any]:
    deployment = descriptor["deployment"][capability]
    kind = runtime_kind(latency_class)
    placement: dict[str, Any] = {
        "tiers": list(deployment["tiers"]),
        "group": of_generation(instance, generation, pod),
    }
    if "affinity" in deployment:
        placement["affinity"] = dict(deployment["affinity"])
    return {
        "apiVersion": API_VERSION,
        "kind": "Capability",
        "metadata": metadata(
            of_generation(instance, generation, capability),
            namespace,
            labels(instance, generation, capability=capability),
        ),
        "spec": {
            "instance": generation_name(instance, generation),
            "capability": capability,
            "images": {
                "runtime": digest_of(platform.runtime_images[kind]),
                "logic": digest_of(deployment["artifact"]),
            },
            "runtimeKind": kind,
            "placement": placement,
            "replicas": deployment["replicas"],
            "resources": dict(deployment["resources"]),
            "deadline": deadline,
            "logicState": LOGIC_STATE[deployment["state"]],
            "isolation": platform.isolation,
            "configRef": config_name(instance, capability, generation),
        },
    }


def binding_resource(
    instance: InstanceName,
    generation: int,
    namespace: str,
    *,
    flow: str,
    binding: str,
    kind: str,
    producer: Mapping[str, str],
    consumer: Mapping[str, str],
    schema: Mapping[str, str],
    delivery: str,
    demands: Mapping[str, str],
) -> dict[str, Any]:
    found_labels = labels(instance, generation)
    found_labels[BINDING] = binding
    return {
        "apiVersion": API_VERSION,
        "kind": "Binding",
        "metadata": metadata(of_generation(instance, generation, flow), namespace, found_labels),
        "spec": {
            "instance": generation_name(instance, generation),
            "flow": flow,
            "kind": kind,
            "producer": dict(producer),
            "consumer": dict(consumer),
            "schema": dict(schema),
            "delivery": delivery,
            "demands": dict(demands),
        },
    }


def pods_selector(instance: InstanceName, generation: int) -> dict[str, Any]:
    return {"matchLabels": {INSTANCE: instance.resource_name, GENERATION: str(generation)}}


def pod_selector(instance: InstanceName, generation: int, pod: str) -> dict[str, Any]:
    return {"matchLabels": {INSTANCE: instance.resource_name, GENERATION: str(generation), POD: pod}}


def baseline_policy(
    instance: InstanceName, generation: int, namespace: str, platform: Platform
) -> dict[str, Any]:
    """The network policy of every pod of the instance (Section 22): no traffic but the name service and the
    platform's services. The services of the tree and the bindings add what each pod's runtimes reach."""
    rules: list[dict[str, Any]] = [
        {
            "to": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}}}],
            "ports": [{"protocol": "UDP", "port": 53}, {"protocol": "TCP", "port": 53}],
        },
        {
            "to": [
                {
                    "namespaceSelector": {
                        "matchLabels": {"kubernetes.io/metadata.name": platform.system_namespace}
                    }
                }
            ]
        },
    ]
    return {
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": metadata(
            of_generation(instance, generation, "baseline"), namespace, labels(instance, generation)
        ),
        "spec": {
            "podSelector": pods_selector(instance, generation),
            "policyTypes": ["Ingress", "Egress"],
            "egress": rules,
        },
    }


def reach_policy(
    instance: InstanceName, generation: int, namespace: str, pod: str, egress: Sequence[Mapping[str, Any]]
) -> dict[str, Any]:
    """The network policy letting one pod's runtimes reach the services of the tree its capabilities use."""
    return {
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": metadata(
            of_generation(instance, generation, pod, "reach"),
            namespace,
            labels(instance, generation, pod=pod),
        ),
        "spec": {
            "podSelector": pod_selector(instance, generation, pod),
            "policyTypes": ["Egress"],
            "egress": [dict(r) for r in egress],
        },
    }


def call_policies(
    instance: InstanceName,
    generation: int,
    namespace: str,
    name: str,
    *,
    caller_pod: str,
    server_pod: str,
    port: int,
) -> list[dict[str, Any]]:
    """The two network policies of one kind of call between the runtimes: the serving pod answers the calling
    pod on the serving runtime's port, and the calling pod reaches it there."""
    found_labels = labels(instance, generation)
    return [
        {
            "apiVersion": "networking.k8s.io/v1",
            "kind": "NetworkPolicy",
            "metadata": metadata(of_generation(instance, generation, name, "in"), namespace, found_labels),
            "spec": {
                "podSelector": pod_selector(instance, generation, server_pod),
                "policyTypes": ["Ingress"],
                "ingress": [
                    {
                        "from": [{"podSelector": pod_selector(instance, generation, caller_pod)}],
                        "ports": [{"protocol": "TCP", "port": port}],
                    }
                ],
            },
        },
        {
            "apiVersion": "networking.k8s.io/v1",
            "kind": "NetworkPolicy",
            "metadata": metadata(of_generation(instance, generation, name, "out"), namespace, found_labels),
            "spec": {
                "podSelector": pod_selector(instance, generation, caller_pod),
                "policyTypes": ["Egress"],
                "egress": [
                    {
                        "to": [{"podSelector": pod_selector(instance, generation, server_pod)}],
                        "ports": [{"protocol": "TCP", "port": port}],
                    }
                ],
            },
        },
    ]


def stream_policy(
    instance: InstanceName,
    generation: int,
    namespace: str,
    flow: str,
    pods: Sequence[str],
    platform: Platform,
) -> dict[str, Any]:
    """The network policy letting the runtimes of a binding over the stream layer reach the domain's Kafka."""
    return {
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": metadata(
            of_generation(instance, generation, flow, "stream"), namespace, labels(instance, generation)
        ),
        "spec": {
            "podSelector": {
                "matchLabels": {INSTANCE: instance.resource_name, GENERATION: str(generation)},
                "matchExpressions": [{"key": POD, "operator": "In", "values": sorted(pods)}],
            },
            "policyTypes": ["Egress"],
            "egress": [
                {
                    "to": [
                        {
                            "namespaceSelector": {
                                "matchLabels": {"kubernetes.io/metadata.name": platform.stream_namespace}
                            }
                        }
                    ]
                }
            ],
        },
    }


def kafka_topic(
    instance: InstanceName, generation: int, flow: str, topic: str, platform: Platform
) -> dict[str, Any]:
    """The stream of a flow on the domain's stream layer, u6g.flow.<resource name>.g<generation>.<flow>, keyed
    by managed object (Section 14.4), in the namespace the stream layer's topic operator watches."""
    found_labels = labels(instance, generation)
    found_labels["strimzi.io/cluster"] = platform.stream_cluster
    return {
        "apiVersion": STRIMZI,
        "kind": "KafkaTopic",
        "metadata": metadata(
            of_generation(instance, generation, flow), platform.stream_namespace, found_labels
        ),
        "spec": {
            "topicName": topic,
            "partitions": platform.stream_partitions,
            "config": {"retention.ms": platform.stream_retention},
        },
    }


def kafka_user(
    instance: InstanceName,
    capability: str,
    principal: str,
    acls: Sequence[Mapping[str, Any]],
    platform: Platform,
) -> dict[str, Any]:
    """The access list of one capability on the stream layer: the union of what the open bindings over the
    stream layer of every generation of the instance need, as their runtimes share the capability's workload
    identity. The site's principal-mapping rules map that identity onto the user's name (Section 22)."""
    found_labels = {**instance_labels(instance), CAPABILITY: capability}
    found_labels["strimzi.io/cluster"] = platform.stream_cluster
    found = metadata(name_of(instance, capability), platform.stream_namespace, found_labels)
    found["annotations"] = {"agents.unity6g.io/principal": principal}
    return {
        "apiVersion": STRIMZI,
        "kind": "KafkaUser",
        "metadata": found,
        "spec": {
            "authentication": {"type": "tls-external"},
            "authorization": {"type": "simple", "acls": [dict(a) for a in acls]},
        },
    }


def authority_copy(
    instance: InstanceName,
    generation: int,
    namespace: str,
    grant: Grant,
    scope: Mapping[str, Any],
    lease: str,
    held: Sequence[str],
) -> dict[str, Any]:
    """The enforced copy as realization creates it: admitted but not active, within the grant (Section
    15.2), without what the standing holds withdraw (Section 15.6). The gate sets the first state."""
    return {
        "apiVersion": API_VERSION,
        "kind": "AuthorityCopy",
        "metadata": metadata(generation_name(instance, generation), namespace, labels(instance, generation)),
        "spec": {
            "instance": str(instance),
            "generation": generation,
            "state": "admittedNotActive",
            "ceiling": grant.ceiling,
            "band": dict(grant.band),
            "controlScope": {"objects": dict(grant.control_scope), "held": sorted(held)},
            "narrowedBounds": [dict(b) for b in grant.narrowed_bounds],
            "liveGrants": [],
            "scopeViewVersion": scope["view"],
            "lease": lease,
            "version": 1,
        },
    }
