"""Work item 1.9, the agent host's realization (u6g_agenthost.realization): sequence 19.2 realizes the agent
all or nothing, and termination leaves the resolved configuration empty.

- The reference agent realizes against stand-ins of the site's systems (u6g_agenthost.memory): its topic, the
  identities of its four capabilities, its service tree, three pods, the network policies of its pods and
  calls,
  its four bindings and its enforced copy, every one an entry of the resolved configuration, reported step by
  step; every custom resource it creates validates against its definition.
- The pods hold what Section 22 and Annex B.3 ask of the runtime and the logic containers.
- The binding manager selects the first kind that meets a flow's demands, opens what it needs, probes and
  records; BND-NO-KIND and BND-PROBE.
- The grant and the rest of the request are checked before anything is created.
- [FW] 3.5.20: a failure at any change leaves nothing behind, and what cannot be closed is closed by sweep()
  (a property test over generated faults).
- [FW] 3.5.1: termination closes every entry of the resolved configuration, whatever fails along the way, once
  run again (a property test over generated faults)."""

import asyncio
import contextlib
import copy
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from typing import Any

import jsonschema
import pytest
import yaml
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from test_agenthost import CATALOG, CONFIGS, DESCRIPTOR, NAME, PLACEMENT, SITE
from u6g import jws
from u6g.fabric.token import KeySet, LocalSigner
from u6g.integrity import content_hash
from u6g.names import InstanceName
from u6g_agenthost import objects
from u6g_agenthost.bindings import (
    Layout,
    accepts_of,
    compatible,
    flows_of,
    per_second,
    select,
    serving,
)
from u6g_agenthost.crds import API_VERSION, schema_of
from u6g_agenthost.grant import Grant, GrantRefused, sign_grant, verify_grant
from u6g_agenthost.memory import (
    Faults,
    Injected,
    MemoryBus,
    MemoryCluster,
    MemoryFabric,
    MemoryIdentities,
    MemoryLinks,
    MemoryReports,
    MemorySecrets,
    MemoryServices,
    MemoryTransactions,
)
from u6g_agenthost.objects import GENERATION, INSTANCE, Platform
from u6g_agenthost.ports import Achievable
from u6g_agenthost.realization import (
    IN_SERVICE,
    RUNNING,
    STEPS,
    Host,
    RealizationFailed,
    Request,
    TerminationIncomplete,
    Timeouts,
    agent_topic,
    domain_reach,
    realize,
    sweep,
    terminate,
)
from u6g_agenthost.record import Record, record_id
from u6g_catalog.build import load

ALL = frozenset({"atMostOnce", "atLeastOnce", "exactlyOnce"})
ACHIEVABLE = {
    "local": Achievable(10000.0, 0.0001, ALL),
    "direct": Achievable(1000.0, 0.005, ALL),
    "dataContinuum": Achievable(5000.0, 0.03, ALL),
}
MEASURED = {"local": 0.00005, "direct": 0.003, "dataContinuum": 0.02}
REACH = {
    "subscription": [
        {
            "to": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "tfs"}}}],
            "ports": [{"protocol": "TCP", "port": 30030}],
        }
    ],
    "controllerBinding": [
        {
            "to": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "u6g-lab"}}}],
            "ports": [{"protocol": "TCP", "port": 8080}],
        }
    ],
}
PLATFORM = Platform(
    runtime_images={
        "python": "harbor.u6g.lab/u6g/runtime@sha256:" + "1" * 64,
        "rt": "harbor.u6g.lab/u6g/runtime-rt@sha256:" + "2" * 64,
    },
    runtime_resources={"cpu": "250m", "memory": "256Mi"},
    spiffe_socket="unix:///run/spire/agent.sock",
    collector="http://otel-node.u6g-system.svc:4317",
    log_level="info",
    logic_seccomp="profiles/u6g-logic.json",
    isolation="runc",
    tier_label="topology.unity6g.io/tier",
    system_namespace="u6g-system",
    stream_cluster="u6g-stream",
    stream_namespace="u6g-aeros",
    stream_partitions=3,
    stream_retention="604800000",
)
NOW = 1_796_000_000
SIGNER = LocalSigner.generate()
KEYS = {"aiml-1": KeySet.of(SIGNER.public_key())}
SCOPE = CONFIGS["ms"]["monitoring"]["scope"]
GRANT = Grant(
    registry="aiml-1",
    ref="grt-0042",
    request="0042",
    instance=str(NAME),
    generation=4,
    descriptor=content_hash(DESCRIPTOR),
    ceiling="closedLoopFull",
    band={"name": "standard", "rank": 2},
    control_scope=dict(SCOPE["objects"]),
    narrowed_bounds=[
        {
            "actionType": "transport/action/set-tx-power@1.0.0",
            "parameter": "transport/param/tx-power@1.0.0",
            "max": 20,
            "cause": "the site's licence",
        }
    ],
    demotion={
        "window": "PT1H",
        "thresholds": [
            {"trigger": "conformanceFaults", "count": 5, "state": "closedLoopReduced"},
            {"trigger": "conformanceFaults", "count": 20, "state": "suspended"},
            {"trigger": "deadlineOverruns", "count": 10, "state": "closedLoopReduced"},
            {"trigger": "unverifiedOutcomes", "count": 3, "state": "closedLoopReduced"},
        ],
    },
    issued=NOW - 60,
    expires=NOW + 86400,
)
SIGNED = asyncio.run(sign_grant(GRANT, SIGNER))
REQUEST = Request(
    instance=NAME,
    generation=4,
    admission="0042",
    descriptor_ref="oci://harbor.u6g.lab/example/link-assurance@sha256:" + "a" * 64,
    descriptor=DESCRIPTOR,
    grant=SIGNED,
    owner={"kind": "local", "aimlDomain": "aiml-1"},
    values={"objectives": {"link-availability": 0.99999}, "scope": SCOPE},
    placement=PLACEMENT,
    endpoints=(),
    operation={"kind": "none"},
)
RESOURCE = NAME.resource_name
GEN = f"{RESOURCE}-g4"
"""The name of generation 4 of the reference instance, which begins the name of each object it holds."""


@dataclass
class World:
    faults: Faults
    cluster: MemoryCluster
    identities: MemoryIdentities
    bus: MemoryBus
    services: MemoryServices
    links: MemoryLinks
    secrets: MemorySecrets
    fabric: MemoryFabric
    transactions: MemoryTransactions
    reports: MemoryReports
    host: Host


def world(
    faults: Faults | None = None,
    *,
    not_ready: Iterable[str] = (),
    achievable: Mapping[str, Achievable] = ACHIEVABLE,
    measured: Mapping[str, float] = MEASURED,
    unresolved: Iterable[str] = (),
) -> World:
    faults = faults or Faults()
    cluster = MemoryCluster(faults, not_ready)
    identities = MemoryIdentities(faults)
    bus = MemoryBus(faults)
    services = MemoryServices(faults, REACH)
    links = MemoryLinks(faults, achievable, measured)
    secrets = MemorySecrets(faults, [(str(NAME), 4), (str(NAME), 3)])
    fabric = MemoryFabric(faults, [(str(NAME), 4)])
    transactions = MemoryTransactions(faults, unresolved)
    reports = MemoryReports()
    host = Host(
        site=SITE,
        platform=PLATFORM,
        catalog=CATALOG,
        keys=KEYS,
        cluster=cluster,
        identities=identities,
        bus=bus,
        services=services,
        links=links,
        secrets=secrets,
        fabric=fabric,
        transactions=transactions,
        reports=reports,
        timeouts=Timeouts(ready=60.0, probe=5.0, settle=30.0),
        clock=lambda: NOW,
    )
    return World(
        faults, cluster, identities, bus, services, links, secrets, fabric, transactions, reports, host
    )


def held(w: World) -> dict[str, list[str]]:
    """What the instance holds anywhere: its objects in the cluster, identities, topics and services."""
    objects_held = asyncio.run(w.cluster.labelled({INSTANCE: RESOURCE}))
    return {
        "objects": sorted(f"{o['kind']}/{o['metadata']['name']}" for o in objects_held),
        "identities": sorted(i for i in w.identities.entries if "link-assurance-0042-88e3ed9f" in i),
        "topics": sorted(t for t in w.bus.topics if RESOURCE in t),
        "services": sorted(s for s in w.services.services if s.startswith(RESOURCE)),
    }


NOTHING: dict[str, list[str]] = {"objects": [], "identities": [], "topics": [], "services": []}
ENTRIES = (
    ["topic"]
    + ["identity"] * 4
    + ["service"] * 4
    + ["account"] * 3
    + ["configuration"] * 4
    + ["workload"] * 3
    + ["policy"] * 5
    + ["endpoint", "capability"] * 4
    + ["binding"] * 4
    + ["authorityCopy"]
)
"""The kinds of the entries of the reference agent's resolved configuration, in the order of creation."""


def by_kind(w: World, kind: str) -> dict[str, dict[str, Any]]:
    return {name: o for (k, _, name), o in w.cluster.objects.items() if k == kind}


def found(w: World, kind: str, name: str) -> dict[str, Any]:
    """The one object of the kind and name the cluster holds, in whichever namespace."""
    matches = [o for (k, _, n), o in w.cluster.objects.items() if (k, n) == (kind, name)]
    assert len(matches) == 1, (kind, name, len(matches))
    return matches[0]


# The reference agent


def test_the_reference_agent_realizes() -> None:
    w = world()
    record = asyncio.run(realize(w.host, REQUEST))
    assert record.id == record_id(NAME, 4) == f"rc-{RESOURCE}-g4"
    assert [e.kind for e in record.entries] == ENTRIES
    assert [e.name for e in record.of_kind("policy")] == [
        f"{GEN}-{p}" for p in ("baseline", "ms-ae-reach", "act-reach", "read-back-in", "read-back-out")
    ]
    assert all(e.state == "open" for e in record.entries) and record.warnings == []
    instance = found(w, "AgentInstance", GEN)
    assert instance["spec"]["grant"] == SIGNED and instance["spec"]["generation"] == 4
    assert instance["status"]["phase"] == "Gating"
    assert instance["status"]["authorityState"] == "admittedNotActive"
    assert instance["status"]["ceiling"] == "closedLoopFull"
    assert instance["status"]["resolvedConfiguration"] == {"ref": record.id}
    assert instance["status"]["conditions"][0]["type"] == "Realized"
    kept = Record.from_json(json.loads(found(w, "ConfigMap", record.id)["data"]["record.json"]))
    assert kept.to_json() == record.to_json()
    assert w.bus.topics.keys() == {agent_topic(NAME)} == {f"unity6g.agent.{RESOURCE}"}
    assert sorted(w.identities.entries) == sorted(
        NAME.workload_identity("unity6g.example", c) for c in ("ms", "ae", "de", "act")
    )
    assert w.identities.entries[NAME.workload_identity("unity6g.example", "ae")] == [
        ["k8s:ns:u6g-agents", f"k8s:sa:{GEN}-ms-ae", "k8s:container-name:ae-runtime"]
    ], "one entry of the identity, the generation's, selected by its own service account"
    assert w.identities.dns_names[NAME.workload_identity("unity6g.example", "ae")] == [
        [f"{GEN}-ae.u6g-agents.svc"]
    ]
    assert [s["kind"] for s in w.services.services.values()] == [
        s["kind"] for s in DESCRIPTOR["serviceTree"]["services"]
    ]
    assert sorted(by_kind(w, "Deployment")) == [f"{GEN}-act", f"{GEN}-de", f"{GEN}-ms-ae"]
    copy_ = found(w, "AuthorityCopy", GEN)["spec"]
    assert copy_["state"] == "admittedNotActive" and copy_["ceiling"] == "closedLoopFull"
    assert copy_["controlScope"] == {"objects": SCOPE["objects"], "held": []}
    assert copy_["scopeViewVersion"] == SCOPE["view"]
    assert copy_["narrowedBounds"] == GRANT.narrowed_bounds and copy_["lease"] == SITE.lease
    events = w.reports.events
    assert [e[3] for e in events if e[0] == "progress"] == list(STEPS)
    assert events[-1][0] == "realized" and events[-1][3] == record.to_json()


def test_each_capability_is_given_its_resolved_configuration() -> None:
    w = world()
    asyncio.run(realize(w.host, REQUEST))
    for capability in ("ms", "ae", "de", "act"):
        config_map = found(w, "ConfigMap", f"{RESOURCE}-{capability}-g4")
        assert config_map["immutable"] is True
        resolved = yaml.safe_load(config_map["data"]["runtime.yaml"])
        assert resolved["capability"] == capability and resolved["generation"] == 4
        if capability != "ms":
            assert resolved == CONFIGS[capability], capability


def test_every_custom_resource_it_creates_validates_against_its_definition() -> None:
    w = world()
    asyncio.run(realize(w.host, REQUEST))
    resources = [o for o in w.cluster.objects.values() if o["apiVersion"] == API_VERSION]
    assert sorted({o["kind"] for o in resources}) == [
        "AgentInstance",
        "AuthorityCopy",
        "Binding",
        "Capability",
    ]
    for resource in resources:
        validator = jsonschema.Draft7Validator(
            schema_of(resource["kind"]), format_checker=jsonschema.Draft7Validator.FORMAT_CHECKER
        )
        errors = [e.message for e in validator.iter_errors(resource)]
        assert not errors, (resource["metadata"]["name"], errors)


def test_the_pods_hold_what_section_22_and_annex_b3_ask() -> None:
    w = world()
    asyncio.run(realize(w.host, REQUEST))
    pod = by_kind(w, "Deployment")[f"{GEN}-ms-ae"]["spec"]["template"]["spec"]
    assert pod["automountServiceAccountToken"] is False
    assert pod["serviceAccountName"] == f"{GEN}-ms-ae"
    assert [c["name"] for c in pod["containers"]] == ["ms-runtime", "ms-logic", "ae-runtime", "ae-logic"]
    containers = {c["name"]: c for c in pod["containers"]}
    for capability, port in (("ms", 8443), ("ae", 8444)):
        runtime, logic = containers[f"{capability}-runtime"], containers[f"{capability}-logic"]
        env = {e["name"]: e["value"] for e in runtime["env"]}
        assert env["U6G_CONFIG"] == "/etc/u6g/runtime.yaml"
        assert (env["U6G_INSTANCE"], env["U6G_CAPABILITY"], env["U6G_GENERATION"]) == (
            str(NAME),
            capability,
            "4",
        )
        assert env["U6G_PORT"] == str(port) and runtime["ports"][0]["containerPort"] == port
        assert env["U6G_LOGIC_SOCKET"] == "/run/u6g/logic.sock"
        assert env["U6G_GATEWAY_SOCKET"] == "/run/u6g/runtime.sock"
        assert {m["mountPath"] for m in runtime["volumeMounts"]} == {
            "/etc/u6g",
            "/run/u6g",
            "/run/u6g/flows",
            "/run/spire",
            "/var/run/secrets/u6g",
        }
        assert {e["name"] for e in logic["env"]} == {"U6G_LOGIC_SOCKET", "U6G_GATEWAY_SOCKET", "U6G_SCRATCH"}
        assert "ports" not in logic
        assert {m["mountPath"] for m in logic["volumeMounts"]} == {"/run/u6g", "/scratch"}
        assert logic["image"] == DESCRIPTOR["deployment"][capability]["artifact"]
        assert logic["securityContext"]["readOnlyRootFilesystem"] is True
        assert logic["securityContext"]["capabilities"] == {"drop": ["ALL"]}
        assert logic["securityContext"]["seccompProfile"] == {
            "type": "Localhost",
            "localhostProfile": PLATFORM.logic_seccomp,
        }
        service = found(w, "Service", f"{GEN}-{capability}")["spec"]
        assert service["ports"] == [{"name": "flows", "port": 8443, "targetPort": port, "protocol": "TCP"}]
    alone = by_kind(w, "Deployment")[f"{GEN}-de"]["spec"]["template"]["spec"]
    assert all(v["name"] != "flows" for v in alone["volumes"])
    for name, tier in (("ms-ae", "edge"), ("de", "regional"), ("act", "regional")):
        pinned = by_kind(w, "Deployment")[f"{GEN}-{name}"]["spec"]["template"]["spec"]["affinity"]
        terms = pinned["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]["nodeSelectorTerms"]
        assert terms == [
            {"matchExpressions": [{"key": PLATFORM.tier_label, "operator": "In", "values": [tier]}]}
        ]
    capability = found(w, "Capability", f"{GEN}-de")["spec"]
    assert capability["logicState"] == "retained" and capability["deadline"] == "PT2S"
    assert capability["images"]["logic"] == CONFIGS["de"]["logic"]["image"]
    assert found(w, "Capability", f"{GEN}-de")["status"] == {"ready": True}


def test_an_analytics_engine_reaches_the_ai_ml_domain_it_reads_and_calls() -> None:
    serving = [{"to": [{"namespaceSelector": {}}], "ports": [{"protocol": "TCP", "port": 8080}]}]
    site = replace(SITE, model_serving_reach=serving)
    assert domain_reach({"featureStore": {}}, site) == list(SITE.feature_store_reach)
    assert domain_reach({"modelServing": {}}, site) == serving
    assert domain_reach({"featureStore": {}, "modelServing": {}}, site) == [
        *SITE.feature_store_reach,
        *serving,
    ]
    assert domain_reach({"models": []}, site) == []


def test_fw_3_5_20_an_analytics_engine_calls_the_model_endpoint_raised_for_its_instance() -> None:
    """[FW] 3.5.20: an agent whose model hook is served outside its logic is realized with its Analytics
    Engine calling the endpoint the AI/ML domain raised for that instance, which the request carries, beside
    the site's Model Registry, and reaching it; the DMO instantiates no service for it. A request without the
    endpoint is refused before anything is created."""
    descriptor = copy.deepcopy(DESCRIPTOR)
    descriptor["modelHooks"][0]["serving"] = "kserve"
    descriptor["serviceTree"]["services"].append(
        {
            "kind": "modelEndpoint",
            "capability": "ae",
            "contract": "catalog://platform/model-endpoint@1.0.0",
            "hook": "link-fade-forecaster",
        }
    )
    descriptor["integrity"]["contentHash"] = content_hash(descriptor)
    signed = asyncio.run(
        sign_grant(replace(GRANT, descriptor=descriptor["integrity"]["contentHash"]), SIGNER)
    )
    endpoint = {
        "hook": "link-fade-forecaster",
        "model": "mlflow://aiml-1/link-fade-forecaster",
        "inference": "http://link-fade-predictor.u6g-aiml",
        "name": f"{RESOURCE}-link-fade-forecaster",
        "digest": descriptor["modelHooks"][0]["digest"],
    }
    reach = [{"to": [{"namespaceSelector": {}}], "ports": [{"protocol": "TCP", "port": 8080}]}]
    site = replace(SITE, model_registry="http://model-registry.u6g-aiml:8080", model_serving_reach=reach)
    served = replace(REQUEST, descriptor=descriptor, grant=signed, endpoints=(endpoint,))
    w = world()
    asyncio.run(realize(replace(w.host, site=site), served))
    resolved = yaml.safe_load(found(w, "ConfigMap", f"{RESOURCE}-ae-g4")["data"]["runtime.yaml"])
    assert resolved["analytics"]["modelServing"] == {
        "registry": "http://model-registry.u6g-aiml:8080",
        "endpoints": [endpoint],
    }
    assert [s["kind"] for s in w.services.services.values()].count("modelEndpoint") == 0
    w = world()
    with pytest.raises(RealizationFailed) as raised:
        asyncio.run(realize(replace(w.host, site=site), replace(served, endpoints=())))
    assert raised.value.diagnosis == [
        "the AI/ML domain raised no model endpoint for the hook link-fade-forecaster, which it serves "
        "outside the logic (kserve)"
    ]
    assert w.faults.count == 0 and held(w) == NOTHING


def test_the_network_policies_allow_the_calls_the_resolved_configuration_lists() -> None:
    w = world()
    asyncio.run(realize(w.host, REQUEST))
    policies = by_kind(w, "NetworkPolicy")
    baseline = policies[f"{GEN}-baseline"]["spec"]
    assert baseline["podSelector"] == {"matchLabels": {INSTANCE: RESOURCE, GENERATION: "4"}}
    assert baseline["policyTypes"] == ["Ingress", "Egress"] and "ingress" not in baseline
    assert policies[f"{GEN}-act-reach"]["spec"]["egress"] == REACH["controllerBinding"]
    assert policies[f"{GEN}-ms-ae-reach"]["spec"]["egress"] == [
        *REACH["subscription"] * 2,
        *SITE.feature_store_reach,  # the Analytics Engine reads the site's feature store
    ]

    def call(name: str) -> tuple[str, str, int]:
        inbound = policies[f"{GEN}-{name}-in"]["spec"]
        outbound = policies[f"{GEN}-{name}-out"]["spec"]
        server = inbound["podSelector"]["matchLabels"][objects.POD]
        caller = inbound["ingress"][0]["from"][0]["podSelector"]["matchLabels"][objects.POD]
        assert outbound["podSelector"]["matchLabels"][objects.POD] == caller
        assert outbound["egress"][0]["to"][0]["podSelector"]["matchLabels"][objects.POD] == server
        return caller, server, inbound["ingress"][0]["ports"][0]["port"]

    assert call("ins-forecast") == ("de", "ms-ae", 8444)
    assert call("int-actions") == ("de", "act", 8443)
    assert call("out-feedback") == ("de", "act", 8443)
    assert call("read-back") == ("act", "ms-ae", 8443)
    assert f"{GEN}-obs-links-in" not in policies


# The binding manager


def test_the_binding_manager_binds_each_flow() -> None:
    w = world()
    asyncio.run(realize(w.host, REQUEST))
    bindings = by_kind(w, "Binding")
    kinds = {b["spec"]["flow"]: b["spec"]["kind"] for b in bindings.values()}
    assert kinds == {
        "obs-links": "local",
        "ins-forecast": "direct",
        "int-actions": "direct",
        "out-feedback": "direct",
    }
    obs = bindings[f"{GEN}-obs-links"]
    assert obs["metadata"]["labels"]["agents.unity6g.io/binding"] == "b-0042-88e3ed9f-ms-ae"
    assert obs["spec"]["schema"] == {
        "subject": "transport/contract/link-observation",
        "version": "3.0.0",
        "accepts": ">=3.0 <4",
    }
    assert obs["spec"]["demands"] == {"latencyP99": "PT0.05S", "rate": "50/s", "freshness": "PT2S"}
    assert obs["status"]["state"] == "Recorded"
    assert obs["status"]["realized"] == {"endpoint": "unix:///run/u6g/flows/b-0042-88e3ed9f-ms-ae.sock"}
    assert obs["status"]["measured"]["latencyP99"] == "PT0.00005S"
    actions = bindings[f"{GEN}-int-actions"]["status"]["realized"]
    assert actions == {"endpoint": f"{GEN}-act.u6g-agents.svc:8443"}
    forecast = bindings[f"{GEN}-ins-forecast"]["status"]["realized"]
    assert forecast == {"endpoint": f"{GEN}-ae.u6g-agents.svc:8443"}
    user = found(w, "KafkaUser", f"{RESOURCE}-act")
    assert user["spec"]["authorization"]["acls"] == [
        {
            "resource": {"type": "topic", "name": "u6g.outcomes.tx-1", "patternType": "literal"},
            "operations": ["Write", "Describe"],
            "host": "*",
        }
    ]
    assert user["metadata"]["annotations"] == {
        "agents.unity6g.io/principal": NAME.workload_identity("unity6g.example", "act")
    }
    assert sorted(w.links.probed) == sorted(bindings)
    for probe in w.links.probes:
        resource = bindings[probe.resource]
        spec = resource["spec"]
        intents = spec["flow"] == "int-actions"
        assert probe.caller == (spec["producer"] if intents else spec["consumer"])["capability"]
        assert (probe.instance, probe.generation, probe.kind) == (NAME, 4, spec["kind"])
        assert probe.binding == resource["metadata"]["labels"][objects.BINDING]
        assert probe.version == resource["status"]["version"]
    assert len({p.version for p in w.links.probes}) == len(bindings)


def test_a_flow_between_pods_goes_over_the_stream_layer_where_the_descriptor_permits() -> None:
    descriptor = copy.deepcopy(DESCRIPTOR)
    descriptor["deployment"]["groups"] = []
    descriptor["integrity"]["contentHash"] = content_hash(descriptor)
    signed = asyncio.run(
        sign_grant(replace(GRANT, descriptor=descriptor["integrity"]["contentHash"]), SIGNER)
    )
    w = world()
    asyncio.run(realize(w.host, replace(REQUEST, descriptor=descriptor, grant=signed)))
    obs = found(w, "Binding", f"{GEN}-obs-links")
    assert obs["spec"]["kind"] == "dataContinuum"
    assert obs["status"]["realized"] == {"stream": f"u6g.flow.{RESOURCE}.g4.obs-links"}
    assert ("KafkaTopic", "u6g-aeros", f"{GEN}-obs-links") in w.cluster.objects
    assert ("KafkaUser", "u6g-aeros", f"{RESOURCE}-ms") in w.cluster.objects
    topic = found(w, "KafkaTopic", f"{GEN}-obs-links")
    assert topic["spec"]["topicName"] == f"u6g.flow.{RESOURCE}.g4.obs-links"
    assert topic["metadata"]["labels"]["strimzi.io/cluster"] == "u6g-stream"
    ms = found(w, "KafkaUser", f"{RESOURCE}-ms")["spec"]["authorization"]["acls"]
    ae = found(w, "KafkaUser", f"{RESOURCE}-ae")["spec"]["authorization"]["acls"]
    assert [(a["resource"]["type"], a["operations"]) for a in ms] == [("topic", ["Write", "Describe"])]
    assert [(a["resource"]["type"], a["operations"]) for a in ae] == [
        ("topic", ["Read", "Describe"]),
        ("group", ["Read"]),
    ]
    groups = [a["resource"]["name"] for a in ae if a["resource"]["type"] == "group"]
    assert groups == [f"{GEN}-ae"], "the group the Analytics Engine's runtime reads in"
    probe = next(p for p in w.links.probes if p.resource == f"{GEN}-obs-links")
    assert (probe.kind, probe.caller, probe.sender) == ("dataContinuum", "ae", "ms")
    assert all(p.sender is None for p in w.links.probes if p is not probe)
    assert sorted(by_kind(w, "Deployment")) == [f"{GEN}-{c}" for c in ("act", "ae", "de", "ms")]
    asyncio.run(terminate(w.host, NAME, 4))
    assert held(w)["objects"] == [f"AgentInstance/{GEN}", f"ConfigMap/rc-{RESOURCE}-g4"]


def test_selection_takes_the_first_permitted_kind_that_meets_the_demands() -> None:
    flows = {f.id: f for f in flows_of(DESCRIPTOR)}
    links = MemoryLinks(Faults(), ACHIEVABLE, MEASURED)
    together = Layout({"ms": "ms-ae", "ae": "ms-ae", "de": "de", "act": "act"}, {})
    apart = Layout({"ms": "ms", "ae": "ae", "de": "de", "act": "act"}, {})
    assert select(flows["obs-links"], together, links, 0.05) == ("local", [])
    kind, reasons = select(flows["obs-links"], apart, links, 0.05)
    assert kind == "dataContinuum" and reasons == ["local: ms and ae run in different pods"]
    kind, reasons = select(flows["obs-links"], apart, links, 0.01)
    assert kind is None
    assert reasons[1] == "dataContinuum: latency 0.03 s beyond 0.01 s"
    slow = MemoryLinks(
        Faults(), {**ACHIEVABLE, "direct": Achievable(0.5, 0.005, frozenset({"atMostOnce"}))}, {}
    )
    kind, reasons = select(flows["ins-forecast"], together, slow, 0.1)
    assert kind is None
    assert reasons == [
        "local: ae and de run in different pods",
        "direct: rate 0.5/s below 5/s, no atLeastOnce delivery",
    ]
    assert per_second("50/s") == 50 and per_second("6/min") == 0.1 and per_second("36/h") == 0.01
    assert serving(flows["int-actions"]) == ("act", "de")
    assert serving(flows["out-feedback"]) == ("act", "de")
    assert serving(flows["ins-forecast"]) == ("ae", "de")


def test_schema_compatibility_follows_the_consumers_pinned_range() -> None:
    assert accepts_of("2.2.0") == ">=2.2 <3"
    assert compatible("2.2.0", ">=2.2 <3") and compatible("2.9.1", ">=2.2 <3")
    assert not compatible("2.1.4", ">=2.2 <3") and not compatible("3.0.0", ">=2.2 <3")
    assert not compatible("2.2", ">=2.2 <3") and not compatible("2.2.0", "^2.2")


def test_no_kind_that_meets_a_flows_demands_leaves_nothing_behind() -> None:
    w = world(achievable={**ACHIEVABLE, "direct": Achievable(1000.0, 0.5, ALL)})
    with pytest.raises(RealizationFailed) as raised:
        asyncio.run(realize(w.host, REQUEST))
    assert raised.value.diagnosis[0].startswith(
        "BND-NO-KIND: no kind the descriptor permits meets flow ins-forecast"
    )
    assert raised.value.left == [] and held(w) == NOTHING
    assert w.secrets.leases == {(str(NAME), 3)}
    assert w.reports.events[-1] == ("failed", str(NAME), 4, raised.value.diagnosis)


def test_a_probe_beyond_its_demand_leaves_nothing_behind() -> None:
    w = world(measured={**MEASURED, "direct": 0.2})
    with pytest.raises(RealizationFailed) as raised:
        asyncio.run(realize(w.host, REQUEST))
    assert raised.value.diagnosis == [
        "BND-PROBE: the probe of flow ins-forecast took 0.2 s, beyond its demand PT0.1S"
    ]
    assert held(w) == NOTHING


def test_a_workload_not_ready_in_time_leaves_nothing_behind() -> None:
    w = world(not_ready=[f"{GEN}-de"])
    with pytest.raises(RealizationFailed) as raised:
        asyncio.run(realize(w.host, REQUEST))
    assert raised.value.diagnosis[0].startswith("capabilitiesDeployed: a workload was not ready in time")
    assert held(w) == NOTHING


# What is checked before anything is created


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ("another key", "the key"),
        ("another AI/ML domain", "the agent host holds no keys of the AI/ML domain aiml-2"),
        ("another request", "the grant's sub is '0043', where '0042' is expected"),
        (
            "another reference",
            "the grant's reference is 'grt-0043', where the request's 'grt-0042' is expected",
        ),
        ("another descriptor", "the grant's descriptor is"),
        ("expired", "the grant has expired"),
        ("issued in the future", "the grant is issued in the future"),
        ("a signature altered", "the signature does not verify"),
    ],
)
def test_a_grant_that_does_not_hold_is_refused_before_anything_is_created(change: str, expected: str) -> None:
    grant, signer = GRANT, SIGNER
    if change == "another key":
        signer = LocalSigner.generate()
    elif change == "another AI/ML domain":
        grant = replace(GRANT, registry="aiml-2")
    elif change == "another request":
        grant = replace(GRANT, request="0043")
    elif change == "another reference":
        grant = replace(GRANT, ref="grt-0043")
    elif change == "another descriptor":
        grant = replace(GRANT, descriptor="sha256:" + "b" * 64)
    elif change == "expired":
        grant = replace(GRANT, expires=NOW - 3600)
    elif change == "issued in the future":
        grant = replace(GRANT, issued=NOW + 3600)
    signed = asyncio.run(sign_grant(grant, signer))
    if change == "a signature altered":
        head, payload, signature = signed["signature"].split(".")
        altered = ("B" if signature[0] == "A" else "A") + signature[1:]
        signed = {**signed, "signature": f"{head}.{payload}.{altered}"}
    w = world()
    with pytest.raises(RealizationFailed) as raised:
        asyncio.run(realize(w.host, replace(REQUEST, grant=signed)))
    assert any(d.startswith(expected) for d in raised.value.diagnosis), raised.value.diagnosis
    assert w.faults.count == 0 and held(w) == NOTHING


def test_the_grant_verifies_and_gives_its_claims() -> None:
    digest = content_hash(DESCRIPTOR)
    verified = verify_grant(
        SIGNED, KEYS, request="0042", instance=str(NAME), generation=4, descriptor=digest, now=NOW
    )
    assert verified == GRANT
    with pytest.raises(GrantRefused) as raised:
        verify_grant(
            {"registry": "aiml-1"},
            KEYS,
            request="0042",
            instance=str(NAME),
            generation=4,
            descriptor="",
            now=NOW,
        )
    assert raised.value.reasons == ["a grant names its registry, its reference and its signature"]


@settings(max_examples=25, deadline=None)
@given(generation=st.integers(min_value=1, max_value=10_000))
def test_fw_9_1_the_grant_names_the_request_and_holds_for_every_generation_the_dmo_assigns(
    generation: int,
) -> None:
    """[FW] 9.1: the DMO assigns the instance its generations, so the grant, which answers the admission
    request, names no generation, and verifies for each one the DMO assigned the instance."""
    claims = jws.claims_of(SIGNED["signature"])
    assert claims["sub"] == "0042" and claims["jti"] == "grt-0042" and "gen" not in claims
    verified = verify_grant(
        SIGNED,
        KEYS,
        request="0042",
        instance=str(NAME),
        generation=generation,
        descriptor=content_hash(DESCRIPTOR),
        now=NOW,
    )
    assert verified.generation == generation and verified.request == "0042"


def test_a_request_that_cannot_be_realized_is_refused_with_every_problem_before_anything_is_created() -> None:
    descriptor = copy.deepcopy(DESCRIPTOR)
    descriptor["deployment"]["ae"]["replicas"] = 2
    descriptor["actionSpace"][0]["bounds"]["power"] = {"min": 1}
    descriptor["integrity"]["contentHash"] = content_hash(descriptor)
    signed = asyncio.run(
        sign_grant(replace(GRANT, descriptor=descriptor["integrity"]["contentHash"]), SIGNER)
    )
    placement = replace(
        PLACEMENT, transport={k: v for k, v in PLACEMENT.transport.items() if k != "int-actions"}
    )
    w = world()
    with pytest.raises(RealizationFailed) as raised:
        asyncio.run(
            realize(w.host, replace(REQUEST, descriptor=descriptor, grant=signed, placement=placement))
        )
    assert raised.value.diagnosis == [
        "the action space bounds power, which transport/action/set-modulation-profile@1.1.0 lacks",
        "the capabilities of the pod ms-ae declare different replicas",
        "the placement allots flow int-actions no latency",
    ]
    assert w.faults.count == 0 and held(w) == NOTHING
    tampered = copy.deepcopy(DESCRIPTOR)
    tampered["functions"]["de"]["parameters"]["risk_threshold"] = 0.9
    with pytest.raises(RealizationFailed) as raised:
        asyncio.run(realize(w.host, replace(REQUEST, descriptor=tampered)))
    assert raised.value.diagnosis[0] == "the descriptor's content hash is not the one it carries"


def test_a_real_time_agent_is_refused_where_the_site_names_no_rust_runtime() -> None:
    """A site whose configuration names no image of the Rust runtime refuses an agent placed in the real-time
    class before anything is created, naming why; a site with it raises no such problem."""
    placement = replace(PLACEMENT, latency_class="realTime")
    problem = (
        "an agent of the latency class realTime runs on the Rust runtime, and the site names no image of it "
        "(platform.runtimeImages.rt)"
    )
    w = world()
    python_only = replace(PLATFORM, runtime_images={"python": PLATFORM.runtime_images["python"]})
    with pytest.raises(RealizationFailed) as raised:
        asyncio.run(realize(replace(w.host, platform=python_only), replace(REQUEST, placement=placement)))
    assert problem in raised.value.diagnosis
    assert w.faults.count == 0 and held(w) == NOTHING
    w = world()
    with pytest.raises(RealizationFailed) as raised:  # the declared class refuses it, the runtime is there
        asyncio.run(realize(w.host, replace(REQUEST, placement=placement)))
    assert problem not in raised.value.diagnosis and raised.value.diagnosis
    assert held(w) == NOTHING


def test_fw_3_8_a_lowered_class_is_a_warning_of_the_resolved_configuration() -> None:
    """[FW] 3.8: an agent its class policy lets run in a lower class is realized with the lowering recorded as
    a warning in the resolved configuration; one whose policy keeps the declared class is refused, and so is a
    placement faster than the declared class."""
    lowered = replace(PLACEMENT, budget="PT12S")
    w = world()
    record = asyncio.run(realize(w.host, replace(REQUEST, placement=lowered)))
    assert record.warnings == [
        "the agent is lowered to nonRealTime with the loop budget PT12S, declared nonRealTime with PT5S, as "
        "its class policy accepts ([FW] 3.8)"
    ]
    kept = json.loads(found(w, "ConfigMap", record.id)["data"]["record.json"])
    assert kept["warnings"] == record.warnings and w.reports.events[-1][3] == record.to_json()

    descriptor = copy.deepcopy(DESCRIPTOR)
    descriptor["operations"]["classPolicy"] = "requireDeclared"
    descriptor["integrity"]["contentHash"] = content_hash(descriptor)
    signed = asyncio.run(
        sign_grant(replace(GRANT, descriptor=descriptor["integrity"]["contentHash"]), SIGNER)
    )
    for placement, expected in (
        (
            lowered,
            "the placement lowers the agent to nonRealTime with the loop budget PT12S, which its class "
            "policy requireDeclared does not accept ([FW] 3.8)",
        ),
        (
            replace(PLACEMENT, latency_class="nearRealTime"),
            "the placement's latency class nearRealTime is faster than the declared nonRealTime",
        ),
    ):
        w = world()
        with pytest.raises(RealizationFailed) as raised:
            asyncio.run(
                realize(w.host, replace(REQUEST, descriptor=descriptor, grant=signed, placement=placement))
            )
        assert raised.value.diagnosis == [expected]
        assert w.faults.count == 0 and held(w) == NOTHING


def test_each_pod_runs_at_the_tier_its_placement_gives_it_or_nothing_is_created() -> None:
    """The pods run where the feasibility answer found the latencies the placement allots: the one tier the
    placement gives a pod's capabilities, a tier each of them allows."""
    for tiers, expected in (
        (
            {"ms": "edge", "ae": "regional", "de": "regional", "act": "regional"},
            ["the placement puts the pod ms-ae at edge and regional"],
        ),
        (
            {"ms": "edge", "ae": "edge", "de": "edge", "act": "regional", "twin": "central"},
            [
                "the placement gives a tier to twin, which the agent does not realize",
                "the placement puts the pod de at edge, which de does not allow",
            ],
        ),
        ({"ms": "edge", "ae": "edge", "de": "regional"}, ["the placement gives act no tier"]),
    ):
        w = world()
        with pytest.raises(RealizationFailed) as raised:
            asyncio.run(realize(w.host, replace(REQUEST, placement=replace(PLACEMENT, tiers=tiers))))
        assert raised.value.diagnosis == expected
        assert w.faults.count == 0 and held(w) == NOTHING


def test_an_instance_realized_already_is_not_realized_twice() -> None:
    w = world()
    asyncio.run(realize(w.host, REQUEST))
    before = held(w)
    with pytest.raises(RealizationFailed) as raised:
        asyncio.run(realize(w.host, REQUEST))
    assert raised.value.diagnosis == [f"{NAME} is realized already, at generation 4"]
    assert held(w) == before


# [FW] 9.6.1 and 3.11, the generations apart


def streamed() -> Request:
    """The reference agent with each capability a pod of its own, so that its observations go over the stream
    layer, whose topics and access lists two generations of the instance meet on."""
    descriptor = copy.deepcopy(DESCRIPTOR)
    descriptor["deployment"]["groups"] = []
    descriptor["integrity"]["contentHash"] = content_hash(descriptor)
    signed = asyncio.run(
        sign_grant(replace(GRANT, descriptor=descriptor["integrity"]["contentHash"]), SIGNER)
    )
    return replace(REQUEST, descriptor=descriptor, grant=signed)


STREAMED = streamed()


def of_generation(w: World, generation: int) -> dict[tuple[str, str, str], dict[str, Any]]:
    """The objects of one generation of the instance in the cluster, each as it is now."""
    return {
        key: copy.deepcopy(o)
        for key, o in w.cluster.objects.items()
        if (o["metadata"].get("labels") or {}).get(GENERATION) == str(generation)
    }


def users_of(w: World) -> dict[str, list[str]]:
    """The access lists of the instance's KafkaUsers, each entry as canonical JSON."""
    return {
        name: sorted(json.dumps(a, sort_keys=True) for a in o["spec"]["authorization"]["acls"])
        for name, o in by_kind(w, "KafkaUser").items()
    }


def moved(acls: list[str], old: int, new: int) -> list[str]:
    """The access lists of one generation as another generation's bindings need them."""
    return sorted(a.replace(f".g{old}.", f".g{new}.").replace(f"-g{old}-", f"-g{new}-") for a in acls)


@settings(max_examples=12, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(st.lists(st.integers(min_value=1, max_value=10_000), min_size=2, max_size=2, unique=True))
def test_fw_9_6_1_a_generation_realized_beside_another_shares_only_what_the_instance_holds(
    generations: list[int],
) -> None:
    """[FW] 9.6.1 and 3.11: a new generation is realized and gated beside the incumbent, which keeps its
    authority until then. Whichever two generations of an instance the agent host realizes side by side,
    each holds objects of its own, named by its generation, and leaves the other's as they were: they share
    the instance's topic on the bus, its workload identities, each generation's pods selected by entries of
    their own, and one KafkaUser per capability, whose access lists hold what both generations' bindings need.
    Terminating one leaves the other whole; terminating both leaves nothing the instance shares."""
    first, second = sorted(generations)  # the replacement's generation is the newer
    w = world()
    asyncio.run(realize(w.host, replace(STREAMED, generation=first)))
    alone, users_alone = of_generation(w, first), users_of(w)
    entries_alone = copy.deepcopy(w.identities.entries)
    assert users_alone and all(users_alone.values()), "the observations go over the stream layer"

    asyncio.run(realize(w.host, replace(STREAMED, generation=second)))  # beside the one in service

    assert of_generation(w, first) == alone, "the second generation left the first's objects as they were"
    beside = of_generation(w, second)
    assert {name for _, _, name in beside} == {
        name.replace(f"-g{first}", f"-g{second}") for _, _, name in alone
    }, "the second generation holds the first's objects under names of its own"
    assert users_of(w) == {
        name: sorted({*acls, *moved(acls, first, second)}) for name, acls in users_alone.items()
    }, "each capability's access list holds what both generations' bindings need"
    for spiffe_id, selectors in w.identities.entries.items():
        assert selectors[0] == entries_alone[spiffe_id][0] and len(selectors) == 2
        accounts = [s for s in selectors[1] if s.startswith("k8s:sa:")]
        assert accounts and all(f"-g{second}-" in a for a in accounts), "the second generation's own pods"
        assert all(f"-g{second}-" in d for d in w.identities.dns_names[spiffe_id][1])
    topic = agent_topic(NAME)
    assert topic in w.bus.topics

    start = w.faults.count
    asyncio.run(terminate(w.host, NAME, first))
    ended = w.faults.log[start:]
    assert f"retire {NAME}" in ended and f"deregister {NAME}" not in ended, (
        "the second keeps its registration"
    )
    assert of_generation(w, second) == beside, "terminating the first generation leaves the second whole"
    assert sorted(f"{k}/{n}" for k, _, n in of_generation(w, first)) == [
        f"AgentInstance/{RESOURCE}-g{first}",
        f"ConfigMap/rc-{RESOURCE}-g{first}",
    ]
    assert users_of(w) == {name: moved(acls, first, second) for name, acls in users_alone.items()}
    assert all(len(selectors) == 1 for selectors in w.identities.entries.values())
    assert topic in w.bus.topics, "the topic stays while another generation holds it"

    start = w.faults.count
    asyncio.run(terminate(w.host, NAME, second))
    assert f"deregister {NAME}" in w.faults.log[start:], "the last generation ends the instance at the fabric"
    assert users_of(w) == {} and w.identities.entries == {} and topic not in w.bus.topics


# [FW] 3.5.20, all or nothing


def changes_of_a_realization() -> int:
    w = world()
    asyncio.run(realize(w.host, REQUEST))
    return w.faults.count


CHANGES = changes_of_a_realization()


def settle(w: World) -> None:
    """Runs sweep() until nothing is left, as the agent host does after a failed realization."""
    for _ in range(5):
        if not asyncio.run(sweep(w.host, NAME, 4)):
            return
    raise AssertionError("sweep() left entries five times over")


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(st.sets(st.integers(min_value=1, max_value=CHANGES + 20), min_size=1, max_size=3))
def test_fw_3_5_20_a_failure_at_any_change_leaves_nothing_behind(positions: set[int]) -> None:
    """[FW] 3.5.20: the services an agent needs are instantiated all or nothing. Whichever changes fail, the
    realization completes, or it removes everything it created; what it could not remove it names, and
    sweep() removes it."""
    w = world(Faults(at=positions))
    try:
        record = asyncio.run(realize(w.host, REQUEST))
    except RealizationFailed as failed:
        assert failed.diagnosis
        if failed.left:
            settle(w)
        assert held(w) == NOTHING
        assert w.secrets.leases == {(str(NAME), 3)}
        return
    assert min(positions) > CHANGES
    assert [e.kind for e in record.entries] == ENTRIES and all(e.state == "open" for e in record.entries)


def test_a_failed_realization_left_behind_is_swept_by_the_next_attempt() -> None:
    w = world(Faults(always=["delete Capability"]))
    w.cluster.not_ready.add(f"{GEN}-act")
    with pytest.raises(RealizationFailed) as raised:
        asyncio.run(realize(w.host, REQUEST))
    assert raised.value.left == [
        f"capability {GEN}-{c}: delete Capability/{GEN}-{c}" for c in ("act", "de", "ae", "ms")
    ]
    assert found(w, "AgentInstance", GEN)["status"]["phase"] == "Failed"
    assert found(w, "AgentInstance", GEN)["status"]["conditions"][0]["reason"] == ("capabilitiesDeployed")
    kept = json.loads(found(w, "ConfigMap", f"rc-{RESOURCE}-g4")["data"]["record.json"])
    assert [(e["kind"], e["state"]) for e in kept["entries"]] == [("capability", "failed")] * 4
    w.faults.always.clear()
    w.cluster.not_ready.clear()
    start = w.faults.count
    record = asyncio.run(realize(w.host, REQUEST))
    assert [e.kind for e in record.entries] == ENTRIES
    assert found(w, "AgentInstance", GEN)["status"]["phase"] == "Gating"
    assert f"delete AgentInstance/{GEN}" not in w.faults.log[start:], (
        "the realization takes the AgentInstance over: removed, the operator's finalizer would sweep it later"
    )


def test_a_replacement_is_realized_beside_one_generation_in_service_alone() -> None:
    """[FW] 9.6.1: a new generation is realized beside the one in service; while a replacement stands
    beside it, or the one in service is terminating, a further generation is refused, and so is one as new
    as a generation held."""
    w = world()
    asyncio.run(realize(w.host, replace(REQUEST, generation=4)))
    asyncio.run(realize(w.host, replace(REQUEST, generation=5)))
    for generation, expected in (
        (6, [f"{NAME} is realized already, at generation 4", f"{NAME} is realized already, at generation 5"]),
        (5, [f"{NAME} is realized already, at generation 5"]),
    ):
        with pytest.raises(RealizationFailed) as raised:
            asyncio.run(realize(w.host, replace(REQUEST, generation=generation)))
        assert raised.value.diagnosis == expected and raised.value.left == []
    asyncio.run(terminate(w.host, NAME, 5))
    del w.cluster.objects[("AgentInstance", SITE.namespace, f"{RESOURCE}-g5")]  # as the lifecycle ends it
    found(w, "AgentInstance", GEN)["status"]["phase"] = "Terminating"
    with pytest.raises(RealizationFailed) as terminating:
        asyncio.run(realize(w.host, replace(REQUEST, generation=6)))
    assert terminating.value.diagnosis == [f"{NAME} is realized already, at generation 4"]


LIFECYCLE = st.lists(
    st.tuples(st.sampled_from(["realize", "terminate"]), st.integers(min_value=1, max_value=5)), max_size=7
)


@settings(max_examples=30, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(LIFECYCLE)
def test_fw_9_6_1_a_generation_is_realized_beside_a_single_one_in_service(
    steps: list[tuple[str, int]],
) -> None:
    """[FW] 9.6.1: over generated realizations and terminations of an instance's generations, a generation is
    realized only where no generation as new is realized and at most one older one is, in service; the
    agent host holds at most two generations in service, and a realization, realized or refused, leaves the
    other generations' objects as they were."""
    w = world()
    for kind, generation in steps:
        phases = {
            int(o["spec"]["generation"]): (o.get("status") or {}).get("phase")
            for o in by_kind(w, "AgentInstance").values()
        }
        before = {g: of_generation(w, g) for g in phases}
        if kind == "realize":
            realized = [g for g, phase in phases.items() if phase in RUNNING]
            older = [g for g in realized if g < generation]
            allowed = all(g < generation for g in realized) and len(older) <= 1
            allowed = allowed and all(phases[g] in IN_SERVICE for g in older)
            try:
                asyncio.run(realize(w.host, replace(REQUEST, generation=generation)))
            except RealizationFailed as failed:
                assert not allowed, failed.diagnosis
            else:
                assert allowed
            for g in realized:
                assert of_generation(w, g) == before[g], f"generation {g} left as it was"
        elif phases.get(generation) in IN_SERVICE:
            asyncio.run(terminate(w.host, NAME, generation))
            del w.cluster.objects[("AgentInstance", SITE.namespace, f"{RESOURCE}-g{generation}")]
            for g in phases:
                if g != generation:
                    assert of_generation(w, g) == before[g], f"generation {g} left as it was"
        serving = [
            o
            for o in by_kind(w, "AgentInstance").values()
            if (o.get("status") or {}).get("phase") in IN_SERVICE
        ]
        assert len(serving) <= 2


def test_two_instances_of_one_descriptor_are_realized_side_by_side_and_end_apart() -> None:
    """Two instances of one descriptor in the agents' namespace: each holds its own objects, generations,
    topic, identities and access lists, and the termination of one leaves the other whole."""
    other = InstanceName.assigned("tx-1", "example.link-assurance", "aiml-1", "0043")
    theirs_named = f"{other.descriptor_name}-{other.local_id}"
    descriptor = STREAMED.descriptor["integrity"]["contentHash"]
    grant = replace(GRANT, ref="grt-0043", request="0043", instance=str(other), descriptor=descriptor)
    w = world()
    asyncio.run(realize(w.host, STREAMED))
    asyncio.run(
        realize(
            w.host,
            replace(
                STREAMED,
                instance=other,
                generation=1,
                admission="0043",
                grant=asyncio.run(sign_grant(grant, SIGNER)),
            ),
        )
    )
    theirs = {k: copy.deepcopy(o) for k, o in w.cluster.objects.items() if other.resource_name in k[2]}
    assert theirs and agent_topic(other) in w.bus.topics
    assert any(theirs_named in i for i in w.identities.entries)
    asyncio.run(terminate(w.host, NAME, 4))
    assert {k: o for k, o in w.cluster.objects.items() if other.resource_name in k[2]} == theirs
    assert agent_topic(other) in w.bus.topics and agent_topic(NAME) not in w.bus.topics
    assert w.identities.entries and all(theirs_named in i for i in w.identities.entries)


# Termination, [FW] 3.5.1


def test_termination_leaves_the_resolved_configuration_empty() -> None:
    w = world(unresolved=["txn-0042-17"])
    asyncio.run(realize(w.host, REQUEST))
    start = w.faults.count
    record = asyncio.run(terminate(w.host, NAME, 4))
    assert record.empty
    kept = json.loads(found(w, "ConfigMap", f"rc-{RESOURCE}-g4")["data"]["record.json"])
    assert kept == {
        "id": f"rc-{RESOURCE}-g4",
        "instance": str(NAME),
        "generation": 4,
        "warnings": [],
        "entries": [],
    }
    assert held(w) == {**NOTHING, "objects": [f"AgentInstance/{GEN}", f"ConfigMap/rc-{RESOURCE}-g4"]}
    status = found(w, "AgentInstance", GEN)["status"]
    assert (status["phase"], status["authorityState"]) == ("Terminated", "terminated")
    assert w.fabric.registered == set() and w.fabric.retired == {(str(NAME), 4)}
    assert w.secrets.leases == {(str(NAME), 3)}
    assert w.reports.events[-1] == (
        "terminated",
        str(NAME),
        4,
        {
            "instance": str(NAME),
            "generation": 4,
            "domains": {"tx-1": "deactivated"},
            "unresolved": ["txn-0042-17"],
            "complete": True,
        },
    )
    suspension = [e for e in w.reports.events if e[0] == "authorityChanged"]
    assert suspension == [
        (
            "authorityChanged",
            str(NAME),
            4,
            {
                "from": "admittedNotActive",
                "to": "suspended",
                "cause": "DEM-LIFECYCLE",
                "version": 2,
                "at": "2026-11-30T00:53:20Z",
            },
        )
    ]
    log = w.faults.log[start:]
    assert log[:3] == [
        f"status AgentInstance/{GEN}",
        f"replace AuthorityCopy/{GEN}",
        f"settle {NAME}",
    ]
    assert log[3] == f"release {RESOURCE}-g4-s2"
    assert log.index(f"revoke {NAME}") < log.index(f"deregister {NAME}") < log.index(f"retire {NAME}")
    assert log.index(f"retire {NAME}") < log.index(f"delete topic unity6g.agent.{RESOURCE}")
    assert log[-3:] == [
        f"delete topic unity6g.agent.{RESOURCE}",
        f"apply ConfigMap/rc-{RESOURCE}-g4",
        f"status AgentInstance/{GEN}",
    ]
    releases = [line for line in log if line.startswith("release")]
    assert releases == [f"release {RESOURCE}-g4-s{i}" for i in (2, 3, 1, 0)]


def test_a_binding_that_cannot_close_stays_with_its_error_until_termination_runs_again() -> None:
    w = world()
    asyncio.run(realize(w.host, REQUEST))
    w.faults.always.add(f"delete Binding/{GEN}-int-actions")
    with pytest.raises(TerminationIncomplete) as raised:
        asyncio.run(terminate(w.host, NAME, 4))
    assert raised.value.left == [f"binding {GEN}-int-actions: BND-CLOSE: delete Binding/{GEN}-int-actions"]
    assert w.reports.events[-1][3]["complete"] is False
    assert w.bus.topics, "the topic stays until every entry is closed"
    w.faults.always.clear()
    assert asyncio.run(terminate(w.host, NAME, 4)).empty
    assert held(w)["objects"] == [f"AgentInstance/{GEN}", f"ConfigMap/rc-{RESOURCE}-g4"]


def terminated(w: World) -> Record:
    """Runs the termination until it completes, as the agent host runs a stopped one again."""
    for _ in range(5):
        with contextlib.suppress(TerminationIncomplete, Injected):
            return asyncio.run(terminate(w.host, NAME, 4))
    raise AssertionError("termination did not complete in five runs")


@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(st.sets(st.integers(min_value=1, max_value=120), min_size=1, max_size=3))
def test_fw_3_5_1_termination_closes_every_entry_of_the_resolved_configuration(positions: set[int]) -> None:
    """[FW] 3.5.1: the resolved configuration records everything created for an instance, and termination
    closes it entry by entry. Whichever changes of a termination fail, running it again leaves the record
    empty and nothing of the instance but its AgentInstance and its empty record."""
    w = world()
    asyncio.run(realize(w.host, REQUEST))
    w.faults.at = {w.faults.count + p for p in positions}
    record = terminated(w)
    assert record.empty
    assert held(w) == {**NOTHING, "objects": [f"AgentInstance/{GEN}", f"ConfigMap/rc-{RESOURCE}-g4"]}
    assert w.fabric.retired == {(str(NAME), 4)} and w.fabric.registered == set()
    assert w.secrets.leases == {(str(NAME), 3)}


def test_the_catalog_holds_the_binding_managers_reason_codes() -> None:
    from pathlib import Path

    catalog = load(Path(__file__).resolve().parents[1] / "catalog")
    codes = {e["code"] for e in catalog.entries.values() if e["kind"] == "ReasonCode"}
    assert {"BND-NO-KIND", "BND-SCHEMA", "BND-PROBE", "BND-CLOSE"} <= codes
    assert not catalog.findings
