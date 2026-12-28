"""Work item 1.9, the agent host: its custom resources (u6g_agenthost.crds) and the runtime configuration of
each capability it realizes (u6g_agenthost.configuration).

- The definitions under crds/ are those the module writes, with the fields of Annex A.4, and resources of the
  reference agent validate against them while resources of other forms are refused.
- The reference agent's runtime configurations resolve from its descriptor, the catalog, the instance, the
  placement and the site: they are the examples of examples/contracts/runtime, each metric of the Monitoring
  System's from the first source the catalog's entry names among those the agent declares.
- What the resolution refuses, every problem at once.
- [FW] 3.7.3: the deadlines of the loop fit its budget, each at least its capability's declared latency (a
  property test)."""

import copy
from dataclasses import replace
from pathlib import Path
from typing import Any

import jsonschema
import pytest
import yaml
from hypothesis import given, settings
from hypothesis import strategies as st
from u6g.names import InstanceName
from u6g_agenthost.__main__ import main, render
from u6g_agenthost.configuration import (
    IndexCatalog,
    Instance,
    Placement,
    ResolutionError,
    Site,
    binding_name,
    check_deadlines,
    realized,
    resolve,
    service_address,
    state_prefix,
)
from u6g_agenthost.crds import API_VERSION, KINDS, definition, file_name, schema_of
from u6g_catalog.build import load

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples" / "contracts"
CATALOG = IndexCatalog(load(ROOT / "catalog").entries)
DESCRIPTOR: dict[str, Any] = yaml.safe_load((EXAMPLES / "descriptor" / "link-assurance.yaml").read_text())
CONFIGS = {
    c: yaml.safe_load((EXAMPLES / "runtime" / f"runtime-config.{c}.yaml").read_text())
    for c in ("ms", "ae", "de", "act")
}
NAME = InstanceName.assigned("tx-1", "example.link-assurance", "aiml-1", "0042")
"""The instance the domain assigns the AI/ML domain aiml-1's admission request 0042 ([FW] 9.1)."""
assert str(NAME) == "tx-1/example.link-assurance/0042-88e3ed9f"
SITE = Site(
    domain="tx-1",
    trust_domain="unity6g.example",
    namespace="u6g-agents",
    authority="agenthost.u6g-system.svc:8443",
    lease="PT5S",
    fabric="mediator.u6g-system.svc:8443",
    state="rediss://valkey.u6g-system.svc:6379/0",
    telemetry="http://otel-collector.u6g-system.svc:4317",
    stream_layer=CONFIGS["ms"]["streamLayer"]["address"],
    sampling=0.1,
    sources={
        "transport/source/sdn-monitoring@1.0.0": "sdn-telemetry",
        "transport/source/sdn-device-state@2.0.0": "sdn-device-state",
        "transport/source/radio-counters@1.3.0": "radio-counters",
    },
    adapters={
        "transport/source/sdn-monitoring@1.0.0": CONFIGS["ms"]["monitoring"]["sources"][0]["settings"],
        "transport/source/sdn-device-state@2.0.0": CONFIGS["ms"]["monitoring"]["sources"][1]["settings"],
        "transport/source/radio-counters@1.3.0": {},
        "transport/binding/tfs-nbi@2.0.0": CONFIGS["act"]["actuation"]["settings"],
    },
    feature_store=CONFIGS["ae"]["analytics"]["featureStore"],
    feature_store_reach=[
        {
            "to": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "u6g-aiml"}}}],
            "ports": [{"protocol": "TCP", "port": 6566}, {"protocol": "TCP", "port": 6572}],
        }
    ],
)
INSTANCE = Instance(NAME, 4, CONFIGS["ms"]["monitoring"]["scope"])
PLACEMENT = Placement(
    "nonRealTime",
    {"ms": "PT0.2S", "ae": "PT0.4S", "de": "PT2S", "act": "PT2S"},
    "PT0.5S",
    {"obs-links": "PT0.05S", "ins-forecast": "PT0.1S", "int-actions": "PT0.1S", "out-feedback": "PT0.1S"},
    "PT5S",
    {"ms": "edge", "ae": "edge", "de": "regional", "act": "regional"},
)
FIELDS = {
    "AgentInstance": (
        {"instance", "descriptor", "grant", "owner", "values", "generation", "endpoints", "operation"},
        {"phase", "authorityState", "ceiling", "gate", "resolvedConfiguration", "conditions"},
    ),
    "Capability": (
        {
            "instance",
            "capability",
            "images",
            "runtimeKind",
            "placement",
            "replicas",
            "resources",
            "deadline",
            "logicState",
            "isolation",
            "configRef",
        },
        {"ready", "readiness", "measured"},
    ),
    "Binding": (
        {"instance", "flow", "kind", "producer", "consumer", "schema", "delivery", "demands"},
        {"state", "realized", "version", "measured", "error"},
    ),
    "AuthorityCopy": (
        {
            "instance",
            "generation",
            "state",
            "ceiling",
            "band",
            "controlScope",
            "narrowedBounds",
            "liveGrants",
            "scopeViewVersion",
            "lease",
            "version",
            "lastRaise",
            "changed",
            "cause",
        },
        {"watchers"},
    ),
    "Hold": (
        {"kind", "object", "parameter", "holder", "cause", "start", "reviewInterval", "detected"},
        {"affected", "fabric", "signal", "released"},
    ),
    "Delegation": (
        {
            "id",
            "version",
            "globalAgent",
            "objective",
            "scope",
            "capabilities",
            "envelope",
            "reports",
            "requiredForActivation",
            "degradedAllowed",
            "validUntil",
            "phase",
        },
        {"answer", "localInstance", "lastReport"},
    ),
}
"""The fields of each resource in Annex A.4, and the AuthorityCopy's changed and cause, which its snapshot
carries (Section 15.3)."""
DIGEST = "sha256:" + "a" * 64


def resource(kind: str, spec: dict[str, Any], status: dict[str, Any] | None = None) -> dict[str, Any]:
    found: dict[str, Any] = {
        "apiVersion": API_VERSION,
        "kind": kind,
        "metadata": {"name": "tx-1-link-assurance-0042-88e3ed9f", "namespace": "u6g-agents"},
        "spec": spec,
    }
    if status is not None:
        found["status"] = status
    return found


REFERENCE: dict[str, dict[str, Any]] = {
    "AgentInstance": resource(
        "AgentInstance",
        {
            "instance": str(NAME),
            "descriptor": {
                "ref": "oci://harbor.u6g.lab/example/link-assurance@" + DIGEST,
                "id": "example.link-assurance",
                "version": "1.4.2",
                "digest": DESCRIPTOR["integrity"]["contentHash"],
            },
            "grant": {"registry": "aiml-1", "ref": "grt-0042", "signature": "eyJ..sig"},
            "owner": {"kind": "local", "aimlDomain": "aiml-1"},
            "values": {
                "objectives": {"link-availability": 0.99999},
                "scope": CONFIGS["ms"]["monitoring"]["scope"],
            },
            "generation": 4,
            "endpoints": [],
            "operation": {"kind": "none"},
        },
        {
            "phase": "Gating",
            "authorityState": "admittedNotActive",
            "ceiling": "closedLoopFull",
            "resolvedConfiguration": {"ref": "rc-0042-4"},
            "conditions": [
                {
                    "type": "Realized",
                    "status": "True",
                    "reason": "realized",
                    "lastTransitionTime": "2026-12-07T15:00:00Z",
                }
            ],
        },
    ),
    "Capability": resource(
        "Capability",
        {
            "instance": "tx-1-link-assurance-0042-88e3ed9f",
            "capability": "de",
            "images": {"runtime": DIGEST, "logic": CONFIGS["de"]["logic"]["image"]},
            "runtimeKind": "python",
            "placement": {"tiers": ["regional"], "group": "tx-1-link-assurance-0042-88e3ed9f-de"},
            "replicas": 1,
            "resources": {"cpu": "500m", "memory": "512Mi"},
            "deadline": "PT2S",
            "logicState": "retained",
            "isolation": "runc",
            "configRef": "tx-1-link-assurance-0042-88e3ed9f-de-g4",
        },
        {
            "ready": True,
            "measured": {"p99": "PT0.0012S", "overruns": 0, "logicRestarts": 0, "at": "2026-12-07T15:00:00Z"},
        },
    ),
    "Binding": resource(
        "Binding",
        {
            "instance": "tx-1-link-assurance-0042-88e3ed9f",
            "flow": "obs-links",
            "kind": "dataContinuum",
            "producer": {"capability": "ms"},
            "consumer": {"capability": "ae"},
            "schema": {
                "subject": "transport/contract/link-observation",
                "version": "2.2.0",
                "accepts": ">=2.2 <3",
            },
            "delivery": "atMostOnce",
            "demands": {"rate": "50/s", "freshness": "PT2S"},
        },
        {"state": "Recorded", "realized": {"stream": "u6g.flow.tx-1-link-assurance-0042-88e3ed9f.obs-links"}},
    ),
    "AuthorityCopy": resource(
        "AuthorityCopy",
        {
            "instance": "tx-1/example.link-assurance/0042-88e3ed9f",
            "generation": 4,
            "state": "admittedNotActive",
            "ceiling": "closedLoopFull",
            "band": {"name": "standard", "rank": 2},
            "controlScope": {
                "objects": {"mw-link": ["link-0041", "link-0042", "link-0057"]},
                "held": ["link-0041/transport/param/modulation-profile@1.0.0"],
            },
            "narrowedBounds": [
                {
                    "actionType": "transport/action/set-tx-power@1.0.0",
                    "parameter": "powerDbm",
                    "max": 20,
                    "cause": "x",
                }
            ],
            "liveGrants": [],
            "scopeViewVersion": 37,
            "lease": "PT5S",
            "version": 1,
        },
        {"watchers": [{"capability": "de", "version": 1, "since": "2026-12-07T15:00:00Z"}]},
    ),
    "Hold": resource(
        "Hold",
        {
            "kind": "manual",
            "object": "link-0041",
            "parameter": "modulation-profile",
            "holder": {"person": "operator-1"},
            "cause": {"text": "maintenance", "reasonCode": "HOLD-MANUAL"},
            "start": "2026-12-07T15:00:00Z",
            "reviewInterval": "PT8H",
            "detected": False,
        },
    ),
    "Delegation": resource(
        "Delegation",
        {
            "id": "dlg-0007",
            "version": 1,
            "globalAgent": {
                "instance": "aiml-1/example.e2e/i-0001",
                "generation": 1,
                "owningAimlDomain": "aiml-1",
            },
            "objective": {"kpis": [{"kpi": "link-availability", "target": {"value": 0.999}}]},
            "scope": {"objects": ["link-0041"], "services": []},
            "capabilities": [{"capability": "act", "realize": "new"}],
            "envelope": {"limits": {"powerDbm": {"max": 20}}, "validity": "PT1H"},
            "reports": [{"product": "dc://tx-1/link-status@1.0.0", "cadence": "PT1M"}],
            "phase": "proposed",
        },
        {"answer": {"kind": "accepted", "version": 1, "at": "2026-12-07T15:00:00Z"}},
    ),
}


def validator(kind: str) -> jsonschema.Draft7Validator:
    return jsonschema.Draft7Validator(
        schema_of(kind), format_checker=jsonschema.Draft7Validator.FORMAT_CHECKER
    )


# The custom resources


def test_the_definitions_are_the_module_s_and_hold_the_fields_of_annex_a4(tmp_path: Path) -> None:
    assert sorted(p.name for p in (ROOT / "crds").glob("*.yaml")) == sorted(file_name(k) for k in KINDS)
    for kind in KINDS:
        assert (ROOT / "crds" / file_name(kind)).read_text() == render(kind), kind
        made = definition(kind)
        spec = made["spec"]
        assert (spec["group"], spec["scope"], spec["names"]["kind"]) == (
            "agents.unity6g.io",
            "Namespaced",
            kind,
        )
        version = spec["versions"][0]
        assert (version["name"], version["served"], version["storage"]) == ("v1alpha1", True, True)
        assert version["subresources"] == {"status": {}}
        schema = version["schema"]["openAPIV3Schema"]["properties"]
        assert (set(schema["spec"]["properties"]), set(schema["status"]["properties"])) == FIELDS[kind]
        jsonschema.Draft7Validator.check_schema(schema_of(kind))
    assert main(["crds", "--out", str(tmp_path)]) == 0
    assert sorted(p.name for p in tmp_path.iterdir()) == sorted(file_name(k) for k in KINDS)


def test_resources_of_the_reference_agent_validate_against_their_definitions() -> None:
    for kind, made in REFERENCE.items():
        errors = list(validator(kind).iter_errors(made))
        assert not errors, (kind, [e.message for e in errors])


@pytest.mark.parametrize(
    ("kind", "path", "value", "expected"),
    [
        ("AgentInstance", ["spec", "descriptor", "digest"], "sha256:5c0d", "does not match"),
        ("AgentInstance", ["spec", "owner", "kind"], "regional", "is not one of"),
        ("AgentInstance", ["spec", "generation"], 0, "is less than the minimum"),
        ("AgentInstance", ["status", "authorityState"], "closedLoop", "is not one of"),
        ("Capability", ["spec", "deadline"], "2s", "does not match"),
        ("Capability", ["spec", "logicState"], "stateful", "is not one of"),
        (
            "Binding",
            ["spec", "producer"],
            {"capability": "ms", "external": "dc://x"},
            "has too many properties",
        ),
        ("Binding", ["spec", "producer"], {}, "should be non-empty"),
        ("Binding", ["status", "realized", "stream"], "flow.x", "does not match"),
        ("AuthorityCopy", ["spec", "state"], "full", "is not one of"),
        ("Hold", ["spec", "cause", "reasonCode"], "MANUAL", "does not match"),
        ("Hold", ["spec", "start"], "yesterday", "is not a 'date-time'"),
        ("Delegation", ["spec", "capabilities", 0, "realize"], "share", "is not one of"),
    ],
)
def test_resources_of_other_forms_are_refused(kind: str, path: list[Any], value: Any, expected: str) -> None:
    made = copy.deepcopy(REFERENCE[kind])
    node = made
    for key in path[:-1]:
        node = node[key]
    node[path[-1]] = value
    messages = [e.message for e in validator(kind).iter_errors(made)]
    assert any(expected in m for m in messages), messages


def test_a_resource_without_its_required_fields_is_refused() -> None:
    for kind, made in REFERENCE.items():
        for required in schema_of(kind)["properties"]["spec"].get("required", []):
            spoiled = copy.deepcopy(made)
            del spoiled["spec"][required]
            assert any(
                f"'{required}' is a required property" in e.message
                for e in validator(kind).iter_errors(spoiled)
            )


# The runtime configuration


def test_the_reference_agent_s_runtime_configurations_resolve() -> None:
    resolved = resolve(DESCRIPTOR, CATALOG, INSTANCE, PLACEMENT, SITE, endpoints=[])
    assert list(resolved) == ["ms", "ae", "de", "act"]
    for capability in ("ms", "ae", "de", "act"):
        assert resolved[capability] == CONFIGS[capability], capability
    sources = resolved["ms"]["monitoring"]["sources"]
    assert [(s["name"], s["adapter"]) for s in sources] == [
        ("sdn-telemetry", "u6g_adapters_sources.tfs:MonitoringComponent"),
        ("sdn-device-state", "u6g_adapters_sources.tfs:DeviceStateSource"),
    ]
    assert [m["metric"] for m in resolved["ms"]["monitoring"]["metrics"]] == [
        str(m).removeprefix("catalog://") for m in DESCRIPTOR["scope"]["observation"]["metrics"]
    ]
    assert state_prefix(NAME) == CONFIGS["ms"]["state"]["prefix"]
    assert binding_name(NAME, "ms", "ae") == "b-0042-88e3ed9f-ms-ae"
    assert service_address(NAME, 4, "ms", SITE) == CONFIGS["act"]["actuation"]["readBack"]["address"]


REGISTRY = "http://model-registry.u6g-aiml:8080"
ENDPOINT: dict[str, Any] = {
    "hook": "link-fade-forecaster",
    "model": "mlflow://aiml-1/link-fade-forecaster",
    "inference": "http://link-fade-predictor.u6g-aiml",
    "name": "tx-1-link-assurance-0042-88e3ed9f-link-fade-forecaster",
    "digest": "sha256:9b1ec76c91a3cfea2ad8b620dee021c7576a7df723dcfaaeb3756a9d0c0d47e8",
}
"""The endpoint the AI/ML domain raised for the reference instance's model hook, the instance's own."""
SERVING: dict[str, Any] = {"registry": REGISTRY, "endpoints": [ENDPOINT]}


def test_fw_3_5_20_a_model_served_outside_the_logic_takes_the_instances_own_endpoint() -> None:
    """[FW] 3.5.20: a hook the descriptor serves outside the logic gives its pin the model's reference and its
    serving, and the Analytics Engine's settings the endpoint the AI/ML domain raised for the instance, beside
    the site's Model Registry; at the feasibility answer, before the endpoints are raised, none; an embedded
    hook takes none."""
    descriptor = copy.deepcopy(DESCRIPTOR)
    descriptor["modelHooks"][0]["serving"] = "kserve"
    site = replace(SITE, model_registry=REGISTRY, model_serving_reach=[{"ports": [{"port": 8080}]}])
    resolved = resolve(descriptor, CATALOG, INSTANCE, PLACEMENT, site, endpoints=[ENDPOINT])
    analytics = resolved["ae"]["analytics"]
    assert analytics["modelServing"] == SERVING
    (model,) = analytics["models"]
    assert model["serving"] == "kserve" and model["model"] == "mlflow://aiml-1/link-fade-forecaster"
    answered = resolve(descriptor, CATALOG, INSTANCE, PLACEMENT, site, endpoints=None)["ae"]["analytics"]
    assert "modelServing" not in answered
    embedded = resolve(DESCRIPTOR, CATALOG, INSTANCE, PLACEMENT, site, endpoints=[])["ae"]["analytics"]
    assert "modelServing" not in embedded and embedded["models"][0]["serving"] == "embedded"


def test_a_capability_the_agent_does_not_realize_has_no_configuration() -> None:
    descriptor = copy.deepcopy(DESCRIPTOR)
    descriptor["tuple"]["ae"]["mode"] = "delegated"
    descriptor["tuple"]["act"]["mode"] = "none"
    assert realized(descriptor) == ["ms", "de"]
    placement = replace(PLACEMENT, deadlines={"ms": "PT0.2S", "de": "PT2S"})
    assert list(resolve(descriptor, CATALOG, INSTANCE, placement, SITE, endpoints=[])) == ["ms", "de"]


def test_the_decision_engine_reads_the_state_of_the_parameters_its_monitoring_system_reads_back() -> None:
    """Decision of 2026-12-13: the Decision Engine of an agent that realizes its Monitoring System reads its
    targets' state from it, each control parameter whose catalog entry reads it back by the Monitoring
    System's observation under its metric's name; a parameter read back by the controller has no current value
    there, and an agent whose Monitoring System is delegated leaves the state to its site."""
    entries = dict(CATALOG.by_ref)
    queried = copy.deepcopy(dict(entries["transport/param/tx-power@1.0.0"]))
    queried["readBack"] = {"method": "controllerQuery", "metric": queried["readBack"]["metric"]}
    catalog = IndexCatalog({**entries, "transport/param/tx-power@1.0.0": queried})
    resolved = resolve(DESCRIPTOR, catalog, INSTANCE, PLACEMENT, SITE, endpoints=[])
    read = resolved["de"]["decision"]["stateRead"]
    assert read == {
        "address": service_address(NAME, 4, "ms", SITE),
        "parameters": [{"parameter": "transport/param/modulation-profile@1.0.0", "metric": "modulation"}],
    }
    descriptor = copy.deepcopy(DESCRIPTOR)
    descriptor["tuple"]["ms"]["mode"] = "delegated"
    descriptor["tuple"]["ae"]["mode"] = "none"
    descriptor["tuple"]["act"]["mode"] = "none"
    placement = replace(PLACEMENT, deadlines={"de": "PT2S"})
    resolved = resolve(descriptor, CATALOG, INSTANCE, placement, SITE, endpoints=[])
    assert list(resolved) == ["de"] and "stateRead" not in resolved["de"]["decision"]


def spoil(change: str) -> tuple[dict[str, Any], Placement, Site]:
    descriptor = copy.deepcopy(DESCRIPTOR)
    placement, site = PLACEMENT, SITE
    if change == "a source kind without its source in the domain":
        site = Site(
            **{**SITE.__dict__, "sources": {k: v for k, v in SITE.sources.items() if "device-state" not in k}}
        )
    elif change in (
        "a source kind without its adapter's settings",
        "a binding without its adapter's settings",
    ):
        dropped = "sdn-device-state" if change.startswith("a source") else "tfs-nbi"
        site = Site(
            **{**SITE.__dict__, "adapters": {k: v for k, v in SITE.adapters.items() if dropped not in k}}
        )
    elif change == "a metric no declared source serves":
        descriptor["functions"]["ms"]["sources"] = descriptor["functions"]["ms"]["sources"][:1]
    elif change == "a bound the action type lacks":
        descriptor["actionSpace"][0]["bounds"]["power"] = {"min": 1}
    elif change == "an entry the catalog lacks":
        descriptor["actionSpace"][1]["actionType"] = "catalog://transport/action/set-colour@1.0.0"
    elif change == "an entry of another kind":
        descriptor["functions"]["ae"]["insightTypes"][0]["schema"] = "catalog://transport/metric/rsl@1.3.0"
    elif change == "a deadline below its declared latency":
        placement = replace(PLACEMENT, deadlines={**PLACEMENT.deadlines, "ae": "PT0.3S"})
    elif change == "deadlines beyond the loop budget":
        placement = replace(PLACEMENT, deadlines={**PLACEMENT.deadlines, "de": "PT3S"})
    elif change == "a capability without its deadline":
        placement = replace(PLACEMENT, deadlines={k: v for k, v in PLACEMENT.deadlines.items() if k != "act"})
    elif change == "two reason codes of a safe intent":
        descriptor["functions"]["de"]["reasonCodes"].append("DEC-SAFE-UNAVAILABLE-INSIGHT")
    elif change == "a logic without its image":
        descriptor["deployment"]["ms"]["artifact"] = "harbor.u6g.lab/example/link-assurance-ms:latest"
    elif change == "a model hook the descriptor lacks":
        descriptor["functions"]["ae"]["models"] = ["other-forecaster"]
    elif change == "an input flow without its freshness":
        del descriptor["interfaces"]["flows"][0]["freshness"]
    elif change == "a model served outside the logic, and no Model Registry":
        descriptor["modelHooks"][0]["serving"] = "kserve"
    elif change.startswith("a model served outside the logic"):
        descriptor["modelHooks"][0]["serving"] = "kserve"
        site = replace(SITE, model_registry=REGISTRY)
    return descriptor, placement, site


ENDPOINTS: dict[str, list[dict[str, Any]]] = {
    "a model served outside the logic, and no Model Registry": [ENDPOINT],
    "a model served outside the logic without its endpoint": [],
    "a model served outside the logic at an endpoint of another model": [
        {**ENDPOINT, "model": "mlflow://aiml-1/other"}
    ],
    "a model served outside the logic at an endpoint of another digest": [
        {**ENDPOINT, "digest": "sha256:" + "0" * 64}
    ],
    "an endpoint raised for a hook served by the logic": [{**ENDPOINT, "hook": "other-forecaster"}],
}


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ("a source kind without its source in the domain", "the domain has no source of the kind"),
        (
            "a source kind without its adapter's settings",
            "the site gives no settings of the adapter of the source kind "
            "transport/source/sdn-device-state@2.0.0",
        ),
        (
            "a binding without its adapter's settings",
            "the site gives no settings of the adapter of the controller binding "
            "transport/binding/tfs-nbi@2.0.0",
        ),
        (
            "a metric no declared source serves",
            "no source the agent declares serves transport/metric/modulation@1.1.0",
        ),
        ("a bound the action type lacks", "the action space bounds power, which"),
        ("an entry the catalog lacks", "the catalog holds no entry transport/action/set-colour@1.0.0"),
        ("an entry of another kind", "transport/metric/rsl@1.3.0 is a Metric, where a InsightType belongs"),
        (
            "a deadline below its declared latency",
            "the deadline of ae, PT0.3S, is below its declared latency PT0.4S",
        ),
        (
            "deadlines beyond the loop budget",
            "the deadlines add up to 5.6 s, beyond the effective loop budget PT5S",
        ),
        ("a capability without its deadline", "the placement gives act no deadline"),
        ("two reason codes of a safe intent", "declares 2 reason codes of a safe intent"),
        ("a logic without its image", "the descriptor pins no image of ms's logic"),
        ("a model hook the descriptor lacks", "uses the model hook other-forecaster"),
        ("an input flow without its freshness", "the Analytics Engine's input flow declares no freshness"),
        (
            "a model served outside the logic, and no Model Registry",
            "the model link-fade-forecaster is served outside the logic (kserve), and the site names no "
            "Model Registry",
        ),
        (
            "a model served outside the logic without its endpoint",
            "the AI/ML domain raised no model endpoint for the hook link-fade-forecaster, which it serves "
            "outside the logic (kserve)",
        ),
        (
            "a model served outside the logic at an endpoint of another model",
            "the model endpoint of the hook link-fade-forecaster serves mlflow://aiml-1/other at",
        ),
        (
            "a model served outside the logic at an endpoint of another digest",
            "where the hook pins mlflow://aiml-1/link-fade-forecaster at sha256:9b1ec7",
        ),
        (
            "an endpoint raised for a hook served by the logic",
            "a model endpoint was raised for other-forecaster, which no hook serves at an endpoint",
        ),
    ],
)
def test_what_the_resolution_refuses(change: str, expected: str) -> None:
    descriptor, placement, site = spoil(change)
    with pytest.raises(ResolutionError) as raised:
        resolve(descriptor, CATALOG, INSTANCE, placement, site, endpoints=ENDPOINTS.get(change, []))
    assert any(expected in p for p in raised.value.problems), raised.value.problems


def test_every_problem_is_reported_at_once() -> None:
    descriptor, placement, _ = spoil("a bound the action type lacks")
    descriptor["functions"]["ae"]["models"] = ["other-forecaster"]
    placement = replace(PLACEMENT, deadlines={**PLACEMENT.deadlines, "ae": "PT0.3S"})
    with pytest.raises(ResolutionError) as raised:
        resolve(descriptor, CATALOG, INSTANCE, placement, SITE, endpoints=[])
    assert len(raised.value.problems) == 3


# [FW] 3.7.3

MILLIS = st.integers(min_value=1, max_value=4000)


def seconds(ms: int) -> str:
    return f"PT{ms / 1000:g}S"


@settings(max_examples=200, deadline=None)
@given(
    declared=st.dictionaries(st.sampled_from(["ms", "ae", "de", "act"]), MILLIS),
    given_=st.fixed_dictionaries({c: MILLIS for c in ("ms", "ae", "de", "act")}),
    budget=st.integers(min_value=1, max_value=12000),
)
def test_fw_3_7_3_the_deadlines_fit_the_loop_budget_each_at_least_its_declared_latency(
    declared: dict[str, int], given_: dict[str, int], budget: int
) -> None:
    """[FW] 3.7.3: over generated declared latencies, deadlines and budgets, the realization's deadlines are
    accepted exactly when each is at least its capability's declared latency and together they fit the loop
    budget."""
    descriptor = {
        "operations": {
            "loopBudget": seconds(budget),
            "capabilityLatencyP99": {c: seconds(v) for c, v in declared.items()},
        }
    }
    problems = check_deadlines(
        descriptor, {c: seconds(v) for c, v in given_.items()}, ["ms", "ae", "de", "act"], seconds(budget)
    )
    fits = all(given_[c] >= v for c, v in declared.items()) and sum(given_.values()) <= budget
    assert (not problems) == fits, problems
