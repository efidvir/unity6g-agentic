"""The custom resources of the agent host (specification Section 15.1 and Annex A.4): API group
agents.unity6g.io, version v1alpha1, namespaced, each with a validated OpenAPI schema and a status the
operator alone writes. The definitions under crds/ are written from this module (python -m u6g_agenthost crds)
and checked against it.

- AgentInstance: one instance, its identity, descriptor reference and digest, bound values, grant and
  generation; its status the phase, authority state, gate result and resolved configuration.
- Capability: one capability, its images by digest, placement, replicas, resources, deadline, runtime
  configuration and logic state policy.
- Binding: one flow, its kind, endpoints, schema and version, delivery, demands and measured state.
- AuthorityCopy: the enforced copy served on WatchAuthority.
- Hold: a reserved parameter, a manual hold, or a target an Actuator holds; its spec is fixed once placed.
- Delegation: a delegation a global agent received, with its envelope and reporting duties."""

from typing import Any

GROUP = "agents.unity6g.io"
VERSION = "v1alpha1"
API_VERSION = f"{GROUP}/{VERSION}"
AUTHORITY_STATES = [
    "admittedNotActive",
    "monitoringOnly",
    "advisory",
    "closedLoopReduced",
    "closedLoopFull",
    "suspended",
    "terminated",
]
CAPABILITIES = ["ms", "ae", "de", "act"]
DIGEST = r"^sha256:[0-9a-f]{64}$"
INSTANCE_ID = r"^[a-z0-9]+(?:-[a-z0-9]+)*/[a-z0-9]+(?:[.-][a-z0-9]+)*/[a-z0-9]+(?:-[a-z0-9]+)*$"
"""An instance's identity, <domain>/<descriptor-id>/<local-id> (schemas/common/defs.schema.json)."""
DURATION = r"^P(?:[0-9]+[YMWD])*(?:T(?:[0-9]+(?:\.[0-9]+)?[HMS])+)?$"
NAME = r"^[a-z0-9]+(?:-[a-z0-9]+)*$"


def string(
    pattern: str | None = None, enum: list[str] | None = None, description: str | None = None
) -> dict[str, Any]:
    found: dict[str, Any] = {"type": "string"}
    if pattern is not None:
        found["pattern"] = pattern
    if enum is not None:
        found["enum"] = enum
    if description is not None:
        found["description"] = description
    return found


def integer(minimum: int | None = None) -> dict[str, Any]:
    return {"type": "integer"} if minimum is None else {"type": "integer", "minimum": minimum}


def number() -> dict[str, Any]:
    return {"type": "number"}


def boolean() -> dict[str, Any]:
    return {"type": "boolean"}


def time() -> dict[str, Any]:
    return {"type": "string", "format": "date-time"}


def duration() -> dict[str, Any]:
    return string(DURATION)


def free(description: str | None = None) -> dict[str, Any]:
    found: dict[str, Any] = {"type": "object", "x-kubernetes-preserve-unknown-fields": True}
    if description is not None:
        found["description"] = description
    return found


def strings() -> dict[str, Any]:
    return {"type": "array", "items": {"type": "string"}}


def array(items: dict[str, Any]) -> dict[str, Any]:
    return {"type": "array", "items": items}


def obj(
    properties: dict[str, Any],
    required: list[str] | None = None,
    description: str | None = None,
    *,
    fixed: str | None = None,
    **more: Any,
) -> dict[str, Any]:
    """An object of these properties; fixed, the message the API server refuses a change of it with."""
    found: dict[str, Any] = {"type": "object", "properties": properties}
    if required:
        found["required"] = required
    if description is not None:
        found["description"] = description
    if fixed is not None:
        found["x-kubernetes-validations"] = [{"rule": "self == oldSelf", "message": fixed}]
    found.update(more)
    return found


def either(*names: str) -> dict[str, Any]:
    """One of several named alternatives, exactly one of them given."""
    return obj({name: string() for name in names}, minProperties=1, maxProperties=1)


CAPABILITY = string(enum=CAPABILITIES)
PARTY = obj(
    {"capability": CAPABILITY, "external": string(description="a contract or a data product")},
    minProperties=1,
    maxProperties=1,
)

AGENT_INSTANCE = (
    obj(
        {
            "instance": string(
                INSTANCE_ID, description="the instance's identity, which the DMO assigned ([FW] 9.1)"
            ),
            "descriptor": obj(
                {"ref": string(r"^oci://"), "id": string(), "version": string(), "digest": string(DIGEST)},
                ["ref", "id", "version", "digest"],
            ),
            "grant": obj(
                {
                    "registry": string(description="the admitting AI/ML domain"),
                    "ref": string(r"^grt-"),
                    "signature": string(description="the JWS of the admitting domain"),
                },
                ["registry", "ref", "signature"],
            ),
            "owner": obj(
                {"kind": string(enum=["local", "global"]), "aimlDomain": string()}, ["kind", "aimlDomain"]
            ),
            "values": obj(
                {"objectives": free(), "scope": free()}, description="the values bound at instantiation"
            ),
            "generation": integer(1),
            "endpoints": array(
                obj(
                    {
                        "hook": string(NAME),
                        "model": string(),
                        "inference": string(r"^https?://"),
                        "name": string(),
                        "digest": string(DIGEST),
                    },
                    ["hook", "model", "inference", "name", "digest"],
                )
            ),
            "operation": obj(
                {
                    "kind": string(enum=["none", "scale", "move", "restart", "upgrade", "serviceLifecycle"]),
                    "ref": string(),
                    "replaces": integer(1),
                    "cause": string(),
                },
                ["kind"],
                description="the operation the generation was raised for, and the generation it replaces",
            ),
        },
        ["instance", "descriptor", "grant", "owner", "values", "generation", "endpoints", "operation"],
    ),
    obj(
        {
            "phase": string(
                enum=[
                    "Pending",
                    "Realizing",
                    "Gating",
                    "Running",
                    "Suspended",
                    "Terminating",
                    "Terminated",
                    "Failed",
                ]
            ),
            "authorityState": string(enum=AUTHORITY_STATES),
            "ceiling": string(enum=AUTHORITY_STATES),
            "gate": obj(
                {
                    "outcome": string(enum=["full", "restricted", "advisory", "observationOnly", "failed"]),
                    "at": time(),
                    "evidence": string(r"^trc-"),
                    "failedCheck": string(),
                }
            ),
            "resolvedConfiguration": obj({"ref": string(r"^rc-")}),
            "conditions": array(
                obj(
                    {
                        "type": string(enum=["Realized", "Gated", "AuthorityCurrent", "BindingsHealthy"]),
                        "status": string(enum=["True", "False"]),
                        "reason": string(),
                        "lastTransitionTime": time(),
                    },
                    ["type", "status"],
                )
            ),
        }
    ),
)

CAPABILITY_RESOURCE = (
    obj(
        {
            "instance": string(description="the AgentInstance"),
            "capability": CAPABILITY,
            "images": obj({"runtime": string(DIGEST), "logic": string(DIGEST)}, ["runtime", "logic"]),
            "runtimeKind": string(enum=["python", "rt"]),
            "placement": obj(
                {
                    "tiers": strings(),
                    "sites": strings(),
                    "affinity": free(),
                    "separation": free(),
                    "group": string(description="the pod the capability shares"),
                }
            ),
            "replicas": integer(1),
            "resources": obj({"cpu": string(), "memory": string(), "accelerators": free()}),
            "deadline": duration(),
            "logicState": string(enum=["none", "persisted", "retained"]),
            "isolation": string(enum=["runc", "gvisor"]),
            "configRef": string(description="the ConfigMap holding runtime.yaml"),
        },
        [
            "instance",
            "capability",
            "images",
            "runtimeKind",
            "replicas",
            "deadline",
            "logicState",
            "configRef",
        ],
    ),
    obj(
        {
            "ready": boolean(),
            "readiness": obj({"reason": string()}),
            "measured": obj(
                {"p99": duration(), "overruns": integer(0), "logicRestarts": integer(0), "at": time()}
            ),
        }
    ),
)

BINDING = (
    obj(
        {
            "instance": string(description="the AgentInstance"),
            "flow": string(NAME),
            "kind": string(enum=["local", "direct", "dataContinuum", "southbound"]),
            "producer": PARTY,
            "consumer": PARTY,
            "schema": obj(
                {"subject": string(), "version": string(description="the producer's"), "accepts": string()},
                ["subject", "version"],
            ),
            "delivery": string(enum=["atMostOnce", "atLeastOnce", "exactlyOnce"]),
            "demands": obj({"rate": string(), "freshness": duration(), "latencyP99": duration()}),
        },
        ["instance", "flow", "kind", "producer", "consumer", "schema"],
    ),
    obj(
        {
            "state": string(
                enum=["Selecting", "Opening", "Checking", "Probing", "Recorded", "Closing", "Closed", "Error"]
            ),
            "realized": obj(
                {"stream": string(r"^u6g\.flow\."), "endpoint": string(), "subscription": string()}
            ),
            "version": {
                **integer(1),
                "description": "the realization's version, above every other binding's of the instance",
            },
            "measured": obj({"latencyP99": duration(), "loss": number(), "at": time()}),
            "error": string(description="the diagnosis, kept while the entry cannot be closed"),
        }
    ),
)

AUTHORITY_COPY = (
    obj(
        {
            "instance": string(),
            "generation": integer(1),
            "state": string(enum=AUTHORITY_STATES),
            "ceiling": string(enum=AUTHORITY_STATES),
            "band": obj({"name": string(), "rank": integer()}, ["name", "rank"]),
            "controlScope": free("the scope view, held parameters withdrawn"),
            "narrowedBounds": array(
                obj(
                    {
                        "actionType": string(),
                        "parameter": string(),
                        "min": number(),
                        "max": number(),
                        "step": number(),
                        "allowed": {"type": "array", "items": {"x-kubernetes-int-or-string": True}},
                        "cause": string(),
                    },
                    ["actionType", "parameter", "cause"],
                )
            ),
            "liveGrants": array(
                obj(
                    {
                        "id": string(r"^grt-"),
                        "kind": string(enum=["actionEnvelope", "distributedPolicy"]),
                        "validUntil": time(),
                        "bounds": free(),
                        "issuer": string(),
                    },
                    ["id", "kind", "validUntil", "issuer"],
                )
            ),
            "scopeViewVersion": integer(0),
            "lease": duration(),
            "version": integer(0),
            "lastRaise": obj({"record": string(), "signature": string(), "verifiedAt": time()}),
            "changed": time(),
            "cause": string(description="the reason code or the decision of the last change"),
        },
        ["instance", "generation", "state", "ceiling", "band", "scopeViewVersion", "lease", "version"],
    ),
    obj(
        {
            "watchers": array(
                obj(
                    {"capability": CAPABILITY, "version": integer(0), "since": time()},
                    ["capability", "version"],
                )
            )
        }
    ),
)

IMMUTABLE_HOLD = "a Hold's spec is fixed once placed: release the hold and place another"
"""A hold changes by its release and another hold; the API server keeps a Hold's spec as it was placed."""

HOLD = (
    obj(
        {
            "kind": string(enum=["reserved", "manual", "target"]),
            "object": string(),
            "parameter": string(description="absent for a held target"),
            "holder": obj(
                {"person": string(), "function": string(), "transaction": string(r"^txn-")},
                minProperties=1,
                maxProperties=1,
            ),
            "cause": obj({"text": string(), "reasonCode": string(r"^HOLD-")}, ["text", "reasonCode"]),
            "start": time(),
            "reviewInterval": duration(),
            "detected": boolean(),
        },
        ["kind", "object", "holder", "cause", "start"],
        fixed=IMMUTABLE_HOLD,
    ),
    obj(
        {
            "affected": strings(),
            "fabric": obj({"registered": boolean(), "at": time()}),
            "signal": obj({"raisedAt": time()}),
            "released": obj({"by": string(), "at": time()}),
        }
    ),
)

DELEGATION = (
    obj(
        {
            "id": string(r"^dlg-"),
            "version": integer(1),
            "globalAgent": obj(
                {"instance": string(), "generation": integer(1), "owningAimlDomain": string()},
                ["instance", "generation", "owningAimlDomain"],
            ),
            "objective": obj({"kpis": array(obj({"kpi": string(), "target": free()}, ["kpi"]))}),
            "scope": obj({"objects": strings(), "services": strings()}),
            "capabilities": array(
                obj(
                    {"capability": CAPABILITY, "realize": string(enum=["new", "reuse"])},
                    ["capability", "realize"],
                )
            ),
            "envelope": obj({"limits": free(), "validity": duration()}),
            "reports": array(
                obj({"product": string(r"^dc://"), "cadence": duration()}, ["product", "cadence"])
            ),
            "requiredForActivation": boolean(),
            "degradedAllowed": boolean(),
            "validUntil": time(),
            "phase": string(enum=["proposed", "active", "withdrawn"]),
        },
        ["id", "version", "globalAgent", "objective", "scope", "capabilities", "envelope", "phase"],
    ),
    obj(
        {
            "answer": obj(
                {
                    "kind": string(enum=["accepted", "rejected", "escalated"]),
                    "reasonCode": string(r"^DLG-"),
                    "version": integer(1),
                    "at": time(),
                },
                ["kind", "version", "at"],
            ),
            "localInstance": string(),
            "lastReport": time(),
        }
    ),
)

KINDS: dict[str, tuple[str, list[str], tuple[dict[str, Any], dict[str, Any]], list[tuple[str, str, str]]]] = {
    "AgentInstance": (
        "agentinstances",
        ["ai"],
        AGENT_INSTANCE,
        [
            ("Phase", "string", ".status.phase"),
            ("Authority", "string", ".status.authorityState"),
            ("Generation", "integer", ".spec.generation"),
        ],
    ),
    "Capability": (
        "capabilities",
        ["cap"],
        CAPABILITY_RESOURCE,
        [("Capability", "string", ".spec.capability"), ("Ready", "boolean", ".status.ready")],
    ),
    "Binding": (
        "bindings",
        ["bd"],
        BINDING,
        [
            ("Flow", "string", ".spec.flow"),
            ("Kind", "string", ".spec.kind"),
            ("State", "string", ".status.state"),
        ],
    ),
    "AuthorityCopy": (
        "authoritycopies",
        ["acopy"],
        AUTHORITY_COPY,
        [("State", "string", ".spec.state"), ("Version", "integer", ".spec.version")],
    ),
    "Hold": (
        "holds",
        ["hold"],
        HOLD,
        [("Kind", "string", ".spec.kind"), ("Object", "string", ".spec.object")],
    ),
    "Delegation": (
        "delegations",
        ["dlg"],
        DELEGATION,
        [("Phase", "string", ".spec.phase"), ("Answer", "string", ".status.answer.kind")],
    ),
}


def schema_of(kind: str) -> dict[str, Any]:
    """The OpenAPI schema of a resource of the kind: apiVersion, kind, metadata, spec and status."""
    _, _, (spec, status), _ = KINDS[kind]
    return obj(
        {
            "apiVersion": string(),
            "kind": string(),
            "metadata": {"type": "object"},
            "spec": spec,
            "status": status,
        },
        ["spec"],
    )


def definition(kind: str) -> dict[str, Any]:
    """The CustomResourceDefinition of a kind."""
    plural, short, _, columns = KINDS[kind]
    return {
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": {"name": f"{plural}.{GROUP}"},
        "spec": {
            "group": GROUP,
            "names": {
                "kind": kind,
                "listKind": f"{kind}List",
                "plural": plural,
                "singular": kind.lower(),
                "shortNames": short,
                "categories": ["u6g"],
            },
            "scope": "Namespaced",
            "versions": [
                {
                    "name": VERSION,
                    "served": True,
                    "storage": True,
                    "subresources": {"status": {}},
                    "additionalPrinterColumns": [
                        {"name": name, "type": type_, "jsonPath": path} for name, type_, path in columns
                    ]
                    + [{"name": "Age", "type": "date", "jsonPath": ".metadata.creationTimestamp"}],
                    "schema": {"openAPIV3Schema": schema_of(kind)},
                }
            ],
        },
    }


def file_name(kind: str) -> str:
    return f"{GROUP}_{KINDS[kind][0]}.yaml"


__all__ = [
    "API_VERSION",
    "AUTHORITY_STATES",
    "GROUP",
    "IMMUTABLE_HOLD",
    "KINDS",
    "VERSION",
    "definition",
    "file_name",
    "schema_of",
]
