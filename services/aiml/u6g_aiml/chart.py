"""The part of the AI/ML domain's chart (deploy/charts/u6g-aiml) that follows the code, which python -m
u6g_aiml chart writes and a test checks against it: values.schema.json, the chart's values with the process's
configuration in them as schemas/aiml/aiml-config.schema.json gives it and the peers of its network policy, in
JSON Schema draft 7, which Helm checks every install, upgrade and rendering against. No value has a default: a
site's values name each of them, and Helm refuses values that lack one with every problem.

Chart.yaml, the templates and the example of a site's values (deploy/site/aiml-1.values.yaml) are written by
hand."""

import json
from pathlib import Path
from typing import Any

from u6g.charts import DRAFT_7, IMAGE, MOUNTED, POLICY_DEFINITIONS, RESOURCES, WRITTEN, configuration

NETWORK_POLICY = {
    "description": (
        "The peers of the process's network policy, which lets its pod no traffic but this: the clients of "
        "its HTTP interface and the kubelet's probes on its port, the steps of admission's workflows on it "
        "where config.workflow is argo, the feature service's readers on its ports, the name service of "
        "kube-system, and the egress rules given here. The steps' own policy lets them reach the name "
        "service, the process's port and the Kubernetes API."
    ),
    "type": "object",
    "additionalProperties": False,
    "required": ["clients", "featureClients", "probes", "egress"],
    "properties": {
        "clients": {
            "description": (
                "Who calls the HTTP interface: the AI/ML Orchestrator's adapter, the operators' tools, and "
                "what fetches the key set for the DMOs' agent hosts."
            ),
            "type": "array",
            "minItems": 1,
            "items": {"$ref": "#/definitions/ChartPeer"},
        },
        "featureClients": {
            "description": (
                "Who reads the feature service of config.features on its two ports: the Analytics Engines' "
                "runtimes, by the namespaces of the sites' agents. Empty where config.features is null; the "
                "chart refuses features without them."
            ),
            "type": "array",
            "items": {"$ref": "#/definitions/ChartPeer"},
        },
        "probes": {
            "description": "Where the kubelet's probes come from: the nodes, by their address blocks.",
            "type": "array",
            "minItems": 1,
            "items": {"$ref": "#/definitions/ChartPeer"},
        },
        "egress": {
            "description": (
                "What the pod reaches beside the name service, each as the egress rules that let it."
            ),
            "type": "object",
            "additionalProperties": False,
            "required": ["bus", "descriptors", "store", "collector", "kubernetes"],
            "properties": {
                "bus": {
                    "description": "The bus's brokers of config.bus.bootstrap.",
                    "type": "array",
                    "minItems": 1,
                    "items": {"$ref": "#/definitions/ChartEgress"},
                },
                "descriptors": {
                    "description": "The OCI registry of config.descriptors the descriptors are pulled from.",
                    "type": "array",
                    "minItems": 1,
                    "items": {"$ref": "#/definitions/ChartEgress"},
                },
                "collector": {
                    "description": "The node's Collector of config.telemetry, which the process exports to.",
                    "type": "array",
                    "minItems": 1,
                    "items": {"$ref": "#/definitions/ChartEgress"},
                },
                "store": {
                    "description": (
                        "The domain's PostgreSQL of config.store. Empty where config.store keeps the "
                        "registry in the process; the chart refuses a PostgreSQL store without them."
                    ),
                    "type": "array",
                    "items": {"$ref": "#/definitions/ChartEgress"},
                },
                "kubernetes": {
                    "description": (
                        "The Kubernetes API server, by the address and port its endpoints listen on, which "
                        "the process creates admission's workflows through and the steps' executor reports "
                        "to. Empty where config.workflow runs the steps in the process; the chart refuses "
                        "workflows of Argo without them."
                    ),
                    "type": "array",
                    "items": {"$ref": "#/definitions/ChartEgress"},
                },
            },
        },
    },
}
"""The values of the process's network policy: the peers and rules the site gives."""

WORKFLOW_STEPS = {
    "description": (
        "The step of admission's workflows where config.workflow is argo, which the chart's WorkflowTemplate "
        "runs in the process's image: its resources, how many times Argo runs it again after it fails, the "
        "wait before the first of them, which doubles at each, and the seconds a run of it has before Argo "
        "stops it, beyond the longest run of admission's steps. The chart refuses workflows of Argo without "
        "it."
    ),
    "type": "object",
    "additionalProperties": False,
    "required": ["resources", "retries", "backoffSeconds", "deadlineSeconds"],
    "properties": {
        "resources": {"$ref": "#/definitions/ChartResources"},
        "retries": {"type": "integer", "minimum": 0, "maximum": 20},
        "backoffSeconds": {"type": "integer", "minimum": 1},
        "deadlineSeconds": {"type": "integer", "minimum": 30},
    },
}
"""The values of the step of admission's workflows."""


def values_schema(schemas: Path) -> dict[str, Any]:
    """The schema of the chart's values, the configuration's from the schemas at schemas."""
    config, definitions = configuration(schemas / "aiml" / "aiml-config.schema.json", "AimlConfig")
    return {
        "$schema": DRAFT_7,
        "$comment": WRITTEN.format(module="u6g_aiml", source="u6g_aiml.chart and schemas/aiml"),
        "title": "u6g-aiml",
        "description": (
            "The values of the chart of the framework's process in an AI/ML domain: its image, its "
            "resources, its stop, the Secrets and ConfigMaps that hold the files its configuration names, "
            "the peers of its network policy, the step of admission's workflows, and that configuration. "
            "Nothing has a default."
        ),
        "type": "object",
        "additionalProperties": False,
        "required": [
            "image",
            "imagePullPolicy",
            "resources",
            "terminationGracePeriodSeconds",
            "mounts",
            "networkPolicy",
            "config",
        ],
        "properties": {
            "global": {"type": "object", "description": "Helm's global values; the chart reads none."},
            "image": {
                "description": "The process's image (services/aiml/Dockerfile), tag or digest given.",
                "type": "string",
                "pattern": IMAGE,
            },
            "imagePullPolicy": {"enum": ["Always", "IfNotPresent", "Never"]},
            "resources": {"$ref": "#/definitions/ChartResources"},
            "terminationGracePeriodSeconds": {
                "description": (
                    "The seconds the pod has to stop: the HTTP interface, the relay and the bus's clients."
                ),
                "type": "integer",
                "minimum": 10,
            },
            "nodeSelector": {
                "description": "The labels of the nodes the process may run on, where the site places it.",
                "type": "object",
                "additionalProperties": {"type": "string"},
            },
            "mounts": {
                "description": (
                    "The Secrets and ConfigMaps the pod mounts, read only, for the files the configuration "
                    "names: the signing key, the registry's credentials, the catalog's snapshot, the trust "
                    "store and the bus's TLS files."
                ),
                "type": "array",
                "items": {"$ref": "#/definitions/ChartMount"},
            },
            "networkPolicy": {"$ref": "#/definitions/ChartNetworkPolicy"},
            "workflowSteps": {"$ref": "#/definitions/ChartWorkflowSteps"},
            "config": {"$ref": "#/definitions/AimlConfig"},
        },
        "definitions": {
            "ChartResources": RESOURCES,
            "ChartMount": MOUNTED,
            "ChartNetworkPolicy": NETWORK_POLICY,
            "ChartWorkflowSteps": WORKFLOW_STEPS,
            **POLICY_DEFINITIONS,
            "AimlConfig": config,
            **definitions,
        },
    }


def files(schemas: Path) -> dict[str, str]:
    """The chart's written parts, by their path in the chart, from the schemas at schemas."""
    return {"values.schema.json": json.dumps(values_schema(schemas), indent=2) + "\n"}


__all__ = ["files", "values_schema"]
