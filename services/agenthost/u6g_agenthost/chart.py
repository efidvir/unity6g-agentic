"""The parts of the agent host's chart (deploy/charts/u6g-agenthost) that follow the code, which
python -m u6g_agenthost chart writes and a test checks against it:

- crds/: the custom resource definitions of u6g_agenthost.crds, which Helm installs before the templates;
- values.schema.json: the chart's values, the agent host's configuration among them as
  schemas/agenthost/agenthost-config.schema.json gives it, and the peers of its network policy, in JSON
  Schema draft 7, which Helm checks every install, upgrade and rendering against. No value has a default: a
  site's values name each of them, and Helm refuses values that lack one with every problem;
- files/rules-agents.yaml and files/rules-stream.yaml: the role-based access of u6g_agenthost.kube.rules,
  which the templates grant in the agents' namespace and in the stream layer's.

Chart.yaml, the templates and the example of a site's values (deploy/site/tx-1.values.yaml) are written by
hand."""

import json
from pathlib import Path
from typing import Any

import yaml
from u6g.charts import DRAFT_7, IMAGE, MOUNTED, POLICY_DEFINITIONS, RESOURCES, configuration
from u6g.charts import WRITTEN as WRITTEN_BY

from u6g_agenthost.crds import KINDS, definition, file_name
from u6g_agenthost.kube import rules

WRITTEN = WRITTEN_BY.replace("{module}", "u6g_agenthost")
NETWORK_POLICY = {
    "description": (
        "The peers of the agent host's network policy, which lets its pod no traffic but this: the runtimes "
        "of the agents' namespace on the AuthorityService's port, the kubelet's probes, the name service of "
        "kube-system, and the egress rules given here."
    ),
    "type": "object",
    "additionalProperties": False,
    "required": ["probes", "egress"],
    "properties": {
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
            "required": ["apiServer", "bus", "descriptors", "streamLayer", "collector"],
            "properties": {
                "apiServer": {
                    "description": (
                        "The Kubernetes API the operator and the realization call: the API server's "
                        "addresses and port, as the cluster's network policies see them."
                    ),
                    "type": "array",
                    "minItems": 1,
                    "items": {"$ref": "#/definitions/ChartEgress"},
                },
                "bus": {
                    "description": (
                        "The bus's brokers of config.bus.bootstrap, which its administration reaches too."
                    ),
                    "type": "array",
                    "minItems": 1,
                    "items": {"$ref": "#/definitions/ChartEgress"},
                },
                "descriptors": {
                    "description": (
                        "The OCI registry of config.systems.descriptors the admitted descriptors are pulled "
                        "from; none where they are files of a directory."
                    ),
                    "type": "array",
                    "items": {"$ref": "#/definitions/ChartEgress"},
                },
                "streamLayer": {
                    "description": (
                        "The Data Continuum's stream layer of config.site.streamLayer, which the runtime "
                        "events and the probes of the bindings over it reach."
                    ),
                    "type": "array",
                    "minItems": 1,
                    "items": {"$ref": "#/definitions/ChartEgress"},
                },
                "collector": {
                    "description": (
                        "The node's Collector of config.platform.collector, which the agent host exports its "
                        "telemetry to."
                    ),
                    "type": "array",
                    "minItems": 1,
                    "items": {"$ref": "#/definitions/ChartEgress"},
                },
            },
        },
    },
}
"""The values of the agent host's network policy: the peers and rules the site gives."""


def values_schema(schemas: Path) -> dict[str, Any]:
    """The schema of the chart's values, the configuration's from the schemas at schemas."""
    config, definitions = configuration(
        schemas / "agenthost" / "agenthost-config.schema.json", "AgentHostConfig"
    )
    return {
        "$schema": DRAFT_7,
        "$comment": WRITTEN.format(source="u6g_agenthost.chart and schemas/agenthost"),
        "title": "u6g-agenthost",
        "description": (
            "The values of the agent host's chart: its image, its resources, its stop, the Secrets and "
            "ConfigMaps that hold the files its configuration names, the peers of its network policy, and "
            "that configuration. Nothing has a default."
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
                "description": "The agent host's image (services/agenthost/Dockerfile), tag or digest given.",
                "type": "string",
                "pattern": IMAGE,
            },
            "imagePullPolicy": {"enum": ["Always", "IfNotPresent", "Never"]},
            "resources": {"$ref": "#/definitions/ChartResources"},
            "terminationGracePeriodSeconds": {
                "description": (
                    "The seconds the pod has to stop: the endpoint's procedures, the AuthorityService's open "
                    "calls (5 s), the bus's clients and the operator."
                ),
                "type": "integer",
                "minimum": 10,
            },
            "nodeSelector": {
                "description": "The labels of the nodes the agent host may run on, where the site places it.",
                "type": "object",
                "additionalProperties": {"type": "string"},
            },
            "mounts": {
                "description": (
                    "The Secrets and ConfigMaps the pod mounts, read only, for the files the configuration "
                    "names: key sets, TLS files, the catalog's snapshot, descriptors and placements."
                ),
                "type": "array",
                "items": {"$ref": "#/definitions/ChartMount"},
            },
            "networkPolicy": {"$ref": "#/definitions/ChartNetworkPolicy"},
            "config": {"$ref": "#/definitions/AgentHostConfig"},
        },
        "definitions": {
            "ChartResources": RESOURCES,
            "ChartMount": MOUNTED,
            "ChartNetworkPolicy": NETWORK_POLICY,
            **POLICY_DEFINITIONS,
            "AgentHostConfig": config,
            **definitions,
        },
    }


def _yaml(header: str, content: Any) -> str:
    return f"# {header}\n" + yaml.safe_dump(content, sort_keys=False, width=110)


def files(schemas: Path) -> dict[str, str]:
    """The chart's written parts, by their path in the chart, from the schemas at schemas."""
    found = {
        f"crds/{file_name(kind)}": _yaml(WRITTEN.format(source="u6g_agenthost.crds"), definition(kind))
        for kind in KINDS
    }
    found["values.schema.json"] = json.dumps(values_schema(schemas), indent=2) + "\n"
    for place in ("agents", "stream"):
        found[f"files/rules-{place}.yaml"] = _yaml(
            WRITTEN.format(source="u6g_agenthost.kube.rules"), rules(place)
        )
    return found
