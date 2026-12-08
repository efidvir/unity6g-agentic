"""The parts of the agent host's chart (deploy/charts/u6g-agenthost) that follow the code, which
python -m u6g_agenthost chart writes and a test checks against it:

- crds/: the custom resource definitions of u6g_agenthost.crds, which Helm installs before the templates;
- values.schema.json: the chart's values, the agent host's configuration among them as
  schemas/agenthost/agenthost-config.schema.json gives it, in JSON Schema draft 7, which Helm checks every
  install, upgrade and rendering against. No value has a default: a site's values name each of them, and Helm
  refuses values that lack one with every problem;
- files/rules-agents.yaml and files/rules-stream.yaml: the role-based access of u6g_agenthost.kube.rules,
  which the templates grant in the agents' namespace and in the stream layer's.

Chart.yaml, the templates and the example of a site's values (deploy/site/tx-1.values.yaml) are written by
hand."""

import json
from pathlib import Path
from typing import Any

import yaml

from u6g_agenthost.crds import KINDS, definition, file_name
from u6g_agenthost.kube import rules

DRAFT_7 = "http://json-schema.org/draft-07/schema#"
WRITTEN = "Written by python -m u6g_agenthost chart from {source}; change that and write again."
IMAGE = r"^[a-z0-9][a-z0-9._/:-]*[a-z0-9](:[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}|@sha256:[0-9a-f]{64})$"
"""An image reference with its tag or its digest."""
QUANTITY = {"type": "string", "pattern": r"^[0-9]+(\.[0-9]+)?(m|k|M|G|T|Ki|Mi|Gi|Ti)?$"}
NAME = {"type": "string", "pattern": r"^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$"}
"""The name of a Secret or a ConfigMap."""
MOUNT = {"type": "string", "pattern": r"^[a-z0-9]([-a-z0-9]{0,59}[a-z0-9])?$"}
"""The name of a mount, which names its volume m-<name>."""


def _inline(path: Path, node: Any, definitions: dict[str, Any], origins: dict[str, Path]) -> Any:
    """node of the schema file at path, in draft 7: each reference to an entry of $defs, of that file or of
    another, refers to the entry of definitions, which gains the entries referred to."""
    if isinstance(node, list):
        return [_inline(path, item, definitions, origins) for item in node]
    if not isinstance(node, dict):
        return node
    found: dict[str, Any] = {}
    for key, value in node.items():
        if key == "$defs":
            continue  # each entry comes in once referred to
        if key != "$ref":
            found[key] = _inline(path, value, definitions, origins)
            continue
        target, _, pointer = str(value).partition("#")
        source = (path.parent / target).resolve() if target else path.resolve()
        name = pointer.removeprefix("/$defs/")
        if not pointer.startswith("/$defs/") or "/" in name:
            raise ValueError(f"{path}: {value} refers to something other than an entry of $defs")
        if origins.setdefault(name, source) != source:
            raise ValueError(f"{name} is defined in {origins[name]} and in {source}")
        if name not in definitions:
            definitions[name] = {}  # held, so that a reference back to it ends here
            definitions[name] = _inline(
                source, json.loads(source.read_text())["$defs"][name], definitions, origins
            )
        found[key] = f"#/definitions/{name}"
    return found


def values_schema(schemas: Path) -> dict[str, Any]:
    """The schema of the chart's values, the configuration's from the schemas at schemas."""
    path = schemas / "agenthost" / "agenthost-config.schema.json"
    definitions: dict[str, Any] = {}
    config = _inline(path, json.loads(path.read_text()), definitions, {"AgentHostConfig": path.resolve()})
    for key in ("$schema", "$comment"):
        config.pop(key, None)
    return {
        "$schema": DRAFT_7,
        "$comment": WRITTEN.format(source="u6g_agenthost.chart and schemas/agenthost"),
        "title": "u6g-agenthost",
        "description": (
            "The values of the agent host's chart: its image, its resources, its stop, the Secrets and "
            "ConfigMaps that hold the files its configuration names, and that configuration. Nothing has a "
            "default."
        ),
        "type": "object",
        "additionalProperties": False,
        "required": [
            "image",
            "imagePullPolicy",
            "resources",
            "terminationGracePeriodSeconds",
            "mounts",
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
            "config": {"$ref": "#/definitions/AgentHostConfig"},
        },
        "definitions": {
            "ChartResources": {
                "type": "object",
                "additionalProperties": False,
                "required": ["requests", "limits"],
                "properties": {
                    "requests": {
                        "type": "object",
                        "additionalProperties": False,
                        "required": ["cpu", "memory"],
                        "properties": {"cpu": QUANTITY, "memory": QUANTITY},
                    },
                    "limits": {
                        "type": "object",
                        "additionalProperties": False,
                        "required": ["memory"],
                        "properties": {"cpu": QUANTITY, "memory": QUANTITY},
                    },
                },
            },
            "ChartMount": {
                "description": "A Secret or ConfigMap of the release's namespace, mounted read only at path.",
                "type": "object",
                "additionalProperties": False,
                "required": ["name", "path"],
                "properties": {
                    "name": MOUNT,
                    "path": {"type": "string", "pattern": "^/[^\\s]*[^/\\s]$"},
                    "secret": NAME,
                    "configMap": NAME,
                },
                "oneOf": [{"required": ["secret"]}, {"required": ["configMap"]}],
            },
            "AgentHostConfig": config,
            **dict(sorted(definitions.items())),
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
