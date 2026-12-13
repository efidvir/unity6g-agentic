"""What the platform's charts share of the parts that follow the code (u6g_agenthost.chart and
u6g_aiml.chart): a configuration's schema in JSON Schema draft 7, which Helm checks a chart's values
against, and the values every chart of the platform names alike: its image, its resources, the Secrets and
ConfigMaps it mounts, and the peers and rules of its pod's NetworkPolicy."""

import json
from pathlib import Path
from typing import Any

DRAFT_7 = "http://json-schema.org/draft-07/schema#"
WRITTEN = "Written by python -m {module} chart from {source}; change that and write again."
IMAGE = r"^[a-z0-9][a-z0-9._/:-]*[a-z0-9](:[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}|@sha256:[0-9a-f]{64})$"
"""An image reference with its tag or its digest."""
QUANTITY = {"type": "string", "pattern": r"^[0-9]+(\.[0-9]+)?(m|k|M|G|T|Ki|Mi|Gi|Ti)?$"}
NAME = {"type": "string", "pattern": r"^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$"}
"""The name of a Secret or a ConfigMap."""
MOUNT = {"type": "string", "pattern": r"^[a-z0-9]([-a-z0-9]{0,59}[a-z0-9])?$"}
"""The name of a mount, which names its volume m-<name>."""
RESOURCES = {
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
}
"""A container's resources: its requests and its memory's limit."""
MOUNTED = {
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
}
"""A Secret or ConfigMap a chart's pod mounts."""
SELECTOR = {
    "description": "A label selector of Kubernetes: the labels matched, or the expressions.",
    "type": "object",
    "additionalProperties": False,
    "minProperties": 1,
    "properties": {
        "matchLabels": {"type": "object", "additionalProperties": {"type": "string"}},
        "matchExpressions": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["key", "operator"],
                "properties": {
                    "key": {"type": "string"},
                    "operator": {"enum": ["In", "NotIn", "Exists", "DoesNotExist"]},
                    "values": {"type": "array", "items": {"type": "string"}},
                },
            },
        },
    },
}
"""A label selector, as a NetworkPolicy's peer names the namespaces or the pods it selects."""
PEER = {
    "description": (
        "A peer of a NetworkPolicy's rule (NetworkPolicyPeer): an address block, or the pods of the "
        "namespaces and the labels its selectors select."
    ),
    "type": "object",
    "additionalProperties": False,
    "properties": {
        "ipBlock": {
            "type": "object",
            "additionalProperties": False,
            "required": ["cidr"],
            "properties": {
                "cidr": {"type": "string", "pattern": r"^[0-9a-fA-F.:]+/[0-9]{1,3}$"},
                "except": {
                    "type": "array",
                    "items": {"type": "string", "pattern": r"^[0-9a-fA-F.:]+/[0-9]{1,3}$"},
                },
            },
        },
        "namespaceSelector": {"$ref": "#/definitions/ChartSelector"},
        "podSelector": {"$ref": "#/definitions/ChartSelector"},
    },
    "oneOf": [
        {
            "required": ["ipBlock"],
            "not": {"anyOf": [{"required": ["namespaceSelector"]}, {"required": ["podSelector"]}]},
        },
        {
            "anyOf": [{"required": ["namespaceSelector"]}, {"required": ["podSelector"]}],
            "not": {"required": ["ipBlock"]},
        },
    ],
}
"""A peer of a NetworkPolicy's rule: an address block alone, or selectors alone."""
EGRESS = {
    "description": (
        "An egress rule of a NetworkPolicy (NetworkPolicyEgressRule): the peers reached, on the ports given."
    ),
    "type": "object",
    "additionalProperties": False,
    "required": ["to", "ports"],
    "properties": {
        "to": {"type": "array", "minItems": 1, "items": {"$ref": "#/definitions/ChartPeer"}},
        "ports": {
            "type": "array",
            "minItems": 1,
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["protocol", "port"],
                "properties": {
                    "protocol": {"enum": ["TCP", "UDP", "SCTP"]},
                    "port": {"type": "integer", "minimum": 1, "maximum": 65535},
                    "endPort": {"type": "integer", "minimum": 1, "maximum": 65535},
                },
            },
        },
    },
}
"""An egress rule a chart's NetworkPolicy takes from the site's values, the peers and the ports both named."""
POLICY_DEFINITIONS = {"ChartSelector": SELECTOR, "ChartPeer": PEER, "ChartEgress": EGRESS}
"""The definitions a chart's values schema holds for the peers and rules of its NetworkPolicy."""


def inline(path: Path, node: Any, definitions: dict[str, Any], origins: dict[str, Path]) -> Any:
    """node of the schema file at path, in draft 7: each reference to an entry of $defs, of that file or of
    another, refers to the entry of definitions, which gains the entries referred to, and dependentRequired
    takes draft 7's form, dependencies."""
    if isinstance(node, list):
        return [inline(path, item, definitions, origins) for item in node]
    if not isinstance(node, dict):
        return node
    found: dict[str, Any] = {}
    for key, value in node.items():
        if key == "$defs":
            continue  # each entry comes in once referred to
        if key == "dependentRequired":
            found["dependencies"] = inline(path, value, definitions, origins)  # draft 7's form of it
            continue
        if key != "$ref":
            found[key] = inline(path, value, definitions, origins)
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
            definitions[name] = inline(
                source, json.loads(source.read_text())["$defs"][name], definitions, origins
            )
        found[key] = f"#/definitions/{name}"
    return found


def configuration(path: Path, title: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """The configuration's schema at path in draft 7, named title among the definitions, and the definitions
    it refers to, sorted by name."""
    definitions: dict[str, Any] = {}
    config = inline(path, json.loads(path.read_text()), definitions, {title: path.resolve()})
    for key in ("$schema", "$comment"):
        config.pop(key, None)
    return config, dict(sorted(definitions.items()))


__all__ = [
    "DRAFT_7",
    "EGRESS",
    "IMAGE",
    "MOUNT",
    "MOUNTED",
    "NAME",
    "PEER",
    "POLICY_DEFINITIONS",
    "QUANTITY",
    "RESOURCES",
    "SELECTOR",
    "WRITTEN",
    "configuration",
    "inline",
]
