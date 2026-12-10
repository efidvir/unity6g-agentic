"""What the platform's charts share of the parts that follow the code (u6g_agenthost.chart and
u6g_aiml.chart): a configuration's schema in JSON Schema draft 7, which Helm checks a chart's values against,
and the values every chart of the platform names alike: its image, its resources and the Secrets and
ConfigMaps it mounts."""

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


def inline(path: Path, node: Any, definitions: dict[str, Any], origins: dict[str, Path]) -> Any:
    """node of the schema file at path, in draft 7: each reference to an entry of $defs, of that file or of
    another, refers to the entry of definitions, which gains the entries referred to."""
    if isinstance(node, list):
        return [inline(path, item, definitions, origins) for item in node]
    if not isinstance(node, dict):
        return node
    found: dict[str, Any] = {}
    for key, value in node.items():
        if key == "$defs":
            continue  # each entry comes in once referred to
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
    "IMAGE",
    "MOUNT",
    "MOUNTED",
    "NAME",
    "QUANTITY",
    "RESOURCES",
    "WRITTEN",
    "configuration",
    "inline",
]
