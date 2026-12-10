"""The part of the AI/ML domain's chart (deploy/charts/u6g-aiml) that follows the code, which python -m
u6g_aiml chart writes and a test checks against it: values.schema.json, the chart's values with the process's
configuration in them as schemas/aiml/aiml-config.schema.json gives it, in JSON Schema draft 7, which Helm
checks every install, upgrade and rendering against. No value has a default: a site's values name each of
them, and Helm refuses values that lack one with every problem.

Chart.yaml, the templates and the example of a site's values (deploy/site/aiml-1.values.yaml) are written by
hand."""

import json
from pathlib import Path
from typing import Any

from u6g.charts import DRAFT_7, IMAGE, MOUNTED, RESOURCES, WRITTEN, configuration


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
            "and that configuration. Nothing has a default."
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
            "config": {"$ref": "#/definitions/AimlConfig"},
        },
        "definitions": {
            "ChartResources": RESOURCES,
            "ChartMount": MOUNTED,
            "AimlConfig": config,
            **definitions,
        },
    }


def files(schemas: Path) -> dict[str, str]:
    """The chart's written parts, by their path in the chart, from the schemas at schemas."""
    return {"values.schema.json": json.dumps(values_schema(schemas), indent=2) + "\n"}


__all__ = ["files", "values_schema"]
