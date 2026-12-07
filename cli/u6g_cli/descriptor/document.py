"""A descriptor as the toolchain reads it: its JSON value, and the line and column of every node of its
source, by JSON Pointer, for the findings of lint.

The authoring form is YAML or JSON. Every scalar keeps the type JSON gives it: YAML's timestamps stay strings,
so that a descriptor yields one canonical form whatever form it was written in."""

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


class DocumentError(ValueError):
    """A file that holds no descriptor: unreadable, not YAML or JSON, or not an object."""


class _JsonLoader(yaml.SafeLoader):
    """YAML's safe loader with the JSON types alone: a timestamp is the string written."""


_JsonLoader.yaml_implicit_resolvers = {
    first: [(tag, regexp) for tag, regexp in resolvers if tag != "tag:yaml.org,2002:timestamp"]
    for first, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()
}


def escape(token: str) -> str:
    return token.replace("~", "~0").replace("/", "~1")


def pointer(*tokens: str | int) -> str:
    """The JSON Pointer of a path: pointer("actionSpace", 0, "bounds") is /actionSpace/0/bounds."""
    return "".join("/" + escape(str(token)) for token in tokens)


@dataclass(frozen=True)
class Document:
    """A descriptor: its value, and where each of its nodes starts in its source, 1-based."""

    value: Any
    positions: dict[str, tuple[int, int]]
    path: Path | None = None

    def position(self, at: str) -> tuple[int, int]:
        """Where the node of a pointer starts, or its nearest ancestor that the source has."""
        while at and at not in self.positions:
            at = at.rsplit("/", 1)[0]
        return self.positions.get(at, (1, 1))


def _positions(node: yaml.Node, at: str, found: dict[str, tuple[int, int]]) -> None:
    found[at] = (node.start_mark.line + 1, node.start_mark.column + 1)
    if isinstance(node, yaml.MappingNode):
        for key, child in node.value:
            child_at = f"{at}/{escape(str(key.value))}"
            _positions(child, child_at, found)
            found[child_at] = (key.start_mark.line + 1, key.start_mark.column + 1)  # the key's line
    elif isinstance(node, yaml.SequenceNode):
        for index, child in enumerate(node.value):
            _positions(child, f"{at}/{index}", found)


def parse(text: str, path: Path | None = None) -> Document:
    """A descriptor from its YAML or JSON text."""
    try:
        node = yaml.compose(text, Loader=_JsonLoader)
        value = yaml.load(text, Loader=_JsonLoader)  # noqa: S506 - a safe loader, with JSON's types
    except yaml.YAMLError as err:
        raise DocumentError(f"not YAML or JSON: {err}") from err
    if not isinstance(value, dict) or node is None:
        raise DocumentError("a descriptor is an object")
    positions: dict[str, tuple[int, int]] = {}
    _positions(node, "", positions)
    try:
        json.dumps(value, allow_nan=False)
    except (TypeError, ValueError) as err:
        raise DocumentError(f"a value JSON cannot hold: {err}") from err
    return Document(value, positions, path)


def load_value(text: str) -> Any:
    """A value written in YAML or JSON, with JSON's types alone: a scalar, a list or an object."""
    try:
        value = yaml.load(text, Loader=_JsonLoader)  # noqa: S506 - a safe loader, with JSON's types
    except yaml.MarkedYAMLError as err:
        mark = err.problem_mark
        where = f" at line {mark.line + 1}, column {mark.column + 1}" if mark is not None else ""
        raise DocumentError(f"is no YAML: {err.problem or err.context}{where}") from err
    except yaml.YAMLError as err:
        raise DocumentError(f"is no YAML: {' '.join(str(err).split())}") from err
    try:
        json.dumps(value, allow_nan=False)
    except (TypeError, ValueError) as err:
        raise DocumentError(f"holds a value JSON cannot hold: {err}") from err
    return value


def load(path: Path) -> Document:
    try:
        text = path.read_text()
    except OSError as err:
        raise DocumentError(f"{path}: {err}") from err
    return parse(text, path)


__all__ = ["Document", "DocumentError", "escape", "load", "load_value", "parse", "pointer"]
