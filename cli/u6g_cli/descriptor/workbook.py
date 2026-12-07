"""u6g descriptor init: the draft of an agent's descriptor from its functional specification, a workbook in
the template this toolchain writes ([FW] 3.4; specification, the descriptor toolchain).

The template is the tuple specification template of [FW] 3.4: the loop's objectives and, for each capability,
its role, placement, inputs, processing, outputs, configurable parameters and non-functional requirements.

- Guide: how to fill the workbook; init reads the other sheets.
- Agent: the descriptor's fields outside the four capabilities, one row per field.
- Objectives: one row per objective of the loop: KPI, Direction, Target, Window, At-risk margin, Rank.
- MS, AE, DE, ACT: the fields of each capability, one row per field, in the groups of [FW] 3.4.

A row of Agent and of the capability sheets holds Group, Field, Value and Description. Field is the path of
the descriptor field the row fills, for example functions.ms.sources[0].kind: a list of objects takes one row
per field of each item, and a map one row per key or the whole map at once. Value holds text, a list or an
object in YAML's flow form. Group and Description inform the contributor; init reads neither.

init fills each field from its row alone. A required field the workbook leaves empty becomes null in the
draft, with the comment "to fill", and an optional one stays out of it: nothing is filled by a default the
contributor has not seen ([FW] 9.2). The draft names the workbook by its SHA-256 digest in
identity.functionalSpecification and holds the content hash and the signature as null, for u6g descriptor
sign to write. A workbook that holds anything init cannot place is refused with every problem at once, each
with its sheet and row, and nothing is written."""

import ast
import hashlib
import inspect
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path, PurePath
from typing import Any

from pydantic import ValidationError
from u6g.contracts import AgentDescriptor
from u6g.generated.common import defs_schema
from u6g.generated.descriptor import descriptor_schema

from u6g_cli.descriptor import xlsx
from u6g_cli.descriptor.document import DocumentError, load_value, parse, pointer

type Token = str | int
type FieldPath = tuple[Token, ...]

CAPABILITIES = ("ms", "ae", "de", "act")
CAPABILITY_SHEETS = {"ms": "MS", "ae": "AE", "de": "DE", "act": "ACT"}
GUIDE, AGENT, OBJECTIVES = "Guide", "Agent", "Objectives"
SHEETS = (GUIDE, AGENT, OBJECTIVES, *CAPABILITY_SHEETS.values())
HEADER = ("Group", "Field", "Value", "Description")
OBJECTIVE_COLUMNS = (
    ("KPI", "kpi"),
    ("Direction", "direction"),
    ("Target", "target"),
    ("Window", "window"),
    ("At-risk margin", "atRiskMargin"),
    ("Rank", "rank"),
)
GROUPS = (
    "Role",
    "Placement",
    "Inputs",
    "Processing",
    "Outputs",
    "Configurable parameters",
    "Non-functional requirements",
)
"""The attribute groups of each capability in [FW] 3.4's template, in its order."""
FUNCTION_GROUPS = {
    "ms": {
        "sources": "Inputs",
        "technique": "Processing",
        "trigger": "Processing",
        "contract": "Outputs",
        "windows": "Configurable parameters",
    },
    "ae": {
        "featureSet": "Inputs",
        "technique": "Processing",
        "trigger": "Processing",
        "serving": "Processing",
        "models": "Processing",
        "fallback": "Processing",
        "insightTypes": "Outputs",
    },
    "de": {
        "consumes": "Inputs",
        "minInputCoverage": "Inputs",
        "technique": "Processing",
        "trigger": "Processing",
        "minConfidence": "Processing",
        "interpretable": "Processing",
        "constraints": "Processing",
        "tools": "Processing",
        "reasonCodes": "Outputs",
        "maxIntentValidity": "Outputs",
        "parameters": "Configurable parameters",
    },
    "act": {
        "technique": "Processing",
        "controllerBinding": "Outputs",
        "unresolvedAfter": "Configurable parameters",
        "maxConcurrentTargets": "Configurable parameters",
    },
}
"""The group of each field of a capability's function."""
AGENT_GROUPS = {
    "descriptorVersion": "Descriptor",
    "kind": "Descriptor",
    "actionSpace": "Action space",
    "modelHooks": "Model hooks",
    "serviceTree": "Service tree",
    "failurePolicy": "Failure policy",
}
WRITTEN: dict[FieldPath, str] = {
    ("identity", "functionalSpecification"): "u6g descriptor init writes it from the workbook itself",
    ("integrity", "contentHash"): "u6g descriptor sign writes it",
    ("integrity", "signature"): "u6g descriptor sign writes it",
}
"""The fields the toolchain writes, which no row fills."""
WHOLE = frozenset({"Condition"})
"""The types the template writes on one row, whole, though they have fields: a condition nests conditions."""
DRAFT = "descriptor.yaml"
TO_FILL = "to fill"
WIDTH = 110
FIELD = re.compile(r"^[A-Za-z0-9_-]+(?:\[\d+\])*(?:\.[A-Za-z0-9_-]+(?:\[\d+\])*)*$")
WHOLE_NUMBER = re.compile(r"^[+-]?\d+$")
NUMBER = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$")
CAMEL = re.compile(r"^[a-z][A-Za-z0-9]*$")
MARKED = {
    "date": "holds a date or a time, which the descriptor writes as text: format the cell as text and type "
    "the value again",
    "error": "holds the error {text}",
    "formula": "holds a formula saved without its value: save the workbook in a spreadsheet application",
}
GUIDE_TEXT = (
    "The functional specification of an agent",
    "This workbook is the tuple specification template of [FW] 3.4: the loop's objectives and, for each "
    "capability, its role, placement, inputs, processing, outputs, configurable parameters and non-"
    "functional requirements. u6g descriptor init --from-workbook <this file> -o <the agent's directory> "
    "drafts the agent's descriptor from it, as descriptor.yaml.",
    "Agent holds the descriptor's fields outside the four capabilities. MS, AE, DE and ACT hold the "
    "fields of each capability, in the groups of [FW] 3.4. Objectives holds one row per objective of the "
    "loop.",
    "Each row of Agent and of the capability sheets fills the descriptor field its Field column names "
    "with the text of its Value column. A row whose Value is empty fills nothing. Group and Description "
    "are there to read; init reads neither.",
    "Values are text: a number, true or false as such, and a list or an object in YAML's flow form, for "
    "example [edge, regional] or {cpu: 500m, memory: 512Mi}.",
    "A list of objects takes one row per field of each item: functions.ms.sources[0].kind, "
    "functions.ms.sources[0].pattern, then functions.ms.sources[1].kind for the second item, the items "
    "numbered from 0 on. A map takes the whole map on its row, or one row per key, such as "
    "functions.ms.windows.default.",
    "Objectives: KPI, a catalog reference such as catalog://kpi/link-availability@1.0.0; Direction, one "
    "of maximize, minimize, holdBelow, holdAbove, holdWithin; Target, a number, an object such as {min: "
    "0.5, max: 0.9}, or the moment the target is bound, such as instantiation; Window, an ISO 8601 "
    "duration such as PT15M; At-risk margin and Rank when the objective has them.",
    "init fills each field from its row alone. A required field the workbook leaves empty becomes a line "
    "marked to fill in the draft, and an optional one stays out of it. u6g descriptor lint lists what is "
    "left; u6g descriptor sign writes the content hash and the signature.",
    "The draft names this workbook by its SHA-256 digest in identity.functionalSpecification.",
)


class InitError(ValueError):
    """What init refuses before it reads a workbook: a draft or a template that exists, a file it cannot
    read."""


@dataclass(frozen=True)
class Where:
    """A row of the workbook."""

    sheet: str
    row: int

    def __str__(self) -> str:
        return f"{self.sheet}, row {self.row}"


@dataclass(frozen=True)
class Fill:
    """What a row fills: the path of a descriptor field and its value."""

    path: FieldPath
    value: Any
    where: Where


@dataclass(frozen=True)
class Problem:
    """Why a row, or the workbook, cannot be drafted from."""

    where: Where | None
    message: str

    def __str__(self) -> str:
        return f"{self.where}: {self.message}" if self.where is not None else self.message


class SpecificationError(Exception):
    """A workbook init cannot draft from: every problem, each with its sheet and row."""

    def __init__(self, problems: list[Problem]) -> None:
        super().__init__("\n".join(str(p) for p in problems))
        self.problems = problems


@dataclass(frozen=True)
class Draft:
    """The draft of a descriptor: its text, its value, the fields left to fill by their JSON Pointers with
    what each takes, the number of values the workbook gave, and the reference to the workbook."""

    text: str
    value: dict[str, Any]
    to_fill: dict[str, str]
    filled: int
    specification: dict[str, str]


def text_of(path: FieldPath) -> str:
    """The path as a row's Field writes it: functions.ms.sources[0].kind."""
    found = ""
    for token in path:
        found += f"[{token}]" if isinstance(token, int) else (f".{token}" if found else token)
    return found


def path_of(text: str) -> FieldPath | None:
    """The path a row's Field names, or None for a text of another form."""
    if not FIELD.match(text):
        return None
    found: list[Token] = []
    for part in text.split("."):
        found.append(part.split("[", 1)[0])
        found.extend(int(index) for index in re.findall(r"\[(\d+)\]", part))
    return tuple(found)


def sheet_of(path: FieldPath) -> str:
    """The sheet whose rows fill a path."""
    head = path[0]
    if head == "objectives":
        return OBJECTIVES
    if head in ("tuple", "functions", "deployment", "failurePolicy") and len(path) > 1:
        if path[1] in CAPABILITIES:
            return CAPABILITY_SHEETS[str(path[1])]
    if path[:2] == ("operations", "capabilityLatencyP99") and len(path) > 2 and path[2] in CAPABILITIES:
        return CAPABILITY_SHEETS[str(path[2])]
    return AGENT


def group_of(path: FieldPath) -> str:
    """The group of a row: on a capability's sheet, the group of [FW] 3.4; on Agent, the descriptor's part."""
    head = str(path[0])
    if sheet_of(path) == AGENT:
        return AGENT_GROUPS.get(head, head[:1].upper() + head[1:])
    if head == "tuple":
        return "Role"
    if head == "deployment":
        return "Placement"
    if head in ("operations", "failurePolicy"):
        return "Non-functional requirements"
    if len(path) > 2:
        return FUNCTION_GROUPS[str(path[1])].get(str(path[2]), "Processing")
    return "Processing"


def _string(statement: ast.stmt | None) -> str | None:
    if (
        isinstance(statement, ast.Expr)
        and isinstance(statement.value, ast.Constant)
        and isinstance(statement.value.value, str)
    ):
        return " ".join(statement.value.value.split())
    return None


def _docstrings() -> dict[str, str]:
    """The descriptions the schema gives its types and fields, which the generated models keep as the string
    under each: by type, and by <model>.<field> with the field's JSON name."""
    found: dict[str, str] = {}
    for module in (descriptor_schema, defs_schema):
        body = ast.parse(inspect.getsource(module)).body
        for statement, after in zip(body, [*body[1:], None], strict=True):
            if isinstance(statement, ast.TypeAlias) and (text := _string(after)):
                found[statement.name.id] = text
            if not isinstance(statement, ast.ClassDef):
                continue
            fields = getattr(getattr(module, statement.name, None), "model_fields", {})
            if doc := ast.get_docstring(statement):
                found[statement.name] = " ".join(doc.split())
            inner = statement.body
            for item, following in zip(inner, [*inner[1:], None], strict=True):
                if isinstance(item, ast.AnnAssign) and isinstance(item.target, ast.Name):
                    if text := _string(following):
                        info = fields.get(item.target.id)
                        name = info.alias if info is not None and info.alias else item.target.id
                        found[f"{statement.name}.{name}"] = text
    return found


class Schema:
    """The descriptor's schema as its model holds it, with the descriptions of its types and fields."""

    def __init__(self) -> None:
        self.root: dict[str, Any] = AgentDescriptor.model_json_schema(by_alias=True)
        self.defs: dict[str, Any] = self.root["$defs"]
        self.docs = _docstrings()

    def resolve(self, node: dict[str, Any]) -> tuple[dict[str, Any], str | None]:
        """A node without its optional wrapping and its reference: its schema and the name of its type."""
        name = None
        while True:
            members = node.get("anyOf")
            if isinstance(members, list):
                kept = [m for m in members if m.get("type") != "null"]
                if len(kept) == 1 and len(kept) < len(members):
                    node = kept[0]
                    continue
            reference = node.get("$ref")
            if isinstance(reference, str):
                name = reference.rsplit("/", 1)[1]
                node = self.defs[name]
                continue
            return node, name

    def child(self, node: dict[str, Any], token: Token) -> dict[str, Any] | None:
        schema, _ = self.resolve(node)
        if isinstance(token, int):
            items = schema.get("items")
            return items if schema.get("type") == "array" and isinstance(items, dict) else None
        properties = schema.get("properties") or {}
        if token in properties:
            found: dict[str, Any] = properties[token]
            return found
        extra = schema.get("additionalProperties")
        if isinstance(extra, dict):
            return extra
        if schema.get("type") == "object" and extra is not False and not properties:
            return {}
        return None

    def at(self, path: FieldPath) -> dict[str, Any] | None:
        """The node of a path, or None where the descriptor has no such field."""
        node: dict[str, Any] | None = self.root
        for token in path:
            if node is None:
                return None
            node = self.child(node, token)
        return node

    def _at(self, path: FieldPath) -> dict[str, Any]:
        node = self.at(path)
        if node is None:
            raise KeyError(text_of(path))
        return node

    def fielded(self, node: dict[str, Any]) -> bool:
        """An object with fields of its own, which the template writes one row per field."""
        schema, name = self.resolve(node)
        return name not in WHOLE and schema.get("type") == "object" and bool(schema.get("properties"))

    def leaf(self, node: dict[str, Any]) -> bool:
        """A node the template writes on one row: a scalar, a map, a condition, or a list of them."""
        schema, _ = self.resolve(node)
        if self.fielded(node):
            return False
        if schema.get("type") == "array":
            return not self.fielded(schema.get("items") or {})
        return True

    def grows(self, node: dict[str, Any]) -> bool:
        """An object with required fields of its own: a draft holds it, with its required fields to fill."""
        schema, _ = self.resolve(node)
        return self.fielded(node) and bool(schema.get("required"))

    def required(self, path: FieldPath) -> bool:
        """Whether the last name of a path is required in its object."""
        if not path or isinstance(path[-1], int):
            return False
        schema, _ = self.resolve(self._at(path[:-1]))
        return path[-1] in (schema.get("required") or [])

    def requirement(self, path: FieldPath) -> str:
        """Whether a field is required, and where: in the descriptor, or in an object it may hold."""
        if not self.required(path):
            return "Optional."
        for cut in range(len(path) - 1, 0, -1):
            head = path[:cut]
            if isinstance(head[-1], int) or not self.required(head):
                return f"Required in {text_of(head)}."
        return "Required."

    def describe(self, path: FieldPath, form: bool = True) -> str:
        """What a field holds, from its description and its type; with form, how a row writes it."""
        node = self._at(path)
        schema, name = self.resolve(node)
        key = path[-1] if path and isinstance(path[-1], str) else None
        owner = self.resolve(self._at(path[:-1]))[1] or "AgentDescriptor" if path else "AgentDescriptor"
        text = (
            (self.docs.get(f"{owner}.{key}") if key is not None else None)
            or (self.docs.get(name) if name else None)
            or schema.get("description")
        )
        parts = [text] if text else []
        kind = schema.get("type")
        values = schema.get("enum")
        if isinstance(values, list):
            parts.append("One of " + ", ".join(str(v) for v in values) + ".")
        elif kind == "array":
            items, item_name = self.resolve(schema.get("items") or {})
            if not text and item_name and self.docs.get(item_name):
                parts.append(f"Each item: {_clause(self.docs[item_name])}.")
            if isinstance(items.get("enum"), list):
                parts.append("Each item one of " + ", ".join(str(v) for v in items["enum"]) + ".")
            parts.append("A list in YAML's flow form, for example [a, b]." if form else "A list.")
        elif kind == "object" and not self.fielded(node):
            parts.append("An object in YAML's flow form, for example {key: value}." if form else "An object.")
        elif kind == "object":
            parts.append("An object of " + ", ".join(schema.get("properties") or {}) + ".")
        elif not parts:
            parts.append(
                {"string": "Text.", "integer": "A whole number.", "number": "A number."}.get(
                    str(kind), "true or false." if kind == "boolean" else "A value."
                )
            )
        return " ".join(parts)

    def brief(self, path: FieldPath) -> str:
        """What a field holds, in a few words, for the comment of a field to fill."""
        node = self._at(path)
        schema, name = self.resolve(node)
        key = path[-1] if isinstance(path[-1], str) else None
        owner = self.resolve(self._at(path[:-1]))[1] or "AgentDescriptor"
        text = (
            (self.docs.get(f"{owner}.{key}") if key is not None else None)
            or (self.docs.get(name) if name else None)
            or schema.get("description")
        )
        kind = schema.get("type")
        if kind == "array" and not text:
            item_name = self.resolve(schema.get("items") or {})[1]
            item = self.docs.get(item_name) if item_name else None
            text = f"a list, each item {_clause(item)}" if item else "a list"
        elif kind == "array":
            text = f"{_clause(str(text))}, a list"
        elif text:
            text = _clause(text)
        values = schema.get("enum")
        if isinstance(values, list):
            choice = "one of " + ", ".join(str(v) for v in values)
            text = choice if not text or text.startswith("one of the") else f"{text}: {choice}"
        elif kind == "object" and self.fielded(node):
            fields = "an object of " + ", ".join(schema.get("properties") or {})
            text = f"{text}: {fields}" if text else fields
        return text or {"string": "text", "integer": "a whole number", "number": "a number"}.get(
            str(kind), "true or false" if kind == "boolean" else "a value"
        )

    def rows(self) -> list[FieldPath]:
        """The path of each row of the template, in the schema's order."""
        found: list[FieldPath] = []

        def walk(node: dict[str, Any], path: FieldPath) -> None:
            schema, _ = self.resolve(node)
            for key, child in (schema.get("properties") or {}).items():
                here = (*path, key)
                if here in WRITTEN or here == ("objectives",):
                    continue
                if self.leaf(child):
                    found.append(here)
                    continue
                child_schema, _ = self.resolve(child)
                if child_schema.get("type") == "array":
                    walk(child_schema["items"], (*here, 0))
                else:
                    walk(child, here)

        walk(self.root, ())
        return found

    def typed(self, node: dict[str, Any], value: xlsx.Value) -> Any:
        """A cell's value as the field takes it; ValueError, worded to follow the field's path, otherwise."""
        if isinstance(value, xlsx.Marked):
            raise ValueError(MARKED[value.kind].format(text=value.text))
        schema, _ = self.resolve(node)
        kind = schema.get("type")
        if kind is None and isinstance(schema.get("enum"), list):
            kind = "string"
        text = value.strip() if isinstance(value, str) else None
        if kind == "string":
            if isinstance(value, bool):
                raise ValueError("holds true or false where the descriptor holds text")
            if text is None:
                raise ValueError(
                    "holds a number where the descriptor holds text: format the cell as text and type the "
                    "value again"
                )
            return text
        if kind == "integer":
            if isinstance(value, bool):
                raise ValueError("holds true or false where the descriptor holds a whole number")
            if isinstance(value, int):
                return value
            if isinstance(value, float) and value.is_integer():
                return int(value)
            if text is not None and WHOLE_NUMBER.match(text):
                return int(text)
            raise ValueError(f"is no whole number: {value!r}")
        if kind == "number":
            if isinstance(value, bool):
                raise ValueError("holds true or false where the descriptor holds a number")
            if isinstance(value, int | float):
                return value
            if text is not None and NUMBER.match(text):
                return int(text) if WHOLE_NUMBER.match(text) else float(text)
            raise ValueError(f"is no number: {value!r}")
        if kind == "boolean":
            if isinstance(value, bool):
                return value
            if text is not None and text.lower() in ("true", "false"):
                return text.lower() == "true"
            raise ValueError(f"is neither true nor false: {value!r}")
        if text is None:
            if kind in ("array", "object"):
                raise ValueError(f"holds {value!r} where the descriptor holds {_kind(kind)}")
            return value
        try:
            loaded = load_value(text)
        except DocumentError as err:
            raise ValueError(str(err)) from err
        if loaded is None:
            raise ValueError("is null: a cell left empty leaves the field out")
        if kind == "array" and not isinstance(loaded, list):
            raise ValueError("is no list: write it in YAML's flow form, for example [a, b]")
        if kind == "object" and not isinstance(loaded, dict):
            raise ValueError("is no object: write it in YAML's flow form, for example {key: value}")
        return loaded

    def ordered(self, value: Any, node: dict[str, Any] | None = None) -> Any:
        """The value with the fields of each object in the schema's order, and the keys of a map as given."""
        node = self.root if node is None else node
        if isinstance(value, dict):
            schema, _ = self.resolve(node)
            properties = schema.get("properties") or {}
            keys = [k for k in properties if k in value] + [k for k in value if k not in properties]
            return {k: self.ordered(value[k], self.child(node, k) or {}) for k in keys}
        if isinstance(value, list):
            return [self.ordered(item, self.child(node, i) or {}) for i, item in enumerate(value)]
        return value


def _clause(text: str) -> str:
    """The first sentence of a description up to its first semicolon, lower-cased for a comment."""
    first = re.split(r"(?<=[a-z0-9)])\. ", text, maxsplit=1)[0].split(";", 1)[0].rstrip(". ")
    if len(first) > 1 and first[0].isupper() and not first[1].isupper():
        return first[0].lower() + first[1:]
    return first


def _kind(kind: str) -> str:
    return "a list in YAML's flow form" if kind == "array" else "an object in YAML's flow form"


# The template


def template() -> list[xlsx.Layout]:
    """The sheets of the template: the guide, Agent, Objectives and one sheet per capability."""
    schema = Schema()
    sheets: dict[str, list[list[str | int | float | bool | None]]] = {
        AGENT: [],
        **{sheet: [] for sheet in CAPABILITY_SHEETS.values()},
    }
    for path in schema.rows():
        description = f"{schema.requirement(path)} {schema.describe(path)}"
        sheets[sheet_of(path)].append([group_of(path), text_of(path), None, description])
    for sheet in CAPABILITY_SHEETS.values():
        sheets[sheet].sort(key=lambda row: GROUPS.index(str(row[0])))
    widths = (24.0, 46.0, 40.0, 100.0)
    fields = [
        xlsx.Layout(name, [list(HEADER), *rows], widths, text=frozenset({2}), wrap=frozenset({3}))
        for name, rows in sheets.items()
    ]
    guide = xlsx.Layout(GUIDE, [[line] for line in GUIDE_TEXT], (120.0,), wrap=frozenset({0}), freeze=False)
    objectives = xlsx.Layout(
        OBJECTIVES,
        [[title for title, _ in OBJECTIVE_COLUMNS]],
        (46.0, 14.0, 24.0, 12.0, 16.0, 8.0),
        text=frozenset(range(len(OBJECTIVE_COLUMNS))),
    )
    return [guide, fields[0], objectives, *fields[1:]]


def write_template(path: Path) -> None:
    """The template written to a new file."""
    try:
        xlsx.write(path, template())
    except FileExistsError:
        raise InitError(f"{path} exists; the template is written to a new file") from None
    except OSError as err:
        raise InitError(f"{path}: {err}") from err


# Reading a workbook


def _blank(value: xlsx.Value | None) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())


def _header(cells: dict[int, xlsx.Value], width: int) -> tuple[str, ...]:
    return tuple(str(cells.get(i, "")).strip() for i in range(width))


def _fields(sheet: xlsx.Sheet, schema: Schema, fills: list[Fill], problems: list[Problem]) -> None:
    if not sheet.rows:
        return
    number, first = sheet.rows[0]
    if _header(first, len(HEADER)) != HEADER:
        problems.append(
            Problem(Where(sheet.name, number), f"the first row is the template's header: {', '.join(HEADER)}")
        )
        return
    for number, cells in sheet.rows[1:]:
        where = Where(sheet.name, number)
        field, value = cells.get(1), cells.get(2)
        if value is None or _blank(value):
            continue
        if not isinstance(field, str) or not field.strip():
            problems.append(Problem(where, "holds a value without a field"))
            continue
        name = field.strip()
        path = path_of(name)
        if path is None:
            problems.append(
                Problem(where, f"{name!r} is no field's path, such as functions.ms.sources[0].kind")
            )
            continue
        if path in WRITTEN:
            problems.append(Problem(where, f"{name}: {WRITTEN[path]}"))
            continue
        written = [text_of(p) for p in WRITTEN if p[: len(path)] == path]
        if written:
            problems.append(
                Problem(
                    where, f"{name} holds {', '.join(written)}, which the toolchain writes: fill its parts"
                )
            )
            continue
        node = schema.at(path)
        if node is None:
            problems.append(Problem(where, f"{name} is no field of the descriptor"))
            continue
        home = sheet_of(path)
        if home != sheet.name:
            problems.append(Problem(where, f"{name} belongs on the sheet {home}"))
            continue
        try:
            fills.append(Fill(path, schema.typed(node, value), where))
        except ValueError as err:
            problems.append(Problem(where, f"{name} {err}"))


def _target(value: xlsx.Value) -> dict[str, Any]:
    """An objective's target: a number, an object, or the moment it is bound."""
    if isinstance(value, xlsx.Marked):
        raise ValueError(MARKED[value.kind].format(text=value.text))
    if isinstance(value, bool):
        raise ValueError("holds true or false where the objective holds its target")
    if isinstance(value, int | float):
        return {"value": value}
    text = value.strip()
    if NUMBER.match(text):
        return {"value": int(text) if WHOLE_NUMBER.match(text) else float(text)}
    if CAMEL.match(text):
        return {"boundAt": text}
    try:
        loaded = load_value(text)
    except DocumentError as err:
        raise ValueError(str(err)) from err
    if isinstance(loaded, dict):
        return loaded
    raise ValueError(
        "is neither a number, an object such as {min: 0.5, max: 0.9}, nor the moment the target is bound, "
        "such as instantiation"
    )


def _objectives(sheet: xlsx.Sheet, schema: Schema, fills: list[Fill], problems: list[Problem]) -> None:
    if not sheet.rows:
        return
    number, first = sheet.rows[0]
    titles = tuple(title for title, _ in OBJECTIVE_COLUMNS)
    if _header(first, len(titles)) != titles:
        problems.append(
            Problem(Where(sheet.name, number), f"the first row is the template's header: {', '.join(titles)}")
        )
        return
    index = 0
    for number, cells in sheet.rows[1:]:
        given = {i: v for i, v in sorted(cells.items()) if i < len(titles) and not _blank(v)}
        if not given:
            continue
        where = Where(sheet.name, number)
        for column, value in given.items():
            title, key = OBJECTIVE_COLUMNS[column]
            path: FieldPath = ("objectives", index, key)
            try:
                typed = _target(value) if key == "target" else schema.typed(schema._at(path), value)
            except ValueError as err:
                problems.append(Problem(where, f"{title} {err}"))
                continue
            fills.append(Fill(path, typed, where))
        index += 1


def _overlaps(fills: list[Fill], problems: list[Problem]) -> None:
    seen: dict[FieldPath, Fill] = {}
    for fill in fills:
        if fill.path in seen:
            problems.append(
                Problem(fill.where, f"{text_of(fill.path)} is filled by {seen[fill.path].where} too")
            )
        else:
            seen[fill.path] = fill
    for fill in fills:
        for cut in range(1, len(fill.path)):
            whole = seen.get(fill.path[:cut])
            if whole is not None:
                problems.append(
                    Problem(
                        fill.where,
                        f"{text_of(fill.path)} is part of {text_of(whole.path)}, which {whole.where} "
                        "fills whole",
                    )
                )
                break


def read_fills(sheets: list[xlsx.Sheet], schema: Schema) -> tuple[list[Fill], list[Problem]]:
    """What each row of the workbook fills, and the problems of the rows that fill nothing init can place."""
    fills: list[Fill] = []
    problems: list[Problem] = []
    for sheet in sheets:
        if sheet.name == GUIDE:
            continue
        if sheet.name == OBJECTIVES:
            _objectives(sheet, schema, fills, problems)
        elif sheet.name == AGENT or sheet.name in CAPABILITY_SHEETS.values():
            _fields(sheet, schema, fills, problems)
        else:
            problems.append(
                Problem(None, f"the sheet {sheet.name!r} is none of the template's: {', '.join(SHEETS)}")
            )
    _overlaps(fills, problems)
    return fills, problems


# The draft


class _Items(dict[int, Any]):
    """The items of a list as its rows give them, by index."""


def _assemble(fills: list[Fill], problems: list[Problem]) -> dict[str, Any]:
    root: dict[str, Any] = {}
    under: dict[FieldPath, list[Fill]] = {}
    for fill in fills:
        node: Any = root
        for i, token in enumerate(fill.path[:-1]):
            following = fill.path[i + 1]
            if isinstance(following, int):
                under.setdefault(fill.path[: i + 1], []).append(fill)
            node = node.setdefault(token, _Items() if isinstance(following, int) else {})
        node[fill.path[-1]] = fill.value

    def finish(value: Any, path: FieldPath) -> Any:
        if isinstance(value, _Items):
            indices = sorted(value)
            if indices != list(range(len(indices))):
                missing = min(set(range(indices[-1] + 1)) - set(indices))
                after = [f for f in under.get(path, []) if int(f.path[len(path)]) > missing]
                where = min(after, key=lambda f: (f.where.sheet, f.where.row)).where if after else None
                problems.append(
                    Problem(
                        where,
                        f"{text_of(path)} has no item [{missing}]: a list takes its items from [0] on, one "
                        "after the other",
                    )
                )
            return [finish(value[i], (*path, i)) for i in indices]
        if isinstance(value, dict):
            return {k: finish(v, (*path, k)) for k, v in value.items()}
        return value

    found: dict[str, Any] = finish(root, ())
    return found


def _errors(value: dict[str, Any]) -> list[dict[str, Any]]:
    try:
        AgentDescriptor.model_validate(value)
    except ValidationError as err:
        return [dict(e) for e in err.errors(include_url=False)]
    return []


def _place(tree: dict[str, Any], path: FieldPath, value: Any) -> None:
    node: Any = tree
    for token in path[:-1]:
        node = node[token]
    node[path[-1]] = value


def _closest(location: FieldPath, fills: list[Fill]) -> Fill | None:
    best, depth = None, -1
    for fill in fills:
        common = 0
        for a, b in zip(fill.path, location, strict=False):
            if a != b:
                break
            common += 1
        if common in (len(fill.path), len(location)) and common > depth:
            best, depth = fill, common
    return best


def _relative(workbook: Path, directory: Path) -> str:
    try:
        return PurePath(os.path.relpath(workbook.resolve(), directory.resolve())).as_posix()
    except ValueError:
        return workbook.resolve().as_posix()


def draft(workbook: Path, directory: Path) -> Draft:
    """The draft of the descriptor from a workbook, for the agent's directory: its reference to the workbook
    is relative to that directory."""
    try:
        data = workbook.read_bytes()
    except OSError as err:
        raise InitError(f"{workbook}: {err}") from err
    schema = Schema()
    fills, problems = read_fills(xlsx.read(workbook), schema)
    if problems:
        raise SpecificationError(problems)
    tree = _assemble(fills, problems)
    if problems:
        raise SpecificationError(problems)
    specification = {
        "ref": _relative(workbook, directory),
        "digest": f"sha256:{hashlib.sha256(data).hexdigest()}",
    }
    tree.setdefault("identity", {})["functionalSpecification"] = specification
    comments: dict[FieldPath, str] = {}
    while True:
        missing = [
            tuple(e["loc"])
            for e in _errors(tree)
            if e["type"] == "missing" and tuple(e["loc"]) not in comments
        ]
        grown = False
        for location in missing:
            node = schema.at(location)
            if node is not None and schema.grows(node):
                _place(tree, location, {})
                grown = True
            else:
                comments[location] = WRITTEN.get(location) or f"{TO_FILL}: {schema.brief(location)}"
        if not grown:
            break
    for error in _errors(tree):
        location = tuple(error["loc"])
        if error["type"] == "missing" and location in comments:
            continue
        fill = _closest(location, fills)
        at = f" (at {pointer(*location)})" if fill is None or len(location) > len(fill.path) else ""
        name = text_of(fill.path) if fill is not None else pointer(*location)
        problems.append(Problem(fill.where if fill else None, f"{name}: {error['msg']}{at}"))
    if problems:
        raise SpecificationError(problems)
    tree.setdefault("integrity", {})
    for key in ("contentHash", "signature"):
        comments[("integrity", key)] = WRITTEN[("integrity", key)]
    for location in comments:
        _place(tree, location, None)
    value: dict[str, Any] = schema.ordered(tree)
    text = emit(value, comments, specification)
    document = parse(text)
    if document.value != value:
        raise SpecificationError([Problem(None, "the draft does not read back as it is written")])
    order = sorted(comments, key=lambda location: document.position(pointer(*location)))
    to_fill = {pointer(*c): comments[c] for c in order if c not in WRITTEN}
    return Draft(text, value, to_fill, len(fills), specification)


def write_draft(workbook: Path, directory: Path) -> tuple[Draft, Path]:
    """The draft written as the agent directory's descriptor.yaml, which init writes new."""
    target = directory / DRAFT
    if target.exists():
        raise InitError(f"{target} exists; init writes a new draft and leaves that one as it is")
    made = draft(workbook, directory)
    try:
        directory.mkdir(parents=True, exist_ok=True)
        with target.open("x") as out:
            out.write(made.text)
    except OSError as err:
        raise InitError(f"{target}: {err}") from err
    return made, target


# YAML with comments


def _plain(text: str, flow: bool) -> bool:
    """Whether a string reads back as itself unquoted."""
    if not text or text != text.strip() or any(c in text for c in "\n\r\t"):
        return False
    if flow and any(c in text for c in ",[]{}"):
        return False
    probe = f"k: [{text}]" if flow else f"k: {text}"
    try:
        loaded = load_value(probe)
    except DocumentError:
        return False
    return bool(loaded == {"k": [text] if flow else text})


def _float(value: float) -> str:
    text = repr(value)
    if "e" in text:
        mantissa, _, exponent = text.partition("e")
        mantissa = mantissa if "." in mantissa else f"{mantissa}.0"
        exponent = exponent if exponent[0] in "+-" else f"+{exponent}"
        return f"{mantissa}e{exponent}"
    return text if "." in text else f"{text}.0"


def _scalar(value: Any, flow: bool = False) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return _float(value)
    if isinstance(value, str):
        return value if _plain(value, flow) else json.dumps(value, ensure_ascii=False)
    raise TypeError(f"no scalar: {value!r}")


def _flow(value: Any) -> str | None:
    """A list of scalars, or of such lists, in YAML's flow form; None for anything else."""
    if isinstance(value, dict):
        return None
    if not isinstance(value, list):
        return _scalar(value, flow=True)
    parts = [_flow(item) for item in value]
    if any(part is None for part in parts):
        return None
    return "[" + ", ".join(str(part) for part in parts) + "]"


def _inline(value: Any, lead: str) -> str | None:
    """The value on its key's line: a scalar, an empty object or list, or a short list of scalars."""
    if isinstance(value, dict):
        return "{}" if not value else None
    if isinstance(value, list):
        if not value:
            return "[]"
        flow = _flow(value)
        if flow is None or len(lead) + len(flow) > WIDTH:
            return None
        try:
            return flow if load_value(f"k: {flow}") == {"k": value} else None
        except DocumentError:
            return None
    return _scalar(value)


def _mapping(
    value: dict[str, Any],
    path: FieldPath,
    indent: int,
    lines: list[str],
    comments: dict[FieldPath, str],
    first: str | None = None,
) -> None:
    for i, (key, child) in enumerate(value.items()):
        here = (*path, key)
        lead = (first if first is not None and i == 0 else " " * indent) + f"{_scalar(key)}:"
        if child is None and here in comments:
            lines.append(f"{lead} null  # {comments[here]}")
            continue
        inline = _inline(child, lead + " ")
        if inline is not None:
            lines.append(f"{lead} {inline}")
        elif isinstance(child, dict):
            lines.append(lead)
            _mapping(child, here, indent + 2, lines, comments)
        else:
            lines.append(lead)
            _sequence(child, here, indent + 2, lines, comments)


def _sequence(
    value: list[Any], path: FieldPath, indent: int, lines: list[str], comments: dict[FieldPath, str]
) -> None:
    dash = " " * indent + "- "
    for i, item in enumerate(value):
        here = (*path, i)
        if isinstance(item, dict) and item:
            _mapping(item, here, indent + 2, lines, comments, first=dash)
            continue
        inline = _inline(item, dash)
        if inline is not None:
            lines.append(f"{dash}{inline}")
        else:
            lines.append(dash.rstrip())
            _sequence(item, here, indent + 2, lines, comments)


def emit(value: dict[str, Any], comments: dict[FieldPath, str], specification: dict[str, str]) -> str:
    """The draft's YAML: each field to fill as null with its comment, under a header naming the workbook."""
    lines = [
        "# A draft of the descriptor, made by u6g descriptor init from the functional specification",
        f"# {specification['ref']} ({specification['digest']}).",
        f'# Each line marked "{TO_FILL}" waits for its value; u6g descriptor lint lists what is left, and',
        "# u6g descriptor sign writes the content hash and the signature.",
    ]
    _mapping(value, (), 0, lines, comments)
    return "\n".join(lines) + "\n"


__all__ = [
    "CAPABILITY_SHEETS",
    "DRAFT",
    "FUNCTION_GROUPS",
    "GROUPS",
    "HEADER",
    "OBJECTIVE_COLUMNS",
    "SHEETS",
    "WRITTEN",
    "Draft",
    "Fill",
    "InitError",
    "Problem",
    "Schema",
    "SpecificationError",
    "Where",
    "draft",
    "emit",
    "group_of",
    "path_of",
    "read_fills",
    "sheet_of",
    "template",
    "text_of",
    "write_draft",
    "write_template",
]
