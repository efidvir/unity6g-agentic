"""Work item 0.5, u6g descriptor init: the draft of a descriptor from the agent's functional specification, a
workbook in the toolchain's template (u6g_cli.descriptor.workbook, u6g_cli.descriptor.xlsx).

- The template: one row for each field of the descriptor a contributor fills, on the sheet of its part, the
  capability sheets in the groups of [FW] 3.4; its bytes depend on its content alone, and it reads back as
  written.
- The blank template drafts the descriptor's required fields, each to fill, and nothing else: lint's schema
  findings are those fields and the two values sign writes.
- [FW] 3.4: the reference agent's functional specification drafts its descriptor, which then signs and lints
  clean.
- [FW] 9.2: over generated workbooks, a field of the draft comes from its row alone, and each required field
  the workbook leaves empty is to fill (a property test).
- What init refuses, each problem with its sheet and row, nothing written.
- Workbooks as spreadsheet applications save them: shared and rich strings, numbers, booleans, dates by their
  format, errors, formulas with and without their values; files that are no workbook.
- The command."""

import hashlib
import json
import zipfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from hypothesis import given, settings
from hypothesis import strategies as st
from u6g_cli.descriptor import CatalogView, LocalSigner, TrustStore, lint, parse, sign, xlsx
from u6g_cli.descriptor.commands import write_integrity
from u6g_cli.descriptor.lint import schema_violations
from u6g_cli.descriptor.workbook import (
    CAPABILITY_SHEETS,
    FUNCTION_GROUPS,
    GROUPS,
    HEADER,
    OBJECTIVE_COLUMNS,
    SHEETS,
    WRITTEN,
    InitError,
    Schema,
    SpecificationError,
    draft,
    group_of,
    path_of,
    sheet_of,
    template,
    text_of,
    write_draft,
    write_template,
)
from u6g_cli.main import main

ROOT = Path(__file__).resolve().parents[1]
REFERENCE = ROOT / "examples" / "contracts" / "descriptor" / "link-assurance.yaml"
CATALOG = CatalogView.from_directory(ROOT / "catalog")
SCHEMA = Schema()
SIGNED = {"/integrity/contentHash", "/integrity/signature"}
TITLES = [title for title, _ in OBJECTIVE_COLUMNS]
REQUIRED = [
    "/descriptorVersion",
    "/kind",
    "/identity/id",
    "/identity/version",
    "/identity/name",
    "/identity/publisher/org",
    "/tuple/ms/mode",
    "/tuple/ae/mode",
    "/tuple/de/mode",
    "/tuple/act/mode",
    "/scope/domain",
    "/scope/selectors",
    "/scope/observation/objectClasses",
    "/scope/observation/metrics",
    "/operations/mode",
    "/operations/latencyClass",
    "/operations/loopBudget",
    "/policies/authorityMode",
    "/policies/conflictPolicy/kind",
    "/policies/priorityBand/requested",
    "/failurePolicy",
]

type FieldPath = tuple[str | int, ...]


def reference() -> dict[str, Any]:
    value: dict[str, Any] = yaml.safe_load(REFERENCE.read_text())
    return value


def rows_of(value: Any, path: FieldPath = ()) -> Iterator[tuple[FieldPath, Any]]:
    """The rows a descriptor's value takes in the template: each field a contributor fills, with its value."""
    node = SCHEMA.at(path)
    assert node is not None, text_of(path)
    if path and SCHEMA.leaf(node):
        yield path, value
    elif isinstance(value, dict):
        for key, child in value.items():
            here = (*path, key)
            if here not in WRITTEN and here != ("objectives",):
                yield from rows_of(child, here)
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from rows_of(item, (*path, index))


def objective_cells(value: dict[str, Any]) -> Iterator[tuple[FieldPath, Any]]:
    for index, objective in enumerate(value.get("objectives", [])):
        for _, key in OBJECTIVE_COLUMNS:
            if key in objective:
                yield ("objectives", index, key), objective[key]


def cell(value: Any) -> str:
    """A value as a contributor writes it in a cell formatted as text."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int | float):
        return repr(value)
    if isinstance(value, str):
        return value
    return json.dumps(value)


def target_cell(target: dict[str, Any]) -> str:
    if set(target) == {"boundAt"}:
        return str(target["boundAt"])
    if set(target) == {"value"}:
        return repr(target["value"])
    return json.dumps(target)


def book(
    path: Path,
    fills: list[tuple[FieldPath, Any]],
    extra: dict[str, list[list[Any]]] | None = None,
    raw: bool = False,
    replace: dict[str, list[list[Any]]] | None = None,
) -> Path:
    """A workbook in the template's form holding the fields given, objectives included; extra adds rows to a
    sheet as they are, or a sheet of its own, and replace sets a sheet's rows; with raw, values are written as
    given."""
    sheets: dict[str, list[list[Any]]] = {
        name: [list(HEADER)] for name in ("Agent", *CAPABILITY_SHEETS.values())
    }
    table: dict[int, dict[str, Any]] = {}
    for path_, value in fills:
        if path_[0] == "objectives":
            table.setdefault(int(path_[1]), {})[str(path_[2])] = value
            continue
        sheets[sheet_of(path_)].append([group_of(path_), text_of(path_), value if raw else cell(value), None])
    objectives: list[list[Any]] = [list(TITLES)]
    for index in sorted(table):
        given = table[index]
        objectives.append(
            [
                None
                if key not in given
                else given[key]
                if raw
                else target_cell(given[key])
                if key == "target"
                else cell(given[key])
                for _, key in OBJECTIVE_COLUMNS
            ]
        )
    sheets["Objectives"] = objectives
    for name, rows in (extra or {}).items():
        sheets.setdefault(name, []).extend(rows)
    sheets.update(replace or {})
    layouts = [
        xlsx.Layout(name, rows, (20.0,) * max(len(r) for r in rows), text=frozenset({2}))
        for name, rows in sheets.items()
    ]
    xlsx.write(path, layouts)
    return path


def compress(fills: list[tuple[FieldPath, Any]]) -> list[tuple[FieldPath, Any]]:
    """The fills with the items of each list numbered from 0, in their order: what a workbook holds after
    rows are left out."""
    seen: dict[FieldPath, dict[int, int]] = {}
    found = []
    for path, value in fills:
        new: list[str | int] = []
        for token in path:
            if isinstance(token, int):
                numbers = seen.setdefault(tuple(new), {})
                numbers.setdefault(token, len(numbers))
                new.append(numbers[token])
            else:
                new.append(token)
        found.append((tuple(new), value))
    return found


def value_at(value: Any, path: FieldPath) -> Any:
    for token in path:
        value = value[token]
    return value


def scalars(value: Any, path: FieldPath = ()) -> Iterator[FieldPath]:
    if isinstance(value, dict):
        for key, child in value.items():
            yield from scalars(child, (*path, key))
    elif isinstance(value, list):
        for index, child in enumerate(value):
            yield from scalars(child, (*path, index))
    else:
        yield path


def pointer_of(path: FieldPath) -> str:
    return "".join(f"/{token}" for token in path)


# The template


def test_the_template_has_a_row_for_each_field_a_contributor_fills(tmp_path: Path) -> None:
    layouts = template()
    assert [layout.name for layout in layouts] == list(SHEETS)
    rows = {layout.name: layout.rows for layout in layouts}
    assert rows["Objectives"] == [TITLES]
    found: list[FieldPath] = []
    for name in ("Agent", *CAPABILITY_SHEETS.values()):
        assert rows[name][0] == list(HEADER)
        for group, field, value, description in rows[name][1:]:
            path = path_of(str(field))
            assert path is not None and sheet_of(path) == name and group == group_of(path)
            assert value is None
            assert str(description).startswith(("Required", "Optional"))
            found.append(path)
        if name != "Agent":
            groups = [GROUPS.index(str(row[0])) for row in rows[name][1:]]
            assert groups == sorted(groups)
    assert found and sorted(found, key=text_of) == sorted(SCHEMA.rows(), key=text_of)
    assert len(set(found)) == len(found)
    zeroed = {tuple(0 if isinstance(t, int) else t for t in p) for p, _ in rows_of(reference())}
    assert zeroed <= set(found)
    for capability, groups_ in FUNCTION_GROUPS.items():
        model = SCHEMA.at(("functions", capability))
        assert model is not None
        assert set(groups_) == set(SCHEMA.resolve(model)[0]["properties"])
        assert set(groups_.values()) <= set(GROUPS)
    assert not any(p[: len(w)] == w for p in found for w in WRITTEN)
    first, second = tmp_path / "a.xlsx", tmp_path / "b.xlsx"
    write_template(first)
    write_template(second)
    assert first.read_bytes() == second.read_bytes() == xlsx.to_bytes(template())
    with pytest.raises(InitError, match="exists; the template is written to a new file"):
        write_template(first)
    read = {sheet.name: sheet for sheet in xlsx.read(first)}
    for layout in layouts:
        expected = [
            (number, {i: v for i, v in enumerate(row) if v is not None})
            for number, row in enumerate(layout.rows, start=1)
        ]
        assert read[layout.name].rows == expected


def test_the_blank_template_drafts_the_required_fields_to_fill(tmp_path: Path) -> None:
    spec = tmp_path / "spec.xlsx"
    write_template(spec)
    made, target = write_draft(spec, tmp_path / "agent")
    assert list(made.to_fill) == REQUIRED and made.filled == 0
    assert made.specification == {
        "ref": "../spec.xlsx",
        "digest": "sha256:" + hashlib.sha256(spec.read_bytes()).hexdigest(),
    }
    assert target.read_text() == made.text
    document = parse(made.text)
    assert document.value == made.value
    held = {pointer_of(p) for p in scalars(made.value) if value_at(made.value, p) is not None}
    assert held == {"/identity/functionalSpecification/ref", "/identity/functionalSpecification/digest"}
    assert {v.pointer for v in schema_violations(made.value)} == set(REQUIRED) | SIGNED
    lines = made.text.splitlines()
    for at in REQUIRED:
        line = lines[document.position(at)[0] - 1]
        assert line.endswith(made.to_fill[at]) and ": null  # to fill: " in line
    for at in sorted(SIGNED):
        assert lines[document.position(at)[0] - 1].endswith(": null  # u6g descriptor sign writes it")
    assert made.text.startswith("# A draft of the descriptor, made by u6g descriptor init")
    report = lint(document, CATALOG, None)
    assert {v.pointer for v in report.violations if v.rule.id == "SCH-01"} == set(REQUIRED) | SIGNED
    with pytest.raises(InitError, match="exists; init writes a new draft"):
        write_draft(spec, tmp_path / "agent")


def test_fw_3_4_the_reference_agents_functional_specification_drafts_its_descriptor(tmp_path: Path) -> None:
    """[FW] 3.4: the functional specification in the template, the loop's objectives and each capability's
    groups, drafts the descriptor; completed by the toolchain's signature, it lints clean."""
    value = reference()
    fills = [*rows_of(value), *objective_cells(value)]
    (tmp_path / "fs").mkdir()
    spec = book(tmp_path / "fs" / "link-assurance.xlsx", fills)
    made = draft(spec, tmp_path)
    expected = json.loads(json.dumps(value))
    expected["identity"]["functionalSpecification"] = {
        "ref": "fs/link-assurance.xlsx",
        "digest": "sha256:" + hashlib.sha256(spec.read_bytes()).hexdigest(),
    }
    expected["integrity"]["contentHash"] = None
    expected["integrity"]["signature"] = None
    assert made.value == expected
    assert made.to_fill == {} and made.filled == len(fills)
    key = Ed25519PrivateKey.generate()
    text = write_integrity(made.text, sign(made.value, LocalSigner("example-publisher", key)))
    trust = TrustStore({"unity6g.example": {"example": {"example-publisher": key.public_key()}}})
    report = lint(parse(text), CATALOG, trust)
    assert report.passed, report.text()


FILLS = [*rows_of(reference()), *objective_cells(reference())]


@settings(max_examples=40, deadline=None)
@given(kept=st.lists(st.booleans(), min_size=len(FILLS), max_size=len(FILLS)))
def test_fw_9_2_a_field_of_the_draft_comes_from_its_row_alone(
    kept: list[bool], tmp_path_factory: Any
) -> None:
    """[FW] 9.2, nothing filled by a default the contributor has not seen: over workbooks holding any part of
    the reference agent's fields, each field of the draft holds what its row gives, every other value of the
    draft is the workbook's reference or null, and each null is a required field the workbook leaves empty,
    marked to fill, which lint's schema check finds, as it finds nothing else but the two values sign
    writes."""
    fills = compress([fill for fill, keep in zip(FILLS, kept, strict=True) if keep])
    spec = book(tmp_path_factory.mktemp("fs") / "spec.xlsx", fills)
    made = draft(spec, spec.parent)
    for path, value in fills:
        assert value_at(made.value, path) == value, text_of(path)
    filled = [p for p, _ in fills]
    for path in scalars(made.value):
        held = value_at(made.value, path)
        if held is None:
            assert pointer_of(path) in made.to_fill or pointer_of(path) in SIGNED
        else:
            assert path[:2] == ("identity", "functionalSpecification") or any(
                path[: len(f)] == f for f in filled
            ), text_of(path)
    for at in made.to_fill:
        path = tuple(int(t) if t.isdigit() else t for t in at.split("/")[1:])
        assert SCHEMA.required(path), at
        assert not any(f[: len(path)] == path for f in filled), at
    assert {v.pointer for v in schema_violations(made.value)} == set(made.to_fill) | SIGNED
    document = parse(made.text)
    lines = made.text.splitlines()
    for at in made.to_fill:
        assert ": null  # to fill: " in lines[document.position(at)[0] - 1]


@given(
    st.lists(
        st.one_of(st.from_regex(r"[a-z][A-Za-z0-9_-]{0,8}", fullmatch=True), st.integers(0, 30)),
        min_size=1,
        max_size=6,
    ).filter(lambda tokens: isinstance(tokens[0], str))
)
def test_a_rows_field_names_its_path(tokens: list[str | int]) -> None:
    path = tuple(tokens)
    assert path_of(text_of(path)) == path


# What init refuses

VALID: list[tuple[FieldPath, Any]] = [
    (("identity", "id"), "example.minimal"),
    (("scope", "domain"), "transport"),
]


@pytest.mark.parametrize(
    ("case", "fills", "extra", "where", "expected"),
    [
        (
            "an unknown sheet",
            [],
            {"Notes": [["a note"]]},
            None,
            "the sheet 'Notes' is none of the template's",
        ),
        (
            "a header of another form",
            [],
            None,
            "MS, row 1",
            "the first row is the template's header: Group, Field, Value, Description",
        ),
        ("a field of no form", [(("functions..ms",), "x")], None, "Agent, row 4", "is no field's path"),
        (
            "a field the descriptor lacks",
            [(("identity", "colour"), "x")],
            None,
            "Agent, row 4",
            "no field of",
        ),
        (
            "a field on another sheet",
            [],
            {"Agent": [["Processing", "functions.ms.technique", "deterministic"]]},
            "Agent, row 4",
            "functions.ms.technique belongs on the sheet MS",
        ),
        (
            "a field sign writes",
            [(("integrity", "signature"), "x")],
            None,
            "Agent, row 4",
            "integrity.signature: u6g descriptor sign writes it",
        ),
        (
            "a field init writes",
            [(("identity", "functionalSpecification"), "x")],
            None,
            "Agent, row 4",
            "identity.functionalSpecification: u6g descriptor init writes it from the workbook itself",
        ),
        (
            "a whole that holds a field the toolchain writes",
            [(("integrity",), {"sbom": []})],
            None,
            "Agent, row 4",
            "integrity holds integrity.contentHash, integrity.signature, which the toolchain writes",
        ),
        (
            "a field filled twice",
            [(("identity", "id"), "again")],
            None,
            "Agent, row 4",
            "identity.id is filled by Agent, row 2 too",
        ),
        (
            "a part of a field filled whole",
            [
                (("functions", "ms", "sources"), [{"kind": "catalog://a/b@1.0.0", "pattern": "poll"}]),
                (("functions", "ms", "sources", 0, "interval"), "PT1S"),
            ],
            None,
            "MS, row 3",
            "functions.ms.sources[0].interval is part of functions.ms.sources, which MS, row 2 fills whole",
        ),
        (
            "a list without its first item",
            [(("functions", "ms", "sources", 1, "kind"), "catalog://a/b@1.0.0")],
            None,
            "MS, row 2",
            "functions.ms.sources has no item [0]",
        ),
        (
            "a value without a field",
            [],
            {"Agent": [["Identity", None, "x"]]},
            "Agent, row 4",
            "holds a value without a field",
        ),
        (
            "text in a number field",
            [(("scope", "maxObjects"), "many")],
            None,
            "Agent, row 4",
            "is no whole number",
        ),
        (
            "a list of another form",
            [(("scope", "selectors"), {"a": "b"})],
            None,
            "Agent, row 4",
            "is no list",
        ),
        ("YAML of another form", [(("identity", "labels"), "[a")], None, "Agent, row 4", "is no YAML"),
        ("null", [(("identity", "labels"), "null")], None, "Agent, row 4", "is null: a cell left empty"),
        (
            "a value the schema refuses",
            [(("objectives", 0, "direction"), "maximise")],
            None,
            "Objectives, row 2",
            "objectives[0].direction: Input should be 'maximize'",
        ),
        (
            "a target of no form",
            [(("objectives", 0, "target"), [1, 2])],
            None,
            "Objectives, row 2",
            "Target is neither a number",
        ),
    ],
)
def test_what_init_refuses(
    tmp_path: Path,
    case: str,
    fills: list[tuple[FieldPath, Any]],
    extra: dict[str, list[list[Any]]] | None,
    where: str | None,
    expected: str,
) -> None:
    replace = (
        {"MS": [["Field", "Value"], ["functions.ms.technique", "deterministic"]]}
        if case == "a header of another form"
        else None
    )
    spec = book(tmp_path / "spec.xlsx", [*VALID, *fills], extra, replace=replace)
    with pytest.raises(SpecificationError) as raised:
        write_draft(spec, tmp_path / "agent")
    messages = [str(p) for p in raised.value.problems]
    assert any(expected in m and (where is None or m.startswith(f"{where}: ")) for m in messages), messages
    assert not (tmp_path / "agent").exists()


def test_a_number_where_text_belongs_and_text_where_a_number_belongs(tmp_path: Path) -> None:
    spec = book(
        tmp_path / "spec.xlsx",
        [
            (("identity", "version"), 1.5),
            (("scope", "maxObjects"), 200),
            (("actionSpace", 0, "idempotent"), True),
        ],
        raw=True,
    )
    with pytest.raises(SpecificationError) as raised:
        draft(spec, tmp_path)
    assert [str(p) for p in raised.value.problems] == [
        "Agent, row 2: identity.version holds a number where the descriptor holds text: format the cell as "
        "text and type the value again"
    ]
    fine = book(
        tmp_path / "fine.xlsx",
        [(("scope", "maxObjects"), 200), (("actionSpace", 0, "idempotent"), True)],
        raw=True,
    )
    made = draft(fine, tmp_path)
    assert made.value["scope"]["maxObjects"] == 200 and made.value["actionSpace"][0]["idempotent"] is True


# Workbooks as spreadsheet applications save them

MAIN = 'xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"'
RELS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"


def package(path: Path, sheet: str, styles: bool = True, doctype: bool = False) -> Path:
    """A workbook as a spreadsheet application writes one: shared strings, a styles part, the sheet given."""
    shared = (
        f"<sst {MAIN}><si><t>identity.name</t></si>"
        "<si><r><t>Wireless </t></r><r><rPr><b/></rPr><t>link</t></r>"
        "<rPh><t>phonetic</t></rPh></si></sst>"
    )
    parts = {
        "[Content_Types].xml": "<Types/>",
        "_rels/.rels": (
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            f'<Relationship Id="rId1" Type="{RELS}/officeDocument" Target="/xl/workbook.xml"/>'
            "</Relationships>"
        ),
        "xl/workbook.xml": (
            f'<workbook {MAIN} xmlns:r="{RELS}"><sheets>'
            '<sheet name="Agent" sheetId="1" r:id="rId7"/></sheets>'
            "</workbook>"
        ),
        "xl/_rels/workbook.xml.rels": (
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            f'<Relationship Id="rId7" Type="{RELS}/worksheet" Target="worksheets/sheet1.xml"/>'
            f'<Relationship Id="rId8" Type="{RELS}/sharedStrings" Target="sharedStrings.xml"/>'
            + (f'<Relationship Id="rId9" Type="{RELS}/styles" Target="styles.xml"/>' if styles else "")
            + "</Relationships>"
        ),
        "xl/sharedStrings.xml": shared,
        "xl/styles.xml": (
            f'<styleSheet {MAIN}><numFmts count="1">'
            '<numFmt numFmtId="164" formatCode="dd/mm/yyyy;@"/></numFmts>'
            '<cellXfs count="4"><xf numFmtId="0"/><xf numFmtId="14"/><xf numFmtId="164"/><xf numFmtId="49"/>'
            "</cellXfs></styleSheet>"
        ),
        "xl/worksheets/sheet1.xml": (
            ('<!DOCTYPE worksheet [<!ENTITY a "aaaa">]>' if doctype else "")
            + f"<worksheet {MAIN}><sheetData>{sheet}</sheetData></worksheet>"
        ),
    }
    with zipfile.ZipFile(path, "w") as archive:
        for name, text in parts.items():
            archive.writestr(name, text)
    return path


def test_the_cells_of_a_workbook_as_spreadsheet_applications_save_them(tmp_path: Path) -> None:
    sheet = (
        '<row r="2"><c r="A2" t="s"><v>0</v></c><c r="B2" t="s"><v>1</v></c><c r="C2"><v>200</v></c>'
        '<c r="D2"><v>0.002</v></c><c r="E2" t="b"><v>1</v></c><c r="F2" s="1"><v>46363</v></c>'
        '<c r="G2" s="2"><v>46363</v></c><c r="H2" s="3"><v>7</v></c><c r="I2" t="e"><v>#N/A</v></c>'
        '<c r="J2" t="str"><f>A2</f><v>identity.name</v></c><c r="K2"><f>1+1</f></c>'
        '<c r="AB2" t="inlineStr"><is><r><t xml:space="preserve">in </t></r><r><t>line</t></r></is></c></row>'
        '<row r="5"><c t="inlineStr"><is><t>no reference</t></is></c><c><v>-3</v></c></row>'
    )
    found = xlsx.read(package(tmp_path / "saved.xlsx", sheet))
    assert [s.name for s in found] == ["Agent"]
    assert found[0].rows == [
        (
            2,
            {
                0: "identity.name",
                1: "Wireless link",
                2: 200,
                3: 0.002,
                4: True,
                5: xlsx.Marked("date", "46363"),
                6: xlsx.Marked("date", "46363"),
                7: 7,
                8: xlsx.Marked("error", "#N/A"),
                9: "identity.name",
                10: xlsx.Marked("formula", "1+1"),
                27: "in line",
            },
        ),
        (5, {0: "no reference", 1: -3}),
    ]
    plain = xlsx.read(
        package(tmp_path / "plain.xlsx", '<row r="1"><c r="A1" s="1"><v>1</v></c></row>', styles=False)
    )
    assert plain[0].rows == [(1, {0: 1})]


@pytest.mark.parametrize(
    ("make", "expected"),
    [
        (lambda p: p.write_bytes(b"not a zip"), "is no workbook (.xlsx)"),
        (
            lambda p: zipfile.ZipFile(p, "w").close(),
            "is no workbook (.xlsx): its package names no main part",
        ),
        (lambda p: package(p, "", doctype=True), "declares a document type"),
        (lambda p: package(p, '<row r="1"><c r="A1" t="s"><v>9</v></c></row>'), "names no shared string"),
    ],
)
def test_files_that_hold_no_workbook_are_refused(tmp_path: Path, make: Any, expected: str) -> None:
    path = tmp_path / "file.xlsx"
    make(path)
    with pytest.raises(xlsx.WorkbookError, match=expected.replace("(", r"\(").replace(")", r"\)")):
        xlsx.read(path)


def test_dates_errors_and_formulas_without_their_values_are_refused_with_their_rows(tmp_path: Path) -> None:
    header = (
        '<row r="1">'
        + "".join(
            f'<c r="{c}1" t="inlineStr"><is><t>{t}</t></is></c>' for c, t in zip("ABCD", HEADER, strict=True)
        )
        + "</row>"
    )

    def row(number: int, field: str, value: str) -> str:
        return f'<row r="{number}"><c r="B{number}" t="inlineStr"><is><t>{field}</t></is></c>{value}</row>'

    sheet = (
        header
        + row(2, "identity.name", '<c r="C2" s="2"><v>46363</v></c>')
        + row(3, "identity.id", '<c r="C3" t="e"><v>#REF!</v></c>')
        + row(4, "scope.domain", '<c r="C4"><f>B4</f></c>')
        + row(5, "identity.version", '<c r="C5" t="str"><f>"1."&amp;"0.0"</f><v>1.0.0</v></c>')
    )
    with pytest.raises(SpecificationError) as raised:
        draft(package(tmp_path / "saved.xlsx", sheet), tmp_path)
    assert [str(p) for p in raised.value.problems] == [
        "Agent, row 2: identity.name holds a date or a time, which the descriptor writes as text: format the "
        "cell as text and type the value again",
        "Agent, row 3: identity.id holds the error #REF!",
        "Agent, row 4: scope.domain holds a formula saved without its value: save the workbook in a "
        "spreadsheet application",
    ]


# The command


def test_the_command(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    spec, agent = tmp_path / "spec.xlsx", tmp_path / "agent"
    assert main(["descriptor", "init", "--template", str(spec)]) == 0
    assert capsys.readouterr().out == f"wrote the template of the functional specification to {spec}\n"
    assert main(["descriptor", "init", "--template", str(spec)]) == 2
    assert "exists; the template is written to a new file" in capsys.readouterr().err
    assert main(["descriptor", "init", "--from-workbook", str(spec)]) == 2
    assert "init takes the agent's directory" in capsys.readouterr().err
    assert main(["descriptor", "init", "--from-workbook", str(spec), "-o", str(agent)]) == 0
    printed = capsys.readouterr().out.splitlines()
    assert printed[0] == (
        f"drafted {agent / 'descriptor.yaml'} from {spec}: 0 values from the workbook, "
        f"{len(REQUIRED)} fields to fill"
    )
    assert printed[1:] == [f"to fill: {at}" for at in REQUIRED]
    key = tmp_path / "key.jwk"
    assert main(["descriptor", "keygen", "--kid", "example-publisher", "--out", str(key)]) == 0
    assert main(["descriptor", "sign", str(agent / "descriptor.yaml"), "--key", str(key)]) == 0
    capsys.readouterr()
    signed = parse((agent / "descriptor.yaml").read_text()).value["integrity"]
    assert signed["contentHash"].startswith("sha256:") and signed["signature"].count(".") == 2
    refused = book(tmp_path / "refused.xlsx", [(("identity", "colour"), "red")])
    assert main(["descriptor", "init", "--from-workbook", str(refused), "-o", str(tmp_path / "other")]) == 1
    err = capsys.readouterr().err.splitlines()
    assert err == [
        f"{refused}: Agent, row 2: identity.colour is no field of the descriptor",
        f"1 problem in {refused}; nothing written",
    ]
    assert not (tmp_path / "other").exists()
