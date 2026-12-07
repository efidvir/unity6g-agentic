"""A workbook in the Office Open XML form (.xlsx), read and written with the standard library alone: the cells
of its sheets, as the functional specification's workbook needs them (u6g descriptor init).

Reading takes each sheet's cells: text (shared, inline, or a formula's result), numbers and booleans. A number
formatted as a date or a time, an error value and a formula saved without its value come back marked, for the
caller to refuse with the cell's place. A part larger than 32 MiB, or one that declares a document type, is
refused.

Writing makes plain sheets: a bold first row, frozen where asked, column widths, columns formatted as text or
with their text wrapped. The bytes depend on the content alone."""

import re
import zipfile
from dataclasses import dataclass, field
from io import BytesIO
from pathlib import Path, PurePosixPath
from xml.etree import ElementTree
from xml.sax.saxutils import escape, quoteattr

LIMIT = 32 * 1024 * 1024
MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
RELATIONSHIPS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
PACKAGE = "http://schemas.openxmlformats.org/package/2006/relationships"
CONTENT_TYPES = "http://schemas.openxmlformats.org/package/2006/content-types"
SPREADSHEET = "application/vnd.openxmlformats-officedocument.spreadsheetml"
DATE_FORMATS = frozenset({*range(14, 23), *range(27, 37), *range(45, 48), *range(50, 59), *range(71, 82)})
"""The built-in number formats of dates and times, those of East Asian locales included."""


class WorkbookError(ValueError):
    """A file that holds no workbook this reader takes."""


@dataclass(frozen=True)
class Marked:
    """A cell whose value the reader leaves to its caller: a date or a time (kind date), an error value
    (error), a formula saved without its value (formula)."""

    kind: str
    text: str


type Value = str | int | float | bool | Marked


@dataclass(frozen=True)
class Sheet:
    """A sheet as read: each row that holds a cell, by its number from 1, with its cells by column from 0."""

    name: str
    rows: list[tuple[int, dict[int, Value]]]


@dataclass(frozen=True)
class Layout:
    """A sheet to write: its rows, the first of them the header; the width of each column, in characters; the
    columns formatted as text, and those whose text wraps."""

    name: str
    rows: list[list[str | int | float | bool | None]]
    widths: tuple[float, ...]
    text: frozenset[int] = field(default_factory=frozenset)
    wrap: frozenset[int] = field(default_factory=frozenset)
    freeze: bool = True


# Reading


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _children(element: ElementTree.Element, name: str) -> list[ElementTree.Element]:
    return [child for child in element if _local(child.tag) == name]


def _child(element: ElementTree.Element, name: str) -> ElementTree.Element | None:
    found = _children(element, name)
    return found[0] if found else None


def _relationship_id(element: ElementTree.Element) -> str | None:
    for key, value in element.attrib.items():
        if key.endswith("}id"):
            return value
    return None


def _part(archive: zipfile.ZipFile, name: str) -> ElementTree.Element:
    try:
        info = archive.getinfo(name)
    except KeyError:
        raise WorkbookError(f"the workbook has no part {name}") from None
    if info.file_size > LIMIT:
        raise WorkbookError(f"the part {name} takes {info.file_size} bytes, more than {LIMIT}")
    data = archive.read(info)
    if b"<!DOCTYPE" in data:
        raise WorkbookError(
            f"the part {name} declares a document type, which a workbook's parts hold none of"
        )
    try:
        # A part without a document type declares no entity, and expat bounds the expansion of the rest.
        return ElementTree.fromstring(data)  # noqa: S314
    except ElementTree.ParseError as err:
        raise WorkbookError(f"the part {name} is no XML: {err}") from err


def _target(source: str, target: str) -> str:
    """A relationship's target as a part's name in the package."""
    if target.startswith("/"):
        return target.lstrip("/")
    parts: list[str] = []
    for piece in (*PurePosixPath(source).parent.parts, *PurePosixPath(target).parts):
        if piece == "..":
            if parts:
                parts.pop()
        elif piece not in (".", ""):
            parts.append(piece)
    return "/".join(parts)


def _relationships(archive: zipfile.ZipFile, source: str) -> list[tuple[str, str, str]]:
    """The relationships of a part: (id, type, target part)."""
    path = PurePosixPath(source)
    name = str(path.parent / "_rels" / f"{path.name}.rels") if source else "_rels/.rels"
    if name not in archive.namelist():
        return []
    found = []
    for relation in _children(_part(archive, name), "Relationship"):
        if relation.get("TargetMode") == "External":
            continue
        found.append(
            (relation.get("Id", ""), relation.get("Type", ""), _target(source, relation.get("Target", "")))
        )
    return found


def _text(element: ElementTree.Element) -> str:
    """The text of a string item: its t, or the t of each of its runs; phonetic runs left out."""
    pieces = []
    for child in element:
        name = _local(child.tag)
        if name == "t":
            pieces.append(child.text or "")
        elif name == "r":
            pieces.extend(t.text or "" for t in _children(child, "t"))
    return "".join(pieces)


def _date_format(code: str) -> bool:
    stripped = re.sub(r'"[^"]*"|\[[^\]]*\]|\\.|_.|\*.', "", code)
    return bool(re.search(r"[dmyhs]", stripped, re.IGNORECASE)) and stripped.lower() != "general"


def _date_styles(archive: zipfile.ZipFile, part: str | None) -> frozenset[int]:
    """The indices of the cell formats that show a number as a date or a time."""
    if part is None:
        return frozenset()
    sheet = _part(archive, part)
    custom = {}
    formats = _child(sheet, "numFmts")
    for item in _children(formats, "numFmt") if formats is not None else []:
        custom[int(item.get("numFmtId", "0"))] = item.get("formatCode", "")
    found = set()
    cells = _child(sheet, "cellXfs")
    for index, xf in enumerate(_children(cells, "xf") if cells is not None else []):
        number = int(xf.get("numFmtId", "0"))
        if number in DATE_FORMATS or (number in custom and _date_format(custom[number])):
            found.add(index)
    return frozenset(found)


def _column(reference: str) -> int:
    letters = re.match(r"[A-Z]+", reference.upper())
    if letters is None:
        raise WorkbookError(f"the cell reference {reference!r} names no column")
    index = 0
    for letter in letters.group(0):
        index = index * 26 + ord(letter) - ord("A") + 1
    return index - 1


def _number(text: str) -> int | float:
    if re.fullmatch(r"[+-]?\d+", text):
        return int(text)
    try:
        return float(text)
    except ValueError:
        raise WorkbookError(f"the number {text!r} is no number") from None


def _value(cell: ElementTree.Element, strings: list[str], dates: frozenset[int]) -> Value | None:
    kind = cell.get("t", "n")
    held = _child(cell, "v")
    value = held.text if held is not None else None
    if kind == "inlineStr":
        inline = _child(cell, "is")
        return _text(inline) if inline is not None else None
    if kind == "s":
        try:
            return strings[int(value or "")]
        except (ValueError, IndexError):
            raise WorkbookError(f"the cell {cell.get('r')} names no shared string") from None
    if kind == "str":
        return value or ""
    if kind == "b":
        return value == "1"
    if kind == "e":
        return Marked("error", value or "")
    if kind == "d":
        return Marked("date", value or "")
    if value is None:
        formula = _child(cell, "f")
        return Marked("formula", formula.text or "") if formula is not None else None
    if int(cell.get("s", "0")) in dates:
        return Marked("date", value)
    return _number(value)


def _rows(
    element: ElementTree.Element, strings: list[str], dates: frozenset[int]
) -> list[tuple[int, dict[int, Value]]]:
    data = _child(element, "sheetData")
    found: list[tuple[int, dict[int, Value]]] = []
    number = 0
    for row in _children(data, "row") if data is not None else []:
        number = int(row.get("r", number + 1))
        cells: dict[int, Value] = {}
        column = -1
        for cell in _children(row, "c"):
            reference = cell.get("r")
            column = _column(reference) if reference else column + 1
            value = _value(cell, strings, dates)
            if value is not None:
                cells[column] = value
        if cells:
            found.append((number, cells))
    return found


def read(path: Path) -> list[Sheet]:
    """The sheets of a workbook, in its order."""
    try:
        archive = zipfile.ZipFile(path)
    except (OSError, zipfile.BadZipFile) as err:
        raise WorkbookError(f"{path} is no workbook (.xlsx): {err}") from err
    with archive:
        office = [t for _, kind, t in _relationships(archive, "") if kind.endswith("/officeDocument")]
        if not office:
            raise WorkbookError(f"{path} is no workbook (.xlsx): its package names no main part")
        main = office[0]
        related = _relationships(archive, main)
        targets = {rid: (kind, target) for rid, kind, target in related}
        shared = [t for _, kind, t in related if kind.endswith("/sharedStrings")]
        styles = [t for _, kind, t in related if kind.endswith("/styles")]
        strings = [_text(item) for item in _children(_part(archive, shared[0]), "si")] if shared else []
        dates = _date_styles(archive, styles[0] if styles else None)
        sheets = _child(_part(archive, main), "sheets")
        found = []
        for sheet in _children(sheets, "sheet") if sheets is not None else []:
            name = sheet.get("name", "")
            kind, target = targets.get(_relationship_id(sheet) or "", ("", ""))
            rows = _rows(_part(archive, target), strings, dates) if kind.endswith("/worksheet") else []
            found.append(Sheet(name, rows))
        return found


# Writing

STYLES = (
    f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n<styleSheet xmlns="{MAIN}">'
    '<fonts count="2"><font><sz val="11"/><name val="Calibri"/><family val="2"/></font>'
    '<font><b/><sz val="11"/><name val="Calibri"/><family val="2"/></font></fonts>'
    '<fills count="2"><fill><patternFill patternType="none"/></fill>'
    '<fill><patternFill patternType="gray125"/></fill></fills>'
    '<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>'
    '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
    '<cellXfs count="5">'
    '<xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>'
    '<xf numFmtId="0" fontId="1" fillId="0" borderId="0" xfId="0" applyFont="1"/>'
    '<xf numFmtId="49" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/>'
    '<xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0" applyAlignment="1">'
    '<alignment vertical="top" wrapText="1"/></xf>'
    '<xf numFmtId="49" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1" applyAlignment="1">'
    '<alignment vertical="top" wrapText="1"/></xf>'
    "</cellXfs>"
    '<cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles></styleSheet>'
)
BOLD, TEXT, WRAP, TEXT_WRAP = 1, 2, 3, 4
CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f￾￿]")


def _letters(column: int) -> str:
    found = ""
    column += 1
    while column:
        column, rest = divmod(column - 1, 26)
        found = chr(ord("A") + rest) + found
    return found


def _style(layout: Layout, column: int) -> int:
    text, wrap = column in layout.text, column in layout.wrap
    return TEXT_WRAP if text and wrap else TEXT if text else WRAP if wrap else 0


def _cell(reference: str, value: str | int | float | bool | None, style: int) -> str:
    styled = f' s="{style}"' if style else ""
    if value is None:
        return f'<c r="{reference}"{styled}/>' if style else ""
    if isinstance(value, bool):
        return f'<c r="{reference}"{styled} t="b"><v>{int(value)}</v></c>'
    if isinstance(value, int | float):
        return f'<c r="{reference}"{styled}><v>{value!r}</v></c>'
    if CONTROL.search(value):
        raise ValueError(f"the cell {reference} holds a character a workbook cannot carry")
    space = ' xml:space="preserve"' if value != value.strip() or "\n" in value else ""
    return f'<c r="{reference}"{styled} t="inlineStr"><is><t{space}>{escape(value)}</t></is></c>'


def _sheet(layout: Layout) -> str:
    view = (
        '<sheetViews><sheetView workbookViewId="0"><pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" '
        'state="frozen"/></sheetView></sheetViews>'
        if layout.freeze
        else '<sheetViews><sheetView workbookViewId="0"/></sheetViews>'
    )
    columns = "".join(
        f'<col min="{i + 1}" max="{i + 1}" width="{width:g}" customWidth="1"'
        + (f' style="{_style(layout, i)}"' if _style(layout, i) else "")
        + "/>"
        for i, width in enumerate(layout.widths)
    )
    rows = []
    for number, values in enumerate(layout.rows, start=1):
        cells = "".join(
            _cell(f"{_letters(i)}{number}", value, BOLD if number == 1 else _style(layout, i))
            for i, value in enumerate(values)
        )
        rows.append(f'<row r="{number}">{cells}</row>')
    return (
        f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n<worksheet xmlns="{MAIN}" '
        f'xmlns:r="{RELATIONSHIPS}">{view}<cols>{columns}</cols><sheetData>{"".join(rows)}</sheetData></worksheet>'
    )


def to_bytes(layouts: list[Layout]) -> bytes:
    """A workbook of the sheets given, in their order."""
    names = [layout.name for layout in layouts]
    if len(set(names)) != len(names) or not layouts:
        raise ValueError("a workbook holds one sheet or more, each of its own name")
    count = len(layouts)
    parts = {
        "[Content_Types].xml": (
            f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n<Types xmlns="{CONTENT_TYPES}">'
            '<Default Extension="rels" '
            'ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            '<Default Extension="xml" ContentType="application/xml"/>'
            f'<Override PartName="/xl/workbook.xml" ContentType="{SPREADSHEET}.sheet.main+xml"/>'
            + "".join(
                f'<Override PartName="/xl/worksheets/sheet{i}.xml" '
                f'ContentType="{SPREADSHEET}.worksheet+xml"/>'
                for i in range(1, count + 1)
            )
            + f'<Override PartName="/xl/styles.xml" ContentType="{SPREADSHEET}.styles+xml"/></Types>'
        ),
        "_rels/.rels": (
            f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n<Relationships xmlns="{PACKAGE}">'
            f'<Relationship Id="rId1" Type="{RELATIONSHIPS}/officeDocument" Target="xl/workbook.xml"/>'
            "</Relationships>"
        ),
        "xl/workbook.xml": (
            f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n<workbook xmlns="{MAIN}" '
            f'xmlns:r="{RELATIONSHIPS}"><bookViews><workbookView/></bookViews><sheets>'
            + "".join(
                f'<sheet name={quoteattr(layout.name)} sheetId="{i}" r:id="rId{i}"/>'
                for i, layout in enumerate(layouts, start=1)
            )
            + "</sheets></workbook>"
        ),
        "xl/_rels/workbook.xml.rels": (
            f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n<Relationships xmlns="{PACKAGE}">'
            + "".join(
                f'<Relationship Id="rId{i}" Type="{RELATIONSHIPS}/worksheet" '
                f'Target="worksheets/sheet{i}.xml"/>'
                for i in range(1, count + 1)
            )
            + f'<Relationship Id="rId{count + 1}" Type="{RELATIONSHIPS}/styles" Target="styles.xml"/>'
            "</Relationships>"
        ),
        "xl/styles.xml": STYLES,
    }
    for i, layout in enumerate(layouts, start=1):
        parts[f"xl/worksheets/sheet{i}.xml"] = _sheet(layout)
    buffer = BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, text in parts.items():
            info = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            info.create_system = 3
            info.external_attr = 0o644 << 16
            archive.writestr(info, text.encode())
    return buffer.getvalue()


def write(path: Path, layouts: list[Layout]) -> None:
    """The workbook written to a new file; an existing one is left as it is."""
    data = to_bytes(layouts)
    with path.open("xb") as out:
        out.write(data)


__all__ = ["Layout", "Marked", "Sheet", "Value", "WorkbookError", "read", "to_bytes", "write"]
