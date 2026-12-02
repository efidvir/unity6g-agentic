"""The catalog a descriptor is checked against: the catalog as code (a directory, built as u6g-catalog builds
it) or the signed snapshot of an AI/ML domain's catalog, offline (specification: u6g descriptor resolve)."""

import io
import json
import tarfile
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from u6g_catalog.build import SCHEME, build_index, load, parse_ref
from u6g_catalog.snapshot import verify


class CatalogError(ValueError):
    """A catalog the toolchain cannot use: one with findings, or a snapshot that does not verify."""


@dataclass(frozen=True)
class CatalogView:
    """The entries of a catalog by reference, id@version, and its reason codes by code."""

    entries: Mapping[str, Mapping[str, Any]]
    codes: Mapping[str, str]
    source: str

    @classmethod
    def from_index(cls, index: Mapping[str, Any], source: str) -> "CatalogView":
        entries = {ref: e["entry"] for ref, e in (index.get("entries") or {}).items()}
        return cls(entries, dict(index.get("reasonCodes") or {}), source)

    @classmethod
    def from_directory(cls, root: Path) -> "CatalogView":
        """The catalog as code; one that builds with findings is refused, as the build refuses to publish
        it."""
        catalog = load(root)
        if catalog.findings:
            first = catalog.findings[0]
            raise CatalogError(
                f"the catalog at {root} has {len(catalog.findings)} findings: {first.path}: {first.message}"
            )
        return cls.from_index(build_index(catalog), str(root))

    @classmethod
    def from_snapshot(cls, snapshot: bytes, signature: Mapping[str, str], public_pem: bytes) -> "CatalogView":
        """A signed snapshot, verified with the AI/ML domain's key before its index is read."""
        try:
            verify(snapshot, dict(signature), public_pem)
        except ValueError as err:
            raise CatalogError(f"the snapshot does not verify: {err}") from err
        with tarfile.open(fileobj=io.BytesIO(snapshot), mode="r:gz") as tar:
            member = tar.extractfile("index.json")
            if member is None:
                raise CatalogError("the snapshot holds no index.json")
            index = json.loads(member.read())
        return cls.from_index(index, f"snapshot {signature.get('digest', '')}")

    def get(self, ref: Any) -> Mapping[str, Any] | None:
        """The entry of a reference, with or without the scheme; None for anything else."""
        parsed = parse_ref(ref) if isinstance(ref, str) else None
        return None if parsed is None else self.entries.get(f"{parsed[0]}@{parsed[1]}")

    def kind(self, ref: Any) -> str | None:
        entry = self.get(ref)
        return None if entry is None else str(entry.get("kind"))

    def code(self, code: str) -> Mapping[str, Any] | None:
        ref = self.codes.get(code)
        return None if ref is None else self.entries.get(ref)


def is_reference(value: Any) -> bool:
    """A catalog reference as a descriptor writes it: catalog://<id>@<version>."""
    return isinstance(value, str) and value.startswith(SCHEME)


__all__ = ["CatalogError", "CatalogView", "is_reference"]
