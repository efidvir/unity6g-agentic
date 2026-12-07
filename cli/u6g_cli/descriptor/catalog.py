"""The catalog a descriptor is checked against: an AI/ML domain's catalog service by its URL, the catalog as
code (a directory, built as u6g-catalog builds it), or the signed snapshot of an AI/ML domain's catalog,
offline (specification Sections 4.4 and 6.5: u6g descriptor resolve). The service also registers published
versions (u6g publish).

A view of the service fetches each entry it is asked for, once; it lists only what it has fetched."""

import io
import json
import tarfile
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx
from u6g_catalog.build import SCHEME, build_index, load, parse_ref
from u6g_catalog.snapshot import verify


class CatalogError(ValueError):
    """A catalog the toolchain cannot use: one with findings, a snapshot that does not verify, a service that
    does not answer, or a registration it refuses."""


class CatalogService:
    """A client of an AI/ML domain's catalog service: GET of entries, resolution and reason codes, PUT of the
    registration of a published version."""

    def __init__(
        self, url: str, transport: httpx.BaseTransport | None = None, timeout_s: float = 30.0
    ) -> None:
        self.url = url.rstrip("/")
        self._client = httpx.Client(base_url=self.url, transport=transport, timeout=timeout_s)

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "CatalogService":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _request(self, method: str, path: str, **options: Any) -> httpx.Response:
        try:
            return self._client.request(method, path, **options)
        except httpx.HTTPError as err:
            raise CatalogError(f"the catalog at {self.url}: {type(err).__name__}: {err}") from err

    def _found(self, path: str, **options: Any) -> Mapping[str, Any] | None:
        answer = self._request("GET", path, **options)
        if answer.status_code == 404:
            return None
        if answer.status_code != 200:
            raise CatalogError(
                f"the catalog at {self.url} answered {answer.status_code} for {path}: {_said(answer)}"
            )
        found: Mapping[str, Any] = answer.json()
        return found

    def record(self, ref: str) -> Mapping[str, Any] | None:
        """The index record of an entry, id@version: its kind, owner, deprecation, digest and the entry."""
        return self._found(f"/v1/entries/{quote(ref, safe='/@')}")

    def resolve(self, ref: str) -> Mapping[str, Any] | None:
        """A reference resolved: its kind, deprecation and digest."""
        return self._found("/v1/resolve", params={"ref": ref})

    def reason_code(self, code: str) -> Mapping[str, Any] | None:
        return self._found(f"/v1/reason-codes/{quote(code, safe='')}")

    def register(self, agent_id: str, version: str, artifact: str) -> tuple[bool, Mapping[str, Any]]:
        """Registers a published version: True and the record when the catalog recorded it, False and the
        record when it held that artifact for it already; raises CatalogError when it refuses."""
        answer = self._request("PUT", f"/v1/agents/{agent_id}@{version}", json={"artifact": artifact})
        if answer.status_code not in (200, 201):
            refused = f"{agent_id}@{version} ({answer.status_code})"
            raise CatalogError(f"the catalog at {self.url} refused {refused}: {_said(answer)}")
        record: Mapping[str, Any] = answer.json()
        return answer.status_code == 201, record


def _said(answer: httpx.Response) -> str:
    try:
        body = answer.json()
    except json.JSONDecodeError:
        return answer.text[:200]
    return str(body.get("message", body)) if isinstance(body, dict) else str(body)[:200]


class _Fetched(Mapping[str, Mapping[str, Any]]):
    """A mapping whose values are fetched on demand, once each."""

    def __init__(self, fetch: Callable[[str], Mapping[str, Any] | None]) -> None:
        self._fetch = fetch
        self._held: dict[str, Mapping[str, Any] | None] = {}

    def __getitem__(self, key: str) -> Mapping[str, Any]:
        if key not in self._held:
            self._held[key] = self._fetch(key)
        found = self._held[key]
        if found is None:
            raise KeyError(key)
        return found

    def __iter__(self) -> Iterator[str]:
        return iter([k for k, v in self._held.items() if v is not None])

    def __len__(self) -> int:
        return sum(v is not None for v in self._held.values())


@dataclass(frozen=True)
class CatalogView:
    """The entries of a catalog by reference, id@version, its reason codes by code, and the index records that
    carry each entry's kind, deprecation and digest."""

    entries: Mapping[str, Mapping[str, Any]]
    codes: Mapping[str, str]
    source: str
    records: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)

    @classmethod
    def from_index(cls, index: Mapping[str, Any], source: str) -> "CatalogView":
        records = dict(index.get("entries") or {})
        entries = {ref: e["entry"] for ref, e in records.items()}
        return cls(entries, dict(index.get("reasonCodes") or {}), source, records)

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

    @classmethod
    def from_service(cls, service: CatalogService) -> "CatalogView":
        """An AI/ML domain's catalog service, asked for each entry and reason code as they are needed."""

        def entry(ref: str) -> Mapping[str, Any] | None:
            record = service.record(ref)
            return None if record is None else record["entry"]

        def code(name: str) -> Mapping[str, Any] | None:
            record = service.reason_code(name)
            return None if record is None else {"ref": f"{record['id']}@{record['version']}"}

        codes = _Fetched(code)
        return cls(_Fetched(entry), _Refs(codes), service.url, _Fetched(service.resolve))

    @classmethod
    def at(cls, location: str, transport: httpx.BaseTransport | None = None) -> "CatalogView":
        """The catalog a location names: a service's URL, or a directory of the catalog as code."""
        if location.startswith(("http://", "https://")):
            return cls.from_service(CatalogService(location, transport))
        return cls.from_directory(Path(location))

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

    def resolve(self, ref: Any) -> Mapping[str, Any] | None:
        """A reference resolved to its entry's kind, deprecation and digest; None where it resolves to
        nothing."""
        parsed = parse_ref(ref) if isinstance(ref, str) else None
        return None if parsed is None else self.records.get(f"{parsed[0]}@{parsed[1]}")


class _Refs(Mapping[str, str]):
    """The reference of each reason code, from the fetched records."""

    def __init__(self, fetched: _Fetched) -> None:
        self._fetched = fetched

    def __getitem__(self, code: str) -> str:
        return str(self._fetched[code]["ref"])

    def __iter__(self) -> Iterator[str]:
        return iter(self._fetched)

    def __len__(self) -> int:
        return len(self._fetched)


def is_reference(value: Any) -> bool:
    """A catalog reference as a descriptor writes it: catalog://<id>@<version>."""
    return isinstance(value, str) and value.startswith(SCHEME)


__all__ = ["CatalogError", "CatalogService", "CatalogView", "is_reference"]
