"""The register of published descriptor versions that the catalog keeps beside the type catalog: [FW] 3.4
registers a descriptor in the catalog once it is compiled and signed, and u6g publish registers the version it
published (specification Section 4.4). The register is read by id and version, as u6g agent instantiate names
a version.

A registration names the artifact, oci://<registry>/<publisher>/<descriptor-name>@sha256:<hex>. The catalog
records it once it has checked, in this order:

1. the identity and version asked for, the reference's form and its registry, one of those the catalog pulls
   from, and what the register already holds: the same artifact again is answered as it stands, another one
   for a registered version is refused (a published version is immutable);
2. that the reference resolves: the registry holds a descriptor artifact by that digest (Section 3: a name
   that resolves to nothing is refused where it is cited);
3. that the artifact holds a descriptor valid against its schema, of that identity and version, in its
   publisher's repository;
4. its content hash and its publisher's signature, against the keys of its trust domain ([FW] 3.5.16);
5. that every catalog reference it makes resolves in this catalog ([FW] 3.6).

The full validity rules of [FW] 3.5.18 stay with the toolchain before publication and with admission.

The register is a directory, one file for each version, <root>/<id>/<version>.json, created once and changed
by nothing afterwards."""

import json
import os
import re
import tempfile
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pydantic import ValidationError
from u6g.contracts import AgentDescriptor
from u6g.integrity import IntegrityError, TrustStore, content_hash, verify

from u6g_catalog.build import parse_ref
from u6g_catalog.oci import (
    ArtifactReference,
    Registry,
    RegistryError,
    RegistryUnreachable,
    descriptor_repository,
)

AGENT_ID = re.compile(r"^[a-z0-9]+(?:[.-][a-z0-9]+)*$")
VERSION = re.compile(r"^(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)(?:-[0-9A-Za-z.-]+)?$")
SCHEME = "catalog://"


class RegistrationError(ValueError):
    """A registration refused, with the status of the interface and the reason."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status


def precedence(version: str) -> tuple[Any, ...]:
    """SemVer 2.0's precedence: a pre-release ranks below its release, its identifiers compared in turn,
    numeric ones below the others."""
    core, _, pre = version.partition("-")
    major, minor, patch = (int(x) for x in core.split("."))
    if not pre:
        return (major, minor, patch, 1, ())
    parts = tuple((0, int(p), "") if p.isdigit() else (1, 0, p) for p in pre.split("."))
    return (major, minor, patch, 0, parts)


def references(value: Any) -> Iterator[str]:
    """Every catalog reference a descriptor makes."""
    if isinstance(value, Mapping):
        for child in value.values():
            yield from references(child)
    elif isinstance(value, list):
        for child in value:
            yield from references(child)
    elif isinstance(value, str) and value.startswith(SCHEME):
        yield value


class Register:
    """The published versions, one JSON file each under a directory."""

    def __init__(self, root: Path) -> None:
        self.root = root
        root.mkdir(parents=True, exist_ok=True)

    def _path(self, agent_id: str, version: str) -> Path:
        return self.root / agent_id / f"{version}.json"

    def get(self, agent_id: str, version: str) -> dict[str, Any] | None:
        if not AGENT_ID.match(agent_id) or not VERSION.match(version):
            return None
        path = self._path(agent_id, version)
        if not path.is_file():
            return None
        value: dict[str, Any] = json.loads(path.read_text())
        return value

    def versions(self, agent_id: str) -> list[str]:
        folder = self.root / agent_id
        if not AGENT_ID.match(agent_id) or not folder.is_dir():
            return []
        found = [p.name.removesuffix(".json") for p in folder.glob("*.json")]
        return sorted((v for v in found if VERSION.match(v)), key=precedence)

    def records(self) -> list[dict[str, Any]]:
        found = []
        for folder in sorted(p for p in self.root.iterdir() if p.is_dir() and AGENT_ID.match(p.name)):
            for version in self.versions(folder.name):
                record = self.get(folder.name, version)
                if record is not None:
                    found.append(record)
        return found

    def add(self, record: Mapping[str, Any]) -> bool:
        """Writes the record of a version the register does not hold and answers True; answers False when it
        holds the same artifact for it, and refuses another (409)."""
        agent_id, version = str(record["id"]), str(record["version"])
        path = self._path(agent_id, version)
        path.parent.mkdir(exist_ok=True)
        text = json.dumps(dict(record), indent=1, sort_keys=True) + "\n"
        handle, temporary = tempfile.mkstemp(dir=path.parent, prefix=f".{version}.", suffix=".tmp")
        try:
            with os.fdopen(handle, "w") as out:
                out.write(text)
                out.flush()
                os.fsync(out.fileno())
            try:
                os.link(temporary, path)  # created whole, or not at all when the version is there
            except FileExistsError:
                held = self.get(agent_id, version)
                if held is not None and held.get("artifact") == record["artifact"]:
                    return False
                raise RegistrationError(
                    409, f"{agent_id}@{version} is registered with {held and held.get('artifact')}"
                ) from None
        finally:
            os.unlink(temporary)
        return True


@dataclass
class Registrar:
    """The checks of a registration, and the register it writes."""

    register: Register
    trust: TrustStore
    resolves: Callable[[str], bool]
    """Whether a catalog reference resolves in this catalog."""
    registry: Callable[[ArtifactReference], Registry]
    """A client of the repository an artifact reference names."""
    registries: frozenset[str]
    """The registries, host[:port], the catalog pulls from: the platform's own, set when it starts."""
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)

    def add(self, agent_id: str, version: str, artifact: str) -> tuple[int, dict[str, Any]]:
        """201 and the new record, or 200 and the record held; raises RegistrationError."""
        if not AGENT_ID.match(agent_id):
            raise RegistrationError(400, f"{agent_id!r} is no descriptor identity")
        if not VERSION.match(version):
            raise RegistrationError(400, f"{version!r} is no version a published descriptor carries")
        try:
            reference = ArtifactReference.parse(artifact)
        except RegistryError as err:
            raise RegistrationError(400, str(err)) from err
        if reference.registry not in self.registries:
            raise RegistrationError(
                422,
                f"the catalog pulls from {', '.join(sorted(self.registries))}; the reference names "
                f"{reference.registry}",
            )
        held = self.register.get(agent_id, version)
        if held is not None:
            if held["artifact"] == str(reference):
                return 200, held
            raise RegistrationError(409, f"{agent_id}@{version} is registered with {held['artifact']}")
        descriptor = self._pull(reference)
        try:
            AgentDescriptor.model_validate(descriptor)
        except ValidationError as err:
            first = err.errors(include_url=False)[0]
            where = "/".join(str(part) for part in first["loc"])
            raise RegistrationError(
                422, f"{reference} holds no valid descriptor: /{where}: {first['msg']}"
            ) from err
        identity = descriptor["identity"]
        if (identity["id"], str(identity["version"])) != (agent_id, version):
            raise RegistrationError(
                422,
                f"{reference} holds {identity['id']}@{identity['version']}; the registration names "
                f"{agent_id}@{version}",
            )
        try:
            repository = descriptor_repository(descriptor)
        except RegistryError as err:
            raise RegistrationError(422, str(err)) from err
        if repository != reference.repository:
            raise RegistrationError(
                422,
                f"{agent_id} is published in the repository {repository}; the reference names "
                f"{reference.repository}",
            )
        try:
            kid = verify(descriptor, self.trust)
        except IntegrityError as err:
            raise RegistrationError(422, f"{reference}: {err}") from err
        unresolved = sorted({ref for ref in references(descriptor) if not self.resolves(ref)})
        if unresolved:
            listed = ", ".join(unresolved[:5])
            raise RegistrationError(
                422, f"the catalog holds no entry for {len(unresolved)} of its references: {listed}"
            )
        record = self._record(descriptor, reference, kid)
        return (201 if self.register.add(record) else 200), (self.register.get(agent_id, version) or record)

    def _pull(self, reference: ArtifactReference) -> dict[str, Any]:
        try:
            with self.registry(reference) as client:
                return client.pull_descriptor(reference.digest)
        except RegistryUnreachable as err:
            raise RegistrationError(502, f"{reference}: {err}") from err
        except RegistryError as err:
            raise RegistrationError(422, f"{reference}: {err}") from err

    def _record(
        self, descriptor: Mapping[str, Any], reference: ArtifactReference, kid: str
    ) -> dict[str, Any]:
        identity = descriptor["identity"]
        record: dict[str, Any] = {
            "id": identity["id"],
            "version": str(identity["version"]),
            "kind": descriptor.get("kind"),
            "name": identity.get("name"),
            "publisher": identity["publisher"]["org"],
            "trustDomain": descriptor["ownership"]["trustDomain"],
            "artifact": str(reference),
            "contentHash": content_hash(descriptor),
            "kid": kid,
            "registered": self.clock().strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        scope = descriptor.get("scope")
        if isinstance(scope, Mapping) and isinstance(scope.get("domain"), str):
            record["domain"] = scope["domain"]
        return record


def resolver(index: Mapping[str, Any]) -> Callable[[str], bool]:
    """Whether a reference resolves in a built index."""
    entries = index.get("entries") or {}

    def resolves(ref: str) -> bool:
        parsed = parse_ref(ref)
        return parsed is not None and f"{parsed[0]}@{parsed[1]}" in entries

    return resolves


__all__ = [
    "AGENT_ID",
    "VERSION",
    "Register",
    "Registrar",
    "RegistrationError",
    "precedence",
    "references",
    "resolver",
]
