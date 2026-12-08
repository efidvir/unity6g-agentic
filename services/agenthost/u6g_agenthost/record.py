"""The resolved configuration of an instance (specification Section 14.3; [FW] 3.5.1): the record of
everything the agent host creates for one generation of an instance, entry by entry in the order of creation,
and the warnings of its admission: a lowered latency class among them ([FW] 3.8).

An entry is written to the record before what it names is created, so that a realization stopped at any point
leaves a record of everything that may exist. At termination, or when a realization fails, the entries close
in the reverse order of their creation; an entry whose closing fails stays in the record with its error, and a
later attempt closes it. A record with no entry left is empty: everything it named is gone."""

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from u6g.names import InstanceName

KINDS = (
    "topic",
    "identity",
    "service",
    "account",
    "configuration",
    "workload",
    "policy",
    "endpoint",
    "capability",
    "binding",
    "authorityCopy",
)
"""The kinds of entry, in the order sequence 19.2 creates them: the agent's topic on the bus, the SPIFFE
identities of its capabilities, the services of its tree, the service accounts, runtime configurations and
workloads of its capabilities, the network policy of its pods, the endpoints and Capability resources of its
capabilities, the bindings of its flows and its enforced copy."""
OPENING = "opening"
OPEN = "open"
FAILED = "failed"


@dataclass
class Entry:
    """One thing created for the instance: its kind, its name, what closing it needs, and its state."""

    kind: str
    name: str
    detail: dict[str, Any]
    state: str
    error: str | None

    def to_json(self) -> dict[str, Any]:
        found: dict[str, Any] = {
            "kind": self.kind,
            "name": self.name,
            "detail": self.detail,
            "state": self.state,
        }
        if self.error is not None:
            found["error"] = self.error
        return found

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> "Entry":
        if data["kind"] not in KINDS:
            raise ValueError(f"not a kind of entry of a resolved configuration: {data['kind']!r}")
        if data["state"] not in (OPENING, OPEN, FAILED):
            raise ValueError(f"not a state of an entry: {data['state']!r}")
        return cls(data["kind"], data["name"], dict(data["detail"]), data["state"], data.get("error"))


def record_id(instance: InstanceName, generation: int) -> str:
    """The identity of the resolved configuration of one generation of an instance."""
    return f"rc-{instance.resource_name}-g{generation}"


class Record:
    """The resolved configuration of one generation of an instance."""

    def __init__(
        self, instance: InstanceName, generation: int, entries: list[Entry], warnings: list[str]
    ) -> None:
        self.instance = instance
        self.generation = generation
        self.entries = entries
        self.warnings = warnings

    @classmethod
    def new(cls, instance: InstanceName, generation: int, warnings: Sequence[str]) -> "Record":
        return cls(instance, generation, [], list(warnings))

    @property
    def id(self) -> str:
        return record_id(self.instance, self.generation)

    @property
    def empty(self) -> bool:
        return not self.entries

    def opening(self, kind: str, name: str, detail: Mapping[str, Any]) -> Entry:
        """Writes the entry of something about to be created; the entry stays opening until it is open."""
        if kind not in KINDS:
            raise ValueError(f"not a kind of entry of a resolved configuration: {kind!r}")
        if self.find(kind, name) is not None:
            raise ValueError(f"the record holds the {kind} {name} already")
        entry = Entry(kind, name, dict(detail), OPENING, None)
        self.entries.append(entry)
        return entry

    def find(self, kind: str, name: str) -> Entry | None:
        return next((e for e in self.entries if e.kind == kind and e.name == name), None)

    def of_kind(self, kind: str) -> list[Entry]:
        return [e for e in self.entries if e.kind == kind]

    def closing_order(self) -> Iterator[Entry]:
        """The entries in the reverse of their order of creation."""
        return iter(list(reversed(self.entries)))

    def closed(self, entry: Entry) -> None:
        """Takes a closed entry out of the record."""
        self.entries.remove(entry)

    def to_json(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "instance": str(self.instance),
            "generation": self.generation,
            "warnings": list(self.warnings),
            "entries": [e.to_json() for e in self.entries],
        }

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> "Record":
        record = cls(
            InstanceName.parse(data["instance"]),
            int(data["generation"]),
            [Entry.from_json(e) for e in data["entries"]],
            [str(w) for w in data["warnings"]],
        )
        if record.id != data["id"]:
            raise ValueError(f"the record {data['id']} names another instance or generation")
        return record
