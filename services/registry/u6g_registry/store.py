"""The registry's store (specification Section 16.2; [FW] 3.5.22): each instance's entry, the history of its
authority state, and the outbox of the authority records the relay publishes.

A change writes the three at once, or none of them: the entry takes its new state, the history gains the
transition as written, and where the change issues an authority record, the outbox gains the record's claims.
The history and the outbox are kept as written; a record leaves the pending ones once the relay published it.
Each generation of an instance has an entry of its own, so that the incumbent's stands beside its
replacement's through the handover ([FW] 9.6.1), and the instance's history holds every transition of every
generation.

Two stores serve it: u6g_registry.memory in the process, for the tests and the development kit, and
u6g_registry.postgres on the AI/ML domain's PostgreSQL."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol

from u6g.generated.registry.authority_transition_schema import AuthorityTransition
from u6g.generated.registry.registry_entry_schema import RegistryEntry


class RegistryRefused(Exception):
    """A change the registry refuses, with every reason found."""

    def __init__(self, reasons: list[str]) -> None:
        super().__init__("; ".join(reasons))
        self.reasons = reasons


@dataclass(frozen=True)
class Written:
    """What one change writes: the entry as it becomes, the transition its history gains, and the claims of
    the authority record it issues, where it issues one."""

    entry: RegistryEntry
    transition: AuthorityTransition
    record: dict[str, Any] | None


type Change = Callable[[RegistryEntry], Written]
"""A change computed from the entry as the store holds it; RegistryRefused where it does not hold."""


@dataclass(frozen=True)
class Pending:
    """An authority record of the outbox that the relay has yet to publish."""

    instance: str
    generation: int
    domain: str
    seq: int
    claims: dict[str, Any]


class Store(Protocol):
    async def admit(self, entry: RegistryEntry, transition: AuthorityTransition) -> None:
        """Holds the entry of a new generation with the transition that admitted it, beside the entries of the
        instance's earlier generations; RegistryRefused where the registry holds the instance at this
        generation or a later one."""
        ...

    async def entry(self, instance: str, generation: int | None = None) -> RegistryEntry | None:
        """The entry of the instance's generation, or of its latest generation where none is named; None where
        the registry holds none."""
        ...

    async def entries(self, instance: str | None = None) -> list[RegistryEntry]:
        """Every entry the registry holds, or every entry of the instance, each generation's, by instance and
        generation."""
        ...

    async def change(self, instance: str, generation: int, change: Change) -> Written:
        """Applies the change to the entry of the instance's generation as held, at once with its transition
        and its record; RegistryRefused where the registry holds no such generation or the change does not
        hold."""
        ...

    async def history(self, instance: str) -> list[AuthorityTransition]:
        """The instance's transitions, as written, oldest first."""
        ...

    async def pending(self) -> list[Pending]:
        """The records of the outbox not yet published, in the order they were written, so that each
        instance's follow the order of their seq."""
        ...

    async def published(self, instance: str, generation: int, seq: int) -> None:
        """Marks a record of the outbox as published; one marked already is no error."""
        ...
