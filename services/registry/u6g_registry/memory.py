"""The registry's store in the process (u6g_registry.store), for the tests and the development kit: what it
holds lives as long as the object does. A change runs to its end without yielding to another task, so that
the entry, the history and the outbox change together."""

from u6g.generated.registry.authority_transition_schema import AuthorityTransition
from u6g.generated.registry.registry_entry_schema import RegistryEntry

from u6g_registry.store import Change, Pending, RegistryRefused, Written


class MemoryStore:
    def __init__(self) -> None:
        self._entries: dict[str, RegistryEntry] = {}
        self._history: dict[str, list[AuthorityTransition]] = {}
        self._outbox: list[Pending] = []
        self._published: set[tuple[str, int, int]] = set()

    async def admit(self, entry: RegistryEntry, transition: AuthorityTransition) -> None:
        held = self._entries.get(entry.instance)
        if held is not None and held.generation >= entry.generation:
            raise RegistryRefused(
                [f"the registry holds {entry.instance} at generation {held.generation} already"]
            )
        self._entries[entry.instance] = entry.model_copy(deep=True)
        self._history.setdefault(entry.instance, []).append(transition.model_copy(deep=True))

    async def entry(self, instance: str) -> RegistryEntry | None:
        held = self._entries.get(instance)
        return None if held is None else held.model_copy(deep=True)

    async def entries(self) -> list[RegistryEntry]:
        return [e.model_copy(deep=True) for e in self._entries.values()]

    async def change(self, instance: str, change: Change) -> Written:
        held = self._entries.get(instance)
        if held is None:
            raise RegistryRefused([f"the registry holds no instance {instance}"])
        written = change(held.model_copy(deep=True))
        self._entries[instance] = written.entry.model_copy(deep=True)
        self._history.setdefault(instance, []).append(written.transition.model_copy(deep=True))
        if written.record is not None:
            entry, record = written.entry, dict(written.record)
            self._outbox.append(
                Pending(entry.instance, entry.generation, entry.domain, record["seq"], record)
            )
        return written

    async def history(self, instance: str) -> list[AuthorityTransition]:
        return [t.model_copy(deep=True) for t in self._history.get(instance, [])]

    async def pending(self) -> list[Pending]:
        return [p for p in self._outbox if (p.instance, p.generation, p.seq) not in self._published]

    async def published(self, instance: str, generation: int, seq: int) -> None:
        self._published.add((instance, generation, seq))
