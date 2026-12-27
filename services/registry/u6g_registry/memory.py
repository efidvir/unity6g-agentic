"""The registry's store in the process (u6g_registry.store), for the tests and the development kit: what it
holds lives as long as the object does. A change runs to its end without yielding to another task, so that
the entry, the history and the outbox change together."""

from u6g.generated.registry.authority_transition_schema import AuthorityTransition
from u6g.generated.registry.registry_entry_schema import RegistryEntry

from u6g_registry.store import Change, Pending, RegistryRefused, Written


class MemoryStore:
    def __init__(self) -> None:
        self._entries: dict[str, dict[int, RegistryEntry]] = {}
        self._history: dict[str, list[AuthorityTransition]] = {}
        self._outbox: list[Pending] = []
        self._published: set[tuple[str, int, int]] = set()

    async def admit(self, entry: RegistryEntry, transition: AuthorityTransition) -> None:
        held = self._entries.get(entry.instance) or {}
        if held and max(held) >= entry.generation:
            raise RegistryRefused([f"the registry holds {entry.instance} at generation {max(held)} already"])
        self._entries.setdefault(entry.instance, {})[entry.generation] = entry.model_copy(deep=True)
        self._history.setdefault(entry.instance, []).append(transition.model_copy(deep=True))

    async def entry(self, instance: str, generation: int | None = None) -> RegistryEntry | None:
        held = self._entries.get(instance) or {}
        if not held:
            return None
        found = held.get(max(held) if generation is None else generation)
        return None if found is None else found.model_copy(deep=True)

    async def entries(self, instance: str | None = None) -> list[RegistryEntry]:
        names = sorted(self._entries) if instance is None else [instance]
        return [
            e.model_copy(deep=True)
            for name in names
            for _, e in sorted((self._entries.get(name) or {}).items())
        ]

    async def change(self, instance: str, generation: int, change: Change) -> Written:
        held = (self._entries.get(instance) or {}).get(generation)
        if held is None:
            raise RegistryRefused([f"the registry holds no generation {generation} of {instance}"])
        written = change(held.model_copy(deep=True))
        if (written.entry.instance, written.entry.generation) != (instance, generation):
            raise RegistryRefused([f"a change of generation {generation} of {instance} writes another entry"])
        self._entries[instance][generation] = written.entry.model_copy(deep=True)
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
