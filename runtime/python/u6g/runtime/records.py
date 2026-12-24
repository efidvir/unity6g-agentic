"""The binding records of a runtime's input bindings ([FW] 3.11 Generation fencing, 3.3.4).

Every message carries its producer's generation. Of each input binding the runtime holds a record, the
producing end's generation, which moves only forward. At ingress a message of an older generation than its
binding's record is discarded with GEN-STALE. Before one of a newer generation is taken, the record is
refreshed from the agent host, which holds the DMO's records of the bindings it realized (GetBindings), and
the message is taken only where the refreshed record holds its generation; otherwise it is discarded with
GEN-STALE too. Refreshes asked for while one is under way wait for that one.

The records begin at the configuration's generation, the instance's own, as the producer of each input binding
is a capability of the instance; each set of the realized bindings the process follows moves them forward
(u6g.authority.bindings, u6g.process)."""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping

from u6g.generated.runtime.runtime_config_schema import RuntimeConfig

logger = logging.getLogger(__name__)

Refresh = Callable[[], Awaitable[Mapping[str, int] | None]]
"""The records as the agent host holds them now, by binding; None where it could not be asked."""


class BindingRecords:
    """The producing end's generation that the record of each input binding holds, moving only forward, and
    the check of a message's generation against it."""

    def __init__(self, held: Mapping[str, int], refresh: Refresh | None = None) -> None:
        self._held = dict(held)
        self._refresh = refresh
        self._refreshing: asyncio.Future[None] | None = None
        self.refreshes = 0
        """How many times the records were asked for anew."""

    @classmethod
    def of(cls, config: RuntimeConfig, refresh: Refresh | None = None) -> "BindingRecords":
        """The records of the configuration's input bindings at its generation, the instance's own."""
        generation = int(config.generation)
        return cls({str(b.binding): generation for b in config.inputs}, refresh)

    def record(self, binding: str) -> int | None:
        """The generation the binding's record holds; None for a binding without one."""
        return self._held.get(binding)

    def hold(self, binding: str, generation: int) -> None:
        """Moves the binding's record to the generation given; an older one than it holds changes nothing."""
        held = self._held.get(binding)
        self._held[binding] = generation if held is None else max(held, generation)

    def take(self, generations: Mapping[str, int]) -> None:
        """Moves each binding's record to the generation given for it."""
        for binding, generation in generations.items():
            self.hold(binding, generation)

    async def check(self, binding: str, generation: int) -> str | None:
        """None where a message of the generation given is taken on the binding; why it is discarded
        otherwise. A newer generation than the record holds is taken once a refresh of the records holds
        it."""
        held = self._held.get(binding)
        if held is None:
            return f"generation {generation}, and {binding} holds no binding record"
        if generation < held:
            return f"generation {generation}, the binding record holds {held}"
        if generation == held:
            return None
        await self._refreshed()
        held = self._held[binding]
        if generation == held:
            return None
        if generation < held:
            return f"generation {generation}, the binding record holds {held}"
        return f"generation {generation}, newer than the binding record, which holds {held} once refreshed"

    async def _refreshed(self) -> None:
        if self._refresh is None:
            return
        if self._refreshing is None or self._refreshing.done():
            self._refreshing = asyncio.ensure_future(self._ask(self._refresh))
        await asyncio.shield(self._refreshing)

    async def _ask(self, refresh: Refresh) -> None:
        self.refreshes += 1
        try:
            found = await refresh()
        except Exception as err:  # the records stay as they are
            logger.warning("the binding records could not be refreshed: %s", err)
            return
        if found is not None:
            self.take(found)


__all__ = ["BindingRecords", "Refresh"]
