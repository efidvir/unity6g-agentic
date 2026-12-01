"""The observations the Actuator reads (specification Section 12.3): the Monitoring System's observations of
the targets, on an input binding of the observation flow. They are the state the preconditions read before a
submission, the evidence of verification by observation, and the reading of a read-back.

A metric is named as a condition names it, by the last part of its catalog identity. Verification and
read-back count only observations whose event lies after the moment they start from, so that the state
before a submission does not verify it."""

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from u6g.contracts import Observation
from u6g.names import catalog_identity

Check = Callable[[Mapping[str, "Seen"]], bool | None]
"""A predicate over the fresh observations of one target, by metric name: True, False or unknown."""


@dataclass(frozen=True)
class Seen:
    """The latest observation of one metric of one object."""

    id: str
    value: Any
    event: datetime


def metric_name(ref: str) -> str:
    return catalog_identity(ref).rsplit("/", 1)[-1]


def _event(observation: Observation) -> datetime:
    return observation.envelope.times.event.astimezone(UTC)


class Observations:
    """The latest observation of each metric of each target, and the waits on them."""

    def __init__(self) -> None:
        self._latest: dict[str, dict[str, Seen]] = {}
        self._changed = asyncio.Condition()

    async def add(self, observation: Observation) -> None:
        name = metric_name(str(observation.metric))
        seen = Seen(str(observation.envelope.id), observation.value, _event(observation))
        known = self._latest.setdefault(str(observation.object), {})
        previous = known.get(name)
        if previous is not None and previous.event > seen.event:
            return  # an older observation arriving late changes nothing
        known[name] = seen
        async with self._changed:
            self._changed.notify_all()

    def latest(self, target: str, since: datetime | None = None) -> dict[str, Seen]:
        """The latest observation of each metric of a target; with since, only those whose event lies at or
        after it."""
        known = self._latest.get(target, {})
        return {n: s for n, s in known.items() if since is None or s.event >= since}

    async def wait(
        self, target: str, check: Check, *, since: datetime, within_s: float, first_reading: bool = False
    ) -> tuple[bool | None, dict[str, Seen]]:
        """Waits until the fresh observations of a target meet the check, or within_s seconds end; with
        first_reading, until the check gives its first definite answer. Answers with the last result and the
        observations it read."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, within_s)
        async with self._changed:
            while True:
                fresh = self.latest(target, since)
                result = check(fresh) if fresh else None
                remaining = deadline - loop.time()
                if result is True or (first_reading and result is not None) or remaining <= 0:
                    return result, fresh
                try:
                    async with asyncio.timeout(remaining):
                        await self._changed.wait()
                except TimeoutError:
                    fresh = self.latest(target, since)
                    return (check(fresh) if fresh else None), fresh


__all__ = ["Check", "Observations", "Seen", "metric_name"]
