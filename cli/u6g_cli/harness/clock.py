"""The harness's clock: virtual time on the event loop.

A replay covers minutes or hours of recorded time; the runtimes wait on timers of seconds and minutes
(windows, cooldowns, verification windows, retries). The harness runs them on an event loop whose time is
virtual: when no callback is ready, no real input or output is outstanding and the selector has nothing to
deliver, the loop's time jumps to the next timer. Every runtime reads the wall clock the harness maps onto the
loop's time, so the windows, freshness, validity and stability of a replay are those of the recorded times,
and a replay of an hour runs in seconds. The time the logic and the runtime spend computing is measured on
the processor's clock apart, for the deadlines and the overhead.

Real input and output does reach the event loop: the state store's calls. Each is counted while it is
outstanding, and the loop waits for it in real time without moving its own."""

import asyncio
import inspect
import selectors
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

REAL_WAIT_S = 30.0
"""How long the loop waits in real time for an outstanding call before it looks again."""


class VirtualTime:
    """The virtual time of one run: seconds since its start, and the calls outstanding in real time."""

    def __init__(self, start: datetime) -> None:
        if start.tzinfo is None:
            raise ValueError("the start of a run is a moment with its time zone")
        self.start = start.astimezone(UTC)
        self.now = 0.0
        self.outstanding = 0

    def wall(self) -> datetime:
        """The wall clock of the runtimes: the start of the run and the virtual seconds since."""
        return self.start + timedelta(seconds=self.now)

    def timestamp(self) -> float:
        return self.wall().timestamp()

    def at(self, moment: datetime) -> float:
        """The loop's time of a moment of the run."""
        return (moment.astimezone(UTC) - self.start).total_seconds()

    async def track[T](self, work: Awaitable[T]) -> T:
        """Awaits real input and output, during which the loop's time stands still."""
        self.outstanding += 1
        try:
            return await work
        finally:
            self.outstanding -= 1


class _Selector(selectors.BaseSelector):
    """The platform's selector, asked without blocking; where it has nothing and nothing is outstanding, the
    wait the loop asks for passes on the virtual clock at once."""

    def __init__(self, time: VirtualTime) -> None:
        self._inner = selectors.DefaultSelector()
        self._time = time

    def register(self, fileobj: Any, events: int, data: Any = None) -> selectors.SelectorKey:
        return self._inner.register(fileobj, events, data)

    def unregister(self, fileobj: Any) -> selectors.SelectorKey:
        return self._inner.unregister(fileobj)

    def modify(self, fileobj: Any, events: int, data: Any = None) -> selectors.SelectorKey:
        return self._inner.modify(fileobj, events, data)

    def get_map(self) -> Mapping[Any, selectors.SelectorKey]:
        return self._inner.get_map()

    def close(self) -> None:
        self._inner.close()

    def select(self, timeout: float | None = None) -> list[tuple[selectors.SelectorKey, int]]:
        if timeout is not None and timeout <= 0:
            return self._inner.select(0)
        if self._time.outstanding:
            return self._inner.select(REAL_WAIT_S)
        ready = self._inner.select(0)
        if ready:
            return ready
        if timeout is None:  # nothing scheduled: only another thread can wake the loop
            return self._inner.select(None)
        self._time.now += timeout
        return []


class VirtualLoop(asyncio.SelectorEventLoop):
    """An event loop on the virtual time of a run."""

    def __init__(self, time: VirtualTime) -> None:
        super().__init__(_Selector(time))
        self.virtual = time

    def time(self) -> float:
        return self.virtual.now


def run_virtual[T](start: datetime, main: Callable[[VirtualTime], Coroutine[Any, Any, T]]) -> T:
    """Runs a coroutine on a loop of virtual time that starts at the given moment."""
    time = VirtualTime(start)
    with asyncio.Runner(loop_factory=lambda: VirtualLoop(time)) as runner:
        return runner.run(main(time))


class Tracked:
    """A client whose calls are real input and output: every awaitable it answers is tracked."""

    def __init__(self, inner: Any, time: VirtualTime) -> None:
        self._inner = inner
        self._time = time

    def __getattr__(self, name: str) -> Any:
        attribute = getattr(self._inner, name)
        if not callable(attribute):
            return attribute

        def call(*args: Any, **options: Any) -> Any:
            answer = attribute(*args, **options)
            return self._time.track(answer) if inspect.isawaitable(answer) else answer

        return call


__all__ = ["REAL_WAIT_S", "Tracked", "VirtualLoop", "VirtualTime", "run_virtual"]
