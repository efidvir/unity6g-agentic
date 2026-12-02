"""The twin hook of the harness: what stands for the controller and closes the loop to the sources.

A twin is the southbound adapter the Actuator submits to (version, submit, query, probe, Annex A.6). It may
also close the loop: given each recorded record of a source before the Monitoring System acquires it, it
answers the record as the source would report it with the twin's state, so that the effect of an executed
intent reaches the observations, the read-backs and the verification of later cycles. An agent names its twin
in its agent file; without one, the harness records the commands on a controller of its own, whose state
the records do not show."""

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any, Protocol, runtime_checkable

from u6g.act import Command, ControllerVersion, ObjectState, ProbeResult, QueryResult, SubmitResult


class Twin(Protocol):
    binding: str

    async def version(self) -> ControllerVersion: ...

    async def submit(self, commands: Sequence[Command], idempotency_key: str) -> SubmitResult: ...

    async def query(self, targets: Sequence[str]) -> QueryResult: ...

    async def probe(self) -> ProbeResult: ...


@runtime_checkable
class ClosedLoop(Protocol):
    def observe(self, source: str, data: bytes, at: datetime) -> bytes:
        """The record of a source as the source reports it at that moment with the twin's state."""
        ...


class RecordingController:
    """The harness's own controller: each command's body is applied to its target's state, a submission
    repeated with its idempotency key applies once, and the version is the lowest the descriptor accepts."""

    def __init__(self, binding: str, version: str) -> None:
        self.binding = binding
        self._version = version
        self.devices: dict[str, dict[str, Any]] = {}
        self.submissions: list[tuple[str, list[Command]]] = []
        self._applied: set[str] = set()

    async def version(self) -> ControllerVersion:
        return ControllerVersion(self._version)

    async def submit(self, commands: Sequence[Command], idempotency_key: str) -> SubmitResult:
        self.submissions.append((idempotency_key, list(commands)))
        if idempotency_key not in self._applied:
            self._applied.add(idempotency_key)
            for command in commands:
                self.devices.setdefault(command.target, {}).update(dict(command.body))
        return SubmitResult("acknowledged", controller_ref=f"rec-{len(self.submissions)}")

    async def query(self, targets: Sequence[str]) -> QueryResult:
        now = datetime.now(UTC)
        states = {t: ObjectState(t, dict(self.devices.get(t, {})), now) for t in targets}
        return QueryResult(states, reflects_device=False)

    async def probe(self) -> ProbeResult:
        return ProbeResult(True, "readOnly")


def lowest_version(accepted: str) -> str:
    """The lowest version a range such as >=7.0 <8.0 accepts, for the harness's own controller."""
    for part in accepted.split():
        if part.startswith(">="):
            return part[2:]
        if part.startswith("=="):
            return part[2:]
    return "0"


def submissions_of(twin: Any) -> Mapping[str, Sequence[Command]] | None:
    """The submissions a twin records by idempotency key, where it records them."""
    found = getattr(twin, "submissions", None)
    return dict(found) if isinstance(found, list) else None


__all__ = ["ClosedLoop", "RecordingController", "Twin", "lowest_version", "submissions_of"]
