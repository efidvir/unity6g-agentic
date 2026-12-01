"""The southbound adapter of a controller binding (specification Section 12.2, Annex A.6).

An adapter is a package of u6g-adapters running inside the runtime container, one per controller binding; the
runtime gives it its credentials for the generation. It offers version(), submit(commands, idempotency_key),
query(targets) and probe(), and raises BindingFault with a reason code for every failure of its controller.
The idempotency key is the correlation identity wherever the controller can use one: a submission repeated
with the same key applies at most once."""

import importlib
import operator
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, Protocol

SubmitKind = Literal["acknowledged", "rejected", "timeout"]
RollbackRoute = Literal["candidate", "dryRun", "controllerDryRun", "readOnly"]


class BindingFault(Exception):
    """A failure of the controller or of its interface, with its reason code."""

    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason
        self.detail = detail


@dataclass(frozen=True)
class ControllerVersion:
    """The interface version the controller reports, compared with the range the descriptor accepts."""

    version: str
    detail: str = ""


@dataclass(frozen=True)
class Command:
    """A controller command as Translate formed it: an operation of the binding on one target, its payload,
    and its order of submission within the transaction."""

    operation: str
    target: str
    body: Mapping[str, Any]
    order: int = 0

    def to_json(self) -> dict[str, Any]:
        body = dict(self.body)
        return {"operation": self.operation, "target": self.target, "body": body, "order": self.order}

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> "Command":
        return cls(str(data["operation"]), str(data["target"]), dict(data["body"]), int(data["order"]))


@dataclass(frozen=True)
class SubmitResult:
    kind: SubmitKind
    controller_ref: str = ""
    detail: str = ""


@dataclass(frozen=True)
class ObjectState:
    """The state of a controlled object as the controller holds it: the current value of each control
    parameter under the last part of the parameter's catalog identity, and the time it was read."""

    object: str
    attributes: Mapping[str, Any] = field(default_factory=dict)
    observed: datetime | None = None


@dataclass(frozen=True)
class QueryResult:
    states: Mapping[str, ObjectState]
    reflects_device: bool
    """Whether the controller's state is the device's: only then may a query verify an execution."""


@dataclass(frozen=True)
class ProbeResult:
    reachable: bool
    rollback_route: RollbackRoute
    detail: str = ""


class SouthboundAdapter(Protocol):
    binding: str
    """The catalog reference of the controller binding."""

    async def version(self) -> ControllerVersion: ...

    async def submit(self, commands: Sequence[Command], idempotency_key: str) -> SubmitResult: ...

    async def query(self, targets: Sequence[str]) -> QueryResult: ...

    async def probe(self) -> ProbeResult: ...


def load_adapter(reference: str) -> Callable[..., SouthboundAdapter]:
    """The factory of an adapter, as the binding's catalog entry names it: module:attribute."""
    module_name, _, attribute = reference.partition(":")
    if not module_name or not attribute:
        raise ValueError(f"{reference!r} names no adapter as module:attribute")
    factory = getattr(importlib.import_module(module_name), attribute, None)
    if not callable(factory):
        raise ValueError(f"{reference} names no adapter")
    return factory  # type: ignore[no-any-return]


_COMPARISON = re.compile(r"^(>=|<=|>|<|==)([0-9]+(?:\.[0-9]+)*)$")
_LEADING = re.compile(r"^v?([0-9]+(?:\.[0-9]+)*)")
_OPERATORS: dict[str, Callable[[Any, Any], bool]] = {
    ">=": operator.ge,
    "<=": operator.le,
    ">": operator.gt,
    "<": operator.lt,
    "==": operator.eq,
}


def _numbers(text: str, width: int) -> tuple[int, ...]:
    parts = [int(p) for p in text.split(".")]
    return tuple(parts + [0] * (width - len(parts)))


@dataclass(frozen=True)
class VersionRange:
    """The controller interface versions a descriptor accepts: comparisons that must all hold, such as
    >=7.0 <8.0. Versions compare by their numbers, the missing ones counting as zero."""

    comparisons: tuple[tuple[str, str], ...]

    @classmethod
    def parse(cls, text: str) -> "VersionRange":
        found = []
        for part in text.split():
            match = _COMPARISON.match(part)
            if match is None:
                raise ValueError(f"not a comparison of versions: {part!r}")
            found.append((match.group(1), match.group(2)))
        if not found:
            raise ValueError("a range of versions holds at least one comparison")
        return cls(tuple(found))

    def accepts(self, version: str) -> bool:
        """Whether a reported version lies in the range; a version without numbers lies outside it."""
        match = _LEADING.match(version.strip())
        if match is None:
            return False
        for symbol, bound in self.comparisons:
            width = max(len(match.group(1).split(".")), len(bound.split(".")))
            if not _OPERATORS[symbol](_numbers(match.group(1), width), _numbers(bound, width)):
                return False
        return True

    def __str__(self) -> str:
        return " ".join(f"{symbol}{bound}" for symbol, bound in self.comparisons)


__all__ = [
    "BindingFault",
    "Command",
    "ControllerVersion",
    "ObjectState",
    "ProbeResult",
    "QueryResult",
    "RollbackRoute",
    "SouthboundAdapter",
    "SubmitKind",
    "SubmitResult",
    "VersionRange",
    "load_adapter",
]
