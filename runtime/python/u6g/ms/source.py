"""The source adapters of the Monitoring System (specification Section 9.1, Annex A.6).

The DMO provides one source adapter per source kind of the catalog ([FW] 4.9). An adapter runs in the runtime
container, holds read-only credentials, and offers four calls: open a subscription within a granted scope
view, deliver records with their event time and source identity, report liveness, close. It raises
BindingFault with a reason code for every failure of its source."""

import importlib
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol

from u6g.common.v1 import common_pb2


@dataclass(frozen=True)
class SourceDecl:
    """A declared source as the runtime opens it: its name, its catalog kind and acquisition pattern, and the
    period of each object's records where the pattern has one."""

    name: str
    kind: str
    pattern: str
    interval_s: float | None


@dataclass(frozen=True)
class Credentials:
    """The read-only credentials of the generation, from OpenBao at run time; opaque to the runtime."""

    values: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class SourceRecord:
    """A record as the source delivers it: its content for the logic to shape, and its event time where the
    source gives one."""

    source: str
    data: bytes
    content_type: str = "application/json"
    event: datetime | None = None


@dataclass(frozen=True)
class Liveness:
    alive: bool
    detail: str = ""
    last: datetime | None = None
    """The time of the source's last record, where known."""


class SourceAdapter(Protocol):
    kind: str
    """The catalog reference of the source kind."""

    async def open(self, source: SourceDecl, scope: common_pb2.ScopeView, creds: Credentials) -> Any: ...

    def records(self, session: Any) -> AsyncIterator[SourceRecord]: ...

    async def liveness(self, session: Any) -> Liveness: ...

    async def close(self, session: Any) -> None: ...


def load_source(reference: str) -> Callable[..., SourceAdapter]:
    """The factory of a source adapter, as its kind's catalog entry names it: module:attribute."""
    module_name, _, attribute = reference.partition(":")
    if not module_name or not attribute:
        raise ValueError(f"{reference!r} names no adapter as module:attribute")
    factory = getattr(importlib.import_module(module_name), attribute, None)
    if not callable(factory):
        raise ValueError(f"{reference} names no adapter")
    return factory  # type: ignore[no-any-return]


__all__ = ["Credentials", "Liveness", "SourceAdapter", "SourceDecl", "SourceRecord", "load_source"]
