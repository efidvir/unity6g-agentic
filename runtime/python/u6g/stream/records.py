"""The records of the stream layer: a flow's message on the Data Continuum (the specification's Annex A, the
flow message; Section 9.5).

    key       the managed object and the metric: the canonical JSON (RFC 8785) of the array of the object and
              the metric's catalog identity without its version, ["link-0041","transport/metric/rsl"]
    value     the message's JSON form, the envelope unchanged, canonical (RFC 8785)
    headers   u6g-binding     the binding the producer published on
              u6g-message     the message's identity, the envelope's id, by which a consumer drops a repeat
              u6g-generation  the producer's generation, fenced at a consumer's ingress
              u6g-schema      the message's schema, the envelope's contract
              u6g-egress      the time the record left the producer, RFC 3339 in UTC to the millisecond

An object's identity may hold any character, so a separator could appear inside it; the array cannot be
misread. Without the version, the records of one object and metric keep one partition, and their order, across
a new version of the metric. The key's form and the headers' names are this code's, recorded as a change
request (STATE.md, 2026-12-02).

An Actuator's execution feedback goes on its domain's outcome stream, u6g.outcomes.<domain>, keyed by instance
(Section 14.4): the key is the canonical JSON of the producing instance's name, so that one instance's
outcomes keep one partition and their order; the headers are the flows', u6g-schema naming the contract of the
intents the outcomes answer, which the execution envelope does not carry."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import rfc8785

from u6g.names import catalog_identity

HEADERS = ("u6g-binding", "u6g-message", "u6g-generation", "u6g-schema", "u6g-egress")


class RecordError(ValueError):
    """The message cannot be a record of the stream layer; the message names what it lacks."""


@dataclass(frozen=True)
class StreamRecord:
    key: bytes
    value: bytes
    headers: tuple[tuple[str, bytes], ...]

    def header(self, name: str) -> str | None:
        found = dict(self.headers).get(name)
        return found.decode() if found is not None else None


def iso_ms(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def observation_key(document: Mapping[str, Any]) -> bytes:
    """The key of an observation: its managed object and its metric's catalog identity."""
    managed, metric = document.get("object"), document.get("metric")
    if not isinstance(managed, str) or not managed or not isinstance(metric, str) or not metric:
        raise RecordError("an observation names its object and its metric")
    return rfc8785.dumps([managed, catalog_identity(metric)])


def outcome_record(binding: str, schema: str, document: Mapping[str, Any], egress: datetime) -> StreamRecord:
    """The record of an execution feedback on the outcome stream, published on a binding of the outcome flow
    whose intents follow the contract schema, leaving the producer at egress."""
    envelope = document.get("envelope")
    if not isinstance(envelope, Mapping):
        raise RecordError("an execution feedback holds its envelope")
    fields = {name: envelope.get(name) for name in ("id", "producer", "generation")}
    missing = [name for name, value in fields.items() if value is None or value == ""]
    if missing:
        raise RecordError(f"the envelope lacks {missing}")
    headers = (
        ("u6g-binding", binding.encode()),
        ("u6g-message", str(fields["id"]).encode()),
        ("u6g-generation", str(fields["generation"]).encode()),
        ("u6g-schema", schema.encode()),
        ("u6g-egress", iso_ms(egress).encode()),
    )
    return StreamRecord(rfc8785.dumps(str(fields["producer"])), rfc8785.dumps(dict(document)), headers)


def observation_record(binding: str, document: Mapping[str, Any], egress: datetime) -> StreamRecord:
    """The record of an observation published on a binding, leaving the producer at egress."""
    envelope = document.get("envelope")
    if not isinstance(envelope, Mapping):
        raise RecordError("an observation holds its envelope")
    fields = {name: envelope.get(name) for name in ("id", "generation", "contract")}
    missing = [name for name, value in fields.items() if value is None or value == ""]
    if missing:
        raise RecordError(f"the envelope lacks {missing}")
    headers = (
        ("u6g-binding", binding.encode()),
        ("u6g-message", str(fields["id"]).encode()),
        ("u6g-generation", str(fields["generation"]).encode()),
        ("u6g-schema", str(fields["contract"]).encode()),
        ("u6g-egress", iso_ms(egress).encode()),
    )
    return StreamRecord(observation_key(document), rfc8785.dumps(dict(document)), headers)


__all__ = [
    "HEADERS",
    "RecordError",
    "StreamRecord",
    "iso_ms",
    "observation_key",
    "observation_record",
    "outcome_record",
]
