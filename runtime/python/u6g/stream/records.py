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
intents the outcomes answer, which the execution envelope does not carry.

The agent host publishes each runtime event its runtimes report on its domain's topic of runtime events,
u6g.events.<domain>, keyed by instance (Section 16.4; decision log 2026-12-13): the value is the event's JSON
form, canonical, and the headers its identity, its generation, its schema (u6g.authority.v1.RuntimeEvent) and
the time it left the agent host (event_record).

The fabric endpoint publishes each verdict it gives on a submission on its domain's topic of verdicts,
u6g.verdicts.<domain>, keyed by instance (decision log 2026-12-13): the value names the instance, the
generation, the intent, the verdict's kind and identity, its reason code, the time it was given and the
mediator's latency, canonical, and the headers its identity, its generation, its schema
(u6g.fabric.v1.Verdict) and the time it left the endpoint (verdict_record).

A binding over the Data Continuum carries its flow on its own stream,
u6g.flow.<instance resource name>.g<generation>.<flow> (Section 14.4), each message a record keyed as the
domain's observations are: an observation by its object and
its metric, an insight by its subject, the object it is about, and its insight type (flow_record). A probe of
the binding (Section 14.3) is a record of no message: its header u6g-probe names the version of the binding's
realization it probes, its key is the binding's name and its value an empty object (probe_record)."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import rfc8785

from u6g.names import catalog_identity

HEADERS = ("u6g-binding", "u6g-message", "u6g-generation", "u6g-schema", "u6g-egress")
EVENT_HEADERS = ("u6g-message", "u6g-generation", "u6g-schema", "u6g-egress")
EVENT_SCHEMA = "u6g.authority.v1.RuntimeEvent"
VERDICT_SCHEMA = "u6g.fabric.v1.Verdict"
VERDICT_KINDS = ("allow", "modify", "defer", "deny")
PROBE = "u6g-probe"
"""The header of a probe record: the version of the binding's realization it probes."""
STREAMED = ("observation", "insight")
"""The flows a binding over the Data Continuum carries ([FW] 3.5.10)."""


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


def insight_key(document: Mapping[str, Any]) -> bytes:
    """The key of an insight: its subject, the managed object it is about, and its type's catalog identity."""
    subject, kind = document.get("subject"), document.get("type")
    if not isinstance(subject, str) or not subject or not isinstance(kind, str) or not kind:
        raise RecordError("an insight names its subject and its type")
    return rfc8785.dumps([subject, catalog_identity(kind)])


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


def _record(
    kind: str,
    key: Callable[[Mapping[str, Any]], bytes],
    binding: str,
    document: Mapping[str, Any],
    egress: datetime,
) -> StreamRecord:
    """The record of a message of a flow: its envelope's identity, generation and contract in the headers, the
    key the flow's key gives."""
    envelope = document.get("envelope")
    if not isinstance(envelope, Mapping):
        raise RecordError(f"an {kind} holds its envelope")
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
    return StreamRecord(key(document), rfc8785.dumps(dict(document)), headers)


def observation_record(binding: str, document: Mapping[str, Any], egress: datetime) -> StreamRecord:
    """The record of an observation published on a binding, leaving the producer at egress."""
    return _record("observation", observation_key, binding, document, egress)


def insight_record(binding: str, document: Mapping[str, Any], egress: datetime) -> StreamRecord:
    """The record of an insight published on a binding, leaving the producer at egress."""
    return _record("insight", insight_key, binding, document, egress)


def flow_record(flow: str, binding: str, document: Mapping[str, Any], egress: datetime) -> StreamRecord:
    """The record of a message of a binding over the Data Continuum, on the stream of its flow."""
    if flow == "observation":
        return observation_record(binding, document, egress)
    if flow == "insight":
        return insight_record(binding, document, egress)
    raise RecordError(f"the {flow} flow has no stream on the Data Continuum: {', '.join(STREAMED)} alone")


def probe_record(
    binding: str, generation: int, version: int, identity: str, egress: datetime
) -> StreamRecord:
    """A probe of a binding over the Data Continuum, of the version of its realization, leaving the producer
    at egress."""
    headers = (
        ("u6g-binding", binding.encode()),
        ("u6g-message", identity.encode()),
        ("u6g-generation", str(generation).encode()),
        ("u6g-schema", b""),
        ("u6g-egress", iso_ms(egress).encode()),
        (PROBE, str(version).encode()),
    )
    return StreamRecord(rfc8785.dumps(binding), b"{}", headers)


def event_record(event: Mapping[str, Any], egress: datetime) -> StreamRecord:
    """The record of a runtime event, in the JSON form of u6g.authority.v1.RuntimeEvent, on the domain's topic
    of runtime events, leaving the agent host at egress."""
    fields = {name: event.get(name) for name in ("instance", "generation", "id", "kind")}
    missing = [name for name, value in fields.items() if value is None or value == ""]
    if missing:
        raise RecordError(f"the runtime event lacks {missing}")
    headers = (
        ("u6g-message", str(fields["id"]).encode()),
        ("u6g-generation", str(fields["generation"]).encode()),
        ("u6g-schema", EVENT_SCHEMA.encode()),
        ("u6g-egress", iso_ms(egress).encode()),
    )
    return StreamRecord(rfc8785.dumps(str(fields["instance"])), rfc8785.dumps(dict(event)), headers)


def verdict_record(verdict: Mapping[str, Any], egress: datetime) -> StreamRecord:
    """The record of a verdict of the fabric endpoint on the domain's topic of verdicts, leaving it at egress:
    {instance, generation, intent, kind, verdict, reasonCode, at, latency}."""
    names = ("instance", "generation", "intent", "kind", "verdict", "at")
    fields = {name: verdict.get(name) for name in names}
    missing = [name for name, value in fields.items() if value is None or value == ""]
    if missing:
        raise RecordError(f"the verdict lacks {missing}")
    if fields["kind"] not in VERDICT_KINDS:
        raise RecordError(f"the verdict's kind {fields['kind']} is none of {', '.join(VERDICT_KINDS)}")
    headers = (
        ("u6g-message", str(fields["verdict"]).encode()),
        ("u6g-generation", str(fields["generation"]).encode()),
        ("u6g-schema", VERDICT_SCHEMA.encode()),
        ("u6g-egress", iso_ms(egress).encode()),
    )
    return StreamRecord(rfc8785.dumps(str(fields["instance"])), rfc8785.dumps(dict(verdict)), headers)


def egress_of(record: StreamRecord) -> datetime | None:
    """The time a record left its producer, from its header; None where it names none or no time."""
    found = record.header("u6g-egress")
    if found is None:
        return None
    try:
        moment = datetime.fromisoformat(found.replace("Z", "+00:00"))
    except ValueError:
        return None
    return moment.astimezone(UTC) if moment.tzinfo is not None else None


__all__ = [
    "EVENT_HEADERS",
    "EVENT_SCHEMA",
    "HEADERS",
    "PROBE",
    "STREAMED",
    "VERDICT_KINDS",
    "VERDICT_SCHEMA",
    "RecordError",
    "StreamRecord",
    "egress_of",
    "event_record",
    "flow_record",
    "insight_key",
    "insight_record",
    "iso_ms",
    "observation_key",
    "observation_record",
    "outcome_record",
    "probe_record",
    "verdict_record",
]
