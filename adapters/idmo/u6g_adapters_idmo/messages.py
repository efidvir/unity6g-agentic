"""The messages of the service-based management bus (specification Section 14.1), in the base structure of the
IDMO's reference implementation ([IDMO-RI], unity_shared/management_messages.py: BaseManagementMessage): the
message's type, the domain on whose topics it travels, its correlation identifier and its payload. A record's
value is the message as compact JSON in UTF-8, with no key and no headers, as the reference implementation's
producer writes it (model_dump_json) and its consumer reads it (json.loads).

The agent families of Section 17.6 are message types of their own on the IDMO's topics, each named, like the
IDMO's own messages, by the class of its payload's model. Each carries the envelope of Annex A.3 as its
payload, and the envelope carries the message's own payload, which is validated against its type before any
part of it is used. A service adapter that does not handle a type ignores it, as the reference
implementation's dispatcher does (unity_shared/base_module.py).

A message of the agent families names its instance and generation, and is correlated by them, with one
exception: the DMO assigns the instance its identity and generation as it answers a feasibility request
([FW] 9.1), so AgentFeasibilityRequest names no instance and is correlated by its sender and request, and
the answer, AgentFeasibilityResponse, names the instance the DMO assigned, under the request's correlation."""

import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from pydantic import BaseModel, ValidationError
from u6g.generated.bus.activation_gate_result_schema import ActivationGateResult
from u6g.generated.bus.agent_feasibility_request_schema import AgentFeasibilityRequest
from u6g.generated.bus.agent_feasibility_response_schema import AgentFeasibilityResponse
from u6g.generated.bus.agent_instantiation_request_schema import AgentInstantiationRequest
from u6g.generated.bus.agent_instantiation_status_schema import AgentInstantiationStatus
from u6g.generated.bus.agent_termination_schema import AgentTermination
from u6g.generated.bus.assurance_report_schema import AssuranceReport
from u6g.generated.bus.authority_record_schema import AuthorityRecord
from u6g.generated.bus.authority_state_change_schema import AuthorityStateChange
from u6g.generated.bus.envelope_schema import BusEnvelope, BusParty
from u6g.generated.bus.message_schema import BusMessage
from u6g.runtime.config import duration_seconds

SCHEMA_VERSION = "1.0.0"
"""The version of each payload's schema, provisional until the bus's schema subjects are published."""

AGENT_PAYLOADS: dict[str, type[BaseModel]] = {
    model.__name__: model
    for model in (
        ActivationGateResult,
        AgentFeasibilityRequest,
        AgentFeasibilityResponse,
        AgentInstantiationRequest,
        AgentInstantiationStatus,
        AgentTermination,
        AssuranceReport,
        AuthorityRecord,
        AuthorityStateChange,
    )
}
"""The message types of the agent families the adapters read and write, each with its payload's model."""
FEASIBILITY = frozenset({"AgentFeasibilityRequest", "AgentFeasibilityResponse"})
"""The messages of a feasibility exchange, correlated by the request since the DMO assigns the instance."""
WHOLE: frozenset[type[BaseModel]] = frozenset({AssuranceReport})
"""The payloads whose schema requires every field at every level, null where a value is not known: they travel
whole, their nulls with them. Every other payload leaves out a field that holds nothing."""


class MessageRefused(Exception):
    """A message of the agent families that does not hold: every problem found, with its envelope where the
    envelope holds, so that the refusal can be answered."""

    def __init__(self, problems: list[str], envelope: BusEnvelope | None = None) -> None:
        super().__init__("; ".join(problems))
        self.problems = problems
        self.envelope = envelope


@dataclass(frozen=True)
class AgentMessage[P: BaseModel]:
    """A message of the agent families as read: the domain its base message names, its envelope, and its
    payload validated against its type."""

    domain_id: str | None
    envelope: BusEnvelope
    payload: P


def schema_subject(message_type: str) -> str:
    """The subject of a payload's schema in the registry, provisional: unity6g.bus.<message type>."""
    return f"unity6g.bus.{message_type}"


def correlation_of(instance: str, generation: int) -> str:
    """The correlation identifier of an agent's exchanges (Section 19.1): <instance>/<generation>."""
    return f"{instance}/{generation}"


def idempotency_key(instance: str, generation: int, domain_id: str, operation: str) -> str:
    """The idempotency key a sender assigns to the first message of an exchange it begins, from the instance,
    the generation, the target domain and the operation (Annex A.3)."""
    return f"{instance}/{generation}/{domain_id}/{operation}"


def request_correlation(sender: str, request: str) -> str:
    """The correlation identifier of a feasibility exchange, whose request names no instance since the DMO
    assigns it ([FW] 9.1): <sender>/<request>, the sender by the identifier the IDMO assigned it."""
    return f"{sender}/{request}"


def request_key(sender: str, request: str, domain_id: str) -> str:
    """The idempotency key of a feasibility exchange: <sender>/<request>/<domain>/feasibility."""
    return f"{sender}/{request}/{domain_id}/feasibility"


def request_of_key(key: str) -> tuple[str, str] | None:
    """The sender and the request a feasibility exchange's key names, None for a key of another form."""
    parts = key.split("/")
    if len(parts) != 4 or parts[3] != "feasibility" or not all(parts):
        return None
    return parts[0], parts[1]


def domain_party(domain_id: str) -> BusParty:
    """A domain as a sender or a recipient, by the identifier the IDMO assigned it."""
    return BusParty(kind="domain", id=domain_id)


def message_id_of(message: BusMessage) -> str:
    """The identity of a message of the agent families, from its envelope."""
    return str((message.payload or {})["messageId"])


def stamp(moment: datetime) -> str:
    """An envelope's timestamp: RFC 3339 in UTC with microseconds."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def encode(message: BusMessage) -> bytes:
    """The value of the message's record, as the reference implementation's producer writes it."""
    return message.model_dump_json().encode("utf-8")


def decode(value: bytes | None) -> BusMessage | None:
    """The message a record's value holds, as the reference implementation's consumer reads it; None where it
    holds no message of the base structure."""
    if value is None:
        return None
    try:
        found = json.loads(value.decode("utf-8"))
        return BusMessage.model_validate(found) if isinstance(found, dict) else None
    except (ValueError, ValidationError):  # not JSON in UTF-8, or not the base structure
        return None


def agent_message(
    payload: BaseModel,
    *,
    domain_id: str,
    sender: BusParty,
    recipient: BusParty,
    instance: str | None,
    generation: int | None,
    key: str,
    causation_id: str | None,
    now: datetime,
    correlation: str | None = None,
) -> BusMessage:
    """A message of the agent families: its type the class of its payload's model, its correlation the
    instance's and generation's, its causation the message directly before it (Section 19.1), and its own
    identity, new. A message of a feasibility exchange carries the correlation given, its request's
    (request_correlation), and the request names no instance."""
    message_type = type(payload).__name__
    if AGENT_PAYLOADS.get(message_type) is not type(payload):
        raise ValueError(f"{message_type} is no message of the agent families")
    if message_type in FEASIBILITY:
        if correlation is None:
            raise ValueError(f"a {message_type} is correlated by its request")
        if (instance is None) != (generation is None) or (
            message_type == "AgentFeasibilityRequest" and instance is not None
        ):
            raise ValueError(f"a {message_type} names its instance and generation as the exchange has them")
    elif instance is None or generation is None or correlation is not None:
        raise ValueError(f"a {message_type} names its instance and generation, which correlate it")
    else:
        correlation = correlation_of(instance, generation)
    envelope = BusEnvelope(
        message_id=str(uuid.uuid4()),
        correlation_id=correlation,
        causation_id=causation_id,
        message_type=message_type,
        schema_subject=schema_subject(message_type),
        schema_version=SCHEMA_VERSION,
        sender=sender,
        recipient=recipient,
        agent_instance_id=instance,
        generation=generation,
        idempotency_key=key,
        timestamp=now,
        payload=payload.model_dump(mode="json", by_alias=True, exclude_none=type(payload) not in WHOLE),
    )
    body = envelope.model_dump(mode="json", by_alias=True, exclude_none=True)
    body["timestamp"] = stamp(now)
    return BusMessage(
        message_type=message_type, domain_id=domain_id, correlation_id=envelope.correlation_id, payload=body
    )


def read_agent[P: BaseModel](message: BusMessage, model: type[P], now: datetime) -> AgentMessage[P]:
    """The envelope and payload of a message of the agent families, of the type the model names: the envelope
    against Annex A.3 and the agent families' conditional fields, the payload against its type, and the
    message's time to live; MessageRefused with every problem otherwise."""
    if message.message_type != model.__name__:
        raise MessageRefused([f"a {message.message_type} is read as a {model.__name__}"])
    try:
        envelope = BusEnvelope.model_validate(message.payload)
    except ValidationError as err:
        raise MessageRefused([f"the envelope: {problem}" for problem in problems_of(err)]) from err
    problems = []
    subject = schema_subject(model.__name__)
    if envelope.message_type != message.message_type:
        problems.append(f"the envelope's messageType is {envelope.message_type}, its message's type differs")
    if envelope.correlation_id != message.correlation_id:
        problems.append(
            f"the envelope's correlationId is {envelope.correlation_id}, its message's correlation_id "
            f"{message.correlation_id}"
        )
    if envelope.schema_subject != subject:
        problems.append(f"the payload's schema subject is {envelope.schema_subject}, where {subject} is due")
    if envelope.schema_version.split(".")[0] != SCHEMA_VERSION.split(".")[0]:
        problems.append(f"the payload's schema version {envelope.schema_version} is not of {SCHEMA_VERSION}")
    if model.__name__ in FEASIBILITY:
        if model is AgentFeasibilityRequest and (
            envelope.agent_instance_id is not None or envelope.generation is not None
        ):
            problems.append("a feasibility request names no instance: the DMO assigns it")
        elif (envelope.agent_instance_id is None) != (envelope.generation is None):
            problems.append("a feasibility answer names the instance it assigned with its generation")
    elif envelope.agent_instance_id is None or envelope.generation is None:
        problems.append("a message of the agent families names its agentInstanceId and its generation")
    elif envelope.correlation_id != correlation_of(envelope.agent_instance_id, envelope.generation):
        problems.append(
            f"the correlationId {envelope.correlation_id} is not "
            f"{correlation_of(envelope.agent_instance_id, envelope.generation)}"
        )
    if envelope.idempotency_key is None:
        problems.append("a message of the agent families carries an idempotencyKey")
    if envelope.ttl is not None:
        try:
            expiry = envelope.timestamp + timedelta(seconds=duration_seconds(envelope.ttl))
        except ValueError as err:
            problems.append(f"the ttl: {err}")
        else:
            if now > expiry:
                problems.append(f"the message expired at {stamp(expiry)}")
    payload: P | None = None
    try:
        payload = model.model_validate(envelope.payload)
    except ValidationError as err:
        problems += [f"the payload: {problem}" for problem in problems_of(err)]
    if problems or payload is None:
        raise MessageRefused(problems, envelope)
    return AgentMessage(message.domain_id, envelope, payload)


def problems_of(err: ValidationError) -> list[str]:
    """Each problem a validation found, by the path of its field."""
    return [f"{'.'.join(str(p) for p in e['loc']) or 'the whole'}: {e['msg']}" for e in err.errors()]
