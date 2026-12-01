"""A proposal of the logic in the form the gates read (logic.proto, ProposedIntent), and the intent document
the runtime forms from it."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from google.protobuf import json_format

from u6g.logic.v1 import logic_pb2
from u6g.names import CATALOG_SCHEME, bare_ref


@dataclass(frozen=True)
class Content:
    """What an intent asks for: the action type, its targets and its parameters."""

    action: str
    targets: tuple[str, ...]
    parameters: Mapping[str, Any]

    @classmethod
    def of(cls, document: Mapping[str, Any]) -> "Content":
        """The content of an intent document or of one of its candidates."""
        return cls(
            str(document.get("actionType", "")),
            tuple(str(t) for t in document.get("targets", [])),
            dict(document.get("parameters", {})),
        )

    def to_json(self) -> dict[str, Any]:
        return {
            "actionType": CATALOG_SCHEME + bare_ref(self.action),
            "targets": list(self.targets),
            "parameters": dict(self.parameters),
        }


@dataclass(frozen=True)
class Rationale:
    insights: tuple[str, ...]
    objectives: tuple[str, ...]
    constraints: tuple[str, ...]
    reason_code: str

    def to_json(self) -> dict[str, Any]:
        return {
            "insights": list(self.insights),
            "objectives": list(self.objectives),
            "constraints": list(self.constraints),
            "reasonCode": self.reason_code,
        }


@dataclass(frozen=True)
class Proposal:
    """One proposal: the content, the envelope fields the logic supplies, and its candidates."""

    content: Content
    validity_s: float | None
    urgency: int
    confidence: float | None
    rationale: Rationale | None
    candidates: tuple[Content, ...] = ()
    explanation: Mapping[str, Any] | None = None

    @classmethod
    def from_message(cls, proposed: logic_pb2.ProposedIntent) -> "Proposal":
        def content(p: logic_pb2.ProposedIntent) -> Content:
            return Content(p.action_type, tuple(p.targets), json_format.MessageToDict(p.parameters))

        rationale = None
        if proposed.HasField("rationale"):
            r = proposed.rationale
            rationale = Rationale(tuple(r.insights), tuple(r.objectives), tuple(r.constraints), r.reason_code)
        validity = proposed.validity.ToNanoseconds() / 1e9 if proposed.HasField("validity") else None
        explanation = (
            json_format.MessageToDict(proposed.explanation) if proposed.HasField("explanation") else None
        )
        return cls(
            content=content(proposed),
            validity_s=validity,
            urgency=int(proposed.urgency),
            # proto3 gives a double no presence: a logic that states no confidence leaves it at zero
            confidence=proposed.confidence or None,
            rationale=rationale,
            candidates=tuple(content(c) for c in proposed.candidates),
            explanation=explanation,
        )

    @property
    def objective(self) -> str | None:
        """The objective the intent pursues: the first its rationale names."""
        return (
            self.rationale.objectives[0] if self.rationale is not None and self.rationale.objectives else None
        )

    def document(self) -> dict[str, Any]:
        """The intent as the logic is responsible for it: the content and the envelope fields the logic
        supplies. The platform's fields are stamped at egress, and the verdict after mediation."""
        envelope: dict[str, Any] = {"urgency": self.urgency}
        if self.confidence is not None:
            envelope["confidence"] = self.confidence
        if self.rationale is not None:
            envelope["rationale"] = self.rationale.to_json()
        document = {
            "envelope": envelope,
            **self.content.to_json(),
            "candidates": [c.to_json() for c in self.candidates],
        }
        if self.explanation is not None:
            document["explanation"] = dict(self.explanation)
        return document
