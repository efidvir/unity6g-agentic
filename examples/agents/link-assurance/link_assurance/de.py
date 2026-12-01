"""Decide: a step of modulation ahead of a forecast fade, and back once the risk has passed.

On a forecast whose probability of outage reaches the descriptor's risk_threshold, the logic proposes one
step down the modulation profiles (DEC-PREEMPT-FADE), where the step keeps the link's capacity at the
descriptor's floor, minCapacityMbps. Once the risk has stayed low and the reversal hold has passed, it
proposes one step back up toward the profile the link had (DEC-RESTORE-CAPACITY). It keeps to the stability
the descriptor declares for the action type, so that the runtime has nothing to suppress: no proposal while
an earlier one on the link has no final outcome, none within the minimum interval of a change, and no
reversal within the hold. Its time is that of its inputs: the event time of the latest insight."""

from dataclasses import dataclass
from datetime import datetime, timedelta

from google.protobuf import json_format
from u6g.impl.v1 import semantic_pb2
from u6g.logic.v1 import logic_pb2
from u6g.sdk import proposal

from link_assurance.radio import CAPACITY_MBPS, PROFILES

ACTION = "catalog://transport/action/set-modulation-profile@1.1.0"
PARAMETER = "catalog://transport/param/modulation-profile@1.0.0"
MIN_INTERVAL = timedelta(minutes=5)
REVERSAL_HOLD = timedelta(minutes=15)
"""The descriptor's stability of the action type: minInterval and minHoldBeforeReverse."""
VALIDITY_S = 30.0
PENDING = timedelta(minutes=2)
"""How long a proposal without a final outcome keeps its link waiting."""
CALM = 0.2
"""The share of risk_threshold under which the risk counts as passed."""


@dataclass
class _Link:
    nominal: str | None = None
    """The highest profile the link was seen with: where a restoration leads back to."""
    changed: datetime | None = None
    direction: int = 0
    """The direction of the last verified change: -1 down, +1 up."""
    proposed: datetime | None = None
    step: int = 0


def _allowed(request: logic_pb2.DecideRequest) -> tuple[str, ...]:
    for action in request.action_space.actions:
        if action.action_type == ACTION:
            for bound in action.parameters:
                if bound.parameter == PARAMETER and bound.allowed:
                    return tuple(v.string_value for v in bound.allowed)
    return ()


class Planner:
    def __init__(self) -> None:
        self._links: dict[str, _Link] = {}

    def _on_feedback(self, feedback: semantic_pb2.ExecutionFeedback) -> None:
        for target in feedback.targets:
            link = self._links.setdefault(target, _Link())
            if not feedback.final:
                continue
            link.proposed = None
            if feedback.outcome == "acknowledgedVerified":
                link.changed = feedback.envelope.times.outcome.ToDatetime()
                link.direction = link.step

    async def decide(self, request: logic_pb2.DecideRequest) -> logic_pb2.DecideResponse:
        for feedback in request.feedback:
            self._on_feedback(feedback)
        parameters = json_format.MessageToDict(request.parameters)
        threshold = float(parameters["risk_threshold"])
        floor = float(parameters["minCapacityMbps"])
        allowed = _allowed(request)
        states = {s.object: json_format.MessageToDict(s.attributes) for s in request.controlled_objects}
        forecasts = [i for i in request.insights if i.type == "forecast"]
        answer = logic_pb2.DecideResponse()
        if not forecasts or not allowed:
            return answer
        now = max(i.envelope.times.event.ToDatetime() for i in forecasts)
        for forecast in sorted(forecasts, key=lambda i: i.subject):
            target = forecast.subject
            current = states.get(target, {}).get("modulation-profile")
            if current not in allowed or current not in PROFILES:
                continue
            link = self._links.setdefault(target, _Link())
            if link.nominal is None or PROFILES.index(current) > PROFILES.index(link.nominal):
                link.nominal = current
            if link.proposed is not None and now - link.proposed < PENDING:
                continue
            p_outage = float(json_format.MessageToDict(forecast.payload)["p_outage_15min"])
            position = allowed.index(current)
            since = now - link.changed if link.changed is not None else None
            step = 0
            if p_outage >= threshold and position > 0:
                lower = allowed[position - 1]
                quiet = since is None or since >= (MIN_INTERVAL if link.direction <= 0 else REVERSAL_HOLD)
                if quiet and CAPACITY_MBPS.get(lower, 0.0) >= floor:
                    step = -1
            elif p_outage < threshold * CALM and current != link.nominal and position + 1 < len(allowed):
                if since is None or since >= (REVERSAL_HOLD if link.direction < 0 else MIN_INTERVAL):
                    step = +1
            if step == 0:
                continue
            profile = allowed[position + step]
            preempt = step < 0
            answer.proposals.append(
                proposal(
                    ACTION,
                    [target],
                    {"profile": profile},
                    reason_code="DEC-PREEMPT-FADE" if preempt else "DEC-RESTORE-CAPACITY",
                    insights=[forecast.envelope.id],
                    objectives=["link-availability" if preempt else "link-capacity-ratio"],
                    constraints=["min-capacity"],
                    validity_s=VALIDITY_S,
                    urgency=(2 if p_outage >= 0.6 else 1) if preempt else 0,
                    confidence=forecast.confidence,
                    explanation={"p_outage_15min": p_outage, "from": current, "to": profile},
                )
            )
            link.proposed = now
            link.step = step
        return answer


__all__ = ["Planner"]
