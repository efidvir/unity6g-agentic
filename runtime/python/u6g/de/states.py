"""The current state of the Decision Engine's targets, read through its agent's Monitoring System (decision of
2026-12-13): ReadState on the Monitoring System's FlowService answers the latest reading it holds of each
metric of each target, and the device state's adapter gives the control parameters' current values as metrics.

The state of a target is its metrics by name and, under the last part of each control parameter's catalog
identity, the value of the metric that reads that parameter back. It was observed at the event of the
oldest reading it rests on. A target without a reading is unknown, and an unanswered read leaves every
target unknown: the checks that need the state then fail (Section 11.3)."""

import logging
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

import grpc
import grpc.aio
from google.protobuf import json_format

from u6g.binding.v1 import binding_pb2, binding_pb2_grpc
from u6g.de.checks import KnownState
from u6g.errors import reason_of

logger = logging.getLogger(__name__)

Held = tuple[str, str, Any, datetime]
"""One reading the Monitoring System holds: the target, the metric's name, the value and the event time."""


def known_states(readings: Sequence[Held], parameters: Mapping[str, str]) -> dict[str, KnownState]:
    """The known state of each target with readings. parameters gives, for the attribute of each control
    parameter, the name of the metric that reads it back."""
    by_target: dict[str, dict[str, tuple[Any, datetime]]] = {}
    for target, metric, value, event in readings:
        by_target.setdefault(target, {})[metric] = (value, event)
    states = {}
    for target, held in by_target.items():
        attributes = {name: value for name, (value, _) in held.items()}
        for attribute, metric in parameters.items():
            if metric in held:
                attributes[attribute] = held[metric][0]
        states[target] = KnownState(attributes, min(event for _, event in held.values()))
    return states


class GrpcStateRead:
    """ReadState on the FlowService of the agent's Monitoring System, over a channel the runtime holds: the
    StateSource of a Decision Engine whose agent realizes a Monitoring System."""

    def __init__(
        self,
        channel: grpc.aio.Channel,
        *,
        instance: str,
        generation: int,
        parameters: Mapping[str, str],
        timeout_s: float,
    ) -> None:
        self._stub = binding_pb2_grpc.FlowServiceStub(channel)
        self._instance = instance
        self._generation = generation
        self._parameters = dict(parameters)
        self._timeout_s = timeout_s

    async def read(self, objects: Sequence[str]) -> Mapping[str, KnownState]:
        if not objects:
            return {}
        request = binding_pb2.ReadStateRequest(
            instance=self._instance, generation=self._generation, targets=list(dict.fromkeys(objects))
        )
        try:
            answer = await self._stub.ReadState(request, timeout=self._timeout_s)
        except grpc.aio.AioRpcError as err:
            reason = reason_of(err) or err.code().name
            count, detail = len(objects), err.details()
            logger.warning("the Monitoring System gave no state of %d targets: %s: %s", count, reason, detail)
            return {}
        readings = [
            (
                r.target,
                r.metric,
                json_format.MessageToDict(r.value) if r.HasField("value") else None,
                r.event.ToDatetime(tzinfo=UTC),
            )
            for r in answer.readings
        ]
        return known_states(readings, self._parameters)


__all__ = ["GrpcStateRead", "Held", "known_states"]
