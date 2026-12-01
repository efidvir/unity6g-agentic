"""The Actuator's reads of the observed state (specification Sections 9.6 and 12.3): through VerifyRead on the
agent's own Monitoring System, which reads the target through its sources and publishes each reading as an
observation, the evidence the Data Continuum keeps. The Actuator reads the metrics its preconditions name
before a submission, the metrics its predicate names after one, and both again in a read-back.

A metric is named as a condition names it, by the last part of its catalog identity."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

import grpc
import grpc.aio
from google.protobuf import duration_pb2, timestamp_pb2

from u6g.binding.v1 import binding_pb2, binding_pb2_grpc
from u6g.contracts import Observation, from_message
from u6g.errors import reason_of
from u6g.names import catalog_identity


class ReadBackUnavailable(Exception):
    """The Monitoring System did not answer: no reading establishes the state."""


@dataclass(frozen=True)
class Seen:
    """One reading of one metric of the target: the observation that carries it."""

    id: str
    value: Any
    event: datetime


@dataclass(frozen=True)
class Reading:
    """The readings of one call, by metric name, and the metrics read without a value."""

    seen: Mapping[str, Seen]
    missing: tuple[str, ...] = ()

    @property
    def latest(self) -> datetime | None:
        return max((s.event for s in self.seen.values()), default=None)


def metric_name(ref: str) -> str:
    return catalog_identity(ref).rsplit("/", 1)[-1]


def seen_of(observation: Observation) -> tuple[str, Seen]:
    """The reading an observation carries, under its metric's name."""
    event = observation.envelope.times.event.astimezone(UTC)
    return metric_name(str(observation.metric)), Seen(str(observation.envelope.id), observation.value, event)


class ReadBack(Protocol):
    async def read(
        self,
        target: str,
        metrics: Sequence[str],
        *,
        since: datetime | None,
        within_s: float,
        transaction: str,
        traceparent: str | None = None,
    ) -> Reading:
        """The latest reading of each metric of the target whose event lies at or after since (any reading
        where since is None), waiting up to within_s seconds for one of each."""
        ...


class GrpcReadBack:
    """VerifyRead on the FlowService of the agent's Monitoring System, over a channel the runtime holds."""

    def __init__(
        self, channel: grpc.aio.Channel, *, instance: str, generation: int, margin_s: float = 2.0
    ) -> None:
        self._stub = binding_pb2_grpc.FlowServiceStub(channel)
        self._instance = instance
        self._generation = generation
        self._margin_s = margin_s

    async def read(
        self,
        target: str,
        metrics: Sequence[str],
        *,
        since: datetime | None,
        within_s: float,
        transaction: str,
        traceparent: str | None = None,
    ) -> Reading:
        request = binding_pb2.VerifyReadRequest(
            instance=self._instance,
            generation=self._generation,
            target=target,
            metrics=list(metrics),
            transaction=transaction,
            traceparent=traceparent or "",
        )
        if since is not None:
            stamp = timestamp_pb2.Timestamp()
            stamp.FromDatetime(since)
            request.since.CopyFrom(stamp)
        within = duration_pb2.Duration()
        within.FromNanoseconds(int(max(0.0, within_s) * 1e9))
        request.within.CopyFrom(within)
        try:
            answer = await self._stub.VerifyRead(request, timeout=max(0.0, within_s) + self._margin_s)
        except grpc.aio.AioRpcError as err:
            raise ReadBackUnavailable(f"{reason_of(err) or err.code().name}: {err.details()}") from err
        seen = dict(seen_of(from_message(o, Observation)) for o in answer.readings)
        return Reading(seen, tuple(answer.missing))


__all__ = ["GrpcReadBack", "ReadBack", "ReadBackUnavailable", "Reading", "Seen", "metric_name", "seen_of"]
