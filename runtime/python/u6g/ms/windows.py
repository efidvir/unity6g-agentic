"""Windows and the quality of an observation (specification Sections 9.2 and 9.3), computed by the runtime.

Windows are tumbling and aligned to UTC: a window of length w starts at every multiple of w since the epoch,
so agents with equal windows share boundaries. Per metric and window the runtime reports the objects in
scope, those observed and the identities missing; the loss against the expected count where the pattern
has one ([FW] 4.3.3); the delivery latency from event to ingest, its p50, p99 and maximum, and the jitter as
p99 minus p50; and the flags gap, stale, late, supersededScope and clockOffset."""

import math
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class Shaped:
    """A record as the logic shaped it and the post-gate admitted it."""

    source: str
    object: str
    metric: str
    """The catalog reference of the metric, <kind-path>@<version>."""
    value: Any
    event: datetime
    acquired: datetime
    stamped: bool
    """The record carried no event time and holds its acquisition time (the flag clockOffset)."""
    source_ref: str = ""


def window_start(moment: datetime, length_s: float) -> datetime:
    """The start of the window of length length_s that holds the moment, aligned to UTC."""
    elapsed = (moment - EPOCH).total_seconds()
    return EPOCH + timedelta(seconds=math.floor(elapsed / length_s + 1e-9) * length_s)


def next_boundary(moment: datetime, lengths: Sequence[float]) -> datetime:
    """The first boundary after the moment among windows of the given lengths."""
    return min(window_start(moment, w) + timedelta(seconds=w) for w in lengths)


def percentile(values: Sequence[float], q: float) -> float:
    """The q-th percentile of the values by the nearest rank."""
    ordered = sorted(values)
    rank = max(1, math.ceil(q / 100 * len(ordered)))
    return ordered[min(rank, len(ordered)) - 1]


def aggregate(values: Sequence[Any], aggregation: str) -> Any:
    """The value of a window by the metric's aggregation, over the values in event order."""
    if aggregation == "last":
        return values[-1]
    if aggregation == "count":
        return len(values)
    numbers = [float(v) for v in values]
    if aggregation == "mean":
        return sum(numbers) / len(numbers)
    if aggregation == "sum":
        return sum(numbers)
    if aggregation == "min":
        return min(numbers)
    if aggregation == "max":
        return max(numbers)
    raise ValueError(f"no aggregation {aggregation}")


def delivery(records: Sequence[Shaped], ingest: datetime) -> tuple[dict[str, float], float]:
    """The delivery latency of a window's records in milliseconds, from event to acquisition, and its
    jitter; for an observation without records, from its window's end to its ingest."""
    if records:
        latencies = [max(0.0, (r.acquired - r.event).total_seconds() * 1000) for r in records]
    else:
        latencies = [0.0]
    p50, p99 = percentile(latencies, 50), percentile(latencies, 99)
    return {"p50": round(p50, 3), "p99": round(p99, 3), "max": round(max(latencies), 3)}, round(p99 - p50, 3)


def iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


__all__ = ["EPOCH", "Shaped", "aggregate", "delivery", "iso", "next_boundary", "percentile", "window_start"]
