"""Analyze: the forecast of each link's outage within 15 minutes, from its received level and modulation.

The embedded model link-fade-forecaster projects the fade margin over the next minutes at the trend of the
received level and maps the projected margin to a probability of outage. Its fallback, rsl-trend-threshold,
which the runtime selects when the model is unavailable or drifts, reads the margin and the trend's sign
alone, with a lower confidence. A forecast is produced once for each new window of a link's received level;
the logic keeps the levels of the windows of the last minutes across calls, and names the inputs each forecast
used."""

import math
import time
from collections import deque
from dataclasses import dataclass, field

from google.protobuf import timestamp_pb2
from u6g.impl.v1 import semantic_pb2
from u6g.logic.v1 import logic_pb2
from u6g.sdk import insight

from link_assurance.radio import margin_db

HORIZON = "PT15M"
LOOKAHEAD_MIN = 3.0
"""The minutes over which the trend is projected: the time a step of modulation takes to decide and verify,
with room to spare."""
HISTORY_MIN = 3.0
"""The minutes of windows the trend is drawn from, as many as it is projected over: a shower that passes
within a minute moves it little."""
MODEL = {"midpoint_db": 2.0, "scale_db": 1.5}
"""The model's coefficients: a projected margin at the midpoint means even odds of an outage."""


@dataclass
class _Link:
    levels: deque[tuple[float, float]] = field(default_factory=deque)
    """(minutes since the epoch, mean received level) of the windows of the last HISTORY_MIN minutes."""
    last_window: str = ""


def _minutes(stamp: timestamp_pb2.Timestamp) -> float:
    return float(stamp.ToNanoseconds()) / 60e9


def _slope(points: deque[tuple[float, float]]) -> float:
    """The trend of the received level in dB per minute, by least squares; 0 with fewer than two points."""
    if len(points) < 2:
        return 0.0
    mean_t = sum(t for t, _ in points) / len(points)
    mean_v = sum(v for _, v in points) / len(points)
    spread = sum((t - mean_t) ** 2 for t, _ in points)
    if spread == 0:
        return 0.0
    return sum((t - mean_t) * (v - mean_v) for t, v in points) / spread


class Forecaster:
    def __init__(self) -> None:
        self._links: dict[str, _Link] = {}

    async def analyze(self, request: logic_pb2.AnalyzeRequest) -> logic_pb2.AnalyzeResponse:
        started = time.perf_counter()
        latest: dict[str, dict[str, semantic_pb2.Observation]] = {}
        for observation in request.observations:
            name = observation.metric.rsplit("/", 1)[-1].split("@", 1)[0]
            latest.setdefault(observation.object, {})[name] = observation
        answer = logic_pb2.AnalyzeResponse()
        for link, metrics in sorted(latest.items()):
            level, profile = metrics.get("rsl"), metrics.get("modulation")
            if level is None or profile is None or not level.HasField("value"):
                continue
            state = self._links.setdefault(link, _Link())
            if level.envelope.id == state.last_window:
                continue
            state.last_window = level.envelope.id
            rsl, minute = level.value.number_value, _minutes(level.envelope.times.event)
            state.levels.append((minute, rsl))
            while state.levels[0][0] <= minute - HISTORY_MIN:
                state.levels.popleft()
            margin = margin_db(rsl, profile.value.string_value)
            slope = _slope(state.levels)
            if request.use_fallback:
                p_outage = 0.8 if margin < 3.0 else 0.3 if slope < -1.0 else 0.05
                confidence = 0.65
            else:
                projected = margin + min(0.0, slope) * LOOKAHEAD_MIN
                p_outage = 1.0 / (1.0 + math.exp((projected - MODEL["midpoint_db"]) / MODEL["scale_db"]))
                confidence = 0.85 if len(state.levels) >= 3 else 0.7
            answer.insights.append(
                insight(
                    "forecast",
                    link,
                    {"p_outage_15min": round(p_outage, 4), "horizon": HORIZON},
                    confidence=confidence,
                    used=[level.envelope.id, profile.envelope.id],
                )
            )
        if not request.use_fallback:
            answer.model_time.FromNanoseconds(int((time.perf_counter() - started) * 1e9))
        return answer


__all__ = ["Forecaster"]
