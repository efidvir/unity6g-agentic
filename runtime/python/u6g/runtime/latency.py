"""Latency of the logic and overhead of the runtime, at a quantile over a sliding window (guide Section 3.6).

The runtime records the latency of every invocation and its own overhead per cycle, and reports the 99th
percentile over the latest samples. A high-dynamic-range histogram can take the place of this window when the
number of samples grows; the interface stays."""

import math
from collections import deque


class SlidingQuantile:
    """Samples in seconds; the quantile by the nearest-rank method over the latest `size` of them."""

    def __init__(self, size: int = 4096) -> None:
        if size < 1:
            raise ValueError("the window holds at least one sample")
        self._samples: deque[float] = deque(maxlen=size)

    def record(self, seconds: float) -> None:
        self._samples.append(seconds)

    def __len__(self) -> int:
        return len(self._samples)

    def quantile(self, q: float) -> float | None:
        """The sample at quantile q in [0, 1]; None while the window is empty."""
        if not 0.0 <= q <= 1.0:
            raise ValueError("a quantile lies between 0 and 1")
        if not self._samples:
            return None
        ordered = sorted(self._samples)
        rank = max(1, math.ceil(q * len(ordered)))
        return ordered[rank - 1]
