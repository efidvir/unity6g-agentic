"""Writes fade.jsonl, the recorded data of the reference replay: ten minutes of a rain cell crossing
link-0041.

What the recording holds, as the sources and the feature service delivered it while no agent acted:

- the telemetry stream of the SDN controller, one batch a second, a sample of each link it monitors: the
  received level (rsl, dBm), the mean squared error (mse, dB), the modulation profile, the capacity (Mbps) and
  the state; link-0099 lies outside the agent's scope view;
- the radio counters, polled every 15 s: the errored seconds of each link since the previous poll;
- the feature service link-fade-v3, every 10 s: the rain rate over each link (mm/h) and the mean received
  level of the last 10 s.

The rain over link-0041 rises from 2 to 5 minutes to 45 mm/h, holds for 2 minutes and passes by 9 minutes,
fading the hop by 0.45 dB per mm/h. At qam-256, which needs -62 dBm, the link goes down for about three
minutes; at qam-64, which needs -68 dBm, it stays up. link-0057 sees a light shower; link-0042 stays clear.
The values are drawn with a fixed seed: running this script again writes the same file.

    python examples/agents/link-assurance/replay/make_fade.py"""

import itertools
import json
import random
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

START = datetime(2026, 11, 21, 10, 0, 0, tzinfo=UTC)
SECONDS = 600
NOMINAL_DBM = {"link-0041": -45.0, "link-0042": -48.0, "link-0057": -50.0, "link-0099": -47.0}
PROFILE = {"link-0041": "qam-256", "link-0042": "qam-256", "link-0057": "qam-256", "link-0099": "qam-1024"}
CAPACITY = {"qam-256": 680.0, "qam-1024": 850.0}
SENSITIVITY = {"qam-256": -62.0, "qam-1024": -55.0}
FADE_DB_PER_MM_H = 0.45
FEATURE_LINKS = ("link-0041", "link-0042", "link-0057")


def ramp(t: float, points: Sequence[tuple[float, float]]) -> float:
    """A piecewise linear profile through the points, flat before the first and after the last."""
    if t <= points[0][0]:
        return points[0][1]
    for (t0, v0), (t1, v1) in itertools.pairwise(points):
        if t <= t1:
            return v0 + (v1 - v0) * (t - t0) / (t1 - t0)
    return points[-1][1]


RAIN = {
    "link-0041": [(0, 0.0), (120, 0.0), (300, 45.0), (420, 45.0), (540, 0.0)],
    "link-0042": [(0, 0.0)],
    "link-0057": [(0, 0.0), (240, 0.0), (270, 5.0), (450, 5.0), (480, 0.0)],
    "link-0099": [(0, 0.0)],
}


def iso(moment: datetime) -> str:
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def main() -> None:
    draw = random.Random(4207)  # noqa: S311 - the values of a recording, drawn again alike from its seed
    lines: list[dict[str, object]] = []
    levels: dict[str, list[float]] = {link: [] for link in NOMINAL_DBM}
    down: dict[str, int] = dict.fromkeys(NOMINAL_DBM, 0)
    for second in range(SECONDS):
        at = START + timedelta(seconds=second + 0.5)
        samples = []
        for link, nominal in NOMINAL_DBM.items():
            fade = FADE_DB_PER_MM_H * ramp(second + 0.5, RAIN[link])
            rsl = nominal - fade + draw.gauss(0.0, 0.3)
            profile = PROFILE[link]
            carrying = rsl >= SENSITIVITY[profile]
            down[link] += 0 if carrying else 1
            levels[link].append(rsl)
            samples.append(
                {
                    "link": link,
                    "time": iso(at),
                    "rsl": round(rsl, 2),
                    "mse": round(-40.0 + 0.6 * fade + draw.gauss(0.0, 0.2), 2),
                    "modulation": profile,
                    "capacity": CAPACITY[profile] if carrying else 0.0,
                    "state": "up" if carrying else "down",
                }
            )
        lines.append({"at": iso(at), "source": "sdn-telemetry", "data": {"samples": samples}})
        if second % 15 == 7:
            polled = START + timedelta(seconds=second + 0.25)
            counters = [{"link": link, "time": iso(polled), "erroredSeconds": down[link]} for link in down]
            lines.append({"at": iso(polled), "source": "radio-counters", "data": {"samples": counters}})
            down = dict.fromkeys(NOMINAL_DBM, 0)
        if second % 10 == 9:
            boundary = START + timedelta(seconds=second + 1)
            features = {
                link: {
                    "rain-rate-mm-h": round(ramp(second + 1, RAIN[link]), 2),
                    "rsl-dbm-mean-10s": round(sum(levels[link][-10:]) / len(levels[link][-10:]), 2),
                }
                for link in FEATURE_LINKS
            }
            lines.append({"at": iso(boundary), "features": features})
    lines.sort(key=lambda line: str(line["at"]))
    out = Path(__file__).with_name("fade.jsonl")
    out.write_text("".join(json.dumps(line, separators=(",", ":")) + "\n" for line in lines))


if __name__ == "__main__":
    main()
