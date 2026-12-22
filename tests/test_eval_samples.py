"""Item 1.13: the samples of an objective's KPI (u6g_eval.samples; Section 16.4; the owner's ruling of
2026-12-22).

- An observation record gives its metric without scheme or version, its object, its value and the end of its
  window; one without them, with a value that is no number or with a windowEnd without its offset is refused
  with what it lacks.
- The log keeps one observation for each metric, object and windowEnd over its span: a repeat and one past the
  span are left, and the ones the span leaves behind go.
- A window (start, end] holds the observations whose windowEnd falls in it, for the objects named.
- availability: one minus the seconds the samples count over the window's seconds; planRatio: the samples'
  mean over the object's plan, an object without a plan giving no value.
- The reader follows its records into the log, counting what it read, refused and kept.
- [FW] 9.5: over generated windows, availability is one minus the unavailable share and an unavailable second
  more lowers it or keeps it (a property test)."""

import asyncio
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st
from u6g.stream import StreamRecord
from u6g_eval.objectives import Sample
from u6g_eval.samples import (
    ObservationLog,
    ObservationReader,
    ObservationRecordRefused,
    Observed,
    metric_of,
    observed_of,
    samples_of,
)

END = datetime(2026, 12, 22, 9, 15, tzinfo=UTC)
START = END - timedelta(minutes=15)
UAS = "transport/metric/unavailable-seconds"
CAPACITY = "transport/metric/capacity"


def record(document: dict[str, Any] | str) -> StreamRecord:
    value = document if isinstance(document, str) else json.dumps(document)
    return StreamRecord(b"link-0041", value.encode(), ())


def observation(value: Any, end: str = "2026-12-22T09:15:00Z", obj: str = "link-0041") -> dict[str, Any]:
    return {
        "metric": f"catalog://{UAS}@1.1.0",
        "object": obj,
        "value": value,
        "envelope": {"times": {"windowEnd": end}},
    }


def test_an_observation_record_gives_its_metric_object_value_and_window_end() -> None:
    assert metric_of("catalog://transport/metric/capacity@1.2.0") == CAPACITY
    assert metric_of(CAPACITY) == CAPACITY
    assert observed_of(record(observation(30))) == (UAS, Observed("link-0041", END, 30.0))
    shifted = observed_of(record(observation(0, end="2026-12-22T11:15:00+02:00")))
    assert shifted == (UAS, Observed("link-0041", END, 0.0))
    refused: dict[str, dict[str, Any] | str] = {
        "not JSON": "{",
        "no metric": {k: v for k, v in observation(1).items() if k != "metric"},
        "no window": {k: v for k, v in observation(1).items() if k != "envelope"},
        "empty object": observation(1, obj=""),
        "a boolean": observation(True),
        "a string": observation("30"),
        "no offset": observation(1, end="2026-12-22T09:15:00"),
    }
    for name, document in refused.items():
        with pytest.raises(ObservationRecordRefused):
            observed_of(record(document))
        assert name


def test_the_log_keeps_each_observation_once_over_its_span_and_gives_a_window() -> None:
    log = ObservationLog(3600.0, wall=lambda: END)
    assert log.add(UAS, Observed("link-0041", END, 30.0))
    assert not log.add(UAS, Observed("link-0041", END, 40.0))  # a repeat of its window end
    assert not log.add(UAS, Observed("link-0041", END - timedelta(hours=1), 5.0))  # past the span
    assert log.add(UAS, Observed("link-0041", START, 10.0))
    assert log.add(UAS, Observed("link-0042", END, 0.0))
    assert log.add(CAPACITY, Observed("link-0041", END, 900.0))
    window = log.within(UAS, ["link-0041", "link-0042", "link-0099"], START, END)
    assert window == {
        "link-0041": [Observed("link-0041", END, 30.0)],
        "link-0042": [Observed("link-0042", END, 0.0)],
    }
    wider = log.within(UAS, ["link-0041"], START - timedelta(minutes=1), END)
    assert [o.value for o in wider["link-0041"]] == [10.0, 30.0]
    now = [END]
    moving = ObservationLog(3600.0, wall=lambda: now[0])
    assert moving.add(UAS, Observed("link-0041", START, 10.0))
    now[0] = END + timedelta(minutes=50)  # the span now begins after START
    assert moving.add(UAS, Observed("link-0041", now[0], 1.0))
    everything = moving.within(UAS, ["link-0041"], START - timedelta(days=1), now[0])
    assert [o.end for o in everything["link-0041"]] == [now[0]]
    with pytest.raises(ValueError, match="above 0"):
        ObservationLog(0.0)


def test_a_windows_value_is_formed_as_the_kpi_says() -> None:
    observed = {
        "link-0041": [
            Observed("link-0041", END - timedelta(minutes=5), 60.0),
            Observed("link-0041", END, 30.0),
        ],
        "link-0042": [Observed("link-0042", END, 0.0)],
    }
    assert samples_of("availability", observed, START, END, {}) == [
        Sample("link-0041", END, 1.0 - 90.0 / 900.0),
        Sample("link-0042", END, 1.0),
    ]
    capacity = {
        "link-0041": [
            Observed("link-0041", START + timedelta(minutes=5), 400.0),
            Observed("link-0041", END, 600.0),
        ],
        "link-0042": [Observed("link-0042", END, 100.0)],
    }
    assert samples_of("planRatio", capacity, START, END, {"link-0041": 1000.0}) == [
        Sample("link-0041", END, 0.5)
    ]
    assert samples_of("planRatio", capacity, START, END, {}) == []
    with pytest.raises(ValueError, match="none of availability, planRatio"):
        samples_of("median", observed, START, END, {})


class Listed:
    def __init__(self, records: list[StreamRecord]) -> None:
        self.listed = records

    async def records(self) -> AsyncIterator[StreamRecord]:
        for found in self.listed:
            yield found


def test_the_reader_follows_its_records_into_the_log_counting_them() -> None:
    log = ObservationLog(3600.0, wall=lambda: END)
    reader = ObservationReader(
        Listed(
            [
                record(observation(30)),
                record(observation(30)),
                record("{"),
                record(observation(1, obj="link-0042")),
            ]
        ),
        log,
    )
    asyncio.run(reader.run())
    assert (reader.counted.read, reader.counted.refused, reader.counted.kept) == (4, 1, 2)
    assert sorted(log.within(UAS, ["link-0041", "link-0042"], START, END)) == ["link-0041", "link-0042"]


@given(
    st.lists(st.integers(min_value=0, max_value=60), min_size=1, max_size=15),
    st.integers(min_value=1, max_value=30),
)
def test_fw_9_5_availability_is_one_minus_the_unavailable_share_and_a_second_more_never_raises_it(
    seconds: list[int], more: int
) -> None:
    def observed_of_seconds(values: list[int]) -> dict[str, list[Observed]]:
        return {
            "link-0041": [
                Observed("link-0041", START + timedelta(minutes=i + 1), float(v))
                for i, v in enumerate(values)
            ]
        }

    (found,) = samples_of("availability", observed_of_seconds(seconds), START, END, {})
    assert found.value == pytest.approx(1.0 - sum(seconds) / 900.0)
    worse = list(seconds)
    worse[0] += more
    (lower,) = samples_of("availability", observed_of_seconds(worse), START, END, {})
    assert lower.value < found.value
