"""Collect: the records of the links' sources shaped into records of the catalog's metrics.

The source sdn-telemetry, TeraFlowSDN's monitoring component, comes in two forms:

- its source adapter's (transport/source/sdn-monitoring@1.0.0, the lab): each sample is one KPI of one end of
  a link, {"object", "sampleType", "end", "at", "value", ...}. The agent's metrics are defined at the near end
  of the link, its first end (end 0), whose samples it takes, each scaled as the catalog's TeraFlowSDN
  realization of the metric says.
- the recorded replay's: one sample a second for each link, {"link", "time"} and a field for each metric.

The source sdn-device-state, TeraFlowSDN's device service reading the devices through its source adapter
(transport/source/sdn-device-state@2.0.0), delivers at each poll the state of each end of each link it read,
{"object", "end", "operStatus", "selectedCm", "at", ...}. The modulation is the near end's selected-cm, an
identity of ietf-microwave-types, named without its module's prefix. The link is up while both its ends are up
and down while either is down; a poll that shows neither has no state of the link.

Each sample and each poll's states become one record per metric, with their own time as the event time and
their position in their batch, which the runtime reads for the acquisition time. A link outside the granted
scope view is left out: the runtime would refuse it, and it would count against the agent."""

import json
from collections.abc import Iterator, Mapping, Sequence
from datetime import datetime
from typing import Any

from u6g.logic.v1 import logic_pb2
from u6g.sdk import record

TELEMETRY = "sdn-telemetry"
DEVICE_STATE = "sdn-device-state"

FIELDS = {
    "rsl": "catalog://transport/metric/rsl@1.3.0",
    "mse": "catalog://transport/metric/mse@1.1.0",
    "capacity": "catalog://transport/metric/capacity@1.2.0",
}
"""The fields of the recorded replay's samples of sdn-telemetry and the catalog metric each carries."""

KPIS: dict[str, tuple[str, float]] = {
    "KPISAMPLETYPE_RADIO_RX_LEVEL_DBM": (FIELDS["rsl"], 1.0),
    "KPISAMPLETYPE_RADIO_MSE_DB": (FIELDS["mse"], 1.0),
    "KPISAMPLETYPE_LINK_TOTAL_CAPACITY_GBPS": (FIELDS["capacity"], 1000.0),
}
"""The KPI sample types of the monitoring component the agent's metrics of sdn-telemetry are, with the scale
of the catalog's realization of each metric (its teraflowsdn.scale: the capacity in Gbps is counted in
Mbps)."""

MODULATION = "catalog://transport/metric/modulation@1.1.0"
LINK_STATE = "catalog://transport/metric/link-state@1.1.0"
PREFIX = "ietf-microwave-types:"
MODULATIONS = frozenset(
    {"bpsk", "qpsk"} | {f"qam-{order}" for order in (16, 32, 64, 128, 256, 512, 1024, 2048, 4096)}
)
"""The identities of ietf-microwave-types the metric modulation takes: the values of its catalog entry."""

NEAR_END = 0
ENDS = frozenset({0, 1})

Shaped = tuple[str, str, Any, str, int]
"""A record before its batch: the link, the metric, the value, the event time, the position in the batch."""


def monitored(sample: Mapping[str, Any]) -> list[tuple[str, Any]]:
    """The metrics and values of a sample of the monitoring component: those of the near end, scaled."""
    value = sample.get("value")
    if sample.get("end") != NEAR_END or not isinstance(value, int | float) or isinstance(value, bool):
        return []
    found = KPIS.get(str(sample.get("sampleType")))
    return [] if found is None else [(found[0], value * found[1])]


def telemetry(samples: Sequence[Mapping[str, Any]]) -> Iterator[Shaped]:
    """The records of a batch of sdn-telemetry, in either form."""
    for position, sample in enumerate(samples):
        if "sampleType" in sample:
            link, event, values = sample.get("object"), sample.get("at"), monitored(sample)
        else:
            link, event = sample.get("link"), sample.get("time")
            values = [(metric, sample[field]) for field, metric in FIELDS.items() if field in sample]
        if isinstance(link, str) and isinstance(event, str):
            for metric, value in values:
                yield link, metric, value, event, position


def modulation(selected: Any) -> str | None:
    """The value of the metric modulation of a selected-cm, None for an identity it does not take."""
    if not isinstance(selected, str):
        return None
    name = selected.removeprefix(PREFIX)
    return name if name in MODULATIONS else None


def device_state(states: Sequence[Mapping[str, Any]]) -> Iterator[Shaped]:
    """The records of a poll of sdn-device-state: each link's modulation from its near end, and its state
    from both ends."""
    ends: dict[str, dict[int, tuple[int, Mapping[str, Any]]]] = {}
    for position, state in enumerate(states):
        link, end = state.get("object"), state.get("end")
        if isinstance(link, str) and end in ENDS and isinstance(state.get("at"), str):
            ends.setdefault(link, {})[int(end)] = (position, state)
    for link, found in ends.items():
        if NEAR_END in found:
            position, near = found[NEAR_END]
            value = modulation(near.get("selectedCm"))
            if value is not None:
                yield link, MODULATION, value, str(near["at"]), position
        statuses = [state.get("operStatus") for _, state in found.values()]
        if "down" in statuses:
            status = "down"
        elif set(found) == ENDS and all(s == "up" for s in statuses):
            status = "up"
        else:
            continue
        position, state = min(found.values(), key=lambda item: item[0])
        yield link, LINK_STATE, status, str(state["at"]), position


class Shaper:
    async def collect(self, request: logic_pb2.CollectRequest) -> logic_pb2.CollectResponse:
        links = set(request.scope.objects["mw-link"].ids) if "mw-link" in request.scope.objects else set()
        answer = logic_pb2.CollectResponse()
        for index, batch in enumerate(request.pushed):
            data = json.loads(batch.data)
            if batch.source == TELEMETRY:
                shaped = telemetry(data.get("samples", []))
            elif batch.source == DEVICE_STATE:
                shaped = device_state(data.get("states", []))
            else:
                continue
            for link, metric, value, event, position in shaped:
                if link not in links:
                    continue
                answer.records.append(
                    record(
                        batch.source,
                        link,
                        metric,
                        value,
                        event=datetime.fromisoformat(event),
                        batch=index,
                        position=position,
                    )
                )
        return answer
