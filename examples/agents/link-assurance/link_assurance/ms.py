"""Collect: the records of the links' sources shaped into records of the catalog's metrics.

The source sdn-telemetry comes in two forms:

- TeraFlowSDN's monitoring component, through its source adapter (transport/source/sdn-monitoring@1.0.0, the
  lab): each sample is one KPI of one end of a link, {"object", "sampleType", "end", "at", "value", ...}. The
  agent's metrics are defined at the near end of the link, its first end (end 0), whose samples it takes, each
  scaled as the catalog's TeraFlowSDN realization of the metric says; the modulation's profile is named from
  the transmit modulation order. The link's state has no KPI there.
- The recorded replay's: one sample a second for each link, with a field for each metric.

The radio counters, polled every 15 s, deliver the errored seconds of each link since the previous poll. Each
sample becomes one record per metric, with the sample's own time as its event time and the position of its
batch, which the runtime reads for the acquisition time. A link outside the granted scope view is left out:
the runtime would refuse it, and it would count against the agent."""

import json
from datetime import datetime
from typing import Any

from u6g.logic.v1 import logic_pb2
from u6g.sdk import record

METRICS = {
    "sdn-telemetry": {
        "rsl": "catalog://transport/metric/rsl@1.3.0",
        "mse": "catalog://transport/metric/mse@1.1.0",
        "modulation": "catalog://transport/metric/modulation@1.0.0",
        "capacity": "catalog://transport/metric/capacity@1.2.0",
        "state": "catalog://transport/metric/link-state@1.0.0",
    },
    "radio-counters": {"erroredSeconds": "catalog://transport/metric/errored-seconds@1.1.0"},
}
"""For each declared source, the fields of its samples in the replay's form and the catalog metric each
carries."""

KPIS: dict[str, tuple[str, float]] = {
    "KPISAMPLETYPE_RADIO_RX_LEVEL_DBM": (METRICS["sdn-telemetry"]["rsl"], 1.0),
    "KPISAMPLETYPE_RADIO_MSE_DB": (METRICS["sdn-telemetry"]["mse"], 1.0),
    "KPISAMPLETYPE_LINK_TOTAL_CAPACITY_GBPS": (METRICS["sdn-telemetry"]["capacity"], 1000.0),
}
"""The KPI sample types of the monitoring component the agent's metrics of sdn-telemetry are, with the scale
of the catalog's realization of each metric (its teraflowsdn.scale: the capacity in Gbps is counted in
Mbps)."""

ORDER = "KPISAMPLETYPE_RADIO_TX_MODULATION_ORDER"
PROFILES = {2: "bpsk", 4: "qpsk"} | {
    order: f"qam-{order}" for order in (16, 32, 64, 128, 256, 512, 1024, 2048, 4096)
}
"""The modulation's profile of each transmit modulation order, the values of transport/metric/modulation."""

NEAR_END = 0


def monitored(sample: dict[str, Any]) -> list[tuple[str, Any]]:
    """The metrics and values of a sample of the monitoring component: those of the near end, scaled."""
    value = sample.get("value")
    if sample.get("end") != NEAR_END or not isinstance(value, int | float) or isinstance(value, bool):
        return []
    if sample["sampleType"] == ORDER:
        profile = PROFILES.get(int(value)) if value == int(value) else None
        return [] if profile is None else [(METRICS["sdn-telemetry"]["modulation"], profile)]
    found = KPIS.get(sample["sampleType"])
    return [] if found is None else [(found[0], value * found[1])]


class Shaper:
    async def collect(self, request: logic_pb2.CollectRequest) -> logic_pb2.CollectResponse:
        links = set(request.scope.objects["mw-link"].ids) if "mw-link" in request.scope.objects else set()
        answer = logic_pb2.CollectResponse()
        for index, batch in enumerate(request.pushed):
            fields = METRICS.get(batch.source, {})
            for position, sample in enumerate(json.loads(batch.data).get("samples", [])):
                if "sampleType" in sample:
                    link, event = sample.get("object"), sample.get("at")
                    values = monitored(sample) if batch.source == "sdn-telemetry" else []
                else:
                    link, event = sample.get("link"), sample.get("time")
                    values = [(metric, sample[field]) for field, metric in fields.items() if field in sample]
                if link not in links or event is None:
                    continue
                for metric, value in values:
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
