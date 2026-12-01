"""Collect: the records of the links' sources shaped into records of the catalog's metrics.

The telemetry stream of the SDN controller delivers one batch a second with a sample of each link it
monitors; the radio counters, polled every 15 s, deliver the errored seconds of each link since the previous
poll. Each sample becomes one record per metric, with the sample's own time as its event time and the
position of its batch, which the runtime reads for the acquisition time. A link outside the granted scope
view is left out: the runtime would refuse it, and it would count against the agent."""

import json
from datetime import datetime

from u6g.logic.v1 import logic_pb2
from u6g.sdk import record

METRICS = {
    "sdn-telemetry": {
        "rsl": "catalog://transport/metric/rsl@1.2.0",
        "mse": "catalog://transport/metric/mse@1.0.0",
        "modulation": "catalog://transport/metric/modulation@1.0.0",
        "capacity": "catalog://transport/metric/capacity@1.1.0",
        "state": "catalog://transport/metric/link-state@1.0.0",
    },
    "radio-counters": {"erroredSeconds": "catalog://transport/metric/errored-seconds@1.0.0"},
}
"""For each declared source, the fields of its samples and the catalog metric each carries."""


class Shaper:
    async def collect(self, request: logic_pb2.CollectRequest) -> logic_pb2.CollectResponse:
        links = set(request.scope.objects["mw-link"].ids) if "mw-link" in request.scope.objects else set()
        answer = logic_pb2.CollectResponse()
        for index, batch in enumerate(request.pushed):
            fields = METRICS.get(batch.source, {})
            for position, sample in enumerate(json.loads(batch.data).get("samples", [])):
                link = sample.get("link")
                if link not in links:
                    continue
                event = datetime.fromisoformat(sample["time"])
                for field, metric in fields.items():
                    if field in sample:
                        answer.records.append(
                            record(
                                batch.source,
                                link,
                                metric,
                                sample[field],
                                event=event,
                                batch=index,
                                position=position,
                            )
                        )
        return answer
