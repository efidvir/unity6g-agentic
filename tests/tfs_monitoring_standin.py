"""Stand-ins of TeraFlowSDN's monitoring component, with the device service behind it, and of QuestDB, for the
tests of the source adapter u6g_adapters_sources.tfs (efidvir/teraflowsdn at f4748dd).

- Monitoring (src/monitoring/service/MonitoringServiceServicerImpl.py): SetKpi stores a descriptor without
  identity under the next integer and answers the identity of one that has it; DeleteKpi removes the
  descriptor alone; GetKpiDescriptorList lists every descriptor; MonitorKpi of a KPI it has not monitored asks
  the device service to sample the KPI's device, endpoint and sample type, and of any other KPI does nothing.
  Served by grpc.aio on a local port.
- The device service (src/device/service/monitoring/MonitoringLoops.py, the Ceragon driver's SubscribeState):
  one subscription for each device, endpoint and sample type it offers, for the KPI monitored last, at its
  interval until its window ends; one it does not offer fails MonitorKpi (INTERNAL). Each sample goes to
  QuestDB as IncludeKpi writes it, under the KPI's descriptor, and without device, endpoint and sample type
  where the descriptor is gone.
- QuestDB: GET /exec of the REST port for the one query the adapter forms, over the table tfs_monitoring_kpis
  (src/monitoring/service/MetricsDBTools.py); another query is refused as QuestDB refuses a malformed one."""

import asyncio
import re
import time
from collections.abc import Callable, Collection
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import grpc
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from u6g_adapters_sources.tfs import SAMPLE_TYPES
from u6g_adapters_sources.tfs import monitoring_pb2 as pb
from u6g_adapters_sources.tfs import monitoring_pb2_grpc as pb_grpc

NAMES = {number: name for name, number in SAMPLE_TYPES.items()}
LIST = r"\((?P<{}>(?:'[^']*'(?:,'[^']*')*)?)\)"
QUERY = re.compile(
    r"^SELECT kpi_id, device_id, endpoint_id, kpi_sample_type, timestamp, kpi_value FROM (?P<table>\w+) "  # noqa: S608 - a pattern
    rf"WHERE device_id IN {LIST.format('devices')} AND endpoint_id IN {LIST.format('endpoints')} "
    rf"AND kpi_sample_type IN {LIST.format('types')} AND timestamp > '(?P<since>[^']+)' "
    r"ORDER BY timestamp LIMIT (?P<limit>[0-9]+)$"
)
COLUMNS = [
    {"name": "kpi_id", "type": "SYMBOL"},
    {"name": "device_id", "type": "SYMBOL"},
    {"name": "endpoint_id", "type": "SYMBOL"},
    {"name": "kpi_sample_type", "type": "SYMBOL"},
    {"name": "timestamp", "type": "TIMESTAMP"},
    {"name": "kpi_value", "type": "DOUBLE"},
]

Resource = tuple[str, str, int]
"""A device, one of its endpoints and a sample type's number."""


def stamp(moment: datetime) -> str:
    """A time as QuestDB's REST answers it: UTC, to the microsecond."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


@dataclass(frozen=True)
class Row:
    kpi: str
    sample_type: str
    device: str
    endpoint: str
    at: datetime
    value: float | None


class Questdb:
    def __init__(self, table: str = "tfs_monitoring_kpis") -> None:
        self.table = table
        self.rows: list[Row] = []
        self.queries: list[str] = []
        self.failing = False
        self.app = Starlette(routes=[Route("/exec", self.exec, methods=["GET"])])

    async def exec(self, request: Request) -> Response:
        if self.failing:
            return Response("the server is starting", 503)
        sql = request.query_params.get("query", "")
        self.queries.append(sql)
        found = QUERY.match(sql)
        if found is None or found["table"] != self.table:
            return JSONResponse({"query": sql, "error": "unexpected token", "position": 0}, 400)

        def listed(name: str) -> set[str]:
            return set(re.findall(r"'([^']*)'", found[name]))

        devices, endpoints, types = listed("devices"), listed("endpoints"), listed("types")
        since = datetime.fromisoformat(found["since"])
        rows = sorted(
            (
                r
                for r in self.rows
                if r.device in devices and r.endpoint in endpoints and r.sample_type in types and r.at > since
            ),
            key=lambda r: r.at,
        )[: int(found["limit"])]
        dataset = [[r.kpi, r.device, r.endpoint, r.sample_type, stamp(r.at), r.value] for r in rows]
        return JSONResponse(
            {"query": sql, "columns": COLUMNS, "timestamp": 4, "dataset": dataset, "count": len(dataset)}
        )


class Monitoring(pb_grpc.MonitoringServiceServicer):
    def __init__(
        self,
        questdb: Questdb,
        offered: Collection[Resource] | None,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.questdb = questdb
        self.offered = None if offered is None else set(offered)
        """The resources the device service samples, every one where None."""
        self.silent: set[Resource] = set()
        """Resources the driver reads no sample of, as of a radio out of reach."""
        self.descriptors: dict[str, pb.KpiDescriptor] = {}
        self.monitored: set[str] = set()
        self.subscriptions: dict[Resource, tuple[str, float, float]] = {}
        """For each resource the device service samples: the KPI, the interval, the end of the window."""
        self.requests: list[pb.MonitorKpiRequest] = []
        self.calls: list[str] = []
        self.failing: set[str] = set()
        """The calls that fail, UNAVAILABLE."""
        self._next = 1
        self._clock = clock

    async def _enter(self, call: str, context: Any) -> None:
        self.calls.append(call)
        if call in self.failing:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "the monitoring component is not reachable")

    async def SetKpi(self, request: pb.KpiDescriptor, context: Any) -> pb.KpiId:
        await self._enter("SetKpi", context)
        if request.kpi_id.kpi_id.uuid:
            return pb.KpiId(kpi_id=pb.Uuid(uuid=request.kpi_id.kpi_id.uuid))
        kpi = str(self._next)
        self._next += 1
        stored = pb.KpiDescriptor()
        stored.CopyFrom(request)
        stored.kpi_id.kpi_id.uuid = kpi
        self.descriptors[kpi] = stored
        return pb.KpiId(kpi_id=pb.Uuid(uuid=kpi))

    async def DeleteKpi(self, request: pb.KpiId, context: Any) -> pb.Empty:
        await self._enter("DeleteKpi", context)
        if not request.kpi_id.uuid.isdigit():
            detail = f"invalid literal for int(): {request.kpi_id.uuid!r}"
            await context.abort(grpc.StatusCode.INTERNAL, detail)
        self.descriptors.pop(request.kpi_id.uuid, None)
        return pb.Empty()

    async def GetKpiDescriptorList(self, request: pb.Empty, context: Any) -> pb.KpiDescriptorList:
        await self._enter("GetKpiDescriptorList", context)
        return pb.KpiDescriptorList(kpi_descriptor_list=list(self.descriptors.values()))

    async def MonitorKpi(self, request: pb.MonitorKpiRequest, context: Any) -> pb.Empty:
        await self._enter("MonitorKpi", context)
        kpi = request.kpi_id.kpi_id.uuid
        if not kpi.isdigit():
            await context.abort(grpc.StatusCode.INTERNAL, f"invalid literal for int(): {kpi!r}")
        descriptor = self.descriptors.get(kpi)
        if descriptor is None or kpi in self.monitored:
            return pb.Empty()
        resource = (
            descriptor.device_id.device_uuid.uuid,
            descriptor.endpoint_id.endpoint_uuid.uuid,
            descriptor.kpi_sample_type,
        )
        if self.offered is not None and resource not in self.offered:
            detail = f"MonitorDeviceKpi: the device does not sample {resource}"
            await context.abort(grpc.StatusCode.INTERNAL, detail)
        self.requests.append(request)
        window = request.monitoring_window_s
        self.subscriptions[resource] = (kpi, request.sampling_rate_s, self._clock() + window)
        self.monitored.add(kpi)
        return pb.Empty()

    # The device service

    def sample(self, at: datetime, value: Callable[[Resource], float | None] = lambda _: -45.0) -> list[Row]:
        """One sample of each subscription within its window, written as IncludeKpi writes it."""
        written = []
        for resource, (kpi, _, ends) in sorted(self.subscriptions.items()):
            if self._clock() >= ends or resource in self.silent:
                continue
            descriptor = self.descriptors.get(kpi)
            if descriptor is None:
                row = Row(kpi, "UNKNOWN", "", "", at, value(resource))
            else:
                name = NAMES[descriptor.kpi_sample_type].removeprefix("KPISAMPLETYPE_")
                device = descriptor.device_id.device_uuid.uuid
                row = Row(kpi, name, device, descriptor.endpoint_id.endpoint_uuid.uuid, at, value(resource))
            written.append(row)
        self.questdb.rows.extend(written)
        return written

    async def sampler(
        self, period_s: float, value: Callable[[Resource], float | None] = lambda _: -45.0
    ) -> None:
        """The device service on its own: a sample of each subscription every period, at the time of day."""
        while True:
            self.sample(datetime.now(UTC), value)
            await asyncio.sleep(period_s)

    def restart_device_service(self) -> None:
        """The device service keeps its subscriptions in memory: a restart ends them, the KPIs stay
        monitored."""
        self.subscriptions.clear()


async def serve(monitoring: Monitoring) -> tuple[grpc.aio.Server, str]:
    server = grpc.aio.server()
    pb_grpc.add_MonitoringServiceServicer_to_server(monitoring, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    return server, f"127.0.0.1:{port}"


__all__ = ["NAMES", "QUERY", "Monitoring", "Questdb", "Resource", "Row", "serve", "stamp"]
