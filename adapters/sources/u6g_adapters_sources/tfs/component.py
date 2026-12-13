"""The source adapter of TeraFlowSDN's monitoring component: the radio KPIs of the lab (decision of
2026-11-30).

The fork's Ceragon driver feeds one path (efidvir/teraflowsdn at f4748dd): the device service samples each
monitored KPI and the monitoring component writes every sample to QuestDB's table tfs_monitoring_kpis, under
the KPI's identity and its descriptor's device, endpoint and sample type. The device service sends the samples
of each device, endpoint and sample type to the KPI monitored last (src/device/service/monitoring/
MonitoringLoops.py). The Ceragon driver holds one subscription for each, replaced by the latest, at its
interval until its window ends (CeragonDriver.SubscribeState); the emulated driver adds a sampling job for
each new window and interval, refuses one it holds already, and samples until the device goes, whatever the
window (EmulatedDriver.SubscribeState).

The monitoring component answers SetKpi with the KPI it holds for the same device, sample type, endpoint,
service, slice, connection and link, the description aside (ManagementDBTools.insert_KPI), and monitors a KPI
once, MonitorKpi of a KPI monitored before doing nothing; it gives each identity once, in rising order
(SQLite's AUTOINCREMENT). So each new KPI of the adapter carries a link identity of its own, a fresh UUID,
which nothing else of TeraFlowSDN reads. The component has no call that ends a KPI's sampling; DeleteKpi
removes the descriptor alone, and a sample of a KPI without its descriptor is written without its device,
endpoint and sample type. The device service keeps the resource keys of its devices in memory alone: after
its restart it refuses to monitor any key of a device added before, until the device is removed and added
again.

open      For each link of the scope view, its two ends and the KPI sample types each end's endpoint declares,
          read on the northbound interface (GET /tfs-api/link/<link>, /tfs-api/device/<device>). The session's
          window is the adapter's, plus a share of up to one percent drawn at random, so a new session on the
          same ends and interval is a new sampling job to the emulated driver, which names its jobs by key,
          window and interval. For each end and each sample type the adapter reads, a new KPI (SetKpi)
          monitored at the source's interval for the session's window (MonitorKpi); the KPIs of the adapter's
          label it replaces, for the same end and type, are deleted. A KPI the component refuses to monitor is
          deleted; one whose MonitorKpi times out is left, since the device service may yet take it.
records   At each poll, the samples QuestDB holds for the session's ends and sample types since the last one
          read, less an overlap for samples written late, a sample read twice dropped, whichever KPI received
          them. One record a poll, JSON {"samples": [{"object", "kpi", "sampleType", "device", "endpoint",
          "interface", "end", "at", "value"}]}, each sample with its time and its end's place in the link. A
          KPI is set anew, for the session's window, once nine tenths of its window have passed, and after
          three periods without a sample of its end and type, the wait doubling while they stay silent. The
          emulated driver refuses such a KPI, its job named alike, and samples on; after a restart of the
          device service each attempt is refused until the device is added again.
liveness  Alive while QuestDB answers and a sample arrived within three periods, or the session is younger;
          with the time of the latest sample.
close     The KPIs sample until their window ends, the earliest stop the monitoring component allows; on
          the emulated driver, until the device goes.

A failure to open raises BindingFault MS-SOURCE-SILENT with what failed; a failing poll leaves the records
waiting and the liveness lost until a poll succeeds."""

import asyncio
import json
import random
import re
import time
import uuid
from collections.abc import AsyncIterator, Callable, Collection, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import quote

import grpc
import httpx
from u6g.act.adapter import BindingFault
from u6g.common.v1 import common_pb2
from u6g.ms.source import Credentials, Liveness, SourceDecl, SourceRecord

from u6g_adapters_sources.tfs import monitoring_pb2 as pb
from u6g_adapters_sources.tfs import monitoring_pb2_grpc as pb_grpc

KIND = "transport/source/sdn-monitoring@1.0.0"
PATTERNS = ("periodicStream",)
TABLE = "tfs_monitoring_kpis"
LINKS = "mw-link"
SILENT = "MS-SOURCE-SILENT"
SILENT_PERIODS = 3
RENEW_AT = 0.9
SPREAD = 0.01
"""The largest share of the adapter's window a session adds to it, drawn at random."""
LONGEST_WAIT_S = 300.0
LIMIT = 10000
PREFIX = "KPISAMPLETYPE_"
COLUMNS = ["kpi_id", "device_id", "endpoint_id", "kpi_sample_type", "timestamp", "kpi_value"]
STAMP = "%Y-%m-%dT%H:%M:%S.%fZ"

SAMPLE_TYPES: dict[str, int] = {
    "KPISAMPLETYPE_PACKETS_TRANSMITTED": 101,
    "KPISAMPLETYPE_PACKETS_RECEIVED": 102,
    "KPISAMPLETYPE_PACKETS_DROPPED": 103,
    "KPISAMPLETYPE_BYTES_TRANSMITTED": 201,
    "KPISAMPLETYPE_BYTES_RECEIVED": 202,
    "KPISAMPLETYPE_BYTES_DROPPED": 203,
    "KPISAMPLETYPE_LINK_TOTAL_CAPACITY_GBPS": 301,
    "KPISAMPLETYPE_LINK_USED_CAPACITY_GBPS": 302,
    "KPISAMPLETYPE_RADIO_RX_LEVEL_DBM": 801,
    "KPISAMPLETYPE_RADIO_TX_LEVEL_DBM": 802,
    "KPISAMPLETYPE_RADIO_SNIR_DB": 803,
    "KPISAMPLETYPE_RADIO_MSE_DB": 804,
    "KPISAMPLETYPE_RADIO_XPI_DB": 805,
    "KPISAMPLETYPE_RADIO_TX_MODULATION_ORDER": 806,
    "KPISAMPLETYPE_RADIO_TX_MCS_INDEX": 807,
    "KPISAMPLETYPE_RADIO_RX_MCS_INDEX": 808,
    "KPISAMPLETYPE_RADIO_TX_PER_PERCENT": 809,
    "KPISAMPLETYPE_RADIO_RX_PER_PERCENT": 810,
    "KPISAMPLETYPE_RADIO_ERRORED_SECONDS": 811,
    "KPISAMPLETYPE_RADIO_SEVERELY_ERRORED_SECONDS": 812,
    "KPISAMPLETYPE_RADIO_UNAVAILABLE_SECONDS": 813,
    "KPISAMPLETYPE_RADIO_BACKGROUND_BLOCK_ERRORS": 814,
}
"""The KPI sample types of the fork's kpi_sample_types.proto (f4748dd) a transport source reads: the packet
and byte counters, the link capacity and the radio KPIs 801 to 814."""

NAMES = {number: name for name, number in SAMPLE_TYPES.items()}
KPI_ID = re.compile(r"^[0-9]+$")
UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")

Key = tuple[str, str, str]
"""A device, one of its endpoints and a sample type: what the device service samples for one KPI at a time."""


def iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _credentials(values: Mapping[str, str]) -> tuple[httpx.Auth | None, dict[str, str]]:
    if not values:
        return None, {}
    if set(values) == {"username", "password"}:
        return httpx.BasicAuth(values["username"], values["password"]), {}
    if set(values) == {"token"}:
        return None, {"Authorization": f"Bearer {values['token']}"}
    raise BindingFault(SILENT, "the credentials hold a username and a password, or a token")


@dataclass(frozen=True)
class Target:
    """One end of a link of the scope view and one sample type its endpoint declares. The end is its place
    among the link's ends, 0 for the first the controller names."""

    link: str
    device: str
    endpoint: str
    interface: str
    sample_type: str
    end: int
    topology: Mapping[str, Any] = field(default_factory=dict)

    @property
    def key(self) -> Key:
        return (self.device, self.endpoint, self.sample_type)

    @property
    def description(self) -> str:
        return f"{self.link} {self.interface} {self.sample_type}"


@dataclass
class Kpi:
    """The KPI that samples a key for the session: its identity, when it was monitored, the latest attempt to
    set it anew, on the adapter's clock, and the wait before the next. The wait doubles while the key stays
    silent, up to five minutes, and returns to three periods with its next sample."""

    kpi: str
    monitored: float
    tried: float
    wait: float


@dataclass
class Session:
    decl: SourceDecl
    period_s: float
    window_s: float
    """The window of the session's KPIs: the adapter's, plus the session's own share."""
    targets: dict[Key, list[Target]]
    kpis: dict[Key, Kpi]
    opened: float
    floor: datetime
    """The time the session opened: its first polls read the samples written after it."""
    since: datetime
    seen: dict[tuple[str, str, str, str], datetime] = field(default_factory=dict)
    """The samples read whose time the next poll reads again, by key and time as QuestDB answers it."""
    heard: dict[Key, float] = field(default_factory=dict)
    """The latest sample of each key, on the adapter's clock."""
    last_sample: float | None = None
    last_event: datetime | None = None
    healthy: bool = True
    detail: str = ""
    renewed: int = 0


def _uuid(item: Any, *path: str) -> str:
    for name in path:
        item = item.get(name) if isinstance(item, Mapping) else None
    found = item.get("uuid") if isinstance(item, Mapping) else None
    if not isinstance(found, str) or not UUID.match(found):
        raise BindingFault(
            SILENT, f"the controller's answer holds no UUID at {'.'.join(path)}.uuid: {found!r}"
        )
    return found


def _sample_type(item: Any) -> str | None:
    """A sample type as the northbound interface renders it, by its name or its number."""
    if isinstance(item, int) and not isinstance(item, bool):
        return NAMES.get(item)
    return str(item) if str(item) in SAMPLE_TYPES else None


class MonitoringComponent:
    """The source adapter of one Monitoring System: the northbound interface for the scope's ends, the
    monitoring component for the KPIs, QuestDB for their samples."""

    kind = KIND
    SETTINGS = (
        "nbi",
        "monitoring",
        "questdb",
        "label",
        "sample_types",
        "window_s",
        "poll_s",
        "overlap_s",
        "timeout_s",
        "table",
    )
    """The parameters a site sets, from the runtime configuration's settings of the source
    (u6g.runtime.adapters); the others are the tests'."""

    def __init__(
        self,
        nbi: str,
        monitoring: str,
        questdb: str,
        *,
        label: str,
        sample_types: Collection[str] | None = None,
        window_s: float = 3600.0,
        poll_s: float = 1.0,
        overlap_s: float = 30.0,
        timeout_s: float = 10.0,
        table: str = TABLE,
        nbi_transport: httpx.AsyncBaseTransport | None = None,
        questdb_transport: httpx.AsyncBaseTransport | None = None,
        wall: Callable[[], datetime] | None = None,
        clock: Callable[[], float] | None = None,
        draw: Callable[[], float] | None = None,
    ) -> None:
        unknown = sorted(set(sample_types or ()) - set(SAMPLE_TYPES))
        if unknown:
            raise ValueError(f"sample types the adapter does not read: {unknown}")
        if not label or any(c.isspace() for c in label):
            raise ValueError("the label names the KPIs of the adapter's sessions, one word")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", table):
            raise ValueError(f"the table {table!r} is a QuestDB table's name")
        if not (window_s > 0 and poll_s > 0 and timeout_s > 0 and overlap_s >= 0):
            raise ValueError(
                "the window, the poll, the overlap and the timeout are positive numbers of seconds"
            )
        self.label = label
        self.sample_types = frozenset(sample_types) if sample_types else frozenset(SAMPLE_TYPES)
        self.window_s = window_s
        self.poll_s = poll_s
        self.overlap_s = overlap_s
        self.timeout_s = timeout_s
        self.table = table
        self._wall = wall or (lambda: datetime.now(UTC))
        self._clock = clock or time.monotonic
        self._draw = draw or random.SystemRandom().random
        """A number of [0, 1) for each session's share of the window."""
        self._nbi = httpx.AsyncClient(base_url=nbi.rstrip("/"), timeout=timeout_s, transport=nbi_transport)
        self._questdb = httpx.AsyncClient(
            base_url=questdb.rstrip("/"), timeout=timeout_s, transport=questdb_transport
        )
        self._address = monitoring
        self._channel: grpc.aio.Channel | None = None
        self._stub: pb_grpc.MonitoringServiceAsyncStub | None = None  # a class of the type stubs alone

    async def aclose(self) -> None:
        await self._nbi.aclose()
        await self._questdb.aclose()
        if self._channel is not None:
            await self._channel.close()
            self._channel = self._stub = None

    @property
    def _monitoring(self) -> "pb_grpc.MonitoringServiceAsyncStub":  # a class of the type stubs alone
        """The monitoring component's stub, its channel opened on the running loop at its first call."""
        if self._stub is None:
            self._channel = grpc.aio.insecure_channel(self._address)
            self._stub = pb_grpc.MonitoringServiceStub(self._channel)
        return self._stub

    # The northbound interface

    async def _get(self, path: str, creds: Credentials) -> dict[str, Any]:
        auth, headers = _credentials(creds.values)
        try:
            response = await self._nbi.get(path, auth=auth or httpx.USE_CLIENT_DEFAULT, headers=headers)
        except httpx.HTTPError as err:
            raise BindingFault(SILENT, f"GET {path}: {type(err).__name__}: {err}") from err
        if response.status_code != 200:
            raise BindingFault(SILENT, f"GET {path} answered {response.status_code}")
        data = response.json()
        if not isinstance(data, dict):
            raise BindingFault(SILENT, f"GET {path}: the answer is no JSON object")
        return data

    async def targets(self, scope: common_pb2.ScopeView, creds: Credentials | None = None) -> list[Target]:
        """The ends of the scope view's links and the sample types the adapter reads that each declares."""
        creds = creds or Credentials()
        found: list[Target] = []
        devices: dict[str, dict[str, Any]] = {}
        for link in scope.objects[LINKS].ids if LINKS in scope.objects else []:
            record = await self._get(f"/tfs-api/link/{quote(link, safe='')}", creds)
            for place, end in enumerate(record.get("link_endpoint_ids") or []):
                device, endpoint = _uuid(end, "device_id", "device_uuid"), _uuid(end, "endpoint_uuid")
                if device not in devices:
                    devices[device] = await self._get(f"/tfs-api/device/{device}", creds)
                for item in devices[device].get("device_endpoints") or []:
                    if _uuid(item, "endpoint_id", "endpoint_uuid") != endpoint:
                        continue
                    declared = {_sample_type(t) for t in item.get("kpi_sample_types") or []}
                    topology = item.get("endpoint_id", {}).get("topology_id", {})
                    for sample_type in sorted(t for t in declared if t in self.sample_types):
                        name = str(item.get("name") or endpoint)
                        found.append(Target(link, device, endpoint, name, sample_type, place, topology))
        return found

    # The monitoring component

    def _descriptor(self, target: Target) -> pb.KpiDescriptor:
        descriptor = pb.KpiDescriptor(
            kpi_description=f"{self.label} {target.description}",
            kpi_sample_type=SAMPLE_TYPES[target.sample_type],
        )
        descriptor.device_id.device_uuid.uuid = target.device
        descriptor.link_id.link_uuid.uuid = str(uuid.uuid4())  # a new KPI's own: SetKpi compares it
        descriptor.endpoint_id.device_id.device_uuid.uuid = target.device
        descriptor.endpoint_id.endpoint_uuid.uuid = target.endpoint
        context = target.topology.get("context_id", {}).get("context_uuid", {}).get("uuid")
        topology = target.topology.get("topology_uuid", {}).get("uuid")
        if context:
            descriptor.endpoint_id.topology_id.context_id.context_uuid.uuid = str(context)
        if topology:
            descriptor.endpoint_id.topology_id.topology_uuid.uuid = str(topology)
        return descriptor

    async def _delete(self, kpi: str) -> bool:
        """Deletes a KPI's descriptor; whether the component answered."""
        request = pb.KpiId()
        request.kpi_id.uuid = kpi
        try:
            await self._monitoring.DeleteKpi(request, timeout=self.timeout_s)
        except grpc.aio.AioRpcError:
            return False
        return True

    async def _set(self, target: Target, interval_s: float, window_s: float) -> str:
        """A new KPI of the target, monitored at the interval for the window: the device service samples its
        key for it from then on. A KPI the component refuses to monitor is deleted; one whose MonitorKpi times
        out is left, the device service may yet take it, and the next KPI set of its key retires it."""
        try:
            kpi = (
                await self._monitoring.SetKpi(self._descriptor(target), timeout=self.timeout_s)
            ).kpi_id.uuid
        except grpc.aio.AioRpcError as err:
            detail = f"the monitoring component, for {target.description}: {err.code().name}: {err.details()}"
            raise BindingFault(SILENT, detail) from err
        if not KPI_ID.match(kpi):
            raise BindingFault(SILENT, f"the monitoring component answered the KPI {kpi!r}")
        request = pb.MonitorKpiRequest(monitoring_window_s=window_s, sampling_rate_s=interval_s)
        request.kpi_id.kpi_id.uuid = kpi
        try:
            await self._monitoring.MonitorKpi(request, timeout=self.timeout_s)
        except grpc.aio.AioRpcError as err:
            if err.code() != grpc.StatusCode.DEADLINE_EXCEEDED:
                await self._delete(kpi)
            detail = f"the monitoring component, for {target.description}: {err.code().name}: {err.details()}"
            raise BindingFault(SILENT, detail) from err
        return kpi

    async def _retire(self, held: Mapping[Key, Kpi]) -> int:
        """Deletes the adapter's KPIs that the held ones replaced: of its label, for a key held, set before
        the held one (the monitoring component numbers its KPIs in order). The device service samples the KPI
        monitored last for a key, so none of them receives a sample; a later KPI of another session of the
        label stays. A failure leaves them; the count deleted."""
        deleted = 0
        try:
            listed = await self._monitoring.GetKpiDescriptorList(pb.Empty(), timeout=self.timeout_s)
            for descriptor in listed.kpi_descriptor_list:
                key = (
                    descriptor.device_id.device_uuid.uuid,
                    descriptor.endpoint_id.endpoint_uuid.uuid,
                    NAMES.get(descriptor.kpi_sample_type, ""),
                )
                kpi = descriptor.kpi_id.kpi_id.uuid
                if not descriptor.kpi_description.startswith(f"{self.label} ") or key not in held:
                    continue
                if not KPI_ID.match(kpi) or int(kpi) >= int(held[key].kpi):
                    continue
                if await self._delete(kpi):
                    deleted += 1
        except grpc.aio.AioRpcError:
            pass  # the replaced KPIs stay; the next session's open deletes them
        return deleted

    # QuestDB

    def query(self, keys: Collection[Key], since: datetime) -> str:
        """The SQL of a poll: the samples of the keys after a moment, in time order."""
        devices = ",".join(f"'{d}'" for d in sorted({k[0] for k in keys}) if UUID.match(d))
        endpoints = ",".join(f"'{e}'" for e in sorted({k[1] for k in keys}) if UUID.match(e))
        types = ",".join(
            f"'{t.removeprefix(PREFIX)}'" for t in sorted({k[2] for k in keys}) if t in SAMPLE_TYPES
        )
        return (
            f"SELECT {', '.join(COLUMNS)} FROM {self.table} "  # noqa: S608 - each value checked above
            f"WHERE device_id IN ({devices}) AND endpoint_id IN ({endpoints}) "
            f"AND kpi_sample_type IN ({types}) AND timestamp > '{since.astimezone(UTC).strftime(STAMP)}' "
            f"ORDER BY timestamp LIMIT {LIMIT}"
        )

    async def poll(self, session: Session) -> list[dict[str, Any]]:
        """The samples since the session's last, each read once; raises BindingFault where QuestDB fails."""
        lower = max(session.floor, session.since - timedelta(seconds=self.overlap_s))
        sql = self.query(session.targets, lower)
        try:
            response = await self._questdb.get("/exec", params={"query": sql, "fmt": "json"})
        except httpx.HTTPError as err:
            raise BindingFault(SILENT, f"QuestDB: {type(err).__name__}: {err}") from err
        if response.status_code != 200:
            raise BindingFault(SILENT, f"QuestDB answered {response.status_code}: {response.text[:200]}")
        try:
            body = response.json()
        except ValueError as err:
            raise BindingFault(SILENT, "QuestDB answered no JSON") from err
        columns = [c.get("name") for c in body.get("columns") or []] if isinstance(body, dict) else None
        if columns != COLUMNS:
            raise BindingFault(SILENT, f"QuestDB answered the columns {columns}")
        rows = body.get("dataset") or []
        if not all(isinstance(row, list) and len(row) == len(COLUMNS) for row in rows):
            raise BindingFault(SILENT, "QuestDB answered rows of another shape")
        samples = []
        now = self._clock()
        for kpi, device, endpoint, sample_type, stamp, value in rows:
            key = (str(device), str(endpoint), PREFIX + str(sample_type))
            seen = (*key, str(stamp))
            if key not in session.targets or seen in session.seen:
                continue
            try:
                at = datetime.fromisoformat(str(stamp))
            except ValueError as err:
                raise BindingFault(SILENT, f"QuestDB answered the time {stamp!r}") from err
            session.seen[seen] = at
            session.heard[key] = now
            session.since = max(session.since, at)
            session.last_event = at if session.last_event is None else max(session.last_event, at)
            for target in session.targets[key]:
                samples.append(
                    {
                        "object": target.link,
                        "kpi": str(kpi),
                        "sampleType": target.sample_type,
                        "device": target.device,
                        "endpoint": target.endpoint,
                        "interface": target.interface,
                        "end": target.end,
                        "at": iso(at),
                        "value": value,
                    }
                )
        # A sample at or before the next poll's lower bound is read no more: since only grows.
        lower = max(session.floor, session.since - timedelta(seconds=self.overlap_s))
        session.seen = {k: at for k, at in session.seen.items() if at > lower}
        if samples:
            session.last_sample = now
        return samples

    def _quiet(self, period_s: float) -> float:
        """The silence after which a key or the source counts as silent: three periods, or three polls."""
        return SILENT_PERIODS * max(period_s, self.poll_s)

    async def renew(self, session: Session) -> int:
        """Sets anew each KPI past nine tenths of its window, and each KPI whose key has been silent for three
        periods, once its wait has passed; the count set anew. A failure leaves the KPI, doubles its wait and
        leaves its detail on the session."""
        renewed = 0
        quiet = self._quiet(session.period_s)
        longest = max(quiet, LONGEST_WAIT_S)
        for key, held in list(session.kpis.items()):
            now = self._clock()
            heard = session.heard.get(key, held.monitored)
            due = now - held.monitored >= RENEW_AT * session.window_s
            silent = now - max(held.monitored, heard) > quiet
            if heard > held.monitored and not silent:
                held.wait = quiet  # the key spoke since its KPI was monitored
            if not (due or silent) or now - held.tried < held.wait:
                continue
            held.tried = now
            target = session.targets[key][0]
            try:
                kpi = await self._set(target, session.period_s, session.window_s)
            except BindingFault as fault:
                held.wait = min(2 * held.wait, longest)
                session.detail = f"setting the KPI of {target.description} anew: {fault.detail}"
                continue
            wait = min(2 * held.wait, longest) if silent else quiet
            session.kpis[key] = Kpi(kpi, self._clock(), self._clock(), wait)
            renewed += 1
        if renewed:
            session.renewed += renewed
            await self._retire(session.kpis)
        return renewed

    # The calls of a source adapter

    async def open(self, source: SourceDecl, scope: common_pb2.ScopeView, creds: Credentials) -> Session:
        if source.pattern not in PATTERNS:
            detail = f"the source {source.name} acquires by {source.pattern}, the kind by {PATTERNS}"
            raise BindingFault(SILENT, detail)
        if source.interval_s is None or source.interval_s <= 0:
            raise BindingFault(SILENT, f"the source {source.name} declares no interval to sample at")
        period = source.interval_s
        quiet = self._quiet(period)
        if self.window_s <= quiet:
            raise BindingFault(
                SILENT, f"the window of {self.window_s} s holds no more than {quiet} s of silence"
            )
        opened = self._wall()
        targets: dict[Key, list[Target]] = {}
        for target in await self.targets(scope, creds):
            targets.setdefault(target.key, []).append(target)
        if not targets:
            raise BindingFault(
                SILENT, "the scope view holds no end declaring a sample type the adapter reads"
            )
        rows = len(targets) * (self.overlap_s + self.poll_s) / period
        if rows > LIMIT / 2:
            raise BindingFault(
                SILENT, f"a poll would read {rows:.0f} samples, over half its limit of {LIMIT}"
            )
        window = self.window_s * (1 + SPREAD * self._draw())
        kpis: dict[Key, Kpi] = {}
        for key, found in targets.items():
            kpi = await self._set(found[0], period, window)
            kpis[key] = Kpi(kpi, self._clock(), self._clock(), quiet)
        await self._retire(kpis)
        return Session(source, period, window, targets, kpis, self._clock(), opened, opened)

    async def records(self, session: Session) -> AsyncIterator[SourceRecord]:
        while True:
            try:
                samples = await self.poll(session)
            except BindingFault as fault:
                session.healthy, session.detail = False, fault.detail
                samples = []
            else:
                session.healthy, session.detail = True, ""
                await self.renew(session)
            if samples:
                data = json.dumps({"samples": samples}, separators=(",", ":")).encode()
                yield SourceRecord(session.decl.name, data, "application/json", None)
            await asyncio.sleep(self.poll_s)

    async def liveness(self, session: Session) -> Liveness:
        if not session.healthy:
            return Liveness(False, session.detail, session.last_event)
        silence = self._quiet(session.period_s)
        recent = session.last_sample if session.last_sample is not None else session.opened
        if self._clock() - recent > silence:
            return Liveness(False, f"no sample within {silence} s", session.last_event)
        return Liveness(True, session.detail, session.last_event)

    async def close(self, session: Session) -> None:
        return None


__all__ = ["KIND", "SAMPLE_TYPES", "Kpi", "MonitoringComponent", "Session", "Target"]
