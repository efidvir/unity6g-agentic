"""The source adapter of the devices' state as TeraFlowSDN's device service reads it from the devices
(the owner's decision of 2026-12-13; catalog transport/source/sdn-device-state@2.0.0).

The northbound interface serves a device's configuration rules from the context, written once at the
device's addition; the device service's GetInitialConfig asks the device's driver, which reads the device
then. The fork's Ceragon driver (efidvir/teraflowsdn at dac7446) gives among its rules the RFC 8561 view,
/microwave-radio-link: each radio carrier as an interface named after its endpoint, with its oper-status (up
while the driver holds an active link on the carrier's sector; on EtherHaul, whose links the driver does not
read, the radio's own, unknown where it reports none) and its radio performance, the coding and modulation in
use among it.

open      For each link of the scope view, its ends, read on the northbound interface
          (GET /tfs-api/link/<link>): each end's device and the name of its endpoint
          (GET /tfs-api/device/<device>), the interface the view names. The source acquires by poll, at its
          interval.
records   At each poll, GetInitialConfig of each device of the session's ends, one call a device, all at once,
          and one record: JSON {"states": [{"object", "end", "device", "endpoint", "interface", "operStatus",
          "selectedCm", "at"}]}, each end with its place in the link, the carrier's oper-status and its
          selected-cm (an identity as RFC 7951 writes it, with its module's prefix) where the view gives them,
          null where it does not, and the poll's time. An end whose device does not answer or gives no view,
          or whose view lacks its carrier, has no state in that record; a poll that reads no state has no
          record.
liveness  Alive while the last poll read a state, the detail naming each end it could not read, with the time
          of the last record. A link whose radio is down may take the management path of its far end with it,
          so one device that does not answer leaves the source alive and its ends without a state.
close     Nothing to release: each poll's calls stand alone.

A failure to open raises BindingFault MS-SOURCE-SILENT with what failed, among it a source of another kind:
the kind's version 1.0.0 read the northbound interface's rules, which hold the view of the device's addition,
and names this adapter too."""

import asyncio
import json
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote

import grpc
import grpc.aio
import httpx
from u6g.act.adapter import BindingFault
from u6g.common.v1 import common_pb2
from u6g.ms.source import Credentials, Liveness, SourceDecl, SourceRecord

from u6g_adapters_sources.tfs import device_pb2 as pb
from u6g_adapters_sources.tfs import device_pb2_grpc as pb_grpc
from u6g_adapters_sources.tfs.component import LINKS, SILENT, _credentials, _uuid, iso

KIND = "transport/source/sdn-device-state@2.0.0"
PATTERNS = ("poll",)
VIEW = "/microwave-radio-link"
"""The resource key of the driver's RFC 8561 view."""


@dataclass(frozen=True)
class End:
    """One end of a link of the scope view: its place among the link's ends, 0 for the first the controller
    names, its device and endpoint, and the interface of the view that the endpoint's name names."""

    link: str
    end: int
    device: str
    endpoint: str
    interface: str


@dataclass
class DeviceSession:
    decl: SourceDecl
    period_s: float
    ends: list[End]
    healthy: bool = True
    detail: str = ""
    last_event: datetime | None = None
    devices: list[str] = field(default_factory=list)


class DeviceStateSource:
    """The source adapter of one Monitoring System: the northbound interface for the scope's ends, the device
    service for the devices' state."""

    kind = KIND
    SETTINGS = ("nbi", "device", "timeout_s")
    """The parameters a site sets, from the runtime configuration's settings of the source
    (u6g.runtime.adapters); the others are the tests'."""

    def __init__(
        self,
        nbi: str,
        device: str,
        *,
        timeout_s: float = 10.0,
        nbi_transport: httpx.AsyncBaseTransport | None = None,
        wall: Callable[[], datetime] | None = None,
    ) -> None:
        if not timeout_s > 0:
            raise ValueError("the timeout is a positive number of seconds")
        self.timeout_s = timeout_s
        self._nbi = httpx.AsyncClient(base_url=nbi.rstrip("/"), timeout=timeout_s, transport=nbi_transport)
        self._address = device
        self._wall = wall or (lambda: datetime.now(UTC))
        self._channel: grpc.aio.Channel | None = None
        self._stub: pb_grpc.DeviceServiceAsyncStub | None = None  # a class of the type stubs alone

    async def aclose(self) -> None:
        await self._nbi.aclose()
        if self._channel is not None:
            await self._channel.close()
            self._channel = self._stub = None

    @property
    def _devices(self) -> "pb_grpc.DeviceServiceAsyncStub":  # a class of the type stubs alone
        """The device service's stub, its channel opened on the running loop at its first call."""
        if self._stub is None:
            self._channel = grpc.aio.insecure_channel(self._address)
            self._stub = pb_grpc.DeviceServiceStub(self._channel)
        return self._stub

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

    async def ends(self, scope: common_pb2.ScopeView, creds: Credentials | None = None) -> list[End]:
        """The ends of the scope view's links, each with the name of its endpoint."""
        creds = creds or Credentials()
        found: list[End] = []
        devices: dict[str, dict[str, Any]] = {}
        for link in scope.objects[LINKS].ids if LINKS in scope.objects else []:
            record = await self._get(f"/tfs-api/link/{quote(link, safe='')}", creds)
            for place, end in enumerate(record.get("link_endpoint_ids") or []):
                device, endpoint = _uuid(end, "device_id", "device_uuid"), _uuid(end, "endpoint_uuid")
                if device not in devices:
                    devices[device] = await self._get(f"/tfs-api/device/{device}", creds)
                names = [
                    item.get("name")
                    for item in devices[device].get("device_endpoints") or []
                    if _uuid(item, "endpoint_id", "endpoint_uuid") == endpoint
                ]
                if len(names) != 1 or not isinstance(names[0], str) or not names[0]:
                    raise BindingFault(SILENT, f"the device {device} names no endpoint {endpoint} of {link}")
                found.append(End(link, place, device, endpoint, names[0]))
        return found

    async def open(
        self, source: SourceDecl, scope: common_pb2.ScopeView, creds: Credentials
    ) -> DeviceSession:
        if source.kind != KIND:
            detail = f"the source {source.name} is of the kind {source.kind}, the adapter's {KIND}"
            raise BindingFault(SILENT, detail)
        if source.pattern not in PATTERNS:
            detail = f"the source {source.name} acquires by {source.pattern}, the kind by {PATTERNS}"
            raise BindingFault(SILENT, detail)
        if source.interval_s is None or source.interval_s <= 0:
            raise BindingFault(SILENT, f"the source {source.name} declares no interval to poll at")
        ends = await self.ends(scope, creds)
        if not ends:
            raise BindingFault(SILENT, "the scope view holds no link with ends")
        devices = sorted({e.device for e in ends})
        return DeviceSession(source, source.interval_s, ends, devices=devices)

    async def view(self, device: str) -> dict[str, dict[str, Any]]:
        """The carriers of a device's RFC 8561 view as GetInitialConfig gives it now, by interface name;
        BindingFault where the device service does not answer, or the device gives no view or one that does
        not hold together."""
        request = pb.DeviceId()
        request.device_uuid.uuid = device
        try:
            config = await self._devices.GetInitialConfig(request, timeout=self.timeout_s)
        except grpc.aio.AioRpcError as err:
            detail = f"the device service, for {device}: {err.code().name}: {err.details()}"
            raise BindingFault(SILENT, detail) from err
        texts = [r.custom.resource_value for r in config.config_rules if r.custom.resource_key == VIEW]
        if not texts:
            raise BindingFault(SILENT, f"the device {device} gives no view {VIEW}")
        try:
            data = json.loads(texts[-1])
            interfaces = data["ietf-interfaces:interfaces"]["interface"]
        except (ValueError, KeyError, TypeError) as err:
            raise BindingFault(SILENT, f"the device {device}'s view {VIEW} does not hold together") from err
        if not isinstance(interfaces, list):
            raise BindingFault(SILENT, f"the device {device}'s view {VIEW} lists no interfaces")
        return {str(i["name"]): dict(i) for i in interfaces if isinstance(i, Mapping) and i.get("name")}

    async def states(self, session: DeviceSession) -> tuple[list[dict[str, Any]], datetime, list[str]]:
        """The state of each end of the session read now, the time of the reads, and why each end without a
        state has none: its device did not answer, or its view names no carrier of the end's interface."""
        at = self._wall().astimezone(UTC)
        read = await asyncio.gather(*(self.view(d) for d in session.devices), return_exceptions=True)
        views: dict[str, dict[str, dict[str, Any]]] = {}
        failed: list[str] = []
        for device, found in zip(session.devices, read, strict=True):
            if isinstance(found, BindingFault):
                failed.append(found.detail)
            elif isinstance(found, BaseException):
                raise found
            else:
                views[device] = found
        states = []
        for end in session.ends:
            if end.device not in views:
                continue
            carrier = views[end.device].get(end.interface)
            if carrier is None:
                failed.append(f"the device {end.device}'s view {VIEW} names no carrier {end.interface}")
                continue
            performance = carrier.get("ietf-microwave-radio-link:radio-performance")
            selected = performance.get("selected-cm") if isinstance(performance, Mapping) else None
            status = carrier.get("oper-status")
            states.append(
                {
                    "object": end.link,
                    "end": end.end,
                    "device": end.device,
                    "endpoint": end.endpoint,
                    "interface": end.interface,
                    "operStatus": status if isinstance(status, str) else None,
                    "selectedCm": selected if isinstance(selected, str) else None,
                    "at": iso(at),
                }
            )
        return states, at, failed

    async def poll(self, session: DeviceSession) -> SourceRecord | None:
        """One poll: the session's liveness from it, and its record where it read a state."""
        states, at, failed = await self.states(session)
        session.healthy, session.detail = bool(states), "; ".join(failed)
        if not states:
            return None
        session.last_event = at
        data = json.dumps({"states": states}, separators=(",", ":")).encode()
        return SourceRecord(session.decl.name, data, "application/json", at)

    async def records(self, session: DeviceSession) -> AsyncIterator[SourceRecord]:
        while True:
            record = await self.poll(session)
            if record is not None:
                yield record
            await asyncio.sleep(session.period_s)

    async def liveness(self, session: DeviceSession) -> Liveness:
        return Liveness(session.healthy, session.detail, session.last_event)

    async def close(self, session: DeviceSession) -> None:
        return None
