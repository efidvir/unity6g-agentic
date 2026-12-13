"""A stand-in of TeraFlowSDN's device service for the tests of the device state's source adapter
(u6g_adapters_sources.tfs.devices): GetInitialConfig as the device service answers it for the fork's Ceragon
driver (efidvir/teraflowsdn at dac7446).

- A device the context does not hold answers NOT_FOUND (NotFoundException); a device whose driver cannot read
  it answers INTERNAL, as safe_and_metered_rpc_method answers any other exception.
- The rules are compose_initial_config's: /device/hardware_info, /device/capabilities, one rule a sector
  and the RFC 8561 view /microwave-radio-link, each a JSON object with its keys sorted, as
  update_config_rule_custom writes it, with the action SET. In the view each carrier is an interface named
  after its endpoint, with its oper-status and, where the radio reports a modulation, its radio performance's
  selected-cm, an identity of ietf-microwave-types as RFC 7951 writes it (compose_rfc8561_view).
- Each call reads the radios as they are at the call. A device's view can be replaced by a text of the test's
  own, or left out. Served by grpc.aio on a local port."""

import asyncio
import json
from collections import Counter
from dataclasses import dataclass
from typing import Any

import grpc
import grpc.aio
from u6g_adapters_sources.tfs import device_pb2 as pb
from u6g_adapters_sources.tfs import device_pb2_grpc as pb_grpc

VIEW = "/microwave-radio-link"
PREFIX = "ietf-microwave-types:"


@dataclass
class Carrier:
    """A radio carrier as the driver reads it: its oper-status and the modulation in use, None where the radio
    reports none."""

    status: str = "up"
    modulation: str | None = "qam-256"

    def interface(self, name: str) -> dict[str, Any]:
        entry: dict[str, Any] = {
            "name": name,
            "type": "iana-if-type:microwaveCarrierTermination",
            "oper-status": self.status,
            "ietf-microwave-radio-link:tx-enabled": True,
            "ietf-microwave-radio-link:polarization": "not-specified",
        }
        if self.modulation is not None:
            entry["ietf-microwave-radio-link:radio-performance"] = {
                "actual-received-level": -41.5,
                "selected-cm": PREFIX + self.modulation,
            }
        return entry


class DeviceService(pb_grpc.DeviceServiceServicer):
    def __init__(self) -> None:
        self.radios: dict[str, dict[str, Carrier]] = {}
        """For each device, by its UUID, its carriers by the names of their endpoints."""
        self.views: dict[str, str | None] = {}
        """A view's text of the test's own for a device, or None for a device without the view."""
        self.failing: set[str] = set()
        """Devices whose driver cannot read them."""
        self.calls: Counter[str] = Counter()
        self.gate: asyncio.Event | None = None
        """Where set, each call waits for it, so a test sees calls in flight together."""
        self.in_flight = 0
        self.most_in_flight = 0

    def add(self, device: str, carriers: dict[str, Carrier]) -> None:
        self.radios[device] = carriers

    def rules(self, device: str) -> list[tuple[str, str]]:
        carriers = self.radios[device]
        found: list[tuple[str, dict[str, Any]]] = [
            ("/device/hardware_info", {"model": "IP-20C", "vendor": "Ceragon"}),
            ("/device/capabilities", {"model": "IP-20C", "catalog_match": "IP-20C"}),
        ]
        found += [(f"/radio/sector[{i}]", {"index": i}) for i in range(1, len(carriers) + 1)]
        texts = [(key, json.dumps(value, sort_keys=True)) for key, value in found]
        view = {"ietf-interfaces:interfaces": {"interface": [c.interface(n) for n, c in carriers.items()]}}
        text = self.views.get(device, json.dumps(view, sort_keys=True))
        return texts if text is None else [*texts, (VIEW, text)]

    async def GetInitialConfig(self, request: pb.DeviceId, context: Any) -> pb.DeviceConfig:
        device = request.device_uuid.uuid
        self.calls[device] += 1
        self.in_flight += 1
        self.most_in_flight = max(self.most_in_flight, self.in_flight)
        try:
            if self.gate is not None:
                await self.gate.wait()
        finally:
            self.in_flight -= 1
        if device not in self.radios:
            await context.abort(grpc.StatusCode.NOT_FOUND, f"Device({device}) not found")
        if device in self.failing:
            await context.abort(grpc.StatusCode.INTERNAL, "Unable to read Ceragon device state")
        config = pb.DeviceConfig()
        for key, value in self.rules(device):
            rule = config.config_rules.add()
            rule.action = pb.CONFIGACTION_SET
            rule.custom.resource_key = key
            rule.custom.resource_value = value
        return config


async def serve(service: DeviceService) -> tuple[grpc.aio.Server, str]:
    server = grpc.aio.server()
    pb_grpc.add_DeviceServiceServicer_to_server(service, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    return server, f"127.0.0.1:{port}"


__all__ = ["PREFIX", "VIEW", "Carrier", "DeviceService", "serve"]
