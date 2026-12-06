"""A stand-in of TeraFlowSDN's tfs-api for the tests of the controller path (item 0.7).

It answers the resources the TeraFlowSDN adapter uses as the northbound interface of v7.0.0 answers them
(src/nbi/service/tfs_api/Resources.py at efidvir/teraflowsdn f4748dd):

- GET /tfs-api/context_ids, /tfs-api/context/<context>/topology/<topology>, /tfs-api/device_ids,
  /tfs-api/link_ids, /tfs-api/link/<link> and /tfs-api/device/<device>: the context's objects as
  grpc_message_to_json renders them; an identifier is a UUID or a name, resolved as the context resolves it
  (uuid5 in TeraFlowSDN's namespace); an unknown object answers 500, as the gRPC error does through the NBI
- POST /tfs-api/devices and /tfs-api/links, DELETE /tfs-api/link/<link> and /tfs-api/device/<device>: the
  objects of the lab checks, an emulated device with the endpoints of its _connect/settings rule and their KPI
  sample types. The context stores a device or a link in the context and topology admin alone, so without
  them both POSTs answer 500 (the foreign key of topology_device and topology_link). AddDevice of a device
  that exists sets it again as it is and answers 200; SetLink of a link that exists is an upsert. A device can
  be made to refuse its removal (500)
- PUT /tfs-api/device/<device>: 400 where the body's device_uuid differs from the path's, 500 where the body
  is no Device (Device(**json) fails: an unknown field, a resource_value that is no string) or the device is
  unknown; otherwise ConfigureDevice: the driver applies each rule set, then each rule's fields are merged
  into the context's rule of its key (update_config_rule_custom), and the answer is the DeviceId

The radios behind the driver keep what the driver applied, apart from the context, for the readings of the
Monitoring System. A device can be made to fail in its driver (500), as OperationFailedException does."""

import json
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from u6g_adapters_sources.tfs import SAMPLE_TYPES

SAMPLE_TYPE_NAMES = {number: name for name, number in SAMPLE_TYPES.items()}

NAMESPACE_TFS = uuid.UUID("200e3a1f-2223-534f-a100-758e29c37f40")
CONTEXT = "admin"
DEVICE_FIELDS = frozenset(
    {
        "device_id",
        "name",
        "device_type",
        "device_config",
        "device_operational_status",
        "device_drivers",
        "device_endpoints",
        "components",
        "controller_id",
    }
)
ACTIONS = frozenset({"CONFIGACTION_UNDEFINED", "CONFIGACTION_SET", "CONFIGACTION_DELETE"})


def tfs_uuid(text: str, prefix: str | None = None) -> str:
    """get_uuid_from_string of the context: a UUID as it is, a name as uuid5 in TeraFlowSDN's namespace."""
    try:
        return str(uuid.UUID(text))
    except ValueError:
        name = f"{prefix}/{text}" if prefix is not None else text
        return str(uuid.uuid5(NAMESPACE_TFS, name))


def _error(status: int, message: str = "Internal Server Error") -> JSONResponse:
    return JSONResponse({"message": message}, status)


class Standin:
    def __init__(self, *, admin: bool = True) -> None:
        self.admin = admin
        """Whether the context and topology admin exist."""
        self.devices: dict[str, dict[str, Any]] = {}
        self.links: dict[str, dict[str, Any]] = {}
        self.radios: dict[str, dict[str, dict[str, Any]]] = {}
        """For each device, what its driver applied, by the resource key of each rule."""
        self.configured: list[tuple[str, list[tuple[str, str]], str | None]] = []
        """Every ConfigureDevice that reached the device service: the device, its rules, the idempotency
        key."""
        self.failing: set[str] = set()
        self.undeletable: set[str] = set()
        """Devices whose removal answers 500."""
        self.listeners: list[Callable[[str, str], None]] = []
        """Called with each request's method and path as it arrives."""
        self.topology = {
            "context_id": {"context_uuid": {"uuid": tfs_uuid(CONTEXT)}},
            "topology_uuid": {"uuid": tfs_uuid(CONTEXT)},
        }

        def heard(
            handler: Callable[[Request], Awaitable[Response]],
        ) -> Callable[[Request], Awaitable[Response]]:
            async def endpoint(request: Request) -> Response:
                for listener in self.listeners:
                    listener(request.method, request.url.path)
                return await handler(request)

            return endpoint

        self.app = Starlette(
            routes=[
                Route(path, heard(handler), methods=methods)
                for path, handler, methods in (
                    ("/tfs-api/context_ids", self.context_ids, ["GET"]),
                    ("/tfs-api/context/{context}/topology/{topology}", self.topology_of, ["GET"]),
                    ("/tfs-api/device_ids", self.device_ids, ["GET"]),
                    ("/tfs-api/link_ids", self.link_ids, ["GET"]),
                    ("/tfs-api/devices", self.add_devices, ["POST"]),
                    ("/tfs-api/links", self.add_links, ["POST"]),
                    ("/tfs-api/link/{link:path}", self.link, ["GET", "DELETE"]),
                    ("/tfs-api/device/{device:path}", self.device, ["GET", "PUT", "DELETE"]),
                )
            ]
        )

    # The context

    def add_device(
        self,
        name: str,
        endpoints: Sequence[str],
        rules: Mapping[str, Mapping[str, Any]],
        sample_types: Sequence[str | int] = (),
    ) -> str:
        """An emulated radio with its endpoints, each declaring the KPI sample types given, and its rules. The
        context renders a sample type by its name, here by its number where the stand-in knows no name."""
        device = tfs_uuid(name)
        device_id = {"device_uuid": {"uuid": device}}
        self.devices[device] = {
            "device_id": device_id,
            "name": name,
            "device_type": "emu-microwave-radio-system",
            "device_config": {
                "config_rules": [
                    {
                        "action": "CONFIGACTION_SET",
                        "custom": {
                            "resource_key": key,
                            "resource_value": json.dumps(dict(value), sort_keys=True),
                        },
                    }
                    for key, value in rules.items()
                ]
            },
            "device_operational_status": "DEVICEOPERATIONALSTATUS_ENABLED",
            "device_drivers": ["DEVICEDRIVER_UNDEFINED"],
            "device_endpoints": [
                {
                    "endpoint_id": {
                        "topology_id": self.topology,
                        "device_id": device_id,
                        "endpoint_uuid": {"uuid": tfs_uuid(endpoint, prefix=device)},
                    },
                    "name": endpoint,
                    "endpoint_type": "radio",
                    "kpi_sample_types": [
                        SAMPLE_TYPE_NAMES.get(t, t) if isinstance(t, int) else t for t in sample_types
                    ],
                    "endpoint_location": {},
                    "capabilities": {},
                }
                for endpoint in endpoints
            ],
            "components": [],
            "controller_id": {"device_uuid": {"uuid": ""}},
        }
        self.radios[device] = {key: dict(value) for key, value in rules.items()}
        return device

    def add_link(self, name: str, ends: Sequence[tuple[str, str]]) -> str:
        link = tfs_uuid(name)
        endpoint_ids = []
        for device_name, endpoint in ends:
            device = tfs_uuid(device_name)
            endpoint_ids.append(
                {
                    "topology_id": self.topology,
                    "device_id": {"device_uuid": {"uuid": device}},
                    "endpoint_uuid": {"uuid": tfs_uuid(endpoint, prefix=device)},
                }
            )
        self.links[link] = {
            "link_id": {"link_uuid": {"uuid": link}},
            "name": name,
            "link_endpoint_ids": endpoint_ids,
            "attributes": {"total_capacity_gbps": 0.0, "used_capacity_gbps": 0.0},
            "link_type": "LINKTYPE_RADIO",
        }
        return link

    def rule(self, device_name: str, key: str) -> dict[str, Any] | None:
        """The context's value of a device's rule."""
        for rule in self.devices[tfs_uuid(device_name)]["device_config"]["config_rules"]:
            if rule["custom"]["resource_key"] == key:
                found: dict[str, Any] = json.loads(rule["custom"]["resource_value"])
                return found
        return None

    def radio(self, device_name: str, key: str) -> dict[str, Any] | None:
        """What the device's driver applied for a rule."""
        return self.radios[tfs_uuid(device_name)].get(key)

    # The resources

    async def context_ids(self, request: Request) -> Response:
        listed = [{"context_uuid": {"uuid": tfs_uuid(CONTEXT)}}] if self.admin else []
        return JSONResponse({"context_ids": listed})

    async def topology_of(self, request: Request) -> Response:
        names = (request.path_params["context"], request.path_params["topology"])
        if not self.admin or tuple(tfs_uuid(n) for n in names) != (tfs_uuid(CONTEXT),) * 2:
            return _error(500)
        return JSONResponse({"topology_id": self.topology, "name": CONTEXT, "device_ids": [], "link_ids": []})

    async def device_ids(self, request: Request) -> Response:
        return JSONResponse({"device_ids": [{"device_uuid": {"uuid": d}} for d in self.devices]})

    async def link_ids(self, request: Request) -> Response:
        return JSONResponse({"link_ids": [{"link_uuid": {"uuid": link}} for link in self.links]})

    async def add_devices(self, request: Request) -> Response:
        """AddDevice of each device, the emulated driver's endpoints and their KPI sample types from its
        _connect/settings rule."""
        body = await request.json()
        if not self.admin:
            return _error(500)
        added = []
        for device in body.get("devices", body) if isinstance(body, dict) else body:
            name = device["device_id"]["device_uuid"]["uuid"]
            if tfs_uuid(name) in self.devices:
                added.append({"device_uuid": {"uuid": tfs_uuid(name)}})
                continue
            endpoints: list[str] = []
            types: list[int] = []
            for rule in device.get("device_config", {}).get("config_rules", []):
                custom = rule.get("custom", {})
                if custom.get("resource_key") == "_connect/settings":
                    value = custom["resource_value"]
                    settings = json.loads(value) if isinstance(value, str) else value
                    endpoints = [str(e["uuid"]) for e in settings.get("endpoints", [])]
                    declared = (e.get("sample_types", []) for e in settings.get("endpoints", []))
                    types = sorted({int(n) for each in declared for n in each})
            added.append({"device_uuid": {"uuid": self.add_device(name, endpoints, {}, types)}})
        return JSONResponse(added)

    async def add_links(self, request: Request) -> Response:
        body = await request.json()
        if not self.admin:
            return _error(500)
        added = []
        for link in body.get("links", body) if isinstance(body, dict) else body:
            ends = [
                (end["device_id"]["device_uuid"]["uuid"], end["endpoint_uuid"]["uuid"])
                for end in link["link_endpoint_ids"]
            ]
            added.append({"link_uuid": {"uuid": self.add_link(link["link_id"]["link_uuid"]["uuid"], ends)}})
        return JSONResponse(added)

    async def link(self, request: Request) -> Response:
        name = tfs_uuid(request.path_params["link"])
        if request.method == "DELETE":
            return _error(500) if self.links.pop(name, None) is None else JSONResponse({})
        found = self.links.get(name)
        return _error(500) if found is None else JSONResponse(found)

    async def device(self, request: Request) -> Response:
        name = request.path_params["device"]
        if request.method == "DELETE":
            if tfs_uuid(name) in self.undeletable:
                return _error(500)
            if any(tfs_uuid(name) in json.dumps(link) for link in self.links.values()):
                return _error(500)  # the link's endpoint holds the device (RESTRICT)
            return _error(500) if self.devices.pop(tfs_uuid(name), None) is None else JSONResponse({})
        if request.method == "GET":
            found = self.devices.get(tfs_uuid(name))
            return _error(500) if found is None else JSONResponse(found)
        try:
            body = await request.json()
            if name != body["device_id"]["device_uuid"]["uuid"]:
                return _error(400, "Mismatching device_uuid")
        except (ValueError, KeyError, TypeError):
            return _error(500)
        rules = self._rules(body)
        device = tfs_uuid(name)
        if rules is None or device not in self.devices or device in self.failing:
            return _error(500)
        values = [(key, json.loads(text)) for key, text in rules]
        if not all(isinstance(value, dict) for _, value in values):
            return _error(500)
        self.configured.append((device, rules, request.headers.get("idempotency-key")))
        for key, value in values:
            self.radios[device].setdefault(key, {}).update(value)
            self._merge(device, key, value)
        return JSONResponse({"device_uuid": {"uuid": device}})

    @staticmethod
    def _rules(body: Any) -> list[tuple[str, str]] | None:
        """The rules of a Device's JSON to set; None where Device(**json) fails."""
        if not isinstance(body, dict) or not set(body) <= DEVICE_FIELDS:
            return None
        config = body.get("device_config", {})
        if not isinstance(config, dict) or not set(config) <= {"config_rules"}:
            return None
        found = []
        for rule in config.get("config_rules", []):
            if not isinstance(rule, dict) or rule.get("action", "CONFIGACTION_UNDEFINED") not in ACTIONS:
                return None
            custom = rule.get("custom")
            if not isinstance(custom, dict) or not set(custom) <= {"resource_key", "resource_value"}:
                return None
            key, value = custom.get("resource_key", ""), custom.get("resource_value", "")
            if not isinstance(key, str) or not isinstance(value, str):
                return None
            if rule.get("action") == "CONFIGACTION_SET":
                found.append((key, value))
        return found

    def _merge(self, device: str, key: str, value: Mapping[str, Any]) -> None:
        rules = self.devices[device]["device_config"]["config_rules"]
        for rule in rules:
            if rule["custom"]["resource_key"] == key:
                merged = json.loads(rule["custom"]["resource_value"])
                break
        else:
            rule = {"action": "CONFIGACTION_SET", "custom": {"resource_key": key, "resource_value": "{}"}}
            rules.append(rule)
            merged = {}
        merged.update(value)
        rule["action"] = "CONFIGACTION_SET"
        rule["custom"]["resource_value"] = json.dumps(merged, sort_keys=True)


__all__ = ["NAMESPACE_TFS", "Standin", "tfs_uuid"]
