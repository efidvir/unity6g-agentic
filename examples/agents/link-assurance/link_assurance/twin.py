"""The twin of the reference replay: the SDN controller's device service and the radio links behind it.

It learns each link's configuration from the first state of its near end the recording holds, applies the
configuration rules the Actuator submits, and closes the loop: each recorded sample of the telemetry stream is
reported with the capacity the received level allows with the link's current modulation, and each recorded
poll of the device state with that modulation at both ends and the state the latest received level allows.
The recording holds the received levels of the rain fade as they happened; what the agent changes, the twin
shows in the samples and the states that follow."""

import json
import re
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from u6g.act import Command, ControllerVersion, ObjectState, ProbeResult, QueryResult, SubmitResult

from link_assurance.radio import CAPACITY_MBPS, PROFILES, up

BINDING = "transport/binding/tfs-nbi@2.0.0"
VERSION = "7.0.1"
TX_POWER_DBM = 18
"""The transmit power the radios are configured with; the recording does not report it."""
RESOURCE = re.compile(r"^/interface\[name=<if>\]/(?P<domain>acm|radio)$")
"""The rules of the catalog's control parameters, on the interface of each end of the link."""
PREFIX = "ietf-microwave-types:"
"""The module of the identities of the selected-cm the device state reports."""
NEAR_END = 0


class LinkTwin:
    binding = BINDING

    def __init__(self) -> None:
        self.devices: dict[str, dict[str, Any]] = {}
        self.submissions: list[tuple[str, list[Command]]] = []
        self._applied: set[str] = set()
        self._seen: datetime | None = None

    # The controller

    async def version(self) -> ControllerVersion:
        return ControllerVersion(VERSION)

    async def probe(self) -> ProbeResult:
        return ProbeResult(True, "readOnly")

    async def query(self, targets: Sequence[str]) -> QueryResult:
        states = {t: ObjectState(t, dict(self.devices[t]), self._seen) for t in targets if t in self.devices}
        return QueryResult(states, reflects_device=False)

    async def submit(self, commands: Sequence[Command], idempotency_key: str) -> SubmitResult:
        self.submissions.append((idempotency_key, list(commands)))
        changes: list[tuple[str, str, Any]] = []
        for command in commands:
            if command.target not in self.devices:
                return SubmitResult("rejected", detail=f"no link {command.target}")
            for rule in command.body.get("config_rules", []):
                custom = rule.get("custom", {})
                match = RESOURCE.match(str(custom.get("resource_key", "")))
                value = custom.get("resource_value", {})
                if rule.get("action") != "CONFIGACTION_SET" or match is None or not isinstance(value, dict):
                    return SubmitResult("rejected", detail=f"no such resource on {command.target}")
                if match["domain"] == "acm":
                    profile = value.get("min_modulation")
                    fixed = value.get("adaptive_enabled") is False and value.get("max_modulation") == profile
                    if not fixed or profile not in PROFILES:
                        return SubmitResult("rejected", detail=f"no fixed profile {profile}")
                    changes.append((command.target, "modulation-profile", profile))
                else:
                    changes.append((command.target, "tx-power", value.get("tx_power_dbm")))
        if idempotency_key not in self._applied:
            self._applied.add(idempotency_key)
            for link, attribute, value in changes:
                self.devices[link][attribute] = value
        return SubmitResult("acknowledged", controller_ref=f"tfs-{len(self.submissions)}")

    # The closed loop

    def observe(self, source: str, data: bytes, at: datetime) -> bytes:
        record = json.loads(data)
        self._seen = at
        if source == "sdn-device-state":
            states = record.get("states", [])
            for state in states:
                link = str(state.get("object"))
                if state.get("end") == NEAR_END and link not in self.devices:
                    recorded = state.get("operStatus")
                    self.devices[link] = {
                        "modulation-profile": str(state["selectedCm"]).removeprefix(PREFIX),
                        "tx-power": TX_POWER_DBM,
                        "link-state": recorded if recorded in ("up", "down") else "up",
                    }
            for state in states:
                device = self.devices.get(str(state.get("object")))
                if device is not None:
                    state["selectedCm"] = PREFIX + device["modulation-profile"]
                    state["operStatus"] = device["link-state"]
        elif source == "sdn-telemetry":
            for sample in record.get("samples", []):
                device = self.devices.get(str(sample.get("link")))
                if device is None or "rsl" not in sample:
                    continue
                profile = device["modulation-profile"]
                carrying = up(float(sample["rsl"]), profile)
                device["link-state"] = "up" if carrying else "down"
                sample["capacity"] = CAPACITY_MBPS[profile] if carrying else 0.0
        return json.dumps(record, separators=(",", ":")).encode()


__all__ = ["LinkTwin"]
