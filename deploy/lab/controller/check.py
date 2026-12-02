"""The lab check of the controller path (item 0.7): the TeraFlowSDN adapter reads and configures the lab's
TeraFlowSDN through the fault proxy, and each of the five failure behaviours is reproduced through the proxy.

It runs in the cluster, in the image of the fault proxy (the Job of check-job.yaml), against the proxy's two
ports:

    python /opt/u6g/check.py --proxy http://u6g-faultproxy:8080 --admin http://u6g-faultproxy:8081

It adds two emulated radios and the link between them, every name starting with u6g-check-, runs the checks,
then clears the faults and removes the three objects whatever the outcome (--keep leaves the objects). Each
check prints PASS or FAIL with what it found, and the exit status is 0 where every check passes."""

import argparse
import asyncio
import json
import sys
import uuid
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import httpx
import yaml
from u6g.act import BindingFault, Command, VersionRange
from u6g_adapters_southbound.tfs import DEVICE_CONFIG_SET, TfsAdapter

PREFIX = "u6g-check-"
RADIOS = ((f"{PREFIX}radio-a", "rf1"), (f"{PREFIX}radio-b", "rf2"))
LINK = f"{PREFIX}link"
ACM = "/interface[name=<if>]/acm"
BINDING_ENTRY = Path("/etc/u6g/catalog/transport/binding/tfs-nbi/2.0.0.yaml")
SET = "CONFIGACTION_SET"


def emulated(name: str, endpoint: str) -> dict[str, Any]:
    """An emulated radio of the device service, with one endpoint: TeraFlowSDN's own emulated driver."""
    settings = {"endpoints": [{"uuid": endpoint, "type": "radio", "sample_types": []}]}
    rules = [("_connect/address", "127.0.0.1"), ("_connect/port", "0"), ("_connect/settings", settings)]
    return {
        "device_id": {"device_uuid": {"uuid": name}},
        "name": name,
        "device_type": "emu-microwave-radio-system",
        "device_operational_status": "DEVICEOPERATIONALSTATUS_DISABLED",
        "device_drivers": ["DEVICEDRIVER_UNDEFINED"],
        "device_config": {
            "config_rules": [
                {"action": SET, "custom": {"resource_key": k, "resource_value": v}} for k, v in rules
            ]
        },
        "device_endpoints": [],
    }


def link() -> dict[str, Any]:
    return {
        "link_id": {"link_uuid": {"uuid": LINK}},
        "name": LINK,
        "link_endpoint_ids": [
            {"device_id": {"device_uuid": {"uuid": name}}, "endpoint_uuid": {"uuid": endpoint}}
            for name, endpoint in RADIOS
        ],
    }


def profile(value: str) -> Command:
    fields = {"min_modulation": value, "max_modulation": value, "adaptive_enabled": False}
    rule = {"action": SET, "custom": {"resource_key": ACM, "resource_value": fields}}
    return Command(DEVICE_CONFIG_SET, LINK, {"config_rules": [rule]})


class Check:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.results: list[tuple[str, bool]] = []
        self.admin = httpx.AsyncClient(base_url=args.admin, timeout=10)
        self.nbi = httpx.AsyncClient(base_url=args.proxy, timeout=60)
        self.adapter = TfsAdapter(args.proxy, timeout_s=args.timeout)
        self.versions = VersionRange.parse(yaml.safe_load(args.binding.read_text())["versions"])

    def report(self, name: str, passed: bool, detail: str) -> bool:
        self.results.append((name, passed))
        print(f"{'PASS' if passed else 'FAIL'} {name}: {detail}", flush=True)
        return passed

    async def arm(self, **fault: Any) -> None:
        answer = await self.admin.post("/faults", json=fault)
        if answer.status_code != 201:
            raise RuntimeError(f"the proxy did not arm {fault}: {answer.status_code} {answer.text}")

    async def profile_now(self) -> Any:
        state = await self.adapter.query([LINK])
        return state.states[LINK].attributes.get("modulation-profile")

    async def submit(self, value: str) -> tuple[str, str]:
        key = f"{PREFIX}{uuid.uuid4().hex[:12]}"
        try:
            result = await self.adapter.submit([profile(value)], key)
        except BindingFault as fault:
            return f"fault {fault.reason}", fault.detail
        return result.kind, result.detail or result.controller_ref

    async def last_entry(self, method: str) -> dict[str, Any]:
        entries = (await self.admin.get("/log")).json()["entries"]
        found = [e for e in entries if e["method"] == method and e["fault"]]
        return found[-1] if found else {}

    async def step(self, name: str, work: Callable[[], Awaitable[bool]]) -> None:
        try:
            await work()
        except Exception as err:  # every failure of a check is reported as the check's
            self.report(name, False, f"{type(err).__name__}: {err}")
        finally:
            await self.admin.delete("/faults")

    # The checks

    async def reachable(self) -> bool:
        health = await self.admin.get("/healthz")
        probe = await self.adapter.probe()
        detail = f"administration port {health.status_code}, probe {probe.reachable}, {probe.rollback_route}"
        return self.report("reachable", health.status_code == 200 and probe.reachable, detail)

    async def version(self) -> bool:
        found = await self.adapter.version()
        accepted = self.versions.accepts(found.version) and found.detail.startswith("build ")
        return self.report("version", accepted, f"{found.version}, {found.detail}, accepted: {self.versions}")

    async def unknown_link(self) -> bool:
        try:
            await self.adapter.query([f"{PREFIX}absent"])
        except BindingFault as fault:
            return self.report("an unknown link", fault.reason == "ACT-REJECTED", fault.detail)
        return self.report("an unknown link", False, "the controller answered a link that does not exist")

    async def setup(self) -> bool:
        devices = await self.nbi.post("/tfs-api/devices", json={"devices": [emulated(*r) for r in RADIOS]})
        links = await self.nbi.post("/tfs-api/links", json={"links": [link()]})
        detail = (
            f"devices {devices.status_code} {devices.text[:200]}, link {links.status_code} {links.text[:200]}"
        )
        return self.report("setup", devices.status_code == 200 and links.status_code == 200, detail)

    async def read(self) -> bool:
        ends = await self.adapter.ends(LINK)
        found = [(e.device, e.interface) for e in ends]
        return self.report("read", [i for _, i in found] == [e for _, e in RADIOS], f"ends {found}")

    async def configure(self) -> bool:
        passed = True
        for value in ("qam-256", "qam-64"):
            kind, detail = await self.submit(value)
            now = await self.profile_now()
            ok = kind == "acknowledged" and now == value
            passed &= self.report(f"configure {value}", ok, f"{kind} ({detail}), profile {now}")
        return passed

    async def reject(self) -> bool:
        message = "refused by the lab check"
        await self.arm(
            behavior="reject", methods=["PUT"], path="/tfs-api/device/*", count=1, status=409, message=message
        )
        kind, detail = await self.submit("qam-16")
        now, entry = await self.profile_now(), await self.last_entry("PUT")
        passed = kind == "rejected" and now == "qam-64" and entry.get("forwarded") is False
        return self.report("reject", passed, f"{kind} ({detail}), profile {now}, log {entry}")

    async def restore(self) -> bool:
        second = (await self.adapter.ends(LINK))[1].device
        await self.arm(
            behavior="reject",
            methods=["PUT"],
            path=f"/tfs-api/device/{second}",
            count=1,
            status=409,
            message="no",
        )
        kind, detail = await self.submit("qam-16")
        now = await self.profile_now()
        passed = kind == "rejected" and "restored" in detail and now == "qam-64"
        return self.report(
            "reject at the second end, the first restored", passed, f"{kind} ({detail}), profile {now}"
        )

    async def timeout(self) -> bool:
        await self.arm(
            behavior="timeout",
            methods=["PUT"],
            path="/tfs-api/device/*",
            count=1,
            delaySeconds=1,
            forward=False,
        )
        kind, detail = await self.submit("qam-16")
        now = await self.profile_now()
        passed = kind == "timeout" and now == "qam-64"
        self.report("timeout without forwarding", passed, f"{kind} ({detail}), profile {now}")
        second = (await self.adapter.ends(LINK))[1].device
        where = f"/tfs-api/device/{second}"
        await self.arm(behavior="timeout", methods=["PUT"], path=where, count=1, delaySeconds=1, forward=True)
        kind, detail = await self.submit("qam-16")
        now = await self.profile_now()
        forwarded = kind == "timeout" and now == "qam-16"
        self.report(
            "timeout after forwarding, at the second end", forwarded, f"{kind} ({detail}), profile {now}"
        )
        back, _ = await self.submit("qam-64")
        return passed and forwarded and back == "acknowledged"

    async def silence(self) -> bool:
        await self.arm(
            behavior="silence",
            methods=["PUT"],
            path="/tfs-api/device/*",
            count=1,
            holdSeconds=120,
            forward=False,
        )
        kind, detail = await self.submit("qam-16")
        now, entry = await self.profile_now(), await self.last_entry("PUT")
        passed = kind == "timeout" and now == "qam-64" and entry.get("answered") is None
        return self.report("silence", passed, f"{kind} ({detail}), profile {now}, log {entry}")

    async def version_change(self) -> bool:
        await self.arm(behavior="versionChange", count=1, version="8.0.0")
        changed = await self.adapter.version()
        again = await self.adapter.version()
        passed = not self.versions.accepts(changed.version) and self.versions.accepts(again.version)
        return self.report("version change", passed, f"{changed.version}, then {again.version}")

    async def ack_without_effect(self) -> bool:
        await self.arm(behavior="ackWithoutEffect", methods=["PUT"], path="/tfs-api/device/*", count=2)
        kind, detail = await self.submit("qam-16")
        now = await self.profile_now()
        passed = kind == "acknowledged" and now == "qam-64"
        return self.report("acknowledgement without effect", passed, f"{kind} ({detail}), profile {now}")

    async def teardown(self) -> None:
        answers = [await self.nbi.delete(f"/tfs-api/link/{LINK}")]
        answers += [await self.nbi.delete(f"/tfs-api/device/{name}") for name, _ in RADIOS]
        print(f"teardown: {[a.status_code for a in answers]}", flush=True)

    async def run(self) -> int:
        try:
            await self.admin.delete("/faults")
            for name, work in (
                ("reachable", self.reachable),
                ("version", self.version),
                ("an unknown link", self.unknown_link),
                ("setup", self.setup),
            ):
                await self.step(name, work)
            if self.results[-1] == ("setup", True):
                for name, work in (
                    ("read", self.read),
                    ("configure", self.configure),
                    ("reject", self.reject),
                    ("restore", self.restore),
                    ("timeout", self.timeout),
                    ("silence", self.silence),
                    ("version change", self.version_change),
                    ("acknowledgement without effect", self.ack_without_effect),
                ):
                    await self.step(name, work)
        finally:
            await self.admin.delete("/faults")
            if not self.args.keep:
                await self.teardown()
            await self.adapter.close()
            await self.nbi.aclose()
            await self.admin.aclose()
        failed = [name for name, passed in self.results if not passed]
        summary = {"checks": len(self.results), "failed": failed}
        print(json.dumps(summary), flush=True)
        return 1 if failed else 0


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--proxy", required=True, help="the proxy's address, http://host:port")
    parser.add_argument("--admin", required=True, help="the administration port's address, http://host:port")
    parser.add_argument("--timeout", type=float, default=5.0, help="the adapter's timeout of each request, s")
    parser.add_argument(
        "--binding", type=Path, default=BINDING_ENTRY, help="the catalog's entry of the binding"
    )
    parser.add_argument("--keep", action="store_true", help="leave the emulated radios and their link")
    return asyncio.run(Check(parser.parse_args(argv)).run())


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
