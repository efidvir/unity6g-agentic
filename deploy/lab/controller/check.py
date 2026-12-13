"""The lab check of the controller path (item 0.7): the TeraFlowSDN adapter reads and configures the lab's
TeraFlowSDN through the fault proxy, and each of the five failure behaviours is reproduced through the proxy.

It runs in the cluster, in the image of the fault proxy (the Job of check-job.yaml), against the proxy's two
ports and the northbound interface itself:

    python /opt/u6g/check.py --proxy http://u6g-faultproxy:8080 --admin http://u6g-faultproxy:8081 \\
        --nbi http://nbiservice.u6g-tfs.svc.cluster.local:8080

It waits for the proxy's two ports, which the proxy's NetworkPolicy can refuse to a new pod for a moment. It
adds two emulated radios and the link between them, every name starting with u6g-check-, through the
northbound interface itself, into TeraFlowSDN's context and topology admin, which the site's deployment
creates; where one of the three exists already, the setup fails and the check leaves it as it is. It runs the
checks through the proxy, the link's ends first compared with the check's radios. At its end it clears the
faults and removes what its setup added by their identities, the link first, through the northbound
interface itself, each removal on its own; the teardown passes when the interface's lists hold none of the
three (--keep leaves them). SIGTERM, sent at the Job's deadline and by kubectl delete, ends the checks and
leaves the teardown to run. Each check prints PASS or FAIL with what it found, a summary follows, and the
exit status is 0 where every check passes."""

import argparse
import asyncio
import functools
import json
import signal
import sys
import time
import uuid
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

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
NAMESPACE_TFS = uuid.UUID("200e3a1f-2223-534f-a100-758e29c37f40")
NBI_TIMEOUT_S = 60.0
"""Each request of the setup, the removals and the last look, straight to the northbound interface."""
LATE_S = 600
"""How late TeraFlowSDN can still add a radio after a request that went without an answer: its clients retry
an unavailable component 15 times, at least 5 s apart."""


def tfs_uuid(name: str) -> str:
    """The identity TeraFlowSDN's context gives an object of this name (uuid5 in its namespace)."""
    return str(uuid.uuid5(NAMESPACE_TFS, name))


OBJECTS = {
    name: ("link" if name == LINK else "device", tfs_uuid(name)) for name in (LINK, *(r for r, _ in RADIOS))
}
"""The check's objects, the link first: their kind and identity."""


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


async def reachable(address: str, wait_s: float) -> None:
    """Returns once a TCP connection to the address's host and port opens; raises the last refusal when the
    wait ends."""
    parts = urlsplit(address)
    host, port = parts.hostname or "", parts.port or (443 if parts.scheme == "https" else 80)
    ends = time.monotonic() + wait_s
    while True:
        try:
            async with asyncio.timeout(5.0):
                _, writer = await asyncio.open_connection(host, port)
        except OSError:  # TimeoutError among them
            left = ends - time.monotonic()
            if left <= 0:
                raise
            await asyncio.sleep(min(1.0, left))
        else:
            writer.close()
            await writer.wait_closed()
            return


class Signals:
    """SIGTERM cancels the running task, as SIGINT does under asyncio.run, so the Job's deadline and kubectl
    delete end the checks and the teardown runs: process 1 of a container ignores a signal it has no handler
    for. From the teardown on, SIGTERM and SIGINT are noted and the teardown goes to its end; SIGKILL, after
    the pod's grace period, is the one that ends it. SIGINT's earlier handler, asyncio.run's, is restored
    after the teardown."""

    def __init__(self) -> None:
        self.loop = asyncio.get_running_loop()
        task = asyncio.current_task()
        if task is None:
            raise RuntimeError("the signals are handled from within the task they cancel")
        self.loop.add_signal_handler(signal.SIGTERM, task.cancel)
        self.interrupt = signal.getsignal(signal.SIGINT)

    def hold(self) -> None:
        self.interrupt = signal.getsignal(signal.SIGINT)
        for held in (signal.SIGTERM, signal.SIGINT):
            note = functools.partial(print, f"{held.name} during the teardown, which goes on", flush=True)
            self.loop.add_signal_handler(held, note)

    def close(self) -> None:
        self.loop.remove_signal_handler(signal.SIGTERM)
        if self.loop.remove_signal_handler(signal.SIGINT):
            signal.signal(signal.SIGINT, self.interrupt)


class Check:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.results: list[tuple[str, bool]] = []
        self.admin = httpx.AsyncClient(base_url=args.admin, timeout=10)
        self.nbi = httpx.AsyncClient(base_url=args.nbi, timeout=args.nbi_timeout)
        self.adapter = TfsAdapter(args.proxy, timeout_s=args.timeout)
        self.versions = VersionRange.parse(yaml.safe_load(args.binding.read_text())["versions"])
        self.posted = False
        """Whether the setup sent a request that can add an object, answered or not."""
        self.unanswered = False

    def report(self, name: str, passed: bool, detail: str) -> bool:
        self.results.append((name, passed))
        print(f"{'PASS' if passed else 'FAIL'} {name}: {detail}", flush=True)
        return passed

    async def clear(self) -> None:
        """Clears the proxy's faults. A failure is printed, and the run goes on."""
        try:
            answer = await self.admin.delete("/faults")
        except httpx.HTTPError as err:
            print(f"the faults are not cleared: {type(err).__name__}: {err}", flush=True)
            return
        if answer.status_code != 200:
            print(f"the faults are not cleared: {answer.status_code} {answer.text[:200]}", flush=True)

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

    async def step(self, name: str, work: Callable[[], Awaitable[bool]]) -> bool:
        try:
            return await work()
        except Exception as err:  # every failure of a check is reported as the check's
            return self.report(name, False, f"{type(err).__name__}: {err}")
        finally:
            await self.clear()

    async def present(self) -> list[str]:
        """The check's objects the northbound interface lists, the link first; raises where a list cannot be
        read."""
        listed: set[str] = set()
        for kind in ("link", "device"):
            answer = await self.nbi.get(f"/tfs-api/{kind}_ids")
            if answer.status_code != 200:
                raise RuntimeError(f"GET /tfs-api/{kind}_ids answered {answer.status_code}")
            listed |= {item[f"{kind}_uuid"]["uuid"] for item in answer.json()[f"{kind}_ids"]}
        return [name for name, (_, identity) in OBJECTS.items() if identity in listed]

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
        found = await self.present()
        if found:
            return self.report("setup", False, f"found before the setup, left as they are: {found}")
        topology = await self.nbi.get("/tfs-api/context/admin/topology/admin")
        if topology.status_code != 200:
            detail = (
                f"the topology admin of the context admin answered {topology.status_code}: TeraFlowSDN "
                "stores a device or a link in them alone, and the site's deployment creates them"
            )
            return self.report("setup", False, detail)
        answers = []
        for path, body in (
            ("/tfs-api/devices", {"devices": [emulated(*r) for r in RADIOS]}),
            ("/tfs-api/links", {"links": [link()]}),
        ):
            self.posted = True
            self.unanswered = True  # until its answer comes: a POST cut short may still reach TeraFlowSDN
            try:
                answer = await self.nbi.post(path, json=body)
            except httpx.HTTPError as err:
                return self.report("setup", False, f"POST {path}: {type(err).__name__}: {err}")
            self.unanswered = False
            answers.append(answer)
            if answer.status_code != 200:
                break
        detail = ", ".join(f"{a.request.url.path} {a.status_code} {a.text[:200].strip()}" for a in answers)
        return self.report("setup", [a.status_code for a in answers] == [200, 200], detail)

    async def read(self) -> bool:
        ends = await self.adapter.ends(LINK)
        found = [(e.device, e.interface) for e in ends]
        expected = [(tfs_uuid(name), endpoint) for name, endpoint in RADIOS]
        return self.report("read", found == expected, f"ends {found}, the check's radios {expected}")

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

    async def teardown(self) -> bool:
        """Removes the check's objects by their identities, the link first, each removal on its own, then
        reads the interface's lists: passes when none of them is left."""
        if self.unanswered:
            print(
                "a POST of the setup went without an answer: TeraFlowSDN can still add a radio up to "
                f"{LATE_S} s later; GET /tfs-api/device_ids and /tfs-api/link_ids show it",
                flush=True,
            )
        answers: dict[str, int | str] = {}
        for name, (kind, identity) in OBJECTS.items():
            try:
                answers[name] = (await self.nbi.delete(f"/tfs-api/{kind}/{identity}")).status_code
            except httpx.HTTPError as err:
                answers[name] = type(err).__name__
        try:
            left = await self.present()
        except Exception as err:  # a list that cannot be read leaves the outcome open
            return self.report(
                "teardown", False, f"removals {answers}, the lists: {type(err).__name__}: {err}"
            )
        return self.report("teardown", not left, f"removals {answers}, left {left}")

    async def run(self) -> int:
        signals = Signals()
        try:
            try:
                for address in (self.args.proxy, self.args.admin):
                    await reachable(address, self.args.connect)
                await self.clear()
                for name, work in (
                    ("reachable", self.reachable),
                    ("version", self.version),
                    ("an unknown link", self.unknown_link),
                ):
                    await self.step(name, work)
                if await self.step("setup", self.setup) and await self.step("read", self.read):
                    for name, work in (
                        ("configure", self.configure),
                        ("reject", self.reject),
                        ("restore", self.restore),
                        ("timeout", self.timeout),
                        ("silence", self.silence),
                        ("version change", self.version_change),
                        ("acknowledgement without effect", self.ack_without_effect),
                    ):
                        await self.step(name, work)
            except asyncio.CancelledError:
                task = asyncio.current_task()
                if task is not None:
                    task.uncancel()
                self.report("the run", False, "stopped by a signal before its end; the teardown runs")
            except OSError as err:  # a port the wait did not see open
                self.report("the run", False, f"the proxy's ports: {type(err).__name__}: {err}")
        finally:
            signals.hold()
            await self.clear()
            if self.posted and not self.args.keep:
                await self.step("teardown", self.teardown)
            await self.adapter.close()
            await self.nbi.aclose()
            await self.admin.aclose()
            signals.close()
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
    parser.add_argument(
        "--nbi",
        required=True,
        help="the northbound interface itself, http://host:port, for setup and teardown",
    )
    parser.add_argument("--timeout", type=float, default=5.0, help="the adapter's timeout of each request, s")
    parser.add_argument(
        "--nbi-timeout",
        type=float,
        default=NBI_TIMEOUT_S,
        help="the timeout of each request straight to the northbound interface, s",
    )
    parser.add_argument(
        "--connect", type=float, default=30.0, help="how long the proxy's ports are awaited, s"
    )
    parser.add_argument(
        "--binding", type=Path, default=BINDING_ENTRY, help="the catalog's entry of the binding"
    )
    parser.add_argument("--keep", action="store_true", help="leave the emulated radios and their link")
    args = parser.parse_args(argv)

    async def check() -> int:
        return await Check(args).run()  # its clients and its signal handler on the loop that runs it

    return asyncio.run(check())


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
