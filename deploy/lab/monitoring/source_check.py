"""The lab check of the Monitoring System's source of TeraFlowSDN's monitoring component (item 1.4): the KPIs
of two emulated radios reach the source adapter through the monitoring component and QuestDB.

It runs in the cluster, in the image of the fault proxy (the Job of check-job.yaml), against the northbound
interface, the monitoring component and QuestDB's REST port:

    python /opt/u6g/source-check.py --nbi http://nbiservice.u6g-tfs.svc.cluster.local:8080 \\
        --monitoring monitoringservice.u6g-tfs.svc.cluster.local:7070 \\
        --questdb http://questdb-public.u6g-qdb.svc.cluster.local:9000

It waits for the three ports, then adds two emulated radios, each with one endpoint declaring the radio KPIs
RADIO_RX_LEVEL_DBM and RADIO_MSE_DB, and the link between them, every name starting with u6g-check-ms-, into
TeraFlowSDN's context and topology admin, which the site's deployment creates; where one of the three exists
already, the setup fails and the check leaves it as it is. It opens the source adapter on the link, sampled
every second; reads its samples; and opens it a second time, which sets four new KPIs and retires the first
four. TeraFlowSDN's emulated driver samples each radio until the radio goes, whatever the window, one sampling
job for each session's window. At its end the check removes what its setup added by their identities, the link
first, each removal on its own; once both radios are gone, which ends their sampling, it deletes the KPIs of
its label. The teardown passes when the northbound interface lists none of the three objects and the
monitoring component none of the label's KPIs (--keep leaves them). SIGTERM, sent at the Job's deadline and by
kubectl delete, ends the checks and leaves the teardown to run. Each check prints PASS or FAIL with what it
found, a summary follows, and the exit status is 0 where every check passes."""

import argparse
import asyncio
import functools
import json
import signal
import sys
import time
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlsplit

import grpc
import httpx
from u6g.common.v1 import common_pb2
from u6g.ms.source import Credentials, SourceDecl
from u6g_adapters_sources.tfs import KIND, MonitoringComponent, Session
from u6g_adapters_sources.tfs import monitoring_pb2 as pb
from u6g_adapters_sources.tfs import monitoring_pb2_grpc as pb_grpc
from u6g_adapters_sources.tfs.component import COLUMNS

PREFIX = "u6g-check-ms-"
LABEL = "u6g-check-ms"
RADIOS = ((f"{PREFIX}radio-a", "rf1"), (f"{PREFIX}radio-b", "rf2"))
LINK = f"{PREFIX}link"
TYPES = {"KPISAMPLETYPE_RADIO_RX_LEVEL_DBM": 801, "KPISAMPLETYPE_RADIO_MSE_DB": 804}
NOWHERE = "00000000-0000-0000-0000-000000000000"
SET = "CONFIGACTION_SET"
ENOUGH = 3
NAMESPACE_TFS = uuid.UUID("200e3a1f-2223-534f-a100-758e29c37f40")
NBI_TIMEOUT_S = 60.0
"""Each request of the setup, the removals and the last look on the northbound interface: one request adds
both radios, and the host can be slow."""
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
    """An emulated radio of the device service, with one endpoint declaring the check's KPI sample types:
    TeraFlowSDN's own emulated driver, which samples them."""
    settings = {"endpoints": [{"uuid": endpoint, "type": "radio", "sample_types": sorted(TYPES.values())}]}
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


def scope() -> common_pb2.ScopeView:
    view = common_pb2.ScopeView(version=1)
    view.objects["mw-link"].ids.append(LINK)
    return view


async def reachable(host: str, port: int, wait_s: float) -> None:
    """Returns once a TCP connection to the host's port opens; raises the last refusal when the wait ends."""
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


def address(url: str) -> tuple[str, int]:
    parts = urlsplit(url if "://" in url else f"grpc://{url}")
    return parts.hostname or "", parts.port or (443 if parts.scheme == "https" else 80)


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
        self.nbi = httpx.AsyncClient(base_url=args.nbi.rstrip("/"), timeout=args.timeout)
        self.questdb = httpx.AsyncClient(base_url=args.questdb.rstrip("/"), timeout=args.timeout)
        self.channel = grpc.aio.insecure_channel(args.monitoring)
        self.monitoring = pb_grpc.MonitoringServiceStub(self.channel)
        self.adapter = MonitoringComponent(
            args.nbi,
            args.monitoring,
            args.questdb,
            label=LABEL,
            sample_types=tuple(TYPES),
            window_s=args.window,
            poll_s=args.poll,
            overlap_s=5.0,
            timeout_s=args.timeout,
            table=args.table,
        )
        self.decl = SourceDecl("sdn-telemetry", KIND, "periodicStream", args.interval)
        self.sessions: list[Session] = []
        self.read: list[dict[str, Any]] = []
        self.posted = False
        """Whether the setup sent a request that can add an object, answered or not."""
        self.unanswered = False

    def report(self, name: str, passed: bool, detail: str) -> bool:
        self.results.append((name, passed))
        print(f"{'PASS' if passed else 'FAIL'} {name}: {detail}", flush=True)
        return passed

    async def step(self, name: str, work: Callable[[], Awaitable[bool]]) -> bool:
        try:
            return await work()
        except Exception as err:  # every failure of a check is reported as the check's
            return self.report(name, False, f"{type(err).__name__}: {err}")

    async def descriptors(self) -> dict[str, pb.KpiDescriptor]:
        listed = await self.monitoring.GetKpiDescriptorList(pb.Empty(), timeout=self.args.timeout)
        return {d.kpi_id.kpi_id.uuid: d for d in listed.kpi_descriptor_list}

    async def labelled(self) -> list[str]:
        """The KPIs of the check's label the monitoring component holds."""
        found = await self.descriptors()
        return sorted((k for k, d in found.items() if d.kpi_description.startswith(f"{LABEL} ")), key=int)

    async def present(self) -> list[str]:
        """The check's objects the northbound interface lists, the link first; raises where a list cannot be
        read."""
        listed: set[str] = set()
        for kind in ("link", "device"):
            answer = await self.nbi.get(f"/tfs-api/{kind}_ids", timeout=self.args.nbi_timeout)
            if answer.status_code != 200:
                raise RuntimeError(f"GET /tfs-api/{kind}_ids answered {answer.status_code}")
            listed |= {item[f"{kind}_uuid"]["uuid"] for item in answer.json()[f"{kind}_ids"]}
        return [name for name, (_, identity) in OBJECTS.items() if identity in listed]

    async def until(self, session: Session, enough: Callable[[list[dict[str, Any]]], bool]) -> list[Any]:
        """The samples of the session's polls, a poll a period, until they are enough or the wait ends."""
        found: list[dict[str, Any]] = []
        loop = asyncio.get_running_loop()
        ends = loop.time() + self.args.wait
        while loop.time() < ends and not enough(found):
            found += await self.adapter.poll(session)
            await asyncio.sleep(self.args.poll)
        return found

    # The checks

    async def northbound(self) -> bool:
        answer = await self.nbi.get("/tfs-api/context_ids")
        return self.report(
            "northbound interface", answer.status_code == 200, f"context_ids {answer.status_code}"
        )

    async def component(self) -> bool:
        found = await self.descriptors()
        return self.report("monitoring component", True, f"{len(found)} KPI descriptors")

    async def database(self) -> bool:
        key = (NOWHERE, NOWHERE, "KPISAMPLETYPE_RADIO_RX_LEVEL_DBM")
        sql = self.adapter.query([key], datetime.now(UTC))
        answer = await self.questdb.get("/exec", params={"query": sql, "fmt": "json"})
        body = answer.json() if answer.status_code == 200 else {}
        columns = [c.get("name") for c in body.get("columns") or []]
        passed = answer.status_code == 200 and columns == COLUMNS
        return self.report(
            "metrics database", passed, f"{answer.status_code}, the table {self.args.table} {columns}"
        )

    async def setup(self) -> bool:
        found = await self.present()
        if found:
            return self.report("setup", False, f"found before the setup, left as they are: {found}")
        topology = await self.nbi.get("/tfs-api/context/admin/topology/admin", timeout=self.args.nbi_timeout)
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
                answer = await self.nbi.post(path, json=body, timeout=self.args.nbi_timeout)
            except httpx.HTTPError as err:
                return self.report("setup", False, f"POST {path}: {type(err).__name__}: {err}")
            self.unanswered = False
            answers.append(answer)
            if answer.status_code != 200:
                break
        detail = ", ".join(f"{a.request.url.path} {a.status_code} {a.text[:200].strip()}" for a in answers)
        return self.report("setup", [a.status_code for a in answers] == [200, 200], detail)

    async def open(self) -> bool:
        session = await self.adapter.open(self.decl, scope(), Credentials())
        self.sessions.append(session)
        held = sorted(
            (t[0].interface, t[0].sample_type, session.kpis[k].kpi) for k, t in session.targets.items()
        )
        return self.report("open", len(held) == len(RADIOS) * len(TYPES), f"KPIs {held}")

    async def samples(self) -> bool:
        session = self.sessions[0]

        def counts(found: list[dict[str, Any]]) -> Counter[tuple[str, str]]:
            return Counter((s["interface"], s["sampleType"]) for s in found)

        def enough(found: list[dict[str, Any]]) -> bool:
            seen = counts(found)
            return len(seen) == len(session.targets) and min(seen.values()) >= ENOUGH

        self.read = await self.until(session, enough)
        ends = {endpoint: place for place, (_, endpoint) in enumerate(RADIOS)}
        shaped = all(
            s["object"] == LINK
            and isinstance(s["value"], int | float)
            and s["at"].endswith("Z")
            and s["end"] == ends[s["interface"]]
            for s in self.read
        )
        example = self.read[0] if self.read else None
        detail = f"{dict(counts(self.read))}, shaped {shaped}, for example {example}"
        return self.report("samples", enough(self.read) and shaped, detail)

    async def once(self) -> bool:
        times: dict[tuple[str, str, str], list[str]] = {}
        for s in self.read:
            times.setdefault((s["device"], s["endpoint"], s["sampleType"]), []).append(s["at"])
        repeated = sorted({(key, at) for key, ats in times.items() for at in ats if ats.count(at) > 1})
        ordered = all(ats == sorted(ats) for ats in times.values())
        passed = bool(self.read) and not repeated and ordered
        detail = f"{len(self.read)} samples, repeated {repeated}, in order {ordered}"
        return self.report("each sample once", passed, detail)

    async def liveness(self) -> bool:
        found = await self.adapter.liveness(self.sessions[0])
        passed = found.alive and found.last is not None
        return self.report(
            "liveness", passed, f"alive {found.alive}, latest sample {found.last}, {found.detail}"
        )

    async def second(self) -> bool:
        first = {held.kpi for held in self.sessions[0].kpis.values()}
        session = await self.adapter.open(self.decl, scope(), Credentials())
        self.sessions.append(session)
        held = {h.kpi for h in session.kpis.values()}
        left = first & set(await self.descriptors())

        def enough(found: list[dict[str, Any]]) -> bool:
            return {(s["device"], s["endpoint"], s["sampleType"]) for s in found if s["kpi"] in held} == set(
                k[:3] for k in session.targets
            )

        found = await self.until(session, enough)
        passed = held.isdisjoint(first) and not left and enough(found)
        detail = (
            f"KPIs {sorted(held, key=int)} for {sorted(first, key=int)}, the first left "
            f"{sorted(left, key=int)}, {len(found)} samples"
        )
        return self.report("a second session", passed, detail)

    async def teardown(self) -> bool:
        """Removes the check's objects by their identities, the link first, each removal on its own; once
        both radios are gone, waits two periods for the samples on their way and deletes the label's KPIs.
        Passes when the interface lists none of the objects and the component holds none of the label's
        KPIs."""
        if self.unanswered:
            print(
                "a POST of the setup went without an answer: TeraFlowSDN can still add a radio up to "
                f"{LATE_S} s later; GET /tfs-api/device_ids and /tfs-api/link_ids show it",
                flush=True,
            )
        answers: dict[str, int | str] = {}
        for name, (kind, identity) in OBJECTS.items():
            try:
                answer = await self.nbi.delete(f"/tfs-api/{kind}/{identity}", timeout=self.args.nbi_timeout)
                answers[name] = answer.status_code
            except httpx.HTTPError as err:
                answers[name] = type(err).__name__
        try:
            left = await self.present()
        except Exception as err:  # a list that cannot be read leaves the outcome open
            return self.report(
                "teardown", False, f"removals {answers}, the lists: {type(err).__name__}: {err}"
            )
        deleted: list[str] = []
        radios = [name for name, _ in RADIOS]
        if not set(radios) & set(left):
            await asyncio.sleep(2 * self.args.interval)  # the samples on their way, before their KPIs go
            for kpi in await self.labelled():
                request = pb.KpiId()
                request.kpi_id.uuid = kpi
                try:
                    await self.monitoring.DeleteKpi(request, timeout=self.args.timeout)
                    deleted.append(kpi)
                except grpc.aio.AioRpcError as err:
                    answers[f"KPI {kpi}"] = err.code().name
        kpis = await self.labelled()
        detail = f"removals {answers}, KPIs deleted {deleted}, left {left + [f'KPI {k}' for k in kpis]}"
        return self.report("teardown", not left and not kpis, detail)

    async def run(self) -> int:
        signals = Signals()
        try:
            try:
                for url in (self.args.nbi, self.args.monitoring, self.args.questdb):
                    await reachable(*address(url), self.args.connect)
                for name, work in (
                    ("northbound interface", self.northbound),
                    ("monitoring component", self.component),
                    ("metrics database", self.database),
                ):
                    await self.step(name, work)
                passed = all(p for _, p in self.results)
                if passed and await self.step("setup", self.setup) and await self.step("open", self.open):
                    for name, work in (
                        ("samples", self.samples),
                        ("each sample once", self.once),
                        ("liveness", self.liveness),
                        ("a second session", self.second),
                    ):
                        await self.step(name, work)
            except asyncio.CancelledError:
                task = asyncio.current_task()
                if task is not None:
                    task.uncancel()
                self.report("the run", False, "stopped by a signal before its end; the teardown runs")
            except OSError as err:  # a port the wait did not see open
                self.report("the run", False, f"the ports: {type(err).__name__}: {err}")
        finally:
            signals.hold()
            if self.posted and not self.args.keep:
                await self.step("teardown", self.teardown)
            await self.adapter.aclose()
            await self.channel.close()
            await self.nbi.aclose()
            await self.questdb.aclose()
            signals.close()
        failed = [name for name, passed in self.results if not passed]
        print(json.dumps({"checks": len(self.results), "failed": failed}), flush=True)
        return 1 if failed else 0


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--nbi", required=True, help="the northbound interface, http://host:port")
    parser.add_argument(
        "--monitoring", required=True, help="the monitoring component's gRPC address, host:port"
    )
    parser.add_argument("--questdb", required=True, help="QuestDB's REST interface, http://host:port")
    parser.add_argument("--table", default="tfs_monitoring_kpis", help="the table of the KPIs' samples")
    parser.add_argument("--interval", type=float, default=1.0, help="the KPIs' sampling interval, s")
    parser.add_argument("--window", type=float, default=120.0, help="the KPIs' monitoring window, s")
    parser.add_argument("--wait", type=float, default=30.0, help="the longest wait for samples, s")
    parser.add_argument("--poll", type=float, default=1.0, help="the adapter's poll period, s")
    parser.add_argument("--timeout", type=float, default=10.0, help="the timeout of each request, s")
    parser.add_argument(
        "--nbi-timeout",
        type=float,
        default=NBI_TIMEOUT_S,
        help="the timeout of the setup's, the removals' and the last look's requests, s",
    )
    parser.add_argument("--connect", type=float, default=30.0, help="how long the three ports are awaited, s")
    parser.add_argument("--keep", action="store_true", help="leave the emulated radios, their link and KPIs")
    args = parser.parse_args(argv)

    async def check() -> int:
        return await Check(args).run()  # its channels and its signal handler on the loop that runs it

    return asyncio.run(check())


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
