"""The lab check of the Monitoring System's source of TeraFlowSDN's monitoring component (item 1.4): the KPIs
of two emulated radios reach the source adapter through the monitoring component and QuestDB.

It runs in the cluster, in the image of the fault proxy (the Job of check-job.yaml), against the northbound
interface, the monitoring component and QuestDB's REST port:

    python /opt/u6g/source-check.py --nbi http://nbiservice.u6g-tfs.svc.cluster.local:8080 \\
        --monitoring monitoringservice.u6g-tfs.svc.cluster.local:7070 \\
        --questdb http://questdb-public.u6g-qdb.svc.cluster.local:9000

It adds two emulated radios, each with one endpoint declaring the radio KPIs RADIO_RX_LEVEL_DBM and
RADIO_MSE_DB, and the link between them, every name starting with u6g-check-ms-; opens the source adapter on
the link, sampled every second for a window of two minutes; reads its samples; opens it a second time; then
removes the link and the radios, which ends their sampling, and the KPIs of the check's label, whatever the
outcome (--keep leaves them). Each check prints PASS or FAIL with what it found, and the exit status is 0
where every check passes."""

import argparse
import asyncio
import json
import sys
from collections import Counter
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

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

    def report(self, name: str, passed: bool, detail: str) -> bool:
        self.results.append((name, passed))
        print(f"{'PASS' if passed else 'FAIL'} {name}: {detail}", flush=True)
        return passed

    async def step(self, name: str, work: Callable[[], Awaitable[bool]]) -> None:
        try:
            await work()
        except Exception as err:  # every failure of a check is reported as the check's
            self.report(name, False, f"{type(err).__name__}: {err}")

    async def descriptors(self) -> dict[str, pb.KpiDescriptor]:
        listed = await self.monitoring.GetKpiDescriptorList(pb.Empty(), timeout=self.args.timeout)
        return {d.kpi_id.kpi_id.uuid: d for d in listed.kpi_descriptor_list}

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
        devices = await self.nbi.post("/tfs-api/devices", json={"devices": [emulated(*r) for r in RADIOS]})
        links = await self.nbi.post("/tfs-api/links", json={"links": [link()]})
        detail = (
            f"devices {devices.status_code} {devices.text[:200]}, link {links.status_code} {links.text[:200]}"
        )
        return self.report("setup", devices.status_code == 200 and links.status_code == 200, detail)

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
            f"KPIs {sorted(held)} for {sorted(first)}, the first left {sorted(left)}, {len(found)} samples"
        )
        return self.report("a second session", passed, detail)

    async def teardown(self) -> None:
        answers = [(await self.nbi.delete(f"/tfs-api/link/{LINK}")).status_code]
        answers += [(await self.nbi.delete(f"/tfs-api/device/{name}")).status_code for name, _ in RADIOS]
        await asyncio.sleep(2 * self.args.interval)  # the samples on their way, before their KPIs go
        deleted = []
        for kpi, descriptor in (await self.descriptors()).items():
            if descriptor.kpi_description.startswith(f"{LABEL} "):
                request = pb.KpiId()
                request.kpi_id.uuid = kpi
                await self.monitoring.DeleteKpi(request, timeout=self.args.timeout)
                deleted.append(kpi)
        print(f"teardown: {answers}, KPIs deleted {sorted(deleted, key=int)}", flush=True)

    async def run(self) -> int:
        try:
            for name, work in (
                ("northbound interface", self.northbound),
                ("monitoring component", self.component),
                ("metrics database", self.database),
                ("setup", self.setup),
            ):
                await self.step(name, work)
            if all(passed for _, passed in self.results):
                await self.step("open", self.open)
            if self.sessions:
                for name, work in (
                    ("samples", self.samples),
                    ("each sample once", self.once),
                    ("liveness", self.liveness),
                    ("a second session", self.second),
                ):
                    await self.step(name, work)
        finally:
            if not self.args.keep:
                try:
                    await self.teardown()
                except Exception as err:  # the teardown reports what it could not remove
                    print(f"teardown: {type(err).__name__}: {err}", flush=True)
            await self.adapter.aclose()
            await self.channel.close()
            await self.nbi.aclose()
            await self.questdb.aclose()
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
    parser.add_argument("--keep", action="store_true", help="leave the emulated radios, their link and KPIs")
    args = parser.parse_args(argv)

    async def check() -> int:
        return await Check(args).run()  # its channels open on the loop that runs it

    return asyncio.run(check())


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
