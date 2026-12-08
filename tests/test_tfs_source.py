"""The source adapter of TeraFlowSDN's monitoring component (u6g_adapters_sources.tfs), against stand-ins of
the northbound interface, the monitoring component with the device service behind it, and QuestDB.

- open: a new KPI for each end of the scope's links and each sample type the end declares and the adapter
  reads, monitored at the source's interval for the adapter's window; the KPIs of the adapter's label it
  replaces are deleted, others stay.
- records: the samples of the session's ends and types, whichever KPI received them, each read once with its
  time, a sample written late within the overlap read too ([FW] 4.3.3: the Monitoring System counts loss
  against what arrives, so a sample counted twice hides a loss and a sample missed makes one).
- A KPI is set anew before its window ends, and after three periods without a sample of its end, the wait
  doubling while the end stays silent; the device service's restart is recovered from.
- Each failure to open raises MS-SOURCE-SILENT with what failed; a failing poll loses the liveness until a
  poll succeeds.
- The catalog's source kind names the adapter; the generated code follows the .proto; the Monitoring System's
  runtime acquires from the adapter; the lab check passes against the stand-ins over TCP."""

import asyncio
import base64
import importlib.util
import json
import shutil
import sys
import threading
import time
from collections.abc import AsyncGenerator, AsyncIterator, Coroutine, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
import yaml
from google.protobuf import timestamp_pb2
from google.protobuf.message import Message
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from test_ms_runtime import Bindings, FakeSource, config
from tfs_monitoring_standin import Driver, Monitoring, Questdb, Resource, Row, serve
from tfs_standin import Standin, tfs_uuid
from u6g.act.adapter import BindingFault
from u6g.common.v1 import common_pb2
from u6g.logic.v1 import logic_pb2
from u6g.ms import MonitoringEvent, MonitoringRuntime
from u6g.ms.source import Credentials, SourceDecl, SourceRecord, load_source
from u6g.runtime import FaultKind, FaultLog
from u6g.sdk import InProcessLogic
from u6g_adapters_sources.tfs import KIND, SAMPLE_TYPES, MonitoringComponent, Session, Target
from u6g_adapters_sources.tfs import gen as tfs_gen
from u6g_adapters_sources.tfs.component import COLUMNS, iso
from u6g_cli.harness.agent import load_agent

ROOT = Path(__file__).resolve().parents[1]
T0 = datetime(2026, 12, 2, 10, 0, 0, tzinfo=UTC)
LABEL = "la-i0042"
RX = "KPISAMPLETYPE_RADIO_RX_LEVEL_DBM"
MSE = "KPISAMPLETYPE_RADIO_MSE_DB"
ORDER = "KPISAMPLETYPE_RADIO_TX_MODULATION_ORDER"
PACKETS = "KPISAMPLETYPE_PACKETS_RECEIVED"
DECLARED = (RX, MSE, ORDER, PACKETS)
READ = (RX, MSE)
RADIOS: dict[str, tuple[tuple[str, str], tuple[str, str]]] = {
    "link-0041": (("radio-41a", "rf-41a"), ("radio-41b", "rf-41b")),
    "link-0042": (("radio-42a", "rf-42a"), ("radio-42b", "rf-42b")),
    "link-0057": (("radio-57a", "rf-57a"), ("radio-57b", "rf-57b")),
}


def run(work: Coroutine[Any, Any, None]) -> None:
    asyncio.run(work)


class Clock:
    """The adapter's clock and the device service's, in seconds."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class Wall:
    def __init__(self) -> None:
        self.now = T0

    def __call__(self) -> datetime:
        return self.now


class Draws:
    """The adapter's draws for its sessions' windows: 0 for the first session, a tenth more for each next."""

    def __init__(self) -> None:
        self.count = 0

    def __call__(self) -> float:
        found = (self.count % 10) / 10
        self.count += 1
        return found


def float32(value: float) -> float:
    """A number as it travels in a float field of the monitoring component's messages."""
    import struct

    found: float = struct.unpack("f", struct.pack("f", value))[0]
    return found


def resource(device: str, endpoint: str, sample_type: str) -> Resource:
    device_uuid = tfs_uuid(device)
    return (device_uuid, tfs_uuid(endpoint, prefix=device_uuid), SAMPLE_TYPES[sample_type])


def key_of(device: str, endpoint: str, sample_type: str) -> tuple[str, str, str]:
    device_uuid, endpoint_uuid, _ = resource(device, endpoint, sample_type)
    return (device_uuid, endpoint_uuid, sample_type)


def scope(*links: str) -> common_pb2.ScopeView:
    view = common_pb2.ScopeView(version=37)
    view.objects["mw-link"].ids.extend(links)
    return view


def decl(interval: float | None = 1.0, pattern: str = "periodicStream") -> SourceDecl:
    return SourceDecl("sdn-telemetry", KIND, pattern, interval)


@dataclass
class Lab:
    nbi: Standin
    questdb: Questdb
    monitoring: Monitoring
    adapter: MonitoringComponent
    clock: Clock
    wall: Wall

    async def open(self, *links: str, interval: float = 1.0) -> Session:
        return await self.adapter.open(decl(interval), scope(*(links or ("link-0041",))), Credentials())

    def tick(self, seconds: float = 1.0, *, sample: bool = True) -> list[Row]:
        """Time passes on both clocks; the device service samples each subscription at the new time."""
        self.clock.now += seconds
        self.wall.now += timedelta(seconds=seconds)
        return self.monitoring.sample(self.wall.now, value_of) if sample else []


def value_of(found: Resource) -> float:
    """A value of its own for each end and type: the end's device decides the tens, the type the units."""
    device, _, number = found
    return -40.0 - 10 * (int(device[:2], 16) % 3) - number % 10


@asynccontextmanager
async def lab(
    *,
    links: Sequence[str] = ("link-0041",),
    declared: Sequence[str | int] = DECLARED,
    offered: set[Resource] | None = None,
    nbi_transport: httpx.AsyncBaseTransport | None = None,
    real_time: bool = False,
    driver: Driver = "ceragon",
    **options: Any,
) -> AsyncIterator[Lab]:
    """The stand-ins and the adapter on them, on virtual clocks, or on the time of day where real_time."""
    nbi = Standin()
    for name in links:
        for device, endpoint in RADIOS[name]:
            nbi.add_device(device, [endpoint], {}, sample_types=declared)
        nbi.add_link(name, RADIOS[name])
    questdb = Questdb()
    clock, wall = Clock(), Wall()
    monitoring = Monitoring(questdb, offered, clock=time.monotonic if real_time else clock, driver=driver)
    server, address = await serve(monitoring)
    settings_: dict[str, Any] = {
        "sample_types": READ,
        "window_s": 600.0,
        "overlap_s": 5.0,
        "draw": Draws(),
        **options,
    }
    adapter = MonitoringComponent(
        "http://nbi",
        address,
        "http://questdb",
        label=settings_.pop("label", LABEL),
        nbi_transport=nbi_transport or httpx.ASGITransport(nbi.app),
        questdb_transport=httpx.ASGITransport(questdb.app),
        wall=None if real_time else wall,
        clock=None if real_time else clock,
        **settings_,
    )
    try:
        yield Lab(nbi, questdb, monitoring, adapter, clock, wall)
    finally:
        await adapter.aclose()
        await server.stop(None)


def held(session: Session) -> dict[tuple[str, str, str], str]:
    return {key: kpi.kpi for key, kpi in session.kpis.items()}


# Open


def test_open_sets_a_kpi_for_each_end_and_each_sample_type_it_reads() -> None:
    async def main() -> None:
        async with lab() as found:
            session = await found.open()
            ends = RADIOS["link-0041"]
            assert set(session.kpis) == {key_of(d, e, t) for d, e in ends for t in READ}
            descriptors = found.monitoring.descriptors
            assert sorted(d.kpi_description for d in descriptors.values()) == sorted(
                f"{LABEL} link-0041 {e} {t}" for _, e in ends for t in READ
            )
            for key, kpi in held(session).items():
                descriptor = descriptors[kpi]
                assert descriptor.device_id.device_uuid.uuid == key[0]
                assert descriptor.endpoint_id.device_id.device_uuid.uuid == key[0]
                assert descriptor.endpoint_id.endpoint_uuid.uuid == key[1]
                assert descriptor.kpi_sample_type == SAMPLE_TYPES[key[2]]
                assert descriptor.endpoint_id.topology_id.topology_uuid.uuid == tfs_uuid("admin")
                assert found.monitoring.subscriptions[(key[0], key[1], SAMPLE_TYPES[key[2]])][0] == kpi
            requests = {(r.monitoring_window_s, r.sampling_rate_s) for r in found.monitoring.requests}
            assert session.window_s == 600.0 and requests == {(600.0, 1.0)}, "the first draw is 0"
            assert len({d.link_id.link_uuid.uuid for d in descriptors.values()}) == 4, "a link identity each"
            assert [t.interface for t in session.targets[key_of(*ends[1], RX)]] == ["rf-41b"]
            assert session.floor == T0 and session.since == T0

    run(main())


def test_the_sample_types_an_end_declares_by_number_are_read_alike() -> None:
    async def main() -> None:
        async with lab(declared=(801, 804, 806)) as found:
            session = await found.open()
            assert {key[2] for key in session.kpis} == set(READ)

    run(main())


def test_every_sample_type_the_adapter_knows_is_read_where_none_is_named() -> None:
    async def main() -> None:
        async with lab(sample_types=None) as found:
            session = await found.open()
            assert {key[2] for key in session.kpis} == set(DECLARED)

    run(main())


def test_two_links_on_the_same_ends_share_their_kpis_and_each_has_the_samples() -> None:
    """Two links of the scope view on the same ends: one KPI a key, each sample read for each link."""

    async def main() -> None:
        async with lab(sample_types=(RX,)) as found:
            found.nbi.add_link("link-0041-protect", RADIOS["link-0041"])
            session = await found.adapter.open(decl(), scope("link-0041", "link-0041-protect"), Credentials())
            assert len(session.kpis) == 2 and len(found.monitoring.descriptors) == 2
            found.tick()
            samples = await found.adapter.poll(session)
            assert sorted(s["object"] for s in samples) == [
                "link-0041",
                "link-0041",
                *["link-0041-protect"] * 2,
            ]

    run(main())


def test_open_deletes_the_kpis_of_its_label_it_replaces_and_leaves_the_others() -> None:
    async def main() -> None:
        async with lab(links=("link-0041", "link-0042")) as found:
            device, endpoint, _ = key_of(*RADIOS["link-0041"][0], RX)
            other = found.adapter._descriptor(Target("link-0041", device, endpoint, "rf-41a", RX, 0))
            other.kpi_description = f"another-agent link-0041 rf-41a {RX}"
            another = (await found.monitoring.SetKpi(other, None)).kpi_id.uuid
            elsewhere = await found.open("link-0042")
            first = await found.open("link-0041")
            second = await found.open("link-0041")
            assert all(int(second.kpis[k].kpi) > int(kpi) for k, kpi in held(first).items())
            kept = set(held(second).values()) | set(held(elsewhere).values()) | {another}
            assert set(found.monitoring.descriptors) == kept
            rows = found.tick()
            assert {r.kpi for r in rows} == set(held(second).values()) | set(held(elsewhere).values())
            assert all(r.sample_type != "UNKNOWN" for r in rows)
            assert len(await found.adapter.poll(first)) == 4, "the first session reads the second's samples"

    run(main())


@pytest.mark.parametrize(
    ("arrange", "expected"),
    [
        ({"scope": ("link-9999",)}, "GET /tfs-api/link/link-9999 answered 500"),
        ({"declared": (PACKETS,)}, "holds no end declaring a sample type the adapter reads"),
        ({"failing": "SetKpi"}, "UNAVAILABLE"),
        ({"failing": "MonitorKpi"}, "UNAVAILABLE"),
        ({"offered": set()}, "MonitorDeviceKpi: the device does not sample"),
        ({"window_s": 3.0}, "the window of 3.0 s holds no more than 3.0 s of silence"),
        ({"interval": None}, "declares no interval to sample at"),
        ({"pattern": "poll"}, "acquires by poll"),
        ({"creds": {"user": "reader"}}, "the credentials hold a username and a password, or a token"),
        ({"device": "x' OR '1'='1"}, "no UUID at device_id.device_uuid.uuid"),
        ({"unreachable": True}, "ConnectError"),
        ({"overlap_s": 5000.0}, "over half its limit of 10000"),
    ],
)
def test_each_failure_to_open_raises_ms_source_silent_with_what_failed(
    arrange: Mapping[str, Any], expected: str
) -> None:
    async def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("the northbound interface is not reachable", request=request)

    async def main() -> None:
        options: dict[str, Any] = {k: arrange[k] for k in ("window_s", "overlap_s") if k in arrange}
        if "unreachable" in arrange:
            options["nbi_transport"] = httpx.MockTransport(refuse)
        async with lab(
            declared=arrange.get("declared", DECLARED), offered=arrange.get("offered"), **options
        ) as found:
            if "failing" in arrange:
                found.monitoring.failing.add(arrange["failing"])
            if "device" in arrange:
                found.nbi.links[tfs_uuid("link-0041")]["link_endpoint_ids"][0]["device_id"]["device_uuid"][
                    "uuid"
                ] = arrange["device"]
            with pytest.raises(BindingFault) as raised:
                await found.adapter.open(
                    decl(arrange.get("interval", 1.0), arrange.get("pattern", "periodicStream")),
                    scope(*arrange.get("scope", ("link-0041",))),
                    Credentials(arrange.get("creds", {})),
                )
            assert raised.value.reason == "MS-SOURCE-SILENT"
            assert expected in raised.value.detail

    run(main())


@pytest.mark.parametrize(
    ("values", "header"),
    [
        (
            {"username": "reader", "password": "s3cret"},
            "Basic " + base64.b64encode(b"reader:s3cret").decode(),
        ),
        ({"token": "t0ken"}, "Bearer t0ken"),
        ({}, None),
    ],
)
def test_the_generations_credentials_reach_the_northbound_interface(
    values: Mapping[str, str], header: str | None
) -> None:
    class Recording(httpx.AsyncBaseTransport):
        """The northbound interface's requests, on their way to the stand-in."""

        def __init__(self) -> None:
            self.inner: httpx.AsyncBaseTransport | None = None
            self.seen: list[str | None] = []

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            assert self.inner is not None
            self.seen.append(request.headers.get("authorization"))
            return await self.inner.handle_async_request(request)

    async def main() -> None:
        recording = Recording()
        async with lab(nbi_transport=recording) as found:
            recording.inner = httpx.ASGITransport(found.nbi.app)
            await found.adapter.open(decl(), scope("link-0041"), Credentials(values))
            assert recording.seen and set(recording.seen) == {header}

    run(main())


def test_each_session_draws_a_window_of_its_own() -> None:
    async def main() -> None:
        async with lab() as found:
            first, second = await found.open(), await found.open()
            assert (first.window_s, second.window_s) == (600.0, 600.0 * 1.001)
            windows = [r.monitoring_window_s for r in found.monitoring.requests]
            assert windows == [600.0] * 4 + [float32(600.6)] * 4

    run(main())


def test_a_kpi_the_component_refuses_to_monitor_is_deleted() -> None:
    async def main() -> None:
        async with lab(offered=set()) as found:
            with pytest.raises(BindingFault, match="MonitorDeviceKpi: the device does not sample"):
                await found.open()
            assert found.monitoring.descriptors == {} and found.monitoring.calls[-1] == "DeleteKpi"

    run(main())


def test_a_kpi_whose_monitoring_times_out_is_left_until_a_later_kpi_retires_it() -> None:
    """The device service may yet take a KPI whose MonitorKpi timed out, and the samples of a deleted KPI are
    written without device and type: the KPI stays, and the next KPI set of its key retires it."""

    async def main() -> None:
        async with lab(sample_types=(RX,), timeout_s=0.2) as found:
            found.monitoring.delays["MonitorKpi"] = 0.5
            with pytest.raises(BindingFault, match="DEADLINE_EXCEEDED"):
                await found.open()
            await asyncio.sleep(0.5)
            (late,) = found.monitoring.descriptors
            assert late in found.monitoring.monitored, "the device service took it after the timeout"
            found.monitoring.delays.clear()
            session = await found.open()
            assert set(found.monitoring.descriptors) == set(held(session).values())
            assert late not in found.monitoring.descriptors

    run(main())


def test_on_the_emulated_driver_each_session_is_a_sampling_job_of_its_own() -> None:
    """The emulated driver names a job by its key, window and interval: a second session, its window drawn
    anew, adds a job on each key, and both jobs' samples go to the KPIs monitored last."""

    async def main() -> None:
        async with lab(driver="emulated") as found:
            first = await found.open()
            second = await found.open()
            assert len(found.monitoring.jobs) == 8
            assert set(found.monitoring.descriptors) == set(held(second).values()), "the first retired"
            rows = found.tick()
            assert len(rows) == 8 and {r.kpi for r in rows} == set(held(second).values())
            samples = await found.adapter.poll(second)
            assert (
                len(samples) == 8 and len({(s["endpoint"], s["sampleType"], s["at"]) for s in samples}) == 8
            )
            assert len(await found.adapter.poll(first)) == 8, "the first session reads the samples too"

    run(main())


def test_on_the_emulated_driver_a_window_drawn_alike_is_refused_and_its_kpi_deleted() -> None:
    async def main() -> None:
        async with lab(driver="emulated", draw=lambda: 0.25) as found:
            first = await found.open()
            with pytest.raises(BindingFault, match="conflicts with an existing job"):
                await found.open()
            assert set(found.monitoring.descriptors) == set(held(first).values())
            assert len(found.monitoring.jobs) == 4

    run(main())


def test_on_the_emulated_driver_a_renewal_is_refused_and_the_samples_go_on() -> None:
    """A session sets its KPIs anew for its own window, which the emulated driver holds already: each renewal
    is refused and its KPI deleted, and the driver samples on, without end, for the KPIs held."""

    async def main() -> None:
        async with lab(driver="emulated", window_s=100.0) as found:
            session = await found.open(interval=30.0)
            before = held(session)
            found.tick(90)
            await found.adapter.poll(session)
            assert await found.adapter.renew(session) == 0
            assert "conflicts with an existing job" in session.detail
            assert held(session) == before and set(found.monitoring.descriptors) == set(before.values())
            assert all(kpi.wait == 180.0 for kpi in session.kpis.values()), "the wait doubles from 90 s"
            rows = found.tick(200)
            assert {r.kpi for r in rows} == set(before.values()), "sampled past the window"

    run(main())


# Records


def test_each_sample_is_read_once_with_its_end_its_type_and_its_time() -> None:
    async def main() -> None:
        async with lab() as found:
            session = await found.open()
            found.tick()
            found.tick()
            first = await found.adapter.poll(session)
            assert len(first) == 8 and [s["at"] for s in first] == sorted(s["at"] for s in first)
            assert {s["at"] for s in first} == {"2026-12-02T10:00:01.000Z", "2026-12-02T10:00:02.000Z"}
            device, endpoint = RADIOS["link-0041"][1]
            one = next(s for s in first if s["interface"] == endpoint and s["sampleType"] == MSE)
            kpi = held(session)[key_of(device, endpoint, MSE)]
            assert one == {
                "object": "link-0041",
                "kpi": kpi,
                "sampleType": MSE,
                "device": tfs_uuid(device),
                "endpoint": tfs_uuid(endpoint, prefix=tfs_uuid(device)),
                "interface": endpoint,
                "end": 1,
                "at": "2026-12-02T10:00:01.000Z",
                "value": value_of(resource(device, endpoint, MSE)),
            }
            assert await found.adapter.poll(session) == []
            found.tick()
            assert {s["at"] for s in await found.adapter.poll(session)} == {"2026-12-02T10:00:03.000Z"}
            assert all("UNKNOWN" not in q for q in found.questdb.queries)

    run(main())


def test_a_sample_written_late_is_read_within_the_overlap_and_left_beyond_it() -> None:
    async def main() -> None:
        async with lab(sample_types=(RX,)) as found:
            session = await found.open()
            device, endpoint = RADIOS["link-0041"][0]
            key = key_of(device, endpoint, RX)
            kpi = held(session)[key]
            found.tick(10)
            assert len(await found.adapter.poll(session)) == 2
            late = Row(kpi, "RADIO_RX_LEVEL_DBM", key[0], key[1], T0 + timedelta(seconds=7), -41.0)
            later = Row(kpi, "RADIO_RX_LEVEL_DBM", key[0], key[1], T0 + timedelta(seconds=4), -42.0)
            found.questdb.rows += [late, later]
            read = await found.adapter.poll(session)
            assert [(s["at"], s["value"]) for s in read] == [("2026-12-02T10:00:07.000Z", -41.0)]
            assert await found.adapter.poll(session) == []

    run(main())


def test_a_sample_written_before_the_session_opened_is_left() -> None:
    async def main() -> None:
        async with lab(sample_types=(RX,)) as found:
            key = key_of(*RADIOS["link-0041"][0], RX)
            found.questdb.rows.append(Row("1", "RADIO_RX_LEVEL_DBM", key[0], key[1], T0, -40.0))
            found.questdb.rows.append(
                Row("1", "RADIO_RX_LEVEL_DBM", key[0], key[1], T0 - timedelta(seconds=2), -40.0)
            )
            session = await found.open()
            assert await found.adapter.poll(session) == []

    run(main())


def test_records_carry_one_json_document_a_poll_and_liveness_follows_questdb() -> None:
    async def main() -> None:
        async with lab(sample_types=(RX,), poll_s=0.01) as found:
            session = await found.open(interval=0.01)
            stream = cast(AsyncGenerator[SourceRecord, None], found.adapter.records(session))
            found.questdb.failing = True
            pending = asyncio.ensure_future(anext(stream))
            await asyncio.sleep(0.05)
            lost = await found.adapter.liveness(session)
            assert not lost.alive and lost.detail.startswith("QuestDB answered 503")
            found.questdb.failing = False
            found.tick(0.001)
            record = await asyncio.wait_for(pending, 2)
            document = json.loads(record.data)
            assert record.source == "sdn-telemetry" and record.content_type == "application/json"
            assert record.event is None and [s["sampleType"] for s in document["samples"]] == [RX, RX]
            alive = await found.adapter.liveness(session)
            assert alive.alive and alive.last == T0 + timedelta(seconds=0.001)
            await stream.aclose()

    run(main())


def test_liveness_is_lost_after_three_periods_without_a_sample() -> None:
    async def main() -> None:
        async with lab() as found:
            session = await found.open()
            assert (await found.adapter.liveness(session)).alive, "a session younger than three periods"
            found.tick(3.5, sample=False)
            silent = await found.adapter.liveness(session)
            assert not silent.alive and silent.detail == "no sample within 3.0 s" and silent.last is None
            found.tick()
            await found.adapter.poll(session)
            assert (await found.adapter.liveness(session)).alive
            await found.adapter.close(session)

    run(main())


@pytest.mark.parametrize(
    ("answer", "expected"),
    [
        (httpx.Response(400, json={"error": "unexpected token"}), "QuestDB answered 400"),
        (httpx.Response(200, text="<html>"), "QuestDB answered no JSON"),
        (httpx.Response(200, json=[1, 2]), "QuestDB answered the columns None"),
        (
            httpx.Response(200, json={"columns": [{"name": "kpi_id"}], "dataset": []}),
            "the columns ['kpi_id']",
        ),
        (
            httpx.Response(200, json={"columns": [{"name": c} for c in COLUMNS], "dataset": [["1", "x"]]}),
            "rows of another shape",
        ),
    ],
)
def test_an_answer_of_questdb_of_another_shape_fails_the_poll(answer: httpx.Response, expected: str) -> None:
    async def main() -> None:
        async with lab() as found:
            session = await found.open()
            found.adapter._questdb._transport = httpx.MockTransport(lambda _: answer)
            with pytest.raises(BindingFault) as raised:
                await found.adapter.poll(session)
            assert raised.value.reason == "MS-SOURCE-SILENT" and expected in raised.value.detail

    run(main())


def test_a_time_questdb_answers_that_does_not_parse_fails_the_poll() -> None:
    async def main() -> None:
        async with lab(sample_types=(RX,)) as found:
            session = await found.open()
            key = next(iter(session.kpis))
            row = ["1", key[0], key[1], "RADIO_RX_LEVEL_DBM", "yesterday", -40.0]
            body = {"columns": [{"name": c} for c in COLUMNS], "dataset": [row]}
            found.adapter._questdb._transport = httpx.MockTransport(lambda _: httpx.Response(200, json=body))
            with pytest.raises(BindingFault, match="QuestDB answered the time 'yesterday'"):
                await found.adapter.poll(session)

    run(main())


def test_the_query_names_only_the_identities_it_checked() -> None:
    async def main() -> None:
        async with lab() as found:
            device = tfs_uuid("radio-41a")
            sql = found.adapter.query(
                [(device, "x') OR ('1'='1", RX), ("'; DROP TABLE t; --", device, "KPISAMPLETYPE_X")], T0
            )
            assert "DROP" not in sql and "OR ('1'" not in sql and "KPISAMPLETYPE_X" not in sql
            assert f"device_id IN ('{device}')" in sql and "kpi_sample_type IN ('RADIO_RX_LEVEL_DBM')" in sql
            assert "timestamp > '2026-12-02T10:00:00.000000Z' ORDER BY timestamp LIMIT 10000" in sql

    run(main())


# Setting a KPI anew


def test_a_kpi_is_set_anew_before_its_window_ends() -> None:
    async def main() -> None:
        async with lab(window_s=100.0) as found:
            session = await found.open(interval=30.0)
            before = held(session)
            found.tick(89)
            assert len(await found.adapter.poll(session)) == 4
            assert await found.adapter.renew(session) == 0
            found.tick(1)
            await found.adapter.poll(session)
            assert await found.adapter.renew(session) == 4 and session.renewed == 4
            after = held(session)
            assert all(int(after[k]) > int(before[k]) for k in before)
            assert set(found.monitoring.descriptors) == set(after.values())
            rows = found.tick(1)
            assert {r.kpi for r in rows} == set(after.values())
            assert {s["kpi"] for s in await found.adapter.poll(session)} == set(after.values())

    run(main())


def test_a_silent_end_is_set_anew_with_a_wait_that_doubles_until_it_speaks() -> None:
    async def main() -> None:
        async with lab() as found:
            session = await found.open()
            device, endpoint = RADIOS["link-0041"][0]
            quiet = resource(device, endpoint, RX)
            found.monitoring.silent.add(quiet)
            key = key_of(device, endpoint, RX)
            renewed_at = []
            for second in range(1, 50):
                found.tick()
                await found.adapter.poll(session)
                before = session.kpis[key].kpi
                await found.adapter.renew(session)
                if session.kpis[key].kpi != before:
                    renewed_at.append(second)
                if second == 40:
                    found.monitoring.silent.discard(quiet)
            assert renewed_at == [4, 10, 22], "three periods, then waits of 6 and 12 s, then its samples"
            assert session.kpis[key].wait == 3.0 and session.renewed == 3
            others = [k for k in session.kpis if k != key]
            assert all(int(session.kpis[k].kpi) <= 4 for k in others), "the other ends kept their KPIs"

    run(main())


def test_after_a_restart_of_the_device_service_the_source_waits_for_its_devices() -> None:
    """The device service forgets its devices' resource keys at its restart: each attempt to set a KPI anew is
    refused, its new KPI deleted, until the devices are added again."""

    async def main() -> None:
        async with lab() as found:
            session = await found.open()
            first = set(held(session).values())
            found.tick()
            assert len(await found.adapter.poll(session)) == 4
            found.monitoring.restart_device_service()
            for _ in range(12):
                assert found.tick() == []
                await found.adapter.poll(session)
                await found.adapter.renew(session)
            assert session.renewed == 0 and "MonitorDeviceKpi: the device does not sample" in session.detail
            assert set(found.monitoring.descriptors) == first, "each refused KPI deleted"
            assert not (await found.adapter.liveness(session)).alive
            for ends in RADIOS["link-0041"]:
                found.monitoring.add_device(tfs_uuid(ends[0]))
            for _ in range(12):
                found.tick()
                await found.adapter.poll(session)
                await found.adapter.renew(session)
            assert session.renewed == 4 and len(found.monitoring.subscriptions) == 4
            rows = found.tick()
            assert {r.kpi for r in rows} == set(held(session).values())
            assert set(found.monitoring.descriptors) == set(held(session).values()), "the first retired"
            assert len(await found.adapter.poll(session)) == 4
            assert (await found.adapter.liveness(session)).alive

    run(main())


def test_a_failure_to_set_a_kpi_anew_doubles_the_wait_and_leaves_its_detail() -> None:
    async def main() -> None:
        async with lab(sample_types=(RX,)) as found:
            session = await found.open()
            found.monitoring.failing.add("SetKpi")
            tried = []
            for second in range(1, 12):
                found.tick(sample=False)
                calls = len(found.monitoring.calls)
                await found.adapter.renew(session)
                if len(found.monitoring.calls) > calls:
                    tried.append(second)
            assert tried == [4, 10], "both keys at once, then after a wait of 6 s"
            assert session.detail.startswith("setting the KPI of link-0041 rf-41")
            assert "UNAVAILABLE" in session.detail and session.renewed == 0

    run(main())


# [FW] 4.3.3


@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    samples=st.lists(
        st.tuples(st.integers(0, 3), st.integers(1, 120_000), st.integers(0, 5_000)),
        min_size=1,
        max_size=40,
        unique_by=lambda s: (s[0], s[1]),
    ),
    polls=st.lists(st.integers(0, 130_000), min_size=1, max_size=30),
)
def test_fw_4_3_3_each_sample_reaches_the_monitoring_system_once(
    samples: list[tuple[int, int, int]], polls: list[int]
) -> None:
    """Over generated samples of four ends and types, written up to the overlap after their time, and polls at
    generated times: every sample is read, once."""

    async def main() -> None:
        questdb = Questdb()
        clock = Clock()
        adapter = MonitoringComponent(
            "http://nbi",
            "127.0.0.1:9",
            "http://questdb",
            label=LABEL,
            overlap_s=5.0,
            questdb_transport=httpx.ASGITransport(questdb.app),
            clock=clock,
        )
        ends = RADIOS["link-0041"]
        keys = [key_of(d, e, t) for d, e in ends for t in READ]
        targets = {k: [Target("link-0041", k[0], k[1], "rf", k[2], 0)] for k in keys}
        session = Session(decl(), 1.0, 600.0, targets, {}, clock(), T0, T0)

        def row(k: int, at: int) -> Row:
            device, endpoint, sample_type = keys[k]
            name = sample_type.removeprefix("KPISAMPLETYPE_")
            return Row("1", name, device, endpoint, T0 + timedelta(milliseconds=at), float(k))

        written = sorted(
            ((T0 + timedelta(milliseconds=at + delay), row(k, at)) for k, at, delay in samples),
            key=lambda pair: pair[0],
        )
        delivered: list[tuple[str, str, str, str]] = []
        for moment in sorted({*polls, 140_000}):
            now = T0 + timedelta(milliseconds=moment)
            clock.now = 1000.0 + moment / 1000
            questdb.rows += [row for visible, row in written if visible <= now and row not in questdb.rows]
            for sample in await adapter.poll(session):
                delivered.append((sample["device"], sample["endpoint"], sample["sampleType"], sample["at"]))
        await adapter.aclose()
        expected = sorted((*keys[k], iso(T0 + timedelta(milliseconds=at))) for k, at, _ in samples)
        assert sorted(delivered) == expected

    run(main())


# The catalog, the generated code, the runtime


def test_the_catalogs_source_kind_names_the_adapter() -> None:
    entry = yaml.safe_load((ROOT / "catalog/transport/source/sdn-monitoring/1.0.0.yaml").read_text())
    assert f"{entry['id']}@{entry['version']}" == KIND == MonitoringComponent.kind
    assert load_source(entry["adapter"]) is MonitoringComponent
    assert entry["patterns"] == ["periodicStream"] and entry["readOnly"] is True


def test_the_metrics_the_adapter_reads_name_its_source_kind() -> None:
    """The latest version of each metric whose TeraFlowSDN realization is a KPI sample type the adapter reads
    names the monitoring component's source kind among its sources, and a metric that names it has such a
    realization (the decision of 2026-11-30)."""
    from u6g_catalog.build import build_index, load

    catalog = load(ROOT / "catalog")
    index = build_index(catalog)
    latest = [catalog.entries[f"{ident}@{version}"] for ident, version in index["latest"].items()]
    metrics = [e for e in latest if e["kind"] == "Metric"]
    read = {e["id"] for e in metrics if (e.get("teraflowsdn") or {}).get("kpiSampleType") in SAMPLE_TYPES}
    naming = {e["id"] for e in metrics if KIND in e.get("sources", [])}
    assert len(read) == 18 and naming == read


def test_the_generated_code_follows_the_proto(tmp_path: Path) -> None:
    if shutil.which("protoc-gen-mypy", path=str(Path(sys.executable).parent)) is None:
        pytest.skip("mypy-protobuf is not installed")
    for path in tfs_gen.generate(tmp_path):
        checked_in = (tfs_gen.HERE / path.name).read_text()
        assert path.read_text() == checked_in, (
            f"{path.name} differs: run python -m u6g_adapters_sources.tfs.gen"
        )


def test_the_monitoring_systems_runtime_acquires_from_the_adapter() -> None:
    """The runtime of item 1.4 opens the adapter on its scope, and the samples of both ends of each link
    become the windows' observations."""

    metrics = {RX: "transport/metric/rsl@1.3.0", MSE: "transport/metric/mse@1.1.0"}

    class Shaper:
        async def invoke(self, capability: str, request: Message, deadline: float) -> Message:
            assert isinstance(request, logic_pb2.CollectRequest)
            records = []
            for index, batch in enumerate(request.pushed):
                for position, sample in enumerate(json.loads(batch.data)["samples"]):
                    record = logic_pb2.Record(
                        source=batch.source,
                        object=sample["object"],
                        metric="catalog://" + metrics[sample["sampleType"]],
                        source_ref=f"{index}:{position}",
                    )
                    record.value.number_value = float(sample["value"])
                    stamp = timestamp_pb2.Timestamp()
                    stamp.FromDatetime(datetime.fromisoformat(sample["at"]))
                    record.event_time.CopyFrom(stamp)
                    records.append(record)
            return logic_pb2.CollectResponse(records=records)

        async def describe(self, deadline: float) -> logic_pb2.DescribeResponse:
            return logic_pb2.DescribeResponse()

    def short(data: dict[str, Any]) -> None:
        kept = [m for m in data["monitoring"]["metrics"] if m["metric"] in metrics.values()]
        data["monitoring"]["metrics"] = kept
        for metric in kept:
            metric["window"] = "PT0.2S"
        data["monitoring"]["policy"]["healthCadence"] = "PT0.05S"
        data["monitoring"]["sources"][0]["interval"] = "PT0.1S"

    async def main() -> None:
        links = ("link-0041", "link-0042", "link-0057")
        async with lab(links=links, poll_s=0.02, overlap_s=0.5, window_s=60.0, real_time=True) as found:
            bindings, faults = Bindings(), FaultLog()
            events: list[MonitoringEvent] = []
            runtime = MonitoringRuntime(
                config(short),
                logic=Shaper(),
                bindings=bindings,
                faults=faults,
                report=events.append,
                sources={"sdn-telemetry": found.adapter, "radio-counters": FakeSource()},
            )
            sampling = asyncio.ensure_future(found.monitoring.sampler(0.05, value_of))
            await runtime.start()
            try:
                await asyncio.sleep(0.8)
            finally:
                await runtime.stop()
                sampling.cancel()
            published = [d for _, d in bindings.published]
            for link in links:
                rsl = [d for d in published if d["object"] == link and d["metric"].endswith("/rsl@1.3.0")]
                values = {d["value"] for d in rsl if "value" in d}
                ends = [value_of(resource(device, endpoint, RX)) for device, endpoint in RADIOS[link]]
                assert values, f"the windows of {link}'s received level hold its samples"
                assert values <= {sum(ends) / 2, *ends}, "each end's samples, or both ends' mean"
            assert faults.count(FaultKind.MS_SOURCE_SILENT) == 0 and runtime.lost == frozenset()

    run(main())


# The lab check


def source_check(
    nbi: Standin, monitoring: Monitoring, questdb: Questdb, *extra: str
) -> tuple[int, list[str]]:
    """The lab check of deploy/lab/monitoring, run as in the lab, in this process's main thread: over TCP,
    against the northbound interface, the monitoring component with its device service sampling on its own,
    and QuestDB, each in its own server. A radio the interface removes ends its sampling."""
    import contextlib
    import io

    import uvicorn
    from u6g_faultproxy.__main__ import bind

    spec = importlib.util.spec_from_file_location(
        "source_check", ROOT / "deploy" / "lab" / "monitoring" / "source_check.py"
    )
    assert spec is not None and spec.loader is not None
    lab_check = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(lab_check)

    def removed(method: str, path: str) -> None:
        device = path.removeprefix("/tfs-api/device/")
        if method == "DELETE" and device != path and device not in nbi.undeletable:
            monitoring.remove_device(device)

    nbi.listeners.append(removed)
    listeners = [bind(("127.0.0.1", 0)), bind(("127.0.0.1", 0))]
    nbi_port, questdb_port = (int(s.getsockname()[1]) for s in listeners)
    servers = [
        uvicorn.Server(uvicorn.Config(app, lifespan="off", log_level="warning"))
        for app in (nbi.app, questdb.app)
    ]
    addresses: list[str] = []
    stop = threading.Event()

    async def monitoring_process() -> None:
        server, address = await serve(monitoring)
        addresses.append(address)
        sampling = asyncio.ensure_future(monitoring.sampler(0.05))
        await asyncio.to_thread(stop.wait)
        sampling.cancel()
        await server.stop(None)

    threads = [
        threading.Thread(target=lambda s=s, sock=sock: asyncio.run(s.serve(sockets=[sock])))
        for s, sock in zip(servers, listeners, strict=True)
    ]
    threads.append(threading.Thread(target=lambda: asyncio.run(monitoring_process())))
    for thread in threads:
        thread.start()
    out = io.StringIO()
    try:
        for _ in range(500):
            if all(s.started for s in servers) and addresses:
                break
            threading.Event().wait(0.01)
        arguments = [
            *("--nbi", f"http://127.0.0.1:{nbi_port}", "--monitoring", addresses[0]),
            *("--questdb", f"http://127.0.0.1:{questdb_port}"),
            *("--interval", "0.1", "--poll", "0.1", "--wait", "5", "--timeout", "2"),
            *extra,
        ]
        with contextlib.redirect_stdout(out):
            code = lab_check.main(arguments)
    finally:
        stop.set()
        for s in servers:
            s.should_exit = True
        for thread in threads:
            thread.join(timeout=30)
    return code, out.getvalue().splitlines()


def checked(printed: list[str]) -> list[str]:
    return [line for line in printed if line.startswith(("PASS ", "FAIL "))]


def emulated_lab() -> tuple[Standin, Monitoring, Questdb]:
    questdb = Questdb()
    return Standin(), Monitoring(questdb, None, driver="emulated"), questdb


def test_the_lab_check_passes_against_the_stand_ins() -> None:
    nbi, monitoring, questdb = emulated_lab()
    code, printed = source_check(nbi, monitoring, questdb)
    assert code == 0, "\n".join(printed)
    assert json.loads(printed[-1]) == {"checks": 10, "failed": []}
    assert all(line.startswith("PASS ") for line in checked(printed))
    assert checked(printed)[-1].startswith("PASS teardown: removals {'u6g-check-ms-link': 200")
    assert checked(printed)[-1].endswith("KPIs deleted ['5', '6', '7', '8'], left []")
    assert nbi.devices == {} and nbi.links == {} and monitoring.descriptors == {}
    assert monitoring.jobs == {}, "the removed radios sample no more"


def test_the_lab_check_of_the_source_needs_the_context_and_topology_admin() -> None:
    nbi, monitoring, questdb = emulated_lab()
    nbi.admin = False
    code, printed = source_check(nbi, monitoring, questdb)
    assert code == 1
    assert checked(printed)[-1].startswith("FAIL setup: the topology admin of the context admin answered 500")
    assert json.loads(printed[-1]) == {"checks": 4, "failed": ["setup"]}
    assert monitoring.calls == ["GetKpiDescriptorList"], "no KPI set, none deleted"


def test_the_lab_check_of_the_source_leaves_objects_it_finds_before_its_setup() -> None:
    nbi, monitoring, questdb = emulated_lab()
    nbi.add_link("u6g-check-ms-link", (("u6g-check-ms-radio-a", "rf1"), ("u6g-check-ms-radio-b", "rf2")))
    code, printed = source_check(nbi, monitoring, questdb)
    assert code == 1
    assert (
        checked(printed)[-1] == "FAIL setup: found before the setup, left as they are: ['u6g-check-ms-link']"
    )
    assert list(nbi.links) == [tfs_uuid("u6g-check-ms-link")]


def test_a_radio_that_stays_keeps_the_kpis_and_fails_the_teardown() -> None:
    """The KPIs go once both radios are gone: a radio left samples on, under the KPIs of its keys."""
    nbi, monitoring, questdb = emulated_lab()
    nbi.undeletable.add(tfs_uuid("u6g-check-ms-radio-b"))
    code, printed = source_check(nbi, monitoring, questdb)
    assert code == 1 and json.loads(printed[-1])["failed"] == ["teardown"]
    last = checked(printed)[-1]
    assert last.startswith("FAIL teardown: removals {'u6g-check-ms-link': 200, 'u6g-check-ms-radio-a': 200, ")
    assert last.endswith("KPIs deleted [], left ['u6g-check-ms-radio-b', 'KPI 5', 'KPI 6', 'KPI 7', 'KPI 8']")
    assert sorted(monitoring.descriptors, key=int) == ["5", "6", "7", "8"]


def test_a_post_of_the_source_checks_setup_without_an_answer_is_reported() -> None:
    nbi, monitoring, questdb = emulated_lab()

    def slow(method: str, path: str) -> None:
        if method == "POST" and path == "/tfs-api/devices":
            time.sleep(0.6)

    nbi.listeners.append(slow)
    code, printed = source_check(nbi, monitoring, questdb, "--nbi-timeout", "0.3")
    assert code == 1
    assert any(line.startswith("FAIL setup: POST /tfs-api/devices: ReadTimeout") for line in printed)
    assert any(
        line.startswith("a POST of the setup went without an answer: TeraFlowSDN can") for line in printed
    )


def test_sigint_during_the_source_checks_teardown_is_noted_and_the_teardown_goes_to_its_end() -> None:
    """SIGINT while the teardown removes the link: noted, and the removals, the KPIs' deletion and the summary
    follow."""
    import os
    import signal

    nbi, monitoring, questdb = emulated_lab()
    sent: list[str] = []

    def interrupt(method: str, path: str) -> None:
        if method == "DELETE" and path.startswith("/tfs-api/link/") and not sent:
            sent.append(path)
            os.kill(os.getpid(), signal.SIGINT)

    nbi.listeners.append(interrupt)
    before = signal.getsignal(signal.SIGINT)
    code, printed = source_check(nbi, monitoring, questdb)
    assert code == 0 and sent, printed
    assert "SIGINT during the teardown, which goes on" in printed
    assert checked(printed)[-1].startswith("PASS teardown:")
    assert nbi.devices == {} and nbi.links == {} and monitoring.descriptors == {}
    assert signal.getsignal(signal.SIGINT) is before


def test_sigterm_during_a_post_of_the_source_checks_setup_reports_its_late_effect() -> None:
    """SIGTERM while the setup's POST of the radios waits for its answer: the check says how late a radio can
    come, and removes what it added."""
    import os
    import signal

    nbi, monitoring, questdb = emulated_lab()
    sent: list[str] = []

    def terminate(method: str, path: str) -> None:
        if method == "POST" and path == "/tfs-api/devices" and not sent:
            sent.append(path)
            os.kill(os.getpid(), signal.SIGTERM)
            time.sleep(0.3)

    nbi.listeners.append(terminate)
    before = signal.getsignal(signal.SIGTERM)
    try:
        code, printed = source_check(nbi, monitoring, questdb)
    finally:
        signal.signal(signal.SIGTERM, before)
    late = [line for line in printed if line.startswith("a POST of the setup went without an answer")]
    assert code == 1 and sent and late
    assert printed.index(late[0]) < printed.index(checked(printed)[-1])
    assert checked(printed)[-1].startswith("PASS teardown:")


def test_sigterm_ends_the_source_checks_and_the_teardown_runs() -> None:
    """SIGTERM, as at the Job's deadline, while the adapter opens its session: the teardown removes the
    objects and the KPIs."""
    import os
    import signal

    nbi, monitoring, questdb = emulated_lab()
    sent: list[str] = []

    def terminate(method: str, path: str) -> None:
        if method == "GET" and path == "/tfs-api/link/u6g-check-ms-link" and not sent:
            sent.append(path)
            os.kill(os.getpid(), signal.SIGTERM)

    nbi.listeners.append(terminate)
    before = signal.getsignal(signal.SIGTERM)
    try:
        code, printed = source_check(nbi, monitoring, questdb)
    finally:
        signal.signal(signal.SIGTERM, before)
    assert code == 1 and sent
    assert "FAIL the run: stopped by a signal before its end; the teardown runs" in printed
    assert checked(printed)[-1].startswith("PASS teardown:")
    assert nbi.devices == {} and nbi.links == {} and monitoring.descriptors == {}


# The reference agent's Collect on the monitoring component's samples

AGENT = ROOT / "examples" / "agents" / "link-assurance"
CAPACITY = "KPISAMPLETYPE_LINK_TOTAL_CAPACITY_GBPS"
RADIO_KPIS = (RX, MSE, ORDER, CAPACITY)
NEAR = {tfs_uuid(device) for ends in RADIOS.values() for device, _ in ends[:1]}


def radio_value(found: Resource) -> float:
    """The figures of a radio link's ends: the far end 3 dB lower and two profiles lower than the near end."""
    device, _, number = found
    near = device in NEAR
    return {
        SAMPLE_TYPES[RX]: -45.5 if near else -48.5,
        SAMPLE_TYPES[MSE]: -38.0,
        SAMPLE_TYPES[ORDER]: 256.0 if near else 64.0,
        SAMPLE_TYPES[CAPACITY]: 0.68,
    }[number]


def test_the_reference_agent_shapes_the_near_end_of_the_monitoring_components_samples() -> None:
    async def main() -> None:
        shaper = load_agent(AGENT).load("link_assurance.ms:Shaper")
        links = ("link-0041", "link-0042")
        async with lab(links=links, declared=RADIO_KPIS, sample_types=RADIO_KPIS) as found:
            session = await found.adapter.open(decl(), scope(*links), Credentials())
            found.clock.now += 1
            found.wall.now += timedelta(seconds=1)
            found.monitoring.sample(found.wall.now, radio_value)
            samples = await found.adapter.poll(session)
            assert len(samples) == 16
            order = next(s for s in samples if s["sampleType"] == ORDER and s["end"] == 0)
            samples += [{**order, "value": None}, {**order, "value": 300.0}, {**order, "value": 255.5}]
            request = logic_pb2.CollectRequest()
            request.scope.objects["mw-link"].ids.append("link-0041")
            data = json.dumps({"samples": samples}).encode()
            request.pushed.add(source="sdn-telemetry", content_type="application/json", data=data)
            request.pushed.add(source="radio-counters", content_type="application/json", data=data)
            answer = await shaper.collect(request)
        shaped = {(r.object, r.metric, json_value(r)) for r in answer.records}
        assert shaped == {
            ("link-0041", "catalog://transport/metric/rsl@1.3.0", -45.5),
            ("link-0041", "catalog://transport/metric/mse@1.1.0", -38.0),
            ("link-0041", "catalog://transport/metric/modulation@1.0.0", "qam-256"),
            ("link-0041", "catalog://transport/metric/capacity@1.2.0", 680.0),
        }, "the near end of the link in the view, scaled, of sdn-telemetry alone"
        assert all(r.source == "sdn-telemetry" and r.source_ref.startswith("0:") for r in answer.records)
        assert {r.event_time.ToDatetime(tzinfo=UTC) for r in answer.records} == {T0 + timedelta(seconds=1)}

    run(main())


def json_value(found: logic_pb2.Record) -> Any:
    kind = found.value.WhichOneof("kind")
    return getattr(found.value, kind) if kind else None


def test_the_reference_agents_monitoring_system_observes_the_lab_through_the_adapter() -> None:
    """The reference agent's Monitoring System, its runtime and its logic, on the monitoring component's
    samples of three links: each window holds the near end's figures."""

    def short(data: dict[str, Any]) -> None:
        kept = [m for m in data["monitoring"]["metrics"] if m["source"] == "sdn-telemetry"]
        data["monitoring"]["metrics"] = kept
        for metric in kept:
            metric["window"] = "PT0.2S"
        data["monitoring"]["policy"]["healthCadence"] = "PT0.05S"
        data["monitoring"]["sources"][0]["interval"] = "PT0.1S"

    async def main() -> None:
        links = ("link-0041", "link-0042", "link-0057")
        shaper = load_agent(AGENT).load("link_assurance.ms:Shaper")
        options: dict[str, Any] = {
            "poll_s": 0.02,
            "overlap_s": 0.5,
            "window_s": 60.0,
            "sample_types": RADIO_KPIS,
        }
        async with lab(links=links, declared=RADIO_KPIS, real_time=True, **options) as found:
            bindings, faults = Bindings(), FaultLog()
            runtime = MonitoringRuntime(
                config(short),
                logic=InProcessLogic(shaper),
                bindings=bindings,
                faults=faults,
                report=lambda _: None,
                sources={"sdn-telemetry": found.adapter, "radio-counters": FakeSource()},
            )
            sampling = asyncio.ensure_future(found.monitoring.sampler(0.05, radio_value))
            await runtime.start()
            try:
                await asyncio.sleep(0.8)
            finally:
                await runtime.stop()
                sampling.cancel()
        observed: dict[tuple[str, str], set[Any]] = {}
        for _, document in bindings.published:
            if "value" in document:
                name = document["metric"].rsplit("/", 1)[-1].split("@")[0]
                observed.setdefault((document["object"], name), set()).add(document["value"])
        for link in links:
            assert observed[(link, "rsl")] == {-45.5} and observed[(link, "mse")] == {-38.0}
            assert observed[(link, "modulation")] == {"qam-256"} and observed[(link, "capacity")] == {680.0}
            assert (link, "link-state") not in observed, "the monitoring component has no KPI of it"
        late = {FaultKind.MS_LATE}  # a sample stamped before a boundary of 0.2 s and read after it
        assert {f.kind for f in faults.events()} <= late

    run(main())
