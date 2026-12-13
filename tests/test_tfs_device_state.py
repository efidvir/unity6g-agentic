"""The source adapter of the devices' state (u6g_adapters_sources.tfs.devices), against stand-ins of the
northbound interface and the device service.

- open: the ends of the scope view's links, each with its device, its endpoint and the endpoint's name, read
  on the northbound interface; each failure to open raises MS-SOURCE-SILENT with what failed, a source of the
  kind's version 1.0.0 among them.
- poll: GetInitialConfig once a device, the devices at once; each end with its carrier's oper-status and
  selected-cm and the poll's time; an end whose device does not answer or gives no view, or whose view lacks
  its carrier, has no state and is named in the liveness's detail; a poll without a state has no record and
  loses the liveness until a poll reads one.
- [FW] 4.3.3: over generated polls and answers of the devices, each poll's record holds each end it read,
  once, and no other: the Monitoring System counts a poll's loss against what arrives.
- The catalog's source kind names the adapter and the metrics its records carry name the kind; a site's
  settings make the adapter, and the site's example gives them."""

import asyncio
import json
from collections.abc import AsyncGenerator, AsyncIterator, Coroutine, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
import yaml
from hypothesis import given, settings
from hypothesis import strategies as st
from tfs_device_standin import PREFIX, VIEW, Carrier, DeviceService, serve
from tfs_standin import Standin, tfs_uuid
from u6g.act.adapter import BindingFault
from u6g.common.v1 import common_pb2
from u6g.ms.source import Credentials, SourceDecl, SourceRecord, load_source
from u6g.runtime.adapters import arguments_of
from u6g_adapters_sources.tfs import DeviceSession, DeviceStateSource, End
from u6g_adapters_sources.tfs.component import iso
from u6g_adapters_sources.tfs.devices import KIND

ROOT = Path(__file__).resolve().parents[1]
T0 = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)
RADIOS = {
    "link-0041": (("radio-41a", "rf-41a"), ("radio-41b", "rf-41b")),
    "link-0042": (("radio-42a", "rf-42a"), ("radio-42b", "rf-42b")),
}
NAME = "sdn-device-state"


def run(work: Coroutine[Any, Any, None]) -> None:
    asyncio.run(work)


class Wall:
    def __init__(self) -> None:
        self.now = T0

    def __call__(self) -> datetime:
        return self.now


def scope(*links: str) -> common_pb2.ScopeView:
    view = common_pb2.ScopeView(version=37)
    view.objects["mw-link"].ids.extend(links)
    return view


def decl(kind: str = KIND, pattern: str = "poll", interval: float | None = 5.0) -> SourceDecl:
    return SourceDecl(NAME, kind, pattern, interval)


def device_of(name: str) -> str:
    return tfs_uuid(name)


def endpoint_of(device: str, endpoint: str) -> str:
    return tfs_uuid(endpoint, prefix=device_of(device))


@dataclass
class Lab:
    nbi: Standin
    devices: DeviceService
    adapter: DeviceStateSource
    wall: Wall

    async def open(self, *links: str) -> DeviceSession:
        return await self.adapter.open(decl(), scope(*(links or ("link-0041",))), Credentials())


@asynccontextmanager
async def lab(
    *,
    links: Sequence[str] = ("link-0041",),
    nbi_transport: httpx.AsyncBaseTransport | None = None,
    **options: Any,
) -> AsyncIterator[Lab]:
    """The stand-ins, one radio a device and one carrier a radio, and the adapter on them."""
    nbi, devices = Standin(), DeviceService()
    for name in links:
        for device, endpoint in RADIOS[name]:
            nbi.add_device(device, [endpoint], {})
            devices.add(device_of(device), {endpoint: Carrier()})
        nbi.add_link(name, RADIOS[name])
    server, address = await serve(devices)
    wall = Wall()
    adapter = DeviceStateSource(
        "http://nbi",
        address,
        nbi_transport=nbi_transport or httpx.ASGITransport(nbi.app),
        wall=wall,
        **options,
    )
    try:
        yield Lab(nbi, devices, adapter, wall)
    finally:
        await adapter.aclose()
        await server.stop(None)


def state(link: str, place: int, status: str | None, cm: str | None, at: datetime) -> dict[str, Any]:
    device, endpoint = RADIOS[link][place]
    return {
        "object": link,
        "end": place,
        "device": device_of(device),
        "endpoint": endpoint_of(device, endpoint),
        "interface": endpoint,
        "operStatus": status,
        "selectedCm": cm,
        "at": iso(at),
    }


# Open


def test_open_reads_each_end_of_the_scopes_links_with_its_endpoints_name() -> None:
    async def main() -> None:
        async with lab(links=("link-0041", "link-0042")) as found:
            session = await found.open("link-0041", "link-0042")
            assert session.ends == [
                End(link, place, device_of(device), endpoint_of(device, endpoint), endpoint)
                for link in ("link-0041", "link-0042")
                for place, (device, endpoint) in enumerate(RADIOS[link])
            ]
            assert session.devices == sorted({end.device for end in session.ends})
            assert session.period_s == 5.0 and session.healthy and session.last_event is None
            assert not found.devices.calls  # open reads the northbound interface alone

    run(main())


def test_two_links_on_the_same_radio_read_it_once_a_poll() -> None:
    async def main() -> None:
        async with lab() as found:
            device, endpoint = RADIOS["link-0041"][0]
            found.nbi.add_device("radio-43b", ["rf-43b"], {})
            found.devices.add(device_of("radio-43b"), {"rf-43b": Carrier()})
            found.nbi.add_link("link-0043", ((device, endpoint), ("radio-43b", "rf-43b")))
            session = await found.open("link-0041", "link-0043")
            assert len(session.ends) == 4 and len(session.devices) == 3
            record = await found.adapter.poll(session)
            assert record is not None and len(json.loads(record.data)["states"]) == 4
            assert set(found.devices.calls.values()) == {1}

    run(main())


@pytest.mark.parametrize(
    ("arrange", "expected"),
    [
        (
            lambda f: f.adapter.open(
                decl(kind="transport/source/sdn-device-state@1.0.0"), scope("link-0041"), Credentials()
            ),
            "is of the kind transport/source/sdn-device-state@1.0.0, the adapter's "
            "transport/source/sdn-device-state@2.0.0",
        ),
        (
            lambda f: f.adapter.open(decl(pattern="periodicStream"), scope("link-0041"), Credentials()),
            "acquires by periodicStream, the kind by ('poll',)",
        ),
        (
            lambda f: f.adapter.open(decl(interval=None), scope("link-0041"), Credentials()),
            "declares no interval to poll at",
        ),
        (
            lambda f: f.adapter.open(decl(interval=0.0), scope("link-0041"), Credentials()),
            "declares no interval to poll at",
        ),
        (
            lambda f: f.adapter.open(decl(), scope("link-0099"), Credentials()),
            "GET /tfs-api/link/link-0099 answered 500",
        ),
        (
            lambda f: f.adapter.open(decl(), common_pb2.ScopeView(version=37), Credentials()),
            "the scope view holds no link with ends",
        ),
        (
            lambda f: f.adapter.open(decl(), scope("link-0041"), Credentials({"user": "reader"})),
            "the credentials hold a username and a password, or a token",
        ),
    ],
)
def test_each_failure_to_open_raises_ms_source_silent_with_what_failed(arrange: Any, expected: str) -> None:
    async def main() -> None:
        async with lab() as found:
            with pytest.raises(BindingFault) as raised:
                await arrange(found)
            assert raised.value.reason == "MS-SOURCE-SILENT" and expected in raised.value.detail

    run(main())


def test_an_end_whose_device_names_no_such_endpoint_fails_the_open() -> None:
    async def main() -> None:
        async with lab() as found:
            device = device_of("radio-41b")
            found.nbi.devices[device]["device_endpoints"] = []
            with pytest.raises(BindingFault) as raised:
                await found.open()
            endpoint = endpoint_of("radio-41b", "rf-41b")
            assert raised.value.detail == f"the device {device} names no endpoint {endpoint} of link-0041"

    run(main())


@pytest.mark.parametrize(
    ("values", "header"),
    [
        ({"username": "reader", "password": "s3cret"}, "Basic cmVhZGVyOnMzY3JldA=="),
        ({"token": "t0ken"}, "Bearer t0ken"),
    ],
)
def test_the_generations_credentials_reach_the_northbound_interface(
    values: Mapping[str, str], header: str
) -> None:
    class Recording(httpx.AsyncBaseTransport):
        def __init__(self) -> None:
            self.inner: httpx.AsyncBaseTransport | None = None
            self.seen: list[tuple[str, str | None]] = []

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            assert self.inner is not None
            self.seen.append((request.method, request.headers.get("authorization")))
            return await self.inner.handle_async_request(request)

    async def main() -> None:
        recording = Recording()
        async with lab(nbi_transport=recording) as found:
            recording.inner = httpx.ASGITransport(found.nbi.app)
            await found.adapter.open(decl(), scope("link-0041"), Credentials(values))
            assert recording.seen and set(recording.seen) == {("GET", header)}

    run(main())


# Polls


def test_a_poll_gives_each_end_its_carriers_state_at_the_polls_time() -> None:
    async def main() -> None:
        async with lab() as found:
            session = await found.open()
            found.devices.radios[device_of("radio-41b")]["rf-41b"] = Carrier("down", None)
            found.wall.now = T0 + timedelta(seconds=5)
            record = await found.adapter.poll(session)
            assert record is not None
            assert (record.source, record.content_type, record.event) == (
                NAME,
                "application/json",
                found.wall.now,
            )
            assert json.loads(record.data) == {
                "states": [
                    state("link-0041", 0, "up", PREFIX + "qam-256", found.wall.now),
                    state("link-0041", 1, "down", None, found.wall.now),
                ]
            }
            liveness = await found.adapter.liveness(session)
            assert (liveness.alive, liveness.detail, liveness.last) == (True, "", found.wall.now)

    run(main())


def test_each_poll_reads_the_devices_anew() -> None:
    async def main() -> None:
        async with lab() as found:
            session = await found.open()
            states = []
            for status in ("up", "down", "up"):
                found.devices.radios[device_of("radio-41a")]["rf-41a"] = Carrier(status, "qpsk")
                record = await found.adapter.poll(session)
                assert record is not None
                states.append(json.loads(record.data)["states"][0]["operStatus"])
                found.wall.now += timedelta(seconds=5)
            assert states == ["up", "down", "up"]
            assert set(found.devices.calls.values()) == {3}

    run(main())


def test_the_devices_are_read_at_once() -> None:
    async def main() -> None:
        async with lab(links=("link-0041", "link-0042")) as found:
            session = await found.open("link-0041", "link-0042")
            found.devices.gate = asyncio.Event()
            polling = asyncio.create_task(found.adapter.poll(session))
            for _ in range(200):
                if found.devices.in_flight == 4:
                    break
                await asyncio.sleep(0.01)
            found.devices.gate.set()
            record = await polling
            assert found.devices.most_in_flight == 4
            assert record is not None and len(json.loads(record.data)["states"]) == 4

    run(main())


@pytest.mark.parametrize(
    ("arrange", "expected"),
    [
        (
            lambda d, device: d.failing.add(device),
            "the device service, for {device}: INTERNAL: Unable to read Ceragon device state",
        ),
        (
            lambda d, device: d.radios.pop(device),
            "the device service, for {device}: NOT_FOUND: Device({device}) not found",
        ),
        (lambda d, device: d.views.__setitem__(device, None), "the device {device} gives no view " + VIEW),
        (
            lambda d, device: d.views.__setitem__(device, "{not json"),
            "the device {device}'s view " + VIEW + " does not hold together",
        ),
        (
            lambda d, device: d.views.__setitem__(device, json.dumps({"ietf-interfaces:interfaces": {}})),
            "the device {device}'s view " + VIEW + " does not hold together",
        ),
        (
            lambda d, device: d.views.__setitem__(
                device, json.dumps({"ietf-interfaces:interfaces": {"interface": {}}})
            ),
            "the device {device}'s view " + VIEW + " lists no interfaces",
        ),
        (
            lambda d, device: d.radios.__setitem__(device, {"rf-99": Carrier()}),
            "the device {device}'s view " + VIEW + " names no carrier rf-41b",
        ),
    ],
)
def test_an_end_that_cannot_be_read_has_no_state_and_is_named_in_the_liveness(
    arrange: Any, expected: str
) -> None:
    async def main() -> None:
        async with lab() as found:
            session = await found.open()
            device = device_of("radio-41b")
            arrange(found.devices, device)
            record = await found.adapter.poll(session)
            assert record is not None
            assert json.loads(record.data) == {
                "states": [state("link-0041", 0, "up", PREFIX + "qam-256", T0)]
            }
            liveness = await found.adapter.liveness(session)
            assert liveness.alive and liveness.detail == expected.format(device=device)

    run(main())


def test_a_poll_without_a_state_has_no_record_and_loses_the_liveness_until_one_reads_a_state() -> None:
    async def main() -> None:
        async with lab() as found:
            session = await found.open()
            assert await found.adapter.poll(session) is not None
            read = found.wall.now
            found.devices.failing |= {device_of("radio-41a"), device_of("radio-41b")}
            found.wall.now += timedelta(seconds=5)
            assert await found.adapter.poll(session) is None
            liveness = await found.adapter.liveness(session)
            assert not liveness.alive and liveness.last == read
            assert liveness.detail.count("INTERNAL: Unable to read Ceragon device state") == 2
            found.devices.failing.clear()
            found.wall.now += timedelta(seconds=5)
            assert await found.adapter.poll(session) is not None
            liveness = await found.adapter.liveness(session)
            assert liveness.alive and liveness.detail == "" and liveness.last == found.wall.now

    run(main())


def test_a_device_service_that_does_not_answer_in_time_fails_the_poll() -> None:
    async def main() -> None:
        async with lab(timeout_s=0.2) as found:
            session = await found.open()
            found.devices.gate = asyncio.Event()
            assert await asyncio.wait_for(found.adapter.poll(session), 5) is None
            liveness = await found.adapter.liveness(session)
            assert not liveness.alive and liveness.detail.count(": DEADLINE_EXCEEDED: ") == 2
            found.devices.gate.set()

    run(main())


def test_a_device_service_that_is_not_there_fails_the_poll() -> None:
    async def main() -> None:
        async with lab() as found:
            session = await found.open()
            gone, address = await serve(DeviceService())
            await gone.stop(None)
            adapter = DeviceStateSource(
                "http://nbi", address, nbi_transport=httpx.ASGITransport(found.nbi.app)
            )
            try:
                assert await adapter.poll(session) is None
                liveness = await adapter.liveness(session)
                assert not liveness.alive and liveness.detail.count(": UNAVAILABLE: ") == 2
            finally:
                await adapter.aclose()

    run(main())


def test_records_poll_at_the_sources_interval_and_skip_a_poll_without_a_state() -> None:
    async def main() -> None:
        async with lab() as found:
            session = await found.adapter.open(decl(interval=0.01), scope("link-0041"), Credentials())
            records = cast(AsyncGenerator[SourceRecord, None], found.adapter.records(session))
            first = await anext(records)
            found.devices.failing |= {device_of("radio-41a"), device_of("radio-41b")}

            async def following() -> SourceRecord:
                return await anext(records)

            waiting = asyncio.create_task(following())
            for _ in range(200):
                if min(found.devices.calls.values()) >= 3:
                    break
                await asyncio.sleep(0.01)
            assert not waiting.done()  # the polls without a state have no record
            found.devices.failing.clear()
            second = await asyncio.wait_for(waiting, 5)
            assert json.loads(first.data) == json.loads(second.data)
            await records.aclose()
            await found.adapter.close(session)

    run(main())


# [FW] 4.3.3

ANSWERS = st.one_of(
    st.tuples(st.sampled_from(["up", "down", "unknown"]), st.sampled_from([None, "qpsk", "qam-1024"])),
    st.sampled_from(["fails", "gone", "no view", "no carrier"]),
)
ENDS = [(link, place) for link in RADIOS for place in range(2)]


@settings(max_examples=30, deadline=None)
@given(st.lists(st.lists(ANSWERS, min_size=4, max_size=4), min_size=1, max_size=4))
def test_fw_4_3_3_each_poll_holds_each_end_it_read_once_and_no_other(polls: list[list[Any]]) -> None:
    """[FW] 4.3.3: the Monitoring System counts a poll's loss against what arrives, so an end the poll could
    not read stays out of its record, where a state of an earlier poll would hide the loss, and an end it read
    comes once, with the poll's time, as the device has it then."""

    async def main() -> None:
        async with lab(links=tuple(RADIOS)) as found:
            session = await found.open(*RADIOS)
            for answers in polls:
                found.wall.now += timedelta(seconds=5)
                expected, missing = [], []
                for (link, place), answer in zip(ENDS, answers, strict=True):
                    name, endpoint = RADIOS[link][place]
                    device = device_of(name)
                    found.devices.failing.discard(device)
                    found.devices.views.pop(device, None)
                    found.devices.radios[device] = {endpoint: Carrier()}
                    if answer == "fails":
                        found.devices.failing.add(device)
                    elif answer == "gone":
                        found.devices.radios.pop(device)
                    elif answer == "no view":
                        found.devices.views[device] = None
                    elif answer == "no carrier":
                        found.devices.radios[device] = {"rf-other": Carrier()}
                    else:
                        status, cm = answer
                        found.devices.radios[device] = {endpoint: Carrier(status, cm)}
                        selected = None if cm is None else PREFIX + cm
                        expected.append(state(link, place, status, selected, found.wall.now))
                        continue
                    missing.append(device if answer != "no carrier" else endpoint)
                record = await found.adapter.poll(session)
                liveness = await found.adapter.liveness(session)
                if expected:
                    assert record is not None and record.event == found.wall.now
                    assert json.loads(record.data) == {"states": expected}
                else:
                    assert record is None
                assert liveness.alive == bool(expected)
                assert all(name in liveness.detail for name in missing)
                assert len(liveness.detail.split("; ")) == len(missing) or not missing

    run(main())


# The catalog, the runtime's adapters, the site


def test_the_catalogs_source_kind_names_the_adapter_and_its_earlier_version_is_refused_at_open() -> None:
    entry = yaml.safe_load((ROOT / "catalog/transport/source/sdn-device-state/2.0.0.yaml").read_text())
    assert f"{entry['id']}@{entry['version']}" == KIND == DeviceStateSource.kind
    assert load_source(entry["adapter"]) is DeviceStateSource
    assert entry["patterns"] == ["poll"] and entry["readOnly"] is True
    earlier = yaml.safe_load((ROOT / "catalog/transport/source/sdn-device-state/1.0.0.yaml").read_text())
    assert earlier["adapter"] == entry["adapter"]  # refused at open: the test of the failures to open


def test_the_metrics_the_records_carry_name_the_kind_first() -> None:
    """The records carry each carrier's oper-status, which makes the link state, and its selected-cm, the
    modulation: the latest version of each names the kind first among its sources."""
    from u6g_catalog.build import build_index, load

    catalog = load(ROOT / "catalog")
    latest = build_index(catalog)["latest"]
    for metric in ("transport/metric/link-state", "transport/metric/modulation"):
        entry = catalog.entries[f"{metric}@{latest[metric]}"]
        assert entry["sources"][0] == KIND, metric


def test_a_sites_settings_make_the_adapter_and_the_sites_example_gives_them() -> None:
    values = yaml.safe_load((ROOT / "deploy/site/tx-1.values.yaml").read_text())
    given_ = values["config"]["site"]["adapters"][KIND]
    arguments, problems = arguments_of(f"the source {NAME}", DeviceStateSource, given_, frozenset())
    assert problems == [] and set(arguments) == {"nbi", "device"}
    _, problems = arguments_of(f"the source {NAME}", DeviceStateSource, {"nbi": "http://nbi"}, frozenset())
    assert problems == [f"the source {NAME}: the settings lack ['device'], which its adapter needs"]
    with pytest.raises(ValueError, match="positive number of seconds"):
        DeviceStateSource("http://nbi", "deviceservice:2020", timeout_s=0)
