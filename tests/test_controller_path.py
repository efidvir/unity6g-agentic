"""Item 0.7: the controller path. The TeraFlowSDN adapter (u6g_adapters_southbound.tfs) and the fault proxy
(u6g-faultproxy) against a stand-in of the northbound interface of TeraFlowSDN v7.0.0 (tests/tfs_standin.py).

- The adapter reads the two ends of a link and the rules the controller holds for them, and configures both
  ends through ConfigureDevice, each rule on the end's interface.
- Each of the five failure behaviours is reproducible through the proxy, and each leads the Actuator's
  transaction engine down its path: a change of interface version, rejection, acknowledgement without effect,
  timeout and silence.
- A submission the adapter answers rejected leaves every end as it was, and one it acknowledges has set every
  end ([FW] Chapter 7: the outcome of a transaction is what the controller did)."""

import asyncio
import copy
import importlib.util
import json
import shutil
import socket
import subprocess
import threading
import time
from collections.abc import AsyncIterator, Coroutine, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml
from google.protobuf import json_format, struct_pb2
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from redis_server import Server
from test_act_runtime import (
    Translate,
    intent,
    rig,
)
from test_act_runtime import (
    server as server,  # the fixture of the state store's server
)
from tfs_standin import Standin, tfs_uuid
from u6g.act import BindingFault, Command, Reading, Seen, VersionRange
from u6g.act.adapter import load_adapter
from u6g.logic.v1 import logic_pb2
from u6g_adapters_southbound.tfs import (
    BINDING,
    DEVICE_CONFIG_SET,
    PARAMETERS,
    REFLECTS_DEVICE,
    ROLLBACK_ROUTE,
    End,
    TfsAdapter,
    link_attributes,
    parse_rules,
)
from u6g_faultproxy import FaultTable, Proxy, admin_app, load_settings, read_build_info
from u6g_faultproxy.buildinfo import BuildInfoError

ROOT = Path(__file__).resolve().parents[1]
CATALOG = ROOT / "catalog"
REFERENCE = ROOT / "examples" / "agents" / "link-assurance"
BINDING_ENTRY = CATALOG / "transport" / "binding" / "tfs-nbi" / "2.0.0.yaml"
ACM, RADIO = "/interface[name=<if>]/acm", "/interface[name=<if>]/radio"
EARLIER = {"adaptive_enabled": False, "max_modulation": "qam-256", "min_modulation": "qam-256"}
POWER = {"tx_power_dbm": 18}
REVISION = "ddd4aaf6c0ffee0000000000000000000000beef"
LINK = "link-0041"
A, B = tfs_uuid("radio-a"), tfs_uuid("radio-b")


def run(work: Coroutine[Any, Any, None]) -> None:
    asyncio.run(work)


def standin(*, earlier_a: Mapping[str, Any] | None = EARLIER) -> Standin:
    """Two emulated radios and the link between them, each end's rules as the context holds them."""
    nbi = Standin()
    rules_a: dict[str, Mapping[str, Any]] = {"/interface[name=rf1]/radio": POWER}
    if earlier_a is not None:
        rules_a["/interface[name=rf1]/acm"] = earlier_a
    nbi.add_device("radio-a", ["eth1", "rf1"], rules_a)
    nbi.add_device(
        "radio-b", ["eth1", "rf2"], {"/interface[name=rf2]/acm": EARLIER, "/interface[name=rf2]/radio": POWER}
    )
    nbi.add_link(LINK, [("radio-a", "rf1"), ("radio-b", "rf2")])
    return nbi


def acm(profile: str) -> dict[str, Any]:
    return {"min_modulation": profile, "max_modulation": profile, "adaptive_enabled": False}


def command(profile: str = "qam-64", target: str = LINK) -> Command:
    rule = {"action": "CONFIGACTION_SET", "custom": {"resource_key": ACM, "resource_value": acm(profile)}}
    return Command(DEVICE_CONFIG_SET, target, {"config_rules": [rule]})


def write_build_info(directory: Path, revision: str = REVISION) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    images = "\n".join(
        f"localhost:32000/tfs/{c}:u6g-ddd4aaf sha256:{c[:2] * 32} {revision} https://github.com/efidvir/teraflowsdn"
        for c in ("context", "device", "nbi", "service")
    )
    files = {
        "tag": "u6g-ddd4aaf",
        "deploy-files-revision": revision,
        "components": "context device service nbi",
        "deployed-at": "2026-12-02T14:23:00Z",
        "images": images,
    }
    for key, value in files.items():
        (directory / key).write_text(value + "\n")
    return directory


def settings_text(build: Path, **change: Any) -> str:
    data: dict[str, Any] = {
        "upstream": "http://nbi",
        "listen": "127.0.0.1:0",
        "admin": "127.0.0.1:0",
        "release": "7.0.0",
        "bindingEntry": str(BINDING_ENTRY.relative_to(ROOT)),
        "buildInfo": str(build),
        "buildComponent": "nbi",
        "upstreamTimeoutSeconds": 5,
    }
    data.update(change)
    return yaml.safe_dump({k: v for k, v in data.items() if v is not None})


@dataclass
class Lab:
    """The controller path of a test: the stand-in, the proxy with its faults, the adapter and the
    administration port."""

    nbi: Standin
    table: FaultTable
    proxy: Proxy
    adapter: TfsAdapter
    admin: httpx.AsyncClient
    client: httpx.AsyncClient
    """A plain client of the proxy."""

    async def arm(self, **fault: Any) -> dict[str, Any]:
        answer = await self.admin.post("/faults", json=fault)
        assert answer.status_code == 201, answer.text
        armed: dict[str, Any] = answer.json()["fault"]
        return armed

    def log(self) -> list[dict[str, Any]]:
        return [e.to_json() for e in self.table.log]


@asynccontextmanager
async def lab(
    tmp_path: Path,
    *,
    nbi: Standin | None = None,
    timeout_s: float = 2.0,
    upstream: httpx.AsyncBaseTransport | None = None,
) -> AsyncIterator[Lab]:
    nbi = nbi or standin()
    build = write_build_info(tmp_path / "tfs-build-info")
    proxy_settings = load_settings(settings_text(build), ROOT)
    table = FaultTable()
    transport = upstream or httpx.ASGITransport(app=nbi.app)
    async with httpx.AsyncClient(transport=transport, base_url=proxy_settings.upstream) as client:
        proxy = Proxy(proxy_settings, table, client)
        adapter = TfsAdapter("http://proxy", transport=httpx.ASGITransport(app=proxy), timeout_s=timeout_s)
        admin = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=admin_app(table)), base_url="http://admin"
        )
        plain = httpx.AsyncClient(transport=httpx.ASGITransport(app=proxy), base_url="http://proxy")
        try:
            yield Lab(nbi, table, proxy, adapter, admin, plain)
        finally:
            await adapter.close()
            await admin.aclose()
            await plain.aclose()


def direct(nbi: Standin, **options: Any) -> TfsAdapter:
    """The adapter on the stand-in itself, without the proxy."""
    return TfsAdapter("http://nbi", transport=httpx.ASGITransport(app=nbi.app), **options)


# The adapter on the controller


def test_a_query_reads_both_ends_under_the_catalogs_attributes() -> None:
    async def main() -> None:
        moment = datetime(2026, 12, 2, 15, 0, tzinfo=UTC)
        async with direct(standin(), wall=lambda: moment) as adapter:
            answer = await adapter.query([LINK])
            state = answer.states[LINK]
            assert state.attributes == {
                "modulation-max": "qam-256",
                "modulation-min": "qam-256",
                "modulation-profile": "qam-256",
                "tx-power": 18,
            }
            assert state.observed == moment and answer.reflects_device is False
            ends = await adapter.ends(LINK)
            assert [(e.device, e.interface) for e in ends] == [(A, "rf1"), (B, "rf2")]

    run(main())


def test_ends_that_disagree_leave_the_parameter_unknown() -> None:
    adaptive = {"min_modulation": "QPSK", "max_modulation": "qam-1024", "adaptive_enabled": True}
    a = End(A, "e-a", "rf1", {"/interface[name=rf1]/acm": json.dumps(adaptive), "/radio/tuning": "{}"})
    b = End(
        B, "e-b", "rf2", {"/interface[rf2]/modulation": json.dumps(adaptive | {"max_modulation": "qam-256"})}
    )
    assert link_attributes([a, b]) == {"modulation-min": "qpsk"}
    assert link_attributes([a]) == {"modulation-max": "qam-1024", "modulation-min": "qpsk"}
    other = End(A, "e-a", "rf1", {"/interface[name=rf9]/acm": json.dumps(EARLIER)})
    assert link_attributes([other]) == {} and link_attributes([]) == {}


def test_a_submission_configures_both_ends_on_their_interfaces() -> None:
    async def main() -> None:
        nbi = standin()
        async with direct(nbi) as adapter:
            result = await adapter.submit([command("qam-64")], "txn-1-1")
            assert result.kind == "acknowledged" and result.controller_ref == f"device/{A} device/{B}"
            assert [(device, rules, key) for device, rules, key in nbi.configured] == [
                (A, [("/interface[name=rf1]/acm", json.dumps(acm("qam-64"), sort_keys=True))], "txn-1-1"),
                (B, [("/interface[name=rf2]/acm", json.dumps(acm("qam-64"), sort_keys=True))], "txn-1-1"),
            ]
            for device, interface in (("radio-a", "rf1"), ("radio-b", "rf2")):
                assert nbi.rule(device, f"/interface[name={interface}]/acm") == acm("qam-64")
                assert nbi.radio(device, f"/interface[name={interface}]/acm") == acm("qam-64")
            state = (await adapter.query([LINK])).states[LINK]
            assert state.attributes["modulation-profile"] == "qam-64"

    run(main())


def test_a_whole_number_travels_as_an_integer() -> None:
    body = struct_pb2.Struct()
    body.update(
        {
            "config_rules": [
                {
                    "action": "CONFIGACTION_SET",
                    "custom": {"resource_key": RADIO, "resource_value": {"tx_power_dbm": 20}},
                }
            ]
        }
    )
    rules = parse_rules(json_format.MessageToDict(body))
    assert rules == [(RADIO, '{"tx_power_dbm": 20}')]
    assert parse_rules(
        {
            "config_rules": [
                {
                    "action": "CONFIGACTION_SET",
                    "custom": {"resource_key": RADIO, "resource_value": '{"tx_power_dbm": 20.5}'},
                }
            ]
        }
    ) == [(RADIO, '{"tx_power_dbm": 20.5}')]


MALFORMED: dict[str, Command] = {
    "another operation": Command("service.update", LINK, {"config_rules": []}),
    "no rule": Command(DEVICE_CONFIG_SET, LINK, {"config_rules": []}),
    "a field outside the rules": Command(DEVICE_CONFIG_SET, LINK, {"config_rules": [], "device": "x"}),
    "a rule without its action": Command(
        DEVICE_CONFIG_SET, LINK, {"config_rules": [{"custom": {"resource_key": ACM, "resource_value": {}}}]}
    ),
    "a rule that deletes": Command(
        DEVICE_CONFIG_SET,
        LINK,
        {
            "config_rules": [
                {"action": "CONFIGACTION_DELETE", "custom": {"resource_key": ACM, "resource_value": {}}}
            ]
        },
    ),
    "a value that is no object": Command(
        DEVICE_CONFIG_SET,
        LINK,
        {
            "config_rules": [
                {"action": "CONFIGACTION_SET", "custom": {"resource_key": ACM, "resource_value": [1]}}
            ]
        },
    ),
    "a value that is no JSON": Command(
        DEVICE_CONFIG_SET,
        LINK,
        {
            "config_rules": [
                {"action": "CONFIGACTION_SET", "custom": {"resource_key": ACM, "resource_value": "{"}}
            ]
        },
    ),
    "a key that is no path": Command(
        DEVICE_CONFIG_SET,
        LINK,
        {
            "config_rules": [
                {"action": "CONFIGACTION_SET", "custom": {"resource_key": "acm", "resource_value": {}}}
            ]
        },
    ),
    "an unknown link": command(target="link-9999"),
}


@pytest.mark.parametrize("bad", MALFORMED.values(), ids=MALFORMED.keys())
def test_a_command_the_adapter_cannot_carry_is_refused_before_anything_is_sent(bad: Command) -> None:
    async def main() -> None:
        nbi = standin()
        async with direct(nbi) as adapter:
            result = await adapter.submit([command("qam-16"), bad], "txn-2-1")
            assert result.kind == "rejected" and result.detail
            assert nbi.configured == []

    run(main())


def test_a_failure_of_the_device_service_leaves_the_outcome_unknown() -> None:
    async def main() -> None:
        nbi = standin()
        nbi.failing.add(B)
        async with direct(nbi) as adapter:
            with pytest.raises(BindingFault) as failed:
                await adapter.submit([command()], "txn-3-1")
            assert failed.value.reason == "ACT-TIMEOUT" and "answered 500" in failed.value.detail
            assert f"configured before it: {A} (rf1)" in failed.value.detail
            with pytest.raises(BindingFault) as unknown:
                await adapter.query(["link-9999"])
            assert unknown.value.reason == "ACT-REJECTED"

    run(main())


def test_the_interface_without_the_proxy_reports_no_version() -> None:
    async def main() -> None:
        async with direct(standin()) as adapter:
            with pytest.raises(BindingFault) as missing:
                await adapter.version()
            assert missing.value.reason == "ACT-BINDING-VERSION"
            probe = await adapter.probe()
            assert probe.reachable and probe.rollback_route == "readOnly"

    run(main())


def test_an_unreachable_controller() -> None:
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    async def main() -> None:
        async with TfsAdapter("http://nbi", transport=httpx.MockTransport(refuse)) as adapter:
            probe = await adapter.probe()
            assert not probe.reachable and "ConnectError" in probe.detail
            with pytest.raises(BindingFault) as fault:
                await adapter.version()
            assert fault.value.reason == "ACT-TIMEOUT"
            result = await adapter.submit([command()], "txn-4-1")
            assert result.kind == "rejected" and "nothing was sent" in result.detail

    run(main())


def test_the_generations_credentials_travel_with_each_request() -> None:
    seen: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"context_ids": []})

    async def main() -> None:
        basic = {"username": "u6g", "password": "secret"}
        for credentials in (basic, {"token": "t-1"}, None):
            async with TfsAdapter(
                "http://nbi", credentials, transport=httpx.MockTransport(answer)
            ) as adapter:
                assert (await adapter.probe()).reachable
        assert seen[0].headers["authorization"].startswith("Basic ")
        assert seen[1].headers["authorization"] == "Bearer t-1"
        assert "authorization" not in seen[2].headers

    run(main())
    for wrong in ({"user": "u6g"}, {"token": "t", "password": "p"}):
        with pytest.raises(ValueError, match="credentials"):
            TfsAdapter("http://nbi", wrong)
    with pytest.raises(ValueError, match="endpoint"):
        TfsAdapter("nbi:8080")


def test_the_adapter_is_the_one_the_catalog_names() -> None:
    entry = yaml.safe_load(BINDING_ENTRY.read_text())
    assert BINDING == f"{entry['id']}@{entry['version']}"
    assert ROLLBACK_ROUTE == entry["rollbackRoute"] and REFLECTS_DEVICE == entry["stateReflectsDevice"]
    assert DEVICE_CONFIG_SET in entry["operations"]
    assert load_adapter(entry["adapter"]) is TfsAdapter
    for name, (domain, fields) in PARAMETERS.items():
        parameter = yaml.safe_load((CATALOG / "transport" / "param" / name / "1.0.0.yaml").read_text())
        realization = parameter["teraflowsdn"]
        assert realization["resourceKey"] == f"/interface[name=<if>]/{domain}", name
        assert all(field in realization["field"] for field in fields), name
        assert BINDING in parameter["setBy"]


def test_the_reference_agents_translation_configures_the_link() -> None:
    """The Translate logic of the reference agent and the adapter agree on the command's form."""
    spec = importlib.util.spec_from_file_location("reference_act", REFERENCE / "link_assurance" / "act.py")
    assert spec is not None and spec.loader is not None
    reference = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(reference)
    envelope = {"targets": [LINK], "parameters": {"profile": "qam-16", "powerDbm": 21}}
    request = logic_pb2.TranslateRequest(
        intent_envelope=json.dumps(envelope).encode(), permitted_operations=[DEVICE_CONFIG_SET]
    )
    request.target_state.add(object=LINK)

    async def main() -> None:
        answer = await reference.Translator().translate(request)
        commands = [
            Command(c.operation, c.target, json_format.MessageToDict(c.body), c.order)
            for c in answer.commands
        ]
        nbi = standin()
        async with direct(nbi) as adapter:
            assert (await adapter.submit(commands, "txn-r-1")).kind == "acknowledged"
            state = (await adapter.query([LINK])).states[LINK].attributes
            assert state == {
                "modulation-max": "qam-16",
                "modulation-min": "qam-16",
                "modulation-profile": "qam-16",
                "tx-power": 21,
            }
            assert nbi.radio("radio-b", "/interface[name=rf2]/radio") == {"tx_power_dbm": 21}

    run(main())


# Through the proxy


def test_the_proxy_forwards_and_reports_the_controllers_version(tmp_path: Path) -> None:
    async def main() -> None:
        async with lab(tmp_path) as path:
            version = await path.adapter.version()
            assert version.version == "7.0.0" and version.detail == f"build {REVISION}"
            assert VersionRange.parse(yaml.safe_load(BINDING_ENTRY.read_text())["versions"]).accepts(
                version.version
            )
            answer = await path.client.get("/u6g/version")
            data = answer.json()
            assert data["binding"] == BINDING and data["versions"] == ">=7.0 <8.0"
            assert data["build"]["image"] == "localhost:32000/tfs/nbi:u6g-ddd4aaf"
            assert (await path.adapter.query([LINK])).states[LINK].attributes[
                "modulation-profile"
            ] == "qam-256"
            assert (await path.adapter.submit([command()], "txn-5-1")).kind == "acknowledged"
            puts = [e for e in path.log() if e["method"] == "PUT"]
            assert [(e["forwarded"], e["upstream"], e["idempotencyKey"]) for e in puts] == [
                (True, 200, "txn-5-1")
            ] * 2
            assert all(e["fault"] is None for e in path.log())

    run(main())


def test_a_rejection_is_answered_without_reaching_the_controller(tmp_path: Path) -> None:
    async def main() -> None:
        async with lab(tmp_path) as path:
            fault = await path.arm(
                behavior="reject",
                methods=["PUT"],
                path="/tfs-api/device/*",
                count=1,
                status=409,
                message="busy",
            )
            result = await path.adapter.submit([command()], "txn-6-1")
            assert result.kind == "rejected" and "answered 409" in result.detail and "busy" in result.detail
            assert path.nbi.configured == []
            (entry,) = [e for e in path.log() if e["method"] == "PUT"]
            assert (entry["fault"], entry["behavior"], entry["forwarded"], entry["answered"]) == (
                fault["id"],
                "reject",
                False,
                409,
            )
            assert (await path.adapter.submit([command()], "txn-6-2")).kind == "acknowledged"

    run(main())


def test_a_refusal_at_the_second_end_restores_the_first(tmp_path: Path) -> None:
    async def main() -> None:
        async with lab(tmp_path) as path:
            await path.arm(
                behavior="reject",
                methods=["PUT"],
                path=f"/tfs-api/device/{B}",
                count=1,
                status=400,
                message="no",
            )
            result = await path.adapter.submit([command("qam-16")], "txn-7-1")
            assert result.kind == "rejected" and "restored" in result.detail
            assert path.nbi.rule("radio-a", "/interface[name=rf1]/acm") == EARLIER
            assert path.nbi.radio("radio-a", "/interface[name=rf1]/acm") == EARLIER
            assert path.nbi.rule("radio-b", "/interface[name=rf2]/acm") == EARLIER
            keys = [key for _, _, key in path.nbi.configured]
            assert keys == ["txn-7-1", "txn-7-1-restore"]

    run(main())


def test_a_restore_that_cannot_be_made_reports_that_the_ends_may_disagree(tmp_path: Path) -> None:
    async def main() -> None:
        async with lab(tmp_path, nbi=standin(earlier_a=None)) as path:
            await path.arm(
                behavior="reject",
                methods=["PUT"],
                path=f"/tfs-api/device/{B}",
                count=1,
                status=400,
                message="no",
            )
            with pytest.raises(BindingFault) as fault:
                await path.adapter.submit([command("qam-16")], "txn-8-1")
            assert fault.value.reason == "ACT-REJECTED" and "may disagree" in fault.value.detail
            assert path.nbi.rule("radio-a", "/interface[name=rf1]/acm") == acm("qam-16")

    run(main())


@pytest.mark.parametrize("forward", [True, False])
def test_a_timeout_answers_504_after_its_delay(tmp_path: Path, forward: bool) -> None:
    async def main() -> None:
        async with lab(tmp_path) as path:
            await path.arm(
                behavior="timeout",
                methods=["PUT"],
                path="/tfs-api/device/*",
                count=1,
                delaySeconds=0.05,
                forward=forward,
            )
            result = await path.adapter.submit([command()], "txn-9-1")
            assert result.kind == "timeout" and "answered 504" in result.detail
            assert len(path.nbi.configured) == (1 if forward else 0)
            (entry,) = [e for e in path.log() if e["fault"]]
            assert (entry["behavior"], entry["forwarded"], entry["answered"]) == ("timeout", forward, 504)
            assert entry["upstream"] == (200 if forward else None)

    run(main())


def test_silence_holds_the_request_until_the_adapter_gives_up(tmp_path: Path) -> None:
    async def main() -> None:
        async with lab(tmp_path, timeout_s=0.2) as path:
            await path.arm(
                behavior="silence",
                methods=["PUT"],
                path="/tfs-api/device/*",
                count=1,
                holdSeconds=60,
                forward=False,
            )
            result = await path.adapter.submit([command()], "txn-10-1")
            assert result.kind == "timeout" and "no answer within 0.2 s" in result.detail
            assert path.nbi.configured == []
            (entry,) = [e for e in path.log() if e["fault"]]
            assert (entry["behavior"], entry["answered"]) == ("silence", None)
            await path.arm(
                behavior="silence",
                methods=["GET"],
                path="/tfs-api/link/*",
                count=1,
                holdSeconds=0.01,
                forward=True,
            )
            with pytest.raises(BindingFault) as fault:
                await path.adapter.query([LINK])
            assert fault.value.reason == "ACT-TIMEOUT" and "answered 504" in fault.value.detail

    run(main())


def test_a_version_change_is_reported_for_its_count(tmp_path: Path) -> None:
    async def main() -> None:
        async with lab(tmp_path) as path:
            await path.arm(behavior="versionChange", count=1, version="8.0.0")
            changed = await path.adapter.version()
            assert changed.version == "8.0.0" and not VersionRange.parse(">=7.0 <8.0").accepts(
                changed.version
            )
            assert (await path.adapter.version()).version == "7.0.0"
            (entry, after) = [e for e in path.log() if e["path"] == "/u6g/version"]
            assert entry["behavior"] == "versionChange" and after["fault"] is None

    run(main())


def test_an_acknowledgement_without_effect_changes_nothing(tmp_path: Path) -> None:
    async def main() -> None:
        async with lab(tmp_path) as path:
            await path.arm(behavior="ackWithoutEffect", methods=["PUT"], path="/tfs-api/device/*", count=3)
            result = await path.adapter.submit([command()], "txn-11-1")
            assert result.kind == "acknowledged" and path.nbi.configured == []
            assert (await path.adapter.query([LINK])).states[LINK].attributes[
                "modulation-profile"
            ] == "qam-256"
            answer = await path.client.put(f"/tfs-api/device/{A}", json={})
            assert answer.status_code == 200
            assert answer.json() == {"device_uuid": {"uuid": A}}

    run(main())


ARMING_ERRORS: dict[str, dict[str, Any]] = {
    "no behavior": {"count": 1},
    "an unknown behavior": {"behavior": "drop", "count": 1},
    "a missing field": {"behavior": "reject", "methods": ["PUT"], "path": "/x", "count": 1, "status": 409},
    "an unknown field": {"behavior": "versionChange", "count": 1, "version": "8.0.0", "path": "/x"},
    "a zero count": {"behavior": "versionChange", "count": 0, "version": "8.0.0"},
    "a refusal that is no 4xx": {
        "behavior": "reject",
        "methods": ["PUT"],
        "path": "/x",
        "count": 1,
        "status": 500,
        "message": "m",
    },
    "a negative delay": {
        "behavior": "timeout",
        "methods": ["PUT"],
        "path": "/x",
        "count": 1,
        "delaySeconds": -1,
        "forward": True,
    },
    "a path that is no path": {"behavior": "ackWithoutEffect", "methods": ["PUT"], "path": "x", "count": 1},
    "an acknowledged read": {"behavior": "ackWithoutEffect", "methods": ["GET"], "path": "/x", "count": 1},
    "an unknown method": {"behavior": "ackWithoutEffect", "methods": ["BREW"], "path": "/x", "count": 1},
    "a forward that is no flag": {
        "behavior": "silence",
        "methods": ["PUT"],
        "path": "/x",
        "count": None,
        "holdSeconds": 1,
        "forward": "yes",
    },
}


@pytest.mark.parametrize("wrong", ARMING_ERRORS.values(), ids=ARMING_ERRORS.keys())
def test_a_fault_with_a_wrong_field_is_refused_with_its_diagnostic(
    tmp_path: Path, wrong: dict[str, Any]
) -> None:
    async def main() -> None:
        async with lab(tmp_path) as path:
            answer = await path.admin.post("/faults", json=wrong)
            assert answer.status_code == 400 and answer.json()["message"]
            assert (await path.admin.get("/faults")).json() == {"faults": []}

    run(main())


def test_the_administration_port_lists_clears_and_logs(tmp_path: Path) -> None:
    async def main() -> None:
        async with lab(tmp_path) as path:
            assert (await path.admin.get("/healthz")).json() == {"status": "ok"}
            assert (await path.admin.post("/faults", content=b"{")).status_code == 400
            first = await path.arm(behavior="versionChange", count=None, version="9.1.0")
            second = await path.arm(
                behavior="ackWithoutEffect", methods=["POST", "PUT"], path="/tfs-api/*", count=3
            )
            listed = (await path.admin.get("/faults")).json()["faults"]
            assert [f["id"] for f in listed] == [first["id"], second["id"]]
            assert listed[1]["left"] == 3 and listed[0]["left"] is None
            assert (await path.admin.delete(f"/faults/{first['id']}")).json() == {"cleared": 1}
            assert (await path.admin.delete(f"/faults/{first['id']}")).status_code == 404
            await path.adapter.probe()
            assert (await path.admin.get("/log")).json()["entries"][0]["path"] == "/tfs-api/context_ids"
            assert (await path.admin.delete("/log")).json() == {"cleared": 1}
            assert (await path.admin.delete("/faults")).json() == {"cleared": 1}
            assert (await path.admin.get("/faults")).json() == {"faults": []}
            unknown = await path.client.get("/u6g/faults")
            assert unknown.status_code == 404

    run(main())


def test_an_unreadable_build_record_answers_503(tmp_path: Path) -> None:
    async def main() -> None:
        async with lab(tmp_path) as path:
            (tmp_path / "tfs-build-info" / "images").write_text(
                "localhost:32000/tfs/nbi:u6g-ddd4aaf sha256:1\n"
            )
            with pytest.raises(BindingFault) as fault:
                await path.adapter.version()
            assert fault.value.reason == "ACT-TIMEOUT" and "answered 503" in fault.value.detail

    run(main())


def test_a_controller_the_proxy_cannot_reach_is_answered_502(tmp_path: Path) -> None:
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    async def main() -> None:
        async with lab(tmp_path, upstream=httpx.MockTransport(refuse)) as path:
            with pytest.raises(BindingFault) as fault:
                await path.adapter.query([LINK])
            assert fault.value.reason == "ACT-TIMEOUT" and "answered 502" in fault.value.detail
            result = await path.adapter.submit([command()], "txn-12-1")
            assert result.kind == "rejected" and "nothing was sent" in result.detail
            assert not (await path.adapter.probe()).reachable
            assert (await path.adapter.version()).version == "7.0.0"

    run(main())


def test_the_images_requirements_are_those_of_the_lock() -> None:
    """services/faultproxy/requirements.lock, which the image installs, follows uv.lock."""
    uv = shutil.which("uv")
    if uv is None:
        pytest.skip("uv is not installed")
    command = [uv, "export", "--frozen", "--no-dev", "--no-emit-workspace"]
    for package in ("u6g-faultproxy", "u6g-adapters-southbound", "u6g-adapters-sources"):
        command += ["--package", package]
    found = subprocess.run(command, capture_output=True, text=True, check=True, cwd=ROOT)  # noqa: S603 - uv, from the PATH

    def pins(text: str) -> list[str]:
        return [line for line in text.splitlines() if line.strip() and not line.strip().startswith("#")]

    assert pins(found.stdout) == pins((ROOT / "services" / "faultproxy" / "requirements.lock").read_text())


def test_the_images_build_backend_is_locked_with_its_hashes() -> None:
    """services/faultproxy/build-requirements.lock, which the image's build stage installs, pins a version of
    each build requirement of the platform's four packages that the requirement accepts, and each pin carries
    its hashes."""
    import tomllib

    from packaging.requirements import Requirement

    lock = (ROOT / "services" / "faultproxy" / "build-requirements.lock").read_text()
    blocks = [b for b in lock.split("\n") if b and not b.startswith(("#", " "))]
    pins = {b.split("==")[0]: b.split("==")[1].split()[0] for b in blocks}
    hashed = {
        name: lock.split(f"{name}=={version}", 1)[1].split("\n# ", 1)[0].count("--hash=sha256:")
        for name, version in pins.items()
    }
    assert pins and all(count >= 1 for count in hashed.values()), hashed
    for folder in ("runtime/python", "adapters/southbound", "adapters/sources", "services/faultproxy"):
        project = tomllib.loads((ROOT / folder / "pyproject.toml").read_text())
        for text in project["build-system"]["requires"]:
            requirement = Requirement(text)
            assert requirement.name in pins, f"{folder} builds with {requirement.name}, which the lock lacks"
            assert pins[requirement.name] in requirement.specifier, f"{folder}: {text}"


# The proxy's settings and record


def test_the_settings_refuse_a_release_outside_the_bindings_versions(tmp_path: Path) -> None:
    build = write_build_info(tmp_path / "info")
    found = load_settings(settings_text(build), ROOT)
    assert found.binding.reference == BINDING and found.release == "7.0.0"
    assert found.binding.controller == "teraflowsdn" and found.binding.interface == "tfs-nbi"
    with pytest.raises(ValueError, match="outside"):
        load_settings(settings_text(build, release="8.0.0"), ROOT)
    with pytest.raises(ValueError, match="missing"):
        load_settings(settings_text(build, buildComponent=None), ROOT)
    with pytest.raises(ValueError, match="unknown"):
        load_settings(settings_text(build, extra=1), ROOT)
    with pytest.raises(ValueError, match="different ports"):
        load_settings(settings_text(build, listen="0.0.0.0:8080", admin="0.0.0.0:8080"), ROOT)
    with pytest.raises(ValueError, match="host:port"):
        load_settings(settings_text(build, listen="8080"), ROOT)
    with pytest.raises(ValueError, match="positive"):
        load_settings(settings_text(build, upstreamTimeoutSeconds=0), ROOT)
    with pytest.raises(ValueError, match="ControllerBinding"):
        load_settings(settings_text(build, bindingEntry="catalog/transport/area.yaml"), ROOT)


def test_the_build_record_names_the_revision_of_each_image(tmp_path: Path) -> None:
    record = read_build_info(write_build_info(tmp_path / "info"))
    assert record.components == ("context", "device", "service", "nbi")
    assert record.image("nbi").revision == REVISION and record.image("nbi").component == "nbi"
    (tmp_path / "info" / "deployed-at").write_text("\n")
    with pytest.raises(BuildInfoError, match="deployed-at is empty"):
        read_build_info(tmp_path / "info")
    with pytest.raises(BuildInfoError, match="tag"):
        read_build_info(tmp_path / "absent")
    with pytest.raises(BuildInfoError, match="one expected"):
        read_build_info(write_build_info(tmp_path / "again")).image("pathcomp")


# [FW] Chapter 7: what the adapter answers is what the controller did

BEHAVIOR = st.sampled_from(["none", "reject", "failing", "ack", "timeout"])


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    at_a=BEHAVIOR,
    at_b=BEHAVIOR,
    earlier_a=st.booleans(),
    profile=st.sampled_from(["qpsk", "qam-64", "qam-1024"]),
)
def test_fw_ch7_a_rejected_submission_leaves_every_end_as_it_was(
    tmp_path: Path, at_a: str, at_b: str, earlier_a: bool, profile: str
) -> None:
    """Whatever each end meets, rejected means every end holds its earlier rule, in the context and on the
    radio, and acknowledged means every end holds the new one or the proxy acknowledged without effect."""

    async def main() -> None:
        nbi = standin(earlier_a=EARLIER if earlier_a else None)
        async with lab(tmp_path, nbi=nbi) as path:
            for device, behavior in ((A, at_a), (B, at_b)):
                where = f"/tfs-api/device/{device}"
                if behavior == "reject":
                    await path.arm(
                        behavior="reject", methods=["PUT"], path=where, count=1, status=409, message="m"
                    )
                elif behavior == "timeout":
                    await path.arm(
                        behavior="timeout",
                        methods=["PUT"],
                        path=where,
                        count=1,
                        delaySeconds=0,
                        forward=False,
                    )
                elif behavior == "ack":
                    await path.arm(behavior="ackWithoutEffect", methods=["PUT"], path=where, count=1)
                elif behavior == "failing":
                    path.nbi.failing.add(device)
            before = {
                device: (path.nbi.rule(name, key), path.nbi.radio(name, key))
                for device, name, key in (
                    (A, "radio-a", "/interface[name=rf1]/acm"),
                    (B, "radio-b", "/interface[name=rf2]/acm"),
                )
            }
            try:
                result = await path.adapter.submit([command(profile)], "txn-p-1")
            except BindingFault:
                return
            after = {
                A: (
                    path.nbi.rule("radio-a", "/interface[name=rf1]/acm"),
                    path.nbi.radio("radio-a", "/interface[name=rf1]/acm"),
                ),
                B: (
                    path.nbi.rule("radio-b", "/interface[name=rf2]/acm"),
                    path.nbi.radio("radio-b", "/interface[name=rf2]/acm"),
                ),
            }
            if result.kind == "rejected":
                assert after == before
            elif result.kind == "acknowledged":
                for device, behavior in ((A, at_a), (B, at_b)):
                    expected = before[device] if behavior == "ack" else (acm(profile), acm(profile))
                    assert after[device] == expected

    run(main())


# Through the Actuator's transaction engine


class Radios:
    """The agent's Monitoring System as VerifyRead serves it: what the radios at the link's ends run."""

    def __init__(self, nbi: Standin) -> None:
        self.nbi = nbi

    def state(self, target: str) -> dict[str, Any]:
        link = self.nbi.links[tfs_uuid(target)]
        profiles, powers = set(), set()
        for end in link["link_endpoint_ids"]:
            device = end["device_id"]["device_uuid"]["uuid"]
            name = next(
                e["name"]
                for e in self.nbi.devices[device]["device_endpoints"]
                if e["endpoint_id"]["endpoint_uuid"]["uuid"] == end["endpoint_uuid"]["uuid"]
            )
            radio = self.nbi.radios[device]
            profiles.add(radio.get(f"/interface[name={name}]/acm", {}).get("min_modulation"))
            powers.add(radio.get(f"/interface[name={name}]/radio", {}).get("tx_power_dbm"))
        state: dict[str, Any] = {"link-state": "up"}
        if len(profiles) == 1:
            state["modulation"] = profiles.pop()
        if len(powers) == 1:
            state["tx-power"] = powers.pop()
        return state

    async def read(
        self,
        target: str,
        metrics: Sequence[str],
        *,
        since: datetime | None,
        within_s: float,
        transaction: str,
        traceparent: str | None = None,
    ) -> Reading:
        await asyncio.sleep(0.01)
        moment = datetime.now(UTC)
        event = max(moment, since) if since is not None else moment
        state = self.state(target)
        seen = {m: Seen(f"obs-{target}-{m}", state[m], event) for m in metrics if m in state}
        return Reading(seen, tuple(m for m in metrics if m not in seen))


def tfs_translation(request: logic_pb2.TranslateRequest) -> logic_pb2.TranslateResponse:
    """Translate as the reference agent writes it: the catalog's rule of each parameter."""
    parameters = json.loads(request.intent_envelope)["parameters"]
    rules: list[Any] = []
    if "profile" in parameters:
        rules.append(
            {
                "action": "CONFIGACTION_SET",
                "custom": {"resource_key": ACM, "resource_value": acm(parameters["profile"])},
            }
        )
    if "powerDbm" in parameters:
        value = {"tx_power_dbm": parameters["powerDbm"]}
        rules.append(
            {"action": "CONFIGACTION_SET", "custom": {"resource_key": RADIO, "resource_value": value}}
        )
    body = struct_pb2.Struct()
    body.update({"config_rules": rules})
    target = request.target_state[0].object
    return logic_pb2.TranslateResponse(
        commands=[logic_pb2.Command(operation=DEVICE_CONFIG_SET, target=target, body=body)]
    )


PATHS: dict[str, tuple[dict[str, Any] | None, str, str, int]] = {
    "no fault": (None, "acknowledgedVerified", "ACT-OK", 2),
    "versionChange": (
        {"behavior": "versionChange", "count": None, "version": "8.0.0"},
        "rejected",
        "ACT-BINDING-VERSION",
        0,
    ),
    "reject": (
        {
            "behavior": "reject",
            "methods": ["PUT"],
            "path": "/tfs-api/device/*",
            "count": None,
            "status": 409,
            "message": "m",
        },
        "rejected",
        "ACT-REJECTED",
        0,
    ),
    "ackWithoutEffect": (
        {"behavior": "ackWithoutEffect", "methods": ["PUT"], "path": "/tfs-api/device/*", "count": 2},
        "acknowledgedVerified",
        "ACT-OK",
        2,
    ),
    "timeout": (
        {
            "behavior": "timeout",
            "methods": ["PUT"],
            "path": f"/tfs-api/device/{B}",
            "count": 1,
            "delaySeconds": 0,
            "forward": True,
        },
        "acknowledgedVerified",
        "ACT-OK",
        2,
    ),
    "silence": (
        {
            "behavior": "silence",
            "methods": ["PUT"],
            "path": "/tfs-api/device/*",
            "count": 1,
            "holdSeconds": 30,
            "forward": False,
        },
        "acknowledgedVerified",
        "ACT-OK",
        2,
    ),
}


@pytest.mark.parametrize("fault, outcome, reason, configured", PATHS.values(), ids=PATHS.keys())
def test_each_behaviour_leads_the_transaction_engine_down_its_path(
    server: Server, tmp_path: Path, fault: dict[str, Any] | None, outcome: str, reason: str, configured: int
) -> None:
    """Through the proxy and the adapter, as Section 12.1 has it: a version outside the range is refused
    before anything is sent; rejections are retried, then close rejected; an acknowledgement without effect is
    not verified, read back and retried; after a timeout or silence the engine reads back first, and verifies
    what applied or submits again what did not."""

    async def main() -> None:
        async with lab(tmp_path, timeout_s=0.2) as path:
            if fault is not None:
                await path.arm(**copy.deepcopy(fault))
            translate = Translate()
            translate.answer = tfs_translation
            adapter: Any = path.adapter
            async with rig(server, controller=adapter, translate=translate, read_back=Radios(path.nbi)) as r:
                await r.send(await intent(LINK))
                await r.settle()
                (feedback,) = r.feedback()
                assert (feedback["outcome"], feedback["reasonCode"]) == (outcome, reason), feedback
            assert len(path.nbi.configured) == configured
            expected = "qam-64" if outcome == "acknowledgedVerified" else "qam-256"
            for name, interface in (("radio-a", "rf1"), ("radio-b", "rf2")):
                assert path.nbi.radio(name, f"/interface[name={interface}]/acm") == acm(expected)

    run(main())


# The proxy's process


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


@contextmanager
def served(app: Any) -> Iterator[str]:
    """An application on a port of its own, served by uvicorn in a thread; its address."""
    import uvicorn
    from u6g_faultproxy.__main__ import bind

    listener = bind(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(app, lifespan="off", log_level="warning"))
    thread = threading.Thread(target=lambda: asyncio.run(server.serve(sockets=[listener])))
    thread.start()
    try:
        for _ in range(500):
            if server.started:
                break
            time.sleep(0.01)
        yield f"http://127.0.0.1:{listener.getsockname()[1]}"
    finally:
        server.should_exit = True
        thread.join(timeout=30)


@contextmanager
def proxy_process(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, **change: Any) -> Iterator[Any]:
    """The proxy as its process runs it, __main__.serve() in a thread of its own, on two free ports of the
    settings; its settings."""
    import u6g_faultproxy.__main__ as entry

    text = settings_text(
        write_build_info(tmp_path / "info"),
        **{"listen": f"127.0.0.1:{free_port()}", "admin": f"127.0.0.1:{free_port()}", **change},
    )
    proxy_settings = load_settings(text, ROOT)
    servers: list[Any] = []
    make = entry.server

    def capture(*args: Any, **options: Any) -> Any:
        found = make(*args, **options)
        servers.append(found)
        return found

    monkeypatch.setattr(entry, "server", capture)
    thread = threading.Thread(target=lambda: asyncio.run(entry.serve(proxy_settings)))
    thread.start()
    try:
        for _ in range(500):
            if servers and servers[0].started:
                break
            time.sleep(0.01)
        yield proxy_settings
    finally:
        for found in servers:
            found.should_exit = True
        thread.join(timeout=30)


def test_the_proxy_waits_for_a_slow_controller_as_long_as_its_settings_allow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Through __main__.serve(), as the proxy's process runs: a controller that answers after 5.5 s, beyond
    httpx's default of 5 s, is awaited under upstreamTimeoutSeconds 10 and answered 200."""
    from starlette.applications import Starlette
    from starlette.requests import Request
    from starlette.responses import JSONResponse, Response
    from starlette.routing import Route

    async def slow(request: Request) -> Response:
        await asyncio.sleep(5.5)
        return JSONResponse({"context_ids": []})

    controller = Starlette(routes=[Route("/tfs-api/context_ids", slow)])
    with (
        served(controller) as upstream,
        proxy_process(tmp_path, monkeypatch, upstream=upstream, upstreamTimeoutSeconds=10) as proxy,
    ):
        host, port = proxy.listen
        started = time.monotonic()
        answer = httpx.get(f"http://{host}:{port}/tfs-api/context_ids", timeout=20)
        assert answer.status_code == 200 and answer.json() == {"context_ids": []}
        assert 5.5 <= time.monotonic() - started < 9


def test_one_server_serves_the_proxy_and_its_administration_port_over_tcp(tmp_path: Path) -> None:
    """The two ports of one process, the application dispatching on the port; a held request ends when its
    client leaves."""
    from u6g_faultproxy.__main__ import bind, server

    async def main() -> None:
        nbi = standin()
        proxy_settings = load_settings(settings_text(write_build_info(tmp_path / "info")), ROOT)
        listeners = [bind(proxy_settings.listen), bind(proxy_settings.admin)]
        port, admin_port = (int(s.getsockname()[1]) for s in listeners)
        table = FaultTable()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=nbi.app), base_url="http://nbi"
        ) as upstream:
            served = server(proxy_settings, upstream, table, admin_port)
            served.config.log_level = "warning"
            serving = asyncio.create_task(served.serve(sockets=listeners))
            try:
                for _ in range(500):
                    if served.started:
                        break
                    await asyncio.sleep(0.01)
                async with (
                    httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as proxy,
                    httpx.AsyncClient(base_url=f"http://127.0.0.1:{admin_port}") as admin,
                ):
                    assert (await proxy.get("/u6g/version")).json()["version"] == "7.0.0"
                    assert (await admin.get("/healthz")).json() == {"status": "ok"}
                    assert (await proxy.get("/faults")).status_code == 404
                    armed = await admin.post(
                        "/faults",
                        json={
                            "behavior": "silence",
                            "methods": ["PUT"],
                            "path": "/tfs-api/device/*",
                            "count": 1,
                            "holdSeconds": 30,
                            "forward": False,
                        },
                    )
                    assert armed.status_code == 201
                    with pytest.raises(httpx.ReadTimeout):
                        await proxy.put(f"/tfs-api/device/{A}", json={}, timeout=0.3)
                    for _ in range(100):
                        if any(e.fault for e in table.log):
                            break
                        await asyncio.sleep(0.02)
                    (entry,) = [e for e in table.log if e.fault]
                    assert entry.answered is None and nbi.configured == []
            finally:
                served.should_exit = True
                await serving

    run(main())


def lab_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, nbi: Standin, *extra: str
) -> tuple[int, list[str]]:
    """The lab check of deploy/lab/controller, run as in the lab, in this process's main thread: over TCP,
    through the proxy's process (__main__.serve()) in front of the stand-in, and to the stand-in itself for
    its setup and teardown; its exit status and its lines."""
    import contextlib
    import io

    spec = importlib.util.spec_from_file_location(
        "lab_check", ROOT / "deploy" / "lab" / "controller" / "check.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    out = io.StringIO()
    with served(nbi.app) as upstream, proxy_process(tmp_path, monkeypatch, upstream=upstream) as proxy:
        (host, port), (_, admin_port) = proxy.listen, proxy.admin
        arguments = [
            *("--proxy", f"http://{host}:{port}", "--admin", f"http://{host}:{admin_port}"),
            *("--nbi", upstream, "--timeout", "2", "--binding", str(BINDING_ENTRY)),
            *extra,
        ]
        with contextlib.redirect_stdout(out):
            code = module.main(arguments)
    return code, out.getvalue().splitlines()


def checked(printed: list[str]) -> list[str]:
    return [line for line in printed if line.startswith(("PASS ", "FAIL "))]


def test_the_lab_check_passes_against_the_stand_in(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    nbi = Standin()
    code, printed = lab_check(tmp_path, monkeypatch, nbi)
    assert code == 0, "\n".join(printed)
    assert json.loads(printed[-1]) == {"checks": 15, "failed": []}
    assert all(line.startswith("PASS ") for line in checked(printed))
    assert checked(printed)[-1] == (
        "PASS teardown: removals {'u6g-check-link': 200, 'u6g-check-radio-a': 200, "
        "'u6g-check-radio-b': 200}, left []"
    )
    assert nbi.devices == {} and nbi.links == {}


def test_the_lab_check_needs_the_context_and_topology_admin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    nbi = Standin(admin=False)
    heard: list[tuple[str, str]] = []
    nbi.listeners.append(lambda method, path: heard.append((method, path)))
    code, printed = lab_check(tmp_path, monkeypatch, nbi)
    assert code == 1
    assert checked(printed)[-1].startswith(
        "FAIL setup: the topology admin of the context admin answered 500: TeraFlowSDN stores a device"
    )
    assert not [h for h in heard if h[0] in ("POST", "DELETE")], "nothing added, nothing removed"
    assert json.loads(printed[-1]) == {"checks": 4, "failed": ["setup"]}


def test_the_lab_check_leaves_objects_it_finds_before_its_setup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    nbi = Standin()
    nbi.add_device("u6g-check-radio-b", ["rf2"], {})
    code, printed = lab_check(tmp_path, monkeypatch, nbi)
    assert code == 1
    assert (
        checked(printed)[-1] == "FAIL setup: found before the setup, left as they are: ['u6g-check-radio-b']"
    )
    assert list(nbi.devices) == [tfs_uuid("u6g-check-radio-b")] and nbi.links == {}
    assert json.loads(printed[-1]) == {"checks": 4, "failed": ["setup"]}


def test_a_removal_the_controller_refuses_fails_the_teardown_and_the_others_are_made(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    nbi = Standin()
    nbi.undeletable.add(tfs_uuid("u6g-check-radio-a"))
    code, printed = lab_check(tmp_path, monkeypatch, nbi)
    assert code == 1
    assert checked(printed)[-1] == (
        "FAIL teardown: removals {'u6g-check-link': 200, 'u6g-check-radio-a': 500, "
        "'u6g-check-radio-b': 200}, left ['u6g-check-radio-a']"
    )
    assert list(nbi.devices) == [tfs_uuid("u6g-check-radio-a")] and nbi.links == {}
    assert json.loads(printed[-1])["failed"] == ["teardown"]


def test_a_post_of_the_setup_without_an_answer_is_reported_with_its_late_effect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """TeraFlowSDN goes on with a request whose client gave up: the setup fails, and the check says how late a
    radio can still come."""
    nbi = Standin()

    def slow(method: str, path: str) -> None:
        if method == "POST" and path == "/tfs-api/devices":
            time.sleep(0.6)

    nbi.listeners.append(slow)
    code, printed = lab_check(tmp_path, monkeypatch, nbi, "--nbi-timeout", "0.3")
    assert code == 1
    assert any(line.startswith("FAIL setup: POST /tfs-api/devices: ReadTimeout") for line in printed)
    assert (
        "a POST of the setup went without an answer: TeraFlowSDN can still add a radio up to 600 s later; "
        "GET /tfs-api/device_ids and /tfs-api/link_ids show it"
    ) in printed


def test_sigint_during_the_teardown_is_noted_and_the_teardown_goes_to_its_end(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SIGINT, as from a person in the pod, while the teardown removes the link: noted, and the removals, the
    lists and the summary follow."""
    import os
    import signal

    nbi = Standin()
    sent: list[str] = []

    def interrupt(method: str, path: str) -> None:
        if method == "DELETE" and path.startswith("/tfs-api/link/") and not sent:
            sent.append(path)
            os.kill(os.getpid(), signal.SIGINT)

    nbi.listeners.append(interrupt)
    before = signal.getsignal(signal.SIGINT)
    code, printed = lab_check(tmp_path, monkeypatch, nbi)
    assert code == 0 and sent, printed
    assert "SIGINT during the teardown, which goes on" in printed
    assert checked(printed)[-1].startswith("PASS teardown:")
    assert json.loads(printed[-1]) == {"checks": 15, "failed": []}
    assert nbi.devices == {} and nbi.links == {}
    assert signal.getsignal(signal.SIGINT) is before


def test_sigterm_during_a_post_of_the_setup_reports_its_late_effect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SIGTERM while the setup's POST of the radios waits for its answer: the POST may still reach
    TeraFlowSDN, so the check says how late a radio can come, and removes what it added."""
    import os
    import signal

    nbi = Standin()
    sent: list[str] = []

    def terminate(method: str, path: str) -> None:
        if method == "POST" and path == "/tfs-api/devices" and not sent:
            sent.append(path)
            os.kill(os.getpid(), signal.SIGTERM)
            time.sleep(0.3)

    nbi.listeners.append(terminate)
    before = signal.getsignal(signal.SIGTERM)
    try:
        code, printed = lab_check(tmp_path, monkeypatch, nbi)
    finally:
        signal.signal(signal.SIGTERM, before)
    late = (
        "a POST of the setup went without an answer: TeraFlowSDN can still add a radio up to 600 s later; "
        "GET /tfs-api/device_ids and /tfs-api/link_ids show it"
    )
    assert code == 1 and sent
    assert "FAIL the run: stopped by a signal before its end; the teardown runs" in printed
    assert late in printed and printed.index(late) < printed.index(checked(printed)[-1])
    assert checked(printed)[-1].startswith("PASS teardown:")


def test_a_late_effect_is_reported_where_the_teardown_cannot_read_the_lists(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A POST of the setup without an answer, then lists the interface does not give: the teardown fails, and
    the check still says how late a radio can come."""
    nbi = Standin()
    removed: list[str] = []

    def slow_then_unlisted(method: str, path: str) -> None:
        if method == "POST" and path == "/tfs-api/devices":
            time.sleep(0.6)
        if method == "DELETE":
            removed.append(path)
        if method == "GET" and path.endswith("_ids") and removed:
            raise RuntimeError("the lists are not given")

    nbi.listeners.append(slow_then_unlisted)
    code, printed = lab_check(tmp_path, monkeypatch, nbi, "--nbi-timeout", "0.3")
    assert code == 1 and removed
    assert any(line.startswith("a POST of the setup went without an answer") for line in printed)
    assert checked(printed)[-1].startswith("FAIL teardown:") and "the lists" in checked(printed)[-1]


def test_sigterm_ends_the_checks_and_the_teardown_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SIGTERM, as at the Job's deadline, while the check reads the link: the checks end, and the teardown
    removes what the setup added."""
    import os
    import signal

    nbi = Standin()
    sent: list[str] = []

    def terminate(method: str, path: str) -> None:
        if method == "GET" and path == "/tfs-api/link/u6g-check-link" and not sent:
            sent.append(path)
            os.kill(os.getpid(), signal.SIGTERM)

    nbi.listeners.append(terminate)
    before = signal.getsignal(signal.SIGTERM)
    try:
        code, printed = lab_check(tmp_path, monkeypatch, nbi)
    finally:
        signal.signal(signal.SIGTERM, before)
    assert code == 1 and sent
    assert "FAIL the run: stopped by a signal before its end; the teardown runs" in printed
    assert checked(printed)[-1].startswith("PASS teardown:")
    assert nbi.devices == {} and nbi.links == {}
