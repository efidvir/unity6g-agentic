"""Work item 1.8: the development kit and the reference link-assurance logic.

- The logic side of the kit: a capability's logic served on the shared socket or run in process, its deadline
  held, and the builders of its answers.
- The harness: virtual time on the event loop, the replay's format, the agent file, and the reference
  agent under the real runtime on its recorded rain fade, in a closed loop through its twin.
- Local conformance: the reference agent passes it; a logic that breaks its contract, a replay that does not
  reach a hostile case and a configuration that disagrees with the descriptor fail it.
- The templates of u6g agent new, and the commands of u6g."""

import asyncio
import importlib
import json
import sys
import threading
import time
from collections import Counter
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from google.protobuf import json_format
from hypothesis import given, settings
from hypothesis import strategies as st
from redis_server import Server, running
from u6g.common.v1 import common_pb2
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.impl.v1 import semantic_pb2
from u6g.logic.v1 import logic_pb2
from u6g.ms.source import Credentials, SourceDecl
from u6g.runtime.digest import canonical_digest
from u6g.runtime.faults import FaultKind
from u6g.runtime.logic import DeadlineExceeded, LogicClient, LogicError, check_build
from u6g.sdk import Build, InProcessLogic, command, insight, proposal, record, serve
from u6g_cli import templates
from u6g_cli.harness.agent import AgentError, load_agent
from u6g_cli.harness.clock import VirtualTime, run_virtual
from u6g_cli.harness.conformance import conformance
from u6g_cli.harness.replay import Features, ReplayError, ReplaySource, load_replay, parse_line
from u6g_cli.harness.run import Options, Run, run_agent
from u6g_cli.main import main

ROOT = Path(__file__).resolve().parents[1]
AGENT = ROOT / "examples" / "agents" / "link-assurance"
CONTRACTS = ROOT / "examples" / "contracts"
FADE = AGENT / "replay" / "fade.jsonl"
DE_CONFIG = RuntimeConfig.model_validate(
    yaml.safe_load((CONTRACTS / "runtime" / "runtime-config.de.yaml").read_text())
)


@pytest.fixture(scope="module")
def server() -> Iterator[Server]:
    with running() as instance:
        yield instance


# The logic side of the kit


class Echo:
    """A Decision Engine logic for the tests of the kit: one proposal, or a wait, or a failure."""

    def __init__(self, wait: float = 0.0, busy: float = 0.0, fail: bool = False) -> None:
        self.wait = wait
        self.busy = busy
        self.fail = fail

    async def decide(self, request: logic_pb2.DecideRequest) -> logic_pb2.DecideResponse:
        if self.wait:
            await asyncio.sleep(self.wait)
        if self.busy:
            time.sleep(self.busy)  # noqa: ASYNC251 - computing, without yielding to the event loop
        if self.fail:
            raise ValueError("the logic's own error")
        made = proposal(
            "catalog://transport/action/set-modulation-profile@1.1.0",
            ["link-0041"],
            {"profile": "qam-64"},
            reason_code="DEC-PREEMPT-FADE",
            validity_s=30,
        )
        return logic_pb2.DecideResponse(proposals=[made])


def test_in_process_logic_answers_within_its_deadline_and_keeps_its_latency() -> None:
    async def main_() -> None:
        logic = InProcessLogic(Echo())
        answer = await logic.invoke("de", logic_pb2.DecideRequest(), 0.5)
        assert isinstance(answer, logic_pb2.DecideResponse) and answer.proposals[0].targets == ["link-0041"]
        assert logic.calls == 1 and logic.latency.quantile(0.99) is not None
        with pytest.raises(LogicError, match="no analyze"):
            await logic.invoke("ae", logic_pb2.AnalyzeRequest(), 0.5)

    asyncio.run(main_())


@pytest.mark.parametrize("echo", [Echo(wait=0.3), Echo(busy=0.15)], ids=["awaiting", "computing"])
def test_an_answer_after_the_deadline_is_abandoned(echo: Echo) -> None:
    async def main_() -> None:
        with pytest.raises(DeadlineExceeded):
            await InProcessLogic(echo).invoke("de", logic_pb2.DecideRequest(), 0.1)

    asyncio.run(main_())


def test_an_exception_of_the_logic_is_an_error_of_the_logic() -> None:
    async def main_() -> None:
        with pytest.raises(LogicError, match="ValueError: the logic's own error"):
            await InProcessLogic(Echo(fail=True)).invoke("de", logic_pb2.DecideRequest(), 0.5)

    asyncio.run(main_())


def test_the_logic_served_on_its_socket_answers_its_call_and_refuses_the_others(tmp_path: Path) -> None:
    socket = str(tmp_path / "logic.sock")
    build = Build(
        image_digest=str(DE_CONFIG.logic.image),
        source_revision="abc123",
        parameters=dict(DE_CONFIG.descriptor.parameters),
        models=(("link-fade-forecaster", "sha256:" + "9b1e" * 16),),
    )

    async def main_() -> None:
        server = asyncio.get_running_loop().create_task(serve(Echo(), "de", socket=socket, build=build))
        await asyncio.sleep(0.2)
        client = LogicClient(socket)
        try:
            answer = await client.invoke("de", logic_pb2.DecideRequest(), 2.0)
            assert isinstance(answer, logic_pb2.DecideResponse) and len(answer.proposals) == 1
            with pytest.raises(LogicError, match="UNIMPLEMENTED"):
                await client.invoke("ae", logic_pb2.AnalyzeRequest(), 2.0)
            described = await client.describe(2.0)
            assert described.models[0].hook == "link-fade-forecaster" and described.sdk_version
            assert check_build(described, DE_CONFIG).passed
        finally:
            await client.close()
            server.cancel()
            await asyncio.gather(server, return_exceptions=True)

    asyncio.run(main_())


def test_the_build_answers_the_digest_the_activation_gate_compares() -> None:
    described = Build(image_digest="sha256:" + "0" * 64, parameters={"b": 2, "a": 1.0}).describe()
    assert described.parameters_digest == canonical_digest({"a": 1.0, "b": 2})
    assert not check_build(Build().describe(), DE_CONFIG).passed


def test_the_builders_form_the_answers_of_the_four_calls() -> None:
    moment = datetime(2026, 11, 21, 10, 0, 1, 500000, tzinfo=UTC)
    shaped = record(
        "sdn-telemetry",
        "link-0041",
        "catalog://transport/metric/rsl@1.3.0",
        -45.2,
        event=moment,
        batch=3,
        position=1,
    )
    assert shaped.source_ref == "3:1" and shaped.value.number_value == -45.2
    assert shaped.event_time.ToDatetime(UTC) == moment
    assert (
        record("s", "o", "m", "up").value.string_value == "up"
        and record("s", "o", "m", True).value.bool_value
    )
    produced = insight(
        "forecast", "link-0041", {"p_outage_15min": 0.4, "horizon": "PT15M"}, confidence=0.8, used=["obs-1"]
    )
    assert produced.payload["horizon"] == "PT15M" and list(produced.used_inputs) == ["obs-1"]
    made = proposal("a", ["t"], {"profile": "qpsk"}, reason_code="R", validity_s=12.5, explanation={"why": 1})
    assert made.validity.ToTimedelta() == timedelta(seconds=12.5) and made.rationale.reason_code == "R"
    assert made.explanation["why"] == 1
    assert command("device.config.set", "link-0041", {"k": "v"}, order=2).body["k"] == "v"


# Virtual time


def test_virtual_time_jumps_to_the_next_timer() -> None:
    start = datetime(2026, 11, 21, 10, tzinfo=UTC)

    async def main_(clock: VirtualTime) -> tuple[list[tuple[str, float]], datetime, float]:
        began = time.perf_counter()
        order: list[tuple[str, float]] = []

        async def sleeper(seconds: float, name: str) -> None:
            await asyncio.sleep(seconds)
            order.append((name, clock.now))

        await asyncio.gather(sleeper(3600, "hour"), sleeper(1.5, "moment"), sleeper(60, "minute"))
        try:
            async with asyncio.timeout(10):
                await asyncio.sleep(20)
        except TimeoutError:
            order.append(("timeout", clock.now))
        return order, clock.wall(), time.perf_counter() - began

    order, wall, took = run_virtual(start, main_)
    assert order == [("moment", 1.5), ("minute", 60.0), ("hour", 3600.0), ("timeout", 3610.0)]
    assert wall == start + timedelta(seconds=3610) and took < 1.0


def test_virtual_time_stands_still_while_real_input_and_output_is_outstanding() -> None:
    async def main_(clock: VirtualTime) -> tuple[float, bool]:
        loop = asyncio.get_running_loop()
        fired = asyncio.Event()
        loop.call_later(0.01, fired.set)
        answer: asyncio.Future[str] = loop.create_future()
        threading.Timer(0.05, lambda: loop.call_soon_threadsafe(answer.set_result, "done")).start()
        assert await clock.track(answer) == "done"
        return clock.now, fired.is_set()

    now, fired = run_virtual(datetime(2026, 11, 21, tzinfo=UTC), main_)
    assert now < 0.01 and not fired, "50 ms of real waiting moved no timer of 10 ms"


# The replay, its sources and its features


def test_the_lines_of_a_replay_and_their_refusals() -> None:
    at = "2026-11-21T10:00:00.500Z"
    assert parse_line({"at": at, "source": "s", "data": {"samples": []}}, 1).kind == "source"
    assert parse_line({"at": at, "features": {"link-0041": {"rain-rate-mm-h": 1.0}}}, 2).kind == "features"
    assert parse_line({"at": at, "flow": "observation", "document": {}}, 3).kind == "flow"
    text = parse_line({"at": at, "source": "s", "data": "a b", "contentType": "text/plain"}, 4)
    assert text.data == b"a b" and text.content_type == "text/plain"
    for bad, why in [
        ({"source": "s", "data": 1}, "at is a date"),
        ({"at": "2026-11-21T10:00:00", "source": "s", "data": 1}, "no time zone"),
        ({"at": at, "source": "s", "flow": "observation", "data": 1}, "one of source"),
        ({"at": at, "source": "s", "data": 1, "extra": 1}, "fields that are not"),
        ({"at": at, "flow": "intent?", "document": {}}, "not a flow"),
        ({"at": at, "source": "s"}, "holds its data"),
    ]:
        with pytest.raises(ReplayError, match=f"line 7: .*{why}"):
            parse_line(bad, 7)


def test_the_reference_replay_holds_its_sources_and_features() -> None:
    replay = load_replay(FADE)
    assert replay.sources() == {"sdn-telemetry", "sdn-device-state"}
    assert replay.counts()["sdn-telemetry"] == 600 and replay.counts()["sdn-device-state"] == 120
    assert replay.start == datetime(2026, 11, 21, 10, 0, 0, 250000, tzinfo=UTC)


def test_features_and_liveness_follow_the_runs_clock() -> None:
    start = datetime(2026, 11, 21, 10, tzinfo=UTC)
    lines = [
        parse_line({"at": "2026-11-21T10:00:10Z", "features": {"l": {"a": 1, "b": 2}}}, 1),
        parse_line({"at": "2026-11-21T10:00:20Z", "features": {"l": {"a": 3}}}, 2),
    ]
    records = [
        parse_line({"at": f"2026-11-21T10:00:{s:02d}Z", "source": "s", "data": {}}, 10 + s)
        for s in (5, 6, 30)
    ]

    async def main_(clock: VirtualTime) -> list[Any]:
        features = Features(lines, clock)
        source = ReplaySource("kind", records, clock, end=records[-1].at + timedelta(seconds=1))
        session = await source.open(
            SourceDecl("s", "kind", "periodicStream", 1.0), common_pb2.ScopeView(), Credentials()
        )
        seen: list[Any] = [features("l"), (await source.liveness(session)).alive]
        delivered = []
        async for _record in source.records(session):
            delivered.append(clock.wall())
            if len(delivered) == 2:
                await asyncio.sleep(5)  # 4 s past the second record: three periods of silence
                seen.append((await source.liveness(session)).alive)
                seen.append(features("l"))
        await asyncio.sleep(10)
        seen += [delivered, (await source.liveness(session)).alive, features("l")]
        return seen

    seen = run_virtual(start, main_)
    assert seen[0] == {} and seen[1] is True
    assert seen[2] is False and seen[3] == {"a": 1, "b": 2}
    assert seen[4] == [start + timedelta(seconds=s) for s in (5, 6, 30)]
    assert seen[5] is True, "the end of the recording is not a silence"
    assert seen[6] == {"a": 3, "b": 2}


# The agent file


def _agent_file(tmp_path: Path, **change: Any) -> Path:
    data: dict[str, Any] = yaml.safe_load((AGENT / "u6g-agent.yaml").read_text())
    data["descriptor"] = str(CONTRACTS / "descriptor" / "link-assurance.yaml")
    data["catalog"] = str(ROOT / "catalog")
    data["replay"] = str(FADE)
    for name, entry in data["capabilities"].items():
        entry["config"] = str(CONTRACTS / "runtime" / f"runtime-config.{name}.yaml")
    for key, value in change.items():
        if value is None:
            data.pop(key, None)
        else:
            data[key] = value
    path = tmp_path / "u6g-agent.yaml"
    path.write_text(yaml.safe_dump(data))
    sys.path.insert(0, str(AGENT))  # the reference logic, imported by the copies of its agent
    return path


def test_the_reference_agent_file_loads() -> None:
    agent = load_agent(AGENT)
    assert list(agent.capabilities) == ["ms", "ae", "de", "act"]
    assert agent.instance == "tx-1/example.link-assurance/0042-88e3ed9f" and agent.generation == 4
    assert agent.trust_domain == "unity6g.example" and agent.replay == FADE
    assert type(agent.load(agent.capabilities["de"].logic)).__name__ == "Planner"


@pytest.mark.parametrize(
    ("change", "why"),
    [
        ({"extra": 1}, "extra: not a field"),
        ({"catalog": None}, "catalog: required"),
        ({"capabilities": {"xx": {"config": "a", "logic": "b"}}}, "not a capability"),
        (
            {
                "capabilities": {
                    "de": {"config": str(CONTRACTS / "runtime" / "runtime-config.ae.yaml"), "logic": "x:y"}
                }
            },
            "the configuration is of ae",
        ),
        ({"replay": "/nowhere.jsonl"}, "replay: no file"),
    ],
)
def test_an_agent_file_that_cannot_be_used_is_refused_with_its_diagnostic(
    tmp_path: Path, change: dict[str, Any], why: str
) -> None:
    with pytest.raises(AgentError, match=why):
        load_agent(_agent_file(tmp_path, **change))


def test_an_entry_point_that_cannot_be_loaded_is_refused() -> None:
    agent = load_agent(AGENT)
    with pytest.raises(AgentError, match="cannot be loaded"):
        agent.load("link_assurance.nothing:Here")


# The reference agent under the real runtime, on its recorded rain fade


@pytest.fixture(scope="module")
def fade(server: Server) -> Run:
    return run_agent(load_agent(AGENT), load_replay(FADE), Options(state=server.url))


def _observed(done: Run, target: str, metric: str) -> list[tuple[datetime, Any]]:
    return [
        (datetime.fromisoformat(d["envelope"]["times"]["event"]), d.get("value"))
        for d in done.report.emitted("ms", "observation")
        if d["object"] == target and d["metric"].rsplit("/", 1)[-1].split("@", 1)[0] == metric
    ]


def test_the_reference_agent_steps_its_modulation_down_ahead_of_the_fade(fade: Run) -> None:
    (intent,) = fade.report.emitted("de", "intent")
    assert intent["targets"] == ["link-0041"] and intent["parameters"] == {"profile": "qam-64"}
    assert intent["envelope"]["rationale"]["reasonCode"] == "DEC-PREEMPT-FADE"
    assert intent["envelope"]["verdict"]["kind"] == "allow"
    (outcome,) = fade.report.emitted("act", "outcome")
    assert outcome["outcome"] == "acknowledgedVerified" and outcome["reasonCode"] == "ACT-OK"
    assert fade.twin.devices["link-0041"]["modulation-profile"] == "qam-64"
    assert {d["modulation-profile"] for t, d in fade.twin.devices.items() if t != "link-0041"} == {"qam-256"}


def test_the_twin_closes_the_loop_and_the_link_stays_up_through_the_fade(fade: Run) -> None:
    acted = datetime.fromisoformat(fade.report.emitted("act", "outcome")[0]["envelope"]["times"]["outcome"])
    modulation = _observed(fade, "link-0041", "modulation")
    assert {v for t, v in modulation if t > acted + timedelta(seconds=10)} == {"qam-64"}
    assert {v for t, v in _observed(fade, "link-0041", "link-state")} == {"up"}
    assert min(v for _, v in _observed(fade, "link-0041", "capacity")) == 510.0
    down = {
        line.at
        for line in load_replay(FADE).of_source("sdn-device-state")
        for state in json.loads(line.data)["states"]
        if state["object"] == "link-0041" and state["operStatus"] == "down"
    }
    assert len(down) * 5 > 120, "without the agent the recording shows the link down for minutes"
    assert acted + timedelta(minutes=1) < min(down), "the agent acts a minute ahead of the outage"


def test_the_harness_reports_what_was_refused_and_why(fade: Run) -> None:
    """The finding the reference run makes plain: the freshness of the flow obs-links, PT2S, bounds the age of
    the whole input set, so the Analytics Engine refuses as stale each input that arrives while the set still
    holds the previous window of another metric, and forecasts each link once the window's observations are
    all in, at each window's close (STATE.md, the questions)."""
    refused = fade.report.codes("ae", "refused")
    assert set(refused) == {"AE-STALE-INPUT"} and refused["AE-STALE-INPUT"] > 500
    forecasts = fade.report.emitted("ae", "insight")
    windows = Counter(d["envelope"]["times"]["event"] for d in forecasts)
    closes = {f"2026-11-21T10:{s // 60:02d}:{s % 60:02d}.000Z" for s in range(10, 610, 10)}
    assert set(windows) == closes and set(windows.values()) == {3}
    assert not fade.report.of(kind="suppressed") and not fade.report.of(kind="fault")
    summary = "\n".join(fade.report.summary(["ms", "ae", "de", "act"]))
    assert "refused" in summary and "AE-STALE-INPUT" in summary


def test_the_logic_leaves_out_the_link_outside_the_scope_view(fade: Run) -> None:
    """The recording holds link-0099, which the scope view does not: Collect leaves it out, so nothing of it
    is observed and the runtime counts no record outside the scope against the agent."""
    assert all(d["object"] != "link-0099" for d in fade.report.emitted("ms", "observation"))
    assert fade.faults["ms"].count(FaultKind.MS_OUT_OF_SCOPE) == 0


# The reference agent's Collect on the device state


SHAPER_LINKS = ("link-0041", "link-0042")
POLL_AT = "2026-11-21T10:00:05.250Z"
POLLED = datetime(2026, 11, 21, 10, 0, 5, 250000, UTC)
SELECTED = st.sampled_from(
    [
        "ietf-microwave-types:qam-256",
        "ietf-microwave-types:qam-64",
        "ietf-microwave-types:qam-8",
        "qam-16",
        "qam-1024-strong",
        None,
        7,
    ]
)
STATES = st.lists(
    st.fixed_dictionaries(
        {
            "object": st.sampled_from([*SHAPER_LINKS, "link-0099"]),
            "end": st.sampled_from([0, 1]),
            "operStatus": st.sampled_from(["up", "down", "unknown", None]),
            "selectedCm": SELECTED,
        }
    ),
    max_size=8,
)


def _collect_states(states: list[dict[str, Any]]) -> logic_pb2.CollectResponse:
    shaper = load_agent(AGENT).load("link_assurance.ms:Shaper")
    request = logic_pb2.CollectRequest()
    request.scope.objects["mw-link"].ids.extend(SHAPER_LINKS)
    data = json.dumps({"states": states}).encode()
    request.pushed.add(source="sdn-device-state", content_type="application/json", data=data)
    answer = asyncio.run(shaper.collect(request))
    assert isinstance(answer, logic_pb2.CollectResponse)
    return answer


@settings(max_examples=300, deadline=None)
@given(drawn=STATES)
def test_fw_4_3_3_each_poll_gives_each_link_one_state_and_one_modulation_at_most(
    drawn: list[dict[str, Any]],
) -> None:
    """[FW] 4.3.3: the Monitoring System counts loss against the records that arrive, so the reference agent's
    Collect gives each link of the scope view one record of each metric from a poll of the device state at
    most: its state up while both ends are up and down while either is down, none where the poll shows
    neither, and its modulation where the near end's selected-cm names an identity the metric takes."""
    states = [{**state, "at": POLL_AT} for state in drawn]
    answer = _collect_states(states)
    found = {(r.object, r.metric.rsplit("/", 1)[-1]): r for r in answer.records}
    assert len(found) == len(answer.records), "one record of each link and metric"
    for link in (*SHAPER_LINKS, "link-0099"):
        ends = {s["end"]: s for s in states if s["object"] == link}
        statuses = [s["operStatus"] for s in ends.values()]
        both_up = set(ends) == {0, 1} and set(statuses) == {"up"}
        status = "down" if "down" in statuses else "up" if both_up else None
        selected = ends[0]["selectedCm"] if 0 in ends else None
        name = selected.removeprefix("ietf-microwave-types:") if isinstance(selected, str) else None
        modulation = name if name in {"qam-256", "qam-64", "qam-16"} else None
        if link == "link-0099":
            status = modulation = None
        state, profile = found.get((link, "link-state@1.1.0")), found.get((link, "modulation@1.1.0"))
        assert (state.value.string_value if state else None) == status, (link, ends)
        assert (profile.value.string_value if profile else None) == modulation, (link, ends)
        for shaped in (state, profile):
            if shaped is not None:
                assert shaped.source == "sdn-device-state"
                assert states[int(shaped.source_ref.split(":")[1])]["object"] == link
                assert shaped.event_time.ToDatetime(tzinfo=UTC) == POLLED


def test_the_modulations_collect_takes_are_the_catalogs() -> None:
    load_agent(AGENT).load("link_assurance.ms:Shaper")
    entry = yaml.safe_load((ROOT / "catalog/transport/metric/modulation/1.1.0.yaml").read_text())
    assert sys.modules["link_assurance.ms"].MODULATIONS == set(entry["value"]["values"])


# The reference agent's Analyze over a long history


def _window(metric: str, at: datetime, value: float | str) -> semantic_pb2.Observation:
    found = semantic_pb2.Observation(object="link-0041", metric=f"catalog://transport/metric/{metric}")
    found.envelope.id = f"{metric}-{at:%H%M%S}"
    found.envelope.times.event.FromDatetime(at)
    if isinstance(value, str):
        found.value.string_value = value
    else:
        found.value.number_value = value
    return found


def test_the_forecast_draws_its_trend_from_the_last_three_minutes() -> None:
    """A level steady for an hour, then falling 4 dB a minute: the trend of the last three minutes reads the
    fall within two minutes of its start, where a trend over the whole hour would read it a minute later."""
    forecaster = load_agent(AGENT).load("link_assurance.ae:Forecaster")
    start = datetime(2026, 11, 21, 9, 0, tzinfo=UTC)
    crossed = None
    for step in range(1, 6 * 66):
        minutes = step / 6
        at = start + timedelta(minutes=minutes)
        level = -45.0 - max(0.0, minutes - 60) * 4.0
        observations = [_window("rsl@1.3.0", at, level), _window("modulation@1.1.0", at, "qam-256")]
        answer = asyncio.run(forecaster.analyze(logic_pb2.AnalyzeRequest(observations=observations)))
        payload = json_format.MessageToDict(answer.insights[0].payload)
        if payload["p_outage_15min"] >= 0.25:
            crossed = minutes
            break
    assert crossed is not None and 60 < crossed < 62


# Local conformance


def test_the_reference_agent_passes_local_conformance(server: Server) -> None:
    result = conformance(load_agent(AGENT), load_replay(FADE), state=server.url)
    failed = [c.line() for c in result.checks if not c.passed]
    assert result.passed, failed
    groups = {c.group for c in result.checks}
    assert groups == {"descriptor", "contract", "overhead", "hostile"}
    assert sum(c.group == "hostile" for c in result.checks) == 17


BROKEN = '''
from link_assurance.de import Planner


class Broken(Planner):
    """Proposes a profile one step down on every link of every forecast, whatever the stability."""

    async def decide(self, request):
        from u6g.sdk import proposal
        from u6g.logic.v1 import logic_pb2

        answer = logic_pb2.DecideResponse()
        for found in request.insights:
            answer.proposals.append(
                proposal(
                    "catalog://transport/action/set-modulation-profile@1.1.0",
                    [found.subject],
                    {"profile": "qam-64"},
                    reason_code="DEC-PREEMPT-FADE",
                    insights=[found.envelope.id],
                    objectives=["link-availability"],
                    validity_s=30,
                    urgency=1,
                )
            )
        return answer
'''


def test_a_logic_that_breaks_its_contract_fails_local_conformance(server: Server, tmp_path: Path) -> None:
    (tmp_path / "broken_logic.py").write_text(BROKEN)
    sys.path.insert(0, str(tmp_path))
    data = yaml.safe_load(_agent_file(tmp_path).read_text())
    data["capabilities"]["de"]["logic"] = "broken_logic:Broken"
    (tmp_path / "u6g-agent.yaml").write_text(yaml.safe_dump(data))
    result = conformance(load_agent(tmp_path), load_replay(FADE), state=server.url)
    # the overhead's timing, which a loaded machine stretches, is the reference agent's test to judge
    failed = {c.name: c.detail for c in result.checks if not c.passed and c.group != "overhead"}
    assert set(failed) == {"faults of de"} and "POST-STABILITY" in failed["faults of de"]


def test_a_replay_that_does_not_reach_a_hostile_case_fails_it(server: Server, tmp_path: Path) -> None:
    short = tmp_path / "short.jsonl"
    with FADE.open() as handle:
        short.write_text("".join(line for line in handle if line[7:23] < "2026-11-21T10:02"))
    result = conformance(load_agent(AGENT), load_replay(short), state=server.url)
    failed = {c.name: c.detail for c in result.checks if not c.passed}
    assert "act exercised" in failed
    assert "an intent delivered twice" in failed and "not exercised" in failed["an intent delivered twice"]


def test_a_configuration_that_disagrees_with_the_descriptor_stops_conformance_before_any_run(
    tmp_path: Path,
) -> None:
    act = yaml.safe_load((CONTRACTS / "runtime" / "runtime-config.act.yaml").read_text())
    act["actuation"]["audience"] = (
        "spiffe://unity6g.example/d/tx-1/agent/example.link-assurance-0042-88e3ed9f/act"
    )
    (tmp_path / "act.yaml").write_text(yaml.safe_dump(act))
    data = yaml.safe_load(_agent_file(tmp_path).read_text())
    data["capabilities"]["act"]["config"] = str(tmp_path / "act.yaml")
    (tmp_path / "u6g-agent.yaml").write_text(yaml.safe_dump(data))
    result = conformance(load_agent(tmp_path), load_replay(FADE), state="redis://127.0.0.1:1/0")
    (failed,) = [c for c in result.checks if not c.passed]
    assert failed.name == "actuator audience" and result.clean is None and result.hostile is None


# The templates and the commands


@pytest.mark.parametrize(
    ("capability", "technique"),
    [(c, t) for c, techniques in templates.SUPPORTED.items() for t in techniques],
)
def test_each_template_is_a_logic_that_answers_its_call(
    tmp_path: Path, capability: str, technique: str
) -> None:
    package = f"kit_{capability}_{technique.lower()}"
    templates.write(capability, technique, tmp_path, package)
    sys.path.insert(0, str(tmp_path))
    module = importlib.import_module(f"{package}.{capability}")
    logic = getattr(module, templates.CLASSES[capability])()
    requests = {
        "ms": logic_pb2.CollectRequest(),
        "ae": logic_pb2.AnalyzeRequest(),
        "de": logic_pb2.DecideRequest(),
        "act": logic_pb2.TranslateRequest(),
    }

    async def main_() -> Any:
        return await InProcessLogic(logic).invoke(capability, requests[capability], 1.0)

    answer = asyncio.run(main_())
    expected = {
        "ms": "CollectResponse",
        "ae": "AnalyzeResponse",
        "de": "DecideResponse",
        "act": "TranslateResponse",
    }
    assert type(answer).__name__ == expected[capability]


def test_a_template_writes_no_file_over_another_and_offers_what_it_has(tmp_path: Path) -> None:
    templates.write("de", "optimization", tmp_path, "mine")
    with pytest.raises(templates.TemplateError, match="exists"):
        templates.write("de", "deterministic", tmp_path, "mine")
    with pytest.raises(templates.TemplateError, match="for ms: deterministic"):
        templates.source("ms", "optimization", "mine")


def test_the_commands_of_u6g(server: Server, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    report = tmp_path / "report.json"
    assert main(["run", "--agent", str(AGENT), "--state", server.url, "--json", str(report)]) == 0
    printed = capsys.readouterr().out
    assert "DEC-PREEMPT-FADE" in printed and "acknowledgedVerified ACT-OK" in printed
    written = json.loads(report.read_text())
    assert written["calls"]["act"] == 1 and any(e["kind"] == "refused" for e in written["entries"])
    assert (
        main(["agent", "new", "--capability", "act", "--technique", "deterministic", "--out", str(tmp_path)])
        == 0
    )
    assert (tmp_path / "agent_logic" / "act.py").is_file()
    assert main(["run", "--agent", str(tmp_path / "nowhere")]) == 2
    assert "no agent file" in capsys.readouterr().err
