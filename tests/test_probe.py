"""Item 1.10, the agent host's side of the probe (specification Section 14.3; [FW] 8.1.2; u6g_agenthost.links,
u6g.binding.flows).

- The agent host asks the runtime at a binding's calling end, on its flow port over mutual TLS with the agent
  host's files, to probe the binding, and takes the latency the runtime measured.
- It asks again while that runtime holds no realization of the probe's version, while the binding's serving
  end does not answer yet, or while the runtime itself does not answer, until the probe's time runs out; any
  other answer settles the probe.
- The binding manager probes each binding at its calling end, with the version of its realization."""

import asyncio
import contextlib
import itertools
import shutil
import socket as socketlib
import tempfile
import time
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import grpc
import grpc.aio
import pytest
from cryptography.hazmat.primitives import serialization
from google.protobuf import duration_pb2
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from test_agenthost import SITE
from test_contracts import validator
from test_flows import NAME, TRUST, Runtime, direct, flow_port, identity_of, realized
from test_identity import Authority, WorkloadStandin, agent
from test_process import config_of
from test_realization import ACHIEVABLE, MEASURED
from u6g.binding.v1 import binding_pb2, binding_pb2_grpc
from u6g.generated.agenthost.agenthost_config_schema import AgentHostConfig, AgentHostTls
from u6g.identity import WorkloadIdentity
from u6g.names import InstanceName
from u6g_agenthost.links import FlowLinks
from u6g_agenthost.memory import MemoryLinks
from u6g_agenthost.ports import Probe, ProbeFailed
from u6g_agenthost.process import systems_of

AGENT_HOST = f"spiffe://{TRUST}/ns/u6g-system/sa/agenthost"
INSIGHTS = "b-0042-88e3ed9f-ae-de"


@pytest.fixture
def sockets() -> Iterator[Path]:
    """A directory of a short path, as a socket's path is limited in length."""
    found = Path(tempfile.mkdtemp(prefix="u6g-"))
    try:
        yield found
    finally:
        shutil.rmtree(found)


@asynccontextmanager
async def site(
    directory: Path, *capabilities: str
) -> AsyncIterator[tuple[dict[str, WorkloadIdentity], AgentHostTls]]:
    """The runtimes' SVIDs from stand-ins of their node's SPIRE agent, and the agent host's files, of one
    trust domain."""
    domain = Authority(TRUST)
    key, certificate = domain.issue(AGENT_HOST)
    files = {
        "certificate.pem": certificate.public_bytes(serialization.Encoding.PEM),
        "key.pem": key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
        ),
        "ca.pem": domain.certificate.public_bytes(serialization.Encoding.PEM),
    }
    for name, content in files.items():
        (directory / name).write_bytes(content)
    tls = AgentHostTls(
        certificate=str(directory / "certificate.pem"),
        key=str(directory / "key.pem"),
        ca=str(directory / "ca.pem"),
    )
    found: dict[str, WorkloadIdentity] = {}
    agents = []
    try:
        for capability in capabilities:
            standin = WorkloadStandin()  # type: ignore[abstract]
            spire = directory / f"{capability}-spire.sock"
            agents.append(await agent(spire, standin))
            await standin.answers.put(domain.answer(identity_of(capability)))
            found[capability] = WorkloadIdentity(f"unix://{spire}", retry=(0.01, 0.05))
            await found[capability].start(5)
        yield found, tls
    finally:
        for each in found.values():
            await each.stop()
        for server in agents:
            with contextlib.suppress(Exception):
                await server.stop(None)


def probe_of(binding: str, caller: str, version: int, generation: int = 4) -> Probe:
    return Probe(
        instance=NAME,
        generation=generation,
        binding=binding,
        resource=f"{NAME.resource_name}-ins-forecast",
        caller=caller,
        kind="direct",
        version=version,
    )


def free_port() -> int:
    with socketlib.socket() as found:
        found.bind(("localhost", 0))
        port: int = found.getsockname()[1]
    return port


def of_generation(ports: dict[str, int], generation: int) -> Callable[[InstanceName, int, str], str]:
    """The flow ports of the runtimes of one generation: a probe reaches its own generation's runtime, as each
    generation's Service is its own."""
    return lambda _, at, capability: f"localhost:{ports[capability]}" if at == generation else "localhost:1"


def test_the_agent_host_probes_a_binding_at_its_calling_end_once_both_ends_take_its_realization(
    sockets: Path,
) -> None:
    """The Decision Engine's runtime, at the calling end of the Analytics Engine's insights, starts after the
    probe began and takes the realization later still, and the serving end takes it last: the probe arrives
    once all have, within its time."""

    async def scenario() -> tuple[float, float]:
        async with site(sockets, "ae", "de") as (ids, tls):
            ae, de = Runtime("ae", ids["ae"]), Runtime("de", ids["de"])
            for each in (ae, de):
                await each.open()
            ae_server, ae_port = await flow_port(ae, ids["ae"])
            ports = {"ae": ae_port, "de": free_port()}
            probe = probe_of(INSIGHTS, "de", 5)
            links = FlowLinks({}, of_generation(ports, probe.generation), tls, again_s=0.02)
            started = time.monotonic()
            probing = asyncio.ensure_future(links.probe(probe, 5.0))
            await asyncio.sleep(0.2)
            de_server, _ = await flow_port(de, ids["de"], ports["de"])
            await asyncio.sleep(0.2)
            await de.layer.follow(realized(5, direct(INSIGHTS, "ins-forecast", ae_port, "ae")))
            await asyncio.sleep(0.2)
            assert not probing.done()
            await ae.layer.follow(realized(5, direct(INSIGHTS, "ins-forecast", ae_port, "de")))
            latency = await probing
            took = time.monotonic() - started
            for each in (ae, de):
                await each.layer.close()
            for server in (ae_server, de_server):
                await server.stop(None)
        return latency, took

    latency, took = asyncio.run(scenario())
    assert 0 < latency < 1.0 and 0.6 <= took < 5.0


def test_a_probe_the_runtime_refuses_or_that_does_not_arrive_fails_with_its_reason(sockets: Path) -> None:
    async def scenario() -> list[tuple[str, float]]:
        found = []
        async with site(sockets, "ae", "de") as (ids, tls):
            ae, de = Runtime("ae", ids["ae"]), Runtime("de", ids["de"])
            for each in (ae, de):
                await each.open()
            ae_server, ae_port = await flow_port(ae, ids["ae"])
            de_server, de_port = await flow_port(de, ids["de"])
            ports = {"ae": ae_port, "de": de_port}
            links = FlowLinks(
                {}, lambda _, __, capability: f"localhost:{ports[capability]}", tls, again_s=0.02
            )
            await ae.layer.follow(realized(5, direct(INSIGHTS, "ins-forecast", ae_port, "ms")))
            await de.layer.follow(realized(5, direct(INSIGHTS, "ins-forecast", ae_port, "ae")))

            async def failed(probe: Probe, within: float) -> None:
                started = time.monotonic()
                with pytest.raises(ProbeFailed) as raised:
                    await links.probe(probe, within)
                found.append((str(raised.value), time.monotonic() - started))

            await failed(probe_of(INSIGHTS, "de", 5, generation=3), 3.0)
            await failed(probe_of(INSIGHTS, "ae", 5), 3.0)
            await failed(probe_of(INSIGHTS, "de", 5), 3.0)
            ports["de"] = free_port()
            await failed(probe_of(INSIGHTS, "de", 5), 0.5)
            for each in (ae, de):
                await each.layer.close()
            for server in (ae_server, de_server):
                await server.stop(None)
        return found

    stale, origin, peer, silent = asyncio.run(scenario())
    assert "GEN-STALE" in stale[0] and stale[1] < 1.0
    assert "not the calling end" in origin[0] and origin[1] < 1.0
    assert "is not b-0042-88e3ed9f-ae-de's peer" in peer[0] and peer[1] < 1.0
    assert "gave no probe within 0.5 s: UNAVAILABLE" in silent[0] and 0.5 <= silent[1] < 2.0


class Scripted(binding_pb2_grpc.FlowServiceServicer):
    """A runtime's flow port that answers each probe as its script says."""

    def __init__(self, script: list[tuple[str, float]]) -> None:
        self.script = list(script)
        self.requests: list[binding_pb2.ProbeRequest] = []

    async def Probe(self, request: binding_pb2.ProbeRequest, context: Any) -> binding_pb2.ProbeResult:
        self.requests.append(request)
        answer, latency = self.script.pop(0) if self.script else ("pending", 0.0)
        if answer == "unavailable":
            await context.abort(grpc.StatusCode.UNAVAILABLE, "the runtime starts")
        if answer == "refused":
            await context.abort(grpc.StatusCode.FAILED_PRECONDITION, "generation 3, the runtime runs 4")
        if answer == "arrived":
            found = duration_pb2.Duration()
            found.FromNanoseconds(int(latency * 1e9))
            return binding_pb2.ProbeResult(arrived=True, latency=found)
        if answer == "failed":
            return binding_pb2.ProbeResult(arrived=False, detail=NOT_ARRIVED)
        return binding_pb2.ProbeResult(arrived=False, pending=True, detail="the runtime holds version 4")


NOT_ARRIVED = "the stream answered no probe of the binding"
ANSWER = st.sampled_from(["pending", "unavailable", "arrived", "failed", "refused"])


@settings(max_examples=30, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(st.lists(st.tuples(ANSWER, st.floats(0.0001, 0.5)), min_size=1, max_size=6), st.integers(1, 2**40))
def test_14_3_a_probe_asks_again_while_unsettled_and_ends_with_the_first_answer_that_settles_it(
    script: list[tuple[str, float]], version: int
) -> None:
    """Over generated answers of the runtime at the calling end: the probe asks again after each pending or
    unavailable answer and ends with the first other one, the latency where the message arrived and the
    runtime's reason otherwise; each request names the binding, its generation and its realization's version,
    and a deadline within what is left of the probe's time, shorter than the one before; a probe that no
    answer settles fails once its time ran out, naming the last answer."""
    settles = ("arrived", "failed", "refused")
    settling = next((i for i, (answer, _) in enumerate(script) if answer in settles), None)

    async def scenario() -> tuple[float | str, list[binding_pb2.ProbeRequest]]:
        runtime = Scripted(script)  # type: ignore[abstract]
        server = grpc.aio.server()
        binding_pb2_grpc.add_FlowServiceServicer_to_server(runtime, server)
        port = server.add_insecure_port("localhost:0")
        await server.start()
        links = FlowLinks({}, lambda *_: f"localhost:{port}", None, again_s=0.001)
        within = 5.0 if settling is not None else 0.3
        try:
            found: float | str = await links.probe(probe_of(INSIGHTS, "de", version), within)
        except ProbeFailed as err:
            found = str(err)
        finally:
            await server.stop(None)
        return found, runtime.requests

    found, requests = asyncio.run(scenario())
    if settling is None:
        assert isinstance(found, str) and "gave no probe within 0.3 s" in found
        assert len(requests) >= len(script)
    else:
        answer, latency = script[settling]
        assert len(requests) == settling + 1
        if answer == "arrived":
            assert found == pytest.approx(latency, abs=1e-6)
        elif answer == "failed":
            assert isinstance(found, str) and found.endswith(NOT_ARRIVED)
        else:
            assert isinstance(found, str) and "FAILED_PRECONDITION generation 3" in found
    deadlines = [r.deadline.ToNanoseconds() / 1e9 for r in requests]
    assert all(r.binding == INSIGHTS and r.generation == 4 and r.version == version for r in requests)
    assert all(later < earlier for earlier, later in itertools.pairwise(deadlines))
    assert deadlines[0] <= (5.0 if settling is not None else 0.3)


def test_the_agent_host_probes_over_the_runtimes_flow_ports_where_its_configuration_says_so(
    tmp_path: Path,
) -> None:
    """systems.links of the kind flows: the site's measurements of each kind of binding, and the probes over
    the flow port each capability's Service gives, with the agent host's files; the kind inProcess keeps the
    stand-in's measurements, and a configuration with measurements for the kind flows is refused."""
    config = config_of(tmp_path)
    achievable = config["systems"]["links"]["achievable"]
    config["systems"]["links"] = {"kind": "flows", "achievable": achievable}
    config["authority"]["tls"] = {"certificate": "/tls/tls.crt", "key": "/tls/tls.key", "ca": "/tls/ca.crt"}
    links = systems_of(AgentHostConfig.model_validate(config), None).links
    assert isinstance(links, FlowLinks)
    assert links.achievable("direct") == ACHIEVABLE["direct"] and links.achievable("absent") is None
    assert links.address(NAME, 4, "de") == f"{NAME.resource_name}-g4-de.{SITE.namespace}.svc:8443"
    assert links.files == AgentHostTls(certificate="/tls/tls.crt", key="/tls/tls.key", ca="/tls/ca.crt")
    stand_in = systems_of(AgentHostConfig.model_validate(config_of(tmp_path)), None).links
    assert isinstance(stand_in, MemoryLinks) and stand_in.measured == MEASURED
    config["systems"]["links"]["measured"] = MEASURED
    schema = validator("agenthost/agenthost-config.schema.json")
    assert [e.json_path for e in schema.iter_errors(config)] == ["$.systems.links"]
