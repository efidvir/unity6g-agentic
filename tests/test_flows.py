"""Item 1.10, the binding layer's transports (u6g.binding.flows; Sections 14.2 and 14.5, Annex A.1;
docs/design/runtime-process.md).

- Observations over a local binding, on its socket without TLS, from the moment the consumer subscribes where
  they are delivered at most once, each document as it was published.
- Insights over a direct binding, over mutual TLS: a stream lost is subscribed again from the last message the
  consumer processed, the loss reported once, each message delivered once.
- Intents: each sent until a receipt answers it, taken once, a repeat answered DUPLICATE and a rejected one
  REFUSED with its code; one unanswered within its validity reported as a binding's fault.
- The serving end refuses a binding it does not serve for the flow, another generation, another transport than
  the binding's and a caller other than the binding's peer, and answers a binding whose realization it has not
  taken yet as unavailable.
- The probe at a binding's calling end: arrived with its latency, or why not; pending while the runtime holds
  the realized bindings of an earlier version than the probe names, or the serving end does not answer.
- follow: a binding realized again elsewhere is subscribed there, one that left the set closed, one over the
  Data Continuum opened on the stream layer the configuration names (tests/test_flows_continuum.py).
- Section 14.5: whatever the stream loses or sends again, each message of a binding delivered at least once
  reaches the consumer once, in order.
- A Decision Engine's process over its bindings, realized local by the agent host: its insight arrives, and
  the intent it mediates reaches the Actuator's end with the digest its verdict binds."""

import asyncio
import base64
import contextlib
import json
import shutil
import socket as socketlib
import tempfile
import uuid
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import grpc
import grpc.aio
import pytest
from google.protobuf import duration_pb2, json_format
from google.protobuf.duration_pb2 import Duration
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from redis_server import Server, running
from stream_standin import MemoryStreams
from test_agenthost import CONFIGS
from test_copies import realized as realized_world
from test_copies import record, serve
from test_de_runtime import BASE as DE_BASE
from test_de_runtime import Clock, States, endpoint, proposal
from test_de_runtime import insight as de_insight
from test_identity import Authority, WorkloadStandin, agent
from test_runtime_process import Plaintext, configured, environ, logic_serving, pinned
from u6g.authority.bindings import RealizedBinding, RealizedSet
from u6g.authority.v1 import authority_pb2
from u6g.binding import flows
from u6g.binding.flows import DIRECT, LOCAL, FlowBindings, FlowPort
from u6g.binding.v1 import binding_pb2, binding_pb2_grpc
from u6g.errors import reason_of
from u6g.fabric.token import intent_digest
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.identity import WorkloadIdentity
from u6g.logic.v1 import logic_pb2
from u6g.names import InstanceName
from u6g.process import RuntimeProcess, Systems, read_configuration, read_environment
from u6g.runtime import BindingRecords, Fault, FaultKind
from u6g.runtime.pipeline import Cycle, Inbound, Outcome
from u6g_agenthost.service import Events

INSTANCE = "tx-1/example.link-assurance/0042-88e3ed9f"
TRUST = "unity6g.example"
Event = authority_pb2.RuntimeEvent
NAME = InstanceName.parse(INSTANCE)


def identity_of(capability: str) -> str:
    return NAME.workload_identity(TRUST, capability)


@pytest.fixture
def sockets() -> Iterator[Path]:
    """A directory of a short path, as a socket's path is limited in length."""
    found = Path(tempfile.mkdtemp(prefix="u6g-"))
    try:
        yield found
    finally:
        shutil.rmtree(found)


class Runtime:
    """One runtime's binding layer in a test: what it delivered, the faults it reported, and the cycle it
    answers each input with; an input its binding records discard, as the pipeline's ingress does, is kept
    apart ([FW] 3.11)."""

    def __init__(
        self,
        capability: str,
        identity: WorkloadIdentity | None = None,
        streams: MemoryStreams | None = None,
    ) -> None:
        self.capability = capability
        self.streams = streams if streams is not None else MemoryStreams()
        self.layer = FlowBindings(
            identity, retry=(0.01, 0.05), call_timeout_s=0.5, streams=self.streams.layer
        )
        self.taken: list[Inbound] = []
        self.discarded: list[tuple[Inbound, str]] = []
        self.faults: list[tuple[str, str]] = []
        self.answer: Callable[[Inbound], Cycle] = lambda _: Cycle(Outcome.PUBLISHED)
        self.records = BindingRecords({})

    async def open(self) -> None:
        config = RuntimeConfig.model_validate(CONFIGS[self.capability])
        self.records = BindingRecords.of(config)
        await self.layer.open(config, self.deliver, lambda b, d: self.faults.append((b, d)))

    async def deliver(self, inbound: Inbound) -> Cycle:
        envelope = inbound.document.get("envelope")
        if isinstance(envelope, Mapping) and isinstance(envelope.get("generation"), int):
            fenced = await self.records.check(inbound.binding, envelope["generation"])
            if fenced is not None:
                self.discarded.append((inbound, fenced))
                return Cycle(Outcome.DISCARDED, faults=(Fault(FaultKind.GEN_STALE, inbound.binding, fenced),))
        self.taken.append(inbound)
        return self.answer(inbound)

    def documents(self) -> list[Mapping[str, Any]]:
        return [i.document for i in self.taken]


def realized(version: int, *bindings: RealizedBinding) -> RealizedSet:
    """The set of the bindings given, each record at the runtimes' generation."""
    return RealizedSet(version, {b.binding: b for b in bindings}, {b.binding: 4 for b in bindings})


def local(binding: str, flow: str, socket: Path, peer: str) -> RealizedBinding:
    return RealizedBinding(binding, flow, LOCAL, f"unix://{socket}", None, identity_of(peer))


def direct(binding: str, flow: str, port: int, peer: str) -> RealizedBinding:
    return RealizedBinding(binding, flow, DIRECT, f"localhost:{port}", None, identity_of(peer))


@asynccontextmanager
async def identities(directory: Path, *capabilities: str) -> AsyncIterator[dict[str, WorkloadIdentity]]:
    """An SVID of the trust domain for each capability, from a stand-in of its node's SPIRE agent."""
    domain = Authority(TRUST)
    found: dict[str, WorkloadIdentity] = {}
    agents = []
    try:
        for capability in capabilities:
            standin = WorkloadStandin()  # type: ignore[abstract]
            socket = directory / f"{capability}-spire.sock"
            agents.append(await agent(socket, standin))
            await standin.answers.put(domain.answer(identity_of(capability)))
            found[capability] = WorkloadIdentity(f"unix://{socket}", retry=(0.01, 0.05))
            await found[capability].start(5)
        yield found
    finally:
        for each in found.values():
            await each.stop()
        for server in agents:
            with contextlib.suppress(Exception):
                await server.stop(None)


async def flow_port(
    runtime: Runtime, identity: WorkloadIdentity | None, port: int = 0, port_class: type[FlowPort] = FlowPort
) -> tuple[grpc.aio.Server, int]:
    """The runtime's flow port, serving the flows of its binding layer: over mutual TLS with its identity, or
    without TLS where it has none."""
    server = grpc.aio.server()
    binding_pb2_grpc.add_FlowServiceServicer_to_server(port_class(None, runtime.layer, DIRECT), server)
    bound = (
        identity.serve_port(server, f"localhost:{port}")
        if identity is not None
        else server.add_insecure_port(f"localhost:{port}")
    )
    await server.start()
    return server, bound


async def until(condition: Callable[[], bool], within: float = 5.0) -> None:
    for _ in range(int(within / 0.01)):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("the condition did not hold in time")


def observation(n: int) -> dict[str, Any]:
    return {
        "envelope": {"id": f"obs-{n}", "contract": "transport/contract/link-observation@2.2.0"},
        "value": n * 1.5,
        "at": "2026-12-13T09:00:00.120Z",
    }


def insight(n: int) -> dict[str, Any]:
    return {"envelope": {"id": f"ins-{n}", "contract": "transport/contract/link-forecast@1.3.0"}, "n": n}


def intent(n: int, valid_s: float = 5.0) -> dict[str, Any]:
    until_at = (datetime.now(UTC) + timedelta(seconds=valid_s)).isoformat().replace("+00:00", "Z")
    return {"envelope": {"id": f"int-{n}", "validUntil": until_at}, "parameters": {"power": 20}}


def test_observations_flow_over_a_local_binding_from_the_subscription_where_delivered_at_most_once(
    sockets: Path,
) -> None:
    """The socket a stopped process left is taken; the observation published before the Analytics Engine
    subscribed is not delivered, those after it are, each as it was published."""
    ms, ae = Runtime("ms"), Runtime("ae")
    socket = sockets / "b-0042-88e3ed9f-ms-ae.sock"
    left = socketlib.socket(socketlib.AF_UNIX)
    left.bind(str(socket))
    left.close()

    async def scenario() -> list[Mapping[str, Any]]:
        assert socket.exists()
        await ms.open()
        await ae.open()
        await ms.layer.follow(realized(1, local("b-0042-88e3ed9f-ms-ae", "obs-links", socket, "ae")))
        await ms.layer.publish("b-0042-88e3ed9f-ms-ae", observation(1))
        await ae.layer.follow(realized(1, local("b-0042-88e3ed9f-ms-ae", "obs-links", socket, "ms")))
        outbox = ms.layer._outboxes["b-0042-88e3ed9f-ms-ae"]
        await until(lambda: outbox.streams == 1)
        for n in (2, 3):
            await ms.layer.publish("b-0042-88e3ed9f-ms-ae", observation(n))
        await until(lambda: len(ae.taken) == 2)
        await asyncio.sleep(0.05)
        found = ae.documents()
        await ae.layer.close()
        await ms.layer.close()
        return found

    assert asyncio.run(scenario()) == [observation(2), observation(3)]
    assert all(i.binding == "b-0042-88e3ed9f-ms-ae" and i.egress is not None for i in ae.taken)
    assert ms.faults == [] and ae.faults == []
    assert not socket.exists()
    blocked = sockets / "blocked.sock"
    blocked.write_text("not a socket")
    other = Runtime("ms")

    async def refused() -> None:
        await other.open()
        await other.layer.follow(realized(1, local("b-0042-88e3ed9f-ms-ae", "obs-links", blocked, "ae")))
        await other.layer.close()

    asyncio.run(refused())
    assert [b for b, _ in other.faults] == ["b-0042-88e3ed9f-ms-ae"] and "cannot be served" in other.faults[
        0
    ][1]
    assert blocked.read_text() == "not a socket"


def test_a_consumer_resumes_after_the_last_it_processed_whatever_identities_it_keeps(
    sockets: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The consumer keeps one identity alone: resumed after a loss, it still takes each insight once, as it
    subscribes after the last it processed."""
    monkeypatch.setattr(flows, "SEEN", 1)
    socket = sockets / "b-0042-88e3ed9f-ae-de.sock"

    async def scenario() -> list[Mapping[str, Any]]:
        ae, de = Runtime("ae"), Runtime("de")
        await ae.open()
        await de.open()
        await ae.layer.follow(realized(2, local("b-0042-88e3ed9f-ae-de", "ins-forecast", socket, "de")))
        await de.layer.follow(realized(4, local("b-0042-88e3ed9f-ae-de", "ins-forecast", socket, "ae")))
        for n in (1, 2, 3):
            await ae.layer.publish("b-0042-88e3ed9f-ae-de", insight(n))
        await until(lambda: len(de.taken) == 3)
        await ae.layer.follow(realized(3))
        await ae.layer.follow(realized(5, local("b-0042-88e3ed9f-ae-de", "ins-forecast", socket, "de")))
        await ae.layer.publish("b-0042-88e3ed9f-ae-de", insight(4))
        await until(lambda: len(de.taken) >= 4)
        await asyncio.sleep(0.1)
        await de.layer.close()
        await ae.layer.close()
        return de.documents()

    assert asyncio.run(scenario()) == [insight(n) for n in (1, 2, 3, 4)]


def test_insights_resume_over_a_direct_binding_from_the_last_processed_each_once(sockets: Path) -> None:
    """The flow port stops and comes back: the consumer resumes after the last insight it processed; the
    producer starts again, a new epoch: the consumer takes its insights from the first. A message of an older
    generation reaches the consumer's ingress, which discards it ([FW] 3.11)."""

    async def scenario() -> Runtime:
        async with identities(sockets, "ae", "de") as ids:
            ae, de = Runtime("ae", ids["ae"]), Runtime("de", ids["de"])
            await ae.open()
            await de.open()
            server, port = await flow_port(ae, ids["ae"])
            await ae.layer.follow(realized(2, direct("b-0042-88e3ed9f-ae-de", "ins-forecast", port, "de")))
            await de.layer.follow(realized(4, direct("b-0042-88e3ed9f-ae-de", "ins-forecast", port, "ae")))
            for n in (1, 2):
                await ae.layer.publish("b-0042-88e3ed9f-ae-de", insight(n))
            await until(lambda: len(de.taken) == 2)
            stale = insight(9)
            stale["envelope"]["generation"] = 3
            await ae.layer.outbox("b-0042-88e3ed9f-ae-de").put(
                binding_pb2.FlowMessage(
                    binding="b-0042-88e3ed9f-ae-de",
                    id="stale",
                    generation=3,
                    payload=json.dumps(stale).encode(),
                )
            )
            await until(lambda: len(de.discarded) == 1)
            await server.stop(None)
            await until(lambda: len(de.faults) == 1)
            await ae.layer.publish("b-0042-88e3ed9f-ae-de", insight(3))
            server, _ = await flow_port(ae, ids["ae"], port)
            await until(lambda: len(de.taken) == 3)
            await ae.layer.publish("b-0042-88e3ed9f-ae-de", insight(4))
            await until(lambda: len(de.taken) == 4)
            await server.stop(None)
            await ae.layer.close()
            again = Runtime("ae", ids["ae"])
            await again.open()
            await again.layer.follow(realized(2, direct("b-0042-88e3ed9f-ae-de", "ins-forecast", port, "de")))
            await again.layer.publish("b-0042-88e3ed9f-ae-de", insight(5))
            server, _ = await flow_port(again, ids["ae"], port)
            await until(lambda: len(de.taken) == 5)
            await asyncio.sleep(0.1)
            await de.layer.close()
            await again.layer.close()
            await server.stop(None)
            return de

    de = asyncio.run(scenario())
    assert de.documents() == [insight(n) for n in (1, 2, 3, 4, 5)]
    assert [(i.document["n"], why) for i, why in de.discarded] == [
        (9, "generation 3, the binding record holds 4")
    ]
    assert {b for b, _ in de.faults} == {"b-0042-88e3ed9f-ae-de"}
    assert "was lost" in de.faults[0][1]


def test_an_intent_is_sent_until_a_receipt_answers_it_and_taken_once(sockets: Path) -> None:
    async def scenario() -> tuple[Runtime, Runtime, list[str]]:
        async with identities(sockets, "de", "act") as ids:
            de, act = Runtime("de", ids["de"]), Runtime("act", ids["act"])
            act.answer = lambda i: (
                Cycle(Outcome.REJECTED, faults=(Fault(FaultKind.ING_SCHEMA, i.binding, "no parameters"),))
                if "refuse" in i.document
                else Cycle(Outcome.PUBLISHED)
            )
            await de.open()
            await act.open()
            server, port = await flow_port(act, ids["act"])
            await act.layer.follow(realized(3, direct("b-0042-88e3ed9f-de-act", "int-actions", port, "de")))
            await de.layer.follow(realized(4, direct("b-0042-88e3ed9f-de-act", "int-actions", port, "act")))
            await de.layer.publish("b-0042-88e3ed9f-de-act", intent(1))
            await until(lambda: len(act.taken) == 1)
            await server.stop(None)
            await de.layer.publish(
                "b-0042-88e3ed9f-de-act", intent(2)
            )  # sent again until the Actuator answers
            await asyncio.sleep(0.2)
            server, _ = await flow_port(act, ids["act"], port)
            await until(lambda: len(act.taken) == 2)
            await de.layer.publish("b-0042-88e3ed9f-de-act", {**intent(3), "refuse": True})
            await until(lambda: len(act.taken) == 3)
            answers = []
            async with grpc.aio.secure_channel(
                f"localhost:{port}", ids["de"].channel_credentials()
            ) as channel:
                stub = binding_pb2_grpc.FlowServiceStub(channel)
                again = binding_pb2.FlowMessage(
                    binding="b-0042-88e3ed9f-de-act", id="repeated", generation=4, payload=b'{"envelope": {}}'
                )
                for _ in range(2):
                    receipt = await stub.Intent(again, timeout=2)
                    answers.append(binding_pb2.IntentReceipt.Result.Name(receipt.result))
                refused = await stub.Intent(
                    binding_pb2.FlowMessage(
                        binding="b-0042-88e3ed9f-de-act", id="r", generation=4, payload=b'{"refuse": 1}'
                    ),
                    timeout=2,
                )
                answers.append(
                    f"{binding_pb2.IntentReceipt.Result.Name(refused.result)} {refused.reason_code}"
                )
                stale = intent(9)
                stale["envelope"]["generation"] = 3
                for call in (
                    binding_pb2.FlowMessage(
                        binding="b-0042-88e3ed9f-de-act",
                        id="s",
                        generation=3,
                        payload=json.dumps(stale).encode(),
                    ),
                    binding_pb2.FlowMessage(
                        binding="b-0042-88e3ed9f-de-act", id="p", generation=5, probe=True
                    ),
                ):
                    with pytest.raises(grpc.aio.AioRpcError) as raised:
                        await stub.Intent(call, timeout=2)
                    answers.append(f"{raised.value.code().name} {reason_of(raised.value)}")
            await server.stop(None)
            await de.layer.publish("b-0042-88e3ed9f-de-act", intent(4, valid_s=0.3))
            await until(lambda: len(de.faults) == 1)
            await de.layer.close()
            await act.layer.close()
            return de, act, answers

    de, act, answers = asyncio.run(scenario())
    assert [i.document.get("envelope", {}).get("id") for i in act.taken] == [
        "int-1",
        "int-2",
        "int-3",
        None,
        None,
    ]
    assert answers == [
        "ACCEPTED",
        "DUPLICATE",
        "REFUSED ING-SCHEMA",
        "FAILED_PRECONDITION GEN-STALE",  # an intent of a retired generation, refused as on every interface
        "FAILED_PRECONDITION GEN-STALE",  # a probe of another generation than the binding's
    ]
    assert [why for _, why in act.discarded] == ["generation 3, the binding record holds 4"]
    assert [b for b, _ in de.faults] == ["b-0042-88e3ed9f-de-act"]
    assert "unanswered within its validity" in de.faults[0][1]


def test_a_call_the_serving_end_does_not_serve_is_refused(sockets: Path) -> None:
    socket = sockets / "b-0042-88e3ed9f-ae-de.sock"

    async def scenario() -> list[tuple[grpc.StatusCode, str | None, str]]:
        found = []
        async with identities(sockets, "ms", "ae", "de") as ids:
            ae = Runtime("ae", ids["ae"])
            await ae.open()
            server, port = await flow_port(ae, ids["ae"])

            async def subscription(
                channel: grpc.aio.Channel, call: str, request: binding_pb2.Subscribe
            ) -> None:
                with pytest.raises(grpc.aio.AioRpcError) as raised:
                    async for _ in getattr(binding_pb2_grpc.FlowServiceStub(channel), call)(
                        request, timeout=2
                    ):
                        pass
                error = raised.value
                found.append((error.code(), reason_of(error), error.details() or ""))

            insights = binding_pb2.Subscribe(binding="b-0042-88e3ed9f-ae-de", generation=4)
            async with grpc.aio.secure_channel(
                f"localhost:{port}", ids["de"].channel_credentials()
            ) as de_channel:
                await subscription(de_channel, "Insights", insights)  # not realized for the runtime yet
                await ae.layer.follow(
                    realized(2, direct("b-0042-88e3ed9f-ae-de", "ins-forecast", port, "de"))
                )
                await subscription(de_channel, "Observations", insights)  # not an observation of it
                await subscription(
                    de_channel,
                    "Insights",
                    binding_pb2.Subscribe(binding="b-0042-88e3ed9f-ae-de", generation=5),
                )
            async with grpc.aio.secure_channel(
                f"localhost:{port}", ids["ms"].channel_credentials()
            ) as ms_channel:
                await subscription(ms_channel, "Insights", insights)  # another caller than the peer
            await ae.layer.follow(realized(3, local("b-0042-88e3ed9f-ae-de", "ins-forecast", socket, "de")))
            async with grpc.aio.secure_channel(
                f"localhost:{port}", ids["de"].channel_credentials()
            ) as de_channel:
                await subscription(de_channel, "Insights", insights)  # a local binding on the flow port
            await ae.layer.close()
            await server.stop(None)
        return found

    found = asyncio.run(scenario())
    denied, stale = grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.FAILED_PRECONDITION
    assert [(code, reason) for code, reason, _ in found] == [
        (grpc.StatusCode.UNAVAILABLE, None),
        (denied, "ING-ORIGIN"),
        (stale, "GEN-STALE"),
        (denied, "ING-ORIGIN"),
        (denied, "ING-ORIGIN"),
    ]
    assert found[0][2] == "the runtime holds no realization of b-0042-88e3ed9f-ae-de yet"
    assert "serves no observation binding b-0042-88e3ed9f-ae-de" in found[1][2]
    assert (
        f"the caller {identity_of('ms')} is not b-0042-88e3ed9f-ae-de's peer {identity_of('de')}"
        in found[3][2]
    )
    assert "b-0042-88e3ed9f-ae-de is a local binding, called as direct" in found[4][2]


def test_the_runtime_at_a_binding_s_calling_end_probes_it(sockets: Path) -> None:
    async def scenario() -> list[tuple[bool, bool, str]]:
        found = []
        async with identities(sockets, "ae", "de", "act", "agenthost") as ids:
            ae, de, act = Runtime("ae", ids["ae"]), Runtime("de", ids["de"]), Runtime("act", ids["act"])
            for each in (ae, de, act):
                await each.open()
            ae_server, ae_port = await flow_port(ae, ids["ae"])
            de_server, de_port = await flow_port(de, ids["de"])
            act_server, act_port = await flow_port(act, ids["act"])
            await ae.layer.follow(realized(2, direct("b-0042-88e3ed9f-ae-de", "ins-forecast", ae_port, "de")))
            await act.layer.follow(
                realized(3, direct("b-0042-88e3ed9f-de-act", "int-actions", act_port, "de"))
            )
            await de.layer.follow(
                realized(
                    4,
                    direct("b-0042-88e3ed9f-ae-de", "ins-forecast", ae_port, "ae"),
                    direct("b-0042-88e3ed9f-de-act", "int-actions", act_port, "act"),
                )
            )
            credentials = ids["agenthost"].channel_credentials()
            async with grpc.aio.secure_channel(f"localhost:{de_port}", credentials) as channel:
                stub = binding_pb2_grpc.FlowServiceStub(channel)

                async def probe(
                    binding: str, deadline_s: float = 2.0, version: int = 4
                ) -> binding_pb2.ProbeResult:
                    deadline = duration_pb2.Duration()
                    deadline.FromMilliseconds(int(deadline_s * 1000))
                    request = binding_pb2.ProbeRequest(
                        instance=INSTANCE, generation=4, binding=binding, deadline=deadline, version=version
                    )
                    return await stub.Probe(request, timeout=5)

                for binding in ("b-0042-88e3ed9f-ae-de", "b-0042-88e3ed9f-de-act"):
                    result = await probe(binding)
                    found.append((result.arrived, result.pending, result.detail))
                    assert result.latency.ToNanoseconds() > 0
                result = await probe("b-0042-88e3ed9f-ae-de", version=5)
                found.append((result.arrived, result.pending, result.detail))
                await act_server.stop(None)
                result = await probe("b-0042-88e3ed9f-de-act", 0.5)
                found.append((result.arrived, result.pending, result.detail))
                for request in (
                    binding_pb2.ProbeRequest(
                        instance=INSTANCE, generation=4, binding="b-0042-88e3ed9f-ae-de", version=4
                    ),
                    binding_pb2.ProbeRequest(
                        instance=INSTANCE,
                        generation=4,
                        binding="b-0042-88e3ed9f-ae-de",
                        deadline=duration_pb2.Duration(seconds=1),
                    ),
                ):
                    with pytest.raises(grpc.aio.AioRpcError) as raised:
                        await stub.Probe(request, timeout=2)
                    found.append((False, False, f"{raised.value.code().name} {reason_of(raised.value)}"))
            async with grpc.aio.secure_channel(f"localhost:{ae_port}", credentials) as channel:
                deadline = duration_pb2.Duration(seconds=1)
                with pytest.raises(grpc.aio.AioRpcError) as raised:
                    await binding_pb2_grpc.FlowServiceStub(channel).Probe(
                        binding_pb2.ProbeRequest(
                            instance=INSTANCE,
                            generation=4,
                            binding="b-0042-88e3ed9f-ae-de",
                            deadline=deadline,
                            version=2,
                        ),
                        timeout=2,
                    )
                found.append((False, False, f"{raised.value.code().name} {reason_of(raised.value)}"))
            for each in (ae, de, act):
                await each.layer.close()
            for server in (ae_server, de_server):
                await server.stop(None)
        return found

    found = asyncio.run(scenario())
    assert found[:2] == [(True, False, ""), (True, False, "")]
    assert found[2] == (False, True, "the runtime holds the realized bindings of version 4, below 5")
    assert found[3][:2] == (False, True) and found[3][2].startswith("the serving end: UNAVAILABLE")
    assert found[4:] == [
        (False, False, "INVALID_ARGUMENT ING-SCHEMA"),
        (False, False, "INVALID_ARGUMENT ING-SCHEMA"),
        (False, False, "PERMISSION_DENIED ING-ORIGIN"),
    ]


def test_the_layer_follows_each_set_of_the_realized_bindings(sockets: Path) -> None:
    first, second = sockets / "first.sock", sockets / "second.sock"

    async def scenario() -> tuple[Runtime, Runtime, Runtime]:
        ms, again, ae = Runtime("ms"), Runtime("ms"), Runtime("ae")
        for each in (ms, again, ae):
            await each.open()
        await ms.layer.follow(realized(1, local("b-0042-88e3ed9f-ms-ae", "obs-links", first, "ae")))
        await again.layer.follow(realized(5, local("b-0042-88e3ed9f-ms-ae", "obs-links", second, "ae")))
        await ae.layer.follow(realized(1, local("b-0042-88e3ed9f-ms-ae", "obs-links", first, "ms")))
        await until(lambda: ms.layer._outboxes["b-0042-88e3ed9f-ms-ae"].streams == 1)
        await ms.layer.publish("b-0042-88e3ed9f-ms-ae", observation(1))
        await until(lambda: len(ae.taken) == 1)
        await ae.layer.follow(realized(5, local("b-0042-88e3ed9f-ms-ae", "obs-links", second, "ms")))
        await until(lambda: again.layer._outboxes["b-0042-88e3ed9f-ms-ae"].streams == 1)
        await until(lambda: ms.layer._outboxes["b-0042-88e3ed9f-ms-ae"].streams == 0)
        await again.layer.publish("b-0042-88e3ed9f-ms-ae", observation(2))
        await ms.layer.publish("b-0042-88e3ed9f-ms-ae", observation(3))
        await until(lambda: len(ae.taken) == 2)
        await ae.layer.follow(realized(6))
        await again.layer.follow(
            realized(
                7,
                RealizedBinding(
                    "b-0042-88e3ed9f-ms-ae", "obs-links", "dataContinuum", None, "u6g.flow.x", ""
                ),
            )
        )
        assert not second.exists()
        await until(lambda: bool(again.streams.clients))
        assert list(again.layer._outs) == ["b-0042-88e3ed9f-ms-ae"] and again.streams.clients == [
            ("u6g-stream-kafka-bootstrap.u6g-aeros.svc:9092", "tx-1-link-assurance-0042-88e3ed9f-g4-ms")
        ]
        await asyncio.sleep(0.05)
        for each in (ms, again, ae):
            await each.layer.close()
        return ms, again, ae

    _, again, ae = asyncio.run(scenario())
    assert ae.documents() == [observation(1), observation(2)]
    assert again.faults == [] and ae.faults == []


class Lossy(FlowPort):
    """A flow port that ends each subscription after as many messages as cuts gives in turn, and resumes it
    from earlier than the consumer asked by as many as rewinds gives, as a network that loses and repeats."""

    def __init__(self, checks: Any, flows: Any, transport: str) -> None:
        super().__init__(checks, flows, transport)
        self.cuts: list[int] = []
        self.rewinds: list[int] = []

    async def Insights(
        self, request: binding_pb2.Subscribe, context: Any
    ) -> AsyncIterator[binding_pb2.FlowMessage]:
        allowed = self.cuts.pop(0) if self.cuts else None
        rewind = self.rewinds.pop(0) if self.rewinds else 0
        asked = binding_pb2.Subscribe()
        asked.CopyFrom(request)
        asked.after = max(0, request.after - rewind)
        sent = 0
        async for message in super().Insights(asked, context):
            if allowed is not None and sent >= allowed:
                return
            sent += 1
            yield message


@settings(max_examples=20, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    batches=st.lists(st.integers(min_value=1, max_value=4), min_size=1, max_size=4),
    cuts=st.lists(st.integers(min_value=0, max_value=3), max_size=6),
    rewinds=st.lists(st.integers(min_value=0, max_value=3), max_size=6),
)
def test_14_5_each_message_delivered_at_least_once_reaches_the_consumer_once_in_order(
    batches: list[int], cuts: list[int], rewinds: list[int]
) -> None:
    """Section 14.5: the Analytics Engine publishes its insights in batches on the binding delivered at least
    once, while the network ends the subscriptions after as many messages as cuts gives and resumes them from
    earlier than asked: the Decision Engine's runtime takes each insight once, in the order published."""
    directory = Path(tempfile.mkdtemp(prefix="u6g-"))

    async def scenario() -> list[Mapping[str, Any]]:
        ae, de = Runtime("ae"), Runtime("de")
        await ae.open()
        await de.open()
        server = grpc.aio.server()
        port = Lossy(None, ae.layer, LOCAL)
        port.cuts, port.rewinds = list(cuts), list(rewinds)
        socket = directory / "b-0042-88e3ed9f-ae-de.sock"
        binding_pb2_grpc.add_FlowServiceServicer_to_server(port, server)
        server.add_insecure_port(f"unix://{socket}")
        await server.start()
        ae.layer._realized["b-0042-88e3ed9f-ae-de"] = local(
            "b-0042-88e3ed9f-ae-de", "ins-forecast", socket, "de"
        )
        await de.layer.follow(realized(4, local("b-0042-88e3ed9f-ae-de", "ins-forecast", socket, "ae")))
        published = 0
        for size in batches:
            for _ in range(size):
                published += 1
                await ae.layer.publish("b-0042-88e3ed9f-ae-de", insight(published))
            await asyncio.sleep(0.01)
        await until(lambda: len(de.taken) >= published)
        await asyncio.sleep(0.05)
        await de.layer.close()
        await ae.layer.close()
        await server.stop(None)
        return de.documents()

    try:
        taken = asyncio.run(scenario())
    finally:
        shutil.rmtree(directory)
    assert taken == [insight(n) for n in range(1, sum(batches) + 1)]


# A process over its bindings


@pytest.fixture(scope="module")
def store() -> Iterator[Server]:
    with running() as instance:
        yield instance


def test_a_decision_engines_process_takes_its_insight_and_sends_its_intent_over_its_bindings(
    store: Server, sockets: Path
) -> None:
    """The Decision Engine's three bindings realized as local ones by the agent host: the insight the
    Analytics Engine's end publishes reaches the process, and the intent it mediates reaches the Actuator's
    end with the digest its verdict binds, the document as the Decision Engine sent it."""
    w, copies = realized_world()
    for flow in ("ins-forecast", "int-actions", "out-feedback"):
        resource = w.cluster.objects[("Binding", "u6g-agents", f"{NAME.resource_name}-g4-{flow}")]
        resource["spec"]["kind"] = "local"
        binding = resource["metadata"]["labels"]["agents.unity6g.io/binding"]
        resource["status"]["realized"] = {"endpoint": f"unix://{sockets / binding}.sock"}
    ae, act = Runtime("ae"), Runtime("act")
    now = datetime.now(UTC)

    class Decider:
        async def decide(self, request: logic_pb2.DecideRequest) -> logic_pb2.DecideResponse:
            found = proposal("link-0041")
            found.rationale.insights[:] = [i.envelope.id for i in request.insights]
            return logic_pb2.DecideResponse(proposals=[found])

    async def scenario() -> tuple[bool, binding_pb2.ProbeResult]:
        await copies.apply_record(await record(1, "closedLoopFull"))
        host, target = await serve(copies, events)
        env = read_environment(environ(sockets, "de"))
        await ae.open()
        await act.open()
        await ae.layer.follow(
            realized(
                2,
                local("b-0042-88e3ed9f-ae-de", "ins-forecast", sockets / "b-0042-88e3ed9f-ae-de.sock", "de"),
            )
        )
        await act.layer.follow(
            realized(
                4,
                local("b-0042-88e3ed9f-de-act", "int-actions", sockets / "b-0042-88e3ed9f-de-act.sock", "de"),
                local(
                    "b-0042-88e3ed9f-act-de", "out-feedback", sockets / "b-0042-88e3ed9f-act-de.sock", "de"
                ),
            )
        )
        try:
            async with endpoint(Clock(now)) as fabric:
                configured(
                    DE_BASE,
                    sockets,
                    authority={"address": target, "lease": "PT5S"},
                    fabric={"address": fabric.address, "mediationDeadline": "PT0.5S"},
                    state={"url": store.url, "prefix": f"u6g:tx-1:tx-1-de-{uuid.uuid4().hex[:12]}:"},
                )
                layer = FlowBindings(None, retry=(0.01, 0.05))
                systems = Systems(identity=Plaintext(), bindings=layer, states=States())
                process = RuntimeProcess(
                    env, read_configuration(env), systems, retry=(0.01, 0.05), readiness_s=0.05
                )
                async with logic_serving(Decider(), "de", sockets / "logic.sock", pinned(DE_BASE)):
                    await process.start()
                    await until(lambda: process.ready)
                    await until(lambda: ae.layer._outboxes["b-0042-88e3ed9f-ae-de"].streams == 1)
                    await ae.layer.publish("b-0042-88e3ed9f-ae-de", de_insight("link-0041", at=now))
                    await until(lambda: len(act.taken) == 1)
                    async with grpc.aio.insecure_channel(f"127.0.0.1:{process.port}") as channel:
                        request = binding_pb2.ProbeRequest(
                            instance=INSTANCE,
                            generation=4,
                            binding="b-0042-88e3ed9f-ae-de",
                            deadline=Duration(seconds=2),
                            version=1,
                        )
                        probed = await binding_pb2_grpc.FlowServiceStub(channel).Probe(request, timeout=5)
                    await ae.layer.close()
                    await until(lambda: bool(faults()))
                    await process.stop(5)
                    stopped = layer._closed
        finally:
            await host.stop(None)
            await ae.layer.close()
            await act.layer.close()
        return stopped, probed

    def faults() -> list[dict[str, Any]]:
        kept = events.latest.get((INSTANCE, 4), ())
        return [json_format.MessageToDict(e.detail) for e in kept if e.kind == Event.BINDING_FAULT]

    events = Events()
    stopped, probed = asyncio.run(scenario())
    assert stopped and probed.arrived and probed.latency.ToNanoseconds() > 0
    assert [f["binding"] for f in faults()] == ["b-0042-88e3ed9f-ae-de"]
    [taken] = act.taken
    sent = taken.document
    assert taken.binding == "b-0042-88e3ed9f-de-act" and sent["parameters"] == {"profile": "qam-64"}
    token = sent["envelope"]["verdict"]["token"]
    claims = json.loads(base64.urlsafe_b64decode(token.split(".")[1] + "=" * (-len(token.split(".")[1]) % 4)))
    assert claims["intent"] == intent_digest(sent)
