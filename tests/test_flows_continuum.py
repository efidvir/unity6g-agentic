"""Item 1.10: the binding layer's clients of a binding over the Data Continuum (u6g.binding.flows, u6g.stream;
Sections 14.3 to 14.5, Annex A.1), on a stream layer in memory (tests/stream_standin.py).

- Observations delivered at most once: each a record of the binding's stream keyed by its object and metric,
  with the flow's headers, from the realization on; the consumer's group commits past each record.
- Insights delivered at least once: those published before the realization and while the stream layer was
  lost reach the consumer once each, in order, each loss reported once; a record sent again runs once, the
  group's position keeps a restarted consumer from taking again what it took, and records of another
  binding or generation are fenced.
- What the layer cannot open is reported: a flow with no stream, a realization without its stream, an input
  without its delivery, a configuration without its stream layer.
- The probe: the agent host asks the producer's runtime for probe records and the consumer's for the first
  sent after its call, its latency from egress to arrival; a probe record sent before the call is no answer.
- [FW] 8.1.2: whatever realizations follow one another, the runtime writes and reads the streams the agent
  host realized for its bindings and none other.
- Section 14.5: whatever the stream layer loses and sends again, each message delivered at least once reaches
  the consumer once, in order."""

import asyncio
import json
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import rfc8785
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from stream_standin import MemoryStreams
from test_flows import NAME, Runtime, flow_port, realized, until
from u6g.authority.bindings import RealizedBinding
from u6g.binding.flows import CONTINUUM
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.stream import HEADERS, PROBE, RecordError, flow_record, probe_record
from u6g_agenthost.links import FlowLinks
from u6g_agenthost.ports import Probe, ProbeFailed

OBSERVATIONS, INSIGHTS = "b-0042-88e3ed9f-ms-ae", "b-0042-88e3ed9f-ae-de"
OBS_STREAM = f"u6g.flow.{NAME.resource_name}.g4.obs-links"
INS_STREAM = f"u6g.flow.{NAME.resource_name}.g4.ins-forecast"


def continuum(binding: str, flow: str, stream: str | None) -> RealizedBinding:
    return RealizedBinding(binding, flow, CONTINUUM, None, stream, "")


def observation(n: int, target: str = "link-0041", generation: int = 4) -> dict[str, Any]:
    return {
        "envelope": {
            "id": f"obs-{n}",
            "contract": "transport/contract/link-observation@3.0.0",
            "generation": generation,
        },
        "object": target,
        "metric": "catalog://transport/metric/rsl@1.3.0",
        "value": -40.0 - n,
    }


def insight(n: int, subject: str = "link-0041") -> dict[str, Any]:
    return {
        "envelope": {"id": f"ins-{n}", "contract": "transport/contract/link-forecast@1.3.0", "generation": 4},
        "type": "catalog://transport/insight/fade-forecast@1.2.0",
        "subject": subject,
        "payload": {"n": n},
        "confidence": 0.8,
    }


def run(work: Any) -> Any:
    return asyncio.run(work())


def test_observations_go_at_most_once_on_the_bindings_stream_keyed_by_object_and_metric() -> None:
    streams = MemoryStreams()
    ms, ae = Runtime("ms", streams=streams), Runtime("ae", streams=streams)

    async def scenario() -> None:
        for each in (ms, ae):
            await each.open()
        await ms.layer.publish(OBSERVATIONS, observation(0))
        for each in (ms, ae):
            await each.layer.follow(realized(3, continuum(OBSERVATIONS, "obs-links", OBS_STREAM)))
        await until(lambda: ms.layer._outs[OBSERVATIONS].producer is not None)
        await until(lambda: ae.layer._ins[OBSERVATIONS].joined)
        for n, target in ((1, "link-0041"), (2, "link-0042"), (3, "link-0041")):
            await ms.layer.publish(OBSERVATIONS, observation(n, target))
        await until(lambda: len(ae.taken) == 3)
        for each in (ms, ae):
            await each.layer.close()

    run(scenario)
    records = streams.topic(OBS_STREAM).records()
    assert sorted(json.loads(r.value)["envelope"]["id"] for r in records) == ["obs-1", "obs-2", "obs-3"]
    for record in records:
        document = json.loads(record.value)
        assert record.key == rfc8785.dumps([document["object"], "transport/metric/rsl"])
        assert [name for name, _ in record.headers] == list(HEADERS)
        assert record.header("u6g-binding") == OBSERVATIONS and record.header("u6g-generation") == "4"
        assert record.header("u6g-message") == document["envelope"]["id"]
    on_0041 = [i.document["envelope"]["id"] for i in ae.taken if i.document["object"] == "link-0041"]
    assert on_0041 == ["obs-1", "obs-3"], "one object's records keep their order"
    assert all(i.egress is not None and i.binding == OBSERVATIONS for i in ae.taken)
    group = f"{NAME.resource_name}-g4-ae"
    committed = sum(v for (g, topic, _), v in streams.positions.items() if g == group and topic == OBS_STREAM)
    assert committed == 3 and ms.faults == [] and ae.faults == []


def test_insights_go_at_least_once_through_losses_and_repeats_and_a_restart_takes_nothing_again() -> None:
    streams = MemoryStreams()
    ae, de = Runtime("ae", streams=streams), Runtime("de", streams=streams)
    binding = continuum(INSIGHTS, "ins-forecast", INS_STREAM)

    async def scenario() -> list[str]:
        for each in (ae, de):
            await each.open()
        await ae.layer.publish(INSIGHTS, insight(1))
        for each in (ae, de):
            await each.layer.follow(realized(2, binding))
        await until(lambda: len(de.taken) == 1)
        streams.down = True
        for n in (2, 3):
            await ae.layer.publish(INSIGHTS, insight(n))
        await until(lambda: len(ae.faults) == 1 and len(de.faults) == 1)
        streams.down = False
        await until(lambda: len(de.taken) == 3)
        topic = streams.topic(INS_STREAM)
        partition = next(i for i, log in enumerate(topic.partitions) if log)
        topic.partitions[partition].append(topic.partitions[partition][1])  # the stream layer sends one again
        other = dict(insight(9))
        other["envelope"] = {**other["envelope"], "generation": 3}
        await ae.layer.outbox(INSIGHTS).put(_message(INSIGHTS, other))
        await asyncio.sleep(0.2)
        await de.layer.close()
        again = Runtime("de", streams=streams)
        await again.open()
        await again.layer.follow(realized(2, binding))
        await ae.layer.publish(INSIGHTS, insight(4))
        await until(lambda: len(again.taken) == 1)
        await asyncio.sleep(0.1)
        for each in (ae, again):
            await each.layer.close()
        return [i.document["envelope"]["id"] for i in again.taken]

    restarted = run(scenario)
    assert [i.document["envelope"]["id"] for i in de.taken] == ["ins-1", "ins-2", "ins-3"]
    assert [(i.document["envelope"]["id"], why) for i, why in de.discarded] == [
        ("ins-9", "generation 3, the binding record holds 4")
    ], "a record of an older generation reaches the ingress, which discards it ([FW] 3.11)"
    assert restarted == ["ins-4"]
    assert ae.faults[0][1].startswith(f"the stream layer did not take the records of {INS_STREAM}")
    assert de.faults[0][1].startswith(f"the stream {INS_STREAM} was lost")


def _message(binding: str, document: Mapping[str, Any]) -> Any:
    from u6g.binding.v1 import binding_pb2

    return binding_pb2.FlowMessage(
        binding=binding, id="m-other", generation=4, payload=json.dumps(document).encode()
    )


def test_the_group_commits_before_the_delivery_at_most_once_and_after_it_at_least_once() -> None:
    """A runtime that stops as a record comes: delivered at most once, the record was committed and the next
    consumer of the group goes on after it; at least once, it stays for the next consumer."""
    streams = MemoryStreams()

    async def scenario() -> tuple[list[str], list[str]]:
        found = []
        for producer, consumer, binding, flow, stream, document in (
            ("ms", "ae", OBSERVATIONS, "obs-links", OBS_STREAM, observation(1)),
            ("ae", "de", INSIGHTS, "ins-forecast", INS_STREAM, insight(1)),
        ):
            sender, stopping = Runtime(producer, streams=streams), Runtime(consumer, streams=streams)
            for each in (sender, stopping):
                await each.open()
                await each.layer.follow(realized(1, continuum(binding, flow, stream)))
            await until(lambda s=stopping, b=binding: s.layer._ins[b].joined)  # type: ignore[misc]
            stopping.layer._closed = True
            await until(lambda s=sender, b=binding: s.layer._outs[b].producer is not None)  # type: ignore[misc]
            await sender.layer.publish(binding, document)
            await until(lambda s=stopping, b=binding: s.layer._ins[b].task.done())  # type: ignore[misc]
            await stopping.layer.close()
            following = Runtime(consumer, streams=streams)
            await following.open()
            await following.layer.follow(realized(1, continuum(binding, flow, stream)))
            await until(lambda f=following, b=binding: f.layer._ins[b].joined)  # type: ignore[misc]
            await asyncio.sleep(0.2)
            found.append([i.document["envelope"]["id"] for i in following.taken])
            for each in (sender, following):
                await each.layer.close()
        return found[0], found[1]

    at_most, at_least = run(scenario)
    assert at_most == [], "at most once: committed before the delivery that did not come"
    assert at_least == ["ins-1"], "at least once: left for the next consumer of the group"


def test_an_insights_record_is_keyed_by_its_subject_and_its_insight_type_whatever_its_version() -> None:
    egress = datetime(2026, 12, 15, 9, 0, tzinfo=UTC)
    first = flow_record("insight", INSIGHTS, insight(1), egress)
    later = dict(insight(1), type="catalog://transport/insight/fade-forecast@2.0.0")
    assert first.key == flow_record("insight", INSIGHTS, later, egress).key
    assert first.key == rfc8785.dumps(["link-0041", "transport/insight/fade-forecast"])
    assert [n for n, _ in first.headers] == list(HEADERS) and first.header("u6g-message") == "ins-1"
    for lacking in ("subject", "type", "envelope"):
        with pytest.raises(RecordError):
            flow_record("insight", INSIGHTS, {k: v for k, v in insight(1).items() if k != lacking}, egress)
    with pytest.raises(RecordError, match="the intent flow has no stream on the Data Continuum"):
        flow_record("intent", "b-0042-88e3ed9f-de-act", insight(1), egress)


def test_what_the_layer_cannot_open_over_the_data_continuum_is_reported() -> None:
    streams = MemoryStreams()

    async def scenario() -> list[list[tuple[str, str]]]:
        found = []
        de = Runtime("de", streams=streams)
        await de.open()
        await de.layer.follow(
            realized(
                1,
                continuum("b-0042-88e3ed9f-de-act", "int-actions", "u6g.flow.x.int-actions"),
                continuum(INSIGHTS, "ins-forecast", None),
            )
        )
        found.append(de.faults)
        bare = Runtime("de", streams=streams)
        config = dict(bare_config("de"))
        config["inputs"] = [{k: v for k, v in i.items() if k != "delivery"} for i in config["inputs"]]
        await bare.layer.open(
            RuntimeConfig.model_validate(config), bare.deliver, lambda b, d: bare.faults.append((b, d))
        )
        await bare.layer.follow(realized(1, continuum(INSIGHTS, "ins-forecast", INS_STREAM)))
        found.append(bare.faults)
        none = Runtime("ae", streams=streams)
        config = {k: v for k, v in bare_config("ae").items() if k != "streamLayer"}
        await none.layer.open(
            RuntimeConfig.model_validate(config), none.deliver, lambda b, d: none.faults.append((b, d))
        )
        await none.layer.follow(realized(1, continuum(OBSERVATIONS, "obs-links", OBS_STREAM)))
        found.append(none.faults)
        for each in (de, bare, none):
            await each.layer.close()
        return found

    flows, delivery, layer = run(scenario)
    assert flows == [
        (INSIGHTS, "its realization over the Data Continuum names no stream"),
        ("b-0042-88e3ed9f-de-act", "the intent flow has no stream on the Data Continuum"),
    ]
    assert delivery == [(INSIGHTS, "the configuration gives it no delivery the stream layer keeps: None")]
    assert layer == [
        (OBSERVATIONS, "the configuration names no stream layer for a binding over the Data Continuum")
    ]
    assert streams.clients == []


def bare_config(capability: str) -> Mapping[str, Any]:
    from test_agenthost import CONFIGS

    found: Mapping[str, Any] = CONFIGS[capability]
    return found


def test_the_probe_over_the_data_continuum_answers_with_a_record_sent_after_the_call() -> None:
    streams = MemoryStreams()
    ae, de = Runtime("ae", streams=streams), Runtime("de", streams=streams)
    binding = continuum(INSIGHTS, "ins-forecast", INS_STREAM)

    def probe(version: int) -> Probe:
        return Probe(NAME, 4, INSIGHTS, "b", CONTINUUM, "de", version, sender="ae")

    async def scenario() -> tuple[float, str, str]:
        for each in (ae, de):
            await each.open()
        servers: dict[str, Any] = {}
        ports: dict[str, int] = {}
        try:
            for capability, runtime in (("ae", ae), ("de", de)):
                servers[capability], ports[capability] = await flow_port(runtime, None)
            links = FlowLinks(
                {}, lambda _, __, capability: f"localhost:{ports[capability]}", None, again_s=0.02
            )
            await de.layer.follow(realized(6, binding))
            early = datetime.now(UTC) - timedelta(seconds=5)
            await until(lambda: de.layer._ins[INSIGHTS].joined)
            producer = streams.producer("atLeastOnce")
            await producer.start()
            await producer.send(INS_STREAM, probe_record(INSIGHTS, 4, 6, "p-early", early))
            await until(lambda: INSIGHTS in de.layer._probes)
            later = datetime.now(UTC) + timedelta(seconds=0.2)
            await producer.send(INS_STREAM, probe_record(INSIGHTS, 4, 5, "p-earlier-version", later))
            await producer.send(INS_STREAM, probe_record(INSIGHTS, 3, 6, "p-earlier-generation", later))
            await producer.send(INS_STREAM, probe_record(OBSERVATIONS, 4, 6, "p-other-binding", later))
            with pytest.raises(ProbeFailed) as unsent:
                await links.probe(probe(6), 0.5)
            await ae.layer.follow(realized(6, binding))
            latency = await links.probe(probe(6), 5.0)
            await servers.pop("ae").stop(None)
            with pytest.raises(ProbeFailed) as silent:
                await links.probe(probe(6), 0.5)
            return latency, str(unsent.value), str(silent.value)
        finally:
            for server in servers.values():
                await server.stop(None)
            for each in (ae, de):
                await each.layer.close()

    latency, unsent, silent = run(scenario)
    assert 0.0 <= latency < 0.5
    assert "no probe of version 6 arrived within the deadline; the consumer reads it" in unsent
    assert "; the ae runtime: the runtime holds the realized bindings of version 0, below 6" in unsent
    assert "the ae runtime: UNAVAILABLE" in silent
    records = streams.topic(INS_STREAM).records()
    probes = [r for r in records if r.header(PROBE) is not None]
    assert all(r.value == b"{}" for r in probes) and sorted({str(r.header(PROBE)) for r in probes}) == [
        "5",
        "6",
    ]
    ours = [r for r in probes if r.header("u6g-binding") == INSIGHTS and r.header("u6g-generation") == "4"]
    assert len([r for r in ours if r.header(PROBE) == "6"]) >= 2, "the early one and those the probe asked"


@pytest.mark.property
@settings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    streams_of=st.lists(st.sampled_from(["a", "b", "c"]), min_size=1, max_size=4),
)
def test_fw_8_1_2_the_runtime_uses_the_streams_the_agent_host_realized_and_none_other(
    streams_of: list[str],
) -> None:
    """[FW] 8.1.2: agents open no topic themselves. Whatever streams the agent host realizes the binding on,
    one after another, the producer's records go on the stream realized at the time and the consumer reads
    them there; no other stream gets a record."""
    layer = MemoryStreams()
    ae, de = Runtime("ae", streams=layer), Runtime("de", streams=layer)
    names = [f"u6g.flow.{NAME.resource_name}.g4.ins-{s}" for s in streams_of]

    def took(version: int) -> Callable[[], bool]:
        return lambda: any(i.document["payload"]["n"] == version for i in de.taken)

    async def scenario() -> list[str]:
        for each in (ae, de):
            await each.open()
        for version, name in enumerate(names, start=1):
            for each in (ae, de):
                await each.layer.follow(realized(version, continuum(INSIGHTS, "ins-forecast", name)))
            await until(lambda: de.layer._ins[INSIGHTS].joined)
            await ae.layer.publish(INSIGHTS, insight(version))
            await until(took(version))
        for each in (ae, de):
            await each.layer.close()
        return [i.document["envelope"]["id"] for i in de.taken]

    taken = run(scenario)
    assert set(layer.topics) <= set(names)
    for version, name in enumerate(names, start=1):
        sent = [json.loads(r.value)["envelope"]["id"] for r in layer.topic(name).records()]
        assert f"ins-{version}" in sent
    assert taken[-1] == f"ins-{len(names)}" and len(set(taken)) == len(taken)


@pytest.mark.property
@settings(max_examples=20, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    batches=st.lists(st.integers(min_value=1, max_value=4), min_size=1, max_size=4),
    outages=st.lists(st.booleans(), min_size=1, max_size=4),
    repeats=st.lists(st.integers(min_value=0, max_value=3), max_size=4),
)
def test_14_5_over_the_data_continuum_each_message_at_least_once_reaches_the_consumer_once_in_order(
    batches: list[int], outages: list[bool], repeats: list[int]
) -> None:
    """Section 14.5: the Analytics Engine publishes its insights on one subject in batches while the stream
    layer is lost before some of them and sends records again after: the Decision Engine's runtime takes each
    insight once, in the order published."""
    layer = MemoryStreams()
    ae, de = Runtime("ae", streams=layer), Runtime("de", streams=layer)

    async def scenario() -> list[Mapping[str, Any]]:
        for each in (ae, de):
            await each.open()
            await each.layer.follow(realized(1, continuum(INSIGHTS, "ins-forecast", INS_STREAM)))
        published = 0
        for index, size in enumerate(batches):
            layer.down = outages[index % len(outages)]
            for _ in range(size):
                published += 1
                await ae.layer.publish(INSIGHTS, insight(published))
            await asyncio.sleep(0.03)
            layer.down = False
            back = repeats[index] if index < len(repeats) else 0
            topic = layer.topic(INS_STREAM)
            for log in topic.partitions:
                log.extend(log[max(0, len(log) - back) :])
        await until(lambda: len(de.taken) >= published, within=10.0)
        await asyncio.sleep(0.05)
        for each in (ae, de):
            await each.layer.close()
        return de.documents()

    taken = run(scenario)
    assert taken == [insight(n) for n in range(1, sum(batches) + 1)]


def test_a_stream_records_egress_is_its_sending() -> None:
    streams = MemoryStreams()
    ms, ae = Runtime("ms", streams=streams), Runtime("ae", streams=streams)

    async def scenario() -> None:
        for each in (ms, ae):
            await each.open()
            await each.layer.follow(realized(1, continuum(OBSERVATIONS, "obs-links", OBS_STREAM)))
        await until(
            lambda: ae.layer._ins[OBSERVATIONS].joined and ms.layer._outs[OBSERVATIONS].producer is not None
        )
        before = datetime.now(UTC) - timedelta(milliseconds=1)
        await ms.layer.publish(OBSERVATIONS, observation(1))
        await until(lambda: len(ae.taken) == 1)
        after = datetime.now(UTC) + timedelta(milliseconds=1)
        egress = ae.taken[0].egress
        assert egress is not None and before <= egress <= after
        for each in (ms, ae):
            await each.layer.close()

    run(scenario)
