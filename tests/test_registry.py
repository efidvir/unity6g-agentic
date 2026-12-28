"""Work item 1.12, the registry of an AI/ML domain with its history and the relay of its outbox (u6g_registry;
specification Section 16.2, [FW] 3.5.22), on the bus in the process, with the agent host of test_lifecycle as
the DMO that hosts the reference agent.

- Section 16.2: a gate that passed raises the enforced copy by one authority record, which the relay signs
  with the AI/ML domain's key and publishes once on the agent's topic; a gate that failed decides nothing.
- decide() raises and lowers within the ceiling and for the generation held, and refuses anything else with
  every reason, writing nothing.
- A lowering the DMO made at once is recorded as the DMO reported it, with no record of the registry's own; a
  termination the DMO confirmed is recorded, and the registry stops reading the agent's topic.
- A message that does not hold, from another domain, of another generation or for an instance the registry
  does not hold, decides nothing and is logged.
- An entry admission hands over is refused with every reason where it is not one the registry writes; the
  same entry again under its grant is the same admission, and one of the generation under another grant is
  refused.
- The relay: a record published before a stop and left unmarked is found on the topic and marked, and
  test_16_2_each_record_reaches_the_agents_topic_once_and_the_history_stays_as_written over generated
  decisions, stops and outages of the bus (a property test)."""

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from dataclasses import dataclass

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from pydantic import BaseModel
from test_agenthost import NAME, SITE
from test_lifecycle import (
    AGENT,
    DOMAIN,
    DOWN,
    MOMENT,
    Bench,
    bench_of,
    envelope_of,
    quiet,
    request,
    stopped,
    termination,
    until,
    valid,
)
from test_realization import KEYS, NOW, REQUEST, RESOURCE, SIGNER
from u6g import jws
from u6g.authority.states import rank
from u6g.generated.bus.activation_gate_result_schema import ActivationGateResult
from u6g.generated.bus.agent_instantiation_status_schema import AgentInstantiationStatus
from u6g.generated.bus.agent_termination_schema import AgentTermination
from u6g.generated.bus.authority_state_change_schema import AuthorityStateChange
from u6g.generated.bus.message_schema import BusMessage
from u6g.generated.registry.authority_transition_schema import AuthorityTransition
from u6g.generated.registry.registry_entry_schema import RegistryEntry
from u6g_adapters_idmo.bus import BusUnavailable
from u6g_adapters_idmo.memory import MemoryBroker, MemoryBus
from u6g_adapters_idmo.messages import agent_message, domain_party, encode
from u6g_agenthost.memory import MemoryRuntimes
from u6g_registry.memory import MemoryStore
from u6g_registry.registry import Registry
from u6g_registry.relay import Relay
from u6g_registry.store import RegistryRefused

ISSUER = "aiml-1"
GROUP = f"u6g-registry.{ISSUER}"
INSTANCE = str(NAME)
GRANTED = jws.claims_of(REQUEST.grant["signature"])
ENTRY = RegistryEntry.model_validate(
    {
        "instance": INSTANCE,
        "generation": 4,
        "writer": ISSUER,
        "domain": DOMAIN,
        "kind": "local",
        "descriptor": {"ref": REQUEST.descriptor_ref, "contentHash": GRANTED["descriptor"]},
        "classification": {
            "composition": "closedLoop",
            "scope": "local",
            "conformance": "normative",
            "latency": "nonRealTime",
            "effectiveLatency": "nonRealTime",
        },
        "state": "admittedNotActive",
        "ceiling": GRANTED["ceiling"],
        "band": GRANTED["band"],
        "controlScope": GRANTED["controlScope"],
        "grant": dict(REQUEST.grant),
        "seq": 0,
        "admitted": MOMENT,
    }
)
STATES = ["monitoringOnly", "advisory", "closedLoopReduced", "closedLoopFull", "suspended"]


@dataclass
class Domain:
    """The AI/ML domain's registry on the bus: its store, its client and its relay, running."""

    registry: Registry
    store: MemoryStore
    bus: MemoryBus
    relay: Relay
    task: asyncio.Task[None]


async def domain_of(broker: MemoryBroker, store: MemoryStore | None = None) -> Domain:
    store = store or MemoryStore()
    held: list[Registry] = []

    async def handler(topic: str, message: BusMessage) -> None:
        await held[0].received(topic, message)

    bus = MemoryBus(broker, group=GROUP, handler=handler)
    relay = Relay(store, bus, bus, SIGNER, ISSUER, lambda: NOW, 0.05)
    registry = Registry(store, bus, relay, ISSUER, lambda: NOW)
    held.append(registry)
    await registry.start()
    return Domain(registry, store, bus, relay, asyncio.create_task(relay.run()))


async def ended(d: Domain) -> None:
    d.task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await d.task
    await d.bus.stop()


def copy_state(b: Bench, resource: str = RESOURCE, generation: int = 4) -> str | None:
    """The state of the copy of the generation given, which the agent host names by it."""
    found = b.w.cluster.objects.get(("AuthorityCopy", SITE.namespace, f"{resource}-g{generation}"))
    return None if found is None else str(found["spec"]["state"])


def records_on(broker: MemoryBroker) -> list[BusMessage]:
    return [m for m in broker.messages(AGENT) if m.message_type == "AuthorityRecord"]


def seq_of(message: BusMessage) -> int:
    claims = jws.verify(envelope_of(message)["payload"]["record"], KEYS, ISSUER, jws.RECORD)
    return int(claims["seq"])


async def read_through(d: Domain, broker: MemoryBroker, topic: str = AGENT) -> None:
    """Returns once the registry read every record the topic holds."""
    key = (f"{GROUP}.{topic}", topic)
    await until(
        lambda: broker.committed.get(key, 0) >= len(broker.topics.get(topic, [])), "the registry read"
    )


@contextlib.asynccontextmanager
async def activated(runtimes: MemoryRuntimes | None = None) -> AsyncIterator[tuple[Bench, Domain]]:
    """The reference agent admitted by the registry, then realized and gated by the agent host."""
    b = await bench_of(runtimes=runtimes)
    d = await domain_of(b.broker)
    try:
        await d.registry.admit(ENTRY)
        await b.requester.publish(DOWN, request())
        await until(
            lambda: any(m.message_type == "ActivationGateResult" for m in b.broker.messages(AGENT)),
            "the gate's result",
        )
        await quiet(b)
        yield b, d
    finally:
        await ended(d)
        await stopped(b)


# The first authority state


def test_16_2_a_gate_that_passed_raises_the_copy_by_one_record_published_once() -> None:
    async def scenario() -> None:
        async with activated() as (b, d):
            await until(lambda: copy_state(b) == "closedLoopFull", "the copy raised")
            await quiet(b)
            await read_through(d, b.broker)
            found = records_on(b.broker)
            assert len(found) == 1 and valid(found[0]) == []
            envelope = envelope_of(found[0])
            assert envelope["sender"] == domain_party(ISSUER).model_dump()
            assert envelope["recipient"] == domain_party(DOMAIN).model_dump()
            assert envelope["idempotencyKey"] == f"{INSTANCE}/4/{DOMAIN}/record-1"
            claims = jws.verify(envelope["payload"]["record"], KEYS, ISSUER, jws.RECORD)
            assert (claims["sub"], claims["gen"], claims["seq"], claims["state"]) == (
                INSTANCE,
                4,
                1,
                "closedLoopFull",
            )
            history = await d.store.history(INSTANCE)
            assert [(t.from_, t.to, t.decider, t.record) for t in history] == [
                (None, "admittedNotActive", "admission", None),
                ("admittedNotActive", "closedLoopFull", "activation gate", 1),
            ]
            assert history[1].evidence["outcome"] == "full" and history[1].evidence["checks"]
            entry = await d.store.entry(INSTANCE)
            assert entry is not None and (entry.state, entry.seq) == ("closedLoopFull", 1)
            assert await d.store.pending() == []

    asyncio.run(scenario())


def test_a_gate_that_failed_decides_nothing() -> None:
    async def scenario() -> None:
        runtimes = MemoryRuntimes(lambda: NOW, failing={("ms", "liveObservation"): "GATE-LIVE-OBSERVATION"})
        async with activated(runtimes) as (b, d):
            await read_through(d, b.broker)
            assert records_on(b.broker) == [] and copy_state(b) == "admittedNotActive"
            assert [t.to for t in await d.store.history(INSTANCE)] == ["admittedNotActive"]

    asyncio.run(scenario())


# Decisions of evaluation and the operators


def test_a_decision_within_the_ceiling_is_recorded_and_published_and_any_other_refused_writing_nothing() -> (
    None
):
    async def scenario() -> None:
        broker = MemoryBroker()
        d = await domain_of(broker)
        try:
            await d.registry.admit(ENTRY.model_copy(update={"ceiling": "closedLoopReduced"}))
            with pytest.raises(RegistryRefused) as refused:
                await d.registry.decide(
                    INSTANCE, 3, "terminated", cause="end", evidence={}, decider="operator"
                )
            assert len(refused.value.reasons) == 2
            with pytest.raises(RegistryRefused, match="above the ceiling closedLoopReduced"):
                await d.registry.decide(
                    INSTANCE, 4, "closedLoopFull", cause="up", evidence={}, decider="evaluation"
                )
            assert len(await d.store.history(INSTANCE)) == 1 and await d.store.pending() == []
            await d.registry.decide(
                INSTANCE, 4, "advisory", cause="ev-1", evidence={"report": 1}, decider="evaluation"
            )
            await d.registry.decide(
                INSTANCE, 4, "monitoringOnly", cause="ev-2", evidence={}, decider="evaluation"
            )
            await until(lambda: len(records_on(broker)) == 2, "two records")
            assert [seq_of(m) for m in records_on(broker)] == [1, 2]
            history = await d.store.history(INSTANCE)
            assert [(t.to, t.cause, t.record) for t in history[1:]] == [
                ("advisory", "ev-1", 1),
                ("monitoringOnly", "ev-2", 2),
            ]
        finally:
            await ended(d)

    asyncio.run(scenario())


# What the DMO reports


def test_a_lowering_the_dmo_made_is_recorded_as_reported_with_no_record() -> None:
    async def scenario() -> None:
        async with activated() as (b, d):
            await until(lambda: copy_state(b) == "closedLoopFull", "the copy raised")
            await b.agent_host.copies.lower(INSTANCE, 4, "advisory", "DEM-FAULT-RATE")
            await quiet(b)
            await read_through(d, b.broker)
            last = (await d.store.history(INSTANCE))[-1]
            assert (last.from_, last.to, last.cause, last.decider, last.record) == (
                "closedLoopFull",
                "advisory",
                "DEM-FAULT-RATE",
                f"the DMO of {DOMAIN}",
                None,
            )
            entry = await d.store.entry(INSTANCE)
            assert entry is not None and (entry.state, entry.seq) == ("advisory", 1)
            assert len(records_on(b.broker)) == 1

    asyncio.run(scenario())


def test_a_termination_the_dmo_confirmed_is_recorded_and_the_topic_left() -> None:
    async def scenario() -> None:
        async with activated() as (b, d):
            await until(lambda: copy_state(b) == "closedLoopFull", "the copy raised")
            await b.requester.publish(AGENT, termination())
            await until(lambda: AGENT not in d.bus.reading, "the registry leaves the topic")
            history = await d.store.history(INSTANCE)
            assert history[-1].to == "terminated" and history[-1].decider == f"the DMO of {DOMAIN}"
            assert history[-1].evidence["domains"] == {DOMAIN: "deactivated"}
            with pytest.raises(RegistryRefused, match="is terminated"):
                await d.registry.decide(
                    INSTANCE, 4, "advisory", cause="late", evidence={}, decider="evaluation"
                )

    asyncio.run(scenario())


def gate_result(*, sender: str = DOMAIN, generation: int = 4, instance: str = INSTANCE) -> BusMessage:
    result = ActivationGateResult.model_validate(
        {
            "gate": "trc-" + "0" * 32,
            "checks": [{"check": "liveObservation", "capability": "ms", "passed": True, "at": MOMENT}],
            "outcome": "full",
            "state": "closedLoopFull",
            "at": MOMENT,
        }
    )
    return agent_message(
        result,
        domain_id=sender,
        sender=domain_party(sender),
        recipient=domain_party(ISSUER),
        instance=instance,
        generation=generation,
        key=f"{instance}/{generation}/{sender}/gate-trc",
        causation_id=None,
        now=MOMENT,
    )


def test_a_message_that_does_not_hold_decides_nothing_and_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        broker = MemoryBroker()
        d = await domain_of(broker)
        try:
            await d.registry.admit(ENTRY)
            other = "tx-1/example.link-assurance/i-0099"
            for message in (
                gate_result(sender="tx_2-0b1c"),
                gate_result(generation=3),
                gate_result(instance=other),
            ):
                await broker.append(AGENT, encode(message))
            await read_through(d, broker)
            assert await d.store.pending() == [] and len(await d.store.history(INSTANCE)) == 1
        finally:
            await ended(d)

    with caplog.at_level(logging.WARNING, logger="u6g_registry.registry"):
        asyncio.run(scenario())
    left = [r.getMessage() for r in caplog.records]
    assert any("it comes from tx_2-0b1c" in m for m in left)
    assert any(f"holds no generation 3 of {INSTANCE!r}" in m for m in left)
    assert any("holds no generation 4 of" in m and "i-0099" in m for m in left)


# A replacement beside its incumbent


def from_dmo(payload: BaseModel, generation: int, kind: str) -> BusMessage:
    """A report of the DMO that hosts the instance, of the generation given."""
    return agent_message(
        payload,
        domain_id=DOMAIN,
        sender=domain_party(DOMAIN),
        recipient=domain_party(ISSUER),
        instance=INSTANCE,
        generation=generation,
        key=f"{INSTANCE}/{generation}/{DOMAIN}/{kind}",
        causation_id=None,
        now=MOMENT,
    )


def lowering(generation: int, start: str, to: str, version: int) -> BusMessage:
    """AuthorityStateChange of a lowering the DMO's copy made at once."""
    change = AuthorityStateChange.model_validate(
        {"from": start, "to": to, "cause": "DEM-FAULT-RATE", "version": version, "at": MOMENT}
    )
    return from_dmo(change, generation, f"change-{version}")


def deactivated(generation: int) -> BusMessage:
    """AgentTermination, the DMO's confirmation that the domain deactivated the generation."""
    confirmation = AgentTermination.model_validate(
        {"cause": "terminated", "domains": {DOMAIN: "deactivated"}, "unresolved": [], "complete": True}
    )
    return from_dmo(confirmation, generation, "terminate")


EVENTS = st.lists(
    st.one_of(
        st.tuples(st.just("gate"), st.sampled_from([4, 5]), st.just("")),
        st.tuples(
            st.just("lower"),
            st.sampled_from([4, 5]),
            st.sampled_from(["advisory", "monitoringOnly", "suspended"]),
        ),
        st.tuples(
            st.just("decide"), st.sampled_from([4, 5]), st.sampled_from(["advisory", "closedLoopReduced"])
        ),
        st.tuples(st.just("end"), st.sampled_from([4, 5]), st.just("")),
    ),
    min_size=1,
    max_size=6,
)


@settings(max_examples=15, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(EVENTS)
def test_fw_9_6_1_the_registry_keeps_each_generation_beside_the_other_until_each_ends(
    events: list[tuple[str, int, str]],
) -> None:
    """[FW] 9.6.1: the incumbent keeps its authority until its replacement passes its gate, and a replacement
    that fails takes nothing from it. Over generated reports and decisions of an incumbent and its
    replacement in any order, the registry keeps each generation's entry beside the other's: what concerns one
    generation changes that generation's entry alone, a generation ends by its own termination alone, no
    record of the incumbent is decided once its replacement holds authority, and the registry reads the
    agent's topic until both have ended."""

    async def scenario() -> None:
        broker = MemoryBroker()
        d = await domain_of(broker)
        try:
            await d.registry.admit(ENTRY)
            await d.registry.decide(
                INSTANCE, 4, "closedLoopFull", cause="the gate", evidence={}, decider="gate"
            )
            await d.registry.admit(ENTRY.model_copy(update={"generation": 5}))
            versions = {4: 1, 5: 0}
            for kind, generation, state in events:
                before = {e.generation: e for e in await d.store.entries(INSTANCE)}
                if all(e.state == "terminated" for e in before.values()):
                    break
                last = kind == "end" and before[9 - generation].state == "terminated"
                if kind == "decide":
                    with contextlib.suppress(RegistryRefused):
                        await d.registry.decide(
                            INSTANCE, generation, state, cause="ev", evidence={}, decider="ev"
                        )
                else:
                    if kind == "gate":
                        message = gate_result(generation=generation)
                    elif kind == "lower":
                        versions[generation] += 1
                        message = lowering(generation, before[generation].state, state, versions[generation])
                    else:
                        message = deactivated(generation)
                    await broker.append(AGENT, encode(message))
                    if last and before[generation].state != "terminated":
                        await until(lambda: AGENT not in d.bus.reading, "the registry leaves the topic")
                    else:
                        await read_through(d, broker)
                after = {e.generation: e for e in await d.store.entries(INSTANCE)}
                assert sorted(after) == [4, 5], "each generation keeps its entry"
                assert after[9 - generation] == before[9 - generation], "the other generation's entry stays"
                if after[generation].state == "terminated" != before[generation].state:
                    assert kind == "end", "a generation ends by its own termination"
                if rank(before[5].state) > rank("admittedNotActive") and generation == 4:
                    assert after[4].seq == before[4].seq, (
                        "no record of the incumbent once its replacement acts"
                    )
                assert (AGENT in d.bus.reading) == any(e.state != "terminated" for e in after.values())
        finally:
            await ended(d)

    asyncio.run(scenario())


def test_a_registry_started_reads_the_topic_of_each_instance_it_holds_a_generation_of_in_service() -> None:
    """The registry reads, once started, the topic of an instance whose incumbent ended beside a replacement
    in service, and leaves the topic of an instance whose every generation ended."""

    async def scenario() -> None:
        store = MemoryStore()
        ended_one = ENTRY.model_copy(update={"instance": f"{INSTANCE}0", "state": "terminated"})
        incumbent = ENTRY.model_copy(update={"state": "terminated"})
        replacement = ENTRY.model_copy(update={"generation": 5})
        for entry in (ended_one, incumbent, replacement):
            transition = AuthorityTransition.model_validate(
                {
                    "instance": entry.instance,
                    "generation": entry.generation,
                    "from": None,
                    "to": entry.state,
                    "cause": "a test",
                    "evidence": {},
                    "decider": "admission",
                    "at": MOMENT,
                }
            )
            await store.admit(entry, transition)
        broker = MemoryBroker()
        d = await domain_of(broker, store)
        try:
            assert d.bus.reading == {AGENT}
        finally:
            await ended(d)

    asyncio.run(scenario())


def raised_status(generation: int, replaces: int, *, sender: str = DOMAIN) -> BusMessage:
    """The first AgentInstantiationStatus of a generation the DMO raised for a restart of the one it
    replaces."""
    status = AgentInstantiationStatus.model_validate(
        {
            "state": "inProgress",
            "step": "grantVerified",
            "operation": {"kind": "restart", "replaces": replaces, "cause": "the de runtime asked"},
        }
    )
    return agent_message(
        status,
        domain_id=sender,
        sender=domain_party(sender),
        recipient=domain_party(ISSUER),
        instance=INSTANCE,
        generation=generation,
        key=f"{INSTANCE}/{generation}/{sender}/restart",
        causation_id=None,
        now=MOMENT,
    )


def test_fw_3_11_the_registry_takes_a_generation_the_dmo_raised_beside_the_one_it_replaces(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """[FW] 3.11: the DMO raises an instance's generation at a restart or a move, and the registry takes it
    from its first status, beside the generation it replaces and under the same grant, admitted but not
    active, where the DMO that hosts the instance raised it above every generation held, replacing the newest
    in service; its gate then decides its first state, and the incumbent is retired. A repeat changes
    nothing, and any other is left with every reason."""

    async def scenario() -> None:
        broker = MemoryBroker()
        d = await domain_of(broker)
        try:
            await d.registry.admit(ENTRY)
            await d.registry.decide(
                INSTANCE, 4, "closedLoopFull", cause="the gate", evidence={}, decider="gate"
            )
            for message in (
                raised_status(5, 4, sender="tx_2-0b1c"),
                raised_status(5, 3),
                raised_status(3, 4),
            ):
                await broker.append(AGENT, encode(message))
            await read_through(d, broker)
            assert [e.generation for e in await d.store.entries(INSTANCE)] == [4]
            await broker.append(AGENT, encode(raised_status(5, 4)))
            await broker.append(AGENT, encode(raised_status(5, 4)))
            await read_through(d, broker)
            incumbent, taken = await d.store.entries(INSTANCE)
            assert (incumbent.state, taken.generation, taken.state, taken.seq) == (
                "closedLoopFull",
                5,
                "admittedNotActive",
                0,
            )
            assert taken.grant == incumbent.grant and taken.descriptor == incumbent.descriptor
            history = await d.store.history(INSTANCE)
            assert [(h.generation, h.to, h.decider) for h in history[-1:]] == [
                (5, "admittedNotActive", f"the DMO of {DOMAIN}")
            ]
            assert "a restart of generation 4: the de runtime asked" in history[-1].cause
            await broker.append(AGENT, encode(raised_status(6, 4)))
            await broker.append(AGENT, encode(gate_result(generation=5)))
            await read_through(d, broker)
            assert [(e.generation, e.state) for e in await d.store.entries(INSTANCE)] == [
                (4, "closedLoopFull"),
                (5, "closedLoopFull"),
            ]
            with pytest.raises(RegistryRefused, match="is retired by generation 5"):
                await d.registry.decide(INSTANCE, 4, "advisory", cause="late", evidence={}, decider="ev")
            await broker.append(AGENT, encode(deactivated(4)))
            await broker.append(AGENT, encode(raised_status(6, 4)))
            await read_through(d, broker)
            assert [e.generation for e in await d.store.entries(INSTANCE)] == [4, 5]
        finally:
            await ended(d)

    with caplog.at_level(logging.WARNING, logger="u6g_registry.registry"):
        asyncio.run(scenario())
    left = [r.getMessage() for r in caplog.records]
    assert any("it comes from tx_2-0b1c" in m for m in left)
    assert any("the registry holds no generation 3 of" in m for m in left)
    assert any("generation 3 lies at or below generation 4" in m for m in left)
    assert any("generation 5 of" in m and "stands beside generation 4" in m for m in left)
    assert any("generation 4 of" in m and "is terminated" in m for m in left)


# Admission's entry


def test_an_entry_the_registry_does_not_write_is_refused_with_every_reason() -> None:
    async def scenario() -> None:
        d = await domain_of(MemoryBroker())
        try:
            wrong = ENTRY.model_copy(
                update={"writer": "aiml-2", "state": "advisory", "seq": 1, "ceiling": "admittedNotActive"}
            )
            with pytest.raises(RegistryRefused) as refused:
                await d.registry.admit(wrong)
            assert len(refused.value.reasons) == 3
            first = await d.registry.admit(ENTRY)
            assert await d.registry.admit(ENTRY) == first  # admission repeating its step: the same admission
            assert len(await d.store.history(INSTANCE)) == 1
            other = ENTRY.model_copy(update={"grant": ENTRY.grant.model_copy(update={"ref": "grt-0043"})})
            with pytest.raises(RegistryRefused, match="at generation 4 already"):
                await d.registry.admit(other)
        finally:
            await ended(d)

    asyncio.run(scenario())


# The relay


class Stopped(Exception):
    """The relay's process ends between a publication and its mark."""


class StoppingStore(MemoryStore):
    """A store whose mark of each record of the seqs given fails once: a relay stopping at that moment."""

    def __init__(self, stops: set[int]) -> None:
        super().__init__()
        self.stops = set(stops)

    async def published(self, instance: str, generation: int, seq: int) -> None:
        if seq in self.stops:
            self.stops.discard(seq)
            raise Stopped(f"the relay stopped after publishing record {seq}")
        await super().published(instance, generation, seq)


async def ignore(topic: str, message: BusMessage) -> None:
    return None


def test_a_record_published_before_a_stop_is_found_on_the_topic_and_not_published_again() -> None:
    async def scenario() -> None:
        broker = MemoryBroker()
        store = StoppingStore({1})
        bus = MemoryBus(broker, group=GROUP, handler=ignore)
        registry = Registry(
            store, bus, Relay(store, bus, bus, SIGNER, ISSUER, lambda: NOW, 0.01), ISSUER, lambda: NOW
        )
        await registry.admit(ENTRY)
        await registry.decide(INSTANCE, 4, "advisory", cause="ev-1", evidence={}, decider="evaluation")
        with pytest.raises(Stopped):
            await registry.relay.publish()
        assert len(records_on(broker)) == 1 and len(await store.pending()) == 1
        again = Relay(store, bus, bus, SIGNER, ISSUER, lambda: NOW, 0.01)
        assert await again.publish() == 0
        assert len(records_on(broker)) == 1 and await store.pending() == []
        await bus.stop()

    asyncio.run(scenario())


@pytest.mark.property
@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    st.lists(st.sampled_from(STATES), min_size=1, max_size=6),
    st.sets(st.integers(1, 6)),
    st.sets(st.integers(0, 5)),
)
def test_16_2_each_record_reaches_the_agents_topic_once_and_the_history_stays_as_written(
    decisions: list[str], stops: set[int], outages: set[int]
) -> None:
    """However often the relay stops between a publication and its mark, and the bus refuses a record, each
    record reaches the agent's topic once and in the order of its seq, and the history holds every decision
    as it was written."""

    async def scenario() -> None:
        broker = MemoryBroker()
        store = StoppingStore(stops)
        bus = MemoryBus(broker, group=GROUP, handler=ignore)

        def relay() -> Relay:
            return Relay(store, bus, bus, SIGNER, ISSUER, lambda: NOW, 0.01)

        registry = Registry(store, bus, relay(), ISSUER, lambda: NOW)
        await registry.admit(ENTRY)
        current = registry.relay
        for i, state in enumerate(decisions):
            await registry.decide(
                INSTANCE, 4, state, cause=f"decision {i}", evidence={"i": i}, decider="evaluation"
            )
            broker.unavailable = i in outages
            try:
                await current.publish()
            except BusUnavailable:
                pass
            except Stopped:
                current = relay()
            broker.unavailable = False
        while await store.pending():
            try:
                await current.publish()
            except Stopped:
                current = relay()
        assert [seq_of(m) for m in records_on(broker)] == list(range(1, len(decisions) + 1))
        history = await store.history(INSTANCE)
        assert [(t.from_, t.to, t.decider) for t in history[:1]] == [(None, "admittedNotActive", "admission")]
        assert [(t.to, t.cause, t.evidence, t.record) for t in history[1:]] == [
            (state, f"decision {i}", {"i": i}, i + 1) for i, state in enumerate(decisions)
        ]
        await bus.stop()

    asyncio.run(scenario())
