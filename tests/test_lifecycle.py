"""Work item 1.9, requests to start and stop an agent over the bus (u6g_agenthost.lifecycle): on the IDMO's
topics, in the bus in the process (u6g_adapters_idmo.memory), against the realization's stand-ins.

- AgentInstantiationRequest on the domain's down topic realizes the reference agent: each step is reported as
  AgentInstantiationStatus on the agent's topic, the first two once it opened, then the resolved
  configuration; each message follows the one before it, echoes the key and validates against its schema.
- An instantiation that ends without an instance is answered on the domain's up topic with its diagnosis; a
  request whose envelope, payload, sender, generation, placement or descriptor does not hold is refused with
  every problem, and one addressed to another domain is left.
- AgentTermination on the agent's topic terminates the agent: the copy's suspension is published as
  AuthorityStateChange, the answer is the domain's confirmation, and the AgentInstance goes; a termination
  not requested over the bus is published to the instantiation's requester.
- Sections 15.2 and 16.2: AuthorityRecord on the agent's topic, from the registry of the AI/ML domain that
  admitted the agent, raises the enforced copy, the change published as AuthorityStateChange, and the same
  record again changes nothing; a record that does not hold (another sender, key, generation or instance, a
  seq that does not follow) changes nothing and is logged with every reason.
- Section 19.1: however often a request is repeated, and the agent host restarted between, the agent is
  realized once and each repeat given the earlier answer (a property test); one under another key is
  refused, unless the earlier ended without an instance.
- A procedure that stopped with the agent host is answered once it starts again.
- AgentFeasibilityRequest on the domain's down topic is answered on the up topic, once per key, the answer
  kept, and the instantiation of the generation takes the placement it fixed; a request from a domain that is
  none of the domain's AI/ML domains, or for a descriptor the domain lacks, is refused."""

import asyncio
import contextlib
import copy
import json
import logging
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from test_agenthost import DESCRIPTOR, NAME, PLACEMENT, SITE
from test_contracts import validator
from test_copies import record
from test_realization import GEN, GRANT, KEYS, NOTHING, NOW, REQUEST, RESOURCE, SIGNER, World, world
from u6g.authority.states import rank
from u6g.fabric.token import LocalSigner
from u6g.generated.bus.agent_feasibility_request_schema import AgentFeasibilityRequest
from u6g.generated.bus.agent_instantiation_request_schema import AgentInstantiationRequest
from u6g.generated.bus.agent_termination_schema import AgentTermination
from u6g.generated.bus.authority_record_schema import AuthorityRecord
from u6g.generated.bus.envelope_schema import BusParty
from u6g.generated.bus.message_schema import BusMessage
from u6g.names import InstanceName
from u6g_adapters_idmo import topics
from u6g_adapters_idmo.memory import MemoryBroker, MemoryBus
from u6g_adapters_idmo.messages import (
    agent_message,
    domain_party,
    encode,
    message_id_of,
    request_correlation,
    request_key,
)
from u6g_agenthost.copies import Copies
from u6g_agenthost.feasibility import Facts
from u6g_agenthost.gate import CHECKS, GateRunner
from u6g_agenthost.grant import sign_grant
from u6g_agenthost.lifecycle import FEASIBILITY, Answer, AnsweredPlacements, Answers, BusReports, Lifecycle
from u6g_agenthost.memory import MemoryDescriptors, MemoryPlacements, MemoryRuntimes
from u6g_agenthost.objects import INSTANCE
from u6g_agenthost.operator import STOPPED, AgentHost
from u6g_agenthost.realization import STEPS

DOMAIN = "tx_1-3f9a"
"""The identifier the IDMO assigned the domain at registration."""
US, AIML = domain_party(DOMAIN), domain_party("aiml-1")
DOWN, UP, AGENT = topics.domain_down(DOMAIN), topics.domain_up(DOMAIN), topics.agent(RESOURCE)
GROUP = f"u6g-agenthost.{DOMAIN}"
MOMENT = datetime.fromtimestamp(NOW, UTC)
KEY = f"{NAME}/4/{DOMAIN}/instantiate"
SCHEMAS = {
    "ActivationGateResult": "bus/activation-gate-result.schema.json",
    "AgentFeasibilityRequest": "bus/agent-feasibility-request.schema.json",
    "AgentFeasibilityResponse": "bus/agent-feasibility-response.schema.json",
    "AgentInstantiationRequest": "bus/agent-instantiation-request.schema.json",
    "AgentInstantiationStatus": "bus/agent-instantiation-status.schema.json",
    "AgentTermination": "bus/agent-termination.schema.json",
    "AuthorityRecord": "bus/authority-record.schema.json",
    "AuthorityStateChange": "bus/authority-state-change.schema.json",
}


@dataclass
class Bench:
    """The world of stand-ins, the bus, the agent host's endpoint and the client of the requesting AI/ML
    domain."""

    w: World
    broker: MemoryBroker
    bus: MemoryBus
    agent_host: AgentHost
    lifecycle: Lifecycle
    requester: MemoryBus
    runtimes: MemoryRuntimes


async def bench_of(
    w: World | None = None,
    broker: MemoryBroker | None = None,
    *,
    answered: bool = False,
    runtimes: MemoryRuntimes | None = None,
) -> Bench:
    """The agent host started on the bus: over the same world and broker, an agent host started again; the
    placements its feasibility answers fix where answered, else the reference agent's; the runtimes the gate
    runner reaches, each check passing where none are given."""
    w = w or world()
    broker = broker or MemoryBroker()
    endpoint: list[Lifecycle] = []

    async def handler(topic: str, message: BusMessage) -> None:
        await endpoint[0].received(topic, message)

    async def ignore(topic: str, message: BusMessage) -> None:
        return None

    bus = MemoryBus(broker, group=GROUP, handler=handler)
    reports = BusReports(
        bus, Answers(w.cluster, SITE.namespace), domain_id=DOMAIN, site_domain=SITE.domain, clock=lambda: NOW
    )
    w.host.reports = reports
    copies = Copies(w.cluster, SITE.namespace, KEYS, reports, lambda: NOW)
    agent_host = AgentHost(w.host, copies, 0.2, 60.0)
    runtimes = runtimes or MemoryRuntimes(lambda: NOW)
    lifecycle = Lifecycle(
        agent_host,
        reports,
        MemoryDescriptors({REQUEST.descriptor_ref: DESCRIPTOR}),
        AnsweredPlacements(reports.answers) if answered else MemoryPlacements({(str(NAME), 4): PLACEMENT}),
        Facts(
            ["edge", "regional", "central"], ["tfs"], w.host.links, 0.005, 0.05, frozenset({"python", "rt"})
        ),
        GateRunner(w.cluster, SITE.namespace, copies, runtimes, reports, lambda: NOW, 5.0),
    )
    endpoint.append(lifecycle)
    await lifecycle.start()
    requester = MemoryBus(broker, group="aiml-1", handler=ignore)
    return Bench(w, broker, bus, agent_host, lifecycle, requester, runtimes)


async def stopped(b: Bench) -> None:
    """The agent host's end: its procedures stop, and its client with them."""
    await b.lifecycle.stop()
    await b.bus.stop()


async def quiet(b: Bench, within: float = 10.0) -> None:
    """Returns once the agent host read every record of the topics it reads and no procedure of it runs."""
    for _ in range(int(within / 0.01)):
        await b.lifecycle.settled()
        reading = [(f"{GROUP}.{topic}", topic) for topic in b.bus.reading]
        if all(b.broker.committed[key] >= len(b.broker.topics.get(key[1], [])) for key in reading):
            await asyncio.sleep(0.01)
            if not b.lifecycle.busy:
                return
        await asyncio.sleep(0.01)
    raise AssertionError(f"the agent host was still busy after {within:g} s")


@contextlib.asynccontextmanager
async def started(w: World | None = None) -> AsyncIterator[Bench]:
    b = await bench_of(w)
    try:
        yield b
    finally:
        await stopped(b)


def request(
    *,
    key: str = KEY,
    sender: str = "aiml-1",
    recipient: str = DOMAIN,
    generation: int = 4,
    payload: dict[str, Any] | None = None,
) -> BusMessage:
    found = payload or {
        "descriptorRef": REQUEST.descriptor_ref,
        "grant": dict(REQUEST.grant),
        "values": dict(REQUEST.values),
        "endpoints": [],
    }
    return agent_message(
        AgentInstantiationRequest.model_validate(found),
        domain_id=DOMAIN,
        sender=domain_party(sender),
        recipient=domain_party(recipient),
        instance=str(NAME),
        generation=generation,
        key=key,
        causation_id=None,
        now=MOMENT,
    )


def feasibility(*, request: str = "0042", sender: str = "aiml-1", key: str | None = None) -> BusMessage:
    """AgentFeasibilityRequest of the sender's admission request, naming no instance ([FW] 9.1)."""
    return agent_message(
        AgentFeasibilityRequest.model_validate(
            {"request": request, "descriptorRef": REQUEST.descriptor_ref, "values": dict(REQUEST.values)}
        ),
        domain_id=DOMAIN,
        sender=domain_party(sender),
        recipient=US,
        instance=None,
        generation=None,
        key=key or request_key(sender, request, DOMAIN),
        causation_id=None,
        now=MOMENT,
        correlation=request_correlation(sender, request),
    )


def replacement(
    *, asked: str = "0043", generation: int = 1, instance: str = str(NAME), sender: BusParty = AIML
) -> BusMessage:
    """AgentFeasibilityRequest of an agent replacing the generation of the instance given ([FW] 9.6)."""
    return agent_message(
        AgentFeasibilityRequest.model_validate(
            {
                "request": asked,
                "descriptorRef": REQUEST.descriptor_ref,
                "values": dict(REQUEST.values),
                "replaces": {"instance": instance, "generation": generation},
            }
        ),
        domain_id=DOMAIN,
        sender=sender,
        recipient=US,
        instance=None,
        generation=None,
        key=request_key(sender.id, asked, DOMAIN),
        causation_id=None,
        now=MOMENT,
        correlation=request_correlation(sender.id, asked),
    )


GRANTS = {
    asked: asyncio.run(sign_grant(replace(GRANT, ref=f"grt-{asked}", request=asked), SIGNER))
    for asked in ("0042", "0043", "0044")
}
"""The grants answering the admission requests of the incumbent and of its replacements."""


def instantiation(generation: int, asked: str) -> BusMessage:
    """AgentInstantiationRequest of the generation the feasibility answer to the request assigned, its grant
    answering that request."""
    payload = {
        "descriptorRef": REQUEST.descriptor_ref,
        "grant": dict(GRANTS[asked]),
        "values": dict(REQUEST.values),
        "endpoints": [],
    }
    return request(generation=generation, key=f"{NAME}/{generation}/{DOMAIN}/instantiate", payload=payload)


def termination(
    *, key: str = f"{NAME}/4/{DOMAIN}/terminate", sender: str = "aiml-1", generation: int = 4
) -> BusMessage:
    return agent_message(
        AgentTermination.model_validate({"cause": "the objective is withdrawn"}),
        domain_id="aiml-1",
        sender=domain_party(sender),
        recipient=US,
        instance=str(NAME),
        generation=generation,
        key=key,
        causation_id=None,
        now=MOMENT,
    )


async def held(w: World) -> dict[str, list[str]]:
    """What the instance holds anywhere (test_realization.held, within the running event loop)."""
    objects_held = await w.cluster.labelled({INSTANCE: RESOURCE})
    return {
        "objects": sorted(f"{o['kind']}/{o['metadata']['name']}" for o in objects_held),
        "identities": sorted(i for i in w.identities.entries if "link-assurance-0042-88e3ed9f" in i),
        "topics": sorted(t for t in w.bus.topics if RESOURCE in t),
        "services": sorted(s for s in w.services.services if s.startswith(RESOURCE)),
    }


def envelope_of(message: BusMessage) -> dict[str, Any]:
    assert message.payload is not None
    return message.payload


def answers_on(b: Bench, topic: str) -> list[BusMessage]:
    """The agent host's messages on the topic, in order."""
    return [m for m in b.broker.messages(topic) if envelope_of(m)["sender"] == US.model_dump()]


def summary(message: BusMessage) -> tuple[str, ...]:
    payload = envelope_of(message)["payload"]
    if message.message_type == "AgentInstantiationStatus":
        return (message.message_type, payload["state"], payload.get("step", ""))
    return (message.message_type,)


def valid(message: BusMessage) -> list[str]:
    """What does not hold of a message against the schemas of the base message, the envelope and its type."""
    found = json.loads(encode(message))
    errors = [e.message for e in validator("bus/message.schema.json").iter_errors(found)]
    errors += [e.message for e in validator("bus/envelope.schema.json").iter_errors(found["payload"])]
    schema = validator(SCHEMAS[message.message_type])
    return errors + [e.message for e in schema.iter_errors(found["payload"]["payload"])]


async def until(test: Callable[[], bool], what: str, within: float = 10.0) -> None:
    for _ in range(int(within / 0.01)):
        if test():
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"{what} did not happen within {within:g} s")


# Start


def test_a_request_from_the_bus_realizes_the_agent_reports_each_step_and_runs_the_gate() -> None:
    async def scenario() -> None:
        async with started() as b:
            asked = request()
            await b.requester.publish(DOWN, asked)
            await until(lambda: len(answers_on(b, AGENT)) >= len(STEPS) + 2, "the realization's reports")
            await quiet(b)
            reported = answers_on(b, AGENT)
            assert [summary(m) for m in reported] == [
                *(("AgentInstantiationStatus", "inProgress", step) for step in STEPS),
                ("AgentInstantiationStatus", "realized", ""),
                ("ActivationGateResult",),
            ]
            causes = [message_id_of(asked)] + [message_id_of(m) for m in reported[:-1]]
            for message, cause in zip(reported, causes, strict=True):
                envelope = envelope_of(message)
                assert valid(message) == []
                assert message.domain_id == DOMAIN and message.correlation_id == f"{NAME}/4"
                assert envelope["recipient"] == AIML.model_dump() and envelope["causationId"] == cause
            assert {envelope_of(m)["idempotencyKey"] for m in reported[:-1]} == {KEY}
            realized_message, gated = reported[-2:]
            record = b.w.cluster.objects[("ConfigMap", SITE.namespace, f"rc-{RESOURCE}-g4")]
            configuration = envelope_of(realized_message)["payload"]["resolvedConfiguration"]
            assert configuration == json.loads(record["data"]["record.json"])
            assert all(e["state"] == "open" for e in configuration["entries"])
            answer = await Answers(b.w.cluster, SITE.namespace).get(NAME, 4, "instantiate")
            assert answer is not None and answer.state == "answered" and answer.topic == AGENT
            assert answer.message == realized_message.model_dump()
            assert b.broker.messages(UP) == []
            result = envelope_of(gated)["payload"]
            assert envelope_of(gated)["idempotencyKey"] == f"{NAME}/4/{DOMAIN}/gate-{result['gate']}"
            assert (result["outcome"], result["state"]) == ("full", "closedLoopFull")
            assert [c["check"] for c in result["checks"]] == [
                c.name for c in CHECKS for _ in (c.capabilities or ("",))
            ]
            body = b.w.cluster.objects[("AgentInstance", SITE.namespace, GEN)]
            assert body["status"]["phase"] == "Gating"
            assert body["status"]["gate"] == {
                "outcome": "full",
                "at": result["at"],
                "evidence": result["gate"],
            }

    asyncio.run(scenario())


def test_an_instantiation_that_ends_without_an_instance_is_answered_on_the_up_topic() -> None:
    async def scenario() -> None:
        w = world(not_ready=[f"{GEN}-de"])
        async with started(w) as b:
            asked = request()
            await b.requester.publish(DOWN, asked)
            await until(lambda: answers_on(b, UP) != [], "the failure's answer")
            await quiet(b)
            reported = answers_on(b, AGENT)
            assert [summary(m) for m in reported] == [
                ("AgentInstantiationStatus", "inProgress", step) for step in STEPS[:5]
            ]
            [failure] = answers_on(b, UP)
            payload = envelope_of(failure)["payload"]
            assert valid(failure) == [] and payload["state"] == "failed"
            assert payload["diagnosis"] and "capabilitiesDeployed" in payload["diagnosis"][0]
            assert envelope_of(failure)["causationId"] == message_id_of(reported[-1])
            assert envelope_of(failure)["idempotencyKey"] == KEY
            assert await held(w) == NOTHING
            assert AGENT not in b.bus.reading

    asyncio.run(scenario())


def test_fw_3_5_20_the_agent_is_realized_with_the_model_endpoints_its_request_carries() -> None:
    """[FW] 3.5.20: the realization takes the model endpoints the instantiation request carries, the ones the
    AI/ML domain raised for the instance; the reference agent embeds its model, so an endpoint raised for its
    hook fails the realization, naming it, and leaves nothing."""

    async def scenario() -> None:
        async with started() as b:
            endpoint = {
                "hook": "link-fade-forecaster",
                "model": "mlflow://aiml-1/link-fade-forecaster",
                "inference": "http://link-fade-predictor.u6g-aiml",
                "name": f"{RESOURCE}-link-fade-forecaster",
                "digest": "sha256:9b1ec76c91a3cfea2ad8b620dee021c7576a7df723dcfaaeb3756a9d0c0d47e8",
            }
            payload = {
                "descriptorRef": REQUEST.descriptor_ref,
                "grant": dict(REQUEST.grant),
                "values": dict(REQUEST.values),
                "endpoints": [endpoint],
            }
            await b.requester.publish(DOWN, request(payload=payload))
            await until(lambda: answers_on(b, UP) != [], "the failure's answer")
            await quiet(b)
            [failure] = answers_on(b, UP)
            payload = envelope_of(failure)["payload"]
            assert valid(failure) == [] and payload["state"] == "failed"
            assert any(
                "a model endpoint was raised for link-fade-forecaster, which no hook serves at an endpoint"
                in d
                for d in payload["diagnosis"]
            ), payload["diagnosis"]
            assert await held(b.w) == NOTHING

    asyncio.run(scenario())


def test_a_request_that_does_not_hold_is_refused_with_every_problem_and_nothing_is_created() -> None:
    async def scenario() -> None:
        async with started() as b:
            values = {"objectives": dict(REQUEST.values["objectives"])}
            payload = {
                "descriptorRef": "oci://harbor.u6g.lab/example/other@sha256:" + "b" * 64,
                "grant": dict(REQUEST.grant),
                "values": values,
                "endpoints": [],
            }
            asked = request(sender="aiml-2", generation=7, payload=payload)
            await b.requester.publish(DOWN, asked)
            await until(lambda: answers_on(b, UP) != [], "the refusal")
            await quiet(b)
            [refusal] = answers_on(b, UP)
            diagnosis = envelope_of(refusal)["payload"]["diagnosis"]
            assert valid(refusal) == [] and len(diagnosis) == 4
            assert "the domain aiml-2 may not ask the instantiation" in diagnosis[0]
            assert diagnosis[1] == "the values bound at instantiation hold no scope"
            assert diagnosis[2] == f"no placement of generation 7 of {NAME} was fixed in this domain"
            assert diagnosis[3].startswith("the descriptor oci://harbor.u6g.lab/example/other@")
            envelope = envelope_of(refusal)
            assert (envelope["recipient"], envelope["causationId"]) == (
                {"kind": "domain", "id": "aiml-2"},
                message_id_of(asked),
            )
            assert envelope["correlationId"] == f"{NAME}/7"
            assert await held(b.w) == NOTHING
            assert await Answers(b.w.cluster, SITE.namespace).get(NAME, 7, "instantiate") is None

    asyncio.run(scenario())


def test_a_request_of_an_older_generation_is_refused_as_stale() -> None:
    async def scenario() -> None:
        w = world()
        other = f"{RESOURCE.replace('0042', '0043')}-g9"  # another instance's, newer still
        w.cluster.objects[("AgentInstance", SITE.namespace, other)] = {
            "apiVersion": "agents.unity6g.io/v1alpha1",
            "kind": "AgentInstance",
            "metadata": {
                "name": other,
                "namespace": SITE.namespace,
                "resourceVersion": "1",
                "labels": {
                    "agents.unity6g.io/instance": RESOURCE.replace("0042", "0043"),
                    "agents.unity6g.io/generation": "9",
                },
            },
            "spec": {"instance": str(NAME).replace("0042", "0043"), "generation": 9},
        }
        for held in (3, 5):  # the agent host holds generations 3 and 5 of the instance, the newer 5
            w.cluster.objects[("AgentInstance", SITE.namespace, f"{RESOURCE}-g{held}")] = {
                "apiVersion": "agents.unity6g.io/v1alpha1",
                "kind": "AgentInstance",
                "metadata": {
                    "name": f"{RESOURCE}-g{held}",
                    "namespace": SITE.namespace,
                    "resourceVersion": "1",
                    "labels": {
                        "agents.unity6g.io/instance": RESOURCE,
                        "agents.unity6g.io/generation": str(held),
                    },
                },
                "spec": {"instance": str(NAME), "generation": held},
            }
        async with started(w) as b:
            await b.requester.publish(DOWN, request())
            await until(lambda: answers_on(b, UP) != [], "the refusal")
            [refusal] = answers_on(b, UP)
            assert envelope_of(refusal)["payload"]["diagnosis"] == [
                f"GEN-STALE: generation 4 of {NAME} is older than its generation 5"
            ]

    asyncio.run(scenario())


def test_a_request_whose_envelope_does_not_hold_is_refused_and_one_for_another_domain_left() -> None:
    async def scenario() -> None:
        async with started() as b:
            found = json.loads(encode(request()))
            found["payload"]["correlationId"] = f"{NAME}/5"
            found["correlation_id"] = f"{NAME}/5"
            tampered = BusMessage.model_validate(found)
            await b.requester.publish(DOWN, request(recipient="tx_2-77aa"))
            other = BusMessage.model_validate({**json.loads(encode(request())), "domain_id": "tx_2-77aa"})
            await b.requester.publish(DOWN, other)
            await b.requester.publish(
                DOWN, BusMessage(message_type="DomainServiceCommandRequest", payload={})
            )
            await b.requester.publish(DOWN, tampered)
            await until(lambda: answers_on(b, UP) != [], "the refusal")
            await quiet(b)
            [refusal] = answers_on(b, UP)
            assert envelope_of(refusal)["payload"]["diagnosis"] == [
                f"the correlationId {NAME}/5 is not {NAME}/4"
            ]
            assert await held(b.w) == NOTHING

    asyncio.run(scenario())


# Stop


def realized_once(b: Bench) -> bool:
    return ("AgentInstantiationStatus", "realized", "") in [summary(m) for m in answers_on(b, AGENT)]


async def realized(b: Bench) -> None:
    """The reference agent realized from the bus, and its gate's result published."""
    await b.requester.publish(DOWN, request())
    await until(lambda: len(answers_on(b, AGENT)) >= len(STEPS) + 2, "the realization and the gate")
    await quiet(b)


def test_a_termination_from_the_bus_terminates_the_agent_and_confirms_it() -> None:
    async def scenario() -> None:
        async with started() as b:
            await realized(b)
            before = len(answers_on(b, AGENT))
            asked = termination()
            await b.requester.publish(AGENT, asked)
            await until(
                lambda: answers_on(b, AGENT)[-1].message_type == "AgentTermination", "the confirmation"
            )
            await quiet(b)
            change, confirmation = answers_on(b, AGENT)[before:]
            assert valid(change) == [] and valid(confirmation) == []
            changed = envelope_of(change)["payload"]
            assert (changed["to"], changed["cause"]) == ("suspended", "DEM-LIFECYCLE")
            assert (
                envelope_of(change)["idempotencyKey"] == f"{NAME}/4/{DOMAIN}/authority-{changed['version']}"
            )
            assert envelope_of(confirmation)["payload"] == {
                "domains": {DOMAIN: "deactivated"},
                "unresolved": [],
                "complete": True,
            }
            envelope = envelope_of(confirmation)
            assert (envelope["causationId"], envelope["idempotencyKey"]) == (
                message_id_of(asked),
                f"{NAME}/4/{DOMAIN}/terminate",
            )
            assert ("AgentInstance", SITE.namespace, GEN) not in b.w.cluster.objects
            assert await held(b.w) == {**NOTHING, "objects": [f"ConfigMap/rc-{RESOURCE}-g4"]}
            assert AGENT not in b.bus.reading and DOWN in b.bus.reading
            answer = await Answers(b.w.cluster, SITE.namespace).get(NAME, 4, "terminate")
            assert answer is not None and answer.state == "answered" and answer.requester == AIML

    asyncio.run(scenario())


def test_a_termination_that_does_not_hold_is_refused_and_the_agent_kept() -> None:
    async def scenario() -> None:
        async with started() as b:
            await realized(b)
            before = len(answers_on(b, AGENT))
            await b.requester.publish(AGENT, termination(sender="aiml-2", generation=3, key="k-3"))
            await until(lambda: len(answers_on(b, AGENT)) > before, "the refusal")
            await quiet(b)
            [refusal] = answers_on(b, AGENT)[before:]
            assert valid(refusal) == []
            assert envelope_of(refusal)["payload"]["diagnosis"] == [
                f"GEN-STALE: generation 3 of {NAME} is older than its generation 4",
                f"the domain aiml-2 may not ask the termination of {NAME}",
            ]
            phase = b.w.cluster.objects[("AgentInstance", SITE.namespace, GEN)]["status"]["phase"]
            assert phase == "Gating"

    asyncio.run(scenario())


def test_a_termination_not_requested_over_the_bus_is_published_to_the_requester() -> None:
    async def scenario() -> None:
        async with started() as b:
            await realized(b)
            last = message_id_of(answers_on(b, AGENT)[-1])
            body = b.w.cluster.objects[("AgentInstance", SITE.namespace, GEN)]
            await b.agent_host.removed(body)
            await quiet(b)
            change, confirmation = answers_on(b, AGENT)[len(STEPS) + 2 :]
            assert envelope_of(change)["causationId"] == last
            assert envelope_of(confirmation)["causationId"] == message_id_of(change)
            assert envelope_of(confirmation)["idempotencyKey"] == f"{NAME}/4/{DOMAIN}/terminate"
            assert envelope_of(confirmation)["recipient"] == AIML.model_dump()
            assert envelope_of(confirmation)["payload"]["complete"] is True

    asyncio.run(scenario())


# Authority records (Sections 15.2 and 16.2)


def authority_record(
    token: str, *, sender: str = "aiml-1", instance: str = str(NAME), generation: int = 4, seq: int = 1
) -> BusMessage:
    """The record as the relay of the admitting AI/ML domain's registry publishes it on the agent's topic."""
    return agent_message(
        AuthorityRecord.model_validate({"record": token}),
        domain_id=sender,
        sender=domain_party(sender),
        recipient=US,
        instance=instance,
        generation=generation,
        key=f"{instance}/{generation}/{DOMAIN}/record-{seq}",
        causation_id=None,
        now=MOMENT,
    )


def copy_of(b: Bench) -> dict[str, Any]:
    found: dict[str, Any] = b.w.cluster.objects[("AuthorityCopy", SITE.namespace, GEN)]["spec"]
    return found


def test_an_authority_record_on_the_agents_topic_raises_the_copy_and_the_same_again_changes_nothing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def scenario() -> None:
        async with started() as b:
            await realized(b)
            before = len(answers_on(b, AGENT))
            token = await record(1, "advisory")
            sent = authority_record(token)
            assert valid(sent) == []
            await b.requester.publish(AGENT, sent)
            await until(lambda: len(answers_on(b, AGENT)) > before, "the authority change")
            await quiet(b)
            [change] = answers_on(b, AGENT)[before:]
            assert valid(change) == []
            changed = envelope_of(change)["payload"]
            assert (changed["from"], changed["to"], changed["cause"], changed["version"]) == (
                "admittedNotActive",
                "advisory",
                "evaluation ev-0042-1",
                2,
            )
            copy = copy_of(b)
            assert (copy["state"], copy["version"], copy["lastRaise"]["record"]) == (
                "advisory",
                2,
                "rec-0042-1",
            )
            caplog.clear()
            await b.requester.publish(AGENT, authority_record(token))  # the same record, redelivered
            await quiet(b)
            assert len(answers_on(b, AGENT)) == before + 1 and copy_of(b)["version"] == 2
            refused = [r for r in caplog.records if r.levelname == "WARNING" and "refused" in r.getMessage()]
            assert refused == []

    with caplog.at_level("WARNING", logger="u6g_agenthost.lifecycle"):
        asyncio.run(scenario())


OTHER = LocalSigner.generate()


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("another sender", f"the domain aiml-2 sent a record of {NAME}, which aiml-1 admitted"),
        ("another key", "the key"),
        (
            "another generation",
            f"the record is of '{NAME}', generation 5, and its envelope of {NAME}, generation 4",
        ),
        ("another instance", "the record of tx-1/example.link-assurance/i-0043 arrived on the topic of"),
        ("a seq that does not follow", "the record's seq 1 does not follow the last applied, 1"),
    ],
)
def test_an_authority_record_that_does_not_hold_changes_nothing_and_is_logged(
    case: str, expected: str, caplog: pytest.LogCaptureFixture
) -> None:
    async def scenario() -> None:
        async with started() as b:
            await realized(b)
            await b.requester.publish(AGENT, authority_record(await record(1, "advisory")))
            await until(lambda: copy_of(b)["version"] == 2, "the first record")
            await quiet(b)
            before, reported = dict(copy_of(b)), len(answers_on(b, AGENT))
            other = "tx-1/example.link-assurance/i-0043"
            messages = {
                "another sender": lambda t: authority_record(t, sender="aiml-2", seq=2),
                "another key": lambda t: authority_record(t, seq=2),
                "another generation": lambda t: authority_record(t, seq=2),
                "another instance": lambda t: authority_record(t, instance=other, seq=2),
                "a seq that does not follow": lambda t: authority_record(t, seq=1),
            }
            tokens = {
                "another sender": lambda: record(2, "closedLoopReduced"),
                "another key": lambda: record(2, "closedLoopReduced", signer=OTHER),
                "another generation": lambda: record(2, "closedLoopReduced", gen=5),
                "another instance": lambda: record(2, "closedLoopReduced", sub=other),
                "a seq that does not follow": lambda: record(1, "closedLoopReduced"),
            }
            caplog.clear()
            await b.requester.publish(AGENT, messages[case](await tokens[case]()))
            await quiet(b)
            assert copy_of(b) == before and len(answers_on(b, AGENT)) == reported
            logged = [r.getMessage() for r in caplog.records if r.name == "u6g_agenthost.lifecycle"]
            assert any(expected in line for line in logged), logged

    with caplog.at_level("WARNING", logger="u6g_agenthost.lifecycle"):
        asyncio.run(scenario())


# Each request answered once (Section 19.1)


@pytest.mark.property
@settings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(st.lists(st.sampled_from(["repeat", "restart", "resend"]), max_size=5))
def test_19_1_a_repeated_request_is_answered_once(events: list[str]) -> None:
    """Section 19.1, each request answered once: however often the instantiation is asked again under its key,
    as the same message or a new one, and the agent host restarted between, the agent is realized once, and
    each repeat is given the earlier answer, with no step taken again."""

    async def scenario() -> None:
        b = await bench_of()
        asked = request()
        await b.requester.publish(DOWN, asked)
        await until(lambda: len(answers_on(b, AGENT)) >= len(STEPS) + 2, "the realization and the gate")
        await quiet(b)
        repeats = 0
        for event in events:
            if event == "restart":
                await stopped(b)
                b = await bench_of(b.w, b.broker)
                continue
            await b.requester.publish(DOWN, asked if event == "repeat" else request())
            repeats += 1
            await quiet(b)
        reported = answers_on(b, AGENT)
        assert [summary(m) for m in reported[: len(STEPS)]] == [
            ("AgentInstantiationStatus", "inProgress", step) for step in STEPS
        ]
        answers = [m for m in reported[len(STEPS) :] if m.message_type == "AgentInstantiationStatus"]
        assert len(answers) == 1 + repeats
        assert {message_id_of(m) for m in answers} == {message_id_of(reported[len(STEPS)])}
        assert [m.message_type for m in reported].count("ActivationGateResult") == 1
        assert answers_on(b, UP) == []
        await stopped(b)

    asyncio.run(scenario())


def test_a_request_under_another_key_is_refused_unless_the_earlier_ended_without_an_instance() -> None:
    async def scenario() -> None:
        w = world(not_ready=[f"{GEN}-de"])
        async with started(w) as b:
            await b.requester.publish(DOWN, request())
            await until(lambda: len(answers_on(b, UP)) == 1, "the failure")
            await quiet(b)
            w.cluster.not_ready = set()
            await b.requester.publish(DOWN, request(key="k-second"))
            await until(lambda: realized_once(b), "the second attempt")
            await quiet(b)
            await b.requester.publish(DOWN, request(key="k-third"))
            await until(lambda: len(answers_on(b, UP)) == 2, "the refusal")
            refusal = answers_on(b, UP)[-1]
            assert envelope_of(refusal)["payload"]["diagnosis"] == [
                f"generation 4 of {NAME} is asked to instantiate under the key k-second"
            ]
            assert envelope_of(refusal)["idempotencyKey"] == "k-third"

    asyncio.run(scenario())


# A procedure that stopped with the agent host


def test_a_realization_stopped_with_the_agent_host_is_answered_once_it_starts_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def scenario() -> None:
        w = world()
        ready = w.cluster.ready
        gate: list[asyncio.Event] = []

        async def held_ready(kind: str, namespace: str, name: str, within: float) -> None:
            if gate:
                await gate[0].wait()
            await ready(kind, namespace, name, within)

        monkeypatch.setattr(w.cluster, "ready", held_ready)
        gate.append(asyncio.Event())
        b = await bench_of(w)
        await b.requester.publish(DOWN, request())
        await until(lambda: len(answers_on(b, AGENT)) == 5, "the realization's first steps")
        await stopped(b)
        gate.clear()
        b = await bench_of(w, b.broker)
        await quiet(b)
        assert answers_on(b, UP) == []
        body = w.cluster.objects[("AgentInstance", SITE.namespace, GEN)]
        assert body["status"]["phase"] == "Realizing"
        await b.agent_host.found(body)
        await quiet(b)
        [failure] = answers_on(b, UP)
        assert envelope_of(failure)["payload"]["diagnosis"] == [
            f"{STOPPED}: the agent host stopped during the realization of generation 4"
        ]
        assert envelope_of(failure)["causationId"] == message_id_of(answers_on(b, AGENT)[-1])
        await b.requester.publish(DOWN, request())
        await until(lambda: len(answers_on(b, UP)) == 2, "the earlier answer")
        assert message_id_of(answers_on(b, UP)[1]) == message_id_of(failure)
        assert await held(w) == NOTHING
        await stopped(b)

    asyncio.run(scenario())


def test_an_instantiation_accepted_before_the_agent_host_stopped_is_answered_once_it_starts_again() -> None:
    async def scenario() -> None:
        w = world()
        asked = request()
        answers = Answers(w.cluster, SITE.namespace)
        await answers.put(
            Answer(
                instance=str(NAME),
                generation=4,
                operation="instantiate",
                key=KEY,
                request=message_id_of(asked),
                requester=AIML,
                state="accepted",
                last=message_id_of(asked),
                message=None,
                topic=None,
            )
        )
        b = await bench_of(w)
        await quiet(b)
        [failure] = answers_on(b, UP)
        assert envelope_of(failure)["payload"]["diagnosis"] == [
            f"{STOPPED}: the instantiation of generation 4 ended without an instance before it was answered"
        ]
        assert envelope_of(failure)["causationId"] == message_id_of(asked)
        found = await answers.get(NAME, 4, "instantiate")
        assert found is not None and found.state == "answered"
        await stopped(b)

    asyncio.run(scenario())


# The feasibility request


def test_a_feasibility_answer_fixes_the_placement_the_instantiation_takes() -> None:
    async def scenario() -> None:
        b = await bench_of(answered=True)
        try:
            asked = feasibility()
            await b.requester.publish(DOWN, asked)
            await quiet(b)
            (answer,) = answers_on(b, UP)
            found = envelope_of(answer)
            assert answer.message_type == "AgentFeasibilityResponse"
            assert (
                found["causationId"] == message_id_of(asked)
                and found["idempotencyKey"] == f"aiml-1/0042/{DOMAIN}/feasibility"
                and found["correlationId"] == "aiml-1/0042"
            )
            assert (found["agentInstanceId"], found["generation"]) == (str(NAME), 1)  # [FW] 9.1
            payload = found["payload"]
            for name, schema in (("payload", "bus/agent-feasibility-response.schema.json"),):
                assert [e.message for e in validator(schema).iter_errors(payload)] == [], name
            assert payload["feasible"] and payload["assignment"]["latencyClass"] == "nonRealTime"
            kept = await b.lifecycle.answers.get(NAME, 1, FEASIBILITY)
            assert kept is not None and kept.state == "answered"

            await b.requester.publish(DOWN, asked)  # a repeat under its key: the same answer
            await quiet(b)
            assert [message_id_of(m) for m in answers_on(b, UP)] == [message_id_of(answer)] * 2

            await b.requester.publish(DOWN, request(generation=1, key=f"{NAME}/1/{DOMAIN}/instantiate"))
            await quiet(b)
            assert ("AgentInstantiationStatus", "realized", "") in [summary(m) for m in answers_on(b, AGENT)]
            record = b.w.cluster.objects[("ConfigMap", SITE.namespace, f"rc-{RESOURCE}-g1")]
            kept = json.loads(record["data"]["record.json"])
            assert kept["generation"] == 1
            held = b.w.cluster.objects[("AgentInstance", SITE.namespace, f"{RESOURCE}-g1")]
            assert held["spec"]["instance"] == str(NAME) and held["spec"]["generation"] == 1
            assert kept["warnings"] == [  # [FW] 3.8: the lowering, a warning of the resolved configuration
                "the agent is lowered to nonRealTime with the loop budget "
                f"{payload['assignment']['budget']}, declared nonRealTime with PT5S, as its class policy "
                "accepts ([FW] 3.8)"
            ]
        finally:
            await stopped(b)

    asyncio.run(scenario())


async def instantiated(b: Bench, asked: BusMessage, generation: int, grant: str) -> dict[str, Any]:
    """The feasibility answer to the request, then the generation it assigned realized and its gate run: the
    answer's envelope."""
    await b.requester.publish(DOWN, asked)
    await quiet(b)
    answered = envelope_of(answers_on(b, UP)[-1])
    assert answered["payload"]["feasible"], answered["payload"].get("diagnosis")
    await b.requester.publish(DOWN, instantiation(generation, grant))
    await quiet(b)
    return answered


def test_fw_9_6_1_a_replacement_is_assigned_the_instances_next_generation_and_realized_beside_it() -> None:
    """[FW] 9.6 and 9.6.1: a new descriptor version or a change of objective, scope or tree replaces the agent
    by a new generation of it, realized and gated beside the incumbent, which keeps its authority until the
    replacement passes its gate: the feasibility answer assigns the instance's next generation, the
    instantiation realizes it beside the incumbent, and its gate runs, the incumbent left as it was."""

    async def scenario() -> None:
        b = await bench_of(answered=True)
        try:
            await instantiated(b, feasibility(), 1, "0042")
            incumbent = copy.deepcopy(
                b.w.cluster.objects[("AuthorityCopy", SITE.namespace, f"{RESOURCE}-g1")]
            )
            asked = replacement()
            answered = await instantiated(b, asked, 2, "0043")
            assert (answered["agentInstanceId"], answered["generation"]) == (str(NAME), 2)
            assert answered["correlationId"] == "aiml-1/0043" and answered["causationId"] == message_id_of(
                asked
            )
            phases = {
                n: o["status"]["phase"]
                for (k, _, n), o in b.w.cluster.objects.items()
                if k == "AgentInstance"
            }
            assert phases == {f"{RESOURCE}-g1": "Gating", f"{RESOURCE}-g2": "Gating"}
            gated = [envelope_of(m) for m in answers_on(b, AGENT) if m.message_type == "ActivationGateResult"]
            assert [(g["generation"], g["payload"]["outcome"]) for g in gated] == [(1, "full"), (2, "full")]
            assert b.w.cluster.objects[("AuthorityCopy", SITE.namespace, f"{RESOURCE}-g1")] == incumbent

            await b.requester.publish(DOWN, asked)  # a repeat under its key: the answer kept
            await quiet(b)
            assert envelope_of(answers_on(b, UP)[-1])["messageId"] == answered["messageId"]

            await b.requester.publish(DOWN, replacement(asked="0044", generation=2))
            await quiet(b)
            assert envelope_of(answers_on(b, UP)[-1])["generation"] == 3
            await b.requester.publish(DOWN, instantiation(3, "0043"))  # the grant of another request
            await quiet(b)
            refused = envelope_of(answers_on(b, UP)[-1])["payload"]["diagnosis"]
            assert refused == [
                f"generation 3 of {NAME} answers the request 0044, and the grant the request 0043 of aiml-1"
            ]
        finally:
            await stopped(b)

    asyncio.run(scenario())


def copy_state(b: Bench, generation: int) -> str | None:
    """The state of the copy of the generation, None where the agent host holds none."""
    found = b.w.cluster.objects.get(("AuthorityCopy", SITE.namespace, f"{RESOURCE}-g{generation}"))
    return None if found is None else str(found["spec"]["state"])


async def raised(b: Bench, generation: int, seq: int, state: str) -> None:
    """A record of the admitting AI/ML domain deciding the state of the generation, applied."""
    token = await record(seq, state, gen=generation, jti=f"rec-0042-g{generation}-{seq}")
    await b.requester.publish(AGENT, authority_record(token, generation=generation, seq=seq))
    await quiet(b)


async def replaced(b: Bench) -> None:
    """Generation 1 realized and raised to the closed loop, then its replacement, generation 2, realized
    beside it and gated."""
    await instantiated(b, feasibility(), 1, "0042")
    await raised(b, 1, 1, "closedLoopFull")
    await instantiated(b, replacement(), 2, "0043")


def test_fw_9_6_1_the_replacements_first_state_withdraws_the_incumbents_authority_in_the_same_step() -> None:
    """[FW] 9.6.1, Section 19.6: the record that grants the replacement its first state is the switch. Once it
    holds, and before the replacement's copy changes, the incumbent turns Terminating, its copy is suspended
    and its generation retired at the fabric; the replacement then takes its state, and the incumbent is
    terminated and gone, its termination published, while the replacement keeps the instance's topic, which
    the agent host reads on until the replacement ends."""

    async def scenario() -> None:
        b = await bench_of(answered=True)
        try:
            await replaced(b)
            assert (copy_state(b, 1), copy_state(b, 2)) == ("closedLoopFull", "admittedNotActive")
            start = b.w.faults.count
            await raised(b, 2, 1, "closedLoopFull")
            log = b.w.faults.log[start:]
            suspended = log.index(f"replace AuthorityCopy/{RESOURCE}-g1")
            assert log.index(f"status AgentInstance/{RESOURCE}-g1") < suspended < log.index(f"retire {NAME}")
            assert log.index(f"retire {NAME}") < log.index(f"replace AuthorityCopy/{RESOURCE}-g2")
            assert f"deregister {NAME}" not in log, "the replacement keeps the instance's registration"
            changes = [
                (envelope_of(m)["generation"], envelope_of(m)["payload"]["to"])
                for m in answers_on(b, AGENT)
                if m.message_type == "AuthorityStateChange"
            ]
            assert changes[-2:] == [(1, "suspended"), (2, "closedLoopFull")]
            ended = [envelope_of(m) for m in answers_on(b, AGENT) if m.message_type == "AgentTermination"]
            assert [(e["generation"], e["payload"]["complete"]) for e in ended] == [(1, True)]
            assert ("AgentInstance", SITE.namespace, f"{RESOURCE}-g1") not in b.w.cluster.objects
            assert copy_state(b, 1) is None and copy_state(b, 2) == "closedLoopFull"
            assert (str(NAME), 1) in b.w.fabric.retired and topics.agent(RESOURCE) in b.w.bus.topics
            assert AGENT in b.bus.reading, "the agent host reads the topic the replacement shares"
            await raised(b, 2, 2, "advisory")
            assert copy_state(b, 2) == "advisory", "the replacement's next record applies"
            await b.requester.publish(AGENT, termination(key=f"{NAME}/2/{DOMAIN}/terminate", generation=2))
            await quiet(b)
            assert AGENT not in b.bus.reading, "the topic is left with the instance's last generation"
        finally:
            await stopped(b)

    asyncio.run(scenario())


def test_a_replacement_failing_its_gate_is_terminated_and_the_incumbent_keeps_its_authority() -> None:
    """Section 19.6: where the replacement fails its gate, the incumbent keeps its authority and continues,
    and the failed replacement is terminated, its generation retired at the fabric alone. A replacement asked
    after it is assigned a generation above the retired one ([FW] 3.11), the same under its key again, and
    takes over at its first record."""

    async def scenario() -> None:
        b = await bench_of(answered=True)
        try:
            await instantiated(b, feasibility(), 1, "0042")
            await raised(b, 1, 1, "closedLoopFull")
            b.runtimes.failing[("de", "conflict")] = "GATE-CONFLICT"
            await instantiated(b, replacement(), 2, "0043")
            gated = [envelope_of(m) for m in answers_on(b, AGENT) if m.message_type == "ActivationGateResult"]
            assert [(g["generation"], g["payload"]["outcome"]) for g in gated] == [(1, "full"), (2, "failed")]
            incumbent = copy.deepcopy(
                b.w.cluster.objects[("AuthorityCopy", SITE.namespace, f"{RESOURCE}-g1")]
            )
            await raised(b, 2, 1, "closedLoopFull")  # refused: the replacement has not passed its gate
            assert (copy_state(b, 1), copy_state(b, 2)) == ("closedLoopFull", "admittedNotActive")
            b.w.cluster.objects[("AgentInstance", SITE.namespace, f"{RESOURCE}-g2")]["status"].pop("gate")
            await raised(b, 2, 2, "closedLoopFull")  # refused: no gate has run on it yet
            assert (copy_state(b, 1), copy_state(b, 2)) == ("closedLoopFull", "admittedNotActive")
            assert b.w.cluster.objects[("AuthorityCopy", SITE.namespace, f"{RESOURCE}-g1")] == incumbent
            start = b.w.faults.count
            await b.requester.publish(AGENT, termination(key=f"{NAME}/2/{DOMAIN}/terminate", generation=2))
            await quiet(b)
            log = b.w.faults.log[start:]
            assert f"retire {NAME}" in log and f"deregister {NAME}" not in log
            assert ("AgentInstance", SITE.namespace, f"{RESOURCE}-g2") not in b.w.cluster.objects
            assert b.w.cluster.objects[("AuthorityCopy", SITE.namespace, f"{RESOURCE}-g1")] == incumbent
            assert (str(NAME), 2) in b.w.fabric.retired and (str(NAME), 1) not in b.w.fabric.retired
            b.runtimes.failing.clear()
            asked = replacement(asked="0044")
            answered = await instantiated(b, asked, 3, "0044")
            assert answered["generation"] == 3, "the retired generation 2 is assigned no more"
            await b.requester.publish(DOWN, asked)
            await quiet(b)
            assert envelope_of(answers_on(b, UP)[-1])["generation"] == 3, "the same request, the same answer"
            await raised(b, 3, 1, "closedLoopFull")
            await quiet(b)
            assert (copy_state(b, 1), copy_state(b, 3)) == (None, "closedLoopFull")
        finally:
            await stopped(b)

    asyncio.run(scenario())


ASKED = "the de runtime asked a restart of its logic"


def statuses_of(b: Bench, generation: int) -> list[dict[str, Any]]:
    """The payloads of the AgentInstantiationStatus of a generation on the agent's topic, in order."""
    return [
        envelope_of(m)["payload"]
        for m in answers_on(b, AGENT)
        if m.message_type == "AgentInstantiationStatus" and envelope_of(m)["generation"] == generation
    ]


def test_fw_3_11_a_restart_raises_the_next_generation_beside_the_running_one_through_the_handover() -> None:
    """[FW] 3.11, 9.6.1: the generation increases at every restart, and the new generation is realized and
    gated beside the incumbent, which keeps its authority until the new one passes its gate. The restart
    raises the instance's next generation with the incumbent's descriptor, grant, values and model endpoints,
    registers it at the fabric beside the incumbent, names the restart in its first status, and the record
    that grants it its first state is the switch."""

    async def scenario() -> None:
        b = await bench_of(answered=True)
        try:
            await instantiated(b, feasibility(), 1, "0042")
            await raised(b, 1, 1, "closedLoopFull")
            assert await b.lifecycle.restart(NAME, 1, ASKED) == 2
            await quiet(b)
            statuses = statuses_of(b, 2)
            assert statuses[0]["operation"] == {"kind": "restart", "replaces": 1, "cause": ASKED}
            assert statuses[0]["step"] == "grantVerified" and all("operation" not in s for s in statuses[1:])
            assert (str(NAME), 2) in b.w.fabric.registered, "registered beside the incumbent"
            incumbent, raised_one = (
                b.w.cluster.objects[("AgentInstance", SITE.namespace, f"{RESOURCE}-g{g}")]["spec"]
                for g in (1, 2)
            )
            assert raised_one["operation"] == {
                "kind": "restart",
                "ref": f"op-{RESOURCE}-g2-restart",
                "replaces": 1,
                "cause": ASKED,
            }
            for field in ("descriptor", "grant", "owner", "values", "endpoints"):
                assert raised_one[field] == incumbent[field], field
            gated = [envelope_of(m) for m in answers_on(b, AGENT) if m.message_type == "ActivationGateResult"]
            assert [(g["generation"], g["payload"]["outcome"]) for g in gated] == [(1, "full"), (2, "full")]
            assert (copy_state(b, 1), copy_state(b, 2)) == ("closedLoopFull", "admittedNotActive")
            await raised(b, 2, 1, "closedLoopFull")
            assert (copy_state(b, 1), copy_state(b, 2)) == (None, "closedLoopFull")
            assert (str(NAME), 1) in b.w.fabric.retired and AGENT in b.bus.reading
        finally:
            await stopped(b)

    asyncio.run(scenario())


def test_a_restart_that_fails_its_gate_ends_and_the_incumbent_keeps_its_authority() -> None:
    """[FW] 9.6.1: where the new generation of a restart fails its gate, it ends, its generation retired at
    the fabric and its end confirmed on the agent's topic, and the incumbent keeps its authority; the next
    restart takes a generation above it."""

    async def scenario() -> None:
        b = await bench_of(answered=True)
        try:
            await instantiated(b, feasibility(), 1, "0042")
            await raised(b, 1, 1, "closedLoopFull")
            incumbent = copy.deepcopy(
                b.w.cluster.objects[("AuthorityCopy", SITE.namespace, f"{RESOURCE}-g1")]
            )
            b.runtimes.failing[("de", "conflict")] = "GATE-CONFLICT"
            assert await b.lifecycle.restart(NAME, 1, ASKED) is None
            await quiet(b)
            assert ("AgentInstance", SITE.namespace, f"{RESOURCE}-g2") not in b.w.cluster.objects
            assert (str(NAME), 2) in b.w.fabric.retired and (str(NAME), 1) not in b.w.fabric.retired
            ended = [envelope_of(m) for m in answers_on(b, AGENT) if m.message_type == "AgentTermination"]
            assert [(e["generation"], e["payload"]["complete"]) for e in ended] == [(2, True)]
            assert b.w.cluster.objects[("AuthorityCopy", SITE.namespace, f"{RESOURCE}-g1")] == incumbent
            assert AGENT in b.bus.reading, "the incumbent's topic is read still"
            b.runtimes.failing.clear()
            assert await b.lifecycle.restart(NAME, 1, ASKED) == 3
        finally:
            await stopped(b)

    asyncio.run(scenario())


def test_a_restart_whose_realization_fails_ends_and_the_incumbent_keeps_its_authority() -> None:
    """A restart carries the incumbent's model endpoints into the new generation; one whose new generation
    cannot be realized, here for an endpoint of a hook the reference agent serves inside its logic, ends: its
    generation retired at the fabric, its end confirmed on the agent's topic, and the agent host reads on the
    incumbent's topic."""

    async def scenario() -> None:
        b = await bench_of(answered=True)
        try:
            await instantiated(b, feasibility(), 1, "0042")
            await raised(b, 1, 1, "closedLoopFull")
            endpoint = {
                "hook": "link-fade-forecaster",
                "model": "mlflow://aiml-1/link-fade-forecaster",
                "inference": "http://link-fade-predictor.u6g-aiml",
                "name": f"{RESOURCE}-g1-link-fade-forecaster",
                "digest": "sha256:9b1ec76c91a3cfea2ad8b620dee021c7576a7df723dcfaaeb3756a9d0c0d47e8",
            }
            b.w.cluster.objects[("AgentInstance", SITE.namespace, f"{RESOURCE}-g1")]["spec"]["endpoints"] = [
                endpoint
            ]
            assert await b.lifecycle.restart(NAME, 1, ASKED) is None
            await quiet(b)
            failure = envelope_of(answers_on(b, UP)[-1])
            assert failure["generation"] == 2 and any(
                "a model endpoint was raised for link-fade-forecaster" in d
                for d in failure["payload"]["diagnosis"]
            ), failure["payload"]
            assert ("AgentInstance", SITE.namespace, f"{RESOURCE}-g2") not in b.w.cluster.objects
            assert (str(NAME), 2) in b.w.fabric.retired
            ended = [envelope_of(m) for m in answers_on(b, AGENT) if m.message_type == "AgentTermination"]
            assert [(e["generation"], e["payload"]["complete"]) for e in ended] == [(2, True)]
            assert copy_state(b, 1) == "closedLoopFull" and AGENT in b.bus.reading
        finally:
            await stopped(b)

    asyncio.run(scenario())


def test_a_second_ask_while_a_restart_runs_is_the_same_restart() -> None:
    """A runtime may ask again while the restart of its generation runs: the ask is the same restart, and no
    third generation is assigned beside the two."""

    async def scenario() -> None:
        b = await bench_of(answered=True)
        try:
            await instantiated(b, feasibility(), 1, "0042")
            await raised(b, 1, 1, "closedLoopFull")
            fetch = b.lifecycle.descriptors.fetch

            async def slow(ref: str) -> dict[str, Any]:
                await asyncio.sleep(0.05)
                return await fetch(ref)

            setattr(b.lifecycle.descriptors, "fetch", slow)  # noqa: B010
            b.lifecycle.restart_asked(str(NAME), 1, ASKED)
            b.lifecycle.restart_asked(str(NAME), 1, ASKED)
            await quiet(b)
            assert copy_state(b, 2) == "admittedNotActive"
            assert (str(NAME), 3) not in b.w.fabric.registered | b.w.fabric.retired
            assert ("ConfigMap", SITE.namespace, f"ans-{RESOURCE}-g3-feasibility") not in b.w.cluster.objects
        finally:
            await stopped(b)

    asyncio.run(scenario())


def test_a_restart_that_does_not_hold_is_left_with_every_problem(caplog: pytest.LogCaptureFixture) -> None:
    """A restart of a generation the domain does not hold, or beside a replacement that stands, is left and
    logged with every problem; a second ask while a restart of the generation runs is the same restart."""

    async def scenario() -> None:
        b = await bench_of(answered=True)
        try:
            assert await b.lifecycle.restart(NAME, 1, ASKED) is None
            await instantiated(b, feasibility(), 1, "0042")
            gate = b.w.cluster.objects[("AgentInstance", SITE.namespace, f"{RESOURCE}-g1")]["status"].pop(
                "gate"
            )
            assert await b.lifecycle.restart(NAME, 1, ASKED) is None
            b.w.cluster.objects[("AgentInstance", SITE.namespace, f"{RESOURCE}-g1")]["status"]["gate"] = gate
            await raised(b, 1, 1, "closedLoopFull")
            await instantiated(b, replacement(), 2, "0043")
            assert await b.lifecycle.restart(NAME, 1, ASKED) is None
            assert ("AgentInstance", SITE.namespace, f"{RESOURCE}-g3") not in b.w.cluster.objects
        finally:
            await stopped(b)

    with caplog.at_level(logging.WARNING, logger="u6g_agenthost.lifecycle"):
        asyncio.run(scenario())
    left = [r.getMessage() for r in caplog.records]
    assert any(f"the domain holds no generation 1 of {NAME}" in m for m in left)
    assert any(f"generation 1 of {NAME} has not run its gate" in m for m in left)
    assert any(f"generation 2 of {NAME} stands beside it" in m for m in left)


RECORDS = st.lists(
    st.tuples(
        st.sampled_from([1, 2]),
        st.sampled_from(["admittedNotActive", "monitoringOnly", "advisory", "closedLoopFull", "suspended"]),
    ),
    min_size=1,
    max_size=5,
)


@settings(max_examples=12, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(RECORDS)
def test_fw_9_6_1_at_no_moment_do_the_incumbent_and_its_replacement_both_hold_authority(
    records: list[tuple[int, str]],
) -> None:
    """[FW] 9.6.1: at no moment do the incumbent and its replacement both hold authority. Over generated
    records of the two generations in any order, at most one copy of the instance stands above admitted but
    not active, and once the replacement has held authority the incumbent holds none again."""

    async def scenario() -> None:
        b = await bench_of(answered=True)
        try:
            await replaced(b)
            seqs, switched = {1: 1, 2: 0}, False
            for generation, state in records:
                seqs[generation] += 1
                await raised(b, generation, seqs[generation], state)
                states = {g: copy_state(b, g) for g in (1, 2)}
                acting = [
                    g for g, s in states.items() if s is not None and rank(s) > rank("admittedNotActive")
                ]
                assert len(acting) <= 1, states
                switched = switched or acting == [2]
                if switched:
                    assert states[1] is None or rank(states[1]) <= rank("suspended"), states
                else:
                    assert states[1] is not None, "the incumbent ends once its replacement holds authority"
        finally:
            await stopped(b)

    asyncio.run(scenario())


def test_a_replacement_that_does_not_hold_is_refused_with_every_problem() -> None:
    """A replacement names the newest generation the domain holds of an instance of its own, in service, of
    the same descriptor, and comes from the AI/ML domain that admitted it; anything else is refused with
    every problem, and nothing is kept."""
    other = "tx-9/example.other/0042-88e3ed9f"
    idmo = BusParty(kind="idmo", id="idmo")

    async def scenario() -> list[list[str]]:
        b = await bench_of(answered=True)
        found = []
        try:
            for asked in (replacement(), replacement(instance=other, asked="0044")):
                await b.requester.publish(DOWN, asked)
                await quiet(b)
                found.append(envelope_of(answers_on(b, UP)[-1])["payload"]["diagnosis"])
            await instantiated(b, feasibility(), 1, "0042")
            for asked in (replacement(generation=2, asked="0045"), replacement(sender=idmo, asked="0046")):
                await b.requester.publish(DOWN, asked)
                await quiet(b)
                found.append(envelope_of(answers_on(b, UP)[-1])["payload"]["diagnosis"])
            await instantiated(b, replacement(), 2, "0043")
            await b.requester.publish(DOWN, replacement(asked="0047"))
            await quiet(b)
            found.append(envelope_of(answers_on(b, UP)[-1])["payload"]["diagnosis"])
            held = b.w.cluster.objects[("AgentInstance", SITE.namespace, f"{RESOURCE}-g2")]
            held["status"]["phase"] = "Terminating"
            await b.requester.publish(DOWN, replacement(generation=2, asked="0048"))
            await quiet(b)
            found.append(envelope_of(answers_on(b, UP)[-1])["payload"]["diagnosis"])
            assert await b.lifecycle.answers.get(NAME, 3, FEASIBILITY) is None, "a refusal is not kept"
        finally:
            await stopped(b)
        return found

    found = asyncio.run(scenario())
    assert found == [
        [f"ADM-FEASIBILITY: the domain holds no generation 1 of {NAME}"],
        [
            f"ADM-FEASIBILITY: {other} is no instance of the domain",
            f"ADM-FEASIBILITY: {other} is an instance of another descriptor than example.link-assurance",
            f"ADM-FEASIBILITY: the domain holds no generation 1 of {other}",
        ],
        [f"ADM-FEASIBILITY: the domain holds no generation 2 of {NAME}"],
        [f"the idmo idmo asks to replace {NAME}, which aiml-1 admitted"],
        [f"GEN-STALE: generation 1 of {NAME} is older than its generation 2"],
        [f"ADM-FEASIBILITY: generation 2 of {NAME} is Terminating, and is replaced while in service"],
    ]


def test_a_feasibility_request_the_domain_cannot_answer_is_refused() -> None:
    async def scenario() -> None:
        b = await bench_of(answered=True)
        try:
            await b.requester.publish(DOWN, feasibility(sender="aiml-9"))
            await quiet(b)
            (refused,) = answers_on(b, UP)
            found = envelope_of(refused)
            payload = found["payload"]
            assert not payload["feasible"]
            assert payload["diagnosis"] == [
                "the domain aiml-9 is no AI/ML domain of this domain, nor the IDMO"
            ]
            assert found["correlationId"] == "aiml-9/0042" and "agentInstanceId" not in found
            assert await b.lifecycle.answers.get(NAME, 1, FEASIBILITY) is None

            await b.requester.publish(DOWN, request())  # no feasibility answer fixed a placement
            await quiet(b)
            (failed,) = answers_on(b, UP)[1:]
            diagnosis = envelope_of(failed)["payload"]["diagnosis"]
            assert diagnosis == [f"no placement of generation 4 of {NAME} was fixed in this domain"]
        finally:
            await stopped(b)

    asyncio.run(scenario())


def test_fw_9_1_the_domain_assigns_each_request_its_own_instance_at_generation_1() -> None:
    """[FW] 9.1: the DMO assigns the instance its identity and first generation as it answers; the same
    request is answered for the same instance, two requests for two, and the request names neither."""

    async def scenario() -> None:
        b = await bench_of(answered=True)
        try:
            for request in ("0042", "0042", "req-7.B"):
                await b.requester.publish(DOWN, feasibility(request=request))
                await quiet(b)
            answered = [envelope_of(m) for m in answers_on(b, UP)]
            assert [(a["agentInstanceId"], a["generation"]) for a in answered] == [
                (str(NAME), 1),
                (str(NAME), 1),
                (str(InstanceName.assigned("tx-1", "example.link-assurance", "aiml-1", "req-7.B")), 1),
            ]
            assert answered[0]["messageId"] == answered[1]["messageId"]  # the repeat, the same answer
            assert [a["correlationId"] for a in answered] == ["aiml-1/0042", "aiml-1/0042", "aiml-1/req-7.B"]
            assert all(a["payload"]["feasible"] for a in answered)
        finally:
            await stopped(b)

    asyncio.run(scenario())


def test_a_feasibility_request_under_another_key_or_correlation_than_its_requests_is_refused() -> None:
    async def scenario() -> None:
        b = await bench_of(answered=True)
        try:
            await b.requester.publish(DOWN, feasibility(key="k-other"))
            asked = feasibility(request="0043")
            envelope = dict(asked.payload or {}) | {"correlationId": "aiml-1/0042"}
            moved = asked.model_copy(update={"payload": envelope, "correlation_id": "aiml-1/0042"})
            await b.requester.publish(DOWN, moved)
            await quiet(b)
            first, second = (envelope_of(m) for m in answers_on(b, UP))
            assert first["payload"]["diagnosis"] == [
                f"the key of the request 0042 is aiml-1/0042/{DOMAIN}/feasibility"
            ]
            assert second["payload"]["diagnosis"] == ["the correlationId of the request 0043 is aiml-1/0043"]
            assert not first["payload"]["feasible"] and not second["payload"]["feasible"]
            assert await b.lifecycle.answers.get(NAME, 1, FEASIBILITY) is None
        finally:
            await stopped(b)

    asyncio.run(scenario())


def test_a_feasibility_request_naming_an_instance_is_refused_under_its_correlation() -> None:
    async def scenario() -> None:
        b = await bench_of(answered=True)
        try:
            asked = feasibility()
            envelope = dict(asked.payload or {})
            envelope |= {"agentInstanceId": str(NAME), "generation": 4}
            await b.requester.publish(DOWN, asked.model_copy(update={"payload": envelope}))
            await quiet(b)
            (refused,) = answers_on(b, UP)
            found = envelope_of(refused)
            assert found["correlationId"] == "aiml-1/0042" and "agentInstanceId" not in found
            assert found["payload"]["diagnosis"] == [
                "a feasibility request names no instance: the DMO assigns it"
            ]
            assert await b.lifecycle.answers.get(NAME, 4, FEASIBILITY) is None
        finally:
            await stopped(b)

    asyncio.run(scenario())


def test_an_instantiation_of_an_instance_the_domain_does_not_assign_the_grants_request_is_refused() -> None:
    """The instance named is not the one the domain assigns the request the grant answers, or the sender's."""

    async def scenario() -> None:
        other = InstanceName.parse("tx-1/example.link-assurance/0043-00000000")
        b = await bench_of(w=world(), runtimes=None)
        try:
            message = request()
            envelope = dict(message.payload or {})
            envelope |= {
                "agentInstanceId": str(other),
                "correlationId": f"{other}/4",
                "idempotencyKey": f"{other}/4/{DOMAIN}/instantiate",
            }
            await b.requester.publish(
                DOWN, message.model_copy(update={"payload": envelope, "correlation_id": f"{other}/4"})
            )
            await quiet(b)
            (failed,) = answers_on(b, UP)
            diagnosis = envelope_of(failed)["payload"]["diagnosis"]
            assert f"{other} is not the instance this domain assigns the request 0042 of aiml-1" in diagnosis
            assert ("AgentInstance", SITE.namespace, other.resource_name) not in b.w.cluster.objects
        finally:
            await stopped(b)

    asyncio.run(scenario())
