"""Work item 1.11, admission with its feasibility exchange (u6g_admission; specification Sections 16.1 and
19.2), with the registry of test_registry and the agent host of test_lifecycle, which answers the feasibility
request and hosts the reference agent.

- Sequence 19.2 end to end: a valid request is admitted, its steps in order: the descriptor and its referrers
  verified and linted, the digest of each catalog entry it uses recorded, the publisher trusted, the classes
  found, the DMO's feasibility answer taken, the ceiling of a closed-loop agent, the grant signed and
  registered with the fabric, the registry's entry written with the classification and the instantiation
  sent; the agent host realizes the agent with that grant, its gate passes, and the registry's record raises
  the enforced copy.
- Each class of violation is refused at its step under its reason code of Annex C, with every violation: a
  descriptor the registries do not hold, one whose content no longer matches its signature, one whose
  referrers lack its signature and a bill of materials (ADM-SIGNATURE); one that breaks the structure and one
  that requires platform services the platform does not run, or runs below the version required
  (ADM-STRUCTURE), and one that breaks the rules (ADM-RULE), each violation with its rule; a global agent
  (ADM-CLASS); an untrusted publisher and a trust limit that lets the agent do nothing (ADM-TRUST); a domain
  that refuses the agent, one that gives no answer and one that fixes no class (ADM-FEASIBILITY); values
  that bind no object of the control scope with a tier the domain grants no band (ADM-GRANT); a fabric that
  refuses the registration (ADM-FABRIC); and a registry that holds the generation under another grant
  (ADM-RECORD).
- An analytics agent is admitted at its class's ceiling, monitoring only, and granted no object to act on.
- The exchange with the DMO leaves an answer addressed to another AI/ML domain or under another key.
- A request's identity makes it idempotent, and the identity with other content is refused; a run stopped by
  the bus runs again to its end once the request is made again, each step repeated as the same one; a process
  started again over the same records answers a request with its record, refuses its identity with other
  content, and runs a stopped one again with the grant issued when the request was first taken; a request
  taken at once by several calls runs once, a record in progress is kept before the steps run, and an identity
  another process took with other content is refused, leaving nothing.
- The descriptors in an OCI registry (u6g_admission.oci): a descriptor u6g publish published is admitted, and
  one published without its bills of materials, one of another registry and one the registry lacks are
  refused.
- test_fw_3_4_7_the_ceiling_is_the_lowest_of_its_ceilings over generated capability modes, authority modes,
  interpretability, conformance and trust limits (a property test)."""

import asyncio
import copy
from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any, get_args

import pytest
import rfc8785
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from hypothesis import HealthCheck, assume, example, given, settings
from hypothesis import strategies as st
from oci_standin import OciRegistry, SyncAsgi
from test_agenthost import DESCRIPTOR
from test_lifecycle import DOMAIN, DOWN, MOMENT, UP, Bench, bench_of, quiet, stopped, until
from test_realization import GRANT, KEYS, NOW, REQUEST, SIGNER
from test_registry import ISSUER, copy_state, domain_of, ended, read_through
from u6g import jws
from u6g.authority.states import rank
from u6g.generated.admission.instantiation_record_schema import InstantiationRecord, Violation
from u6g.generated.admission.instantiation_request_schema import InstantiationRequest
from u6g.generated.bus.agent_feasibility_response_schema import AgentFeasibilityResponse
from u6g.generated.bus.agent_instantiation_request_schema import AgentInstantiationRequest
from u6g.generated.bus.agent_termination_schema import AgentTermination
from u6g.generated.bus.message_schema import BusMessage
from u6g.generated.registry.authority_transition_schema import AuthorityTransition
from u6g.generated.registry.registry_entry_schema import RegistryEntry
from u6g.integrity import TrustStore, content_hash
from u6g.names import InstanceName
from u6g_adapters_idmo import topics
from u6g_adapters_idmo.memory import MemoryBroker, MemoryBus
from u6g_adapters_idmo.messages import agent_message, domain_party, request_correlation, request_key
from u6g_admission.admission import Admission, Conflict, Policy
from u6g_admission.classify import MODE_CEILING, ceiling_of, composition_of
from u6g_admission.exchange import BusDomains
from u6g_admission.images import Image, signed_with
from u6g_admission.memory import (
    MemoryDescriptors,
    MemoryFabric,
    MemoryServing,
    MemoryTrust,
    published_referrers,
)
from u6g_admission.oci import OciDescriptors
from u6g_admission.ports import Assessment, Domains, DomainSilent, Feasibility, Fetched, Serving
from u6g_admission.records import MemoryRecords, Records
from u6g_agenthost.grant import verify_grant
from u6g_catalog.build import load
from u6g_catalog.cosign import attach
from u6g_catalog.oci import DESCRIPTOR as DESCRIPTOR_TYPE
from u6g_catalog.oci import ArtifactReference, Blob
from u6g_catalog.oci import Registry as OciClient
from u6g_cli.descriptor import Document
from u6g_cli.descriptor.catalog import CatalogView
from u6g_cli.descriptor.integrity import LocalSigner as PublisherSigner
from u6g_cli.descriptor.integrity import sign
from u6g_cli.descriptor.publish import ARTIFACT, publish
from u6g_cli.descriptor.rules import references
from u6g_registry.memory import MemoryStore
from u6g_registry.registry import Registry
from u6g_registry.relay import Relay, record_topic
from u6g_registry.store import Written

ROOT = Path(__file__).resolve().parents[1]
CATALOG = CatalogView.from_directory(ROOT / "catalog")
IMAGES_KEY = Ed25519PrivateKey.generate()
"""A key of the example publisher that signs the reference images as cosign signs them."""
TRUST_STORE = TrustStore.load(ROOT / "examples" / "contracts" / "keys" / "publishers.json").with_key(
    "unity6g.example", "example", "test-images", IMAGES_KEY.public_key()
)
PUBLISHER_KEY = Ed25519PrivateKey.generate()
TEST_STORE = TRUST_STORE.with_key("unity6g.example", "example", "test-publisher", PUBLISHER_KEY.public_key())
PUBLISHER = PublisherSigner("test-publisher", PUBLISHER_KEY)
TRUSTED = MemoryTrust({"example": Assessment(True, "closedLoopFull", ())})
POLICY = Policy(
    bands={"standard": {"name": "standard", "rank": 2}},
    narrowed_bounds={DOMAIN: list(GRANT.narrowed_bounds)},
    demotion=GRANT.demotion,
    validity=86400,
)
PLATFORM = {"platform/runtime": "1.2.0", "platform/fabric": "1.0.0"}
"""The platform services the tests' AI/ML domain runs: the reference descriptor requires both at 1.0.0."""
STEPS = [
    "fetch",
    "structure",
    "semantics",
    "trust",
    "classification",
    "feasibility",
    "ceiling",
    "grant",
    "register",
    "record",
]
OTHER = "oci://harbor.u6g.lab/example/link-assurance@sha256:" + "b" * 64


ADMITTED = InstanceName.assigned("tx-1", "example.link-assurance", ISSUER, "req-0042")
"""The instance the DMO assigns the request req-0042 of the AI/ML domain ([FW] 9.1), at generation 1."""


def request_of(**changes: Any) -> InstantiationRequest:
    found = {
        "id": "req-0042",
        "descriptorRef": REQUEST.descriptor_ref,
        "domain": DOMAIN,
        "tier": "standard",
        "values": dict(REQUEST.values),
    }
    return InstantiationRequest.model_validate(found | changes)


def signed(change: Any) -> dict[str, Any]:
    """The reference descriptor changed, and signed again with a key of its publisher."""
    descriptor = copy.deepcopy(DESCRIPTOR)
    change(descriptor)
    return sign(descriptor, PUBLISHER)


ASSIGNMENT = {"latencyClass": "nonRealTime", "budget": "PT5S", "lowered": False}


class AnsweringDomains:
    """A DMO that answers every feasibility request as feasible, with the class assignment given, once the
    event given is set, assigning the instance as the agent host does, or the identity and generation given;
    and the instantiations it was sent; the bus does not take the first instantiations, as many as failing
    says."""

    def __init__(
        self,
        assignment: Mapping[str, Any] | None = ASSIGNMENT,
        failing: int = 0,
        answering: asyncio.Event | None = None,
        assigns: tuple[str | None, int | None] | None = None,
    ) -> None:
        self.assignment = assignment
        self.failing = failing
        self.answering = answering
        self.assigns = assigns
        self.asked = 0
        self.sent: list[tuple[str, int, AgentInstantiationRequest]] = []

    async def feasibility(
        self,
        domain: str,
        request: str,
        descriptor_ref: str,
        values: Mapping[str, Any],
        replaces: Mapping[str, Any] | None = None,
    ) -> Feasibility:
        self.asked += 1
        if self.answering is not None:
            await self.answering.wait()
        answer: dict[str, Any] = {"feasible": True, "diagnosis": []}
        if self.assignment is not None:
            answer["assignment"] = dict(self.assignment)
        assigned = str(InstanceName.assigned("tx-1", "example.link-assurance", ISSUER, request)), 1
        if replaces is not None:  # the instance's next generation, as the agent host assigns it
            assigned = str(replaces["instance"]), int(replaces["generation"]) + 1
        instance, generation = self.assigns or assigned
        return Feasibility(AgentFeasibilityResponse.model_validate(answer), instance, generation)

    async def instantiate(
        self, domain: str, instance: str, generation: int, request: AgentInstantiationRequest
    ) -> None:
        if self.failing:
            self.failing -= 1
            raise DomainSilent(f"the bus did not take the request to {domain}: the broker is unavailable")
        self.sent.append((instance, generation, request))


async def ignore(topic: str, message: BusMessage) -> None:
    return None


def registry_of() -> Registry:
    store, bus = MemoryStore(), MemoryBus(MemoryBroker(), group="r", handler=ignore)
    return Registry(
        store, bus, Relay(store, bus, bus, SIGNER, ISSUER, lambda: NOW, 0.01), ISSUER, lambda: NOW
    )


def admission_of(
    *,
    descriptors: Mapping[str, Mapping[str, Any]] | None = None,
    artifacts: MemoryDescriptors | OciDescriptors | None = None,
    trust_store: TrustStore = TRUST_STORE,
    trust: MemoryTrust = TRUSTED,
    domains: Domains | None = None,
    fabric: MemoryFabric | None = None,
    registry: Registry | None = None,
    serving: Serving | None = None,
    clock: Callable[[], float] = lambda: NOW,
    policy: Policy = POLICY,
    records: Records | None = None,
) -> Admission:
    """Admission over the descriptors given as u6g publish leaves them, or the artifacts given."""
    published = MemoryDescriptors.published(
        descriptors or {REQUEST.descriptor_ref: DESCRIPTOR}, signer=IMAGES_KEY
    )
    return Admission(
        issuer=ISSUER,
        signer=SIGNER,
        descriptors=artifacts or published,
        catalog=CATALOG,
        trust_store=trust_store,
        trust=trust,
        domains=domains or AnsweringDomains(),
        fabric=fabric or MemoryFabric(),
        registry=registry or registry_of(),
        serving=serving,
        policy=policy,
        platform=PLATFORM,
        clock=clock,
        records=records if records is not None else MemoryRecords(),
    )


def refused(record: Any) -> tuple[str, list[str]]:
    """The step that refused and the codes of its diagnosis."""
    assert record.state == "refused"
    return record.steps[-1].step, [d.code for d in record.diagnosis]


def broken(record: Any) -> list[tuple[str | None, str | None]]:
    """Each violation's rule and where it lies."""
    return [(d.rule, d.at) for d in record.diagnosis]


# Sequence 19.2


def test_19_2_a_valid_request_is_admitted_and_the_agent_raised_by_the_registrys_record() -> None:
    async def scenario() -> None:
        b = await bench_of(answered=True)
        d = await domain_of(b.broker)
        held: list[BusDomains] = []

        async def handler(topic: str, message: BusMessage) -> None:
            await held[0].received(topic, message)

        bus = MemoryBus(b.broker, group=f"u6g-admission.{ISSUER}", handler=handler)
        domains = BusDomains(bus, ISSUER, lambda: NOW, 5.0)
        held.append(domains)
        fabric = MemoryFabric()
        admission = admission_of(domains=domains, fabric=fabric, registry=d.registry)
        try:
            record = await admission.admit(request_of())
            assert record.state == "admitted" and record.diagnosis == []
            assert [s.step for s in record.steps] == STEPS and all(s.passed for s in record.steps)
            assert record.catalog_entries == {
                ref: CATALOG.resolve(ref)["digest"]  # type: ignore[index]
                for _, ref in references(DESCRIPTOR)
            }
            classes = record.classification
            assert classes is not None and record.ceiling == "closedLoopFull"
            assert (classes.composition, classes.scope, classes.conformance) == (
                "closedLoop",
                "local",
                "normative",
            )
            assert (classes.latency, classes.effective_latency) == ("nonRealTime", "nonRealTime")
            assert record.grant is not None and record.grant.ref == "grt-req-0042"
            assert (record.instance, record.generation) == (str(ADMITTED), 1)
            granted = verify_grant(
                record.grant.model_dump(),
                KEYS,
                request="req-0042",
                instance=str(ADMITTED),
                generation=1,
                descriptor=content_hash(DESCRIPTOR),
                now=NOW,
            )
            expected = replace(
                GRANT,
                ref="grt-req-0042",
                request="req-0042",
                instance=str(ADMITTED),
                generation=1,
                issued=NOW,
                expires=NOW + 86400,
            )
            assert granted.claims() == expected.claims()
            assert [r[0:2] for r in fabric.registered] == [(str(ADMITTED), 1)]
            entry = await d.store.entry(str(ADMITTED))
            assert entry is not None and entry.classification == classes
            await until(
                lambda: copy_state(b, ADMITTED.resource_name, 1) == "closedLoopFull",
                "the copy raised by the registry's record",
            )
            await quiet(b)
            await read_through(d, b.broker)
            sent = [m for m in b.broker.messages(DOWN) if m.message_type == "AgentInstantiationRequest"]
            assert len(sent) == 1
            history = await d.store.history(str(ADMITTED))
            assert [(t.to, t.decider) for t in history] == [
                ("admittedNotActive", "admission"),
                ("closedLoopFull", "activation gate"),
            ]
            topic = topics.agent(ADMITTED.resource_name)
            assert any(m.message_type == "AuthorityRecord" for m in b.broker.messages(topic))
        finally:
            await bus.stop()
            await ended(d)
            await stopped(b)

    asyncio.run(scenario())


# Each class of violation


def test_a_descriptor_missing_changed_or_without_its_referrers_is_refused_at_fetch() -> None:
    async def scenario() -> None:
        missing = await admission_of().admit(request_of(descriptorRef=OTHER))
        assert refused(missing) == ("fetch", ["ADM-SIGNATURE"])
        assert "hold no artifact" in missing.diagnosis[0].message
        tampered = copy.deepcopy(DESCRIPTOR)
        tampered["identity"]["name"] = "Another assurance"
        found = await admission_of(descriptors={REQUEST.descriptor_ref: tampered}).admit(request_of())
        assert refused(found) == ("fetch", ["ADM-SIGNATURE"]) and broken(found) == [(None, "/integrity")]
        assert "content hash" in found.diagnosis[0].message
        kept = tuple(
            r for r in published_referrers(DESCRIPTOR) if r.annotations.get(ARTIFACT) != "link-assurance-ae"
        )
        bare = MemoryDescriptors(
            {REQUEST.descriptor_ref: Fetched(dict(DESCRIPTOR), kept[1:])},
            MemoryDescriptors.published({REQUEST.descriptor_ref: DESCRIPTOR}, signer=IMAGES_KEY).images,
        )
        lacking = await admission_of(artifacts=bare).admit(request_of())
        assert refused(lacking) == ("fetch", ["ADM-SIGNATURE"] * 2)
        assert broken(lacking) == [(None, "/integrity/signature"), (None, "/integrity/sbom/1")]

    asyncio.run(scenario())


def test_a_descriptor_that_breaks_the_structure_is_refused_with_every_violation() -> None:
    def change(d: dict[str, Any]) -> None:
        d["descriptorVersion"] = "2.0"
        d["colour"] = "blue"

    async def scenario() -> None:
        admission = admission_of(descriptors={REQUEST.descriptor_ref: signed(change)}, trust_store=TEST_STORE)
        found = await admission.admit(request_of())
        assert refused(found) == ("structure", ["ADM-STRUCTURE"] * 2)
        assert sorted(broken(found)) == [("SCH-01", "/colour"), ("STR-01", "/descriptorVersion")]
        assert [s.step for s in found.steps] == ["fetch", "structure"]

    asyncio.run(scenario())


def test_a_descriptor_that_breaks_the_rules_is_refused_with_every_violation() -> None:
    def change(d: dict[str, Any]) -> None:
        d["policies"]["authorityMode"] = "always"
        d["functions"]["act"]["technique"] = "classicalMl"

    async def scenario() -> None:
        admission = admission_of(descriptors={REQUEST.descriptor_ref: signed(change)}, trust_store=TEST_STORE)
        found = await admission.admit(request_of())
        step, codes = refused(found)
        assert step == "semantics" and set(codes) == {"ADM-RULE"}
        assert {("MED-03", "/functions/act/technique"), ("MED-04", "/policies/authorityMode")} <= set(
            broken(found)
        )
        assert [(s.step, s.passed) for s in found.steps] == [
            ("fetch", True),
            ("structure", True),
            ("semantics", False),
        ]

    asyncio.run(scenario())


def test_a_descriptor_whose_platform_services_the_platform_does_not_run_is_refused_at_structure() -> None:
    def change(d: dict[str, Any]) -> None:
        d["integrity"]["requires"] = [
            {"service": "platform/runtime", "minVersion": "1.10.0"},
            {"service": "platform/twin", "minVersion": "1.0.0"},
            {"service": "platform/fabric", "minVersion": "1.0.0+lab"},
            {"service": "platform/fabric", "minVersion": "1.0.1+lab"},
        ]

    async def scenario() -> None:
        admission = admission_of(descriptors={REQUEST.descriptor_ref: signed(change)}, trust_store=TEST_STORE)
        found = await admission.admit(request_of())
        assert refused(found) == ("structure", ["ADM-STRUCTURE"] * 3)
        assert [(d.at, d.message) for d in found.diagnosis] == [
            (
                "/integrity/requires/0",
                "the platform runs platform/runtime 1.2.0, below the version 1.10.0 required",
            ),
            ("/integrity/requires/1", "the platform runs no service platform/twin"),
            (
                "/integrity/requires/3",
                "the platform runs platform/fabric 1.0.0, below the version 1.0.1+lab required",
            ),
        ]

    asyncio.run(scenario())


def analytics(d: dict[str, Any]) -> None:
    """The reference agent as an analytics agent: its Monitoring System and Analytics Engine alone."""
    for capability in ("de", "act"):
        d["tuple"][capability] = {"mode": "none"}
        for part in ("functions", "failurePolicy", "deployment"):
            d[part].pop(capability, None)
        d["operations"]["capabilityLatencyP99"].pop(capability, None)
    d["policies"]["authorityMode"] = "advisory"
    d["interfaces"]["flows"] = [f for f in d["interfaces"]["flows"] if {f["from"], f["to"]} <= {"ms", "ae"}]
    d["interfaces"]["exposed"] = []
    d.pop("actionSpace", None)


def global_analytics(d: dict[str, Any]) -> None:
    analytics(d)
    d["kind"] = "GlobalAgentDescriptor"
    d["scope"]["domain"] = "inter-domain"


def test_a_global_agent_is_refused_at_classification_until_admission_reaches_the_idmo() -> None:
    async def scenario() -> None:
        descriptors = {REQUEST.descriptor_ref: signed(global_analytics)}
        found = await admission_of(descriptors=descriptors, trust_store=TEST_STORE).admit(request_of())
        assert refused(found) == ("classification", ["ADM-CLASS"]) and broken(found) == [(None, "/kind")]
        assert "identity and generation from the IDMO" in found.diagnosis[0].message

    asyncio.run(scenario())


def test_an_analytics_agent_is_admitted_at_the_lowest_ceiling_and_granted_no_object_to_act_on() -> None:
    async def scenario() -> None:
        domains = AnsweringDomains()
        descriptors = {REQUEST.descriptor_ref: signed(analytics)}
        admission = admission_of(descriptors=descriptors, trust_store=TEST_STORE, domains=domains)
        found = await admission.admit(request_of())
        assert found.state == "admitted" and found.classification is not None
        assert (found.classification.composition, found.ceiling) == ("analytics", "monitoringOnly")
        assert found.grant is not None
        claims = jws.verify(found.grant.signature, KEYS, ISSUER, jws.GRANT)
        assert claims["ceiling"] == "monitoringOnly" and claims["controlScope"] == {}
        assert [r.grant.ref for _, _, r in domains.sent] == ["grt-req-0042"]

    asyncio.run(scenario())


def test_the_grant_carries_the_promotion_criteria_the_domain_names() -> None:
    """Section 16.4 (decision log 2026-12-13): the criteria evaluation promotes by stand in the grant beside
    the demotion thresholds, where the domain's policy names them."""
    criteria = {
        "window": "PT24H",
        "minFinalOutcomes": 20,
        "maxUnverifiedShare": 0.05,
        "maxUnresolvedConflictRate": 0.02,
    }

    async def scenario() -> list[dict[str, Any]]:
        found = []
        for policy in (replace(POLICY, promotion=criteria), POLICY):
            descriptors = {REQUEST.descriptor_ref: signed(analytics)}
            admission = admission_of(descriptors=descriptors, trust_store=TEST_STORE, policy=policy)
            record = await admission.admit(request_of())
            assert record.grant is not None
            found.append(jws.verify(record.grant.signature, KEYS, ISSUER, jws.GRANT))
        return found

    named, unnamed = asyncio.run(scenario())
    assert named["promotion"] == criteria and named["demotion"] == dict(POLICY.demotion)
    assert "promotion" not in unnamed


def test_an_untrusted_publisher_and_a_limit_that_lets_the_agent_do_nothing_are_refused_at_trust() -> None:
    async def scenario() -> None:
        found = await admission_of(trust=MemoryTrust({})).admit(request_of())
        assert refused(found) == ("trust", ["ADM-TRUST"])
        assert "knows no publisher 'example'" in found.diagnosis[0].message
        for limit, said in (
            ("admittedNotActive", "lets it do nothing"),
            ("everything", "is no authority state"),
        ):
            trust = MemoryTrust({"example": Assessment(True, limit, ())})
            limited = await admission_of(trust=trust).admit(request_of())
            assert refused(limited) == ("trust", ["ADM-TRUST"]) and said in limited.diagnosis[0].message

    asyncio.run(scenario())


def test_a_domain_that_refuses_the_agent_gives_no_answer_or_no_class_is_refused_at_feasibility() -> None:
    async def scenario() -> None:
        b = await bench_of(answered=True)
        held: list[BusDomains] = []

        async def handler(topic: str, message: BusMessage) -> None:
            await held[0].received(topic, message)

        bus = MemoryBus(b.broker, group=f"u6g-admission.{ISSUER}", handler=handler)
        domains = BusDomains(bus, ISSUER, lambda: NOW, 5.0)
        held.append(domains)
        try:
            admission = admission_of(descriptors={OTHER: DESCRIPTOR}, domains=domains)
            found = await admission.admit(request_of(descriptorRef=OTHER))
            assert refused(found) == ("feasibility", ["ADM-FEASIBILITY"])
            assert (
                found.diagnosis[0].message
                == f"the descriptor {OTHER}: the registry holds no descriptor {OTHER}"
            )
            silent = BusDomains(
                MemoryBus(MemoryBroker(), group="s", handler=ignore), ISSUER, lambda: NOW, 0.1
            )
            nobody = await admission_of(domains=silent).admit(request_of(id="req-0043"))
            assert refused(nobody) == ("feasibility", ["ADM-FEASIBILITY"])
            assert "gave no answer" in nobody.diagnosis[0].message
            classless = await admission_of(domains=AnsweringDomains(assignment=None)).admit(request_of())
            assert refused(classless) == ("feasibility", ["ADM-FEASIBILITY"])
            assert "no class assignment" in classless.diagnosis[0].message
        finally:
            await bus.stop()
            await stopped(b)

    asyncio.run(scenario())


def test_values_without_the_control_scope_and_a_tier_without_a_band_are_refused_at_the_grant() -> None:
    async def scenario() -> None:
        values = dict(REQUEST.values) | {"scope": {"objects": {"mw-radio": ["radio-0041a"]}}}
        found = await admission_of().admit(request_of(values=values, tier="gold"))
        assert refused(found) == ("grant", ["ADM-GRANT", "ADM-GRANT"])
        assert broken(found) == [(None, "/values/scope/objects"), (None, "/tier")]

    asyncio.run(scenario())


def test_a_registration_the_fabric_refuses_is_refused_at_register_and_nothing_recorded() -> None:
    async def scenario() -> None:
        domains, registry = AnsweringDomains(), registry_of()
        fabric = MemoryFabric(
            refusing={str(ADMITTED): ["FAB-SCOPE-EXCEEDED: the band standard is full here"]}
        )
        found = await admission_of(domains=domains, fabric=fabric, registry=registry).admit(request_of())
        assert refused(found) == ("register", ["ADM-FABRIC"]) and domains.sent == []
        assert await registry.store.entry(str(ADMITTED)) is None

    asyncio.run(scenario())


def test_a_generation_the_registry_holds_under_another_grant_is_refused_at_record() -> None:
    """A DMO that assigns one instance to two requests: the registry holds it under the first grant."""

    async def scenario() -> None:
        domains = AnsweringDomains(assigns=(str(ADMITTED), 1))
        admission = admission_of(domains=domains)
        assert (await admission.admit(request_of())).state == "admitted"
        again = await admission.admit(request_of(id="req-0044"))
        assert refused(again) == ("record", ["ADM-RECORD"]) and len(domains.sent) == 1

    asyncio.run(scenario())


MODEL = "mlflow://aiml-1/link-fade-forecaster"
INFERENCE = "http://link-fade-predictor.u6g-aiml"
SERVED_ENDPOINT = {
    "kind": "modelEndpoint",
    "capability": "ae",
    "contract": "catalog://platform/model-endpoint@1.0.0",
    "hook": "link-fade-forecaster",
}


def served(d: dict[str, Any]) -> None:
    """The reference descriptor with its model served at an endpoint, which its tree declares."""
    d["modelHooks"][0]["serving"] = "kserve"
    d["serviceTree"]["services"].append(dict(SERVED_ENDPOINT))


@settings(max_examples=15, deadline=None)
@given(
    first=st.from_regex(r"[A-Za-z0-9][A-Za-z0-9._-]{0,20}", fullmatch=True),
    second=st.from_regex(r"[A-Za-z0-9][A-Za-z0-9._-]{0,20}", fullmatch=True),
)
def test_fw_3_5_20_each_instance_is_served_at_a_model_endpoint_of_its_own(first: str, second: str) -> None:
    """[FW] 3.5.20, 3.11 Isolation: a model hook served outside the logic is served to each instance at an
    endpoint the AI/ML domain's model serving raises for that instance alone at the record step; the
    instantiation request carries it with the digest it serves, the hook's pin, and two instances of one
    descriptor are served at two endpoints."""

    async def scenario() -> None:
        domains, serving = AnsweringDomains(), MemoryServing({MODEL: INFERENCE})
        admission = admission_of(
            descriptors={OTHER: signed(served)}, trust_store=TEST_STORE, domains=domains, serving=serving
        )
        requests = list(dict.fromkeys((first, second)))
        found = [await admission.admit(request_of(id=r, descriptorRef=OTHER)) for r in requests]
        assert [r.state for r in found] == ["admitted"] * len(requests)
        names = set()
        for (instance, _, sent), record in zip(domains.sent, found, strict=True):
            (endpoint,) = [e.model_dump(mode="json") for e in sent.endpoints]
            resource = InstanceName.parse(instance).resource_name
            assert instance == record.instance and endpoint == {
                "hook": "link-fade-forecaster",
                "model": MODEL,
                "inference": INFERENCE,
                "name": f"{resource}-g1-link-fade-forecaster",
                "digest": DESCRIPTOR["modelHooks"][0]["digest"],
            }
            names.add(endpoint["name"])
        assert len(names) == len(requests) and set(serving.raised) == {f"{r.instance}/1" for r in found}

    asyncio.run(scenario())


@settings(max_examples=25, deadline=None)
@given(st.lists(st.integers(min_value=1, max_value=10_000), min_size=2, max_size=2, unique=True))
def test_fw_5_4_each_generation_of_an_instance_is_served_at_endpoints_of_its_own(
    generations: list[int],
) -> None:
    """[FW] 5.4, 3.5.20: a promoted model enters service as a new generation of the agent, so a replacement's
    model serves beside the incumbent's until the switch: the model serving raises each generation's
    endpoints apart, under its own name, each serving its hook's pin."""

    async def scenario() -> None:
        serving = MemoryServing({MODEL: INFERENCE})
        hook = {**DESCRIPTOR["modelHooks"][0], "serving": "kserve"}
        raised = [await serving.raise_endpoints(str(ADMITTED), g, [hook]) for g in generations]
        names = [e["name"] for found in raised for e in found]
        assert names == [f"{ADMITTED.resource_name}-g{g}-{hook['id']}" for g in generations]
        assert all(e["digest"] == hook["digest"] and e["model"] == MODEL for found in raised for e in found)
        again = await serving.raise_endpoints(str(ADMITTED), generations[0], [hook])
        assert again == raised[0], "the same generation and hooks again give the same endpoints"

    asyncio.run(scenario())


def test_fw_9_6_1_a_replacement_is_admitted_as_the_next_generation_and_takes_over_at_its_gate() -> None:
    """[FW] 9.6.1, 5.4, Section 19.6: a new descriptor version for an instance the AI/ML domain admitted is a
    replacement. Admission asks the DMO for the instance's next generation, grants it, registers it beside the
    incumbent at the fabric, records it in the registry and sends its instantiation; the DMO realizes it
    beside the incumbent and gates it, the registry decides its first state, and that record switches the
    instance's authority to it, ending the incumbent."""

    async def scenario() -> None:
        b = await bench_of(answered=True)
        d = await domain_of(b.broker)
        held: list[BusDomains] = []

        async def handler(topic: str, message: BusMessage) -> None:
            await held[0].received(topic, message)

        bus = MemoryBus(b.broker, group=f"u6g-admission.{ISSUER}", handler=handler)
        domains = BusDomains(bus, ISSUER, lambda: NOW, 5.0)
        held.append(domains)
        fabric = MemoryFabric()
        admission = admission_of(domains=domains, fabric=fabric, registry=d.registry)
        try:
            first = await admission.admit(request_of())
            assert (first.state, first.instance, first.generation) == ("admitted", str(ADMITTED), 1)
            await until(
                lambda: copy_state(b, ADMITTED.resource_name, 1) == "closedLoopFull", "the first copy"
            )
            await quiet(b)
            replacing = request_of(id="req-0043", replaces={"instance": str(ADMITTED), "generation": 1})
            second = await admission.admit(replacing)
            assert (second.state, second.instance, second.generation) == ("admitted", str(ADMITTED), 2)
            assert second.diagnosis == [] and [r[0:2] for r in fabric.registered] == [
                (str(ADMITTED), 1),
                (str(ADMITTED), 2),
            ]
            assert second.grant is not None and second.grant.ref == "grt-req-0043"
            await until(lambda: copy_state(b, ADMITTED.resource_name, 2) == "closedLoopFull", "the switch")
            await quiet(b)
            assert copy_state(b, ADMITTED.resource_name, 1) is None, "the incumbent is terminated"
            agents = {n for (k, _, n) in b.w.cluster.objects if k == "AgentInstance"}
            assert agents == {f"{ADMITTED.resource_name}-g2"}
            assert (str(ADMITTED), 1) in b.w.fabric.retired
            entry = await d.store.entry(str(ADMITTED))
            assert entry is not None and (entry.generation, entry.state) == (2, "closedLoopFull")
            incumbent = await d.store.entry(str(ADMITTED), 1)
            assert incumbent is not None and incumbent.state == "terminated", "the incumbent's entry, beside"
            history = [(t.generation, t.to, t.decider) for t in await d.store.history(str(ADMITTED))]
            assert history[-4:] == [
                (2, "admittedNotActive", "admission"),
                (2, "closedLoopFull", "activation gate"),
                (1, "suspended", f"the DMO of {DOMAIN}"),
                (1, "terminated", f"the DMO of {DOMAIN}"),
            ]
        finally:
            await bus.stop()
            await ended(d)
            await stopped(b)

    asyncio.run(scenario())


def gate_of(b: Bench, generation: int) -> str | None:
    """The outcome of the gate of a generation of the instance admitted, None before it ran."""
    for (kind, _, name), found in b.w.cluster.objects.items():
        if kind == "AgentInstance" and name == f"{ADMITTED.resource_name}-g{generation}":
            return ((found.get("status") or {}).get("gate") or {}).get("outcome")
    return None


def test_fw_9_6_1_a_replacement_that_fails_its_gate_leaves_the_incumbent_whole_and_the_next_takes_over() -> (
    None
):
    """[FW] 9.6.1, 3.11: where a replacement fails its gate, the incumbent keeps its authority, and the
    registry keeps its entry beside the replacement's. Once the AI/ML domain terminates the failed
    replacement, the registry records its end and still reads the agent's topic for the incumbent; a
    replacement admitted after it takes a generation above the retired one, is realized beside the incumbent
    and takes over at its first record, which ends the incumbent."""

    async def scenario() -> None:
        b = await bench_of(answered=True)
        d = await domain_of(b.broker)
        held: list[BusDomains] = []

        async def handler(topic: str, message: BusMessage) -> None:
            await held[0].received(topic, message)

        bus = MemoryBus(b.broker, group=f"u6g-admission.{ISSUER}", handler=handler)
        domains = BusDomains(bus, ISSUER, lambda: NOW, 5.0)
        held.append(domains)
        admission = admission_of(domains=domains, fabric=MemoryFabric(), registry=d.registry)
        topic = record_topic(str(ADMITTED))
        try:
            await admission.admit(request_of())
            await until(
                lambda: copy_state(b, ADMITTED.resource_name, 1) == "closedLoopFull", "the first copy"
            )
            await quiet(b)
            b.runtimes.failing[("de", "conflict")] = "GATE-CONFLICT"
            replacing = {"instance": str(ADMITTED), "generation": 1}
            second = await admission.admit(request_of(id="req-0043", replaces=replacing))
            assert (second.state, second.generation) == ("admitted", 2)
            await until(lambda: gate_of(b, 2) == "failed", "the replacement's gate")
            await quiet(b)
            await read_through(d, b.broker, topic)
            states = [(e.generation, e.state) for e in await d.store.entries(str(ADMITTED))]
            assert states == [(1, "closedLoopFull"), (2, "admittedNotActive")]
            ending = agent_message(
                AgentTermination.model_validate({"cause": "the replacement failed its gate"}),
                domain_id=ISSUER,
                sender=domain_party(ISSUER),
                recipient=domain_party(DOMAIN),
                instance=str(ADMITTED),
                generation=2,
                key=f"{ADMITTED}/2/{DOMAIN}/terminate",
                causation_id=None,
                now=MOMENT,
            )
            await b.requester.publish(topic, ending)
            await until(lambda: gate_of(b, 2) is None, "the failed replacement ended")
            await quiet(b)
            await read_through(d, b.broker, topic)
            states = [(e.generation, e.state) for e in await d.store.entries(str(ADMITTED))]
            assert states == [(1, "closedLoopFull"), (2, "terminated")]
            assert topic in d.bus.reading, "the registry reads the incumbent's topic still"
            assert copy_state(b, ADMITTED.resource_name, 1) == "closedLoopFull"
            b.runtimes.failing.clear()
            third = await admission.admit(request_of(id="req-0044", replaces=replacing))
            assert (third.state, third.generation, third.diagnosis) == ("admitted", 3, [])
            await until(lambda: copy_state(b, ADMITTED.resource_name, 3) == "closedLoopFull", "the switch")
            await quiet(b)
            await read_through(d, b.broker, topic)
            assert copy_state(b, ADMITTED.resource_name, 1) is None, "the incumbent is terminated"
            states = [(e.generation, e.state) for e in await d.store.entries(str(ADMITTED))]
            assert states == [(1, "terminated"), (2, "terminated"), (3, "closedLoopFull")]
            assert topic in d.bus.reading
        finally:
            await bus.stop()
            await ended(d)
            await stopped(b)

    asyncio.run(scenario())


@settings(max_examples=6, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(st.lists(st.booleans(), min_size=1, max_size=3))
def test_fw_3_11_each_restart_raises_the_generation_and_the_registry_follows_it_through_the_handover(
    passes: list[bool],
) -> None:
    """[FW] 3.11, 9.6.1: the generation increases at every restart. Over generated restarts, each passing
    its gate or failing it, each raises a generation above every one before; one that passes takes over at
    the registry's first record for it, the incumbent ending, and one that fails ends, the incumbent kept. At
    no moment do two generations hold authority, and the registry holds each generation as the agent host
    does."""

    async def scenario() -> None:
        b = await bench_of(answered=True)
        d = await domain_of(b.broker)
        held: list[BusDomains] = []

        async def handler(topic: str, message: BusMessage) -> None:
            await held[0].received(topic, message)

        bus = MemoryBus(b.broker, group=f"u6g-admission.{ISSUER}", handler=handler)
        domains = BusDomains(bus, ISSUER, lambda: NOW, 5.0)
        held.append(domains)
        admission = admission_of(domains=domains, fabric=MemoryFabric(), registry=d.registry)
        topic, resource = record_topic(str(ADMITTED)), ADMITTED.resource_name
        try:
            await admission.admit(request_of())
            await until(lambda: copy_state(b, resource, 1) == "closedLoopFull", "the first copy")
            await quiet(b)
            current, highest = 1, 1
            for passing in passes:
                if not passing:
                    b.runtimes.failing[("de", "conflict")] = "GATE-CONFLICT"
                raised = await b.lifecycle.restart(ADMITTED, current, "the de runtime asked")
                highest += 1
                if passing:
                    assert raised == highest
                    await until(
                        partial(lambda g: copy_state(b, resource, g) == "closedLoopFull", highest),
                        "the switch",
                    )
                    current = highest
                else:
                    assert raised is None
                b.runtimes.failing.clear()
                await quiet(b)
                await read_through(d, b.broker, topic)
                states = {g: copy_state(b, resource, g) for g in range(1, highest + 1)}
                acting = [
                    g for g, s in states.items() if s is not None and rank(s) > rank("admittedNotActive")
                ]
                assert acting == [current], states
                entries = {e.generation: e.state for e in await d.store.entries(str(ADMITTED))}
                assert sorted(entries) == list(range(1, highest + 1)), "each generation the registry took"
                assert entries[current] == "closedLoopFull"
                assert all(s == "terminated" for g, s in entries.items() if g != current), entries
            assert topic in d.bus.reading
        finally:
            await bus.stop()
            await ended(d)
            await stopped(b)

    asyncio.run(scenario())


def terminated_entry(held: RegistryEntry) -> Written:
    """A termination written straight into the registry's store."""
    transition = AuthorityTransition(
        instance=held.instance,
        generation=held.generation,
        from_=held.state,
        to="terminated",
        cause="terminated",
        evidence={},
        decider="dmo:tx-1",
        at=datetime.fromtimestamp(NOW, UTC),
    )
    return Written(held.model_copy(update={"state": "terminated"}), transition, None)


def test_a_replacement_is_refused_where_the_domain_assigns_a_generation_the_registry_holds() -> None:
    """[FW] 3.11: a replacement's generation lies above every generation the registry holds of the instance, a
    replacement's that failed included, whose generation the fabric holds as retired; an answer assigning one
    at or below it is refused at feasibility."""

    async def scenario() -> None:
        domains = AnsweringDomains()
        admission = admission_of(domains=domains)
        await admission.admit(request_of())
        replacing = {"instance": str(ADMITTED), "generation": 1}
        second = await admission.admit(request_of(id="req-0043", replaces=replacing))
        assert (second.state, second.generation) == ("admitted", 2)
        await admission.registry.store.change(str(ADMITTED), 2, terminated_entry)
        again = await admission.admit(request_of(id="req-0044", replaces=replacing))
        assert refused(again) == ("feasibility", ["ADM-FEASIBILITY"])
        assert [d.message for d in again.diagnosis] == [
            f"{DOMAIN} assigned generation 2 of {ADMITTED}, where the replacement of generation 1 of "
            f"{ADMITTED} takes one above generation 2"
        ]

    asyncio.run(scenario())


def test_a_replacement_of_a_generation_the_registry_does_not_hold_in_service_is_refused_at_feasibility() -> (
    None
):
    """A replacement names the newest generation in service the registry holds of an instance this AI/ML
    domain admitted, of the descriptor's, in the request's domain; anything else is refused at feasibility
    with every problem, and the DMO is asked nothing."""

    async def scenario() -> None:
        domains = AnsweringDomains()
        admission = admission_of(domains=domains)
        unknown = await admission.admit(
            request_of(id="req-0043", replaces={"instance": str(ADMITTED), "generation": 1})
        )
        other = "tx-1/example.other/0042-88e3ed9f"
        another = await admission.admit(
            request_of(id="req-0044", replaces={"instance": other, "generation": 1})
        )
        first = await admission.admit(request_of())
        stale = await admission.admit(
            request_of(id="req-0045", replaces={"instance": str(ADMITTED), "generation": 2})
        )
        assert first.state == "admitted" and domains.asked == 1
        assert [refused(r) for r in (unknown, another, stale)] == [
            ("feasibility", ["ADM-FEASIBILITY"]),
            ("feasibility", ["ADM-FEASIBILITY"] * 2),
            ("feasibility", ["ADM-FEASIBILITY"]),
        ]
        assert [d.message for d in unknown.diagnosis] == [f"the registry holds no instance {ADMITTED}"]
        assert [d.message for d in another.diagnosis] == [
            f"{other} is an instance of another descriptor than example.link-assurance",
            f"the registry holds no instance {other}",
        ]
        assert [d.message for d in stale.diagnosis] == [
            f"the registry holds generation 1 of {ADMITTED} in service, and the request replaces generation 2"
        ]
        elsewhere = await admission.admit(
            request_of(id="req-0046", domain="tx-2", replaces={"instance": str(ADMITTED), "generation": 1})
        )
        assert [d.message for d in elsewhere.diagnosis] == [
            f"{ADMITTED} is hosted by {DOMAIN}, and the request names tx-2"
        ]

        await admission.registry.store.change(str(ADMITTED), 1, terminated_entry)
        terminated = await admission.admit(
            request_of(id="req-0047", replaces={"instance": str(ADMITTED), "generation": 1})
        )
        assert [d.message for d in terminated.diagnosis] == [f"generation 1 of {ADMITTED} is terminated"]
        assert domains.asked == 1, "the DMO is asked nothing of a refused replacement"

    asyncio.run(scenario())


def test_a_replacement_is_served_at_endpoints_of_its_own_generation() -> None:
    """[FW] 5.4: the replacement's model serves beside the incumbent's, so admission raises the endpoints of
    the replacement's generation, and its instantiation carries them."""

    async def scenario() -> None:
        domains, serving = AnsweringDomains(), MemoryServing({MODEL: INFERENCE})
        admission = admission_of(
            descriptors={OTHER: signed(served)}, trust_store=TEST_STORE, domains=domains, serving=serving
        )
        first = await admission.admit(request_of(descriptorRef=OTHER))
        replacing = {"instance": first.instance, "generation": 1}
        second = await admission.admit(request_of(id="req-0043", descriptorRef=OTHER, replaces=replacing))
        assert (second.state, second.instance, second.generation) == ("admitted", first.instance, 2)
        resource = InstanceName.parse(str(first.instance)).resource_name
        assert [(g, [e.name for e in sent.endpoints]) for _, g, sent in domains.sent] == [
            (1, [f"{resource}-g1-link-fade-forecaster"]),
            (2, [f"{resource}-g2-link-fade-forecaster"]),
        ]

    asyncio.run(scenario())


def test_an_agent_served_at_an_endpoint_the_domain_cannot_raise_is_refused_at_record() -> None:
    """A domain that serves no model at an endpoint, and one whose model serving has no server of the model,
    refuse at the record step, and the DMO is asked nothing; an agent whose model is embedded is given no
    endpoint."""

    async def scenario() -> None:
        for serving, reason in (
            (
                None,
                "the AI/ML domain serves no model at an endpoint, and the agent serves link-fade-forecaster",
            ),
            (MemoryServing({}), f"the model serving has no inference server for {MODEL}, which the hook"),
        ):
            domains = AnsweringDomains()
            admission = admission_of(
                descriptors={OTHER: signed(served)}, trust_store=TEST_STORE, domains=domains, serving=serving
            )
            found = await admission.admit(request_of(descriptorRef=OTHER))
            assert refused(found) == ("record", ["ADM-RECORD"]) and domains.sent == []
            assert found.diagnosis[0].message.startswith(reason)
        domains = AnsweringDomains()
        assert (await admission_of(domains=domains).admit(request_of())).state == "admitted"
        assert [list(sent.endpoints) for _, _, sent in domains.sent] == [[]]

    asyncio.run(scenario())


@settings(max_examples=25, deadline=None)
@given(
    first=st.from_regex(r"[A-Za-z0-9][A-Za-z0-9._-]{0,20}", fullmatch=True),
    second=st.from_regex(r"[A-Za-z0-9][A-Za-z0-9._-]{0,20}", fullmatch=True),
)
def test_fw_9_1_the_dmo_assigns_the_identity_and_the_grant_names_the_request(first: str, second: str) -> None:
    """[FW] 9.1: the request names no instance; the DMO's answer assigns it its identity and first
    generation, the same request the same instance and two requests two; the grant names the request and no
    generation, and the record, the fabric's registration, the registry's entry and the instantiation take
    the instance the DMO assigned."""

    async def scenario() -> None:
        domains, fabric, registry = AnsweringDomains(), MemoryFabric(), registry_of()
        admission = admission_of(domains=domains, fabric=fabric, registry=registry)
        found = [await admission.admit(request_of(id=request)) for request in dict.fromkeys((first, second))]
        for record, request in zip(found, dict.fromkeys((first, second)), strict=True):
            assigned = str(InstanceName.assigned("tx-1", "example.link-assurance", ISSUER, request))
            assert record.state == "admitted" and (record.instance, record.generation) == (assigned, 1)
            assert record.grant is not None
            claims = jws.claims_of(record.grant.signature)
            assert (claims["sub"], claims["jti"]) == (request, f"grt-{request}") and "gen" not in claims
            assert (await registry.store.entry(assigned)) is not None
        assert [r[0:2] for r in fabric.registered] == [(r.instance, r.generation) for r in found]
        assert [(i, g) for i, g, _ in domains.sent] == [(r.instance, r.generation) for r in found]
        assert len({r.instance for r in found}) == len(found)
        assert "instance" not in InstantiationRequest.model_json_schema()["properties"]

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("assigns", "expected"),
    [
        ((None, None), "answered feasible with no identity assigned to the instance"),
        (
            ("tx-1/example.other/req-0042-88e3ed9f", 1),
            "where a new instance of example.link-assurance starts",
        ),
        ((str(ADMITTED), 3), f"assigned generation 3 of {ADMITTED}, where a new instance"),
    ],
)
def test_a_feasible_answer_without_an_identity_of_the_descriptors_at_generation_1_is_refused(
    assigns: tuple[str | None, int | None], expected: str
) -> None:
    async def scenario() -> None:
        domains = AnsweringDomains(assigns=assigns)
        found = await admission_of(domains=domains).admit(request_of())
        assert refused(found) == ("feasibility", ["ADM-FEASIBILITY"]) and domains.sent == []
        assert expected in found.diagnosis[0].message, found.diagnosis
        assert found.instance is None and found.generation is None

    asyncio.run(scenario())


def answer(*, recipient: str = ISSUER, request: str = "req-0042", feasible: bool) -> BusMessage:
    payload = {"feasible": feasible, "diagnosis": [] if feasible else ["ADM-FEASIBILITY: no tier fits"]}
    return agent_message(
        AgentFeasibilityResponse.model_validate(payload),
        domain_id=DOMAIN,
        sender=domain_party(DOMAIN),
        recipient=domain_party(recipient),
        instance=str(ADMITTED),
        generation=1,
        key=request_key(ISSUER, request, DOMAIN),
        causation_id=None,
        now=MOMENT,
        correlation=request_correlation(ISSUER, request),
    )


def test_an_answer_for_another_ai_ml_domain_or_another_request_is_left() -> None:
    async def scenario() -> None:
        broker = MemoryBroker()
        bus = MemoryBus(broker, group="u6g-admission.aiml-1", handler=ignore)
        domains = BusDomains(bus, ISSUER, lambda: NOW, 5.0)
        asked = asyncio.create_task(
            domains.feasibility(DOMAIN, "req-0042", REQUEST.descriptor_ref, REQUEST.values)
        )
        await until(lambda: len(broker.messages(DOWN)) == 1, "the feasibility request")
        (sent,) = broker.messages(DOWN)
        envelope = sent.payload or {}
        assert "agentInstanceId" not in envelope and "generation" not in envelope
        assert (
            envelope["correlationId"] == f"{ISSUER}/req-0042" and envelope["payload"]["request"] == "req-0042"
        )
        await domains.received(UP, answer(recipient="aiml-2", feasible=False))
        await domains.received(UP, answer(request="req-0043", feasible=False))
        await asyncio.sleep(0.05)
        assert not asked.done()
        await domains.received(UP, answer(feasible=True))
        found = await asked
        assert found.answer.feasible and (found.instance, found.generation) == (str(ADMITTED), 1)
        await bus.stop()

    asyncio.run(scenario())


# Idempotency


def test_a_request_is_answered_once_per_identity_and_its_identity_refused_to_another() -> None:
    async def scenario() -> None:
        domains = AnsweringDomains()
        admission = admission_of(domains=domains)
        first = await admission.admit(request_of())
        assert await admission.admit(request_of()) == first == await admission.record("req-0042")
        assert len(domains.sent) == 1
        instance, generation, sent = domains.sent[0]
        assert (instance, generation) == (str(ADMITTED), 1) == (first.instance, first.generation)
        assert sent.descriptor_ref == REQUEST.descriptor_ref and first.grant is not None
        assert sent.grant.model_dump() == first.grant.model_dump()
        with pytest.raises(Conflict, match="req-0042 was taken with other content"):
            await admission.admit(request_of(tier="gold"))

    asyncio.run(scenario())


def test_a_request_made_again_while_it_runs_is_answered_with_its_record_in_progress() -> None:
    async def scenario() -> None:
        domains, records = AnsweringDomains(answering=asyncio.Event()), MemoryRecords()
        admission = admission_of(domains=domains, records=records)
        running = asyncio.create_task(admission.admit(request_of()))
        await until(lambda: domains.asked == 1, "the feasibility request")
        kept = await records.record("req-0042")  # kept in progress before the steps ran
        assert kept is not None and kept.state == "inProgress" and kept.steps == []
        meanwhile = await asyncio.wait_for(admission.admit(request_of()), 1.0)
        assert meanwhile.state == "inProgress" and [s.step for s in meanwhile.steps] == STEPS[:5]
        assert domains.answering is not None
        domains.answering.set()
        assert (await running).state == "admitted"
        assert domains.asked == 1 and len(domains.sent) == 1

    asyncio.run(scenario())


def test_a_run_the_bus_stopped_runs_again_to_its_end_each_step_the_same() -> None:
    async def scenario() -> None:
        domains, fabric, registry = AnsweringDomains(failing=1), MemoryFabric(), registry_of()
        ticks = iter(range(NOW, NOW + 1000))
        admission = admission_of(domains=domains, fabric=fabric, registry=registry, clock=lambda: next(ticks))
        with pytest.raises(DomainSilent):
            await admission.admit(request_of())
        stopped_at = await admission.record("req-0042")
        assert stopped_at is not None and stopped_at.state == "inProgress"
        found = await admission.admit(request_of())
        assert found.state == "admitted" and found.grant is not None
        assert len(fabric.registered) == 1 and [r.grant.ref for _, _, r in domains.sent] == ["grt-req-0042"]
        entry = await registry.store.entry(str(ADMITTED))
        assert entry is not None and entry.grant == found.grant
        assert [t.to for t in await registry.store.history(str(ADMITTED))] == ["admittedNotActive"]

    asyncio.run(scenario())


class Yielding(MemoryRecords):
    """Records that let the event loop run at each call, as a database's do."""

    async def take(self, request: InstantiationRequest, at: int) -> tuple[InstantiationRequest, int]:
        await asyncio.sleep(0)
        return await super().take(request, at)

    async def request(self, request_id: str) -> InstantiationRequest | None:
        await asyncio.sleep(0)
        return await super().request(request_id)

    async def keep(self, record: InstantiationRecord) -> None:
        await asyncio.sleep(0)
        await super().keep(record)

    async def record(self, request_id: str) -> InstantiationRecord | None:
        await asyncio.sleep(0)
        return await super().record(request_id)


class Raced(MemoryRecords):
    """Records where another process takes each identity first, with other content."""

    async def take(self, request: InstantiationRequest, at: int) -> tuple[InstantiationRequest, int]:
        await super().take(request.model_copy(update={"tier": "gold"}), at - 1)
        return await super().take(request, at)


def test_a_request_taken_at_once_runs_once_and_its_identity_with_other_content_is_refused() -> None:
    async def scenario() -> None:
        domains = AnsweringDomains()
        admission = admission_of(domains=domains, records=Yielding())
        first, again, other = await asyncio.gather(
            admission.admit(request_of()),
            admission.admit(request_of()),
            admission.admit(request_of(tier="gold")),
            return_exceptions=True,
        )
        assert isinstance(first, InstantiationRecord) and first.state == "admitted"
        assert isinstance(again, InstantiationRecord) and again.state in ("inProgress", "admitted")
        assert isinstance(other, Conflict), other
        assert domains.asked == 1 and len(domains.sent) == 1 and not admission.running("req-0042")

    asyncio.run(scenario())


def test_an_identity_another_process_took_with_other_content_is_refused_leaving_nothing() -> None:
    async def scenario() -> None:
        records, domains = Raced(), AnsweringDomains()
        admission = admission_of(domains=domains, records=records)
        with pytest.raises(Conflict, match="req-0042 was taken with other content"):
            await admission.admit(request_of())
        assert not admission.running("req-0042") and await records.record("req-0042") is None
        assert domains.asked == 0

    asyncio.run(scenario())


def test_a_process_started_again_answers_from_its_records_and_runs_a_stopped_request_again() -> None:
    async def scenario() -> None:
        records, domains = MemoryRecords(), AnsweringDomains(failing=1)
        fabric, registry = MemoryFabric(), registry_of()

        def started(at: int) -> Admission:
            clock = float(at)
            return admission_of(
                domains=domains, fabric=fabric, registry=registry, records=records, clock=lambda: clock
            )

        with pytest.raises(DomainSilent):
            await started(NOW).admit(request_of())
        again = started(NOW + 50)
        stopped_at = await again.record("req-0042")
        assert stopped_at is not None and stopped_at.state == "inProgress" and not again.running("req-0042")
        found = await again.admit(request_of())
        assert found.state == "admitted" and found.grant is not None
        assert jws.claims_of(found.grant.signature)["iat"] == NOW  # issued when the request was first taken
        third = started(NOW + 100)
        assert await third.admit(request_of()) == found and len(domains.sent) == 1
        with pytest.raises(Conflict, match="req-0042 was taken with other content"):
            await third.admit(request_of(tier="gold"))
        assert await third.record("req-0099") is None

    asyncio.run(scenario())


def test_the_catalog_holds_every_reason_code_admission_gives() -> None:
    codes = {e["code"] for e in load(ROOT / "catalog").entries.values() if e["kind"] == "ReasonCode"}
    given = set(get_args(Violation.model_fields["code"].annotation))
    assert len(given) == 9 and given <= codes


# The descriptors in an OCI registry


def cosign(client: OciClient, image: Image) -> None:
    """The image's signature manifest pushed as cosign pushes it, signed with the publisher's images key."""
    found = signed_with(image, IMAGES_KEY)
    attach(client, image, found.payload, found.signature)


def test_a_descriptor_published_to_an_oci_registry_is_admitted_and_one_lacking_or_elsewhere_refused() -> None:
    """Refused: one published without its bills of materials, one of a registry admission does not pull from,
    one the registry lacks, and one pushed to a repository of another descriptor."""
    standin = OciRegistry()

    def client_of(ref: ArtifactReference) -> OciClient:
        return OciClient("http://registry", ref.repository, transport=SyncAsgi(standin.app))

    def published(value: dict[str, Any], sboms: bool) -> str:
        names = [str(e["artifact"]) for e in value["integrity"]["sbom"]] if sboms else []
        boms = {name: b'{"spdxVersion": "SPDX-2.3", "name": "%s"}' % name.encode() for name in names}
        registry = OciClient("http://registry", "example/link-assurance", transport=SyncAsgi(standin.app))
        return str(publish(Document(value, {}), registry, TEST_STORE, sboms=boms).artifact)

    def version(d: dict[str, Any]) -> None:
        local(d)
        d["identity"]["version"] = "1.4.3"

    def local(d: dict[str, Any]) -> None:
        """The reference images in the stand-in registry, each signed there as cosign signs it."""
        for capability in ("ms", "ae", "de", "act"):
            placed = d["deployment"][capability]
            placed["artifact"] = "registry/" + placed["artifact"].split("/", 1)[1]
            image = Image.parse(placed["artifact"])
            assert image is not None
            cosign(OciClient("http://registry", image.repository, transport=SyncAsgi(standin.app)), image)

    def unsigned(d: dict[str, Any]) -> None:
        local(d)
        d["deployment"]["ae"]["artifact"] = (
            d["deployment"]["ae"]["artifact"].rsplit("@", 1)[0] + "@sha256:" + "e" * 64
        )
        d["identity"]["version"] = "1.4.4"

    def away(d: dict[str, Any]) -> None:
        local(d)
        placed = d["deployment"]["de"]
        placed["artifact"] = "harbor.u6g.lab/" + placed["artifact"].split("/", 1)[1]
        d["identity"]["version"] = "1.4.5"

    whole = published(signed(local), sboms=True)
    lacking = published(signed(version), sboms=False)
    bare = published(signed(unsigned), sboms=True)
    outside = published(signed(away), sboms=True)
    misplaced = OciClient("http://registry", "example/other", transport=SyncAsgi(standin.app)).push_artifact(
        DESCRIPTOR_TYPE, [Blob(DESCRIPTOR_TYPE, rfc8785.dumps(signed(lambda d: None)))]
    )

    async def scenario() -> None:
        oci = OciDescriptors(client_of, frozenset({"registry"}))
        admitted = await admission_of(artifacts=oci, trust_store=TEST_STORE).admit(
            request_of(descriptorRef=whole)
        )
        assert admitted.state == "admitted" and [s.step for s in admitted.steps] == STEPS
        admission = admission_of(artifacts=oci, trust_store=TEST_STORE)
        found = await admission.admit(request_of(id="req-0045", descriptorRef=lacking))
        assert refused(found) == ("fetch", ["ADM-SIGNATURE"] * 4)
        assert [at for _, at in broken(found)] == [f"/integrity/sbom/{i}" for i in range(4)]
        without = await admission.admit(request_of(id="req-0046", descriptorRef=bare))
        assert refused(without) == ("fetch", ["ADM-SIGNATURE"])
        assert broken(without) == [(None, "/deployment/ae/artifact")]
        assert without.diagnosis[0].message.startswith(
            "no cosign signature of registry/example/link-assurance-ae"
        )
        elsewhere_image = await admission.admit(request_of(id="req-0047", descriptorRef=outside))
        assert refused(elsewhere_image) == ("fetch", ["ADM-SIGNATURE"])
        assert broken(elsewhere_image) == [(None, "/deployment/de/artifact")]
        assert "the image names harbor.u6g.lab" in elsewhere_image.diagnosis[0].message
        elsewhere = whole.replace("oci://registry/", "oci://harbor.u6g.lab/")
        absent = whole.rsplit("@", 1)[0] + "@sha256:" + "f" * 64
        other_repository = f"oci://registry/example/other@{misplaced['digest']}"
        cases = (
            (elsewhere, "admission pulls from registry"),
            (absent, "holds no manifest"),
            (other_repository, "publishes in the repository example/link-assurance"),
        )
        for i, (ref, said) in enumerate(cases):
            other = await admission.admit(request_of(id=f"req-005{i}", descriptorRef=ref))
            assert refused(other) == ("fetch", ["ADM-SIGNATURE"]) and said in other.diagnosis[0].message

    asyncio.run(scenario())


# [FW] 3.4.7


COMPOSITION = {
    "closedLoop": "closedLoopFull",
    "openLoop": "advisory",
    "analytics": "monitoringOnly",
    "observation": "monitoringOnly",
    "actuationService": "closedLoopFull",
}
LIMITS = ["admittedNotActive", "monitoringOnly", "advisory", "closedLoopReduced", "closedLoopFull"]
MODES = ["full", "partial", "delegated", "none"]


FULL = ("full", "full", "full", "full")


@pytest.mark.property
@settings(max_examples=200, deadline=None, suppress_health_check=[HealthCheck.filter_too_much])
@example(FULL, "autoExecute", True, "normative", "closedLoopFull")  # each ceiling the highest
@example(FULL, "autoExecute", False, "normative", "closedLoopFull")  # the interpretability's the lowest
@example(FULL, "autoExecute", True, "extension", "closedLoopFull")  # the extension's
@example(FULL, "guardedAutoExecute", True, "normative", "closedLoopFull")  # the authority mode's
@example(FULL, "autoExecute", True, "normative", "monitoringOnly")  # the trust limit
@example(("full", "full", "full", "none"), "autoExecute", True, "normative", "closedLoopFull")  # open loop's
@given(
    st.tuples(*[st.sampled_from(MODES)] * 4),
    st.sampled_from(sorted(MODE_CEILING)),
    st.booleans(),
    st.sampled_from(["normative", "extension"]),
    st.sampled_from(LIMITS),
)
def test_fw_3_4_7_the_ceiling_is_the_lowest_of_its_ceilings(
    modes: tuple[str, str, str, str], mode: str, interpretable: bool, conformance: str, limit: str
) -> None:
    """The ceiling is the lowest of the composition class's, the authority mode's, the closed loop with
    reduced authority where the decision logic is not declared interpretable, advisory for an extension
    agent, and the trust limit."""
    descriptor = copy.deepcopy(DESCRIPTOR)
    for capability, found in zip(("ms", "ae", "de", "act"), modes, strict=True):
        descriptor["tuple"][capability]["mode"] = found
    descriptor["policies"]["authorityMode"] = mode
    descriptor["functions"]["de"]["interpretable"] = interpretable
    composition = composition_of(descriptor)
    assume(composition is not None)
    assert composition is not None
    ceiling = ceiling_of(descriptor, composition, conformance, limit)
    expected = [COMPOSITION[composition], MODE_CEILING[mode], limit]
    if modes[2] != "none" and not interpretable:
        expected.append("closedLoopReduced")
    if conformance == "extension":
        expected.append("advisory")
    assert ceiling.state == min(expected, key=rank)
    assert all(rank(ceiling.state) <= rank(c) for c in ceiling.ceilings.values())
