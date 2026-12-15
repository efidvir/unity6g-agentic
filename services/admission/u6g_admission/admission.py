"""Admission of an AI/ML domain (specification Sections 16.1 and 19.2; [FW] 3.4 and 3.5): an instantiation
request runs the steps of Section 16.1 in their order, and the first step that refuses ends it with a
diagnosis listing every violation it found, each under the reason code of that step (Annex C, the family
ADM-).

1. fetch (ADM-SIGNATURE): the descriptor by its artifact's reference and its referrers; its content hash and
   its publisher's signature against the trust store (u6g.integrity), the signature among its referrers, and
   a bill of materials among them for each artifact its integrity lists, before any other check;
2. structure (ADM-STRUCTURE): the descriptor schema and the structure rules of the toolchain's lint, each
   violation with its rule (SCH-01, STR-...), and its dependencies: each platform service it requires, run by
   the platform at the version required or a later one;
3. semantics (ADM-RULE): every other rule of the lint, against the catalog, and the digest of every catalog
   entry the descriptor uses recorded;
4. trust (ADM-TRUST): the trust service's assessment of the publisher and the artifacts, and the limit it
   sets, which lets the agent at least monitor;
5. classification (ADM-CLASS): the composition, scope and conformance classes (u6g_admission.classify) and
   the declared latency class. A global agent takes its identity and generation from the IDMO and runs in the
   AI/ML domain's own agent host (Sections 16.6 and 17), which this version of admission does not reach yet;
6. feasibility (ADM-FEASIBILITY): AgentFeasibilityRequest to the DMO and its answer, which fixes the placement
   and the effective latency class ([FW] 3.8);
7. ceiling: the lowest of the composition class's, the authority mode's, the interpretability's, the
   conformance's and the trust limit;
8. grant (ADM-GRANT): the identities the instantiation's scope binds of the control scope's object classes, at
   least one where the agent has an Actuator and none where it has no Actuator; the band of the service tier,
   the domain's narrowed bounds, demotion thresholds and promotion criteria where it names them; signed with
   the AI/ML domain's key;
9. register (ADM-FABRIC): the agent registered with the fabric's domain endpoint;
10. record (ADM-RECORD): the registry's entry, then AgentInstantiationRequest to the DMO.

A request's identity makes it idempotent: the same identity again is answered with the request's record, and
nothing runs again; the same identity with other content is refused. A run that stopped on an error of what
admission reaches, a bus or a store, leaves its record in progress, and the request again runs it once more:
each step repeats as the same step, the grant signed again over the same claims, issued when the request was
first taken, which the registry and the fabric take as the registration they hold."""

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from u6g import jws
from u6g.authority.states import rank
from u6g.fabric.token import Signer
from u6g.generated.admission.grant_claims_schema import GrantClaims
from u6g.generated.admission.instantiation_record_schema import InstantiationRecord
from u6g.generated.admission.instantiation_request_schema import InstantiationRequest
from u6g.generated.bus.agent_feasibility_response_schema import AgentFeasibilityResponse
from u6g.generated.bus.agent_instantiation_request_schema import AgentInstantiationRequest
from u6g.generated.registry.registry_entry_schema import RegistryEntry
from u6g.integrity import IntegrityError, TrustStore, content_hash, verify
from u6g_catalog.register import precedence
from u6g_cli.descriptor.catalog import CatalogView
from u6g_cli.descriptor.document import parse
from u6g_cli.descriptor.lint import lint
from u6g_cli.descriptor.publish import ARTIFACT, CONTENT_HASH, SBOM, SIGNATURE
from u6g_cli.descriptor.rules import references
from u6g_registry.registry import Registry
from u6g_registry.store import RegistryRefused

from u6g_admission.classify import ceiling_of, composition_of, conformance_of, mode_of, scope_of
from u6g_admission.ports import (
    DescriptorMissing,
    Descriptors,
    Domains,
    DomainSilent,
    Fabric,
    FabricRefused,
    Referrer,
    Trust,
)

STRUCTURE_GROUPS = ("schema", "structure")
"""The lint's groups the structure step reports; the semantics step reports the others."""
LOWEST = "monitoringOnly"
"""The lowest ceiling that lets an agent do anything: a trust limit below it refuses the agent."""


class Conflict(ValueError):
    """A request under an identity admission holds for another request."""


@dataclass(frozen=True)
class Policy:
    """What an AI/ML domain grants beyond the descriptor (Section 16.1, the grant): the band of each service
    tier, the bounds each domain narrows, the demotion thresholds (Section 15.5), how long a grant holds, in
    seconds, and the promotion criteria evaluation decides by (Section 16.4), where the domain names them."""

    bands: Mapping[str, Mapping[str, Any]]
    narrowed_bounds: Mapping[str, list[Mapping[str, Any]]]
    demotion: Mapping[str, Any]
    validity: int
    promotion: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class Problem:
    """A violation: its reason code, what does not hold, where, and the descriptor rule it breaks."""

    code: str
    message: str
    at: str | None = None
    rule: str | None = None

    def violation(self, step: str) -> dict[str, Any]:
        found = {"step": step, "code": self.code, "message": self.message, "at": self.at, "rule": self.rule}
        return {k: v for k, v in found.items() if v is not None}


@dataclass
class Refusal(Exception):
    """A step that refused, with every violation it found."""

    step: str
    problems: list[Problem] = field(default_factory=list)


class Admission:
    """The admission service of one AI/ML domain, the issuer of its grants; platform names the platform
    services its sites run, each with its version."""

    def __init__(
        self,
        *,
        issuer: str,
        signer: Signer,
        descriptors: Descriptors,
        catalog: CatalogView,
        trust_store: TrustStore,
        trust: Trust,
        domains: Domains,
        fabric: Fabric,
        registry: Registry,
        policy: Policy,
        platform: Mapping[str, str],
        clock: Callable[[], float],
    ) -> None:
        self.issuer = issuer
        self.signer = signer
        self.descriptors = descriptors
        self.catalog = catalog
        self.trust_store = trust_store
        self.trust = trust
        self.domains = domains
        self.fabric = fabric
        self.registry = registry
        self.policy = policy
        self.platform = dict(platform)
        self.clock = clock
        self._requests: dict[str, tuple[InstantiationRequest, int]] = {}
        self._records: dict[str, InstantiationRecord] = {}
        self._live: dict[str, dict[str, Any]] = {}

    def _now(self) -> datetime:
        return datetime.fromtimestamp(self.clock(), UTC)

    def record(self, request_id: str) -> InstantiationRecord | None:
        """The record of a request (GET /v1/instantiations/{id}), with the steps run so far while it runs."""
        live = self._live.get(request_id)
        if live is not None:
            return InstantiationRecord.model_validate(live)
        found = self._records.get(request_id)
        return None if found is None else found.model_copy(deep=True)

    def known(self, request: InstantiationRequest) -> InstantiationRecord | None:
        """The record of a request taken already, None for a new one; Conflict where its identity was taken
        with other content."""
        held = self._requests.get(request.id)
        if held is not None and held[0] != request:
            raise Conflict(f"the request {request.id} was taken with other content")
        return self.record(request.id)

    def running(self, request_id: str) -> bool:
        """Whether the request's steps run now."""
        return request_id in self._live

    async def admit(self, request: InstantiationRequest) -> InstantiationRecord:
        """Runs the steps of Section 16.1 for the request, once per request identity; Conflict where the
        identity is another request's."""
        known = self.known(request)
        if known is not None and (known.state != "inProgress" or self.running(request.id)):
            return known
        held = self._requests.setdefault(request.id, (request, int(self.clock())))
        record: dict[str, Any] = {
            "id": request.id,
            "instance": request.instance,
            "generation": request.generation,
            "state": "inProgress",
            "steps": [],
            "diagnosis": [],
        }
        self._live[request.id] = record
        try:
            await self._run(request, held[1], record)
            record["state"] = "admitted"
        except Refusal as refusal:
            record["steps"].append(self._step(refusal.step, passed=False))
            record["diagnosis"] = [p.violation(refusal.step) for p in refusal.problems]
            record["state"] = "refused"
        finally:
            self._records[request.id] = InstantiationRecord.model_validate(self._live.pop(request.id))
        return self._records[request.id].model_copy(deep=True)

    def _step(self, step: str, *, passed: bool) -> dict[str, Any]:
        return {"step": step, "passed": passed, "at": self._now()}

    async def _run(self, request: InstantiationRequest, taken: int, record: dict[str, Any]) -> None:
        steps = record["steps"]
        descriptor, digest = await self._fetch(request)
        steps.append(self._step("fetch", passed=True))
        report = lint(parse(json.dumps(descriptor)), self.catalog, self.trust_store)
        for step, code, structural in (
            ("structure", "ADM-STRUCTURE", True),
            ("semantics", "ADM-RULE", False),
        ):
            found = [
                Problem(code, v.message, v.pointer, v.rule.id)
                for v in report.violations
                if (v.rule.group in STRUCTURE_GROUPS) == structural
            ]
            if structural:
                found += self._dependencies(descriptor)
            if found:
                raise Refusal(step, found)
            steps.append(self._step(step, passed=True))
        record["catalogEntries"] = self._entries(descriptor)
        limit = await self._trust(descriptor)
        steps.append(self._step("trust", passed=True))
        classes = self._classes(descriptor)
        steps.append(self._step("classification", passed=True))
        answer = await self._feasibility(request)
        classes["effectiveLatency"] = answer
        record["classification"] = classes
        steps.append(self._step("feasibility", passed=True))
        ceiling = ceiling_of(descriptor, classes["composition"], classes["conformance"], limit)
        record["ceiling"] = ceiling.state
        steps.append(self._step("ceiling", passed=True))
        grant = await self._grant(request, descriptor, digest, ceiling.state, taken)
        steps.append(self._step("grant", passed=True))
        try:
            await self.fabric.register(request.instance, request.generation, descriptor, grant)
        except FabricRefused as err:
            raise Refusal("register", [Problem("ADM-FABRIC", r) for r in err.reasons]) from err
        steps.append(self._step("register", passed=True))
        await self._record(request, digest, classes, ceiling.state, grant)
        steps.append(self._step("record", passed=True))
        record["grant"] = grant

    async def _fetch(self, request: InstantiationRequest) -> tuple[dict[str, Any], str]:
        try:
            fetched = await self.descriptors.fetch(request.descriptor_ref)
        except DescriptorMissing as err:
            raise Refusal("fetch", [Problem("ADM-SIGNATURE", str(err))]) from err
        descriptor = fetched.descriptor
        problems = []
        try:
            verify(descriptor, self.trust_store)
        except IntegrityError as err:
            problems.append(Problem("ADM-SIGNATURE", str(err), "/integrity"))
        problems += [
            Problem("ADM-SIGNATURE", message, at)
            for at, message in referrer_problems(descriptor, fetched.referrers)
        ]
        if problems:
            raise Refusal("fetch", problems)
        return descriptor, content_hash(descriptor)

    def _dependencies(self, descriptor: Mapping[str, Any]) -> list[Problem]:
        """The platform services the descriptor requires that the platform does not run, or runs below the
        version required (Section 16.1, the structure's dependencies)."""
        found = []
        for i, required in enumerate((descriptor.get("integrity") or {}).get("requires") or []):
            if not isinstance(required, Mapping):
                continue
            service, least = str(required.get("service")), str(required.get("minVersion"))
            held, at = self.platform.get(service), f"/integrity/requires/{i}"
            if held is None:
                found.append(Problem("ADM-STRUCTURE", f"the platform runs no service {service}", at))
            elif _precedence(held) < _precedence(least):
                below = f"the platform runs {service} {held}, below the version {least} required"
                found.append(Problem("ADM-STRUCTURE", below, at))
        return found

    def _entries(self, descriptor: Mapping[str, Any]) -> dict[str, str]:
        """The digest of every catalog entry the descriptor uses, each of which resolved in the lint."""
        found = {}
        for _, ref in references(descriptor):
            resolved = self.catalog.resolve(ref)
            if resolved is not None:
                found[ref] = str(resolved["digest"])
        return found

    async def _trust(self, descriptor: Mapping[str, Any]) -> str:
        assessment = await self.trust.assess(descriptor)
        problems = []
        if not assessment.trusted:
            org = ((descriptor.get("identity") or {}).get("publisher") or {}).get("org")
            reasons = assessment.reasons or (f"the trust service does not trust the publisher {org!r}",)
            problems += [Problem("ADM-TRUST", r) for r in reasons]
        elif not _ranked(assessment.limit):
            problems.append(
                Problem("ADM-TRUST", f"the trust limit {assessment.limit!r} is no authority state")
            )
        elif rank(assessment.limit) < rank(LOWEST):
            limited = f"the trust service limits the agent to {assessment.limit}, which lets it do nothing"
            problems.append(Problem("ADM-TRUST", limited))
        if problems:
            raise Refusal("trust", problems)
        return assessment.limit

    def _classes(self, descriptor: Mapping[str, Any]) -> dict[str, str]:
        composition, scope = composition_of(descriptor), scope_of(descriptor)
        latency = (descriptor.get("operations") or {}).get("latencyClass")
        problems = []
        if composition is None:
            problems.append(Problem("ADM-CLASS", "the capability modes form no composition class", "/tuple"))
        if scope != "local":
            problems.append(
                Problem(
                    "ADM-CLASS",
                    "a global agent takes its identity and generation from the IDMO and runs in the AI/ML "
                    "domain's own agent host, which this version of admission does not reach yet",
                    "/kind",
                )
            )
        if not isinstance(latency, str):
            problems.append(Problem("ADM-CLASS", "the descriptor declares no latency class", "/operations"))
        if problems or composition is None or not isinstance(latency, str):
            raise Refusal("classification", problems)
        return {
            "composition": composition,
            "scope": scope,
            "conformance": conformance_of(descriptor),
            "latency": latency,
        }

    async def _feasibility(self, request: InstantiationRequest) -> str:
        """The effective latency class of the domain's answer."""
        try:
            answer = await self.domains.feasibility(
                request.domain, request.instance, request.generation, request.descriptor_ref, request.values
            )
        except DomainSilent as err:
            raise Refusal("feasibility", [Problem("ADM-FEASIBILITY", str(err))]) from err
        if not answer.feasible:
            said = [str(d).removeprefix("ADM-FEASIBILITY: ") for d in answer.diagnosis]
            found = said or [f"{request.domain} refused without a diagnosis"]
            raise Refusal("feasibility", [Problem("ADM-FEASIBILITY", d) for d in found])
        effective = _effective(answer)
        if effective is None:
            raise Refusal(
                "feasibility",
                [Problem("ADM-FEASIBILITY", f"{request.domain} answered feasible with no class assignment")],
            )
        return effective

    async def _grant(
        self,
        request: InstantiationRequest,
        descriptor: Mapping[str, Any],
        digest: str,
        ceiling: str,
        issued: int,
    ) -> dict[str, str]:
        problems = []
        acts = mode_of(descriptor, "act") != "none"
        classes = set(((descriptor.get("scope") or {}).get("control") or {}).get("objectClasses") or [])
        bound = ((request.values.get("scope") or {}) if isinstance(request.values, dict) else {}).get(
            "objects"
        )
        control = {c: list(ids) for c, ids in (bound or {}).items() if acts and c in classes and ids}
        if acts and not control:
            problems.append(
                Problem(
                    "ADM-GRANT",
                    f"the values bind no object of the control scope's classes {sorted(classes)}",
                    "/values/scope/objects",
                )
            )
        band = self.policy.bands.get(request.tier)
        if band is None:
            problems.append(
                Problem(
                    "ADM-GRANT", f"the AI/ML domain grants no band for the tier {request.tier!r}", "/tier"
                )
            )
        if problems or band is None:
            raise Refusal("grant", problems)
        claims = GrantClaims.model_validate(
            {
                "iss": self.issuer,
                "jti": f"grt-{request.id}",
                "sub": request.instance,
                "gen": request.generation,
                "descriptor": digest,
                "ceiling": ceiling,
                "band": dict(band),
                "controlScope": control,
                "narrowedBounds": [dict(b) for b in self.policy.narrowed_bounds.get(request.domain, [])],
                "demotion": dict(self.policy.demotion),
                **({"promotion": dict(self.policy.promotion)} if self.policy.promotion is not None else {}),
                "iat": issued,
                "exp": issued + self.policy.validity,
            }
        ).model_dump(mode="json", by_alias=True, exclude_none=True)
        signature = await jws.sign(claims, self.signer, jws.GRANT)
        return {"registry": self.issuer, "ref": claims["jti"], "signature": signature}

    async def _record(
        self,
        request: InstantiationRequest,
        digest: str,
        classes: Mapping[str, str],
        ceiling: str,
        grant: Mapping[str, str],
    ) -> None:
        claims = jws.claims_of(grant["signature"])
        entry = RegistryEntry.model_validate(
            {
                "instance": request.instance,
                "generation": request.generation,
                "writer": self.issuer,
                "domain": request.domain,
                "kind": classes["scope"],
                "descriptor": {"ref": request.descriptor_ref, "contentHash": digest},
                "classification": dict(classes),
                "state": "admittedNotActive",
                "ceiling": ceiling,
                "band": claims["band"],
                "controlScope": claims["controlScope"],
                "grant": dict(grant),
                "seq": 0,
                "admitted": datetime.fromtimestamp(claims["iat"], UTC),
            }
        )
        try:
            await self.registry.admit(entry)
        except RegistryRefused as err:
            raise Refusal("record", [Problem("ADM-RECORD", r) for r in err.reasons]) from err
        instantiation = AgentInstantiationRequest.model_validate(
            {"descriptorRef": request.descriptor_ref, "grant": dict(grant), "values": dict(request.values)}
        )
        await self.domains.instantiate(request.domain, request.instance, request.generation, instantiation)


def referrer_problems(
    descriptor: Mapping[str, Any], referrers: tuple[Referrer, ...]
) -> list[tuple[str, str]]:
    """What the descriptor's referrers lack, as (pointer, message): the signature naming the content hash the
    descriptor carries, and a bill of materials of each artifact its integrity lists (u6g publish)."""
    integrity = descriptor.get("integrity")
    if not isinstance(integrity, Mapping):
        return []
    written = integrity.get("contentHash")
    found = []
    signed = [
        r for r in referrers if r.artifact_type == SIGNATURE and r.annotations.get(CONTENT_HASH) == written
    ]
    if not signed:
        missing = f"no signature among the descriptor's referrers names its content hash {written}"
        found.append(("/integrity/signature", missing))
    held = {r.annotations.get(ARTIFACT) for r in referrers if r.artifact_type == SBOM}
    for i, entry in enumerate(integrity.get("sbom") or []):
        name = entry.get("artifact") if isinstance(entry, Mapping) else None
        if name not in held:
            missing = f"no bill of materials of {name} is among the descriptor's referrers"
            found.append((f"/integrity/sbom/{i}", missing))
    return found


def _precedence(version: str) -> tuple[Any, ...]:
    """SemVer's precedence, which build metadata does not change; a version of no SemVer form ranks lowest."""
    try:
        return (1, precedence(version.split("+", 1)[0]))
    except ValueError:
        return (0,)


def _ranked(state: str) -> bool:
    try:
        rank(state)
    except ValueError:
        return False
    return True


def _effective(answer: AgentFeasibilityResponse) -> str | None:
    """The effective latency class of the domain's answer ([FW] 3.8), where it gives the assignment."""
    assignment = answer.model_dump(mode="json", by_alias=True, exclude_none=True).get("assignment")
    return None if assignment is None else str(assignment["latencyClass"])
