"""The domain endpoint of the conflict fabric and its reference resolver (guide Sections 13.2 and 13.4).

The mediator takes everything that confers authority from its registrations, which the platform makes from
the admitted descriptor; the claims of a submission confer nothing ([FW] Section 10.5.1). The reference
resolver is deterministic, so that its verdicts can be tested exactly:

- Detection is direct. An intent touches the control parameters its action type sets (the catalog's
  ActionType, targets.parameters) on each of its targets; it conflicts with the allowed intents of other
  agents that occupy one of those pairs.
- An allowed intent occupies its pairs until its outcome arrives or its validity ends, whichever is first.
- Precedence follows the registered priority band, a lower rank first; within a band the higher urgency;
  then the earlier formation; then the identity of the instance ([FW] Section 10.5.2).
- An intent no occupant outranks is allowed. Otherwise the first of its candidates that no occupant outranks
  is permitted as a modification ([FW] Section 10.2.3); otherwise the intent is deferred to the end of the
  occupancies that outrank it, where that end lies within its validity, and denied where it does not.

Parameters are compared by their catalog identity, whatever the version of the entry. Indirect and implicit
conflicts (the association matrix), screening, escalation and pre-simulation come with later items.

A replacement runs beside the incumbent until it passes its gate ([FW] 9.6.1, Section 19.6), so one instance
holds two registrations for that time. A newer generation registered while another is in force is the
replacement's registration: complete, so that its gate's dry runs are decided against it, and in force once
the incumbent's generation is retired, which is the handover's switch. Until then its submissions with effect
are refused, the incumbent deciding alone. A replacement retired before the switch leaves the incumbent in
force, and every generation above the incumbent's up to the replacement's is refused from then on."""

import json
import re
import time
import uuid
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, Protocol

import grpc
from pydantic import ValidationError
from u6g.contracts import Intent
from u6g.errors import ServiceError
from u6g.fabric.v1 import fabric_pb2
from u6g.names import InstanceName, catalog_identity, fabric_issuer, service_of

Kind = Literal["allow", "modify", "defer", "deny"]
Pair = tuple[str, str]
"""A managed object and the catalog identity of a control parameter."""
Precedence = tuple[int, int, float, str]

FAB_NO_CONFLICT = "FAB-NO-CONFLICT"
FAB_PRIORITY = "FAB-PRIORITY"
FAB_OCCUPIED = "FAB-OCCUPIED"
FAB_SCOPE_EXCEEDED = "FAB-SCOPE-EXCEEDED"
FAB_UNMAPPED = "FAB-UNMAPPED"
FAB_EXPIRED = "FAB-EXPIRED"
FAB_MALFORMED = "FAB-MALFORMED"
FAB_NOT_REGISTERED = "FAB-NOT-REGISTERED"
FAB_IDENTITY = "FAB-IDENTITY"
GEN_STALE = "GEN-STALE"
_DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")


@dataclass(frozen=True)
class MediatorConfig:
    domain: str
    """The domain whose endpoint this is; the issuer of its tokens is fabric://<domain>."""
    trust_domain: str
    """The SPIFFE trust domain of the callers."""
    platform_services: frozenset[str]
    """The platform services allowed to register, retire and deregister: admission and the agent hosts."""

    @property
    def issuer(self) -> str:
        return fabric_issuer(self.domain)


class ActionModel(Protocol):
    def parameters(self, action: str) -> frozenset[str] | None:
        """The catalog identities of the control parameters an action type sets on its targets, or None when
        the fabric's model has no mapping for the action type."""
        ...


class CatalogActions:
    """The action types of the catalog's index (guide Section 11.4), as the fabric's model of resources."""

    def __init__(self, index: Mapping[str, Any]) -> None:
        self._entries: Mapping[str, Any] = index["entries"]

    @classmethod
    def from_file(cls, path: Path) -> "CatalogActions":
        return cls(json.loads(path.read_text()))

    def parameters(self, action: str) -> frozenset[str] | None:
        record = self._entries.get(action.removeprefix("catalog://"))
        if record is None or record.get("kind") != "ActionType":
            return None
        declared = record["entry"].get("targets", {}).get("parameters") or []
        return frozenset(catalog_identity(p) for p in declared) or None


@dataclass(frozen=True)
class Registered:
    """A completed registration: the authority the mediator decides from."""

    registration_id: str
    instance: str
    generation: int
    descriptor_digest: str
    scope: frozenset[Pair]
    objectives: tuple[tuple[str, tuple[str, ...], int], ...]
    policy: int
    band: str
    rank: int
    admitting_domain: str


@dataclass(frozen=True)
class Occupancy:
    instance: str
    generation: int
    intent_id: str
    verdict_id: str
    pairs: frozenset[Pair]
    until: float
    precedence: Precedence


@dataclass(frozen=True)
class Decision:
    kind: Kind
    reason: str
    verdict_id: str
    instance: str
    generation: int
    decided_at: float
    valid_until: float
    intent: Mapping[str, Any] | None = None
    """For allow and modify: the intent as allowed or modified."""
    modified: bool = False
    retry_at: float | None = None
    fault: str | None = None
    """The kind of conformance fault the submission raised (guide Table F-6)."""

    @property
    def permits(self) -> bool:
        return self.kind in ("allow", "modify")


def _seconds(value: Any) -> float:
    return float(value.timestamp())


class Mediator:
    """The registrations and the occupancies of one fabric endpoint, and the reference resolver over them.

    Every method runs to its end without waiting, so that the endpoint's single event loop decides one
    submission at a time."""

    def __init__(
        self,
        config: MediatorConfig,
        actions: ActionModel,
        *,
        wall: Callable[[], float] = time.time,
    ) -> None:
        self.config = config
        self._actions = actions
        self._wall = wall
        self._registered: dict[str, Registered] = {}
        """The registration in force of each instance."""
        self._staged: dict[str, Registered] = {}
        """The replacement's registration of each instance being replaced: in force at the switch."""
        self._retired: dict[str, int] = {}
        """Of each instance, the generation at or below which every generation is retired."""
        self._withdrawn: dict[str, int] = {}
        """Of each instance, the newest replacement's generation retired before its switch: every generation
        at or below it is retired, the one in force excepted."""
        self._occupancies: list[Occupancy] = []
        self.verdicts: Counter[tuple[str, str]] = Counter()
        """Verdicts by instance and kind ([FW] Section 10.6); dry runs are not counted."""
        self.faults: Counter[tuple[str, str]] = Counter()
        """Conformance faults by instance and kind."""

    # Registration, by the platform alone

    def register(
        self, registration: fabric_pb2.Registration, caller: str | None
    ) -> fabric_pb2.RegistrationResult:
        self._check_platform(caller)
        record = self._validated(registration)
        current = self._registered.get(record.instance)
        staged = self._staged.get(record.instance)
        newest = max((r.generation for r in (current, staged) if r is not None), default=0)
        if self._stale(record.instance, record.generation) or record.generation < newest:
            raise ServiceError(
                grpc.StatusCode.FAILED_PRECONDITION, GEN_STALE, f"generation {record.generation} is retired"
            )
        if current is not None and record.generation > current.generation:
            self._staged[record.instance] = record  # the replacement, in force at the switch
        else:
            self._registered[record.instance] = record
        return fabric_pb2.RegistrationResult(
            registration_id=record.registration_id, status=fabric_pb2.RegistrationResult.COMPLETE
        )

    def retire(self, instance: str, generation: int, caller: str | None) -> tuple[int, int]:
        """Ends a generation: its registration and its occupancies. Retiring the incumbent's generation puts
        the replacement's registration in force, the handover's switch; retiring a replacement before its
        switch withdraws it alone, the incumbent's staying in force. Returns the grants ended and the
        occupancies released."""
        self._check_platform(caller)
        staged = self._staged.get(instance)
        if staged is not None and staged.generation == generation:  # the replacement, before its switch
            del self._staged[instance]
            self._withdrawn[instance] = max(self._withdrawn.get(instance, 0), generation)
            return 0, self._drop(lambda o: o.instance == instance and o.generation == generation)
        self._retired[instance] = max(self._retired.get(instance, 0), generation)
        current = self._registered.get(instance)
        if current is not None and current.generation <= generation:
            del self._registered[instance]
        if staged is not None:
            if staged.generation <= generation:
                del self._staged[instance]
            elif instance not in self._registered:  # the incumbent retired: the switch
                self._registered[instance] = self._staged.pop(instance)
        released = self._drop(lambda o: o.instance == instance and o.generation <= generation)
        return 0, released

    def deregister(self, instance: str, caller: str | None) -> None:
        """Ends the instance at the endpoint: every registration of it and its occupancies."""
        self._check_platform(caller)
        held = [
            r.generation
            for r in (self._registered.pop(instance, None), self._staged.pop(instance, None))
            if r
        ]
        if held:  # a replacement retired before its switch stays retired, nothing being in force
            self._retired[instance] = max(self._retired.get(instance, 0), *held)
        self._drop(lambda o: o.instance == instance)

    def registration(self, instance: str) -> Registered | None:
        """The registration in force of the instance."""
        return self._registered.get(instance)

    def replacement(self, instance: str) -> Registered | None:
        """The replacement's registration of the instance, until its switch."""
        return self._staged.get(instance)

    def registrations(self) -> tuple[Registered, ...]:
        """The registrations in force, one for each instance."""
        return tuple(self._registered.values())

    # Submission

    def decide(self, submission: fabric_pb2.Submission, caller: str | None) -> Decision:
        """The verdict on one submission. Raises ServiceError for a submission that cannot be decided: a
        malformed one, one from another identity than the instance's Decision Engine, one of a generation
        that is retired or not registered."""
        now = self._wall()
        document, intent = self._intent(submission.intent_envelope)
        instance, generation = intent.envelope.producer, intent.envelope.generation
        self._check_caller(caller, instance)
        registered = self._current(instance, generation, submission.dry_run)
        candidates = self._candidates(submission, document, intent)
        valid_until = _seconds(intent.envelope.valid_until)
        verdict_id = f"vrd-{uuid.uuid4().hex}"

        def verdict(kind: Kind, reason: str, **extra: Any) -> Decision:
            return Decision(kind, reason, verdict_id, instance, generation, now, valid_until, **extra)

        primary = self._pairs(document)
        if primary is None:
            return self._count(verdict("deny", FAB_UNMAPPED), submission.dry_run)
        options = [(c, self._pairs(c)) for c in candidates]
        if not primary <= registered.scope or any(
            p is not None and not p <= registered.scope for _, p in options
        ):
            if not submission.dry_run:
                self.faults[(instance, "scopeExceeded")] += 1
            return self._count(verdict("deny", FAB_SCOPE_EXCEEDED, fault="scopeExceeded"), submission.dry_run)
        if valid_until <= now:
            return self._count(verdict("deny", FAB_EXPIRED), submission.dry_run)

        self._drop(lambda o: o.until <= now)
        precedence: Precedence = (
            registered.rank,
            -intent.envelope.urgency,
            _seconds(intent.envelope.formed),
            instance,
        )
        contested = self._contesting(primary, instance)
        blockers = [o for o in contested if o.precedence < precedence]
        decision: Decision
        if not blockers:
            reason = FAB_PRIORITY if contested else FAB_NO_CONFLICT
            decision = verdict("allow", reason, intent=document)
            pairs = primary
        else:
            chosen = next(
                (
                    (c, p)
                    for c, p in options
                    if p is not None
                    and not any(o.precedence < precedence for o in self._contesting(p, instance))
                ),
                None,
            )
            if chosen is not None:
                decision = verdict("modify", FAB_PRIORITY, intent=chosen[0], modified=True)
                pairs = chosen[1]
            else:
                retry_at = max(o.until for o in blockers)
                if retry_at < valid_until:
                    decision = verdict("defer", FAB_OCCUPIED, retry_at=retry_at)
                else:
                    decision = verdict("deny", FAB_PRIORITY)
        if decision.permits and not submission.dry_run:
            self._occupancies.append(
                Occupancy(
                    instance, generation, intent.envelope.id, verdict_id, pairs, valid_until, precedence
                )
            )
        return self._count(decision, submission.dry_run)

    def withdraw(self, decision: Decision) -> None:
        """Takes back the occupancy of a permitting verdict that could not be delivered."""
        self._drop(lambda o: o.verdict_id == decision.verdict_id)

    # Outcomes, from the outcome stream of the domain

    def on_outcome(self, feedback: Mapping[str, Any]) -> int:
        """Ends the occupancy of the intent an execution envelope reports on; returns the pairs' occupancies
        released."""
        envelope = feedback.get("envelope") or {}
        producer, intent_id = envelope.get("producer"), envelope.get("intent")
        return self._drop(lambda o: o.instance == producer and o.intent_id == intent_id)

    def occupancies(self) -> tuple[Occupancy, ...]:
        return tuple(self._occupancies)

    # Checks

    def _check_platform(self, caller: str | None) -> None:
        service = service_of(caller or "", self.config.trust_domain)
        if service not in self.config.platform_services:
            raise ServiceError(
                grpc.StatusCode.PERMISSION_DENIED,
                FAB_IDENTITY,
                "registration is a call of the platform alone",
            )

    def _check_caller(self, caller: str | None, instance: str) -> None:
        expected = InstanceName.parse(instance).workload_identity(self.config.trust_domain, "de")
        if caller != expected:
            raise ServiceError(
                grpc.StatusCode.PERMISSION_DENIED,
                FAB_IDENTITY,
                "a submission comes from the Decision Engine of the instance that formed the intent",
            )

    def _stale(self, instance: str, generation: int) -> bool:
        """A generation at or below a retired one, the one in force excepted where a replacement of it was
        retired before its switch."""
        if generation <= self._retired.get(instance, 0):
            return True
        current = self._registered.get(instance)
        in_force = current is not None and current.generation == generation
        return generation <= self._withdrawn.get(instance, 0) and not in_force

    def _current(self, instance: str, generation: int, dry_run: bool) -> Registered:
        """The registration a submission of the generation is decided against: the one in force, or for a
        dry run the replacement's, whose gate decides with it before its switch."""
        registered = self._registered.get(instance)
        if self._stale(instance, generation) or (
            registered is not None and generation < registered.generation
        ):
            raise ServiceError(
                grpc.StatusCode.FAILED_PRECONDITION, GEN_STALE, f"generation {generation} is retired"
            )
        staged = self._staged.get(instance)
        if staged is not None and staged.generation == generation:
            if dry_run:
                return staged
            incumbent = registered.generation if registered is not None else 0
            raise ServiceError(
                grpc.StatusCode.FAILED_PRECONDITION,
                FAB_NOT_REGISTERED,
                f"generation {generation} of {instance} replaces generation {incumbent} and is in force once "
                "that one is retired",
            )
        if registered is None or registered.generation != generation:
            raise ServiceError(
                grpc.StatusCode.FAILED_PRECONDITION,
                FAB_NOT_REGISTERED,
                f"{instance} has no completed registration for generation {generation}",
            )
        return registered

    @staticmethod
    def _intent(data: bytes) -> tuple[dict[str, Any], Intent]:
        try:
            document = json.loads(data)
            return document, Intent.model_validate(document)
        except (ValueError, ValidationError) as err:
            raise ServiceError(
                grpc.StatusCode.INVALID_ARGUMENT, FAB_MALFORMED, f"the intent does not validate: {err}"
            ) from err

    def _candidates(
        self, submission: fabric_pb2.Submission, document: Mapping[str, Any], intent: Intent
    ) -> list[dict[str, Any]]:
        """The alternatives of a submission, in order of preference: those of the Submission message where it
        has any, otherwise those the intent lists, each applied to the intent."""
        if submission.candidates:
            ordered = sorted(enumerate(submission.candidates), key=lambda c: (c[1].preference, c[0]))
            alternatives = []
            for _, candidate in ordered:
                if candidate.preference < 1:
                    raise ServiceError(
                        grpc.StatusCode.INVALID_ARGUMENT, FAB_MALFORMED, "a preference starts at 1"
                    )
                alternative, parsed = self._intent(candidate.intent_envelope)
                if (parsed.envelope.id, parsed.envelope.producer, parsed.envelope.generation) != (
                    intent.envelope.id,
                    intent.envelope.producer,
                    intent.envelope.generation,
                ):
                    raise ServiceError(
                        grpc.StatusCode.INVALID_ARGUMENT,
                        FAB_MALFORMED,
                        "a candidate is the same intent, modified",
                    )
                alternatives.append(alternative)
            return alternatives
        return [
            {
                **document,
                "actionType": c["actionType"],
                "targets": c["targets"],
                "parameters": c["parameters"],
                "candidates": [],
            }
            for c in document.get("candidates", [])
        ]

    def _pairs(self, document: Mapping[str, Any]) -> frozenset[Pair] | None:
        parameters = self._actions.parameters(document["actionType"])
        if parameters is None:
            return None
        return frozenset((target, parameter) for target in document["targets"] for parameter in parameters)

    def _contesting(self, pairs: frozenset[Pair], instance: str) -> list[Occupancy]:
        return [o for o in self._occupancies if o.instance != instance and o.pairs & pairs]

    def _drop(self, matches: Callable[[Occupancy], bool]) -> int:
        kept = [o for o in self._occupancies if not matches(o)]
        dropped = len(self._occupancies) - len(kept)
        self._occupancies = kept
        return dropped

    def _count(self, decision: Decision, dry_run: bool) -> Decision:
        if not dry_run:
            self.verdicts[(decision.instance, decision.kind)] += 1
        return decision

    def _validated(self, registration: fabric_pb2.Registration) -> Registered:
        problems: list[str] = []
        try:
            name = InstanceName.parse(registration.instance)
        except ValueError as err:
            problems.append(str(err))
            name = None
        if registration.generation < 1:
            problems.append("the generation starts at 1")
        digest = registration.descriptor_digest
        if not _DIGEST.match(digest):
            problems.append("the descriptor digest is sha256:<hex>")
        if registration.policy == fabric_pb2.Registration.POLICY_UNSPECIFIED:
            problems.append("the policy is declared")
        if not registration.HasField("band") or not registration.band.name:
            problems.append("the priority band is assigned")
        if not registration.admitting_aiml_domain:
            problems.append("the admitting AI/ML domain is named")
        scope: set[Pair] = set()
        for parameter in registration.control_parameters:
            if not parameter.object or "@" not in parameter.parameter:
                problems.append("a control parameter names its object and its catalog entry")
            scope.add((parameter.object, catalog_identity(parameter.parameter)))
        objectives = []
        for kpi in registration.objective_kpis:
            if not kpi.kpi or kpi.direction == fabric_pb2.ObjectiveKpi.DIRECTION_UNSPECIFIED:
                problems.append("an objective KPI names its KPI and its direction")
            objectives.append((catalog_identity(kpi.kpi), tuple(kpi.objects), int(kpi.direction)))
        if problems or name is None:
            raise ServiceError(grpc.StatusCode.INVALID_ARGUMENT, FAB_MALFORMED, "; ".join(problems))
        return Registered(
            registration_id=f"{name.resource_name}-g{registration.generation}",
            instance=registration.instance,
            generation=registration.generation,
            descriptor_digest=digest,
            scope=frozenset(scope),
            objectives=tuple(objectives),
            policy=int(registration.policy),
            band=registration.band.name,
            rank=registration.band.rank,
            admitting_domain=registration.admitting_aiml_domain,
        )
