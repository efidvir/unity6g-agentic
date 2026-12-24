"""The enforced authority copies the agent host serves (specification Sections 15.2, 15.3, 15.5 and 15.6;
[FW] 3.4.7 and 3.5.22).

The enforced copy of a generation of an instance is its AuthorityCopy resource, <resource name>-g<generation>,
so that the copies of two generations stand side by side while one replaces the other ([FW] 9.6.1). It is
lowered locally and at once: a demotion, a suspension, a hold, the end of a grant, a lifecycle operation. It
is raised only by a decision of the admitting AI/ML domain, arriving as a signed authority record. Every
change increases the copy's version by one and names its cause; the runtimes watching the copy receive the
new snapshot and apply it from their next cycle, and every change of state is reported as
AuthorityStateChange.

An authority record is a JSON Web Signature of the admitting AI/ML domain (u6g.jws), of the type
u6g-authority-record+jwt, whose claims are:

    iss     the admitting AI/ML domain          jti     the record's identity
    sub     the instance                        gen     its generation
    seq     the record's place among the instance's records, increasing
    state   the authority state it decides      cause   the decision and its evidence
    iat     when it was signed
    ceiling, band, narrowedBounds, liveGrants   what else it changes, each where present

The copy holds what it withdraws by holds in its control scope, {"objects": {<class>: [<id>]}, "held":
[<object>/<parameter>, <object>]}: a parameter of an object, as the runtimes read it, or a whole object, which
leaves the control scope.

Several writers change a copy: this object, a termination, another process of the agent host. Each change
replaces the copy at the resource version it read and is tried again on a newer one, so that no change
overwrites another; from the moment the instance turns Terminating, a record raises its copy no more."""

import asyncio
import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from datetime import UTC, datetime
from typing import Any

from google.protobuf import duration_pb2, json_format, timestamp_pb2
from u6g.authority.states import LADDER, rank
from u6g.authority.v1 import authority_pb2
from u6g.common.v1 import common_pb2
from u6g.fabric.token import KeySet
from u6g.jws import RECORD, SignatureRefused, claims_of, verify
from u6g.names import InstanceName
from u6g.runtime.config import duration_seconds

from u6g_agenthost.objects import generation_name
from u6g_agenthost.ports import Cluster, Conflict, Reports

STATES = {
    "admittedNotActive": common_pb2.ADMITTED_NOT_ACTIVE,
    "monitoringOnly": common_pb2.MONITORING_ONLY,
    "advisory": common_pb2.ADVISORY,
    "closedLoopReduced": common_pb2.CLOSED_LOOP_REDUCED,
    "closedLoopFull": common_pb2.CLOSED_LOOP_FULL,
    "suspended": common_pb2.SUSPENDED,
    "terminated": common_pb2.TERMINATED,
}
GRANT_KINDS = {
    "actionEnvelope": common_pb2.Grant.ACTION_ENVELOPE,
    "distributedPolicy": common_pb2.Grant.DISTRIBUTED_POLICY,
}
ENDING = ("Terminating", "Terminated")
"""The phases of an instance whose copy rises no more."""
ATTEMPTS = 8
"""How many times a change is tried on a copy that other writers change meanwhile."""


class CopyRefused(Exception):
    """A change or a watch of a copy the agent host refuses, with every reason found."""

    def __init__(self, reasons: list[str]) -> None:
        super().__init__("; ".join(reasons))
        self.reasons = reasons


def _timestamp(text: str) -> timestamp_pb2.Timestamp:
    found = timestamp_pb2.Timestamp()
    found.FromDatetime(datetime.fromisoformat(text.replace("Z", "+00:00")))
    return found


def _duration(text: str) -> duration_pb2.Duration:
    found = duration_pb2.Duration()
    found.FromNanoseconds(round(duration_seconds(text) * 1e9))
    return found


def _withdrawn(scope: Mapping[str, Any]) -> tuple[set[str], list[str]]:
    """The objects a hold took out of the control scope, and the parameters it withdrew."""
    held = list(scope.get("held") or [])
    return {h for h in held if "/" not in h}, [h for h in held if "/" in h]


def snapshot_of(copy: Mapping[str, Any]) -> authority_pb2.AuthoritySnapshot:
    """The AuthoritySnapshot of a copy, as WatchAuthority serves it (Section 15.3)."""
    spec = copy["spec"]
    scope = spec.get("controlScope") or {}
    objects, parameters = _withdrawn(scope)
    view = common_pb2.ScopeView(version=spec["scopeViewVersion"])
    for object_class, ids in (scope.get("objects") or {}).items():
        view.objects[object_class].ids.extend(i for i in ids if i not in objects)
    snapshot = authority_pb2.AuthoritySnapshot(
        instance=spec["instance"],
        generation=spec["generation"],
        state=STATES[spec["state"]],
        ceiling=STATES[spec["ceiling"]],
        band=common_pb2.PriorityBand(name=spec["band"]["name"], rank=spec["band"]["rank"]),
        control_scope=view,
        scope_view_version=spec["scopeViewVersion"],
        lease=_duration(spec["lease"]),
        version=spec["version"],
        cause=spec.get("cause", ""),
        held=parameters,
    )
    if "changed" in spec:
        snapshot.changed.CopyFrom(_timestamp(spec["changed"]))
    for bound in spec.get("narrowedBounds") or []:
        parameter = {k: bound[k] for k in ("min", "max", "step", "allowed") if k in bound}
        parameter["parameter"] = bound["parameter"]
        snapshot.narrowed_bounds.append(
            authority_pb2.BoundOverride(
                action_type=bound["actionType"],
                bound=json_format.ParseDict(parameter, common_pb2.ParameterBound()),
                cause=bound["cause"],
            )
        )
    for grant in spec.get("liveGrants") or []:
        found = common_pb2.Grant(id=grant["id"], kind=GRANT_KINDS[grant["kind"]], issuer=grant["issuer"])
        found.valid_until.CopyFrom(_timestamp(grant["validUntil"]))
        if grant.get("bounds"):
            json_format.ParseDict(grant["bounds"], found.bounds)
        snapshot.live_grants.append(found)
    return snapshot


class Copies:
    """The enforced copies of the instances one agent host holds, kept in the cluster as AuthorityCopy
    resources and served to the runtimes."""

    def __init__(
        self,
        cluster: Cluster,
        namespace: str,
        keys: Mapping[str, KeySet],
        reports: Reports,
        clock: Callable[[], float],
    ) -> None:
        self.cluster = cluster
        self.namespace = namespace
        self.keys = keys
        self.reports = reports
        self.clock = clock
        self._locks: dict[str, asyncio.Lock] = {}
        self._changed = asyncio.Condition()
        self.held: dict[tuple[str, int], str] = {}
        """The state of each copy by its instance and generation, as the cluster's events and the host's
        changes give them: the dashboards' authority states."""

    def seen(self, event: Mapping[str, Any]) -> None:
        """Takes in an event of the AuthorityCopy resources (Kopf's raw event, {type, object}): a copy listed,
        added or changed is held with its generation and state, a copy deleted no more."""
        body = event.get("object") or {}
        spec = body.get("spec") or {}
        instance, generation = spec.get("instance"), spec.get("generation")
        if not isinstance(instance, str) or not isinstance(generation, int):
            return
        if event.get("type") == "DELETED":
            self.held.pop((instance, generation), None)
        else:
            self.held[(instance, generation)] = str(spec["state"])

    def _now(self) -> str:
        return datetime.fromtimestamp(self.clock(), UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    async def copy(self, instance: str, generation: int) -> dict[str, Any]:
        """The copy of one generation of an instance; CopyRefused for an instance the agent host does not hold
        and for another generation."""
        try:
            name = InstanceName.parse(instance)
        except ValueError as err:
            raise CopyRefused([str(err)]) from err
        found = await self.cluster.get("AuthorityCopy", self.namespace, generation_name(name, generation))
        if found is None or found["spec"]["instance"] != instance:
            raise CopyRefused([f"the agent host holds no copy of generation {generation} of {instance}"])
        return found

    async def snapshot(self, instance: str, generation: int) -> authority_pb2.AuthoritySnapshot:
        return snapshot_of(await self.copy(instance, generation))

    async def watch(
        self, instance: str, generation: int, after: int
    ) -> AsyncIterator[authority_pb2.AuthoritySnapshot]:
        """The copy's snapshot now, then each later version, until the copy goes or changes generation."""
        sent = after - 1
        while True:
            async with self._changed:
                try:
                    current = await self.snapshot(instance, generation)
                except CopyRefused:
                    return
                if current.version <= sent:
                    await self._changed.wait()
                    continue
            sent = current.version
            yield current

    async def notify(self) -> None:
        """Wakes the watchers to read their copies again: a copy changed in the cluster by another writer, as
        the operator sees it (u6g_agenthost.operator)."""
        async with self._changed:
            self._changed.notify_all()

    async def _change(
        self,
        instance: str,
        generation: int,
        cause: str,
        mutate: Callable[[dict[str, Any]], bool],
        guard: Callable[[], Awaitable[None]] | None = None,
        ahead: Callable[[], Awaitable[None]] | None = None,
    ) -> int:
        """Applies one change: the mutation says whether it changed anything; a change increases the version,
        stamps its time and cause, and is reported where it changed the state. The copy is replaced at the
        version read, so that a change made meanwhile by another writer (another agent host process, a
        termination) stays: the change is tried again on the newer copy. The guard runs after
        each read, so that what it checks holds at least as late as the copy changed; ahead runs once the
        mutation holds and before the write, so that what it does precedes the change."""
        lock = self._locks.setdefault(f"{instance}/{generation}", asyncio.Lock())
        async with lock:
            for _ in range(ATTEMPTS):
                copy = await self.copy(instance, generation)
                if guard is not None:
                    await guard()
                spec = copy["spec"]
                if spec["state"] == "terminated":
                    raise CopyRefused([f"{instance} is terminated"])
                before = spec["state"]
                if not mutate(spec):
                    return int(spec["version"])
                spec["version"] += 1
                spec["changed"] = self._now()
                spec["cause"] = cause
                if ahead is not None:
                    await ahead()
                try:
                    await self.cluster.replace(copy)
                except Conflict:
                    continue
                except LookupError as err:
                    raise CopyRefused([f"the agent host holds no copy of {instance}"]) from err
                break
            else:
                raise CopyRefused([f"the copy of {instance} changed meanwhile, {ATTEMPTS} times"])
            self.held[(str(spec["instance"]), int(spec["generation"]))] = str(spec["state"])
            if spec["state"] != before:
                await self.reports.authority_changed(
                    instance,
                    generation,
                    {
                        "from": before,
                        "to": spec["state"],
                        "cause": cause,
                        "version": spec["version"],
                        "at": spec["changed"],
                    },
                )
        async with self._changed:
            self._changed.notify_all()
        return int(spec["version"])

    async def lower(self, instance: str, generation: int, state: str, cause: str) -> int:
        """Lowers the copy at once: a demotion, a suspension, a lifecycle operation. A state at or above the
        current one is refused: raising takes a signed authority record."""
        if state not in LADDER:
            raise CopyRefused([f"{state!r} is not an authority state"])

        def mutate(spec: dict[str, Any]) -> bool:
            if rank(state) >= rank(spec["state"]):
                raise CopyRefused(
                    [f"{spec['state']} to {state} is no lowering: raising takes a signed authority record"]
                )
            spec["state"] = state
            return True

        return await self._change(instance, generation, cause, mutate)

    async def suspend(self, instance: str, generation: int, cause: str) -> int | None:
        """Suspends the copy for a lifecycle operation, a termination among them: lowered to suspended, or
        left as it is where it is there or below already; None where the agent host holds no copy of the
        generation, as once a termination has closed it."""
        try:
            found = await self.copy(instance, generation)
        except CopyRefused:
            return None
        if rank(found["spec"]["state"]) <= rank("suspended"):
            return int(found["spec"]["version"])

        def mutate(spec: dict[str, Any]) -> bool:
            if rank(spec["state"]) <= rank("suspended"):
                return False
            spec["state"] = "suspended"
            return True

        return await self._change(instance, generation, cause, mutate)

    async def withdraw(self, instance: str, generation: int, held: str, cause: str) -> int:
        """Withdraws a parameter of an object (<object>/<parameter>) or a whole object from the copy's control
        scope (Section 15.6); withdrawn already, the copy stays as it is."""

        def mutate(spec: dict[str, Any]) -> bool:
            scope = spec.setdefault("controlScope", {})
            current = list(scope.get("held") or [])
            if held in current:
                return False
            scope["held"] = sorted([*current, held])
            return True

        return await self._change(instance, generation, cause, mutate)

    async def restore(self, instance: str, generation: int, held: str, cause: str) -> int:
        """Returns what a released hold withdrew; the grant still bounds it."""

        def mutate(spec: dict[str, Any]) -> bool:
            scope = spec.setdefault("controlScope", {})
            current = list(scope.get("held") or [])
            if held not in current:
                return False
            scope["held"] = [h for h in current if h != held]
            return True

        return await self._change(instance, generation, cause, mutate)

    async def end_grant(self, instance: str, generation: int, grant: str, cause: str) -> int:
        """Ends a live grant at once: withdrawn by the mediator, or ended by a demotion or a suspension."""

        def mutate(spec: dict[str, Any]) -> bool:
            live = list(spec.get("liveGrants") or [])
            kept = [g for g in live if g["id"] != grant]
            spec["liveGrants"] = kept
            return len(kept) != len(live)

        return await self._change(instance, generation, cause, mutate)

    async def apply_record(self, token: str, ahead: Callable[[], Awaitable[None]] | None = None) -> int:
        """Applies a signed authority record of the admitting AI/ML domain: the only way the copy rises.
        The record must name the instance and its generation, follow the last record applied, and decide a
        state at or below the ceiling it leaves; anything else is refused with every reason. Ahead, where
        given, runs once the record holds and before the copy's change: the handover's switch, which
        withdraws the incumbent's authority in the same step ([FW] 9.6.1)."""
        try:
            claims = claims_of(token)
        except SignatureRefused:
            claims = {}
        instance, generation = claims.get("sub"), claims.get("gen")
        if not isinstance(instance, str) or not isinstance(generation, int):
            raise CopyRefused(["an authority record names its instance and its generation"])
        registry = await self._registry(instance, generation)
        try:
            claims = verify(token, self.keys, registry, RECORD)
        except SignatureRefused as err:
            raise CopyRefused(err.reasons) from err
        if claims.get("iss") != registry:
            raise CopyRefused(
                [f"the record is issued by {claims.get('iss')!r}, where {registry!r} admitted {instance}"]
            )

        def mutate(spec: dict[str, Any]) -> bool:
            reasons = []
            last = _seq(spec)
            seq, state = claims.get("seq"), claims.get("state")
            ceiling = claims.get("ceiling", spec["ceiling"])
            if not isinstance(seq, int) or seq <= last:
                reasons.append(f"the record's seq {seq!r} does not follow the last applied, {last}")
            if state not in STATES or state == "terminated":
                reasons.append(f"the record decides {state!r}, which is not a state a record decides")
            if ceiling not in STATES:
                reasons.append(f"the record's ceiling {ceiling!r} is not an authority state")
            elif state in STATES and rank(state) > rank(ceiling):
                reasons.append(f"the record decides {state}, above the ceiling {ceiling}")
            if not isinstance(claims.get("cause"), str) or not claims.get("jti"):
                reasons.append("the record names its identity and its cause")
            if reasons:
                raise CopyRefused(reasons)
            spec["state"], spec["ceiling"] = state, ceiling
            for key in ("band", "narrowedBounds", "liveGrants"):
                if key in claims:
                    spec[key] = claims[key]
            spec["lastRaise"] = {"record": claims["jti"], "signature": token, "verifiedAt": self._now()}
            return True

        async def admitting() -> None:
            await self._admitting(instance, generation)

        return await self._change(
            instance, generation, str(claims.get("cause", "")), mutate, admitting, ahead
        )

    async def _admitting(self, instance: str, generation: int) -> None:
        """Refuses a raise of a generation the agent host is terminating or removing: from the moment its
        AgentInstance turns Terminating, its copy only goes down."""
        name = InstanceName.parse(instance)
        found = await self.cluster.get("AgentInstance", self.namespace, generation_name(name, generation))
        if found is None:
            raise CopyRefused([f"the agent host holds no generation {generation} of {instance}"])
        if (found.get("status") or {}).get("phase") in ENDING or found["metadata"].get("deletionTimestamp"):
            raise CopyRefused([f"{instance} is being terminated, and its copy rises no more"])

    async def _registry(self, instance: str, generation: int) -> str:
        """The AI/ML domain that admitted the generation, the only issuer of its records."""
        try:
            name = InstanceName.parse(instance)
        except ValueError as err:
            raise CopyRefused([str(err)]) from err
        found = await self.cluster.get("AgentInstance", self.namespace, generation_name(name, generation))
        if found is None:
            raise CopyRefused([f"the agent host holds no generation {generation} of {instance}"])
        return str(found["spec"]["grant"]["registry"])


def _seq(spec: Mapping[str, Any]) -> int:
    """The seq of the last record the copy applied, 0 before the first."""
    last = (spec.get("lastRaise") or {}).get("signature")
    if not last:
        return 0
    with contextlib.suppress(SignatureRefused, ValueError, TypeError):
        return int(claims_of(last).get("seq", 0))
    return 0


def instrument(copies: Copies, meter: Any) -> None:
    """The dashboards' gauge of the authority states (observability/grafana): u6g_authority_state, 1 for the
    state each copy the agent host holds is in, with its instance, its domain and its generation."""
    from opentelemetry.metrics import CallbackOptions, Observation

    def states(options: CallbackOptions) -> Iterator[Observation]:
        for (instance, generation), state in list(copies.held.items()):
            yield Observation(
                1,
                {
                    "u6g.instance": instance,
                    "u6g.domain": instance.split("/", 1)[0],
                    "u6g.generation": generation,
                    "state": state,
                },
            )

    meter.create_observable_gauge(
        "u6g_authority_state", callbacks=[states], description="Each copy's authority state, 1 where it holds"
    )
