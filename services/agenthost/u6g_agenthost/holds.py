"""The holds (specification Section 15.6, Annex A.4's Hold, Annex C's family HOLD-): a parameter of an object,
or a whole object, withdrawn at once from the control scope of every agent whose scope holds the object, until
the hold is released.

One resource, Hold, has three kinds: reserved, a parameter a function outside the framework acts on
(HOLD-RESERVED, or HOLD-DETECTED where the platform found the parameter changed by no agent's transaction);
manual, an operator's, which takes precedence over agents (HOLD-MANUAL); and target, a target an Actuator
holds as its state cannot be established, the whole object withdrawn (HOLD-TARGET). A hold names its
parameter by its catalog reference, as the copies' held entries do: <object>/<parameter>, or <object> for a
target. A Hold's spec is fixed once placed (u6g_agenthost.crds): a hold changes by its release and another.

- apply: every enforced copy whose control scope holds the object withdraws the hold's entry, and the Hold's
  status names the instances affected; applying it again changes nothing. A copy realized while a hold stands
  takes the hold's entry at its creation (u6g_agenthost.realization), and joins the instances affected.
- release: each copy affected restores the entry, where no other standing hold withdraws it, and the status
  records who released the hold and when. A Hold deleted is released.
- an Actuator's TARGET_HELD creates the Hold of its target, named for its transaction and held by it, and
  applies it; the TARGET_RELEASED of that transaction releases it.

Each change runs under the lock of the agent host's process (Host.holding), with the Hold read again: one
process serves a namespace, so the holds placed, released and taken by new copies change the copies one after
another, and a change that arrives late finds the hold as it now is.

An agent continues on the rest of its scope, or enters its declared degraded operation (the runtimes'
post-gates and last-mile checks). The fabric's registration of reserved parameters follows with the fabric's
interface for it.

The holds board (Section 23.5, observability/grafana/holds.json) reads the standing holds as the operator's
events of the Hold resources show them (Holds.seen), through the gauges of instrument: u6g_hold_start_seconds,
the start of each standing hold, u6g_hold_affected, the instances it affects, and u6g_hold_review_seconds, the
review interval of each manual hold, which every manual hold names (spec.reviewInterval, an ISO 8601 duration)
and the alert U6GManualHoldOverdue compares with the time the hold has stood."""

import asyncio
import logging
import re
from collections.abc import Callable, Iterable, Iterator, Mapping
from datetime import UTC, datetime
from typing import Any

from u6g.authority.v1 import authority_pb2
from u6g.names import InstanceName
from u6g.runtime.config import duration_seconds

from u6g_agenthost.copies import Copies, CopyRefused
from u6g_agenthost.ports import Cluster

KIND = "Hold"
API_VERSION = "agents.unity6g.io/v1alpha1"
CODES = {"reserved": "HOLD-RESERVED", "manual": "HOLD-MANUAL", "target": "HOLD-TARGET"}
"""The reason code of each kind of hold; a reserved parameter the platform detected has HOLD-DETECTED."""
TRANSACTION = re.compile(r"^txn-[0-9a-z-]+$")

logger = logging.getLogger(__name__)


class HoldRefused(ValueError):
    """A Hold that cannot be applied: every problem found."""

    def __init__(self, problems: list[str]) -> None:
        super().__init__("; ".join(problems))
        self.problems = problems


def entry_of(spec: Mapping[str, Any]) -> str:
    """What a hold withdraws from a copy's control scope: <object>/<parameter>, or the object for a target."""
    parameter = spec.get("parameter")
    return f"{spec['object']}/{parameter}" if parameter else str(spec["object"])


def problems_of(spec: Mapping[str, Any]) -> list[str]:
    """What a Hold's spec lacks or gets wrong; none where it holds."""
    problems = []
    kind = spec.get("kind")
    if kind not in CODES:
        problems.append(f"the kind {kind!r} is none of {', '.join(CODES)}")
    if not spec.get("object"):
        problems.append("the hold names no object")
    parameter = spec.get("parameter")
    if kind == "target" and parameter:
        problems.append("a target hold holds the whole object, and names no parameter")
    if kind in ("reserved", "manual") and not parameter:
        problems.append(f"a {kind} hold names the parameter it withdraws")
    holder = spec.get("holder")
    if not isinstance(holder, Mapping) or len(holder) != 1:
        problems.append("the holder is one of a person, a function or a transaction")
    elif kind == "target" and not TRANSACTION.match(str(holder.get("transaction", ""))):
        problems.append("a target hold is held by the Actuator's transaction, txn-...")
    cause = spec.get("cause")
    code = cause.get("reasonCode") if isinstance(cause, Mapping) else None
    if kind in CODES:
        allowed = sorted({CODES[kind], *(["HOLD-DETECTED"] if kind == "reserved" else [])})
        if code not in allowed:
            problems.append(f"the cause's reason code {code!r} is none of {', '.join(allowed)}")
    review = spec.get("reviewInterval")
    if kind == "manual":
        try:
            if duration_seconds(str(review)) <= 0:
                raise ValueError("no length")
        except ValueError:
            problems.append(
                f"a manual hold names its review interval, an ISO 8601 duration, found {review!r}"
            )
    elif review is not None:
        problems.append("a review interval belongs to a manual hold")
    return problems


def holds_object(copy_spec: Mapping[str, Any], obj: str) -> bool:
    """Whether a copy's control scope holds the object, of whichever class."""
    objects = (copy_spec.get("controlScope") or {}).get("objects") or {}
    return any(obj in ids for ids in objects.values())


def standing(hold: Mapping[str, Any]) -> bool:
    return not (hold.get("status") or {}).get("released") and not hold["metadata"].get("deletionTimestamp")


async def join(
    cluster: Cluster, namespace: str, instance: str, objects: Mapping[str, Iterable[str]]
) -> list[str]:
    """The entries the standing holds withdraw from a new copy of these objects, the instance joining the
    instances each of them affects. The realization calls it under Host.holding and creates the copy before it
    lets the lock go."""
    held = {obj for ids in objects.values() for obj in ids}
    entries = set()
    for hold in await cluster.listed(KIND, namespace):
        if not standing(hold) or hold["spec"].get("object") not in held or problems_of(hold["spec"]):
            continue
        entries.add(entry_of(hold["spec"]))
        affected = set((hold.get("status") or {}).get("affected") or []) | {instance}
        await cluster.status(KIND, namespace, hold["metadata"]["name"], {"affected": sorted(affected)})
    return sorted(entries)


class Holds:
    """The holds of one agent host's namespace, applied to the enforced copies it holds."""

    def __init__(
        self,
        cluster: Cluster,
        copies: Copies,
        namespace: str,
        clock: Callable[[], float],
        lock: asyncio.Lock,
    ) -> None:
        self.cluster = cluster
        self.copies = copies
        self.namespace = namespace
        self.clock = clock
        self.lock = lock
        self.standing: dict[str, tuple[dict[str, Any], int]] = {}
        """The standing holds by name, as the operator's events show them: each Hold's spec and the number of
        instances it affects, for the holds board."""

    def seen(self, event: Mapping[str, Any]) -> None:
        """Takes in an event of the Hold resources (Kopf's raw event, {type, object}): a Hold listed, placed
        or changed while it stands and holds its form is on the board with the instances it affects; one
        released, being deleted or deleted is off it."""
        body = event.get("object") or {}
        name = (body.get("metadata") or {}).get("name")
        if not isinstance(name, str):
            return
        spec = body.get("spec") or {}
        if event.get("type") == "DELETED" or not standing(body) or problems_of(spec):
            self.standing.pop(name, None)
        else:
            affected = (body.get("status") or {}).get("affected") or []
            self.standing[name] = (dict(spec), len(affected))

    def _now(self) -> str:
        return datetime.fromtimestamp(self.clock(), UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    async def holds(self) -> list[dict[str, Any]]:
        return await self.cluster.listed(KIND, self.namespace)

    async def _copies(self) -> list[dict[str, Any]]:
        return await self.cluster.listed("AuthorityCopy", self.namespace)

    async def _current(self, hold: Mapping[str, Any]) -> Mapping[str, Any] | None:
        return await self.cluster.get(KIND, self.namespace, str(hold["metadata"]["name"]))

    async def apply(self, hold: Mapping[str, Any]) -> list[str]:
        """Withdraws the hold's entry from every copy whose control scope holds its object; the instances
        affected, which the Hold's status names. HoldRefused for a Hold that does not hold its form; a Hold
        released or gone meanwhile changes nothing."""
        problems = problems_of(hold["spec"])
        if problems:
            raise HoldRefused(problems)
        async with self.lock:
            return await self._apply(hold)

    async def _apply(self, given: Mapping[str, Any]) -> list[str]:
        hold = await self._current(given)
        name = str(given["metadata"]["name"])
        if hold is None or not standing(hold):
            logger.info("the hold %s is released or gone, and withdraws nothing", name)
            return []
        spec = given["spec"]  # fixed once placed, as stored
        entry, cause = entry_of(spec), str(spec["cause"]["reasonCode"])
        affected = set((hold.get("status") or {}).get("affected") or [])
        for found in await self._copies():
            copy_spec = found["spec"]
            if copy_spec.get("state") == "terminated" or not holds_object(copy_spec, str(spec["object"])):
                continue
            try:
                await self.copies.withdraw(copy_spec["instance"], int(copy_spec["generation"]), entry, cause)
            except CopyRefused as refused:
                logger.info("the hold %s left %s: %s", name, copy_spec["instance"], refused)
                continue
            affected.add(str(copy_spec["instance"]))
        await self.cluster.status(KIND, self.namespace, name, {"affected": sorted(affected)})
        logger.info(
            "the hold %s withdraws %s from %s", name, entry, ", ".join(sorted(affected)) or "no agent"
        )
        return sorted(affected)

    async def release(self, hold: Mapping[str, Any], by: str) -> list[str]:
        """Restores the hold's entry to each copy it affected, where no other standing hold withdraws it, and
        records who released it and when; the instances whose copies it restored."""
        async with self.lock:
            return await self._release(hold, by)

    async def _release(self, given: Mapping[str, Any], by: str) -> list[str]:
        hold = await self._current(given) or given
        spec, name = hold["spec"], str(hold["metadata"]["name"])
        entry = entry_of(spec)
        others = [
            h
            for h in await self.holds()
            if h["metadata"]["name"] != name and standing(h) and entry_of(h["spec"]) == entry
        ]
        kept = {i for h in others for i in (h.get("status") or {}).get("affected") or []}
        restored = []
        for instance in (hold.get("status") or {}).get("affected") or []:
            if instance in kept:
                continue
            found = await self.cluster.get(
                "AuthorityCopy", self.namespace, InstanceName.parse(instance).resource_name
            )
            if found is None:
                continue
            try:
                await self.copies.restore(
                    instance, int(found["spec"]["generation"]), entry, spec["cause"]["reasonCode"]
                )
            except CopyRefused as refused:
                logger.info("the release of %s left %s: %s", name, instance, refused)
                continue
            restored.append(str(instance))
        if not hold["metadata"].get("deletionTimestamp"):
            with_status = {"released": {"by": by, "at": self._now()}}
            try:
                await self.cluster.status(KIND, self.namespace, name, with_status)
            except LookupError:
                pass
        logger.info("the hold %s is released by %s; %s restored", name, by, ", ".join(restored) or "none")
        return restored

    # The Actuator's held targets

    def target_name(self, transaction: str) -> str:
        return "hold-" + transaction.removeprefix("txn-")

    async def event(self, event: authority_pb2.RuntimeEvent) -> None:
        """An Actuator's TARGET_HELD holds its target, and the TARGET_RELEASED of that transaction releases
        it; other events change nothing."""
        if event.capability != "act" or event.kind not in (
            authority_pb2.RuntimeEvent.TARGET_HELD,
            authority_pb2.RuntimeEvent.TARGET_RELEASED,
        ):
            return
        detail = dict(event.detail.fields.items())
        target = detail["target"].string_value if "target" in detail else ""
        transaction = detail["transaction"].string_value if "transaction" in detail else ""
        if not target or not TRANSACTION.match(transaction):
            logger.info("%s of %s names no target and transaction", event.kind, event.instance)
            return
        async with self.lock:
            await self._target(event, target, transaction, detail)

    async def _target(
        self,
        event: authority_pb2.RuntimeEvent,
        target: str,
        transaction: str,
        detail: Mapping[str, Any],
    ) -> None:
        name = self.target_name(transaction)
        if event.kind == authority_pb2.RuntimeEvent.TARGET_HELD:
            text = detail["detail"].string_value if "detail" in detail else "the target's state is unknown"
            hold = {
                "apiVersion": API_VERSION,
                "kind": KIND,
                "metadata": {"name": name, "namespace": self.namespace},
                "spec": {
                    "kind": "target",
                    "object": target,
                    "holder": {"transaction": transaction},
                    "cause": {"text": text, "reasonCode": CODES["target"]},
                    "start": event.at.ToDatetime(tzinfo=UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
                },
            }
            if await self.cluster.get(KIND, self.namespace, name) is None:
                await self.cluster.apply(hold)
            await self._apply(hold)
            return
        found = await self.cluster.get(KIND, self.namespace, name)
        if found is not None and standing(found):
            await self._release(found, f"{event.instance}/act")


def board_of(name: str, spec: Mapping[str, Any], domain: str) -> dict[str, str]:
    """The attributes of a hold on the board: the domain, the hold, its kind, object, parameter where it names
    one, holder (<person|function|transaction>:<name>) and reason code."""
    ((role, holder),) = spec["holder"].items()
    found = {
        "u6g.domain": domain,
        "u6g.hold": name,
        "kind": str(spec["kind"]),
        "object": str(spec["object"]),
        "holder": f"{role}:{holder}",
        "reason_code": str(spec["cause"]["reasonCode"]),
    }
    if spec.get("parameter"):
        found["parameter"] = str(spec["parameter"])
    return found


def instrument(holds: Holds, meter: Any, domain: str) -> None:
    """The holds board's gauges: u6g_hold_start_seconds, the start of each standing hold in seconds since the
    epoch, u6g_hold_affected, the instances it affects, and u6g_hold_review_seconds, the review interval of
    each manual hold, each with the hold's attributes (board_of)."""
    from opentelemetry.metrics import CallbackOptions, Observation

    def starts(options: CallbackOptions) -> Iterator[Observation]:
        for name, (spec, _) in list(holds.standing.items()):
            start = datetime.fromisoformat(str(spec["start"]))
            yield Observation(start.timestamp(), board_of(name, spec, domain))

    def affected(options: CallbackOptions) -> Iterator[Observation]:
        for name, (spec, count) in list(holds.standing.items()):
            yield Observation(count, board_of(name, spec, domain))

    def reviews(options: CallbackOptions) -> Iterator[Observation]:
        for name, (spec, _) in list(holds.standing.items()):
            if spec.get("reviewInterval"):
                yield Observation(duration_seconds(str(spec["reviewInterval"])), board_of(name, spec, domain))

    meter.create_observable_gauge(
        "u6g_hold_start_seconds",
        callbacks=[starts],
        unit="s",
        description="The start of each standing hold, in seconds since the epoch",
    )
    meter.create_observable_gauge(
        "u6g_hold_affected", callbacks=[affected], description="The instances each standing hold affects"
    )
    meter.create_observable_gauge(
        "u6g_hold_review_seconds",
        callbacks=[reviews],
        unit="s",
        description="The review interval of each standing manual hold",
    )
