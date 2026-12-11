"""The transaction engine of the Actuator (specification Sections 12.1 to 12.4).

Each target has a queue in the state store, and one transaction at a time holds it ([FW] 7.6). A worker claims
the head of a target's queue; the claim records the transaction with its intent, and every step writes the
record before it acts, so that a restart resumes each open transaction where it stood ([FW] Chapter 7):

- claimed: an intent whose validity ended in the queue closes rejected with ACT-EXPIRED;
- prepared: the controller's interface version against the accepted range, the target read through the
  adapter as the rollback snapshot, the preconditions over the snapshot and the latest readings, the
  rate allowance reserved, and Translate within its deadline, whose commands must map to the operations the
  action type may use on this target;
- submitting: the attempt and its time are recorded, then the commands go to the adapter with the
  idempotency key of the transaction and the attempt, within the actuation timeout;
- verifying: by the declared method within its window; an action type declared unverifiable closes
  acknowledgedUnverified by construction ([FW] 3.5.8);
- held: the state cannot be established, or the declared behavior holds; the queue stays blocked, the
  condition escalates, and a provisional feedback reports unresolved with ACT-HELD;
- rollingBack: a transaction of its own from the snapshot, translated, submitted and verified like the first;
- closing: the feedback is recorded, the execution recorded as the target's last, the feedback published,
  the target released and the record removed.

After a rejection the engine retries under the declared policy. After a timeout or a fault of the binding it
reads back first: a reading that meets the predicate verifies, one that shows the command did not apply
allows a retry, and no reading holds the target. A transaction resumed in its submitting step reads back
first, like a timeout, and a resubmission reuses the attempt's idempotency key."""

import asyncio
import contextlib
import json
import re
import uuid
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any

from google.protobuf import json_format, timestamp_pb2
from pydantic import ValidationError

from u6g.act.adapter import BindingFault, Command, SouthboundAdapter
from u6g.act.readback import ReadBack, ReadBackUnavailable, Reading, Seen
from u6g.act.settings import ActAction, ActSettings, names
from u6g.common.v1 import common_pb2
from u6g.cond import evaluate
from u6g.contracts import ExecutionFeedback
from u6g.generated.runtime.runtime_config_schema import Rate, RuntimeConfig
from u6g.logic.v1 import logic_pb2
from u6g.names import CATALOG_SCHEME
from u6g.runtime.actions import Parameter
from u6g.runtime.config import duration_seconds
from u6g.runtime.faults import Fault, FaultKind, FaultLog
from u6g.runtime.gate import GATE_OUTCOME
from u6g.runtime.logic import DeadlineExceeded, Logic, LogicError
from u6g.runtime.pipeline import parameters_struct
from u6g.state import StateStore, StoreUnavailable
from u6g.telemetry import Telemetry, new_traceparent, parent, traceparent_of

REASON = re.compile(r"^[A-Z]+(?:-[A-Z0-9]+)+$")


class Step(StrEnum):
    CLAIMED = "claimed"
    PREPARED = "prepared"
    SUBMITTING = "submitting"
    VERIFYING = "verifying"
    HELD = "held"
    ROLLING_BACK = "rollingBack"
    CLOSING = "closing"


class Outcome(StrEnum):
    """The outcomes of an execution (specification Section 5.3)."""

    VERIFIED = "acknowledgedVerified"
    UNVERIFIED = "acknowledgedUnverified"
    REJECTED = "rejected"
    UNRESOLVED = "unresolved"


APPLIED = frozenset({Outcome.VERIFIED, Outcome.UNVERIFIED})
"""The outcomes after which the controller holds a change: the execution is the target's last."""


@dataclass(frozen=True)
class ActuationEvent:
    """What the Actuator reports beside its faults: each refusal, each execution as it occurs, each closure,
    each hold with its escalation, and what it met resuming."""

    situation: str
    reason_code: str = ""
    detail: str = ""
    intent: str | None = None
    target: str | None = None
    transaction: str | None = None
    escalation: str | None = None
    outcome: str | None = None
    """The outcome a closure records: acknowledgedVerified, acknowledgedUnverified or rejected."""


@dataclass
class Txn:
    """A transaction in hand: its record as the state store holds it, and what the engine read from it."""

    id: str
    target: str
    intent: dict[str, Any]
    record: dict[str, str]
    action: ActAction | None
    evidence: list[str] = field(default_factory=list)
    step_trace: str | None = None
    """The trace context of the step in hand, which the feedback it closes with carries: the outcome closes
    the cycle's trace."""

    @property
    def intent_id(self) -> str | None:
        envelope = self.intent.get("envelope")
        return str(envelope.get("id")) if isinstance(envelope, Mapping) and envelope.get("id") else None

    @property
    def parameters(self) -> dict[str, Any]:
        found = self.intent.get("parameters")
        return dict(found) if isinstance(found, Mapping) else {}

    @property
    def attempt(self) -> int:
        return int(self.record.get("attempt", "1"))

    def snapshot(self) -> dict[str, Any]:
        found = json.loads(self.record.get("snapshot", "{}"))
        return dict(found.get("attributes", {})) if isinstance(found, dict) else {}


class _Close(Exception):
    """Ends a step with the transaction's outcome."""

    def __init__(
        self,
        outcome: Outcome,
        reason: str,
        detail: str = "",
        *,
        applied: Mapping[str, Any] | None = None,
        method: str | None = None,
    ) -> None:
        super().__init__(detail or reason)
        self.outcome = outcome
        self.reason = reason
        self.detail = detail
        self.applied = applied
        self.method = method


class _Hold(Exception):
    """Ends a step by holding the target."""


def _ms(moment: datetime) -> int:
    return int(moment.timestamp() * 1000)


def iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _from_ms(value: str) -> datetime:
    return datetime.fromtimestamp(int(value) / 1000, UTC)


def _reason(code: str, fallback: str) -> str:
    """The reason code of a fault of the binding, where the adapter gives one of the catalog's form."""
    return code if REASON.match(code) else fallback


def _action_type(txn: Txn) -> str | None:
    found = txn.intent.get("actionType")
    return found if isinstance(found, str) else None


def _correlation(txn: Txn) -> str | None:
    envelope = txn.intent.get("envelope")
    found = envelope.get("correlation") if isinstance(envelope, Mapping) else None
    return found if isinstance(found, str) else None


def new_transaction() -> str:
    return f"txn-{uuid.uuid4().hex}"


class TransactionEngine:
    """The workers of the targets, their transactions and their resumption."""

    def __init__(
        self,
        settings: ActSettings,
        config: RuntimeConfig,
        *,
        store: StateStore,
        adapter: SouthboundAdapter,
        logic: Logic,
        read_back: ReadBack,
        publish: Callable[[Mapping[str, Any]], Awaitable[None]],
        report: Callable[[ActuationEvent], None],
        faults: FaultLog,
        wall: Callable[[], datetime] = lambda: datetime.now(UTC),
        store_retry_s: float = 1.0,
        poll_s: float = 1.0,
        telemetry: Telemetry | None = None,
    ) -> None:
        self.settings = settings
        self._config = config
        self._instance = str(config.instance)
        self._generation = int(config.generation)
        self.telemetry = telemetry or Telemetry("act", self._instance, self._generation)
        self._store = store
        self._adapter = adapter
        self._logic = logic
        self._read_back_service = read_back
        self._publish = publish
        self._report = report
        self._faults = faults
        self._wall = wall
        self._store_retry_s = store_retry_s
        self._poll_s = poll_s
        self._limit = asyncio.Semaphore(settings.max_concurrent_targets)
        self._workers: dict[str, asyncio.Task[None]] = {}
        self._pending: set[str] = set()
        self._later: set[asyncio.TimerHandle] = set()
        self.held: set[str] = set()
        """The targets a held transaction blocks."""
        self.active = 0
        """The transactions running now, for the tests of [FW] 7.6."""
        self.most_active = 0

    # The workers

    def wake(self, target: str) -> None:
        """Starts the worker of a target, or tells the running one that its queue changed."""
        self._pending.add(target)
        if target not in self._workers:
            task = asyncio.get_running_loop().create_task(self._worker(target))
            self._workers[target] = task

    async def resume(self) -> list[str]:
        """Starts a worker for every target with a transaction holding it or an intent queued: where the
        engine resumes after a restart."""
        targets = await self._store.txq_targets()
        for target in targets:
            self.wake(target)
        return sorted(targets)

    async def drain(self) -> None:
        """Waits until no worker runs: for an orderly stop and for the tests."""
        while self._workers:
            await asyncio.gather(*self._workers.values(), return_exceptions=True)

    async def stop(self) -> None:
        for handle in self._later:
            handle.cancel()
        for task in self._workers.values():
            task.cancel()
        await asyncio.gather(*self._workers.values(), return_exceptions=True)

    async def _worker(self, target: str) -> None:
        try:
            async with self._limit:
                while True:
                    self._pending.discard(target)
                    try:
                        ran = await self._next(target)
                    except StoreUnavailable as err:
                        self._event("storeUnavailable", "", str(err), target=target)
                        self._wake_later(target)
                        return
                    except Exception as err:  # the record stays, and the worker comes back to it
                        self._event("failed", "", f"{type(err).__name__}: {err}", target=target)
                        self._wake_later(target)
                        return
                    if not ran and target not in self._pending:
                        return
        finally:
            self._workers.pop(target, None)

    def _wake_later(self, target: str) -> None:
        """Wakes the worker of a target again after the store's retry interval: the transaction resumes from
        its record."""
        loop = asyncio.get_running_loop()
        handle: asyncio.TimerHandle | None = None

        def again() -> None:
            if handle is not None:
                self._later.discard(handle)
            self.wake(target)

        handle = loop.call_later(self._store_retry_s, again)
        self._later.add(handle)

    async def _next(self, target: str) -> bool:
        """Runs the transaction holding the target, or claims and runs the next one queued. False where
        there is nothing to run: an empty queue, or a held target."""
        transaction = new_transaction()
        claim = await self._store.txq_claim(target, transaction)
        if claim.claimed:
            record = {"intent": claim.intent or "", "step": Step.CLAIMED.value}
        elif claim.holder is None:
            return False
        else:
            transaction = claim.holder
            record = await self._store.txn_get(transaction)
            if not record:
                await self._store.txq_release(target, transaction)
                detail = "a transaction held the target without its record; the target is released"
                self._event("orphan", "", detail, target=target, transaction=transaction)
                return True
            if record.get("step") == Step.HELD:
                self.held.add(target)
                return False
            step = record.get("step")
            self._event("resumed", "", f"in step {step}", target=target, transaction=transaction)
        try:
            intent = json.loads(record.get("intent", ""))
        except json.JSONDecodeError:
            intent = None
        if not isinstance(intent, dict):
            await self._store.txq_release(target, transaction)
            detail = "the record of the transaction holds no intent; the target is released"
            self._event("orphan", "", detail, target=target, transaction=transaction)
            return True
        action = self.settings.action(str(intent.get("actionType", "")))
        txn = Txn(transaction, target, intent, record, action)
        self.active += 1
        self.most_active = max(self.most_active, self.active)
        try:
            await self._run(txn)
        finally:
            self.active -= 1
        return True

    # The steps

    async def _run(self, txn: Txn) -> None:
        step: Step | None = Step(txn.record.get("step", Step.CLAIMED))
        resumed_submission = step == Step.SUBMITTING
        while step is not None:
            try:
                if step in (Step.CLAIMED, Step.PREPARED):
                    step = await self._prepare(txn)
                elif step == Step.SUBMITTING:
                    with self._step("u6g.act.submit", txn):
                        if resumed_submission:
                            resumed_submission = False
                            step = await self._after_unknown(
                                txn, "ACT-TIMEOUT", "resumed after a restart", resumed=True
                            )
                        else:
                            step = await self._submit(txn)
                elif step == Step.VERIFYING:
                    with self._step("u6g.act.verify", txn):
                        started = self._wall()
                        try:
                            step = await self._verify(txn)
                        finally:
                            elapsed = (self._wall() - started).total_seconds()
                            self.telemetry.record(
                                self.telemetry.verification_latency, elapsed, action_type=_action_type(txn)
                            )
                elif step == Step.ROLLING_BACK:
                    with self._step("u6g.act.rollback", txn):
                        step = await self._roll_back(txn)
                elif step == Step.CLOSING:
                    await self._finish(txn)
                    step = None
                else:
                    step = None
            except _Close as close:
                await self._close(txn, close)
                step = Step.CLOSING
            except _Hold as hold:
                await self._hold(txn, str(hold))
                step = None

    async def _put(self, txn: Txn, **fields: str) -> None:
        txn.record.update(fields)
        await self._store.txn_put(txn.id, dict(fields))

    async def _prepare(self, txn: Txn) -> Step:
        action = txn.action
        if action is None:
            raise _Close(Outcome.REJECTED, "ACT-UNMAPPED", "the action type is not one the Actuator executes")
        if txn.record.get("step") == Step.CLAIMED:
            until = txn.intent.get("envelope", {}).get("validUntil")
            if until is None or datetime.fromisoformat(str(until)).astimezone(UTC) <= self._wall():
                raise _Close(Outcome.REJECTED, "ACT-EXPIRED", f"the validity ended at {until}")
            await self._put(txn, step=Step.PREPARED.value, target=txn.target, claimed=str(_ms(self._wall())))
        try:
            async with asyncio.timeout(self.settings.unresolved_after_s):
                version = await self._adapter.version()
            if not self.settings.versions.accepts(version.version):
                detail = f"version {version.version}, the descriptor accepts {self.settings.versions}"
                raise _Close(Outcome.REJECTED, "ACT-BINDING-VERSION", detail)
            async with asyncio.timeout(self.settings.unresolved_after_s):
                answer = await self._adapter.query([txn.target])
        except TimeoutError as err:
            detail = "the controller did not answer within the actuation timeout"
            raise _Close(Outcome.REJECTED, "ACT-TIMEOUT", detail) from err
        except BindingFault as fault:
            raise _Close(Outcome.REJECTED, _reason(fault.reason, "ACT-REJECTED"), fault.detail) from fault
        state = answer.states.get(txn.target)
        attributes = dict(state.attributes) if state is not None else {}
        observed = state.observed if state is not None else None
        snapshot = {"attributes": attributes, "observed": iso(observed) if observed else None}
        await self._put(
            txn, version=version.version, snapshot=json.dumps(snapshot, sort_keys=True, default=str)
        )
        latest = await self._latest(txn, action)
        values = self._values(txn, txn.parameters, attributes, latest)
        for i, condition in enumerate(action.preconditions):
            result = evaluate(condition, values)
            if result is not True:
                why = "does not hold" if result is False else "is not known to hold"
                raise _Close(Outcome.REJECTED, "ACT-PRECONDITION", f"precondition {i} {why} on {txn.target}")
        if txn.record.get("reserved") != "1":
            await self._reserve(txn, action)
            await self._put(txn, reserved="1")
        commands = await self._translate(txn, action, txn.parameters, attributes, version.version)
        await self._put(
            txn,
            step=Step.SUBMITTING.value,
            commands=json.dumps([c.to_json() for c in commands], sort_keys=True),
            attempt=txn.record.get("attempt", "1"),
        )
        return Step.SUBMITTING

    async def _reserve(self, txn: Txn, action: ActAction) -> None:
        limits: list[tuple[str, Rate]] = []
        if action.stability is not None and action.stability.rate_per_target is not None:
            limits.append((action.identity, action.stability.rate_per_target))
        if action.unverifiable and action.ceiling is not None:
            limits.append((f"{action.identity}/ceiling", action.ceiling))
        now_ms = _ms(self._wall())
        for key, rate in limits:
            window_ms = int(duration_seconds(str(rate.period)) * 1000)
            allowance = await self._store.rate_check(
                key, txn.target, now_ms=now_ms, window_ms=window_ms, largest=rate.max, reserve=True
            )
            if not allowance.allowed:
                detail = f"{allowance.count} executions on {txn.target} within {rate.period}, of {rate.max}"
                raise _Close(Outcome.REJECTED, "ACT-RATE", detail)

    async def _translate(
        self,
        txn: Txn,
        action: ActAction,
        parameters: Mapping[str, Any],
        attributes: Mapping[str, Any],
        version: str,
        *,
        rollback: bool = False,
    ) -> list[Command]:
        """The commands of Translate, checked: each maps to an operation the action type may use, on the
        target of the transaction. A failure closes rejected with ACT-UNMAPPED, or holds a rollback."""
        intent = dict(txn.intent)
        intent["parameters"] = dict(parameters)
        state = common_pb2.ObjectState(object=txn.target)
        state.attributes.update(dict(attributes))
        now = self._wall()
        deadline = self.settings.translate_deadline_s
        stamp = timestamp_pb2.Timestamp()
        stamp.FromDatetime(now + timedelta(seconds=deadline))
        trace = txn.intent.get("envelope", {}).get("traceparent")
        invocation = uuid.uuid4().hex
        request = logic_pb2.TranslateRequest(
            call=logic_pb2.Invocation(
                invocation_id=invocation,
                generation=self._generation,
                deadline=stamp,
                traceparent=trace if isinstance(trace, str) else new_traceparent(),
            ),
            intent_envelope=json.dumps(intent, sort_keys=True).encode(),
            target_state=[state],
            controller_binding=CATALOG_SCHEME + self.settings.binding,
            controller_version=version,
            permitted_operations=sorted(action.operations),
            parameters=parameters_struct(self._config),
        )
        problem: str | None = None
        try:
            async with asyncio.timeout(deadline):
                response = await self._logic.invoke("act", request, deadline)
        except (DeadlineExceeded, TimeoutError):
            detail = f"Translate gave no answer within {deadline} s"
            self._faults.record(Fault(FaultKind.DEADLINE_OVERRUN, None, detail, invocation))
            problem = detail
        except LogicError as err:
            self._faults.record(Fault(FaultKind.LOGIC_ERROR, None, str(err), invocation))
            problem = f"Translate failed: {err}"
        else:
            if not isinstance(response, logic_pb2.TranslateResponse):
                detail = "Translate answered with another message"
                self._faults.record(Fault(FaultKind.LOGIC_ERROR, None, detail, invocation))
                problem = detail
            else:
                commands = [
                    Command(c.operation, c.target, json_format.MessageToDict(c.body), c.order)
                    for c in response.commands
                ]
                unmapped = [
                    f"{c.operation} on {c.target}"
                    for c in commands
                    if c.operation not in action.operations or c.target != txn.target
                ]
                if not commands or unmapped:
                    detail = f"commands outside the action type: {unmapped}" if unmapped else "no command"
                    self._faults.record(Fault(FaultKind.ACT_UNMAPPED, None, detail, invocation))
                    problem = detail
                else:
                    return sorted(commands, key=lambda c: c.order)
        if rollback:
            raise _Hold(f"the rollback cannot be translated: {problem}")
        raise _Close(Outcome.REJECTED, "ACT-UNMAPPED", problem or "")

    async def translate_only(
        self, intent: Mapping[str, Any], target: str, action: ActAction
    ) -> tuple[str, str]:
        """Translate on one target with nothing submitted, for the activation gate's correlated dry run: the
        controller's version against the accepted range, the target's state, and the commands checked against
        the action type's operations and the target. The reason code and what was found: ACT-GATE where every
        step passed; nothing is recorded in the state store."""
        txn = Txn(new_transaction(), target, dict(intent), {}, action)
        try:
            async with asyncio.timeout(self.settings.unresolved_after_s):
                version = await self._adapter.version()
            if not self.settings.versions.accepts(version.version):
                detail = f"version {version.version}, the descriptor accepts {self.settings.versions}"
                return "ACT-BINDING-VERSION", detail
            async with asyncio.timeout(self.settings.unresolved_after_s):
                answer = await self._adapter.query([target])
            state = answer.states.get(target)
            attributes = dict(state.attributes) if state is not None else {}
            commands = await self._translate(txn, action, txn.parameters, attributes, version.version)
        except TimeoutError:
            return "ACT-TIMEOUT", "the controller did not answer within the actuation timeout"
        except BindingFault as fault:
            return _reason(fault.reason, "ACT-REJECTED"), fault.detail
        except _Close as close:
            return close.reason, close.detail
        return GATE_OUTCOME, f"{len(commands)} commands translated, none submitted"

    async def _submit(self, txn: Txn) -> Step:
        commands = [Command.from_json(c) for c in json.loads(txn.record["commands"])]
        attempt = txn.attempt
        now = self._wall()
        first = txn.record.get("firstSubmitted", str(_ms(now)))
        await self._put(
            txn,
            step=Step.SUBMITTING.value,
            attempt=str(attempt),
            submitted=str(_ms(now)),
            firstSubmitted=first,
        )
        self._event("submitted", "", f"attempt {attempt} of {self.settings.retry.max_attempts}", txn=txn)
        try:
            async with asyncio.timeout(self.settings.unresolved_after_s):
                result = await self._adapter.submit(commands, f"{txn.id}-{attempt}")
        except TimeoutError:
            return await self._after_unknown(txn, "ACT-TIMEOUT", "no answer within the actuation timeout")
        except BindingFault as fault:
            return await self._after_unknown(txn, _reason(fault.reason, "ACT-TIMEOUT"), fault.detail)
        if result.kind == "acknowledged":
            acknowledged = str(_ms(self._wall()))
            await self._put(
                txn, step=Step.VERIFYING.value, controllerRef=result.controller_ref, acknowledged=acknowledged
            )
            return Step.VERIFYING
        if result.kind == "rejected":
            return await self._retry_or_close(txn, "ACT-REJECTED", result.detail or "the controller refused")
        return await self._after_unknown(txn, "ACT-TIMEOUT", result.detail or "the controller timed out")

    async def _retry_or_close(self, txn: Txn, reason: str, detail: str) -> Step:
        """Retries under the declared policy where attempts and the window remain; otherwise closes
        rejected: nothing was applied."""
        if await self._retry(txn):
            return Step.SUBMITTING
        raise _Close(Outcome.REJECTED, reason, detail)

    async def _retry(self, txn: Txn) -> bool:
        retry = self.settings.retry
        if txn.attempt >= retry.max_attempts:
            return False
        first = _from_ms(txn.record.get("firstSubmitted", str(_ms(self._wall()))))
        ready = self._wall() + timedelta(seconds=retry.backoff_s)
        if ready > first + timedelta(seconds=retry.window_s):
            return False
        await asyncio.sleep(retry.backoff_s)
        await self._put(txn, attempt=str(txn.attempt + 1))
        return True

    async def _after_unknown(self, txn: Txn, reason: str, detail: str, *, resumed: bool = False) -> Step:
        """After no answer, a fault of the binding or a restart in the submitting step: reads back before
        anything else. A resumed submission that did not apply is submitted again as the same attempt, with
        the same idempotency key, so that the controller applies it at most once. Under holdAndEscalate the
        target is held at once."""
        if self.settings.unresolved == "holdAndEscalate":
            raise _Hold(f"the outcome is unresolved after: {detail}")
        reading = await self._read_back(txn, txn.parameters)
        if reading is True:
            raise self._verified(txn, txn.parameters, "read back after: " + detail)
        if reading is None:
            raise _Hold(f"no reading establishes the state of {txn.target} after: {detail}")
        if resumed:
            return Step.SUBMITTING
        not_applied = f"{detail}; the reading shows the command did not apply"
        return await self._retry_or_close(txn, reason, not_applied)

    def _verified(self, txn: Txn, parameters: Mapping[str, Any], detail: str = "") -> _Close:
        method = txn.action.method if txn.action is not None else None
        return _Close(Outcome.VERIFIED, "ACT-OK", detail, applied=parameters, method=method)

    async def _verify(self, txn: Txn) -> Step:
        action = txn.action
        if action is None:
            raise _Hold("the action type is not one the Actuator executes")
        if action.unverifiable:
            raise _Close(
                Outcome.UNVERIFIED,
                "ACT-UNVERIFIED",
                "the action type is declared unverifiable",
                applied=txn.parameters,
                method="none",
            )
        submitted = _from_ms(txn.record.get("submitted", str(_ms(self._wall()))))
        remaining = (submitted + timedelta(seconds=action.window_s) - self._wall()).total_seconds()
        result = await self._observe(txn, action, txn.parameters, since=submitted, within_s=remaining)
        if result is True:
            raise self._verified(txn, txn.parameters)
        found = "no reading" if result is None else "a mismatch"
        return await self._unverified(txn, action, f"verification found {found}")

    async def _unverified(self, txn: Txn, action: ActAction, detail: str) -> Step:
        """After an acknowledgement verification does not confirm (Section 12.3): under retryWithReadBack, for
        an idempotent action type only, a retry with read-back first where the retry policy declares it;
        under rollback, a rollback where the action type declares one; otherwise a hold."""
        behavior = self.settings.unverified
        if behavior == "rollback":
            return await self._terminal(txn, action, f"acknowledged and unverified: {detail}", rollback=True)
        if behavior != "retryWithReadBack" or not action.idempotent:
            raise _Hold(f"acknowledged and unverified: {detail}")
        if self.settings.retry.precondition == "readBack":
            reading = await self._read_back(txn, txn.parameters)
            if reading is True:
                raise self._verified(txn, txn.parameters, "read back after: " + detail)
            if reading is None:
                raise _Hold(f"no reading establishes the state of {txn.target} after: {detail}")
        if await self._retry(txn):
            return Step.SUBMITTING
        return await self._terminal(txn, action, f"{detail}; the attempts are spent")

    async def _terminal(self, txn: Txn, action: ActAction, detail: str, *, rollback: bool = False) -> Step:
        """A terminal failure: a rollback from the snapshot where the behavior and the action type declare
        one, otherwise a hold naming the escalation target."""
        if (rollback or self.settings.terminal == "rollback") and action.rollback:
            await self._put(txn, step=Step.ROLLING_BACK.value, failure=detail)
            return Step.ROLLING_BACK
        raise _Hold(f"terminal failure: {detail}")

    def _rollback_parameters(self, txn: Txn, action: ActAction) -> dict[str, Any] | None:
        snapshot = txn.snapshot()
        values = {p.name: snapshot.get(p.attribute) for p in action.parameters}
        return None if any(v is None for v in values.values()) else values

    async def _roll_back(self, txn: Txn) -> Step:
        action = txn.action
        if action is None:
            raise _Hold("the action type is not one the Actuator executes")
        parameters = self._rollback_parameters(txn, action)
        if parameters is None:
            raise _Hold(f"the snapshot of {txn.target} lacks a value to roll back to")
        if txn.record.get("rollbackSent") == "1":
            reading = await self._read_back(txn, parameters)
            if reading is True:
                raise self._rolled_back(txn, parameters)
            raise _Hold(f"the rollback on {txn.target} is not established")
        commands = await self._translate(
            txn, action, parameters, txn.snapshot(), txn.record.get("version", ""), rollback=True
        )
        now = self._wall()
        await self._put(
            txn,
            rollbackSent="1",
            rollbackCommands=json.dumps([c.to_json() for c in commands], sort_keys=True),
            rollbackSubmitted=str(_ms(now)),
        )
        self._event("submitted", "", "the rollback from the snapshot", txn=txn)
        try:
            async with asyncio.timeout(self.settings.unresolved_after_s):
                result = await self._adapter.submit(commands, f"{txn.id}-rollback")
        except (TimeoutError, BindingFault):
            result = None
        if result is not None and result.kind == "acknowledged":
            remaining = action.window_s
            if await self._observe(txn, action, parameters, since=now, within_s=remaining) is True:
                raise self._rolled_back(txn, parameters)
        elif result is not None and result.kind == "rejected":
            raise _Hold(f"the controller refused the rollback on {txn.target}: {result.detail}")
        reading = await self._read_back(txn, parameters)
        if reading is True:
            raise self._rolled_back(txn, parameters)
        raise _Hold(f"the rollback on {txn.target} is not established")

    def _rolled_back(self, txn: Txn, parameters: Mapping[str, Any]) -> _Close:
        failure = txn.record.get("failure", "")
        method = txn.action.method if txn.action is not None else None
        return _Close(Outcome.UNVERIFIED, "ACT-ROLLED-BACK", failure, applied=parameters, method=method)

    # Verification and read-back

    def _values(
        self,
        txn: Txn,
        parameters: Mapping[str, Any],
        attributes: Mapping[str, Any],
        seen: Mapping[str, Seen],
    ) -> dict[tuple[str, str], Any]:
        values: dict[tuple[str, str], Any] = {("param", str(k)): v for k, v in parameters.items()}
        for name, value in attributes.items():
            values[("attribute", str(name))] = value
        for name, observation in seen.items():
            values[("metric", name)] = observation.value
        return values

    async def _observe(
        self,
        txn: Txn,
        action: ActAction,
        parameters: Mapping[str, Any],
        *,
        since: datetime,
        within_s: float,
        first_reading: bool = False,
    ) -> bool | None:
        """Whether the target's state meets the predicate with these parameters: by readings through the
        Monitoring System whose event lies at or after since, or by queries of a controller whose state
        reflects the device. True as soon as it does; with first_reading, the first definite answer;
        otherwise the last answer when within_s seconds end, None where no reading came."""
        predicate = action.predicate
        if predicate is None or action.method == "none":
            return None
        if action.method == "msObservation":
            return await self._observed(txn, predicate, parameters, since, within_s, first_reading)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, within_s)
        result = None
        while True:
            try:
                async with asyncio.timeout(max(0.0, deadline - loop.time()) + self._poll_s):
                    answer = await self._adapter.query([txn.target])
            except (BindingFault, TimeoutError):
                answer = None
            if answer is not None and answer.reflects_device and txn.target in answer.states:
                state = answer.states[txn.target].attributes
                values = self._values(txn, parameters, state, {})
                for name, value in state.items():
                    values[("metric", str(name))] = value
                result = evaluate(predicate, values)
            if result is True or (first_reading and result is not None):
                return result
            remaining = deadline - loop.time()
            if remaining <= 0:
                return result
            await asyncio.sleep(min(self._poll_s, remaining))

    async def _observed(
        self,
        txn: Txn,
        predicate: Any,
        parameters: Mapping[str, Any],
        since: datetime,
        within_s: float,
        first_reading: bool,
    ) -> bool | None:
        """The predicate over readings through VerifyRead: each call waits for readings at or after the
        cursor, which then moves past the latest one read, so that a mismatch waits for a newer reading."""
        metrics = sorted(names(predicate, "metric"))
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, within_s)
        cursor = since
        result: bool | None = None
        while True:
            remaining = deadline - loop.time()
            try:
                reading = await self._read_back_service.read(
                    txn.target,
                    metrics,
                    since=cursor,
                    within_s=max(0.0, remaining),
                    transaction=txn.id,
                    traceparent=self._trace(txn),
                )
            except ReadBackUnavailable:
                reading = Reading({})
            if reading.seen:
                result = evaluate(predicate, self._values(txn, parameters, {}, reading.seen))
                if result is True:
                    txn.evidence = sorted({s.id for s in reading.seen.values()})
                    return True
                if first_reading and result is False:
                    return False
            latest = reading.latest
            if loop.time() >= deadline or latest is None:
                return result
            cursor = latest + timedelta(milliseconds=1)

    async def _latest(self, txn: Txn, action: ActAction) -> Mapping[str, Seen]:
        """The latest readings of the metrics the preconditions name; none where the Monitoring System does
        not answer, so that a precondition on them is not known to hold."""
        metrics = sorted(set().union(*(names(c, "metric") for c in action.preconditions)))
        if not metrics:
            return {}
        within_s = action.window_s or self.settings.unresolved_after_s
        try:
            reading = await self._read_back_service.read(
                txn.target,
                metrics,
                since=None,
                within_s=within_s,
                transaction=txn.id,
                traceparent=self._trace(txn),
            )
        except ReadBackUnavailable:
            return {}
        return reading.seen

    def _trace(self, txn: Txn) -> str | None:
        trace = txn.intent.get("envelope", {}).get("traceparent")
        return trace if isinstance(trace, str) else None

    async def _read_back(self, txn: Txn, parameters: Mapping[str, Any]) -> bool | None:
        """A fresh reading of the target against the predicate: True where it meets it, False where it shows
        the command did not apply, None where no reading came within the verification window. Each read-back
        is reported with what it found, as the operator's view of a held target lists them."""
        action = txn.action
        if action is None:
            return None
        found = await self._observe(
            txn, action, parameters, since=self._wall(), within_s=action.window_s, first_reading=True
        )
        shown = {True: "the predicate holds", False: "the command did not apply", None: "no reading"}[found]
        self._event("readBack", "", shown, txn=txn)
        return found

    # Closing and holding

    def _feedback(
        self,
        txn: Txn,
        outcome: Outcome,
        reason: str,
        *,
        final: bool,
        applied: Mapping[str, Any] | None,
        method: str | None,
    ) -> dict[str, Any] | None:
        envelope = txn.intent.get("envelope", {})
        if not isinstance(envelope, Mapping) or not envelope.get("correlation") or not envelope.get("id"):
            return None
        times: dict[str, str] = {"outcome": iso(self._wall())}
        if "firstSubmitted" in txn.record:
            times = {"submitted": iso(_from_ms(txn.record["firstSubmitted"])), **times}
        stamped: dict[str, Any] = {
            "id": txn.id,
            "producer": self._instance,
            "generation": self._generation,
            "correlation": envelope["correlation"],
            "intent": envelope["id"],
            "times": times,
        }
        trace = txn.step_trace or envelope.get("traceparent")
        if isinstance(trace, str):
            stamped["traceparent"] = trace
        document: dict[str, Any] = {
            "envelope": stamped,
            "actionType": txn.intent.get("actionType"),
            "targets": [txn.target],
            "outcome": outcome.value,
            "final": final,
            "reasonCode": reason,
        }
        if applied is not None:
            document["applied"] = dict(applied)
        if method is not None and "firstSubmitted" in txn.record:
            document["verification"] = {"method": method, "evidence": list(txn.evidence)}
        if "firstSubmitted" in txn.record:
            document["attempt"] = {"n": txn.attempt, "max": self.settings.retry.max_attempts}
        return document

    @contextlib.contextmanager
    def _step(self, name: str, txn: Txn) -> Iterator[None]:
        """A span of a step of the transaction, a child of its intent's trace context."""
        intent = self._trace(txn) or new_traceparent()
        attributes = {
            "action_type": _action_type(txn),
            "correlation": _correlation(txn),
            "target": txn.target,
        }
        with self.telemetry.step(name, parent(intent), **attributes) as span:
            txn.step_trace = traceparent_of(span, intent)
            try:
                yield
            except _Close as close:
                span.set_attribute("u6g.outcome", close.outcome.value)
                raise
            except _Hold:
                span.set_attribute("u6g.outcome", Outcome.UNRESOLVED.value)
                raise

    def _measure(self, txn: Txn, close: _Close) -> None:
        """The loop's terms of a closed transaction: a verified one's reconfiguration time, from its intent's
        formation to the controller's acknowledgement of the change verification confirmed; any other outcome
        counted apart, as a cycle without enforcement."""
        action_type = _action_type(txn)
        self.telemetry.record(
            self.telemetry.outcomes, 1, action_type=action_type, outcome=close.outcome.value
        )
        if close.outcome != Outcome.VERIFIED:
            self.telemetry.record(
                self.telemetry.without_enforcement, 1, action_type=action_type, outcome=close.outcome.value
            )
            return
        formed = txn.intent.get("envelope", {}).get("formed")
        acknowledged = txn.record.get("acknowledged")
        if isinstance(formed, str) and acknowledged:
            emitted = datetime.fromisoformat(formed).astimezone(UTC)
            seconds = (_from_ms(acknowledged) - emitted).total_seconds()
            self.telemetry.record(
                self.telemetry.reconfiguration_time, max(0.0, seconds), action_type=action_type
            )

    async def _close(self, txn: Txn, close: _Close) -> None:
        """Records the outcome and its feedback before anything leaves the engine."""
        self._measure(txn, close)
        document = self._feedback(
            txn, close.outcome, close.reason, final=True, applied=close.applied, method=close.method
        )
        await self._put(
            txn,
            step=Step.CLOSING.value,
            outcome=close.outcome.value,
            reason=close.reason,
            detail=close.detail,
            closed=str(_ms(self._wall())),
            applied=json.dumps(dict(close.applied or {}), sort_keys=True),
            feedback=json.dumps(document, sort_keys=True) if document is not None else "",
        )

    async def _finish(self, txn: Txn) -> None:
        """Records the execution as the target's last, publishes the recorded feedback, and releases the
        target with the record."""
        outcome = txn.record.get("outcome", "")
        action = txn.action
        if outcome in APPLIED and action is not None:
            applied = json.loads(txn.record.get("applied", "{}"))
            rolled_back = txn.record.get("reason") == "ACT-ROLLED-BACK"
            direction = 0 if rolled_back else _direction(action.parameters, txn.snapshot(), applied)
            await self._store.cooldown_check(
                action.identity,
                txn.target,
                now_ms=int(txn.record.get("closed", str(_ms(self._wall())))),
                interval_ms=0,
                hold_ms=0,
                direction=direction,
                record=True,
                value=json.dumps(applied, sort_keys=True),
                generation=self._generation,
            )
        await self._emit(txn, txn.record.get("feedback", ""))
        reason, detail = txn.record.get("reason", ""), txn.record.get("detail", "")
        self._event("closed", reason, detail, txn=txn, outcome=txn.record.get("outcome") or None)
        await self._store.txq_release(txn.target, txn.id)

    async def _hold(self, txn: Txn, detail: str) -> None:
        unresolved = Outcome.UNRESOLVED.value
        self.telemetry.record(self.telemetry.outcomes, 1, action_type=_action_type(txn), outcome=unresolved)
        await self._put(txn, step=Step.HELD.value, detail=detail)
        self.held.add(txn.target)
        document = self._feedback(txn, Outcome.UNRESOLVED, "ACT-HELD", final=False, applied=None, method=None)
        await self._emit(txn, json.dumps(document, sort_keys=True) if document is not None else "")
        self._event("held", "ACT-HELD", detail, txn=txn, escalation=self.settings.escalation)

    async def _emit(self, txn: Txn, text: str) -> None:
        if not text:
            self._event("unpublished", "", "the intent carries no correlation for its feedback", txn=txn)
            return
        await self.emit(json.loads(text))

    async def emit(self, document: Mapping[str, Any]) -> bool:
        """Publishes an execution feedback on the outcome bindings once it holds its schema; one that does
        not is counted and kept back."""
        try:
            ExecutionFeedback.model_validate(document)
        except ValidationError as err:
            detail = "; ".join(f"/{'/'.join(map(str, e['loc']))}: {e['msg']}" for e in err.errors()[:5])
            self._faults.record(Fault(FaultKind.POST_CONTRACT, None, detail))
            return False
        await self._publish(document)
        return True

    def _event(
        self,
        situation: str,
        reason: str,
        detail: str = "",
        *,
        txn: Txn | None = None,
        target: str | None = None,
        transaction: str | None = None,
        escalation: str | None = None,
        outcome: str | None = None,
    ) -> None:
        self._report(
            ActuationEvent(
                situation,
                reason,
                detail,
                intent=txn.intent_id if txn is not None else None,
                target=txn.target if txn is not None else target,
                transaction=txn.id if txn is not None else transaction,
                escalation=escalation,
                outcome=outcome,
            )
        )


def _direction(parameters: Sequence[Parameter], before: Mapping[str, Any], after: Mapping[str, Any]) -> int:
    """The direction of an execution along the scale of the action type's first parameter, as the
    Decision Engine reads it for the reversal hold: 1 up, -1 down, 0 where it is not known."""
    if not parameters:
        return 0
    first = parameters[0]
    current = first.position(before.get(first.attribute))
    wanted = first.position(after.get(first.name))
    if current is None or wanted is None:
        return 0
    return (wanted > current) - (wanted < current)


__all__ = [
    "APPLIED",
    "ActuationEvent",
    "Outcome",
    "Step",
    "TransactionEngine",
    "Txn",
    "iso",
    "new_transaction",
]
