"""The Actuator's checks of the activation gate (specification Section 15.4), run while the Actuator is
inhibited: the copy of a gated agent is admittedNotActive, so its last-mile check refuses every intent.

- model: the build Describe reports against the descriptor's pins (GATE-MODEL).
- controller: version() within the range the descriptor accepts, and probe() reaching the controller
  (GATE-CONTROLLER).
- verification: one read-back per verifiable action type, on the first object of its class in the control
  scope: a reading of every metric its predicate names through the Monitoring System's VerifyRead, or, for a
  verification by controller query, a state that reflects the device and holds every name the predicate
  reads (GATE-VERIFICATION). An action type declared unverifiable needs none.
- rollback: for each action type that declares a rollback, the state it would restore read: a query of the
  first object of its class that holds the value of every parameter the action type sets, the values a
  rollback restores from its snapshot (GATE-ROLLBACK). The adapter offers no submission without effect, so
  the route probe() reports is recorded with the evidence and not exercised.
- feedback: a synthetic outcome in the gate's trace, rejected with nothing applied and ACT-GATE, published
  on every outcome binding and on the domain's outcome stream, each taking it (GATE-FEEDBACK); the Decision
  Engine then confirms it came. Its identities name the gate's run: txn-gate-, cor-gate- and int-gate-<32
  hex>.

Each call to the controller or the Monitoring System is bounded by what remains of the check's time."""

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from typing import Any, TypeVar

from pydantic import ValidationError

from u6g.act.adapter import BindingFault, SouthboundAdapter
from u6g.act.readback import ReadBack, ReadBackUnavailable
from u6g.act.settings import ActAction, ActSettings, names
from u6g.authority import AuthorityView
from u6g.contracts import ExecutionFeedback
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.names import CATALOG_SCHEME
from u6g.runtime.actions import scope_of
from u6g.runtime.faults import FaultLog
from u6g.runtime.gate import GATE_OUTCOME, Ask, Check, Found, model_check
from u6g.runtime.logic import Logic
from u6g.runtime.pipeline import AuthoritySource, Bindings
from u6g.stream import OutcomeSink, StreamUnavailable

T = TypeVar("T")


class _Late(Exception):
    """A call that gave no answer within what remained of the check's time."""


def _view(authority: Any) -> AuthorityView:
    if isinstance(authority, AuthorityView):
        return authority
    return AuthorityView(snapshot=None, unknown="no copy of the authority")


class ActuatorChecks:
    """The checks of the activation gate an Actuator runs, over its adapter, its reads and its copy."""

    def __init__(
        self,
        settings: ActSettings,
        config: RuntimeConfig,
        *,
        adapter: SouthboundAdapter,
        read_back: ReadBack,
        authority: AuthoritySource,
        logic: Logic,
        faults: FaultLog,
        bindings: Bindings,
        outcomes: OutcomeSink | None,
        wall: Callable[[], datetime],
    ) -> None:
        self.settings = settings
        self._config = config
        self._adapter = adapter
        self._read_back = read_back
        self._authority = authority
        self._logic = logic
        self._faults = faults
        self._bindings = bindings
        self._outcomes = outcomes
        self._wall = wall

    def checks(self) -> dict[str, Check]:
        return {
            "model": self.model,
            "controller": self.controller,
            "verification": self.verification,
            "rollback": self.rollback,
            "feedback": self.feedback,
        }

    @staticmethod
    async def _within(call: Awaitable[T], until: float, what: str) -> T:
        remaining = until - asyncio.get_running_loop().time()
        try:
            async with asyncio.timeout(max(0.0, remaining)):
                return await call
        except TimeoutError as err:
            raise _Late(f"{what} gave no answer in time") from err

    @staticmethod
    def _until(ask: Ask) -> float:
        return asyncio.get_running_loop().time() + max(0.0, ask.within_s)

    def _target(self, action: ActAction) -> str | None:
        """The first object of the action type's class in the control scope of the copy."""
        targets = sorted(scope_of(_view(self._authority.snapshot()), action.object_class))
        return targets[0] if targets else None

    async def model(self, ask: Ask) -> Found:
        return await model_check(self._logic, self._config, ask, self._faults)

    async def controller(self, ask: Ask) -> Found:
        """version() within the range the descriptor accepts, and probe() reaching the controller."""
        until = self._until(ask)
        evidence: dict[str, Any] = {"binding": self.settings.binding, "versions": str(self.settings.versions)}
        problems: list[str] = []
        try:
            version = await self._within(self._adapter.version(), until, "version()")
        except (BindingFault, _Late) as err:
            problems.append(f"version(): {err}")
        else:
            evidence["version"] = version.version
            if not self.settings.versions.accepts(version.version):
                problems.append(
                    f"the controller reports version {version.version}, the descriptor accepts "
                    f"{self.settings.versions}"
                )
        try:
            probe = await self._within(self._adapter.probe(), until, "probe()")
        except (BindingFault, _Late) as err:
            problems.append(f"probe(): {err}")
        else:
            evidence.update(reachable=probe.reachable, rollbackRoute=probe.rollback_route)
            if probe.detail:
                evidence["probe"] = probe.detail
            if not probe.reachable:
                problems.append(f"probe() does not reach the controller: {probe.detail or 'no detail'}")
        if problems:
            evidence["problems"] = problems
        return Found(not problems, evidence)

    async def verification(self, ask: Ask) -> Found:
        """One read-back per verifiable action type, on the first object of its class in the control scope."""
        until = self._until(ask)
        actions: list[dict[str, Any]] = []
        problems: list[str] = []
        for ref, action in sorted(self.settings.actions.items()):
            entry: dict[str, Any] = {"actionType": ref, "method": action.method}
            actions.append(entry)
            if action.unverifiable or action.predicate is None:
                continue
            target = self._target(action)
            if target is None:
                problems.append(f"{ref}: the control scope holds no object of {action.object_class}")
                continue
            entry["target"] = target
            try:
                if action.method == "msObservation":
                    missing = await self._observed(action, target, ask, until, entry)
                else:
                    missing = await self._queried(action, target, until, entry)
            except (BindingFault, ReadBackUnavailable, _Late) as err:
                problems.append(f"{ref}: no read-back of {target}: {err}")
                continue
            if missing:
                problems.append(f"{ref}: the read-back of {target} holds no {', '.join(missing)}")
        evidence: dict[str, Any] = {"actions": actions}
        if problems:
            evidence["problems"] = problems
        return Found(not problems, evidence)

    async def _observed(
        self, action: ActAction, target: str, ask: Ask, until: float, entry: dict[str, Any]
    ) -> list[str]:
        """The metrics the predicate names, read through VerifyRead as evidence of the gate's run; the names
        without a reading."""
        if action.predicate is None:
            return []
        metrics = sorted(names(action.predicate, "metric"))
        if not metrics:
            return ["metric the predicate names"]
        remaining = max(0.0, until - asyncio.get_running_loop().time())
        reading = await self._within(
            self._read_back.read(
                target,
                metrics,
                since=None,
                within_s=min(action.window_s, remaining),
                transaction=ask.gate,
                traceparent=ask.traceparent,
            ),
            until,
            "VerifyRead",
        )
        entry["read"] = {
            name: {"observation": seen.id, "event": seen.event.astimezone(UTC).isoformat()}
            for name, seen in sorted(reading.seen.items())
        }
        return [m for m in metrics if m not in reading.seen]

    async def _queried(
        self, action: ActAction, target: str, until: float, entry: dict[str, Any]
    ) -> list[str]:
        """The names the predicate reads, from a query of a controller whose state reflects the device; the
        names the state lacks."""
        if action.predicate is None:
            return []
        wanted = sorted(names(action.predicate, "metric") | names(action.predicate, "attribute"))
        answer = await self._within(self._adapter.query([target]), until, "query()")
        entry["reflectsDevice"] = answer.reflects_device
        state = answer.states.get(target)
        attributes: Mapping[str, Any] = state.attributes if state is not None else {}
        entry["read"] = {name: attributes[name] for name in wanted if name in attributes}
        missing = [name for name in wanted if name not in attributes]
        if not answer.reflects_device:
            missing.insert(0, "state that reflects the device")
        return missing

    async def rollback(self, ask: Ask) -> Found:
        """For each action type that declares a rollback, the state it would restore read."""
        until = self._until(ask)
        evidence: dict[str, Any] = {}
        problems: list[str] = []
        declaring = [(ref, a) for ref, a in sorted(self.settings.actions.items()) if a.rollback]
        if declaring:
            try:
                probe = await self._within(self._adapter.probe(), until, "probe()")
            except (BindingFault, _Late) as err:
                problems.append(f"probe(): {err}")
            else:
                evidence["route"] = probe.rollback_route
        actions: list[dict[str, Any]] = []
        for ref, action in declaring:
            entry: dict[str, Any] = {"actionType": ref}
            actions.append(entry)
            target = self._target(action)
            if target is None:
                problems.append(f"{ref}: the control scope holds no object of {action.object_class}")
                continue
            entry["target"] = target
            try:
                answer = await self._within(self._adapter.query([target]), until, "query()")
            except (BindingFault, _Late) as err:
                problems.append(f"{ref}: no state of {target} to restore: {err}")
                continue
            state = answer.states.get(target)
            attributes: Mapping[str, Any] = state.attributes if state is not None else {}
            held = [p.attribute for p in action.parameters if p.attribute in attributes]
            entry["restores"] = {name: attributes[name] for name in held}
            missing = [p.attribute for p in action.parameters if p.attribute not in attributes]
            if missing:
                problems.append(f"{ref}: the state of {target} holds no {', '.join(missing)} to restore")
        evidence["actions"] = actions
        if problems:
            evidence["problems"] = problems
        return Found(not problems, evidence)

    async def feedback(self, ask: Ask) -> Found:
        """A synthetic outcome in the gate's trace on every outcome binding and on the outcome stream."""
        until = self._until(ask)
        run = ask.gate.removeprefix("trc-")
        ref, action = sorted(self.settings.actions.items())[0]
        target = self._target(action)
        if target is None:
            return Found(False, {"problem": f"the control scope holds no object of {action.object_class}"})
        outcome_id = f"txn-gate-{run}"
        at = self._wall().astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        document: dict[str, Any] = {
            "envelope": {
                "id": outcome_id,
                "producer": str(self._config.instance),
                "generation": int(self._config.generation),
                "correlation": f"cor-gate-{run}",
                "intent": f"int-gate-{run}",
                "traceparent": ask.traceparent,
                "times": {"outcome": at},
            },
            "actionType": CATALOG_SCHEME + ref,
            "targets": [target],
            "outcome": "rejected",
            "final": True,
            "reasonCode": GATE_OUTCOME,
        }
        try:
            ExecutionFeedback.model_validate(document)
        except ValidationError as err:
            return Found(False, {"problem": f"the synthetic outcome fails its schema: {err.errors()[:3]}"})
        evidence: dict[str, Any] = {"outcome": outcome_id, "bindings": [], "stream": None}
        problems: list[str] = []
        for binding in self.settings.outcome_bindings:
            try:
                await self._within(self._bindings.publish(binding, document), until, f"the binding {binding}")
            except Exception as err:  # a binding that does not take the outcome fails the route
                problems.append(f"{binding}: {err}")
            else:
                evidence["bindings"].append(binding)
        if self._outcomes is None:
            problems.append("no outcome stream: the Actuator publishes on its domain's outcome stream")
        else:
            try:
                await self._within(self._outcomes.publish(document), until, "the outcome stream")
            except (StreamUnavailable, _Late) as err:
                problems.append(f"{self._outcomes.topic}: {err}")
            else:
                evidence["stream"] = self._outcomes.topic
        if problems:
            evidence["problems"] = problems
        return Found(not problems, evidence)


__all__ = ["ActuatorChecks"]
