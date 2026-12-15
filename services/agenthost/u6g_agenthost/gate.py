"""The activation gate (specification Sections 15.4, 19.2 step 7 and 19.4; [FW] 9.3): the gate proves on the
platform's own evidence that the agent can do what it claims, and enables decisions last.

The gate runner runs the nine checks in order, each within its deadline, and stops at the first that fails:

    liveObservation  the Monitoring System                          GATE-LIVE-OBSERVATION
    model            each capability's runtime                      GATE-MODEL
    authority        the agent host itself                          GATE-AUTHORITY
    controller       the Actuator                                   GATE-CONTROLLER
    verification     the Actuator                                   GATE-VERIFICATION
    rollback         the Actuator                                   GATE-ROLLBACK
    conflict         the Decision Engine                            GATE-CONFLICT
    feedback         the Actuator, then the Decision Engine         GATE-FEEDBACK
    dryRun           the Monitoring System, then the Decision Engine GATE-DRY-RUN

A runtime's check is a call on its flow port, FlowService.GateCheck, as the owner approved on 2026-12-08: the
runtime runs one check within the deadline the request gives and answers passed or failed, with its evidence
and, where it failed, the check's reason code; a runtime that gives no answer in time, or cannot be reached,
fails the check with its code. The Actuator stays inhibited while the copy is admittedNotActive, and the
correlated dry run begins at the Monitoring System under the gate's trace, whose identity names the gate's run
and its evidence, trc-<32 hex>. The two checks whose messages travel the loop end at the Decision Engine: the
Actuator sends the feedback route's synthetic outcome and the Decision Engine confirms it came, and the
Monitoring System starts the dry run's cycle and the Decision Engine confirms its outcome came back. The
authority check is the agent host's own: the copy admitted but not active, its control scope the grant's with
no held parameter inside, and a ceiling at which the agent may act.

A gate whose checks all pass takes the outcome its ceiling bounds ([FW] 9.3.2): full at the closed loop with
full authority, restricted at reduced authority, advisory, or observationOnly at monitoring only; a failed
gate leaves the agent admitted but not active, with nothing partly enabled, and the gate runs again when the
cause changes. The outcome is recorded in the AgentInstance's status (gate: outcome, at, evidence,
failedCheck) and published as ActivationGateResult on the agent's topic; the admitting AI/ML domain's registry
then decides the first authority state by a signed record (AuthorityRecord, u6g_agenthost.lifecycle). A
generation that ended while its gate ran, terminated, replaced or out of Gating, takes no result: the result
is left unrecorded and unpublished, and logged, so that nothing of the gate follows the generation's end on
the agent's topic."""

import logging
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import grpc
import grpc.aio
from google.protobuf import json_format
from opentelemetry import metrics
from opentelemetry.metrics import MeterProvider
from u6g.binding.v1 import binding_pb2, binding_pb2_grpc
from u6g.generated.agenthost.agenthost_config_schema import AgentHostTls
from u6g.jws import SignatureRefused, claims_of
from u6g.names import InstanceName

from u6g_agenthost import tls
from u6g_agenthost.copies import Copies, CopyRefused
from u6g_agenthost.objects import CAPABILITY, GENERATION, INSTANCE
from u6g_agenthost.ports import Cluster, Reports, Runtimes

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Check:
    """A check of the gate: the capabilities whose runtimes run it, none where the agent host runs it, and
    the reason code of its failure."""

    name: str
    capabilities: tuple[str, ...]
    code: str


CHECKS = (
    Check("liveObservation", ("ms",), "GATE-LIVE-OBSERVATION"),
    Check("model", ("ms", "ae", "de", "act"), "GATE-MODEL"),
    Check("authority", (), "GATE-AUTHORITY"),
    Check("controller", ("act",), "GATE-CONTROLLER"),
    Check("verification", ("act",), "GATE-VERIFICATION"),
    Check("rollback", ("act",), "GATE-ROLLBACK"),
    Check("conflict", ("de",), "GATE-CONFLICT"),
    Check("feedback", ("act", "de"), "GATE-FEEDBACK"),
    Check("dryRun", ("ms", "de"), "GATE-DRY-RUN"),
)
"""The nine checks of Section 15.4, in their order."""
OUTCOMES = {
    "closedLoopFull": "full",
    "closedLoopReduced": "restricted",
    "advisory": "advisory",
    "monitoringOnly": "observationOnly",
}
"""The outcome of a gate whose checks all pass, as the ceiling bounds it, by the ceiling ([FW] 9.3.2)."""
STATES = {outcome: state for state, outcome in OUTCOMES.items()} | {"failed": "admittedNotActive"}
"""The authority state each outcome sets."""


class GateRefused(Exception):
    """A gate the agent host does not run: every reason found."""

    def __init__(self, reasons: list[str]) -> None:
        super().__init__("; ".join(reasons))
        self.reasons = reasons


STAMP = "%Y-%m-%dT%H:%M:%SZ"
"""The times of the gate's result, in UTC to the second, as the copy stamps its changes."""


def _stamp(moment: float) -> str:
    return datetime.fromtimestamp(moment, UTC).strftime(STAMP)


class GateRunner:
    """Runs the activation gate of an instance the agent host realized, against its runtimes."""

    def __init__(
        self,
        cluster: Cluster,
        namespace: str,
        copies: Copies,
        runtimes: Runtimes,
        reports: Reports,
        clock: Callable[[], float],
        deadline: float,
        *,
        meter_provider: MeterProvider | None = None,
    ) -> None:
        """The counters of the gates go to the meter provider given, the process's own where none is."""
        self.cluster = cluster
        self.namespace = namespace
        self.copies = copies
        self.runtimes = runtimes
        self.reports = reports
        self.clock = clock
        self.deadline = deadline
        meter = metrics.get_meter("u6g.agenthost", meter_provider=meter_provider)
        self._results = meter.create_counter(
            "u6g_gate_results_total", description="The gates whose result the agent host recorded, by outcome"
        )
        self._failures = meter.create_counter(
            "u6g_gate_failures_total", description="The gates that failed, by the check that failed"
        )

    async def run(self, instance: InstanceName, generation: int) -> dict[str, Any]:
        """Runs the nine checks of a generation that is Gating, records the outcome in its AgentInstance and
        publishes it; the result, as ActivationGateResult carries it. GateRefused where the generation is not
        one the gate runs on."""
        current = await self.cluster.get("AgentInstance", self.namespace, instance.resource_name)
        if current is None:
            raise GateRefused([f"the agent host holds no instance {instance}"])
        held, phase = int(current["spec"]["generation"]), (current.get("status") or {}).get("phase")
        if held != generation:
            raise GateRefused([f"{instance} holds generation {held}, and no generation {generation}"])
        if phase != "Gating":
            raise GateRefused([f"generation {generation} of {instance} is {phase}; the gate runs on Gating"])
        try:
            copy = await self.copies.copy(str(instance), generation)
        except CopyRefused as err:
            raise GateRefused(err.reasons) from err
        capabilities = await self._capabilities(instance, generation)
        run = uuid.uuid4().hex
        gate, traceparent = f"trc-{run}", f"00-{run}-{uuid.uuid4().hex[:16]}-01"
        checks: list[dict[str, Any]] = []
        failed: Check | None = None
        for check in CHECKS:
            ran: list[dict[str, Any]] = []
            if not check.capabilities:
                ran.append(self._authority(check, copy, current))
            for capability in (c for c in check.capabilities if c in capabilities):
                ran.append(await self._ask(instance, generation, capability, check, gate, traceparent))
                if not ran[-1]["passed"]:
                    break
            checks += ran
            if any(not found["passed"] for found in ran):
                failed = check
                break
        outcome = "failed" if failed is not None else OUTCOMES[copy["spec"]["ceiling"]]
        at = _stamp(self.clock())
        result: dict[str, Any] = {
            "gate": gate,
            "checks": checks,
            "outcome": outcome,
            "state": STATES[outcome],
        }
        recorded: dict[str, Any] = {"outcome": outcome, "at": at, "evidence": gate}
        if failed is not None:
            result["failedCheck"] = recorded["failedCheck"] = failed.name
        result["at"] = at
        ended = await self._ended(instance, generation)
        if ended is not None:
            logger.info("the gate %s of generation %d of %s is left: %s", gate, generation, instance, ended)
            return result
        await self.cluster.status("AgentInstance", self.namespace, instance.resource_name, {"gate": recorded})
        await self.reports.gate_result(str(instance), generation, result)
        counted: dict[str, str | int] = {
            "u6g.instance": str(instance),
            "u6g.domain": instance.domain,
            "u6g.generation": generation,
        }
        self._results.add(1, {**counted, "outcome": outcome})
        if failed is not None:
            self._failures.add(1, {**counted, "check": failed.name})
        return result

    async def _ended(self, instance: InstanceName, generation: int) -> str | None:
        """Why the generation takes its gate's result no more: gone, replaced or out of Gating; None where it
        takes it."""
        current = await self.cluster.get("AgentInstance", self.namespace, instance.resource_name)
        if current is None:
            return f"the agent host holds no instance {instance} any more"
        held, phase = int(current["spec"]["generation"]), (current.get("status") or {}).get("phase")
        if held != generation:
            return f"{instance} holds generation {held} now"
        if phase != "Gating":
            return f"generation {generation} of {instance} is {phase} now"
        return None

    async def _capabilities(self, instance: InstanceName, generation: int) -> set[str]:
        found = await self.cluster.labelled({INSTANCE: instance.resource_name, GENERATION: str(generation)})
        return {o["metadata"]["labels"][CAPABILITY] for o in found if o["kind"] == "Capability"}

    async def _ask(
        self,
        instance: InstanceName,
        generation: int,
        capability: str,
        check: Check,
        gate: str,
        traceparent: str,
    ) -> dict[str, Any]:
        """One runtime's check, within the deadline: its answer, or a failure with the check's code where it
        gives none or cannot be reached."""
        request = binding_pb2.GateCheckRequest(
            instance=str(instance),
            generation=generation,
            check=check.name,
            gate=gate,
            traceparent=traceparent,
        )
        request.deadline.FromNanoseconds(round(self.deadline * 1e9))
        try:
            answer = await self.runtimes.gate_check(instance, capability, request, self.deadline)
        except (TimeoutError, ConnectionError) as err:
            return {
                "check": check.name,
                "capability": capability,
                "passed": False,
                "reasonCode": check.code,
                "evidence": {"problem": str(err)},
                "at": _stamp(self.clock()),
            }
        found: dict[str, Any] = {"check": check.name, "capability": capability, "passed": answer.passed}
        if not answer.passed:
            found["reasonCode"] = answer.reason_code if answer.reason_code.startswith("GATE-") else check.code
        if answer.HasField("evidence"):
            found["evidence"] = json_format.MessageToDict(answer.evidence)
        found["at"] = (
            answer.at.ToDatetime(tzinfo=UTC).strftime(STAMP)
            if answer.HasField("at")
            else _stamp(self.clock())
        )
        return found

    def _authority(self, check: Check, copy: Mapping[str, Any], current: Mapping[str, Any]) -> dict[str, Any]:
        """The actuation authority, the agent host's own check: the copy admitted but not active, its control
        scope the grant's with no held parameter inside, and a ceiling at which the agent may act."""
        spec, problems = copy["spec"], []
        if spec["state"] != "admittedNotActive":
            problems.append(f"the copy is {spec['state']}; the gate runs on a copy admitted but not active")
        if spec["ceiling"] not in OUTCOMES:
            problems.append(f"the ceiling {spec['ceiling']} lets the agent take no decision")
        scope = spec.get("controlScope") or {}
        try:
            granted = claims_of(str(current["spec"]["grant"]["signature"])).get("controlScope")
        except SignatureRefused:
            granted = None
        if scope.get("objects") != granted:
            problems.append("the copy's control scope is not the one the grant gives")
        if scope.get("held"):
            problems.append(f"the control scope holds what holds withdrew: {', '.join(scope['held'])}")
        found: dict[str, Any] = {
            "check": check.name,
            "passed": not problems,
            "evidence": {"ceiling": spec["ceiling"], "copyVersion": spec["version"]},
            "at": _stamp(self.clock()),
        }
        if problems:
            found["reasonCode"] = check.code
            found["evidence"]["problems"] = problems
        return found


def service_address(namespace: str, port: int) -> Callable[[InstanceName, str], str]:
    """The address of a runtime's flow port as the realization names its Service,
    <resource name>-<capability>.<namespace>.svc:<port> (Annex B.3)."""

    def address(instance: InstanceName, capability: str) -> str:
        return f"{instance.resource_name}-{capability}.{namespace}.svc:{port}"

    return address


def flow_channel(target: str, files: AgentHostTls | None) -> grpc.aio.Channel:
    """A channel to a runtime's flow port: over mutual TLS with the agent host's files where given, read now
    so that renewed ones serve; ConnectionError where they cannot be read."""
    if files is None:
        return grpc.aio.insecure_channel(target)
    try:
        certificate, key, ca = tls.read(files)
    except tls.TlsRefused as err:
        raise ConnectionError(f"the agent host's TLS files: {err}") from err
    return grpc.aio.secure_channel(target, grpc.ssl_channel_credentials(ca, key, certificate))


class FlowRuntimes:
    """The runtimes' flow ports over gRPC, at the address each capability's Service gives it, over mutual TLS
    with the agent host's files where given, read at each call so that renewed ones serve."""

    def __init__(self, address: Callable[[InstanceName, str], str], files: AgentHostTls | None) -> None:
        self.address = address
        self.files = files

    async def gate_check(
        self, instance: InstanceName, capability: str, request: binding_pb2.GateCheckRequest, within: float
    ) -> binding_pb2.GateCheckResponse:
        channel = flow_channel(self.address(instance, capability), self.files)
        async with channel:
            stub = binding_pb2_grpc.FlowServiceStub(channel)
            try:
                answer: binding_pb2.GateCheckResponse = await stub.GateCheck(request, timeout=within)
            except grpc.aio.AioRpcError as err:
                problem = f"the {capability} runtime of {instance}: {err.code().name} {err.details()}"
                if err.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                    raise TimeoutError(problem) from err
                raise ConnectionError(problem) from err
        return answer
