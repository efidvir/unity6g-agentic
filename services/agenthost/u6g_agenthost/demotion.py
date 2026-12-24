"""The demotion engine (specification Section 15.5; [FW] 9.4): demotion is automatic on the thresholds the
grant declares, as the admitting AI/ML domain decides them, takes effect at once in the enforced copy and
needs no human step.

The grant's claim demotion is {window, thresholds}: each threshold names a trigger, the count of its events
within the window at which it holds, and the state the copy is lowered to (u6g_agenthost.grant). The engine
counts the runtimes' events as ReportEvent receives them (u6g_agenthost.service), by instance, generation and
trigger, over the window that ends with the latest event; once a threshold holds, the copy is lowered to its
state where that state lies below the copy's, with the trigger's reason code as the cause:

    conformanceFaults   an event of the kind CONFORMANCE_FAULT       DEM-FAULT-RATE
    deadlineOverruns    an event of the kind DEADLINE_OVERRUN        DEM-LATENCY
    unverifiedOutcomes  an event whose reason code is ACT-UNVERIFIED DEM-UNVERIFIED

Of the thresholds that hold together, the lowest state is taken, so that conformance faults beyond the rate
reduce the authority and then suspend the agent as their count grows. A copy that is lowered already, or that
the agent host no longer holds, stays as it is. The copy rises again only by a signed authority record, as a
review decides it (Section 16.4). Divergence from the objectives is the evaluation's, in the AI/ML domain,
which decides its demotion by a record (DEM-DIVERGENCE); the loss of the fabric binding, the copy's stream or
the state store stops decisions in the runtime itself and leaves the copy as it is (DEM-FAIL-CLOSED)."""

import bisect
import logging
from collections.abc import Callable
from datetime import UTC

from opentelemetry import metrics
from opentelemetry.metrics import MeterProvider
from u6g.authority.states import rank
from u6g.authority.v1 import authority_pb2
from u6g.jws import SignatureRefused, claims_of
from u6g.names import InstanceName

from u6g_agenthost.copies import Copies, CopyRefused
from u6g_agenthost.grant import Demotion, demotion_of, demotion_problems
from u6g_agenthost.objects import generation_name
from u6g_agenthost.ports import Cluster

CAUSES = {
    "conformanceFaults": "DEM-FAULT-RATE",
    "deadlineOverruns": "DEM-LATENCY",
    "unverifiedOutcomes": "DEM-UNVERIFIED",
}
"""The reason code each trigger lowers the copy with (Annex C)."""
UNVERIFIED = "ACT-UNVERIFIED"

logger = logging.getLogger(__name__)


def trigger_of(event: authority_pb2.RuntimeEvent) -> str | None:
    """The trigger an event counts for, or None where it counts for none."""
    if event.reason_code == UNVERIFIED:
        return "unverifiedOutcomes"
    if event.kind == authority_pb2.RuntimeEvent.CONFORMANCE_FAULT:
        return "conformanceFaults"
    if event.kind == authority_pb2.RuntimeEvent.DEADLINE_OVERRUN:
        return "deadlineOverruns"
    return None


class DemotionEngine:
    """Counts the runtimes' events against the thresholds each instance's grant declares, and lowers the
    instance's copy at once where one holds."""

    def __init__(
        self,
        copies: Copies,
        cluster: Cluster,
        namespace: str,
        clock: Callable[[], float],
        *,
        meter_provider: MeterProvider | None = None,
    ) -> None:
        """The counter of the demotions goes to the meter provider given, the process's own where none is."""
        self.copies = copies
        self.cluster = cluster
        self.namespace = namespace
        self.clock = clock
        self._demotions = metrics.get_meter("u6g.agenthost", meter_provider=meter_provider).create_counter(
            "u6g_demotions_total", description="The copies the demotion engine lowered, by trigger and state"
        )
        self._declared: dict[tuple[str, int], Demotion] = {}
        self._times: dict[tuple[str, int, str], list[float]] = {}

    async def event(self, event: authority_pb2.RuntimeEvent) -> int | None:
        """Counts one event of the instance's generation; the copy's version where the event lowered it, None
        where it lowered nothing."""
        trigger = trigger_of(event)
        if trigger is None:
            return None
        demotion = await self._demotion(event.instance, event.generation)
        if demotion is None:
            return None
        at = event.at.ToDatetime(tzinfo=UTC).timestamp() if event.HasField("at") else self.clock()
        times = self._times.setdefault((event.instance, event.generation, trigger), [])
        bisect.insort(times, at)
        del times[: bisect.bisect_left(times, times[-1] - demotion.window)]
        holding = [t for t in demotion.thresholds if t.trigger == trigger and len(times) >= t.count]
        if not holding:
            return None
        state = min((t.state for t in holding), key=rank)
        try:
            copy = await self.copies.copy(event.instance, event.generation)
            if rank(state) >= rank(copy["spec"]["state"]):
                return None
            version = await self.copies.lower(event.instance, event.generation, state, CAUSES[trigger])
        except CopyRefused as refused:  # gone, or lowered meanwhile by another writer
            logger.info("the demotion of %s to %s left: %s", event.instance, state, refused)
            return None
        self._demotions.add(
            1,
            {
                "u6g.instance": event.instance,
                "u6g.domain": InstanceName.parse(event.instance).domain,
                "u6g.generation": event.generation,
                "trigger": trigger,
                "state": state,
            },
        )
        logger.warning(
            "%s lowered to %s: %d %s within %g s (%s)",
            event.instance,
            state,
            len(times),
            trigger,
            demotion.window,
            CAUSES[trigger],
        )
        return version

    async def _demotion(self, instance: str, generation: int) -> Demotion | None:
        """The thresholds the grant of the instance's generation declares; None where the agent host holds no
        such generation, its grant verified at realization."""
        known = self._declared.get((instance, generation))
        if known is not None:
            return known
        try:
            name = InstanceName.parse(instance)
        except ValueError:
            return None
        found = await self.cluster.get("AgentInstance", self.namespace, generation_name(name, generation))
        if found is None:
            return None
        try:
            claim = claims_of(str(found["spec"]["grant"]["signature"])).get("demotion")
        except SignatureRefused:
            return None
        if not isinstance(claim, dict) or demotion_problems(claim):
            return None
        demotion = demotion_of(claim)
        self._declared[(instance, generation)] = demotion
        return demotion
