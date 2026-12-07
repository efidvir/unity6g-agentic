"""The runtime harness (specification Section 24.9): an agent's logic under the real runtime, on recorded
inputs.

Each capability of the agent runs as in a deployment: the Monitoring System's runtime with its windows,
quality and VerifyRead; the Analytics Engine, the Decision Engine and the Actuator in the capability pipeline
with their gates, their state in a real state store, the Decision Engine's intents mediated by the reference
mediator and the Actuator checking the endpoint's tokens at the last mile. What stands in for the deployment:

- the replay's sources and feature values for the source adapters and the feature gateway;
- the twin for the controller, and for the sources' view of what was executed where it closes the loop;
- one queue per consumer for the stream layer, delivering each binding's documents in order;
- the enforced copy of the authority and the fabric registration, built from the descriptor;
- the logic in process, with its deadline held on the event loop's clock and on the processor's;
- virtual time on the event loop (clock.py), so that a replay runs at the speed of the processor.

The report lists what each capability emitted, refused, suppressed and failed, with why."""

import asyncio
import time as real_time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from u6g.act import ActuationEvent, ActuatorRuntime, ReadBackUnavailable, Reading, Seen
from u6g.act import check_settings as act_settings
from u6g.act.readback import seen_of
from u6g.ae import AnalyticsEvent, AnalyticsRuntime
from u6g.contracts import Observation
from u6g.de import DecisionEvent, DecisionRuntime, KnownState
from u6g.ms import MonitoringEvent, MonitoringRuntime
from u6g.ms.settings import check_settings as ms_settings
from u6g.ms.windows import window_start
from u6g.runtime import CapabilityPipeline, Cycle, FaultLog, Inbound
from u6g.runtime.faults import Fault
from u6g.sdk import Build, InProcessLogic
from u6g.state import StateStore
from u6g.telemetry import Telemetry

from u6g_cli.harness.agent import Agent
from u6g_cli.harness.clock import VirtualTime, run_virtual
from u6g_cli.harness.platform import LocalFabric, StaticAuthority
from u6g_cli.harness.replay import Features, Line, Replay, ReplaySource
from u6g_cli.harness.report import Entry, Report, describe
from u6g_cli.harness.store import local_server, open_store, run_prefix
from u6g_cli.harness.twin import ClosedLoop, RecordingController, lowest_version

Wrap = Callable[[str, Any], Any]
"""Wraps the logic of a capability: what the hostile cases of local conformance use."""
Tamper = Callable[[str, str, Mapping[str, Any]], Sequence[Mapping[str, Any]]]
"""Given the producer, the binding and a document, the documents the stream layer delivers instead."""


@dataclass
class Options:
    state: str | None = None
    """The address of the state store; None starts a local server for the run."""
    settle_s: float | None = None
    """How long the run continues after the last line of the replay; None: the longest window and 5 s."""
    until: datetime | None = None
    """The end of the run on its clock; without it, the end the settle time gives."""
    wrap: Wrap | None = None
    tamper: Tamper | None = None
    stop: Callable[[Report], bool] | None = None
    """Ends the run early once it holds, looked at every second of the run's clock."""
    poll_s: float = 1.0
    tracer_provider: Any = None
    """The OpenTelemetry tracer provider the runtimes record their spans with; None: the process's."""
    meter_provider: Any = None
    """The OpenTelemetry meter provider the runtimes record their metrics with; None: the process's."""


@dataclass
class Run:
    """A finished run: its report, and what the tests and the conformance checks look at."""

    report: Report
    twin: Any
    faults: dict[str, FaultLog]
    logic: dict[str, InProcessLogic]
    overhead: dict[str, float | None] = field(default_factory=dict)
    seconds: float = 0.0
    """How long the run took on the processor's clock."""


class _Faults(FaultLog):
    def __init__(self, capability: str, report: Report, wall: Callable[[], datetime]) -> None:
        super().__init__()
        self._capability = capability
        self._entry = report
        self._wall = wall

    def record(self, fault: Fault) -> Fault:
        super().record(fault)
        kind = "failed" if fault.kind.value in ("deadlineOverrun", "logicError") else "fault"
        self._entry.add(Entry(self._wall(), self._capability, kind, fault.kind.value, fault.detail))
        return fault


def _event_entry(capability: str, event: Any, at: datetime) -> Entry:
    if isinstance(event, AnalyticsEvent):
        kind = "refused" if event.response == "noInsight" else "event"
        return Entry(at, capability, kind, event.reason_code, f"{event.response}: {event.detail}".strip(": "))
    if isinstance(event, DecisionEvent):
        kind = {"suppressed": "suppressed", "noAction": "refused", "dropped": "refused"}.get(
            event.response, "event"
        )
        intent = f" [{event.intent}]" if event.intent else ""
        return Entry(at, capability, kind, event.reason_code, f"{event.response}: {event.detail}{intent}")
    if isinstance(event, ActuationEvent):
        kind = "refused" if event.situation == "refused" else "event"
        where = " ".join(x for x in (event.target, event.transaction) if x)
        text = f"{event.situation} {where}: {event.detail}".replace(" :", ":")
        return Entry(at, capability, kind, event.reason_code, text.strip(": "))
    if isinstance(event, MonitoringEvent):
        kind = "refused" if event.situation == "halted" else "event"
        where = " ".join(x for x in (event.source, event.metric, event.object) if x)
        return Entry(at, capability, kind, event.reason_code, f"{event.situation} {where}: {event.detail}")
    return Entry(at, capability, "event", "", repr(event))


class _Consumer:
    def __init__(self, capability: str, pipeline: CapabilityPipeline, router: "_Router") -> None:
        self.capability = capability
        self.pipeline = pipeline
        self.queue: asyncio.Queue[tuple[str, Mapping[str, Any]]] = asyncio.Queue()
        self._router = router
        self.task: asyncio.Task[None] | None = None

    async def work(self) -> None:
        while True:
            binding, document = await self.queue.get()
            try:
                cycle = await self.pipeline.on_input(Inbound(binding, document))
                self._router.cycles.setdefault(self.capability, []).append(cycle)
            finally:
                self.queue.task_done()


class _Outlet:
    """The bindings of one producer: what it publishes, recorded and delivered."""

    def __init__(self, router: "_Router", capability: str, flows: Mapping[str, str]) -> None:
        self._router = router
        self._capability = capability
        self._flows = dict(flows)

    async def publish(self, binding: str, document: Mapping[str, Any]) -> None:
        await self._router.publish(self._capability, binding, self._flows.get(binding, ""), document)


class _Router:
    """The stream layer of the run: each binding's documents to its consumers, in order, one queue each."""

    def __init__(self, report: Report, wall: Callable[[], datetime], tamper: Tamper | None) -> None:
        self._report = report
        self._wall = wall
        self._tamper = tamper
        self._consumers: dict[str, list[_Consumer]] = {}
        self.cycles: dict[str, list[Cycle]] = {}
        self.latest: dict[tuple[str, str], Any] = {}
        """The latest value of each object and metric name the observations carried."""

    def consume(self, binding: str, consumer: _Consumer) -> None:
        self._consumers.setdefault(binding, []).append(consumer)

    def outlet(self, capability: str, flows: Mapping[str, str]) -> _Outlet:
        return _Outlet(self, capability, flows)

    async def publish(self, producer: str, binding: str, flow: str, document: Mapping[str, Any]) -> None:
        self._report.add(
            Entry(self._wall(), producer, "emitted", flow, describe(flow, document), flow, dict(document))
        )
        if flow == "observation" and "value" in document:
            name = str(document["metric"]).rsplit("/", 1)[-1].split("@", 1)[0]
            self.latest[(str(document["object"]), name)] = document["value"]
        delivered = [document] if self._tamper is None else self._tamper(producer, binding, document)
        for consumer in self._consumers.get(binding, []):
            for item in delivered:
                consumer.queue.put_nowait((binding, item))

    def consumers(self) -> list[_Consumer]:
        return [c for listed in self._consumers.values() for c in listed]

    async def settle(self) -> None:
        for consumer in {id(c): c for c in self.consumers()}.values():
            await consumer.queue.join()


class _States:
    """The known state of the controlled objects, as the context broker would hold it: the controller's state
    of each control parameter and the latest value of each observed metric."""

    def __init__(self, twin: Any, router: _Router, wall: Callable[[], datetime]) -> None:
        self._twin = twin
        self._router = router
        self._wall = wall

    async def read(self, objects: Sequence[str]) -> Mapping[str, KnownState]:
        attributes: dict[str, dict[str, Any]] = {o: {} for o in objects}
        for (target, name), value in self._router.latest.items():
            if target in attributes:
                attributes[target][name] = value
        if self._twin is not None:
            queried = await self._twin.query(list(objects))
            for target, state in queried.states.items():
                attributes.setdefault(target, {}).update(dict(state.attributes))
        return {o: KnownState(a, self._wall()) for o, a in attributes.items() if a}


class _LocalReadBack:
    """VerifyRead on the agent's own Monitoring System, in process."""

    def __init__(self, runtime: MonitoringRuntime) -> None:
        self._runtime = runtime

    async def read(
        self,
        target: str,
        metrics: Sequence[str],
        *,
        since: datetime | None,
        within_s: float,
        transaction: str,
        traceparent: str | None = None,
    ) -> Reading:
        try:
            documents, missing = await self._runtime.verify_read(
                target, list(metrics), since=since, within_s=within_s, transaction=transaction
            )
        except Exception as err:  # the Monitoring System did not answer
            raise ReadBackUnavailable(f"{type(err).__name__}: {err}") from err
        seen = dict(seen_of(Observation.model_validate(d)) for d in documents)
        return Reading(seen, tuple(missing))


class _TwinReadBack:
    """The reads of an agent without a Monitoring System: the twin's state of the target."""

    def __init__(self, twin: Any, wall: Callable[[], datetime]) -> None:
        self._twin = twin
        self._wall = wall

    async def read(
        self,
        target: str,
        metrics: Sequence[str],
        *,
        since: datetime | None,
        within_s: float,
        transaction: str,
        traceparent: str | None = None,
    ) -> Reading:
        answer = await self._twin.query([target])
        state = answer.states.get(target)
        attributes = dict(state.attributes) if state is not None else {}
        now = self._wall()
        seen = {m: Seen(f"twin-{target}-{m}", attributes[m], now) for m in metrics if m in attributes}
        return Reading(seen, tuple(m for m in metrics if m not in seen))


def _flows(config: Any) -> dict[str, str]:
    return {str(o.binding): str(o.flow) for o in config.outputs}


def default_end(agent: Agent, replay: Replay, settle_s: float | None) -> datetime:
    if settle_s is None:
        ms = agent.capabilities.get("ms")
        longest = 0.0
        if ms is not None and ms.config.monitoring is not None:
            longest = max(m.window_s for m in ms_settings(ms.config).metrics.values())
        settle_s = max(longest, 10.0) + 5.0
    return replay.end + timedelta(seconds=settle_s)


def run_start(agent: Agent, replay: Replay) -> datetime:
    """The start of a run: the replay's first moment, floored to the longest window, so that the windows of
    the Monitoring System open whole."""
    ms = agent.capabilities.get("ms")
    if ms is None or ms.config.monitoring is None:
        return replay.start
    longest = max(m.window_s for m in ms_settings(ms.config).metrics.values())
    return window_start(replay.start, longest)


class Harness:
    """One run of an agent on a replay."""

    def __init__(self, agent: Agent, replay: Replay, options: Options | None = None) -> None:
        self.agent = agent
        self.replay = replay
        self.options = options or Options()

    def run(self) -> Run:
        if self.options.state is not None:
            return self._run(self.options.state)
        with local_server() as url:
            return self._run(url)

    def _run(self, url: str) -> Run:
        start = run_start(self.agent, self.replay)
        return run_virtual(start, lambda time: self._main(time, url))

    async def _main(self, time: VirtualTime, url: str) -> Run:
        agent, replay, options = self.agent, self.replay, self.options
        wall = time.wall
        report = Report(replay=replay.path.name, start=time.wall())
        router = _Router(report, wall, options.tamper)
        faults = {name: _Faults(name, report, wall) for name in agent.capabilities}
        configs = {name: c.config for name, c in agent.capabilities.items()}

        def reporter(capability: str) -> Callable[[Any], None]:
            return lambda event: report.add(_event_entry(capability, event, wall()))

        logic: dict[str, InProcessLogic] = {}
        for name, capability in agent.capabilities.items():
            loaded = agent.load(capability.logic)
            if options.wrap is not None:
                loaded = options.wrap(name, loaded)
            build = Build(
                image_digest=str(capability.config.logic.image),
                source_revision="local",
                parameters=dict(capability.config.descriptor.parameters),
            )
            logic[name] = InProcessLogic(loaded, build)

        scope: dict[str, list[str]] = {}
        if "ms" in configs and configs["ms"].monitoring is not None:
            scope = {str(k): [str(o) for o in v] for k, v in configs["ms"].monitoring.scope.objects.items()}
        authority = StaticAuthority(agent, scope)

        twin: Any = None
        if "act" in configs:
            actuation = act_settings(configs["act"])
            twin = agent.load(agent.twin) if agent.twin else None
            if twin is None:
                twin = RecordingController(actuation.binding, lowest_version(str(actuation.versions)))

        store: StateStore | None = None
        if "de" in configs or "act" in configs:
            store = await open_store(url, run_prefix(agent.instance), time)
        fabric = LocalFabric(agent, scope, time.timestamp) if "de" in configs else None

        def telemetry(capability: str) -> Telemetry:
            config = configs[capability]
            return Telemetry(
                capability,
                str(config.instance),
                int(config.generation),
                tracer_provider=options.tracer_provider,
                meter_provider=options.meter_provider,
            )

        pipelines: dict[str, CapabilityPipeline] = {}
        ms: MonitoringRuntime | None = None
        act: ActuatorRuntime | None = None
        workers: list[asyncio.Task[Any]] = []
        try:
            if "ms" in configs:
                observe = twin.observe if isinstance(twin, ClosedLoop) else None
                sources = {}
                for declared in ms_settings(configs["ms"]).sources.values():
                    lines = replay.of_source(declared.name)
                    sources[declared.name] = ReplaySource(
                        declared.kind, lines, time, observe=observe, end=replay.end
                    )
                for name in sorted(replay.sources() - set(sources)):
                    report.add(
                        Entry(
                            wall(),
                            "replay",
                            "event",
                            "",
                            f"records of {name}: no declared source has the name",
                        )
                    )
                ms = MonitoringRuntime(
                    configs["ms"],
                    logic=logic["ms"],
                    bindings=router.outlet("ms", _flows(configs["ms"])),
                    faults=faults["ms"],
                    report=reporter("ms"),
                    sources=sources,
                    wall=wall,
                    telemetry=telemetry("ms"),
                )
            if "ae" in configs:
                features = Features([line for line in replay.lines if line.kind == "features"], time)
                ae = AnalyticsRuntime(
                    configs["ae"], faults=faults["ae"], report=reporter("ae"), features=features, wall=wall
                )
                pipelines["ae"] = CapabilityPipeline(
                    configs["ae"],
                    logic["ae"],
                    pre_gate=ae.pre_gate,
                    post_gate=ae.post_gate,
                    envelope=ae.envelope,
                    bindings=router.outlet("ae", _flows(configs["ae"])),
                    failure_policy=ae.failure_policy,
                    authority=authority,
                    faults=faults["ae"],
                    wall=wall,
                    telemetry=telemetry("ae"),
                )
            if "de" in configs:
                if store is None or fabric is None:
                    raise RuntimeError("a Decision Engine runs with the state store and the fabric")
                de = DecisionRuntime(
                    configs["de"],
                    faults=faults["de"],
                    report=reporter("de"),
                    store=store,
                    fabric=fabric,
                    states=_States(twin, router, wall),
                    authority=authority,
                    bindings=router.outlet("de", _flows(configs["de"])),
                    wall=wall,
                )
                pipelines["de"] = CapabilityPipeline(
                    configs["de"],
                    logic["de"],
                    pre_gate=de.pre_gate,
                    post_gate=de.post_gate,
                    envelope=de.envelope,
                    bindings=router.outlet("de", _flows(configs["de"])),
                    failure_policy=de.failure_policy,
                    authority=authority,
                    mediation=de.mediation,
                    faults=faults["de"],
                    wall=wall,
                    telemetry=telemetry("de"),
                )
            if "act" in configs:
                if store is None:
                    raise RuntimeError("an Actuator runs with the state store")
                read_back = _LocalReadBack(ms) if ms is not None else _TwinReadBack(twin, wall)
                act_telemetry = telemetry("act")
                act = ActuatorRuntime(
                    configs["act"],
                    faults=faults["act"],
                    report=reporter("act"),
                    store=store,
                    adapter=twin,
                    logic=logic["act"],
                    authority=authority,
                    bindings=router.outlet("act", _flows(configs["act"])),
                    read_back=read_back,
                    keys=fabric.keys() if fabric is not None else None,
                    wall=wall,
                    store_retry_s=options.poll_s,
                    poll_s=options.poll_s,
                    telemetry=act_telemetry,
                )
                pipelines["act"] = CapabilityPipeline(
                    configs["act"],
                    logic["act"],
                    pre_gate=act.pre_gate,
                    post_gate=act.post_gate,
                    envelope=act.envelope,
                    bindings=router.outlet("act", _flows(configs["act"])),
                    failure_policy=act.failure_policy,
                    authority=authority,
                    faults=faults["act"],
                    wall=wall,
                    telemetry=act_telemetry,
                )
                await act.start()

            for name, pipeline in pipelines.items():
                consumer = _Consumer(name, pipeline, router)
                for binding in configs[name].inputs:
                    router.consume(str(binding.binding), consumer)
                consumer.task = asyncio.get_running_loop().create_task(consumer.work())
                workers.append(consumer.task)

            flows_of: dict[str, list[str]] = {}
            for config in configs.values():
                for binding in config.inputs:
                    flows_of.setdefault(str(binding.flow), []).append(str(binding.binding))
            workers.append(asyncio.get_running_loop().create_task(self._feed(router, replay, time, flows_of)))
            if ms is not None:
                await ms.start()

            end = options.until or default_end(agent, replay, options.settle_s)
            while time.wall() < end:
                step = min(1.0, (end - time.wall()).total_seconds())
                await asyncio.sleep(step)
                if options.stop is not None and options.stop(report):
                    break
            if ms is not None:
                await ms.stop()
            for _ in range(8):
                await router.settle()
                if act is not None:
                    await act.engine.drain()
                if all(c.queue.empty() for c in router.consumers()):
                    break
        finally:
            for worker in workers:
                worker.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            if ms is not None:
                await ms.stop()
            if act is not None:
                await act.engine.stop()
            if store is not None:
                await store.close()

        report.end = time.wall()
        report.calls = {name: running.calls for name, running in logic.items()}
        overhead = {name: pipeline.overhead.quantile(0.99) for name, pipeline in pipelines.items()}
        for name, running in logic.items():
            timing: dict[str, float | None] = {"logic": running.latency.quantile(0.99)}
            if name in overhead:
                timing["overhead"] = overhead[name]
            report.latency[name] = timing
        return Run(report, twin, dict(faults), logic, overhead)

    async def _feed(
        self, router: _Router, replay: Replay, time: VirtualTime, flows_of: Mapping[str, Sequence[str]]
    ) -> None:
        """The flow lines of the replay, delivered at their times on the bindings that consume their flow."""
        lines: list[Line] = list(replay.flow_lines())
        for line in lines:
            wait = time.at(line.at) - time.now
            if wait > 0:
                await asyncio.sleep(wait)
            for binding in flows_of.get(line.flow or "", []):
                await router.publish("replay", binding, line.flow or "", line.document)


def run_agent(agent: Agent, replay: Replay, options: Options | None = None) -> Run:
    started = real_time.perf_counter()
    done = Harness(agent, replay, options).run()
    done.seconds = real_time.perf_counter() - started
    return done


__all__ = ["Harness", "Options", "Run", "Tamper", "Wrap", "default_end", "run_agent", "run_start"]
