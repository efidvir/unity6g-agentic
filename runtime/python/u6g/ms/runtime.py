"""The Monitoring System runtime (specification Section 9): what the platform does around Collect.

The Monitoring System turns source records into observations with honest quality. The runtime acquires,
windows, computes coverage, loss and flags, and publishes; the contributed logic only shapes the raw records
of the sources into records of catalog metrics, derivations included.

- Acquisition: each declared source is opened through its adapter within the granted scope view; its records
  are stamped with their acquisition time and wait as raw batches.
- Collect: at each window boundary, and at once while a read waits, the logic shapes the waiting batches
  within its deadline; a call that fails or overruns leaves them waiting.
- The post-gate: a record of an undeclared source or metric, or a value outside its metric's type, is refused
  (POST-CONTRACT); a record about an object outside the scope view is dropped (MS-OUT-OF-SCOPE,
  outOfScopeRecord).
- Windows: tumbling and aligned to UTC per metric; a window closes at its boundary and is published once,
  unchanged; a record of a closed window is late (MS-LATE), counted with its window's identity, and the next
  observation of its object and metric carries the flag late ([FW] 4.3.2).
- Quality: coverage per metric and window against the scope view the window opened with, loss against the
  expected count where the pattern has one ([FW] 4.3.3), the delivery latency and its jitter, and the flags
  gap, stale, late, supersededScope and clockOffset.
- Failure behavior: the liveness of each source at the health cadence; a source that loses it is lost
  (MS-SOURCE-SILENT, once per loss), and the declared response applies to its metrics: gapIndicator,
  degradeToCached, haltPublication or reducedSampling; objects without records are left to the coverage
  (publishWithCoverage).
- ReadState (decision of 2026-12-13): the latest reading held of each metric of the targets, at once and
  unpublished, the current state of the targets for the Decision Engine;
- VerifyRead (Section 9.6): the latest reading of each metric of a target at or after a moment, waited for up
  to a bound, each formed as an observation, published once as evidence and answered.
- The activation gate (Section 15.4): the live observation check, over the coverage of the latest windows of
  every metric, waiting within the check's time for windows to close; the model check of the build; and the
  start of the correlated dry run, the latest reading of one metric published as an observation in the gate's
  trace, which the Analytics Engine and the Decision Engine carry on."""

import asyncio
import contextlib
import json
import time
import uuid
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

import grpc
import grpc.aio
from google.protobuf import duration_pb2, json_format, timestamp_pb2
from opentelemetry import context as otel_context
from pydantic import ValidationError

from u6g.binding.v1 import binding_pb2
from u6g.common.v1 import common_pb2
from u6g.contracts import Observation, to_message
from u6g.errors import ServiceError, abort
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.impl.v1 import semantic_pb2
from u6g.logic.v1 import logic_pb2
from u6g.ms.settings import COUNTED, Live, Metric, MsSettings, check_settings
from u6g.ms.source import Credentials, SourceAdapter, SourceDecl, SourceRecord
from u6g.ms.windows import EPOCH, Shaped, aggregate, delivery, iso, next_boundary, window_start
from u6g.names import CATALOG_SCHEME
from u6g.runtime.faults import Fault, FaultKind, FaultLog
from u6g.runtime.gate import Ask, Found, GateChecks, GateServicer, model_check
from u6g.runtime.logic import DeadlineExceeded, Logic, LogicError
from u6g.runtime.pipeline import Bindings, parameters_struct
from u6g.telemetry import Telemetry, new_traceparent, parent, root, traceparent_of

DOMAIN = "u6g.binding.v1.FlowService"


@dataclass(frozen=True)
class MonitoringEvent:
    """What the runtime reports beside its faults: a source lost or regained, a late record, a window
    published or halted, a read answered."""

    situation: str
    reason_code: str = ""
    detail: str = ""
    source: str | None = None
    metric: str | None = None
    object: str | None = None


@dataclass(frozen=True)
class ScopeView:
    """The granted observation scope: its version, its tags and the objects of each class."""

    version: int
    tags: Mapping[str, str]
    objects: Mapping[str, tuple[str, ...]]

    def to_proto(self) -> common_pb2.ScopeView:
        view = common_pb2.ScopeView(version=self.version, selectors=dict(self.tags))
        for object_class, ids in self.objects.items():
            view.objects[object_class].ids.extend(ids)
        return view


class ScopeSource(Protocol):
    def view(self) -> ScopeView: ...


class StaticScope:
    """The scope view of the configuration, replaced when the DMO issues another."""

    def __init__(self, view: ScopeView) -> None:
        self.current = view

    def view(self) -> ScopeView:
        return self.current

    def update(self, view: ScopeView) -> None:
        self.current = view


@dataclass(frozen=True)
class _Raw:
    record: SourceRecord
    acquired: datetime


@dataclass
class _Window:
    metric: Metric
    start: datetime
    end: datetime
    view: ScopeView
    records: dict[str, list[Shaped]] = field(default_factory=dict)


@dataclass(frozen=True)
class WindowCoverage:
    """The coverage of one closed window of a metric: the objects in its scope view, those observed, and
    whether any observation of the window was published."""

    start: datetime
    in_scope: int
    observed: int
    published: bool

    def meets(self, min_coverage: float) -> bool:
        """Live observation in the window: published, with an object observed and its coverage at or above
        the minimum."""
        return (
            self.published
            and self.in_scope > 0
            and self.observed >= 1
            and self.observed >= min_coverage * self.in_scope - 1e-9
        )

    def evidence(self) -> dict[str, Any]:
        return {
            "start": iso(self.start),
            "inScope": self.in_scope,
            "observed": self.observed,
            "published": self.published,
        }


def _fits(value: Any, metric_type: str) -> bool:
    if metric_type in ("gauge", "counter"):
        return isinstance(value, int | float) and not isinstance(value, bool)
    if metric_type == "state":
        return isinstance(value, str | bool | int | float)
    return value is not None


class MonitoringRuntime:
    """The acquisition, the windows, the quality and the publication of a Monitoring System, and its
    VerifyRead."""

    def __init__(
        self,
        config: RuntimeConfig,
        *,
        logic: Logic,
        bindings: Bindings,
        faults: FaultLog,
        report: Callable[[MonitoringEvent], None],
        sources: Mapping[str, SourceAdapter] | None = None,
        scope: ScopeSource | None = None,
        credentials: Credentials | None = None,
        wall: Callable[[], datetime] = lambda: datetime.now(UTC),
        telemetry: Telemetry | None = None,
    ) -> None:
        self.settings: MsSettings = check_settings(config)
        self._config = config
        self._instance = str(config.instance)
        self._generation = int(config.generation)
        self.telemetry = telemetry or Telemetry("ms", self._instance, self._generation)
        self._logic = logic
        self._bindings = bindings
        self._faults = faults
        self._report = report
        self._adapters = dict(sources or {})
        self._scope: ScopeSource = scope or StaticScope(
            ScopeView(self.settings.view, self.settings.tags, self.settings.objects)
        )
        self._credentials = credentials or Credentials()
        self._wall = wall
        self._pending: list[_Raw] = []
        self._windows: dict[tuple[str, datetime], _Window] = {}
        self._closed: dict[str, datetime] = {}
        self._late: dict[tuple[str, str], int] = {}
        self._last: dict[tuple[str, str], Shaped] = {}
        self._readings: dict[tuple[str, str], tuple[tuple[Any, ...], dict[str, Any]]] = {}
        self._lost: set[str] = set()
        self._sessions: dict[str, Any] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._waiters: set[asyncio.Event] = set()
        self._collecting = asyncio.Lock()
        self.lengths = sorted({m.window_s for m in self.settings.metrics.values()})
        self._coverage: dict[str, deque[WindowCoverage]] = {
            ref: deque(maxlen=self.settings.live.windows) for ref in self.settings.metrics
        }

    @property
    def instance(self) -> str:
        return self._instance

    @property
    def generation(self) -> int:
        return self._generation

    # Acquisition

    def _fault(self, fault: Fault) -> None:
        self._faults.record(fault)
        self.telemetry.record(self.telemetry.faults, 1, kind=str(fault.kind))

    def begin(self, at: datetime) -> None:
        """Sets the first windows of every metric: those that end at or before the moment count as closed."""
        for metric in self.settings.metrics.values():
            self._closed.setdefault(metric.metric, window_start(at, metric.window_s))

    async def start(self) -> None:
        """Opens every declared source through its adapter and starts acquisition, the health checks and the
        windows' boundaries."""
        self.begin(self._wall())
        view = self._scope.view().to_proto()
        for name, source in self.settings.sources.items():
            adapter = self._adapters[name]
            decl = SourceDecl(name, source.kind, source.pattern, source.interval_s)
            self._sessions[name] = await adapter.open(decl, view, self._credentials)
            self._spawn(self._acquire(name, adapter, self._sessions[name]))
        self._spawn(self._health())
        self._spawn(self._boundaries())

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        for name, session in self._sessions.items():
            with contextlib.suppress(Exception):
                await self._adapters[name].close(session)
        self._sessions.clear()

    def _spawn(self, work: Any) -> None:
        task: asyncio.Task[None] = asyncio.get_running_loop().create_task(work)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _acquire(self, name: str, adapter: SourceAdapter, session: Any) -> None:
        async for record in adapter.records(session):
            self.ingest(SourceRecord(name, record.data, record.content_type, record.event))

    def ingest(self, record: SourceRecord) -> None:
        """Takes a record of a declared source, stamped with its acquisition time."""
        if record.source not in self.settings.sources:
            detail = f"a record of {record.source}, which is not a declared source"
            self._fault(Fault(FaultKind.ING_ORIGIN, record.source, detail))
            return
        self._pending.append(_Raw(record, self._wall()))
        self._wake()

    def _wake(self) -> None:
        for waiter in tuple(self._waiters):
            waiter.set()

    async def _health(self) -> None:
        while True:
            await self.check_health()
            await asyncio.sleep(self.settings.policy.health_cadence_s)

    async def check_health(self) -> None:
        """The liveness of every open source; a source that loses it is lost until it reports it again."""
        for name, session in self._sessions.items():
            try:
                alive = (await self._adapters[name].liveness(session)).alive
            except Exception:  # an adapter that cannot answer reports no liveness
                alive = False
            self.set_alive(name, alive)

    def set_alive(self, name: str, alive: bool) -> None:
        if not alive and name not in self._lost:
            self._lost.add(name)
            self._fault(Fault(FaultKind.MS_SOURCE_SILENT, name, "the source reports no liveness"))
            response = self.settings.policy.source_loss
            self._report(MonitoringEvent("sourceLost", "MS-SOURCE-SILENT", response, source=name))
        elif alive and name in self._lost:
            self._lost.discard(name)
            self._report(MonitoringEvent("sourceRegained", "", "", source=name))

    @property
    def lost(self) -> frozenset[str]:
        return frozenset(self._lost)

    async def _boundaries(self) -> None:
        while True:
            now = self._wall()
            boundary = next_boundary(now, self.lengths)
            await asyncio.sleep(max(0.0, (boundary - now).total_seconds()))
            await self.tick(boundary)

    # Collect and the post-gate

    async def tick(self, at: datetime | None = None) -> list[dict[str, Any]]:
        """One boundary: the waiting records shaped, then every window that ends at or before the moment
        closed and published; the documents published."""
        now = at or self._wall()
        self.begin(now)
        await self.collect(now)
        return await self._close(now)

    async def collect(self, now: datetime) -> None:
        """Collect over the waiting batches, within the deadline; the admitted records go to their windows."""
        async with self._collecting:
            batches, self._pending = self._pending, []
            if not batches:
                return
            deadline = self.settings.deadline_s
            stamp = timestamp_pb2.Timestamp()
            stamp.FromDatetime(now + timedelta(seconds=deadline))
            default = min(self.lengths)
            start = timestamp_pb2.Timestamp()
            start.FromDatetime(window_start(now, default))
            length = duration_pb2.Duration()
            length.FromNanoseconds(int(default * 1e9))
            invocation = uuid.uuid4().hex
            started = new_traceparent()
            with self.telemetry.stage("u6g.logic", parent(started), invocation=invocation) as span:
                request = logic_pb2.CollectRequest(
                    call=logic_pb2.Invocation(
                        invocation_id=invocation,
                        generation=self._generation,
                        deadline=stamp,
                        traceparent=traceparent_of(span, started),
                    ),
                    window=common_pb2.Window(start=start, length=length),
                    scope=self._scope.view().to_proto(),
                    sources=list(self.settings.sources),
                    parameters=parameters_struct(self._config),
                )
                for raw in batches:
                    acquired = timestamp_pb2.Timestamp()
                    acquired.FromDatetime(raw.acquired)
                    request.pushed.add(
                        source=raw.record.source,
                        content_type=raw.record.content_type,
                        data=raw.record.data,
                        acquired=acquired,
                    )
                self.telemetry.record(self.telemetry.invocations, 1)
                called = time.perf_counter()
                try:
                    async with asyncio.timeout(deadline):
                        response = await self._logic.invoke("ms", request, deadline)
                except (DeadlineExceeded, TimeoutError):
                    detail = f"Collect gave no answer within {deadline} s"
                    self.telemetry.record(self.telemetry.overruns, 1)
                    self._fault(Fault(FaultKind.DEADLINE_OVERRUN, None, detail, invocation))
                    self._pending = batches + self._pending
                    return
                except LogicError as err:
                    self._fault(Fault(FaultKind.LOGIC_ERROR, None, str(err), invocation))
                    self._pending = batches + self._pending
                    return
                finally:
                    self.telemetry.record(self.telemetry.capability_latency, time.perf_counter() - called)
                if not isinstance(response, logic_pb2.CollectResponse):
                    detail = "Collect answered with another message"
                    self._fault(Fault(FaultKind.LOGIC_ERROR, None, detail, invocation))
                    self._pending = batches + self._pending
                    return
            for record in response.records:
                self._admit(record, batches, invocation)
        self._wake()

    def _acquired(self, record: logic_pb2.Record, batches: Sequence[_Raw]) -> datetime:
        """The acquisition time of the batch the record names by its position, or the latest of its
        source's batches."""
        head = record.source_ref.split(":", 1)[0]
        if head.isdigit() and int(head) < len(batches) and batches[int(head)].record.source == record.source:
            return batches[int(head)].acquired
        own = [b.acquired for b in batches if b.record.source == record.source]
        return max(own) if own else max(b.acquired for b in batches)

    def _admit(self, record: logic_pb2.Record, batches: Sequence[_Raw], invocation: str) -> None:
        metric = self.settings.metric(record.metric)
        refused = None
        if record.source not in self.settings.sources:
            refused = f"a record of {record.source}, which is not a declared source"
        elif metric is None:
            refused = f"a record of {record.metric}, which the flow does not carry"
        if refused is not None or metric is None:
            self._fault(Fault(FaultKind.POST_CONTRACT, record.source, refused or "", invocation))
            return
        view = self._scope.view()
        if record.object not in view.objects.get(metric.object_class, ()):
            detail = f"{record.object} lies outside the scope view {view.version} of {metric.object_class}"
            self._fault(Fault(FaultKind.MS_OUT_OF_SCOPE, record.source, detail, invocation))
            self._report(MonitoringEvent("outOfScope", "MS-OUT-OF-SCOPE", detail, object=record.object))
            return
        value = json_format.MessageToDict(record.value) if record.HasField("value") else None
        if not _fits(value, metric.type):
            detail = f"{metric.name} {value!r} is not a value of a {metric.type}"
            self._fault(Fault(FaultKind.POST_CONTRACT, record.source, detail, invocation))
            return
        acquired = self._acquired(record, batches)
        stamped = not record.HasField("event_time")
        event = acquired if stamped else record.event_time.ToDatetime(UTC)
        shaped = Shaped(
            record.source, record.object, metric.metric, value, event, acquired, stamped, record.source_ref
        )
        key = (record.object, metric.metric)
        last = self._last.get(key)
        if last is None or shaped.event >= last.event:
            self._last[key] = shaped
        start = window_start(event, metric.window_s)
        end = start + timedelta(seconds=metric.window_s)
        if end <= self._closed.get(metric.metric, EPOCH):
            detail = f"{metric.name} of {record.object}: the window {iso(start)} closed"
            self._fault(Fault(FaultKind.MS_LATE, record.source, detail, invocation))
            self._late[key] = self._late.get(key, 0) + 1
            self._report(
                MonitoringEvent("late", "MS-LATE", iso(start), metric=metric.name, object=record.object)
            )
            return
        window = self._windows.setdefault((metric.metric, start), _Window(metric, start, end, view))
        window.records.setdefault(record.object, []).append(shaped)

    # Closing the windows

    async def _close(self, now: datetime) -> list[dict[str, Any]]:
        published: list[dict[str, Any]] = []
        for metric in self.settings.metrics.values():
            closed = self._closed[metric.metric]
            length = timedelta(seconds=metric.window_s)
            while closed + length <= now:
                window = self._windows.pop((metric.metric, closed), None)
                window = window or _Window(metric, closed, closed + length, self._scope.view())
                self._closed[metric.metric] = closed + length
                sent = await self._publish(self._observations(window, now))
                published.extend(sent)
                self._covered(window, bool(sent))
                closed += length
        self._wake()
        return published

    def _covered(self, window: _Window, published: bool) -> None:
        """Keeps the coverage of a closed window for the gate's live observation."""
        in_scope = window.view.objects.get(window.metric.object_class, ())
        observed = sum(1 for name in window.records if name in in_scope)
        found = WindowCoverage(window.start, len(in_scope), observed, published)
        self._coverage[window.metric.metric].append(found)

    def _observations(self, window: _Window, now: datetime) -> list[dict[str, Any]]:
        metric = window.metric
        source = self.settings.sources[metric.source]
        in_scope = window.view.objects.get(metric.object_class, ())
        observed = sorted(o for o in window.records if o in in_scope)
        missing = sorted(set(in_scope) - set(observed))
        coverage = {"inScope": len(in_scope), "observed": len(observed), "missing": missing}
        lost = metric.source in self._lost
        response = self.settings.policy.source_loss
        if lost and response == "haltPublication":
            self._report(MonitoringEvent("halted", "MS-SOURCE-SILENT", iso(window.start), metric=metric.name))
            return []
        superseded = window.view.version != self._scope.view().version
        # A source with an expected count owes a record every period: its latest record is stale once it
        # is older than the period and the threshold together; that of another pattern, than the threshold.
        period = source.interval_s if source.pattern in COUNTED and source.interval_s is not None else 0.0
        limit = period + self.settings.policy.staleness_s
        documents = []
        for name in observed:
            records = sorted(window.records[name], key=lambda r: r.event)
            value = aggregate([r.value for r in records], metric.aggregation)
            flags = set()
            if (window.end - records[-1].event).total_seconds() > limit:
                flags.add("stale")
            if any(r.stamped for r in records):
                flags.add("clockOffset")
            documents.append(
                self._document(window, name, value, records, coverage, flags, superseded, source.pattern, now)
            )
        if lost and response in ("gapIndicator", "degradeToCached"):
            for name in missing:
                cached = self._last.get((name, metric.metric)) if response == "degradeToCached" else None
                if cached is not None:
                    documents.append(
                        self._document(
                            window,
                            name,
                            cached.value,
                            [],
                            coverage,
                            {"stale"},
                            superseded,
                            source.pattern,
                            now,
                        )
                    )
                else:
                    documents.append(
                        self._document(
                            window, name, None, [], coverage, {"gap"}, superseded, source.pattern, now
                        )
                    )
        return documents

    def _document(
        self,
        window: _Window,
        name: str,
        value: Any,
        records: Sequence[Shaped],
        coverage: Mapping[str, Any],
        flags: set[str],
        superseded: bool,
        pattern: str,
        now: datetime,
        *,
        reading: bool = False,
    ) -> dict[str, Any]:
        metric = window.metric
        source = self.settings.sources[metric.source]
        key = (name, metric.metric)
        if not reading and self._late.pop(key, 0):
            flags.add("late")
        if superseded:
            flags.add("supersededScope")
        latency, jitter = delivery(records, now)
        quality: dict[str, Any] = {
            "coverage": dict(coverage),
            "latencyMs": latency,
            "jitterMs": jitter,
            "flags": sorted(flags),
        }
        if source.pattern in COUNTED and source.interval_s:
            expected = max(1, round(metric.window_s / source.interval_s))
            quality["loss"] = round(max(0.0, 1.0 - len(records) / expected), 4)
        document: dict[str, Any] = {
            "envelope": {
                "id": f"obs-{uuid.uuid4().hex}",
                "producer": self._instance,
                "contract": CATALOG_SCHEME + self.settings.contract,
                "generation": self._generation,
                "times": {
                    "event": iso(window.end),
                    "windowStart": iso(window.start),
                    "windowEnd": iso(window.end),
                    "ingest": iso(now),
                },
                "scope": {"view": window.view.version, "tags": dict(window.view.tags)},
                "quality": quality,
                "sources": [metric.source],
                "pattern": pattern,
            },
            "object": name,
            "metric": CATALOG_SCHEME + metric.metric,
            "kind": metric.type,
            "unit": metric.unit,
            "aggregation": metric.aggregation,
        }
        if value is not None:
            document["value"] = value
        return document

    async def _publish(
        self, documents: Sequence[dict[str, Any]], *, within: str | None = None
    ) -> list[dict[str, Any]]:
        """Each observation starts a cycle's trace: the span u6g.egress of its publication is the root whose
        trace context its envelope carries; within a trace given (the gate's dry run), a span of it."""
        published = []
        for document in documents:
            started = within or new_traceparent()
            context: otel_context.Context = parent(within) if within is not None else root()
            with self.telemetry.stage("u6g.egress", context, metric=document.get("metric")) as span:
                document["envelope"]["traceparent"] = traceparent_of(span, started)
                try:
                    Observation.model_validate(document)
                except ValidationError as err:
                    detail = "; ".join(
                        f"/{'/'.join(map(str, e['loc']))}: {e['msg']}" for e in err.errors()[:5]
                    )
                    self._fault(Fault(FaultKind.POST_CONTRACT, None, detail))
                    continue
                for binding in self.settings.outputs:
                    await self._bindings.publish(binding, document)
                published.append(document)
        return published

    # VerifyRead (Section 9.6)

    async def verify_read(
        self,
        target: str,
        metrics: Sequence[str],
        *,
        since: datetime | None,
        within_s: float,
        transaction: str = "",
    ) -> tuple[list[dict[str, Any]], list[str]]:
        """The latest reading of each named metric of the target whose event lies at or after since (any,
        where since is None), waiting up to within_s seconds; each formed as an observation and published
        once as evidence. Answers with the readings and the names without one."""
        wanted = {name: self.settings.by_name.get(name) for name in dict.fromkeys(metrics)}
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, within_s)

        def found() -> dict[str, Shaped]:
            out = {}
            for name, metric in wanted.items():
                last = self._last.get((target, metric.metric)) if metric is not None else None
                if last is not None and (since is None or last.event >= since):
                    out[name] = last
            return out

        while True:
            if self._pending:
                await self.collect(self._wall())
            readings = found()
            remaining = deadline - loop.time()
            if len(readings) == len(wanted) or remaining <= 0:
                break
            waiter = asyncio.Event()
            self._waiters.add(waiter)
            try:
                async with asyncio.timeout(remaining):
                    await waiter.wait()
            except TimeoutError:
                pass
            finally:
                self._waiters.discard(waiter)
        documents = [await self._reading(target, name, shaped) for name, shaped in readings.items()]
        missing = [name for name in wanted if name not in readings]
        detail = f"{len(documents)} readings for {transaction or 'a read'}; missing {missing}"
        self._report(MonitoringEvent("verifyRead", "", detail, object=target))
        return documents, missing

    # ReadState: the current state of the targets, for the Decision Engine (decision of 2026-12-13)

    async def read_state(
        self, targets: Sequence[str], metrics: Sequence[str] = ()
    ) -> list[tuple[str, str, Any, datetime]]:
        """The latest reading held of each named metric (every metric, where none is named) of each target, at
        once and without publishing it: (target, metric's name, value, event time). A target outside the
        scope, a metric without a reading or a name the configuration does not give has none."""
        if self._pending:
            await self.collect(self._wall())
        names = list(dict.fromkeys(metrics)) if metrics else list(self.settings.by_name)
        found = []
        for target in dict.fromkeys(targets):
            for name in names:
                metric = self.settings.by_name.get(name)
                last = self._last.get((target, metric.metric)) if metric is not None else None
                if last is not None:
                    found.append((target, name, last.value, last.event))
        return found

    async def _reading(self, target: str, name: str, shaped: Shaped) -> dict[str, Any]:
        """The observation of one reading: published once, then answered again as the same evidence."""
        metric = self.settings.by_name[name]
        identity = (shaped.event, json.dumps(shaped.value), shaped.source_ref, shaped.source)
        cached = self._readings.get((target, metric.metric))
        if cached is not None and cached[0] == identity:
            return cached[1]
        document = self._point(target, metric, shaped)
        published = await self._publish([document])
        if published:
            self._readings[(target, metric.metric)] = (identity, document)
        return document

    def _point(self, target: str, metric: Metric, shaped: Shaped) -> dict[str, Any]:
        """The observation of one reading: an instant window with the aggregation last."""
        source = self.settings.sources[metric.source]
        view = self._scope.view()
        in_scope = view.objects.get(metric.object_class, ())
        point = _Window(metric, shaped.event, shaped.event, view, {target: [shaped]})
        coverage: dict[str, Any] = {"inScope": 1 if target in in_scope else 0, "observed": 1, "missing": []}
        flags = {"clockOffset"} if shaped.stamped else set()
        document = self._document(
            point,
            target,
            shaped.value,
            [shaped],
            coverage,
            flags,
            False,
            source.pattern,
            shaped.acquired,
            reading=True,
        )
        document["aggregation"] = "last"
        document["envelope"]["quality"].pop("loss", None)
        return document

    # The activation gate (Section 15.4)

    def coverage(self, metric: str) -> tuple[WindowCoverage, ...]:
        """The coverage of the latest closed windows of a metric, named by its catalog reference."""
        return tuple(self._coverage.get(metric, ()))

    async def live_observation(self, ask: Ask) -> Found:
        """The live observation check (Section 15.4, item 1): the latest windows of every metric, as many as
        the settings ask, each published with an object observed and its coverage at or above the minimum.
        Waits for windows to close within the check's time, and answers as soon as the check passes."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, ask.within_s)
        while True:
            found = self._live(self.settings.live)
            remaining = deadline - loop.time()
            if found.passed or remaining <= 0:
                return found
            waiter = asyncio.Event()
            self._waiters.add(waiter)
            try:
                async with asyncio.timeout(remaining):
                    await waiter.wait()
            except TimeoutError:
                pass
            finally:
                self._waiters.discard(waiter)

    def _live(self, live: Live) -> Found:
        metrics: dict[str, list[dict[str, Any]]] = {}
        problems: list[str] = []
        for metric in self.settings.metrics.values():
            latest = list(self._coverage[metric.metric])  # the latest windows, as many as the check asks for
            metrics[metric.name] = [w.evidence() for w in latest]
            if len(latest) < live.windows:
                problems.append(f"{metric.name}: {len(latest)} of {live.windows} windows closed")
                continue
            below = [w for w in latest if not w.meets(live.min_coverage)]
            if below:
                w = below[0]
                shown = "unpublished" if not w.published else f"{w.observed} of {w.in_scope} observed"
                problems.append(f"{metric.name}: the window {iso(w.start)} is {shown}")
        evidence: dict[str, Any] = {
            "minCoverage": live.min_coverage,
            "windows": live.windows,
            "metrics": metrics,
        }
        if problems:
            evidence["problems"] = problems
        return Found(not problems, evidence)

    async def model(self, ask: Ask) -> Found:
        """The model check (Section 15.4, item 2): the build Describe reports, against the descriptor."""
        return await model_check(self._logic, self._config, ask, self._faults)

    async def dry_run(self, ask: Ask) -> Found:
        """The start of the correlated dry run (Section 15.4, item 9): the latest reading of the first metric,
        on the first object in scope that has one, published as an observation in the gate's trace, which the
        Analytics Engine and the Decision Engine carry on; the Decision Engine confirms the cycle's end."""
        view = self._scope.view()
        for metric in self.settings.metrics.values():
            for name in sorted(view.objects.get(metric.object_class, ())):
                shaped = self._last.get((name, metric.metric))
                if shaped is None:
                    continue
                published = await self._publish([self._point(name, metric, shaped)], within=ask.traceparent)
                if not published:
                    return Found(False, {"problem": "the dry run's observation fails its schema"})
                envelope = published[0]["envelope"]
                evidence = {
                    "observation": envelope["id"],
                    "object": name,
                    "metric": metric.name,
                    "traceparent": envelope["traceparent"],
                }
                return Found(True, evidence)
        return Found(False, {"problem": "no reading of a metric in scope starts the cycle"})

    def gate_checks(self) -> GateChecks:
        """The checks of the activation gate the Monitoring System runs."""
        checks = {"liveObservation": self.live_observation, "model": self.model, "dryRun": self.dry_run}
        return GateChecks(
            "ms", self._instance, self._generation, checks, wall=self._wall, telemetry=self.telemetry
        )

    def servicer(self) -> "FlowServicer":
        return FlowServicer(self)


class FlowServicer(GateServicer):
    """The FlowService of a Monitoring System: VerifyRead for the Actuator of its own instance and
    generation, ReadState for its Decision Engine, and GateCheck for the checks of the activation gate it runs
    (Section 15.4)."""

    def __init__(self, runtime: MonitoringRuntime) -> None:
        super().__init__(runtime.gate_checks())
        self._runtime = runtime

    async def _fence(self, instance: str, generation: int, context: Any) -> None:
        """Refuses a read of another instance (ING-ORIGIN) or another generation (GEN-STALE)."""
        runtime = self._runtime
        if instance != runtime.instance:
            message = f"a read for {instance}, which this Monitoring System does not serve"
            error = ServiceError(grpc.StatusCode.PERMISSION_DENIED, "ING-ORIGIN", message)
            await abort(context, error, DOMAIN)
        if generation != runtime.generation:
            message = f"generation {generation}, the runtime runs {runtime.generation}"
            await abort(
                context, ServiceError(grpc.StatusCode.FAILED_PRECONDITION, "GEN-STALE", message), DOMAIN
            )

    async def ReadState(
        self,
        request: binding_pb2.ReadStateRequest,
        context: grpc.aio.ServicerContext[binding_pb2.ReadStateRequest, binding_pb2.ReadStateResponse],
    ) -> binding_pb2.ReadStateResponse:
        await self._fence(request.instance, request.generation, context)
        found = await self._runtime.read_state(list(request.targets), list(request.metrics))
        answer = binding_pb2.ReadStateResponse()
        for target, name, value, event in found:
            reading = answer.readings.add(target=target, metric=name)
            json_format.ParseDict(value, reading.value)
            reading.event.FromDatetime(event)
        return answer

    async def VerifyRead(
        self,
        request: binding_pb2.VerifyReadRequest,
        context: grpc.aio.ServicerContext[binding_pb2.VerifyReadRequest, binding_pb2.VerifyReadResponse],
    ) -> binding_pb2.VerifyReadResponse:
        runtime = self._runtime
        await self._fence(request.instance, request.generation, context)
        since = request.since.ToDatetime(UTC) if request.HasField("since") else None
        within_s = request.within.ToTimedelta().total_seconds()
        documents, missing = await runtime.verify_read(
            request.target,
            list(request.metrics),
            since=since,
            within_s=within_s,
            transaction=request.transaction,
        )
        readings: list[semantic_pb2.Observation] = []
        for document in documents:
            reading = to_message(Observation.model_validate(document))
            if isinstance(reading, semantic_pb2.Observation):
                readings.append(reading)
        return binding_pb2.VerifyReadResponse(readings=readings, missing=missing)


__all__ = [
    "DOMAIN",
    "FlowServicer",
    "MonitoringEvent",
    "MonitoringRuntime",
    "ScopeSource",
    "ScopeView",
    "StaticScope",
    "WindowCoverage",
]
