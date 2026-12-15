# The Monitoring System runtime (item 1.4)

What the platform does around `Collect`, as the specification's Section 9 states it. The Monitoring System
turns source records into observations with honest quality: the runtime acquires, windows, computes coverage,
loss and flags, and publishes; the contributed logic only shapes the records of the sources into records of
catalog metrics, derivations included. The code is `u6g.ms`; the tests are `tests/test_ms_runtime.py`.

| Module | Holds |
| --- | --- |
| `u6g.ms.source` | the source adapter interface of Annex A.6: open, records, liveness, close |
| `u6g.ms.settings` | the monitoring settings, checked before the runtime starts |
| `u6g.ms.windows` | windows aligned to UTC, aggregation, delivery latency |
| `u6g.ms.runtime` | acquisition, `Collect` and its post-gate, the windows' closing and quality, the failure policy, `VerifyRead`, `ReadState`, the gate's checks of live observation and of the model, and the FlowService that serves them |

## What the runtime reads

- **The runtime configuration** (Annex B), with the **monitoring settings** the agent host resolves from the
  descriptor's monitoring function, observation scope and failure policy and from the catalog:
  - `contract`: the observation contract of the flow;
  - `sources`: each declared source with its name, its catalog kind, the adapter of the kind
    (`module:attribute`), its acquisition pattern of [FW] 4.3.1 and, for the patterns with an expected count
    (periodic stream, poll, active probe), the period of each object's records;
  - `metrics`: each metric of the flow, derivations included, with its object class, type, unit, the
    aggregation its catalog entry permits, its source and its window;
  - `scope`: the granted observation scope, a versioned view with its tags and the objects of each class;
  - `policy`: the failure policy of Section 4.3: the response to a lost source (`reducedSampling`,
    `gapIndicator`, `degradeToCached`, `haltPublication`), the staleness threshold, the response to a partial
    scope (`publishWithCoverage`) and the health cadence;
  - `liveObservation`: what the activation gate's live observation asks of every metric, the minimum coverage
    and the number of consecutive windows (`docs/design/agent-host.md`, The runtimes' sides of the checks).

  The runtime refuses to start on settings it could not enforce: no output of observations, a metric of an
  undeclared source, a pattern with an expected count and no period, two metrics a condition could not tell
  apart by name, an aggregation the metric's type does not permit, a class with no object in the scope view,
  a zero window.
- **The scope view** in force, which the DMO replaces with a new version.
- **The sources**, through their adapters, each opened with the scope view and the read-only credentials of
  the generation.

## Acquisition and Collect

Each source's records are stamped with their acquisition time and wait as raw batches. At each window
boundary, and at once while a `VerifyRead` waits, the runtime calls `Collect` within the capability's
deadline with the waiting batches, the window being filled, the scope view, the declared sources and the
descriptor's parameters. A call that fails or overruns counts `logicError` or `deadlineOverrun` and leaves the
batches waiting for the next call. The logic names the batch of each record in `source_ref` as
`<index>:<position>`; the runtime takes the acquisition time from that batch.

The post-gate refuses a record of an undeclared source or metric, or a value outside its metric's type
(`POST-CONTRACT`), and drops a record about an object outside the scope view of its class
(`MS-OUT-OF-SCOPE`, `outOfScopeRecord`). A record without an event time holds its acquisition time, and its
observation carries the flag `clockOffset`.

## Windows

Windows are tumbling and aligned to UTC, per metric: a window of length w starts at every multiple of w since
the epoch, so agents with equal windows share boundaries. A window closes at its boundary on the clock and is
published once, unchanged. A record whose window closed before it was shaped is late: counted
(`MS-LATE`) with its window's identity, and the next observation of its object and metric carries the flag
`late` ([FW] 4.3.2). The windows that end before the runtime starts are closed from its start.

Each closed window yields, for each object of the scope that has records, one observation:

| Field | Value |
| --- | --- |
| value | the metric's aggregation over the window's records in event order |
| times | event and window end at the boundary, the window's start, ingest at publication |
| scope | the version of the scope view the window opened with, and its tags |
| coverage | the objects of the class in that view, those observed, and the identities missing |
| loss | the shortfall against the expected count, window over period, for the patterns that have one; absent for the others ([FW] 4.3.3) |
| latencyMs, jitterMs | from event to acquisition over the window's records: p50, p99 and maximum, and p99 minus p50 |
| flags | `stale` where the latest record is older at the boundary than the source's period and the threshold together (the patterns with an expected count) or than the threshold (the others); `late`; `supersededScope` where the view changed during the window; `clockOffset` |

## Failure behavior

The runtime checks each source's liveness at the health cadence. A source that loses it is lost: counted
once (`MS-SOURCE-SILENT`) and reported with the declared response, which applies to its metrics until the
source reports liveness again:

| Response | The window of a lost source's metric |
| --- | --- |
| `gapIndicator` | an observation without a value, flagged `gap`, for each object of the scope without records |
| `degradeToCached` | the last value known of each object without records, flagged `stale`; a gap where none is known |
| `reducedSampling` | the observations of the objects with records |
| `haltPublication` | nothing, reported |

While a source reports liveness, the objects without records are left to the coverage
(`publishWithCoverage`).

## VerifyRead (Section 9.6)

The Actuator of the same instance and generation reads through `VerifyRead` on the FlowService of Annex A:
the target, the metrics by the names conditions give them, the moment the readings start from and how long
to wait. The runtime shapes the waiting batches at once and waits for the latest record of each metric at or
after the moment, up to the wait. Each reading is formed as an observation of its record, an instant window
with the aggregation `last`, published once as the evidence the Data Continuum keeps, and answered again
unchanged while it stays the latest. A read for another instance is refused (`ING-ORIGIN`), one of another
generation as `GEN-STALE`.

## ReadState (decision of 2026-12-13)

The Decision Engine of the same instance and generation reads its targets' current state through `ReadState`
on the same FlowService: the targets, and the metrics by name (every metric the runtime observes, where it names
none). The runtime shapes the waiting batches at once and answers, without waiting, the latest reading it holds
of each metric of each target, with its value and event time; a target or a metric without a reading has none.
The readings are the state the Decision Engine checks on, and none is published: what the Decision Engine
decides on reaches the Data Continuum as the intent's rationale and its decision events. The same refusals as
`VerifyRead` hold. A runtime of another capability answers `UNIMPLEMENTED`. The tests are in
`tests/test_de_states.py`.

## The activation gate (Section 15.4)

The same FlowService answers `GateCheck` for the two checks the Monitoring System runs. Live observation looks
at the coverage the runtime keeps of each metric's closed windows, the objects in the window's scope view and
those observed, and whether an observation of the window was published: the latest windows, as many as the
settings ask, each published with an object observed and its coverage at or above the minimum. A window whose
publication the failure policy halted counts as none. The check waits within its time for windows to close and
answers as soon as it passes; the model check compares `Describe` with the descriptor's pins. The correlated dry
run starts here: the latest reading of the first metric, on the first object in scope that has one, formed as
`VerifyRead` forms a reading and published in the gate's trace. The tests are in `tests/test_gate_runtime.py`.

## Change requests

- The runtime configuration gains the monitoring settings (Annex B).
- `VerifyRead` takes the form described for the Actuator (item 1.7, the decision log).
- The FlowService gains `ReadState`, and the runtime configuration's decision settings the Monitoring System a
  Decision Engine reads from (`decision.stateRead`; item 1.6, the decision log).
- The marker `stale` counts the source's period with the threshold (item 1.8, the decision log): a poll every
  15 s is on time 15 s after its record.

## What is left for later items

`VerifyRead` against the lab's TeraFlowSDN through the source adapter of its monitoring component
(`docs/design/monitoring-source.md`); the source gateway of the logic (`ReadSource`) and the
next poll `Collect` may ask for; the publication on the domain's stream layer keyed by object and metric
through the binding manager (item 1.9); the health emission to the agent host; a global Monitoring System's
delegations. A source lost goes to the agent host's `ReportEvent` as a binding fault, and the records outside
the scope as conformance faults (`docs/design/agent-host.md`, The runtimes' events).
