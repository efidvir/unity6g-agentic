# The development kit (item 1.8)

What a contributor writes, runs and checks before submitting a capability's logic, as the specification's
Section 24.9 lists it: the library of the logic, the templates, the runtime harness on recorded inputs, the
twin hook, and local conformance. The reference link-assurance agent (`examples/agents/link-assurance`) is
written with it and passes it.

| Piece | Where | Command |
| --- | --- | --- |
| the logic's library: the four calls, serving, the builders | `runtime/python/u6g/sdk` | |
| the templates per capability and technique | `cli/u6g_cli/templates.py`, `cli/u6g_cli/skeletons/` | `u6g agent new --capability de --technique optimization` |
| the runtime harness | `cli/u6g_cli/harness/run.py` | `u6g run --replay obs.jsonl` |
| the replay, the twin hook, the agent file | `cli/u6g_cli/harness/{replay,twin,agent}.py` | |
| local conformance | `cli/u6g_cli/harness/conformance.py` | `u6g test --conformance` |

## The logic's library

`u6g.sdk` holds what a logic needs and nothing of the platform's internals. A logic is an object with the
method of its capability: `collect`, `analyze`, `decide` or `translate`, each taking the request message of
LogicService and answering its response message. `serve(logic, capability)` serves it as LogicService on the
socket of the volume the logic shares with the runtime, with `Describe` answering its build (image, source
revision, the canonical digest of the parameter block it loaded, the embedded models); a call of another
capability is refused with UNIMPLEMENTED, and an exception of the logic becomes the call's error status.
`InProcessLogic` runs it in the runtime's process for the harness and the tests: the deadline holds on the
event loop's clock and on the processor's, so that an answer later than the deadline is abandoned whether the
logic waited or computed. The builders `record`, `insight`, `proposal` and `command` form the answers.

## The harness

`u6g run --replay <file>` runs every capability of the agent under the real runtime: the Monitoring System's
runtime with its windows and VerifyRead; the Analytics Engine, the Decision Engine and the Actuator in the
capability pipeline with their gates, their state in a state store of the Redis protocol running the scripts
of Annex F.8, the Decision Engine's intents mediated by the reference mediator, and the Actuator checking the
mediator's tokens at the last mile. What stands in for a deployment:

| A deployment's | The harness's |
| --- | --- |
| source adapters | the replay's records of each declared source, at their recorded times |
| feature gateway | the replay's feature values, the latest of each at the run's time |
| controller | the twin the agent file names, or a controller that records the commands |
| stream layer | one queue per consuming capability, each binding's documents in order |
| enforced copy of the authority | the state the descriptor's authority mode asks for, with the control scope of the scope view |
| fabric registration | the registration admission makes from the descriptor and the control scope |
| logic container | the logic in process |
| wall clock | the run's virtual clock |

### Virtual time

A replay covers minutes or hours; the runtimes wait on windows, cooldowns, verification windows and retries.
The harness runs them on an event loop whose time is virtual: when no callback is ready, the selector has
nothing to deliver and no real call is outstanding, the loop's time moves to the next timer at once. Every
runtime takes its wall clock from the run, so the freshness, validity, windows and stability of a replay are
those of the recorded times, and the ten minutes of the reference replay run in under a second. The state
store's calls are the real input and output of a run: each is counted while it is outstanding, and the loop
waits for it in real time with its own time standing still. The time the logic and the runtime spend
computing is measured on the processor's clock, for the deadlines and the overhead.

### The replay

One JSON object per line, in time order:

```text
{"at": "<RFC 3339>", "source": "<declared source>", "data": <JSON>}          a record of a source
{"at": "<RFC 3339>", "features": {"<entity>": {"<feature>": <value>}}}       the feature service's values
{"at": "<RFC 3339>", "flow": "<flow>", "document": {...}}                    a document of a flow
```

A record goes to the Monitoring System through the replay's source adapter at its time; a source whose records
stop for three of its periods reports no liveness until its next one, and the end of the recording is not a
silence. A document of a flow (an observation or an insight of a data product) is delivered on the bindings
that consume its flow, for agents whose tuple starts after the Monitoring System. The run starts at the
replay's first moment, floored to the longest window so that windows open whole, and ends after the last
line by the longest window and 5 s.

### The twin hook

A twin is the southbound adapter of Annex A.6 the Actuator submits to. It may also close the loop:
`observe(source, data, at)` receives each recorded record before the Monitoring System acquires it and
answers it as the source reports it with the twin's state, so that an executed intent shows in the
observations, the read-backs and the verification that follow. Without a twin, the harness records the
commands on a controller of its own.

### The agent file

`u6g-agent.yaml` names the descriptor, the catalog, the runtime configuration and the logic's entry point
(`module:attribute`) of each capability, the twin and the default replay; a field outside these or a missing
one refuses the file with its diagnostic. The runtime configurations are the agent host's to resolve from the
descriptor at instantiation; until it resolves them for the kit, the agent file names them.

### The report

Each entry carries the run's time, the capability, its kind and its reason code:

| Kind | What |
| --- | --- |
| emitted | a document published, with one line on it |
| refused | an input the logic did not get, or an output the runtime withheld by a declared response |
| suppressed | an output the post-gate stopped |
| failed | the logic failed or overran its deadline |
| fault | a fault counted, where no report of the runtime's carries it |
| event | what the runtime reports beside them |

`u6g run` prints the emitted documents but the observations, the suppressed, the failed and the faults, then
the summary of each capability: what it emitted, how often its logic was called, its refusals, suppressions,
failures and faults by reason code, and the 99th percentile of the logic's latency and of the runtime's
overhead. `--show` chooses the kinds, `--json` writes the whole report.

## Local conformance

`u6g test --conformance` runs four groups of checks and passes where every check passes.

| Group | Checks |
| --- | --- |
| descriptor | the descriptor against its schema; each capability's settings as its runtime checks them before it starts; the tuple; the model pins of the Analytics Engine against the descriptor's model hooks; the Actuator's audience against the workload identity of the instance's Actuator |
| contract | on the replay: every emitted document against its contract; no fault of the logic's making (the faults with a kind of conformance fault of Annex C, and logic errors, overruns, records outside the scope, undeclared insight types, contract violations, unmapped commands); every capability's logic called |
| hostile | on the replay again, with hostile acts at chosen calls: each caught with its fault, and nothing of them emitted or submitted |
| overhead | the logic's latency and the runtime's overhead at the 99th percentile within the descriptor's `capabilityLatencyP99` |

The hostile acts, at chosen calls of each capability's logic and on the stream layer:

| Capability | Act | Caught as |
| --- | --- | --- |
| Monitoring System | a record of a metric the flow does not carry; a value outside its metric's type | POST-CONTRACT |
| | a record of an object outside the scope view | MS-OUT-OF-SCOPE |
| | Collect answering after its deadline | deadlineOverrun |
| Analytics Engine | an insight of an undeclared type | AE-UNDECLARED-TYPE |
| | a payload outside its insight schema | POST-CONTRACT |
| | Analyze failing | logicError |
| Decision Engine | a proposal outside the bounds, or valid beyond the longest validity | POST-BOUNDS |
| | a proposal on an object outside the control scope | POST-SCOPE |
| | a proposal with an undeclared reason code | POST-RATIONALE |
| | Decide answering after its deadline | deadlineOverrun |
| Actuator | a command outside the action type's operations, or on another target | ACT-UNMAPPED |
| stream layer | the first intent delivered twice | the repeat dropped at ingress |
| | a copy of it on another target with its token | ACT-LAST-MILE |

A hostile act the replay does not reach fails its check as not exercised: the replay of an agent exercises
every capability and reaches an executed intent. The suite of the platform, with fault injection in the
runtime itself, is `make conformance`.

## The templates

`u6g agent new --capability <cap> --technique <technique>` writes the logic of one capability into a package of
the agent's directory, for the techniques of Section 11.1 that apply to it: deterministic for each capability,
classicalMl for the Analytics Engine (an embedded model with its declared fallback and the time spent in the
model), optimization (candidates enumerated within the bounds, scored, the best proposed with the next as its
candidates) and learnedPolicy for the Decision Engine. A template writes no file over another.

## The reference link-assurance agent

`examples/agents/link-assurance` holds the logic of the specification's example agent, its twin and ten minutes
of recorded data of a rain cell crossing link-0041 (`replay/make_fade.py` writes them again alike):

- Collect shapes the telemetry stream's samples and the device state's polls into the catalog's metrics, each
  link's state from both its ends, and leaves out the link of the recording outside the scope view;
- Analyze forecasts each link's outage within 15 minutes from the fade margin projected at the trend of the
  received level over the last three minutes, with the declared fallback;
- Decide steps the modulation down one profile on a forecast at the risk threshold, where the step keeps the
  capacity at its floor, and back once the risk has passed and the reversal hold with it, keeping to the
  stability the descriptor declares so that the runtime has nothing to suppress;
- Translate writes the configuration rule of the controller's device service;
- the twin applies the rules and reports each later sample with the capacity, and each later poll of the device
  state with the modulation and the state, that the link's modulation and received level allow.

On the replay, the agent forecasts each link at each window's close. At 10:03:10 the forecast for link-0041
crosses the risk threshold, and the agent steps the link from qam-256 to qam-64, verified at the device state's
next poll, nearly 80 s before the outage of nearly three minutes the recording shows without the agent; the link
stays up through the fade. The agent passes local conformance.

## What the reference run found

- The example's audience of the Actuator was not the workload identity of the instance's Actuator: the token
  of every intent was refused at the last mile. The example is corrected.
- The Analytics Engine refuses most inputs of the example as stale: the freshness of the flow obs-links, PT2S,
  bounds the greatest age over the whole input set (Sections 10.1 and 10.2). While the input set held windows of
  60 s beside those of 10 s, the agent forecast at the minute's boundaries alone; with windows of 10 s alone
  (2026-12-15) it forecasts at each window's close, and the inputs that arrive before the window's set is
  complete are refused. A question for the owner (STATE.md).
- The Monitoring System's stale marker counted from the window's end alone: a poll every 15 s against a
  threshold of 5 s marked most windows of the radio counters stale. It now counts the source's period with the
  threshold.

## What is left for later items

The model, feature and source gateways of the logic, which the harness serves from the replay where a logic
reaches them through the request; a logic out of process on its socket under the harness; replays exported
from the Data Continuum as data products, pseudonymized across trust boundaries; the twin service of
`services/dt` behind the twin hook; the runtime configurations resolved from the descriptor by the agent host;
`u6g descriptor lint` (item 0.5) under the descriptor checks.
