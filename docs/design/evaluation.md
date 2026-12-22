# Evaluation and assurance (item 1.13, Section 16.4)

Evaluation, `u6g-eval` in each AI/ML domain, holds an agent's authority between its cycles ([FW] 5.3.3): from the
outcome streams, the agent hosts' lifecycle and conformance events, the fabric's verdict statistics and the
DMOs' reports on delegations, it decides each objective's status, summarizes the outcomes of each window,
requests a demotion on a breach and decides a promotion where the declared criteria hold, and reports assurance
to the requester ([FW] 9.5). Evaluation recommends; the owning DMO, or the owning AI/ML domain for a global
agent, applies a lifecycle operation, and the registry's records carry its decisions on authority
(`docs/design/agent-host.md`; `u6g_registry.registry.Registry.decide`).

## What is built

### The objective status (`u6g_eval.objectives`)

Over its window, an objective's KPI is met, at risk or not met, from the samples of the KPI within the agent's
scope; the worst sample on each side the objective holds decides:

| Direction | Met | At risk | Not met |
| --- | --- | --- | --- |
| `holdBelow` T, margin m | every sample at or below T - m·\|T\| (T(1 - m) for a positive T) | the highest above that and at most T | the highest above T |
| `holdAbove` T, margin m | every sample at or above T + m·\|T\| | the lowest below that and at least T | the lowest below T |
| `holdWithin` [min, max], margin m | every sample within [min + m·\|min\|, max - m·\|max\|] | outside that band, within [min, max] | outside [min, max] |

`minimize` and `maximize` with a target value are the holds of it. An objective without its at-risk margin has
no band at risk; a window with no sample of the KPI is `unknown`; a target bound at instantiation takes the
value the instantiation bound. An objective whose status cannot be decided (no direction of the five, no
target value, a holdWithin without its min and max or with its min above its max, a margin below 0, a bound
target with none bound) is refused with every problem.

### The KPI's samples (`u6g_eval.samples`)

An objective's KPI names, in its catalog entry from version 1.1.0, the metric its samples are read from and how
a window's value is formed from them (`samples`, `schemas/catalog/kpi.schema.json`; the owner's ruling of
2026-12-22). The samples are the observations of that metric on the domains' observation streams,
`u6g.observations.<domain>`, for the objects of the agent's control scope; an observation counts in the window
(start, end] its `envelope.times.windowEnd` falls in.

| Formation | A window's value for each object | KPI |
| --- | --- | --- |
| `availability` | 1 - the seconds its samples count / the seconds of the window | `kpi/link-availability@1.1.0`, from the radios' unavailable seconds (`transport/metric/unavailable-seconds@1.1.0`, one sample per completed performance monitoring interval) |
| `planRatio` | the mean of its samples / the object's plan for the KPI | `kpi/link-capacity-ratio@1.1.0`, the capacity (`transport/metric/capacity@1.2.0`) against the plan the site's settings give it |

The plans are the site's, in the AI/ML domain's configuration (`evaluation.plans`, each an object, a KPI and a
value above zero, a KPI's plan of an object given once). An object without an observation in the window, or
without its plan for a `planRatio`, gives no value, and a window without a value leaves the objective `unknown`.
The log keeps the evaluation's span, one observation for each metric, object and window end, and a record
without its metric, object, number and window end is refused and counted.

The tests (`tests/test_eval_samples.py`): a record read as its metric and observation, and the records refused
with what they lack; the log's repeats, its span by the wall clock and its windows; each formation, an object
without its plan and a formation of another name refused; the reader's counts, on past a refused record; and
the property test `test_fw_9_5_availability_is_one_minus_the_unavailable_share_and_a_second_more_never_raises_it`.

### The outcome summary (`u6g_eval.summary`)

The summary of a window [start, end) counts:

- the final outcomes by kind (`acknowledgedVerified`, `acknowledgedUnverified`, `rejected`, `unresolved`), the
  unverified and the unresolved apart, as they are the outcomes that would otherwise present as success. An
  outcome marked provisional (`final` false) counts for nothing, as its final outcome follows, nor does the
  activation gate's synthetic outcome (`ACT-GATE`), with nothing applied;
- the time from submission to outcome, its nearest-rank percentiles 50 and 99;
- the fabric's verdicts on the agent's submissions (`allow`, `modify`, `defer`, `deny`, and `unresolved` where it
  gave none within the mediation deadline or could not be reached), with the deferral rate and the
  unresolved-conflict rate over the submissions; a deny is a conflict resolved against the agent;
- the conformance faults of the agent's runtimes by their kind of Annex C.3, and the deadline overruns.

A rate or a latency over nothing is `None`: nothing shows it.

### The outcome stream (`u6g_eval.outcomes`)

Each Actuator publishes the execution feedback of each transaction it closes on its domain's outcome stream,
`u6g.outcomes.<domain>`, keyed by the agent's instance (Section 14.4; `u6g.stream.records`). Evaluation keeps
each instance's final outcomes, the outcomes its summaries count:

- A record holds the instance as its key, the execution feedback as its value and the producer's generation in
  its header `u6g-generation`; its feedback names the same instance and generation. A record that is no such
  record is refused with what it lacks (`OutcomeRecordRefused`), counted and logged, and the reading goes on.
- The log (`OutcomeLog`) keeps each transaction once, with its generation: the stream delivers at least once,
  so a feedback delivered again counts once. A repeat with another outcome or another generation is a
  conflict, as a transaction closes once: the first stays, and the conflict is counted and logged. A
  provisional outcome and the gate's synthetic one count for nothing, as in the summary.
- The log keeps its span, `keep_s` back from the wall clock: the longest window evaluation evaluates. It
  forgets what lies further back, and an outcome delivered after its time has left the span is past. A window
  [start, end) of the log gives an instance's outcomes of one generation or of all, in the order of their
  times.
- The reader (`OutcomeReader`) follows the topic into the log and counts what it reads: kept, repeats,
  conflicts, past, uncounted and refused. Its records come from the stream layer's Kafka (`KafkaRecords`): a
  consumer of each of the topic's partitions apart from any consumer group, as the log is held in memory,
  which reads again from the first record of the span on each start, by the records' times, a partition with
  no record as recent from its end. A topic the stream layer does not hold, or a stream layer it cannot reach,
  is `StreamUnavailable`.

### Promotion, the assurance state and the report (`u6g_eval.assurance`)

The owner settled the open points below on 2026-12-13 as proposed (decision log). A grant carries the promotion
criteria beside its demotion thresholds where the AI/ML domain's policy names them (`GrantClaims.promotion`,
written by admission from `policy.promotion`): a window, the least final outcomes, the greatest share of unverified
and unresolved outcomes and the greatest unresolved-conflict rate.

- **Promotion** (`promotion_of`): the copy rises one state along monitoringOnly, advisory, closedLoopReduced,
  closedLoopFull, up to the grant's ceiling, where over the criteria's window every objective is met, the runtimes
  report no conformance fault, the final outcomes are at least the least, and the unverified share and the
  unresolved-conflict rate are at most their bounds. Each criterion that does not hold is named. A criterion over
  nothing holds nothing: a window without a verdict of the fabric shows no unresolved-conflict rate and promotes
  nothing; an agent without objectives, admittedNotActive (the activation gate's), suspended and terminated (an
  operator's) are not promoted.
- **The assurance state** (`assurance_of`), the first that holds: failed, an objective not met whose budget of
  re-decisions was spent within the window (the Decision Engine's PRE-BUDGET); unsafe, the copy suspended;
  restricted, the copy below the grant's ceiling; degraded, an objective at risk or not met; observe, an outcome
  unverified or unresolved or a conformance fault; healthy.
- **The report** (`report_of`): `AssuranceReport` of `schemas/bus/assurance-report.schema.json`, the payload the
  registry's relay publishes on the agent's topic: the window, the state, each objective's status, the final
  outcomes by kind with the percentiles of their latency, the fabric's verdicts with the deferral and
  unresolved-conflict rates, the conformance faults by kind, the deadline overruns with the miss rate and the
  jitter where the runtimes' events give the cycles and their latencies (null otherwise), and the authority
  changes within the window in their order. No measurement series.

The tests (`tests/test_assurance.py`): a promotion where every criterion holds, a share at its bound; each
criterion that does not hold named; criteria without what they hold refused; the assurance state, rule by rule
and in its order; the report's five items, a quiet window's nulls, more overruns than cycles refused; and the
property test `test_fw_9_5_a_worse_item_worsens_the_assurance_state_or_keeps_it`. `tests/test_admission.py`: the
grant carries the criteria where the domain names them.

### The runtime events (`u6g_eval.events`)

The agent host publishes each runtime event it counts on the domain's topic of runtime events,
`u6g.events.<domain>`, keyed by the instance (`docs/design/data-continuum.md`). Evaluation keeps what its windows
count: the conformance faults by their kind of Annex C.3 and the deadline overruns, for the summary's runtime
faults; the submissions the fabric left without a verdict (MEDIATION_UNRESOLVED, which the Decision Engine reports
for each unresolved conflict), as the summary's unresolved verdicts; the objectives whose budget of re-decisions
was spent (BUDGET_EXHAUSTED, naming the objective), for the assurance state's failed. A record that is no event
of the topic (its key and the event naming two instances, its headers and the event two generations or two
identities, no kind, a time without its offset) is refused with what it lacks, counted and logged. The log keeps
each event once by its identity over its span, as the outcome log does; an event of another kind counts for
nothing. The reader follows the topic through `KafkaRecords`.

The tests (`tests/test_eval_events.py`): the AuthorityService hands each event it counts once to the stream; the
publisher sends each event at least once and in order through a loss of the stream layer, and drops the oldest
beyond what it keeps; the Decision Engine's unresolved conflict and spent budget as their events; the log's
counts and windows; the records refused; and the property test
`test_fw_9_5_the_log_counts_each_event_of_its_window_once_however_often_and_in_whatever_order_it_comes`.

### The fabric's verdicts (`u6g_eval.verdicts`)

The fabric endpoint publishes each verdict it gives on a submission on the domain's topic of verdicts,
`u6g.verdicts.<domain>`, keyed by the instance (`docs/design/data-continuum.md`). Evaluation keeps each verdict
once by its identity over its span, of one generation or all; with the unresolved submissions the runtime events
give, they are the summary's verdicts, and so its deferral and unresolved-conflict rates. A record that is no
verdict of the topic is refused with what it lacks, counted and logged. The tests (`tests/test_eval_verdicts.py`):
the fabric endpoint hands each verdict on a submission to the stream, a dry run's left out; the publisher sends
each at least once and in order through a loss of the stream layer and drops one that forms no record; the log's
counts, generations and the summary's rates; the records refused; and the property test
`test_fw_9_5_the_verdicts_of_a_window_are_each_verdict_within_it_once_whatever_the_stream_delivers`.

### The service (`u6g_eval.service`, in the AI/ML domain's process)

Evaluation runs in the AI/ML domain's process beside admission and the registry (`u6g_aiml.evaluation`), where
the configuration names `evaluation`: the domains whose streams it reads on the stream layer of `config.bus`,
the window of its reports, how often it evaluates, the span its logs keep and the site's plans. Each domain's
four streams, `u6g.outcomes.<domain>`, `u6g.events.<domain>`, `u6g.verdicts.<domain>` and
`u6g.observations.<domain>`, are read into the logs from the span's first record at each start, and read again
after a loss of the stream layer.

An evaluation of an instance, at the generation the registry holds and over its window up to the evaluation's
time, takes the summary of its logs, the status of each objective its descriptor declares (the descriptor fetched
by the entry's reference and checked against its content hash, once per hash; each status from its KPI's
samples, `u6g_aiml.evaluation.SampledObjectives`, and unknown where the KPI's entry names no samples, where the
target is bound at instantiation, as no request carries the bound value yet, or where no object gives a value,
each logged once), and the authority, the state the registry holds, the grant's ceiling and the registry's
transitions of the generation. Its report goes to the registry, whose relay publishes it on the agent's topic as
AssuranceReport, addressed to the hosting domain, whole with its nulls, as its schema requires every field; a
report the bus does not take is logged, and the next evaluation reports again. Where the grant carries promotion
criteria, the promotion is judged over the criteria's window at the copy's current state, from the latest of the
window's start, the span the logs keep and the generation's last transition: where every criterion holds, the
registry decides the next state by an authority record, the decider `evaluation` and the summary its evidence, so
each state is held through a whole window before the next. A refusal of the registry is kept among the criteria
that do not hold.

Where an objective the instance declares was not met over the window, the demotion on divergence
(`u6g_eval.assurance.demotion_of`, DEM-DIVERGENCE) lowers the copy one state along the ladder, the registry
deciding it by an authority record with the cause `DEM-DIVERGENCE: <objectives> not met over <window> s` and the
summary its evidence with the reason code; a window that began before the copy's last change lowers nothing, so
each state is held through a whole window before the next, and advisory is the lowest it reaches, below which
the agent host's thresholds and an operator lower the copy. An objective at risk or unknown lowers nothing. The
owner left the threshold to the implementation (decision log 2026-12-22): an objective missed for a cause outside
the agent, a radio link's weather or the traffic, thus leaves it observed, its intents approved by an operator,
and the promotion criteria raise it again. A refusal of the registry is kept among what stopped the demotion,
and the evaluation records the demotion (`demotion`, null where no objective was not met).

The service evaluates each instance in a state of the ladder or suspended every period, and one at once for
`POST /v1/evaluations` (`schemas/eval/immediate-evaluation.schema.json`), which answers the evaluation
(`schemas/eval/evaluation.schema.json`); `GET /v1/evaluations/{id}` answers an evaluation by its identity and
`GET /v1/assurance/{instance}` an instance's latest. An instance admitted and not active, terminated, unknown or
of another generation is refused with every reason (409). The tests (`tests/test_eval_service.py`): the report of
a window from the logs, published on the agent's topic and kept; the authority changes; a promotion decided
where every criterion holds, and not again before the new state held a whole window; the criteria that do not
hold, a window shorter than the criteria's, a window beyond the logs' span and the registry's refusal kept among
them; the refusals and a round's instances; a report the bus does not take; the registry reporting the
generation it holds alone; the report whole on the bus; the evaluations kept; the demotion on divergence decided
by the registry, again after a whole window at the new state, and stopped at advisory; objectives met, at risk
and unknown lowering nothing, and the registry's refusal kept; and the property tests
`test_fw_9_5_a_promotion_raises_the_copy_one_state_up_to_its_ceiling_and_only_where_every_criterion_holds` and
`test_fw_9_4_divergence_lowers_one_state_per_whole_window_and_no_lower_than_advisory`.
`tests/test_aiml.py`: the readers of the configured domains, the HTTP routes, the declared objectives fetched
once per hash and refused for another hash, the sampled objectives met, at risk and not met from the scope's
objects and the site's plans, unknown for a KPI of version 1.0.0, a bound target and an object without its
plan, a plan given twice refused, and a reader that lost the stream layer reading again.

The dashboards' gauges come from the latest evaluation of each instance (`instrument`): `u6g_objective_status`,
1 for each objective's status with its `kpi`, and `u6g_assurance_state`, 1 for the instance's assurance state,
each with the instance and its domain; the AI/ML domain's process exports them over OTLP with its spans to the
node's Collector of its configuration's `telemetry`.

The tests (`tests/test_evaluation.py`): each direction at the edges of its bands, the holds of minimize and
maximize, no band without a margin, a negative target, unknown without a sample, a bound target, and the
objectives refused with their problems; an outcome read from its feedback, a provisional one and the gate's left
out; a window's summary, an empty window, its refusals and the percentiles; and the property tests
`test_fw_9_5_the_status_held_above_mirrors_held_below_and_a_sample_more_only_keeps_or_worsens_it` and
`test_fw_9_5_the_summary_counts_each_record_of_its_window_once_and_none_outside_it`.

The tests of the outcome stream (`tests/test_eval_outcomes.py`): a record read as its instance, generation and
outcome, and the records refused with what they lack; the log's repeats and conflicts, its span by the wall
clock and its windows; the reader's counts, on past a refused record, and the records of an Actuator's outcome
publisher read as they are; the Kafka records from the first record of the span on each partition, and the
topic not held, a failure while reading and a broker out of reach; and the property test
`test_fw_9_5_the_log_holds_each_outcome_of_its_span_once_however_often_and_in_whatever_order_it_comes`.

## The open points, as the owner settled them on 2026-12-13

1. Where an agent's promotion criteria are declared: the grant, beside its demotion thresholds (as decided for
   them on 2026-12-08), the descriptor, or the AI/ML domain's configuration. Proposed: the grant, a claim
   `promotion` with its window and criteria: each objective met over the window, no conformance fault, the
   share of unverified outcomes and the unresolved-conflict rate at most a bound, and at least a number of
   final outcomes.
2. How evaluation reads the agent hosts' events (the conformance faults, the overruns, the authority changes)
   and the fabric's verdict statistics: the agent host and the fabric endpoint publish them on the domain's
   stream layer, beside the outcome stream, or evaluation reads them from each over an interface of its own.
   Proposed: the stream layer, a topic of runtime events and one of verdicts per domain.
3. The AssuranceReport: Section 17.6 names its content (objective status, outcome summary, authority changes,
   conflict and deferral rates, deadline-miss rate and jitter, and no measurement series) and its sender, the
   DMO on the agent's topic, relayed to the requester, while Section 16.4 has evaluation report assurance.
   Proposed: evaluation assembles each report and the registry's relay publishes it on the agent's topic, its
   schema in `schemas/bus` with the five items of [FW] 9.5.
4. The assurance state of [FW] 9.5 (healthy, observe, degraded, restricted, unsafe, failed) from the five items.
   Proposed: failed where an objective is not met through the window and the budget of re-decisions is spent,
   unsafe where the copy is suspended, restricted below the declared authority, degraded where an objective is
   at risk or not met, observe where an unverified or unresolved outcome or a conformance fault occurred, and
   healthy otherwise.
5. The KPI's samples: the observations of the KPI's metric on the domain's observation stream, for the objects
   of the agent's scope.

## What follows

The targets bound at instantiation, once a request carries the bound value, and the reference descriptor's
objectives on the KPIs' versions 1.1.0, with which its availability is decided. EvaluationRequest on the agent's
topic, and the service's own process and chart once it parts from the AI/ML domain's.
