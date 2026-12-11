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

## Open points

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

The reader of the observation stream, the requests of demotion and the decisions of promotion through the
registry, the assurance reports, `POST /v1/evaluations` and the service's process and chart, once the open
points are settled.
