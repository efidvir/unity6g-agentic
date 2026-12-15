# The Decision Engine runtime (item 1.6)

What the platform does around `Decide`, as the specification's Section 11 states it: the pre-gate before
the logic runs, the post-gate on each proposal, mediation with the conflict fabric, the budget of
re-decisions and advisory routing. The logic proposes; the runtime decides what leaves. The code is
`u6g.de`; the tests are `tests/test_de_runtime.py`. At the activation gate the Decision Engine runs the model
check and the conflict check, the fabric endpoint's `Health` and a dry run per action type; it ends the feedback
route and the correlated dry run, whose messages in the gate's trace it keeps apart from its own decisions
(`docs/design/agent-host.md`, The runtimes' sides of the checks; `tests/test_gate_runtime.py`).

## What the runtime reads

- **The runtime configuration** (Annex B). The gates (`degradedEvidence`, `lowConfidence`,
  `redecisionBudget`), the stability controls per action type, the declared reason codes and the fabric
  endpoint were there already. The **decision settings** are added, resolved by the agent host from the
  descriptor's decision function, action space and failure policy, as the analytics settings were for an
  Analytics Engine:
  - `contract`: the intent flow's contract;
  - `consumes`: the insight types the logic requires, and `maxInputStaleness`, the input flow's freshness;
  - `objectives`: the agent's objectives by name, in rank order;
  - `actionSpace`: per action type, its object class and its parameters, each with the key it has in the
    intent's payload, the control parameter it sets, and its bounds (`enum`, or `min`, `max`, `step`);
  - `constraints`: the conditions the agent holds itself to, each with its id;
  - `maxIntentValidity` and `urgencyLevels`;
  - `policy`: the declared responses to an unavailable insight and to an unresolved conflict, and the
    safe intent: an action type, the parameter it steps, the step and its reason code.
- **The enforced copy**, every cycle: the authority state, the control scope by object class, the bounds
  narrowed below the action space, the live grants, and the parameters withdrawn by holds.
- **The state of the controlled objects**, through a state source. An object's state holds the current value
  of each control parameter under the last part of the parameter's catalog identity (`modulation-profile`),
  and its metrics by name (`capacity`), as a condition names them. Where the agent realizes its Monitoring
  System, the runtime reads it by `ReadState` on that Monitoring System's flow port (`u6g.de.states`; decision
  of 2026-12-13): the latest reading it holds of each metric of each target, at once and unpublished, and the
  current value of each control parameter whose catalog entry reads it back by the Monitoring System's
  observation, from that metric (the device state's adapter reads the modulation the device runs). The agent
  host writes the address and the metric of each parameter into the configuration (`decision.stateRead`).
  The state was observed at the oldest reading it rests on; a target without a reading is unknown, and a read
  the Monitoring System refuses or does not answer leaves every target unknown, so the checks that need the
  state fail. Where the agent realizes no Monitoring System, the site gives the state source.
- **The state store**: the rate limits, the cooldowns and reversal holds, and the budget of re-decisions.

The runtime refuses to start on settings it could not enforce: a missing gate, a response outside
`noAction`, `safeIntent` and `advisory`, a response that selects a safe intent the descriptor does not
declare, a safe intent outside the action space, a parameter with both permitted values and a range or a
range without its ends, a stability control outside the action space, no fabric endpoint, no declared
reason code, no output binding of the intent flow.

## Changes to the shared pipeline

The capability pipeline of item 1.1 gains three things, each optional so the other capabilities stay as
they are:

1. A gate may return an awaitable; the pipeline awaits it. The Decision Engine's gates read the state
   store.
2. A pre-gate may answer with a response of its own: `GateDecision.respond(response)` hands the pipeline a
   response the runtime formed itself (a safe intent), and the post-gate, egress and mediation apply to it
   as to the logic's. No call of the logic is counted in its latency.
3. A **mediation stage** between stamping and publication: each stamped output goes to the stage, which
   returns the documents to publish (none, the intent with its verdict, or the intent as modified); the
   pipeline validates each against its flow's schema again before it publishes.

The fault log counts conformance faults by kind beside the faults by reason code, so that a proposal
suppressed for its contract counts `suppressedIntent` in a Decision Engine.

## The pre-gate

In this order. A feedback message holds its cycle and reaches the logic with the next call; a final
outcome of an intent the runtime formed updates the budget (below). An unknown authority refuses with
`PRE-AUTHORITY-UNKNOWN`; admitted, monitoring only, suspended and terminated refuse with
`PRE-AUTHORITY-STATE`; advisory invokes the logic and marks the cycle advisory. Objectives whose budget is
spent leave the request (`PRE-BUDGET`), and all of them spent refuses the cycle. An insight produced
outside its model's validity leaves the input set (`PRE-MODEL-INVALID`, reported once per insight), and
so does an input older than the input flow's freshness.

Then three checks, each with its declared response: degraded evidence (`PRE-DEGRADED-EVIDENCE`: an input
with a degraded flag or coverage below the minimum), an unavailable insight (`PRE-UNAVAILABLE-INSIGHT`: no
fresh insight of a required type) and low confidence (`PRE-LOW-CONFIDENCE`). They are evaluated apart, so
that a model confident on degraded evidence still meets the first ([FW] 6.7). The first response other
than `advisory` decides: `noAction` refuses, `safeIntent` answers with the safe intent; `advisory` marks
the cycle and the next check runs.

The **safe intent** is formed on each subject of the evidence concerned that lies in the control scope:
one intent per target, the declared parameter stepped from its current value along its scale (its
position among the permitted values, or its step within its range), the other parameters at their current
values. Its urgency is the lowest, its validity the longest declared, and its rationale names the evidence
of its target, the first open objective, every declared constraint and the declared reason code. A target
whose current value is unknown, or whose step would leave the bounds, gets none; with no target left, the
response is `noAction`.

## The post-gate

Each proposal passes the checks of Section 11.3 in their order, and the first that fails suppresses it
with its reason code:

1. the contract (`POST-CONTRACT`): the proposal as an intent, with the platform's fields in their form,
   against the intent schema; a proposal without its rationale fails here;
2. the action space and its bounds (`POST-BOUNDS`): a declared action type, exactly its parameters, each
   within its bounds as the authority's narrowed bounds restrict them, and an urgency within the declared
   levels; then the control scope (`POST-SCOPE`): every target in the scope of the action's object class,
   no parameter withdrawn by a hold;
3. the constraints (`POST-CONSTRAINT`), on the current state of every target; a constraint that is not
   known to hold fails;
4. the rationale (`POST-RATIONALE`): evidence among the inputs supplied (some evidence where any was
   supplied), objectives of the agent, declared constraints, a declared reason code;
5. the validity window (`POST-BOUNDS`): longer than zero, within the longest declared;
6. the stability controls (`POST-STABILITY`), against the state store and without reserving: the rate
   limit per target, the cooldown and the reversal hold from the last execution the Actuator recorded, and
   the largest step. The largest step applies to each parameter of the action on its scale (positions
   among the permitted values, units of a range), narrowed by the step of an authority's bound; the
   direction of an action is that of its first parameter. A target whose current value is unknown fails
   where a largest step or a reversal hold is declared: the gate holds only on what it knows.

A suppressed proposal of the logic counts the conformance fault `suppressedIntent` and is reported. Each
candidate of a proposal passes the checks of its content (2, 3 and 6); a candidate that fails is dropped
and counted, and the intent keeps the others. A safe intent the runtime formed is reported when
suppressed and counts no fault of the agent.

Then the budget: an intent for an objective whose last final outcome failed takes one unit of its budget
in the store; a spent budget suppresses it with `PRE-BUDGET`, which counts no fault of the agent. An
unreachable state store suppresses the proposal (`POST-STABILITY`) or refuses the cycle (`PRE-BUDGET`):
a runtime that cannot read its counters emits no decision.

## The budget of re-decisions

A final outcome `rejected`, `acknowledgedUnverified` or `unresolved` of an intent the runtime formed flags
its objective; `acknowledgedVerified` clears the flag; a provisional outcome changes nothing. While the
flag stands, every intent formed for the objective counts as a re-decision. When the count within the
window reaches the maximum, the event `ObjectiveUnachievable` is reported once (BUDGET_EXHAUSTED, naming the
objective), and decisions for the objective stop until the window lets the count fall. Each conflict the
fabric leaves unresolved, a submission without a verdict in time or with the fabric out of reach, is reported as
MEDIATION_UNRESOLVED with the response the runtime took, for evaluation's unresolved-conflict rate. The count lives in the state store and survives a
restart of the runtime; the flags live in the runtime's memory, so a restart forgets which objectives
await a verified outcome until the next outcome arrives.

## Mediation

Until the screening basis is served (item 2.4) the client submits every intent, and local authorization by
envelopes and policies comes with item 2.5. The client submits the stamped intent with a deadline of the
fabric's mediation deadline, shortened to the intent's remaining validity.

| Answer | The client |
| --- | --- |
| allow, with its token | writes the verdict, the token, a correlation and the trace context, and publishes |
| modify, with its token | takes the modified intent when its envelope is the submitted one (the fabric modifies the content alone) and its content passes bounds, scope, constraints and stability; publishes it with the verdict; any other modification counts as a denial |
| defer | keeps the intent and submits it again at `retry_at`, within its validity; the authority, bounds, scope, constraints and stability are checked again first |
| deny, an allow or modify without its token, a verdict of no kind, no answer in time, the fabric unreachable, a deferral beyond the validity | the declared response to an unresolved conflict: `defer` (submit again after the mediation deadline, doubling with each attempt up to 30 s, within the validity), `safeIntent` (the safe intent on the same targets, mediated once) or `abandon` |
| a refusal: `GEN-STALE`, `FAB-NOT-REGISTERED`, `FAB-IDENTITY`, `FAB-MALFORMED` | reports it and drops the intent |

Mediation fails closed: only a permitting verdict with its token publishes an intent.

## Advisory routing

In the advisory state, or under the `advisory` response, each stamped intent goes to the agent host's
approval service as a recommendation, with its explanation, and nothing is published. An approval arrives
with its reference; the runtime forms the intent again (a new identity, the approval reference in its
envelope, its validity kept), checks its content against the current authority and state, and mediates
it. A decline, an expiry, an approval after the validity ended, or an authority that emits no decision
drops it. The intent envelope gains the platform field `approval` for the reference. A safe intent formed
for an approved intent while the authority is advisory was approved by nobody: it goes to approval as a
recommendation of its own, and an intent formed with another content carries no earlier approval.

The runtime forgets each recommendation whose validity ended without a decision reaching it, as it
recommends the next, since no approval can follow it any more: the approval service forgets it too, and one
that restarted holds none. The process that hosts the runtime follows the service's decisions from its start
(`docs/design/runtime-process.md`), and the agent host serves them (`docs/design/agent-host.md`, The approval
service).

## What is left for later items

The screening basis and its invalidation (2.4), action envelopes and distributed policies (2.5), staged
rollout, the model, feature and tool gateways, the context-broker state source, the flags of failed
outcomes in the state store, and the fabric out of reach reported as a binding fault. The suppressions and the
budget's exhaustion go to the agent host's `ReportEvent` with the faults (`docs/design/agent-host.md`, The
runtimes' events).
