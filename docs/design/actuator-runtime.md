# The Actuator runtime (item 1.7)

What the platform does around `Translate`, as the specification's Section 12 states it. The Actuator is the
only capability whose output leaves the platform; its logic only translates an intent into controller
commands, and the runtime runs everything else as a transaction persisted in the state store, so that a
restart resumes each open transaction where it stood ([FW] Chapter 7). The code is `u6g.act`; the tests are
`tests/test_act_runtime.py`.

| Module | Holds |
| --- | --- |
| `u6g.act.adapter` | the southbound adapter interface of Annex A.6, the range of accepted versions, the loading of an adapter by its catalog name |
| `u6g.act.settings` | the actuation settings, checked before the runtime starts |
| `u6g.act.readback` | the reads of the observed state through `VerifyRead` on the agent's Monitoring System, and their gRPC client |
| `u6g.act.engine` | the transaction engine: the workers of the targets, the steps, the retry table, closing and holding |
| `u6g.act.runtime` | the pre-gate of the capability pipeline with the last-mile check, the feedback of a refusal, and the correlated dry run's intent checked and translated with nothing submitted; every outcome on the outcome bindings and the domain's outcome stream |
| `u6g.act.gate` | the Actuator's checks of the activation gate: the model, the controller, the verification path, the rollback and the feedback route (`docs/design/agent-host.md`, The runtimes' sides of the checks) |
| `u6g.runtime.actions` | the parameters of an action type and what the enforced copy does to them, shared with the Decision Engine |

## What the runtime reads

- **The runtime configuration** (Annex B). Beside the stability controls, which give the rate limit per
  target, the **actuation settings** are added, resolved by the agent host from the descriptor's actuation
  function, action space and failure policy and from the catalog's controller binding and action types:
  - `binding` and `adapter`: the controller binding and its southbound adapter, as the binding's catalog entry
    names it (`module:attribute`);
  - `versions`: the controller interface versions the descriptor accepts (`>=7.0 <8.0`);
  - `audience` and `issuers`: the Actuator's workload identity, which every token names, and the fabric
    endpoints whose tokens it accepts, each with the file of its key set;
  - `unresolvedAfter`: the actuation timeout; `maxConcurrentTargets`: the targets in transaction at once;
  - `actions`: per action type, its object class, its parameters with their bounds, the operations of the
    binding it may use, its preconditions, its verification (method, window and the predicate the observed
    state must meet), whether it is idempotent, whether it declares a rollback, and the ceiling of an action
    type declared unverifiable;
  - `readBack`: the address of the FlowService of the agent's Monitoring System, which serves `VerifyRead`;
  - the failure policy of Section 4.3: `retry` (attempts, window, backoff, and its precondition, `readBack`
    or `direct`), the behavior after a submission without an answer (`unresolved`: `readBackAndDecide` or
    `holdAndEscalate`), after an acknowledgement that stays unverified (`unverified`: `retryWithReadBack`,
    `holdAndEscalate` or `rollback`), after a terminal failure (`terminal`: `hold` or `rollback`), and the
    escalation target.

  The runtime refuses to start on settings it could not enforce: no input of intents or output of outcomes,
  a verification without its window or its predicate, an unverifiable action type without its ceiling, a predicate or precondition that names a
  parameter the action type does not set, an action type or an issuer twice, a stability control for an
  action type the Actuator does not execute, a zero timeout.
- **The enforced copy**: the authority state, the control scope, the narrowed bounds, the holds and the live
  grants.
- **The observed state**, read through `VerifyRead` on the FlowService of the agent's own Monitoring System
  (Section 9.6, Annex A), which reads the target through its sources and publishes each reading as an
  observation, the evidence the Data Continuum keeps: the metrics the preconditions name before a submission,
  the metrics the predicate names after one, and both again in a read-back. A metric is named as a condition
  names it, by the last part of its catalog identity.
- **The state store**: the queue of each target, the transaction holding it and its record, the rate
  allowance, the last execution, the intents received and the tokens used.

## Reception and the last-mile check

The capability pipeline's ingress checks origin, structure, generation and schema; a token of another form
than a compact JWS fails the intent's schema there. Then the pre-gate:

1. **A repeat.** Delivery is at least once: the first delivery of an intent is recorded until its validity
   ends, and a repeat is dropped without a feedback or a fault.
2. **Presence of a verdict.** An intent without a verdict and its token is refused (`ACT-LAST-MILE`,
   `refusedToken`).
3. **The authority.** An unknown copy refuses with `PRE-AUTHORITY-UNKNOWN`. The closed-loop states execute;
   the advisory state executes an intent that carries its approval reference; the other states refuse with
   `PRE-AUTHORITY-STATE`. Neither counts a fault of the agent.
4. **The action space and control scope of the enforced copy** (Section 12.5): a declared action type, its
   parameters exactly, each within its bounds as the authority narrows them, every target once, in the scope
   of its object class and with no parameter held; for an action type declared unverifiable, every target
   listed in a live grant. A failure refuses with `ACT-LAST-MILE` and counts `refusedCommand`.
5. **The token**, by `u6g.fabric.token.check_token`: the signature against the issuing endpoint's key set,
   the audience, subject and generation, a permitting verdict, the intent's digest, action type and targets,
   the expiry, a live grant where the token names one, and its first use, recorded in the state store until
   the token expires, so a restart remembers it. A failure refuses with `ACT-LAST-MILE` and counts
   `refusedToken`.
6. **One transaction per target** ([FW] 7.6, Section 12.4): the intent is queued on the queue of each of
   its targets, and each target's transaction closes with its own execution feedback.

A refused intent that carries its correlation receives an execution feedback for each target, with the
outcome `rejected`, the reason code and no submission time, so the Decision Engine learns that nothing was
applied. Where the state store cannot be reached, the pre-gate raises `StoreUnavailable`: the intent is left
unconsumed, and its binding delivers it again.

## The transaction

A worker claims the head of a target's queue; distinct targets run in parallel up to
`maxConcurrentTargets`. The claim records the transaction in the state store with the intent, and every
step writes the record before it acts, so a restart reads where the transaction stood. The transaction's
identity is the identity of its feedback.

| Step | What the engine does |
| --- | --- |
| Claimed | refuses an intent whose validity ended in the queue (`ACT-EXPIRED`) |
| Prepared | checks the controller's interface version against the accepted range (`ACT-BINDING-VERSION`); reads the target through the adapter as the rollback snapshot, a controller silent beyond `unresolvedAfter` closing with `ACT-TIMEOUT`; evaluates the preconditions over the snapshot's attributes, the latest readings of the metrics they name and the intent's parameters, a Monitoring System without an answer leaving them not known to hold (`ACT-PRECONDITION`); reserves the rate allowance, and for an unverifiable action type the catalog's ceiling (`ACT-RATE`); calls `Translate` within the capability's deadline and refuses a command that maps to no operation the action type may use or to another target, and an answer without a command (`ACT-UNMAPPED`, `unmappedCommand`); a failure or overrun of `Translate` closes the same way and counts `logicError` or `deadlineOverrun` |
| Submitting | records the attempt and its time, then submits through the adapter with the idempotency key `<transaction>-<attempt>`, within `unresolvedAfter`; reports each execution as it occurs |
| Verifying | by the declared method within its window from the submission: readings through `VerifyRead` of the metrics the predicate names, from the submission on, each call waiting for a reading newer than the last one read, or a controller query where the binding's state reflects the device; an action type declared unverifiable closes as `acknowledgedUnverified` with `ACT-UNVERIFIED` by construction ([FW] 3.5.8) |
| Held | the state cannot be established, or the declared behavior holds: the target's queue stays blocked, the condition escalates to the declared target, and a provisional feedback reports `unresolved` with `ACT-HELD` (`final: false`) |
| Rolling back | a transaction of its own from the snapshot: translated, submitted with the key `<transaction>-rollback` and verified like the first; it closes `acknowledgedUnverified` with `ACT-ROLLED-BACK` and the restored configuration as `applied`; a rollback that cannot be translated, is refused or is not established holds the target |
| Closing | records the outcome and the feedback; records an applied execution as the target's last (its time, the parameters applied, and the direction along the first parameter, zero for a rollback), which the Decision Engine's cooldown and reversal hold read; publishes the feedback; releases the target and removes the record |

A feedback that fails its schema is counted (`POST-CONTRACT`) and kept back; an intent without its
correlation closes without a feedback, and the event is reported.

## Retry, read-back and rollback (Section 12.3)

| After | The engine |
| --- | --- |
| Rejected | retries under the declared policy (attempts, window, backoff) with the next attempt's key; then closes `rejected` with `ACT-REJECTED`, nothing applied |
| No answer within `unresolvedAfter`, or a fault of the binding | under `holdAndEscalate`, holds the target at once; under `readBackAndDecide`, reads back: the predicate met verifies (`ACT-OK`); a reading that shows the command did not apply allows a retry, and after the last attempt closes `rejected` with `ACT-TIMEOUT`; no reading holds the target and escalates |
| Acknowledged, unverified | under `retryWithReadBack`, for an idempotent action type only: reads back first where the retry's precondition is `readBack`, or retries at once where it is `direct`; under `rollback`, rolls back from the snapshot where the action type declares one; otherwise holds |
| Terminal failure: the attempts spent and the read-back showing the command not applied | under `rollback`, where the action type declares one: rolls back from the snapshot; otherwise holds |

A read-back reads through `VerifyRead` from the moment it starts, or queries a controller whose state
reflects the device, and ends at the first definite reading or at the verification window; each read-back is
reported with what it found, as the operator's view of a held target lists the read-backs attempted. The engine is
the only party that submits, and it stops at the declared attempts. A command against a state that cannot
be established is retried by no policy: a transaction resumed in its submitting step, whose command may or
may not have reached the controller, reads back first, like a timeout; when the reading shows the command
did not apply, it submits again as the same attempt, with the same idempotency key, so that the controller
applies it at most once.

## Resumption after a restart

On start the runtime lists the targets with a queue or a transaction holding them and starts their workers.
A held transaction stays held. A transaction resumes by its recorded step: claimed and prepared from the
start of preparation, keeping a rate allowance it already reserved; submitting by read-back; verifying until
its window from the recorded submission ends; rolling back by read-back of the rollback; closing by
publishing its recorded feedback again under the same transaction identity, so a consumer recognizes the
repeat. A transaction holding a target without its record is released, and the event is reported. A worker
that loses the state store, or meets an error, stops, and comes back to the record after an interval.

## What the runtime reports

Beside its faults, the runtime reports `ActuationEvent`s: a refusal with its reason code, a repeat dropped,
an intent queued, each submission, each closure, each hold with its escalation target, a resumption, an
orphaned holder, a feedback without its correlation, and a lost state store. A refusal, a hold, an orphaned
holder released and each closure with its outcome go to the agent host's `ReportEvent`, with the faults
(`docs/design/agent-host.md`, The runtimes' events); the others stay in the runtime's telemetry.

## Change requests

- The runtime configuration gains the actuation settings (Annex B), with the address of the Monitoring
  System that serves the Actuator's reads.
- The FlowService of Annex A takes its first form, `proto/u6g/binding/v1/binding.proto`, with `VerifyRead`:
  the target, the metrics by name, the moment the readings start from and the wait, answered with one
  observation per metric read and the metrics without a reading (provisional; the streams of the flows and the
  calls `Intent` and `Probe` follow with the binding manager).
- The state store gains the record of a transaction, `txn:<transaction>` (Section 13.1), written by
  `txq_claim` with the claimed intent and by the engine at each step, so that a restart resumes the
  transaction; `txq_release` removes it.
- Four codes for outcomes the specification names without one: `ACT-EXPIRED`, `ACT-PRECONDITION`,
  `ACT-RATE` and `ACT-UNMAPPED` (Annex C).

## What is left for later items

The sweeper of missing feedback, an operator's resolution of a held target, the Actuator of a global agent
(Section 12.7), and one admission script for the record
of a repeat and the queue: a store lost between the two leaves an intent unqueued, which the sweeper of
missing feedback reports. The engine runs as one process for each instance, as the descriptor's single replica
of the Actuator: a second replica would resume the transaction the first one runs, and replicas wait for a
lease on each target. The TeraFlowSDN adapter and the fault proxy of the lab are item 0.7's
(`docs/design/controller-path.md`).
