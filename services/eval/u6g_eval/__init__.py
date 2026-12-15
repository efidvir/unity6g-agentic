"""The evaluation function and assurance records of an AI/ML domain (specification Section 16.4; [FW] 9.5;
docs/design/evaluation.md).

- u6g_eval.objectives: an objective's status over its window, met, at risk or not met, from the samples of its
  KPI.
- u6g_eval.summary: the outcome summary of a window: the final outcomes by kind, the unverified and the
  unresolved apart, the time from submission to outcome, the fabric's verdicts with the rates of deferrals and
  of unresolved conflicts, and the runtimes' conformance faults and overruns.
- u6g_eval.outcomes: the outcome stream as evaluation reads it: each instance's final outcomes, each
  transaction once, over the span of the longest window, read from the stream layer.
- u6g_eval.assurance: the promotion the grant's criteria give, the assurance state of [FW] 9.5, and the
  AssuranceReport of one instance over one window.
- u6g_eval.events: the runtime events as evaluation reads them from the domain's topic of runtime events: the
  conformance faults and overruns, the conflicts the fabric left unresolved and the budgets spent.
- u6g_eval.verdicts: the fabric's verdicts on each instance's submissions, from the domain's topic of
  verdicts."""
