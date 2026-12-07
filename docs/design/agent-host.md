# The agent host (items 1.9 and 1.10)

The agent host realizes each agent in its domain, proves it at the activation gate, serves its enforced
authority copy, demotes it on evidence and applies every lifecycle operation (specification Section 15). Item
1.9 is done when sequence 19.2 realizes the agent all or nothing and termination leaves the resolved
configuration empty; item 1.10 when the nine checks of the gate run with evidence, demotion applies at once,
holds withdraw scope and approvals reach the runtime.

This first part holds the custom resources and the runtime configuration the agent host writes for each
capability. Realization, the binding manager's selection, the operator, the gate, the enforced copy's service,
demotion, holds and approvals follow.

| Piece | Where |
| --- | --- |
| the custom resources and their definitions | `services/agenthost/u6g_agenthost/crds.py`, written to `crds/` |
| the runtime configuration of each capability | `services/agenthost/u6g_agenthost/configuration.py` |
| the tests | `tests/test_agenthost.py` |

## The custom resources

API group `agents.unity6g.io`, version `v1alpha1`, namespaced, as Annex A.4 has them: `AgentInstance`,
`Capability`, `Binding`, `AuthorityCopy`, `Hold` and `Delegation`. Each definition carries its fields as a
validated OpenAPI schema, a status subresource the operator alone writes, short names and printer columns. The
definitions under `crds/` are written from `u6g_agenthost.crds`:

```text
uv run python -m u6g_agenthost crds --out crds
```

and a test checks the files against the module. Where Annex A.4 gives alternatives, a producer or consumer
of a binding (`{capability}` or `{external}`) and the holder of a hold (`{person}`, `{function}` or
`{transaction}`), the schema takes exactly one of them. Free-form parts (the bound values, affinity, the
control scope, the bounds of a grant, the limits of a delegation) keep their unknown fields.

## The runtime configuration

At realization the agent host writes each capability's configuration (Annex B) as the ConfigMap mounted at
`/etc/u6g/runtime.yaml`, one per capability and generation. `u6g_agenthost.configuration.resolve` makes the
configuration of every capability the agent realizes itself (mode `full` or `partial`) from five places, and
from nowhere else:

| Place | What it gives |
| --- | --- |
| the admitted descriptor | the functions, flows, action space, objectives, failure policy, model hooks, deployment, and its content hash |
| the catalog | each metric's type, unit, aggregation and sources; each source kind's and controller binding's adapter; each insight type's payload; each action type's parameters, operations, verification predicate and rollback; the contracts that carry the insight types and the action types |
| the instance | its identity, its generation and the scope view bound at instantiation |
| the realization | the grant's effective latency class, each capability's deadline and the mediation deadline of the placement |
| the site | the addresses of the agent host, the fabric endpoint, the state store and the Collector, the trust domain, the agents' namespace, and the domain's source of each source kind |

The fields every capability holds:

- `instance`, `generation`, `latencyClass` (the grant's effective class) and `deadline` (the placement's);
- `authority`, `state` (the site's store, the prefix `u6g:<domain>:<instance resource name>:` of Annex F.8),
  `telemetry`;
- `descriptor`: the content hash, and the capability's parameter block, empty where its function has none;
- `logic`: the image digest the descriptor's `deployment.<cap>.artifact` pins, and the state policy of its
  declared state, `persisted` for `stateful` and `retained` for `statefulRetained`;
- `inputs` and `outputs`: one per flow to or from the capability, its binding named
  `b-<instance number>-<producer>-<consumer>`; an output's delivery is the flow's, an input's schema the contract
  of the flow: an observation's is the Monitoring System's contract, an insight's the contract that carries the
  insight types, an intent's and an outcome's the contract that carries the action space.

Each capability's own settings:

| Capability | Settings |
| --- | --- |
| Monitoring System | `monitoring`: the contract; each declared source named as the domain names its source of that kind, with the kind's adapter, its pattern and interval; each metric of the observation scope with the catalog's object class, type, unit (`1` for a state), aggregation, the first source the metric's entry names among the declared ones, and its window (`windows.<metric>` or `windows.default`); the bound scope view; the failure policy |
| Analytics Engine | `analytics`, Annex B.2: trigger, each insight type with its contract and payload, each model hook the function uses with version, digest and validity, the feature set, whether a fallback is declared, the failure policy and the input flow's freshness as `maxInputStaleness` |
| Decision Engine | `fabric` with the mediation deadline; `gates` from the function's coverage and confidence and the failure policy's responses and re-decision budget; `stability` per action (cooldown, reversal hold, largest step, rate per target); the reason codes; `decision`: the intent contract, the insight types consumed, the insight flow's freshness, the objectives' KPIs, each action with its parameters bounded as the action space bounds them, the constraints, the intent's validity, the urgency levels and the policy, whose safe intent takes the action's one parameter and the one declared reason code of the family `DEC-SAFE-` |
| Actuator | `stability`, the rate per target; `actuation`: the controller binding with its adapter and accepted versions, the audience (the Actuator's SPIFFE identity), the domain's fabric issuer and its key set, the read-back at the agent's Monitoring System, and each action with its parameters, the operations the catalog lists for the binding, the preconditions, the verification (method, window, and the catalog's predicate with each metric by its name), idempotence and rollback; the failure policy |

The deadlines come from the placement, which item 1.10 computes. The resolution keeps [FW] 3.7.3: each
capability's deadline at least its declared latency (`operations.capabilityLatencyP99`), the four together
within the loop budget. Anything that cannot be resolved (a source kind the domain has no source of, a metric
no declared source serves, a bound the action type lacks, an entry the catalog lacks or of another kind, a
deadline below its latency or beyond the budget, a safe intent without its one reason code, a logic without
its image, a model hook the descriptor lacks, an input flow without its freshness) is a problem, and every
problem is reported at once. The result validates against `schemas/runtime/runtime-config.schema.json`.

## The reference agent

The reference agent's configurations resolve from its descriptor, the catalog, the instance
`tx-1/example.link-assurance/i-0042` of generation 4, the deadlines 0.2 s, 0.4 s, 2 s and 2 s with a mediation
deadline of 0.5 s, and the site `tx-1`. The Analytics Engine's, the Decision Engine's and the Actuator's are
the examples of `examples/contracts/runtime` exactly, once three of their values follow the descriptor: the
Analytics and Decision Engines' logic images are the descriptor's artifacts, the Analytics Engine's state
policy is `persisted` (its deployment is `stateful`), and the Actuator's parameter block is empty (its function
has none).

The Monitoring System's differs from its example where the example predates the catalog's entries: the
resolution holds the three declared sources (`sdn-device-state` beside `sdn-telemetry` and `radio-counters`),
the catalog's adapter of `radio-counters`, and reads modulation from `sdn-device-state`, errored seconds from
`sdn-telemetry` and the link state from `radio-counters`, the first source of each metric's entry among the
declared ones. The example and the reference replay read them from other sources; the development kit keeps
them until the replay records each metric under the source the catalog names.

## The tests

- The definitions under `crds/` are the module's, with the fields of Annex A.4, a status subresource and the
  group's version; resources of the reference agent of each kind validate against them; thirteen resources of
  other forms and every resource without one of its required fields are refused.
- The reference agent's four configurations resolve, three of them the examples exactly and the Monitoring
  System's as above; a delegated or absent capability has none.
- Twelve refusals, and every problem at once.
- `test_fw_3_7_3_the_deadlines_fit_the_loop_budget_each_at_least_its_declared_latency` over generated
  latencies, deadlines and budgets.

## What follows

Realization of sequence 19.2 all or nothing (the agent's topic, identities, the service tree, the capabilities'
ConfigMaps, workloads and services, the bindings and the enforced copy, each undone when a later one fails),
and termination; the binding manager's selection by the platform's measurements; the operator over the
custom resources, with Kopf; then item 1.10.
