# The agent host (items 1.9 and 1.10)

The agent host realizes each agent in its domain, proves it at the activation gate, serves its enforced
authority copy, demotes it on evidence and applies every lifecycle operation (specification Section 15). Item
1.9 is done when sequence 19.2 realizes the agent all or nothing and termination leaves the resolved
configuration empty; item 1.10 when the nine checks of the gate run with evidence, demotion applies at once,
holds withdraw scope and approvals reach the runtime.

Five parts are built: the custom resources with the runtime configuration the agent host writes for each
capability; realization all or nothing with the binding manager and termination, run against stand-ins of the
site's systems; the enforced copy with its service; the operator, with Kopf, over the Kubernetes API; and the
requests to start and stop an agent from the bus, on the IDMO's topics, with the feasibility answer that fixes
its placement. The gate, the demotion engine, the holds' reach and approvals follow.

| Piece | Where |
| --- | --- |
| the custom resources and their definitions | `services/agenthost/u6g_agenthost/crds.py`, written to `crds/` |
| the runtime configuration of each capability | `services/agenthost/u6g_agenthost/configuration.py` |
| the resolved configuration | `services/agenthost/u6g_agenthost/record.py` |
| the grant and its verification | `services/agenthost/u6g_agenthost/grant.py` |
| the objects realization creates | `services/agenthost/u6g_agenthost/objects.py` |
| the binding manager | `services/agenthost/u6g_agenthost/bindings.py`; its probes over the runtimes' flow ports, `links.py` |
| realization and termination | `services/agenthost/u6g_agenthost/realization.py` |
| the systems they act on, and their stand-ins | `services/agenthost/u6g_agenthost/ports.py`, `memory.py` |
| the cluster over the Kubernetes API | `services/agenthost/u6g_agenthost/kube.py` |
| the enforced copies and the authority records | `services/agenthost/u6g_agenthost/copies.py`, `jws.py` |
| the AuthorityService | `services/agenthost/u6g_agenthost/service.py` |
| the operator | `services/agenthost/u6g_agenthost/operator.py` |
| the requests from the bus and the reports on it | `services/agenthost/u6g_agenthost/lifecycle.py` |
| the feasibility answer: the pods, the bindings, the loop's latency, the class and the placement it fixes | `services/agenthost/u6g_agenthost/feasibility.py` |
| the bus's topics, messages and clients | `adapters/idmo/u6g_adapters_idmo/` |
| the bus's message schemas | `schemas/bus/` |
| the process: its configuration, its systems and its parts served together | `services/agenthost/u6g_agenthost/process.py`, `registry.py`, `files.py`, `tls.py`; `schemas/agenthost/` |
| the deployment: the chart, its access and the image | `deploy/charts/u6g-agenthost/`, its parts written by `services/agenthost/u6g_agenthost/chart.py`; `services/agenthost/Dockerfile`; `deploy/site/tx-1.values.yaml` |
| the tests | `tests/test_agenthost.py`, `tests/test_realization.py`, `tests/test_copies.py`, `tests/test_operator.py`, with a stand-in of the API server (`tests/kube_standin.py`); `tests/test_bus.py`, `tests/test_lifecycle.py`, `tests/test_feasibility.py`, `tests/test_process.py`, `tests/test_agenthost_chart.py`; the probe over the runtimes' flow ports, `tests/test_probe.py` |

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
| the site | the addresses of the agent host, the fabric endpoint, the state store and the Collector, the trust domain, the agents' namespace, the domain's source of each source kind, and the settings of the adapter of each source kind and controller binding (`site.adapters`, decision of 2026-12-13), the credentials staying in OpenBao; the feature store the site's agents read their feature sets from, on Feast's HTTP interfaces (`site.featureStore`, decision of 2026-12-13), with the egress rules by which a pod reaches it (`site.featureStoreReach`, required with it) |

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
| Monitoring System | `monitoring`: the contract; each declared source named as the domain names its source of that kind, with the kind's adapter and the site's settings of it, its pattern and interval; each metric of the observation scope with the catalog's object class, type, unit (`1` for a state), aggregation, the first source the metric's entry names among the declared ones, and its window (`windows.<metric>` or `windows.default`); the bound scope view; the failure policy |
| Analytics Engine | `analytics`, Annex B.2: trigger, each insight type with its contract and payload, each model hook the function uses with its model, version, digest, serving and validity, where a model is served outside the logic, the instance's own endpoint of each such hook, which the AI/ML domain raised for that instance and the instantiation request carries ([FW] 3.5.20), with the site's Model Registry (an agent with such a model on a site that names no registry, without its endpoint, or at an endpoint of another model or digest than the hook pins, is refused, and so is an endpoint of a hook served by the logic), the feature set with the site's feature store (an agent pinning a feature set on a site that names none is refused), whether a fallback is declared, the failure policy and the input flow's freshness as `maxInputStaleness` |
| Decision Engine | `fabric` with the mediation deadline; `gates` from the function's coverage and confidence and the failure policy's responses and re-decision budget; `stability` per action (cooldown, reversal hold, largest step, rate per target); the reason codes; `decision`: the intent contract, the insight types consumed, the insight flow's freshness, the objectives' KPIs, each action with its parameters bounded as the action space bounds them, the constraints, the intent's validity, the urgency levels and the policy, whose safe intent takes the action's one parameter and the one declared reason code of the family `DEC-SAFE-` |
| Actuator | `stability`, the rate per target; `actuation`: the controller binding with its adapter, the site's settings of it and the accepted versions, the audience (the Actuator's SPIFFE identity), the domain's fabric issuer and its key set, the read-back at the agent's Monitoring System, and each action with its parameters, the operations the catalog lists for the binding, the preconditions, the verification (method, window, and the catalog's predicate with each metric by its name), idempotence and rollback; the failure policy |

The deadlines come from the placement, which the domain's feasibility answer fixes (below). The resolution keeps
[FW] 3.7.3: each capability's deadline at least its declared latency (`operations.capabilityLatencyP99`), the
four together within the loop budget. Anything that cannot be resolved (a source kind the domain has no source
of, a source kind or controller binding whose adapter the site gives no settings, a metric no declared source
serves, a bound the action type lacks, an entry the catalog lacks or of another
kind, a deadline below its latency or beyond the budget, a safe intent without its one reason code, a logic
without its image, a model hook the descriptor lacks, an input flow without its freshness) is a problem, and
every problem is reported at once. The result validates against `schemas/runtime/runtime-config.schema.json`.

## The reference agent

The reference agent's configurations resolve from its descriptor, the catalog, the instance
`tx-1/example.link-assurance/0042-88e3ed9f` of generation 4, the deadlines 0.2 s, 0.4 s, 2 s and 2 s with a mediation
deadline of 0.5 s, and the site `tx-1`, into the examples of `examples/contracts/runtime` exactly, once three of
their values follow the descriptor: the Analytics and Decision Engines' logic images are the descriptor's
artifacts, the Analytics Engine's state policy is `persisted` (its deployment is `stateful`), and the
Actuator's parameter block is empty (its function has none).

The Monitoring System reads each metric from the first source its catalog entry names among the declared ones:
the received level, the MSE and the capacity from `sdn-telemetry`, the monitoring component, and the
modulation and the link state from `sdn-device-state`, the device service's reading of the devices
(`docs/design/device-state-source.md`). The reference replay records each under that source.

## Realization (sequence 19.2, step 6)

`u6g_agenthost.realization.realize(host, request)` realizes one generation of a local agent. The request is
AgentInstantiationRequest as the agent host acts on it: the admitted descriptor by digest, the grant and the
values bound at instantiation, with the placement the domain's feasibility answer fixed: the grant's effective
latency class, each capability's tier and deadline, the mediation deadline, and the latency each declared flow
may take (`Placement.transport`), the demand its binding meets.

Nothing is created before every check passes, and every problem is reported at once: the descriptor's content
hash; the grant; the runtime configuration of every capability (above); the pods; the flows, each joining two
capabilities the agent realizes and allotted its latency; each pod at the one tier the placement gives its
capabilities, a tier each of them allows; the placement's class and budget, the declared ones or a lower class
the class policy accepts ([FW] 3.8); no realization of the instance in place already, other than a single
older generation in service (`Gating`, `Running` or `Suspended`), beside which a replacement is realized ([FW]
9.6.1); and no AgentInstance of the instance being removed (its deletion is under way, and the instance is
realized again once it is gone). Then each step creates what it names and reports its progress
(AgentInstantiationStatus):

| Step | What it creates |
| --- | --- |
| `instanceCreated` | the AgentInstance, phase `Realizing`, its status naming the resolved configuration |
| `topicOpened` | the agent's topic on the bus, `unity6g.agent.<resource name>`, with its policy |
| `identitiesAssigned` | each capability's SPIRE registration entry of the generation: its SPIFFE identity, selected by the namespace, the service account of the generation's pod and the runtime container's name, so that no entry selects a logic container, with the DNS name of its runtime's Service, `<resource name>-g<generation>-<capability>.<namespace>.svc`, which its peers and the agent host dial |
| `serviceTreeRealized` | each service of the tree through the DMO, in the tree's order ([FW] 3.5.20) |
| `capabilitiesDeployed` | each pod's service account and Deployment, each capability's runtime configuration (an immutable ConfigMap), the network policies, each capability's Service and Capability resource; then each Deployment is ready within its time, and each Capability ready |
| `flowsBound` | each flow's binding (below) |
| `copyCreated` | the enforced copy: AuthorityCopy, `admittedNotActive`, within the grant's ceiling, band, control scope and narrowed bounds |

The AgentInstance then turns `Gating`, with the condition `Realized`, and the resolved configuration goes to the
registry.

Each generation of an instance has resources of its own, so that a new generation can be realized and gated
beside the one in service ([FW] 9.6.1; decision of 2026-12-24): its AgentInstance and its AuthorityCopy are
named `<resource name>-g<generation>`; the service accounts, Deployments, Services and network policies of its
pods, its Capability and Binding resources and its streams' KafkaTopics `<resource name>-g<generation>-<part>`,
the streams being `u6g.flow.<resource name>.g<generation>.<flow>`, read in the groups
`<resource name>-g<generation>-<capability>`; and its resolved configuration and runtime configurations carry
the generation at the end of their names. The generations of an instance share its topic on the bus, which
goes with the last record that holds it; its workload identities, each generation's pods selected by SPIRE
registration entries of their own; one KafkaUser per capability, whose access lists hold what the bindings of
every generation's record need; and the instance's prefix in the state store.

### The resolved configuration

`u6g_agenthost.record` keeps the record of everything created for one generation of an instance ([FW] 3.5.1),
entry by entry in the order of creation, with the warnings of its admission, as the ConfigMap
`rc-<resource name>-g<generation>`: an agent its class policy lets run in a lower class carries the lowering as
a warning ([FW] 3.8). An entry is written before what it names is created, so that a realization stopped at any
point leaves a record naming everything that may exist; closing what did not get created costs nothing, as every
removal of something absent is no error.

### All or nothing

When a step fails, the realization closes every entry in the reverse order of creation, revokes the leases of
the generation, and removes the record and the AgentInstance: a failure leaves nothing behind. An entry that
cannot close stays in the record with its error, and the AgentInstance stays `Failed`, its condition
`Realized` false with the failed step; `sweep()` closes what is left, and the AgentInstance with it. The next
realization of the instance closes what earlier attempts left first, of each generation the agent host
holds, removes the AgentInstances of the other generations and keeps its own generation's, which it takes
over: removing it would leave the operator's finalizer to sweep, later, an AgentInstance the new realization
uses. The diagnosis names the step and the cause, or the binding manager's reason code.

### The pods

The capabilities of one deployment group share a pod; every other capability has a pod of its own. A pod holds,
for each of its capabilities, a runtime container and a logic container (Section 22, Annex B.3):

- the runtime container: the platform's runtime by digest, Python or, in the real-time class, Rust
  (`platform.runtimeImages`: `python` always, `rt` where the site has the Rust runtime; a site without it
  refuses a real-time agent at feasibility and at realization, naming why); the variables of Annex B.3; its runtime configuration at `/etc/u6g`, the sockets it shares with its logic at
  `/run/u6g`, the SPIRE agent's socket, and the service account token in a projected volume, the only place it
  appears;
- the logic container: the image the descriptor pins; the two sockets and its scratch volume, the only writable
  path; a read-only root file system, every Linux capability dropped, a non-root user, and the site's seccomp
  profile refusing sockets of the Internet families;
- the pod: no service account token mounted, the restricted profile's security context, the gVisor runtime
  class where the trust domain asks for it, and the nodes of the one tier the placement gives its capabilities
  (by the node label the configuration's `platform.tierLabel` names), where the feasibility answer found the
  latencies the placement allots.

The runtimes of one pod share a volume for the local bindings between them. Each serves its flows on a port of
its own, 8443 and the next ones, given as `U6G_PORT` (a change request to Annex B.3), and its Service maps
`<resource name>-g<generation>-<capability>.<namespace>.svc:8443` onto it.

### The network policies

A baseline policy lets every pod of the instance reach the name service and the platform's namespace, and
nothing else. Each service of the tree names what its capability's runtime must reach, and a policy of the pod
allows it; the pod of an Analytics Engine that reads the site's feature store reaches it by the rules of
`site.featureStoreReach`, and one that calls its model endpoints by those of `site.modelServingReach`. Each call between runtimes has its pair of policies, the serving pod's ingress from the calling pod
on the serving runtime's port and the calling pod's egress to it: one pair per direct binding, and one for the
Actuator's read-back at the Monitoring System.

## The binding manager (Section 14.3)

For each declared flow, `u6g_agenthost.bindings.Manager`:

1. selects the first kind the descriptor permits whose achievable rate, latency, freshness and delivery meet
   the flow's demands, by what the site measures of each kind (`Links.achievable`): a local binding needs both
   capabilities in one pod; the latency demand is the flow's allotment in the placement (BND-NO-KIND);
2. writes the binding's entry and opens what the kind needs. A local binding has its socket on the pod's shared
   volume. A direct binding has the serving runtime's Service as its endpoint and the pair of policies:
   observations, insights and feedback are server streams of the producer's runtime, intents unary calls of the
   producer's runtime to the consumer's. A binding over the Data Continuum has the generation's stream
   `u6g.flow.<resource name>.g<generation>.<flow>` as a Strimzi KafkaTopic, its access lists and the policy
   to the stream layer;
3. checks the producer's version of the flow's contract against the range the consumer pinned, the later
   versions of its major version (BND-SCHEMA). Within one local agent both ends take the version from the same
   descriptor, so the check holds by construction; it decides for producers outside the agent, data products and
   global agents;
4. probes the binding: the probe must arrive, validate and meet the latency demand (BND-PROBE);
5. records the binding with its measured latency, and its Binding resource turns `Recorded`.

The probe (`Links.probe`) names the binding, its instance and generation, the capability at its calling end
(the consumer of a stream, the Decision Engine of intents) and the version of its realization.
`u6g_agenthost.links.FlowLinks` asks the runtime at the calling end through `FlowService.Probe` on its flow
port, over mutual TLS with the agent host's files read at each call; that runtime sends one message over the
binding and answers whether it arrived and validated within the deadline, with its latency. While the runtime
holds the realized bindings of an earlier version, the binding's serving end does not answer yet, or the
runtime itself does not answer, its pod still starting, the agent host asks again every 0.2 s, each time with
the deadline that is left, until `timeouts.probe` runs out; any other answer settles the probe. The
configuration's `systems.links` names it (`kind: flows`) with the site's measurements of each kind; the
stand-in (`kind: inProcess`) answers each probe with the latency the configuration gives for its kind.

A binding over the Data Continuum has no calling end on the flow port: the producer writes its stream and the
consumer reads it. The probe names the producer as its sender (`Probe.sender`): the agent host asks the
consumer's runtime, which awaits a probe record of the realization's version sent after its call began, and
meanwhile asks the producer's runtime every 0.2 s to send one on the stream; the consumer answers with the time
from the record's egress to its arrival, both runtimes' clocks being the cluster's. A probe that fails names
what each runtime said last. The site's stream layer is `site.streamLayer`, its bootstrap address, which the
agent host writes into every runtime configuration (`streamLayer`), with each input's delivery.

What the kind realized goes into the Binding resource's `status.realized` as the binding is opened, before the
check and the probe, with `status.version`: a version above every other binding's of the instance, whatever
their generation. The runtimes at its ends watch it on `WatchBindings` and open it, so that the probe arrives
(The enforced copy and its service, below).

The access lists on the stream layer are one KafkaUser per capability, named as the site's principal-mapping
rules name the capability's workload identity, holding what the bindings in the records of the instance's
generations need: write and describe on its streams for a producer, read and describe with its group for a
consumer, and write on the domain's outcome stream `u6g.outcomes.<domain>` for an Actuator whose feedback is
published on the Data Continuum. The topics and users live in the namespace the stream layer's operators
watch. A binding closes by removing what it opened and its part of the access lists; one that cannot close
stays in the record with BND-CLOSE and its error.

## Termination

`terminate(host, instance, generation)` (Section 19): the AgentInstance turns `Terminating`; the enforced copy
is lowered to `suspended` (`Copies.suspend`, cause `DEM-LIFECYCLE`, reported as AuthorityStateChange); open
transactions finish verification or their permitted rollback, and those left unresolved are reported; the
controller bindings of the tree are released; every other entry closes in the reverse order of creation; the
generation's leases are revoked; the generation is retired at the fabric, and the agent deregistered there
once no other generation of it holds a record; AgentTermination reports the domain's deactivation and what is
unresolved. The agent's topic goes last, once every participating domain has confirmed, here the agent's own,
and once no other generation of the instance holds it. The resolved configuration is then empty, and the
AgentInstance `Terminated`. Entries that cannot close stay with their errors, the topic with them, and running
the termination again closes them.

## The grant

The grant travels as `{registry, ref, signature}`: the admitting AI/ML domain, the grant's identity and a JSON
Web Signature, EdDSA over Ed25519, whose payload is the grant: the AI/ML domain, the grant's identity
`grt-<request>`, the admission request it answers (`sub`), the descriptor's content hash, the ceiling, the band,
the control scope, the narrowed bounds, the demotion thresholds, when it was issued and until when it holds.
The grant names no instance and no generation: the DMO assigns both ([FW] 9.1), and the grant holds for every
generation of the instance. The agent host verifies the signature against the AI/ML domain's keys, named by
their thumbprints, and checks every claim against the request: the instance it realizes is the one it assigns
the request the grant answers.

The demotion thresholds are the admitting AI/ML domain's decision (Section 15.5), as the owner approved on
2026-12-08: `{"window": <ISO 8601 duration>, "thresholds": [{"trigger", "count", "state"}]}`. A threshold
holds once the count of its trigger's events within the window reaches its count, and lowers the copy to its
state:

| Trigger | Counts | Cause |
| --- | --- | --- |
| `conformanceFaults` | the runtimes' events of the kind `CONFORMANCE_FAULT` | `DEM-FAULT-RATE` |
| `deadlineOverruns` | the runtimes' events of the kind `DEADLINE_OVERRUN` | `DEM-LATENCY` |
| `unverifiedOutcomes` | the Actuator's events whose reason code is `ACT-UNVERIFIED`: its closures, `TRANSACTION_CLOSED` | `DEM-UNVERIFIED` |

The states a threshold lowers to are `closedLoopReduced`, `advisory`, `monitoringOnly` and `suspended`; an
empty list of thresholds is the AI/ML domain's decision that no event lowers the copy. A grant without the
claim, or with one that does not hold (a window of no fixed length, an unknown trigger, a count below one, a
state outside the four), is refused with every reason. The reference agent's grant in the tests reduces the
authority at 5 conformance faults within an hour and suspends the agent at 20, and reduces it at 10 deadline
overruns or 3 unverified outcomes.

## The systems it acts on

| Port | What it stands for |
| --- | --- |
| `Cluster` | the Kubernetes API: the agents' namespace, and the stream layer's for its topics and users (`u6g_agenthost.kube`) |
| `Identities` | the SPIRE server's registration entries: its entry service (`u6g_agenthost.spire`) or the stand-in |
| `Bus` | the agent's topic on the bus |
| `Services` | the DMO's services of the tree, each naming what its capability's runtime must reach |
| `Links` | what each kind of binding achieves at the site, and the probe of a binding |
| `Secrets` | OpenBao, whose leases end with the generation |
| `Fabric` | the domain endpoint of the conflict fabric |
| `Transactions` | the Actuator's open transactions |
| `Reports` | AgentInstantiationStatus and AgentTermination, and the resolved configuration to the registry |

`u6g_agenthost.memory` holds a stand-in of each, and a plan of faults that makes any change of any of them
fail. Every object the cluster returns carries its resource version, and `Cluster.replace` writes an object
back at the version it was read, `Conflict` where it changed since.

## The tests

`tests/test_agenthost.py`:

- The definitions under `crds/` are the module's, with the fields of Annex A.4, a status subresource and the
  group's version; resources of the reference agent of each kind validate against them; thirteen resources of
  other forms and every resource without one of its required fields are refused.
- The reference agent's four configurations resolve, three of them the examples exactly and the Monitoring
  System's as above; a delegated or absent capability has none.
- Twelve refusals, and every problem at once.
- `test_fw_3_7_3_the_deadlines_fit_the_loop_budget_each_at_least_its_declared_latency` over generated
  latencies, deadlines and budgets.

`tests/test_realization.py`, against the stand-ins:

- The reference agent realizes: the 38 entries of its resolved configuration in the order of creation, the
  record kept as it is, the progress of each step, its identities, topic, tree, pods and enforced copy; each
  capability's runtime configuration; every custom resource it creates validates against its definition; the
  pods and the network policies as above.
- The binding manager binds the reference agent's four flows: the observations locally, the insights, intents
  and feedback directly, the Actuator's access to the domain's outcome stream; with the Monitoring System and
  the Analytics Engine in pods of their own, the observations over the stream layer with the topic and the two
  users; selection, its reasons and the serving runtime of each kind of flow; schema compatibility; BND-NO-KIND,
  BND-PROBE and a workload not ready in time, each leaving nothing behind.
- Eight refusals of the grant and the other refusals of the request, each before anything is created; the
  instance realized already.
- `test_fw_3_5_20_a_failure_at_any_change_leaves_nothing_behind`, over generated sets of failing changes,
  failures while undoing among them; what could not be closed stays named, with the AgentInstance `Failed`,
  and the next realization sweeps it.
- Termination in its order, the topic last, the record empty; a binding that cannot close keeps the topic until
  termination runs again; `test_fw_3_5_1_termination_closes_every_entry_of_the_resolved_configuration`, over
  generated sets of failing changes, the termination run again until it completes.
- The catalog holds BND-NO-KIND, BND-SCHEMA, BND-PROBE and BND-CLOSE.

## The enforced copy and its service (item 1.10)

`u6g_agenthost.copies.Copies` keeps each instance's enforced copy as its AuthorityCopy resource (Sections 15.2,
15.3, 15.5 and 15.6; [FW] 3.4.7 and 3.5.22). The copy is lowered locally and at once, and raised only by a
decision of the admitting AI/ML domain:

| Change | How | Raises? |
| --- | --- | --- |
| `lower` | a demotion, a suspension, a lifecycle operation: a state below the current one, named by its cause (`DEM-…`) | no; a state at or above the current one is refused |
| `withdraw`, `restore` | a hold takes a parameter of an object (`<object>/<parameter>`) or a whole object out of the control scope, and its release returns it | no |
| `end_grant` | a live grant ends at once | no |
| `apply_record` | a signed authority record of the admitting AI/ML domain | the only way up |

Every change applied increases the copy's version by one and stamps when and why; a change of state is
reported as AuthorityStateChange (`Reports.authority_changed`), and the runtimes watching the copy receive the
new snapshot. A change that changes nothing (a hold already in force, a grant already ended) leaves the version
as it is, and a refused one changes nothing.

Several writers change a copy: the service's `Copies`, a termination, another process of the agent host. Each
change replaces the copy at the resource version it read (`Cluster.replace`) and is tried again on the newer
copy where another writer came first, eight times at most; no change overwrites another. A record is checked
against the instance after each read of the copy: from the moment the AgentInstance turns `Terminating` (or is
being deleted), a record raises the copy no more. As the termination turns the AgentInstance `Terminating`
before it suspends the copy, a record that races it is applied before the suspension or refused.

An authority record is a JSON Web Signature of the type `u6g-authority-record+jwt`, signed with a key of the
AI/ML domain that admitted the instance (its grant's registry). Its claims name the record (`jti`), the
instance and its generation (`sub`, `gen`), the record's place among the instance's records (`seq`, which must
follow the last applied), the state it decides and its cause; it may also set the ceiling, the band, the
narrowed bounds and the live grants. A record that decides a state above the ceiling it leaves, or the
terminated state, is refused. The last record applied stays in the copy (`lastRaise`). The records reach the
copy on the agent's topic, as `AuthorityRecord` (Requests from the bus, below).

The copy holds its control scope as `{"objects": {<class>: [<id>]}, "held": [...]}`: the snapshot's scope view
leaves out the objects a hold took whole, and its `held` list names the withdrawn parameters as the runtimes read
them, `<object>/<parameter's catalog reference>`. The narrowed bounds name their parameters by catalog
reference, and the live grants carry their bounds in the form of the snapshot's ActionSpaceView.

`u6g_agenthost.service.AuthorityServicer` serves the copies on `AuthorityService`: WatchAuthority sends the
current snapshot and then each later version, and refuses an instance the agent host does not hold, or another
generation, with FAILED_PRECONDITION and PRE-AUTHORITY-UNKNOWN. ReportEvent refuses an event without its id, a
capability of the four, a kind or the time it occurred with INVALID_ARGUMENT and ING-SCHEMA, naming every field
missing, and an event of an instance or generation it does not hold as WatchAuthority does; it counts each
runtime event by instance, generation and kind once (`Events`), places or releases the hold of an Actuator's
held target (The holds, below), hands the event to the demotion engine, and acknowledges it with the copy's
version, that of the lowered copy where the event lowered it. Each event it counts goes, once, to the domain's
topic of runtime events for evaluation, `u6g.events.<domain>`, keyed by the instance
(`u6g_agenthost.eventstream`; decision log 2026-12-13): ReportEvent waits for nothing of it, as the publisher
keeps ten thousand events at most in order, the oldest dropped and counted beyond them, and sends each until
the stream layer takes it. The configuration's `systems.events` names it (`kind: stream`, on `site.streamLayer`)
or the stand-in that keeps the events in the process (`kind: inProcess`). A runtime sends
each event until it is acknowledged, so an event may arrive again: a repeat of one of the latest thousand
events kept, by its id, is acknowledged and counts for nothing.

WatchBindings serves each runtime the bindings realized for its capability (decision of 2026-12-13;
`u6g_agenthost.realized`): every Binding of the instance's generation whose producer or consumer is the
capability, once its realization is written, each with its name as the runtime configurations give it, its
flow, its kind, its endpoint or stream, the workload identity of the capability at its other end and the
producing end's generation its record holds, the instance's own, as both ends are the instance's capabilities
([FW] 3.11). A set's
version is the highest of its bindings' `status.version`, so it increases with every binding realized, the
first time or again, and holds across the agent host's restarts. The watch sends the current set and then each
later version once, until the agent host holds the generation no more; the operator wakes the watchers at every
change of a Binding. A watch without its instance, a capability of the four or its generation is refused with
INVALID_ARGUMENT and ING-SCHEMA, naming every problem, and one of a generation the agent host does not hold with
FAILED_PRECONDITION and GEN-STALE. GetBindings answers the current set alone, refused alike: the records a
runtime refreshes before it takes a message of a newer generation than one of its records holds. The tests
(`tests/test_bindings_watch.py`): the versions of a realization
above a binding of the instance's earlier generation; each capability's set, a binding over the Data Continuum
with its stream, and the bindings not yet realized or of another generation left out; a binding realized again
reaching the runtime's client within the generation, and the watch ending once the agent host holds another
generation; each version sent once; the watches and the refreshes refused;
`test_fw_3_11_get_bindings_answers_the_current_records_which_the_runtime_refreshes`; and
`test_fw_8_1_2_the_runtime_ends_with_the_bindings_the_agent_host_realized_last_whatever_the_stream_loses`
over generated realizations and losses of the stream.

`u6g_agenthost.demotion.DemotionEngine` lowers a copy at once where the thresholds its grant declares hold
(Section 15.5; [FW] 9.4; the grant above). It reads the thresholds from the grant of the instance's
generation, verified at realization, and counts each trigger's events by instance and generation over the
window that ends with the latest of them, by the time each event names. Once thresholds hold together, the
lowest of their states is taken: conformance faults beyond the rate reduce the authority, and then suspend
the agent as their count grows. A copy at that state or below stays as it is, and the copy rises again only by
a signed record, as a review decides it (Section 16.4). Divergence from the objectives is the evaluation's in
the AI/ML domain, which lowers the copy by a record (`DEM-DIVERGENCE`); the loss of the fabric binding, the
copy's stream or the state store stops decisions in the runtime itself and leaves the copy as it is
(`DEM-FAIL-CLOSED`).

Each lowering counts in `u6g_demotions_total`, with the instance, its domain and generation, the trigger and
the state the copy went to, which the alert `U6GDemotion` reads
(`observability/prometheus/alerting-rules.yaml`).

The tests (`tests/test_demotion.py`): grants without their thresholds, or with ones that do not hold, refused
with every reason, and an empty list accepted; conformance faults reducing the reference agent's authority at
5 and suspending it at 20, each lowering reported; deadline overruns and unverified outcomes lowering with
their codes, and other events counting for nothing; events outside the window left out; a copy lowered
already staying; an event of another generation or instance lowering nothing; ReportEvent acknowledging with
the lowered copy's version; and `test_15_5_the_copy_is_lowered_at_once_to_the_lowest_state_whose_threshold_holds`
over generated sequences of events.

The tests (`tests/test_copies.py`): the snapshot of the reference agent's copy; a signed record raising the
copy and setting its live grants; ten records that do not hold, each refused and changing nothing; lowering at
once and raising locally refused; holds and their release; a grant ending; the runtime's own client
(`u6g.authority.AuthorityClient`) watching the copy over gRPC while a record raises it, a hold withdraws a
parameter and a demotion suspends it; the refusals of the watch; events counted once and acknowledged, the
events kept bounding the repeats recognized, and events without their form refused with every field missing;
and `test_fw_3_4_7_the_copy_rises_only_by_a_signed_decision_and_lowers_at_once` over generated sequences of
lowerings, records, forged and repeated records, and holds.

### The runtimes' events

Each capability runtime sends its events to its agent host on `ReportEvent` (`u6g.runtime.events`): its faults,
as the runtime's `FaultLog` hands each to its listener, and the situations it reports beside them. A fault with
a kind of conformance fault of Annex C.3 goes as `CONFORMANCE_FAULT`, its kind in the detail, so the demotion
engine counts every conformance fault against the rate; a fault with a kind of event of its own goes as that
kind as well:

| Fault | Events |
| --- | --- |
| a conformance fault of Annex C.3: `suppressedIntent`, `undeclaredInsightType`, `outOfScopeRecord`, `unmappedCommand`, `refusedToken`, `refusedCommand`, `platformFieldSet` | `CONFORMANCE_FAULT` |
| a deadline overrun of the logic | `CONFORMANCE_FAULT` (`deadlineOverrun`) and `DEADLINE_OVERRUN` |
| a restart of the logic after repeated overruns | `CONFORMANCE_FAULT` (`logicRestarted`) and `LOGIC_RESTARTED` |
| a message refused at ingress (`ING-ORIGIN`, `ING-ENVELOPE`, `ING-SCHEMA`, `GEN-STALE`), an output refused at egress for its contract | `REJECTED_MESSAGE` |
| a logic error, a late record, a silent source's fault, the gate's model check | none: they stay in the runtime's fault log and telemetry |

| Capability | Situation | Event |
| --- | --- | --- |
| Monitoring System | `sourceLost` | `BINDING_FAULT` |
| Decision Engine | `suppressed`, and `budgetSpent` with the response `suppressed` | `SUPPRESSED_INTENT` |
| Decision Engine | `budgetSpent` with the response `objectiveUnachievable` | `BUDGET_EXHAUSTED` |
| Actuator | `refused` | `REJECTED_MESSAGE` |
| Actuator | `held` | `TARGET_HELD` |
| Actuator | `orphan` | `TARGET_RELEASED` |
| Actuator | `closed`, with its outcome | `TRANSACTION_CLOSED` |

The authority client reports `AUTHORITY_UNKNOWN` once for each loss. The process that hosts the runtime
reports each change of its readiness as `READINESS_CHANGED`, with `DEM-FAIL-CLOSED` where it lost its copy's
stream, its state store or its fabric binding, and the fabric's loss as a `BINDING_FAULT`
(`docs/design/runtime-process.md`); the demotion engine counts none of them, as the copy stays as it is. An
event carries the reason code where there is one, the time it occurred, the trace it occurred in, and the
fields of its fault or situation as its detail. Each event takes an identity of its own (`evt-<32 hex>`) and
waits in a bounded queue for its turn: the reporter sends the event at the head until the agent host
acknowledges it, a failed send tried again after a delay that doubles up to the ceiling. As the agent host
counts a repeat once, an acknowledgement the network loses counts nothing twice. An event the agent host
refuses for its form is dropped, and while the agent host holds no copy of the generation the events wait for
it. A full queue (1024 events) drops the oldest event waiting, and the event being sent goes on; `drain` waits
for the acknowledgements, for a runtime that stops.

The tests (`tests/test_runtime_events.py`): every kind of fault decided by the table, each going as its events;
each capability's situations; the reporter's order, its retries under one identity, an event refused for its
form, the full queue, drain, and the authority client's `AUTHORITY_UNKNOWN`;
`test_fw_9_4_the_agent_host_counts_each_event_once_whatever_the_network_loses` over generated losses of sends
and acknowledgements; and, end to end against the agent host's AuthorityService, a Decision Engine whose logic
proposes outside its bounds reduced at 5 conformance faults and suspended at 20, its next cycle refused before
the logic, and an Actuator's three unverified closures lowering the copy with `DEM-UNVERIFIED`.

### The holds

`u6g_agenthost.holds` withdraws a held parameter, or a held target, from the control scope of every agent whose
scope holds its object, at once, until the hold is released (Section 15.6, the Hold of Annex A.4, the reason
codes `HOLD-`; [FW] 3.10). A Hold has one of three kinds:

| Kind | What it holds | Reason code |
| --- | --- | --- |
| `reserved` | a parameter a function outside the framework acts on | `HOLD-RESERVED`, or `HOLD-DETECTED` where the platform found the parameter changed by no agent's transaction |
| `manual` | a parameter an operator holds ahead of every agent | `HOLD-MANUAL` |
| `target` | the whole object, as an Actuator cannot establish its target's state | `HOLD-TARGET` |

A hold withdraws one entry from the copies, named as their `held` lists name it: `<object>/<parameter's catalog
reference>` for a parameter, and `<object>` for a target, which leaves the object out of the scope view.

- Applied (`Holds.apply`), a Hold withdraws its entry from every copy whose control scope holds the object, of
  whichever class, and its status names the instances affected (`affected`). Applied again, it changes nothing;
  a Hold released or deleted meanwhile withdraws nothing.
- A copy realized while holds stand takes their entries at its creation, and its instance joins the instances
  each of them affects (`join`, as realization creates the copy).
- Released (`Holds.release`), a Hold's entry returns to each copy it affected, unless another standing hold
  withdraws the same entry from it, and its status records who released it and when (`released`). A Hold
  deleted is released: the operator's finalizer keeps it until its copies are restored.
- An Actuator's `TARGET_HELD` on ReportEvent creates the Hold of its target, named `hold-<the transaction's
  identity>`, held by the transaction and caused by the detail the Actuator gives, and applies it; the
  `TARGET_RELEASED` of the same transaction releases it, by `<instance>/act`. Another capability's, or one
  without its target and transaction, holds nothing.

A Hold that does not hold its form is refused with every problem found: a kind of the three, an object, a
parameter for a reserved or manual hold and none for a target, one holder (a person, a function or a
transaction), a target held by the Actuator's transaction, and the reason code of its kind. Its spec is fixed
once placed, a validation rule of its definition, so the API server refuses a change of it: a hold changes by its
release and another hold.

The changes run one after another under the lock of the agent host's process (`Host.holding`), each reading its
Hold again: one process serves a namespace, so the holds placed, released and taken by a new copy reach every
copy at any interleaving of the operator's handlers, the AuthorityService and a realization. An agent goes on
with the rest of its scope: the Decision Engine's post-gate and the Actuator refuse an action on a withdrawn
entry (`POST-SCOPE`), or the agent enters its declared degraded operation.

The holds board (`observability/grafana/holds.json`, Section 23.5) reads the standing holds as the operator's
events of the Hold resources show them (`Holds.seen`): `u6g_hold_start_seconds`, the start of each standing
hold, and `u6g_hold_affected`, the instances it affects, each with the domain, the hold, its kind, object,
parameter where it names one, holder (`<person|function|transaction>:<name>`) and reason code
(`holds.instrument`, exported with the agent host's telemetry). A Hold released, being deleted or without its
form is off the board. Every manual hold names its review interval (`spec.reviewInterval`, an ISO 8601
duration of fixed length above zero), and only a manual hold names one: `u6g_hold_review_seconds` carries it,
and the alert `U6GManualHoldOverdue` fires for a manual hold standing longer than its interval.

The tests (`tests/test_holds.py`): a hold withdrawing its entry from the reference agent's copy and from no copy
whose scope lacks the object, applied again changing nothing; seven Holds without their form, each refused with
its problems; a release leaving the entry while another standing hold withdraws it, then restoring it and
recording who released it and when, and a hold applied late withdrawing nothing; the definition fixing the spec;
a copy realized while a hold stands; an Actuator's target held across the agents and released by its
transaction through the AuthorityService; another capability's `TARGET_HELD` holding nothing; the operator
applying a Hold it finds and releasing one being deleted; and the property tests
`test_fw_3_10_every_standing_hold_is_withdrawn_from_every_scope_that_holds_its_object`, over generated sequences
of holds, releases and realizations, and
`test_fw_3_10_holds_placed_and_released_while_an_agent_is_realized_reach_its_copy`, over generated interleavings
of holds placed and released with a realization.

## The approval service (Section 11.7)

`u6g_agenthost.approvals` serves the runtimes' side of the approval service, `ApprovalService` of Annex A,
beside the AuthorityService on the same address ([FW] 3.4.7: an advisory agent's intents are recommendations,
and whoever decides on them stands outside the agent):

- `Recommend` takes the recommendation of an instance and generation the agent host holds whose authority
  emits decisions: advisory, or a closed loop whose Decision Engine met a situation answered `advisory`. It
  keeps the recommendation until its intent's validity ends and answers with its ticket, `rec-<32 hex>`, and
  that end; the same intent recommended again answers the same ticket.
- An approver approves a recommendation that waits, which gives the approval's reference, `apr-<32 hex>`, or
  declines it; each decision names who decided and when, and a recommendation is decided once.
- A recommendation undecided when its validity ends expires, one whose validity ended on arrival at once; the
  service runs the expiries as they fall due.
- `WatchDecisions` sends the decisions on the recommendations of the instance's generation: those made before
  the watch, then each as it is made. A decision stays until its intent's validity ends, so a Decision Engine
  that watches again receives it again; it takes each once, by its recommendation.

A recommendation without its form is refused with `INVALID_ARGUMENT` and `ING-SCHEMA`, naming every problem:
the instance and the generation, an intent that holds its schema, the intent's producer and generation those
of the recommendation, and no approval or verdict in it yet. One of an instance or generation the agent host
does not hold is refused with `FAILED_PRECONDITION` and `PRE-AUTHORITY-UNKNOWN`, as a watch of one is; one of
an authority that emits no decision with `FAILED_PRECONDITION` and `PRE-AUTHORITY-STATE`. The recommendations
live in the agent host's process: a restart drops those waiting, and the Decision Engine forgets its own as
their validity ends. The approvers' side, `GET /v1/recommendations` and `POST
/v1/recommendations/{id}:approve` and `:decline` with `u6g approve`, follows with the approvers' sign-in;
`Approvals.waiting` and `Approvals.decide` are what it calls.

The tests (`tests/test_approvals.py`): a recommendation kept and answered with its ticket, again with the same
one; six recommendations without their form refused with their problems; the refusals of an authority that
emits no decision and of an instance not held, over gRPC; each authority that emits decisions recommending;
approvals and declines made once; expiries at the end of the validity, at arrival, and as the service runs; a
watch given the decisions before it and each as made, again as it starts again, and a watch not held refused;
and `test_fw_3_4_7_each_recommendation_is_decided_once_outside_the_agent_within_its_validity` over generated
recommendations, decisions and passings of time. `tests/test_runtime_process.py` runs an advisory Decision
Engine's process against the service: its intent waits, an approver approves it, and it goes out mediated with
the approval's reference.

## The operator (Section 15)

The agent host runs as a Kubernetes operator, with Kopf, over the API group `agents.unity6g.io`.
`u6g_agenthost.operator.AgentHost` holds the domain's systems (`Host`), the copies it serves and a lock for
each instance: its realization (`AgentHost.realize`), its termination (`AgentHost.terminate`) and the handlers
each run under the instance's lock, so that a handler sees an instance once no procedure of it runs in the
process. `run()` runs Kopf in the agents' namespace with these handlers:

| Kopf handler | On | What the agent host does |
| --- | --- | --- |
| `on.delete`, with the finalizer `agents.unity6g.io/agent-host` | an AgentInstance being deleted | a realized generation is terminated and its record goes; of anything else, what a realization left is swept; where something is left, the deletion waits and the handler runs again |
| `on.create` and `on.resume` | an AgentInstance the operator finds, as it appears or as the operator starts | one still `Realizing` stopped with the agent host: it turns `Failed` (reason `agentHostStopped`), is reported failed, and what it created is swept ([FW] 3.5.20); one still `Terminating` is terminated again ([FW] 3.5.1) |
| `timer`, while the phase is `Failed` | a Failed AgentInstance | what its realization left is swept at an interval; once nothing is left, the AgentInstance goes |
| `on.event` | every change of an AuthorityCopy | the runtimes watching the copy read it again (`Copies.notify`), whoever changed it; and the status of its generation's AgentInstance follows the copy (`AgentHost.followed`, below) |
| `on.event` | every change of a Binding | the runtimes watching their bindings read them again (`Realized.notify`), whoever changed it |
| `on.create` and `on.resume` | a Hold the operator finds, as it appears or as the operator starts | applied, unless released (`Holds.apply`); one without its form is logged with every problem and left |
| `on.delete`, with the finalizer | a Hold being deleted | released, each copy restored where no other standing hold withdraws the entry (`Holds.release`) |

The status of an AgentInstance (Annex A.4) follows its generation's copy as both stand when the copy changes
(`u6g_agenthost.operator.following`): its `authorityState` is the copy's state, and the phase of a generation
in service whose gate has passed is `Running` while the copy holds authority above `admittedNotActive` and
`Suspended` while the copy is suspended. A copy raised before the gate has passed changes the authority state
alone, the phase staying `Gating`; the phases `Pending`, `Realizing`, `Terminating`, `Terminated` and `Failed`
stay as the realization, the gate and the termination set them, and a generation `Terminated` or `Failed`
keeps its status whole. The status is written at the resource version read (`Cluster.status` with the
version, a merge patch that names it), and read again where it changed meanwhile, so that a phase another
writer set in between, the switch's or the termination's `Terminating` among them, stays: no record raises
the copy of a generation `Terminating` ([FW] 3.4.7). `tests/test_operator.py` follows an instance through its
copy's changes as the operator sees them, with
`test_the_status_of_a_generation_follows_its_copy_once_its_gate_has_passed` over generated statuses and
states, and `test_fw_3_4_7_the_status_followed_while_a_termination_runs_stays_terminating` over generated
interleavings with a termination.

Kopf logs in as the agent host does, and keeps its state in annotations under `agents.unity6g.io`; it writes
no status, which stays the agent host's alone. It watches the AgentInstances, the AuthorityCopies, the Bindings
and the Holds of the agents' namespace, which its role lets it watch (`u6g_agenthost.kube.WATCHED`), and one
process of it runs in the namespace (standalone). An AgentInstance names its instance by its grant: the grant's subject,
which must be the instance the resource's name derives from.

`u6g_agenthost.kube.KubeCluster` is the `Cluster` port over the API, built from Kopf's credentials
(`kopf.ConnectionInfo`: the pod's service account, else the kubeconfig) and spoken with aiohttp: server-side
apply as the field manager `u6g-agenthost`, forcing its fields, with what the API server owns left out;
`replace` as an update at the version read, 409 being `Conflict`; the status as a merge patch of the status
subresource; deletion in the background, an absent object being no error; lists by label in the agents' and
the stream layer's namespaces, a kind the cluster does not serve being skipped; readiness as every replica of
the Deployment's current generation updated and available. An answer 401 logs in again, once, and repeats the
request, as a projected service account token is renewed while the agent host runs.

`tests/kube_standin.py` stands in for the API server in the tests: discovery, objects with their resource
versions and generations, lists and watches by label, creation, replacement at the version read, server-side
apply, merge and JSON patches of the object and of its status, deletion with finalizers, immutable ConfigMaps,
Deployments available once written unless held back, and the bearer token. Kopf runs against it as against a
cluster.

The tests (`tests/test_operator.py`): the cluster over the API, each operation and its refusals, and a login
renewed after 401; the reference agent realized over the API object for object as against the stand-ins in
memory, and its termination leaving its AgentInstance and its empty record; under Kopf, an AgentInstance
deleted terminated, its record gone and its deletion finished, the runtime watching its copy seeing it
suspended and then gone; a realization stopped with the agent host reported failed and swept when the operator
starts; what a failed realization left swept at an interval; a failed instance realized again keeping its
AgentInstance; and an AgentInstance being removed not realized again. `tests/test_copies.py` adds: a record
refused once the instance is `Terminating`; a change made meanwhile by another writer kept; watchers reading
their copies again when notified; and `test_fw_3_4_7_a_record_racing_a_termination_leaves_its_copy_suspended`,
over generated interleavings of a record and a termination.

## The activation gate (Section 15.4, sequence 19.2 step 7)

`u6g_agenthost.gate.GateRunner` runs the gate of a generation that is `Gating` once its realization has
answered, from the endpoint on the bus. It runs the nine checks of Section 15.4 in their order, each within the
time the configuration gives (`timeouts.gateCheck`), and stops at the first that fails:

| Check | Run by | Reason code of its failure |
| --- | --- | --- |
| `liveObservation` | the Monitoring System | `GATE-LIVE-OBSERVATION` |
| `model` | each capability's runtime | `GATE-MODEL` |
| `authority` | the agent host itself | `GATE-AUTHORITY` |
| `controller` | the Actuator | `GATE-CONTROLLER` |
| `verification` | the Actuator | `GATE-VERIFICATION` |
| `rollback` | the Actuator | `GATE-ROLLBACK` |
| `conflict` | the Decision Engine | `GATE-CONFLICT` |
| `feedback` | the Actuator, then the Decision Engine | `GATE-FEEDBACK` |
| `dryRun` | the Monitoring System, then the Decision Engine | `GATE-DRY-RUN` |

A runtime's check is a call on its flow port, `FlowService.GateCheck` (`proto/u6g/binding/v1/binding.proto`),
as the owner approved on 2026-12-08. The request names the instance, the generation, the check, the deadline,
the gate's run `trc-<32 hex>` and the gate's trace, whose trace identity is the run's, so that the correlated
dry run, begun at the Monitoring System, carries one trace. The answer is passed or failed, with the runtime's
evidence and, where it failed, the check's code; a code of another family takes the check's, and a runtime
that gives no answer in time, or cannot be reached, fails the check with its code. The runtimes are reached at
the address their Services give them, `<resource name>-g<generation>-<capability>.<namespace>.svc:8443` (Annex
B.3), over mutual TLS with the agent host's files, read at each call (`FlowRuntimes`). The authority check is
the agent host's own: the copy admitted but not active, its control scope the grant's with no held parameter
inside, and a ceiling at which the agent may take decisions. The two checks whose messages travel the loop end
at the Decision Engine, which the runner asks after the runtime that sends them: the Actuator sends the
feedback route's synthetic outcome and the Decision Engine confirms it came; the Monitoring System starts the
dry run's cycle and the Decision Engine confirms its outcome came back.

A gate whose checks all pass takes the outcome its ceiling bounds ([FW] 9.3.2): `full` at the closed loop with
full authority, `restricted` at reduced authority, `advisory`, or `observationOnly` at monitoring only. A failed
gate leaves the copy admitted but not active, with nothing partly enabled. The outcome is written into the
AgentInstance's status (`gate`: outcome, time, evidence, failed check) and published as `ActivationGateResult`
on the agent's topic, to the instantiation's requester (`schemas/bus/activation-gate-result.schema.json`):
each check as it ran, the outcome, the authority state it sets and the failed check. The admitting AI/ML
domain's registry then decides the first authority state, by a signed record (`AuthorityRecord`).

### The runtimes' sides of the checks

Each runtime answers `GateCheck` on its flow port (`u6g.runtime.gate`): `GateChecks` holds the checks the runtime
runs, `GateServicer` serves them, and a Monitoring System's `FlowServicer` serves `VerifyRead` beside them. A
request for another instance or generation is refused as `VerifyRead` refuses one (`ING-ORIGIN`,
`GEN-STALE`), one without its deadline, its gate `trc-<32 hex>` or a W3C trace context as malformed
(`ING-SCHEMA`), and a check the runtime does not run answers UNIMPLEMENTED, which the gate runner records as the
check failed. The runtime keeps a tenth of the deadline, at most a second, for its answer to travel: a check
gets the deadline less two such margins, and one that has no result by the deadline less one, or that raises,
fails with what stopped it. Every answer's evidence names the gate's run, and each check is a span `u6g.gate`
of the gate's trace.

| Check | Runtime | What it proves |
| --- | --- | --- |
| `liveObservation` | Monitoring System | The latest windows of every metric, as many as `monitoring.liveObservation.windows`, each published with an object observed and its coverage at or above `minCoverage`; the check waits within its time for windows to close and answers as soon as it passes |
| `model` | each | `Describe` within the check's time, its image and parameter digests against the descriptor's pins; for an Analytics Engine also each model the logic loads by its digest, each model an endpoint serves by the digest the model gateway reports, and the feature set by the version the feature gateway reports, a loaded model the descriptor does not pin failing it; a difference is recorded as the fault `GATE-MODEL` |
| `controller` | Actuator | `version()` within the range the descriptor accepts, and `probe()` reaching the controller |
| `verification` | Actuator | One read-back per verifiable action type on the first object of its class in the control scope: a reading of every metric its predicate names through `VerifyRead`, as evidence of the gate's run, or for a verification by controller query a state that reflects the device and holds every name the predicate reads |
| `rollback` | Actuator | For each action type that declares a rollback, the state it would restore read: a query of the first object of its class holding every parameter's value; the route `probe()` reports is recorded |
| `conflict` | Decision Engine | The fabric endpoint's `Health` serving, then a dry-run submission per action type on the first object of its class, at the first value each parameter's bounds permit: a verdict of any kind shows the registration covers the intent; a refusal (`FAB-NOT-REGISTERED` among them), no verdict, a verdict of no kind or one decided with `FAB-UNMAPPED`, `FAB-SCOPE-EXCEEDED` or `FAB-EXPIRED` fails it |
| `feedback` | Actuator | A synthetic outcome in the gate's trace, rejected with nothing applied and `ACT-GATE`, its identities `txn-gate-`, `cor-gate-` and `int-gate-<run>`, taken by every outcome binding and by the domain's outcome stream |
| `feedback` | Decision Engine | The synthetic outcome of this run came, with `ACT-GATE` |
| `dryRun` | Monitoring System | The latest reading of the first metric, on the first object in scope that has one, published as an observation in the gate's trace |
| `dryRun` | Decision Engine | Every intent its dry run published answered by the Actuator with `ACT-GATE`, the inputs of the gate's trace that came and why a cycle would have been declined among the evidence |

A runtime notes the run it was asked a check in (`GateTrace`): every check of a run carries one trace whose
identity is the run's, so while the agent's copy is admittedNotActive a message in that trace is the gate's own.
The Analytics Engine carries the dry run's observation on as any input, its insight in the same trace. The
Decision Engine keeps an outcome of the gate's trace for the gate alone, out of the logic's feedback, its flags
and its budgets; an input of the trace runs a cycle of the dry run, the logic called as on any cycle and its
proposals checked, the runtime's probe intent (the first action type with a target in scope, each parameter at
its current value, on the gate's evidence) taking their place where they leave none or a declared response would
decline the cycle; each intent is submitted as a dry run, which the fabric decides without effect and without a
token, and a permitting verdict publishes it with the verdict and no token. The Actuator takes an intent of the
trace through the last-mile check, its token and the copy's state aside, then Translate on each target with
nothing submitted and nothing queued, each target answered rejected with `ACT-GATE`, or with the code of the
step that failed; every outcome it publishes goes on its outcome bindings and on the domain's outcome stream
(`u6g.stream.OutcomePublisher`, keyed by instance). Once the copy is active, the gate's trace marks nothing.

The live observation's minimum is the highest the agent's consumers declare, the Analytics Engine's
`minInputCoverage` and the Decision Engine's, 0 where none does, over the latest two windows, which the agent
host resolves into the Monitoring System's configuration (`LIVE_WINDOWS`). Where Section 15.4 makes an action type
whose verification cannot be proven unverifiable, or removes it, the verification check fails the gate until
the agent host can narrow the copy's action space; the adapter offers no submission without effect, so the
rollback route is read and not exercised (decision log 2026-12-11).

Each gate whose result the agent host records counts in `u6g_gate_results_total` by its outcome, and each that
failed in `u6g_gate_failures_total` by the check that failed, with the instance, its domain and generation; the
alert `U6GGateFailed` reads the second. A gate whose generation ended meanwhile records nothing and counts
nothing.

The tests (`tests/test_gate.py`): the nine checks in order, the runtimes asked with one gate identity, one trace
and the deadline, and the outcome full recorded and reported; the ceiling bounding the outcome; a failed check
stopping the gate; a runtime silent past the deadline, or answering with another code, failing its check with
the check's code; the authority check failing where a hold withdrew part of the scope; the refusals of a
generation not held or not `Gating`; `test_fw_9_3_decisions_are_enabled_only_where_every_check_passed` over
generated sets of failing and silent checks; and the flow port reached over gRPC, answering, answering too late
and unreachable. `tests/test_lifecycle.py`: the reference agent realized from the bus, then its gate's result
published on the agent's topic and validated against its schema. `tests/test_gate_runtime.py`: the refusals,
a check that raises or overruns answered before the deadline, and the flow port over gRPC; live observation
passing on the latest windows, failing below the minimum, on too few windows and on halted publication, and
waiting for windows to close; `test_fw_9_3_live_observation_passes_only_where_the_latest_windows_meet_the_minimum`
over generated coverages; the model checks, the Analytics Engine's over loaded and served models and the
feature set; the conflict check against the reference mediator over gRPC, registered and not, and against
fabrics that answer otherwise; the Actuator's three checks against the simulated controller; the run a runtime
notes; the feedback route's synthetic outcome on the binding and the stream and its arrival at the Decision
Engine; the dry run's start, its cycle mediated as dry runs with the probe where the cycle leaves none, and its
intent checked and translated with nothing submitted;
`test_fw_9_3_the_dry_run_reaches_no_controller_and_passes_only_a_whole_intent` over generated intents; and the
gate runner against the four runtimes' flow ports over gRPC with their bindings wired in the process, every
check passing under one trace, nothing reaching the controller and the gate taking its ceiling's outcome.

## Requests from the bus (Sections 14.1, 17.6 and 19)

The agent host takes the requests to start and stop an agent from the service-based management bus, on the
topics of the IDMO and in the structure of its reference implementation, [IDMO-RI], whose domain service
adapter defines how a domain uses the bus. Nothing of that structure is changed; the agent families are added
beside the IDMO's own messages, as Section 14.1 has them.

| Of the reference implementation | As the adapters use it (`u6g_adapters_idmo`) |
| --- | --- |
| the topics: the registration pair; `unity6g.domain.up.<domain>` and `unity6g.domain.down.<domain>`, named from the identifier the IDMO assigns at registration; `unity6g.service.<service>` | `topics.py`, the same names; and `unity6g.agent.<resource name>`, the agent's topic of Section 14.1 |
| the base message `{message_type, domain_id, correlation_id, payload}`, each type the class of its payload's model | `schemas/bus/message.schema.json` (`BusMessage`); the agent families' types the classes of their payloads' models |
| a record's value the message's compact JSON in UTF-8 (`model_dump_json`), no key, no headers; read with `json.loads` | `messages.encode` and `decode`, byte for byte the same |
| a consumer for each topic with aiokafka, from the latest record | `kafka.KafkaBus`, a consumer for each topic subscribed |
| a dispatcher that leaves a type it does not handle | the agent host's handler leaves every type but the requests and the authority records; the reference adapter's dispatcher leaves the agent families |

A message of the agent families carries the envelope of Annex A.3 as its payload (`schemas/bus/envelope.schema.json`),
with its own payload inside it: `AgentFeasibilityRequest`, `AgentFeasibilityResponse`,
`AgentInstantiationRequest`, `AgentInstantiationStatus`, `AgentTermination`, `AuthorityRecord` and
`AuthorityStateChange` (`schemas/bus/`). The envelope names its correlation `<instance>/<generation>`, the
base message carrying the same, the message before it as causation, the idempotency key of its exchange, the
schema subject `unity6g.bus.<type>` with its version, the sender and the recipient (a domain by its identifier
at the IDMO, the IDMO, or a capability), and its time in UTC with microseconds. `messages.read_agent` checks
the envelope and the agent families' conditional fields, the payload against its type and the time to live,
and refuses with every problem found.

Beside the reference adapter, two things a receiver needs to answer each request once: each consumer belongs
to the consumer group `<group>.<topic>` and commits a record once its handler returned, so that a record whose
handling a stop or a failure interrupted is read again; and the producer waits for every in-sync replica, with
idempotence. The down topic is read from its latest record at the group's first start, as the reference
adapter reads it; an agent's topic from its first, since the agent host opened it. Every connection uses TLS
where a context is given, mutual TLS at the inter-domain site. `memory.MemoryBroker` and `MemoryBus` stand in
for the bus in the process, with the same groups, commits and redelivery.

`u6g_agenthost.lifecycle.Lifecycle` is the endpoint, as the domain the IDMO registered (its bus identifier, a
setting apart from the site's domain name):

| Request | On | What the agent host does |
| --- | --- | --- |
| `AgentInstantiationRequest`, from the AI/ML domain whose registry signed the grant, or the IDMO | the domain's down topic | the descriptor fetched by its digest (`Descriptors`), the placement the feasibility answer fixed (`Placements`), then `AgentHost.realize`; each step reported as `AgentInstantiationStatus` on the agent's topic, the two before it opened once it has, then the resolved configuration; then the activation gate, its result published as `ActivationGateResult` (The activation gate, below); an instantiation that ends without an instance, its topic closed with everything else, answered on the domain's up topic with its diagnosis |
| `AgentFeasibilityRequest`, from one of the domain's AI/ML domains or the IDMO | the domain's down topic | the descriptor fetched by its digest, then the answer `u6g_agenthost.feasibility` computes from it, the values, the catalog and the site's facts; `AgentFeasibilityResponse` on the domain's up topic, with the placement it fixes for the instance's generation where the agent is feasible |
| `AgentTermination` with its cause, from the instantiation's requester or the agent's owning AI/ML domain | the agent's topic | `AgentHost.terminate`; the copy's suspension published as `AuthorityStateChange`; the answer `AgentTermination` with the domain's confirmation of deactivation, the transactions left unresolved and whether every entry closed; then the AgentInstance goes, and the operator finishes what the termination left. The agent host reads the agent's topic on while it holds another generation of the instance, which shares the topic, and leaves it with the last |
| `AuthorityRecord`, from the registry of the AI/ML domain that admitted the instance (its grant's registry, by its identifier at the IDMO), its payload `{record}`, the record's compact JWS | the agent's topic | `Copies.apply_record` (Sections 15.2 and 16.2): the record's instance and generation those of the envelope and of the topic, then its signature, issuer, `seq` and state checked by the copy; a change published as `AuthorityStateChange`. Nothing answers a record: the same record again, as a redelivery brings it, changes nothing, and a record that does not hold changes nothing and is logged with every reason, the registry reading the copy's state from its changes. A record granting a replacement authority while the generation it replaces is in service is the handover's switch ([FW] 9.6.1; Section 19.6): refused until the replacement's gate has passed; once it holds, and before the replacement's copy changes, the incumbent's AgentInstance turns `Terminating`, so that no record raises it again, its copy is suspended (`DEM-LIFECYCLE`) and its generation retired at the fabric, which puts the replacement's registration in force; the replacement then takes its first state, and the incumbent is terminated, its AgentInstance going after it |

Each request is answered once (Section 19.1). From its acceptance, the answer it is owed is kept as the
ConfigMap `ans-<resource name>-g<generation>-<operation>`: the request's identity, key and sender, the last
message of the exchange, and the answer once given. A request repeating the key gets the earlier answer, the
same message, or nothing while the answer is owed; one for the same instance, generation and operation under
another key is refused, unless the earlier instantiation ended without an instance, which a new one may
attempt. A request is refused with every problem where its envelope or payload does not hold, where its
sender may not ask it, where its generation is not the instance's (GEN-STALE for an older one), or where its
placement or descriptor is missing; a refusal is not kept, so a repeat is examined again, and nothing is
created either way. A request addressed to another domain is left.

`BusReports` is the `Reports` port on the bus: the reports of a procedure asked over the bus answer its
request; a termination not asked over the bus, by the AgentInstance's deletion, and every change of authority
state are published to the instantiation's requester on the agent's topic (Section 19.8). A progress report or
an authority change that the bus does not take is left out; an answer it does not take stays owed. At its
start, the endpoint reads the down topic and the topics of the instances it holds, and gives each answer still
owed by a procedure that stopped with the agent host: an instantiation that left no AgentInstance is
answered failed (`agentHostStopped`), a Failed one with its reason, a realized one with its record; one still
`Realizing` is the operator's, which reports it failed when it starts. An accepted termination that had not
begun runs; one still `Terminating` is the operator's.

The tests (`tests/test_bus.py`): the topics' names; a record byte for byte as the reference implementation's
producer writes it, its messages read with their further fields left, and its dispatcher leaving the agent
families; the envelope against its schemas, and the refusals with every problem; the clients' start
positions, commits, a handler's failure read again, and a stop's record read by the next client of the group,
in the process and over stand-ins of aiokafka. `tests/test_lifecycle.py`: the reference agent realized from a
request and each report validated against its schema, with its causation and key; an instantiation that fails
answered on the up topic; refusals with every problem, GEN-STALE, an envelope that does not hold, and requests
for another domain left; a termination confirmed, the copy's suspension published and the AgentInstance gone;
a termination refused; one not asked over the bus published to the requester; an authority record raising the
copy, its change published and the same record again changing nothing; five records that do not hold
(another sender, key, generation or instance, a `seq` that does not follow), each changing nothing and logged
with its reason; a realization stopped with the agent host answered when it starts; and
`test_19_1_a_repeated_request_is_answered_once`, over generated sequences of repeats, new messages under the
same key and restarts.

## The process (Section 15)

`python -m u6g_agenthost run --config /etc/u6g/agenthost.yaml` runs the agent host. Its configuration
(`schemas/agenthost/agenthost-config.schema.json`, provisional) holds the site and the platform's values the
realization puts into every pod; the AI/ML domains whose grants and records it verifies, each by the file of its
key set; the catalog, a signed snapshot verified at the start or the catalog as code for development; the bus,
with the domain's identifier at the IDMO and its TLS files; the AuthorityService's address and TLS files; the
systems it acts on; the operator's retry, sweep interval and liveness endpoint; and the procedures' times. A
configuration that does not hold is refused with every problem found, and the process ends with status 2: the
problems of its form first, then, read together before anything connects, those of the files it names (a key
set that cannot be read, a snapshot that does not verify, TLS files that are missing or do not hold a chain,
its key and the authorities).

| Part | Starts | What it is |
| --- | --- | --- |
| the operator | first | Kopf over the agents' namespace (u6g_agenthost.operator), answering the liveness probe; a realization the agent host stopped during is reported by it |
| the agents' topics | once the operator runs | the bus's administration, where the configuration puts them on the bus |
| the bus | then | the client of `u6g_adapters_idmo.kafka`, with the agent host's mutual TLS where configured, renewed files read at the next connection |
| the AuthorityService and the ApprovalService | then | gRPC on one address; with TLS files, it requires each runtime's certificate and reads renewed files at the next handshake; the recommendations expire as their validity ends |
| the endpoint on the bus | last | `Lifecycle.start`: the down topic, the topics of the instances held, and the answers a stop left owed |

SIGTERM and SIGINT stop the parts in the reverse order, the endpoint's procedures first, so that what they leave
is concluded at the next start (the operator's and the endpoint's conclusions, above); a part that does not stop
cleanly is logged and the others still stop. The operator has a stop of its own, set once the others have
stopped: Kopf cancels, as it ends, every task of the event loop begun after its start, the other parts' among
them. Renewed TLS files take effect without a restart once they hold together, until then the current ones
serving: the AuthorityService's at its next handshake, and the bus's clients' at their next connection
(`u6g_agenthost.tls.ClientContext`, whose every new connection takes the context of the files as they are, so
that connections made already keep theirs). The bus's context is Python's default one, which since Python 3.13
verifies X.509 strictly: the bus's certificates and the agent host's carry the authority key identifier, and
their authorities a subject key identifier and key usage.

Each system the realization acts on is named in the configuration with what serves it, and nothing is taken by
default. The agents' topics go on the bus through its administration (`KafkaTopics`: one partition each, so that
the instance's messages keep their order, with the site's replication; a topic that exists or is gone is no
error), or to the stand-in. The admitted descriptors are pulled from the OCI registry the configuration names
(`u6g_agenthost.registry`), each by the reference the request names,
`oci://<registry>/<repository>@sha256:<hex>`, and from no other registry: the descriptor artifact's manifest by
its digest, then its one layer, each checked against its digest (`u6g_catalog.oci`); the credentials, where the
registry asks for them, are read from their files at each pull, so that renewed ones serve. For development they
are read from files the pod mounts (`u6g_agenthost.files`), each as `sha256-<hex>.yaml` by the digest of its
reference. The placements are the ones the agent host's own feasibility answers fixed (below), or, for
development, files as `<resource name>-g<generation>.yaml` in the form of
`schemas/agenthost/placement.schema.json`; a file that cannot be read or does not hold refuses the request with
its problem. The DMO's services, OpenBao's leases, the fabric endpoint and the Actuator's transactions are the
stand-ins of `u6g_agenthost.memory` until their site sides are built: they keep what they hold in memory alone,
inject no fault and keep no log. The probes of the bindings go to the runtimes' flow ports where
`systems.links` is of the kind `flows` (The binding manager, above). The runtimes' registration entries go to
the SPIRE server where `systems.identities` is of the kind `spire` (`u6g_agenthost.spire`): its entry service
at the server's admin socket, `unix:///<path>`, where SPIRE takes every local caller as an administrator, or at
its address over mutual TLS with the agent host's files, its SPIFFE ID one of the server's admin identities and
the server's certificate naming the host dialed, as gRPC checks it; the entries' parent is the site's
`parentId`. A registration SPIRE holds already is found again (ALREADY_EXISTS), and termination removes every
entry of the identity, page by page, an entry gone meanwhile no error; any other answer of the server refuses
the step with its code and message.

The tests (`tests/test_process.py`): a configuration that holds validates against its schema and is read; one
that does not is refused with every problem, durations of no fixed length among them, and ends the process with
status 2; a key set that cannot be read, a catalog snapshot that does not verify, TLS files that are missing and
a key that is not its certificate's are refused together, and a signed snapshot gives the catalog; descriptors
and placements read from their files, and refused where they cannot be read or do not hold; the descriptors
pulled from the OCI registry's stand-in with token authentication, and refused where the reference names another
registry, a manifest the registry lacks, an artifact that is no descriptor or no reference at all, or where the
credentials are stale or missing, renewed credentials serving at the next pull; the agents' topics made and
removed through stand-ins of aiokafka's admin client; the AuthorityService refusing a runtime without a
certificate, keeping its files while a renewal is half written and taking the renewed ones without a restart;
the bus's clients presenting the renewed certificate at their next connection, against a TLS server that
requires theirs, and the current one while a renewal is half written; the whole agent host against the API
server's stand-in and the bus in the process: a request realizes the reference agent, the runtime's client
watches its copy on the AuthorityService, Kopf answers the liveness probe, a termination is confirmed and the
AgentInstance goes through the operator, and a stop ends the parts; a stop before the operator is ready, which
ends it without an error; and the operator answering its liveness probe while a part takes its time to stop,
that part's own task ending by its stop.

## The deployment

A site installs the agent host from its chart, as the steps of onboarding a domain say (Section 28.1): `helm
install agenthost deploy/charts/u6g-agenthost -n u6g-system -f <the site's values>`. The values are the agent
host's image, its resources, its time to stop, the Secrets and ConfigMaps that hold the files its configuration
names, the peers of its network policy, and that configuration; nothing has a default, and Helm refuses values that lack one with each problem
(`values.schema.json`, draft 7, with the configuration's schema in it). `deploy/site/tx-1.values.yaml` is an
example, its addresses placeholders.

| Object | What it holds |
| --- | --- |
| the custom resources | the six definitions of `crds/`, which Helm installs with the first release |
| the service account and its access | a Role and a RoleBinding in the agents' namespace and in the stream layer's |
| the configuration | a ConfigMap, read by the agent host at `/etc/u6g/agenthost.yaml` |
| the Deployment | one pod, which Recreate replaces, since Kopf runs standalone and a second pod would handle the same events; the liveness probe asks Kopf's endpoint and the readiness probe the AuthorityService's port; the configuration's checksum starts a new pod when it changes; the pod runs as a user of its own, with a read-only root and no capability |
| the AuthorityService's Service | named after the address the runtimes reach it at, `config.site.authority`, which must be `<service>.<release namespace>.svc:<port>` on the port the service listens on |
| the network policy | the pod's own: in, the runtimes of the agents' namespace on the AuthorityService's port, and the kubelet's probes from the nodes the site names; out, the name service of kube-system and the egress rules the site names to the Kubernetes API, the bus, the registry of the admitted descriptors, the Data Continuum's stream layer (the runtime events and the probes of the bindings over it) and the node's Collector; nothing else |

The access is the cluster's calls and the operator's watches, nothing more (`u6g_agenthost.kube.rules`, written
to `files/rules-agents.yaml` and `files/rules-stream.yaml`): in the agents' namespace, the kinds the agent host
creates there (ConfigMaps, service accounts, Services, Deployments, network policies and its custom resources)
to read, list, apply, replace and delete, the status of its custom resources, the watches of the
AgentInstances, the AuthorityCopies, the Bindings and the Holds, and the events Kopf posts; in the stream
layer's, its KafkaTopics and KafkaUsers. The cluster lists each kind in the namespace it creates that kind in,
so the access to list stops at those namespaces too, and Kopf, with its scanning off, asks nothing of the
cluster beyond them.

The network policy's peers are the site's, as the cluster's policies see them: the nodes' address blocks for
the probes, the API server's address and port (the endpoint behind the Service of the API, on most networks),
the bus's brokers, the registry, the stream layer's brokers and the node's Collector, each as egress rules of a
NetworkPolicy (`networkPolicy` in the values,
whose peers and rules `u6g.charts` gives every chart of the platform). The runtimes' own policies let them reach
the platform's namespace (The network policies, above), and this one takes them on the AuthorityService's port
alone.

`crds/`, `values.schema.json` and `files/` follow the code: `python -m u6g_agenthost chart` writes them, and a
test compares them. The templates check what the schema cannot: the authority's address, Kopf's liveness URL,
mounts over the configuration's file or `/tmp`, and descriptors pulled from a registry the policy gives no rule
to reach. Helm's `toYaml` writes small numbers as `5e-05`, which YAML
1.1 reads as a string, so the agent host reads its configuration with the numbers of YAML 1.2.

The image (`services/agenthost/Dockerfile`) builds as the fault proxy's does: its base by digest, the
third-party packages of `uv.lock` with their hashes (`requirements.lock`), the platform's four packages built in
a stage of their own with a locked build backend, the catalog as code at `/opt/u6g/catalog` for development,
and a user of its own.

The tests (`tests/test_agenthost_chart.py`): the chart's written parts against the code; the values' schema in
draft 7 with patterns Go's regular expressions read; values that leave out what a site names refused with each
problem; the example's configuration read by the agent host, each file it names under a mount or in the image;
a configuration with numbers as Helm's `toYaml` writes them; the access rules against the cluster's kinds and
calls; the image's locks. Where Helm is installed, and in the pipeline, which has it: the chart lints and renders
the example into its objects, the configuration unchanged and the network policy as the values name it, and
refuses another authority's address, a mount over the configuration's file, a registry of descriptors with no
rule to reach it and values without what a site names. Locally, the network policy's values refuse a peer of
both kinds or of none, a malformed address block, an empty rule and a port without its number.

## The feasibility request (sequence 19.2, step 3)

Admission asks the domain whether it can realize the agent before it derives the grant: AgentFeasibilityRequest,
from one of the domain's AI/ML domains or the IDMO, on the domain's down topic, with the request that asks, the
descriptor by digest and the values bound at instantiation. The request names no instance: the agent host
assigns the instance its identity and first generation, as the DMO does when it realizes an agent ([FW] 9.1).
The identity is `<site domain>/<descriptor identity>/<local identity>`, the local identity
`<the request, readable>-<the first eight hex digits of the SHA-256 of sender/request>`
(`InstanceName.assigned`), so that the same request is answered for the same instance and two requests for two;
the generation is 1. The exchange is correlated by `<sender>/<request>`, its key
`<sender>/<request>/<domain>/feasibility`. The agent host answers with AgentFeasibilityResponse on the up topic,
its envelope naming the instance and generation it assigned, once per key (Section 19.1), and keeps the answer
(`ans-<resource name>-g<generation>-feasibility`); a request under a new key is answered anew. Where the agent
is feasible, the answer fixes the placement the instantiation of the generation takes (`AnsweredPlacements`),
and the realization resolves each capability's runtime configuration with it. The instantiation that follows
names the instance and generation; the agent host realizes it where the instance is the one it assigns the
request the grant answers, of the sender, and writes the identity into the AgentInstance (`spec.instance`).

A replacement, a new descriptor version or a change of objective, scope or service tree ([FW] 9.6; decision of
2026-12-24), is asked by a request whose `replaces` names the instance and the generation it replaces: the
newest generation the agent host holds of an instance of the domain, in service, of the same descriptor,
admitted by the AI/ML domain that sends the request. The answer assigns that instance its next generation,
above every generation the agent host assigned it in a kept answer, so that the generation of a replacement
that failed, retired at the fabric, is assigned no more ([FW] 3.11; decision of 2026-12-27); it goes under the
replacement request's correlation, and is kept as any other, the same request under its key answered for the
same generation. A replacement that does not hold is refused with every problem, `GEN-STALE` for a generation
older than the newest. The instantiation of the next
generation carries a grant answering the replacement's request, and the agent host realizes it beside the
incumbent, which keeps its authority until the replacement passes its gate ([FW] 9.6.1).

A restart raises the instance's next generation through the same handover ([FW] 3.11, 9.6.1; decision of
2026-12-27). A runtime asks it after overruns in a row, as `LOGIC_RESTARTED` on the AuthorityService, and the
agent host restarts the generation in service whose gate has run, a local agent's, with no other generation
beside it: it assigns the next generation above every one it assigned the instance, answers a placement for it
and keeps that answer, registers the generation at the fabric beside the incumbent (`Fabric.register`), and
realizes it with the incumbent's descriptor, grant, values and model endpoints (`spec.endpoints` of the
AgentInstance), its AgentInstance naming the operation (`spec.operation`: `restart`, its reference, the
generation it replaces and its cause). Its first `AgentInstantiationStatus`, to the instance's requester on
the agent's topic, names the operation, so that the admitting AI/ML domain's registry takes the generation
before it goes live; its gate then runs, and the registry's first record granting it authority is the switch.
A new generation whose realization or gate fails ends: its generation retired at the fabric and its end
confirmed on the agent's topic, and the incumbent keeps its authority; the next restart takes a generation
above it. A move is the same handover with the operation `move`, raised once the domain's orchestration
reports it.

`u6g_agenthost.feasibility` computes the answer, as [FW] 3.8 gives the effective latency and the class
assignment:

| Part | What the agent host does |
| --- | --- |
| pods | each group the descriptor declares, then each capability alone, each at the first tier the site offers (`site.tiers`) among those every capability of the pod allows, in its first capability's order of preference |
| affinities | to a source, one of the domain's sources; to a controller, one the domain reaches (`site.controllers`); to another capability, the same tier; any other is refused |
| bindings | each declared flow on the first kind the descriptor permits that the site achieves at its rate, freshness and delivery, with the latency the site gives for the kind (`systems.links`) |
| loop latency | the capabilities' declared latencies, the bindings on the loop's path (its observation, insight and intent flows), the runtimes' overhead per cycle (`platform.overhead`), and per action type its mediation (the fabric's verdict latency, `site.mediation`, where the action is mediated; none under an envelope or a policy) and its verification (the catalog's typical latency of the declared method within the transaction, the declared timeout where the catalog gives none, none where deferred); the largest over the action types |
| class | the declared class and budget where the loop latency lies within the budget; else, where the class policy is `acceptLower`, the class whose range holds the latency with the latency as the budget, `lowered`; else a refusal. A real-time agent's every action type is authorized by an envelope or a policy and verified later, and it runs on the Rust runtime, which the site offers where `platform.runtimeImages.rt` names its image |
| fixed placement | the effective class and budget, each pod's tier, and each term scaled by the budget over the loop latency: each capability's deadline at least its declared latency, the mediation deadline, and each flow's latency, the loop's terms filling the budget |

The domain's facts that the resolution of the runtime configurations needs (each source kind's source, the
catalog's entries) are checked at feasibility too, by resolving them with the fixed placement. Every problem is
in the diagnosis with the reason code ADM-FEASIBILITY, and a refused agent gets no fixed placement. The
placement carries the effective budget, against which the realization checks the deadlines, since a lowered
class's budget lies beyond the declared one; the realization records the lowering as a warning in the resolved
configuration, and refuses a placement faster than the declared class or lowered against the class policy. Each
pod runs at the tier the answer proposed for it, where the latencies the placement allots were found: its
Deployment's node affinity names that tier alone.

The reference agent's loop takes 12.87 s with its in-transaction verification by its Monitoring System (the
catalog's typical latency, 10 s), beyond its declared budget of 5 s: its policy accepts a lower class, so it is
admitted in the non-real-time class with a budget of 12.87 s, its deadlines its declared latencies.

The tests (`tests/test_feasibility.py`): the reference agent's answer, which holds its schema; a loop within its
budget keeps the declared class, its terms filling the budget;
`test_fw_3_8_the_class_assignment_holds_the_loop_latency` over generated declarations and site figures; and the
refusals, each with every problem. `tests/test_lifecycle.py`: the answer on the up topic, a repeat under its key
given the same message, and the instantiation realized with the placement the answer fixed and the lowering as a
warning; a request from a domain that is none of the domain's AI/ML domains refused, and an instantiation
without a fixed placement refused. `tests/test_realization.py`:
`test_fw_3_8_a_lowered_class_is_a_warning_of_the_resolved_configuration`, the lowering kept as a warning, and
refused where the class policy keeps the declared class or the placement is faster than it;
`test_each_pod_runs_at_the_tier_its_placement_gives_it_or_nothing_is_created`, a pod given two tiers, a tier one
of its capabilities does not allow, or none, refused before anything is created.

## What follows

The image's build and the chart's install on the lab's cluster, with the lab's peers of the network policy; the other
placements tried before the class is lowered, and a global agent's portion of a service tree; the SPIRE, OpenBao
and DMO sides of the ports, and the agents' topics' access rules on the bus; the image of the process that hosts
a runtime and its entrypoint (`docs/design/runtime-process.md`); the publication of observations on the domain's
topic in the pod's policies; the audit chain's records of each procedure; the check of a realization on the
lab's cluster; and the rest of item 1.10: the holds' registration with the fabric and their standing assurance
signal (the Hold's `fabric` and `signal`), a reserved hold the platform detects, the holds an operator places
and releases from the command line (`u6g hold create`, `u6g hold release`, a person's release recorded in the
status), the approvers' side of the approval service and their sign-in, the approvals in the audit chain,
`ObjectiveUnachievable` reported on from a `BUDGET_EXHAUSTED`, the flows' `BINDING_FAULT` from the binding
layer, the copy's action space narrowed where a verification cannot be proven, and the gate run again when its
cause changes.
