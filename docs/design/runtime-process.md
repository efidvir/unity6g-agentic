# The process that hosts a runtime (item 1.10, Section 15)

Each capability's runtime container runs one process, the entrypoint of the runtime's image. The agent host
gives it what it reads: the pod's environment, the runtime configuration at `/etc/u6g/runtime.yaml`, the volume
of sockets it shares with the logic container, and the node's SPIRE socket (`u6g_agenthost.objects`).
`u6g.process` holds what the process does with them; this note says what it starts, in which order,
what each capability needs beside its configuration, and what is still open.

## What the pod gives it

| Variable | Holds |
| --- | --- |
| `U6G_CONFIG` | the runtime configuration's path, `/etc/u6g/runtime.yaml` |
| `U6G_INSTANCE`, `U6G_CAPABILITY`, `U6G_GENERATION` | the deployment's identity: they must be the configuration's |
| `U6G_PORT` | the port of the runtime's flows, 8443 for the first capability of a pod and the next ports for the others |
| `U6G_LOGIC_SOCKET`, `U6G_GATEWAY_SOCKET` | the logic's socket and the runtime's gateway socket on the shared volume |
| `SPIFFE_ENDPOINT_SOCKET` | the node's SPIRE Workload API, `unix:///<path>` or `tcp://<IP address>:<port>` as the SPIFFE Workload Endpoint gives it |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | the node's Collector, which the configuration's `telemetry.endpoint` names too, the address the process exports to |
| `U6G_LOG_LEVEL` | the level of the structured logs |

The process refuses to start with every problem found: a variable missing or malformed, a configuration that
does not hold its schema, or one whose instance, capability or generation is another than the environment's.

## What it starts, and in which order

Before anything, the export of its spans and metrics (`u6g.telemetry.exporting`): the SDK's providers, made the
process's own, export over OTLP/gRPC to the Collector of the configuration's `telemetry.endpoint` (plain HTTP/2
for `http://`, TLS for `https://`), the metrics every 10 s, a trace started in the process sampled at
`telemetry.sampling` and one that continues a remote trace following its parent; the resource is the service
`u6g-<capability>` with the instance, generation, capability, domain and latency class. As the process ends,
the providers export what they hold.

1. The reporter of events (`u6g.runtime.events`), so that whatever follows can report.
2. The authority client on the configuration's `authority.address`, its `AUTHORITY_UNKNOWN` going through the
   reporter, and the watch of the capability's realized bindings on the same address (below).
3. The logic client on the logic's socket.
4. The capability's runtime and its pipeline, from the configuration and the systems the site gives (below),
   the fault log handing each fault to the reporter and the runtime's situations going to it too.
5. The flow port on `U6G_PORT`: the FlowService with `GateCheck`, and `VerifyRead` for a Monitoring System.
6. The bindings: each input message delivered to the pipeline, each output published on its binding, the
   binding layer following each set of the bindings the agent host realized for the capability.

The process is ready once its copy is known, its state store answers (a Decision Engine's and an Actuator's)
and its fabric serves (a Decision Engine's), the logic answered `Describe` with the build the descriptor pins,
and its bindings are open, the binding layer following a set that holds every binding its configuration names;
each change of readiness goes to the agent host as `READINESS_CHANGED`. A process
that lost its copy's stream, its state store or its fabric binding reports it with `DEM-FAIL-CLOSED`: its
decisions stop in the runtime (mediation and the store's checks fail closed), and its copy stays as it is. The
fabric's loss goes as a `BINDING_FAULT` too, once each time it stops serving. On SIGTERM it stops taking
inputs, lets the cycles in flight end within their deadline, reports itself not ready (`stopping`) and stays so
whatever a look at its readiness finds from then on, gives the reporter the rest of the pod's grace to send what
it holds, and closes everything in the reverse order.

## What each capability needs beside its configuration

| Capability | From the configuration | From the site |
| --- | --- | --- |
| Monitoring System | its metrics, its sources with their kinds, patterns, adapters' references and the site's settings of each adapter, its live observation | its sources' read-only credentials from OpenBao |
| Analytics Engine | its analytics settings | the model and feature gateways (the AI/ML domain's serving and feature store) |
| Decision Engine | the state store, the fabric's address, its gates, stability controls and decision settings, the Monitoring System it reads its targets' state from | the state store's credentials; the current state of the targets where its agent realizes no Monitoring System; the approval service |
| Actuator | its actuation settings, its adapter's reference and the site's settings of it, the issuers' key sets, the read-back address | the controller's credentials; the domain's outcome stream |

## Open points

1. The secrets: each generation's credentials from OpenBao, read with the runtime's identity (Section 22).
2. The runtimes' SVIDs on a site: the agent host registers each capability's runtime in the SPIRE server
   through its entry service (`u6g_agenthost.spire`), with the DNS names its peers dial; the lab's SPIRE, its
   server, the entries' parent and the agents' attestors, comes with the laptop session's report (the owner's
   word of 2026-12-13).

## The identity

The runtime takes its identity from the node's SPIRE agent (Annex B, `SPIFFE_ENDPOINT_SOCKET`):
`u6g.identity.WorkloadIdentity` is a client of SPIFFE's Workload API, written from SPIFFE's own definition of
it (`proto/u6g/vendor/spiffe`, Apache-2.0; decision of 2026-12-13).

- It follows `FetchX509SVID`, with the header the Workload API requires on every call
  (`workload.spiffe.io: true`), and holds the first SVID of each answer, the workload's default: its SPIFFE
  ID, its chain, its key, and the authorities of its trust domain with the federated ones. An answer that
  does not hold together (no SVID, a SPIFFE ID other than the leaf's, a chain, bundle or key that cannot be
  read, a key other than the leaf's, an SVID already expired) is refused with each problem, and the SVID
  held stays. A lost stream is followed again after a delay that doubles up to the ceiling.
- The endpoint is `unix:///<path>` or `tcp://<IP address>:<port>`, as the SPIFFE Workload Endpoint has it.
- Each SVID held has a version. The flow port's credentials take the current SVID at the next handshake once
  the version changed, and require the peer's certificate; a client's channel (`RotatingChannel`) opens again
  with the current credentials once the version changed, the calls in flight ending on the channel they began
  on, which closes after a grace of 30 s. The authority's watch, the events, the fabric, the approvals and the
  read-back all open their channels so.
- A peer's SPIFFE ID is the `peer_spiffe_id` gRPC gives from the session. A client checks the server's
  certificate against the name it dials, as gRPC does: a capability's SPIRE entry names the DNS names its
  peers dial, the agent host's Service among them.

## The bindings

The binding manager realizes each declared flow and keeps what the binding's kind realized in its Binding
resource (`u6g_agenthost.bindings`, Annex A.4). A runtime watches its capability's on the AuthorityService's
`WatchBindings` (decision of 2026-12-13; `u6g_agenthost.realized`):

- The set holds every Binding of the instance's generation whose producer or consumer is the capability, from
  the moment its realization is written, before the probe, so that the runtimes open it for the probe to
  arrive. Each comes with its name as the configuration gives it, its flow, its kind, its endpoint
  (`unix://<socket>` of a local binding, the serving runtime's Service of a direct one) or its stream (one over
  the Data Continuum), the workload identity of the capability at its other end and the producing end's
  generation its record holds. A binding without that generation, or of a kind the runtime does not know, is
  left out of the set, with a warning.
- Each realization of a binding takes a version above every other binding's of the instance, whatever their
  generation (`status.version`); a set's version is the highest of its bindings'. It increases with every
  binding realized, the first time or again, and holds across the agent host's restarts, the resources being
  the cluster's.
- A watch sends the current set, then each later version once, until the agent host holds the generation no
  more; the operator wakes the watchers at every change of a Binding. A watch without its instance, one of the
  four capabilities or its generation is refused with `INVALID_ARGUMENT` and `ING-SCHEMA`; one of a generation
  the agent host does not hold with `FAILED_PRECONDITION` and `GEN-STALE`.
- The runtime (`u6g.authority.bindings.BindingsClient`) takes each set of its instance, generation and
  capability that differs from the one it holds, whatever its version, so that a set shrunk at termination
  reaches it too, and keeps the last one while the stream is lost, watching again after a delay that doubles
  up to the ceiling. The process hands each set to its binding layer (`BindingLayer.follow`), which opens each
  binding the set holds that it does not, opens again each whose realization changed and closes each the set
  left; a binding the configuration names that the set the layer follows lacks keeps the process from being
  ready.
- The binding records ([FW] 3.11; `u6g.runtime.records.BindingRecords`): of each input binding the producing
  end's generation, from the configuration's generation, the instance's own, and moved forward by each set the
  process follows. The pipeline's ingress discards a message of an older generation than its binding's record
  with `GEN-STALE`; before it takes one of a newer generation, the process asks the agent host for the current
  set on `GetBindings` (`BindingsClient.refresh`), and the message is taken where the refreshed record holds
  its generation, discarded with `GEN-STALE` otherwise. Messages that come while a refresh is under way wait
  for it. The tests (`tests/test_runtime_core.py`, `tests/test_bindings_watch.py`):
  `test_fw_3_11_a_message_is_fenced_by_its_binding_record_refreshed_before_a_newer_generation` over generated
  records, generations and refreshes; the configuration's records; one refresh for messages that wait; and a
  process that refreshes on `GetBindings` before a newer generation.

## The image and its entrypoint

`runtime/python/Dockerfile` builds the runtime's image, which the agent host names in each runtime container
(`platform.runtimeImages.python`): the third-party packages of `uv.lock` with their hashes
(`runtime/python/requirements.lock`, written by `uv export` for the two packages of adapters, which take the
runtime's), and the runtime and its source and southbound adapters built from the repository with the
platform's lock of its build backend; pip's index comes from the build arguments `PIP_INDEX_URL` and
`PIP_TRUSTED_HOST` where a site names one. It runs as the user 10001 and its entrypoint is `python -m u6g`
(`u6g.entrypoint`):

1. the pod's environment and the runtime configuration, refused with every problem (exit status 2);
2. the identity from the node's SPIRE agent within 30 s (exit status 1 without it);
3. the systems of the capability: the binding layer, a Monitoring System's source adapters and an Actuator's
   adapter of its controller binding made from their settings (adapters refused: exit status 2);
4. the process, until SIGTERM or SIGINT; then its stop within 25 s, inside the pod's grace of 30 s, the
   adapters closed after (exit status 0).

An image holds the packages its Dockerfile builds and those of its lock, so each package declares every
package it imports (the runtime declares `jsonschema`, which the Analytics Engine's runtime takes), and an image
builds each package of the repository that its packages take (the AI/ML domain's image builds the mediator,
which the command line's package takes). `tests/test_runtime_image.py` checks both for the four images, each
module and each copied script imported with Python's own modules, the image's packages and its lock's alone.

The image gives no capability yet the generation's credentials from OpenBao (the adapters take none, as the
lab's TeraFlowSDN asks none), an Actuator's domain outcome stream (its feedback goes on its outcome bindings),
or an Analytics Engine's model and feature gateways (its model check at the gate names their absence; the open
points). A Decision Engine reads its targets' state through the Monitoring System its configuration names; one
whose configuration names none is refused, the problem named. The binding layer reaches the stream layer the
configuration names with Kafka's client (aiokafka), without TLS as the lab's stream layer has none.

## The flows of the bindings

`u6g.binding.flows.FlowBindings` is the binding layer (Sections 14.2 and 14.5, Annex A.1). Each binding has a
serving end and a calling end: observations, insights and feedback are server streams of the producer's
runtime (`Observations`, `Insights`, `Feedback`), which the consumer's subscribes to; an intent is a unary call
of the Decision Engine's runtime to the Actuator's (`Intent`). A local binding is served on its socket on the
pod's shared volume without TLS, a direct one on the serving runtime's flow port over mutual TLS, the caller's
SPIFFE ID being the binding's peer (`u6g.identity.peer_of`).

- A message is a `FlowMessage`: a fresh identity, the producer's generation, the contract, the document's JSON
  form as the stream layer's records carry it, its egress, and its place in the producer's epoch. The JSON form
  keeps the document as the producer wrote it: the digest a verdict binds (`u6g.fabric.token.intent_digest`)
  holds at the Actuator, which a document passed through the Protocol Buffers form of the semantic objects does
  not keep (its timestamps and whole numbers are written again).
- The producing end keeps the latest 1000 messages of each server stream. A subscription of a binding delivered
  at least once receives those after the last its consumer processed (`Subscribe`: the producer's epoch and the
  message's place; from the oldest kept where the producer started again), then each one published; one
  delivered at most once receives those published from then on.
- The consuming end subscribes from the last message it processed, again after a loss with a delay that doubles
  up to the ceiling, each loss reported once as a `BINDING_FAULT`, and delivers each message of its binding
  whose identity is none of the latest 1000 it took; the pipeline's ingress fences its generation.
- The Decision Engine's runtime sends the intents of each binding in order, each again with the same identity
  until a receipt answers it, or the intent's validity ends, which counts as a `BINDING_FAULT`. The Actuator's
  runtime answers `ACCEPTED` once it delivered the intent, `DUPLICATE` for an identity it took already, and
  `REFUSED` with the code of the check that rejected it.
- The serving end refuses a binding it does not serve for the flow, another transport than the binding's
  realization, and a caller other than the binding's peer with `PERMISSION_DENIED` and `ING-ORIGIN`, and a
  subscription or a probe of another generation, and an intent its binding records discard, with
  `FAILED_PRECONDITION` and `GEN-STALE`; it answers a binding whose realization it has not taken yet with
  `UNAVAILABLE`, as the calling end may take it first.
- The probe (Section 14.3): the agent host calls `Probe` on the flow port of the runtime at the binding's
  calling end (`u6g_agenthost.links`), which sends one probe over the binding (a subscription asking for one, or
  an intent marked as one) and answers whether it arrived and validated within the deadline, with the time from
  sending to arrival. The request names the version of the binding's realization: the runtime answers it
  pending while the realized bindings it holds are of an earlier version, or while the serving end answers
  `UNAVAILABLE`, and the agent host asks again within the probe's time. A probe that names no deadline or no
  version is refused with `INVALID_ARGUMENT` and `ING-SCHEMA`.
- The process serves the capability's checks and the layer's flows on its flow port (`FlowPort`), reports the
  layer's faults as `BINDING_FAULT` events, and hands the layer each set of its realized bindings; the layer
  opens a local binding's socket where it serves it and subscribes to each server stream it consumes, opens
  them again where the realization changed and closes those the set left.
- A binding over the Data Continuum (observations and insights alone, [FW] 3.5.10) carries its flow on the
  stream the agent host realized, `u6g.flow.<instance resource name>.g<generation>.<flow>`, of the stream
  layer at the configuration's `streamLayer.address` (`u6g.stream.KafkaStreams`). The producing end forms each
  message of its outbox as a record of the stream (`u6g.stream.flow_record`: keyed by object and metric, or by
  subject and insight type, the flow's headers) and sends them in order: delivered at least once, each again
  until the stream layer takes it, from the oldest the outbox keeps, and on a new stream from the first it has
  not taken; at most once, each once, from the realization on. The consuming end reads the stream in its
  capability's group, `<instance resource name>-g<generation>-<capability>` as the access lists name it,
  leaves out a record of another binding, and delivers each message whose identity is none of the latest 1000
  it took, its generation fenced at the pipeline's ingress, the group's position committed past the record
  before the delivery at most once and after it at least once (Section 14.5). Each end reports each loss of
  the stream layer once as a `BINDING_FAULT` and reaches it again after a delay that doubles up to the
  ceiling. A flow of intents or outcomes realized there, a realization without its stream, an input without
  its delivery and a configuration without its stream layer are each reported as the binding's fault.
- The probe of a binding over the Data Continuum: the producer's runtime sends a probe record of the
  realization's version on the stream when the agent host asks (`u6g-probe`, keyed by the binding), answering
  once the stream layer holds it; the consumer's answers once a probe record of that version, sent after its
  call began, arrived, with the time from its egress to its arrival, and pending where none came within the
  deadline (`u6g_agenthost.links`).

## The feature gateway and the runtime's gateway

An Analytics Engine that pins a feature set reads it from the admitting AI/ML domain's feature store, on
Feast's HTTP interfaces (decision of 2026-12-13). The agent host writes the store into the runtime
configuration from its site configuration (`site.featureStore`, refusing the realization of such an agent where
the site names none): the feature server's URL, the registry server's, the project, the join key of the
entities and the refresh. `u6g.ae.features.FeatureGateway`, which the entrypoint gives the capability, holds
three roles:

- the reads: `get-online-features` of the pinned feature service for the entities under the join key, a value
  for each feature and entity whose status is `PRESENT`, the join key's column left out; another status, an
  answer whose columns do not hold together, or no answer is refused;
- the runtime's own reads for the validity check of a model, which are synchronous: the values the last read
  gave for each subject asked for, read again at each refresh, and dropped after three reads without them;
- the activation gate's model check: the version of the feature service, from the tag `version` of its record
  in the registry server (`/api/v1/feature_services/<service>?project=<project>`), compared with the pin; a
  registry that cannot answer is named in the check's mismatches.

The process serves the runtime's gateway (`RuntimeGateway`, Annex A.2) on the gateway socket of the pod's
shared volume, the logic's only route out: `GetFeatures` reads the pinned feature set through the feature
gateway within the call's deadline, refusing another feature service (`PERMISSION_DENIED`), a request without
entities (`INVALID_ARGUMENT`) and, where the capability reads no feature set or has no feature gateway,
answering `UNIMPLEMENTED`; a store that does not answer gives `UNAVAILABLE`. `Infer` goes through the model
gateway (below). The source and tool gateways and the logic's own key space answer `UNIMPLEMENTED` until their
items. A gateway socket that cannot
be served refuses the process.

## The adapters' settings

The catalog names the adapter of each source kind and controller binding (`module:attribute`, its factory). The
site's settings of each adapter, its endpoints and the label of a monitoring component's KPIs among them, reach
the runtime configuration from the agent host's site configuration (`site.adapters`, by the kind's or the
binding's reference), as the state store's and the fabric's addresses do (decision of 2026-12-13): each
source's `settings`, and the actuation's. The credentials stay in OpenBao.

`u6g.runtime.adapters` makes the adapters from them: `sources(config)` a Monitoring System's source adapters,
by the names of its sources, and `controller(config, credentials)` an Actuator's adapter of its controller
binding, the generation's credentials given as the factory's parameter `credentials`. A factory names in
`SETTINGS` the parameters a site may set; each setting names its parameter, and a whole number comes as one.
Every problem is refused at once, before any adapter is made: a factory that cannot be loaded or names no
settings, a setting no site may set (the credentials among them), and a parameter the factory needs that the
settings lack. A factory's own refusal of a value refuses too, the adapters made before it closed.

| Adapter | Its settings |
| --- | --- |
| `u6g_adapters_sources.tfs:MonitoringComponent` | `nbi`, `monitoring`, `questdb` and `label`; `sample_types`, `window_s`, `poll_s`, `overlap_s`, `timeout_s` and `table` where the site sets them |
| `u6g_adapters_southbound.tfs:TfsAdapter` | `endpoint`; `timeout_s` and `version_path` where the site sets them |

## What is built

`u6g.process` reads the environment and the configuration with every problem, and starts any of the four
capabilities in the order above with the site's systems as ports (`Systems`): the identity that gives its
channels and the flow port's credentials, the binding layer, a Monitoring System's source adapters and their
credentials, a Decision Engine's current state of its targets where its agent realizes no Monitoring System, an
Actuator's controller adapter and its domain's outcome stream. What a capability needs and lacks refuses the
process with every problem. A Monitoring System opens its sources as it starts, serves `VerifyRead` and
`ReadState` beside `GateCheck`, and closes them as it stops; a Decision Engine reads its targets' state by
`ReadState` on the Monitoring System its configuration names (`u6g.de.states`); an
Actuator reads back through the Monitoring System its configuration names, resumes the transactions its state
store holds, and stops its engine as it stops. A Decision Engine follows the decisions of the agent host's
approval service from its start (`WatchDecisions`), watching again once a watch ends, and after a failed one
after a delay that doubles up to the ceiling of the process's retries. Each process watches its realized
bindings from its start, its binding layer following each set. The image's entrypoint follows, with the
identity, the adapters made from the settings and the bindings watched (above).

The tests (`tests/test_runtime_process.py`) run the processes against the agent host's AuthorityService: an
Analytics Engine's lifecycle and readiness, a copy not held or lost beyond its lease, a logic of another build,
a Decision Engine's intent through the reference mediator, an advisory Decision Engine's intent leaving once an
approver approves it at the agent host, its watch of the decisions starting again, a Monitoring System's
process with an Actuator's, the Actuator verifying its execution through the other's flow port, and an
Analytics Engine's process holding mutual TLS with the agent host through its SVID, a runtime of another trust
domain refused. `tests/test_identity.py` tests the identity: the endpoint's forms, the answers read and refused,
the SVID followed and its stream again, and mutual TLS with rotation on both sides. `tests/test_bindings_watch.py`
tests the realized bindings: their versions, each capability's set, a binding realized again within the
generation, each version sent once, the sets a runtime takes, the watches refused, a property test naming
[FW] 8.1.2 over generated realizations and losses of the stream, and a process ready once the agent host
realized its bindings. `tests/test_runtime_adapters.py` tests the adapters made from the settings and every
refusal. `tests/test_runtime_image.py` tests the image's locks and build, each image's modules imported with
its lock's packages alone, and the entrypoint: its exit statuses, each capability's systems and adapters closed
after, an Analytics Engine's process run until stopped and a Decision Engine refused. `tests/test_flows.py`
tests the flows: observations over a local binding from the subscription, insights over a direct one resumed
after a loss and after the producer started again, intents sent until answered and taken once, the refusals of
the serving end, the probe and its pending answers, the sets followed,
`test_14_5_each_message_delivered_at_least_once_reaches_the_consumer_once_in_order` over generated losses and
repeats of the stream, and a Decision Engine's process taking its insight and sending its intent over local
bindings, the digest its verdict binds holding at the Actuator's end. `tests/test_probe.py` tests the agent
host's side of the probe: a probe that arrives once the calling end has started and both ends took the
realization, the refusals and the time running out, the configuration of the kind `flows`, and
`test_14_3_a_probe_asks_again_while_unsettled_and_ends_with_the_first_answer_that_settles_it` over generated
answers of the calling end. `tests/test_features.py` tests the feature gateway: Feast's answers read and
refused, the reads of the configured store, the refresh of the subjects asked for, the gate's model check by
the registry's version tag, `test_15_4_the_model_check_passes_the_feature_set_at_the_pinned_version_alone` over
generated records of the registry, the logic's `GetFeatures` and the gateway's refusals, the process serving
its gateway, the entrypoint's feature gateway closed after, and the agent host writing the site's feature
store or refusing the realization without one.

## The model gateway

A model hook whose serving is other than `embedded` is called outside the logic, at the instance's own endpoint
on the Open Inference Protocol, which the admitting AI/ML domain raised for that instance alone ([FW] 3.5.20),
with the digests its Model Registry records on Kubeflow's REST interface (A-5, A-39 and A-53 of STATE.md's
register). The agent host writes into the runtime configuration each pin's model, by the reference of the
descriptor's hook, its version, digest and serving, and, for an Analytics Engine with a model so served, its
model serving: the site's Model Registry (`site.modelRegistry`) and the instance's endpoints, which the
instantiation request carries, each with its hook, the model, its base URL, the name it serves the model under
and the digest the model serving reports it serves. The realization is refused where the site names no
registry, where a hook served outside the logic has no endpoint, and where its endpoint serves another model or
digest than the hook pins; the runtime's settings check refuses the same (`u6g.ae.runtime.endpoints_of`, the
rule both use). `u6g.ae.models.ServedModels`, which the entrypoint gives the capability, holds two roles:

- the logic's `Infer`: the request of the Open Inference Protocol posted as the logic sent it to the pinned
  version, `<inference>/v2/models/<name>/versions/<version>/infer`, within the call's deadline, and the
  endpoint's response answered with the pinned digest and the time it took. A response that names another
  version, or a version the registry records with another digest than the pin's, is refused
  (`FAILED_PRECONDITION`); a hook with no served model (`PERMISSION_DENIED`), a call without its deadline
  (`INVALID_ARGUMENT`) and a serving that does not answer (`UNAVAILABLE`) are refused too, and a language
  model's `generate` answers `UNIMPLEMENTED` until its item;
- the activation gate's model check: the endpoint's metadata of the pinned version names the versions it
  serves, and where they include the pinned one, the digest is that version's as the registry records it,
  compared with the pin; an endpoint that knows no such version, names none or names others gives no model,
  and the check fails.

The registry's record of a version: the registered model by the name the reference's path gives
(`registered_model?name=`), its version by name (`model_version?name=&parentResourceId=`) and the version's
model artifact (`model_versions/<id>/artifacts`), whose digest is the one its URI carries after `@`, an OCI
reference by digest, else its custom property `digest`; a version with two digests is refused. A version's
digest is read once and kept, as a version in the registry is immutable (R-2). The pod reaches the serving by
the rules of `site.modelServingReach`. The tests (`tests/test_models.py`): a hook's endpoint, matched by the
hook with its model and digest, and its refusals,
the registered model's name and the artifact's digest; the gate's digest of the version served, read once, and
none for another version, no versions, an unknown version or no record; an inference to the pinned version,
its digest and latency, and the refusals of another version or digest and of a failed serving; `Infer` on the
gateway socket with its refusals; the settings check and the entrypoint; and the property test
`test_fw_9_3_the_model_check_and_each_inference_hold_to_the_pinned_version_and_digest`.
