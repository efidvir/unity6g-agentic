# The minimal AI/ML domain, admission and the registry

## The AI/ML domain and the framework's parts in it

The AI/ML domain is its implementers' component, which the platform reaches through interfaces (the owner's
word of 2026-12-10). Before the partners' systems join, the lab and the development environment hold a minimal
AI/ML domain that hosts the framework's parts that belong there. It follows the architecture's description of
the domain ([ARCH] 4.2.3.6): an orchestrator, the domain's way in from the bus through its service adapter;
data management, which gathers data and chains the pipelines; an intent manager; an MLOps platform, with
Kubeflow named first; an MLOps orchestrator for the domain's resources; a sandbox to test models in; a conflict
resolution module linked to the Conflict Manager of the management level; and adapters to the trust layer and
the Data Continuum. Its pipelines train, serve and evaluate models.

The framework's parts in the AI/ML domain (specification Section 16) sit beside these components:

| The AI/ML domain's component | What the framework uses it for | How the framework reaches it |
| --- | --- | --- |
| The orchestrator and its service adapter | the way in from the bus: an agent's instantiation reaches admission | admission's interface (Section 16.1) |
| Kubeflow Pipelines | training, retraining, validation and promotion | a pipeline port, with Kubeflow's adapter |
| The model registry | the model a descriptor pins, which the gate's model check compares | a model registry port, with the adapter of Kubeflow's Model Registry |
| Serving, the inference pipeline | the Analytics Engine's model calls | the Open Inference Protocol, which KServe and Triton speak |
| The evaluation pipeline | a model's performance in operation, as evidence for the evaluation of agents | its results, read |
| The sandbox | a model tested before its promotion | the pipeline port |
| Data management and the data adapter | training data from the Data Continuum, where the Monitoring Systems publish | the Data Continuum |
| The trust adapter | admission's trust check | the trust layer's interface |
| The conflict resolution module | the link to the Conflict Manager | the fabric's adapter (Section 18.12) |

The framework's own parts in the domain: admission (work item 1.11), the agent registry with its relay of
authority records (1.12, below), the catalog (u6g_catalog), the evaluation of agents (1.13), the fabric's
cross-domain endpoint, the signing keys of grants and records, the registry of descriptor artifacts, and an
agent host for the global agents the domain owns.

What stands in, where the domain's owners have given nothing yet: Kubeflow kept to Pipelines, KServe in its raw
deployment mode, the Model Registry and their object store; thin stand-ins for the orchestrator with its service
adapter, the trust check and the conflict link. Each stand-in sits behind the interface the real component will
serve, so that the real one replaces it by a change of settings. Every assumption this rests on, and every
requirement the framework places on the domain, is an entry of STATE.md's register (A-1 to A-12 and A-38, R-1
and R-2, and A-37 for the trust check), to settle with the domain's owners.

The order of the work: the registry (1.12), admission with its feasibility exchange (1.11), the first evaluation
(1.13); the Kubeflow adapters and the Analytics Engine's model gateway, which reaches KServe and the Model
Registry (`docs/design/runtime-process.md`), with the pipelines' adapter to follow; then the charts, and the
install on the lab once the lab's capacity and the downloads are known and approved.

## Admission (Section 16.1; [FW] 3.4 and 3.5)

`u6g_admission` runs an instantiation request through the ten steps of Section 16.1 in their order. The first
step that refuses ends the request with a diagnosis of every violation it found, each under the step's reason
code of the family ADM- and, where the descriptor breaks one of its rules, with that rule.

| Step | What it checks | Its reason code |
| --- | --- | --- |
| fetch | the descriptor artifact by its digest; its content hash and its publisher's signature against the trust store; its signature, and a bill of materials of each artifact it lists, among its referrers | ADM-SIGNATURE |
| structure | the descriptor schema and the structure rules of the toolchain's lint; its dependencies, each platform service it requires run at the version required or a later one | ADM-STRUCTURE, with the rule (SCH-01 or STR-) where the lint's |
| semantics | every other rule of the lint, against the catalog; the digest of every catalog entry the descriptor uses is recorded | ADM-RULE, with the rule |
| trust | the trust service's assessment of the publisher and the artifacts, and a limit that lets the agent at least monitor | ADM-TRUST |
| classification | the composition, scope and conformance classes ([FW] 3.3.6 and 3.4.1), as the lint finds the composition class, and the declared latency class | ADM-CLASS |
| feasibility | the DMO's answer to AgentFeasibilityRequest, which fixes the placement and the effective latency class ([FW] 3.8) and assigns the instance its identity and first generation, an identity of the descriptor's at generation 1 ([FW] 9.1); for a replacement, which names the newest generation in service the registry holds of an instance this AI/ML domain admitted, of the descriptor's, in the request's domain, a generation of that instance above every one the registry holds of it, a replacement's that failed included ([FW] 9.6.1, 3.11) | ADM-FEASIBILITY |
| ceiling | the lowest of the composition class's, the authority mode's, that of a Decision Engine not declared interpretable, that of an extension agent, and the trust limit ([FW] 3.4.7) | none: it refuses nothing |
| grant | the identities the values bind of the control scope's object classes, at least one for an agent with an Actuator and none for one without; the band of the service tier; the domain's narrowed bounds and demotion thresholds; its subject the request, so that it holds for every generation the DMO assigns; signed as a compact JWS with the AI/ML domain's key | ADM-GRANT |
| register | the agent registered with the fabric's domain endpoint, which reads the requested envelopes from the descriptor | ADM-FABRIC |
| record | the generation's own endpoint of each model hook served outside the logic, which the domain's model serving raises for that generation of the instance alone and reports with the digest it serves ([FW] 3.5.20, 5.4); the registry's entry of the generation with the classification, a replacement's beside the incumbent's; then AgentInstantiationRequest to the DMO, carrying the endpoints | ADM-RECORD |

A replacement, a new descriptor version for an instance this AI/ML domain admitted (a retrained model among
them, [FW] 5.4) or a change of its objective, scope or service tree ([FW] 9.6), is a request whose `replaces`
names the instance and the generation the registry holds of it in service (decision of 2026-12-27). Admission
runs the same steps: the DMO assigns the instance a generation above every one it assigned it, the grant names
the replacement's request, the fabric holds its registration beside the incumbent's, and the registry holds
the replacement's entry beside the incumbent's. The DMO realizes it beside the incumbent and gates it; the
registry's first record for it is the handover's switch, which ends the incumbent
(`docs/design/agent-host.md`). A replacement that fails its gate takes nothing from the incumbent, whose entry
keeps its state and its records; once the AI/ML domain terminates the failed replacement, a replacement asked
after it takes a generation above it, since the fabric holds the failed one's as retired (decision of
2026-12-27).

Annex C reserves the first six codes. ADM-GRANT, ADM-FABRIC and ADM-RECORD join the family by the decision of
2026-12-10, so that every step that refuses has its code; the catalog holds the nine
(`catalog/platform/reason/adm-*`). What an AI/ML domain grants beyond the descriptor, the band of each service
tier, the bounds each domain narrows, the demotion thresholds and how long a grant holds, is the service's
policy, set in its configuration with the platform services its sites run and their versions.

### The record of a request

The record (`schemas/admission/instantiation-record.schema.json`, what `GET /v1/instantiations/{id}` answers)
holds each step as it ran, the classification, the digest of every catalog entry used, the ceiling, the grant
and the diagnosis, and, from the DMO's feasible answer on, the identity and generation it assigned the
instance; the request names neither ([FW] 9.1). A request's identity makes it idempotent:

- the same identity again is answered with the request's record, and while the request runs, with the steps
  run so far; the same identity with other content is refused;
- a run stopped by an error of what admission reaches, a bus that did not take the instantiation or a store,
  leaves its record in progress, and the request again runs it once more, each step repeated as the same one:
  the DMO answers the feasibility request under its key as before, the grant is signed again over the same
  claims, issued when the request was first taken, so that its signature is the same, the fabric and the
  registry take the registration and the entry they hold, and the DMO answers the instantiation once under its
  key.

### What it reaches

| Port (`u6g_admission.ports`) | Stand-in (`u6g_admission.memory`) | Adapter |
| --- | --- | --- |
| The descriptor and its referrers | `MemoryDescriptors`, with the referrers `u6g publish` attaches | `OciDescriptors` (`u6g_admission.oci`): the platform's registries named when admission starts alone, over the OCI distribution API; the descriptor by its manifest's digest, in its publisher's repository, and the referrers that name it |
| The trust service's assessment | `MemoryTrust`, by publisher | the trust layer's interface, to settle with its owners (STATE.md's register) |
| The fabric's registration | `MemoryFabric`, once per generation and grant | the fabric's domain endpoint, `Register` (Section 18.3), with the mediator's client |
| The DMOs | the tests' answering DMO | `BusDomains` (`u6g_admission.exchange`): AgentFeasibilityRequest on the domain's down topic and its answer read on the up topic, in the consumer group `u6g-admission.<AI/ML domain>`, by its idempotency key and its recipient; AgentInstantiationRequest on the down topic |
| The requests and their records (`u6g_admission.records`) | `MemoryRecords` | `PostgresRecords` (`u6g_admission.postgres`): the tables `admission_requests` (each request with the time it was first taken, the first of the takes of one identity kept) and `admission_records` (each record as it stands), through the pool of the registry's store on the same database |

### What this version leaves for later

- A global agent is refused at classification: it takes its identity and generation from the IDMO through the
  agent-support module (Section 17) and runs in the AI/ML domain's own agent host (Section 16.6), which
  admission reaches once they are built.
- The attestations of the images: admission checks the descriptor's signature and bills of materials among its
  referrers, and each logic image's own cosign signature in its repository (`u6g_admission.images`, decision
  log 2026-12-22): the signature manifest tagged `sha256-<hex>.sig`, a layer's simple-signing payload naming
  the image's digest and repository, its signature verifying with a key the trust store registers for the
  descriptor's publisher, the Ed25519 key of OpenBao's transit engine, without the transparency log, as `u6g
  publish` signs each image (`u6g_cli.descriptor.images`, the format of `u6g_catalog.cosign`). An image without
  one, signed by a key of another publisher or for another image, or in a registry admission does not pull from,
  is refused under ADM-SIGNATURE at its artifact. The runtime's images are the platform's, which
  the site's admission control verifies at deployment; the attestations of the bills of materials and the
  provenance on the images follow.
- Section 16.1 runs each request as an Argo Workflow behind `POST /v1/instantiations`; this version runs the
  steps in the process of `u6g_aiml` (below), and the workflow follows. The requests, the time each was first
  taken and their records are kept in admission's records (`u6g_admission.records`): in the process, or on the
  domain's PostgreSQL beside the registry's store (`u6g_admission.postgres`, the tables `admission_requests` and
  `admission_records`), where a process started again finds them, and a request whose run stopped runs again
  when it is posted again, with the grant issued when it was first taken.

### The tests

`tests/test_admission.py`, with the registry of `tests/test_registry.py` and the agent host of
`tests/test_lifecycle.py` as the DMO that answers the feasibility request and hosts the reference agent:
sequence 19.2 end to end, from the request to the copy the registry's record raises, with the grant the agent
host verifies; each class of violation refused at its step under its code, with every violation; an analytics
agent admitted monitoring only with no object to act on; the exchange leaving answers for another AI/ML domain
or another request; the identity of a request, a request made again while it runs, and a run the bus stopped
run again to its end; the catalog holding the nine codes; the OCI adapter against a registry in the process,
with descriptors `u6g publish` published; and `test_fw_3_4_7_the_ceiling_is_the_lowest_of_its_ceilings` over
generated capability modes, authority modes, interpretability, conformance and trust limits.

## The process (`u6g_aiml`)

One process of the AI/ML domain serves admission and the registry with its relay, behind one HTTP interface:
`python -m u6g_aiml run --config <file>`, and `check` to test a configuration and its files. Admission writes
the registry's entries in its process, the two sharing the store; the domain's PostgreSQL holds what both read,
the registry's store and admission's records, so that the two services Sections 16.1 and 16.2 name can part.

| Route | What it answers |
| --- | --- |
| `POST /v1/instantiations` | an instantiation request: 202 and its record in progress at its Location while admission runs its steps; 200 and its record for a request taken already, which a run that stopped runs again; 409 for its identity with other content; 422 for a request of another form, with its problems |
| `GET /v1/instantiations/{id}` | the record of a request, with the steps run so far |
| `GET /v1/entries/{instance}` | the registry's entry of an instance's latest generation, its identity written in the path as it stands, or of the generation `?generation=` names |
| `GET /v1/history/{instance}` | the transitions of its authority state, in their order |
| `GET /v1/keys` | the public key set of the AI/ML domain's signing key, which a site takes into the key sets of its DMOs' agent hosts |
| `GET /v1/health` | the AI/ML domain and the requests running |
| `POST /v1/evaluations` | an immediate evaluation of one instance at the generation the registry holds: 200 and the evaluation, its report published on the agent's topic; 409 for what evaluation does not evaluate; 422 for a body of another form; 404 where the domain evaluates nothing (`docs/design/evaluation.md`) |
| `GET /v1/evaluations/{id}` | an evaluation by its identity |
| `GET /v1/assurance/{instance}` | the latest evaluation of an instance, with its report |

The configuration (`schemas/aiml/aiml-config.schema.json`; `examples/aiml/aiml-config.yaml`) names the AI/ML
domain, the address, the signing key's file, placed there at run time from OpenBao, the file where the process
writes the key's public key set for the DMOs' agent hosts, the bus, the OCI registry of the descriptors with its
credentials' files, the catalog, the publishers' trust store, the trust service's stand-in (the limit of each
publisher it trusts), the fabric's stand-in, the policy, the registry's store, the platform's services with
their versions, the timeouts of the feasibility answer and the relay, the stand-in model serving, or null
where the domain serves no model at an endpoint (below), the stand-in feature service, or null (below),
evaluation, or null: the domains whose streams it reads, the window of its reports, its period and
the span its logs keep (`docs/design/evaluation.md`), and the export of its telemetry, the node's Collector and
the ratio it samples, which its network policy reaches (`networkPolicy.egress.collector`). Every field
is required, and a configuration with problems,
in its form, its durations or its files, is refused with every problem before anything connects. Admission
reads the domains' up topics in the consumer groups `u6g-admission.<domain>.<topic>`, the registry the agents'
topics in `u6g-registry.<domain>.<topic>`. The registry's store and admission's records are on the domain's
PostgreSQL (`store: {kind: postgres, dsn, passwordFile}`, the address without its password and the file the
password is placed in at run time from OpenBao, read before anything connects), or in the process
(`{kind: inProcess}`) for a domain without one; the trust service and the fabric's endpoint are stand-ins until
their clients.

The process's image is `services/aiml/Dockerfile`, the agent host's base and the platform's lock of its build
backend, the third-party packages of `uv.lock` with their hashes; its chart is `deploy/charts/u6g-aiml`, one pod
that Recreate replaces with no token of the cluster, its Service named after the release, the key set written
into a directory of the pod's own, its network policy, and `deploy/site/aiml-1.values.yaml` the example of a
site's values. The policy lets in the clients of the HTTP interface and the kubelet's probes on its port, the
feature service's readers on its ports, and out the name service and the egress rules the site's values name to the bus and the registry of the
descriptors; nothing else. The values' schema is written from the configuration's (`python -m u6g_aiml
chart`), with what the platform's charts share in `u6g.charts`, the network policy's peers and rules among
them.

`tests/test_aiml.py`: the configuration and its files, the key set that verifies the process's grants, every
problem of a configuration refused, the example's configuration; the HTTP interface end to end on the bus in the
process with the agent host as the DMO, from the request to the copy the registry's record raises; a request
the bus stopped run again when posted again; and an unknown publisher refused through it.
`tests/test_aiml_chart.py`: the chart's written part, the site's example and the files it mounts, the values
refused without what a site names, the network policy's values refused without their clients, probes or
rules, or with a peer of both kinds or a port without its protocol, the chart rendered, its network policy
among its objects, and refused by Helm in the pipeline, and the image's locked packages and build.

## The stand-in model serving (`u6g_admission.memory.MemoryServing`)

Each instance whose descriptor serves a model hook outside its logic is served at its own endpoint, which the
AI/ML domain raises for that instance at admission's record step ([FW] 3.5.20, decision of 2026-12-24), and
each generation at its own, so that a replacement's model serves beside the incumbent's until the switch ([FW]
5.4, 9.6.1): the endpoint serves the model under `<instance resource name>-g<generation>-<hook>` on the
inference server the configuration's `serving.servers` names for the model, and reports the digest it serves,
which the record carries to the DMO in AgentInstantiationRequest's `endpoints`. The agent host writes the
instance's endpoints into its Analytics Engine's configuration, and the activation gate compares the digest
the endpoint serves with the hook's pin. The stand-in raises no model server: it names the endpoint on the
server the site runs, and reports the hook's pinned digest as the one it serves (A-57). A hook whose model has
no server is refused at the record step (ADM-RECORD), and so is a hook of a domain whose configuration names
no model serving. The pipeline service raises the endpoints through aerOS by its item.

## The stand-in feature service (`u6g_aiml.features`)

An agent's descriptor pins a feature set, a feature service and its version, which the Analytics Engine's
feature gateway reads from the admitting AI/ML domain's feature store on Feast's HTTP interfaces
(`u6g.ae.features`): the validity checks read the values, and the activation gate's model check reads the
version. Until Feast runs in the domain, the process serves a stand-in on those interfaces where its
configuration names `features` (decision of 2026-12-13), and nothing where it is null.

| Interface | What it answers |
| --- | --- |
| `POST /get-online-features` on `features.online` | for a feature service the configuration names, the values of its features for the entities asked under the join key: the join key's column first, then a column a feature in the configuration's order, a row an entity; each value PRESENT where its source holds one no older than `maxAge`, OUTSIDE_MAX_AGE where it is older, NOT_FOUND, its value null, where it holds none; 400 for a request of another form, 404 for another service |
| `GET /health` on `features.online` | 200 |
| `GET /api/v1/feature_services/<name>?project=<project>` on `features.registry` | the service's record, its spec with its name, project, features and the tag version the configuration gives; 404 for another name or project |

Each feature names its source. A feature of a metric (`{metric: transport/metric/rsl}`) takes the latest window
of that metric observed of the entity, the observation's object, at the window's end: the process reads the
domains' observation topics on the bus's stream layer from their ends at the start, each record as the Monitoring
Systems publish it (`docs/design/data-continuum.md`), apart from any consumer group, and reads them again five
seconds after the stream layer fails. A window that ends before the one held, a gap without a value, and a
record that is no observation stay out. The reference agent's `rsl-dbm-mean-10s` is so the received level's
10 s window, whose aggregation is the mean. A feature of the scenario (`{scenario: rain-rate-mm-h}`) takes the
series of the scenario file for the entity at the request's time: its points, seconds from the scenario's start
and the value, joined by straight lines, the first point's value before it and the last point's after it,
repeating every period where the scenario has one. `examples/aiml/scenario.yaml` holds the reference replay's
rain cell over link-0041 and its shower over link-0057, again every 20 minutes.

The scenario is read with the other files before anything connects: a scenario with problems, in its start,
its period, its series or its points, and a feature of a series the scenario does not hold, refuse the
configuration with every problem, as do a `maxAge` that is no positive duration and a topic named twice. The
chart opens the two ports on the pod and its Service, and the network policy lets in the readers
`networkPolicy.featureClients` names, the Analytics Engines' runtimes by their namespaces; the chart refuses
features without readers, as an ingress rule without peers lets everyone in. The site's agent hosts name the
release's Service in their `featureStore` (`deploy/site/tx-1.values.yaml`).

`tests/test_aiml_features.py`: the scenario's series and its refusals; the latest window of each metric and
object; the feature server's columns and statuses, its refusals and its health, the registry server's record;
the Analytics Engine's feature gateway reading both end to end; a property test over generated entities,
windows of generated ages and moments of the scenario, each column a row an entity and a value PRESENT only
within its age; the observations followed and read again after the stream layer fails, the topics read from
their ends apart from any group; the configurations refused. `tests/test_aiml_chart.py` renders the ports, the
Service's and the policy's rule, a domain without features opening none, and the refusal of features without
readers.

The pods of the Analytics Engines that read it reach it by the rules of their agent host's
`site.featureStoreReach` (`docs/design/agent-host.md`). Left for later: Feast itself, where the lab's resources
allow (register A-43).

## The registry (Section 16.2; [FW] 3.5.22)

`u6g_registry` holds an entry for each generation of each instance its AI/ML domain admitted, the incumbent's
beside its replacement's through the handover ([FW] 9.6.1), decides each generation's authority state by
authority records, and keeps the history of every transition of every generation with its evidence and its
decider. The admitting AI/ML domain is the only writer of its entries. A generation older than one that holds
authority is retired by it, and the registry decides no record of it.

### What it holds

- **The entry** (`schemas/registry/registry-entry.schema.json`): the instance and its generation, the writer
  (the admitting AI/ML domain, by its identifier at the IDMO), the domain that hosts it, local or global, the
  descriptor's reference and content hash, the authority state, the ceiling, the band, the control scope, the
  grant of the generation as the request carries it, the seq of the last record, when it was admitted, and the
  classification admission found: the composition, scope and conformance classes, the declared latency class
  and the effective one.
- **The history** (`schemas/registry/authority-transition.schema.json`): each transition with its states before
  and after, its cause, its evidence, its decider, the seq of the record it issued where it issued one, and its
  time. A transition is written once and kept as written.
- **The outbox**: the claims of each record a transition issued, until the relay published it.

A change writes the three at once, or none of them (`u6g_registry.store`): the store applies a change computed
from the entry as it holds it. `u6g_registry.memory` holds them in the process, and `u6g_registry.postgres`
on the AI/ML domain's PostgreSQL through asyncpg: the tables `registry_entries` (each generation's entry in its
JSON form, keyed by the instance and the generation), `registry_history` and `registry_outbox` (each in the order written; a record marked published once
the relay published it), created where the database lacks them. Each change is one transaction that takes the
instance's advisory lock first (`pg_advisory_xact_lock`), so that the changes of one instance follow one another
across the processes that share the database, and the entry, its history and its outbox change together or none
of them. `tests/test_registry_store.py` runs the same contract against both stores, on a PostgreSQL cluster of
its own (`tests/postgres_server.py`), with a property test naming Section 16.2 over changes made at once from
two pools.

### On the bus

The registry reads the topic of each instance it holds a generation of in service from the topic's first
record, in the consumer group `u6g-registry.<AI/ML domain>`, and takes a message addressed to its AI/ML domain
only where it comes from the domain that hosts the instance and names a generation it holds, which the message
concerns alone; any other is logged with every reason. It leaves the topic once every generation it holds of
the instance is terminated. A generation the DMO raised for a restart or a move ([FW] 3.11) comes as its first
`AgentInstantiationStatus`, naming the operation and the generation it replaces: the registry takes it beside
that one, under the same grant, admitted but not active, where the DMO that hosts the instance raised it above
every generation held, replacing the newest in service (decision of 2026-12-27); its gate then decides its first
state, and that record is the handover's switch.

| Message | From | What the registry does |
| --- | --- | --- |
| ActivationGateResult | the hosting DMO, after the gate ran (Section 15.4) | a gate that passed decides the state its outcome names, within the ceiling, by a record; a gate that failed decides nothing, and the instance stays admitted but not active |
| AuthorityStateChange | the hosting DMO, at each change of the enforced copy | a lowering the copy made at once, a demotion or a hold, is recorded as the DMO reported it, its decider the DMO, with no record; the change a record of the registry caused is left |
| AgentInstantiationStatus | the hosting DMO, the first status of a generation it raised for a restart or a move | the generation's entry beside the one it replaces, under the same grant, admitted but not active, its transition decided by the DMO; any other status is left |
| AgentTermination | the hosting DMO, its confirmation that the domain deactivated a generation of the instance | the generation is recorded as terminated, and the registry stops reading the agent's topic once every generation of the instance is |

`Registry.admit` writes the entry admission hands over, admittedNotActive before any record, and reads the
agent's topic; the same entry again under the same grant is the same admission, answered with the transition
recorded, as admission repeats a step it did not finish, and an entry of the generation under another grant is
refused. `Registry.decide` is how evaluation and the operators change the state: a record raises or lowers it, for the
generation held and within the ceiling; a terminated instance, another generation, the state terminated and a
state above the ceiling are refused with every reason, and nothing is written.

### The records and their relay

A record's claims follow `schemas/registry/authority-record-claims.schema.json`, the form the enforced copy
applies (`u6g_agenthost.copies`): `iss` the AI/ML domain, `jti` the record's identity,
`rec-<resource name>-g<generation>-<seq>`, `sub` and `gen` the instance and its generation, `seq` from 1, each
following the one before it, `state`, `cause`, `iat` the time of the decision, and the ceiling. The claims are
fixed when the transition is written, so that the record signed again is the same record: EdDSA over Ed25519
signs the same bytes to the same signature.

`u6g_registry.relay` publishes the pending records in the order they were written, each as `AuthorityRecord`
on the agent's topic with the idempotency key `<instance>/<generation>/<domain>/record-<seq>`, signed with the
domain's key (`u6g.jws`, the module the agent hosts verify with), and marks each once the bus holds it. A record
the bus does not take stops the round, which runs again after a pause or as soon as the registry writes a
record. A relay that stopped between a publication and its mark leaves a record pending that the topic holds
already: before its first round, and after a mark that failed, the relay reads the topics of its pending records
from their first record (`TopicReader.records`, which both clients of the bus serve, the Kafka client by a
consumer outside any group) and marks those it finds by their idempotency key. Each record so reaches the
agent's topic once, and the copy applies it once.

### The tests

`tests/test_registry.py`, with the agent host of `tests/test_lifecycle.py` as the DMO that hosts the reference
agent: a gate that passed raises the copy by one record, published once and valid against its schemas, with
the history of the admission and the gate; a gate that failed decides nothing; decisions within the ceiling are
recorded and published in order, and anything else refused with every reason and nothing written; a lowering
the DMO made is recorded as reported, with no record; a termination the DMO confirmed is recorded and the topic
left; messages from another domain, of another generation or for an instance not held are logged and decide
nothing; an entry the registry does not write is refused with every reason; a record published before a stop
is found on the topic and published no more; and
`test_16_2_each_record_reaches_the_agents_topic_once_and_the_history_stays_as_written` over generated
decisions, stops of the relay and outages of the bus. `tests/test_bus.py`: the Kafka client reads a topic to its
end outside any group, and reports a topic it cannot read to its end.
