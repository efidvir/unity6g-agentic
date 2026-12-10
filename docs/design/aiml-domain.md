# The minimal AI/ML domain, and the registry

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
requirement the framework places on the domain, is an entry of STATE.md's register (A-1 to A-12, R-1 and R-2),
to settle with the domain's owners.

The order of the work: the registry (1.12), admission with its feasibility exchange (1.11), the first evaluation
(1.13); the Kubeflow adapters and the Analytics Engine's model gateway; then the charts, and the install on the
lab once the lab's capacity and the downloads are known and approved.

## The registry (Section 16.2; [FW] 3.5.22)

`u6g_registry` holds the entry of each instance its AI/ML domain admitted, decides the instance's authority
state by authority records, and keeps the history of every transition with its evidence and its decider. The
admitting AI/ML domain is the only writer of its entries.

### What it holds

- **The entry** (`schemas/registry/registry-entry.schema.json`): the instance and its generation, the writer
  (the admitting AI/ML domain, by its identifier at the IDMO), the domain that hosts it, local or global, the
  descriptor's reference and content hash, the authority state, the ceiling, the band, the control scope, the
  grant of the generation as the request carries it, the seq of the last record, and when it was admitted. The
  classification of Section 16.1 joins with admission.
- **The history** (`schemas/registry/authority-transition.schema.json`): each transition with its states before
  and after, its cause, its evidence, its decider, the seq of the record it issued where it issued one, and its
  time. A transition is written once and kept as written.
- **The outbox**: the claims of each record a transition issued, until the relay published it.

A change writes the three at once, or none of them (`u6g_registry.store`): the store applies a change computed
from the entry as it holds it. `u6g_registry.memory` holds them in the process; the AI/ML domain's PostgreSQL
store follows, with its history table and its outbox in one transaction.

### On the bus

The registry reads the topic of each instance it holds from the topic's first record, in the consumer group
`u6g-registry.<AI/ML domain>`, and takes a message addressed to its AI/ML domain only where it comes from the
domain that hosts the instance and names the generation held; any other is logged with every reason.

| Message | From | What the registry does |
| --- | --- | --- |
| ActivationGateResult | the hosting DMO, after the gate ran (Section 15.4) | a gate that passed decides the state its outcome names, within the ceiling, by a record; a gate that failed decides nothing, and the instance stays admitted but not active |
| AuthorityStateChange | the hosting DMO, at each change of the enforced copy | a lowering the copy made at once, a demotion or a hold, is recorded as the DMO reported it, its decider the DMO, with no record; the change a record of the registry caused is left |
| AgentTermination | the hosting DMO, its confirmation that the domain deactivated the instance | the instance is recorded as terminated, and the registry stops reading its topic |

`Registry.decide` is how evaluation and the operators change the state: a record raises or lowers it, for the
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
