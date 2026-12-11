# The Monitoring System on the Data Continuum

The Monitoring System is the only publisher of transport observations on the Data Continuum (decision of
2026-11-26): each observation it publishes on its own bindings also goes on the domain's stream layer, one Kafka
topic per domain keyed by object and metric (the specification's Section 9.5, [FW] 5.6), as a record of the flow
message of Annex A. The code is `u6g.stream`; the tests are `tests/test_stream.py`; the check on the lab is
`deploy/lab/continuum`.

## The record

| Part | What |
| --- | --- |
| key | the canonical JSON (RFC 8785) of the array of the managed object and the metric's catalog identity without its version: `["link-0041","transport/metric/rsl"]` |
| value | the observation's JSON form, the envelope unchanged, canonical (RFC 8785) |
| header `u6g-binding` | the binding the Monitoring System published on |
| header `u6g-message` | the envelope's `id`, by which a consumer drops a repeat within its duplicate window |
| header `u6g-generation` | the producer's generation, fenced at a consumer's ingress |
| header `u6g-schema` | the envelope's `contract` |
| header `u6g-egress` | the time the record left the producer, RFC 3339 in UTC to the millisecond |

The specification names the key's parts and the headers' contents, and leaves their form open. An object's identity
may hold any character, so a separator could appear inside it; the array cannot be misread. Without the metric's
version, the records of one object and metric keep one partition, and so their order, across a new version of the
metric. Both forms are recorded as change requests in STATE.md for the specification's publication.


## The outcome stream

An Actuator publishes every execution feedback on its outcome bindings and on its domain's outcome stream,
`u6g.outcomes.<domain>` (Section 14.4), from which the agent host, the mediator and evaluation consume
(`u6g.stream.OutcomePublisher`, at least once: a record the stream layer does not take within the timeout
raises). The record's key is the canonical JSON of the producing instance's name, so that one instance's
outcomes keep one partition and their order; the value and the headers are as above, `u6g-schema` naming the
contract of the intents the outcomes answer, which the execution envelope does not carry. The activation gate's
feedback route proves the route with a synthetic outcome (`docs/design/agent-host.md`).

## The publisher

`ContinuumPublisher(producer, topic, bindings, delivery=...)` is a binding layer of the capability pipeline,
`publish(binding, document)`: it forms the record of each observation published on the bindings it names and sends
it on the topic; `Fanout` publishes each document on the agent's own bindings and on the publisher in turn. The
topic, the bindings and the delivery are the binding manager's to give ([FW] 8.1.2); until the agent host's binding
manager (item 1.9) does, the runner of the lab names them.

| Delivery | The producer asks | A record the stream layer does not take within the timeout |
| --- | --- | --- |
| `atMostOnce` (the Monitoring System's bindings) | the leader's acknowledgement | is dropped and counted, with the latest error; the Monitoring System goes on |
| `atLeastOnce` | every replica's, with the producer's idempotence | raises `StreamUnavailable`, for the runtime's failure policy |

`KafkaProducer` is the stream layer's client, on aiokafka (Apache 2.0, the licence of other dependencies already
held), over TLS where a context is given. The lab's stream layer has neither TLS nor authentication; its
NetworkPolicy admits the pods of `u6g-lab` and `u6g-aeros`.

## The tests

- A record holds its key, its value and its headers in order; a message without its envelope, its identity, its
  contract, its generation, its object or its metric is refused.
- `test_fw_5_6_the_records_of_one_object_and_metric_share_their_key`: over generated identities of objects (any
  text) and metrics, and their versions, the key reads back as the object and the metric's identity, the same for
  every version.
- The publisher carries the bindings it names; at most once a record refused or late is dropped and counted; at
  least once it raises; settings it cannot keep are refused.
- The Monitoring System's windows reach the Data Continuum: the runtime of item 1.4 with `Fanout` of its binding and
  the publisher, each observation one record.
- The Kafka client reports a broker it cannot reach; the lab check passes against a stream layer in memory; SIGTERM
  or SIGINT ends its checks as a failed run, its clients stop and its summary comes.

No Kafka broker runs in the development container, so the records on a real broker are the lab check's to show:
three observations of `u6g-check-object` published and read back from the end offsets taken before, on one
partition and in order. The check's consumer subscribes to the topic: aiokafka's bootstrap asks the broker for no
topic (since 0.13.0), so a consumer started without one knows no partition, and the start of a subscribed one waits
for its topic's. The stand-in of the tests behaves alike, and the check waits for the stream layer's port first,
since the node's policy controller can refuse a new pod's first connections and the client tries each address
once. The check handles SIGTERM, which process 1 of a container ignores without a handler, and holds SIGTERM and
SIGINT while its two clients stop, each within --timeout; the Job's grace period, 90 s, holds the two stops.

## What is left for later items

The binding manager's routes and the consumers' side of the stream (item 1.9); mutual TLS and the access control
lists of the specification's Section 15.8 on the stream layer. The source of TeraFlowSDN's monitoring component,
whose radio KPIs the lab's Monitoring System observes, is in `docs/design/monitoring-source.md`.
