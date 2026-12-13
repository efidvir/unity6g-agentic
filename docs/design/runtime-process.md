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
| `SPIFFE_ENDPOINT_SOCKET` | the node's SPIRE Workload API |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | the node's Collector |
| `U6G_LOG_LEVEL` | the level of the structured logs |

The process refuses to start with every problem found: a variable missing or malformed, a configuration that
does not hold its schema, or one whose instance, capability or generation is another than the environment's.

## What it starts, and in which order

1. The reporter of events (`u6g.runtime.events`), so that whatever follows can report.
2. The authority client on the configuration's `authority.address`, its `AUTHORITY_UNKNOWN` going through the
   reporter.
3. The logic client on the logic's socket.
4. The capability's runtime and its pipeline, from the configuration and the systems the site gives (below),
   the fault log handing each fault to the reporter and the runtime's situations going to it too.
5. The flow port on `U6G_PORT`: the FlowService with `GateCheck`, and `VerifyRead` for a Monitoring System.
6. The bindings: each input message delivered to the pipeline, each output published on its binding.

The process is ready once its copy is known, its state store answers (a Decision Engine's and an Actuator's)
and its fabric serves (a Decision Engine's), the logic answered `Describe` with the build the descriptor pins,
and its bindings are open; each change of readiness goes to the agent host as `READINESS_CHANGED`. A process
that lost its copy's stream, its state store or its fabric binding reports it with `DEM-FAIL-CLOSED`: its
decisions stop in the runtime (mediation and the store's checks fail closed), and its copy stays as it is. The
fabric's loss goes as a `BINDING_FAULT` too, once each time it stops serving. On SIGTERM it stops taking
inputs, lets the cycles in flight end within their deadline, reports itself not ready (`stopping`) and stays so
whatever a look at its readiness finds from then on, gives the reporter the rest of the pod's grace to send what
it holds, and closes everything in the reverse order.

## What each capability needs beside its configuration

| Capability | From the configuration | From the site |
| --- | --- | --- |
| Monitoring System | its metrics, its sources with their kinds, patterns and adapters' references, its live observation | each source's endpoints, and its read-only credentials from OpenBao |
| Analytics Engine | its analytics settings | the model and feature gateways (the AI/ML domain's serving and feature store) |
| Decision Engine | the state store, the fabric's address, its gates, stability controls and decision settings | the state store's credentials; the current state of the targets; the approval service |
| Actuator | its actuation settings, its adapter's reference, the issuers' key sets, the read-back address | the controller's endpoint and credentials; the domain's outcome stream |

## Open points

1. The bindings: the AuthorityService's WatchBindings, a stream of the capability's realized bindings
   (decision of 2026-12-13), follows.
2. The site's settings of each source adapter and controller binding (endpoints, the label of a monitoring
   component's KPIs): the agent host writes them into the runtime configuration from its site configuration,
   as it writes the state store's and the fabric's addresses (decision of 2026-12-13); follows.
3. The secrets: each generation's credentials from OpenBao, read with the runtime's identity (Section 22).
4. The Decision Engine's current state of the targets: the context broker, or the Monitoring System's
   `VerifyRead`.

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

## What is built

`u6g.process` reads the environment and the configuration with every problem, and starts any of the four
capabilities in the order above with the site's systems as ports (`Systems`): the identity that gives its
channels and the flow port's credentials, the binding layer, a Monitoring System's source adapters and their
credentials, a Decision Engine's current state of its targets, an Actuator's controller adapter and its
domain's outcome stream. What a capability needs and lacks refuses the process with every problem. A Monitoring
System opens its sources as it starts, serves `VerifyRead` beside `GateCheck`, and closes them as it stops; an
Actuator reads back through the Monitoring System its configuration names, resumes the transactions its state
store holds, and stops its engine as it stops. A Decision Engine follows the decisions of the agent host's
approval service from its start (`WatchDecisions`), watching again once a watch ends, and after a failed one
after a delay that doubles up to the ceiling of the process's retries. The image's entrypoint follows with the
identity (above) and the site's settings of the adapters (the open point 2).

The tests (`tests/test_runtime_process.py`) run the processes against the agent host's AuthorityService: an
Analytics Engine's lifecycle and readiness, a copy not held or lost beyond its lease, a logic of another build,
a Decision Engine's intent through the reference mediator, an advisory Decision Engine's intent leaving once an
approver approves it at the agent host, its watch of the decisions starting again, a Monitoring System's
process with an Actuator's, the Actuator verifying its execution through the other's flow port, and an
Analytics Engine's process holding mutual TLS with the agent host through its SVID, a runtime of another trust
domain refused. `tests/test_identity.py` tests the identity: the endpoint's forms, the answers read and refused,
the SVID followed and its stream again, and mutual TLS with rotation on both sides.
