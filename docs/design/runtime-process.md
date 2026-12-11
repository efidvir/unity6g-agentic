# The process that hosts a runtime (item 1.10, Section 15)

Each capability's runtime container runs one process, the entrypoint of the runtime's image. The agent host
gives it what it reads: the pod's environment, the runtime configuration at `/etc/u6g/runtime.yaml`, the volume
of sockets it shares with the logic container, and the node's SPIRE socket (`u6g_agenthost.objects`).
`u6g.runtime.process` holds what the process does with them; this note says what it starts, in which order,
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

The process is ready once its copy is known, the logic answered `Describe` with the build the descriptor pins,
and its bindings are open; each change of readiness goes to the agent host as `READINESS_CHANGED`. On SIGTERM
it stops taking inputs, lets the cycles in flight end within their deadline, gives the reporter the rest of
the pod's grace to send what it holds, and closes everything in the reverse order.

## What each capability needs beside its configuration

| Capability | From the configuration | From the site |
| --- | --- | --- |
| Monitoring System | its metrics, its sources with their kinds, patterns and adapters' references, its live observation | each source's endpoints, and its read-only credentials from OpenBao |
| Analytics Engine | its analytics settings | the model and feature gateways (the AI/ML domain's serving and feature store) |
| Decision Engine | the state store, the fabric's address, its gates, stability controls and decision settings | the state store's credentials; the current state of the targets; the approval service |
| Actuator | its actuation settings, its adapter's reference, the issuers' key sets, the read-back address | the controller's endpoint and credentials; the domain's outcome stream |

## Open points

1. The bindings: how a runtime learns the bindings the binding manager realized for it (the question of
   2026-12-08): the AuthorityService's WatchBindings, or each binding's stream or endpoint written into the
   runtime configuration once the binding manager chose its kind before the capabilities are deployed.
2. The identity: the runtime's X.509 SVID from the Workload API needs a client of SPIRE's Workload API, from
   its published interface or a library; until one is chosen, the process takes its identity as a port.
3. The site's settings of each source adapter and controller binding (endpoints, the label of a monitoring
   component's KPIs): proposed, the agent host writes them into the runtime configuration from its site
   configuration, as it writes the state store's and the fabric's addresses.
4. The secrets: each generation's credentials from OpenBao, read with the runtime's identity (Section 22).
5. The Decision Engine's current state of the targets: the context broker, or the Monitoring System's
   `VerifyRead`.

## The first part

`u6g.runtime.process` reads the environment and the configuration with every problem, and starts an Analytics
Engine or a Decision Engine in the order above with the site's systems as ports (`Systems`): the identity that
gives its channels and the flow port's credentials, the binding layer, and the Decision Engine's states and
approvals. The Monitoring System and the Actuator follow with the site's settings of their adapters, and the
image's entrypoint with the identity's client.
