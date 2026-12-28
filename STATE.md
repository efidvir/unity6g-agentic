# STATE.md

## Now
- Date, session author: 2026-12-28, Claude (AI agent), for the owner of the framework
- The owner's word of 2026-12-15, by voice: the reference agent's contract leaves the errored seconds out, and the
  agent moves to the new versions of its sources and metrics (questions, 2026-12-13; decision log)
- The owner's word of 2026-12-13 settles the open questions that held the work (decision log): the runtime's
  identity from the Workload API through a client of SPIFFE's workload.proto, the adapters' site settings written
  by the agent host, WatchBindings, evaluation's five open points as proposed, the reference agent on the lab with
  a stand-in feature service on Feast's interface and its sources from the monitoring component and the device
  state, pip's index as build arguments of the Dockerfiles, asyncpg and the OTLP exporter. Pip's index is on
  pull request #31's branch (72be3ab, the fault proxy alone) and on branch item-0.8-pip-index (pull request #57)
- The runtime's identity is on branch item-1.10-identity (pull request #58, stacked on #57): u6g.identity follows
  the Workload API's SVIDs at SPIFFE_ENDPOINT_SOCKET, the flow port serving and every channel of the process
  opening again with the SVID that rotated; SPIFFE's workload.proto is kept with its licence under
  proto/u6g/vendor/spiffe (decision log 2026-12-13)
- The adapters' site settings and WatchBindings are on branch item-1.10-bindings (pull request #59, stacked on
  #58): the agent host writes the site's settings of each source's adapter and of the controller binding's into
  the runtime configurations (site.adapters; the schemas of both configurations), and u6g.runtime.adapters makes
  the adapters from them; the AuthorityService serves each runtime the bindings realized for its capability on
  WatchBindings, each realization versioned in its Binding resource, and the process hands each set to its
  binding layer and is ready once its configuration's bindings are realized (decision log 2026-12-13)
- The binding layer's transports are on branch item-1.10-flows (pull request #60, stacked on #59):
  u6g.binding.flows serves and calls the flows of the FlowService, observations, insights and feedback as server
  streams resumed from the last message processed and intents as calls answered by a receipt, on a local
  binding's socket and over mutual TLS on the flow port, with the probe at a binding's calling end; the
  FlowMessage carries the document's JSON form, so that the digest a verdict binds holds (decision log
  2026-12-13, a change request for the owner)
- The runtime's image is on branch item-1.10-image (pull request #61, stacked on #60): runtime/python/Dockerfile
  with the runtime and its adapters, and its entrypoint python -m u6g (u6g.entrypoint), which takes the identity,
  makes the adapters from the settings and runs the process until SIGTERM; a Decision Engine waits for its
  current state of its targets, and an Analytics Engine for its gateways (questions of 2026-12-13). Its second
  commit makes each image hold what its packages import: the runtime declares jsonschema, the four images'
  locks follow, and the AI/ML domain's image builds the mediator (decision log 2026-12-13)
- The agent host's side of the probe is on branch item-1.10-probe (pull request #62, stacked on #61): the binding
  manager probes each binding through FlowService.Probe on the flow port of the runtime at its calling end
  (u6g_agenthost.links), naming the version of the binding's realization, and asks again while that runtime
  holds an earlier version, the serving end does not answer yet or the runtime itself does not answer, until
  the probe's time runs out; the agent host's configuration names it with systems.links of the kind flows, as
  the site's example now does (decision log 2026-12-13)
- An Analytics Engine's feature gateway is on branch item-1.10-features (pull request #63, stacked on #62): the
  agent host writes the site's feature store, on Feast's HTTP interfaces, into the configuration of an
  Analytics Engine that pins a feature set; the runtime reads the pinned feature service by entity for the
  logic's GetFeatures on the gateway socket and for its validity checks, and the activation gate's model check
  takes the feature set's version from the registry's version tag (decision log 2026-12-13, a change request)
- The Rust runtime's image is optional on branch item-1.10-rt (pull request #64, stacked on #63): a site whose
  configuration names no platform.runtimeImages.rt offers the Python runtime alone, answers a feasibility
  request of an agent of the real-time class infeasible and refuses its realization, each naming why (the
  owner's word of 2026-12-13 at 16:20)
- The runtimes' SPIRE entries are on branch item-1.10-spire (pull request #65, stacked on #64): the agent host
  registers each capability's runtime in the SPIRE server through its entry service, with the DNS name of its
  runtime's Service, and termination removes the identity's entries, where systems.identities names the server;
  SPIRE's entry service and its type files vendored from spire-api-sdk at 29f7994 (decision log 2026-12-13).
  The lab's SPIRE comes with the laptop session's report (to-laptop/0018)
- TeraFlowSDN's device state is a source on branch item-1.4-device-state (pull request #66, stacked on #65):
  u6g_adapters_sources.tfs:DeviceStateSource polls the device service's GetInitialConfig, every device at once,
  and gives each end of the scope's links its carrier's oper-status and selected-cm with the poll's time; the
  catalog's source kind takes the version 2.0.0, which link-state@1.1.0 and modulation@1.1.0 name first, and
  the site's example gives its settings. The fork's oper-status gives an EtherHaul carrier the radio's own
  (dac7446, on the fork's pull request 3). The reference agent moves to these versions on pull request #69
  (decision log 2026-12-13)
- The stand-in feature service of the minimal AI/ML domain is on branch item-1.11-features (pull request #67,
  stacked on #66): u6g_aiml.features serves Feast's get-online-features and the registry server's record of each
  feature service the configuration's features name, its features of metrics from the latest windows of the
  domains' observation topics and the others from a scenario; the chart opens its two ports to the readers the
  site names (decision log 2026-12-13). The owner chose on 2026-12-15 to leave the errored seconds out of the
  reference agent's contract (questions, 2026-12-13)
- The Analytics Engines reach the feature store on branch item-1.10-feature-reach (pull request #68, stacked on
  #67): the agent host's site gives site.featureStoreReach with site.featureStore, and the pod of an Analytics
  Engine that reads the store takes its rules in the pod's reach policy (decision log 2026-12-13)
- The reference agent is on the device state's and the monitoring component's versions on branch
  item-1.8-reference-move (pull request #69, stacked on #68): its contract transport/contract/link-observation@3.0.0
  carries the received level, the MSE and the capacity from the monitoring component, and the modulation and the
  link state from the device state, the errored seconds out (the owner's word of 2026-12-15); the descriptor
  1.4.2 declares sdn-monitoring@1.0.0 and sdn-device-state@2.0.0 and is signed anew. Its Monitoring System's
  logic shapes the device service's polls, its replay records them in the adapter's form, and its Analytics
  Engine, which now forecasts at each 10 s window, draws the trend from the windows of the last three minutes.
  The Monitoring System's configuration is the agent host's resolution exactly, and the site's example offers
  the sources it has adapters for (decision log 2026-12-15). to-laptop/0021 tells the laptop session what it
  needs of the lab, for later, the hold of 0027 standing
- The Decision Engine reads its targets' state through its Monitoring System on branch item-1.6-state-read (pull
  request #70, stacked on #69), as the owner decided on 2026-12-13: the Monitoring System's FlowService answers
  ReadState with the latest reading it holds of each metric of each target, at once and unpublished, to the
  Decision Engine of its own instance and generation; u6g.de.states gives each target its metrics and the current
  value of each control parameter its catalog entry reads back by the Monitoring System's observation, and an
  unanswered read leaves the targets unknown, so the checks that need them fail. The agent host writes the address
  and the parameters' metrics into the Decision Engine's configuration (decision.stateRead), and the image's
  process runs a Decision Engine on it without a state the site gives (decision log 2026-12-15)
- The bindings over the Data Continuum are on branch item-1.10-continuum (pull request #71, stacked on #70): the
  binding layer writes a binding's observations or insights on the stream the agent host realized and reads
  them in the consuming capability's group, delivered at least once or at most once as Section 14.5 states it,
  fenced by binding and generation and each taken once, on the stream layer the runtime configuration names
  (streamLayer, from the agent host's site.streamLayer; each input now carries its delivery). The probe of such
  a binding asks both ends: the producer's runtime sends probe records on the stream and the consumer's answers
  once one sent after its call arrived, with its latency from egress to arrival (decision log 2026-12-15)
- Evaluation's promotion and assurance (item 1.13) are on branch item-1.13-assurance (pull request #72, stacked on
  #71), by the owner's settling of its open points on 2026-12-13: the grant carries the promotion criteria where
  the domain's policy names them; u6g_eval.assurance decides a promotion one state up to the ceiling where every
  criterion holds over the window, naming each that does not, gives the assurance state of [FW] 9.5 by the note's
  rules, and assembles the AssuranceReport of schemas/bus for the registry's relay (decision log 2026-12-15)
- The runtime events reach evaluation on branch item-1.13-events (pull request #73, stacked on #72): the agent host
  publishes each runtime event it counts on u6g.events.<domain> (systems.events, at least once, ReportEvent
  waiting for nothing), the Decision Engine reports each unresolved conflict as MEDIATION_UNRESOLVED and names
  the objective of a spent budget, and u6g_eval.events keeps the conformance faults, the overruns, the unresolved
  submissions and the spent budgets of each window (decision log 2026-12-15)
- The fabric's verdicts reach evaluation on branch item-1.13-verdicts (pull request #74, stacked on #73): the
  fabric endpoint publishes each verdict on a submission on u6g.verdicts.<domain> (its settings' streamLayer,
  Submit waiting for nothing), both platform topics going through u6g.stream.QueuedPublisher, and u6g_eval.verdicts
  keeps each verdict once for the summary's rates (decision log 2026-12-15)
- The registry's store on the domain's PostgreSQL on branch item-1.12-postgres (pull request #75, stacked on #74):
  u6g_registry.postgres, through asyncpg, keeps the entries, the history and the outbox in three tables it creates
  where the database lacks them, each change one transaction under the instance's advisory lock; the AI/ML
  domain's configuration names its store (store: postgres, with the address and the password's file, or
  inProcess), the process reads the password's file before anything connects and starts and stops the store, and
  its chart's network policy reaches the database by networkPolicy.egress.store (decision log 2026-12-15)
- Admission's records on the domain's PostgreSQL on branch item-1.11-records (pull request #76, stacked on #75):
  u6g_admission.records keeps each request with the time it was first taken and its record as it stands
  (MemoryRecords in the process, PostgresRecords through the registry's store's pool), so a process started
  again answers a request with its record and runs a stopped one again with the grant issued when the request
  was first taken; admission takes a request (take) apart from running its steps (run), and the HTTP interface
  answers POST /v1/instantiations from what take gives (decision log 2026-12-15)
- Evaluation's service in the AI/ML domain's process on branch item-1.13-service (pull request #77, stacked on
  #76): u6g_eval.service evaluates each active or suspended instance every period, and one at once for POST
  /v1/evaluations, from the logs of the domains' outcome, event and verdict streams; its report goes on the
  agent's topic through the registry's relay, and where the grant's promotion criteria hold over a whole window
  at the copy's current state the registry decides the next state, the decider evaluation; GET
  /v1/evaluations/{id} and GET /v1/assurance/{instance} answer them. The objectives are the descriptor's, each
  unknown until the KPI samples (decision log 2026-12-15)
- The lab since (to-cloud/0024 to 0027, 2026-12-14): the three checks pass with the image of 72be3ab; the
  runtime's image is built on the server; Kubeflow's parts run (cert-manager v1.17.0, KServe v0.21.0, Pipelines
  2.18.3, the Model Registry v0.3.18), and the quotas now take the whole node; a new pod reaches addresses outside
  the cluster for 0.2 to 1.0 s before the policies hold; SPIRE runs nowhere on the lab; TeraFlowSDN holds the two
  emulated radios of the owner's project CER-Intent, whose device state carries the modulation in use and no
  oper-status (the running image is the fork's ddd4aaf), and its database keeps its content on a volume since
  12-14. k3s ended twice on 12-14 over the slow disk, and k3s v1.35.11 removes most of the cause, with the
  owner's yes. The laptop session asks to hold installs and checks until the virus scan of 12-14 ends, and to
  plan them outside Monday 12:00 to Tuesday afternoon. to-laptop/0020 answers 0024 to 0027 and carries the needs
  of pull requests #66 to #68
- Working on: the rework the owner asked for on 2026-11-26. Work item 0.7 becomes the path to our own
  TeraFlowSDN, built from the fork, on the lab server, with a proxy that injects the failure behaviors; work
  item 0.4 becomes exact, generated from TeraFlowSDN's sources and YANG; the radio KPIs go into the
  TeraFlowSDN fork
- Two sessions: this one writes the code and keeps this file and the specification; a Claude Code session on
  the owner's laptop does the work on the lab server. They exchange messages through the folder u6g-handover
  in the laptop's Downloads (its README.md sets the form; HANDOVER.md is the laptop session's brief)
- The lab (laptop session, messages 0001-0014 of 2026-11-26 to 2026-12-02): IT raised the inotify limits and
  stopped MicroK8s on 2026-12-02 at 09:57; the k3d cluster u6g runs again since 14:23, created again with the
  node's files on the server's data disk, and our TeraFlowSDN (the fork's radio KPI types and Ceragon driver
  in the running code) and aerOS pass their checks since 14:48 (to-cloud/0013, verified by this session from
  its logs and probe14). The stream layer runs since 16:55: a single-node Kafka 4.0.0 in u6g-aeros with the
  topic u6g.transport.observations, three partitions, 7 days within 1 GiB per partition, reachable from
  u6g-lab and u6g-aeros (to-cloud/0014). The gNB and srsUE reached RRC connected without the core. Open: / has
  4.0 GiB free and loses 50 to 75 MiB an hour (Efi's message to IT is drafted), and three of the kubelet's
  kernel settings fall back at the next reboot. IT loaded SCTP on 2026-12-03 at 10:20 (an IT ticket), at every
  boot since, and the RAN ran with it that morning (to-cloud/0017). This session answered the laptop's
  questions in to-laptop/0002 (2026-11-30) and 0014's in to-laptop/0004 (2026-12-02), which also asks for the
  check of item 0.7; to-laptop/0005 and 0006 add the checks of the Data Continuum and of the monitoring
  component's source, all in the image built at 93e0ca8
- The lab since (to-cloud/0015 to 0017, 2026-12-03): k3s ended by itself on 2026-12-02 at 19:03, probably as the
  spinning disk shared with a simulation batch stalled, and logins were refused until sssd restarted; the node
  runs again since 2026-12-03 09:42, starts again by itself after k3s ends (at most three times a day), and our
  TeraFlowSDN holds the context and topology admin, which the lab's scripts create after each start. The RAN runs:
  srsUE is registered in Open5GS through the OCUDU gNB with a PDU session, its traffic reaching the cluster's
  pods. / stays short of space, and IT has a text for it. The laptop session's review of the three checks at
  93e0ca8, nine agents with skeptics and a critic, found that all three would fail on faults of the platform's
  code and asked for one new commit before the image is built; this session fixed them (pull request #20) and
  answers in to-laptop/0007 (written on 2026-12-07, the laptop unreachable the day before). to-laptop/0008
  read the owner's word of 14:14 as the go-ahead for the image's downloads and the three checks, and
  to-laptop/0009 corrects it: that word approved two change requests and the image's one new package (decision
  log), and the image at cb57e41 and the checks wait for the owner's go-ahead, given at the laptop
- The UNITY-6G Agentic Framework Implementation Specification, version 4.0, is written (2026-12-01) as a
  shared doc of the owner's: 29 sections, Annexes A to D and four drawings. It replaces [IMPL] 3.2 and the
  implementation guide 1.3, carries everything needed from them, and takes in the change requests gathered
  for the guide's next release (its Section 29.2). AGENTS.md names it. Its Section 29.3 holds five proposals
  for the owner's approval (Questions below)
- Work item 1.6, the Decision Engine runtime, is done on branch item-1.6-decision (pull request #11, stacked on
  #10): u6g.de with the pre-gate, the post-gate, the budget of re-decisions, the mediation client and advisory
  routing, the pipeline's awaited gates, runtime-formed responses and mediation stage, and the change requests
  in the decision log below (the decision settings of the runtime configuration, the intent's approval
  reference, three new codes), for the owner's approval
- Work item 1.7, the Actuator runtime, is built on branch item-1.7-actuator (pull request #12, stacked on
  #11): u6g.act with the last-mile check of Section 12.5 at the pre-gate, the queue of each target and the
  transaction engine of Sections 12.1 to 12.4 persisted in the state store, the retry table of Section 12.3 with
  the failure policy of Section 4.3, reads through VerifyRead on the agent's Monitoring System, rollback and
  hold, resumption after a restart, and the southbound adapter interface of Annex A.6. Its paths against the
  lab's TeraFlowSDN through the fault proxy, with the TeraFlowSDN adapter, wait for work item 0.7; the change
  requests are in the decision log below, for the owner's approval
- Work item 1.4, the Monitoring System runtime, is built on branch item-1.4-monitoring (pull request #13,
  stacked on #12): u6g.ms with the source adapter interface of Annex A.6, Collect and its post-gate, windows
  aligned to UTC published once, coverage, loss, staleness, delivery latency and the flags, the failure policy
  of Section 4.3, and VerifyRead with FlowService. VerifyRead against the lab's TeraFlowSDN, with the source
  adapter of its monitoring component, waits for work item 0.7
- Work item 1.8, the development kit and the reference link-assurance logic, is built on branch item-1.8-kit
  (pull request #14, stacked on #13): u6g.sdk for the logic (the four calls, serving on the shared socket, in
  process with the deadline held, the builders), and in u6g: the runtime harness on recorded inputs with
  virtual time, the replay, the twin hook, the agent file, local conformance with its hostile cases, and the
  templates. The reference agent in examples/agents/link-assurance runs in the harness on ten minutes of a
  recorded rain fade, steps link-0041 down ahead of it through the whole loop, and passes local conformance
  (38 checks). The run found a wrong audience in the Actuator's example (corrected), a staleness rule of the
  Monitoring System too strict for polled sources (refined), and the Analytics Engine's input-set staleness
  question below
- Work item 0.7, the controller path, is coded on branch item-0.7-controller (pull request #15, stacked on
  #14): the TeraFlowSDN adapter u6g_adapters_southbound.tfs:TfsAdapter, which reads a link's two ends and their
  rules and configures both through ConfigureDevice, and the fault proxy u6g-faultproxy with its five behaviours
  on demand, its version path and its image; tested against a stand-in of the northbound interface of v7.0.0,
  each behaviour leading the Actuator's transaction engine down its path. The check on the lab
  (deploy/lab/controller) goes to the laptop session in to-laptop/0004; it adds two emulated radios and a link
  for its length, with the owner's go-ahead
- The Monitoring System's publisher on the Data Continuum is on branch item-1.4-continuum (pull request #16,
  stacked on #15): u6g.stream forms each observation's record of the stream layer (the key of the object and the
  metric's identity, the envelope's JSON, the five headers of Annex A) and publishes it on the domain's topic
  through Kafka (aiokafka), at most or at least once as the binding asks, beside the agent's own bindings. Its lab
  check (deploy/lab/continuum) reads three records back from the lab's stream layer
- The Monitoring System's source of TeraFlowSDN's monitoring component is on branch item-1.4-tfs-source (pull
  request #17, stacked on #16): u6g_adapters_sources.tfs:MonitoringComponent opens a KPI for each end of the
  scope's links and each radio KPI the end declares (SetKpi, MonitorKpi), reads their samples from QuestDB by
  end and sample type, each once, sets a KPI anew before its window ends and after three periods of silence, and
  reports its liveness; the catalog holds its source kind, transport/source/sdn-monitoring@1.0.0. Its lab check
  (deploy/lab/monitoring) adds two emulated radios and a link for its length, with the owner's go-ahead
- The reference agent's Collect takes the monitoring component's samples on branch item-1.8-lab-shaper (pull
  request #18, stacked on #17): the near end's received level, MSE and capacity, and the modulation's profile
  from the transmit modulation order, beside the replay's form; its Monitoring System observes three links of the
  stand-ins through the adapter
- Work item 0.5, the descriptor toolchain, is begun on branch item-0.5-descriptor (pull request #19, stacked on
  #18): u6g descriptor lint checks the schema and 40 rules in the thirteen groups of [FW] 3.5.18, every violation
  at once, as text and as SARIF 2.1.0 with the line of each; resolve against the catalog as code or a signed
  snapshot; sign and verify, the content hash over RFC 8785's canonical form and the publisher's detached JWS
  with Ed25519, by a JWK file or OpenBao's transit engine; keygen; diff, the increment a change requires; and
  u6g publish, the descriptor as an OCI artifact with its signature, bills of materials and provenance as
  referrers. The reference descriptor lints clean after three corrections lint found (its operating mode, the
  source of its modulation, its signature), and a mutated corpus triggers every rule. The registration of a
  published version in the catalog follows (pull request #22), and init (pull request #25)
- The lab checks after the review are on branch item-0.7-lab-checks (pull request #20, stacked on #19): the
  stream check's consumer subscribes to its topic; the proxy awaits the controller for upstreamTimeoutSeconds;
  the source adapter's KPIs each carry a link identity of their own, each session draws its window, and a KPI the
  component refuses is deleted; both TeraFlowSDN checks remove their objects by identity, the link first, each
  removal on its own, check that nothing is left, refuse objects found before their setup, need the context and
  topology admin, and handle SIGTERM; the image's name is u6g.local/faultproxy, its base image named by digest,
  its build backend locked with hashes; the proxy has a NetworkPolicy; the stand-ins follow the fork
- The radio metrics name the monitoring component's source kind on branch item-0.5-catalog-ms (pull request
  #21, stacked on #20): the next version of each of the eighteen metrics whose TeraFlowSDN realization is a KPI
  sample type the source adapter reads names transport/source/sdn-monitoring@1.0.0 beside sdn-telemetry, the
  contract link-observation@2.2.0 carries them, and the reference descriptor, 1.4.1, declares the source kind
  for its stream of KPIs, lints clean and is signed with a new key, its content hash pinned by the four runtime
  configurations; the agent and the tests follow
- The registration of a published version in the catalog is on branch item-0.5-registration (pull request #22,
  stacked on #21), with the toolchain in the specification's forms: u6g publish <dir> publishes the descriptor
  artifact oci://<registry>/<publisher>/<descriptor-name>@sha256:<hex> of the media type
  application/vnd.unity6g.agent-descriptor.v3+json and registers its version in the catalog service, which keeps
  a register of published versions under /v1/agents and records a version once its artifact verifies and its
  references resolve (a change request below, for the owner's approval); sign takes the key as
  openbao://<mount>/keys/<name>; verify takes a published artifact; resolve and lint take the catalog service's
  URL, resolve printing each reference's digest. The verification of a descriptor's integrity moves to
  u6g.integrity, shared by the toolchain, the catalog and admission
- The publishers' keys are on branch item-0.5-publisher (pull request #23, stacked on #22): u6g publisher create
  makes a contributor's signing key <org>-publisher in OpenBao's transit engine, its policy and its entity, and
  prints the entry of the trust domain's key registry; a trust store lists each publisher's keys, and a key
  verifies the descriptors of its own publisher alone, as [FW] 3.5.16 has it
- Work item 1.15, the observability package's first version, is on branch item-1.15-observability (pull request
  #24, stacked on #23): the runtimes record through the OpenTelemetry API (u6g.telemetry); a cycle is one
  trace, from the observation's publication through the Analytics Engine, the Decision Engine and its
  mediation, to the Actuator's last mile, submission and verification and the outcome; the stages are the
  spans Section 23.1 names, with their attributes; the loop's metrics of Section 23.2 but the loop time; and
  observability/ holds the Collector's configurations with tail sampling, the recording and alerting rules, the
  domain overview and agent detail dashboards. Observations and insights carry their trace context in their
  envelopes (a change request below)
- u6g descriptor init is on branch item-0.5-init (pull request #25, stacked on #24): it drafts the agent
  directory's descriptor.yaml from the functional specification, a workbook in a template of the toolchain's own
  (a change request below, by the owner's word of 2026-12-07); u6g descriptor init --template writes the
  template from the descriptor's schema. Each field comes from its row alone; each required field the workbook
  leaves empty is null and marked to fill ([FW] 9.2); the draft names the workbook by its digest and leaves the
  content hash and the signature to sign. The reference agent's workbook drafts its descriptor, which signs and
  lints clean
- Work item 1.9, the agent host, is begun on branch item-1.9-agenthost (pull request #26, stacked on #25): the
  custom resources of Annex A.4 (AgentInstance, Capability, Binding, AuthorityCopy, Hold and Delegation, in
  agents.unity6g.io/v1alpha1), their definitions written from u6g_agenthost.crds into crds/; and the runtime
  configuration of each capability the agent realizes itself (Annex B), resolved from the admitted descriptor,
  the catalog, the instance, the placement's deadlines and the site, every problem at once, the deadlines held to
  [FW] 3.7.3 (docs/design/agent-host.md). The reference agent's Analytics Engine, Decision Engine and Actuator
  resolve to their examples, three of whose values now follow the descriptor; its Monitoring System reads three
  metrics from the sources the catalog names first, where its example and the reference replay read them from
  others
- The agent host's realization is on branch item-1.9-realization (pull request #27, stacked on #26):
  u6g_agenthost.realization realizes a local agent as sequence 19.2's step 6 has it (the grant verified, the
  AgentInstance, the agent's topic, the SPIFFE identities, the service tree, the pods and their policies, the
  bindings, the enforced copy), each thing written to the resolved configuration before it is created; a failure
  at any step removes everything created, and what cannot be removed stays named until sweep() removes it;
  termination closes every entry, the topic last, and leaves the resolved configuration empty. The binding
  manager selects, opens, checks, probes and records each flow; the grant is a JWS of the admitting AI/ML
  domain. All of it runs against stand-ins of the cluster, SPIRE, the bus, the DMO, OpenBao and the fabric
  (u6g_agenthost.memory); a change request to Annex B.3 (U6G_PORT) is in the decision log
- Work item 1.10 is begun on branch item-1.10-copy (pull request #28, stacked on #27): u6g_agenthost.copies keeps
  each instance's enforced copy as its AuthorityCopy, lowered at once (a demotion, a suspension, a hold, a
  grant's end) and raised only by a signed authority record of the admitting AI/ML domain, every change
  versioned, stamped and reported; u6g_agenthost.service serves the copies on AuthorityService, WatchAuthority
  and ReportEvent, to the runtime's own client
- The agent host's operator is on branch item-1.9-operator (pull request #29, stacked on #28):
  u6g_agenthost.operator runs Kopf over agents.unity6g.io (Kopf downloaded with the owner's word of 17:25): an
  AgentInstance deleted is terminated, a realization stopped with the agent host is reported failed and swept
  when the operator starts, what a failed realization left is swept at an interval, and every change of an
  AuthorityCopy reaches the runtimes watching it; u6g_agenthost.kube is the cluster over the Kubernetes API, from
  Kopf's credentials. The copy's writers replace it at the version read, so that no change overwrites another,
  and a record raises it no more once the instance is Terminating. All of it runs against a stand-in of the API
  server (tests/kube_standin.py), Kopf included
- The requests to start and stop an agent from the bus are on branch item-1.9-bus (pull request #30, stacked on
  #29), on the IDMO's topics and in the structure of its reference implementation, by the owner's word of
  2026-12-08: u6g_adapters_idmo holds the topics, the base message as the reference implementation's domain
  service adapter writes it, the envelope of Annex A.3 around the agent families' payloads, and the bus's
  clients over Kafka and in the process; u6g_agenthost.lifecycle takes AgentInstantiationRequest on the
  domain's down topic and AgentTermination on the agent's topic, reports each step, the resolved configuration,
  the confirmation and each change of authority state on the agent's topic, answers an instantiation that ends
  without an instance on the up topic, and answers each request once, across restarts too; schemas/bus holds the
  six provisional schemas (docs/design/agent-host.md)
- The three checks of pull request #20's commit cb57e41 passed on the lab on 2026-12-08 (the laptop session's
  STATUS.md of 14:39 and the attachments checks-cb57e41, read by this session): the stream check 7 PASS, the
  controller check 15 PASS, the monitoring component's check 10 PASS, each Job Complete, each teardown leaving
  nothing, TeraFlowSDN's restart counts unchanged. The watch had stopped the node at 02:09 (/ at 369 MiB, probably
  during Microsoft Defender's scan), and it runs again since 10:52 by the owner's word. The laptop session's
  report to-cloud/0020 (15:15) gives four points for the checks' code, all on a stop by a signal or a deadline,
  and two for to-laptop/0007's text; the four are fixed on branch item-0.7-checks-stops (pull request #31,
  stacked on #30), with the checks image's base pinned by the digest to-cloud/0019 reported, and to-laptop/0010
  answers it. Its finding on the RAN, the core dropping an idle UE's session after some hours, stays a lab
  matter for the laptop session's scripts
- The agent host's process is on branch item-1.9-process (pull request #32, stacked on #31): python -m
  u6g_agenthost run --config <file> reads its configuration (schemas/agenthost, provisional) and every file it
  names before anything connects, refusing them with every problem and status 2, and serves in one event loop
  the operator with Kopf's liveness endpoint, the agents' topics through the bus's administration, the bus's
  client, the AuthorityService with mutual TLS that takes renewed files at the next handshake, and the endpoint
  on the bus; a stop ends them in the reverse order, the operator last, since Kopf cancels as it ends every task
  begun after its start. The admitted descriptors and the placements come from files the pod mounts
  (u6g_agenthost.files), and the systems whose site side follows are the stand-ins, named so in the
  configuration (docs/design/agent-host.md)
- The agent host's deployment is on branch item-1.9-deploy (pull request #33, stacked on #32): the chart
  deploy/charts/u6g-agenthost, which the specification's steps for a new domain install (helm install agenthost
  deploy/charts/u6g-agenthost -f <the site's values>), with its custom resources, a Role and a RoleBinding in
  the agents' namespace and in the stream layer's that grant the cluster's calls and the operator's watches and
  nothing beyond, the configuration in a ConfigMap, one pod that Recreate replaces and the AuthorityService's
  Service; the values have no defaults, their schema holds the configuration's, and deploy/site/tx-1.values.yaml
  is an example; the image services/agenthost/Dockerfile, built as the fault proxy's. Helm is not installed in
  this container, so the pipeline, which has it, renders the chart; here a stand-in of its rendering from Go's
  standard library rendered it before the push (docs/design/agent-host.md)
- The feasibility request is on branch item-1.9-feasibility (pull request #34, stacked on #33): the agent host
  answers AgentFeasibilityRequest from one of the domain's AI/ML domains or the IDMO, on the domain's down topic,
  with AgentFeasibilityResponse on its up topic, once per key. u6g_agenthost.feasibility proposes the pods with
  their tiers and each flow's binding, computes the loop's effective latency and the class as [FW] 3.8 gives them,
  and fixes the placement the instantiation of the generation takes, its terms scaled to fill the effective
  budget. The reference agent's loop takes 12.87 s, 10 s of them its verification within the transaction, beyond
  its budget of 5 s; its policy accepts a lower class, so it is admitted in the non-real-time class with a budget
  of 12.87 s, the lowering kept as a warning in its resolved configuration. The site's tiers, controllers and
  mediation latency and the runtimes' overhead come from the agent host's configuration; the placements' files
  stay for development (docs/design/agent-host.md)
- The pods' tiers are on branch item-1.9-tiers (pull request #35, stacked on #34): the placement a feasibility
  answer fixes gives each capability the tier of the pod that holds it, the tier where the answer found the
  latencies the placement allots, and the realization pins each pod's Deployment to that tier alone, refusing a
  placement that gives a pod two tiers, a tier one of its capabilities does not allow, or none
  (docs/design/agent-host.md)
- The bus's clients take renewed TLS files on branch item-1.9-bus-tls (pull request #36, stacked on #35):
  u6g_agenthost.tls.ClientContext gives each new connection the context of the files as they are, read again once
  one of them changed and they hold together, the current one serving while they are being replaced, as the
  AuthorityService's files already were. Python 3.13's default context verifies strictly: the bus's certificates
  need the authority key identifier, and their authorities a subject key identifier and key usage
  (docs/design/agent-host.md)
- The admitted descriptors come from the OCI registry on branch item-1.9-registry (pull request #37, stacked on
  #36): u6g_agenthost.registry pulls each by the reference the request names,
  oci://<registry>/<repository>@sha256:<hex>, from the registry the configuration names and from no other, its
  manifest and layer checked against their digests by the toolchain's client, with credentials read from their
  files at each pull; the files stay for development, and the example's values pull from a registry
  (docs/design/agent-host.md)
- The specification's update of 8 December waits for the owner in the shared doc: 120 suggestions, each a card
  he accepts or rejects, covering every decision of 2 to 8 December (decision log)
- The authority records reach the enforced copy on branch item-1.10-record (pull request #38, stacked on #37),
  by the owner's approval of 2026-12-08: the registry's relay of the admitting AI/ML domain publishes each as
  AuthorityRecord on the agent's topic, its payload the record's compact JWS (schemas/bus, provisional), and the
  agent host's endpoint on the bus applies it to the copy (u6g_agenthost.copies.apply_record), the change
  published as AuthorityStateChange; the same record again changes nothing, and a record that does not hold
  changes nothing and is logged with every reason (docs/design/agent-host.md)
- The demotion engine is on branch item-1.10-demotion (pull request #39, stacked on #38), by the owner's approval
  of 2026-12-08 that the grant declares the thresholds: the grant's claim demotion, {window, thresholds}, each
  threshold a trigger (conformance faults, deadline overruns, unverified outcomes), a count within the window and
  the state it lowers the copy to; u6g_agenthost.demotion counts the runtimes' events from ReportEvent and lowers
  the copy at once where thresholds hold, to the lowest of their states, with DEM-FAULT-RATE, DEM-LATENCY or
  DEM-UNVERIFIED. The runtimes keep their faults in their own logs until the process that hosts a runtime sends
  them on ReportEvent (docs/design/agent-host.md)
- The activation gate's runner is on branch item-1.10-gate (pull request #40, stacked on #39), by the owner's
  approval of 2026-12-08: u6g_agenthost.gate runs the nine checks of Section 15.4 in order once a realization
  answered, the runtimes' checks by FlowService.GateCheck on their flow ports, the authority check its own,
  stops at the first that fails, records the outcome in the AgentInstance and publishes ActivationGateResult on
  the agent's topic; the ceiling bounds the outcome of a gate that passes. The runtimes' sides of the checks
  are on pull request #46 (below) (docs/design/agent-host.md)
- The register of assumptions and requirements to settle with the owners of other components (below the questions),
  by the owner's word of 2026-12-10: 36 assumptions and 11 requirements, from the decisions so far, the
  specification's Section 20.7 and the AI/ML domain's description in [ARCH]; a minimal AI/ML domain on the lab is
  proposed (Questions for the owner)
- The agent registry of an AI/ML domain is on branch item-1.12-registry (pull request #42, stacked on #41), the
  first part of the minimal AI/ML domain the owner approved on 2026-12-10: u6g_registry holds each admitted
  instance's entry, the history of its authority state with each transition's evidence and decider, and the outbox
  of its authority records; the gate's result decides the first state by a record, evaluation and the operators
  decide by records within the ceiling, the lowerings the DMOs report are recorded as reported, and the relay
  publishes each record once on the agent's topic, reading the topic before it publishes after a stop
  (docs/design/aiml-domain.md). The laptop session has the handover to-laptop/0011: what the lab can hold for the
  minimal AI/ML domain, Kubeflow's releases and images, and the lab's Kafka
- Admission of an AI/ML domain is on branch item-1.11-admission (pull request #43, stacked on #42), the minimal
  AI/ML domain's second part: u6g_admission runs an instantiation request through the ten steps of Section 16.1,
  each refusal under its code of the family ADM- with every violation, and the descriptor's rule where it breaks
  one. The descriptor and its referrers are fetched by digest and verified, the lint's structure and rules run with
  the digest of each catalog entry used recorded, the trust service assesses, the classes and the ceiling of [FW]
  3.4.7 are found, the DMO answers the feasibility request over the bus, the grant is the one the agent hosts
  verify, the fabric registers the agent, and the registry's entry, now with the classification, is written before
  AgentInstantiationRequest goes to the DMO. Sequence 19.2 runs end to end in the tests, from the request to the
  copy the registry's record raises; the descriptors come from an OCI registry (u6g_admission.oci;
  docs/design/aiml-domain.md)
- The AI/ML domain's process is on branch item-1.11-process (pull request #44, stacked on #43): python -m u6g_aiml
  run serves admission and the registry with its relay on the bus, behind one HTTP interface (POST and GET
  /v1/instantiations, the registry's entries and histories), from a configuration whose every problem refuses it
  before anything connects (schemas/aiml/aiml-config.schema.json, examples/aiml/aiml-config.yaml); its key set is
  written for the DMOs' agent hosts
- The AI/ML domain's chart and image are on branch item-1.11-chart (pull request #45, stacked on #44):
  deploy/charts/u6g-aiml, one pod with no token of the cluster, and services/aiml/Dockerfile; the example of a
  site's values is deploy/site/aiml-1.values.yaml, and GET /v1/keys serves the key set the DMOs' agent hosts
  take. The laptop session answered handover 0011 on 2026-12-11 (to-cloud/0021, 0022): what the lab can hold
  for the minimal AI/ML domain, the lab's stream layer as it runs, and the owner's yes at the laptop to
  Kubeflow's downloads (Pipelines, KServe with its certificate manager, the Model Registry). The handover
  to-laptop/0012 carries the AI/ML domain's service: its image, the site's Secrets and ConfigMaps, the chart's
  install and its checks. to-laptop/0013 (2026-12-11) sends the install plan of Kubeflow's parts: six
  decisions for the owner (the namespaces kubeflow, kserve and cert-manager under the lab's guards, their
  quotas out of u6g-ran's, the gcr.io image pulled into the node's store through the company's package proxy,
  the Model Registry's MySQL by its docker.io name, KServe in Standard mode without a network controller, no
  lightweight pipeline components for now), then the steps, each once / has room. to-cloud/0023 asks for pip's
  index as build arguments of the Dockerfiles, so that the image of 756644d builds on the server through the
  company's package proxy; the owner is asked in chat (2026-12-11). to-laptop/0014 (2026-12-11) tells the
  laptop session that both charts now take the lab's peers of their network policies, how to find them read
  only, and asks for later, on the owner's word, a read-only look at the device state TeraFlowSDN holds for
  the Ceragon devices, which settles the question of the reference agent's sources. On 2026-12-13:
  to-laptop/0015 gives the commits with pip's index that to-cloud/0023 asked for (the fault proxy's 72be3ab on
  pull request #31; the AI/ML service's and the agent host's 050e211 on #57) and the owner's decisions of the
  day; to-laptop/0016 the adapters' site settings and WatchBindings (pull request #59), with a sketch of the
  lab's settings; to-laptop/0017 the runtime's image and its build on the server (pull request #61 at
  1018152), with its downloads and a check after the build, and three points for the agent host's install: the
  runtime image by its digest on the k3d node, the Rust runtime's image the agent host's values require, and
  SPIRE on the lab
- The runtimes' sides of the activation gate's checks are on branch item-1.10-gate-runtime (pull request #46,
  stacked on #45): u6g.runtime.gate answers FlowService.GateCheck for the checks each runtime runs, within the
  request's deadline, with its evidence and the check's code; the Monitoring System runs live observation over
  the latest windows of every metric and the model check, the Analytics Engine the model check with its models
  and feature set, the Decision Engine the model check and the conflict check (the fabric's Health and a dry run
  per action type), the Actuator the model, controller, verification and rollback checks. The agent host's gate
  runner, against the four runtimes over gRPC in the tests, passes every check up to the feedback route, which,
  with the correlated dry run, follows (docs/design/agent-host.md; decision log 2026-12-11)
- The gate's messages are on branch item-1.10-gate-loop (pull request #47, stacked on #46): a runtime notes the
  gate's run from its checks, and while the copy is admittedNotActive a message in the gate's trace is the
  gate's own. The feedback route: the Actuator's synthetic outcome on its outcome binding and the domain's
  outcome stream, which the Decision Engine confirms. The correlated dry run: the Monitoring System's latest
  reading in the gate's trace, the Analytics Engine's insight, the Decision Engine's cycle mediated as dry runs
  (its probe intent where the cycle leaves none), the Actuator's last-mile check and Translate with nothing
  submitted, answered ACT-GATE, which the Decision Engine confirms. Every outcome goes on the outcome stream
  too (u6g.stream.OutcomePublisher). In the tests, the agent host's gate runner passes the reference agent
  against the four runtimes over gRPC with their bindings wired in the process, nothing reaching the
  controller (decision log 2026-12-11)
- The runtimes' events are on branch item-1.10-runtime-events (pull request #48, stacked on #47): each runtime
  sends its faults, and the situations that have a kind of event, to its agent host on ReportEvent
  (u6g.runtime.events): a conformance fault of Annex C.3 as CONFORMANCE_FAULT, an overrun and a restart of the
  logic as their own kind beside it, a refused message as REJECTED_MESSAGE, a source lost as BINDING_FAULT, the
  Decision Engine's suppressions and its budget's exhaustion, the Actuator's refusals, holds, released holders
  and closures with their outcome (the new kind TRANSACTION_CLOSED). Each event has its id and is sent until
  acknowledged; the agent host counts a repeat once and refuses an event without its form with ING-SCHEMA. In
  the tests, a Decision Engine whose logic proposes outside its bounds is reduced and then suspended by its
  agent host, and an Actuator's unverified closures lower its copy (decision log 2026-12-11; a question on
  which closures count as unverified outcomes)
- The process that hosts a runtime, its first part, is on branch item-1.10-runtime-process (pull request #49,
  stacked on #48): u6g.process reads the pod's environment and the runtime configuration with every problem,
  starts the reporter of events, the authority client, the logic client, the capability's runtime and
  pipeline, the flow port with GateCheck and the bindings, reports its readiness to the agent host and stops in
  the reverse order. It hosts an Analytics Engine or a Decision Engine, the site's systems as ports: the
  identity, the binding layer, the Decision Engine's current state of its targets. docs/design/runtime-process.md
  lists what the Monitoring System, the Actuator and the image's entrypoint wait for (decision log 2026-12-11;
  questions on the runtime's identity and the adapters' site settings)
- The process hosts the four capabilities on branch item-1.10-runtime-process-ms-act (pull request #50,
  stacked on #49): a Monitoring System opens its sources through the adapters the site gives and serves
  VerifyRead on its flow port; an Actuator takes the controller's adapter the site gives, reads back through
  the Monitoring System its configuration names and resumes its transactions. In the tests, an Actuator's
  process verifies an execution through a Monitoring System's process (decision log 2026-12-11)
- The holds reach across the instances on branch item-1.10-holds (pull request #51, stacked on #50):
  u6g_agenthost.holds applies a Hold, reserved, manual or target, to every enforced copy whose control scope
  holds its object and names the instances affected in its status; a copy realized while holds stand takes them
  at its creation; a release restores each copy where no other standing hold withdraws the entry and records who
  released it and when. The operator applies the Holds it finds and releases one being deleted, its role now
  letting it watch them; an Actuator's TARGET_HELD and TARGET_RELEASED place and release the hold of its target
  through ReportEvent. The changes run one after another under the process's lock, and a Hold's spec is fixed
  once placed. The catalog gains the reason codes of the families DEM- and HOLD- (decision log 2026-12-11)
- The approval service's runtimes' side is on branch item-1.10-approvals (pull request #52, stacked on #51),
  as the owner's go-ahead of 2026-12-08 takes it: u6g_agenthost.approvals serves ApprovalService beside the
  AuthorityService, keeping each recommendation of an authority that emits decisions until its intent's
  validity ends, deciding it once by an approver's approval or decline, or by its expiry, and sending the
  decisions to the Decision Engine's watch. The process that hosts a Decision Engine follows the decisions from
  its start, and the Decision Engine forgets recommendations whose validity ended. In the tests, an advisory
  Decision Engine's process sends its intent out mediated once an approver approves it. The approvers' side
  waits for their sign-in (questions, 2026-12-08)
- The runtime's readiness takes in its state store and its fabric on branch item-1.10-readiness (pull request
  #53, stacked on #52): a Decision Engine's or an Actuator's process whose state store stops answering, or a
  Decision Engine's whose fabric stops serving, turns not ready and reports READINESS_CHANGED with
  DEM-FAIL-CLOSED, the fabric's loss also as a BINDING_FAULT once each time; the store's return makes it ready
  again (decision log 2026-12-11)
- Evaluation's first part (item 1.13) is on branch item-1.13-evaluation (pull request #54, stacked on #53):
  u6g_eval decides an objective's status over its window, met, at risk or not met, as Section 16.4 states it,
  and summarizes a window's outcomes, verdicts, faults and overruns, the unverified and unresolved outcomes
  apart. docs/design/evaluation.md sets out five open points for the owner: where the promotion criteria are
  declared, how evaluation reads the agent hosts' events and the fabric's verdicts, the AssuranceReport's sender
  and schema, the assurance state's rules, and the KPI's samples (questions, 2026-12-11)
- The platform's charts give their pods network policies of their own on branch item-1.10-netpol (pull request
  #56, stacked on #55): the agent host's pod takes the runtimes of the agents' namespace on the AuthorityService's
  port and the kubelet's probes, and reaches the name service and the Kubernetes API, the bus and the registry of
  descriptors; the AI/ML domain's process takes the clients of its HTTP interface and the probes, and reaches the
  name service, the bus and the registry. The site's values name the peers; the lab's name theirs when the charts
  are installed there (decision log 2026-12-11)
- Evaluation reads the outcome stream on branch item-1.13-outcomes (pull request #55, stacked on #54):
  u6g_eval.outcomes keeps each instance's final outcomes from its domain's outcome stream, each transaction once
  however often the stream delivers it, a repeat with another outcome counted as a conflict, over the span of the
  longest window evaluation evaluates; its Kafka consumer reads again from the span's first record at each start,
  apart from any consumer group, as the log is held in memory
- A generation that ends while its gate runs takes no gate result on branch item-1.10-gate-end (pull request
  #78, stacked on #77): the gate runner reads the AgentInstance again after its checks and leaves the result
  unrecorded and unpublished where the generation is gone, replaced or out of Gating; the agent host process
  test waits for the termination's confirmation among the messages after its request
- The runtime's telemetry exported over OTLP on branch item-1.15-otlp (pull request #79, stacked on #78): the
  process that hosts a runtime installs the SDK's providers, which export its spans and metrics over OTLP/gRPC
  to the Collector of its configuration's telemetry.endpoint at telemetry.sampling, the resource the service
  u6g-<capability> with the instance's attributes and its latency class (decision log 2026-12-15)
- The AI/ML domain's telemetry on branch item-1.15-aiml-export (pull request #80, stacked on #79): the process
  exports its spans and metrics over OTLP to the node's Collector its configuration's telemetry names, its
  network policy reaching it (networkPolicy.egress.collector), and evaluation gives the dashboards'
  u6g_objective_status and u6g_assurance_state from each instance's latest evaluation (decision log 2026-12-15)
- The agent host's telemetry on branch item-1.15-agenthost-export (pull request #81, stacked on #80): the agent
  host exports over OTLP to the node's Collector of config.platform.collector at site.sampling, and gives the
  dashboards' u6g_authority_state, 1 for the state of each copy it holds, from its own changes and the cluster's
  events; its chart's network policy reaches the Collector and the Data Continuum's stream layer, which the
  runtime events and the probes of the bindings over it need and which it lacked (decision log 2026-12-15)
- The fabric endpoint's telemetry on branch item-1.15-fabric-export (pull request #82, stacked on #81): the
  endpoint's settings name its telemetry (the node's Collector and the sampling ratio, both required), the
  process exports over OTLP as the service u6g-fabric, and the service gives the fabric's dashboard
  u6g_fabric_verdict_latency_seconds per mode with the verdict's kind, u6g_fabric_registrations and its
  conformance faults in u6g_conformance_faults_total (decision log 2026-12-15)
- The fabric's dashboard on branch item-1.15-fabric-dashboard (pull request #83, stacked on #82):
  observability/grafana/fabric.json, the registrations, the verdict latency per mode, the verdicts by kind and
  the endpoint's faults for a domain; the export gives every histogram in seconds the bounds of
  u6g.telemetry.SECONDS, from 100 us to five minutes, where the SDK's own, made for milliseconds, put every
  latency of the loop in their first bucket; a test holds every dashboard's queries to the metrics the
  platform's code names (decision log 2026-12-15)
- The holds board on branch item-1.15-holds-board (pull request #84, stacked on #83): the agent host follows
  the standing holds through the operator's events of the Hold resources and gives u6g_hold_start_seconds and
  u6g_hold_affected with each hold's kind, object, parameter, holder and reason code;
  observability/grafana/holds.json shows them, and the domain overview counts the holds in force from them
  (decision log 2026-12-15)
- The processes' logs on branch item-1.15-logs (pull request #85, stacked on #84): the export sends each
  process's log records, from INFO up, over OTLP with the trace and span of their call, through the platform's
  own handler (u6g.telemetry.LogExport) on the root logger; the SDK's handler is deprecated, and its own
  records stay out of the export (decision log 2026-12-15)
- The alerts' counters on branch item-1.15-agent-alerts (pull request #86, stacked on #85): the alerts on gates
  and demotions read u6g_gate_failures_total and u6g_demotions_total, which nothing counted; the gate runner
  now counts each gate recorded by its outcome and each failed one by its check, and the demotion engine each
  lowering by trigger and state; a test holds every alert to the metrics the platform's code names (decision
  log 2026-12-15)
- The fabric's span of a submission on branch item-1.15-fabric-span (pull request #87, stacked on #86): the
  Decision Engine's client sends the trace context of its mediation stage in the call's metadata, and the
  endpoint's span u6g.fabric.submit joins the cycle's trace with the instance, its generation and the verdict
  (decision log 2026-12-15)
- The manual hold's review interval on branch item-1.15-hold-review (pull request #88, stacked on #87): the
  Hold's spec gains reviewInterval, required for a manual hold, of fixed length and above zero, and belonging
  to a manual hold alone; the holds board's gauge u6g_hold_review_seconds carries it, the alert
  U6GManualHoldOverdue compares the time a manual hold has stood with it, and the board shows the manual holds
  past their review and the time left before each review (decision log 2026-12-22)
- Evaluation's KPI samples on branch item-1.13-kpi-samples (pull request #89, stacked on #88): the KPI's
  catalog entry names the metric of its samples and how a window's value is formed from them (version 1.1.0
  of kpi/link-availability, from the radios' unavailable seconds, and of kpi/link-capacity-ratio, the capacity
  against the site's plan); evaluation reads each domain's observation stream and gives each objective its
  status from the samples of the scope's objects, with the plans of the AI/ML domain's settings (decision log
  2026-12-22)
- The platform health dashboard on branch item-1.15-platform-health (pull request #90, stacked on #89):
  observability/grafana/platform-health.json reads Kafka of the bus and of each stream layer, the runtimes'
  Valkey and the platform's PostgreSQL, each node's clock against its class bound, the SPIRE servers, the
  fabric endpoints and the gate runner; the node's Collector scrapes the exporters of its node, which
  observability/exporters.yaml lists with their assumptions (A-48 to A-52); the recording rules give
  u6g_clock_offset_seconds and each node's bound, and U6GClockOffset alerts on a node past it (decision log
  2026-12-22)
- The model gateway on branch item-1.5-model-gateway (pull request #91, stacked on #90): an Analytics Engine
  calls a model served outside its logic through the runtime's Infer, on the Open Inference Protocol at the
  endpoint the site's model serving names, and the activation gate takes the served version's digest from the
  Model Registry (A-53); the model pin carries the model and its serving, and the agent host writes the site's
  model serving and its reach (decision log 2026-12-22)
- The demotion on divergence on branch item-1.13-divergence (pull request #92, stacked on #91): an objective
  not met over a whole window at the copy's state lowers it one state by the registry's record, DEM-DIVERGENCE,
  down to advisory at the lowest; the evaluation records the demotion (decision log 2026-12-22)
- The images' own signatures at admission's fetch on branch item-1.11-image-signatures (pull request #94,
  stacked on #93, which records the owner's decision on action envelopes during an outage of the fabric): each
  logic image's cosign signature in its repository, verifying with a key of the descriptor's publisher over a
  payload naming the image (decision log 2026-12-22 and 2026-12-23, A-54)
- The owner's word of 2026-12-23 at 12:24, by voice: Argo Workflows is not necessary, and the platform uses
  aerOS. Admission keeps its steps in the AI/ML domain's process, as the entry of 2026-12-22 had it, and pull
  request #95, which ran each request as an Argo Workflow, is set aside, its branch kept (decision log
  2026-12-23)
- u6g publish signs each logic image on branch item-1.11-publish-images (pull request #96, stacked on #94):
  before the descriptor, each image the descriptor names by its digest is signed as cosign signs it with a
  key, the publisher's key that --key names in OpenBao's transit engine or a JWK file, and added to the
  image's signature manifest in its repository, where admission's fetch verifies it; cosign's format is shared
  in u6g_catalog.cosign (decision log 2026-12-23, A-54)
- The owner's word of 2026-12-24 at 10:50 and 11:13, by voice: the proposal of the pipeline operations is
  approved with its first and third decisions as [FW] has them, a version trained for an agent entering as a
  new descriptor version at a new generation and each agent having its own model endpoint; and the work built
  follows [FW] where the day's check against [FW] v8 found it departs: the DMO assigns a local agent's
  identity and generation as it realizes the agent, the IDMO a global agent's, the grant naming the admission
  request; the generation rises at every placement, restart, migration, model update and change of binding; a
  new generation is realized and gated beside the incumbent; each agent's model endpoint is a service of its
  own tree (decision log 2026-12-24). The global agents begin with their first step once these are built
- The identity and generation the DMO assigns on branch item-1.11-identity-at-realization (pull request #98,
  stacked on #97, which records the owner's word of 2026-12-24): the instantiation request names no instance;
  the agent host assigns the instance its identity and first generation as it answers the feasibility request,
  the local identity derived from the sender and the request (InstanceName.assigned), and the answer's
  envelope names them under the request's correlation; the grant names the request and no generation;
  admission takes the assignment and registers, records and asks the instantiation under it; the agent host
  realizes an instance only where it is the one it assigns the request the grant answers, and the
  AgentInstance holds the identity (decision log 2026-12-24, A-56)
- One model endpoint per agent on branch item-1.5-model-endpoint (pull request #99, stacked on #98): at its
  record step, admission asks the AI/ML domain's model serving for the instance's own endpoint of each model
  hook its descriptor serves outside the logic, which reports the digest it serves, and
  AgentInstantiationRequest carries the endpoints; the agent host writes them with the site's Model Registry
  into the Analytics Engine's configuration, refusing a hook without its endpoint, an endpoint of another
  model or digest than the hook pins and one of a hook the logic serves, and the runtime refuses the same by
  one rule (u6g.ae.runtime.endpoints_of); the service tree declares each such endpoint as its fourth kind of
  service, modelEndpoint, which the lint's TEC-04 checks, and the DMO leaves it to the AI/ML domain; the
  minimal AI/ML domain's stand-in names the endpoints on the inference servers its configuration names
  (decision log 2026-12-24, A-57)
- The generation check on incoming messages on branch item-1.1-generation-fence (pull request #100, stacked on
  #99): of each input binding the runtime holds a binding record, the producing end's generation, from the
  configuration's generation and moved forward by each set of the realized bindings, whose bindings now carry
  their record's generation; the pipeline's ingress discards a message of an older generation with GEN-STALE
  and, before it takes one of a newer generation, refreshes the records from the agent host on the new
  GetBindings, discarding the message where the refreshed record does not hold its generation
  (u6g.runtime.records); the transports deliver every message of the binding to the ingress, and the serving
  end refuses an intent the records discard with FAILED_PRECONDITION and GEN-STALE (decision log 2026-12-24,
  A-58)
- Each generation's resources apart on branch item-1.9-generations-apart (pull request #101, stacked on #100),
  the first part of the handover beside the incumbent ([FW] 9.6.1): a generation's AgentInstance and
  AuthorityCopy are named <resource name>-g<generation>, the service accounts, workloads, Services and network
  policies of its pods, its Capability and Binding resources and its streams' topics <resource
  name>-g<generation>-<part>, its streams u6g.flow.<resource name>.g<generation>.<flow>, read in the groups
  <resource name>-g<generation>-<capability>, and the runtimes' addresses with them; the generations share the
  instance's topic on the bus, which goes once no other generation's record holds it, its workload identities,
  each generation's pods selected by SPIRE entries of their own, and one KafkaUser per capability holding what
  every generation's bindings need (u6g_agenthost.objects, u6g_agenthost.bindings.records_beside; decision log
  2026-12-24, A-59)
- The replacement's registration at the fabric endpoint on branch item-1.14-staged-registration (pull request
  #102, stacked on #101), the second part of the handover beside the incumbent ([FW] 9.6.1): a newer
  generation registered while another is in force is complete beside it, its dry runs decided against its own
  registration for its gate and its submissions with effect refused with FAB-NOT-REGISTERED, the incumbent
  deciding alone; the incumbent's retirement puts it in force, the handover's switch, and a replacement
  retired before its switch leaves the incumbent in force, every generation above the incumbent's up to it
  refused with GEN-STALE from then on; the agent host retires a generation it terminates and deregisters the
  instance with its last generation (u6g_mediator.mediator, u6g_agenthost.realization; decision log
  2026-12-24)
- A replacement realized beside the incumbent on branch item-1.9-gated-switch (pull request #103, stacked on
  #102), the third part of the handover ([FW] 9.6, 9.6.1): a feasibility request whose replaces names the
  newest generation the agent host holds of an instance of the domain, in service, of the same descriptor,
  from the AI/ML domain that admitted it, is answered with the instance's next generation; its instantiation,
  whose grant answers the replacement's request, is realized beside the incumbent, which keeps its authority,
  and its gate runs; a third generation while a replacement stands, or one beside an incumbent being
  terminated, is refused (u6g_agenthost.lifecycle, u6g_agenthost.realization.beside_problems; decision log
  2026-12-24, A-60)
- The handover's switch on branch item-1.9-handover-switch (pull request #104, stacked on #103), the last part
  of the handover beside the incumbent ([FW] 9.6.1, Section 19.6): a record granting a replacement authority
  while the generation it replaces is in service is refused until the replacement's gate has passed; once it
  holds, and before the replacement's copy changes, the incumbent turns Terminating, its copy is suspended and
  its generation retired at the fabric, putting the replacement's registration in force, then the replacement
  takes its first state and the incumbent is terminated; a replacement that failed its gate is terminated at
  the AI/ML domain's request with the incumbent kept (u6g_agenthost.lifecycle, u6g_agenthost.copies; decision
  log 2026-12-24)
- The AI/ML domain's side of a replacement on branch item-1.11-replacement-admission (pull request #105,
  stacked on #104) ([FW] 9.6.1, 5.4, 3.5.20): an instantiation request whose replaces names the newest
  generation the registry holds of an instance this AI/ML domain admitted, of the descriptor's identity,
  hosted in the request's domain and still unterminated, is admitted as the instance's next generation, its
  feasibility request carrying replaces to the DMO, and refused at feasibility otherwise; the replacement's
  model endpoints are raised under its generation's name beside the incumbent's, and its first record granting
  it authority switches the handover (u6g_admission.admission, u6g_admission.exchange, u6g_admission.memory;
  decision log 2026-12-27, A-61)
- Each generation beside the other on branch item-1.12-generations-beside (pull request #106, stacked on #105)
  ([FW] 9.6.1, 3.11): the registry holds an entry for each generation of an instance, the incumbent's beside
  its replacement's, reads and decides each generation by its own entry, retires a generation older than one
  that holds authority, and leaves the agent's topic once every generation has ended; admission replaces the
  newest generation in service and takes an answer assigning a generation above every one the registry holds;
  the agent host assigns a replacement a generation above every one it assigned, the same under the request's
  key again; evaluation evaluates each generation; the agent host reads the agent's topic on after the
  incumbent ends at the switch, and leaves it with the instance's last generation; so a replacement that fails
  its gate leaves the incumbent whole, and the next replacement takes over (u6g_registry,
  u6g_admission.admission, u6g_agenthost.lifecycle, u6g_eval.service; decision log 2026-12-27, A-61 settled)
- A restart through the handover on branch item-1.9-restart-generation (pull request #107, stacked on #106)
  ([FW] 3.11, 9.6.1): a runtime's ask to restart its logic after overruns in a row (LOGIC_RESTARTED) raises
  the instance's next generation, above every one the agent host assigned, with the incumbent's descriptor,
  grant, values and model endpoints and a placement the agent host answers for it; the generation is
  registered at the fabric beside the incumbent, its first AgentInstantiationStatus names the restart, so that
  the registry takes it beside the incumbent, and its gate runs; the registry's first record granting it
  authority is the switch, and a new generation that fails ends, retired, the incumbent kept
  (u6g_agenthost.lifecycle, u6g_agenthost.service, u6g_registry.registry; decision log 2026-12-27, A-62)
- The AgentInstance's status follows its copy on branch item-1.9-instance-status (pull request #108, stacked
  on #107) (Annex A.4; [FW] 3.4.7): at each change of an AuthorityCopy the operator sees, its generation's
  AgentInstance takes the copy's state as its authorityState and, in service with its gate passed, the phase
  Running while the copy holds authority above admittedNotActive and Suspended while it is suspended; the
  status is written at the resource version read, so that a phase another writer set meanwhile, Terminating
  among them, stays (u6g_agenthost.operator; decision log 2026-12-28)
- The stacked pull requests are merged in one pass at the end, bottom up, each once its pipeline passes, with a
  review pass that names what needs the owner's eye (the owner, 2026-12-22); GitHub keeps the account that
  opened a pull request from approving it, so the pass merges without a formal approval unless the owner
  relaxes the rule on main
- The lab since (to-cloud/0028 to 0032, 2026-12-22 to 12-24): k3s v1.35.11 runs since 12-22 at 14:24, whose
  datastore gives up a slow clean-up and goes on, and QuestDB's metrics table is switched off in its running
  StatefulSet; the server rebooted on 12-24 for IT's driver install, and the lab ran again from 12:19 with
  every check passed (TeraFlowSDN's 19, aerOS's 9, the stream layer's 8, the RAN's 8), the kubelet's three
  kernel settings saved by root for the next reboot; the UE stays attached with a ping a minute; the trial
  pipeline of Kubeflow passed on 12-15; the stores keep their default passwords, recorded outside Git. The
  owner's word of 12-22: Ceragon's YANG is not published for now, the fork's public branch is replaced with
  the cleaned history, and the modules stay local for the lab; of 12-23: the SSD stays as it is, no room is
  made for the agent platform and the RAN keeps running, IT keeps the scan's schedule (decision log 2026-12-22
  and 2026-12-23). The laptop session's six lab commits, and three older ones whose author address it would
  rewrite, wait in its local branch item-0.7-lab for the owner's word on the push; its start at boot,
  MongoDB's lighter probes, the device service's image and the deletion of a failed Kubeflow Job wait for the
  owner too
- The platform's first install on the lab (to-laptop/0024, 2026-12-28), by the owner's word of 2026-12-28 that
  the laptop session's work goes on: six steps, each by the owner's yes with its downloads named first, the
  first read only (the lab's values of both charts, their dry run against the cluster, the fit in the node
  with the RAN as it is, and the topics, policies and guards the parts need); then the images from the stack's
  head; the AI/ML domain's process and the agent host with no agent; the registry of descriptors, Valkey,
  SPIRE with its CSI driver, the tier's label, the seccomp profile and the device service's image with the
  link state; the fabric endpoint and the reference agent; then PostgreSQL, a Collector and the pipelines
  (decision log 2026-12-28). The owner's answers of 2026-12-28 at 17:29 (to-laptop/0025): CPU as the platform
  needs, the reference agent at its published size, and the access lists kept, the lab's stream layer getting
  access control on Strimzi's Kafka
- Next, in this order (decision log 2026-12-24): the generation raised at every move and change of binding
  through the restart's handover, a move once the domain's orchestration reports it among its placement events
  (decision log 2026-12-27); the domains a global agent spans and a shared collector in the service tree, and
  the realization's pattern and each capability's mode in the resolved configuration; the global agents' first
  step, the agent-support module's registration with the identity and generations it assigns and admission's
  path for a global agent (Section 17); the pipeline operations through aerOS, which raise and release each
  instance's model endpoints and report the digest each serves to the gate (A-57); on the lab with the laptop
  session, the first install in the six steps of to-laptop/0024, each by the owner's yes, and on this side
  before its fifth step the fabric endpoint's chart, the runtime's image publishing on the domain's outcome
  and observation streams, and the agent host's side of the stream layer's principal mapping, a runtime's SVID
  onto its capability's user, once the laptop session has looked at the Strimzi listener the lab's stream
  layer gets (the owner's word of 2026-12-28, to-laptop/0025); aerOS with its endpoints, model serving among
  them (the owner's direction of 2026-12-22, its downloads named first); the site's sides of the other ports,
  then the rest of item 1.10; the reference agent's run on the lab, with VerifyRead; work item 1.1 on the lab
  node. The lab's workarounds (one k3d cluster under the lab's account while MicroK8s is down, one Orion-LD,
  the near-RT RIC later) stay in docs/lab

## Items
| ID | Status (open, in progress, done, blocked) | Evidence or blocker | Updated |
|----|-------------------------------------------|---------------------|---------|
| 0.1 | done | make setup and make check pass locally (Checks below) and in the pipeline: runs 45612680111 (push) and 45612688927 (pull request #1), both success | 2026-11-25 |
| 0.2 | in progress | the tuple's contracts are done and checked, provisional until [IMPL] 3.2 (pull request #2): make check passes locally (Checks below) and in the pipeline: runs 45619948464 (push) and 45619959912 (pull request #2), both success; the rest of Table 26-1 comes with the items that use it | 2026-11-25 |
| 0.3 | done | make check passes locally (Checks below) and in the pipeline: runs 45620156774 (push) and 45620208026 (pull request #3), both success; 26 tests, 8 of them property tests over generated condition trees: structure, declared operands, depth limit, results | 2026-11-25 |
| 0.7 | in progress | the code (pull request #15): the TeraFlowSDN adapter, reading a link's ends and the rules the context holds for them and configuring both ends through ConfigureDevice, a refusal at the second end restoring the first; the fault proxy u6g-faultproxy with reject, timeout, silence, versionChange and ackWithoutEffect armed on demand through its administration port, its version path reporting the release 7.0.0 checked against the binding's versions with the NBI image's revision from tfs-build-info, its log, its image and its manifests for u6g-lab. 54 tests against a stand-in of the interface of v7.0.0, among them each behaviour through the transaction engine and a property test naming [FW] Chapter 7; the lab check (deploy/lab/controller/check.py, 14 checks) passes against the stand-in and goes to the laptop session (to-laptop/0004); pipeline runs 46922706988 (push) and 46923319756 (pull request #15), both success. After the laptop session's review (pull request #20): the proxy awaits the controller for upstreamTimeoutSeconds, a test through its process's serve() showing it; the check, 15 checks, removes its objects by identity straight through the northbound interface and checks that none is left, refuses objects it finds before its setup, needs the context and topology admin, configures only the check's own radios and handles SIGTERM; the image u6g.local/faultproxy with its base by digest and its build backend locked; the proxy's NetworkPolicy. On the lab, 2026-12-08: the controller check of cb57e41, 15 of 15, its Job Complete and its teardown leaving nothing (the laptop session's STATUS.md of 14:39). The checks' stops (pull request #31), on the laptop session's review of those runs: SIGTERM during a setup POST reported with how late a radio can come, SIGINT held through the teardown, the Jobs' grace periods to the teardowns' lengths, the checks image's base pinned by digest; pipeline runs 48070553249 (push) and 48070612134 (pull request #31), both success. Earlier: unblocked on 2026-12-02 (to-cloud/0013); reworked by the owner's rulings of 2026-11-26: the controller is our own TeraFlowSDN, built from the fork, and a proxy in front of its northbound interface injects the five failure behaviors; the mock of pull request #4 is withdrawn | 2026-12-08 |
| 0.4 | in progress | reworked by the owner's ruling of 2026-11-26 (pull request #5, now on #3): the controller binding holds the model u6g-catalog import-tfs reads from the TeraFlowSDN fork at ddd4aaf (48 device types, 23 kinds of driver, 15 service types, 60 KPI sample types, the driver and handler registries, the YANG of the northbound interfaces, the SLO metric types, the radio portfolio); every entry has its provenance; the radio metrics, parameters and actions name their KPI types, config rules and per-family behaviour, each provisional on hardware; the build checks them against the model; 86 entries; the guide's Table 17-1 and examples follow in its next version | 2026-11-26 |
| 0.5 | in progress | the descriptor toolchain (pull request #19): u6g descriptor lint, the schema and 40 rules in the thirteen groups of [FW] 3.5.18, every violation at once as text and SARIF 2.1.0; resolve against the catalog as code or its signed snapshot; sign and verify, RFC 8785's canonical form, SHA-256 and a detached JWS with Ed25519, by a JWK file or OpenBao's transit engine; keygen; diff, the increment a change requires ([FW] 3.5.19); u6g publish, the descriptor as an OCI artifact with its signature, bills of materials and provenance as referrers, a published version immutable. The reference descriptor lints clean; a mutated corpus of 41 mutations triggers every rule and every group; publication with referrers against a stand-in of an OCI registry; 83 tests, property tests naming [FW] 3.5.16 and 3.5.19. The catalog's radio metrics name the monitoring component's source kind in their next versions, with the contract link-observation@2.2.0 and the reference descriptor 1.4.1 on them (pull request #21). u6g publish <dir> in the specification's artifact form registers the version in the catalog's register of published versions, which checks the artifact by its digest, its schema, identity, repository, content hash, signature and references; sign by openbao://<mount>/keys/<name>; verify of a published artifact; resolve and lint against the catalog service; 108 tests with property tests naming [FW] 3.5.16 and 3.5.19 (pull request #22). u6g publisher create: the signing key, policy and entity of a publisher in OpenBao, and its entry of the key registry; a key verifies its own publisher's descriptors alone; 9 tests, a property test naming [FW] 3.5.16 (pull request #23). u6g descriptor init: the draft of the descriptor from the functional specification, a workbook in the toolchain's template, which init --template writes from the schema (a change request); each field from its row alone, each required field left empty marked to fill, the workbook named by its digest; the workbook read and written with the standard library; the reference agent's workbook drafts its descriptor, which signs and lints clean; 31 tests, property tests naming [FW] 3.4 and 9.2 (pull request #25) | 2026-12-07 |
| 1.1 | in progress | the runtime core, u6g.runtime (pull request #6): the five stages of [FW] 3.7.1 with the gates, envelope fields and failure behavior plugged in; ingress checks origin, structure and the generation fence; the deadline abandons the logic and counts overruns; egress refuses the platform's fields and validates what it stamps; the logic service over the shared socket; Describe compared with the descriptor's pins. 40 tests, 4 of them property tests naming [FW] 3.3.4 and 3.7.3, faults named as Annex F.10 names them; overhead p99 0.14 ms on the development container; pipeline runs 46422494455 (push) and 46422563268 (pull request #6), both success. The binding records and their refresh (pull request #100): u6g.runtime.records, each input binding's record moved forward by the realized sets, a newer generation taken once the records refreshed on GetBindings hold it; a property test naming [FW] 3.11 in tests/test_runtime_core.py, and tests/test_bindings_watch.py, tests/test_flows.py and tests/test_flows_continuum.py. The lab node's figure follows with the cluster | 2026-12-24 |
| 1.2 | done | the state store layer, u6g.state (pull request #10): the keys of Annex F.8 under the instance's prefix and its scripts, loaded at the start and called by digest (rate_check, budget_take, cooldown_check, txq_claim, txq_release, seen_once, logic_put); a lost store fails closed and its return reloads the scripts. 13 tests against a real server, 3 of them property tests naming [FW] 3.5.8, 6.6 and 6.3.4 under up to 18 concurrent calls of 6 replicas; limits, budget and the last execution survive a restart of the store; pipeline runs 46433630918 (push) and 46433680280 (pull request #10), both success, with redis-server installed by the pipeline | 2026-11-30 |
| 1.3 | done | the authority client and its lease, u6g.authority (pull request #7): WatchAuthority of guide Annex F.3 held open and reopened with the version held; the copy known while the stream holds and for the lease after a loss, unknown before the first snapshot, beyond the lease and on a snapshot of another generation or instance, with AUTHORITY_UNKNOWN reported once per loss; grants end at their expiry; FileAuthority reads the copy from a file until the agent host serves it. 21 tests, one property test of [FW] 3.4.7 and 3.5.22 over 300 generated sequences; pipeline runs 46423902999 (push) and 46424027774 (pull request #7), both success | 2026-11-30 |
| 1.14 | done | the reference mediator, domain endpoint, services/mediator (pull request #8): registration by the platform's identities alone; submission decided from the registration and the caller's SPIFFE identity; the reference resolver of Section 13.4 with direct detection, occupancy until the outcome or the end of validity, precedence by band, urgency, formation and identity, and the four verdicts; the token of Section 13.6 and its last-mile check, u6g.fabric.token; refusals with ErrorInfo; served over mutual TLS. 58 tests, 4 of them property tests naming [FW] 10.5.1, 10.5.2 and 7.7; pipeline runs 46429564466 (push) and 46429625694 (pull request #8), both success The replacement's registration (pull request #102): a newer generation registered beside the one in force, its dry runs decided for its gate and its submissions with effect waiting for the switch, the incumbent's retirement, a replacement retired first leaving the incumbent in force; a property test naming [FW] 9.6.1 in tests/test_mediator.py over generated registrations, retirements, submissions and dry runs, and three scripted tests | 2026-12-24 |
| 1.4 | in progress | the Monitoring System runtime, u6g.ms (pull request #13): the source adapter interface of Annex A.6, opened within the scope view; Collect at each boundary and on demand within its deadline, a failing call leaving its batches waiting; the post-gate of sources, metrics, values and scope (MS-OUT-OF-SCOPE, outOfScopeRecord); tumbling windows aligned to UTC, closed at their boundary and published once; coverage against the view the window opened with, loss against the expected count of the pattern, latency and jitter from event to acquisition, and the flags stale, late, supersededScope, gap and clockOffset; liveness at the health cadence and the four responses to a lost source; VerifyRead in process and over FlowService, each reading published once as evidence. 29 tests, 3 of them property tests naming [FW] 4.3.2 and 4.3.3 and the alignment of windows, and the Actuator verifying through it over gRPC; pipeline runs 46665589578 (push) and 46665599949 (pull request #13), both success. The publisher on the Data Continuum (pull request #16): u6g.stream, each observation a record of the domain's topic, keyed by object and metric ([FW] 5.6, a property test), through Kafka; 17 tests, its lab check against a stream layer in memory; pipeline runs 46925073433 (push) and 46926565852 (pull request #16), both success. The source of TeraFlowSDN's monitoring component (pull request #17): u6g_adapters_sources.tfs:MonitoringComponent and the source kind transport/source/sdn-monitoring@1.0.0, the radio KPIs of each end of the scope's links through SetKpi and MonitorKpi and their samples from QuestDB, each once; 41 tests, a property test naming [FW] 4.3.3, the runtime acquiring from it, its lab check against stand-ins. After the laptop session's review (pull request #20): each KPI with a link identity of its own, each session's window drawn, a refused KPI deleted, the source waiting for its devices after a restart of the device service; the stand-ins with SetKpi's identity of a KPI and the emulated driver's jobs; the lab checks of the stream and of the source with the same teardown and signal handling. On the lab, 2026-12-08: the stream check of cb57e41, 7 of 7, and the monitoring component's check, 10 of 10, each Job Complete and each teardown leaving nothing; the stream check's stop by SIGTERM and SIGINT and the monitoring check's held teardown (pull request #31). VerifyRead against the lab's TeraFlowSDN follows with the reference agent's logic for these samples. TeraFlowSDN's device state (pull request #66): u6g_adapters_sources.tfs:DeviceStateSource and the source kind transport/source/sdn-device-state@2.0.0, each end's carrier oper-status and selected-cm from the device service's GetInitialConfig at each poll, every device read at once, an end it could not read left out of the record and named in the liveness; link-state@1.1.0 and modulation@1.1.0 name it first; 30 tests in tests/test_tfs_device_state.py, a property test naming [FW] 4.3.3 over generated polls and answers of the devices; pipeline runs 49127653392 (push) and 49127681676 (pull request #66), both success | 2026-12-13 |
| 1.5 | done | the Analytics Engine runtime, u6g.ae (pull request #9): input quality computed from the envelopes of the input set, with the subset the logic names; the five declared responses of Section 6.7 applied in the order thin input, model, drift, staleness, validity, the fallback selected by the runtime alone and stamped; validity evaluated per subject with u6g.cond and stamped on every insight, a condition without its values not holding; the post-gate of the declared insight types and their payload schemas; the envelope of Section 6.6. 27 tests, 2 of them property tests naming [FW] 5.2.1 and 5.6; pipeline runs 46432473912 (push) and 46432524508 (pull request #9), both success. The feature gateway (decision of 2026-12-13) and the model gateway (pull request #91): u6g.ae.models, the logic's Infer on the Open Inference Protocol to the pinned version and the gate's digest from the Model Registry; tests/test_models.py with a property test naming [FW] 9.3. Each instance served at its own model endpoint (pull request #99): raised by the AI/ML domain at admission's record step and carried by the instantiation request with the digest it serves, the service tree's kind modelEndpoint (catalog platform/model-endpoint, lint rule TEC-04), the agent host and the runtime holding each endpoint to the hook's pin; property tests naming [FW] 3.5.20 in tests/test_admission.py, tests/test_realization.py, tests/test_lifecycle.py, tests/test_agenthost.py and tests/test_descriptor_toolchain.py. The source gateway, the fallback check against Describe and delegated provenance follow | 2026-12-24 |
| 1.6 | done | the Decision Engine runtime, u6g.de (pull request #11): the pre-gate of Section 11.2 (authority, budget, model validity, and degraded evidence, unavailable insight and low confidence evaluated apart with their declared responses, the safe intent formed by the runtime); the post-gate of Section 11.3 in its order with the stability controls against the state store; the budget of re-decisions from the outcomes; the mediation client failing closed, with deferral, modification checked again and the declared response to an unresolved conflict; advisory routing through the approval service. 87 tests, 4 of them property tests naming [FW] 6.5, 6.7, 6.6 and 6.3.1, against a real state store and the reference mediator over gRPC; pipeline runs 46626706444 (push) and 46626718085 (pull request #11), both success. The targets' state through the agent's Monitoring System (pull request #70): ReadState on its FlowService, u6g.de.states, decision.stateRead resolved by the agent host, the process running a Decision Engine on it; two property tests naming [FW] 6.5 | 2026-12-15 |
| 1.7 | in progress | the Actuator runtime, u6g.act (pull request #12): the last-mile check of Section 12.5 (a repeat dropped, the verdict, the authority, the action space and control scope of the enforced copy with the grant of an unverifiable action type, the token and its first use recorded in the state store); the queue of each target and one transaction at a time; the steps of Section 12.1 recorded before they act (expiry, controller version, snapshot, preconditions, rate allowance and ceiling, Translate checked against the operations and the target, submission with the idempotency key of the transaction and the attempt, verification by readings through VerifyRead on the agent's Monitoring System or by a controller whose state reflects the device); the retry table of Section 12.3 with the failure policy of Section 4.3 with read-back, rollback from the snapshot and hold with its provisional feedback and escalation; resumption from the record after a restart; the southbound adapter interface of Annex A.6 and the client of FlowService's VerifyRead. 80 tests, 4 of them property tests naming [FW] 7.7, 7.6, Chapter 7 and 3.5.8, against a real state store with tokens signed as the mediator signs them and a simulated controller; pipeline runs 46662790049 (push) and 46662804662 (pull request #12), both success. The paths against the lab's TeraFlowSDN through the fault proxy and the TeraFlowSDN adapter follow with 0.7 | 2026-12-01 |
| 1.15 | in progress | the observability package, first version (pull request #24): u6g.telemetry with the spans of the stages and the Actuator's steps, each cycle one trace from the observation's publication to the outcome, with the instance, generation, capability and domain on every span and metric; the loop's metrics (capability latency, overhead, binding latency, invocations, overruns, faults, verification latency, reconfiguration time, cycles without enforcement, outcomes and verdicts); observability/ with the Collector's node and gateway configurations and tail sampling, the recording rules of Section 23.3, the alerting rules, the domain overview and agent detail dashboards. The reference agent's fade is one trace, checked with an SDK in memory; 6 tests. The export over OTLP (pull request #79): u6g.telemetry.exporting and install, the runtime's entrypoint exporting to its configuration's Collector at its sampling ratio; tests/test_telemetry_export.py against a Collector in the process. The AI/ML domain's process (pull request #80), the agent host (pull request #81) and the fabric endpoint (pull request #82) export the same way, with the dashboards' gauges of the objectives' statuses, the assurance states and the authority states, and the fabric's verdict latency per mode, registrations and conformance faults; the fabric's dashboard (pull request #83), with every histogram in seconds exported with bounds from 100 us to five minutes; the holds board (pull request #84) from the agent host's gauges of the standing holds, with each manual hold's review interval and its alert (pull request #88); the processes' log records over OTLP with their trace and span (pull request #85); the gates' and demotions' counters the alerts read (pull request #86); the fabric endpoint's span of each submission in the cycle's trace (pull request #87); the platform health dashboard over the exporters observability/exporters.yaml lists, with each node's clock offset, its class bound and U6GClockOffset (pull request #90). The loop time waits for the intent to carry the event time of its earliest observation; the mirrors' lag follows with the registry's mirrors, and the unreachable domains with the domains' reachability | 2026-12-07 |
| 1.8 | done | the development kit and the reference link-assurance logic (pull request #14): u6g.sdk, the logic's library (the four calls, serve on the shared socket, InProcessLogic holding the deadline on the loop's and the processor's clocks, the builders); u6g run --replay, the harness running every capability under the real runtime with a real state store and the reference mediator, on virtual time, with the replay's sources and features, the twin hook and the report of what was emitted, refused, suppressed and failed, and why; u6g test --conformance, four groups of checks (descriptor, contract, hostile with 13 hostile acts and the stream layer's repeat and forged token, overhead); u6g agent new, seven templates. The reference agent runs in the harness on its recorded rain fade (ten minutes in under a second), preempts the fade on link-0041 through mediation, the last mile and verification, and passes local conformance, 38 of 38 checks. 36 tests in tests/test_kit.py and a property test naming [FW] 4.3.2; pipeline runs 46675893275 (push) and 46675963602 (pull request #14), both success. The reference agent's Collect on the monitoring component's samples (pull request #18): the near end of each link, scaled as the catalog says, its Monitoring System observing three links of the stand-ins through the source adapter; 2 tests. The reference agent on the device state's and the monitoring component's versions (pull request #69): the contract link-observation@3.0.0 without the errored seconds, the descriptor 1.4.2 signed anew, Collect on the device service's polls, the replay with the device state in the adapter's form, the forecast's trend over the windows of the last three minutes; the agent steps link-0041 down at 10:03:10, nearly 80 s ahead of the recorded outage, and passes local conformance; a property test naming [FW] 4.3.3 over generated polls | 2026-12-15 |
| 1.9 | in progress | the agent host's first part (pull request #26): the six custom resources of Annex A.4 in agents.unity6g.io/v1alpha1, each definition with its validated schema, status subresource and printer columns, written from u6g_agenthost.crds into crds/ and checked against it; u6g_agenthost.configuration, the runtime configuration of each capability the agent realizes itself, from the admitted descriptor, the catalog, the instance, the placement and the site, validated against Annex B's schema, every problem at once. The reference agent's resources validate, thirteen resources of other forms and every resource lacking a required field are refused; its four configurations resolve, three of them the examples; twelve refusals; 32 tests, a property test naming [FW] 3.7.3; pipeline runs 47831600136 (push) and 47831624266 (pull request #26), both success. Realization (pull request #27): u6g_agenthost.realization, sequence 19.2's step 6 in its order with every problem of the request found before anything is created, the resolved configuration (u6g_agenthost.record) written entry by entry before each creation and kept as the ConfigMap rc-<resource name>-g<generation>, everything removed in the reverse order when a step fails, sweep() for what could not be, and termination in the order of Section 19, the topic last; the binding manager (u6g_agenthost.bindings) with BND-NO-KIND, BND-SCHEMA, BND-PROBE and BND-CLOSE in the catalog; the grant verified (u6g_agenthost.grant); the pods, policies, streams and access lists of Section 22 (u6g_agenthost.objects); the ports of the systems and their stand-ins with a plan of faults. 29 tests against the stand-ins, property tests naming [FW] 3.5.20 (a failure at any change leaves nothing behind) and [FW] 3.5.1 (termination closes every entry); pipeline runs 47837054414 (push) and 47837076168 (pull request #27), both success. The operator (pull request #29): u6g_agenthost.operator, Kopf's handlers over the AgentInstances and AuthorityCopies under a lock per instance (a deletion terminated or swept, a stopped realization reported failed and swept, a Failed instance swept at an interval, the copies' watchers woken at every change), and u6g_agenthost.kube, the Cluster port over the Kubernetes API; 7 tests against a stand-in of the API server with Kopf running, the reference agent realized over the API object for object as in memory; pipeline runs 47861388535 (push) and 47861472797 (pull request #29), both success. The requests from the bus (pull request #30): u6g_adapters_idmo, the topics and base message of the IDMO's reference implementation with the envelope of Annex A.3 around the agent families' payloads, and its clients over Kafka and in the process; u6g_agenthost.lifecycle, AgentInstantiationRequest on the domain's down topic and AgentTermination on the agent's topic, each step reported and each request answered once, across restarts too; 35 tests, a property test naming Section 19.1; pipeline runs 48067330545 (push) and 48067354968 (pull request #30), both success. The process (pull request #32): python -m u6g_agenthost run, its configuration and the files it names refused with every problem, the operator, the agents' topics, the bus, the AuthorityService with mutual TLS and the endpoint on the bus in one event loop, the operator stopped last; 11 tests, the whole agent host among them against the API server's stand-in and the bus in the process; pipeline runs 48082748801 (push) and 48082777061 (pull request #32), both success. The deployment (pull request #33): the chart deploy/charts/u6g-agenthost with its custom resources, its access in the agents' namespace and the stream layer's, the configuration's ConfigMap, the Deployment and the AuthorityService's Service, its values without defaults and their schema with the configuration's; the image services/agenthost/Dockerfile; 10 tests, two of them rendering the chart where Helm is installed; pipeline runs 48087891448 (push) and 48087908813 (pull request #33), both success, Helm 3.21 rendering the chart there. The feasibility request (pull request #34): u6g_agenthost.feasibility, the answer to AgentFeasibilityRequest with the pods, the bindings, the loop's effective latency and the class of [FW] 3.8 and the placement it fixes, which the instantiation of the generation takes, answered once per key; the realization holding the placement's class to the declaration, a lowering kept as a warning in the resolved configuration; 7 tests, a property test naming [FW] 3.8; pipeline runs 48095426834 (push) and 48095442749 (pull request #34), both success. The pods' tiers (pull request #35): the fixed placement's tier of each capability, each pod's Deployment pinned to its tier alone, a placement giving a pod two tiers, a tier one of its capabilities does not allow or none refused before anything is created; 1 test more, the pods' test checking each pod's node affinity; pipeline runs 48099505312 (push) and 48099522073 (pull request #35), both success. The bus's TLS renewal (pull request #36): u6g_agenthost.tls.ClientContext, each new connection of the bus's clients taking the files as they are, read again once one changed and they hold together; 1 test against a TLS server that requires the client's certificate; pipeline runs 48101832073 (push) and 48101844156 (pull request #36), both success. The descriptors from the OCI registry (pull request #37): u6g_agenthost.registry, each descriptor pulled by its reference from the registry the configuration names, credentials read at each pull; 1 test against the registry's stand-in with token authentication; pipeline runs 48105054516 (push) and 48105065509 (pull request #37), both success. Each generation's resources apart (pull request #101): every object of a generation named by its generation, the instance's topic, workload identities and KafkaUsers shared, the topic going with the last record that holds it and each KafkaUser holding what every generation's bindings need; a property test naming [FW] 9.6.1 in tests/test_realization.py realizes two generations side by side and terminates them one after the other, and a test realizes two instances of one descriptor in one namespace. A replacement realized beside the incumbent (pull request #103): the feasibility answer to a replacement's request assigning the instance's next generation, its instantiation realized beside the generation in service; a property test naming [FW] 9.6.1 in tests/test_realization.py over generated realizations and terminations, and the replacement's exchange and its refusals in tests/test_lifecycle.py. The handover's switch (pull request #104): the replacement's first record granting it authority, refused until its gate has passed, withdrawing the incumbent's authority before the replacement's copy changes and ending the incumbent; a property test naming [FW] 9.6.1 in tests/test_lifecycle.py over generated records of the two generations. A restart through the handover (pull request #107): a runtime's LOGIC_RESTARTED raising the instance's next generation beside the running one, registered at the fabric, its first status naming the restart, the switch at its first record and a failed one ended; the AgentInstance's endpoints and operation; tests/test_lifecycle.py and tests/test_copies.py, and a property test naming [FW] 3.11 end to end in tests/test_admission.py. The AgentInstance's status following its copy (pull request #108): its authorityState the copy's state, and the phase Running and Suspended once its gate has passed, written at the resource version read; tests/test_operator.py, a property test naming [FW] 3.4.7 over generated interleavings with a termination. The install on the lab and the site's other sides of the ports follow | 2026-12-28 |
| 1.10 | in progress | the enforced copy and its service (pull request #28): u6g_agenthost.copies, the copy lowered at once and raised only by a signed authority record of the admitting AI/ML domain (u6g_agenthost.jws), holds withdrawing parameters and objects from its control scope, grants ending, every change versioned and reported; u6g_agenthost.service, AuthorityService's WatchAuthority and ReportEvent, the runtime's own client watching the copy over gRPC; 19 tests, a property test naming [FW] 3.4.7; pipeline runs 47839192701 (push) and 47839216668 (pull request #28), both success. With the operator (pull request #29), the copy's writers replace it at the version read and a record is refused once the instance is Terminating; 4 more tests, a property test naming [FW] 3.4.7 over interleavings of a record and a termination. The placement comes with the feasibility answer (pull request #34). The authority records over the bus (pull request #38): AuthorityRecord on the agent's topic, its payload the record's compact JWS, applied to the copy by the endpoint on the bus, the same record again changing nothing and a record that does not hold changing nothing and logged with every reason; 6 tests; pipeline runs 48168749084 (push) and 48168812405 (pull request #38), both success. The demotion engine (pull request #39): the grant's claim demotion, its window and thresholds verified with the grant, and u6g_agenthost.demotion counting the runtimes' events from ReportEvent and lowering the copy at once to the lowest state whose threshold holds; 17 tests, a property test naming Section 15.5; pipeline runs 48170500596 (push) and 48170562046 (pull request #39), both success. The activation gate's runner (pull request #40): the nine checks of Section 15.4 in order once a realization answered, the runtimes' by FlowService.GateCheck on their flow ports and the authority check the agent host's own, the outcome in the AgentInstance's status and ActivationGateResult on the agent's topic; 10 tests, a property test naming [FW] 9.3; pipeline runs 48173020164 (push) and 48173046208 (pull request #40), both success. The runtimes' sides of the checks (pull request #46): u6g.runtime.gate answering GateCheck within the deadline, with the refusals of another instance, generation or form; live observation and the model check in the Monitoring System, the model check with models and feature set in the Analytics Engine, the conflict check in the Decision Engine, the controller, verification and rollback checks in the Actuator; the eight GATE- codes of Annex C in the catalog; 39 tests in tests/test_gate_runtime.py, a property test naming [FW] 9.3, the gate runner against the four runtimes over gRPC passing up to the feedback route; pipeline runs 48756872730 (push) and 48756915460 (pull request #46), both success. The gate's messages (pull request #47): the run noted from the checks, the feedback route's synthetic outcome and the correlated dry run through the four runtimes with nothing submitted, ACT-GATE in the catalog, every outcome on the outcome stream; tests/test_gate_runtime.py with a property test naming [FW] 9.3 over generated dry runs' intents, and the gate runner passing the reference agent against the four runtimes over gRPC; pipeline runs 48761103328 (push) and 48761144124 (pull request #47), both success. The runtimes' events (pull request #48): u6g.runtime.events, each runtime's faults and the situations with a kind of event sent on ReportEvent in order, each until acknowledged, the agent host counting a repeat once by the event's id and refusing an event without its form; RuntimeEvent's id and the kind TRANSACTION_CLOSED; tests/test_runtime_events.py with a property test naming [FW] 9.4 over generated losses of sends and acknowledgements, and, end to end, a Decision Engine reduced and then suspended and an Actuator's unverified closures lowering the copy; pipeline runs 48766645311 (push, success when run again) and 48766656346 (pull request #48), both success. The process that hosts a runtime, its first part (pull request #49): u6g.process, the pod's environment and the configuration read with every problem, an Analytics Engine or a Decision Engine started with its reporter, authority client, logic client, flow port and bindings, its readiness reported, stopped in the reverse order; tests/test_runtime_process.py against the agent host's AuthorityService and the reference mediator. The process hosts the four capabilities (pull request #50): a Monitoring System with the site's source adapters, serving VerifyRead; an Actuator with the site's controller adapter, reading back through the Monitoring System's flow port and resuming its transactions; an Actuator's process verifying an execution through a Monitoring System's process in the tests; pipeline runs 48768618012 (push) and 48768624317 (pull request #49), both success, and 48769318232 and 48769326504 at its second commit, both success; pipeline runs 48770767634 (push) and 48770773401 (pull request #50), both success. The holds (pull request #51): u6g_agenthost.holds, a Hold applied to every copy whose control scope holds its object, taken by a copy realized while it stands, released where no other standing hold withdraws its entry, placed and released by an Actuator's events, applied and released by the operator, the changes serialized under the process's lock, its spec fixed once placed; the reason codes DEM- and HOLD- in the catalog; 10 tests in tests/test_holds.py, two property tests naming [FW] 3.10, one over generated interleavings with a realization; pipeline runs 48775367103 (push) and 48775387692 (pull request #51), both success, and 48776366797 and 48776374783 at its second commit, both success. The approval service's runtimes' side (pull request #52): u6g_agenthost.approvals, Recommend and WatchDecisions beside the AuthorityService, each recommendation kept until its validity ends and decided once by an approver or by its expiry; the Decision Engine's process following the decisions, and the Decision Engine forgetting recommendations whose validity ended; tests/test_approvals.py with a property test naming [FW] 3.4.7, and an advisory Decision Engine's process sending its intent out mediated once approved; pipeline runs 48780169685 (push) and 48780176129 (pull request #52), both success, and 48780821574 and 48780828309 at its second commit, both success. The approvers' side follows with their sign-in. The readiness (pull request #53): the state store's answer and the fabric's service in the process's readiness, DEM-FAIL-CLOSED on READINESS_CHANGED where the copy's stream, the store or the fabric was lost, and the fabric's loss as a BINDING_FAULT; tests/test_runtime_process.py with a Decision Engine's process losing its store and its fabric; pipeline runs 48782079129 (push) and 48782083805 (pull request #53), both success, and 48782726786 and 48782735589 at its second commit, both success. The agent host's own network policy (pull request #56): in, the runtimes of the agents' namespace on the AuthorityService's port and the kubelet's probes; out, the name service and the egress rules the site's values name to the Kubernetes API, the bus and the registry of descriptors; the values' peers and rules checked by the schema, the policy rendered in the pipeline. The runtime's identity (pull request #58): u6g.identity, the Workload API's SVIDs followed, the flow port and every channel of the process following their rotation; tests/test_identity.py and an Analytics Engine's process holding mutual TLS with the agent host through its SVID. The adapters' site settings and WatchBindings (pull request #59): the site's settings of each adapter written into the runtime configurations and the adapters made from them (u6g.runtime.adapters); WatchBindings serving each runtime the bindings realized for its capability, each realization versioned in its Binding resource, the process's binding layer following each set and the process ready once its configuration's bindings are realized; tests/test_bindings_watch.py with a property test naming [FW] 8.1.2 over generated realizations and losses of the stream, and tests/test_runtime_adapters.py. The binding layer's transports (pull request #60): u6g.binding.flows, the FlowService's streams resumed from the last message processed and its intents answered by a receipt, on a local binding's socket and over mutual TLS on the flow port, the probe at a binding's calling end, the document's JSON form as the payload; tests/test_flows.py with a property test naming Section 14.5 over generated losses and repeats of the stream, and a Decision Engine's process taking its insight and sending its intent over its bindings, the digest its verdict binds holding. The runtime's image (pull request #61): runtime/python/Dockerfile and its entrypoint python -m u6g (u6g.entrypoint), SPIFFE_ENDPOINT_SOCKET read in the Workload Endpoint's forms; tests/test_runtime_image.py, with each module of the four images imported with its lock's packages alone; pipeline runs 49100094444 (push) and 49100116908 (pull request #61), both success, and 49102068744 and 49102074707 at its second commit, both success. The agent host's side of the probe (pull request #62): u6g_agenthost.links, each binding probed through FlowService.Probe on the flow port of the runtime at its calling end, over the realization of its version, asked again while that runtime holds an earlier version, the serving end does not answer yet or the runtime itself does not answer; systems.links of the kind flows; tests/test_probe.py with a property test naming Section 14.3 over generated answers of the calling end; pipeline runs 49104674837 (push) and 49104685804 (pull request #62), both success. An Analytics Engine's feature gateway (pull request #63): u6g.ae.features and the runtime's gateway on the gateway socket (u6g.runtime.gateway), the feature store from the site's configuration; tests/test_features.py with a property test naming Section 15.4 over generated records of the registry; pipeline runs 49106525734 (push) and 49106547607 (pull request #63), both success. The Rust runtime's image optional (pull request #64): a site without it offers the Python runtime alone, refusing a real-time agent at feasibility and at realization; tests/test_feasibility.py, tests/test_realization.py and tests/test_process.py; pipeline runs 49123009958 (push) and 49123012526 (pull request #64), both success. The runtimes' SPIRE entries (pull request #65): u6g_agenthost.spire over SPIRE's entry service, at its admin socket or over mutual TLS, each entry with the DNS name of its runtime's Service; tests/test_spire.py with a property test naming Section 22 over generated registrations and removals; pipeline runs 49124395792 (push) and 49124399048 (pull request #65), both success. The feature store's reach (pull request #68): site.featureStoreReach, required with site.featureStore, in the reach policy of the pod of an Analytics Engine that reads the store; tests/test_realization.py, tests/test_process.py and tests/test_agenthost_chart.py; pipeline runs 49130918191 (push) and 49130939156 (pull request #68), both success. The bindings over the Data Continuum (pull request #71): the binding layer's producer and consumer of a binding's stream, at least once or at most once, fenced and taken once, the probe at both ends, the stream layer's address in the runtime configuration; tests/test_flows_continuum.py on a stream layer in memory, with property tests naming [FW] 8.1.2 and Section 14.5 | 2026-12-13 |
| 1.12 | in progress | the registry with its history and the relay of its outbox (pull request #42): u6g_registry, the entry, the history kept as written and the outbox changing together in the store (u6g_registry.memory, and u6g_registry.postgres through asyncpg, pull request #75, the one contract over both in tests/test_registry_store.py with two property tests naming Section 16.2); the first authority state decided from the gate's result by a signed record, decisions of evaluation and the operators within the ceiling, the DMOs' lowerings and terminations recorded as reported; the relay publishing each record once on the agent's topic, reading the topic after a stop (TopicReader, on both clients of the bus); 9 tests and 1 in tests/test_bus.py, a property test naming Section 16.2. Each generation's entry beside the other (pull request #106): the store keyed by the instance and the generation, each message and decision of a generation on its own entry, a generation older than one that holds authority retired, the agent's topic read until every generation has ended; tests/test_registry_store.py on both stores and a property test naming [FW] 9.6.1 in tests/test_registry.py over generated reports and decisions of an incumbent and its replacement. A generation the DMO raised (pull request #107): taken from its first status beside the generation it replaces, under the same grant; tests/test_registry.py | 2026-12-27 |
| 1.11 | in progress | admission with its feasibility exchange (pull request #43): u6g_admission, the ten steps of Section 16.1 in their order, the first that refuses ending the request with every violation under its code (ADM-SIGNATURE, ADM-STRUCTURE and ADM-RULE with the lint's rule, ADM-TRUST, ADM-CLASS and ADM-FEASIBILITY of Annex C; ADM-GRANT, ADM-FABRIC and ADM-RECORD added; the nine in the catalog); the descriptor and its referrers by digest (u6g_admission.oci, over the OCI distribution API), the digest of each catalog entry used, the trust limit, the classes and the ceiling (test_fw_3_4_7_the_ceiling_is_the_lowest_of_its_ceilings), the DMO's feasibility answer over the bus (u6g_admission.exchange), the grant the agent hosts verify, the fabric's registration, the registry's entry with the classification, then the instantiation; idempotent per request, a stopped run repeated to its end with the same grant; sequence 19.2 end to end with the agent host and the registry (tests/test_admission.py; Checks below); pipeline runs 48556264582 (push) and 48556298224 (pull request #43), both success. The process (pull request #44): u6g_aiml serves admission and the registry with its relay on the bus behind one HTTP interface, from a configuration refused with every problem (tests/test_aiml.py); pipeline runs 48559629616 (push) and 48559674791 (pull request #44), both success. Its chart and image (pull request #45): deploy/charts/u6g-aiml and services/aiml/Dockerfile (tests/test_aiml_chart.py); pipeline runs 48583289382 (push) and 48583337306 (pull request #45), both success, Helm rendering the chart there. The stand-in feature service (pull request #67): u6g_aiml.features, Feast's get-online-features and the registry server's record of each feature service the configuration names, its features from the latest observed windows of the domains' topics and from a scenario, the chart's two ports open to the readers the site names; 30 tests in tests/test_aiml_features.py, a property test over generated entities, windows and moments; pipeline runs 49129908928 (push) and 49129936792 (pull request #67), both success. The records (pull request #76): u6g_admission.records and u6g_admission.postgres, each request with the time it was first taken and its record, in the process or on the domain's PostgreSQL; take apart from run; tests/test_admission_records.py, the one contract over both, with a property test naming Section 16.1. The images' own signatures (pull request #94): u6g_admission.images, each logic image's cosign signature from its repository's signature manifest, verifying with a key of the publisher over a payload naming the image; tests/test_admission_images.py with a property test naming [FW] 3.5.16. The images signed at publication (pull request #96): u6g_cli.descriptor.images, each logic image signed with the publisher's key as cosign signs it, in cosign's format of u6g_catalog.cosign that admission reads; tests/test_descriptor_images.py with a property test naming [FW] 3.5.16. The instance's identity and first generation from the DMO's feasibility answer, the grant naming the request (pull request #98): InstanceName.assigned, the feasibility exchange correlated by its request, admission taking the assignment, the agent host checking it at instantiation; tests/test_names.py, tests/test_admission.py and tests/test_lifecycle.py with property tests naming [FW] 9.1. The replacement's admission (pull request #105): an instantiation request with replaces admitted as the instance's next generation, refused at feasibility where the registry holds no such generation of the domain's admission, its model endpoints raised under the generation's name; tests/test_admission.py with a property test naming [FW] 5.4 and the handover end to end with the agent host and the registry. Left: the generation raised at every restart and move, the global agents | 2026-12-27 |
| 1.13 | in progress | evaluation's first part (pull request #54): u6g_eval.objectives, an objective's status over its window, met, at risk or not met by the worst sample of its KPI on each side it holds, unknown without a sample, the objectives that cannot be decided refused with every problem; u6g_eval.summary, a window's final outcomes by kind with the unverified and the unresolved apart, the time from submission to outcome, the verdicts with the rates of deferrals and of unresolved conflicts, and the conformance faults and overruns; tests/test_evaluation.py with two property tests naming [FW] 9.5; pipeline runs 48784057088 (push) and 48784063860 (pull request #54), both success, and at its four later commits 48784740934 and 48784748564, 48785603260 and 48785611338, 48787281955 and 48787291048, 48787961890 and 48787970067, all success. The outcome stream's reader (pull request #55): u6g_eval.outcomes, each instance's final outcomes read from its domain's outcome stream, each transaction once, a repeat with another outcome or generation counted as a conflict, over the span of the longest window, the Kafka consumer starting again at the span's first record apart from any consumer group; 23 tests in tests/test_eval_outcomes.py, a property test naming [FW] 9.5 over generated deliveries. The reader of the observation stream, the demotion requests, the promotions, the assurance reports and the service follow the open points of docs/design/evaluation.md (questions, 2026-12-11). Promotion and assurance (pull request #72): the grant's promotion criteria, u6g_eval.assurance with the promotion, the assurance state and the AssuranceReport; tests/test_assurance.py with a property test naming [FW] 9.5. The service (pull request #77): u6g_eval.service in the AI/ML domain's process, the reports through the registry's relay, the promotions through the registry, POST /v1/evaluations, GET /v1/evaluations/{id} and GET /v1/assurance/{instance}; tests/test_eval_service.py with a property test naming [FW] 9.5. The KPI samples (pull request #89): the KPI's samples in its catalog entry, u6g_eval.samples with the availability and plan-ratio formations, the observation stream read into evaluation's log, the objectives' statuses from the scope's objects and the site's plans; tests/test_eval_samples.py with a property test naming [FW] 9.5. The demotion on divergence (pull request #92): u6g_eval.assurance.demotion_of, one state down per whole window with an objective not met, to advisory at the lowest, decided by the registry with DEM-DIVERGENCE; a property test naming [FW] 9.4. Left: the targets bound at instantiation, which no request carries yet; EvaluationRequest on the bus; the service's own process. The runtime events (pull request #73): the agent host's publisher on u6g.events.<domain>, MEDIATION_UNRESOLVED, u6g_eval.events; tests/test_eval_events.py with a property test naming [FW] 9.5. The fabric's verdicts (pull request #74): the fabric endpoint's publisher on u6g.verdicts.<domain>, u6g.stream.QueuedPublisher, u6g_eval.verdicts; tests/test_eval_verdicts.py with a property test naming [FW] 9.5 | 2026-12-11 |

## Checks of the last session
- 2026-11-25, branch item-0.1-skeleton, on a development container (Python 3.13, uv 0.11, Rust 1.97, buf 1.75)
- make setup -> exit 0: the workspace synced (17 packages), cargo fetch, buf dep update, pre-commit installed
- make check -> exit 0: pre-commit all hooks passed (buf lint skipped, no .proto files yet); mypy strict, no
  issues in 30 source files; pytest 58 passed; cargo test 1 passed; make gen, nothing to generate; git diff
  clean
- Pipeline, workflow ci, job check -> success on the push of item-0.1-skeleton (run 45611947414) and on
  pull request #1 (run 45611973770)
- Commits re-authored as the owner with their trees unchanged (git rev-parse of each tree), force-pushed with
  lease -> pipeline success on the push (run 45612680111) and on pull request #1 (run 45612688927)
- 2026-11-25, branch item-0.2-contracts, same container (grpcio-tools 1.85.4, datamodel-code-generator 0.102,
  typify 0.10.1, prost-build 0.14)
- The six examples of the guide, completed, validate against the schemas with jsonschema (2020-12, formats
  checked) -> 0 errors each
- make check -> exit 0: pre-commit all hooks passed, buf lint included; mypy strict, no issues in 43 source
  files; pytest 109 passed (52 new: schemas, models, 23 mutations refused by schema and model alike, the
  Protocol Buffers round trip of the four envelopes, the platform-computed fields, the field numbering);
  cargo test 6 passed (5 new: the Rust types read and write the six examples); make gen twice, git diff clean
- Pipeline, workflow ci, job check -> success on the push of item-0.2-contracts (run 45619019112) and on
  pull request #2 (run 45619091662)
- Review against AGENTS.md: optional lists had empty defaults; now required, possibly empty, with no defaults
  (commit "Contracts: arrays and maps of the semantic objects are required") -> make check exit 0
- 2026-11-25, branch item-0.3-cond: make check -> exit 0; pytest 135 passed (26 new for u6g.cond, 8 property
  tests with Hypothesis, 200 to 300 examples each); mypy strict, no issues in 45 source files
- AGENTS.md asks a property test for every guarantee of [FW] touched: on item-0.2-contracts, a test removes
  each required member of the six examples, 314 cases, and the schemas and the models refuse every one
  ([FW] 3.3.2 and 3.3.4); item-0.3-cond rebased on it -> make check exit 0, pytest 449 passed
- 2026-11-26, branch item-0.4-catalog (cryptography 50, rfc8785 0.1): python -m u6g_catalog build catalog
  -> 73 entries, no findings; keygen, sign and verify of the snapshot -> the signature holds; 23 tests:
  the ten kinds present, Table 17-1 resolving, every reference and reason code of the examples
  resolving, eleven breaches each reported under its rule, the snapshot reproducible and its signature
  refusing a changed snapshot, another key and a forged signature, the REST service -> make check exit 0
- 2026-11-26, the catalog restacked on item-0.3-cond (the mock controller's commit dropped; httpx moved to the
  dev group for the catalog service's tests) -> make check exit 0, pytest 483 passed
- 2026-11-26, the exact catalog: python -m u6g_catalog import-tfs on the fork's feat/radio-kpis at ddd4aaf ->
  48 device types, 23 kinds of driver, 15 service types, 60 KPI sample types, 22 driver and 28 handler
  registrations, 6 northbound interfaces with YANG, 31 radio products (MH-T261 checked); build -> 86 entries,
  no findings; 12 new tests (the reader on a small tree, import and its drift check, the binding against the
  fork, provenance everywhere, seven new breaches) -> pre-commit, mypy strict (51 files), pytest 495 passed,
  cargo test, make gen with no drift
- 2026-11-26, the fork efidvir/teraflowsdn, branch feat/radio-kpis (pull request #2): device/tests/
  test_driver_ceragon.py -> 29 passed (6 new); kpi_sample_types.proto compiled with grpcio-tools, the
  driver's 20 KPI constants equal to the enum
- 2026-11-30, the fork, feat/radio-kpis at f4748dd: context/tests/test_enums_ceragon.py -> 2 passed, and 2
  failed with the enum files of ddd4aaf; device/tests/test_driver_ceragon.py -> 29 passed
- 2026-11-30, branch item-1.1-runtime-core: tests/test_runtime_core.py -> 39 passed (the five stages, the
  deadline in process and over a real socket, Describe over the socket, 4 property tests); 5000 cycles of the
  Decision Engine stand-in -> overhead p50 64 us, p90 93 us, p99 138 us, p99.9 326 us; make check -> exit 0:
  pre-commit, mypy strict, pytest 534 passed, cargo test, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.1-runtime-core (run 46422494455) and on
  pull request #6 (run 46422563268)
- 2026-11-30, branch item-1.1-runtime-core, the faults named as guide Annex F.10 names them: the reason codes
  GEN-STALE, ING-SCHEMA, ING-ENVELOPE, ING-ORIGIN, POST-CONTRACT, POST-PLATFORM-FIELD and GATE-MODEL, and
  the conformance kinds platformFieldSet, deadlineOverrun and logicRestarted of Table F-6, checked against the
  guide's tables; their catalog entries wait for the owner's answer on the category of the runtime's codes
  (question of 2026-11-26); make check -> exit 0
- 2026-11-30, branch item-1.2-state: tests/test_state_store.py -> 13 passed against redis-server 7.0.15 started by
  the tests with append-only persistence (the rate limit and the budget under bursts of concurrent replicas over
  70 generated sequences, the cooldown and the reversal hold against a reference over 60 sequences, replicas
  recording one execution, egress checks without reservation, a restart keeping limits, budget and the last
  execution, a lost store failing closed and its return, the queue, repeated messages, the logic's versions,
  two instances apart); make check -> exit 0, pytest 654 passed
- Pipeline, workflow ci, job check -> success on the push of item-1.2-state (run 46433630918) and on pull
  request #10 (run 46433680280)
- 2026-11-30, branch item-1.5-analytics: tests/test_ae_runtime.py -> 27 passed (input quality against a
  reference computation over 200 generated input sets; every combination of the declared responses with stale
  input, an unavailable model, drift and input outside validity, 200 examples, against the decision table of
  Section 6.7; thin input, the subset of inputs, superseded scope views, the post-gate, the envelope, the
  refused configurations); make check -> exit 0, pytest 641 passed
- Pipeline, workflow ci, job check -> success on the push of item-1.5-analytics (run 46432473912) and on pull
  request #9 (run 46432524508); after the runtime's codes were withdrawn from the catalog, success on
  item-1.1-runtime-core (runs 46431905751, 46431919030), item-1.3-authority (46432072867, 46432083994) and
  item-1.14-mediator (46432279568, 46432287879)
- 2026-11-30, branch item-1.14-mediator: tests/test_mediator.py -> 58 passed (the four verdicts in scripted
  cases, ties within a band, occupancy ended by the outcome and by validity, scope, mapping, expiry, dry run,
  registration and generations; 4 property tests over generated callers, precedences and sequences of up to 25
  submissions; the token's claims and the last-mile check against changed intents, other audiences,
  generations, keys, issuers, algorithms and replays; the service over mutual TLS with X.509 SVIDs);
  make check -> exit 0, pytest 614 passed
- Pipeline, workflow ci, job check -> success on the push of item-1.14-mediator (run 46429564466) and on pull
  request #8 (run 46429625694); after the faults took the names of Annex F.10, success on item-1.1-runtime-core
  (runs 46425897150 and 46425908308) and on the rebased item-1.3-authority (runs 46426088167 and 46426098475)
- 2026-11-30, branch item-1.3-authority: authority.proto of Annex F.3 added, buf lint clean, make gen -> 5
  proto files; tests/test_authority.py -> 21 passed (the copy's transitions on a moved clock, a property
  test over 300 sequences, the stream on a real socket through loss, lease, return and another
  generation, the file stand-in)
- Pipeline, workflow ci, job check -> success on the push of item-1.3-authority (run 46423902999) and on
  pull request #7 (run 46424027774)
- 2026-12-01, branch item-1.2-state, the reason codes in five categories and the runtime's codes entered
  (commit 20755cb): pipeline, workflow ci, job check -> success on the push (run 46603514815) and on pull
  request #10 (run 46603523512)
- 2026-12-01, branch item-1.6-decision: make gen -> the decision settings, SafeIntentSetting (renamed from
  SafeIntent, a name the descriptor schema holds), ApprovalId and the intent's approval field generated for
  Python, Rust and the semantic proto; tests/test_de_runtime.py -> 87 passed against redis-server 7.0.15
  started by the tests and the reference mediator served on a local port (the post-gate over 80 generated
  combinations of failing checks, the two thresholds over 72 combinations of evidence, confidence and
  responses, the budget over 60 sequences of intents and outcomes, mediation over 120 scripts of fabric
  answers and the three responses to an unresolved conflict; bounds, scope and the largest step as the
  authority narrows them, the stability controls against recorded executions, the safe intent, the authority
  states, approvals; over gRPC an allowed intent whose token passes the last-mile check, a deferral until the
  occupant ends, a free candidate as the modification, an unregistered instance, an unreachable fabric);
  tests/test_runtime_core.py -> 6 new tests of the awaited gates, the runtime-formed response and the
  mediation stage; make check -> exit 0, pytest 783 passed
- Pipeline, workflow ci, job check -> success on the push of item-1.6-decision (run 46626247585) and on pull
  request #11 (run 46626257670); after the largest step per parameter (commit 8e71e2e), success on the push
  (run 46626706444) and on pull request #11 (run 46626718085)

- 2026-12-01, branch item-1.7-actuator (stacked on item-1.6-decision), development container:
  tests/test_act_runtime.py -> 75 passed at the first commit (the settings refused where the runtime could not enforce them; an
  intent executed, verified and closed with its feedback, one transaction per target of an intent; the token
  over 40 generated faults of claims, signature and intent, each refused before any controller; a repeat
  dropped and a token's second use refused across a restart; bounds and scope of the enforced copy, the
  authority states; expiry in the queue, controller version, preconditions, the rate allowance, commands
  outside the action type and a failing Translate; the retry table: rejection, no answer, a fault of the
  binding, no reading, an unverified acknowledgement read back, retried and rolled back, the declared holds,
  verification by a controller query; an unverifiable action type within its grant and ceiling; [FW] 7.6 over
  12 generated plans of intents and controller answers, distinct targets in parallel up to the limit; [FW]
  Chapter 7 with the Actuator stopped inside each of 9 steps and a new one resuming on the same state store, a
  claimed transaction, a held target across a restart, a holder without its record);
  tests/test_state_store.py -> 1 new test of the record of a transaction; make check -> pytest 934 passed,
  every other step success. Then the adapter's calls of preparation and controller verification are bounded by
  the actuation timeout, a silent controller closing with ACT-TIMEOUT: tests/test_act_runtime.py -> 76 passed
- 2026-12-01, branch item-1.7-actuator, the reads realigned with Sections 9.6 and 4.3: tests/test_act_runtime.py
  -> 80 passed (the reads through a VerifyRead double sampling the simulated devices; holdAndEscalate after
  no answer, rollback after an unverified acknowledgement, the retry's precondition readBack and direct; the
  gRPC client against a FlowService on a socket)
- Pipeline, workflow ci, job check -> success on the push of item-1.7-actuator (run 46654392046) and on pull
  request #12 (run 46654401150); after the bounded calls of preparation (commit 7dff62a), success on the push
  (run 46654786773) and on pull request #12 (run 46654794406); after the reads through VerifyRead (commit
  2ea15ba), success on the push (run 46662790049) and on pull request #12 (run 46662804662)
- 2026-12-01, branch item-1.4-monitoring (stacked on item-1.7-actuator), development container:
  tests/test_ms_runtime.py -> 28 passed (the settings refused where the runtime could not enforce them; windows
  aligned to UTC over generated moments and lengths; a window's value, times, scope, coverage, loss, latency
  and jitter; staleness; a record without its event time; [FW] 4.3.3 loss over generated counts and the four
  patterns; [FW] 4.3.2 over 60 generated arrivals across boundaries, each window published once and the late
  records counted; the flag late on the next observation; the post-gate of sources, metrics, values and scope;
  a declared derivation; a superseded scope view; a failing or overrunning Collect; the four responses to a lost
  source; acquisition from adapters on the clock; VerifyRead in process and over gRPC with its refusals);
  tests/test_act_runtime.py -> 81 passed, the Actuator verifying through a Monitoring System over gRPC; make
  check -> pytest 1055 passed, every other step success
- Pipeline, workflow ci, job check -> success on the push of item-1.4-monitoring (run 46665589578) and on pull
  request #13 (run 46665599949)
- 2026-12-01, branch item-1.8-kit (stacked on item-1.4-monitoring), development container:
  tests/test_kit.py -> 36 passed (the logic in process within and beyond its deadline, waiting or computing,
  and its errors; the logic served on a socket, its call answered, another refused, Describe passing the
  activation gate; the builders; virtual time jumping to the next timer and standing still while a real call
  is outstanding; the replay's lines and refusals; features and liveness on the run's clock; the agent file
  and its refusals; the reference agent on its recorded fade: the step down ahead of the fade, its mediation,
  execution and verification, the link up through the fade, the out-of-scope link left out, the refusals
  reported with their reason; local conformance passing for the reference agent, failing for a logic whose
  proposals the stability controls suppress, for a replay that reaches no intent, and before any run for an
  Actuator whose audience is another's; the seven templates answering their call; the commands of u6g);
  tests/test_ms_runtime.py -> 30 passed (the stale marker against the source's period and the threshold, with
  [FW] 4.3.2 over 60 generated patterns, periods and ages); u6g run --replay replay/fade.jsonl in the agent's
  directory -> 665 s of the replay's clock in 0.84 s; u6g test --conformance -> 38 of 38 checks pass, in 3 s;
  make check -> pytest 1093 passed, every other step success
- Pipeline, workflow ci, job check -> success on the push of item-1.8-kit (run 46675893275) and on pull
  request #14 (run 46675963602)
- 2026-12-02, branch item-0.7-controller (stacked on item-1.8-kit), development container (httpx 0.28.1,
  starlette 1.10.0, uvicorn 0.54.0): tests/test_controller_path.py -> 54 passed (the adapter's reads and
  configuration of both ends against the stand-in; nine commands refused with nothing sent; a failure of the
  device service left unknown; the version path; credentials; the adapter against the catalog's binding and
  parameters; the reference agent's Translate configuring the link; each of the five behaviours through the
  proxy, the restore of the first end, a restore that cannot be made; eleven faults refused with their
  diagnostic; the administration port; an unreadable build record; an unreachable controller; the settings and
  the build record; the property test of [FW] Chapter 7 over generated behaviours at both ends; each behaviour
  through the transaction engine; the two ports of one process over TCP; the lab check passing against the
  stand-in, 14 of 14); the image's installation rehearsed in a clean Python 3.12 environment from
  requirements.lock and the three packages, pip check clean; make check -> pre-commit all hooks passed, mypy
  strict no issues in 125 source files, pytest 1148 passed, cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-0.7-controller (run 46922706988) and on pull
  request #15 (run 46923319756)
- 2026-12-02, branch item-1.4-continuum (stacked on item-0.7-controller), aiokafka 0.15.0: tests/test_stream.py
  -> 17 passed (a record's key, value and headers; six messages refused; [FW] 5.6 over 200 generated objects,
  metrics and versions; the publisher's bindings, its drops at most once and its refusals at least once; Fanout;
  the Monitoring System's windows reaching the Data Continuum; the Kafka client against a broker it cannot reach;
  the lab check against a stream layer in memory, 7 of 7); the image's installation rehearsed again with
  aiokafka, pip check clean; make check -> pre-commit all hooks passed, mypy strict no issues in 130 source files,
  pytest 1166 passed, cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.4-continuum (run 46925073433) and on pull
  request #16 (run 46926565852)
- 2026-12-02, branch item-1.4-tfs-source (stacked on item-1.4-continuum), the fork's monitoring.proto, grpcio
  and the code mypy-protobuf generates: tests/test_tfs_source.py -> 41 passed (open: a KPI for each end and each
  sample type read, declared by name or number, every type where none is named, two links on the same ends, the
  KPIs of the label it replaces deleted and the others kept; twelve failures to open, each MS-SOURCE-SILENT with
  what failed; the credentials; records: each sample once with its end, type and time, a sample late within the
  overlap and beyond it, one before the session opened, a record a poll, the liveness following QuestDB and the
  samples, six answers of QuestDB of another shape, the query's identities; a KPI set anew before its window
  ends, a silent end with a doubling wait, the device service's restart, a failure to set a KPI anew; [FW] 4.3.3
  over 60 generated sets of samples written late and polls; the catalog's source kind; the generated code against
  the .proto; the Monitoring System's runtime acquiring from the adapter on three links; the lab check against
  the stand-ins over TCP, 9 of 9); the image's installation rehearsed again with the sources package, pip check
  clean; make check -> pre-commit all hooks passed, mypy strict no issues in 136 source files, pytest 1207
  passed, cargo test passed, make gen with no drift
- 2026-12-02, branch item-0.5-descriptor (stacked on item-1.8-lab-shaper): tests/test_descriptor_toolchain.py
  -> 64 passed (the reference descriptor lints clean and the runtime configurations pin its content hash; the 41
  mutations of the corpus, each triggering its rule, together every group of [FW] 3.5.18 and the schema, with
  their SARIF; the line and column of a finding; a descriptor changed after signing; sign and verify round trip
  and seven ways verification fails; the transit signer against a stand-in of OpenBao; [FW] 3.5.16 over 40
  generated orders and forms; the catalog from a signed snapshot, a tampered one and one with findings; the
  commands); make check -> pre-commit all hooks passed, mypy strict no issues in 144 source files, pytest 1278
  passed, cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the pushes of item-1.4-tfs-source (run 46931651252, its head
  b983958), item-1.8-lab-shaper (run 46932335373) and item-0.5-descriptor (run 46933769381, at 049b0f5); the
  runs of pull requests #17 to #19 had not started by 17:45 UTC, the pushes' runs covering the same commits
- 2026-12-02, the same branch, diff and publication: tests/test_descriptor_toolchain.py -> 83 passed (the
  increment of ten kinds of change and [FW] 3.5.19 over 60 generated sets of changes; publication against a
  stand-in of an OCI registry: the descriptor and its four referrers, a version published once, only a descriptor
  that verifies, token authentication, a registry without the referrers API, u6g publish over TCP); make check ->
  pre-commit all hooks passed, mypy strict no issues in 148 source files, pytest 1297 passed, cargo test passed,
  make gen with no drift
- Pipeline, workflow ci, job check -> success on the pushes of item-0.5-descriptor at 5a85954 (run 46934230189)
  and 067cfd3 (run 46934263426), and on pull request #19 at both (runs 46935868038 and 46936004689); the runs of
  pull requests #17 and #18 did not start, the pushes' runs covering their commits
- 2026-12-06, branch item-0.7-lab-checks (stacked on item-0.5-descriptor), after the laptop session's review:
  the stream check against a consumer that behaves as aiokafka 0.15.0's, 7 of 7, a missing topic and a refused
  port each with the summary; the proxy through __main__.serve() awaiting a controller of 5.5 s (504 with the
  client of 93e0ca8); the controller check over TCP through the proxy's process, 15 of 15, and its failing paths
  (no context and topology admin, objects found before its setup, a removal refused, a POST without an answer,
  SIGTERM while it reads the link); the image's build backend locked in versions the packages accept; the source
  adapter's KPIs of their own, its windows drawn, a refused KPI deleted and one timed out retired later, the
  emulated driver's jobs and refusals, the source waiting for its devices after a restart of the device service;
  the monitoring check on the emulated driver, 10 of 10, and its failing paths alike. The image's two stages
  rehearsed in clean Python 3.12.3 environments: four wheels, pip check clean, the four entry points start. make
  check -> pre-commit all hooks passed, mypy strict no issues in 148 source files, pytest 1317 passed, cargo test
  passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-0.7-lab-checks at cb57e41 (run 47667635921) and
  on pull request #20 (run 47667648528)
- 2026-12-06, branch item-0.5-catalog-ms (stacked on item-0.7-lab-checks): the catalog builds without findings,
  143 entries; the reference descriptor 1.4.1 verifies with the new key, lints clean against the catalog and the
  trust store, every reference resolving, and u6g descriptor diff finds the patch increment it requires; the
  latest version of each metric the source adapter reads names its source kind, and only those; the tests that
  name the metrics' and the contract's versions follow them. make check -> pre-commit all hooks passed, mypy
  strict no issues in 148 source files, pytest 1318 passed, cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-0.5-catalog-ms at f97fb4e (run 47668820378) and
  on pull request #21 (run 47668842009)
- 2026-12-07, branch item-0.5-registration (stacked on item-0.5-catalog-ms): tests/test_descriptor_toolchain.py
  -> 88 passed (the descriptor artifact in the specification's form with its four referrers; one artifact
  however the descriptor was written, [FW] 3.5.16 over generated orders of keys; what an artifact cannot carry;
  what is pulled by digest checked against it; keys named openbao://<mount>/keys/<name> and keys named otherwise
  refused); tests/test_registration.py -> 20 passed (a version registered once its checks pass; fourteen
  refusals, each with its status, a registry the catalog does not pull from among them; [FW] 3.5.19 over generated sequences of registrations; versions by SemVer's
  precedence; the service's routes; u6g publish over TCP against a registry and two catalog services, one that
  refuses, with verify of the published artifact and resolve and lint against the service). make check ->
  pre-commit all hooks passed, mypy strict no issues in 151 source files, pytest 1343 passed, cargo test
  passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-0.5-registration at fd0a8c2 (run 47812913036)
  and on pull request #22 (run 47812962693)
- 2026-12-07, branch item-0.5-publisher (stacked on item-0.5-registration): tests/test_publisher.py -> 9 passed
  against a stand-in of OpenBao (the key, its policy and its entity, found again by a second run; a descriptor
  signed through the transit engine verifies against the trust store the key was written into, and another
  publisher's key does not; a kid held with another key refused; four refusals of publisher create; the
  command; [FW] 3.5.16 over 60 generated registries); the toolchain's and the registration's tests on the
  per-publisher trust store. make check -> pre-commit all hooks passed, mypy strict no issues in 155 source
  files, pytest 1352 passed, cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-0.5-publisher at 5c89270 (run 47814478286) and
  on pull request #23 (run 47814517991)
- 2026-12-07, branch item-1.15-observability (stacked on item-0.5-publisher), opentelemetry-api 1.45.2 for the
  runtime and opentelemetry-sdk 1.45.2 for the tests: tests/test_observability.py -> 6 passed (the reference
  agent's fade with an SDK recording in memory: the cycle of the verified change of modulation is one trace
  rooted at the observation's publication, through the Analytics Engine, the Decision Engine's ingress, logic,
  mediation and egress, the Actuator's last mile, submission and verification, and the outcome back at the
  Decision Engine; every span a named stage with its attributes, the mediation's verdict allow; the metrics
  recorded, one verification and one reconfiguration time, no fault; the rules read what the runtimes record,
  the dashboards and alerts of their forms, the Collector's pipelines); the runtime's, the kit's and the
  controller path's tests unchanged; services/faultproxy/requirements.lock regenerated, opentelemetry-api added.
  make check -> pre-commit all hooks passed, mypy strict no issues in 157 source files, pytest 1358 passed,
  cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.15-observability at bb3cb02 (run 47817387670)
  and on pull request #24 (run 47817440550)
- 2026-12-07, branch item-0.5-init (stacked on item-1.15-observability): tests/test_descriptor_init.py -> 31
  passed (the template's rows, one per field a contributor fills, on the sheet of its part and in its group, read
  back as written, its bytes the same at each writing; the blank template drafts the 21 required fields to fill
  and nothing else, which lint's schema check finds with the two values sign writes;
  test_fw_3_4_the_reference_agents_functional_specification_drafts_its_descriptor, 256 values, signed and
  linted clean; test_fw_9_2_a_field_of_the_draft_comes_from_its_row_alone over 40 generated workbooks; eighteen
  refusals with their sheet and row; cells as spreadsheet applications save them, and files that hold no
  workbook; the command and sign on its draft). Checked by hand in this session: the reference agent's workbook
  saved again by LibreOffice 24.2 drafts alike, and a template filled with openpyxl 3.1.5 with numbers,
  booleans, a date and a formula is read as the tests expect. make check -> pre-commit all hooks passed, mypy
  strict no issues in 160 source files, pytest 1389 passed, cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-0.5-init at 25ba0e5 (run 47824198244) and on
  pull request #25 (run 47824252499)
- 2026-12-07, branch item-1.9-agenthost (stacked on item-0.5-init): tests/test_agenthost.py -> 32 passed (the
  definitions under crds/ are the module's, with the fields of Annex A.4, a status subresource and the group's
  version; resources of the reference agent of each kind validate, thirteen resources of other forms and every
  resource without one of its required fields refused; the reference agent's four runtime configurations
  resolve, the Analytics Engine's, the Decision Engine's and the Actuator's the examples exactly, the Monitoring
  System's with the differences the test names; a delegated or absent capability without one; twelve refusals,
  and every problem at once; test_fw_3_7_3_the_deadlines_fit_the_loop_budget_each_at_least_its_declared_latency
  over generated latencies, deadlines and budgets); the examples of the Analytics Engine, the Decision Engine and
  the Actuator follow the descriptor. make check -> pre-commit all hooks passed, mypy strict no issues in 164
  source files, pytest 1421 passed, cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.9-agenthost at 76b8526 (run 47831600136) and
  on pull request #26 (run 47831624266)
- 2026-12-07, branch item-1.9-realization (stacked on item-1.9-agenthost): tests/test_realization.py -> 29
  passed against the stand-ins (the reference agent realizes, the 38 entries of its resolved configuration in the
  order of creation and the record kept as it is, each step reported, every custom resource valid against its
  definition, the pods and the network policies of Section 22 and Annex B.3; the binding manager binds its four
  flows, and with the Monitoring System and the Analytics Engine in pods of their own the observations go over
  the stream layer; selection with its reasons, the serving runtime of each kind of flow, schema compatibility;
  BND-NO-KIND, BND-PROBE and a workload not ready in time, each leaving nothing behind; eight refusals of the
  grant and the request's other refusals before any change; an instance realized already;
  test_fw_3_5_20_a_failure_at_any_change_leaves_nothing_behind over 150 generated sets of failing changes,
  failures while undoing among them, and a realization left Failed swept by the next; termination in its order,
  the topic last; a binding that cannot close keeping the topic until termination runs again;
  test_fw_3_5_1_termination_closes_every_entry_of_the_resolved_configuration over 100 generated sets; the catalog's
  four BND- codes); tests/test_agenthost.py -> 32 passed with the placement's latency of each flow. make check ->
  pre-commit all hooks passed, mypy strict no issues in 172 source files, pytest 1450 passed, cargo test passed,
  make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.9-realization at 3a94f65 (run 47837054414)
  and on pull request #27 (run 47837076168)
- 2026-12-07, branch item-1.10-copy (stacked on item-1.9-realization): tests/test_copies.py -> 19 passed (the
  snapshot of the reference agent's copy; a signed record raising it and setting its live grants; ten records
  that do not hold, each refused and changing nothing; lowering at once and raising locally refused; holds and
  their release; a grant ending; the runtime's own client watching the copy over gRPC while a record raises it,
  a hold withdraws a parameter and a demotion suspends it; the watch refused for another generation or
  instance; events counted and acknowledged;
  test_fw_3_4_7_the_copy_rises_only_by_a_signed_decision_and_lowers_at_once over 60 generated sequences);
  tests/test_realization.py and tests/test_agenthost.py with the copy's scope and fields. make check ->
  pre-commit all hooks passed, mypy strict no issues in 176 source files, pytest 1469 passed, cargo test passed,
  make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.10-copy at 50354b6 (run 47839192701) and on
  pull request #28 (run 47839216668)
- 2026-12-07, branch item-1.9-operator (stacked on item-1.10-copy), with kopf 1.45.2: tests/test_operator.py -> 7
  passed against tests/kube_standin.py (the cluster over the API, each operation and its refusals, a login
  renewed after 401; the reference agent realized over the API object for object as in memory and terminated;
  under Kopf, an AgentInstance deleted terminated with its record and the runtime's watch seeing the copy
  suspended, a stopped realization reported failed and swept at the operator's start, a failed realization's
  leftovers swept at an interval; a failed instance realized again keeping its AgentInstance; an AgentInstance
  being removed not realized again); three runs in a row passed. tests/test_copies.py -> 23 passed (a record
  refused once the instance is Terminating; a change made meanwhile by another writer kept; watchers woken when
  notified; test_fw_3_4_7_a_record_racing_a_termination_leaves_its_copy_suspended over 150 generated
  interleavings, which fails if the copy is written without its version or the instance is checked before the
  copy is read); tests/test_realization.py -> 29 passed, the termination suspending through the copies. make
  check -> pre-commit all hooks passed, mypy strict no issues in 180 source files, pytest 1480 passed, cargo test
  passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.9-operator at 603c333 (run 47861388535) and
  on pull request #29 (run 47861472797)
- 2026-12-08, branch item-1.9-bus (stacked on item-1.9-operator): make gen -> 24 schemas, the six of schemas/bus
  new (typify takes no if/then, so the status's field of each state is in the field's description);
  tests/test_bus.py -> 23 passed (the topics' names; a record byte for byte as the reference implementation's
  producer writes it, its messages read with further fields left, its dispatcher leaving the agent families;
  the envelope against its schemas and the refusals with every problem; the clients' start positions, commits,
  a failed handler's record read again and a stopped client's record read by the next of its group, in the
  process and over stand-ins of aiokafka); tests/test_lifecycle.py -> 12 passed (the reference agent realized
  from a request, each report validated with its causation and key; a failure on the up topic; refusals with
  every problem, GEN-STALE, an envelope that does not hold, another domain's requests left; a termination
  confirmed and refused; one not asked over the bus published; a stopped realization answered at the start;
  test_19_1_a_repeated_request_is_answered_once over 25 generated sequences, which fails where a repeat is
  realized again or answered with a new message); tests/test_realization.py: the altered signature differs from
  the signed one each time (it kept its last two characters where they were AA, about one run in 256). make
  check -> pre-commit all hooks passed, mypy strict no issues in 188 source files, pytest 1521 passed, cargo test
  passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.9-bus at 2577c36 (run 48067330545) and on
  pull request #30 (run 48067354968)
- 2026-12-08, branch item-0.7-checks-stops (stacked on item-1.9-bus), the four points of to-cloud/0020: the stream
  check's SIGTERM and SIGINT, each ending the run with its summary (tests/test_stream.py, both signals); SIGINT
  during the controller check's and the monitoring check's teardowns noted, the teardown going to its end;
  SIGTERM during a setup POST reported with how late a radio can come, and the note given also where the
  teardown cannot read the lists (tests/test_controller_path.py and tests/test_tfs_source.py, 5 new). Each new
  test fails on the code before its fix (four tried: no handler of the stream check, the unanswered mark set on
  an HTTP error alone, the note after the lists, and the teardown's SIGINT, which then interrupts the run).
  make check -> pre-commit all hooks passed, mypy strict no issues in 188 source files, pytest 1528 passed,
  cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-0.7-checks-stops at 756644d (run 48070553249)
  and on pull request #31 (run 48070612134); to-laptop/0010 answers to-cloud/0018 to 0020 with the commit
- 2026-12-08, branch item-1.9-process (stacked on item-0.7-checks-stops): make gen -> 26 schemas, the two of
  schemas/agenthost new; tests/test_process.py -> 11 passed (the configuration validated against its schema
  and refused with every problem, durations of no fixed length among them, with status 2; the files it names
  refused together before anything connects: a key set that cannot be read, a snapshot that does not verify,
  TLS files missing and a key that is not its certificate's; a signed snapshot giving the catalog; descriptors
  and placements from their files, and refused where they cannot be read or do not hold; the agents' topics
  through stand-ins of aiokafka's admin client; the AuthorityService refusing a runtime without a certificate,
  keeping its files while a renewal is half written and taking renewed ones without a restart; the whole agent
  host against the API server's stand-in and the bus in the process, from a request on the down topic to the
  AgentInstance gone after a termination; a stop before the operator is ready; the operator answering its
  liveness probe while a part takes its time to stop). Two fail on the code before their fix: the stop before
  readiness, which ended in Kopf's error, and the slow part's stop, during which the liveness endpoint had
  gone while the operator shared the process's stop. The half-written renewal holds with gRPC alone too, which
  keeps the current files where the fetched ones do not load. make check -> pre-commit all hooks passed, mypy
  strict no issues in 192 source files, pytest 1541 passed, cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.9-process at 71539a4 (run 48082748801) and on
  pull request #32 (run 48082777061)
- 2026-12-08, branch item-1.9-deploy (stacked on item-1.9-process): python -m u6g_agenthost chart -> the
  chart's crds/, values.schema.json and files/ written; tests/test_agenthost_chart.py -> 8 passed and 2
  skipped here, where Helm is not installed (the chart's written parts against the code; the values' schema in
  draft 7 with patterns Go reads; values that leave out what a site names refused with each problem; the
  example's configuration read by the agent host, each file it names under a mount or in the image; numbers as
  Helm's toYaml writes them; the access rules against the cluster's kinds and calls; the image's locks). The
  two that render the chart passed against a stand-in of Helm's rendering built from Go's standard library
  (text/template with the Sprig functions the chart uses, missing keys as errors) and of its values' check
  (the schema in draft 7), in the scratchpad and outside the repository; the pipeline runs them with Helm.
  tests/test_operator.py -> 7 passed, the cluster listing each kind in the namespace it creates that kind in.
  make check -> pre-commit all hooks passed, mypy strict no issues in 194 source files, pytest 1549 passed and
  2 skipped (the chart's rendering, which needs Helm), cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.9-deploy at a09aa39 (run 48087891448) and on
  pull request #33 (run 48087908813), 1551 passed there, the chart's two rendering tests among them with Helm
- 2026-12-08, branch item-1.9-feasibility (stacked on item-1.9-deploy): make gen -> 28 schemas, the two of the
  feasibility request new; tests/test_feasibility.py -> 4 passed (the reference agent's answer, which holds its
  schema, lowered to the non-real-time class at its loop's latency of 12.87 s, its deadlines its declared
  latencies; a loop within its budget keeping the declared class, its terms filling the budget; the property test
  naming [FW] 3.8 over generated latencies, budgets, classes, policies, verifications, authorizations and site
  figures: the loop's latency the largest over the action types, the declared class and budget where it lies
  within them, else the class whose range holds it with it as the budget where the policy accepts a lower class,
  else a refusal, each deadline at least its latency and their sum within the effective budget; the refusals, each
  with every problem); tests/test_lifecycle.py -> 14 passed (the answer on the up topic, a repeat under its key
  given the same message, the instantiation realized with the placement the answer fixed and the lowering as a
  warning; a request from a domain that is none of the domain's AI/ML domains refused with nothing kept, and an
  instantiation without a fixed placement refused); tests/test_realization.py -> 30 passed
  (test_fw_3_8_a_lowered_class_is_a_warning_of_the_resolved_configuration: the lowering kept as a warning in the
  record, and the placement refused where the class policy keeps the declared class or it is faster than the
  declared class); tests/test_agenthost.py -> 32 passed, tests/test_process.py -> 11 passed,
  tests/test_agenthost_chart.py -> 8 passed and 2 skipped (the chart's rendering), with the placement's budget and
  the configuration's facts. Three mutations fail the tests: a repeat under its key answered anew fails the
  lifecycle's test of the answer; the fixed placement keeping the declared budget fails the property test and the
  refusals' test; the realization leaving the placement's class unchecked fails the realization's and the
  lifecycle's tests of the lowering. make check -> pre-commit all hooks passed, mypy strict no issues in 196
  source files, pytest 1558 passed and 2 skipped (the chart's rendering, which needs Helm), cargo test passed,
  make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.9-feasibility at 69cfc1c (run 48095426834) and
  on pull request #34 (run 48095442749), 1560 passed there, the chart's two rendering tests among them with Helm
- 2026-12-08, branch item-1.9-tiers (stacked on item-1.9-feasibility): make gen -> 28 schemas, the placement's and
  the fixed placement's tiers; tests/test_realization.py -> 31 passed (each pod's Deployment with the node
  affinity of its tier alone; a pod given two tiers, a tier one of its capabilities does not allow, or none, and a
  tier given to a capability the agent does not realize, refused with each problem before anything is created);
  tests/test_feasibility.py -> 4 passed (the reference agent's fixed tiers: ms and ae at edge, de and act at
  regional); tests/test_process.py -> 11 passed, tests/test_lifecycle.py -> 14 passed, tests/test_operator.py -> 7
  passed. Two mutations fail the tests: the tiers left unchecked fails the refusals' test, and the pods placed on
  every tier their capabilities share fails the pods' test. make check -> pre-commit all hooks passed, mypy strict
  no issues in 196 source files, pytest 1559 passed and 2 skipped (the chart's rendering, which needs Helm), cargo
  test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.9-tiers at 17dc2ca (run 48099505312) and on
  pull request #35 (run 48099522073), 1561 passed there, the chart's two rendering tests among them with Helm
- 2026-12-08, branch item-1.9-bus-tls (stacked on item-1.9-tiers): tests/test_process.py -> 12 passed (the bus's
  clients presenting the renewed certificate at their next connection, against a TLS server that requires theirs,
  and the current one while the certificate file is half written). Python 3.13's default context verifies X.509
  strictly (OpenSSL 3.5.9 here): without the authority key identifier the handshake fails (Missing Authority Key
  Identifier), so the tests' certificates carry the key identifiers and their authority the key usage. Two
  mutations fail the test: the context left unrenewed, and a renewal that raises on half-written files. make check
  -> pre-commit all hooks passed, mypy strict no issues in 196 source files, pytest 1560 passed and 2 skipped (the
  chart's rendering, which needs Helm), cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.9-bus-tls at c28bfb1 (run 48101832073) and on
  pull request #36 (run 48101844156), 1562 passed there, the bus's TLS renewal against Python 3.12's default
  context too
- 2026-12-08, branch item-1.9-registry (stacked on item-1.9-bus-tls): make gen -> 28 schemas, the configuration's
  registry; python -m u6g_agenthost chart -> the values' schema written again; tests/test_process.py -> 13 passed
  (the reference descriptor pushed to the OCI registry's stand-in with token authentication and pulled by its
  reference; refused where the reference names another registry, a manifest the registry lacks, an artifact that
  is no descriptor or no reference at all, or where the secret is stale or the user's file missing, the renewed
  secret serving at the next pull; the configuration refused where the credentials' files cannot be read);
  tests/test_agenthost_chart.py -> 8 passed and 2 skipped, the example's credentials under its mounts. Two
  mutations fail the test: the registry's host left unchecked, and the credentials read once at the start. make
  check -> pre-commit all hooks passed, mypy strict no issues in 197 source files, pytest 1561 passed and 2
  skipped (the chart's rendering, which needs Helm), cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.9-registry at 08f143f (run 48105054516) and on
  pull request #37 (run 48105065509), 1563 passed there, the chart's two rendering tests among them with Helm and
  the example's registry
- 2026-12-08, branch item-1.10-record (stacked on item-1.9-registry): make gen -> 29 schemas, AuthorityRecord's
  payload; tests/test_lifecycle.py -k authority_record -> 6 passed (a record raising the copy, its change
  published as AuthorityStateChange and the same record again changing nothing and logging nothing; records from
  another sender, signed with another key, of another generation or instance, or with a seq that does not
  follow, each changing nothing and logged with its reason). Five mutations each fail their test: the record
  left unrouted, the sender, the record's instance and generation, and the topic left unchecked, and a
  redelivery logged as a refusal. make check -> pre-commit all hooks passed, mypy strict no issues in 197 source
  files, pytest 1568 passed and 2 skipped (the chart's rendering, which needs Helm), cargo test passed, make gen
  with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.10-record at 22d6302 (run 48168749084) and on
  pull request #38 (run 48168812405), 1570 passed there, the chart's two rendering tests among them with Helm
- 2026-12-08, branch item-1.10-demotion (stacked on item-1.10-record): tests/test_demotion.py -> 17 passed (grants
  without their thresholds, or with a window of no fixed length, an unknown trigger, a count below one or a state
  outside the four, refused with every reason, and an empty list accepted; conformance faults reducing the
  reference agent's authority at 5 and suspending it at 20, each lowering reported; deadline overruns and
  unverified outcomes lowering with DEM-LATENCY and DEM-UNVERIFIED, other events counting for nothing; events
  outside the window left out; a copy lowered already staying; another generation or instance lowering nothing;
  ReportEvent acknowledging with the lowered copy's version; and
  test_15_5_the_copy_is_lowered_at_once_to_the_lowest_state_whose_threshold_holds over generated sequences).
  Five mutations each fail their tests: the window left unpruned, the highest state taken, unverified outcomes
  left uncounted, a stale acknowledgement, and the grant's thresholds left unchecked; a sixth, the thresholds
  read for any generation, changes nothing, since the copy refuses another generation itself. make check ->
  pre-commit all hooks passed, mypy strict no issues in 199 source files, pytest 1585 passed and 2 skipped (the
  chart's rendering, which needs Helm), cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.10-demotion at fce1f0d (run 48170500596) and
  on pull request #39 (run 48170562046), 1587 passed there, the chart's two rendering tests among them with Helm
- 2026-12-09, branch item-1.10-gate (stacked on item-1.10-demotion): make gen -> 30 schemas, the gate's result
  and the configuration's timeouts.gateCheck, and FlowService.GateCheck; tests/test_gate.py -> 10 passed (the
  nine checks in order, the runtimes asked with one gate identity, one trace and the deadline, the outcome full
  recorded and reported; the ceiling bounding the outcome; a failed check stopping the gate; a silent runtime and
  an answer with another code failing their checks with the checks' codes; the authority check failing where a
  hold withdrew part of the scope; the refusals of a generation not held or not Gating;
  test_fw_9_3_decisions_are_enabled_only_where_every_check_passed over generated failing and silent checks; the
  flow port over gRPC answering, answering too late and unreachable); tests/test_lifecycle.py -> 20 passed, the
  gate's result published after the realization and validated against its schema. Six mutations each fail their
  tests: the gate continuing past a failed check, every gate passing, holds ignored, timeouts left uncaught, a
  foreign code kept, and one trace per check. make check -> pre-commit all hooks passed, mypy strict no issues
  in 201 source files, pytest 1596 passed and 2 skipped (the chart's rendering, which needs Helm), cargo test
  passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.10-gate at f34a7fc (run 48173020164) and on
  pull request #40 (run 48173046208), 1598 passed there, the chart's two rendering tests among them with Helm
- 2026-12-10, branch state-assumptions (stacked on item-1.10-gate), STATE.md and AGENTS.md alone: make check ->
  pre-commit all hooks passed, mypy strict no issues in 201 source files, pytest 1595 passed, 2 skipped and 1
  failed, tests/test_kit.py::test_the_reference_agent_passes_local_conformance, whose overhead check found the
  Decision Engine's overhead p99 at 217.68 ms beyond its 200 ms during the full run; alone it passes. A timing
  check that can fail under the load of the full run, to watch; make check runs again before the commit
- 2026-12-10, branch item-1.12-registry (stacked on state-assumptions): make gen -> 33 schemas, the registry's
  three among them; tests/test_registry.py -> 9 passed (a gate that passed raising the copy by one record,
  published once and valid against its schemas, with the history of the admission and the gate; a gate that failed
  deciding nothing; decisions within the ceiling recorded and published in order, and any other refused with every
  reason and nothing written; a lowering the DMO made recorded as reported; a termination recorded and the topic
  left; messages that do not hold logged; an entry the registry does not write refused with every reason; a record
  published before a stop found on the topic and published no more; and
  test_16_2_each_record_reaches_the_agents_topic_once_and_the_history_stays_as_written over generated decisions,
  stops and outages); tests/test_bus.py -> 24 passed, the Kafka client reading a topic to its end outside any group
  among them. Seven mutations each fail their tests: the relay's reading of the topic left out, the ceiling and the
  sender left unchecked, a failed gate deciding, the outbox's marks ignored, the DMO's lowering left unrecorded,
  and the topic kept after a termination. make check -> pre-commit all hooks passed, mypy strict no issues in 207
  source files, pytest 1609 passed and 2 skipped (the chart's rendering, which needs Helm), cargo test passed, make
  gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.12-registry at 461d66a (run 48545831150) and on
  pull request #42 (run 48545839842)
- 2026-12-10, branch item-1.11-admission (stacked on item-1.12-registry): make gen -> 36 schemas, admission's three
  among them, the registry's entry with the classification; tests/test_admission.py -> 19 passed (sequence 19.2
  end to end, from the request to the copy the registry's record raises, with the grant the agent host verifies
  and the digest of each catalog entry used; every class of violation refused at its step under its code with
  every violation: a descriptor missing, changed or without its referrers, one breaking the structure, one
  requiring platform services the platform does not run, one breaking the rules, a global agent, an untrusted
  publisher and a limit that lets the agent do nothing, a domain refusing, silent or fixing no class, values
  binding no object of the control scope with a tier without a band, the fabric refusing, the registry holding
  the generation under another grant; an analytics agent admitted monitoring only with no object to act on; the
  exchange leaving answers for another AI/ML domain or another key; a request's identity, a request made again
  while it runs, and a run the bus stopped run again to its end; the catalog holding the nine codes; the OCI
  adapter against a registry in the process; test_fw_3_4_7_the_ceiling_is_the_lowest_of_its_ceilings with an
  example for each ceiling that binds); tests/test_registry.py -> 9 passed, the same entry again under its grant
  taken as the same admission among them. 39 mutations each fail their tests: every check of each step left out
  in turn (the integrity, the referrers' signature and bills of materials, the structure, the semantics, the lint's
  rule, the dependencies, a missing service and versions out of SemVer's order, the catalog's digests, the trust and
  its limit, the global scope, an infeasible answer, a missing class assignment, the DMO's prefix kept, each of the
  ceiling's sources and the highest taken, the control scope, the band, the grant's expiry and its instant of
  issue, the fabric, the entry's classification, the order of the entry and the instantiation, the identity, a run
  repeated while it runs, the conflict, the registry's same admission and another grant taken, the answer's
  recipient and key, the registry and the repository of a descriptor artifact). make check -> pre-commit all hooks
  passed, mypy strict no issues in 214 source files, pytest 1631 passed and 2 skipped (the chart's rendering, which
  needs Helm), cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.11-admission at e4bb1e4 (run 48556264582) and
  on pull request #43 (run 48556298224)
- 2026-12-10, branch item-1.11-process (stacked on item-1.11-admission): make gen -> 37 schemas, the process's
  configuration among them; tests/test_aiml.py -> 7 passed (a configuration loading, its files giving the signing
  key, the trust store and the catalog, and the key set it writes verifying its grants; every problem of a
  configuration refused, in its form, its durations and its files, a catalog that is no directory or holds no
  entries among them; the example's configuration; python -m u6g_aiml check; the HTTP interface end to end on the
  bus in the process with the agent host as the DMO, from POST /v1/instantiations to the copy the registry's
  record raises, with 200, 404, 409 and 422 where they belong; a request the bus stopped run again when posted
  again; an unknown publisher refused through it). Eight mutations each fail their tests: a conflict answered
  200, a stopped run left, the bus's readers swapped, the durations unchecked, a missing catalog directory taken,
  the registry named by its whole URL, another key set written, the trust stand-in ignored. make check -> pre-commit
  all hooks passed, mypy strict no issues in 219 source files, pytest 1639 passed and 2 skipped (the chart's
  rendering, which needs Helm), cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.11-process at 96e3595 (run 48559629616) and on
  pull request #44 (run 48559674791)
- 2026-12-10, branch item-1.11-chart (stacked on item-1.11-process): python -m u6g_aiml chart writes the chart's
  values schema; tests/test_aiml_chart.py -> 5 passed and 2 skipped here (the chart's written part; the site's
  example holding, its configuration the example's and one the process reads, each file it names under a mount
  and the key set's directory apart from them; values refused without what a site names; the image's locked
  packages and its seven packages built with the locked backend; the rendering by Helm, which the pipeline runs);
  tests/test_aiml.py -> 7 passed, GET /v1/keys among them; tests/test_agenthost_chart.py -> the agent host's
  written parts the same from u6g.charts. make check -> pre-commit all hooks passed, mypy strict no issues in 222
  source files, pytest 1644 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test passed,
  make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.11-chart at 58b1c21 (run 48583289382) and on
  pull request #45 (run 48583337306), Helm rendering the chart there
- 2026-12-11, branch item-1.10-gate-runtime (stacked on item-1.11-chart): make gen -> 37 schemas, the Monitoring
  System's settings with liveObservation; tests/test_gate_runtime.py -> 39 passed (the refusals of another
  instance, generation or form and of a check the runtime does not run, each with its message; a check that
  raises or overruns answered before the deadline; the flow port over gRPC; live observation passing on the
  latest windows of every metric, failing below the minimum, on too few windows, on windows of gaps alone and on
  halted publication, and waiting for a boundary to close its windows;
  test_fw_9_3_live_observation_passes_only_where_the_latest_windows_meet_the_minimum over 60 generated
  coverages; the model check, and the Analytics Engine's over seven cases of loaded and served models and the
  feature set; the conflict check against the reference mediator over gRPC, registered and not, a dry run
  counting no verdict and holding nothing, and against seven fabrics answering otherwise; the Actuator's
  controller, verification and rollback checks against the simulated controller, and through its runtime; the
  agent host's gate runner against the four runtimes over gRPC, every check up to the feedback route passing);
  tests/test_agenthost.py -> the Monitoring System's resolved liveObservation the example's. 37 mutations each
  fail their tests, among them: the refusals each dropped, the margin dropped, a raising check passing, the
  evidence without the gate, the fault of the model unrecorded, an unpublished window or one without an object
  meeting, more windows kept than the check asks, no wait and no wake at a boundary, the Analytics Engine's
  loaded, unpinned and served models and feature version unchecked, the fabric's health, refusals, verdicts of
  no kind and uncovering verdicts taken, a submission with effect, the controller's version and reach, missing
  readings and the device's reflection ignored, a rollback without its values or target, the lowest minimum
  resolved. make check -> pre-commit all hooks passed, mypy strict no issues in 225 source files, pytest 1686
  passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.10-gate-runtime at 79394f2 (run 48756872730)
  and on pull request #46 (run 48756915460)
- 2026-12-11, branch item-1.10-gate-loop (stacked on item-1.10-gate-runtime): tests/test_gate_runtime.py -> 49
  passed (the run a runtime notes from its checks, a refused request noting nothing; the feedback route's
  synthetic outcome on the outcome binding and the stream, failing without a stream, with the stream down and
  with a binding that takes nothing; the dry run's intent at the Actuator, ACT-GATE with Translate run once and
  nothing submitted or queued, ACT-BINDING-VERSION, ACT-UNMAPPED, ACT-LAST-MILE outside the scope and on a
  denial, PRE-AUTHORITY-STATE outside the gate's trace and a token wanted once the copy is active;
  test_fw_9_3_the_dry_run_reaches_no_controller_and_passes_only_a_whole_intent over 40 generated intents; the
  Decision Engine's dry run mediated as dry runs and published without a token, ended by the Actuator's answer,
  its probe where the logic proposes nothing and where low confidence declines the cycle, and its failures on a
  denial, on no input, on another answer and on a stale input; the gate's trace marking nothing once the copy is
  active; the synthetic outcome's arrival; the Monitoring System's start of the dry run; and the gate runner
  passing the reference agent against the four runtimes over gRPC, their bindings wired in the process, the
  loop's four bindings in one trace, nothing reaching the controller, the fabric counting no verdict and
  holding nothing, both outcomes on the outcome stream); tests/test_stream.py -> 23 passed (an outcome's record
  keyed by its instance; the outcome publisher at least once); tests/test_gate.py -> the loop checks asked of
  the Decision Engine after their senders. 25 mutations each fail their tests: the run unnoted, any trace taken
  for the gate's, an active copy taken as gated at the Actuator and at the Decision Engine, any verdict, a
  target outside taken, the version unchecked, a dry run that submits, the synthetic outcome off the bindings,
  no stream taken, outcomes off the stream, the gate's outcome taken as any, a dry run mediated with effect, any
  verdict published, no probe after the logic, a declined cycle refused, the Actuator's answers and the
  synthetic outcome's code unchecked, nothing published passing, a probe without evidence, the reading out of
  the trace, the loop checks unconfirmed at the runner, an outcome keyed by its id and lost quietly. make check
  -> pre-commit all hooks passed, mypy strict no issues in 225 source files, pytest 1698 passed and 4 skipped
  (the two charts' rendering, which needs Helm), cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.10-gate-loop at c1390c9 (run 48761103328)
  and on pull request #47 (run 48761144124)
- 2026-12-11, branch item-1.10-runtime-events (stacked on item-1.10-gate-loop): make gen -> the proto's
  RuntimeEvent with its id and the kind TRANSACTION_CLOSED, regenerated with no drift after;
  tests/test_runtime_events.py -> 59 passed (every kind of fault decided by the table, each going as its events
  with its reason code, time and fields; a fault's name as its reason code where the name is one; each
  capability's situations, 25 of them, with their fields or none; the reporter's order, its retries under one
  id, an event refused for its form dropped, the full queue dropping its oldest event waiting while the one
  being sent goes on, drain within its time, the authority client's AUTHORITY_UNKNOWN, a reporter of another
  capability refused; test_fw_9_4_the_agent_host_counts_each_event_once_whatever_the_network_loses over 30
  generated runs of losses; end to end against the agent host's AuthorityService, the Decision Engine reduced
  at 5 conformance faults, suspended at 20 and refused before its logic after, each fault in its trace, and the
  Actuator's three unverified closures lowering the copy with DEM-UNVERIFIED); tests/test_copies.py -> events
  counted once, the events kept bounding the repeats recognized, six events without their form refused with
  every field missing; tests/test_demotion.py -> a repeat of an event counted lowers nothing. 33 mutations each
  fail their tests: the conformance fault unsent, an overrun's and a restart's own kind, REJECTED_MESSAGE beside
  a conformance fault or for any fault, a name taken as the reason code, the time of the report, the response
  ignored or its fallback missing, the reason code in the detail, a closure as unresolved, a hold, the budget's
  exhaustion and a source lost unsent, no trace, no id, an id anew on each send, a refused event retried, the
  newest dropped, the queue unbounded, the head left queued, drain saying done or early, another capability
  taken, the listener silent, any name a reason code, repeats counted, forgotten ids kept, the form, the id and
  the time unchecked, a repeat demoting, a closure without its outcome. make check -> pre-commit all hooks
  passed, mypy strict no issues in 227 source files, pytest 1760 passed and 4 skipped (the two charts'
  rendering, which needs Helm), cargo test passed, make gen with no drift
- Pipeline, workflow ci, job check -> success on the push of item-1.10-runtime-events at 793c3b0 (run
  48765912497) and on pull request #48 (run 48765931831); at de53f9d, success on pull request #48 (run
  48766656346), and on the push (run 48766645311) a failure of
  tests/test_process.py::test_the_agent_host_serves_the_bus_the_authority_service_and_the_operator_together
  (the termination's confirmation beyond the test's 20 s on the runner; the test runs no event of the change)
  and success when the job ran again (attempt 2)
- 2026-12-11, branch item-1.10-runtime-process (stacked on item-1.10-runtime-events):
  tests/test_runtime_process.py -> 11 passed (every variable of the pod missing or malformed named; the
  environment read; a configuration unread, outside its schema or of another deployment refused; the
  capabilities hosted, a Decision Engine without its states or its fabric refused; before the start, not ready
  for each reason; against the agent host's AuthorityService, an Analytics Engine's process ready, the gate's
  model check passed over its flow port, stopped with every event sent and no input taken after; a copy the
  agent host does not hold keeping the process from being ready, its event unsent at the end of the grace; a
  copy lost beyond its lease of 0.3 s making the process not ready, AUTHORITY_UNKNOWN reaching the agent host
  on its return and the process ready again; a logic of another build keeping it from being ready, the build
  asked once and GATE-MODEL recorded once; against the agent host and the reference mediator, a Decision
  Engine's process publishing an intent with the fabric's verdict and token, and its proposal outside the
  bounds reaching the agent host as a conformance fault). 24 mutations each fail their tests: a variable
  missing taken, the instance, the capability, the generation's and the port's bounds, the sockets' paths and
  the log level unchecked, another deployment taken, any capability hosted, a Decision Engine without its
  states or its fabric, the authority and the bindings unchecked for readiness, the build asked again, its
  fault unrecorded, inputs taken after stop, the bindings left open, stopping, readiness and faults
  unreported, no drain, an intent unmediated, no gateway, the authority's events lost. make check ->
  pre-commit all hooks passed, mypy strict no issues in 229 source files, pytest 1771 passed and 4 skipped
  (the two charts' rendering, which needs Helm), cargo test passed, make gen with no drift
- 2026-12-11, branch item-1.10-runtime-process-ms-act (stacked on item-1.10-runtime-process):
  tests/test_runtime_process.py -> 12 passed (what each capability needs refused where it lacks, every problem
  named; an Actuator's process verifying an execution through a Monitoring System's process: the sources opened
  and closed, VerifyRead served on the flow port, the read-back over the identity's channel, the final feedback
  on the outcome stream). 32 mutations each fail their tests, the first part's 24 and 8 more: a Monitoring
  System without its adapters or its settings, an Actuator without its settings or its adapter, a Monitoring
  System not started, without its reads or not stopped, and an Actuator's outcomes unwired, caught once the test
  took the outcome stream. make check -> pre-commit all hooks passed, mypy strict no issues in 229 source files,
  pytest 1772 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen
  with no drift
- 2026-12-11, branch item-1.10-holds (stacked on item-1.10-runtime-process-ms-act): python -m u6g_agenthost
  chart and crds -> the Hold's definition with its spec fixed, the agents' role watching holds;
  tests/test_holds.py -> 10 passed (a hold withdrawing its entry from the reference agent's copy and from no
  copy whose scope lacks the object, applied again changing nothing; seven Holds without their form refused
  with their problems; a release leaving the entry while another standing hold withdraws it, then restoring it
  with who and when, and a hold applied late withdrawing nothing; the definition fixing the spec; a copy
  realized while a hold stands; an Actuator's target held and released through the AuthorityService, and
  another capability's TARGET_HELD holding nothing; the operator applying a Hold and releasing one deleted,
  against the API server's stand-in; two property tests naming [FW] 3.10, over sequences and over
  interleavings with a realization); tests/test_agenthost_chart.py -> the operator's handlers watch the kinds
  its rules let it watch. 29 mutations each fail their tests: the entry, the kind, the object, the parameter of
  each kind, the holder, the target's transaction, the cause and HOLD-DETECTED unchecked; every copy taken as
  holding the object; a released hold standing; the affected unwritten or unjoined; other standing holds
  ignored at a release; a release unrecorded; a released hold joined; any capability's event, an event without
  its target, any transaction releasing; the operator applying nothing or releasing nothing; the service
  holding nothing; the realization's or the holds' lock taken away; a late apply withdrawing; a stale body
  released; the spec mutable; holds unwatched; new copies taking none. make check -> pre-commit all hooks
  passed, mypy strict no issues in 231 source files, pytest 1783 passed and 4 skipped (the two charts'
  rendering, which needs Helm), cargo test passed, make gen with no drift
- 2026-12-11, branch item-1.10-approvals (stacked on item-1.10-holds): tests/test_approvals.py -> 16 passed (a
  recommendation kept and answered with its ticket, the same intent again the same ticket; six without their
  form refused with their problems; an authority that emits no decision and an instance not held refused over
  gRPC; each authority that emits decisions recommending; approvals and declines made once; expiries as the
  validity ends, at arrival and as the service runs, the decisions forgotten then; a watch given the decisions
  before it and each as made, again as it starts again, and one not held refused, the runtime's client
  reporting it; a property test naming [FW] 3.4.7); tests/test_runtime_process.py -> an advisory Decision
  Engine's process sending its intent out mediated with the approval's reference once approved, and its watch of
  the decisions starting again after an end and after failures, the delay doubling to its ceiling;
  tests/test_de_runtime.py -> a recommendation left without a decision forgotten once its validity ended, one
  still valid kept; tests/test_process.py -> the agent host serving the ApprovalService. 34 mutations each fail
  their tests: the instance, the generation, the JSON object, the schema, the producer, the intent's generation,
  an approval or a verdict unchecked; an instance not held taken; any state, monitoring only, or the advisory
  state alone recommending; a new ticket each time; the expiry from the intent's formation; the explanation
  lost; an arrival unexpired; the expiries unwoken; a decision without its approver, twice, or after the end; a
  decline with a reference; an expiry late; the ended kept; no replay; a watch of anything; the watchers unfed;
  the service unmounted; the Decision Engine keeping or forgetting every recommendation; the decisions
  unwatched; no watch after a failure; no ceiling; no reset; the stream's failures unmapped. make check ->
  pre-commit all hooks passed, mypy strict no issues in 233 source files, pytest 1802 passed and 4 skipped (the
  two charts' rendering, which needs Helm), cargo test passed, make gen with no drift
- 2026-12-11, branch item-1.10-readiness (stacked on item-1.10-approvals): tests/test_runtime_process.py -> a
  Decision Engine's process whose state store stops not ready with DEM-FAIL-CLOSED and ready again on its
  return, its fabric's endpoint gone not ready again with one BINDING_FAULT over several looks; a degraded
  fabric keeping it from being ready; a copy lost beyond its lease reported with DEM-FAIL-CLOSED. 12 mutations
  each fail their tests: the store unasked or its ping always answering, the store's or the fabric's loss
  without the code, the fabric unasked, any status serving, an unreachable fabric serving, a fault at each look
  or none, the stream's loss without the code, the code always or never. make check -> pre-commit all hooks
  passed, mypy strict no issues in 233 source files, pytest 1804 passed and 4 skipped (the two charts'
  rendering, which needs Helm), cargo test passed, make gen with no drift
- 2026-12-11, branch item-1.13-evaluation (stacked on item-1.10-readiness): tests/test_evaluation.py -> 18
  passed (each direction at the edges of its bands, the holds of minimize and maximize, no band without a
  margin, a negative target, unknown without a sample, a bound target, four objectives refused with their
  problems; an outcome read from its feedback, a provisional one and the gate's left out; a window's summary,
  an empty window, its refusals and the nearest-rank percentiles; two property tests naming [FW] 9.5). 29
  mutations each fail their tests: not met at the target, the at-risk band halved or its edge at risk, the
  margin unsigned, either side unchecked, the best sample deciding, the better of two sides, unknown as met,
  the bound target ignored or taken unbound, a negative margin, minimize or maximize unread, a target value
  missing, a holdWithin crossed or swapped; a provisional or the gate's outcome counted, any outcome kind, the
  window closed at its end or open at its start, the verdicts or the faults outside the window, any verdict, a
  deny as unresolved, overruns as faults, the rank off by one, an empty window taken. make check -> pre-commit
  all hooks passed, mypy strict no issues in 236 source files, pytest 1822 passed and 4 skipped (the two charts'
  rendering, which needs Helm), cargo test passed, make gen with no drift
- 2026-12-11, branch item-1.13-evaluation, commit f743735: tests/test_kit.py's logic that breaks its contract
  judged without the overhead's timing, after make check failed it once as a loaded machine stretched the
  Decision Engine's overhead beyond its budget; the reference agent's test keeps the overhead check. make check
  -> pytest 1822 passed and 4 skipped
- 2026-12-11, branch item-1.13-outcomes (stacked on item-1.13-evaluation): tests/test_eval_outcomes.py -> 23
  passed (a record read as its instance, generation and outcome, a provisional one and the gate's as counting
  for nothing; 13 records refused with what they lack; the log's repeats and conflicts, its span by the wall
  clock and its windows by generation and time; the reader's counts, on past a refused record, and an
  Actuator's outcome publisher's records read as they are; the Kafka consumer from the span's first record on
  each partition and from the end of one with nothing as recent, with TLS, a topic not held, a failure while
  reading and a broker out of reach; a property test naming [FW] 9.5 over generated deliveries). 41 mutations
  each fail their tests: a key of any JSON or an empty one taken, a generation of any text or of any digits, an
  undecodable header raised, the value unvalidated, the producer or the generation unchecked; a past outcome
  kept or the span's start past, a repeat as a conflict and a conflict as a repeat, a repeat's generation
  unseen, a repeat kept twice, the arrival order, the log unpruned on adding, on a window or on listing, empty
  instances kept, the span's start forgotten, forgotten transactions kept, the outcomes held uncounted; a
  refusal uncounted or stopping the reading, an uncounted outcome as kept, a past one as a repeat, a conflict
  unlogged; the consumer in a group, committing, from the latest record, TLS unasked, its metadata
  unrefreshed, reading from the beginning or from a time in seconds, a partition with nothing as recent read
  from its start, the headers dropped, a Kafka error unmapped, the consumer left running. make check ->
  pre-commit all hooks passed, mypy strict no issues in 238 source files, pytest 1845 passed and 4 skipped (the
  two charts' rendering, which needs Helm), cargo test passed, make gen with no drift
- 2026-12-11, branch item-1.10-netpol (stacked on item-1.13-outcomes): tests/test_agenthost_chart.py -> 10 passed
  and 2 skipped (the rendering, which needs Helm: the pipeline renders the network policy as the example's values
  name it, refuses a registry of descriptors no rule reaches and renders descriptors of a directory without a
  rule for them); the values refuse a peer of both kinds or of none, a malformed address block, an empty rule,
  a port without its number or of another protocol, and a policy without its probes or its rule for the bus.
  13 mutations of the values' schema each fail a test: the policy, its probes or the descriptors' rules
  unrequired, no probe or no rule for the bus needed, a rule for the descriptors needed, a peer of both kinds or
  of none, any address block, a rule without peers or of none, a port without its number, any protocol. make
  check -> pre-commit all hooks passed, mypy strict no issues in 238 source files, pytest 1846 passed and 4
  skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen with no drift
- 2026-12-11, branch item-1.10-netpol: make check failed once at the network policy's commit,
  tests/test_runtime_process.py::test_a_copy_lost_beyond_its_lease_makes_the_process_unready_and_is_reported_on_return
  receiving READINESS_CHANGED true after the process reported itself stopping: the readiness was looked at again
  while the reporter drained, and found the process ready. Reproduced in 1 of 6 runs side by side. u6g.process
  keeps a stopping process not ready whatever a look finds; tests/test_runtime_process.py ->
  test_a_process_that_stops_stays_not_ready_while_its_events_wait, the agent host out of reach as the process
  stops so that the reporter drains for the whole grace, which fails 3 of 3 without the fix; the lease's test
  then passed 16 of 16 runs, eight side by side twice. make check -> pre-commit all hooks passed, mypy strict no
  issues in 238 source files, pytest 1847 passed and 4 skipped (the two charts' rendering, which needs Helm),
  cargo test passed, make gen with no drift
- 2026-12-11, branch item-1.10-netpol: the AI/ML domain's chart's network policy. tests/test_aiml_chart.py -> the
  policy's values refused without their clients, probes or rules for the bus and the registry, or with a peer of
  both kinds or a port without its protocol; the rendering in the pipeline, the policy among the objects as the
  example's values name it. 10 mutations of the values' schema each fail a test: the policy, its clients, its
  probes or the bus's rules unrequired, no client, probe or rule for the bus or the registry needed, a peer of
  both kinds, a port without its protocol. The pipeline rendered the agent host's policy at 13aad15 (run
  48794835206, push, success). make check -> pre-commit all hooks passed, mypy strict no issues in 238 source
  files, pytest 1848 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test passed, make
  gen with no drift
- Pipeline, branch item-1.10-netpol: at 13aad15, success on the push (run 48794835206), the agent host's network
  policy rendered by Helm; at ffd2153, success on pull request #56 (run 48797473062), and on the push (run
  48797465599) the failure of tests/test_process.py::test_the_agent_host_serves_the_bus_the_authority_service_and_the_operator_together
  seen once before at de53f9d: the termination's confirmation not the last message of the agent's topic within
  the test's 20 s, with no warning logged; 6.6 to 6.9 s eight side by side here. The test now names what the
  agent's topic holds when it fails, so that the runner's next failure tells why
- Pipeline, branch item-1.10-netpol, its later commits: 37d009a (runs 48799245600, push, and 48799252529, pull
  request #56), f99f45e (48800601222 and 48800611701), 41137a9 (48801327851 and 48801336847) and e9f66aa
  (48802148020 and 48802163228), all success; the AI/ML domain's network policy rendered by Helm at 37d009a
- 2026-12-13, branch item-0.7-checks-stops (pull request #31), commit 72be3ab: services/faultproxy/Dockerfile
  alone, pip's index as build arguments. make check on that branch -> pre-commit all hooks passed, mypy strict no
  issues in 188 source files, pytest 1528 passed, cargo test passed, make gen with no drift
- 2026-12-13, branch item-1.10-identity (stacked on item-0.8-pip-index): SPIFFE's workload.proto fetched by a
  sparse clone of github.com/spiffe/go-spiffe at fbf0c04 (8,546 bytes, with its LICENSE, into an empty folder),
  kept unchanged. tests/test_identity.py -> 8 passed (the endpoint's forms; an answer read as its default SVID,
  and refused for each of eight problems; values one after another split and one cut short refused; the client's
  first SVID with the header, refused and expired answers leaving the SVID held, the stream followed again;
  no SVID in time; mutual TLS with rotation on both sides, a client of another trust domain refused);
  tests/test_runtime_process.py -> an Analytics Engine's process holding mutual TLS with the agent host's
  AuthorityService through its SVID, and one of another trust domain staying not ready. 21 mutations each fail
  a test: the header left out, the last SVID taken, the federated bundles dropped, any SPIFFE ID form, the
  leaf's URI or the key unchecked, an expired SVID taken, the version kept, the stream followed once, the
  client unauthenticated, the rotation unserved or served at each handshake, the channel kept or its version
  unrecorded, a relative socket, host names taken, an empty long length, a value cut short taken, fixed
  credentials rotating, the authority's watch or the events without the identity. make check -> pre-commit all
  hooks passed, mypy strict no issues in 242 source files, pytest 1857 passed and 4 skipped (the two charts'
  rendering, which needs Helm), cargo test passed, make gen with no drift
- 2026-12-13, branch item-1.10-bindings (stacked on item-1.10-identity): the schemas first, then make gen (the
  models, the Rust types and the authority's stubs), the custom resources' definitions and the chart's files
  written again (python -m u6g_agenthost crds, chart). tests/test_bindings_watch.py -> 8 passed (the versions
  of a realization above a binding of the instance's earlier generation; each capability's set, a stream, a
  binding not yet realized and one of another generation; a binding realized again reaching the runtime and
  the watch ending with the generation; each version sent once; the sets a runtime takes; the watches
  refused; the property test naming [FW] 8.1.2, 25 examples; a process ready once its bindings are realized,
  taking no set once it stops); tests/test_runtime_adapters.py -> 4 passed (TeraFlowSDN's monitoring
  component and controller adapter from the examples' settings, a whole number given as one; every refusal at
  once before an adapter is made; a factory's refusal closing those made); tests/test_agenthost.py -> the two
  refusals of absent settings and the examples resolved with their settings. 36 mutations each fail a test:
  other capabilities, unversioned bindings or other generations in a set, the peer, the stream, the set's
  version, the generation unchecked, a watch repeating or outliving the generation, the watch's form or its
  generation unchecked, the version from one, of the generation alone or unwritten, another runtime's set or
  the set held taken, an unknown kind kept, a stream as an endpoint, the watch followed once, the sets from
  now, the readiness without the bindings or without the outputs, the layer untold, the watch left running at
  the stop, the settings of a source or the binding left out, absent settings unrefused, any setting or the
  credentials taken, a lacking setting unrefused, adapters made before every problem was found or left open,
  whole numbers as written, the credentials withheld. make check -> pre-commit all hooks passed, mypy strict
  no issues in 247 source files, pytest 1874 passed and 4 skipped (the two charts' rendering, which needs
  Helm), cargo test passed, make gen with no drift
- 2026-12-13, branch item-1.10-flows (stacked on item-1.10-bindings): binding.proto first, then make gen.
  tests/test_flows.py -> 9 passed (observations over a local binding from the subscription, a socket a stopped
  process left taken and a path that holds a file reported; resumption after the last processed with a window
  of one identity; insights over a direct binding over mutual TLS resumed after the flow port stopped and after
  the producer started again; intents sent until answered, taken once, DUPLICATE and REFUSED ING-SCHEMA, one
  unanswered within its validity reported; five refusals of the serving end; the probe at the calling end,
  arrived over a stream and an intent, not arrived, refused without a deadline and at the serving end; the sets
  followed, a binding over the Data Continuum reported; the property test naming Section 14.5, 20 examples of
  generated losses and repeats; a Decision Engine's process taking its insight and sending its intent over
  local bindings realized by the agent host, the digest its verdict binds holding, its flow port probed and the
  loss of its insights reported as a BINDING_FAULT). The documents of the four envelope examples checked
  through the Protocol Buffers form: each one's digest changes (the change request of the decision log). 20
  mutations each fail a test: at most once replayed, the epoch ignored, repeats delivered, the last processed
  unrecorded, a loss or an expiry unreported, an intent's repeat taken, a rejected intent accepted, an intent
  sent once, an unrealized binding, another transport, caller, generation or flow served, the probe at the
  serving end or without a deadline, a binding over the Data Continuum unreported, a path that holds a file
  raised, the flow port without the flows, the binding faults unreported. make check -> pre-commit all hooks
  passed, mypy strict no issues in 249 source files, pytest 1883 passed and 4 skipped (the two charts'
  rendering, which needs Helm), cargo test passed, make gen with no drift
- 2026-12-13, branch item-1.10-image (stacked on item-1.10-flows): runtime/python/requirements.lock written by
  uv export for the two packages of adapters. tests/test_runtime_image.py -> 6 passed (the lock follows
  uv.lock; the image builds its three packages with the platform's lock of hatchling, takes pip's index before
  each install of a lock and runs python -m u6g as the user 10001; an environment or a configuration refused
  exits 2 with each problem; without an SVID in time it exits 1; the systems of a Monitoring System, an
  Actuator and an Analytics Engine, their adapters closed after; an Analytics Engine's process run until
  stopped and reported not ready as it stops, and a Decision Engine refused for the current state of its
  targets); tests/test_runtime_process.py with SPIFFE_ENDPOINT_SOCKET in the Workload Endpoint's form. The
  build of the image itself waits for the server (no Docker here). 11 mutations each fail a test: the identity
  unawaited, a missing identity exiting 0, a refusal exiting 1, the sources or the controller adapter left out
  or open, credentials invented, the stop unheeded, the process unstopped, SPIRE's endpoint unchecked. make
  check -> pre-commit all hooks passed, mypy strict no issues in 252 source files, pytest 1889 passed and 4
  skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen with no drift. Pipeline
  runs 49100094444 (push) and 49100116908 (pull request #61), both success
- 2026-12-13, branch item-1.10-image, its second commit: the runtime's packages installed as the image installs
  them, from uv's cache with Python 3.13 (Python 3.12's wheels are not in the cache, and nothing was
  downloaded): the lock's 22 packages and the three wheels built with the locked hatchling; uv pip check found
  them compatible; importing each module failed for u6g.ae, u6g.process, u6g.entrypoint and u6g.__main__, as
  jsonschema, which u6g.ae imports, was in the development dependencies alone. With jsonschema declared, the
  four images' locks written again by uv export and the AI/ML domain's image building the mediator:
  tests/test_runtime_image.py -> 10 passed, the new test run for the four images (each package of the
  repository that an image's packages take built in it; each module and each copied script imported with
  Python's own modules, its packages and its lock's alone, a missing module raised as the image would raise
  it); in the image's environment, python -I -m u6g with no environment exits 2 with each of the ten problems.
  3 mutations each fail the new test: jsonschema left out of the runtime's lock, the mediator left out of the
  AI/ML image, u6g/__main__.py's entry unguarded; jsonschema undeclared with the lock unchanged fails
  uv lock --check, as make setup's uv sync --locked fails in the pipeline. make check -> pre-commit all hooks
  passed, mypy strict no issues in 252 source files, pytest 1893 passed and 4 skipped (the two charts'
  rendering, which needs Helm), cargo test passed, make gen with no drift. Pipeline runs 49102068744 (push) and
  49102074707 (pull request #61), both success
- 2026-12-13, branch item-1.10-probe (stacked on item-1.10-image): binding.proto and the agent host's
  configuration schema first, then make gen and python -m u6g_agenthost chart (the values' schema written
  again). tests/test_probe.py -> 4 passed (a probe that arrives once the Decision Engine's runtime has started,
  taken the realization and the serving end too, after 0.6 s of pending and unavailable answers; a generation
  refused, a runtime that is not the calling end, a serving end that refuses the caller, each failing at once
  with its reason, and a runtime that does not answer failing once the probe's time ran out; the configuration
  of the kind flows and the stand-in's;
  test_14_3_a_probe_asks_again_while_unsettled_and_ends_with_the_first_answer_that_settles_it over generated
  answers); tests/test_flows.py with the serving end's UNAVAILABLE, the
  probe's version, its pending answers and its refusals; tests/test_realization.py with each probe's calling end
  and version; tests/test_agenthost_chart.py with the site's example of the kind flows. The probe tests passed
  three runs in a row. 15 mutations each fail a test: a pending or unavailable answer settling the probe, the
  deadline not what is left, no version sent, the latency misread, the probe's time unbounded, an earlier
  version probed, the serving end's unavailable settling it, an unrealized binding denied, a probe without a
  version taken, the set's version unkept, the serving end probed, the version unnamed, the stand-in always,
  the agent host's files unread. make check -> pre-commit all hooks passed, mypy strict no issues in 254 source
  files, pytest 1897 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test passed, make
  gen with no drift. Pipeline runs 49104674837 (push) and 49104685804 (pull request #62), both success
- 2026-12-13, branch item-1.10-features (stacked on item-1.10-probe): the schemas first (the common feature
  store, the runtime configuration's and the agent host's site's), then make gen and python -m
  u6g_agenthost chart; uv lock and the four images' locks written again for httpx, already in each.
  tests/test_features.py -> 16 passed (Feast's answers read and refused; the reads of the configured store,
  their request and their refusals; the refresh of the subjects asked for, a subject's values dropped after
  three reads without them; the refresh running until the gateway closes; the model check over five records
  of the registry; test_15_4_the_model_check_passes_the_feature_set_at_the_pinned_version_alone over generated
  records with and without a connection; the logic's GetFeatures over the gateway socket and six refusals; the
  process serving its gateway and refusing a socket in a missing folder; the entrypoint's feature gateway
  started and closed; a feature set without its store refused; the agent host writing the site's store or
  refusing the realization without one); tests/test_process.py with the site's feature store. 15 mutations
  each fail a test: values not present taken, the join key kept, a version that is no number taken, the
  entities under another key, misses uncounted, values kept a read longer, no such service refused, the
  gateway's failure unnamed, another feature service or no entity served, a socket that cannot be served
  kept, the feature gateway unstarted or unclosed, the store unwritten, a feature set without a store taken.
  make check -> pre-commit all hooks passed, mypy strict no issues in 257 source files, pytest 1913 passed and
  4 skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen with no drift. Pipeline
  runs 49106525734 (push) and 49106547607 (pull request #63), both success
- 2026-12-13, branch item-1.10-rt (stacked on item-1.10-features): the agent host's configuration schema first
  (runtimeImages requires python alone), then make gen and python -m u6g_agenthost chart.
  tests/test_feasibility.py with a real-time agent feasible where the site has the Rust runtime and refused
  with the one problem where it has none; tests/test_realization.py, a real-time agent refused before anything
  is created where the site names no Rust runtime, and that problem absent where it does; tests/test_process.py,
  a configuration without rt valid and read, the platform holding the Python runtime alone and the
  feasibility's facts taking only it, one without python refused. 5 mutations each fail a test: every kind
  taken as offered, rt named where the site names none, the facts taking both runtimes, the feasibility's or
  the realization's check left out. make check -> pre-commit all hooks passed, mypy strict no issues in 257
  source files, pytest 1915 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test
  passed, make gen with no drift. Pipeline runs 49123009958 (push) and 49123012526 (pull request #64), both
  success
- 2026-12-13, branch item-1.10-spire (stacked on item-1.10-rt): SPIRE's entry service, its five type files and
  the licence fetched from spire-api-sdk at 29f7994 into a folder of their own (31,960 bytes, each checked by
  its git hash), written under proto/u6g/vendor/spire with their imports under that path by a script run in
  isolated mode; the agent host's configuration schema first, then make gen (13 proto files, the Rust types of
  SPIRE's packages among them) and python -m u6g_agenthost chart. tests/test_spire.py -> 6 passed (an entry
  registered with its parent, selectors and DNS names, the same entry found when registered again, every entry
  of the identity removed over pages of two, nothing deleted where none is left; the server over mutual TLS with
  the agent host's files, files that cannot be read refused; the server's refusals of a creation and a removal,
  and the forms of SPIFFE IDs, selectors and targets; the configured server checked with every problem; the
  reference agent's realization registering its four runtimes and termination removing them;
  test_22_spire_holds_one_entry_for_each_identity_registered_and_not_removed_since over generated
  sequences); tests/test_realization.py with the stand-in's DNS names. 12 mutations each fail a test: any
  status taken as a registration, an entry SPIRE holds refused, one page alone listed, an entry gone meanwhile
  refusing the removal, a refused deletion taken, the DNS names or the parent left out, the admin socket taking
  files, an address taking none, the server unchecked at start, the stand-in always, the realization naming no
  DNS name. make check -> pre-commit all hooks passed, mypy strict no issues in 265 source files, pytest 1921
  passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen with no drift.
  Pipeline runs 49124395792 (push) and 49124399048 (pull request #65), both success
- 2026-12-13, branch item-1.4-device-state (stacked on item-1.10-spire): the fork's change first (dac7446 on its
  branch feat/radio-oper-status: an EtherHaul carrier with the radio's own oper-status, unknown where it reports
  none; the fork's src/device/tests/test_driver_ceragon.py -> 32 passed); then device.proto, the part of
  TeraFlowSDN's the adapter uses, and python -m u6g_adapters_sources.tfs.gen; the catalog built without
  findings. tests/test_tfs_device_state.py -> 30 passed (open: the ends with their endpoints' names, two links
  on one radio read once a poll, seven failures to open and an end whose device names no such endpoint, the
  credentials; polls: the carriers' states with the poll's time, the devices read anew and at once, seven ways
  an end cannot be read, a poll without a state, a device service late or gone, the records at the source's
  interval; test_fw_4_3_3_each_poll_holds_each_end_it_read_once_and_no_other over generated polls; the catalog,
  the settings and the site's example). 14 mutations each fail a test: any kind opened, alive only where every
  end was read, the devices read one after another, a device without the view taken as none, an empty poll
  with a record, the time of an earlier poll, the identity without its prefix, a missing carrier unnamed, the
  ends counted from one, an earlier view kept, a failed device keeping its last view, no timeout (its test
  bounded since), records without a pause, the view's list unchecked. make check -> pre-commit all hooks
  passed, mypy strict no issues in 268 source files, pytest 1951 passed and 4 skipped (the two charts'
  rendering, which needs Helm), cargo test passed, make gen with no drift. Pipeline runs 49127653392 (push) and
  49127681676 (pull request #66), both success
- 2026-12-13, branch item-1.11-features (stacked on item-1.4-device-state): the AI/ML domain's configuration
  schema first (features, required, null where the domain serves none), then make gen and python -m u6g_aiml
  chart. tests/test_aiml_features.py -> 30 passed (the scenario's series and twelve forms of its refusal; the
  latest window of each metric and object; the feature server's columns and statuses, nine refused requests
  and its health, the registry server's record; the Analytics Engine's feature gateway reading both end to end;
  a property test over generated entities, windows of generated ages and moments, both sides of maxAge pinned;
  the observations followed and read again after the stream layer fails, the topics read from their ends apart
  from any group; the configurations refused); tests/test_aiml_chart.py with the ports, the Service's and the
  policy's rule, a domain without features and features without readers for Helm in the pipeline. 16
  mutations each fail a test: the age's bound left open, an older window taken, no repetition, a missing value
  present, no join key's column, any project, the version a number, no reading again, read from the start,
  other keys taken, a gap taken, a topic twice taken, an unknown series taken, the seconds, the period's bound
  or the entities unchecked. make check -> pre-commit all hooks passed, mypy strict no issues in 270 source
  files, pytest 1981 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test passed,
  make gen with no drift. Pipeline runs 49129908928 (push) and 49129936792 (pull request #67), both success,
  Helm rendering the AI/ML domain's chart there
- 2026-12-13, branch item-1.10-feature-reach (stacked on item-1.11-features): the agent host's configuration
  schema first (site.featureStoreReach, dependentRequired with site.featureStore, which the charts' draft 7
  writes as dependencies), then make gen and python -m u6g_agenthost chart. tests/test_realization.py, the
  reach policy of the pod of the Monitoring System and the Analytics Engine with the feature store's rules;
  tests/test_process.py, a site with its feature store and without its reach refused, one without both read;
  tests/test_agenthost_chart.py, the values refused without the reach, and the draft 7 schema without
  dependentRequired. 5 mutations each fail a test: no reach of the store, the reach in every pod, the reach
  unchecked, the site without its reach, draft 7 without dependencies. make check -> pre-commit all hooks
  passed, mypy strict no issues in 270 source files, pytest 1981 passed and 4 skipped (the two charts'
  rendering, which needs Helm), cargo test passed, make gen with no drift. Pipeline runs 49130918191 (push) and
  49130939156 (pull request #68), both success
- 2026-12-15, branch item-1.8-reference-move (stacked on item-1.10-feature-reach): the catalog's contract
  link-observation@3.0.0 first, then the descriptor: u6g descriptor diff -> a patch increment, every exposed
  contract unchanged, 1.4.1 to 1.4.2 satisfying it; u6g descriptor lint with the catalog and the trust store -> no
  violation of the schema or of the 40 rules; signed with a new key of the kid example-publisher, its private part
  deleted after signing. The replay written again by make_fade.py (444 KB). tests/test_kit.py -> 39 passed (the
  fade: one intent, link-0041 at qam-64 from 10:03:10, a minute and more ahead of the recorded outage, its state up
  and its capacity 510 Mbps at least; the forecasts at each window's close, the inputs before a window's set is
  complete refused as stale; test_fw_4_3_3_each_poll_gives_each_link_one_state_and_one_modulation_at_most over
  generated polls; the modulations Collect takes are the catalog's; the trend of the last three minutes over an
  hour's history; local conformance). The tests of the Monitoring System, the gate, the Actuator, the process, the
  realization, the operator, the registration, admission and the toolchain follow the new example. 16 mutations each
  fail a test: down only where both ends are down, up with one end up, up with both ends read alone, the far end's
  modulation, any identity a modulation, the prefix kept, a state of each end, links outside the view, the device
  state unread, the capacity unscaled, the far end's KPIs, a trend of one minute, a trend of every window, and the
  twin's state, modulation and capacity left as recorded. make check -> pre-commit all hooks passed, mypy strict no
  issues in 270 source files, pytest 1972 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo
  test passed, make gen with no drift. Pipeline runs 49501570736 (push) and 49501595213 (pull request #69), both
  success
- 2026-12-15, branch item-1.6-state-read (stacked on item-1.8-reference-move): the runtime configuration's schema
  and the FlowService first (decision.stateRead with StateRead and ParameterReading; ReadState with its request,
  reading and response), then make gen. tests/test_de_states.py -> 6 passed: ReadState answers the latest reading
  held, out of order too, and publishes none; it serves its own instance and generation alone (ING-ORIGIN,
  GEN-STALE), and a runtime of another capability and a binding's socket answer UNIMPLEMENTED; the client's state
  holds the post-gate's constraint on the capacity each link holds, an unknown target failing it;
  test_fw_6_5_an_unanswered_read_leaves_the_targets_unknown_and_the_constraints_fail (refused, unserved,
  unreachable) and test_fw_6_5_the_state_the_checks_use_is_exactly_what_the_monitoring_system_holds over generated
  readings and parameters. tests/test_runtime_process.py, a Decision Engine's process without a state the site
  gives, publishing on link-0041 (capacity 510 Mbps, qam-256 read back from its modulation, a step of one) and
  suppressing on link-0042 (380 Mbps) with POST-CONSTRAINT, nothing published by the Monitoring System;
  tests/test_agenthost.py, the parameters a controller reads back left out and a delegated Monitoring System
  leaving the state to the site; the image's Decision Engine refused only without a state read. 10 mutations each
  fail a test: no shaping before the read, no fence, every metric where some are named, the newest reading's time,
  no parameter's value, an unanswered read raised, the process refusing a configured read, the parameter's whole
  reference as its attribute, any read-back method, no state read resolved. make check -> pre-commit all hooks
  passed, mypy strict no issues in 272 source files, pytest 1987 passed and 4 skipped (the two charts' rendering,
  which needs Helm), cargo test passed, make gen with no drift. Pipeline runs 49591079254 (push) and 49591155719
  (pull request #70), both success
- 2026-12-15, branch item-1.10-continuum (stacked on item-1.6-state-read): the two configurations' schemas first
  (streamLayer and each input's delivery in the runtime's; site.streamLayer, required, in the agent host's), then
  make gen and python -m u6g_agenthost chart. tests/test_flows_continuum.py -> 9 passed on a stream layer in
  memory (tests/stream_standin.py): observations at most once on the binding's stream, keyed by object and metric
  with the flow's headers, the group's position past each; insights at least once through an outage, a record
  sent again and a restart that takes nothing again, another generation fenced, each loss reported once; the
  commit before the delivery at most once and after it at least once, by a runtime that stops as a record comes;
  an insight keyed by its subject and its insight type whatever their version; what the layer cannot open; the
  probe at both ends, an earlier record, an earlier version, another generation and another binding no answer,
  the producer's silence named; test_fw_8_1_2_the_runtime_uses_the_streams_the_agent_host_realized_and_none_other
  and test_14_5_over_the_data_continuum_each_message_at_least_once_reaches_the_consumer_once_in_order over
  generated realizations, outages and repeats; a record's egress its sending. tests/test_realization.py, the
  probe between pods naming the producer as its sender and the consumer's group the access lists name. 18
  mutations each fail a test: no commit before the delivery at most once, none after it at least once, no
  generation fence, no repeat taken once, the outbox forwarded from its start, its progress unkept, a probe sent
  before the call, a probe of an earlier version, the probe's fence, a record's egress at the epoch, any flow on
  the stream, any delivery, the group without its capability, no sender asked, no sender named, no stream layer
  or no delivery resolved, an insight's key with its version. A test that hung on one of them (its servers left
  running) now stops its servers whatever its checks find. make check -> pre-commit all hooks passed, mypy strict
  no issues in 274 source files, pytest 1999 passed and 4 skipped (the two charts' rendering, which needs Helm),
  cargo test passed, make gen with no drift. Pipeline runs 49601677975 (push) and 49601726636 (pull request #71),
  both success
- 2026-12-15, branch item-1.13-assurance (stacked on item-1.10-continuum): the schemas first (the grant's
  promotion, the domain's policy.promotion, schemas/bus/assurance-report.schema.json), then make gen and both
  charts' values schemas. tests/test_assurance.py -> 27 passed: a promotion where every criterion holds and a share
  at its bound; thirteen criteria that do not hold, each named; criteria without what they hold refused; the
  assurance state rule by rule in its order; test_fw_9_5_a_worse_item_worsens_the_assurance_state_or_keeps_it over
  generated items; the report's five items, a quiet window's nulls, more overruns than cycles refused.
  tests/test_admission.py and tests/test_aiml.py: the grant carries the criteria the domain's policy names, and
  none where it names none. 19 mutations each fail a test: the ceiling, an objective at risk, the faults, the least
  outcomes, the share's bound, the unresolved left out of the share, a window without verdicts, a short window,
  a promotion to the ceiling at once, a budget spent without an objective not met, restricted, degraded at risk,
  observe on faults, the changes outside the window, their order, the jitter, the miss rate, admission's and the
  process's criteria. make check -> pre-commit all hooks passed, mypy strict no issues in 276 source files, pytest
  2029 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen with no
  drift. Pipeline runs 49605178646 (push) and 49605234580 (pull request #72), both success
- 2026-12-15, branch item-1.13-events (stacked on item-1.13-assurance): the proto and the schema first
  (RuntimeEvent's MEDIATION_UNRESOLVED; the agent host's systems.events), then make gen and the chart's values
  schema. tests/test_eval_events.py -> 12 passed: the AuthorityService hands each event it counts once to the
  stream; the publisher sends each at least once and in order through a loss of the stream layer, keyed by the
  instance with the event's headers, and drops the oldest beyond what it keeps; the Decision Engine's unresolved
  conflict and spent budget as their events; evaluation's log counting faults, overruns, unresolved submissions
  and spent budgets, a fault naming an objective spending nothing; six records refused with what they lack;
  test_fw_9_5_the_log_counts_each_event_of_its_window_once_however_often_and_in_whatever_order_it_comes over
  generated deliveries. tests/test_de_runtime.py, the objective on the budget's events; tests/test_runtime_events.py,
  an unresolved conflict's event. 18 mutations each fail a test: events put before their repeat is known, one taken
  off before it is sent, the newest dropped, the generation as text, the event's identity as the key, no event of
  an unresolved conflict, no objective named, no repeat recognized, every kind counted, nothing past, the window's
  end within it, every generation, no overruns, every kind unresolved, any objective spent, and three refusals left
  out. The property test of the budget ([FW] 6.6) found the suppression of a flagged objective without its
  objective, now named. make check -> pre-commit all hooks passed, mypy strict no issues in 279 source files,
  pytest 2041 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen with
  no drift. Pipeline runs 49609796724 (push) and 49609853873 (pull request #73), both success
- 2026-12-15, branch item-1.13-verdicts (stacked on item-1.13-events): the stream layer's queued publisher first,
  the agent host's runtime events moved onto it, then the verdict's record, the fabric endpoint's publisher and
  evaluation's log. tests/test_eval_verdicts.py -> 10 passed: the fabric endpoint hands each verdict on a
  submission to the stream, a dry run's left out; the publisher sends each at least once and in order through a
  loss of the stream layer and drops one that forms no record; evaluation's log keeps each verdict once, of one
  generation or all, and gives the summary's rates with the unresolved submissions; six records refused with
  what they lack; test_fw_9_5_the_verdicts_of_a_window_are_each_verdict_within_it_once_whatever_the_stream_delivers
  over generated deliveries. tests/test_mediator.py, the settings' stream layer required. 12 mutations each fail a
  test: a dry run's verdict published, an item that forms no record kept, any kind, the verdict's identity as the
  key, no repeat recognized, nothing past, every generation, the window's end within it, three refusals left out,
  the event's generation as text. make check -> pre-commit all hooks passed, mypy strict no issues in 281 source
  files, pytest 2051 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test passed, make
  gen with no drift. Pipeline runs 49611743809 (push) and 49611797986 (pull request #74), both success
- 2026-12-15, branch item-1.12-postgres (stacked on item-1.13-verdicts): asyncpg 0.32.0 locked (Apache-2.0, the
  owner's approval of 2026-12-13), the schema of the AI/ML domain's store first, make gen, the chart's values
  schema written again, then the store and the process. tests/test_registry_store.py -> 9 passed on a PostgreSQL
  16 cluster of its own (tests/postgres_server.py; the pipeline installs postgresql): the one contract over the
  store in the process and the PostgreSQL store, admissions above the generation held, a change written whole or
  refused whole, the outbox marked by instance, generation and seq, what is written outliving its pool;
  test_16_2_changes_of_one_instance_made_at_once_across_pools_follow_one_another and
  test_16_2_admissions_of_one_instance_made_at_once_across_pools_keep_its_latest_generation over generated
  counts and orders. tests/test_aiml.py: the store the configuration names, the password's file unread or empty
  refused before anything connects, an address with a password in it refused, a configuration without a store
  refused. tests/test_aiml_chart.py: the password's file under a mount, the store's egress rules required and
  rendered, a PostgreSQL store without them refused (the rendering runs in the pipeline, which has Helm). 14
  mutations each fail a test: an admission at the generation held, either advisory lock left out (twice each),
  an unknown instance's change taken, the change's transition left out, the published records pending, the
  outbox in reverse, a mark ignoring the generation, the history in reverse, one entry listed, the entry kept on
  a later admission, the process's store always the process's own (twice) and an empty password taken. make
  check -> pre-commit all hooks passed, mypy strict no issues in 284 source files, pytest 2059 passed and 4
  skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen with no drift
- 2026-12-15, branch item-1.11-records (stacked on item-1.12-postgres): the records' port first, the two
  records, then admission's take and run, the HTTP interface and the process; the configuration's store
  described as holding both, make gen, the chart's values schema written again. tests/test_admission_records.py
  -> 6 passed on PostgreSQL 16: the one contract over MemoryRecords and PostgresRecords, a request taken once
  with the time it was first taken whatever is taken again, a record kept replacing the one kept, what is kept
  outliving its pool; test_16_1_takes_of_one_identity_made_at_once_across_pools_keep_one_request_with_one_time
  over generated takes. tests/test_admission.py: a process started again over the same records answers a
  request with its record, refuses its identity with other content and runs a stopped one again with the grant
  issued when the request was first taken; a request taken at once by three calls runs once, the one with other
  content refused; the record in progress kept before the steps run; an identity another process took with
  other content refused, leaving nothing. tests/test_aiml.py: the process's records beside its store. 13
  mutations each fail a test: the in-process records taking again or keeping the first record, the PostgreSQL
  records taking again, keeping the first record or answering the new time, the calls of one process taken at
  once both running, the other process's content taken, the live record left after a refusal, the record left
  unkept at the end, the record in progress unkept, the grant issued at the time of the run, every POST
  answered 202, a request taken again answered as new. make check -> pre-commit all hooks passed, mypy strict
  no issues in 287 source files, pytest 2068 passed and 4 skipped (the two charts' rendering, which needs
  Helm), cargo test passed, make gen with no drift. Pipeline runs 49617047701 (push) and 49617058436 (pull
  request #76), both success
- 2026-12-15, pull request #75's pipeline: 49615260282 (pull request) success; 49615225969 (push) failed at
  tests/test_process.py::test_the_agent_host_serves_the_bus_the_authority_service_and_the_operator_together,
  the termination's confirmation awaited as the agent topic's last message while the gate's result, run
  slowly on the runner, came after it, and passed when run again (attempt 2). The registry leaves a gate's
  result of a terminated instance; the test's wait follows next
- 2026-12-15, branch item-1.13-service (stacked on item-1.11-records): the two schemas of schemas/eval and the
  configuration's evaluation first, make gen, the chart's values schema written again; then the service, the
  registry's report through its relay, the report among the agent families, the process and the routes.
  tests/test_eval_service.py -> 14 passed: the report of a window from the logs, of the generation held, with the
  objectives and the authority, published on the agent's topic to the hosting domain and kept; the authority
  changes; a promotion decided where every criterion holds, the decider evaluation, and none again before the
  new state held a whole window; the criteria that do not hold, a window shorter than the criteria's since the
  last transition, a window beyond the logs' span and the registry's refusal kept among them; what evaluation
  does not evaluate refused and a round's instances; a report the bus does not take; the registry reporting the
  generation it holds alone; the report whole on the bus, with its nulls; the evaluations kept;
  test_fw_9_5_a_promotion_raises_the_copy_one_state_up_to_its_ceiling_and_only_where_every_criterion_holds over
  generated states, ceilings, outcomes, objectives and faults. tests/test_aiml.py: the readers of the configured
  domains, the HTTP routes with their refusals and a domain without evaluation, the declared objectives fetched
  once per hash and another hash refused, a reader that lost the stream layer reading again. 23 mutations each
  fail a test: any state evaluated, any generation, the unresolved submissions left out, every generation's
  outcomes, the last transition ignored, the logs' span ignored, a promotion decided where a criterion fails,
  the registry's refusal raised, another decider, the latest left unkept, one more evaluation kept, the admission
  among the changes, the report's nulls dropped, the first transition taken for the last, any generation
  reported, the report addressed to the AI/ML domain, the bus's payload without its nulls, the descriptor
  fetched each time, another hash taken, the outcome reader on the event stream, a reader stopping at a loss,
  the route's refusal raised, a route without evaluation. The AI/ML domain's image takes services/eval
  (its Dockerfile, its context and u6g-aiml's dependencies), which the image's import check found missing.
  make check -> pre-commit all hooks passed, mypy strict no issues in 290 source files, pytest 2087 passed and 4
  skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen with no drift. Pipeline runs
  49622031114 (push) and 49622044816 (pull request #77), both success
- 2026-12-15, branch item-1.10-gate-end (stacked on item-1.13-service): tests/test_gate.py ->
  test_a_generation_that_ended_while_its_gate_ran_takes_no_result, the AgentInstance deleted, replaced by
  generation 5 and Terminating during the first runtime check, each time no result recorded or published and
  the log saying why; tests/test_process.py's wait for the termination's confirmation among the DMO's messages
  after its request; u6g_eval.service's docstring says the demotion on divergence waits for the owner's answer.
  4 mutations each fail a test: the result published after the end, another generation taken, any phase but
  Running taken, an instance gone taken. make check -> pre-commit all hooks passed, mypy strict no issues in 290
  source files, pytest 2088 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test
  passed, make gen with no drift. Pipeline runs 49623258911 (push) and 49623270019 (pull request #78), both
  success
- 2026-12-15, branch item-1.15-otlp (stacked on item-1.10-gate-end): opentelemetry-sdk 1.45.2 and
  opentelemetry-exporter-otlp-proto-grpc 1.45.2 taken by the runtime's package (Apache-2.0, the owner's approval
  of 2026-12-13; with them opentelemetry-proto, opentelemetry-exporter-otlp-proto-common and
  opentelemetry-exporter-otlp-common 0.66b2, Apache-2.0), uv.lock and the four images' locks written again by uv
  export. tests/test_telemetry_export.py -> 3 passed against a Collector in the process (gRPC's
  TraceService and MetricsService of opentelemetry-proto): a cycle's span and the loop's counter reach it with
  the service's name and the instance as their resource; a trace started in the process follows the ratio
  0.0 and one that continues a sampled remote trace is kept; an export without its endpoint or with the ratio
  1.5 refused. tests/test_runtime_image.py: the entrypoint exports to its configuration's endpoint at its ratio,
  the service u6g-ae with the instance's attributes and latency class, installs the export and stops it at its
  end; a configuration refused exports nothing. 8 mutations each fail a test: every trace sampled, a remote
  parent's decision ignored, the instance's attributes left out of the resource, an empty endpoint taken, a
  ratio beyond one taken, TLS toward a plain Collector, the export left uninstalled, the export left running.
  make check -> pre-commit all hooks passed, mypy strict no issues in 291 source files, pytest 2091 passed and 4
  skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen with no drift. Pipeline runs
  49624656556 (push) and 49624667075 (pull request #79), both success
- 2026-12-15, branch item-1.15-aiml-export (stacked on item-1.15-otlp): the configuration's telemetry first
  (endpoint and sampling, both required), make gen, the chart's values schema written again with
  networkPolicy.egress.collector, required and non-empty, and the policy's rule; then evaluation's gauges and the
  process's export. tests/test_eval_service.py ->
  test_the_dashboards_gauges_hold_each_instances_latest_status_and_state: u6g_objective_status with the kpi and
  the status atRisk and u6g_assurance_state with the state restricted, 1 each, with the instance and its domain,
  through a meter read in memory. tests/test_aiml_chart.py: the Collector's rules required and non-empty,
  rendered between the descriptors' and the store's (the rendering in the pipeline, which has Helm);
  tests/test_aiml.py's configurations name their telemetry. 5 mutations each fail a test: the state given as an
  objective's status, the assurance state without its state, the instance given as its domain, the Collector's
  rules optional, the Collector's rules empty. make check -> pre-commit all hooks passed, mypy strict no issues
  in 291 source files, pytest 2092 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test
  passed, make gen with no drift. Pipeline runs 49625895814 (push) and 49625910536 (pull request #80), both
  success
- 2026-12-15, branch item-1.15-agenthost-export (stacked on item-1.15-aiml-export): the chart's values schema
  written again with networkPolicy.egress.streamLayer and networkPolicy.egress.collector, required and
  non-empty, and the policy's rules; then the copies' states, the gauge and the process's export.
  tests/test_copies.py -> test_the_dashboards_gauge_holds_the_state_of_each_copy_held: u6g_authority_state 1
  for the copy the host's record raised and for another the cluster's events added, the first one's state
  changed by an event and the other gone once deleted, an event without its spec left, through a meter read in
  memory. tests/test_operator.py: the operator's events of an AuthorityCopy give its generation and state, and
  its deletion removes them. tests/test_agenthost_chart.py: the stream layer's and the Collector's rules
  required and non-empty, rendered after the descriptors' (the rendering in the pipeline, which has Helm). 6
  mutations each fail a test: a deleted copy kept, an event without its instance taken, the host's own change
  left out of the states, every copy given one state, the two rules optional, the operator's events left
  unread (the last one survived until the operator's test read the states). make check -> pre-commit all hooks
  passed, mypy strict no issues in 291 source files, pytest 2093 passed and 4 skipped (the two charts'
  rendering, which needs Helm), cargo test passed, make gen with no drift. Pipeline runs 49627970632 (push)
  and 49628019641 (pull request #81) failed at tests/test_agenthost_chart.py::
  test_the_chart_refuses_what_it_cannot_serve, which counted the policy's egress rules as three, the rendering
  running only in the pipeline: the count is five with the stream layer's and the Collector's rules; with the
  count, pipeline runs 49631533546 (push) and 49631546561 (pull request #81), both success
- 2026-12-15, branch item-1.15-fabric-export (stacked on item-1.15-agenthost-export): tests/test_mediator.py
  -> test_the_settings_name_every_field with the telemetry, each of ten spoils refused (the telemetry, its
  endpoint or its sampling missing, an unknown field, an endpoint without its scheme or with a path, a ratio
  of 1.5, of -0.1, true or a string); test_the_endpoint_exports_its_telemetry_while_it_serves: the export to
  the settings' Collector at their ratio as the service u6g-fabric with the domain, installed before serving
  and stopped when serving ends in a failure;
  test_the_fabrics_dashboard_reads_its_verdict_latency_registrations_and_faults: the verdict latency per mode
  with the verdict's kind, a dry run's left out, 1 for each registration with its generation until it retires,
  two faults of scopeExceeded counted for their instance, through a meter read in memory. 17 mutations each
  fail a test: the verdict's kind replaced, the mode left out, the instance given as the endpoint's domain, a
  dry run's latency recorded, a registration's value given as its generation, its generation left out, every
  fault counted once, the fault's kind left out, one registration kept, any endpoint taken, any ratio taken, a
  boolean ratio taken, an unknown telemetry field taken, the export left uninstalled, the export left running,
  the ratio left out, another service's name. make check -> pre-commit all hooks passed, mypy strict no issues
  in 291 source files, pytest 2095 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo
  test passed, make gen with no drift. Pipeline runs 49631590804 (push) and 49631608152 (pull request #82),
  both success
- 2026-12-15, branch item-1.15-fabric-dashboard (stacked on item-1.15-fabric-export):
  tests/test_telemetry_export.py -> test_a_histogram_in_seconds_has_buckets_of_seconds: the capability's
  latency of 3 ms exported with the bounds of u6g.telemetry.SECONDS and counted between 2.5 and 5 ms, a
  histogram of bytes with the SDK's bounds, through a Collector in the process. tests/test_observability.py ->
  test_the_dashboards_read_what_the_platform_records: each Prometheus query of the three dashboards and their
  variables balanced and reading metrics the platform's code names, the fabric's reading the fabric endpoint's
  three; the fabric's dashboard among the titles. 7 mutations each fail a test: the view on milliseconds, no
  view, a bound left out, a metric the code does not name, a query unbalanced, another title, the faults under
  another name. make check -> pre-commit all hooks passed, mypy strict no issues in 291 source files, pytest
  2097 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen with no
  drift. Pipeline runs 49632797061 (push) and 49632844169 (pull request #83), both success
- 2026-12-15, branch item-1.15-holds-board (stacked on item-1.15-fabric-dashboard): tests/test_holds.py ->
  test_the_holds_board_reads_each_standing_hold_with_its_start_holder_and_agents: a manual hold affecting the
  reference agent and a held target on the board with their start, holder, kind, object, parameter where named
  and reason code, and the instances each affects; a released hold, one without its form and an event without
  a name left off; the deleted hold and the one being deleted gone; through a meter read in memory.
  test_the_operator_applies_a_hold_it_finds_and_releases_one_being_deleted: the board follows the operator's
  events of the Hold, on it with one agent affected, off it once deleted. tests/test_observability.py: the
  holds board's and the domain overview's queries read the agent host's gauges. 9 mutations each fail a test:
  a deleted Hold kept, a released one taken, one without its form taken, the agents affected left at zero, the
  start given in hours, the holder without its role, the parameter left out, the kind given as the reason
  code, the operator's events of the Holds left unread. make check -> pre-commit all hooks passed, mypy strict
  no issues in 291 source files, pytest 2098 passed and 4 skipped (the two charts' rendering, which needs
  Helm), cargo test passed, make gen with no drift. Pipeline runs 49634467303 (push) and 49634527980 (pull
  request #84), both success
- 2026-12-15, branch item-1.15-logs (stacked on item-1.15-holds-board): tests/test_telemetry_export.py ->
  test_a_log_record_reaches_the_collector_with_the_trace_and_span_of_its_call: an INFO and a WARNING record
  made in a span reach a Collector in the process, through the export's shutdown, with the span's trace and
  span, the severities 9 and 13, the logger's name and the service's resource; a DEBUG record and the SDK's
  own stay out. test_install_puts_the_handler_on_the_root_logger_and_shutdown_takes_it_off: install sets the
  three providers and puts the handler on the root logger at INFO; the shutdown takes it off. The tests run
  with DeprecationWarning as an error. 8 mutations each fail a test: the handler at DEBUG, the SDK's records
  taken, a WARNING given INFO's severity, the handler left off the root logger, the handler left on after the
  shutdown, the logger provider left unset, the logger's name under another key, the logs left unexported at
  the shutdown; a context passed empty proved equivalent (the SDK takes the current one), so the handler
  passes none. make check -> pre-commit all hooks passed, mypy strict no issues in 291 source files, pytest
  2100 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen with no
  drift. Pipeline runs 49635895589 (push) and 49635930646 (pull request #85), both success
- 2026-12-15, branch item-1.15-agent-alerts (stacked on item-1.15-logs): tests/test_gate.py ->
  test_the_alerts_count_each_gate_recorded_by_outcome_and_each_failed_one_by_its_check: a gate failed at the
  controller check and one passed at full authority, each counted by its outcome, the failed one by its check,
  with the instance, its domain and generation. tests/test_demotion.py ->
  test_the_alert_counts_each_lowering_by_its_trigger_and_state: five faults reduce the authority and twenty
  suspend the agent, each lowering counted once by trigger and state, a binding fault counting nothing.
  tests/test_observability.py -> test_the_alerts_read_what_the_platform_records: every alerting rule reads
  metrics the platform's code names, the gates' and demotions' alerts the agent host's counters; the holds
  board reads its three. 9 mutations each fail a test: every gate given the outcome failed, the failed check
  left out, the instance given as its domain, a failure counted for every gate, the trigger given as its
  reason code, every lowering given the state suspended, the generation left out, an alert on a metric the
  code does not name, twice. make check -> pre-commit all hooks passed, mypy strict no issues in 291 source
  files, pytest 2103 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test passed,
  make gen with no drift. Pipeline runs 49637341768 (push) and 49637389729 (pull request #86), both success
- 2026-12-15, branch item-1.15-fabric-span (stacked on item-1.15-agent-alerts): tests/test_mediator.py ->
  test_the_endpoints_span_of_a_submission_joins_the_trace_the_mediation_client_sends: over gRPC, a submission
  made by u6g.de.transport.GrpcFabric in a span is the parent of the endpoint's u6g.fabric.submit, in its
  trace, with the endpoint's domain and mode, the instance, generation 4, the verdict allow and its reason
  code; one made outside any span starts a trace of its own; a refused one carries GEN-STALE. The test context
  in process gives the call's metadata, and tests/test_eval_verdicts.py passes one. 6 mutations each fail the
  test: the client's context left out, the endpoint's extraction left empty, the refusal's reason left out,
  the verdict given as its reason code, the endpoint's domain left out, another span name. The first make
  check stopped in tests/test_kit.py: the kit's fabric in process (u6g_cli.harness.platform) gave its calls a
  context without their metadata, and the replay waited on the error without end; its context now carries the
  trace context current at the call, as the gRPC client sends it, and the kit's tests pass. That an error of
  the fabric's client other than a refusal or silence stalls the kit's replay is a finding to look into. make
  check -> pre-commit all hooks passed, mypy strict no issues in 291 source files, pytest 2104 passed and 4
  skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen with no drift. Pipeline
  runs 49641103256 (push) and 49641131789 (pull request #87), both success
- 2026-12-22, branch item-1.15-hold-review (stacked on item-1.15-fabric-span), in the cloud workspace made
  again (uv sync, cargo fetch, the hooks, buf 1.76.0 from npm, make check: 2104 passed and 4 skipped on
  item-1.15-fabric-span): the resource definitions and the chart written again. tests/test_holds.py ->
  test_a_hold_without_its_form_is_refused_with_every_problem: a manual hold without its review interval, with
  P1M (no fixed length) or PT0S, and a held target naming one, each refused with its problem;
  test_the_holds_board_reads_each_standing_hold_with_its_start_holder_and_agents: the manual hold's review of
  eight hours on u6g_hold_review_seconds, the held target without one. tests/test_observability.py:
  U6GManualHoldOverdue reads the start and the review, and the board its four metrics.
  tests/test_agenthost.py: the Hold's fields with reviewInterval. 5 mutations each fail a test: the manual
  hold's review left unchecked, a review of zero taken, a review on another kind taken, the review given as
  zero, a review read where a hold names none (the last one survived until the board's test saw the held
  target first). make check -> pre-commit all hooks passed, mypy strict no issues in 291 source files, pytest
  2104 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen with no
  drift. Pipeline runs 51017784760 (push) and 51017854353 (pull request #88), both success
- 2026-12-22, branch item-1.13-kpi-samples (stacked on item-1.15-hold-review): make gen for the KPI's samples
  and the evaluation's plans, and the AI/ML domain's chart written again. tests/test_eval_samples.py, 5 tests:
  a record read as its metric and observation, and the records refused (not JSON, no metric, no window end, an
  empty object, a value of true or of text, a time without its offset); the log's repeats, its span by a
  moving wall clock and its window (start, end]; each formation, an object without its plan and a formation of
  another name refused; the reader's counts;
  test_fw_9_5_availability_is_one_minus_the_unavailable_share_and_a_second_more_never_raises_it over generated
  samples. tests/test_aiml.py: the readers of each domain's four streams;
  test_the_sampled_objectives_take_the_samples_their_kpis_name_from_the_scopes_objects, the capacity ratio
  met, at risk and not met from the scope's objects, an object beyond the scope left out, unknown for an
  object without its plan, for the versions 1.0.0 and for availability bound at instantiation;
  test_a_plan_given_twice_is_refused. 9 mutations each fail a test: availability without its complement, the
  plan multiplied, the window's ends swapped, a repeat taken, true taken as a number, an observation past the
  span taken, the plans looked up by the versioned reference, the observation stream left unread, a plan given
  twice taken. make check -> pre-commit all hooks passed, mypy strict no issues in 293 source files, pytest
  2111 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen with no
  drift. Pipeline runs 51022382568 (push) and 51022434738 (pull request #89), both success
- 2026-12-22, branch item-1.15-platform-health (stacked on item-1.13-kpi-samples), the metrics' names of the
  exporters taken from their projects' documentation and examples (A-48 to A-52). tests/test_observability.py:
  test_names_in_finds_every_metric_of_a_query, the metrics of a query left once its strings, matchers, ranges,
  groupings, functions and keywords are out;
  test_the_platform_health_reads_the_platform_and_the_exporters_it_lists, its six metrics of the platform and
  the exporters' metrics each listed, every listed metric read by the dashboard or a rule, each assumption in
  the register; every dashboard's other metrics listed; the recording rules of the clocks reading the chrony
  and PTP metrics and the capabilities' invocations; U6GClockOffset reading the offset and the bound; the
  node's Collector scraping the annotated pods of its node. 12 mutations each fail a test: a Kafka metric
  renamed in the dashboard, a listed metric dropped, a metric listed and unread, the root delay left out of
  chrony's bound, the bound read from an unrecorded metric, the alert reading an unrecorded offset, the scrape
  left out of the metrics pipeline, every pod kept, an assumption renamed, and three faults of the name reader
  (groupings, partial names, matchers). make check -> pre-commit all hooks passed, mypy strict no issues in
  293 source files, pytest 2113 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo test
  passed, make gen with no drift. Pipeline runs 51027078103 (push) and 51027085692 (pull request #90), both
  success
- 2026-12-22, branch item-1.5-model-gateway (stacked on item-1.15-platform-health): make gen for the model
  serving, the pin's model and serving and the site's settings, and the agent host's chart written again.
  tests/test_models.py, 7 tests: a hook's endpoint where the site's serving names one and the problems of one
  without, the registered model's name, the artifact's digest from its OCI reference or its custom property;
  the gate's digest of the version the endpoint names, read once, and none for another version, no versions,
  an unknown version or no record, two digests and a failed or absent serving refused; an inference to the
  pinned version as the logic sent it, its digest and latency, a response without a version taken, and the
  refusals of another version, another digest, a failed serving and an answer without JSON; Infer on the
  gateway socket, with PERMISSION_DENIED, INVALID_ARGUMENT, UNIMPLEMENTED, FAILED_PRECONDITION and
  UNAVAILABLE; the settings check, the embedded reference passing; the entrypoint giving and closing the
  served models; test_fw_9_3_the_model_check_and_each_inference_hold_to_the_pinned_version_and_digest over
  generated versions and digests. tests/test_agenthost.py: a served hook taking the site's model serving, and
  its two refusals; tests/test_realization.py: the engine pod's reach of the feature store and the model
  serving; tests/test_process.py: the site's model serving without its reach refused; tests/test_features.py:
  Infer of a capability without served models and the combined gateways. 22 mutations each fail a test, among
  them the embedded hooks given endpoints, every version taken at the gate, the digests read each time, a
  report artifact's digest taken, another version or digest answered, the unversioned path, a call without its
  deadline taken, the pin refusal answered as unavailable, the agent host writing embedded or leaving the
  serving out, and the reach and the site's check left out (the embedded skip of the settings check survived
  until the test passed the embedded reference through it). make check -> pre-commit all hooks passed, mypy
  strict no issues in 295 source files, pytest 2124 passed and 4 skipped (the two charts' rendering, which
  needs Helm), cargo test passed, make gen with no drift. Pipeline runs 51032477555 (push) and 51032528265
  (pull request #91), both success
- 2026-12-22, branch item-1.13-divergence (stacked on item-1.5-model-gateway): make gen for the evaluation's
  demotion. tests/test_eval_service.py:
  test_an_objective_missed_over_a_whole_window_lowers_the_copy_one_state_by_the_registry, from closedLoopFull
  to closedLoopReduced with the cause and the reason code, nothing more within the window that began before
  the change, advisory after the next whole window, and nothing below advisory;
  test_met_at_risk_and_unknown_objectives_lower_nothing_and_a_refusal_is_kept; the promotion's property test
  seeing the demotion of an objective not met above advisory; and
  test_fw_9_4_divergence_lowers_one_state_per_whole_window_and_no_lower_than_advisory over generated states,
  statuses and changes. 7 mutations each fail a test: every objective short of met taken as missed, a demotion
  from advisory, a window across the last change taken, two states down, the demotion left out, the reason
  code left out of the evidence, a refusal recorded as a demotion. make check -> pre-commit all hooks passed,
  mypy strict no issues in 295 source files, pytest 2127 passed and 4 skipped (the two charts' rendering, which
  needs Helm), cargo test passed, make gen with no drift. Pipeline runs 51059062613 (push) and 51059074028
  (pull request #92), both success
- 2026-12-23, branch item-1.11-image-signatures (stacked on item-1.13-divergence).
  tests/test_admission_images.py, 3 tests: an image by its digest naming its repository, its signature's tag
  and its payload, and a payload of another digest, repository or type naming nothing; admission refusing at
  the image's artifact an image without a signature, signed by an unregistered key, by a key of another
  publisher or for another image, and taking one signature that verifies among others;
  test_fw_3_5_16_an_image_is_signed_only_by_its_own_publisher_over_its_own_digest over generated keys, digests
  and repositories. tests/test_admission.py: the OCI registry's descriptors with their images signed there as
  cosign pushes them, admitted, and refused for an image without a signature manifest and an image in another
  registry; the descriptors' stand-in signing the reference images with a key of their publisher. 10 mutations
  each fail a test: the payload's type unread, its repository unread, the payload's image unchecked, a failed
  signature taken, the keys of every publisher taken, an unsigned image taken, the images after the first
  unread, an image of another registry read, the manifest read by the image's digest, no keys given. make
  check -> pre-commit all hooks passed, mypy strict no issues in 297 source files, pytest 2130 passed and 4
  skipped (the two charts' rendering, which needs Helm), cargo test passed, make gen with no drift. Rebased on
  #93 (the decision entry of another session), the log's two ends kept
- 2026-12-23, branch item-1.11-publish-images (stacked on item-1.11-image-signatures, moved there from
  item-1.11-argo-workflow by the owner's word on Argo). #94's last push (13eaa06): pipeline runs 51296134890
  (push), 51296139720 and 51296141699 (pull request #94), all success. tests/test_descriptor_images.py, 5
  tests: each image signed with the publisher's key in its signature manifest as cosign signs it, and a
  descriptor so signed and published admitted over the OCI registry by admission's fetch; published again,
  each image left, a signature of another key standing beside, the publisher's signature over another image's
  payload taken for none, the configuration listing the layers; the images signed with the registry's
  credentials in their own repositories; refused with the image's pointer and nothing pushed: an image of
  another registry, one not in its repository, an artifact without a digest, a key the trust store does not
  register for the publisher, a signer the trust store's key does not verify;
  test_fw_3_5_16_what_publish_signs_verifies_at_admission_with_the_publishers_keys_alone over generated
  repositories and digests. tests/test_registration.py: u6g publish over TCP with --key, its four images in
  the registry, signed at the first run and left at the second. tests/test_admission.py pushes its signatures
  with u6g_catalog.cosign. 14 mutations each fail a test: another registry's image taken, an absent image
  taken, a signature over another image's payload kept, a signature the key does not verify pushed, nothing
  pushed, the images signed already uncounted, any key of the publisher taken, the images after the second
  unchecked, the manifest's layers replaced, the configuration's layers left out, the payload's repository
  unread, every manifest taken as present, another repository's client without the credentials, publish
  without the images' signatures. On the branch before its move: pipeline runs 51306023326 (push) and
  51306066553 (pull request #96), both success. make check on the moved branch -> pre-commit all hooks passed,
  mypy strict no issues in 300 source files, pytest 2135 passed and 4 skipped (the two charts' rendering,
  which needs Helm), cargo test passed, make gen with no drift
- 2026-12-24, branch claude/decision-framework-conformance (records only): pull request #96's pipeline on its
  moved branch, run 51310714187 (push of fbb26eb) -> success. The approvals and the work built read against
  [FW] v8 (T23_D24_Complete_v8.docx) and the specification: the departures the decision log of the day lists
- 2026-12-24, branch item-1.11-identity-at-realization: make check -> pre-commit all hooks passed, mypy strict
  no issues in 301 source files, pytest 2149 passed and 4 skipped (the two charts' rendering, which needs
  Helm), cargo test passed, make gen with no drift. 22 mutations of the assignment, 21 killed: the digest
  without the sender, the readable part unshortened, the label's length unchecked, a feasibility request
  naming an instance taken, a feasibility answer naming half its assignment taken, admission's checks of the
  identity's descriptor, of the first generation and of an answer without an identity, the grant's subject
  fixed, the record without the identity, the answer's assignment dropped, the request's correlation
  unprefixed, the feasibility request's key and correlation unchecked, the identity assigned to another
  request, generation 4 assigned, the instantiation's instance unchecked, the answer's correlation dropped,
  the grant's reference and subject unchecked, the AgentInstance's name unchecked; the one left, the fabric's
  registration at generation 1, is the same program while admission refuses any other first generation
- 2026-12-24, branch item-1.5-model-endpoint: make check -> pre-commit all hooks passed, mypy strict no issues
  in 301 source files, pytest 2163 passed and 4 skipped (the two charts' rendering, which needs Helm), cargo
  test passed, make gen with no drift. 27 mutations of the endpoints, 26 killed: the runtime's endpoints
  matched by the model's name, its model or digest unchecked, its settings check dropped, the gateway's served
  name fixed (killed by a test added that names another endpoint), the resolver's endpoints matched by the
  model's name, its digest unchecked, an endpoint of a hook the logic serves taken, endpoints given before the
  domain raises them, the site's registry unchecked, the tree's model endpoint instantiated by the DMO, the
  pod's reach of the serving dropped, the request's endpoints dropped at realization and on the bus,
  admission's served hooks dropped, its refusal without a model serving, the instantiation's endpoints
  dropped, the stand-in's name per instance, its digest and its refusal, the process's servers, and the five
  checks of TEC-04; the one left, the resolver writing the request's endpoints where it writes the matched
  ones, is the same whenever the resolution holds. Pull request #98's pipeline, runs 51565749649 (push) and
  51565755485 (pull request #98) -> success
- 2026-12-24, branch item-1.1-generation-fence: make check -> pre-commit all hooks passed, mypy strict no
  issues in 302 source files, pytest 2167 passed and 4 skipped (the two charts' rendering, which needs Helm),
  cargo test passed, make gen with no drift. 23 mutations of the fence, 22 killed: the records' older bound
  loosened, the refresh skipped, a generation below the refreshed record taken, the record moved back,
  refreshes run apart, a refresh's answer dropped, the configuration's records a generation low, the ingress's
  fence dropped, the process's records unused by the pipeline, a binding without its record's generation
  taken, each record's generation taken from the set's, the client's sets moving no record, the client's
  refresh untaken, the process's refresh unasked, the transports' own filters of the generation (killed by a
  test added that sends a stale message over a direct binding), the stream's, the stale intent answered by a
  receipt (killed by a test added), the subscription's and the probe's generation unchecked (the probe's
  killed by a test added), the agent host's record generation and the refresh's generation fixed, the
  refresh's form unchecked; the one left, the records left out of the process's bindings client, is the same
  program within an agent, whose realized sets hold the configuration's generation. Pull request #99's
  pipeline, runs 51574492270 (push) and 51574510851 (pull request #99) -> success
- 2026-12-24, branch item-1.9-generations-apart: make check exit 0 twice (pre-commit all hooks passed, mypy
  strict no issues in 302 source files, pytest 2170 passed and 4 skipped, cargo test passed, make gen with no
  drift); the property test naming [FW] 9.6.1 over generated pairs of generations, and tests of two instances
  of one descriptor in one namespace, a release restoring the copies of two generations, a probe dialling its
  own generation, the realization taking over its AgentInstance and the stale checks against another
  instance's newer generation; 26 mutations, 24 killed, six of them after those tests were added, one
  equivalent (the instance's label beside the record's name, which names the instance) and one the
  termination's check of the newest generation, which the code keeps as before; pull request #100's pipeline
  runs 51586028408 (push) and 51586042773 (pull request #100), both success
- 2026-12-24, branch item-1.14-staged-registration: make check exit 0 twice (pre-commit all hooks passed, mypy
  strict no issues in 302 source files, pytest 2175 passed and 4 skipped, cargo test passed, make gen with no
  drift); the property test naming [FW] 9.6.1 over generated registrations, retirements, submissions and dry
  runs, four scripted tests, and the two-generation property test of #101 checking the fabric calls of each
  termination; 14 mutations, 13 killed, one of them after the test of the generations below a withdrawn
  replacement was added, and one showing a redundant fold, which the code dropped; pull request #101's
  pipeline runs 51598460153 (push) and 51598480357 (pull request #101), both success
- 2026-12-24, branch item-1.9-gated-switch: make check exit 0 twice (pre-commit all hooks passed, mypy strict
  no issues in 302 source files, pytest 2179 passed and 4 skipped, cargo test passed, make gen with no drift);
  the property test naming [FW] 9.6.1 over generated realizations and terminations, the replacement's exchange
  and refusals in tests/test_lifecycle.py and the rule beside one generation in service in
  tests/test_realization.py; 14 mutations, all killed, one of them after the test of a single incumbent being
  terminated was added; pull request #102's pipeline runs 51602624533 (push) and 51602629751 (pull request
  #102), both success; these records followed in a commit of their own, their script having stopped before the
  first commit
- 2026-12-24, branch item-1.9-handover-switch: make check exit 0 twice (pre-commit all hooks passed, mypy
  strict no issues in 302 source files, pytest 2182 passed and 4 skipped, cargo test passed, make gen with no
  drift); the property test naming [FW] 9.6.1 over generated records of the two generations and the scripted
  tests of the switch and of a failed replacement in tests/test_lifecycle.py; 9 mutations, all killed; pull
  request #103's pipeline runs 51608100014 (push) and 51608104203 (pull request #103), both success
- 2026-12-27, branch item-1.11-replacement-admission: make check exit 0 twice (pre-commit all hooks passed,
  mypy strict no issues in 302 source files, pytest 2186 passed and 4 skipped, cargo test passed, make gen
  with no drift); the property test naming [FW] 5.4 over generated pairs of generations, the handover end to
  end with the agent host and the registry, and the refusals at feasibility in tests/test_admission.py; 11
  mutations, all killed; pull request #104's pipeline runs 51613428712 (push) and 51613433786 (pull request
  #104), both success
- 2026-12-27, branch item-1.12-generations-beside: make check exit 0 twice (pre-commit all hooks passed, mypy
  strict no issues in 302 source files, pytest 2191 passed and 4 skipped, cargo test passed, make gen with no
  drift); the property test naming [FW] 9.6.1 over generated reports and decisions of an incumbent and its
  replacement in tests/test_registry.py, the store's contract on both stores in tests/test_registry_store.py,
  a failed replacement followed by the next end to end in tests/test_admission.py, the next generation after a
  failed replacement and its repeat in tests/test_lifecycle.py, and evaluation through the handover in
  tests/test_eval_service.py; 17 mutations, all killed; pull request #105's pipeline runs 52123886465 (push)
  and 52123923992 (pull request #105), both success
- 2026-12-27, branch item-1.12-generations-beside, its second commit: make check exit 0 twice (pytest 2191
  passed and 4 skipped, mypy strict no issues in 302 source files, cargo test passed, make gen with no drift);
  the switch's test following the replacement's next record and its termination in tests/test_lifecycle.py; 2
  mutations of the topic's reading, both killed
- 2026-12-27, branch item-1.9-restart-generation: make check exit 0 twice (pre-commit all hooks passed, mypy
  strict no issues in 302 source files, pytest 2199 passed and 4 skipped, cargo test passed, make gen with no
  drift); the property test naming [FW] 3.11 end to end with the agent host and the registry over generated
  restarts that pass or fail their gates in tests/test_admission.py, the restart, its failures, a second ask
  and the refusals in tests/test_lifecycle.py, the runtime's ask in tests/test_copies.py and the registry's
  taking of a raised generation in tests/test_registry.py; 17 mutations, all killed; pull request #106's
  pipeline runs 52129536550 (push) and 52129572253 (pull request #106) on its first commit, both success
- 2026-12-28, branch item-1.9-restart-generation, the records of the lab: the lab's reports 0028 to 0032 and
  the first install's plan (to-laptop/0024) recorded, the owner's questions of 2026-12-28, and the lab's
  specifics replaced by placeholders; make check -> exit 0, 2199 passed, 4 skipped
- 2026-12-28, branch item-1.9-instance-status: the AgentInstance's status following its copy;
  tests/test_operator.py with seven new tests, two of them property tests, one naming [FW] 3.4.7 over
  generated interleavings with a termination; mutations m108 and m108b, 18 killed, one of them after a test of
  a copy followed once it or its AgentInstance is gone; make check -> exit 0, 2206 passed, 4 skipped
- 2026-12-28, branch item-1.9-instance-status, the owner's answers recorded: make check -> exit 0, 2206
  passed, 4 skipped

## Documents delivered
- UNITY-6G_Agentic_Implementation_v1.pptx, version 1, 2026-12-15, 92 slides on the UNITY-6G template, with its
  sources: the implementation as built, for the owner to grasp the work done and the work left, two to three hours
  to present: the platform's parts and code, the contracts, the runtime's stages, the four capabilities, the agent
  host and admission, the lab, the replay of the reference agent, what is left, and the open questions the owner
  settles before the consortium sees it. In the owner's Downloads; a starting point to update as the work ends
- UNITY-6G Agentic Framework — Implementation Specification, version 4.0, 2026-12-01, a shared doc of the
  owner's: one document of formats, interfaces, behaviour and practice, replacing [IMPL] 3.2 and the
  implementation guide 1.3; 29 sections and Annexes A (interfaces), B (runtime configuration), C (reason
  codes and conformance faults) and D (glossary and references); four drawings: the platform, the runtime's
  five stages, the authority states, the fabric's flow
- UNITY6G_Agentic_Implementation_Guide_v1.3.docx, version 1.3, 2026-11-26, 223 pages: the real TeraFlowSDN of
  the lab with a fault proxy where version 1.2 had a mock controller (Sections 19.6 and 19.9, Chapters 20, 22
  and 25, Annex G), the exact catalog (Sections 11.4 and 17.1, Table 17-1), the radio KPIs and the Monitoring
  System as the only path of the controller's telemetry to the Data Continuum (Section 5.6), the RFC 8561
  modulation identities in the examples, and the service models TeraFlowSDN's interfaces implement (RFC 8466
  and RFC 8299)
- UNITY6G_Agentic_Implementation_Guide_v1.2.docx, version 1.2, 2026-11-25: the real, emulated and simulated
  forms of each component per environment (Section 19.9), the connection to the components of others
  (Section 19.10), contract suites at the boundary (Section 20.7), OCUDU in the lab, the dependencies of the
  testbed (Section 22.3), the sizing of a development machine (Section 2.3)

## Questions for the owner
- 2026-11-22 The current file of [IMPL] version 3.2, whose Annex A gives the schemas of item 0.2 (guide
  Section 23.4, question 1) -> answered 2026-12-01: the specification 4.0 replaces [IMPL] 3.2 and carries its
  message catalog, envelopes and payload list (Annex A); whether the provisional contracts become its
  contracts is its proposal 5 (Section 29.3)
- 2026-11-25 The license of the platform's code, which the LICENSE file records (question 11) -> open
- 2026-11-25 The first tuple: transport link assurance, the guide's reference agent, or a contributed logic
  of the owner's choice -> open; link assurance assumed
- 2026-11-25 Whether the reference implementation of the IDMO and the DMOs runs in containers (question 12)
  -> open
- 2026-11-25 Emulators in the lab for many UEs, radio units and radio channels (question 13) -> open
- 2026-11-26 The config rules of the radio-link parameters in the TeraFlowSDN driver of the radios -> answered
  by the driver's README in the fork: /interface[name=<if>]/radio with tx_power_dbm, frequency_mhz,
  channel_bandwidth_mhz, atpc_enabled and the others, and /interface[name=<if>]/acm with min_modulation,
  max_modulation and adaptive_enabled
- 2026-11-26 How the transport adapter learns the interface version of TeraFlowSDN, which the tfs-api does
  not report -> answered 2026-12-02 by the decision log: the fault proxy reports the release the build carries at
  GET /u6g/version, with the northbound image's revision from tfs-build-info
- 2026-11-26 The category of the reason codes of the runtime's own stages (GEN, ING, PRE, POST, MS, AE):
  [FW] Section 3.6 names decision, mediation, actuation and lifecycle -> answered 2026-12-01: the owner left it
  to the implementation, which adds the category runtime (decision log)
- 2026-11-26 The UNITY-6G KPIs that kpi/link-availability and kpi/link-capacity-ratio serve, named
  Availability and Capacity for now -> open
- 2026-11-26 The route into the lab server, whose SSH key is on the owner's laptop: a GitHub Actions runner on
  the server tied to a private repository, or work through the laptop -> the laptop, the owner's choice;
  taking over a computer leaves terminals click-only, so the owner runs a read-only probe (a probe script in
  the laptop's Downloads) and the output comes back through the Downloads folder -> answered 2026-11-26: a
  Claude Code session on the laptop does the work on the server, and the two sessions exchange messages
  through Downloads/u6g-handover
- 2026-11-26 [IMPL] version 3.2, for Annex B, whose fields the exact catalog follows -> answered 2026-12-01
  by the specification 4.0, which replaces it
- 2026-11-26 Which features of the radio driver were exercised on the MultiHaul MH-T261: the portfolio marks the
  product's API as checked, and the catalog marks an entry verified only for what was exercised; until then
  every device-dependent entry is provisional -> open
- 2026-11-26 What the radio driver does at ddd4aaf that departs from the standards or the catalog's meaning,
  to fix in the fork -> open:
  - its RFC 8561 view uses a radio-performance container and selected-cm where RFC 8561 has the
    carrier-termination leaves and actual-tx-cm, and it bundles reduced copies of the two modules;
  - on MultiHaul TG, the maximum modulation becomes link-distance (Normal when the value contains 12), the
    minimum is left unset, the transmit power in dBm is written as a power index clamped to 6..31;
  - the capacity KPI reports the product's nominal maximum where the device reports no active link;
  - the adaptive modulation limits cannot be read back through the controller
- 2026-11-25 The permitted depth of conditions, which [FW] Section 3.5.18 leaves to [IMPL]: three levels of
  groups assumed, a single comparison being depth 0 -> open
- 2026-11-25 The protos of Annex F keep their names as written, and buf lint leaves out five naming rules of
  STANDARD; the alternative is the STANDARD names (prefixed enum values, ConflictFabricService, SubmitRequest)
  before contributors build on them -> open; kept as written
- 2026-11-30 [IMPL] 3.2 predates [FW] v8 and the rulings since: it is IDMO-centred (the IDMO named about 400
  times, the AI/ML domains 8), where [FW] v8 hosts the global agents in the AI/ML domains and narrows the
  service-based management bus to service intents and domain control; its agent self-reports have no
  counterpart in [FW] v8. Bring it to a version aligned with [FW] v8 and the platform, or keep it as a reference
  where it agrees with [FW] v8 -> answered 2026-12-01: a new specification replaces [IMPL] 3.2 and the guide
  1.3 and carries everything needed from them (decision log)
- 2026-11-30 DEVICEDRIVER_CERAGON = 22 collides with upstream TeraFlowSDN v8.0.0 (22 = NETCONF_OC_PLUGGABLE):
  renumber at the fork's rebase onto v8, which changes every image -> open
- 2026-11-30 How an Analytics Engine emits that no insight is available: [IMPL] 3.2 says insight_unavailable is
  emitted, without its form, and the guide's insight envelope has no field for it. The runtime publishes nothing,
  reports the situation with its reason code, and the consumer finds the insight unavailable from the flow's
  freshness; the codes AE-THIN-INPUT, AE-STALE-INPUT, AE-MODEL-UNAVAILABLE and AE-DRIFT extend the AE- family
  and enter the catalog in the category runtime -> proposal 2026-12-01, for the owner's approval: the runtime
  publishes an unavailable insight, with no payload and with its reason and the time it holds until, one per
  subject on the same flow, at the change and again at each freshness interval; the consumer applies its
  declared behavior for unavailable insight at once, and freshness stays the backstop for an engine that is down
- 2026-11-30 The lab's stream layer: a single-node Kafka in u6g-aeros (the image already approved, about 0.5 CPU
  and 1 GiB), one topic per domain keyed on object and metric -> open, with the laptop session's plan for step 6
- 2026-12-01 The proposals of the specification 4.0, Section 29.3, for the owner's approval: (1) the unavailable
  insight (the question of 2026-11-30 above); (2) the names of the agent-support module's messages,
  GlobalAgentRegistration, GenerationRequest, DelegationRequest, DelegationResult, DelegationActivation,
  DelegationWithdrawal and DelegationReport; (3) FAB-AWAITING-CONFIRMATION for a resolution awaiting human
  confirmation at the deadline, replacing [IMPL] 3.2's mediation.awaiting_confirmation; (4) a silent resolver
  ends the call with DEADLINE_EXCEEDED and FAB-RESOLVER-TIMEOUT, which the runtime handles as an unresolved
  conflict; (5) the provisional contracts below become the contracts of the specification, and the list
  closes -> deferred by the owner on 2026-12-02 to the specification's publication
- 2026-12-01 Whether a snapshot of the specification goes into this repository, which is public, so that coding
  agents can read it beside the code, or stays in the shared doc alone -> answered on 2026-12-02: it stays in
  the shared doc until the specification is published, when the work is done
- 2026-12-01 The Analytics Engine of the example refuses most of its inputs as stale (found by the reference
  run, item 1.8): the freshness of the flow obs-links, PT2S, bounds the greatest age of an event time over the
  whole input set (Sections 10.1 and 10.2), and the input set holds the windows of 10 s and the errored seconds'
  windows of 60 s, so that after the first minute the agent forecasts at the minute's boundaries alone (898 of
  932 inputs refused on the reference replay). Choices: (a) the staleness of an observation counts from the end
  of its next window, so that a window is fresh until its successor is due; (b) the descriptor declares the
  freshness per metric or per window; (c) the example's freshness becomes PT62S; (d) as it stands -> deferred by
  the owner on 2026-12-02 to the specification's publication; the code keeps (d) until then. Since 2026-12-15
  the reference agent's input set holds windows of 10 s alone: it forecasts each link at each window's close,
  and the inputs that arrive before the window's set is complete are refused as stale (826 of 902 on the
  reference replay)
- 2026-12-01 The change requests of work items 1.6, 1.7 and 1.4 in the decision log below: the decision,
  actuation and monitoring settings of the runtime configuration, the intent's approval reference, the record of
  a transaction in the state store, FlowService's VerifyRead, the new reason codes, and the rules each runtime
  settles where the specification leaves them open, for the owner's approval -> deferred by the owner on
  2026-12-02 to the specification's publication
- 2026-12-08 The agent's topic is deleted once every domain confirmed its deactivation (Sections 17.6 and 19.1),
  and the confirmation is published on that topic, so a requester that has not read it before the deletion loses
  it. Choices: (a) the topic stays for a grace period after the confirmation, or until the requester
  acknowledges it; (b) the confirmation goes on the domain's up topic as well; (c) as it stands -> open; the code
  keeps (c)
- 2026-12-08 Helm in this container: the chart's two rendering tests run in the pipeline, whose runners have
  Helm 3.21; here they skip, and a stand-in of Helm's rendering built from Go's standard library rendered the
  chart before the push. Choices: (a) Helm built here from its source through the Go module proxy, a download
  that waits for the owner's word with its size; (b) as it stands -> open
- 2026-12-08 The activation gate's checks that need the runtimes (Section 15.4: live observation, model,
  controller, verification path, rollback, the conflict binding's dry run, the feedback route and the correlated
  dry run) have no interface between the gate runner and the runtimes in the specification. Proposed: a call on
  each runtime's flow port that runs one check within its deadline and answers passed or failed with its evidence
  and reason code (GATE-...), the Actuator inhibited while the copy is admittedNotActive, and the correlated dry
  run begun by the gate runner at the Monitoring System under one trace -> approved as proposed by the owner's
  word of 2026-12-08 (decision log)
- 2026-12-08 Where the demotion thresholds are declared (Section 15.5, [FW] 9.4 "declared thresholds"): the
  descriptor, as the agent's own tolerances; the grant, as the admitting AI/ML domain's decision; or the domain's
  configuration. Proposed: the grant -> approved as proposed by the owner's word of 2026-12-08 (decision log)
- 2026-12-08 The message type of the signed authority records the registry's relay publishes on the agent's topic
  (Section 16.2), which Section 17.6's table does not list. Proposed: AuthorityRecord, its payload the record's
  compact JWS, which the enforced copy applies (u6g_agenthost.copies.apply_record) -> approved as proposed by the
  owner's word of 2026-12-08 (decision log)
- 2026-12-08 The approval service: the runtimes' side (ApprovalService, Recommend and WatchDecisions) and the
  approvers' side (GET /v1/recommendations, POST /v1/recommendations/{id}:approve and :decline, u6g approve),
  which Section 22 authenticates with OpenID Connect through Keycloak and authorizes with Rego policies. Whether
  the agent host takes OpenID Connect and the Open Policy Agent now, and which Keycloak the lab has -> open: the
  owner's go-ahead of 2026-12-08 takes the runtimes' side, built on 2026-12-11 (pull request #52); which
  Keycloak the lab has, and the approvers' side, wait
- 2026-12-09 The gate's outcomes between full and failed: [FW] 9.3.2 maps full, restricted, advisory and
  observation only to the first authority states, and check 5 caps the authority of an action that fails the
  verification path where it is declared unverifiable, but neither says which results lead to restricted,
  advisory or observation only, nor whether an experimental or extension agent enters at advisory by the gate
  (Section 22.11) when the descriptor names no conformance level. The gate runner gives a gate that passes the
  outcome its ceiling bounds and a gate with a failed check failed. Choices: (a) as it stands; (b) a failed
  verification path, where every failing action type is declared unverifiable, gives restricted; (c) a failed
  controller, verification or rollback check gives observation only, the observation having passed -> open
- 2026-12-08 How a runtime learns the bindings the binding manager realized for it: the realization writes the
  runtime configurations before it binds the flows (sequence 19.2, step 6), and a Binding's realization
  (status.realized: the stream, the endpoint or the subscription, Annex A.4) reaches no runtime, which holds no
  access to the cluster. Proposed: the AuthorityService gains WatchBindings, a stream of the capability's realized
  bindings, each with its kind, its endpoint or stream and its peer's identity, versioned like the authority
  snapshot, so that a binding re-realized reaches the runtime without a new generation -> approved as proposed by the owner's word of 2026-12-13 (decision log)
- 2026-12-13 A FlowMessage's payload: Annex A.1 has the Protocol Buffers form, which writes a document's
  timestamps and whole numbers again, so the digest a verdict binds no longer holds at the Actuator. The binding
  layer carries the document's JSON form, as the stream layer's records do (decision log, change request) ->
  approved by the owner's word of 2026-12-13 (decision log)
- 2026-12-13 The Decision Engine's current state of its targets (docs/design/runtime-process.md, open point):
  its runtime needs each target's control parameters and metrics. Proposed: it reads them through its agent's
  Monitoring System, by a read like VerifyRead on the Monitoring System's flow port, whose address the agent
  host writes into the Decision Engine's configuration as it writes the Actuator's read-back, the device
  state's adapter giving the control parameters' current values; else the domain's context broker, which needs a
  producer of the links' entities on the lab -> approved as proposed by the owner's word of 2026-12-13
  (decision log)
- 2026-12-13 The runtimes' SVIDs on a site: SPIRE gives a pod its SVID by a registration entry naming the
  capability's SPIFFE ID and the pod's selectors, and the agent host's Identities port keeps them in memory for
  now. Proposed: the agent host creates and deletes the entries through SPIRE's Server API (its entry service,
  written from SPIRE's published proto, Apache-2.0), as realization and termination do; else SPIRE's Controller
  Manager registers the agents' pods by their labels. Either needs SPIRE on the lab, which the laptop session
  would check read only with the owner's go-ahead -> approved as proposed by the owner's word of 2026-12-13:
  the agent host creates the entries through SPIRE's Server API, and the laptop session checks SPIRE on the lab
  read only (decision log; to-laptop/0018)
- 2026-12-13 The Rust runtime's image: the agent host's configuration requires platform.runtimeImages.rt, the
  image of the runtime of the real-time latency class, and that runtime is a library without an image yet, so
  the lab's values have none to name. Proposed: rt becomes optional; an agent host whose site names none
  answers a feasibility request of an agent of the real-time class infeasible, naming it, and refuses its
  realization the same way. A change of the agent host's configuration schema, the platform's own component
  -> approved as proposed by the owner's word of 2026-12-13 at 16:20 (decision log)
- 2026-12-13 The link state from TeraFlowSDN's device state: the northbound interface serves a device's config
  rules from the context, written once at AddDevice, so the RFC 8561 view and the sectors' state it serves are
  those of the device's addition; the device service's GetInitialConfig asks the driver, and even its view holds
  no operational state, the driver keeping the active links to itself. Proposed: the device state's adapter
  reads GetInitialConfig over gRPC, the catalog's source kind taking a new version that says so, and the fork
  adds each radio carrier's oper-status (ietf-interfaces, up while the driver holds an active link) to the RFC
  8561 view, the device service's image on the lab rebuilt later with the owner's go-ahead; the laptop
  session's read-only look at the lab's device state (to-laptop/0014, section 3) confirms it first -> approved
  as proposed by the owner's word of 2026-12-13 at 16:20, with the read-only look (decision log;
  to-laptop/0019)
- 2026-12-13 SPIRE's entry service, for the runtimes' registration entries: its definition from SPIRE's API
  (github.com/spiffe/spire-api-sdk at 29f7994, Apache-2.0): the entry service's entry.proto and the five type
  files it imports, with the licence, 31,960 bytes, taken as SPIFFE's workload.proto was -> approved by the
  owner's word of 2026-12-13 at 16:20 (decision log)
- 2026-12-13 The errored seconds of the reference agent: the Ceragon driver reports them once a 15-minute
  performance interval, stamped with its end, while the monitoring component's stream comes every second. In
  15-minute windows the Analytics Engine, whose input set is fresh only while every input is under 2 s old (the
  question of 2026-12-01, deferred), would forecast at the quarter hours alone, and the activation gate's live
  observation would wait for two closed windows, half an hour; in the 60 s windows of today it refuses most of
  its inputs already. Choices: (a) the reference agent's contract leaves the errored seconds out for now (its
  observation the received level, the MSE, the modulation order and the capacity from the monitoring component,
  and the link state from the device state), no logic reading them, until the platform counts a metric against
  its own period; (b) the errored seconds in 15-minute windows, with the freshness question and the counting of
  such metrics for loss and the gate settled now, by change requests; (c) as approved, the agent forecasting at
  the quarter hours. Proposed: (a) -> (a), approved by the owner's word of 2026-12-15, the modulation read from
  the device state (decision log)
- 2026-12-11 Which closures count as unverified outcomes for demotion (Section 15.5): the agent host counts the
  events whose reason code is ACT-UNVERIFIED, as the decision of 2026-12-08 has it, and the Actuator closes with
  that code each execution of an action type declared unverifiable, within its grant and the catalog's ceiling.
  A change the controller acknowledged and verification did not confirm closes acknowledgedUnverified with
  ACT-ROLLED-BACK once the rollback reverted it, or holds its target with ACT-HELD, and counts nothing. Choices:
  (a) as it stands; (b) the closures and holds after a verification that did not confirm the change, the
  executions of an action type declared unverifiable aside, as the gate admitted them; (c) both. Proposed: (b)
  -> open
- 2026-12-11 The runtime's identity: Annex B gives the runtime container SPIFFE_ENDPOINT_SOCKET, the node's
  SPIRE Workload API, from which the runtime takes its X.509 SVID for its clients and its flow port. The
  runtime needs a client of the Workload API: written from SPIRE's published definition of the API (one proto
  file of the SPIFFE project, Apache-2.0, to download), or the py-spiffe library (Apache-2.0) as a dependency.
  The image's entrypoint waits for it (docs/design/runtime-process.md) -> the client written from SPIFFE's
  workload.proto, by the owner's word of 2026-12-13 (decision log)
- 2026-12-11 The site's settings of a Monitoring System's source adapters and an Actuator's controller binding
  (the endpoints, the label of a monitoring component's KPIs): the runtime configuration names each adapter by
  its reference alone. Proposed: the agent host writes them into the runtime configuration from its site
  configuration, as it writes the state store's and the fabric's addresses, the credentials staying in OpenBao
  -> approved as proposed by the owner's word of 2026-12-13 (decision log)
- 2026-12-11 Evaluation's open points (docs/design/evaluation.md): (1) where the promotion criteria are
  declared; proposed: the grant, a claim promotion beside demotion, its window and criteria (each objective met,
  no conformance fault, the share of unverified outcomes and the unresolved-conflict rate within bounds, a
  number of final outcomes). (2) How evaluation reads the agent hosts' events and the fabric's verdicts;
  proposed: the domain's stream layer, a topic of runtime events and one of verdicts. (3) The AssuranceReport,
  whose sender Section 17.6 names the DMO while Section 16.4 has evaluation report; proposed: evaluation
  assembles it and the registry's relay publishes it on the agent's topic, its schema the five items of [FW]
  9.5. (4) The assurance state of [FW] 9.5 from the five items; proposed: failed, unsafe, restricted, degraded,
  observe and healthy by the rules of the note. (5) The KPI's samples; proposed: the observations of its
  metric on the domain's observation stream, for the objects of the agent's scope -> approved as proposed by the owner's word of 2026-12-13 (decision log)
- 2026-12-11 The reference agent's feature set on the lab: its Analytics Engine pins the feature set link-fade-v3,
  version 3, whose features (rain-rate-mm-h, rsl-dbm-mean-10s) its model's validity conditions read, and the gate's
  model check asks the feature gateway which version is served. The minimal AI/ML domain of 2026-12-10 holds no
  feature store, so on the lab the agent fails the gate (GATE-MODEL), and outside the gate it would run outside
  its validity. Choices: (a) Feast, the feature store Section 16.5 names today and Kubeflow's, beside the others,
  the runtime's feature gateway speaking its feature server's HTTP interface; (b) a stand-in feature service in
  the minimal AI/ML domain on that interface, the mean received level from the domain's observation stream and the
  rain rate from a scenario, until Feast; (c) the reference descriptor without a feature set, its validity read
  from the observations alone. Proposed: (b), then (a) where the lab's resources allow (register A-43) -> (b),
  approved as proposed by the owner's word of 2026-12-13 (decision log)
- 2026-12-11 The reference agent's sources on the lab: its Monitoring System declares the monitoring component
  (sdn-monitoring), TeraFlowSDN's device state (sdn-device-state) and the radio counters (radio-counters), and the
  process starts a Monitoring System only with an adapter for each source it declares; the platform has the
  monitoring component's alone. By the catalog, modulation (the profile, RFC 8561's actual-tx-cm) comes from the
  device state alone and link-state from the radio counters first, while the lab's monitoring component streams
  the transmit modulation order (transport/metric/modulation-order) and the errored seconds, and no link state
  (decision of 2026-11-26). Choices: (a) adapters for the device state, through TeraFlowSDN's interfaces, and for
  the radio counters; (b) the reference agent reads modulation-order and the errored seconds from the monitoring
  component, its contract following, and the link state from the device state, whose adapter the owner's word of
  2026-11-26 allows; (c) the lab runs a variant of the reference descriptor with the monitoring component alone,
  its actions' precondition on the link state dropped there. Proposed: (b) -> approved as proposed by the owner's word of 2026-12-13 (decision log)

- 2026-12-10 The minimal AI/ML domain of the proof of concept, proposed in chat on the owner's word of 2026-12-10:
  its components as [ARCH] 4.2.3.6 lays them out; Kubeflow with Pipelines, KServe, the Model Registry and their
  object store; thin stand-ins for its orchestrator and service adapter, the trust check and the conflict link;
  beside them the framework's admission, agent registry with its relay, catalog, evaluation of agents, signing
  keys, descriptor registry and agent host for the global agents; the model registry, the pipelines and serving
  behind ports with Kubeflow's adapters; the specification's Section 16 describing the AI/ML domain by these
  components and the framework's parts by their interfaces, its own model stack dropped. Proposed order: the
  specification's suggestions for Section 16 and the register, then admission, the registry and the stand-ins,
  after a check of the lab's resources -> approved by the owner's word of 2026-12-10 at 14:05 (decision log)

- 2026-12-15 Evaluation's KPI samples: the catalog's ObjectiveKpi entries (kpi/link-availability,
  kpi/link-capacity-ratio) carry their methodology as text and name no metric a sample is read from. Link
  availability counts the seconds a link is unavailable, which the radios count and the descriptor's contract
  leaves out; the capacity ratio divides by a planned capacity that nothing observes. Proposed: ObjectiveKpi gains
  the metrics of its samples and how a window's value is formed from them, and the planned capacity comes from
  the intent's target or the site's settings; which source, and whether availability takes the radios' counters
  -> answered 2026-12-22 by the owner: the planned capacity comes from the site's settings, and availability
  takes the radios' unavailable-seconds counters (transport/metric/unavailable-seconds, the CeraOS PM bins
  through TeraFlowSDN), which not every vendor's radios give, for now, as the platform runs on Ceragon's radios.
  With them, the threshold
  of the demotion evaluation recommends on divergence (Section 15.5, outcomes diverging from objectives beyond
  the threshold, DEM-DIVERGENCE): proposed, an objective not met through a whole window of the grant's demotion
  thresholds lowers the copy one state by the registry's record, and a second window suspends it -> answered
  2026-12-22: the owner left the threshold to the implementation, which lowers one state per whole window down
  to advisory (decision log 2026-12-22, pull request #92)
- 2026-12-15 The review interval of a manual hold: Section 23.5 alerts on every manual hold standing longer
  than its review interval, and neither the Hold of Annex A.4 nor the agent host's configuration names one.
  Proposed: the Hold's spec gains reviewInterval (ISO 8601 duration), required for a manual hold, and the
  holds board's gauges carry it, so the alert compares the time a hold has stood with its own interval; or one
  interval for the site in the agent host's configuration -> answered 2026-12-22 by the owner: the Hold's
  spec gains reviewInterval, as proposed (pull request #88). The owner answered "yes" to the proposal, which
  the reply took for this question; the record stands to be corrected if it meant the question after it
- 2026-12-22 The overlap with aerOS, the Data Continuum (aeriOS in its open form, which NCSRD runs; the
  owner's remark of the same day on a partner's component that serves models), and with the AI/ML domain's own
  modules of D2.3: aerOS places and heals the tuples' workloads (its HLO and LLO orchestrators, D2.3 Section
  4.3) beside the agent host's realization, and may serve their models; D2.3 Section 4.2.3.6 gives the AI/ML
  domain a model database and model serving, a Data Management module that chains the tuple's components,
  conflict resolution and a sandbox, beside the model gateway's KServe stand-in, the binding manager, the
  reference mediator and the twin service. Proposed: the model gateway takes any endpoint of the Open
  Inference Protocol that the site's settings name, so an endpoint of aerOS or of the AI/ML domain is a
  setting; an adapter would hand placement to aerOS within the descriptor's limits (Section 20), the agent
  host keeping the generations and the gate. Which of these the partners' components take on the testbed:
  whether aerOS's endpoints speak the Open Inference Protocol with a registry of each version's digest;
  whether aerOS's orchestrators or the DMO's agent host place and restart the tuples' pods; whether the AI/ML
  domain's Data Management module wires the tuples, and its conflict resolution and sandbox serve there in the
  mediator's and the twin's roles -> answered in part 2026-12-22 by the owner: aerOS, open source, is deployed
  on the lab's server and the platform connects to its endpoints, model serving among them; the testbed moves,
  once the first work is done, packaged, to the site the reply heard as CTTC, with aerOS and all the domains
  there; and at an agent's instantiation the AI/ML domain instantiates the pipelines the agent asks for, a work
  package of training, serving and other operations on the pipelines, asked through aerOS or the AI/ML
  domain's interface, serving alone where no training is needed. Who places and restarts the tuples' pods:
  answered 2026-12-23, the AI/ML domain instantiates the agents from their descriptors, as the framework's
  design has it (decision log 2026-12-23)
- 2026-12-28 The reference agent's size on the lab: its descriptor, the specification's example, asks for 500m
  and 512Mi for its Monitoring System, 1 CPU and 2Gi for its Analytics Engine, 500m and 512Mi for its Decision
  Engine and 250m and 256Mi for its Actuator, as requests and limits alike, and the lab's node has about 1.4
  CPUs that no pod requests, with no room made (the owner's word of 2026-12-23). Proposed: a version of the
  reference agent for the lab, its logic the same and each logic container at 50 to 100m, published to the
  lab's registry alone -> answered 2026-12-28 by the owner: the platform may use as much CPU as it needs, so
  the reference agent runs at its published size and the lab's node gets the room for it; a smaller version,
  to show that the agent runs on less, the owner leaves open, and it waits (to-laptop/0025)
- 2026-12-28 The lab's stream layer without access control: the agent host writes each capability's access
  lists on the stream layer as Strimzi's KafkaUser, and the lab's Kafka runs without Strimzi and without an
  authorizer, so the apply fails there and the lists would hold nothing. Proposed: a site setting for a stream
  layer without access control, under which the agent host makes a flow's topics through Kafka's admin
  interface and writes no access lists; sites with Strimzi keep them -> answered 2026-12-28 by the owner: the
  access lists stay, as the design has them, and the lab's stream layer gets access control: Strimzi's
  operator running a Kafka whose TLS listener takes the runtimes' SVIDs and whose simple authorization holds
  the access lists; the site setting proposed is dropped (to-laptop/0025)
- 2026-12-28 The lab's specifics in the repository's history: the lab server's name, the lab's account and the
  server's paths stood in STATE.md until 2026-12-28 and in two commit messages, all pushed to the public
  repository; the file holds placeholders now (decision log 2026-12-28). Left in the history as they are, or
  the history rewritten and every branch pushed again -> answered 2026-12-28 by the owner: the server's name
  may stay in the history, and a password goes wherever it stands, with the name beside it. A scan of every
  commit of every branch found none, the registry stand-in's password of the tests alone, so the history stays
  as it is

## Assumptions and requirements to settle with the owners of other components
The platform reaches components others own. Where a source is incomplete, older than the work or silent, the work
goes on by an assumption (A-n), logged here to verify with the component's owner; where the framework is certain of
what it needs, it states a requirement (R-n), provided nothing the owner has decided is overridden, and a need that
would override such a decision goes to the owner as a question (decision log 2026-12-10). Each entry gives its
basis, where it lives in the platform, what changes if it does not hold (a setting, an adapter, the platform's code
or the specification) and its status: open, confirmed (date, by whom) or changed (date, the decision). Every new
assumption enters here when it is made (AGENTS.md). The presentation of the proof of concept takes from this list
its gaps and the path from the lab's stand-ins to the components of the wider testbed. Sources go by the tags of
the specification's references, with [ARCH] for the architecture of UNITY-6G in its first release.

### The AI/ML domain (its implementers)
- Stand-in on the lab: a minimal AI/ML domain laid out as [ARCH] 4.2.3.6 describes it, with Kubeflow (Pipelines,
  KServe, the Model Registry and their object store), thin stand-ins for its orchestrator and service adapter, and
  the framework's parts beside them -> proposed 2026-12-10 (Questions for the owner)
- A-1 The AI/ML domain hosts the framework's parts that belong to it: admission, the agent registry with its relay
  of authority records, the catalog, the evaluation of agents, the fabric's cross-domain endpoint and an agent host
  for the global agents (Section 16). Basis: the owner's placement in [FW] v8; [ARCH] gives the AI/ML Orchestrator
  the lifecycle of intelligent services and names none of these parts. If it does not hold: they run beside the
  AI/ML domain on a cluster of their own, reached by the same interfaces; settings -> open
- A-2 Its MLOps platform is Kubeflow: Kubeflow Pipelines for training, retraining, validation and promotion, KServe
  for serving, and Kubeflow's Model Registry for model versions. Basis: [ARCH] 4.2.3.6 names Kubeflow first among
  the MLOps platforms, beside MLflow and Metaflow, and the owner's word of 2026-12-10. If it does not hold: the
  adapters behind the pipeline and model registry ports. Either way, Section 16.5, which names MLflow, MinIO,
  Harbor, Feast, KServe with Triton and Argo Workflows with Ray, follows the AI/ML domain's platform -> open
- A-3 Its AI/ML Orchestrator, reached through its service adapter on the bus, hands an agent's instantiation to the
  framework's admission (Section 16.1). Basis: [ARCH] 4.2.3.6.3 conveys the requests for AI/ML services to the
  orchestrator; the hand-off to admission is the framework's reading. If it does not hold: admission takes its
  requests from the bus itself, an adapter -> open
- A-4 A descriptor pins a model by its model registry's reference, a version and a digest, which the registry
  resolves, and the gate's model check compares them (Section 15.4). Basis: [ARCH] keeps trained models in a model
  registry database and gives no form of reference. In the platform: the reference descriptor names
  mlflow://aiml-1/link-fade-forecaster. If it does not hold: the model registry port's adapter and the reference
  descriptor -> open
- A-5 Served models answer by the Open Inference Protocol, which KServe and Triton speak, and the Analytics
  Engine's model gateway speaks it (pull request #91), at endpoints the AI/ML domain raises for each instance
  (pull request #99, A-57). Basis: [ARCH] names serving at an inference host, or locally as an xApp, with no
  protocol; [FW] 3.5.20 gives each instance its own endpoint. If it does not hold: the gateway's adapter
  -> open
- A-6 The results of its evaluation pipeline, a model's performance in operation, are readable by the framework's
  evaluation of agents (Section 16.4) as evidence; a model it retrains reaches an agent as a new descriptor version
  or a declared hot swap (Section 16.5). Basis: [ARCH] 4.2.3.6.2; the reading is the framework's. If it does not
  hold: an adapter -> open
- A-7 Training data reaches the AI/ML domain from the Data Continuum through its data adapter, where the Monitoring
  Systems publish their observations. Basis: [ARCH] 4.2.3.6.3. If it does not hold: the specification -> open
- A-8 Its pipelines, which [ARCH] 4.2.3.6.2 describes as chains of tuples (MS, AE, DE, ACT), stand behind the
  framework's pipeline port as Kubeflow pipelines; how they relate to the framework's agents is to settle with the
  owner. If it does not hold: the specification -> open
- A-9 An AI/ML domain's identifier at the IDMO is its registry's name (decision log 2026-12-08). Basis: none; the
  specification does not yet relate the two. If it does not hold: a setting of the agent host -> open
- A-10 Each DMO's agent host holds the public keys of the AI/ML domains it trusts as one key set file each
  (aimlDomains in its configuration); how the key sets reach the DMOs is unspecified, and [TRUST] may carry them.
  If it does not hold: a setting, or an adapter to [TRUST] -> open
- A-11 The admitted descriptors are pulled by digest from an OCI registry of the platform (decision log
  2026-12-08); whether it runs in the AI/ML domain or on each site is unspecified. If it does not hold: a setting
  -> open
- A-12 With several AI/ML domains, an agent is admitted by one, the only writer of its records, and the others hold
  read-only mirrors (Section 16.2); the registry across AI/ML domains and the owner of a global agent's identity
  and generation are the framework's proposals (Sections 16.2 and 16.6), which the owner left to the work. If it
  does not hold: the specification -> open
- A-38 The request the AI/ML Orchestrator hands to admission (A-3) names its own identity, the descriptor
  artifact's reference, the domain, the instance with its generation, the service tier and the values bound at
  instantiation; the tier names the band the AI/ML domain's policy gives it, and the grant names the instance and
  generation before the agent host sees the request. Basis: Section 19.2's first step names the descriptor version
  and the values; the rest is the framework's reading (schemas/admission/instantiation-request.schema.json,
  provisional; decision log 2026-12-10). If it does not hold: the request's schema and the orchestrator's adapter
  -> replaced by the owner's word of 2026-12-24 (decision log): the DMO assigns the identity and generation as
  it realizes the instance, and the grant names the admission request
- R-1 The admitting AI/ML domain signs grants and authority records, JSON Web Signatures with EdDSA over Ed25519,
  with keys the DMOs verify, and its relay publishes each record once on the agent's topic as AuthorityRecord
  (Sections 15.3 and 16.2) -> open, to present to the owner
- R-2 A model version in the registry is immutable and named by a digest, so that the descriptor's pins and the
  gate's model check hold -> open, to present to the owner
- A-39 The AI/ML domain's model serving reports the digest of the model each endpoint serves for a hook, and
  its feature store the version of a feature service it serves, which the gate's model check compares with the
  descriptor's pins through the runtime's model and feature gateways (Section 15.4, item 2). Basis: Section
  15.4 names model digests or endpoint identities and feature sets; how KServe and the Model Registry expose a
  served model's digest is unconfirmed. Where it lives: u6g.ae.ModelGateway, which the Kubeflow adapters
  implement. If it does not hold: the gateway's adapter takes the digest from the Model Registry's record of
  the version deployed, an adapter -> open; the model gateway (pull request #91) takes the digest from the
  registry's record of the version the endpoint names (A-53); each instance's endpoint carries the digest the
  model serving reported as it raised the endpoint, which the agent host and the runtime hold to the hook's
  pin (pull request #99), and the gate's live digest stays the registry's record until the pipeline service
  reports what each endpoint serves (A-57)
- A-43 The AI/ML domain serves each feature set a descriptor pins, by its feature service and version, with the
  values of its features for each entity, on an interface the runtime's feature gateway reaches; the minimal
  AI/ML domain of the lab holds no feature store, and the reference agent pins one (Questions for the owner,
  2026-12-11). Basis: Section 16.5 names Feast today; the Kubeflow platform of A-2 leaves it out. Where it lives:
  u6g.ae.FeatureSource and u6g.ae.ModelGateway.feature_set. If it does not hold: the feature gateway's adapter,
  or the reference descriptor -> open; the owner decided on 2026-12-13 for a stand-in feature service on
  Feast's HTTP interface until Feast where the lab's resources allow (decision log); the stand-in is
  u6g_aiml.features (pull request #67)
- A-53 The AI/ML domain's model serving and Model Registry answer as the model gateway reads them
  (u6g.ae.models): each endpoint speaks the Open Inference Protocol's REST interface at
  <inference>/v2/models/<name>/versions/<version>, its metadata naming the versions it serves (versions) and
  its response to .../infer the version (model_version) where it names one; the Kubeflow Model Registry's
  v1alpha3 REST interface finds a registered model by name (registered_model?name=), a version by name under
  it (model_version?name=&parentResourceId=) and lists the version's artifacts
  (model_versions/<id>/artifacts); the registered model's name is the path of the descriptor's model reference
  (link-fade-forecaster of mlflow://aiml-1/link-fade-forecaster); and a model artifact's digest is the one its
  URI carries after @, an OCI reference by digest, else its custom property digest. Basis: the Open Inference
  Protocol's paths, and the Model Registry's REST interface as its client and documentation describe it; the
  lab runs KServe v0.21.0 and the Model Registry v0.3.18, whose interface the lab can confirm. Where it lives:
  u6g.ae.models, the instance's endpoints in its instantiation request and the site's modelRegistry. If it
  does not hold: the gateway's adapter, its paths and the digest's place, or the endpoints' settings -> open
- A-54 The publishers sign each logic image as cosign signs it with a key, in the format of its signature
  manifest tagged sha256-<hex>.sig in the image's repository, each layer a simple-signing payload
  (critical.type "cosign container image signature", critical.image.docker-manifest-digest,
  critical.identity.docker-reference <registry>/<repository>) and the annotation
  dev.cosignproject.cosign/signature holding the base64 signature, made with the publisher's Ed25519 key of
  OpenBao's transit engine that signs its descriptors, without the transparency log. Basis: Section 22.4,
  cosign with keys in OpenBao in a private deployment, and cosign's documented formats. Where it lives:
  u6g_admission.images and u6g_admission.oci. If it does not hold: cosign's newer bundle format, stored as the
  image's OCI referrers, or a key of another kind, takes the adapter's reading of it and the trust store's
  keys of that kind -> open
- A-45 The agent host reaches the SPIRE server's entry service: at the server's admin socket mounted into its
  pod, or at its address over mutual TLS, the server's certificate naming the host the agent host dials and the
  agent host's SPIFFE ID among the server's admin identities. Basis: gRPC in Python checks a server's
  certificate against the host name it dials and offers no check by SPIFFE ID, and SPIRE's own clients check
  the server by its SPIFFE ID; whether the lab's server names a host is unconfirmed (to-laptop/0018). Where it
  lives: u6g_agenthost.spire and the site's systems.identities. If it does not hold: the agent host reaches the
  admin socket from the server's node, or a registrar beside the server, SPIRE's Controller Manager, takes the
  entries -> open, until the laptop session's report on SPIRE
- A-44 The feature store speaks Feast's HTTP interfaces: get-online-features of a feature service by the
  entities under one join key, the subjects' identities, answering column by column with a status for each
  value; and the registry server's REST interface, whose record of a feature service carries the version a
  descriptor pins in its tag version. The features are named as the descriptor's validity clauses name them.
  Basis: Feast's documentation of its feature server and registry server; the shape of the registry's record
  is unconfirmed, so the gateway reads the tag wherever the record holds its spec. Where it lives:
  u6g.ae.features and the site's featureStore. If it does not hold: the feature gateway's reads, a setting of
  the join key per object class, or the descriptor's feature names -> open, to verify with the AI/ML domain's
  implementers and against a Feast install

### The IDMO and the bus (the IDMO's implementers; [IDMO-RI], [ORCH])
- Stand-in on the lab: the topics of [IDMO-RI] on the lab's broker, and the IDMO's part, the registration and the
  identifiers it assigns, as settings -> to build
- A-13 The framework's messages travel as payloads of [IDMO-RI]'s base message on its topics, the agent families'
  types beside the IDMO's own: AgentFeasibilityRequest and AgentFeasibilityResponse, AgentInstantiationRequest and
  AgentInstantiationStatus, AgentTermination, AuthorityRecord, AuthorityStateChange and ActivationGateResult, each
  with the envelope of Annex A.3 (decision log 2026-12-08, on the owner's word). If it does not hold: the bus
  adapter (u6g_adapters_idmo) and schemas/bus -> open
- A-14 The agent-support module beside the IDMO exchanges GlobalAgentRegistration, GenerationRequest,
  DelegationRequest, DelegationResult, DelegationActivation, DelegationWithdrawal and DelegationReport (Section
  17.6); their names wait for the specification's publication (question of 2026-12-01). If it does not hold: the
  specification -> open
- A-15 A domain's pair of topics is named from the identifier the IDMO assigns at its registration, which the agent
  host holds as a setting apart from the site's domain name. Basis: [IDMO-RI]; how a DMO learns the identifier is
  unspecified. If it does not hold: a setting -> open
- A-16 The domain's down topic carries the framework's requests to the agent host, which reads it in a consumer
  group of its own, and the domain service adapter passes over the message types it does not know. Basis:
  [IDMO-RI]'s adapter as read; unconfirmed. If it does not hold: the domain service adapter forwards the
  framework's messages to the agent host, an adapter -> open
- A-17 The bus takes producers with idempotence and acknowledgement by every in-sync replica, and one topic of one
  partition per agent instance (decision log 2026-12-08). Basis: none. If it does not hold: settings -> holds on
  the lab's stream layer (the laptop session's report of 2026-12-11); open for the IDMO's bus
- A-18 Whether the IDMO's reference implementation runs in containers (question 12 of 2026-11-25) -> open
- R-3 Rights on the framework's topics, the creation and deletion of one topic per agent instance among them
  (unity6g.agent.<resource name>), and certificates for the platform's services on the bus (Section 20.7) -> open,
  to present to the owner; the lab's stream layer raises no obstacle to it (2026-12-11)
- R-4 A read interface, or a read-only role on its store, for the IDMO's service map and registries, and the
  handling of the recommendations of Section 17.7 (Section 20.7) -> open, to present to the owner

### The DMOs and the domain service adapter (each domain's implementers; [IDMO-RI])
- Stand-in on the lab: a minimal DMO per domain, transport first, which registers the domain and serves its topics,
  until the domain's owners deploy theirs -> to build
- A-19 The DMO's orchestration facade is the binding through which an agent acts on the lifecycle of the services
  it owns (Section 12.2), and through which the agent host realizes a descriptor's service tree (Section 19.2); its
  interface is unspecified ([ORCH], [IDMO-RI]), and the agent host's port for the DMO's services has a stand-in in
  memory. If it does not hold: an adapter -> open
- A-20 The agent host answers a feasibility request from the descriptor, the catalog and the site's settings;
  the resource views of the DMO and its infrastructure managers are left aside. In that answer it assigns the
  instance its identity and first generation, as the DMO does when it realizes an agent ([FW] 9.1; decision
  log 2026-12-24). If it does not hold: an adapter, which passes the DMO's assignment on -> open
- A-56 The local identity a DMO assigns an instance derives from the sender and the request: <the request in
  lower case, each run of other characters a hyphen, at most 20 characters>-<the first eight hex digits of the
  SHA-256 of sender/request>, shortened so that the resource name stays a label value of 63 characters; the
  domain part is the site's domain and the descriptor part the descriptor's identity. Basis: [FW] 9.1 gives
  the assignment to the DMO and leaves its form, the guide's Annex F.9 gives
  <domain>/<descriptor-id>/<local-id>, and a derived name answers a repeated request for the same instance
  without a store. Where it lives: u6g.names.InstanceName.assigned, the agent host's feasibility answer. If it
  does not hold: the rule, the tests' instance names and the examples -> open
- A-57 The minimal AI/ML domain's stand-in model serving names each generation's endpoint of a hook on the
  inference server its configuration names for the model, under <instance resource name>-g<generation>-<hook>,
  so that a replacement's model serves beside the incumbent's, and reports the hook's pinned digest as the
  digest it serves; it raises no server, so it holds nothing to release. Basis: [FW] 3.5.20 gives each
  instance its own model endpoint, instantiated before activation, and [FW] 5.4 has a promoted model enter as
  a new generation, realized beside the incumbent ([FW] 9.6.1), and the proposal of the pipeline operations
  the owner approved on 2026-12-24 raises the endpoints through aerOS by the pipeline service, still to build;
  the lab's reference agent embeds its model. Where it lives: u6g_admission.memory.MemoryServing behind
  u6g_admission.ports.Serving, and the AI/ML domain's configuration (serving). If it does not hold: the
  pipeline service raises the endpoints, reports the digest each serves and releases them at termination and
  on a refusal after they are raised, behind the same port -> open
- A-58 A runtime refreshes its binding records from the agent host's Binding resources, the DMO's records of
  the bindings it realized, on GetBindings; the registry's entry, which [FW] 10.5.1 has hold the binding
  records with their measured status, holds none yet. Basis: [FW] 3.11 has a receiver refresh the record from
  the registry before it accepts a newer generation; the agent host is the DMO's side that realizes the
  bindings and holds the instance's copy of the registry's entry. Where it lives: u6g_agenthost.realized, the
  AuthorityService's GetBindings and u6g.runtime.records. If it does not hold: the registry's entry holds the
  binding records, and GetBindings answers from the agent host's copy of it -> open
- A-59 Two generations of an instance run side by side under the instance's workload identities: SPIRE holds
  an entry of each generation for each SPIFFE ID, selected by the service account of the generation's pod, and
  the KafkaUser of a capability, named from that identity by the site's principal-mapping rules, holds the
  union of what both generations' bindings need. Basis: [FW] 9.6.1 has the replacement realized and gated
  beside the incumbent, and the forms of Section 3 give a capability of an instance one workload identity, the
  generation travelling in each message and fenced by the receiver ([FW] 3.11); SPIRE keeps entries of one
  SPIFFE ID apart by their selectors. Where it lives: u6g_agenthost.objects, u6g_agenthost.realization (the
  entries, the shared topic) and u6g_agenthost.bindings (stream_users, records_beside). If it does not hold:
  each generation gets workload identities of its own, the generation a part of the SPIFFE ID's path, and the
  bindings' peers and the KafkaUsers follow -> open
- A-60 A replacement's feasibility request names the generation it replaces in its payload, replaces with the
  instance and the generation, and the DMO's answer assigns the instance its next generation; the request
  comes from the AI/ML domain that admitted the incumbent, and the instantiation's grant answers the
  replacement's request. Basis: [FW] 9.1 has the DMO assign the local identity and every generation, [FW] 9.6
  makes a new descriptor version or a change of objective, scope or tree a replacement, and [FW] 5.4 has a
  promoted model enter as a new generation of the agent; the procedures table of Section 19 names the
  replacement's identifier and generation referencing the incumbent, and Section 17.6 the content of the agent
  families, whose form stands in until the bus's schema subjects are published. Where it lives:
  schemas/bus/agent-feasibility-request.schema.json and u6g_agenthost.lifecycle. If it does not hold: the
  published schema names the incumbent another way, and the lifecycle reads it there -> open
- A-61 The registry holds one entry for each instance, its newest generation's: admitting a replacement makes
  the entry the replacement's at admission's record step, before the switch, and from then on the registry
  leaves the incumbent's reports and decides no record of it, while the incumbent's own copy and the agent
  host's demotion engine keep acting on it until the switch. Basis: [FW] 9.6.1 has the incumbent keep its
  authority until the replacement passes its gate, an authority the agent host enforces in the incumbent's
  copy; Section 19.6 retires the incumbent's generation in the registry at the switch; the registry's store
  keys its entries by instance. Where it lives: u6g_registry.registry (admit and the reading of reports) and
  its stores. If it does not hold: the registry keeps the incumbent's entry beside the replacement's until the
  switch, decides records of both, and retires the incumbent's at the switch -> settled 2026-12-27 by pull
  request #106, which holds each generation's entry beside the other until each ends (decision log 2026-12-27)
- A-62 A restart of a running generation is a replacement beside it: on a runtime's ask to restart its logic
  (LOGIC_RESTARTED), the agent host realizes the whole instance anew at its next generation, gates it beside
  the incumbent and switches at the registry's first record for it, the incumbent's pods running on until
  then; the new generation carries the incumbent's model endpoints, which serve the same model, so the
  stand-in serving raises nothing for it, and the pipeline service, once built, releases an endpoint at the
  end of the last generation that carries it. Basis: [FW] 3.11 has the generation increase at every restart,
  and the owner's word of 2026-12-27 sends restarts through the handover of [FW] 9.6.1, the replacement
  realized and gated beside the incumbent; Section 8.4 has three overruns in a row ask the agent host to
  restart the logic container. Where it lives: u6g_agenthost.lifecycle (restart), u6g_agenthost.service (the
  ask) and u6g_registry.registry (the generation taken). If it does not hold: the agent host restarts the
  logic container in place, suspending decisions, raising the generation and gating again, as the operations
  Section 15.7 lists in place, and the registry takes the generation from the same first status -> open
- R-5 The agent host runs in each domain's cluster beside its DMO, installed by its chart, with the rights its
  custom resources need, and the DMO handles the framework's messages (Section 20.7) -> open, to present to the
  owners
- A-42 A function outside the framework that acts on a parameter of a domain's objects (a SON function, a
  controller's own loop) is named to the agent host as a reserved Hold of that parameter, placed by the domain's
  DMO or the site's operator before agents act on it (u6g_agenthost.holds). Basis: Section 15.6 names reserved
  parameters and leaves open who places them. If it does not hold: the DMO's adapter places them, or the agent
  host detects such changes (HOLD-DETECTED), the platform's code -> open

### The Data Continuum (aerOS's implementers)
- Stand-in on the lab: one Orion-LD and a single-node stream layer (question of 2026-11-30); aerOS's data fabric
  follows
- A-21 Each domain has a stream layer beside its context broker: the Monitoring System publishes each observation
  on its domain's stream, keyed on object and metric with the envelope unchanged, and Orion-LD holds the live state
  the context producers write (decision log 2026-11-30). Basis: the implementation guide's Section 5.6. If it does
  not hold: the publisher's adapter (u6g.stream) -> open
- A-22 The stream layer carries the platform's record keys and headers unchanged (change requests of 2026-12-02).
  Basis: none. If it does not hold: the publisher's adapter -> open
- R-6 The Monitoring System is the only publisher of its domain's observations on the Data Continuum, a
  controller's telemetry reaching it through the Monitoring System alone (decision log 2026-11-26, the owner's
  ruling) -> open, to check against the Data Continuum's decided design, then to present to its owners
- R-7 Subscription rights for the DMO acting for the agents, and the federation of the brokers (Section 20.7) ->
  open, to present to the owners

### The controllers (each controller's maintainers)
- Stand-in on the lab: our own TeraFlowSDN, built from the fork, behind the fault proxy; the RAN's controllers
  follow
- A-23 Radio quality reaches TeraFlowSDN as KPI sample types 801 to 814 through the driver DEVICEDRIVER_CERAGON =
  22, both in the fork; 22 collides with upstream release 8.0.0 (question of 2026-11-30). If it does not hold: the
  fork and the catalog's import -> open
- A-24 The transport domain runs TeraFlowSDN release 7.0.0, which the fault proxy reports; the wider testbed's
  release may differ. If it does not hold: the catalog binding's versions and the adapter -> open
- A-25 A TeraFlowSDN site holds the context and topology admin before any device or link (change request of
  2026-12-06, from a finding) -> open, a precondition to agree with TeraFlowSDN's maintainers
- A-26 ConfigureDevice re-applies every rule it is given (decision log 2026-12-02, a finding); the adapter counts
  on idempotent action types, and the fix goes to the fork as a recommendation -> open
- A-27 The radio driver's departures from the standards and from the catalog's meaning, and the features exercised
  on hardware (questions of 2026-11-26), keep every device-dependent entry of the catalog provisional -> open, to
  verify on the radios
- R-8 Credentials of an Actuator role, and for each binding whether state queries reflect the device (Section 20.7)
  -> open, to present to the owners
- A-41 No controller binding offers a submission without effect that the adapter interface of Annex A.6 reaches,
  so the gate's rollback check reads the state a rollback would restore and records the route probe() reports
  (Section 15.4, item 6, allows either). Basis: TeraFlowSDN's northbound interface as read offers none. If it
  does not hold: the adapter interface gains a submission without effect and the check exercises the route, the
  platform's code -> open
- A-46 TeraFlowSDN's device service answers GetInitialConfig from the device's driver as the device is at the
  call, writing nothing to the context, one call of a device at a time and calls of different devices
  together; the fork's Ceragon driver gives each radio carrier's oper-status in its RFC 8561 view, from the
  links the device lists (MultiHaul TG), the carriers that report their level or capacity (CeraOS) and the
  radio's own oper-status (EtherHaul); and a radio link that goes down may take the management path of its far
  end with it. Basis: the fork at dac7446 (DeviceServiceServicerImpl.GetInitialConfig, Tools'
  populate_initial_config_rules, the Ceragon driver's client and Tools), none of it checked on the lab's devices
  yet (to-laptop/0019). Where it lives: u6g_adapters_sources.tfs.devices and the catalog's
  sdn-device-state@2.0.0 and link-state@1.1.0. If it does not hold: the source's reads or its liveness, the
  link state's reading from the ends, or the catalog's entries -> open: the laptop session's look of 2026-12-14
  (to-cloud/0024) found GetInitialConfig answering within 0.06 s for the lab's two emulated radios, their view
  with its selected-cm and no oper-status, the lab running the fork's ddd4aaf; open until the lab's device service
  runs dac7446, and a real radio shows how its state changes

### The RAN domain (its implementers)
- Stand-in on the lab: OCUDU, emulated where radios are missing (decision log 2026-11-25), and the SRS RAN domain
  going on the lab (decision log 2026-11-26)
- A-28 The RAN's DMO and controllers, the near-RT RIC and the SMO, are reached through adapters still to build, the
  agents' E2 adapters as xApps (Section 20.2), with KPM reports at intervals of one second or more, so a radio loop
  holds the near-real-time class or a slower one (a finding). If it does not hold: the adapters and the catalog's
  RAN entries -> open

### Conflict resolution ([CONF]'s implementers)
- Stand-in on the lab: the mediator's reference resolver (services/mediator)
- A-29 [CONF]'s resolver is reached behind the fabric's adapter (Section 18.12); its interface is unspecified, and
  the reference resolver's precedence and verdicts (decision log 2026-11-30, approved 2026-12-01) stand for its
  rules. If it does not hold: the fabric's adapter -> open
- A-30 The fabric's cross-domain endpoint runs in the AI/ML domain (Section 16), where [ARCH] places a conflict
  resolution module for the domain's own conflicts, linked to the Conflict Manager of the management level; how the
  three relate is to settle -> open
- R-9 The resolver's interface and a reachable deployment (Section 20.7) -> open, to present to the owner
- A-40 A resolver behind the fabric's adapter answers Health and decides a dry-run submission without effect and
  without a token, as the reference mediator does, so that the gate's conflict check runs against it (Section
  15.4, item 7). Basis: the fabric's interface carries both for the activation gate (Annex A); [CONF]'s resolver is
  unconfirmed. If it does not hold: the adapter answers them from the registrations it holds, an adapter -> open
- R-12 The fabric takes a reserved parameter as held for every party while its Hold stands (Section 15.6), so
  that the resolver refuses an intent on it from any agent; the fabric's interface of Annex A carries no message
  for it, and the agent host keeps the parameter out of its agents' copies meanwhile -> open, to present to the
  owner with a change request for the interface

### The trust architecture ([TRUST]'s implementers)
- Stand-in on the lab: fixed assessments by publisher (u6g_admission.memory.MemoryTrust) -> built 2026-12-10; a
  ledger of the lab -> to build
- A-31 The trust service assesses publishers and artifacts at admission (Section 16.1), its ledger anchors the
  heads of the audit chains (Section 22.9), and each DMO anchors its acts through its trust adapter (Section 22.1);
  the interfaces are unspecified. If it does not hold: adapters -> open
- A-32 The platform's workloads hold SPIFFE identities from SPIRE, the sites' trust domains federated (Section
  22.2); [ARCH]'s trust adapter exchanges identity data and attestation results, which may define identities of
  their own. If it does not hold: the specification -> open
- R-10 The trust service's interface and write access to the ledger (Section 20.7) -> open, to present to the owner
- A-37 The trust service's assessment of a descriptor answers whether its publisher and artifacts are trusted, the
  highest authority state it allows the agent (the trust limit of [FW] 3.4.7) and its reasons; admission refuses an
  untrusted publisher, and a limit below monitoringOnly, which lets the agent do nothing. Basis: Section 16.1's
  steps of trust and ceiling name the assessment and the limit; [TRUST] gives no interface (A-31). In the platform:
  u6g_admission.ports.Trust. If it does not hold: the trust port's adapter -> open

### The digital twin (its implementers)
- A-33 The Digital Twin domain runs the twin service u6g-dt (Section 20.5), whose evaluations serve the Decision
  Engines' read-only tools, the resolver's pre-simulation and the validation gates of model promotion; whether the
  twin's owners host it, or offer their twin manager to an adapter, is to settle -> open

### Service orchestration and intents ([ORCH]'s and the intent layer's implementers)
- A-34 The service orchestration of [ORCH] runs apart from the agents, with its services reusable by them and no
  interference between the two (the owner's ruling on the implementation specification); the facade the agents'
  services go through is A-19 -> open
- A-35 The framework's relation to the LLM-based translation of customer-facing services into resource-facing ones,
  giving it inputs or using its results, is unsettled (the owner's note of 2026-10-26) -> open

### The approvers' identity provider (the site's)
- A-36 Approvers sign in by OpenID Connect through Keycloak (Section 22.1); which Keycloak the lab has is open
  (question of 2026-12-08) -> open

### The sites of the testbed
- R-11 Network paths between the sites, by a site-to-site VPN or published endpoints with mutual TLS, and the
  federation of the SPIFFE trust domains (Section 20.7) -> open, to present to the owners
- A-47 A site's network policies hold for a pod from the start of its containers. On the lab they hold 0.2 to
  1.0 s later: a new pod reached addresses outside the cluster in five tries out of five until then
  (to-cloud/0025, 2026-12-14). The logic's isolation rests on its seccomp profile, which refuses sockets of the
  Internet families, and on the pod's lack of a service account token, so the early window opens for the
  platform's own containers alone. Where it lives: the charts' network policies (deploy/charts) and the runtime's
  pod. If it does not hold: a platform container's first second unbounded by its policy; a site may hold a pod
  until its policies apply -> open, a finding for the site's owners

### The sites' monitoring (the sites' owners)
- A-48 The node's Collector scrapes the exporters of its node that the platform health dashboard reads
  (Section 23.5; observability/exporters.yaml): each pod annotated prometheus.io/scrape "true", at its
  prometheus.io/port and prometheus.io/path, the Collector's service account allowed to get, list and watch
  the pods, and the Collector's Prometheus receiver giving each target's up. Where it lives:
  observability/collector/agent.yaml. If it does not hold: the site's own scrape (a PodMonitor, as Strimzi's
  examples use) with the labels u6g_site and k8s_node_name added, a setting of the site -> open
- A-49 Kafka, the bus at the inter-domain site and each domain's stream layer, gives Strimzi's example
  metrics: the nodes' JMX Prometheus exporter with the rules of kafka-metrics.yaml
  (kafka_server_replicamanager_underreplicatedpartitions,
  kafka_controller_kafkacontroller_activecontrollercount,
  kafka_controller_kafkacontroller_offlinepartitionscount) and the Kafka Exporter (kafka_brokers,
  kafka_consumergroup_lag), their pods annotated for the scrape through the Kafka resource's pod templates.
  Basis: Strimzi's example metrics and alerting rules. Where it lives: the dashboard's Kafka panels. If it
  does not hold: Strimzi's Metrics Reporter names the metrics otherwise, and the queries follow its names
  -> open
- A-50 Each DMO's Valkey has redis_exporter beside it (redis_up, redis_memory_used_bytes, redis_aof_enabled),
  reading Valkey's INFO through the Redis protocol, and each of the platform's PostgreSQL servers has
  postgres_exporter (pg_up). Where it lives: the dashboard's state stores. If it does not hold: another
  exporter's names in those queries -> open
- A-51 Each host's clock is read by chrony_exporter (chrony_tracking_last_offset_seconds,
  chrony_tracking_root_dispersion_seconds and chrony_tracking_root_delay_seconds, from which the recording
  rules take the clock's largest error as the exporter's documentation bounds it) and, on a host synchronized
  by PTP, by the linuxptp daemon of the PTP operator (openshift_ptp_offset_ns of ptp4l and phc2sys, in
  nanoseconds), Section 23.1 naming the linuxptp and chrony exporters of each host; a node's bound is that of
  the strictest latency class among the capabilities that run there (100 us, 1 ms and 10 ms, the clock
  synchronization the specification asks of a deployment). Where it lives: the recording rules of
  u6g_clock_offset_seconds and u6g:clock_bound_seconds, the alert U6GClockOffset. If it does not hold: the
  recording rules follow the site's exporters, and a site sets each node's bound by a rule of its own -> open
- A-52 The SPIRE servers serve their Prometheus telemetry with the default prefix spire_server and the names
  of SPIRE 1.15 (spire_server_started, spire_server_server_ca_sign_x509_svid,
  spire_server_rpc_svid_v1_svid_batch_new_x509svid with its status,
  spire_server_manager_x509_ca_rotate_expiration). Where it lives: the dashboard's SPIRE panels. If it does
  not hold: the panels follow the servers' version -> open

## Decision log (append only)
- 2026-11-25 The platform's code is hosted on GitHub, in the owner's account, repository unity6g-agentic,
  with GitHub Actions for the checks (source: owner)
- 2026-11-25 Tuple first: the first milestone is one tuple closing its loop on a development machine against
  the simulated controller, then against TeraFlowSDN. The order becomes 0.1, 0.2 (the tuple's contracts),
  0.3, 0.7, 0.4 (the transport entries), 1.1, 1.2, 1.3 (authority from a local file), 1.14, 1.4, 1.5, 1.6,
  1.7, 1.8; the Kubernetes environment (0.6), the agent host, admission, the registry and evaluation follow
  the milestone (source: owner) [replaces: the order of guide Section 25.8]
- 2026-11-25 OCUDU is the RAN substrate of the lab, emulated where radios are missing (source: owner)
- 2026-11-25 The skeleton departs from guide Section 26.2 where the tools need it on an empty tree: buf
  generate runs when proto/ holds files; cargo commands take the manifest of runtime/rust; pre-commit runs
  through uv; make check also runs the Rust tests; the pipeline has the check stage until items 0.8 and 0.6;
  the LICENSE file waits on the owner's choice (source: finding)
- 2026-11-25 Commits carry the owner's identity: Efi Dvir, with the address
  22244452+efidvir@users.noreply.github.com that GitHub links to the account efidvir; a trailer names the AI
  agent as co-author. Each session sets this identity in the git configuration of its clone (source: owner)
- 2026-11-25 Work item 0.2 comes in two parts: the tuple's contracts now (descriptor, envelopes, runtime
  configuration, logic service, fabric, and the code generated from them); the rest of Table 26-1 with the
  items that use it (source: finding)
- 2026-11-25 Generation needs no network: Python protobuf and gRPC code from the protoc of grpcio-tools with
  mypy-protobuf, Rust from typify and from prost with a vendored protoc; uv.lock and Cargo.lock pin every
  version; buf keeps lint and the breaking-change check (source: finding) [replaces: buf.gen.yaml of guide
  Section 26.2]
- 2026-11-25 The Protocol Buffers form of the semantic objects, package u6g.impl.v1, is generated from the
  envelope schemas by u6g.tools.gen_proto with a lossless mapping and field numbers locked in
  semantic.lock.json (source: finding)
- 2026-11-25 Python protobuf modules live at the path of their package (u6g.logic.v1); the Pydantic models
  stay in u6g.generated; u6g.contracts is the entry point (source: finding)
- 2026-11-25 Schemas mark the fields the platform computes with readOnly, and every optional array declares
  an empty default (source: finding)
- 2026-11-25 Arrays and maps of the semantic objects are required, possibly empty, and no schema gives an
  absent field a default, as AGENTS.md rules (source: review) [replaces: every optional array declares an
  empty default]
- 2026-11-25 The condition evaluator uses the three-valued logic of Kleene: a missing value or values that
  cannot be ordered make a comparison unknown, every caller acts only on a condition that holds, and a result
  decided with values missing stays the same when they arrive (source: finding)
- 2026-11-25 Conditions nest at most three levels of groups, a provisional value until [IMPL] sets the
  permitted depth (source: finding)
- 2026-11-26 The catalog lives at catalog/<id>/<version>.yaml with a manifest per area; an entry's owner is
  its area's; a reason code's entry is named after the code; the codes of contributed decision logic
  live in their domain's area (source: finding)
- 2026-11-26 The snapshot of the catalog is a reproducible archive signed with Ed25519 over its digest;
  development machines make their own keys; OCI publication comes with the lab's registry (source:
  finding)
- 2026-11-26 Work item 0.7 targets the real TeraFlowSDN on the lab server. A proxy in front of its northbound
  interface injects rejection, timeout, silence, a change of interface version and an acknowledgement without
  effect, for the tests of the failure paths (source: owner) [replaces: the mock controller of work item 0.7]
- 2026-11-26 The type catalog is exact: its entries are generated from TeraFlowSDN's protos and registries and
  from YANG, for any device TeraFlowSDN supports, each with its provenance; entries checked on a real device
  are marked verified (the MultiHaul MH-T261 today), the others provisional until tested on hardware
  (source: owner)
- 2026-11-26 Radio quality reaches TeraFlowSDN as KPIs: KPI sample types 801 to 814 in the fork, streamed by
  the Ceragon driver; polling of device state may be added if a contributor needs it (source: owner)
- 2026-11-26 The Monitoring System is the only publisher of transport observations on the Data Continuum: it
  reads TeraFlowSDN's telemetry and publishes observation envelopes on aerOS, so every consumer receives
  them with the Monitoring System's guarantees (source: owner)
- 2026-11-26 aerOS, the Data Continuum of UNITY-6G, is deployed beside TeraFlowSDN on the lab server's
  MicroK8s, its data fabric first; an SRS RAN domain may follow (source: owner)
- 2026-11-26 The consortium's SharePoint is read-only for this work (source: owner)
- 2026-11-26 The implementation documents follow the code: a departure or a gap found while implementing is
  written into the guide and, where it concerns it, into [IMPL] (source: owner)
- 2026-11-26 Every catalog entry carries its provenance; what TeraFlowSDN declares enters the catalog through
  u6g-catalog import-tfs, read from its code at a named commit; metrics, parameters and actions name the KPI
  type, config rule or operation that realizes them and the build checks them against that model; device-
  dependent entries carry their status on hardware (source: owner, the realization a finding)
- 2026-11-26 Modulation values in the catalog are the coding-modulation identities of ietf-microwave-types
  (RFC 8561); a family's own values, as CeraOS's mrmc profiles, are listed with that family (source: finding)
- 2026-11-26 Work item 0.4 goes on top of 0.3: the catalog needs no controller, so pull request #5 no longer
  stacks on the withdrawn #4 (source: finding)
- 2026-11-26 The work on the lab server is done by a Claude Code session on the owner's laptop, which reaches
  the server over SSH with the owner's key. It and this session exchange messages through the folder
  u6g-handover in the laptop's Downloads: one file per message, numbered in each direction, with a header
  naming the message it answers; the laptop session keeps STATUS.md and server-changes.md there, this session
  keeps STATE.md and the guide (source: owner, the form of the messages a finding)
- 2026-11-26 Our own TeraFlowSDN, built from the fork efidvir/teraflowsdn, runs under the owner's account on
  the lab server, independent of the instance another account installed there, so the fork's changes can be
  deployed and tested at will; the existing instance stays as it is (source: owner) [replaces: the TeraFlowSDN
  already on the lab server as the controller of work item 0.7]
- 2026-11-26 aerOS and the SRS RAN domain go on the lab server now; the load the first probe saw is temporary,
  an ML model in training (source: owner)
- 2026-11-26 The lab server: Ubuntu 24.04.1, 32 cores, 62 GB of memory, no swap, 41 GB of its 208 GB disk
  free; from a non-interactive SSH session the microk8s command fails because snap cannot start its transient
  scope, so the laptop session finds another way to run kubectl (source: finding)
- 2026-11-30 The lab server has 16 cores with 32 threads; its MicroK8s (v1.24.17) has been down since
  2026-11-03, and with it the TeraFlowSDN of another account (v7.0.0, six components, no radios on record);
  the server reaches Docker Hub and PyPI through the company's package proxy only (source: finding) [replaces:
  "32 cores"]
- 2026-11-30 The lab runs on one k3d cluster under the lab's account in Docker, with namespaces u6g-tfs,
  u6g-crdb, u6g-nats, u6g-kafka, u6g-qdb, u6g-aeros, u6g-ran and u6g-lab, its image store in the lab's folder
  on the server's data disk; the admin raises the inotify limits and loads SCTP before the cluster is created
  (source: owner) [replaces: aerOS on the lab server's MicroK8s]
- 2026-11-30 The context component had no database members for DEVICEDRIVER_CERAGON and KPI types 801-814, so a
  Ceragon radio could not be onboarded; the fork fixes it at f4748dd, with a test (source: finding)
- 2026-11-30 The radio KPIs reach the Monitoring System through TeraFlowSDN's monitoring component (SetKpi,
  MonitorKpi, SetKpiSubscription); the KPI framework (kpi_manager, telemetry) stays out of the lab, and the
  catalog's radio metrics move to a source kind for the monitoring component (source: finding)
- 2026-11-30 Observations leave the Monitoring System on a stream of the domain's stream layer, keyed on object and
  metric, with the envelope unchanged; Orion-LD holds the live state the context producers write, and the
  Monitoring System reads it as a source (source: guide Section 5.6)
- 2026-11-30 The fault proxy reports the controller's interface version on a path of its own, from the catalog's
  binding version and the build revision in tfs-build-info; versionChange changes what it reports (source:
  finding)
- 2026-11-30 The lab's changes to TeraFlowSDN's deploy scripts live as an overlay in deploy/lab/tfs of this
  repository; the fixes useful to anyone go to the fork later (source: finding)
- 2026-11-30 Change control of the documents. [FW] states the concepts, and the code leaves it as it is. The
  guide's contracts and interfaces are the baseline the code conforms to, so a difference from the guide is
  fixed in the code. The guide changes by a recorded decision: a change request with its reason, approved by the
  owner, entered in this log, and released in the guide's next version at the end of the phase; the code states
  the guide release it implements (AGENTS.md). A site's workarounds stay in its lab notes (docs/lab). Findings
  that only the real systems reveal, such as a fact of the real controller or of a partner's code, may take
  effect at once by a decision of this log with the owner's approval, and enter the guide at its next release
  (source: owner) [replaces: the implementation documents follow the code (2026-11-26)]
- 2026-11-30 The runtime's faults carry the names of guide Annex F.10: the reason codes GEN-STALE, ING-SCHEMA,
  ING-ENVELOPE, ING-ORIGIN, POST-CONTRACT, POST-PLATFORM-FIELD and GATE-MODEL, and the conformance kinds of
  Table F-6; their catalog entries wait for the category of the runtime's codes (question of 2026-11-26)
  (source: guide Annex F.10) [replaces: the runtime's own names of pull request #6]
- 2026-11-30 The reference resolver decides where Section 13.4 leaves the rule open: a lower band rank precedes,
  as the descriptor's objective ranks do, and a higher urgency precedes within a band; detection is direct, on
  the pairs of object and control parameter the catalog's action type sets, parameters compared by catalog
  identity; an intent no occupant outranks is allowed, one that is outranked gets its first free candidate as a
  modification, otherwise a deferral to the end of the outranking occupancies within its validity, otherwise a
  denial (source: implementation, for the owner's approval as a change request)
- 2026-11-30 The token binds the digest of the intent without the envelope fields the runtime writes after
  mediation (verdict, correlation, traceparent); keys are named by their RFC 7638 thumbprints; the mediator
  writes its key set as JWKS to a file until the guide gives it a path (source: implementation, for the
  owner's approval as a change request)
- 2026-11-30 The FAB- family gains FAB-EXPIRED, FAB-MALFORMED, FAB-NOT-REGISTERED and FAB-IDENTITY, and
  FAB-OCCUPIED 1.1.0 names an occupancy by an allowed intent that takes precedence (source: guide Annex F.10,
  which lists the first entries of each family)
- 2026-11-30 gRPC refusals carry google.rpc.ErrorInfo from googleapis-common-protos (Apache-2.0), as Annex F's
  conventions prescribe; the screening basis, its acknowledgement and the notification stream answer
  UNIMPLEMENTED until work item 2.4, and runtimes without a basis submit every intent (source: guide Annex F,
  Section 13.8)
- 2026-11-30 The runtime configuration carries the analytics settings of an Analytics Engine, which Annex F.11
  leaves out: the trigger, the insight types with their payload schemas, the model pins with validity and the
  previous version, the feature set, whether a fallback is declared, and the five responses named as Section 6.7
  names them; the agent host maps the descriptor's names onto them, the [IMPL] 3.2 names among them
  (insight_unavailable, degrade_confidence, declared_fallback, emit_with_validity_flag, previous_model,
  signal_only, signal_and_fallback, signal_and_unavailable) (source: implementation, for the owner's approval as
  a change request)
- 2026-12-01 The owner approves the change requests of work items 1.14, 1.5 and 1.2: the reference resolver's
  precedence and verdict rules, the intent digest without the fields written after mediation, the key set of
  the mediator written to a file until a path serves it, the reason codes added to the FAB- family, the
  analytics settings of the runtime configuration with the order of the situations and the staleness taken from
  the input flow's freshness, the unique member of rate_check.lua and budget_take.lua, txq_release.lua and the
  hash of the logic's state (source: owner)
- 2026-12-01 Reason codes fall in five categories: decision, mediation, actuation and lifecycle of [FW] Section
  3.6, and runtime, for the ingress and egress of a capability runtime and the stages of the Monitoring System
  and the Analytics Engine. The category follows the family: GEN, ADM, GATE, DEM, HOLD, DLG, BND lifecycle; ING,
  MS, AE runtime; PRE, POST, DEC decision; FAB mediation; ACT actuation; POST-CONTRACT and POST-PLATFORM-FIELD,
  which every runtime's egress raises, runtime. The catalog checks the rule; the runtime's codes enter it; [FW]'s
  next version takes the fifth category (source: owner, who left the choice to the implementation)
  [replaces: the runtime's codes wait for their category (2026-11-30)]
- 2026-12-01 One new specification, version 4.0, replaces [IMPL] 3.2 and the implementation guide 1.3, and
  carries everything needed from them, the decisions of this log and the change requests gathered; it is
  written as a shared doc (source: owner)
- 2026-12-01 AGENTS.md names the specification 4.0 as the document of formats, interfaces, behaviour and
  practice, and [FW] 8 as the document of concepts; the replaced documents stay as history (source: owner's
  decision of the same day)
- 2026-11-30 The listing of rate_check.lua in guide Section 7.4 records a reservation under its time alone, so two
  reservations of concurrent replicas in the same millisecond count once and the limit can be passed; the
  property test of work item 1.2 found it. The script records each reservation under a unique member, and
  budget_take.lua does the same (source: finding, for the owner's approval; the guide's listing changes at its
  next release)
- 2026-11-30 The state store: txq_release.lua releases a target for the transaction that holds it, which Table
  F-3 leaves to the closure; the logic's state is a hash of its value and version; a lost store raises
  StoreUnavailable and the call is not repeated, because a script whose answer was lost may have run; the client
  is valkey-py (MIT); the pipeline installs Ubuntu's redis-server, the runtime using only the Redis protocol
  (source: implementation)
- 2026-11-30 An Analytics Engine's input is stale beyond the freshness of its input flow, the descriptor's
  failure policy having no threshold of its own; the situations are taken in the order thin input, model,
  drift, staleness, validity; one model hook per Analytics Engine until an insight names the hook that produced
  it; a condition names a metric by the last part of its catalog identity, as the descriptor's constraints do
  (source: implementation)
- 2026-12-01 The runtime configuration carries the decision settings of a Decision Engine, which Annex B.1
  leaves to the descriptor: the intent flow's contract, the insight types the logic requires and the input
  flow's freshness, the objectives in rank order, the action space (per action type its object class and its
  parameters, each with its key in the payload, the control parameter it sets and its bounds), the constraints,
  the longest validity, the urgency levels, and the responses to an unavailable insight and to an unresolved
  conflict with the safe intent (an action type, the parameter it steps, the step, the reason code); the
  agent host resolves them from the descriptor (source: implementation, for the owner's approval as a change
  request to Annex B)
- 2026-12-01 The intent envelope gains the platform field approval, the reference apr-… an approved
  recommendation is formed again with (Section 11.7); the digest of the token covers it (source:
  implementation, for the owner's approval as a change request to Annex A)
- 2026-12-01 Three codes for checks the specification names without one: PRE-UNAVAILABLE-INSIGHT and
  PRE-LOW-CONFIDENCE (Section 11.2) and POST-CONSTRAINT (Section 11.3). They enter the catalog with the reserved
  PRE- and POST- codes the Decision Engine raises, in the category decision; the catalog's provenance gains the
  source kind specification (source: implementation, for the owner's approval as a change request to Annex C)
- 2026-12-01 The Decision Engine runtime decides where Section 11 leaves the rule open: the validity window and
  the urgency fail with POST-BOUNDS; the first declared response other than advisory decides, and advisory
  marks the cycle; the safe intent is one intent per target in scope, the declared parameter stepped from its
  current value along its scale, at the lowest urgency and the longest validity, naming the evidence of its
  target, the first open objective and every declared constraint, and none where the value is unknown or the
  step leaves the bounds; the largest step applies to each parameter on its scale, a direction is that of the
  first parameter, and an unknown current value fails a declared largest step or reversal hold; a candidate that
  fails a check is dropped and counted, the intent keeping the others; a safe intent the runtime formed counts
  no fault of the agent; an intent counts as a re-decision while its objective's last final outcome failed,
  the flags held in memory and the count in the store; a modification keeps the submitted envelope, or counts
  as a denial; the defer response submits again after the mediation deadline, doubling up to 30 s, within the
  validity; no answer in time and an unreachable fabric are reported as FAB-RESOLVER-TIMEOUT; an unreachable
  state store suppresses with POST-STABILITY or refuses with PRE-BUDGET; a safe intent formed for an approved
  intent in the advisory state goes to approval itself, and an approval carries over to no other content
  (source: implementation, for the owner's approval as a change request)
- 2026-12-01 The capability pipeline awaits a gate that answers with an awaitable, takes a response the pre-gate
  formed itself through the post-gate, egress and mediation, and runs a mediation stage between stamping and
  publication, validating what the stage returns; the fault log counts conformance faults by kind, a fault
  naming its kind where the reason code alone does not imply it (source: implementation)

- 2026-12-01 The runtime configuration gains the actuation settings of an Actuator (Annex B): the controller
  binding and its adapter, the accepted interface versions, the Actuator's identity and the fabric endpoints
  whose tokens it accepts with the files of their key sets, the actuation timeout, the targets in transaction at
  once, each action type with its bounds, operations, preconditions, verification, idempotence, rollback and
  the ceiling of an unverifiable one, the retry policy and the behaviors after an unverified acknowledgement and
  a terminal failure, and the escalation target; the Actuator gains an input binding of the observation flow
  for verification and read-back (source: implementation, for the owner's approval as a change request to
  Annex B and Section 12)
- 2026-12-01 The state store gains the record of a transaction, txn:<transaction> (Section 13.1): txq_claim
  writes it with the claimed intent in the same step as the claim, the engine writes each step before it acts,
  and txq_release removes it with the target's release, so that a restart resumes each open transaction
  (source: implementation, for the owner's approval as a change request to Section 13 and its scripts)
- 2026-12-01 Four codes for outcomes the specification names without one: ACT-EXPIRED, ACT-PRECONDITION,
  ACT-RATE and ACT-UNMAPPED (Section 12.1), in the category actuation (source: implementation, for the owner's
  approval as a change request to Annex C)
- 2026-12-01 The Actuator runtime decides where Section 12 leaves the rule open: a repeat of an intent is
  dropped without a feedback, its first delivery recorded until its validity ends; the pre-gate raises on a lost
  state store and leaves the intent unconsumed; every refusal before a submission closes rejected with its
  code; a binding fault during preparation closes rejected with the adapter's code; after no answer, a reading
  that shows the command did not apply at the last attempt closes rejected with ACT-TIMEOUT; a terminal failure
  is an unverified acknowledgement whose read-back shows the command did not apply after the last attempt; the
  rollback is one attempt with its own key, its failure holding the target, and it closes acknowledgedUnverified
  with ACT-ROLLED-BACK and the restored configuration as applied; an unverifiable action type closes with
  ACT-UNVERIFIED, its ceiling reserved under a key of its own; verification counts the observations from the
  attempt's submission, and a read-back those after its start, ending at the first definite reading; a
  resumed submission whose reading shows the command did not apply is submitted again as the same attempt
  with the same key; the last execution is recorded at closing with the parameters applied and the direction
  along the first parameter, zero for a rollback; the provisional feedback of a hold carries the transaction's
  identity with final false; an intent without its correlation closes without a feedback (source:
  implementation, for the owner's approval as a change request)
- 2026-12-01 The parameters of an action type and what the enforced copy does to them move to
  u6g.runtime.actions, shared by the Decision Engine and the Actuator (source: implementation)
- 2026-12-01 The Actuator reads the observed state through VerifyRead on its agent's Monitoring System, as the
  specification's Section 9.6 and Annex A state: the readings of its preconditions, of its verification by
  observation and of its read-back. The input binding of the observation flow proposed for the Actuator earlier
  today is withdrawn, and the actuation settings name the address of the Monitoring System's FlowService.
  proto/u6g/binding/v1/binding.proto gives FlowService its first form with VerifyRead (source: specification;
  a difference from it fixed in the code, the message form for the owner's approval as a change request to
  Annex A)
- 2026-12-01 The actuation settings carry the Actuator's failure policy as Section 4.3 names it: unresolved
  (readBackAndDecide or holdAndEscalate), unverified (retryWithReadBack, holdAndEscalate or rollback),
  terminal (hold or rollback) and the retry's precondition (readBack or direct); each read-back is reported
  with what it found (source: specification; a difference from it fixed in the code)
- 2026-12-01 The runtime configuration gains the monitoring settings of a Monitoring System (Annex B): the
  observation contract, the declared sources with their kind, adapter, acquisition pattern and period, the
  metrics with their object class, type, unit, aggregation, source and window, the observation scope view, and
  the failure policy of Section 4.3 (source: implementation, for the owner's approval as a change request to
  Annex B and Section 9)
- 2026-12-01 The Monitoring System runtime decides where Section 9 leaves the rule open: Collect runs at each
  boundary and at once while a VerifyRead waits, and a failing call leaves its batches waiting; the logic names
  the batch of a record in source_ref as <index>:<position>; a window's observation takes the window's end as
  its event and the publication as its ingest, and its coverage against the scope view it opened with; loss is
  the shortfall against the window over the period, at least zero; an observation is stale where its latest
  record is older than the threshold at the boundary; the next observation after a late record carries the
  flag late; a record without an event time holds its acquisition time and the flag clockOffset; the responses
  to a lost source apply to the objects without records (gapIndicator, degradeToCached with stale, and a gap
  where no value is known) or to the whole metric (haltPublication), and reducedSampling publishes what
  arrives; a reading of VerifyRead is an observation of its record over an instant window with the aggregation
  last, published once; a read for another instance is refused with ING-ORIGIN (source: implementation, for
  the owner's approval as a change request)
- 2026-12-01 The codes MS-OUT-OF-SCOPE, MS-SOURCE-SILENT and MS-LATE of the guide's Annex F.10 enter the
  catalog in the category runtime (source: implementation, under the decision of 2026-12-01 on the
  categories)

- 2026-12-01 The development kit's harness runs every capability of the agent under the real runtime on an event
  loop of virtual time: the loop's time moves to the next timer when nothing is ready and no real call is
  outstanding, the state store's calls are its real input and output and hold the loop's time while they are
  outstanding, and every runtime takes its wall clock from the run (source: implementation)
- 2026-12-01 The development kit reads an agent from its agent file, u6g-agent.yaml: the descriptor, the
  catalog, the runtime configuration and the logic's entry point of each capability, the twin and the default
  replay; the runtime configurations stay named there until the agent host resolves them for the kit (source:
  implementation, for the owner's approval as a change request to Section 24.9)
- 2026-12-01 The replay of u6g run is JSON lines in time order of three kinds: a record of a declared source, the
  feature service's values of an entity, and a document of a flow delivered on the bindings that consume it; a
  replayed source whose records stop for three of its periods reports no liveness (source: implementation, for
  the owner's approval as a change request to Section 24.9)
- 2026-12-01 Local conformance runs four groups of checks: descriptor (schema, settings, tuple, model pins, the
  Actuator's audience), contract (documents against their contracts, no fault of the logic's making, every
  capability called), hostile (13 hostile acts at chosen calls of the logic and two on the stream layer, each
  caught with its fault and nothing of it emitted or submitted; an act the replay does not reach fails as not
  exercised) and overhead (the logic's latency and the runtime's overhead at p99 within capabilityLatencyP99)
  (source: implementation, for the owner's approval as a change request to Section 24.9)
- 2026-12-01 The marker stale of the Monitoring System counts the source's period with the staleness threshold:
  for the patterns with an expected count, an observation is stale where its latest record is older at the
  window's end than the period and the threshold together; for the others, than the threshold. This replaces
  the rule of the same day for the marker, under which a poll every 15 s against a threshold of 5 s marked most
  windows stale (source: implementation, found by the reference run; for the owner's approval with the rules
  of 1.4)
- 2026-12-01 The Actuator's audience in examples/contracts/runtime/runtime-config.act.yaml becomes the workload
  identity of the instance's Actuator as the specification forms it,
  spiffe://unity6g.example/d/tx-1/agent/link-assurance-i-0042/act; the example carried the descriptor's whole
  identity, and the mediator's tokens were refused at the last mile (source: specification; a difference from
  it fixed in the example)
- 2026-12-02 The questions on the specification wait for its publication, when the work is done: the change
  requests of the decision log, the proposals of its Section 29.3 and the Analytics Engine's staleness are
  settled then, and until then the code and its provisional contracts stand as written; the specification stays
  in the shared doc, out of this repository (source: owner)
- 2026-12-02 A command of device.config.set carries the device service's rules in the controller's form, with
  <if> for the interface; the TeraFlowSDN adapter resolves the link to its two ends and sets the rules on each
  end's device with its interface, the values as JSON text, and restores the ends it set when a later end
  refuses; a query answers each catalog parameter on which both ends agree. The reference agent's Translate and
  its twin follow (source: finding; Annex A.6 leaves the command's body to the binding)
- 2026-12-02 The fault proxy's version path reports the release the build carries, 7.0.0, from its settings,
  refusing to start where the release lies outside the catalog binding's versions, with the NBI image's revision
  from tfs-build-info, whose keys hold revisions and no release (source: finding) [refines: the proxy's version
  of 2026-11-30]
- 2026-12-02 TeraFlowSDN's ConfigureDevice re-applies every rule it is given: compute_rules_to_add_delete
  compares the first character of the stored value with the new value. The adapter counts on the binding's
  action types being idempotent; the fix is a recommendation for the fork (source: finding)
- 2026-12-02 Change request: the key of a record on a flow's stream (the specification's Annex A, the flow
  message on the Data Continuum: "key the managed object and metric") is the canonical JSON (RFC 8785) of the
  array of the object and the metric's catalog identity without its version, ["link-0041","transport/metric/rsl"]:
  an object's identity may hold any character, so a separator could appear in it, and without the version the
  records of one object and metric keep one partition and their order across a new version of the metric. The
  code uses it until the specification's publication, when the owner decides (source: finding, the laptop
  session's question in to-cloud/0014)
- 2026-12-02 Change request: the headers of a flow's record on the stream layer (the specification's Annex A
  names their contents, the binding, the message's identity, the generation, the schema and the egress time) are
  u6g-binding, u6g-message (the envelope's id), u6g-generation, u6g-schema (the envelope's contract) and
  u6g-egress (RFC 3339 in UTC to the millisecond), in that order; the value is the envelope's canonical JSON
  (RFC 8785). The code uses them until the specification's publication (source: finding)
- 2026-12-02 The stream layer's client is aiokafka (Apache 2.0, the licence of dependencies already held): a
  Monitoring System's binding at most once asks the leader's acknowledgement and drops what the stream layer does
  not take, counting it; at least once asks every replica's with the producer's idempotence and raises (source:
  finding)
- 2026-12-02 The lab's Monitoring System publishes about 0.52 records a second for each link (five metrics each
  10 s, one each 60 s), about 1.6 a second from 18 keys for the example's three links, and nothing outside the
  cluster reads the stream: the topic's limit of 1 GiB per partition keeps its 7 days (source: finding, answered
  in to-laptop/0004)
- 2026-12-02 The source kind of TeraFlowSDN's monitoring component enters the catalog as
  transport/source/sdn-monitoring@1.0.0 (periodicStream, the adapter u6g_adapters_sources.tfs:MonitoringComponent),
  beside sdn-telemetry@1.0.0, the KPI framework's. The radio metrics name it in their next versions, with the
  contract transport/contract/link-observation and the examples, when the descriptor toolchain (item 0.5) checks
  a declared source against its metrics; until then the example's source sdn-telemetry keeps its kind (source:
  the decision of 2026-11-30)
- 2026-12-02 TeraFlowSDN's device service samples each device, endpoint and sample type for the KPI monitored
  last, until that KPI's window ends; the monitoring component monitors a KPI once, MonitorKpi of a KPI monitored
  before doing nothing even after its window ended or the device service restarted, and has no call that ends a
  KPI's sampling, DeleteKpi removing its descriptor alone (its later samples are written without device,
  endpoint and type). So the source adapter reads QuestDB by end and sample type, whichever KPI received the
  samples, sets a new KPI at each open and deletes only its label's KPIs it replaced, and sets a KPI anew at nine
  tenths of its window and after three periods of silence. Recommendation to the fork: MonitorKpi of a KPI whose
  subscription is gone subscribes it again, and a call ends a KPI's sampling (source: finding, the fork at
  f4748dd)
- 2026-12-02 A descriptor's canonical form is RFC 8785's form without integrity.contentHash and
  integrity.signature; its content hash is SHA-256 over it, as every digest of the platform; its signature a
  compact JWS with the payload detached, header {"alg":"EdDSA","kid":...} alone, over the content hash as written;
  the key is the one a trust store registers under the kid for the descriptor's trust domain, a JWK of OKP
  Ed25519 (source: implementation of the specification's u6g descriptor sign and [FW] 3.5.16)
- 2026-12-02 u6g descriptor lint closes the vocabularies the schema leaves open with the terms of [FW]: the
  authority modes, the operating modes and their triggers, the techniques by capability, the verification
  methods and timings, the authorization paths, the budgets of the latency classes, inter-domain as a global
  agent's domain; and reads the management bus of [FW] 3.5.10 as the specification's direct binding within a
  domain, so an insight, intent or outcome flow may be bound direct and an observation flow may not (source:
  implementation, for the owner's approval as a change request to the specification: the names of the
  descriptor's vocabularies)
- 2026-12-02 Change request to the specification's example descriptor (Annex B), from what lint found: the agent's
  operating mode is continuous, its Monitoring System being triggered periodically; the Monitoring System also
  polls transport/source/sdn-device-state, the catalog's source of transport/metric/modulation; the content hash
  and the signature are the toolchain's, and the runtime configurations pin the content hash as the descriptor's
  digest (source: implementation, for the owner's approval)
- 2026-12-02 u6g publish speaks the OCI distribution API v1.1 itself and writes the artifacts ORAS writes (an
  image manifest with its artifactType, the empty configuration, one layer each, the subject of a referrer), with
  the artifact types of docs/design/descriptor-toolchain.md; the specification names ORAS, which reads them alike
  (source: implementation, no new dependency)
- 2026-12-02 The example descriptor is signed with a key made for it, whose public part alone the repository
  holds (examples/contracts/keys/publishers.json); a change to the descriptor is signed with a new key (source:
  implementation)
- 2026-12-02 The reference agent takes a link's metrics defined at its near end from the link's first end, the
  first the controller names (end 0 of the monitoring component's source); its modulation's profile from the
  transmit modulation order, by the values of transport/metric/modulation; its capacity from
  LINK_TOTAL_CAPACITY_GBPS by the catalog's scale of 1000. The monitoring component has no KPI of the link's
  state, which stays a gap on the lab (source: implementation, for the owner's information: which end of a link
  is its near end)
- 2026-12-06 The laptop session's review of the three lab checks at 93e0ca8 (to-cloud/0015 and its attachment)
  found faults of the platform's code, fixed on branch item-0.7-lab-checks before the image is built: the stream
  check's consumer started without a topic knows none (aiokafka's bootstrap asks for no topic since 0.13.0); the
  fault proxy's client gave up on the controller after httpx's default of 5 s; the source adapter's second session
  got the first one's KPIs; both TeraFlowSDN checks could skip their teardown or stop it at its first error, and
  their removals counted for nothing in the exit status (source: finding, the laptop session's review)
- 2026-12-06 TeraFlowSDN's SetKpi answers the KPI it holds for the same device, sample type, endpoint, service,
  slice, connection and link, the description aside (ManagementDBTools.insert_KPI), and MonitorKpi of a KPI
  monitored before does nothing: so each new KPI of the source adapter carries a link identity of its own, a fresh
  UUID, which nothing else of TeraFlowSDN reads. The emulated driver names its sampling jobs by key, window and
  interval, refuses a repeat, and samples until the device goes, its end set for a window of 0 alone: so each
  session's window is the adapter's plus a share of up to one percent drawn at random, kept for its renewals,
  which the emulated driver refuses while its job samples on; on emulated radios each session adds a job until the
  radio goes. A KPI the component refuses to monitor is deleted at once, one whose MonitorKpi timed out is left
  for the next KPI of its key to retire. The device service keeps its devices' resource keys in memory, filled by
  AddDevice of a new device: after its restart it refuses every key of a device added before, so the source stays
  silent until the devices are added again (source: finding, the laptop session's review, read in the fork at
  f4748dd) [refines: the device service's sampling of 2026-12-02, whose renewal recovered from a restart in the
  stand-in alone]
- 2026-12-06 Change request: a TeraFlowSDN site holds the context and topology admin before any device or link,
  since the context component stores a device or a link in them alone (Device.py and Link.py of the context
  component, a foreign key of topology_device and topology_link); where the specification describes a TeraFlowSDN
  site, it names them as a precondition. The lab's scripts create them after each start (item-0.7-lab,
  tfs/admin-context.sh); both TeraFlowSDN checks fail their setup without them, adding nothing (source: finding,
  proposed by the laptop session; for the owner at the specification's publication)
- 2026-12-06 The lab checks' teardown: the objects go by their identities (uuid5 of their names), the link first,
  each removal on its own, straight to the northbound interface within 60 s; the teardown is a check, passing when
  the interface's lists (and for the monitoring check the component's KPIs of its label) hold none of the check's;
  the monitoring check deletes its KPIs once both radios are gone; a check that finds one of its objects before
  its setup fails the setup and leaves it, for the owner's word before any removal; SIGTERM ends the checks and the
  teardown runs within the pod's grace period (360 s and 150 s), under deadlines of 2400 s and 900 s. The
  controller check reads the link's ends before any PUT and runs the checks that configure only on the check's
  own radios (source: finding, the laptop session's review)
- 2026-12-06 The image of the fault proxy is u6g.local/faultproxy, a name no registry serves, taken from the
  node's store alone (imagePullPolicy Never); its base image is named by digest in the build argument BASE, which
  a build without it refuses, and the Dockerfile pins the digest the laptop session reports, this session's
  network reaching no image registry; hatchling and its five dependencies come from a lock with hashes
  (services/faultproxy/build-requirements.lock) in a build stage; the revision's argument and the labels come
  last. The proxy's client of the controller waits upstreamTimeoutSeconds at each stage of a request; its
  readiness probe allows 5 s; a NetworkPolicy admits its port to the pods of u6g-lab and its administration port
  to the controller check's pod and to pods labelled u6g.io/faultproxy-admin: "true" (source: finding, the laptop
  session's review)
- 2026-12-06 Recommendations to the fork, from the laptop session's review (read at ddd4aaf and f4748dd), beside
  those of 2026-12-02: the emulated driver sets a job's end for a window of 0 alone, the test inverted, and adds a
  job without replace_existing; DeleteDevice and ConfigureDevice wait in the queue of the identifier they are given
  and free the UUID's, so after a restart of the device service a second call by name waits for good; the device
  service rebuilds its devices' resource keys at its start; RetryDecorator takes max(delay, maximum) where min is
  meant, 15 waits of at least 5 s; the NBI's gunicorn has no --timeout, so a gRPC call longer than 30 s ends its
  worker; MetricsDBTools.run_query repeats without a pause where QuestDB answers an error text; SetKpi makes a new
  KPI on request, or MonitorKpi of a monitored KPI with another interval or window forwards it (source: finding)
- 2026-12-06 The path and the header of to-laptop/0002, point 4 (GET /u6g/v1/controller/version, a header on
  every reply), are withdrawn: the proxy's version path is GET /u6g/version with the release the build carries,
  as decided on 2026-12-02 (source: implementation, the laptop session's question 4 of to-cloud/0015)
- 2026-12-06 The catalog's radio metrics name the monitoring component's source kind: the next version of each
  metric whose TeraFlowSDN realization is a KPI sample type the source adapter reads (eighteen: rsl@1.3.0,
  capacity@1.2.0, and background-block-errors, bytes-received, bytes-transmitted, errored-seconds, mcs-rx,
  mcs-tx, modulation-order, mse, offered-traffic, per-rx, per-tx, severely-errored-seconds, snir, tx-power,
  unavailable-seconds and xpi at 1.1.0) names transport/source/sdn-monitoring@1.0.0 beside sdn-telemetry@1.0.0,
  a compatible extension, with a provenance of the monitoring component at f4748dd; the earlier versions stay.
  transport/contract/link-observation@2.2.0 carries rsl@1.3.0, mse@1.1.0, capacity@1.2.0 and
  errored-seconds@1.1.0. The reference descriptor 1.4.1 (a patch increment: its exposed contract is unchanged)
  declares sdn-monitoring@1.0.0 for its stream of KPIs and refers to these versions; it is signed with a new key
  of the kid example-publisher, whose public part replaces the earlier one in examples/contracts/keys, and the
  four runtime configurations pin its content hash. The Monitoring System's runtime configuration keeps the
  source's name sdn-telemetry, which the agent's logic and the replay read, with the kind sdn-monitoring@1.0.0
  (source: the decision of 2026-11-30, carried out once lint checks a declared source against its metrics)
  [carries out: the source kind of 2026-12-02]
- 2026-12-07 Change request: the catalog keeps a register of published descriptor versions. The specification
  has u6g publish register the version in the catalog (Sections 4.4 and Annex F.13) and [FW] 3.4 registers a
  descriptor in the catalog, while the catalog's interface of Section 6.5 is read-only and its ten kinds hold no
  descriptor. The catalog service of an AI/ML domain gains PUT /v1/agents/{id}@{version} with {"artifact":
  "oci://..."}, and GET /v1/agents, /v1/agents/{id} and /v1/agents/{id}@{version}. It pulls from the platform's
  registries alone, named when it starts, and records a version once the reference names one of them and
  resolves to a descriptor artifact by its digest, the artifact holds a descriptor
  valid against its schema, of that identity and version, in the repository of its publisher, its content hash
  and signature verify against the keys of its trust domain, and every catalog reference it makes resolves in
  this catalog; the same artifact again is answered as it stands (200), another one for a registered version is
  refused (409), and a recorded version stays as recorded ([FW] 3.5.19). The record holds the identity, version,
  kind, name, publisher, domain, trust domain, artifact, content hash, kid and the time of the registration; u6g
  agent instantiate will resolve <id>@<version> through it. The full validity rules stay with lint and admission.
  Left for later: the publishers' keys bound to their organizations (u6g publisher create), the caller's identity
  and the policies of Section 22 on the interface, credentials for pulls from a private project, and the register
  across several AI/ML domains (source: implementation, for the owner's approval) [refines: Section 6.5]
- 2026-12-07 The toolchain follows the specification's forms (Section 3.2, Annex F.13). The descriptor artifact
  is oci://<registry>/<publisher>/<descriptor-name>@sha256:<hex>, the manifest's digest, in the repository of
  the publisher's organization and the last part of the identity; its type and its one layer's media type are
  application/vnd.unity6g.agent-descriptor.v3+json, the layer the descriptor in RFC 8785's form, so one
  descriptor is one artifact however it was written; a version with build metadata is refused, as an OCI tag
  cannot hold it. u6g publish takes the agent's directory, whose agent file names the descriptor or which holds
  descriptor.yaml, then --registry and --catalog; sign takes --key openbao://<mount>/keys/<name>, the key's name
  its kid, at BAO_ADDR with the token in BAO_TOKEN, or a JWK file for development; verify takes a file or a
  published artifact; resolve and lint take --catalog <url> as well as a directory, resolve printing the kind
  and digest of each reference. The verification of a descriptor's integrity moves to u6g.integrity and the OCI
  client to u6g_catalog.oci, shared by the toolchain, the catalog and admission (source: implementation)
  [refines: u6g publish of 2026-12-02, whose descriptor artifact was application/vnd.unity6g.agent.descriptor.v1
  with the YAML source]
- 2026-12-07 A publisher's key verifies its own publisher's descriptors alone, as [FW] 3.5.16 has it ("the key
  registered for the publisher in the agent's trust domain"); until now any key of the trust domain verified
  them. A trust store, the stand-in of the trust domain's key registry, lists each trust domain's publishers and
  each publisher's keys: {"trustDomains": {"<domain>": {"publishers": {"<org>": {"keys": [JWK]}}}}}; the
  example store moves to that form. u6g publisher create <org> --trust-domain <domain> makes, in OpenBao, the
  transit engine's Ed25519 key <org>-publisher (the spec's example openbao://transit/keys/example-publisher),
  the policy u6g-publisher-<org> (signing with that key, reading its public part) and the entity
  publisher-<org> with that policy and the metadata of its organization and trust domain, and prints the entry
  of the key registry; --trust <file> writes it into a trust store file. The signature's kid is the key's
  name; kids that name the version of a rotated key, and the login of a contributor's pipeline bound to the
  entity, come later (source: implementation, [FW] 3.5.16) [carries out: the publishers' keys bound to their
  organizations, left for later on 2026-12-07]
- 2026-12-07 Change request: observations and insights carry the cycle's trace context in their envelopes, an
  optional traceparent (W3C Trace Context) the runtime writes at egress, as intents and outcomes carry theirs.
  In Section 23.1 the observation's trace context travels in its envelope and the insight continues it, and the
  envelopes of Section 5.1 list traceparent for intents and outcomes alone. The Monitoring System's publication
  of an observation is the root span of its cycle; each capability's stages are children of the inbound
  envelope's trace context; the egress stamps its span's on observations and insights, the mediation stage its
  span's on the intents it forms, and the Actuator its last step's on the outcome (source: implementation, for
  the owner's approval) [refines: Section 5.1]
- 2026-12-07 The runtimes record through the OpenTelemetry API, a dependency of the runtime (Apache 2.0, a
  licence already held; the lab's image gains opentelemetry-api 1.45.2, a download that waits for Efi's word
  with the image's others); the SDK and its OTLP exporter come with the process that hosts a runtime (item
  1.9), and the tests use opentelemetry-sdk. Spans carry u6g.instance, u6g.generation, u6g.capability and
  u6g.domain, and u6g.correlation, u6g.action_type, u6g.verdict, u6g.outcome, u6g.kind where they apply;
  Prometheus receives them as labels u6g_*, and the resource attributes domain_kind and latency_class, which
  the agent host sets, as the labels the recording rules of Section 23.3 select on. Beside the metrics of Section
  23.2, u6g_outcomes_total and u6g_verdicts_total feed the dashboards. The reconfiguration time runs from the
  intent's formed time to the controller's acknowledgement of the change verification confirmed, which the
  Actuator now records; the loop time waits for the intent to carry the event time of its earliest observation
  (source: implementation)
- 2026-12-07 Change request: the functional specification's template is the toolchain's own, by the owner's word
  of 2026-12-07 ("use your own template"); the owner has no workbook named "Functional Specifications v7", which
  [INST] 1.5 Section 21.2 keeps as the template. u6g descriptor init --template <file> writes it from the
  descriptor's schema, as the tuple specification template of [FW] 3.4: the sheets Guide; Agent, the
  descriptor's fields outside the four capabilities; Objectives, one row per objective (KPI, Direction, Target,
  Window, At-risk margin, Rank); and MS, AE, DE and ACT, each capability's fields in the groups of [FW] 3.4,
  Role (tuple), Placement (deployment), Inputs, Processing and Outputs (functions), Configurable parameters, and
  Non-functional requirements (capabilityLatencyP99, failurePolicy). A row's Field is the path of the field it
  fills (functions.ms.sources[0].kind, functions.ms.windows.default), its Value text, or a list or an object in
  YAML's flow form; an objective's Target is a number, an object or the moment it is bound. u6g descriptor init
  --from-workbook <file> -o <dir> writes <dir>/descriptor.yaml as a new file: each field from its row alone,
  each required field the workbook leaves empty null with the comment "to fill" and an object it requires with
  its own required fields to fill ([FW] 9.2), identity.functionalSpecification the workbook's path from the
  directory and the SHA-256 digest of its bytes, the content hash and the signature null on lines of their own
  for sign. A workbook holding anything init cannot place is refused with every problem, each with its sheet and
  row, and nothing written. The workbook is read and written with Python's standard library, so the toolchain
  takes no new dependency (source: the owner's word and implementation, for the owner's approval) [refines:
  Section 4.4 and Annex F.13, u6g descriptor init]
- 2026-12-07 The owner approves the two change requests of 2026-12-07 above, the catalog's register of published
  descriptor versions and the trace context in the envelopes of observations and insights, and the image's one
  new package, opentelemetry-api 1.45.2, for the images built from bb3cb02 on: "Yes, both approved", by voice at
  14:14, in answer to those two questions. This session first read it as the go-ahead for the image at cb57e41
  and the three checks (to-laptop/0008) and corrected that in to-laptop/0009; those wait for the owner's
  go-ahead, given at the laptop
- 2026-12-07 The agent host's custom resources follow Annex A.4 field by field, in the API group
  agents.unity6g.io, version v1alpha1, namespaced: AgentInstance, Capability, Binding, AuthorityCopy, Hold and
  Delegation. Each definition's schema validates the fields and their closed values (a phase, an authority state,
  a gate's outcome, a binding's kind, delivery and state, a hold's kind, a delegation's phase and answer); where
  Annex A.4 gives alternatives, a binding's producer or consumer and a hold's holder, exactly one is given; the
  free-form parts (the values bound at instantiation, affinity and separation, accelerators, the control scope, a
  grant's bounds, a KPI's target, a delegation's limits) keep their unknown fields. The status is a subresource
  the operator alone writes. python -m u6g_agenthost crds writes the definitions into crds/ from
  u6g_agenthost.crds, and a test checks the files against it (source: implementation) [carries out: Annex A.4]
- 2026-12-07 The agent host resolves each capability's runtime configuration (Annex B) from the admitted
  descriptor, the catalog, the instance, the placement and the site alone, and settles what Annex B leaves open
  as follows: the deadlines and the mediation deadline are the placement's (Sections 15 and 18.7, item 1.10),
  and the resolution refuses them unless each deadline is at least its capability's declared latency and the four
  fit the loop budget ([FW] 3.7.3); a binding is named b-<instance number>-<producer>-<consumer>, as Annex B's
  example; the logic's state policy is persisted for a stateful deployment and retained for a statefulRetained
  one, as Annex A.4's logicState, and absent for a stateless one; the parameter block is the function's, empty
  where it has none; an input's schema is its flow's contract, the Monitoring System's for an observation, the
  catalog's contract that carries the insight types for an insight and the action types for an intent or an
  outcome; the Monitoring System names each declared source as the site names the domain's source of its kind,
  and reads each metric from the first source its catalog entry names among the declared ones, a state's unit
  being 1; the safe intent's reason is the one code of the family DEC-SAFE- the function declares; the Actuator
  rolls back by the catalog's rollback where the descriptor declares catalog and the action type has one. A value
  none of the five places holds is a problem, and every problem is reported at once. Three values of the runtime
  configuration's examples follow the descriptor: the Analytics and Decision Engines' logic images are the
  descriptor's artifacts, the Analytics Engine's state policy is persisted, and the Actuator's parameter block is
  empty. The Monitoring System's example, like the reference replay, reads modulation, errored seconds and the
  link state from sources other than the catalog's first, and stays until the replay records them so (source:
  implementation) [carries out: Annex B, Section 19.2 step 6]
- 2026-12-07 The agent host realizes a local agent as sequence 19.2's step 6 has it, in that order: it verifies
  the grant, creates the AgentInstance, opens the agent's topic unity6g.agent.<resource name>, registers each
  capability's SPIFFE identity, realizes the service tree through the DMO, deploys the capabilities, binds the
  flows and creates the enforced copy, admittedNotActive; it reports each step and returns the resolved
  configuration to the registry, and the AgentInstance turns Gating. Before anything is created it checks the
  descriptor's content hash, the grant, the runtime configurations, the pods and the flows, and refuses an
  instance realized already, with every problem at once. Each thing is written to the resolved configuration
  before it is created, the record kept as the ConfigMap rc-<resource name>-g<generation>; when a step fails,
  every entry closes in the reverse order, the generation's leases are revoked, and the record and the
  AgentInstance go, as the step created them. An entry that cannot close stays with its error and the
  AgentInstance stays Failed until sweep() closes it, and a new realization of the instance sweeps first.
  Termination runs in the order of Section 19: Terminating, the copy suspended, the open transactions settled
  and the unresolved reported, the controller bindings released, every other entry closed, the leases revoked,
  the agent deregistered and its generation retired, AgentTermination, then the topic; a stopped termination
  is run again (source: implementation) [carries out: Sections 15.7 and 19.2]
- 2026-12-07 The objects of a realization: Kubernetes names <resource name>-<suffix>, every object labelled with
  the instance and the generation; one pod per deployment group and one for each other capability, a runtime
  and a logic container per capability, the logic container as Section 22 has it (the descriptor's image, the
  two sockets and a scratch volume, a read-only root file system, every capability dropped, the site's seccomp
  profile, no token), the service account token projected into the runtime containers alone; the SPIRE entry of
  a capability selected by the namespace, the pod's service account and the runtime container's name; the Rust
  runtime in the real-time class and the Python runtime in the others; a baseline network policy for every pod
  of the instance (the name service and the platform's namespace), one per pod for what the services of its
  tree name, and a pair per call between runtimes (each direct binding and the Actuator's read-back at the
  Monitoring System); the streams of the Data Continuum as Strimzi KafkaTopics and the access lists as one
  KafkaUser per capability, named as the site's principal-mapping rules name its workload identity, both in the
  namespace the stream layer's operators watch (source: implementation) [carries out: Sections 14, 15.1 and 22,
  Annexes A.4 and B.3]
- 2026-12-07 Change request: Annex B.3 gains U6G_PORT, the port the runtime container serves its flows on, set by
  the agent host: 8443 for the first capability of a pod and the next ports for the others, as the runtimes of
  one pod share its network; each capability's Service maps 8443 onto it, so that addresses keep the form
  <resource name>-<capability>.<namespace>.svc:8443 (source: implementation, for the owner's approval)
  [refines: Annex B.3]
- 2026-12-07 The binding manager (Section 14.3) takes each flow's latency demand from the placement, which allots
  each declared flow its latency (Placement.transport); a local binding needs both capabilities in one pod; in a
  direct binding the producer's runtime serves observations, insights and feedback as server streams and the
  consumer's runtime serves intents as unary calls (Section 14.2); the range a consumer pinned at a version is
  the later versions of the same major version ([FW] 8.6); a Binding is named <resource name>-<flow>, labelled
  with the runtime's binding name b-<number>-<producer>-<consumer>; an Actuator whose feedback is published on
  the Data Continuum may write the domain's outcome stream u6g.outcomes.<domain>. The codes BND-NO-KIND,
  BND-SCHEMA, BND-PROBE and BND-CLOSE of Annex C enter the catalog in the category lifecycle (source:
  implementation) [carries out: Sections 14.2 and 14.3, Annex C]
- 2026-12-07 The grant travels as {registry, ref, signature}, the signature a JSON Web Signature in its compact
  form, EdDSA over Ed25519, whose payload is the grant: iss the admitting AI/ML domain, jti the grant's identity,
  sub and gen the instance and its generation, descriptor its content hash, ceiling, band, controlScope,
  narrowedBounds, iat and exp; the key is named by its RFC 7638 thumbprint, and the agent host verifies it
  against the AI/ML domain's key set and every claim against the request (source: implementation) [carries
  out: Section 19.2 step 6]
- 2026-12-07 The enforced copy (Sections 15.2, 15.3, 15.5 and 15.6): the agent host keeps each instance's copy as
  its AuthorityCopy and changes it in four ways, each under the copy's lock: lower (a state below the current
  one, named by its cause; a state at or above it is refused, as raising takes a signed record), withdraw and
  restore (a hold takes <object>/<parameter> or a whole object out of the control scope, its release returns
  it), end a grant, and apply an authority record. An authority record is a JSON Web Signature of the type
  u6g-authority-record+jwt with a key of the AI/ML domain that admitted the instance, whose claims are jti,
  sub, gen, seq (following the last applied), state, cause and iat, and where present ceiling, band,
  narrowedBounds and liveGrants; a record deciding a state above the ceiling it leaves, or terminated, is
  refused, and the last applied stays as lastRaise. Every change applied increases the version by one and
  stamps when and why, a change of state is reported as AuthorityStateChange, and the watchers receive the new
  snapshot; a change that changes nothing keeps the version. The copy's control scope is {"objects": {<class>:
  [<id>]}, "held": [...]}, its narrowed bounds name parameters by catalog reference, and its live grants carry
  their bounds in the form of the snapshot's ActionSpaceView. AuthorityService refuses a watch or an event of an
  instance the agent host does not hold, or of another generation, with FAILED_PRECONDITION and
  PRE-AUTHORITY-UNKNOWN, and counts each event by instance, generation and kind for the demotion engine (source:
  implementation) [carries out: Sections 15.2 to 15.6, Annex A]
- 2026-12-07 Change request: the AuthorityCopy of Annex A.4 gains changed and cause, when and why the copy last
  changed, which its snapshot carries (Section 15.3, the snapshot's fields changed and cause) (source:
  implementation, for the owner's approval) [refines: Annex A.4]
- 2026-12-07 The owner approves the change requests of Annex B.3 (U6G_PORT) and Annex A.4 (the AuthorityCopy's
  changed and cause), and sets how change requests proceed until the specification's next version, which the
  owner releases once the implementation is done with every change it needs: a small change request takes
  effect once recorded here with its reason, and a major one, a change of concept or of an interface others
  build on, is discussed with the owner before it takes effect. By voice at 17:25: "if those are just small
  ones, it's okay to go ahead" (source: the owner's word)
- 2026-12-07 The owner approves the download of Kopf and its helper packages into the development environment,
  provided the site's network lets it through: "it is okay to download", by voice at 17:25. uv resolved kopf
  1.45.2 with aiohappyeyeballs 2.7.1, aiohttp 3.14.5, aiosignal 1.4.0, frozenlist 1.8.0, iso8601 2.1.0,
  jsonpatch 1.48, multidict 7.2.1, propcache 0.5.4, python-json-logger 4.2.0 and yarl 1.25.1 from PyPI through
  the proxy, with no block, about 14 MB installed; their licences are MIT, Apache 2.0, PSF 2.0, BSD-2-Clause
  and BSD-3-Clause. They enter the agent host's dependencies and the lockfile (source: the owner's word)
- 2026-12-07 The enforced copy has several writers (the service, a termination, another process of the agent
  host): each change replaces the copy at the resource version it read (Cluster.replace, Conflict where it
  changed since) and is tried again on the newer copy, eight times at most, so that no change overwrites
  another. A record is checked against the AgentInstance after each read of the copy and refused from the
  moment the instance is Terminating or its AgentInstance is being deleted; as termination turns the
  AgentInstance Terminating before it suspends the copy, a record racing it is applied before the suspension or
  refused. Termination suspends the copy through the copies (Copies.suspend, cause DEM-LIFECYCLE), reported as
  AuthorityStateChange (source: implementation) [carries out: Sections 15.2, 15.5 and 19; [FW] 3.4.7]
- 2026-12-07 The operator (Section 15) runs Kopf in the agents' namespace, one process (standalone), Kopf's state
  in annotations under agents.unity6g.io and its finalizer agents.unity6g.io/agent-host, no status written by
  Kopf. Each instance's procedures and handlers run under a lock of the instance. An AgentInstance being deleted
  is terminated where realized (its record then goes) and swept otherwise, the deletion waiting while something
  is left; an AgentInstance found still Realizing once no procedure of it runs (at the operator's start, or as
  it appears) stopped with the agent host: it turns Failed with the reason agentHostStopped, is reported
  failed, and is swept; one found Terminating is terminated again; a Failed one is swept at an interval and
  goes once nothing is left; every change of an AuthorityCopy wakes the copy's watchers. A new realization of a
  failed instance closes what the earlier attempt left and keeps the AgentInstance, and an AgentInstance being
  removed is not realized again until it is gone. An AgentInstance names its instance by its grant's subject,
  checked against its name (source: implementation) [carries out: Sections 15 and 19; [FW] 3.5.1 and 3.5.20]
- 2026-12-08 The owner sets how the bus is used: the requests to start and stop an agent follow the structure of
  the IDMO's reference implementation, its topics and its messages as its domain service adapter uses the bus,
  with nothing of it made anew. By voice at 13:59: "you should only use the structure from the implementation
  documents ... so we should be aligned with how to use the bus, not to reinvent" (source: the owner's word)
- 2026-12-08 The bus as the adapters use it (Section 14.1; u6g_adapters_idmo): the topics of [IDMO-RI] by their
  names, a domain's pair named from the identifier the IDMO assigns at registration, and the agent's topic
  unity6g.agent.<resource name>; every message the reference implementation's base message {message_type,
  domain_id, correlation_id, payload}, its record the message's compact JSON in UTF-8, with no key and no
  headers; the agent families' types named as the classes of their payloads' models, beside the IDMO's own, each
  with the envelope of Annex A.3 as the base message's payload and its own payload inside it, the base message's
  correlation_id the envelope's correlationId. domain_id names the domain on whose pair the message travels and,
  on an agent's topic, the sending domain. Beside the reference adapter, with the records unchanged: each
  consumer is in the group <group>.<topic> and commits a record once handled, a handler that fails reads it
  again, and the producer waits for every in-sync replica with idempotence, so that each request is answered
  once (Section 19.1); the down topic is read from its latest record at the group's first start, as the
  reference adapter reads it, and an agent's topic from its first. The domain's identifier at the IDMO is a
  setting of the agent host apart from the site's domain name (source: implementation, on the owner's word
  above) [carries out: Sections 14.1, 17.6 and 19.1; Annex A.3]
- 2026-12-08 The payloads' schema subjects are unity6g.bus.<message type> at version 1.0.0 until the bus's schema
  registry publishes them; a receiver refuses another subject or another major version (source:
  implementation) [refines: Annex A.3]
- 2026-12-08 An AgentInstantiationRequest is taken from the domain's down topic where it is addressed to the
  domain, from the AI/ML domain whose registry signed the grant or from the IDMO: an AI/ML domain's identifier at
  the IDMO is taken to be its registry's name, until the specification relates the two. The descriptor is
  fetched by its digest, and the placement is the one the domain's feasibility answer fixed (the ports
  Descriptors and Placements). Each step is reported on the agent's topic, the two before it opened once it has,
  and the resolved configuration ends the exchange (source: implementation) [carries out: Sections 17.6 and
  19.2]
- 2026-12-08 Change request: an instantiation that ends without an instance is answered on the domain's up topic
  with its diagnosis, since the realization closes the agent's topic with everything else before it answers;
  Section 17.6 names the agent's topic for AgentInstantiationStatus (source: implementation; small, in force with
  this record) [refines: Sections 17.6 and 19.2]
- 2026-12-08 A termination is asked with AgentTermination on the agent's topic, with its cause, by the
  instantiation's requester or the agent's owning AI/ML domain, and answered with AgentTermination: the domain's
  confirmation of deactivation, the transactions left unresolved and whether every entry closed. The
  AgentInstance then goes, so that the operator finishes what the termination left. A termination not asked over
  the bus, and each change of authority state (AuthorityStateChange: from, to, cause, the copy's version and
  time), are published to the instantiation's requester on the agent's topic (source: implementation) [carries
  out: Sections 17.6, 19.1 and 19.8]
- 2026-12-08 Each request is answered once (Section 19.1): the answer owed is kept from the request's acceptance
  as the ConfigMap ans-<resource name>-g<generation>-<operation>, accepted and then answered with the message
  given; a repeat under its key gets that message, or nothing while it is owed; another key for the same
  instance, generation and operation is refused, unless the earlier instantiation ended without an instance.
  Refusals carry their diagnosis, GEN-STALE for an older generation, and are not kept. Every message of an
  exchange carries the request's key and, as causation, the message before it; a message the agent host begins
  carries the key <instance>/<generation>/<domain>/<operation>. At its start the endpoint gives each answer still
  owed by a procedure that stopped with it, a realization still Realizing and a termination still Terminating
  being the operator's. The kept answers are pruned in a later step (source: implementation) [carries out:
  Section 19.1]
- 2026-12-08 The lab checks' stops, on the laptop session's review of the runs of cb57e41 (to-cloud/0020): the
  stream check handles SIGTERM as the other two do, so a signal ends its checks as a failed run and its summary
  comes after its two clients stop; from the teardown on, the three hold SIGTERM and SIGINT alike; a setup POST
  counts as unanswered from its sending until its answer, and the teardown gives the note of a late radio
  first. The Jobs' grace periods hold their stops: 90 s for the stream check's two stops of up to 30 s each, 420 s
  for the monitoring check's teardown of about 400 s at the longest (it was 150), and 360 s for the controller
  check's of about 330 s. The checks image's base is pinned in the Dockerfile by the digest of python:3.12-slim's
  index that Docker Hub listed on 2026-12-07, on which the lab's image of cb57e41 was built (to-cloud/0019), as
  to-laptop/0007 promised; --build-arg BASE names a newer one (source: the laptop session's review)
- 2026-12-08 The agent host's process (Section 15): python -m u6g_agenthost run reads the configuration file
  --config names, /etc/u6g/agenthost.yaml where it names none (schemas/agenthost/agenthost-config.schema.json),
  and refuses it with every problem and status 2: its form and durations first, then together, before anything
  connects, the files it names (each AI/ML domain's key set, the catalog as a signed snapshot verified at the
  start or as code for development, the TLS files of the bus's clients and of the AuthorityService). One event
  loop serves the operator (Kopf, with its liveness endpoint), the agents' topics, the bus's client, the
  AuthorityService and the endpoint on the bus, started in that order; SIGTERM and SIGINT stop them in the
  reverse order, the operator last with a stop of its own, as Kopf cancels, as it ends, every task of the loop
  begun after its start (source: implementation) [carries out: Section 15]
- 2026-12-08 Each system the realization acts on is named in the agent host's configuration with what serves
  it, nothing taken by default: the agents' topics on the bus through its administration (one partition each,
  so that an instance's messages keep their order, with the site's replication; a topic that exists or is gone
  is no error) or the stand-in; the admitted descriptors as files sha256-<hex>.yaml by the digest of their
  reference, standing for the OCI registry; the placements as files <resource name>-g<generation>.yaml
  (schemas/agenthost/placement.schema.json) until the agent host answers AgentFeasibilityRequest; SPIRE's
  entries, the DMO's services, the bindings' measurements, OpenBao's leases, the fabric endpoint and the
  Actuator's transactions the stand-ins of u6g_agenthost.memory, which keep what they hold in memory alone,
  until their site sides are built. A file that cannot be read or does not hold refuses the request with its
  problem (source: implementation) [carries out: Sections 15, 17.6 and 19.2]
- 2026-12-08 The agent host's mutual TLS comes from files a SPIFFE helper or the site's issuer writes into the
  pod (Section 22.2): the certificate chain, its key and the authorities, checked to hold together. The
  AuthorityService requires each runtime's certificate and reads the files again at the next handshake once one
  changed, the current ones serving until the new ones hold together; the bus's clients read theirs at the
  start, their renewal following with SPIRE's side of the ports (source: implementation) [carries out: Section
  22.2]
- 2026-12-08 The agent host's chart (deploy/charts/u6g-agenthost), which the specification's steps for a new
  domain install: its values are the image, the resources, the time to stop, the Secrets and ConfigMaps
  mounted for the files the configuration names, and the configuration, none with a default, so that Helm
  refuses values that lack one with each problem (values.schema.json, draft 7, the configuration's schema in
  it). It makes the custom resources (crds/, installed with the first release, which Helm neither upgrades nor
  deletes), a service account with a Role and a RoleBinding in the agents' namespace and in the stream
  layer's, the configuration's ConfigMap, one pod that Recreate replaces, as Kopf runs standalone, and the
  AuthorityService's Service, named after config.site.authority, which must name a Service of the release's
  namespace on the port the service listens on. crds/, values.schema.json and files/ are written from the code
  by python -m u6g_agenthost chart (source: implementation) [carries out: Sections 15 and 28.1]
- 2026-12-08 The agent host's access is the cluster's calls and the operator's watches
  (u6g_agenthost.kube.rules): in the agents' namespace, the kinds it creates there to get, list, create,
  patch, update and delete, the status of its custom resources, the watches of the AgentInstances and the
  AuthorityCopies, and Kopf's events; in the stream layer's, its KafkaTopics and KafkaUsers; nothing
  cluster-wide, Kopf's scanning being off. The cluster lists each kind by label in the namespace it creates
  that kind in, where it listed every kind in both namespaces (source: implementation) [carries out: Sections
  15 and 22]
- 2026-12-08 The agent host reads its configuration's numbers as YAML 1.2 does: Helm's toYaml writes the small
  ones as 5e-05, which YAML 1.1 reads as a string (source: implementation)
- 2026-12-08 The chart is rendered in the pipeline, whose runners have Helm; the development container has
  none, so its two tests that render the chart skip here and fail in the pipeline where Helm is missing
  (source: implementation)
- 2026-12-08 The agent host answers AgentFeasibilityRequest (Sections 16.1 and 19.2, step 3) as [FW] 3.8 gives the
  effective latency and the class assignment (u6g_agenthost.feasibility). The pods: each group the descriptor
  declares, then each capability alone, each at the first tier the site offers (site.tiers) among those every
  capability of the pod allows, in its first capability's order of preference. The affinities: to a source, one of
  the domain's sources; to a controller, one the domain reaches (site.controllers); to another capability, the
  same tier; any other is refused. Each flow's binding: the first kind the descriptor permits that the site
  achieves at the flow's rate, freshness and delivery, with the latency the site gives for it. The loop's latency:
  the capabilities' declared latencies, the bindings on its path (its observation, insight and intent flows), the
  runtimes' overhead per cycle (platform.overhead), and per action type the fabric's verdict latency
  (site.mediation) where it is mediated, none under an envelope or a policy, and the catalog's typical latency of
  the declared verification method within the transaction, the declared timeout where the catalog gives none, none
  where it is deferred; the largest over the action types. The class: the declared one where the latency lies
  within the budget; else, where the class policy is acceptLower, the class whose range holds the latency, with
  the latency as the budget; else a refusal; a real-time agent's every action type is authorized by an envelope or
  a policy and verified later; an offline agent's budget is its loop's latency. Every problem is in the diagnosis
  with ADM-FEASIBILITY, and the runtime configurations are resolved with the fixed placement, so that the domain's
  facts the realization needs are checked at feasibility too (source: implementation) [carries out: Sections 16.1
  and 19.2; [FW] 3.8]
- 2026-12-08 The placement a feasibility answer fixes carries the effective class and budget, and each term of the
  loop scaled by the budget over the loop's latency: each capability's deadline, the mediation deadline and each
  flow's latency, so that each deadline is at least its declared latency and the loop's terms fill the budget. The
  resolution holds the deadlines to the placement's budget (schemas/agenthost/placement.schema.json), which lies
  beyond the declared one where the class is lowered. The realization holds the placement's class and budget to
  the declaration: the declared ones, or a slower class or a longer budget where the class policy is acceptLower,
  the lowering kept as a warning of the resolved configuration (its record's warnings); a placement faster than
  the declared class, or lowered against the class policy, is refused (source: implementation) [carries out: [FW]
  3.7.3 and 3.8]
- 2026-12-08 The agent host answers each AgentFeasibilityRequest once per key on the domain's up topic and keeps
  the answer as the ConfigMap ans-<resource name>-g<generation>-feasibility; a request under a new key for the
  same generation is answered anew, its answer replacing the earlier one. It takes the request from one of the
  domain's AI/ML domains or the IDMO, and refuses one for a generation older than the instance's as GEN-STALE. The
  instantiation of a generation takes the placement its kept feasibility answer fixed, and is refused where that
  answer refused the agent or none was given (source: implementation) [carries out: Sections 19.1 and 19.2]
- 2026-12-08 The agent host's configuration gives the domain's facts the feasibility answer needs: site.tiers, the
  tiers the site offers in its order; site.controllers, the controllers the domain reaches; site.mediation, the
  fabric's verdict latency at the 99th percentile; platform.overhead, the runtimes' overhead per cycle at the 99th
  percentile. systems.placements names the answers (kind answers), or for development the placements' files
  (source: implementation) [carries out: Sections 15 and 19.2]
- 2026-12-08 The placement a feasibility answer fixes gives each capability its tier, the tier of the pod that
  holds it, where the answer found the latencies the placement allots; the realization pins each pod's Deployment
  to that tier alone, by the node label platform.tierLabel names. A placement that gives a pod two tiers, a tier
  one of its capabilities does not allow or none, or a tier to a capability the agent does not realize, is refused
  before anything is created. The Capability resource keeps the declared tiers (source: implementation) [carries
  out: Sections 19.2 and 22; [FW] 3.8]
- 2026-12-08 The bus's clients take renewed TLS files at their next connection (u6g_agenthost.tls.ClientContext):
  each new connection takes an SSL context built from the files as they are, read again once one of them has
  changed and they hold together, so that a renewed certificate serves without a restart and connections made
  already keep theirs; files that do not hold together leave the current context serving. The context is Python's
  default one, which since Python 3.13 verifies X.509 strictly: the certificates of the bus and of the agent host
  carry the authority key identifier, and their authorities a subject key identifier and key usage, which the
  lab's check of the bus's TLS confirms for the site's issuers (source: implementation) [carries out: Section
  22.2]
- 2026-12-08 The agent host pulls each admitted descriptor from the OCI registry its configuration names
  (systems.descriptors, kind registry), by the reference the request names,
  oci://<registry>/<repository>@sha256:<hex> (Section 3.2), and from no other registry: the manifest by its
  digest, its one layer of the descriptor's media type, each checked against its digest by the toolchain's client
  (u6g_catalog.oci). The grant names the descriptor's content hash, which the realization checks, so the pull
  verifies no signature of its own. The credentials are explicit, anonymous or a user and its secret in files read
  at each pull, so that renewed ones serve; files of descriptors stay for development (source: implementation)
  [carries out: Sections 3.2, 15 and 19.2]
- 2026-12-08 The owner approves the proposals of three questions of 2026-12-08: the gate runner reaches the
  runtimes by a call on each runtime's flow port that runs one check within its deadline and answers with its
  evidence and reason code (GATE-...), the Actuator inhibited while the copy is admittedNotActive and the
  correlated dry run begun at the Monitoring System under one trace; the demotion thresholds are declared in the
  grant; the registry's relay publishes AuthorityRecord on the agent's topic, its payload the record's compact
  JWS. The specification takes every decision of this log since 1 December 2026, laid in the shared doc as
  suggestions the owner accepts, and its date moves to 8 December. In chat at 22:59, "go on and update", and the
  choice "Spec: all decisions since 1 Dec" (source: the owner's word)
- 2026-12-08 The gate runner's call on a runtime's flow port is FlowService.GateCheck, named so in the
  specification's update (Annex A.1) (source: implementation) [carries out: the owner's approval above]
- 2026-12-08 The specification's update is laid in the shared doc as 120 suggestions of this session, open at the
  doc's revision 194: the byline and the introduction dated 8 December; every decision of 2 to 8 December in the
  sections it touches (3, 4.4, 5.1, 14, 15, 16, 17.6, 19, 20.1, 21.1, 22, 23, 28.1, Annexes A to C); Section 29.1
  gains each decision with its date and source (a new table, Agent host and bus), 29.2 the edition's changes, 29.3
  the proposal WatchBindings, and 29.4 two open questions while the answered question on TeraFlowSDN's interface
  version goes. Left out as the lab's or the repository's: the lab's sizing, checks, image and stops, the fork's
  recommendations, the example's key, the dependency approvals' details, YAML 1.2 and Helm in the pipeline. The
  change requests recorded on 2026-12-01 (the runtimes' settings, the approval reference, the transaction's record,
  VerifyRead, and the codes MS-, POST-, PRE- and ACT- the catalog holds since then) predate the update and wait
  (source: implementation, on the owner's word above)
- 2026-12-08 AuthorityRecord carries {record}, the record's compact JWS, from the admitting AI/ML domain by its
  identifier at the IDMO, its registry's name, to the domain, on the agent's topic, under the idempotency key
  <instance>/<generation>/<domain>/record-<seq>. The agent host applies a record whose instance and generation
  are those of its envelope and of the topic it arrived on; nothing answers a record: the same record again, as
  the bus's redelivery brings it, changes nothing, and a record that does not hold changes nothing and is logged
  with every reason, the registry reading the copy's state from AuthorityStateChange (source: implementation)
  [carries out: the owner's approval of 2026-12-08, Sections 15.2 and 16.2]
- 2026-12-08 The grant declares the demotion thresholds as its claim demotion, {"window": <ISO 8601 duration>,
  "thresholds": [{"trigger", "count", "state"}]}: a threshold holds once the count of its trigger's events within
  the window reaches its count, and lowers the copy to its state. The triggers are conformanceFaults (the
  runtimes' events of the kind CONFORMANCE_FAULT, DEM-FAULT-RATE), deadlineOverruns (DEADLINE_OVERRUN,
  DEM-LATENCY) and unverifiedOutcomes (the events whose reason code is ACT-UNVERIFIED, DEM-UNVERIFIED); the
  states are closedLoopReduced, advisory, monitoringOnly and suspended; an empty list is the AI/ML domain's
  decision that no event lowers the copy, and a grant without the claim is refused. The engine counts over the
  window that ends with the trigger's latest event, by the time each event names, and takes the lowest state of
  the thresholds that hold together; divergence stays the evaluation's, lowering the copy by a record (source:
  implementation) [carries out: the owner's approval of 2026-12-08, Section 15.5 and [FW] 9.4]
- 2026-12-09 The gate runner's call is FlowService.GateCheck: the request names the instance, the generation,
  the check (liveObservation, model, controller, verification, rollback, conflict, feedback, dryRun), the
  deadline (the configuration's timeouts.gateCheck), the gate's run trc-<32 hex> and the gate's trace, whose
  trace identity is the run's; the answer is passed or failed, the runtime's evidence, the check's code where it
  failed and its time. The runner asks the Monitoring System for live observation and the dry run, each
  capability's runtime for the model, the Actuator for the controller, the verification path, the rollback and
  the feedback route, and the Decision Engine for the conflict binding; it runs the authority check itself (the
  copy admitted but not active, its control scope the grant's with no held parameter inside, a ceiling at or
  above monitoring only), stops at the first check that fails, and gives a check failed by a silent or
  unreachable runtime, or answered with a code of another family, the check's code. A gate that passes takes the
  outcome its ceiling bounds ([FW] 9.3.2); a failed one leaves the copy admitted but not active. The outcome goes
  into the AgentInstance's status gate and onto the agent's topic as ActivationGateResult, under the idempotency
  key <instance>/<generation>/<domain>/gate-<run>; the endpoint on the bus runs the gate once a realization it
  answered completes (source: implementation) [carries out: the owner's approval of 2026-12-08, Sections 15.4
  and 19.2]
- 2026-12-10 The owner sets how assumptions are kept: where a source is incomplete, older than the work or silent,
  the work assumes and goes on, and logs each assumption as a thing to verify with the owner of the component it
  concerns, in the register of assumptions and requirements; the presentation of the proof of concept shows these
  gaps and the path to the wider testbed. By voice at 13:47: "it's okay to assume things or do things without
  complete knowledge, but it should be logged as things to verify with the relevant partners" (source: the owner's
  word)
- 2026-12-10 The owner sets how the framework's needs of components others own are stated: what the framework is
  certain it needs is mandated, provided nothing decided already is overridden. By voice at 13:49: "if we are
  certain of few things that should be mandatory, it's okay for us to mandate others, as long as it's not running
  over something that was already decided upon" (source: the owner's word)
- 2026-12-10 The AI/ML domain is its implementers' component, which the platform interfaces with. Before the
  partners' systems join, the proof of concept stands up a minimal AI/ML domain on the lab to host the framework's
  parts that belong there, following the architecture's description of the domain ([ARCH] 4.2.3.6) and its intended
  pipeline, Kubeflow, with its supporting parts; its form is proposed (Questions for the owner). By voice at 13:26:
  "we need to establish some sort of a mock or minimized version of the AI/ML domain in order to put our components
  that are required for the AI-native framework" (source: the owner's word)
- 2026-12-10 The owner approves the minimal AI/ML domain as proposed and the building of the work that remains, and
  the handover goes to the laptop session, which reads it on his word. By voice at 14:05: "Yes, we can continue the
  work of building what's missing ... all the work that you said that still need to be done. And you can update the
  handover to the other session which runs things and deploy things" (source: the owner's word)
- 2026-12-10 The registry of an AI/ML domain (Section 16.2; u6g_registry): the entry, its history and the outbox
  change together in the store, each change computed from the entry as held; the forms of the entry, the transition
  and the record's claims are provisional (schemas/registry). The registry reads the topic of each instance it
  holds from the topic's first record in the group u6g-registry.<AI/ML domain>, and takes ActivationGateResult,
  AuthorityStateChange and AgentTermination addressed to its AI/ML domain from the domain that hosts the instance,
  of the generation held: a gate that passed decides the state its outcome names by a record, and one that failed
  decides nothing; a lowering the copy made is recorded as reported, the DMO its decider, with no record; the DMO's
  confirmation of a termination records the instance as terminated. A record's jti is rec-<resource
  name>-g<generation>-<seq> and its iat the time of the decision, fixed in the outbox so that a record signed again
  is the same record; the relay publishes in order with the key <instance>/<generation>/<domain>/record-<seq>,
  marks each once the bus holds it, and reads the topics of its pending records before its first round and after a
  failed mark, so that each record reaches the topic once (source: implementation) [carries out: Section 16.2]
- 2026-12-10 The compact signatures of grants and records (u6g.jws, with the types u6g-grant+jwt and
  u6g-authority-record+jwt) and the ladder of authority states (u6g.authority.states) move from the agent host into
  the runtime's package, which the agent host and the registry share; the bus's clients read a topic from its first
  record outside any group (TopicReader.records) (source: implementation)

- 2026-12-10 Admission of an AI/ML domain (Section 16.1; u6g_admission): the ten steps run in their order in the
  service's process, the first that refuses ending the request with every violation it found; the request, the
  grant's claims and the record are provisional (schemas/admission). The descriptor and its referrers come from the
  platform's registries named when admission starts, by the artifact's digest and from its publisher's repository;
  the fetch verifies the content hash and the publisher's signature, and finds among the referrers the signature
  and a bill of materials of each artifact the descriptor lists (the images' own signatures follow). The structure
  step checks the dependencies too: each platform service the descriptor requires runs on the platform at the
  version required or a later one, by SemVer's precedence, the platform's services and versions set in admission's
  configuration. The semantics step records the digest of each catalog entry the descriptor uses. A trust limit below monitoringOnly refuses the
  agent, which could do nothing. A global agent is refused at classification until admission reaches the IDMO,
  which assigns its identity and generation (Sections 16.6 and 17). A feasible answer without its class assignment
  is refused, the effective class coming from it. The grant binds the identities the values bind of the control
  scope's object classes, at least one where the agent has an Actuator and none where it has none; its iat is the
  instant admission first took the request and its jti grt-<request identity>, so that the grant signed again is
  the same grant. A request's identity makes it idempotent: the same identity is answered with its record, with the
  steps run so far while it runs, and another request under it is refused; a run an error of the bus or a store
  stopped runs again when the request is made again, each step repeated as the same one, the registry taking the
  entry of a generation it holds under the same grant as the same admission (source: implementation) [carries out:
  Section 16.1, Sequence 19.2]
- 2026-12-10 Admission's reason codes: each step that refuses gives its own code of the family ADM-, the six that
  Annex C reserves (ADM-SIGNATURE for the fetch and its verification, ADM-STRUCTURE, ADM-RULE, ADM-TRUST, ADM-CLASS,
  ADM-FEASIBILITY) and three more, ADM-GRANT, ADM-FABRIC and ADM-RECORD, for the grant, the fabric's registration
  and the registry's entry; a violation of the descriptor's structure or rules carries the lint's rule as well. The
  catalog holds the nine (catalog/platform/reason/adm-*); the specification's suggestion sg_wy5xseee1a adds the
  three to Annex C (source: implementation)
- 2026-12-10 The registry's entry holds the classification admission found, as Section 16.2 lists it: the
  composition, scope and conformance classes, the declared latency class and the effective one. The composition
  class has one definition, the lint's (u6g_cli.descriptor.rules.composition_of), which admission's classification
  takes (source: implementation) [carries out: Section 16.2]
- 2026-12-10 The instantiation request names the instance and its generation, which the grant names (its claims sub
  and gen) before the agent host sees the request, and the agent host takes them from the grant. Section 19.2's
  step 6, in which the agent host assigns the identity and the generation, is read so, and the specification's
  suggestion sg_l3d2nnr56b says it (source: implementation; register A-38)
- 2026-12-10 Five suggestions to the specification carry the minimal AI/ML domain, by the owner's word of 14:05:
  Section 16's opening (sg_ytkvas6i21), the AI/ML domain's components as [ARCH] describes them (sg_ucnx64ewd7),
  Section 16.5 with Kubeflow behind the three ports and its stand-ins (sg_bda2k5poqe), [ARCH] among the references
  (sg_0whki36um5) and the AI/ML domain's row in Section 20.7's table (sg_qyfaeiyola); they wait for the owner's
  acceptance with the others (source: the owner's word)

- 2026-12-10 The AI/ML domain's process (u6g_aiml): one process serves admission and the registry with its relay,
  behind one HTTP interface, as admission writes the registry's entries in its process and the two share the
  store; the two services Sections 16.1 and 16.2 name part once the registry's PostgreSQL store holds what both
  read. POST /v1/instantiations answers 202 with the record in progress while the steps run, 200 for a request
  taken already, which a stopped run runs again, 409 for its identity with other content and 422 for a request
  of another form; GET answers the record, the registry's entries and histories, an instance's identity written
  in the path as it stands. Its configuration is provisional (schemas/aiml/aiml-config.schema.json): every field
  required, the files read before anything connects, the signing key's file placed at run time from OpenBao,
  the key set written for the DMOs' agent hosts; admission's consumer groups u6g-admission.<domain>.<topic>, the
  registry's u6g-registry.<domain>.<topic> (source: implementation) [carries out: Sections 16.1 and 16.2]

- 2026-12-10 The AI/ML domain's chart and image: deploy/charts/u6g-aiml runs one pod that Recreate replaces, as
  the registry's store lives in the process, with no token of the cluster, as the process calls no API of
  Kubernetes. The key set the process writes lies in a directory of the pod's own, and GET /v1/keys serves it; a
  site takes it into the key sets of its DMOs' agent hosts (the ConfigMap their values mount), which is the
  site's act of trusting it. services/aiml/Dockerfile builds the platform's seven packages with the platform's
  lock of its build backend (services/agenthost/build-requirements.lock) and installs the third-party packages of
  uv.lock with their hashes. What the platform's charts share of their written parts moves to u6g.charts, the
  agent host's chart writing the same files from it (source: implementation)

- 2026-12-11 The runtimes answer the activation gate's checks (u6g.runtime.gate), by the owner's word of 11:08
  to go on with them: each runtime holds the checks it runs (GateChecks) and serves them on its flow port
  (GateServicer; a Monitoring System's FlowServicer with VerifyRead beside them). A request for another instance
  or generation is refused as VerifyRead refuses one (ING-ORIGIN, GEN-STALE), one without its deadline, its gate
  trc-<32 hex> or a W3C trace context with ING-SCHEMA, and a check the runtime does not run answers UNIMPLEMENTED,
  which the gate runner records as the check failed. The runtime keeps a tenth of the deadline, at most a second,
  for the answer's way back: a check gets the deadline less two such margins, and one without a result by the
  deadline less one, or that raises, fails with what stopped it. The evidence names the gate's run, and each
  check is a span u6g.gate of the gate's trace (source: implementation) [carries out: Section 15.4]
- 2026-12-11 Live observation reads the latest windows: the Monitoring System keeps the coverage of each
  metric's closed windows and passes where the latest windows, as many as monitoring.liveObservation.windows,
  were each published with an object observed and coverage at or above its minCoverage; it waits within the
  check's time and answers as soon as it passes. Section 15.4 names neither the minimum nor how many of the
  "consecutive first windows"; the agent host resolves the minimum as the highest the agent's consumers declare,
  the Analytics Engine's minInputCoverage and the Decision Engine's, 0 where none does, and two windows, the
  fewest that are consecutive (LIVE_WINDOWS, a rule of the platform's, the resolver's sixth source). The latest
  windows stand for the first ones so that a gate run again after its cause changed reads the windows of now.
  The runtime configuration's monitoring settings gain liveObservation, required; provisional, the
  specification's suggestion sg_2maxn3r8dh on Section 15.4 says it (source: implementation)
- 2026-12-11 The model check compares Describe with the descriptor's pins in every runtime, and in an Analytics
  Engine also its models and feature set: a model the logic loads by the digest Describe reports, one an endpoint
  serves by the digest the model gateway reports, the feature set by the version the feature gateway reports
  (u6g.ae.ModelGateway); a model the logic loads and the descriptor does not pin fails it, and every difference
  is recorded as the fault GATE-MODEL. Until the gateways exist with the Kubeflow adapters, an Analytics Engine
  whose model an endpoint serves, or whose descriptor pins a feature set, fails the gate (source:
  implementation; register A-39) [carries out: Section 15.4, item 2]
- 2026-12-11 The conflict check: the fabric endpoint's Health serving, a degraded endpoint failing it; then a
  dry-run submission for each action type of the action space, on the first object of its class in the control
  scope, at the first value each parameter's bounds permit, for the first objective with a reason code the
  descriptor declares, which the fabric decides without effect and without a token. A verdict of any kind shows
  the registration covers the intent; a refusal (FAB-NOT-REGISTERED where the agent is not registered), no
  verdict, a verdict of no kind, or one decided with FAB-UNMAPPED, FAB-SCOPE-EXCEEDED or FAB-EXPIRED fails it.
  The Decision Engine's fabric port gains Health (source: implementation; register A-40) [carries out: Section
  15.4, item 7]
- 2026-12-11 The Actuator's checks: the controller's version() within the accepted range and probe() reaching
  it; one read-back per verifiable action type on the first object of its class, the predicate's metrics
  through VerifyRead as evidence of the gate's run, or a controller query whose state reflects the device and
  holds the names the predicate reads, an action type declared unverifiable needing none; and for each action
  type that declares a rollback, the state it would restore read, the route probe() reports recorded. Where
  Section 15.4 makes an action type whose verification cannot be proven unverifiable, or removes it, the
  verification check fails the gate, a stricter outcome, until the agent host narrows the copy's action space on
  the gate's evidence; the adapter interface offers no submission without effect, so the rollback route is read
  and not exercised (source: implementation; register A-41) [carries out: Section 15.4, items 4 to 6]
- 2026-12-11 The catalog holds the eight codes of the family GATE- that Annex C lists beside GATE-MODEL
  (catalog/platform/reason/gate-*), each naming its item of Section 15.4 (source: specification, Annex C)
- 2026-12-11 The gate's trace marks its messages: the gate runner gives every check of a run one trace whose
  identity is the run's, and a runtime notes the run of each check it is asked (u6g.runtime.gate.GateTrace). While
  the agent's copy is admittedNotActive, a message in that trace is the gate's own: the runtimes carry it through
  without effect and count it in no budget, flag or statistic; once the copy is active the trace marks nothing.
  No field of the envelopes changes (source: implementation) [carries out: Section 15.4, items 8 and 9; the
  owner's word of 2026-12-11 to go on]
- 2026-12-11 The two checks whose messages travel the loop end at the Decision Engine, which the gate runner asks
  after the runtime that sends them: feedback of the Actuator, then of the Decision Engine; dryRun of the
  Monitoring System, then of the Decision Engine (u6g_agenthost.gate.CHECKS). The feedback route: the Actuator
  publishes a synthetic outcome in the gate's trace, rejected with nothing applied, its identities
  txn-gate-, cor-gate- and int-gate-<run>, on every outcome binding and on the domain's outcome stream, each
  taking it; the Decision Engine confirms it came. The correlated dry run: the Monitoring System publishes the
  latest reading of the first metric on the first object in scope in the gate's trace; the Analytics Engine
  carries it on as any input; the Decision Engine runs a cycle of the dry run, its logic called and its
  proposals checked as on any cycle, its probe intent (the first action type with a target in scope, each
  parameter at its current value, on the gate's evidence) taking their place where they leave none or a
  declared response would decline the cycle, each intent submitted as a dry run and published with its
  verdict and no token; the Actuator takes it through the last-mile check, its token and the copy's state
  aside, and Translate on each target with nothing submitted and nothing queued, and answers each target
  rejected with ACT-GATE, or with the code of the step that failed; the Decision Engine confirms every intent
  it published was answered with ACT-GATE (source: implementation) [carries out: Section 15.4, items 8 and 9;
  Section 19.4]
- 2026-12-11 ACT-GATE, a reason code of the family ACT-, names an outcome of the gate with nothing applied: the
  feedback route's synthetic outcome, or the dry run's intent after the last-mile check and Translate. The
  catalog holds it (catalog/platform/reason/act-gate); the specification's suggestion sg_m98sg8thhf adds it to
  Annex C's codes and names the runtimes beside the gate runner as raising the family GATE- (source:
  implementation)
- 2026-12-11 Every execution feedback an Actuator publishes goes on its outcome bindings and on its domain's
  outcome stream, u6g.outcomes.<domain> (u6g.stream.OutcomePublisher, at least once), keyed by the canonical JSON
  of the producing instance's name, the flows' headers with u6g-schema naming the contract of the intents the
  outcomes answer, which the execution envelope does not carry (source: implementation) [carries out: Section
  14.4; the specification's suggestion sg_fuo1mr990h]
- 2026-12-11 The runtimes send their events to their agent host on ReportEvent (u6g.runtime.events): the faults
  as the runtime's FaultLog hands each to its listener, the situations as each capability reports them. A fault
  with a kind of conformance fault of Annex C.3 goes as CONFORMANCE_FAULT, its kind in the detail; a deadline
  overrun and a restart of the logic go as their own kind beside it (DEADLINE_OVERRUN, LOGIC_RESTARTED), so an
  overrun counts against the rate of conformance faults, as Annex C.3 lists it, and against the latency
  threshold; a message refused at ingress, or an output refused at egress for its contract, as
  REJECTED_MESSAGE; the Monitoring System's source lost as BINDING_FAULT; the Decision Engine's suppressions as
  SUPPRESSED_INTENT and its budget's exhaustion as BUDGET_EXHAUSTED; the Actuator's refusals as
  REJECTED_MESSAGE, its holds as TARGET_HELD, an orphaned holder released as TARGET_RELEASED and its closures as
  TRANSACTION_CLOSED with their outcome. A logic error, a late record, a silent source's fault and the gate's
  model check stay in the runtime's fault log and telemetry (source: implementation) [carries out: Sections
  15.3 and 15.5, Annex C.3; the owner's word of 2026-12-11 to go on; the specification's suggestion
  sg_03c7pxep45 adds the runtimes' reporting to Section 15.3]
- 2026-12-11 RuntimeEvent gains its id (field 9) and the kind TRANSACTION_CLOSED (13), a transaction closed
  verified, unverified or rejected with the reason code of its outcome; the demotion engine's unverifiedOutcomes
  counts the closures with ACT-UNVERIFIED as before. A runtime's reporter gives each event its id, keeps up to
  1024 events waiting beside the one it sends, the oldest waiting dropped beyond, sends them in order, each until
  acknowledged and again after a delay doubling from 0.05 s up to 2 s, and drops an event the agent host refuses
  for its form. ReportEvent refuses an event without its id, a capability of the four, a kind or its time with
  INVALID_ARGUMENT and ING-SCHEMA, naming every field missing, and counts a repeat of one of the latest thousand
  events kept once (source: implementation) [carries out: Section 15.3; AGENTS.md, no default values for absent
  fields]
- 2026-12-11 The process that hosts a runtime (u6g.process; docs/design/runtime-process.md) reads the pod's ten
  variables and the runtime configuration, refusing them with every problem found, and a configuration of
  another instance, capability or generation than the environment's. It starts the reporter of events, the
  authority client, the logic client, the capability's runtime and pipeline, the flow port with GateCheck, and
  the bindings, in that order. It is ready once its copy is known, the logic answered Describe with the build
  the descriptor pins, compared once as the pod's image stays, and its bindings are open; each change of
  readiness goes to the agent host as READINESS_CHANGED. stop closes the bindings, then the flow port, gives the
  reporter the rest of the grace and closes the rest in the reverse order. The site's systems come as ports:
  the identity (the clients' credentials and the flow port), the binding layer, and a Decision Engine's current
  state of its targets; a Decision Engine reaches its fabric at the configuration's address and the approval
  service at the agent host's. The first part hosts an Analytics Engine or a Decision Engine (source:
  implementation) [carries out: Section 15, Annex B's environment; the owner's word of 2026-12-11 to go on]
- 2026-12-11 The process hosts the Monitoring System and the Actuator: the site gives a Monitoring System's
  source adapters, by the names its configuration gives its sources, with their read-only credentials, and an
  Actuator's controller adapter and its domain's outcome stream; a capability whose configuration or site lacks
  what it needs is refused with every problem. A Monitoring System opens its sources as it starts, serves
  VerifyRead beside GateCheck on its flow port and closes them as it stops; an Actuator reads back through the
  Monitoring System its configuration names, over the identity's channel, resumes the transactions its state
  store holds and stops its engine as it stops (source: implementation) [carries out: Section 15, Sections 9.6
  and 12; the owner's word of 2026-12-11 to go on]
- 2026-12-11 The holds (u6g_agenthost.holds): a Hold withdraws one entry from the copies, <object>/<parameter's
  catalog reference> for a reserved or manual hold and <object> for a target, from every copy whose control
  scope holds the object, whichever its class, and its status names the instances affected; a copy realized
  while holds stand takes their entries at its creation, its instance joining each one's affected; a release
  restores the entry to each copy it affected, unless another standing hold withdraws it, and records who
  released it and when; a Hold deleted is released, the operator's finalizer keeping it until then. An Actuator's
  TARGET_HELD creates the Hold hold-<the transaction's identity>, of the kind target, held by the transaction,
  caused by HOLD-TARGET with the Actuator's detail and started at the event's time, and the TARGET_RELEASED of the
  same transaction releases it, by <instance>/act; another capability's, or one without its target and
  transaction, holds nothing. The changes run one after another under a lock of the agent host's process, which
  serves its namespace alone, each reading its Hold again, so a hold placed or released while a copy is created
  reaches the copy; a Hold's spec is fixed once placed, by a validation rule of its definition, so a hold changes
  by its release and another hold; the operator's role watches the Holds. A Hold without its form is refused with
  every problem (source: implementation) [carries out: Section 15.6, Annex A.4's Hold; [FW] 3.10; the owner's
  word of 2026-12-11 to go on; the specification's suggestion sg_ai5fkfqwux adds it to Section 15.6]
- 2026-12-11 The catalog holds the reason codes of the families DEM- (DEM-DIVERGENCE, DEM-FAULT-RATE,
  DEM-LATENCY, DEM-FAIL-CLOSED, DEM-UNVERIFIED, DEM-LIFECYCLE) and HOLD- (HOLD-RESERVED, HOLD-MANUAL,
  HOLD-DETECTED, HOLD-TARGET) that Annex C lists, each with its meaning and who raises it. A hold's cause takes
  the code of its kind; HOLD-DETECTED goes with a reserved hold, our reading of the Hold's detected in Annex A.4:
  a hold the platform places where it finds a parameter changed by no agent's transaction (source:
  implementation) [carries out: Annex C, Annex A.4's detected]
- 2026-12-11 The approval service's runtimes' side (u6g_agenthost.approvals) serves ApprovalService on the
  AuthorityService's address. Recommend takes the recommendation of an instance and generation the agent host
  holds whose authority emits decisions (advisory, closedLoopReduced, closedLoopFull, as a closed loop
  recommends under a situation's advisory response), keeps it until its intent's validity ends and answers its
  ticket, rec-<32 hex>, with that end; the same intent again answers the same ticket. An approver approves a
  recommendation that waits, the approval's reference apr-<32 hex>, or declines it, once, naming who and when; an
  undecided one expires as its validity ends, one whose validity ended on arrival at once. WatchDecisions sends
  the decisions of the instance's generation made before the watch, then each as made, until their validity
  ends. Refused: a recommendation without its form, INVALID_ARGUMENT and ING-SCHEMA with every problem (an
  intent that holds its schema, its producer and generation the recommendation's, no approval or verdict yet);
  an instance or generation not held, FAILED_PRECONDITION and PRE-AUTHORITY-UNKNOWN; an authority that emits no
  decision, FAILED_PRECONDITION and PRE-AUTHORITY-STATE. The recommendations live in the agent host's process,
  a restart dropping those waiting (source: implementation) [carries out: Section 11.7, Annex A's
  ApprovalService; [FW] 3.4.7; the owner's go-ahead of 2026-12-08 for the runtimes' side; the specification's
  suggestion sg_buk7p9wccw adds it to Section 11.7]
- 2026-12-11 The process that hosts a Decision Engine follows the approval service's decisions from its start,
  watching again once a watch ends, and after a failed one after a delay that doubles up to the ceiling of its
  retries; the Decision Engine forgets each recommendation whose validity ended without a decision as it
  recommends the next, and its client of the service reports a failed watch as ApprovalsUnavailable (source:
  implementation) [carries out: Section 11.7]
- 2026-12-11 The process that hosts a runtime is ready only while its state store answers (a Decision Engine's
  and an Actuator's, asked by PING at each look) and its fabric serves (a Decision Engine's, asked by Health
  within the mediation deadline, SERVING alone counting, as the gate's conflict check does). A change to not
  ready that the loss of the copy's stream, the state store or the fabric binding causes goes as
  READINESS_CHANGED with DEM-FAIL-CLOSED, and the fabric's loss also as a BINDING_FAULT (binding fabric) once
  each time it stops serving; the demotion engine counts none of them, the copy staying as it is (source:
  implementation) [carries out: Section 15.5's DEM-FAIL-CLOSED, Annex C; the owner's word of 2026-12-11 to go
  on; the specification's suggestion sg_q1c6dvcgbs adds it to Section 15.5's table]
- 2026-12-11 Evaluation's objective status (u6g_eval.objectives) reads Section 16.4 so: the worst sample of the
  KPI within the agent's scope over the window decides; the at-risk band of a target T is m·|T| wide on the held
  side, T(1 - m) for a positive T; a holdWithin objective holds each bound as its side's hold; minimize and
  maximize with a target value are the holds of it; no margin, no band at risk; no sample, unknown. The outcome
  summary (u6g_eval.summary) counts the final outcomes of the window [start, end) by kind, leaving out the
  provisional ones and the gate's synthetic outcome (ACT-GATE); the time from submission to outcome by its
  nearest-rank percentiles 50 and 99; the verdicts per submission, unresolved where the fabric gave none, the
  deferral rate and the unresolved-conflict rate over the submissions, a deny counting among the verdicts as a
  conflict resolved against the agent; and the conformance faults by kind and the overruns (source:
  implementation) [carries out: Section 16.4; [FW] 9.5; the owner's word of 2026-12-11 to go on; the
  specification's suggestions sg_171thwwt6u and sg_68rq803kus add them to Section 16.4]
- 2026-12-11 Evaluation reads the outcome stream (u6g_eval.outcomes): a record is taken as the instance of its
  key, the generation of its header u6g-generation and the outcome of its execution feedback, whose producer and
  generation are the key's and the header's, or it is refused with what it lacks and the reading goes on. The log
  keeps each instance's final outcomes with their generations, each transaction once; a repeat with another
  outcome or generation is counted and logged as a conflict, the first kept. It keeps the span of the longest
  window evaluation evaluates, by the wall clock, and an outcome delivered after its time left the span is past.
  The Kafka reader consumes each partition apart from any consumer group, from the span's first record by the
  records' times at each start, as the log is held in memory (source: implementation) [carries out: Sections
  14.4 and 16.4; [FW] 9.5]
- 2026-12-11 The agent host's own network policy (deploy/charts/u6g-agenthost): its pod takes the runtimes of the
  agents' namespace on the AuthorityService's port and the kubelet's probes from the nodes, and reaches the name
  service of kube-system and what the site's values name by egress rules: the Kubernetes API, the bus and the
  registry of the admitted descriptors; nothing else comes in or goes out. The values name the peers
  (networkPolicy, required; its peers and rules in u6g.charts, for every chart of the platform), and the chart
  refuses descriptors pulled from a registry no rule reaches (source: implementation) [carries out: the default
  deny of Section 22, for the agent host's own pod]
- 2026-12-11 The AI/ML domain's process has its own network policy (deploy/charts/u6g-aiml): its pod takes the
  clients of its HTTP interface and the kubelet's probes on its port, and reaches the name service of kube-system
  and what the site's values name by egress rules: the bus and the registry of the descriptors; nothing else.
  The values name the peers (networkPolicy, required: clients, probes, and the rules for the bus and the
  registry) (source: implementation) [carries out: the default deny of Section 22, for the process's pod]
- 2026-12-13 Python's packages through a site's own index: each Dockerfile of the platform's images declares
  PIP_INDEX_URL and PIP_TRUSTED_HOST before each pip install of its locks, so that a site whose server reaches
  the packages through an index of its own builds with --build-arg; without them pip takes PyPI. On pull request
  #31's branch for the fault proxy alone (72be3ab, so that its image carries the code of 756644d), and on the
  stack for the three images (source: the laptop session's request to-cloud/0023) [carries out: the owner's word
  of 2026-12-13]
- 2026-12-13 The runtime takes its identity from the node's SPIRE Workload API (SPIFFE_ENDPOINT_SOCKET, Annex B)
  through a client written from SPIFFE's workload.proto (Apache-2.0), kept with its licence among the
  repository's protos: its X.509 SVID and the trust bundles for its clients and its flow port, followed as they
  rotate (source: owner)
- 2026-12-13 The site's settings of the Monitoring Systems' source adapters and the Actuators' controller
  bindings (endpoints, labels) reach each runtime configuration from the agent host's site configuration, as the
  state store's and the fabric's addresses do; the credentials stay in OpenBao (source: owner)
- 2026-12-13 The AuthorityService gains WatchBindings: a stream of the capability's realized bindings, each with
  its kind, its endpoint or stream and its peer's identity, versioned like the authority snapshot, so that a
  binding realized again reaches the runtime without a new generation (source: owner) [carries out: sequence
  19.2, step 6; Annex A.4's Binding]
- 2026-12-13 Evaluation's open points take the proposals of docs/design/evaluation.md: the promotion criteria in
  the grant beside demotion; the agent hosts' events and the fabric's verdicts read from the domain's stream
  layer, a topic of runtime events and one of verdicts; the AssuranceReport assembled by evaluation and published
  by the registry's relay on the agent's topic, its schema the five items of [FW] 9.5; the assurance state from
  the five items by the note's rules; a KPI's samples from the observations of its metrics on the domain's
  observation stream, for the objects of the agent's scope (source: owner) [carries out: Sections 16.4 and 23.4;
  [FW] 9.4 and 9.5]
- 2026-12-13 The reference agent on the lab: a stand-in feature service of the minimal AI/ML domain on Feast's
  HTTP interface serves link-fade-v3, the runtime's feature gateway speaking that interface, until Feast where
  the lab's resources allow; the reference agent reads modulation-order and the errored seconds from the
  monitoring component, its contract following, and the link state from TeraFlowSDN's device state through a
  new adapter (source: owner) [carries out: the owner's word of 2026-11-26 that polling of device state may be
  added]
- 2026-12-13 Two dependencies: asyncpg (Apache-2.0) for the registry's PostgreSQL store, which keeps admission's
  records too, and opentelemetry-exporter-otlp-proto-grpc (Apache-2.0) for the export of the services' metrics
  and traces (source: owner)
- 2026-12-13 The runtime's identity client (u6g.identity): FetchX509SVID with the Workload API's header, the first
  SVID of each answer held, an answer that does not hold together or an SVID already expired refused with each
  problem while the SVID held stays, a lost stream followed again; each SVID held a version, the flow port
  taking the current one at the next handshake and requiring the peer's certificate, a client's channel opening
  again with the current one once the version changed (RotatingChannel, the channel left behind closed after
  30 s). workload.proto as SPIFFE publishes it, without a package as the SPIRE agent serves it, under
  proto/u6g/vendor/spiffe outside buf's lint and breaking rules. A client checks the server's certificate against
  the name it dials, so a capability's SPIRE entry names the DNS names its peers dial, the agent host's Service
  among them (source: implementation) [carries out: Annex B; Section 22.2]
- 2026-12-13 Change request: the runtime configuration's sources (SourceSetting) and actuation gain settings,
  required, and the agent host's site configuration gains adapters, required: the site's settings of the adapter
  of each source kind and controller binding, by the kind's or the binding's catalog reference, each setting a
  keyword parameter of the adapter's factory with a number, a string, a truth value or a list of numbers and
  strings (AdapterSettings among the common definitions). A factory names the parameters a site may set in
  SETTINGS; the runtime refuses a setting outside them, the credentials among them, and a parameter the factory
  needs that the settings lack, every problem at once before it makes an adapter, and a whole number reaches
  the factory as one (u6g.runtime.adapters). The examples and the site's values name TeraFlowSDN's Services
  as its manifests name them, and the radio counters' adapter, which is not written yet, no settings (source:
  implementation, carrying out the owner's word of 2026-12-13) [refines: Annex B; Annex A.6]
- 2026-12-13 WatchBindings (authority.proto): WatchBindingsRequest {instance, capability, generation} and the
  stream of RealizedBindings {instance, generation, capability, bindings, version}, each RealizedBinding with its
  name, its flow, its kind (local, direct, dataContinuum), its endpoint or its stream and its peer's workload
  identity. The binding manager writes each binding's realization into its Binding resource before the check
  and the probe, with status.version above every other binding's of the instance, whatever their generation; a
  set's version is the highest of its bindings', and a watch sends the current set, then each later version
  once, until the agent host holds the generation no more, the operator waking the watchers at every change of
  a Binding (it watches the Bindings now). A watch without its form is refused with ING-SCHEMA, one of a
  generation the agent host does not hold with GEN-STALE. The runtime takes each set of its instance,
  generation and capability that differs from the one it holds, whatever its version, so that a set shrunk at
  termination reaches it too; the binding layer follows each set (BindingLayer.follow), and the process is not
  ready while the set it follows lacks a binding its configuration names (source: implementation, carrying out
  the owner's word of 2026-12-13) [refines: Section 15.3, the AuthorityService; Annex A.4, the Binding's status]
- 2026-12-13 Change request: a FlowMessage carries the document's JSON form as its payload (UTF-8 bytes), as a
  record of the flow's stream carries it, where Annex A.1 has the Protocol Buffers form. Found in the work: the
  Protocol Buffers form of the semantic objects writes a document's timestamps and whole numbers again (an
  intent's formed of 2026-11-21T10:15:20.455Z comes back as 10:15:20.455000Z through its model, its generation
  as text through the message), so the digest of RFC 8785 a verdict binds no longer holds at the Actuator, which
  refuses the token (ACT-LAST-MILE); the JSON form keeps the document as its producer wrote it. The logic's
  interface keeps the Protocol Buffers form (source: implementation, for the owner's approval) [refines: Annex
  A.1, FlowMessage]
- 2026-12-13 The flows of the FlowService (binding.proto): Observations, Insights and Feedback, server streams
  of the producer's runtime, take a Subscribe naming the binding, the generation and the last message processed
  by the producer's epoch and its place, and send the messages after it where the binding is delivered at least
  once (the latest 1000 of each binding kept), else those published from then on; Intent answers an
  IntentReceipt (ACCEPTED, DUPLICATE for an identity taken already, REFUSED with the code of the check that
  rejected it), the Decision Engine's runtime sending each intent again with its identity until answered or
  until its validity ends, a BINDING_FAULT then; the consuming end takes each identity once among its latest
  1000 and reports each loss of a stream once as a BINDING_FAULT. A local binding is served on its socket
  without TLS, a direct one on the flow port over mutual TLS, its caller's SPIFFE ID the binding's peer; a call
  of a binding the runtime does not serve for the flow, on another transport or from another caller is refused
  with ING-ORIGIN, of another generation with GEN-STALE. Probe: the agent host asks the runtime at the
  binding's calling end on its flow port, which sends one probe over the binding (a subscription asking for one
  or an intent marked as one) and answers whether it arrived and validated within the deadline, with the time
  from sending to arrival (source: implementation) [carries out: Sections 14.2, 14.3 (the probe) and 14.5;
  Annex A.1]
- 2026-12-13 The runtime's image (runtime/python/Dockerfile): the third-party packages of uv.lock with their
  hashes for the runtime and its two packages of adapters, which run in the runtime container (Annex A.6), the
  packages built with the platform's lock of its build backend, pip's index from the build arguments, the user
  10001, the entrypoint python -m u6g. The entrypoint (u6g.entrypoint) exits 2 for an environment, a
  configuration or adapters refused, each problem printed, 1 without an SVID within 30 s, and 0 after a stop on
  SIGTERM or SIGINT within 25 s. SPIFFE_ENDPOINT_SOCKET is read in the forms of the SPIFFE Workload Endpoint,
  unix:///<path> or tcp://<IP address>:<port>, as the agent host's platform values give it; the process took an
  absolute path alone, which the agent host does not give (source: implementation) [carries out: Annex B.3]
- 2026-12-13 Each image holds what its packages import. The runtime's package declares jsonschema (MIT, as its
  four dependencies; all five were already among the repository's development dependencies, so no new licence),
  which the Analytics Engine's runtime imports to validate its insights' payloads; the four images' locks
  follow. The AI/ML domain's image builds the mediator's package, which the command line's package declares;
  the service imports neither it nor the command line's harness, which takes it, but each module of an image
  imports all the same. u6g/__main__.py runs the entrypoint
  under its main guard, as the other packages' do (source: implementation) [carries out: the runtime's
  image of the entry above]
- 2026-12-13 The agent host's side of the probe (u6g_agenthost.links): the binding manager names in each probe
  the binding, its instance and generation, the capability at its calling end (the consumer of a stream, the
  Decision Engine of intents) and the version of its realization, and FlowLinks asks that runtime through
  FlowService.Probe on its flow port over mutual TLS with the agent host's files. ProbeRequest gains version and
  ProbeResult pending: the runtime answers pending while the realized bindings it holds are of an earlier
  version, or while the serving end answers UNAVAILABLE, which the serving end now answers for a binding whose
  realization it has not taken yet (it answered PERMISSION_DENIED and ING-ORIGIN), as the calling end may take
  it first; a probe without a version is refused with ING-SCHEMA. The agent host asks again every 0.2 s, also
  while the runtime does not answer, with the deadline that is left, until timeouts.probe runs out; any other
  answer settles the probe. The configuration's systems.links takes the kind flows with the site's
  measurements of each kind, beside the stand-in's kind inProcess, and deploy/site/tx-1.values.yaml takes flows
  (source: implementation) [carries out: Section 14.3 (the probe); [FW] 8.1.2]
- 2026-12-13 The owner's word in chat (13:19), yes to the three proposals of the morning: the change request that
  a FlowMessage carries the document's JSON form takes effect, for the specification's next version (Annex A.1);
  a Decision Engine reads its targets' current state through its agent's Monitoring System, by a read like
  VerifyRead on the Monitoring System's flow port whose address the agent host writes into the Decision Engine's
  configuration, the device state's adapter giving the control parameters' current values; the agent host
  creates and deletes the runtimes' SPIRE registration entries through SPIRE's Server API, written from SPIRE's
  published protos (Apache-2.0), as realization and termination do. The owner also gives the laptop session the
  go-ahead to check SPIRE on the lab read only (to-laptop/0018) (source: owner) [carries out: Annex A.1 (the
  FlowMessage); Section 22 (the runtimes' identities)]
- 2026-12-13 Change request: the runtime configuration's analytics settings gain featureStore, a feature store
  on Feast's HTTP interfaces (schemas/common/defs.schema.json, FeatureStore: the feature server's URL, the
  registry server's, the project, the entities' join key and the refresh), which the agent host writes from its
  site configuration's featureStore into each Analytics Engine's configuration that pins a feature set,
  refusing the realization where the site names none; the runtime refuses a feature set without its store.
  The feature gateway (u6g.ae.features) reads get-online-features of the pinned feature service, the values
  PRESENT, for the logic's GetFeatures and for the validity checks, which read the values of the last refresh;
  the gate's model check takes the feature set's version from the tag version of the feature service's record
  in the registry server. The process serves RuntimeGateway on the gateway socket, GetFeatures with its
  refusals and the other gateways UNIMPLEMENTED until their items; the runtime's package declares httpx, which
  it imports. The specification leaves the feature gateway to its item (Section 26), and Section 16 names no
  feature store (source: implementation, from the owner's decision of the same day on the stand-in feature
  service) [carries out: Section 15.4, item 2; Annex A.2]
- 2026-12-13 The owner's word in chat (16:20), yes to the proposals of the afternoon: the agent host's
  platform.runtimeImages.rt becomes optional, a site that names none answering a feasibility request of an agent
  of the real-time latency class infeasible and refusing its realization, each naming why; the device state's
  adapter reads the device service's GetInitialConfig over gRPC, the catalog's source kind taking a new version
  that says so, and the fork adds each radio carrier's oper-status (ietf-interfaces, up while the driver holds an
  active link) to the RFC 8561 view, the device service's image on the lab rebuilt later with the owner's
  go-ahead; the laptop session's read-only look at the lab's device state goes ahead (to-laptop/0019); SPIRE's
  entry service and the five type files it imports, with the licence, are taken from spire-api-sdk at 29f7994
  (source: owner) [carries out: Sections 16.1 and 19.2, step 3 (the feasibility answer), and 22 (the
  runtimes' identities); the owner's word of 2026-11-26 that polling of device state may be added]
- 2026-12-13 The runtimes' registration entries in SPIRE (u6g_agenthost.spire): SPIRE's entry service and the
  type files it imports, from spire-api-sdk at 29f7994, are vendored under proto/u6g/vendor/spire, their
  imports named under that path and the rest as published. The configuration's systems.identities takes the
  kind spire: the server (its admin socket, or its address with the agent host's TLS files), the entries'
  parent and the files, checked at start with every problem. Each entry the realization registers carries the
  DNS name of its runtime's Service, <resource name>-<capability>.<namespace>.svc, which the peers and the agent
  host dial, so the Identities port's register takes the DNS names; ALREADY_EXISTS finds the entry SPIRE holds,
  and the removal lists the identity's entries page by page and deletes them, NOT_FOUND no error (source:
  implementation) [carries out: Section 22; the owner's word of 2026-12-13]
- 2026-12-13 TeraFlowSDN's device state as a source (u6g_adapters_sources.tfs.devices, DeviceStateSource): the
  catalog's source kind transport/source/sdn-device-state@2.0.0 reads the device service's GetInitialConfig over
  gRPC, through the part of TeraFlowSDN's device.proto it uses, kept beside monitoring.proto and generated by the
  same gen.py. Each poll reads every device of the session's ends at once and gives each end its carrier's
  oper-status and selected-cm with the poll's time; an end it could not read stays out of the record and is
  named in the liveness's detail, and the source stays alive while a poll reads a state, a link that goes down
  possibly taking its far end's management path with it. The kind's version 1.0.0, which read the northbound
  interface's rules of the device's addition and whose adapter was not written, names the same adapter, which
  refuses it at open. link-state@1.1.0 and modulation@1.1.0 name 2.0.0 first among their sources, and the site's
  example gives its settings (nbi, device). The fork's oper-status gives an EtherHaul carrier the radio's own
  oper-status, unknown where the radio reports none, the driver reading no links of EtherHaul (dac7446, on the
  fork's pull request 3) (source: implementation, from the owner's decision of the same day) [carries out: the
  owner's word of 2026-11-26 that polling of device state may be added; Section 9.1 (the source adapters)]
- 2026-12-13 The stand-in feature service of the minimal AI/ML domain (u6g_aiml.features): where the AI/ML
  domain's configuration names features, its process serves Feast's get-online-features and the registry
  server's record of each feature service the configuration names, on their two addresses. A feature takes the
  latest window of a metric observed of the entity, read from the domains' observation topics on the bus's
  stream layer from their ends, apart from any consumer group, or a series of a scenario file joined by straight
  lines and repeating every period; a value older than maxAge answers OUTSIDE_MAX_AGE and one missing
  NOT_FOUND. The configuration's features is required, null where the domain serves none, and the scenario and
  its series are checked with the other files. The chart opens the two ports on the pod and the Service named
  after the release, the network policy letting in the readers networkPolicy.featureClients names and refusing
  features without them; the site's agent hosts name that Service in their featureStore (source: implementation,
  from the owner's decision of the same day) [carries out: the owner's decision of 2026-12-13 on the stand-in
  feature service (register A-43)]
- 2026-12-13 The feature store's reach: the agent host's site gains featureStoreReach, the egress rules of a
  network policy by which a pod reaches the site's feature store, required with featureStore (the schema's
  dependentRequired, which the charts' draft 7 writes as dependencies, and the loader's check); the realization
  adds them to the reach policy of the pod of an Analytics Engine whose configuration holds the feature store.
  The baseline lets a pod reach the platform's namespace alone, and the AI/ML domain's feature service lies in
  the domain's own (source: implementation) [carries out: Section 22 (the network policies); the owner's
  decision of 2026-12-13 on the stand-in feature service]
- 2026-12-15 Change request to the specification's example descriptor (Annex B), by the owner's word of the same
  day (voice: the errored seconds left out, the agent moved to the new versions): the reference agent reads the
  device state's and the monitoring component's versions. transport/contract/link-observation@3.0.0 carries
  rsl@1.3.0, mse@1.1.0 and capacity@1.2.0 from the monitoring component, and modulation@1.1.0 and
  link-state@1.1.0 from the device state; the errored seconds stay out, no logic reading them, until the platform
  counts a metric against its own period. The modulation is the device state's profile, the near end's
  selected-cm named without its module's prefix: the action type set-modulation-profile@1.1.0 verifies a change
  on the metric modulation through VerifyRead, so the monitoring component's modulation order, which the
  question of 2026-12-13 named, stays out of the contract. The link is up while the carriers of both its ends
  are up and down while either is down, a poll that shows neither giving no state. The descriptor 1.4.2 (a
  patch increment: its exposed contract is unchanged) declares sdn-monitoring@1.0.0 and sdn-device-state@2.0.0,
  its windows the default of 10 s; it is signed with a new key of the kid example-publisher, whose public part
  replaces the earlier one in examples/contracts/keys, and the four runtime configurations pin its content hash.
  The Monitoring System's configuration is the agent host's resolution exactly, its source sdn-device-state
  with the site's settings nbi and device, and the site's example offers the sources it has adapters for,
  sdn-monitoring@1.0.0 and sdn-device-state@2.0.0. The replay records the device state in the adapter's form, a
  poll every 5 s of both ends of each link of the scope view, beside the telemetry stream's received level, MSE
  and capacity; the twin rewrites both. With windows of 10 s alone the Analytics Engine forecasts at each
  window's close, so it draws the trend from the windows of the last three minutes, as many as it projects over:
  a trend over six windows of 10 s took the light shower over link-0057 for a fade. On the replay the agent
  steps link-0041 to qam-64 at 10:03:10, nearly 80 s before the recording's outage begins, verified at the
  device state's next poll (source: implementation, from the owner's word of 2026-12-15) [carries out: the
  owner's word of 2026-12-15 on the question of 2026-12-13; the owner's word of 2026-12-13 on the reference
  agent's sources]
- 2026-12-15 Change request to Annex A (FlowService) and Annex B (runtime configuration), carrying out the owner's
  decision of 2026-12-13 on the Decision Engine's state: the FlowService gains ReadState(ReadStateRequest
  {instance, generation, targets, metrics}) -> ReadStateResponse {readings: StateReading {target, metric, value,
  event}}. The Monitoring System answers the latest reading it holds of each named metric (every metric it
  observes, where none is named) of each target, at once, without waiting or publishing: the readings are the
  state the Decision Engine checks on, and what it decides on reaches the Data Continuum as the intent's rationale
  and its events. A read of another instance is refused with PERMISSION_DENIED and ING-ORIGIN, of another
  generation with FAILED_PRECONDITION and GEN-STALE, as VerifyRead's; a runtime of another capability answers
  UNIMPLEMENTED. The decision settings gain stateRead {address, parameters: [{parameter, metric}]}: the agent
  host writes it where the agent realizes its Monitoring System, its address the Monitoring System's service and
  each control parameter of the action space whose catalog entry reads it back by msObservation with that
  metric's name; the reference agent's are modulation-profile from modulation and tx-power from tx-power. The
  Decision Engine's state of a target is its metrics by name and each such parameter's value under the last part
  of its identity, observed at its oldest reading's event; a read refused or unanswered leaves every target
  unknown, which fails the constraints, the largest step and the reversal hold that need it (Section 11.3). A
  Decision Engine whose agent realizes no Monitoring System takes the state its site gives; the image's process
  refuses one that has neither (source: implementation, from the owner's decision of 2026-12-13) [carries out: the
  owner's decision of 2026-12-13 on the Decision Engine's current state; Sections 11.3 and 15]
- 2026-12-15 Change request to Annex A (the flow message on the Data Continuum, FlowService.Probe) and Annex B
  (runtime configuration; the agent host's site), for the bindings over the Data Continuum: the runtime
  configuration gains streamLayer {address}, the stream layer's bootstrap address, which the agent host writes
  into every runtime configuration from its site's required streamLayer; an input binding gains its delivery,
  the flow's, by which the consumer commits a record before processing it (at most once) or after (at least
  once). A binding's stream carries the flow messages as the domain's observations do: an observation keyed by
  its object and its metric's identity, an insight by its subject and its insight type's identity, the value the
  canonical JSON form, the five headers. Only observation and insight flows go there ([FW] 3.5.10); the
  consuming capability reads in the group <instance resource name>-<capability>, which the access lists name;
  records of another binding or generation are skipped and committed, a repeat by message identity runs once.
  The probe of such a binding names its sender, the producer's capability: the agent host asks the consumer's
  runtime, which awaits a probe record of the realization's version sent after its call began (a record of no
  message, keyed by the binding's name, its header u6g-probe naming the version, its value {}), and asks the
  producer's runtime every 0.2 s to send one; the latency is the record's egress to its arrival. The Kafka
  clients run without TLS until the stream layer's mutual TLS and access lists come with the credentials
  (source: implementation) [carries out: Sections 14.3 to 14.5; [FW] 8.1.2]
- 2026-12-15 Change request to Section 16.1 (the grant), Annex B (the AI/ML domain's configuration) and Section
  17.6 (AssuranceReport), carrying out the owner's settling of evaluation's open points on 2026-12-13: the grant's
  claims gain promotion {window, minFinalOutcomes, maxUnverifiedShare, maxUnresolvedConflictRate}, optional,
  which admission writes from the domain's policy.promotion; over the window every objective must be met and no
  conformance fault come, the share counting the unverified and the unresolved outcomes. A promotion raises the
  copy one state along monitoringOnly, advisory, closedLoopReduced and closedLoopFull up to the grant's ceiling;
  admittedNotActive stays the activation gate's, suspended and terminated an operator's. AssuranceReport's
  payload (schemas/bus/assurance-report.schema.json, provisional): window, state, objectives, outcomes with the
  latency's percentiles, verdicts with the deferral and unresolved-conflict rates, faults by kind, deadlines
  (overruns, the miss rate and the jitter, null until the runtimes' events give the cycles and their latencies)
  and the authority changes within the window; the generation is the envelope's. The assurance state's failed
  takes the objectives whose budget was spent from the Decision Engine's PRE-BUDGET (source: implementation, from
  the owner's decision of 2026-12-13) [carries out: Sections 16.4 and 17.6; [FW] 9.5]
- 2026-12-15 Change request to Annex A (RuntimeEvent), Annex B (the agent host's configuration) and Section 16.4,
  carrying out the owner's decision of 2026-12-13 that evaluation reads the runtime events from the domain's
  stream layer: RuntimeEvent.Kind gains MEDIATION_UNRESOLVED (14), which the Decision Engine reports for each
  conflict the fabric leaves unresolved (no verdict within the mediation deadline, or the fabric out of reach)
  with the response it took; the events of a spent budget name its objective in their detail. The agent host
  publishes each event its AuthorityService counts on u6g.events.<domain>, keyed by the instance, the value the
  event's JSON form with its generation a number, the headers u6g-message, u6g-generation, u6g-schema
  (u6g.authority.v1.RuntimeEvent) and u6g-egress; systems.events names the publisher (stream, on
  site.streamLayer) or the stand-in (inProcess), the publisher keeping ten thousand events at most. Evaluation
  counts CONFORMANCE_FAULT by its conformance kind, DEADLINE_OVERRUN, MEDIATION_UNRESOLVED as an unresolved
  verdict and BUDGET_EXHAUSTED by its objective (source: implementation, from the owner's decision of 2026-12-13)
  [carries out: Section 16.4; [FW] 9.5]
- 2026-12-15 Change request to Section 13 (the fabric endpoint's settings) and Section 16.4, carrying out the
  owner's decision of 2026-12-13 that evaluation reads the fabric's verdicts from the domain's stream layer: the
  fabric endpoint publishes each verdict on a submission, a dry run's left out, on u6g.verdicts.<domain>, keyed by
  the instance, the value {instance, generation, intent, kind, verdict, reasonCode, at, latency}, the headers
  u6g-message (the verdict's identity), u6g-generation, u6g-schema (u6g.fabric.v1.Verdict) and u6g-egress; its
  settings gain streamLayer, required. The runtime events and the verdicts both go through one queued publisher,
  ten thousand items at most, an item that forms no record dropped, counted and logged. Evaluation's summary takes
  the verdicts beside the unresolved submissions of the runtime events (source: implementation, from the owner's
  decision of 2026-12-13) [carries out: Section 16.4; [FW] 9.5]
- 2026-12-15 Change request to Section 16.2 (the registry's store) and Annex B (the AI/ML domain's
  configuration), carrying out the owner's approval of asyncpg of 2026-12-13: the registry's store on the domain's
  PostgreSQL keeps the tables registry_entries (the instance, its generation and the entry's JSON),
  registry_history and registry_outbox (each in the order written, an outbox record marked published once the
  relay published it), created where the database lacks them; each change is one transaction that takes the
  instance's advisory lock first, so the changes of one instance follow one another across the processes that
  share the database. The AI/ML domain's configuration gains store, required: {kind: postgres, dsn, passwordFile},
  the address without its password and the file the password is placed in from OpenBao, or {kind: inProcess} for
  a domain without its PostgreSQL; its chart's values gain networkPolicy.egress.store, required, empty where the
  store is the process's own and refused empty for a PostgreSQL store (source: implementation, from the owner's
  approval of 2026-12-13) [carries out: Section 16.2]
- 2026-12-15 Change request to Section 16.1 (admission's records), carrying out the owner's approval of asyncpg
  of 2026-12-13, by which the domain's PostgreSQL keeps admission's records too: each request is kept with the
  time it was first taken, the first of the takes of one identity kept, in admission_requests, and its record as
  it stands in admission_records, kept in progress before the steps run and again at their end; the grant of a
  run that runs again is issued at the time the request was first taken, whichever process runs it. Admission
  takes a request apart from running its steps, and POST /v1/instantiations answers with the record take gives,
  202 for a new request and 200 for one taken already (source: implementation, from the owner's approval of
  2026-12-13) [carries out: Section 16.1]
- 2026-12-15 Change request to Section 16.4 (the evaluation service) and Annex A (Evaluation's interface),
  carrying out the owner's decisions of 2026-12-13: evaluation runs in the AI/ML domain's process beside
  admission and the registry until the services part, where the configuration names evaluation (the domains whose
  outcome, event and verdict streams it reads on the stream layer of config.bus, the window of its reports, its
  period and the span its logs keep, required, or null). It evaluates each instance the registry holds active or
  suspended every period and one at once for POST /v1/evaluations ({instance, generation}, schemas/eval), its
  report published by the registry's relay on the agent's topic as AssuranceReport addressed to the hosting
  domain, with its nulls, and the evaluation answered at GET /v1/evaluations/{id} and GET
  /v1/assurance/{instance}. A promotion is judged over the criteria's window at the copy's current state, from
  the latest of the window's start, the span the logs keep and the generation's last transition, and decided by
  the registry's record with the decider evaluation. The objectives are those the descriptor declares, each
  unknown while the KPI's samples are not read (source: implementation, from the owner's decisions of
  2026-12-13) [carries out: Section 16.4; [FW] 9.5]
- 2026-12-15 Change request to Section 23.1 (the export of the runtime's telemetry), carrying out the owner's
  approval of the OTLP exporter of 2026-12-13: the process that hosts a runtime exports its spans and metrics over
  OTLP/gRPC (opentelemetry-exporter-otlp-proto-grpc) to the Collector of its configuration's telemetry.endpoint,
  plain HTTP/2 for http:// and TLS for https://, the metrics every 10 s; a trace started in the process is sampled
  at telemetry.sampling, all where none, and one that continues a remote trace follows its parent's decision; the
  resource is the service u6g-<capability> with u6g.instance, u6g.generation, u6g.capability, u6g.domain and
  latency_class. The pod's OTEL_EXPORTER_OTLP_ENDPOINT names the same node's Collector (source: implementation,
  from the owner's approval of 2026-12-13) [carries out: Section 23.1]
- 2026-12-15 Change request to Section 23.1 and Annex B (the AI/ML domain's configuration): the AI/ML domain's
  process exports its spans and metrics over OTLP as the runtime's process does, its configuration gaining
  telemetry {endpoint, sampling}, both required, and its chart networkPolicy.egress.collector, required and
  non-empty; evaluation gives the dashboards' gauges u6g_objective_status (kpi, status) and u6g_assurance_state
  (state), 1 for each held by an instance's latest evaluation, with u6g.instance and u6g.domain (source:
  implementation) [carries out: Section 23.1; the dashboards of Section 23.5]
- 2026-12-15 Change request to Section 23.1 (the agent host's telemetry): the agent host exports its spans and
  metrics over OTLP as the runtime's process does, to config.platform.collector at site.sampling as the service
  u6g-agenthost with u6g.domain; it gives the dashboards' gauge u6g_authority_state (state), 1 for the state of
  each copy it holds, with u6g.instance, u6g.domain and u6g.generation, kept from its own changes and from the
  operator's events of the AuthorityCopy resources. The agent host's own network policy
  (deploy/charts/u6g-agenthost) gains the egress rules streamLayer and collector, both required and non-empty:
  the agent host publishes the runtime events on the Data Continuum's stream layer and probes the bindings over
  it, which the policy of 2026-12-11 did not let it reach (source: implementation) [carries out: Section 23.1;
  the dashboards of Section 23.5; the default deny of Section 22, for the agent host's own pod]
- 2026-12-15 Change request to Section 23.5 (the holds board): the agent host follows the standing holds of its
  namespace through the operator's events of the Hold resources (a Hold released, being deleted or without its
  form off the board) and gives u6g_hold_start_seconds, each standing hold's start in seconds since the epoch,
  and u6g_hold_affected, the instances it affects, with u6g.domain, u6g.hold, kind, object, parameter where it
  names one, holder (<person|function|transaction>:<name>) and reason_code. observability/grafana/holds.json
  shows the holds by kind, the agents affected, the hold standing longest and each hold with its start and how
  long it has stood; the domain overview's holds in force count them (source: implementation) [carries out:
  Section 23.5; [FW] 3.10]
- 2026-12-15 Change request to Section 23.1 (the logs): the export of every process sends its log records,
  from INFO up, over OTLP to the node's Collector, each with the trace and span current where it is made, the
  logger's name, the function and the line, and the severity of its level (FATAL, ERROR, WARN, INFO), through
  the platform's own handler (u6g.telemetry.LogExport), which install puts on the root logger and the export's
  shutdown takes off. The SDK's LoggingHandler is deprecated in favour of a package of its own, which would be
  a new dependency; the handler is a few lines over the logs API of the packages approved on 2026-12-13. The
  SDK's own records stay out of the export, which would otherwise report its own failures through itself
  (source: implementation) [carries out: Section 23.1]
- 2026-12-15 Change request to Section 23.5 (the alerts on gates and demotions): the alerts U6GGateFailed and
  U6GDemotion read u6g_gate_failures_total and u6g_demotions_total, which no component counted. The gate runner
  counts u6g_gate_results_total, each gate whose result it records, by outcome, and u6g_gate_failures_total,
  each failed one, by the check that failed; the demotion engine counts u6g_demotions_total, each lowering, by
  trigger and the state the copy went to; each with u6g.instance, u6g.domain and u6g.generation (source:
  implementation) [carries out: Section 23.5]
- 2026-12-15 Change request to Section 23.1 and Annex A (the trace of a submission): the Decision Engine's
  client sends the trace context current at Submit, its mediation stage's, in the call's gRPC metadata (W3C
  traceparent, the global propagator), and the fabric endpoint makes each submission a span, u6g.fabric.submit,
  a child of that context, or of a trace of its own where the metadata carries none, with u6g.domain, u6g.mode,
  u6g.instance, u6g.generation, u6g.verdict and u6g.reason, or the reason code of a refusal. The intent carries
  its traceparent only after mediation, so the call's metadata carries it to the endpoint (source:
  implementation) [carries out: Section 23.1; the trace of any cycle, Section 23.5]
- 2026-12-15 Change request to Section 23.1 (the fabric endpoint's telemetry): the settings of a domain's
  fabric endpoint gain telemetry {endpoint, sampling}, both required, the node's Collector (http:// or
  https://) and the ratio at which a trace started in the process is sampled; the process exports over OTLP
  as the runtime's does, as the service u6g-fabric with u6g.domain. The endpoint gives
  u6g_fabric_verdict_latency_seconds, from a submission's arrival to its verdict, with u6g.domain, u6g.mode
  and u6g.verdict (a dry run's left out),
  u6g_fabric_registrations, 1 for each instance registered with its generation, and the conformance faults it
  detects in u6g_conformance_faults_total with u6g.instance, u6g.domain and u6g.kind. Its span of a submission
  waits for the mediation client to send the cycle's trace context (source: implementation) [carries out:
  Sections 23.1 and 23.2; the fabric's dashboard of Section 23.5]
- 2026-12-15 Change request to Section 23.1 (the export's histograms) and Section 23.5 (the fabric's
  dashboard): the export gives every histogram in seconds (unit s) the bucket bounds 0.1, 0.25, 0.5, 1, 2.5,
  5, 10, 25, 50, 100, 250 and 500 ms, 1, 2.5, 5, 10, 30, 60 and 300 s (u6g.telemetry.SECONDS), as the SDK's
  default bounds, made for milliseconds, put every latency of the loop in their first bucket and leave the
  quantiles of the dashboards and the recording rules nothing to interpolate. The package adds the fabric's
  dashboard (observability/grafana/fabric.json): the registrations, the verdict latency per mode (p50 and
  p99), the verdicts by kind and the faults the endpoint detected, for a domain; the screening basis versions,
  escalations, implicit-conflict attributions and oscillation follow with the fabric's screening, escalation
  and attribution (source: implementation) [carries out: Sections 23.1, 23.2 and 23.5]
- 2026-12-22 Change request to Annex A.4 (the Hold) and Section 23.5 (the holds board), approved by the owner:
  the Hold's spec gains reviewInterval, an ISO 8601 duration of fixed length above zero, required for a manual
  hold and refused on a reserved or held target; the holds board's gauge u6g_hold_review_seconds carries it,
  and the alert U6GManualHoldOverdue (warning, operations) fires for a manual hold standing longer than its
  interval. The resource definition's field is optional in its schema, as the API server takes every kind of
  Hold, and the agent host refuses a Hold without its form (source: owner) [carries out: Section 23.5, the
  alert on a manual hold past its review]
- 2026-12-22 Owner's ruling on evaluation's KPI samples: the planned capacity of kpi/link-capacity-ratio comes
  from the site's settings, and kpi/link-availability takes the radios' unavailable-seconds counters
  (transport/metric/unavailable-seconds, the CeraOS PM bins through TeraFlowSDN), for now: not every vendor's
  radios count them, and the platform runs on Ceragon's (source: owner) [carries out: Section 15.5, the
  objectives' statuses]
- 2026-12-22 Evaluation's KPI samples, by the owner's ruling of the same day: an ObjectiveKpi entry gains
  samples, the metric whose observations are its samples and the formation of a window's value from them,
  availability (one minus the seconds the samples count over the seconds of the window) or planRatio (the mean
  over the window divided by the object's plan); kpi/link-availability@1.1.0 takes
  transport/metric/unavailable-seconds@1.1.0 and kpi/link-capacity-ratio@1.1.0 transport/metric/capacity@1.2.0.
  The AI/ML domain's settings gain evaluation.plans, each a plan of an object for a KPI, required and possibly
  empty, as an absent field takes no default (AGENTS.md); the reference site plans 1000 Mbps for link-0041.
  Evaluation reads u6g.observations.<domain> of each domain it follows; an observation counts in the window
  (start, end] its windowEnd falls in, for the objects of the entry's control scope. An objective stays unknown,
  each logged once, where its KPI's entry names no samples (the versions 1.0.0, which the reference descriptor
  still names), where its target is bound at instantiation (no request carries the bound value yet) and where
  no object gives a value (source: owner, implementation) [carries out: Section 16.4, the objectives'
  statuses; [FW] 9.5]
- 2026-12-22 The platform health dashboard of Section 23.5 (observability/grafana/platform-health.json), over
  the exporters of the components it shows, which observability/exporters.yaml lists with what the package
  takes of each as assumptions A-48 to A-52 of the register: Strimzi's Kafka Exporter and the Kafka nodes' JMX
  exporter with Strimzi's example rules, redis_exporter beside each Valkey, postgres_exporter, chrony_exporter
  and the PTP operator's linuxptp daemon, and the SPIRE servers' telemetry. The node's Collector scrapes the
  pods of its node annotated prometheus.io/scrape. Section 23.1 names u6g_clock_offset_seconds without the
  exporters' own names, so the recording rules take it from them: chrony's bound of the clock's error (the last
  offset, the root dispersion and half the root delay) and PTP's offsets of ptp4l and phc2sys; the class bound
  of a node is that of the strictest latency class among the capabilities running on it, from the clock
  synchronization the specification asks of a deployment (100 us, 1 ms, 10 ms), and U6GClockOffset (critical,
  maintainers) fires for a node past it for a minute. The mirrors' lag follows with the registry's mirrors, the
  unreachable domains with the domains' reachability (source: implementation) [carries out: Section 23.5, the
  platform health dashboard and the alert on a clock offset beyond the class bound; Section 23.1, the clock
  offset]
- 2026-12-22 The Analytics Engine's model gateway (u6g.ae.models, RuntimeGateway.Infer): a model hook whose
  serving is other than embedded is called at an endpoint of the AI/ML domain's model serving, which the
  site's configuration gives (site.modelServing, with site.modelServingReach), on the Open Inference
  Protocol, the request posted as the logic sent it to the pinned version; the activation gate's model check
  takes the digest of the version the endpoint names from the Model Registry's record, and an inference's
  response of another version, or of a version recorded with another digest, is refused. The runtime
  configuration's ModelPin gains model and serving, both required, and analytics gains modelServing; the agent
  host and the runtime's settings check refuse a served model without the site's serving or its endpoint. A
  call to Infer carries its deadline, a call without one refused, as nothing stands in for an absent value
  (AGENTS.md); generate, for a language model, follows (source: implementation; A-39 and A-53) [carries out:
  Section 15.4, the model check of a model served outside the logic; Annex A.2, Infer; Section 16.5, serving by
  the Open Inference Protocol]
- 2026-12-22 The threshold of the demotion on divergence (Section 15.5, DEM-DIVERGENCE), which the owner left
  to the implementation ("I think you should decide about that"): an objective the instance declares not met
  over the evaluation's whole window, the window lying wholly at the copy's current state, lowers the copy one
  state along the ladder by the registry's authority record, the decider evaluation, the cause naming the
  objectives and the reason code in the evidence; a further whole window at the new state lowers it once more,
  and advisory is the lowest a divergence reaches, where its intents wait for an operator's approval. An
  objective at risk or unknown lowers nothing. Reason: an objective missed for a cause outside the agent, a
  radio link's weather or the traffic, leaves it observed and under approval, and the grant's promotion
  criteria raise it again; suspension stays the agent host's thresholds' and an operator's (source: the
  owner's word, implementation) [carries out: Section 15.5; [FW] 9.4]
- 2026-12-22 Admission keeps its steps in the AI/ML domain's process (u6g_admission, its requests and records
  on the domain's PostgreSQL, each request idempotent and run again when posted again), and Section 16.1's
  Argo Workflow for each request becomes a change request for the next version of the specification: a site
  may run admission's steps as an Argo Workflow, which the lab's Kubeflow Pipelines already brings as its
  engine, and the in-process steps carry the same guarantees. Reason: the process already gives each request
  its idempotence, its diagnosis of every violation and its restart, and a workflow of a pod per step adds a
  start per step and a deployment for no guarantee more. The owner, told what Argo Workflows is, answered "I'm
  going with you" (2026-12-22), which the reply took as this choice; the record stands to be corrected
  (source: the owner's word, implementation) [carries out: Section 16.1, as amended]
- 2026-12-22 The images' own signatures at admission's fetch, which the owner left to the implementation
  ("just find something ... it's going to change later on"): cosign's keyed signatures as Section 22 already
  names them, each image's signature manifest in its repository (the tag sha256-<digest>.sig) with its
  simple-signing payload naming the image's digest, verified against the publisher's key for a logic image and
  the platform's key for a runtime image, the keys from OpenBao in a private deployment, without the
  transparency log (source: the owner's word, the specification) [carries out: Section 22.4; Section 16.1,
  admission's checks of the images]
- 2026-12-22 The owner's direction on the AI/ML domain's pipelines and on aerOS: an agent's instantiation
  instantiates the pipelines the agent asks of the AI/ML domain, a work package of training, serving and other
  operations on the pipelines (serving alone where the model needs no training), which the AI/ML domain
  deploys; aerOS, the Data Continuum's open-source platform, is deployed on the lab's server with its
  endpoints connected, model serving among them; the testbed moves, packaged, to the site the reply heard as
  CTTC, with aerOS and all the domains. The design follows as a proposal for the owner: the descriptor's work
  package of pipeline operations, admission instantiating it through the pipelines' port, and the model
  gateway's endpoints from what the AI/ML domain serves; aerOS on the lab, with its downloads named for the
  owner's go-ahead, after the pull requests (source: the owner's word) [carries out: Section 16, the AI/ML
  domain's ports, as the proposal will amend them]
- 2026-12-22 Change request to Section 11.5 (the mediation client), Section 15.5 (the triggers of demotion),
  Section 18.7 (the row of an unreachable fabric) and Section 28.9 (a fabric outage), carrying out the owner's
  decision of the same day: during an outage of the fabric, an agent keeps acting within the action envelopes it
  holds. On a loss of the fabric binding, every decision stops at once apart from the intents within an action
  envelope that is live at the loss, which go on until the envelope's expiry, checked against the live envelope by
  the Decision Engine's runtime and at the last mile by the Actuator with the token of the envelope's grant
  (Section 18.9); at the expiry, or at any other end of the envelope's grant that Section 18.9 lists, they stop as
  well. The decision covers action envelopes alone: every other intent stops, including one that the screening
  basis or a distributed policy would let proceed without a submission (Section 11.5, steps 1 and 2), as Section
  15.5 has it now. The loss itself leaves the enforced copy as it is and is reported as the entry of 2026-12-11 on
  readiness gives it, the demotion engine counting none of these reports, and decisions resume when the fabric
  serves again. A lost state store stops every decision until it answers (Section 13.4), and the loss of the
  copy's stream stops every decision once the copy's lease ends (Section 25.4; item 1.3); the exception leaves
  both stops in force. The text for the next version: Section 11.5's last sentence ends "so with the fabric
  unreachable, only the intents within an action envelope that is live at the loss of the fabric binding proceed
  (Section 18.7)", which takes the place of "so an unreachable fabric yields no action"; Section 18.7's row for an
  unreachable fabric reads "Decisions stop at once, apart from the intents within a held action envelope, which
  continue to the envelope's expiry; the authority state stays as it is; observation and analysis continue";
  Section 15.5's table gives the loss of the fabric binding a row of its own, "Decisions stop at once, apart from
  the intents within an action envelope that is live at the loss, which continue to the envelope's expiry; the
  registry is unchanged", and keeps "Decisions stop at once; the registry is unchanged" for the copy's stream and
  the state store, the suggestion sg_q1c6dvcgbs that the entry of 2026-12-11 left on the same table being brought
  into line with these rows; Section 28.9's third step ends "and the Decision Engines are ready again", which
  takes the place of "and suspended agents return through their gate's conflict check". Item 2.5, which brings the
  action envelopes and the distributed policies, carries the exception into the Decision Engine's runtime: its
  mediation client lets an intent within a live envelope proceed without a submission (Section 11.5, local
  authorization) while the fabric binding is lost, and the process goes on reporting the loss; DEM-FAIL-CLOSED
  takes version 1.1.0 in the catalog, whose meaning and description gain "apart from the intents within a live
  action envelope where the fabric binding was lost" after "decisions stopped in the runtime". Until item 2.5 the
  code stays as it is. Reason: an envelope is a verdict the fabric gave in advance, so the intents within it hold
  their verdict already; the real-time class runs with every action type covered by an envelope or a policy
  (Section 18.9), and the envelope carries a hard real-time loop through a brief outage of the fabric, as [FW]
  12.7 asks, to meet the target of service continuity of [FW] 12.2. The suspension that [FW] 12.7 also asks, at
  the expiry and at once for an agent holding no envelope, gives way to the authority state left as it is, as the
  entry of 2026-12-11 on readiness has it. The owner answered "Keep envelopes running" (2026-12-22) to the
  question whether agents keep acting within a valid action envelope during an outage of the fabric, asked by the
  session that rebuilt the framework's white paper; the white paper's edition of December 2026 states the decision
  (source: the owner's word, implementation) [replaces: Section 18.7's suspension at the envelope's expiry and the
  end of Section 28.9's third step, which the entry of 2026-12-11 on readiness had set aside] [refines: Sections
  11.5 and 15.5; the readiness of a runtime's process (2026-12-11)]
- 2026-12-23 Correction of the entry of 2026-12-22 on admission's workflow: the owner's "I'm going with you"
  answered the voice reply's recommendation to run admission on Argo Workflows, which Kubeflow Pipelines
  already brings as its engine; that entry read it the other way. Admission's steps run as an Argo Workflow
  for each request, as Section 16.1 has it, and the change request that entry recorded is withdrawn (source:
  the owner's word) [carries out: Section 16.1]
- 2026-12-23 The owner's word on who instantiates the agents: the AI/ML domain instantiates them from their
  descriptors, which carry the whole plan, as the framework's design has it; its instantiation requests come
  from outside, among them Orange's intent layer, which turns business and user intents or prompts into
  commands through the IDMO, a mechanism in parallel with the others, and from an internal mechanism of its
  own. The final testbed is CTTC in Barcelona, with aerOS and all the domains (source: the owner's word)
  [carries out: Section 16, the AI/ML domain's admission; Section 17]
- 2026-12-23 The images' own signatures at admission's fetch, as the entry of 2026-12-22 chose them
  (u6g_admission.images): for each logic image the descriptor's deployment names by its digest, the signature
  manifest its repository tags sha256-<hex>.sig, read through the OCI adapter; an image is signed where a
  layer's simple-signing payload names its digest and repository and its signature verifies with a key the
  trust store registers for the descriptor's publisher in its trust domain, any of them, so that a rotated key
  verifies until what it signed is signed again; an image without one, signed by a key of another publisher or
  for another image, or in a registry admission does not pull from, is refused under ADM-SIGNATURE at its
  artifact. The descriptors' stand-in signs the reference images with a key of their publisher (source:
  implementation; A-54) [carries out: Section 22.4; Section 16.1, the step of fetch and verification; [FW]
  3.5.16]
- 2026-12-23 The owner's word at 12:24, by voice, on admission's workflow: he did not say that Argo Workflows
  is necessary, and the platform uses aerOS. The correction above, read from "I'm going with you", is
  withdrawn, and the entry of 2026-12-22 stands with one change: admission keeps its steps in the AI/ML
  domain's process, its requests and records on the domain's PostgreSQL, and the change request to Section
  16.1 drops the Argo Workflow together with a site's option of one. Pull request #95, which ran each request
  as an Argo Workflow, is set aside and its branch kept. Where the AI/ML domain needs the continuum's
  orchestration, for the pipelines an agent asks for and their model serving, it uses aerOS, through the
  intention blueprints its orchestrator takes at the API gateway aerOS exposes; the proposal of the pipeline
  operations takes it up for the owner's approval (source: the owner's word) [replaces: the correction above]
  [carries out: Section 16.1, as amended]
- 2026-12-23 u6g publish signs each logic image as the entry of 2026-12-22 chose (u6g_cli.descriptor.images):
  before it pushes the descriptor, it signs each image the descriptor's deployment names by its digest with
  the publisher's key that --key names, a key of OpenBao's transit engine or a JWK file, over cosign's
  simple-signing payload, and adds the signature as a layer to the image's signature manifest in its
  repository, as cosign does; the key is one the trust store registers for the publisher by its kid, and each
  signature verifies with it before it is pushed; each image lies in the registry the descriptor is published
  to and is in its repository already; an image signed with the key already is left, and a signature of
  another key stands beside. Every image is checked and every signature made before the first is pushed.
  cosign's format moves to u6g_catalog.cosign, which publish writes and admission reads (source:
  implementation; A-54) [carries out: Section 22.4; Section 4.4, u6g publish; [FW] 3.5.16]

- 2026-12-24 The owner's word at 10:50, by voice, on the proposal of the pipeline operations an agent asks for
  at its instantiation (its document, published for the owner on 2026-12-23): its six recommendations are
  approved, and the global agents begin with their first step alone, the agent-support module's registration
  of a global agent with its identity and generations and admission's path for a global agent. He asked,
  before the approvals were recorded, for the context of the work to be read again from its sources, [FW] v8
  and the specification (source: the owner's word) [carries out: Sections 16 and 17]
- 2026-12-24 The check against [FW] v8 that the owner asked for, of the approvals and, at 10:58, of the work
  built, and his word at 11:13, by voice. Two approved recommendations depart from [FW]: the AI/ML domain's
  signed approval of a version trained at instantiation, where [FW] binds a model by its pinned identity and
  digest, makes any change of a model a new descriptor version and has a promoted model enter service as a new
  generation ([FW] 3.5.15, 3.5.19, 3.11, 5.4); and one inference server shared by the agents that pin a
  version, where each service of an agent's tree is its own and a Monitoring System's collection service alone
  may be declared shared and read-only ([FW] 3.5.20, 3.11). The work built departs from [FW] where the agent
  host refuses a new generation of an instance while the incumbent runs ([FW] 9.6.1), where one model endpoint
  of a site serves every agent of the site ([FW] 3.5.20), and where the request names the instance and its
  generation, which a restart or a move of a pod keeps ([FW] 9.1, 3.11); smaller gaps are the generation fence
  at ingress, which nothing sets, the unreachable domains and their return, the registry's mirrors, the
  service tree's fields, the realization's pattern and the served artifact's digest. The owner's word: follow
  [FW] in all of it, with one design for local and global agents. The grant names the admission request; the
  DMO assigns a local agent's identity and generation as it realizes the agent, and the IDMO, through the
  agent-support module, a global agent's on the request of its owning AI/ML domain; the generation rises at
  every placement, restart, migration, model update and change of binding; a new generation is realized and
  gated beside the incumbent, which keeps its authority until the new one passes its gate; each agent has its
  own model endpoint, a service of its tree; a version trained or retrained for an agent enters as a new
  descriptor version that its publisher signs, at a new generation, and the training reads its data from the
  Data Continuum. The proposal's decisions stand so: a new descriptor version, the five operations, one
  endpoint for each agent, Kubeflow's Model Registry and object store alone, the pipeline service in the AI/ML
  domain's process, and the bus through the IDMO between AI/ML domains. The global agents' first step follows
  these (source: the owner's word) [replaces: the first and third decisions as approved at 10:50; the entry of
  2026-12-10 on the instantiation request naming the instance and its generation (A-38)] [carries out: [FW]
  3.5.15, 3.5.19, 3.5.20, 3.11, 5.4, 9.1, 9.6.1]
- 2026-12-24 The identity and generation of a local agent's instance, as the owner's word of 11:13 has it: the
  DMO assigns them as it realizes the agent ([FW] 9.1), whose realization begins with the checks that need the
  domain's facts, which the feasibility answer runs; so the agent host, which answers for the DMO (A-20),
  assigns them in that answer. The instantiation request to admission names no instance, as Sequence 19.2's
  first step has it; AgentFeasibilityRequest names the request that asks and no instance, correlated by
  <sender>/<request> under the key <sender>/<request>/<domain>/feasibility, and the answer's envelope names
  the instance and generation 1 under the same correlation. The identity is <site domain>/<descriptor
  identity>/<local identity>, the local identity derived from the sender and the request
  (u6g.names.InstanceName.assigned, A-56), so that the same request is answered for the same instance and two
  requests for two. The grant names the request, its subject, with the identity grt-<request>, and no
  generation, so that it holds for every generation the DMO assigns. Admission refuses a feasible answer
  without an identity of the descriptor's at generation 1 (ADM-FEASIBILITY), and registers with the fabric,
  enters the instance in the registry and asks its instantiation under the identity assigned, which the
  request's record names. The agent host realizes an instance only where it is the one it assigns the request
  the grant answers, of the sender, and the AgentInstance holds the identity (spec.instance), which the
  operator reads. Change requests to the specification, laid as suggestions: Section 16.1's feasibility answer
  (sg_r5cmydqrpk), Sequence 19.2's steps 3, 4 and 6 (sg_vzqbs7p9ww, sg_t85atceteb and sg_l3d2nnr56b, by which
  the agent host, at step 6, takes the identity and generation its feasibility answer assigned) and Annex
  A.3's correlation (sg_s69o8vim13) (source: the owner's word, implementation; A-38 replaced, A-20, A-56)
  [carries out: [FW] 9.1; Sequence 19.2, its first step]
- 2026-12-24 One model endpoint per agent, as the owner's word of 11:13 has it ([FW] 3.5.20, 3.11 Isolation):
  the AI/ML domain raises the instance's own endpoint of each model hook its descriptor serves outside the
  logic at admission's record step, before the DMO realizes the agent, and AgentInstantiationRequest carries
  each endpoint with its hook, the model, its base URL, the name it serves the model under and the digest the
  model serving reports it serves; the site names the AI/ML domain's Model Registry and how pods reach the
  serving (site.modelRegistry and site.modelServingReach). The service tree declares each endpoint as a
  service of the kind modelEndpoint, the Analytics Engine's, naming its hook (catalog platform/model-endpoint,
  lint rule TEC-04), and the DMO realizes the other three kinds. The agent host and the runtime refuse a hook
  without its endpoint, an endpoint of another model or digest than the hook pins and an endpoint of a hook
  the logic serves; the gate's live digest stays the registry's record of the version the endpoint names until
  the pipeline service reports what each endpoint serves (source: the owner's word, implementation; A-5, A-39,
  A-53, A-57) [carries out: [FW] 3.5.15, 3.5.20, 3.11]
- 2026-12-24 The generation check on incoming messages, the first of the order the owner's word of 11:13 takes
  ([FW] 3.11, 3.3.4): the binding record of each input binding holds the producing end's generation, the
  instance's own for a binding within the agent, from the configuration's generation and moved forward by each
  set of the realized bindings, whose bindings carry their record's generation (RealizedBinding, field 7). The
  pipeline's ingress discards a message of an older generation with GEN-STALE; before it takes one of a newer
  generation it refreshes the records on GetBindings, the AuthorityService's current set alone, and takes the
  message only where the refreshed record holds its generation, discarding it with GEN-STALE otherwise;
  refreshes asked for while one is under way wait for that one. The transports leave the fence to the ingress,
  so that one rule fences every flow and each discard is counted; the serving end refuses a subscription or a
  probe of another generation than its binding's, and an intent the records discard with FAILED_PRECONDITION
  and GEN-STALE, as the specification has every interface refuse a request of a retired generation. Change
  requests to the specification, laid as suggestions: the ingress rule (sg_fe4g2d4pne), and GetBindings with
  the record's generation in the change request of WatchBindings (sg_gbw0f5kb7b) (source: the owner's word,
  implementation; A-58) [carries out: [FW] 3.3.4, 3.11]
- 2026-12-24 Each generation's resources apart, the first part of the handover the owner's word of 11:13 takes
  ([FW] 9.6, 9.6.1, 3.11): so that a new generation is realized and gated beside the incumbent, which keeps
  its authority until the new one passes its gate, every object the agent host creates for a generation
  carries the generation in its name: the AgentInstance and the AuthorityCopy <resource name>-g<generation>,
  the pods' service accounts, workloads, Services and network policies, the Capability and Binding resources
  and the streams' topics <resource name>-g<generation>-<part>, the streams u6g.flow.<resource
  name>.g<generation>.<flow> and the groups <resource name>-g<generation>-<capability>, the runtimes'
  addresses with them; an AgentInstance whose name is not its generation's is refused by the operator. The
  generations share what is the instance's: its topic on the bus, which goes once no other generation's record
  holds it; its workload identities, a SPIRE entry of each generation selecting its own pods, which a
  termination removes by its selectors; the KafkaUser of each capability, holding the union of what the
  bindings of every generation's record need; and its prefix in the state store. The realization refuses a
  second generation while another runs until the gated switch takes the replacement through it. A property
  test naming [FW] 9.6.1 realizes two generations side by side, the incumbent's AgentInstance set aside for
  the second, and found that a terminated generation's empty record had kept the topic open, which each
  record's topic entry now decides. The model endpoint stays the instance's until the gated switch gives each
  generation its own. Change requests to the specification, laid as suggestions: the stream's name with the
  generation (sg_l8ktoii0e0), the consumer group (sg_icoc0joez0), the names of a generation's resources
  (sg_823j5s11m5), and the generation added to the earlier suggestions of the Binding's name (sg_fhximewxj4),
  the SPIRE entries (sg_t15e1w1ifh), the KafkaUser (sg_tj07yje4ba) and the runtime's Service (sg_wxaauwyxxy)
  (source: the owner's word, implementation; A-59) [carries out: [FW] 9.6.1]
- 2026-12-24 The replacement's registration at the fabric endpoint, the second part of the handover ([FW]
  9.6.1, Section 19.6): the endpoint held one registration per instance, so a replacement's registration would
  have put the incumbent's generation out at once. A newer generation registered while another is in force is
  now the replacement's registration, complete so that its gate's dry runs are decided against it, and in
  force once the incumbent's generation is retired, which is the handover's switch; until then its submissions
  with effect are refused with FAB-NOT-REGISTERED and the incumbent decides alone, so at no moment do the two
  act. A replacement retired before its switch, one that failed its gate, leaves the incumbent in force, and
  every generation above the incumbent's up to the replacement's is refused with GEN-STALE from then on;
  Deregister ends both registrations. The agent host's termination of a generation retires it at the fabric,
  and deregisters the instance only with its last generation, as Deregister ends every registration of the
  instance; the port's deregister takes the instance alone, as the endpoint's does. Change requests to the
  specification, laid as suggestions: the replacement's registration in Section 18 (sg_jw2gx4mphk) and the
  termination's order at the fabric in Section 19 (sg_4xq11aabat) (source: the owner's word, implementation)
  [carries out: [FW] 9.6.1]
- 2026-12-24 A replacement realized beside the incumbent, the third part of the handover the owner's word of
  11:13 takes ([FW] 9.6, 9.6.1, 5.4): a new descriptor version, or a change of objective, scope or service
  tree, is the instance's next generation, realized and gated beside the generation in service. The AI/ML
  domain asks it by a feasibility request whose payload names the generation it replaces (replaces); the agent
  host answers where that generation is the newest it holds of an instance of the domain, in service (Gating,
  Running or Suspended), of the same descriptor, admitted by the sender, and assigns the instance its next
  generation, refusing anything else with every problem, GEN-STALE for an older generation. The
  instantiation's grant answers the request whose feasibility answer assigned the generation, for a
  replacement and a new agent alike; the realization takes the generation beside a single older one in
  service, refuses a third while a replacement stands and one beside a generation being terminated, and sweeps
  the leftovers of the other generations alone. The incumbent keeps its authority; the switch at the
  replacement's first authority record comes next. Change requests to the specification, laid as suggestions:
  the replacement realized as the instance's next generation in Section 19.6 (sg_8i632dta2x), and the
  replacement's request in the feasibility step of Section 19.2, added to the earlier suggestion there
  (sg_vzqbs7p9ww) (source: the owner's word, implementation; A-60) [carries out: [FW] 9.6.1]
- 2026-12-24 The handover's switch, the last part of the handover the owner's word of 11:13 takes ([FW] 9.6.1,
  Section 19.6): the admitting AI/ML domain's registry decides the replacement's first state by a signed
  record, as it does every first state, and that record is the switch. A record granting a replacement
  authority (above admitted but not active) while the generation it replaces is in service is refused until
  the replacement's gate has passed, so that a failed replacement takes nothing from the incumbent. Once the
  record holds, and before the replacement's copy changes, the incumbent's AgentInstance turns Terminating, so
  that no record raises it again, its copy is suspended with DEM-LIFECYCLE and its generation retired at the
  fabric, which puts the replacement's registration in force; the replacement then takes its first state, and
  the incumbent is terminated, its open transactions finished or rolled back, its termination published and
  its AgentInstance gone, while the replacement keeps the instance's topic, identities and registration. A
  record of the replacement deciding no authority switches nothing. A replacement that failed its gate is
  terminated by the AI/ML domain's AgentTermination, its generation retired at the fabric alone, and the
  incumbent keeps its authority. The registry retires the incumbent on its side from the switch's changes and
  the incumbent's termination. Change request to the specification, laid as a suggestion: the first record and
  the gate it waits for in Section 19.6 (sg_jbd3n7zwrg) (source: the owner's word, implementation) [carries
  out: [FW] 9.6.1]
- 2026-12-27 The AI/ML domain's side of a replacement, by the owner's word of 2026-12-27, "go on", taken as a
  yes to both questions of 2026-12-24, building the upgrade path into the minimal AI/ML domain now and sending
  restarts and moves through the same handover, the reply asking to be told otherwise ([FW] 9.6.1, 5.4,
  3.5.20): an instantiation request names the generation it replaces in replaces, with the instance and the
  generation. Before it asks the DMO, admission checks that the registry holds that generation as the
  instance's newest, of the descriptor's identity, hosted in the domain the request names and still
  unterminated, and refuses it otherwise at feasibility with ADM-FEASIBILITY at /replaces, every problem at
  once; the feasibility request carries replaces to the DMO, and admission takes only an answer assigning the
  instance's next generation. The grant, the fabric's registration, the registry's entry and the instantiation
  then follow as for a new agent, the entry superseding the incumbent's (A-61), and the replacement's first
  record granting it authority switches the handover on the agent host's side. The model endpoints are raised
  for each generation, the stand-in naming them <instance resource name>-g<generation>-<hook> (A-57), so that
  the replacement's model serves beside the incumbent's until the switch. The registry holds only what its
  domain admitted, so admission reads the entry as its own; with the read-only mirrors of other AI/ML domains
  it checks the entry's writer too. Restarts and moves follow, each a replacement beside the running
  generation that the agent host starts. Change requests to the specification, laid as suggestions: the
  replacement at the feasibility step of Section 16.1 (sg_ys0ipnvhpk) and each generation's endpoints in
  Section 16.5 (sg_f5ln9e0c95) (source: the owner's word, implementation; A-57, A-61) [carries out: [FW]
  9.6.1, 5.4, 3.5.20]
- 2026-12-27 Each generation beside the other, settling A-61 the day it was registered ([FW] 9.6.1, 3.11): the
  failure path showed that one entry for each instance leaves the incumbent without an entry once a
  replacement fails its gate, and that the failed replacement's termination would end the registry's reading
  of the agent's topic while the incumbent still runs. The registry now holds an entry for each generation,
  keyed by the instance and the generation in both stores: admission's entry of a replacement stands beside
  the incumbent's; a message of a generation, from the domain that hosts the instance, concerns that
  generation's entry alone; a record is decided for a generation held, and a generation older than one that
  holds authority is retired by it and decided no more; a termination ends its own generation, and the
  registry leaves the agent's topic once every generation it holds has ended. Evaluation evaluates each
  generation, so the incumbent is evaluated through the handover. A replacement names the newest generation in
  service the registry holds, and admission takes only an answer assigning a generation above every one the
  registry holds of the instance; the agent host assigns it above every generation it assigned the instance in
  a kept answer, the same under the request's key again, so that the generation of a failed replacement, which
  the fabric holds as retired, is assigned no more. The PostgreSQL table registry_entries is keyed by the
  instance and the generation; no site holds a database of the earlier form. Change requests to the
  specification, laid as suggestions: each generation's entry in Section 16.2 (sg_bt9sqhk5au), and the
  generation above every one held, in the feasibility step of Section 16.1 (sg_ys0ipnvhpk, changed) and in
  sequence 19.2 (sg_vzqbs7p9ww, changed) (source: implementation; A-61) [carries out: [FW] 9.6.1, 3.11]
- 2026-12-27 The agent's topic read through the handover ([FW] 9.6.1): a probe found that the agent host
  stopped reading the agent's topic once the incumbent's termination completed after the switch, so that the
  replacement, which shares the topic, took no record after its first. The agent host now leaves the topic
  only when it holds no other generation of the instance (u6g_agenthost.lifecycle.BusReports), and the
  switch's test follows the replacement's next record and its own termination (source: implementation)
  [carries out: [FW] 9.6.1]
- 2026-12-27 A restart through the handover, by the owner's word of 2026-12-27, taken as a yes to sending
  restarts and moves through the same handover as an upgrade ([FW] 3.11, 9.6.1): a runtime asks the agent host
  to restart its logic after overruns in a row (LOGIC_RESTARTED on the AuthorityService), once at a time for a
  generation, and the agent host restarts a local agent's generation in service whose gate has run, with no
  other generation beside it. It assigns the next generation above every one it assigned the instance and
  keeps the placement it answers for it; registers the generation at the fabric beside the incumbent (the
  Fabric port's register); keeps an instantiation answer to the instance's requester, so that the reports
  follow that exchange; and realizes the generation with the incumbent's descriptor, grant, values and model
  endpoints, its AgentInstance naming the operation, restart, its reference, the generation it replaces and
  its cause, and holding the endpoints (spec.endpoints and spec.operation, written into the custom resources
  and the chart). Its first AgentInstantiationStatus names the operation, a new optional field of the status,
  and the admitting AI/ML domain's registry takes the generation from it beside the one it replaces, under the
  same grant, admitted but not active, where the hosting DMO raised it above every generation held, replacing
  the newest in service. Its gate then runs, and the registry's first record granting it authority is the
  switch. A new generation whose realization or gate fails ends: retired at the fabric, its end confirmed on
  the agent's topic, so that the registry ends its entry, and the incumbent keeps its authority; one a stop of
  the agent host interrupted is ended as the host concludes its answer. The agent host also reads the agent's
  topic on after a realization of a generation fails while another runs. A move follows with the operation
  move, once the domain's orchestration reports it. Change requests to the specification, laid as suggestions:
  the operations on a running instance in Section 15.7 (sg_i3ba5xg1rf), the runtime's ask in Section 8.4
  (sg_jbk28pnmax), the status in the agent families of Section 17.6 (sg_tgn4inhwv6) and the AgentInstance's
  endpoints and operation in Annex A.4 (sg_pcsro1mjfn) (source: the owner's word, implementation; A-62)
  [carries out: [FW] 3.11, 9.6.1]
- 2026-12-22 Ceragon's vendor YANG modules, by the owner's word of 2026-12-22 at the laptop (to-cloud/0028):
  they are not published for now, while the owner checks inside Ceragon whether they may be; Git carries what
  the work needs and leaves them out, the fork's public branch that carried them again is replaced by
  CER-Intent's session with the cleaned history, and the modules stay local for the lab, which the device
  service's driver reads at CERAGON_YANG_PATH (source: owner, through the laptop session)
- 2026-12-23 The lab's room, by the owner's word of 2026-12-23 at the laptop (to-cloud/0030): the SSD stays as
  it is, no room is made for the agent platform, so the RAN keeps running, no text goes to IT, and IT keeps
  the weekly scan's schedule; the lab lives with the shared disk, its installs and long checks held while a
  scan runs (source: owner, through the laptop session)
- 2026-12-28 The platform's first install on the lab (to-laptop/0024), by the owner's word of 2026-12-28 that
  the laptop session's work goes on: six steps, each by the owner's yes with its downloads named first. The
  first reads only: the lab's values of both charts, kept beside its site.env outside Git, rendered and
  dry-run against the cluster; the fit in the node with the RAN as it is; and the topics, the policies and the
  namespaces' guards the parts need. Then the images from the stack's head; the AI/ML domain's process (its
  store in the process, evaluation on, the stand-in feature service, no model serving) and the agent host with
  no agent; the registry of descriptors (zot proposed, for the OCI referrers interface u6g publish needs),
  Valkey, SPIRE with its CSI driver, the node's tier label, the logic's seccomp profile and the device
  service's image with the link state; the fabric endpoint and the reference agent through admission; then
  PostgreSQL, a Collector and the pipelines. Found on the way, for this side before the fifth step: the fabric
  endpoint has no chart; the runtime's image publishes an Actuator's outcomes on its outcome bindings alone
  and a Monitoring System's observations on its own bindings alone, its entry point naming the domain's
  streams open; the stream layer's access lists are Strimzi's KafkaUser, which the lab's Kafka has no
  counterpart for, as it runs without Strimzi or an authorizer; the reference agent's logic asks for 2.25 CPUs
  and 3.25 GiB, where the node has about 1.4 CPUs that no pod requests; and the lab's observation topic
  u6g.transport.observations predates the name evaluation reads, u6g.observations.<domain>. The access lists
  and the reference agent's size go to the owner (questions, 2026-12-28) (source: finding)
- 2026-12-28 The lab server's name, the lab's accounts, the server's paths, the company's package proxy and an
  IT ticket's number, written into earlier entries of this file, are placeholders now, as AGENTS.md asks of
  server names, accounts and paths; each entry's decision stands. Their earlier wording stays in the
  repository's history, two commit messages among it, whose rewrite is the owner's question (2026-12-28)
  (source: finding)
- 2026-12-28 The AgentInstance's status follows its generation's copy (Annex A.4 names the phases and the
  authority state of the status and leaves their changes open): at each change of the AuthorityCopy the
  operator sees, the AgentInstance takes the copy's state as its authorityState, unless it is Terminated or
  Failed; the phase of a generation in service whose gate has passed turns Running while the copy holds
  authority above admittedNotActive and Suspended while the copy is suspended, and every other phase stays as
  the realization, the gate and the termination set it, so that a copy raised before the gate has passed
  changes the authority state alone. The status is written at the resource version read, the Cluster port's
  status taking the version (a merge patch that names it, 409 where the object changed), and read again where
  it changed meanwhile, so that the switch's and the termination's Terminating stays and no record raises the
  copy of a generation Terminating ([FW] 3.4.7). This settles the finding of 2026-12-27 that the phase stayed
  Gating after the gate (source: implementation) [carries out: Annex A.4]
- 2026-12-28 The owner's answers of 2026-12-28 at 17:29 to the questions of the same day, by voice in this
  session: the platform may use as much CPU as it needs on the lab, beside the RAN, which keeps running, so
  the reference agent runs there at its published size and the node gets the room for it, the smaller version
  waiting; the stream layer's access lists stay as the design has them, so the lab's stream layer gets access
  control, Strimzi's operator running a Kafka whose TLS listener takes the runtimes' SVIDs and whose simple
  authorization holds the KafkaUsers the agent host writes (Section 22), the site setting for a stream layer
  without access control dropped; and the server's name may stay in the repository's history, a password going
  wherever it stands, with the name beside it, where a scan of every commit of every branch found none. Sent
  to the laptop session as to-laptop/0025, with the node's new size, the clients' CA and where the stream
  layer runs for its view (source: owner)

## Provisional contracts
- schemas/common/defs.schema.json, schemas/descriptor/descriptor.schema.json and
  schemas/envelope/{observation,insight,intent,execution}.schema.json stand in for [IMPL] Annex A until work
  item D.3; their source is the guide: Sections 4.3, 5.4, 6.6, 7.11 and 8.8, and Annex B
- schemas/runtime/runtime-config.schema.json stands for guide Annex F.11 until [IMPL] or a design note
  settles it; its monitoring, analytics, decision and actuation settings are change requests to the
  specification's Annex B
- proto/u6g/common/v1/common.proto and proto/u6g/logic/v1/logic.proto (guide Annex F.1) and
  proto/u6g/fabric/v1/fabric.proto (Annex F.4), until [IMPL] or a design note settles them
- proto/u6g/authority/v1/authority.proto (guide Annex F.3), until [IMPL] or a design note settles it
- proto/u6g/binding/v1/binding.proto, the FlowService of the specification's Annex A with VerifyRead, until
  [IMPL] or a design note settles it
- proto/u6g/impl/v1/semantic.proto is generated from the provisional envelope schemas and follows them
- The development kit's agent file (u6g-agent.yaml) and replay format (cli/u6g_cli/harness/agent.py and
  replay.py), until the specification's Section 24.9 settles them; the reference replay's records of the
  sources sdn-telemetry and radio-counters follow the provisional source kinds
- The records of the source kind transport/source/sdn-monitoring@1.0.0, {"samples": [...]} with each sample's
  link, KPI, sample type, device, endpoint, interface, end, time and value (docs/design/monitoring-source.md),
  until the specification settles a source kind's record
- schemas/catalog/*.schema.json, the ten kinds of catalog entry, stand in for [IMPL] Annex B until work item
  D.3; their source is [FW] Section 3.6 and guide Section 11.4
- The functional specification's template, the workbook u6g descriptor init --template writes
  (cli/u6g_cli/descriptor/workbook.py), until the specification settles the template of [FW] 3.4
- The schemas of the agent host's custom resources in crds/ (services/agenthost/u6g_agenthost/crds.py), drawn
  from Annex A.4's lists of fields, until the specification gives their schemas
- The form of the grant (services/agenthost/u6g_agenthost/grant.py), its demotion thresholds among its claims,
  and of the resolved configuration's record (services/agenthost/u6g_agenthost/record.py), until the
  specification gives them
- The interfaces of the systems the agent host acts on (services/agenthost/u6g_agenthost/ports.py), until the
  site's sides of them are built; the steps of AgentInstantiationStatus and the confirmation of AgentTermination
  take their forms from schemas/bus
- schemas/bus/*.schema.json: the base message of [IDMO-RI], the envelope of Annex A.3, and the payloads of
  ActivationGateResult, AgentInstantiationRequest, AgentInstantiationStatus, AgentTermination, AuthorityRecord
  and AuthorityStateChange, with their subjects unity6g.bus.<type> at 1.0.0, until the bus's schema registry
  publishes them
- FlowService.GateCheck (proto/u6g/binding/v1/binding.proto) and its request and answer, until the
  specification gives the gate runner's call its form
- The form of the authority record (services/agenthost/u6g_agenthost/copies.py), until the specification gives
  it
- schemas/agenthost/agenthost-config.schema.json and schemas/agenthost/placement.schema.json: the agent host's
  configuration, and the placement a feasibility answer fixed, as a file for development, until the
  specification gives the agent host's configuration
- schemas/bus/agent-feasibility-request.schema.json and agent-feasibility-response.schema.json: the payloads of
  AgentFeasibilityRequest and AgentFeasibilityResponse, with their subjects unity6g.bus.<type> at 1.0.0, until the
  bus's schema registry publishes them; the response's pods, bindings, latency terms, class assignment and fixed
  placement take their form from [FW] 3.8 until the specification gives it
- The values of the agent host's chart (deploy/charts/u6g-agenthost/values.schema.json, from
  services/agenthost/u6g_agenthost/chart.py), until the specification gives the chart's values
- schemas/registry/registry-entry.schema.json, authority-transition.schema.json and
  authority-record-claims.schema.json: the registry's entry, the transitions of its history and the authority
  record's claims (u6g_registry), until the specification gives their forms; the entry holds the classification
  admission found
- schemas/admission/instantiation-request.schema.json, grant-claims.schema.json and
  instantiation-record.schema.json: the request admission takes, the grant's claims and the record of a request
  (u6g_admission), until the specification gives their forms
- schemas/aiml/aiml-config.schema.json: the configuration of the AI/ML domain's process (u6g_aiml), until the
  specification gives it
