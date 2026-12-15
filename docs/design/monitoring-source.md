# The source of TeraFlowSDN's monitoring component (item 1.4)

The radio KPIs of the lab reach the Monitoring System through TeraFlowSDN's monitoring component (decision of
2026-11-30): the fork's Ceragon driver feeds the device service, which samples each monitored KPI, and the
monitoring component writes every sample to QuestDB. The source adapter subscribes through the monitoring
component and reads QuestDB. The catalog holds its source kind, `transport/source/sdn-monitoring@1.0.0`.

| Piece | Where |
| --- | --- |
| the adapter, `MonitoringComponent` | `adapters/sources/u6g_adapters_sources/tfs/component.py` |
| the part of the monitoring component's protocol it uses, and its generated code | `adapters/sources/u6g_adapters_sources/tfs/monitoring.proto`, `gen.py` |
| the source kind | `catalog/transport/source/sdn-monitoring/1.0.0.yaml` |
| the stand-ins, for the tests | `tests/tfs_monitoring_standin.py` (the monitoring component, the device service, QuestDB), `tests/tfs_standin.py` (the northbound interface) |
| the tests | `tests/test_tfs_source.py` |
| the lab check and its Job | `deploy/lab/monitoring` |

## What TeraFlowSDN does

What the adapter is built on, read in the fork at f4748dd:

- `SetKpi` answers the KPI the management database holds for the same device, sample type, endpoint, service,
  slice, connection and link, the description aside (`ManagementDBTools.insert_KPI`); where it holds none, it
  stores the descriptor and answers its identity, the next integer, each given once (SQLite's `AUTOINCREMENT`).
  `DeleteKpi` removes the descriptor alone. `GetKpiDescriptorList` lists them.
- `MonitorKpi` of a KPI not monitored before asks the device service to sample the descriptor's device, endpoint
  and sample type at the interval given, for the window given, and marks the KPI monitored; for a KPI monitored
  before it does nothing, and nothing clears the mark. The monitoring component has no call that ends a KPI's
  sampling.
- The device service sends the samples of each device, endpoint and sample type to the KPI monitored last
  (`MonitoringLoops`). The Ceragon driver holds one subscription for each, replaced by the latest, at its interval
  until its window ends (`CeragonDriver.SubscribeState`). The emulated driver adds a sampling job for each key,
  window and interval, refuses a job it holds already (APScheduler's `ConflictingIdError`, answered `INTERNAL`),
  and sets an end to a job whose window is 0 alone: its jobs sample until the device goes, whatever the window
  (`EmulatedDriver.SubscribeState`). The window travels as a 32-bit float.
- The device service keeps its subscriptions and the resource keys of its devices in memory. `AddDevice` of a new
  device fills the keys; after a restart of the device service, `MonitorDeviceKpi` refuses every key of a device
  added before, until the device is removed and added again.
- Each sample goes to QuestDB's table `tfs_monitoring_kpis` under the KPI's identity and its descriptor's device,
  endpoint and sample type (the sample type's name without `KPISAMPLETYPE_`), with the time the driver read it. A
  sample of a KPI whose descriptor is gone is written without them.
- The northbound interface renders an endpoint's KPI sample types by name, and the device service knows them under
  the endpoints' identities in the context.

## The adapter

| Call | What it does |
| --- | --- |
| `open` | reads each link of the scope view's `mw-link` objects and its two ends on the northbound interface (`GET /tfs-api/link/<link>`, `GET /tfs-api/device/<device>`); draws the session's window; for each end and each sample type its endpoint declares and the adapter reads, sets a new KPI and monitors it at the source's interval for the session's window; deletes the KPIs of its label it replaces |
| `records` | polls QuestDB each poll period for the samples of the session's ends and sample types since the last one read, less an overlap; one record a poll, `{"samples": [...]}`; after each poll that succeeds, sets anew the KPIs that need it |
| `liveness` | alive while QuestDB answers and a sample arrived within three periods, or the session is younger; with the time of the latest sample |
| `close` | leaves the KPIs, which sample until their window ends; on the emulated driver, until the device goes |

A sample of the record holds `object` (the link), `kpi`, `sampleType`, `device`, `endpoint`, `interface` (the
endpoint's name), `end` (the end's place among the link's ends, 0 for the first the controller names), `at`
(RFC 3339 in UTC, to the millisecond) and `value` (QuestDB's double, `null` where the driver read none). A link
has two ends, so each sample type of a link comes twice in each period, once from each end; the Monitoring
System's logic decides how the ends make its metrics, the first end being the near end of a metric defined at
it.

**A KPI of its own.** Each new KPI of the adapter carries a link identity of its own, a fresh UUID, in its
descriptor: `SetKpi` compares it, so the KPI is new, and nothing else of TeraFlowSDN reads it. Without it, a second
session, another agent on the same end, or a KPI set anew would get the KPI monitored already, and `MonitorKpi`
would leave its interval and window as the first set them.

**A window of its own.** Each session's window is the adapter's plus a share of up to one percent, drawn at random
when it opens and kept for its KPIs set anew. The emulated driver names its jobs by key, window and interval, so a
new session on the same ends and interval, of this process or of a later one, is a new job; a window drawn at each
renewal would add a job without end at each one. On the emulated driver each session thus adds one sampling job
for each end and type until the device goes, and the samples come once a period from each job; a renewal, its job
named alike, is refused and its KPI deleted, while the earlier job samples on. The Ceragon driver replaces its
subscription of the key, so a renewal there keeps one subscription, at the latest KPI's interval and window.

**Read by end and sample type.** The adapter reads QuestDB by device, endpoint and sample type, whichever KPI
received the samples: the device service sends the samples of each of them to one KPI at a time, the KPI monitored
last, so a second session of the label, another agent, or a KPI set anew changes which KPI receives them. On real
radios and for agents of the same interval the samples stay the same; another interval on the same end changes
them for every session, the Ceragon driver sampling at the latest subscription's. The query names only identities
the adapter checked: the devices' and endpoints' UUIDs and the sample types it knows.

**Each sample once.** Samples of different KPIs reach QuestDB on their own connections, so a sample can appear
after a later one. Each poll reads from the latest time read less the overlap (30 s by default), and drops a
sample read before by its end, type and time; the samples read are remembered until the next poll's lower bound
passes them. A sample that appears later than the overlap allows is missed. The first polls of a session read
from the moment the session opened.

**A KPI set anew.** A KPI is set anew (a new KPI, monitored for the session's window, and the one it replaces
deleted) once nine tenths of the window have passed, so its samples go on without a gap, and after three periods
without a sample of its end and type, which recovers from another KPI's window ending. While an end stays silent,
the wait before the next attempt doubles, up to five minutes, and returns to three periods with its next sample. A
failure to set it anew leaves the KPI and its detail on the session's liveness. A KPI the monitoring component
refuses to monitor is deleted at once; one whose `MonitorKpi` times out is left, since the device service may yet
take it and the samples of a deleted KPI lose their device and type, and the next KPI set of its key deletes it.
After a restart of the device service each attempt is refused until the devices are added again: the source stays
silent, its liveness lost with the refusal, and resumes at the first attempt after the devices return.

**What is deleted.** A KPI of the adapter's label for an end and type it holds, set before the one it holds: the
device service samples the KPI monitored last for an end and type, so none of them receives a sample. A later KPI,
another session's of the same label, stays, and so do the KPIs of other labels and those of ends the session does
not hold, whose samples may still be flowing.

**Settings.** The adapter is given the northbound interface's URL, the monitoring component's gRPC address,
QuestDB's REST URL and a label naming its KPIs, with the sample types it reads (every type of `SAMPLE_TYPES` where
none are named), the window (one hour), the poll period (one second), the overlap (30 s), the timeout of each
request (10 s) and the table. They are the site's settings of the source (`nbi`, `monitoring`, `questdb`,
`label`, `sample_types`, `window_s`, `poll_s`, `overlap_s`, `timeout_s`, `table`: `MonitoringComponent.SETTINGS`),
which the agent host writes into the Monitoring System's runtime configuration from its site configuration and
the runtime gives the adapter (`u6g.runtime.adapters`; decision of 2026-12-13). The generation's credentials travel to the northbound interface as HTTP basic
authentication or a bearer token; the lab's interface and QuestDB ask for none.

**What it refuses.** A failure to open raises `BindingFault` `MS-SOURCE-SILENT` with what failed: a link or a
device the northbound interface does not answer, an identity that is not a UUID, no end declaring a sample type the
adapter reads, the monitoring component or the device service refusing a KPI, a source whose pattern is not
`periodicStream` or that declares no interval, a window no longer than three periods, a poll that would read more
than half of its limit of 10 000 samples, and credentials of another form. A poll that fails (QuestDB unreachable,
an answer of another status or shape, a time that does not parse) leaves the records waiting and the liveness lost
until a poll succeeds.

## The source kind and the catalog's metrics

`transport/source/sdn-monitoring@1.0.0` is the source kind of the monitoring component, beside
`transport/source/sdn-telemetry@1.0.0`, whose protocol is TeraFlowSDN's KPI framework (KPI manager and telemetry),
which the lab does not run. The decision of 2026-11-30 moves the catalog's radio metrics to the monitoring
component's source kind: the next version of each metric whose TeraFlowSDN realization is a KPI sample type the
adapter reads, eighteen of them, names it among its sources beside `sdn-telemetry`, a minor increment
(`rsl@1.3.0`, `capacity@1.2.0`, the others `1.1.0`), with a provenance of the monitoring component; a test holds
the catalog and the adapter's sample types to each other. The contract `transport/contract/link-observation@2.2.0`
carried those versions; 3.0.0, the reference descriptor's since 1.4.2, carries the received level, the MSE and the
capacity of these versions beside the device state's modulation and link state
(`docs/design/device-state-source.md`). The reference descriptor declares the source kind for its stream of KPIs;
the descriptor toolchain's rule TMA-02 checks each metric against the declared sources. Its runtime configuration
keeps the source's name, `sdn-telemetry`, which the agent's logic and the replay read, with the kind
`sdn-monitoring@1.0.0`.

## The tests

- open: a KPI for each end and sample type the end declares and the adapter reads, monitored at the source's
  interval for the window, the sample types declared by name or by number, every type where none is named; two
  links on the same ends share their KPIs; the KPIs of the label it replaces are deleted and the others stay.
- Each of the twelve failures to open raises `MS-SOURCE-SILENT` with what failed; the credentials reach the
  northbound interface.
- records: each sample once with its end, type and time; a sample written late within the overlap is read and one
  beyond it is missed; one written before the session opened is left; a record a poll; the liveness follows QuestDB
  and the samples; each answer of QuestDB of another shape fails the poll; the query names only the identities it
  checked.
- A KPI is set anew before its window ends; a silent end is set anew with a wait that doubles until it speaks;
  after a restart of the device service the source waits for its devices, each refused KPI deleted; a failure to
  set a KPI anew doubles the wait and leaves its detail.
- Each session draws a window of its own; a KPI the component refuses to monitor is deleted, one whose monitoring
  times out is left until a later KPI retires it; on the emulated driver each session is a sampling job of its
  own, a window drawn alike is refused and its KPI deleted, and a renewal is refused while the samples go on.
- `test_fw_4_3_3_each_sample_reaches_the_monitoring_system_once`: over generated samples of four ends and types,
  each written up to the overlap after its time, and polls at generated times, every sample is read, once. The
  Monitoring System counts loss against what arrives ([FW] 4.3.3), so a sample read twice hides a loss and one
  missed makes one.
- The catalog's source kind names the adapter; the generated code follows `monitoring.proto`; the Monitoring
  System's runtime of item 1.4 acquires from the adapter on three links and publishes their windows.
- The lab check, over TCP against the stand-ins on the emulated driver: it passes and leaves nothing; it needs the
  context and topology `admin`; it leaves objects it finds before its setup; a radio that stays keeps the KPIs and
  fails the teardown; SIGTERM ends the checks and the teardown runs; SIGINT during the teardown is noted and the
  teardown goes on; a POST of the setup that a signal leaves without an answer is reported with how late a radio
  can still come. The Job's grace period, 420 s, holds a teardown of about 400 s at the longest.

The stand-ins follow the fork: `SetKpi`'s identity of a KPI, a device service that forgets its devices' keys at
its restart, the Ceragon driver's subscriptions and the emulated driver's jobs, and a northbound interface that
stores devices and links in the context and topology `admin` alone, takes `AddDevice` of a device that exists as an
update, and refuses the removal of a device a link holds.

## What is left for later items

The reference agent's run on the lab, with VerifyRead.
