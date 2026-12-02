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

- `SetKpi` stores a KPI descriptor (description, sample type, device, endpoint) and answers its identity, the next
  integer of the management database. `DeleteKpi` removes the descriptor alone. `GetKpiDescriptorList` lists them.
- `MonitorKpi` of a KPI not monitored before asks the device service to sample the descriptor's device, endpoint
  and sample type at the interval given, for the window given, and marks the KPI monitored; for a KPI monitored
  before it does nothing. The monitoring component has no call that ends a KPI's sampling.
- The device service holds one subscription for each device, endpoint and sample type: the KPI monitored last
  receives the samples, at its interval, until its window ends (`MonitoringLoops`, the Ceragon driver's
  `SubscribeState`). Its subscriptions live in its memory.
- Each sample goes to QuestDB's table `tfs_monitoring_kpis` under the KPI's identity and its descriptor's device,
  endpoint and sample type (the sample type's name without `KPISAMPLETYPE_`), with the time the driver read it. A
  sample of a KPI whose descriptor is gone is written without them.
- The northbound interface renders an endpoint's KPI sample types by name, and the device service knows them under
  the endpoints' identities in the context.

## The adapter

| Call | What it does |
| --- | --- |
| `open` | reads each link of the scope view's `mw-link` objects and its two ends on the northbound interface (`GET /tfs-api/link/<link>`, `GET /tfs-api/device/<device>`); for each end and each sample type its endpoint declares and the adapter reads, sets a new KPI and monitors it at the source's interval for the adapter's window; deletes the KPIs of its label it replaces |
| `records` | polls QuestDB each poll period for the samples of the session's ends and sample types since the last one read, less an overlap; one record a poll, `{"samples": [...]}`; after each poll that succeeds, sets anew the KPIs that need it |
| `liveness` | alive while QuestDB answers and a sample arrived within three periods, or the session is younger; with the time of the latest sample |
| `close` | leaves the KPIs, which sample until their window ends |

A sample of the record holds `object` (the link), `kpi`, `sampleType`, `device`, `endpoint`, `interface` (the
endpoint's name), `end` (the end's place among the link's ends, 0 for the first the controller names), `at`
(RFC 3339 in UTC, to the millisecond) and `value` (QuestDB's double, `null` where the driver read none). A link
has two ends, so each sample type of a link comes twice in each period, once from each end; the Monitoring
System's logic decides how the ends make its metrics, the first end being the near end of a metric defined at
it.

**Read by end and sample type.** The adapter reads QuestDB by device, endpoint and sample type, whichever KPI
received the samples: the device service samples each of them for one KPI at a time, the KPI monitored last, so a
second session of the label, another agent, or a KPI set anew changes which KPI receives them, and the samples
stay the same. The query names only identities the adapter checked: the devices' and endpoints' UUIDs and the sample
types it knows.

**Each sample once.** Samples of different KPIs reach QuestDB on their own connections, so a sample can appear
after a later one. Each poll reads from the latest time read less the overlap (30 s by default), and drops a
sample read before by its end, type and time; the samples read are remembered until the next poll's lower bound
passes them. A sample that appears later than the overlap allows is missed. The first polls of a session read
from the moment the session opened.

**A KPI set anew.** A KPI is set anew (a new KPI, monitored, and the one it replaces deleted) once nine tenths of
the window have passed, so its samples go on without a gap, and after three periods without a sample of its end
and type, which recovers from the device service's restart and from another KPI's window ending. While an end
stays silent, the wait before the next attempt doubles, up to five minutes, and returns to three periods with its
next sample. A failure to set it anew leaves the KPI and its detail on the session's liveness.

**What is deleted.** A KPI of the adapter's label for an end and type it holds, set before the one it holds: the
device service samples the KPI monitored last for an end and type, so none of them receives a sample. A later KPI,
another session's of the same label, stays, and so do the KPIs of other labels and those of ends the session does
not hold, whose samples may still be flowing.

**Settings.** The adapter is given the northbound interface's URL, the monitoring component's gRPC address,
QuestDB's REST URL and a label naming its KPIs, with the sample types it reads (every type of `SAMPLE_TYPES` where
none are named), the window (one hour), the poll period (one second), the overlap (30 s), the timeout of each
request (10 s) and the table. The generation's credentials travel to the northbound interface as HTTP basic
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
component's source kind: their next versions name it among their sources, with the contract
`transport/contract/link-observation` and the examples that name them, when the descriptor toolchain (item 0.5)
checks a declared source against its metrics. Until then the example's source `sdn-telemetry` keeps its kind and
names this adapter, and the reference replay's records keep their provisional form.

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
- A KPI is set anew before its window ends; a silent end is set anew with a wait that doubles until it speaks; the
  device service's restart is recovered from; a failure to set a KPI anew doubles the wait and leaves its detail.
- `test_fw_4_3_3_each_sample_reaches_the_monitoring_system_once`: over generated samples of four ends and types,
  each written up to the overlap after its time, and polls at generated times, every sample is read, once. The
  Monitoring System counts loss against what arrives ([FW] 4.3.3), so a sample read twice hides a loss and one
  missed makes one.
- The catalog's source kind names the adapter; the generated code follows `monitoring.proto`; the Monitoring
  System's runtime of item 1.4 acquires from the adapter on three links and publishes their windows; the lab check
  passes against the stand-ins over TCP.

## What is left for later items

The reference agent's logic for the monitoring component's samples, and its run on the lab; the catalog's metrics
naming this source kind (item 0.5).
