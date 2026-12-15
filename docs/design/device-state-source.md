# The source of TeraFlowSDN's device state (item 1.4)

The link state reaches the Monitoring System from TeraFlowSDN's device state (decision of 2026-12-13): the device
service's `GetInitialConfig` asks the device's driver, which reads the device at the call, and the fork's Ceragon
driver gives each radio carrier's oper-status in its RFC 8561 view. The source adapter polls it. The catalog
holds its source kind, `transport/source/sdn-device-state@2.0.0`.

| Piece | Where |
| --- | --- |
| the adapter, `DeviceStateSource` | `adapters/sources/u6g_adapters_sources/tfs/devices.py` |
| the part of the device service's protocol it uses, and its generated code | `adapters/sources/u6g_adapters_sources/tfs/device.proto`, `gen.py` |
| the source kind | `catalog/transport/source/sdn-device-state/2.0.0.yaml` |
| the metrics its records carry | `catalog/transport/metric/link-state/1.1.0.yaml`, `catalog/transport/metric/modulation/1.1.0.yaml` |
| the stand-ins, for the tests | `tests/tfs_device_standin.py` (the device service), `tests/tfs_standin.py` (the northbound interface) |
| the tests | `tests/test_tfs_device_state.py` |

## What TeraFlowSDN does

What the adapter is built on, read in the fork at dac7446:

- The northbound interface serves a device's configuration rules from the context (`GET /tfs-api/device/<device>`).
  The device service writes them at `AddDevice`, from the driver's `GetInitialConfig`, and later only where a
  configuration changes them, so the RFC 8561 view and the sectors' state the context holds are those of the
  device's addition.
- The device service's `GetInitialConfig` asks the device's driver, made anew where the device service holds none
  for the device, and answers the rules the driver composes then, each a JSON object with its keys sorted and the
  action `SET`; it writes nothing to the context. It serves one call of a device at a time and calls of different
  devices together. A device the context does not hold answers `NOT_FOUND`, a driver that cannot read the device
  `INTERNAL`.
- The Ceragon driver reads the device at each call and composes `/device/hardware_info`, `/device/capabilities`,
  one rule a sector and the RFC 8561 view `/microwave-radio-link` (`compose_initial_config`). In the view each radio
  carrier is an interface named after its endpoint. Its oper-status (ietf-interfaces) is up while the driver holds
  an active link on the carrier's sector, as the device lists its links on MultiHaul TG and as a carrier reporting
  its received level or its capacity counts on CeraOS, and down otherwise; on EtherHaul, whose links the driver does
  not read, it is the radio's own oper-status, and unknown where the radio reports none. Its radio performance
  holds `selected-cm`, the coding and modulation in use as an identity of ietf-microwave-types with its module's
  prefix, where the radio reports one (`compose_rfc8561_view`).
- The oper-status is the fork's change (23bca9f and dac7446, on the fork's pull request 3); the lab's device
  service runs it once its image is rebuilt there, with the owner's go-ahead.

## The adapter

| Call | What it does |
| --- | --- |
| `open` | reads each link of the scope view's `mw-link` objects and its ends on the northbound interface (`GET /tfs-api/link/<link>`, `GET /tfs-api/device/<device>`): each end's device, its endpoint and the endpoint's name, the interface the view names |
| `records` | polls at the source's interval: `GetInitialConfig` of each device of the session's ends, once a device, all at once, and one record a poll, `{"states": [...]}`; a poll that reads no state has no record |
| `liveness` | alive while the last poll read a state, the detail naming each end it could not read; with the time of the last record |
| `close` | nothing to release: each poll's calls stand alone |

A state of the record holds `object` (the link), `end` (the end's place among the link's ends, 0 for the first the
controller names), `device`, `endpoint`, `interface` (the endpoint's name), `operStatus` (the carrier's
oper-status) and `selectedCm` (its selected-cm, with its module's prefix), each `null` where the view gives none,
and `at` (the poll's time, RFC 3339 in UTC, to the millisecond). The Monitoring System's logic makes the link
state from both ends, up while both carriers are up (`transport/metric/link-state@1.1.0`), and the modulation from
the near end's selected-cm (`transport/metric/modulation@1.1.0`).

**Each poll reads anew.** Every state of a record was read at its poll. An end whose device does not answer
(`NOT_FOUND`, `INTERNAL`, `UNAVAILABLE`, or no answer within the timeout), gives no view or a view that does not
hold together, and an end whose view names no carrier of its interface, has no state in that record. The Monitoring
System counts a poll's loss against what arrives ([FW] 4.3.3), so a state of an earlier poll would hide the loss.

**Alive while a state arrives.** A radio link that goes down may take the management path to its far end with it,
so the far end's device may not answer while the near end reports its carrier down. The source stays alive while a
poll reads any state, its ends without a state named in the liveness's detail, and is lost once a poll reads none,
until a poll reads one again.

**Every device at once.** The devices of a poll are read together, each call with the timeout (10 s by default).
Each call makes the driver read the device, so the source's interval sets how often the devices are read; the
reference descriptor polls every 5 s.

**Settings.** The northbound interface's URL and the device service's gRPC address, with the timeout of each
request: the site's settings of the source (`nbi`, `device`, `timeout_s`: `DeviceStateSource.SETTINGS`), which the
agent host writes into the Monitoring System's runtime configuration from its site configuration;
`deploy/site/tx-1.values.yaml` gives the example's, the device service at `deviceservice.tfs.svc:2020`. The
generation's credentials travel to the northbound interface as HTTP basic authentication or a bearer token; the
device service's gRPC takes none on the cluster's network.

**What it refuses.** A failure to open raises `BindingFault` `MS-SOURCE-SILENT` with what failed: a source of
another kind, a pattern other than `poll`, no interval, a link or a device the northbound interface does not
answer, an identity that is not a UUID, an end whose device names no such endpoint, no link with ends, and
credentials of another form.

## The source kind's versions

`transport/source/sdn-device-state@1.0.0` read the northbound interface's rules, which hold the view of the
device's addition; its adapter was not written, and its entry names the adapter of 2.0.0, which refuses a source of
1.0.0 at open. Version 2.0.0 reads the device service's `GetInitialConfig`. The metrics whose values its records
carry take a version that names it first among their sources: `link-state@1.1.0`, before `radio-counters@1.3.0` and
`sdn-telemetry@1.0.0`, and `modulation@1.1.0`.

The reference descriptor reads them from it since 1.4.2, through the contract `link-observation@3.0.0`: its
Monitoring System's logic takes each link's modulation from the near end's selected-cm, the identity named without
its module's prefix, and its state from both ends' oper-status, up while both are up and down while either is
down, a poll that shows neither giving no state of the link. The set-modulation-profile action type verifies a
change on that modulation, so the profile comes from the device state, and the monitoring component's modulation
order stays out of the contract. The reference replay records the device state in the adapter's form, a poll
every 5 s of both ends of each link of the scope view, which the twin rewrites with the modulation it holds and
the state the received level allows. The site `tx-1` offers this version alone.

## The tests

- open: the ends of the scope's links with their endpoints' names, from the northbound interface alone; two links on
  the same radio read it once a poll; each of seven failures to open raises `MS-SOURCE-SILENT` with what failed, a
  source of 1.0.0 among them, and so does an end whose device names no such endpoint; the credentials reach the
  northbound interface.
- polls: each end's oper-status and selected-cm with the poll's time; each poll reads the devices anew, all at once;
  each of seven ways an end cannot be read leaves it without a state and names it in the liveness's detail; a poll
  without a state has no record and loses the liveness until a poll reads one; a device service that does not
  answer in time, or is not there, fails the poll; the records come at the source's interval, a poll without a
  state skipped.
- `test_fw_4_3_3_each_poll_holds_each_end_it_read_once_and_no_other`: over generated polls of four ends, each end's
  device answering with a state or failing in one of four ways, each poll's record holds each end it read, once,
  with the poll's time and the state the device had then, and no other.
- The catalog's source kind names the adapter; the metrics the records carry name the kind first; a site's settings
  make the adapter, and the site's example gives them; the generated code follows `device.proto`
  (`tests/test_tfs_source.py`).

The stand-in of the device service follows the fork: `GetInitialConfig`'s rules and their encoding, the view's
carriers, and the codes of a device the context does not hold and of a driver that cannot read its device.

## What is left for later items

The reference agent's sources, contract and logic on these versions, with its replay; the fork's change on the
lab's device service; the source's lab check, once the laptop session's look at the device state (to-laptop/0019)
confirms what the lab's devices give.
