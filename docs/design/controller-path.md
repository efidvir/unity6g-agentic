# The controller path (item 0.7)

The path from the Actuator to the lab's TeraFlowSDN: the southbound adapter of the binding
`transport/binding/tfs-nbi@2.0.0` and the fault proxy `u6g-faultproxy` in front of TeraFlowSDN's northbound
interface. The specification's item 0.7 is done when the transport adapter reads and configures the lab's
TeraFlowSDN and each of the five failure behaviours is reproducible through the proxy; the code and its tests
against a stand-in of the interface are here, and the check on the lab is `deploy/lab/controller`.

| Piece | Where |
| --- | --- |
| the adapter, `TfsAdapter` | `adapters/southbound/u6g_adapters_southbound/tfs.py` |
| the fault proxy | `services/faultproxy/u6g_faultproxy`, its image `services/faultproxy/Dockerfile` |
| the stand-in of the northbound interface, for the tests | `tests/tfs_standin.py` |
| the tests | `tests/test_controller_path.py` |
| the lab check and the manifests | `deploy/lab/controller` |

## The adapter

The northbound interface of the fork is upstream TeraFlowSDN v7.0.0's. The adapter uses its tfs-api, which asks
for no credentials; the generation's credentials, where the runtime gives any, travel as HTTP basic
authentication (a username and a password) or as a bearer token. The endpoint, the timeout of each request and
the version's path are the site's settings of the binding (`TfsAdapter.SETTINGS`), which the agent host writes
into the Actuator's runtime configuration from its site configuration and the runtime gives the adapter with the
generation's credentials (`u6g.runtime.adapters`; decision of 2026-12-13).

| Call | Requests |
| --- | --- |
| `version()` | `GET /u6g/version`, the proxy's own path: TeraFlowSDN's interface reports no version |
| `probe()` | `GET /tfs-api/context_ids`; the rollback route is the binding's, `readOnly` |
| `query(targets)` | `GET /tfs-api/link/<link>`, then `GET /tfs-api/device/<device>` for each end |
| `submit(commands, key)` | `PUT /tfs-api/device/<device>` for each end of each command's link, in order |

**The command.** A command of `device.config.set` names a radio link (object class `mw-link`, named as the
controller names the link) and carries rules of the device service in the controller's own form, with `<if>`
for the interface:

```json
{"config_rules": [{"action": "CONFIGACTION_SET",
                   "custom": {"resource_key": "/interface[name=<if>]/acm",
                              "resource_value": {"min_modulation": "qam-64", "max_modulation": "qam-64",
                                                 "adaptive_enabled": false}}}]}
```

The adapter resolves the link's two endpoints to their devices and interface names, and sets the rules on each
device with `<if>` replaced by its interface. `PUT /tfs-api/device` hands the body to `ConfigureDevice` as it
is, so each `resource_value` travels as JSON text; a whole number travels as an integer, since the command's body
reaches the adapter through a protobuf `Struct`. Every field of a rule is required: a command without its
`action`, with another action than `CONFIGACTION_SET`, with a value that is no JSON object or with fields beside
`config_rules` is refused before anything is sent. The binding's other operations, `service.update` and
`slice.update`, have no realization in the catalog yet and are refused the same way.

**What an answer means.** Each `PUT` either applied (2xx), was refused (4xx), was not sent (no connection), has
an unknown outcome (504 or no answer within the adapter's timeout), or failed in an unknown way (any other answer
or a broken exchange).

| What the ends met | The adapter answers |
| --- | --- |
| every end applied | `acknowledged`, the devices as the controller's reference |
| the first end refused or not sent | `rejected`: nothing was applied |
| a later end refused or not sent | the ends applied before it are set again with the rules they held before; `rejected` once every restore is applied, otherwise `BindingFault ACT-REJECTED`, the ends may disagree |
| an end's outcome unknown | `timeout` (504, no answer) or `BindingFault ACT-TIMEOUT` (another failure); the adapter stops there, so that the reading after it finds the link as the controller left it |
| reading the link or its devices fails before anything is sent | `rejected` |

A read fails with `ACT-TIMEOUT` for no answer, a broken exchange, 502, 503 or 504, and with `ACT-REJECTED` for
any other answer. The engine reads back after `timeout` and after a `BindingFault` (Section 12.3), and retries or
closes after `rejected`.

**The state.** The binding's `stateReflectsDevice` is false: the controller's state is its context, which the
device service writes after the driver has applied a rule. A query answers, for the link, each control parameter
on which both ends agree, under the last part of the parameter's catalog identity, read as the Ceragon driver
reads its rules (its aliases included):

| Attribute | Rule | Fields |
| --- | --- | --- |
| `modulation-min` | `/interface[name=<if>]/acm` | `min_modulation` |
| `modulation-max` | `/interface[name=<if>]/acm` | `max_modulation` |
| `modulation-profile` | `/interface[name=<if>]/acm` | `min_modulation` where `adaptive_enabled` is false: the device runs the minimum the driver writes |
| `tx-power` | `/interface[name=<if>]/radio` | `tx_power_dbm` |

A test checks the table against the catalog's entries of the four parameters. Ends that disagree leave the
parameter unknown, so that a precondition on it is not known to hold and a rollback to it holds the target.

**Idempotency.** TeraFlowSDN keeps no idempotency key: a submission repeated after a restart sets the same rules
again, which the binding's action types declare idempotent. The key travels in the header `Idempotency-Key`,
where the proxy logs it, so that the correlation of a submission with its transaction stays visible.

## The fault proxy

`u6g-faultproxy` forwards every request to the northbound interface and returns its answer, except where the
request meets an armed fault. One process serves the proxy's port (8080), where the adapters connect, and the
administration port (8081), where faults are armed and the log is read; the faults and the log live in the
process.

| Behaviour | Fields | What the proxy does |
| --- | --- | --- |
| `reject` | `methods`, `path`, `count`, `status` (4xx), `message` | answers the status at once; the controller sees nothing |
| `timeout` | `methods`, `path`, `count`, `delaySeconds`, `forward` | answers 504 once the delay has passed since the request arrived; with `forward`, the controller receives the request first |
| `silence` | `methods`, `path`, `count`, `holdSeconds`, `forward` | holds the request without an answer until the client leaves, or answers 504 after the hold |
| `versionChange` | `count`, `version` | its version path reports the version |
| `ackWithoutEffect` | `methods`, `path`, `count` | answers 200 with the identifier the tfs-api answers (`{"device_uuid": ...}` for a device), the controller seeing nothing; for `POST`, `PUT`, `PATCH` and `DELETE` |

Every field is required; `count` is a number of requests, or null for every request until the fault is cleared,
and `path` a glob over the request's path. A request meets the first armed fault that matches it and has
requests left. The administration port answers `GET`, `POST` and `DELETE /faults`, `DELETE /faults/<id>`,
`GET` and `DELETE /log` and `GET /healthz`; the log holds the latest thousand requests, each with the fault it
met, whether it was forwarded, the controller's status, the status answered (none for a request held to its
end) and its idempotency key.

**The version.** `GET /u6g/version` answers the controller, the interface, the binding and its accepted versions,
the version, and the build: the revision, image and source of the NBI's image, the tag, the deploy files'
revision and the deployment's time, read again for each answer from the ConfigMap `tfs-build-info` of
`u6g-lab`. The version is the release the build carries (7.0.0, a setting), which the proxy checks against the
versions of the catalog's binding entry when it starts and refuses to start outside them; an armed
`versionChange` reports its own. A record that cannot be read answers 503.

**Forwarding.** A forwarded request keeps its method, path, query, headers and body, the hop-by-hop headers
left out; a controller that cannot be reached is answered 502, one that does not answer within
`upstreamTimeoutSeconds` 504. The proxy's client of the controller waits that long at each stage of a request,
connecting, sending and reading, so a slow controller is awaited for the setting's time. Responses are relayed
whole: the event streams of the interface's RESTCONF subscriptions are outside what the adapters use.

**In the lab.** The image's name, `u6g.local/faultproxy`, is one that no registry serves, and the manifests take
it from the node's store alone. A NetworkPolicy admits the proxy's port to the pods of `u6g-lab` and the
administration port, which arms faults without authentication, to the controller check's pod and to pods labelled
`u6g.io/faultproxy-admin: "true"`. The readiness probe allows 5 s, as the lab's TeraFlowSDN probes do on its
loaded host.

## The tests

The stand-in answers the resources the adapter uses as the handlers of v7.0.0 answer them: identifiers resolved
as the context resolves them (a UUID, or a name as uuid5 in TeraFlowSDN's namespace), 500 for an unknown object
and for a body `Device(**json)` refuses, 400 where the body's device differs from the path's, and
`ConfigureDevice` merging each rule's fields into the context's rule of its key; the radios behind its driver
keep what was applied, apart from the context, for the readings of the Monitoring System. It stores devices and
links in the context and topology `admin` alone, answering 500 without them; `AddDevice` of a device that exists
is an update, answered 200; a device a link holds refuses its removal.

- The adapter reads both ends of a link and configures both on their interfaces, the reference agent's Translate
  included; a command it cannot carry is refused with nothing sent; a refusal at the second end restores the
  first.
- Each behaviour of the proxy, with and without forwarding where it applies, and the administration port with a
  diagnostic for every wrong field.
- Each behaviour leads the transaction engine down its path of Section 12.1, through the adapter and the proxy:
  `versionChange` closes `ACT-BINDING-VERSION` with nothing sent; `reject` is retried, then closes
  `ACT-REJECTED`; `ackWithoutEffect` is unverified, read back and retried; after `timeout` (applied) and
  `silence` (not applied) the engine reads back first, verifying the one and submitting the other again.
- `test_fw_ch7_a_rejected_submission_leaves_every_end_as_it_was` ([FW] Chapter 7, the outcome of a transaction
  is what the controller did): over generated behaviours at each end, `rejected` leaves every end's rule as it
  was, in the context and on the radio, and `acknowledged` has set every end.
- The proxy awaits a controller slower than httpx's default of 5 s for its `upstreamTimeoutSeconds`, through
  `__main__.serve()` as its process runs.
- The lab check, run as in the lab over TCP through the proxy's process: it passes and leaves nothing; it needs
  the context and topology `admin`; it leaves objects it finds before its setup; a removal the controller refuses
  fails the teardown and the other removals are made; SIGTERM ends the checks and the teardown runs; SIGINT
  during the teardown is noted and the teardown goes on; a POST of the setup that a signal or a timeout leaves
  without an answer is reported with how late a radio can still come, also where the teardown cannot read the
  lists.
- The image's build backend is locked with its hashes, in versions the four packages' build requirements accept.

**The lab check's teardown.** The check sends its setup, its removals and its last look straight to the northbound
interface, each within 60 s, and the adapter's requests through the proxy. It removes its three objects by their
identities, uuid5 of their names, the link first, each removal on its own: TeraFlowSDN's `DeleteDevice` waits in
the queue of the identifier it is given and frees the queue of the device's UUID, and only `AddDevice` joins the
two, in memory, so after a restart of the device service a removal by name leaves the name's queue held and the
next removal by that name waits for good. The teardown is a check of its own: it passes when the interface's lists
hold none of the three. The check handles SIGTERM, which process 1 of a container ignores without a handler, so the
Job's deadline and `kubectl delete` end its checks and leave the teardown to run within the pod's grace period,
360 s for a teardown of about 330 s at the longest; from the teardown on it holds SIGTERM and SIGINT. A POST of the
setup counts as unanswered from its sending until its answer, since TeraFlowSDN goes on with a request whose
client gave up, and the teardown says so first.

## What the work found

- `ConfigureDevice` re-applies every rule it is given: it compares the first character of the stored value with
  the new one (`context_config_rules[key][0] == value` in `compute_rules_to_add_delete`), so the comparison
  always differs. The adapter counts on the action types' idempotency for a repeated submission; the defect is a
  recommendation for the fork.
- `PUT /tfs-api/device` hands its body to `Device(**json)` unformatted, so a rule's value must be JSON text there
  (`POST /tfs-api/devices` formats it, `PUT` does not).
- The interface answers every gRPC error with 500: an unknown object and a failure of the device service look
  alike. A read that fails is `ACT-REJECTED`; a `PUT` answered 500 leaves the outcome unknown.
- A link's two ends are two calls of `ConfigureDevice`, with no transaction across devices; the adapter restores
  the first end when the second refuses, and reports where it cannot.
- The reference agent's Translate wrote rules of its own form (`/interface[<link>]/modulation`); it now writes the
  rules the catalog names, and its twin reads them.

## What is left for later items

The verification of the lab's executions through the Monitoring System, with the source adapter of TeraFlowSDN's
monitoring component (the radio KPIs 801 to 814); `service.update` and `slice.update`, with their realization in
the catalog; the adapter's credentials from OpenBao.
