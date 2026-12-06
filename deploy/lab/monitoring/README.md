# The source of TeraFlowSDN's monitoring component in the lab

The check of the Monitoring System's source adapter `u6g_adapters_sources.tfs:MonitoringComponent` on the lab's
TeraFlowSDN: the KPIs of two emulated radios reach the adapter through the monitoring component and QuestDB. The
design is in `docs/design/monitoring-source.md`.

| File | What |
| --- | --- |
| `source_check.py` | the check: the adapter opened on a link of two emulated radios, its samples read, a second session, the teardown |
| `check-job.yaml` | the Job that runs it once from `u6g-lab` |

The check runs in the image of the fault proxy (`services/faultproxy/Dockerfile`, built as `deploy/lab/controller`
says), whose tag replaces `IMAGE_TAG`. The Job's name is fixed, so a Job of an earlier run is deleted first, once
its log is saved. The log is followed into a file from the moment the pod runs, since the pod and its log go at the
Job's deadline; the Job then holds the condition `Complete` or `Failed`:

```text
job=u6g-monitoring-check
sed "s/IMAGE_TAG/<tag>/" deploy/lab/monitoring/check-job.yaml | kubectl apply -f -
until kubectl -n u6g-lab get pod -l batch.kubernetes.io/job-name=$job \
    -o jsonpath='{.items[0].status.phase}' 2>/dev/null | grep -qE 'Running|Succeeded|Failed'; do sleep 1; done
kubectl -n u6g-lab logs -f job/$job | tee $job.log
kubectl -n u6g-lab get job $job -o jsonpath='{.status.conditions[?(@.status=="True")].type}'
```

The lab's `run-job.sh` makes the same steps and keeps the logs of TeraFlowSDN's components beside the check's.
`kubectl -n u6g-lab delete job u6g-monitoring-check` stops a running check: SIGTERM ends its checks, and it removes
its objects and KPIs within the pod's grace period.

The Job names the northbound interface, the monitoring component and QuestDB's REST port by the services of a
TeraFlowSDN deployed in `u6g-tfs` with its QuestDB in `u6g-qdb`. The monitoring component's environment names the
QuestDB it writes to and its table; they come from a Secret, beside a password, so they are read by their names
alone, and where they differ, the Job's arguments follow them:

```text
kubectl -n u6g-tfs exec deploy/monitoringservice -c server -- \
    printenv METRICSDB_HOSTNAME METRICSDB_REST_PORT METRICSDB_TABLE_MONITORING_KPIS
```

The pods of `u6g-lab` reach port 8080 and 7070 in `u6g-tfs` and port 9000 in `u6g-qdb`.

It adds two emulated radios, `u6g-check-ms-radio-a` and `u6g-check-ms-radio-b`, each with one endpoint declaring
the KPI sample types `RADIO_RX_LEVEL_DBM` (801) and `RADIO_MSE_DB` (804), and the link `u6g-check-ms-link` between
them, into TeraFlowSDN's context and topology `admin`, which the site's deployment creates. TeraFlowSDN's emulated
driver samples the declared types until the radios go, whatever the window: each session adds one sampling job
for each end and type, its window drawn anew. The adapter sets four KPIs, sampled every second; the second session
sets four more and deletes the first four. At its end the check removes the link and the radios by their
identities, the link first, which ends their sampling; once both radios are gone it waits two periods for the
samples on their way and deletes the KPIs of its label `u6g-check-ms`. The samples stay in QuestDB's table, which
has no partitions: some ten rows a second of the run.

A check stopped by SIGKILL may leave its objects and KPIs. The objects go by their identities through the
tfs-api, the link first: `DELETE /tfs-api/link/0d50776d-4f60-5e1d-9adf-76694aaea8e9`, then
`DELETE /tfs-api/device/<identity>` of `c4f382d3-1341-5b3e-8759-52d0c19a9f90` (u6g-check-ms-radio-a) and
`772ef1cb-38ba-52cf-9122-f17136ab033b` (u6g-check-ms-radio-b). The KPIs go through the monitoring component's
`DeleteKpi` once the radios are gone: their descriptors start with `u6g-check-ms `. A check that finds one of the
three objects before its setup fails the setup and leaves it as it is.

| Check | Passes when |
| --- | --- |
| northbound interface | `GET /tfs-api/context_ids` answers 200 |
| monitoring component | `GetKpiDescriptorList` answers |
| metrics database | the adapter's query of a device that does not exist answers 200 with the columns `kpi_id`, `device_id`, `endpoint_id`, `kpi_sample_type`, `timestamp` and `kpi_value` |
| setup | none of the check's objects exists, the topology `admin` does, and the radios and the link are added |
| open | the adapter sets a KPI for each end and each of the two sample types, four in all |
| samples | each end and type has three samples within 30 s, each with its link, its end's place, its value and its time |
| each sample once | no sample is read twice, and each end and type's samples come in time order |
| liveness | the adapter reports its source alive, with the time of the latest sample |
| a second session | a second open sets four new KPIs, the first four are deleted, and the samples of each end and type arrive under the new ones |
| teardown | the three objects are removed, the link first, and the KPIs of the label deleted: the tfs-api lists none of the objects and the monitoring component holds none of the KPIs |
