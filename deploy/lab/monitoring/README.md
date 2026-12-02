# The source of TeraFlowSDN's monitoring component in the lab

The check of the Monitoring System's source adapter `u6g_adapters_sources.tfs:MonitoringComponent` on the lab's
TeraFlowSDN: the KPIs of two emulated radios reach the adapter through the monitoring component and QuestDB. The
design is in `docs/design/monitoring-source.md`.

| File | What |
| --- | --- |
| `source_check.py` | the check: the adapter opened on a link of two emulated radios, its samples read, a second session |
| `check-job.yaml` | the Job that runs it once from `u6g-lab` |

The check runs in the image of the fault proxy (`services/faultproxy/Dockerfile`, built as `deploy/lab/controller`
says), whose tag replaces `IMAGE_TAG`:

```text
sed "s/IMAGE_TAG/<tag>/" deploy/lab/monitoring/check-job.yaml | kubectl apply -f -
kubectl -n u6g-lab wait --for=condition=complete job/u6g-monitoring-check --timeout=300s
kubectl -n u6g-lab logs job/u6g-monitoring-check
kubectl -n u6g-lab delete job u6g-monitoring-check
```

The Job names the northbound interface, the monitoring component and QuestDB's REST port by the services of a
TeraFlowSDN deployed in `u6g-tfs` with its QuestDB in `u6g-qdb`. The monitoring component's environment names the
QuestDB it writes to and its table (`METRICSDB_HOSTNAME`, `METRICSDB_REST_PORT`,
`METRICSDB_TABLE_MONITORING_KPIS`); where they differ, the Job's arguments follow them. The pods of `u6g-lab` reach
port 8080 and 7070 in `u6g-tfs` and port 9000 in `u6g-qdb`.

It adds two emulated radios, `u6g-check-ms-radio-a` and `u6g-check-ms-radio-b`, each with one endpoint declaring
the KPI sample types `RADIO_RX_LEVEL_DBM` (801) and `RADIO_MSE_DB` (804), and the link `u6g-check-ms-link` between
them. TeraFlowSDN's emulated driver samples the declared types. The adapter sets four KPIs, sampled every second
for two minutes; the second session sets four more and deletes the first four. At the end the check removes the
link and the radios, which ends their sampling, waits two periods for the samples on their way, and deletes the
KPIs of its label `u6g-check-ms`. The samples stay in QuestDB's table: a few hundred rows at most.

| Check | Passes when |
| --- | --- |
| northbound interface | `GET /tfs-api/context_ids` answers 200 |
| monitoring component | `GetKpiDescriptorList` answers |
| metrics database | the adapter's query of a device that does not exist answers 200 with the columns `kpi_id`, `device_id`, `endpoint_id`, `kpi_sample_type`, `timestamp` and `kpi_value` |
| setup | the radios and the link are added |
| open | the adapter sets a KPI for each end and each of the two sample types, four in all |
| samples | each end and type has three samples within 30 s, each with its link, its end's place, its value and its time |
| each sample once | no sample is read twice, and each end and type's samples come in time order |
| liveness | the adapter reports its source alive, with the time of the latest sample |
| a second session | a second open sets four new KPIs, the first four are deleted, and the samples of each end and type arrive under the new ones |
