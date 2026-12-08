# The publisher on the Data Continuum in the lab

The check of the Monitoring System's publisher on the lab's stream layer: the single-node Kafka in `u6g-aeros`
with the topic `u6g.transport.observations` (to-cloud/0014 of the lab's handover). The design is in
`docs/design/data-continuum.md`.

| File | What |
| --- | --- |
| `stream_check.py` | the check: three observations through `u6g.stream`'s publisher, read back with their keys, values and headers |
| `check-job.yaml` | the Job that runs it once from `u6g-lab`, which the stream layer's NetworkPolicy admits |

The check runs in the image of the fault proxy (`services/faultproxy/Dockerfile`, built as `deploy/lab/controller`
says), whose tag replaces `IMAGE_TAG`. The Job's name is fixed, so a Job of an earlier run is deleted first, once
its log is saved. The log is followed into a file from the moment the pod runs, since the pod and its log go at the
Job's deadline; the Job then holds the condition `Complete` or `Failed`:

```text
job=u6g-continuum-check
sed "s/IMAGE_TAG/<tag>/" deploy/lab/continuum/check-job.yaml | kubectl apply -f -
until kubectl -n u6g-lab get pod -l batch.kubernetes.io/job-name=$job \
    -o jsonpath='{.items[0].status.phase}' 2>/dev/null | grep -qE 'Running|Succeeded|Failed'; do sleep 1; done
kubectl -n u6g-lab logs -f job/$job | tee $job.log
kubectl -n u6g-lab get job $job -o jsonpath='{.status.conditions[?(@.status=="True")].type}'
```

The lab's `run-job.sh` makes the same steps and keeps the broker's log beside the check's.

It first waits up to 30 s for the stream layer's port: the node's policy controller can refuse a new pod's first
connections until it knows the pod's address, and the Kafka client tries each address once. Its consumer
subscribes to the topic, so its start waits for the topic's partitions; a topic that does not exist fails `the
topic`. The summary follows on every path. It writes three records of the object `u6g-check-object`, which no
agent's scope holds, to the topic: about 3 KB within the topic's retention.
`kubectl -n u6g-lab delete job u6g-continuum-check` stops a running check: SIGTERM ends its checks as a failed
run, its two clients stop within the pod's grace period, and the summary comes.

| Check | Passes when |
| --- | --- |
| the topic | the topic exists, with its partitions |
| publish | the publisher sends the three records, each acknowledged by every replica |
| read back | the three records are read back from the end offsets taken before publishing |
| record, for each | the key is `["u6g-check-object","transport/metric/rsl"]`, the value the observation, the headers `u6g-binding`, `u6g-message`, `u6g-generation`, `u6g-schema` and `u6g-egress` in that order |
| one partition, in order | the three records, the third with a new version of the metric, lie on one partition in the order published |
