# The publisher on the Data Continuum in the lab

The check of the Monitoring System's publisher on the lab's stream layer: the single-node Kafka in `u6g-aeros`
with the topic `u6g.transport.observations` (to-cloud/0014 of the lab's handover). The design is in
`docs/design/data-continuum.md`.

| File | What |
| --- | --- |
| `stream_check.py` | the check: three observations through `u6g.stream`'s publisher, read back with their keys, values and headers |
| `check-job.yaml` | the Job that runs it once from `u6g-lab`, which the stream layer's NetworkPolicy admits |

The check runs in the image of the fault proxy (`services/faultproxy/Dockerfile`, built as `deploy/lab/controller`
says), whose tag replaces `IMAGE_TAG`:

```text
sed "s/IMAGE_TAG/<tag>/" deploy/lab/continuum/check-job.yaml | kubectl apply -f -
kubectl -n u6g-lab wait --for=condition=complete job/u6g-continuum-check --timeout=300s
kubectl -n u6g-lab logs job/u6g-continuum-check
kubectl -n u6g-lab delete job u6g-continuum-check
```

It writes three records of the object `u6g-check-object`, which no agent's scope holds, to the topic: about 3 KB
within the topic's retention.

| Check | Passes when |
| --- | --- |
| the topic | the topic exists, with its partitions |
| publish | the publisher sends the three records, each acknowledged by every replica |
| read back | the three records are read back from the end offsets taken before publishing |
| record, for each | the key is `["u6g-check-object","transport/metric/rsl"]`, the value the observation, the headers `u6g-binding`, `u6g-message`, `u6g-generation`, `u6g-schema` and `u6g-egress` in that order |
| one partition, in order | the three records, the third with a new version of the metric, lie on one partition in the order published |
