# The controller path in the lab (item 0.7)

The fault proxy in front of the lab's TeraFlowSDN, and the check that item 0.7 is done: the TeraFlowSDN adapter
reads and configures the lab's TeraFlowSDN, and each of the five failure behaviours is reproduced through the
proxy. The design is in `docs/design/controller-path.md`.

| File | What |
| --- | --- |
| `faultproxy.yaml` | the proxy's settings, Deployment, Service and NetworkPolicy in `u6g-lab`, with the ConfigMap `tfs-build-info` mounted |
| `check-job.yaml` | the Job that runs the check once, in the proxy's image |
| `check.py` | the check: 15 checks, one line each, then a summary |

The image carries the proxy, the adapter and the checks (`services/faultproxy/Dockerfile`); its tag is the short
commit it was built from, which replaces `IMAGE_TAG` in the manifests. Its name, `u6g.local/faultproxy`, is one
that no registry serves, and the manifests take it from the node's store alone (`imagePullPolicy: Never`).

## Steps

1. Build the image from the repository's root at the commit to test, where Docker can reach PyPI. The Dockerfile
   pins the base image by its digest, the index of python:3.12-slim that Docker Hub listed on 2026-12-07, on
   which the image of cb57e41 was built; `--build-arg BASE=python:3.12-slim@sha256:<digest>` names a newer one,
   whose digest `docker pull python:3.12-slim` and then
   `docker inspect --format '{{index .RepoDigests 0}}' python:3.12-slim` print:

   ```text
   docker build -f services/faultproxy/Dockerfile \
       --build-arg REVISION=$(git rev-parse HEAD) -t u6g.local/faultproxy:$(git rev-parse --short=7 HEAD) .
   ```

2. Bring the image into the cluster's nodes, as the lab's TeraFlowSDN images were brought.
3. Start the proxy and wait for it:

   ```text
   sed "s/IMAGE_TAG/<tag>/" deploy/lab/controller/faultproxy.yaml | kubectl apply -f -
   kubectl -n u6g-lab rollout status deployment/u6g-faultproxy --timeout=300s
   ```

4. Run the check. It adds two emulated radios and the link between them to the lab's TeraFlowSDN, every name
   starting with `u6g-check-`, and removes them at its end; it changes nothing else. TeraFlowSDN stores a device or
   a link in its context and topology `admin` alone, which the site's deployment creates; without them the setup
   fails and the check adds nothing. The Job's name is fixed, so a Job of an earlier run is deleted first, once
   its log is saved. The log is followed into a file from the moment the pod runs, since the pod and its log go
   at the Job's deadline; the Job then holds the condition `Complete` or `Failed`:

   ```text
   job=u6g-controller-check
   sed "s/IMAGE_TAG/<tag>/" deploy/lab/controller/check-job.yaml | kubectl apply -f -
   until kubectl -n u6g-lab get pod -l batch.kubernetes.io/job-name=$job \
       -o jsonpath='{.items[0].status.phase}' 2>/dev/null | grep -qE 'Running|Succeeded|Failed'; do sleep 1; done
   kubectl -n u6g-lab logs -f job/$job | tee $job.log
   kubectl -n u6g-lab get job $job -o jsonpath='{.status.conditions[?(@.status=="True")].type}'
   ```

   The lab's `run-job.sh` makes the same steps and keeps the logs of TeraFlowSDN's components beside the check's.
   `kubectl -n u6g-lab delete job u6g-controller-check` stops a running check: SIGTERM ends its checks, and it
   removes its objects within the pod's grace period.

5. Undo: delete the Job, then `kubectl delete -f` of the applied `faultproxy.yaml`. The check removes its objects
   by their identities, the link first, and its `teardown` line fails where one is left. A check stopped by
   SIGKILL may leave them: remove them by their identities through the tfs-api, the link first, since a removal
   by name after a restart of the device service blocks the next removal by that name for good:
   `DELETE /tfs-api/link/3d166163-9b8b-59db-9abe-222d9fa55bd5`, then `DELETE /tfs-api/device/<identity>` of
   `b7fbc516-0a5b-517d-9952-ae837498960f` (u6g-check-radio-a) and `7b9bf3c9-51fb-5ce0-b716-0bffb3e16071`
   (u6g-check-radio-b). A check that finds one of the three before its setup fails the setup and leaves it as it
   is. After a POST of the setup without an answer, TeraFlowSDN can still add a radio up to ten minutes later.

## What the check does

| Check | Passes when |
| --- | --- |
| reachable | the administration port answers and the adapter's probe reaches `GET /tfs-api/context_ids` |
| version | the proxy reports a version the binding accepts (`>=7.0 <8.0`), with the build revision of the NBI's image |
| an unknown link | a query of a link that does not exist fails with `ACT-REJECTED` (the interface answers 500) |
| setup | none of the check's objects exists, the topology `admin` does, and `POST /tfs-api/devices` and `POST /tfs-api/links` add the two emulated radios and their link |
| read | the adapter finds the link's two ends on the check's two radios, with their interfaces `rf1` and `rf2`; the checks that configure run only then |
| configure qam-256, configure qam-64 | each submission is acknowledged and a query then reads the profile at both ends |
| reject | a refusal of the proxy is `rejected`, the request kept from the controller, and the profile stays |
| reject at the second end | the first end is restored and the submission `rejected` |
| timeout without forwarding | `timeout`, and the profile stays |
| timeout after forwarding | `timeout` at the second end after the controller applied it: both ends hold the new profile |
| silence | `timeout` when the adapter gives up; the proxy logs no answer; the profile stays |
| version change | the proxy reports 8.0.0 once, which the binding refuses, then the release again |
| acknowledgement without effect | `acknowledged`, and the profile stays |
| teardown | the three objects are removed by their identities, the link first, and `GET /tfs-api/link_ids` and `GET /tfs-api/device_ids` list none of them |

The proxy and the check can also run on a workstation against a forwarded port of the NBI:
`python -m u6g_faultproxy <settings.yaml>` with `upstream` at the forwarded port and `buildInfo` at a copy of
`tfs-build-info`'s keys, then `python deploy/lab/controller/check.py --proxy ... --admin ... --nbi ... --binding
catalog/transport/binding/tfs-nbi/2.0.0.yaml`.
