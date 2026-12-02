# The controller path in the lab (item 0.7)

The fault proxy in front of the lab's TeraFlowSDN, and the check that item 0.7 is done: the TeraFlowSDN adapter
reads and configures the lab's TeraFlowSDN, and each of the five failure behaviours is reproduced through the
proxy. The design is in `docs/design/controller-path.md`.

| File | What |
| --- | --- |
| `faultproxy.yaml` | the proxy's settings, Deployment and Service in `u6g-lab`, with the ConfigMap `tfs-build-info` mounted |
| `check-job.yaml` | the Job that runs the check once, in the proxy's image |
| `check.py` | the check: 14 checks, one line each, then a summary |

The image carries the proxy, the adapter and the check (`services/faultproxy/Dockerfile`); its tag is the short
commit it was built from, which replaces `IMAGE_TAG` in both manifests.

## Steps

1. Build the image from the repository's root at the commit to test, where Docker can reach PyPI:

   ```text
   docker build -f services/faultproxy/Dockerfile --build-arg REVISION=$(git rev-parse HEAD) \
       -t u6g/faultproxy:$(git rev-parse --short=7 HEAD) .
   ```

2. Bring the image into the cluster's nodes, as the lab's TeraFlowSDN images were brought.
3. Start the proxy and wait for it:

   ```text
   sed "s/IMAGE_TAG/<tag>/" deploy/lab/controller/faultproxy.yaml | kubectl apply -f -
   kubectl -n u6g-lab rollout status deployment/u6g-faultproxy --timeout=300s
   ```

4. Run the check. It adds two emulated radios and the link between them to the lab's TeraFlowSDN, every name
   starting with `u6g-check-`, and removes them at the end; it changes nothing else.

   ```text
   sed "s/IMAGE_TAG/<tag>/" deploy/lab/controller/check-job.yaml | kubectl apply -f -
   kubectl -n u6g-lab wait --for=condition=complete job/u6g-controller-check --timeout=900s
   kubectl -n u6g-lab logs job/u6g-controller-check
   ```

5. Undo: `kubectl -n u6g-lab delete job u6g-controller-check`, then `kubectl delete -f` of the applied
   `faultproxy.yaml`. A check stopped before its end may leave the three `u6g-check-` objects: delete them
   through the tfs-api (`DELETE /tfs-api/link/u6g-check-link`, then each device), or run the check again,
   whose setup then fails and whose end removes them.

## What the check does

| Check | Passes when |
| --- | --- |
| reachable | the administration port answers and the adapter's probe reaches `GET /tfs-api/context_ids` |
| version | the proxy reports a version the binding accepts (`>=7.0 <8.0`), with the build revision of the NBI's image |
| an unknown link | a query of a link that does not exist fails with `ACT-REJECTED` (the interface answers 500) |
| setup | `POST /tfs-api/devices` and `POST /tfs-api/links` add the two emulated radios and their link |
| read | the adapter finds the link's two ends and their interfaces, `rf1` and `rf2` |
| configure qam-256, configure qam-64 | each submission is acknowledged and a query then reads the profile at both ends |
| reject | a refusal of the proxy is `rejected`, the request kept from the controller, and the profile stays |
| reject at the second end | the first end is restored and the submission `rejected` |
| timeout without forwarding | `timeout`, and the profile stays |
| timeout after forwarding | `timeout` at the second end after the controller applied it: both ends hold the new profile |
| silence | `timeout` when the adapter gives up; the proxy logs no answer; the profile stays |
| version change | the proxy reports 8.0.0 once, which the binding refuses, then the release again |
| acknowledgement without effect | `acknowledged`, and the profile stays |

The proxy and the check can also run on a workstation against a forwarded port of the NBI:
`python -m u6g_faultproxy <settings.yaml>` with `upstream` at the forwarded port and `buildInfo` at a copy of
`tfs-build-info`'s keys, then `python deploy/lab/controller/check.py --proxy ... --admin ... --binding
catalog/transport/binding/tfs-nbi/2.0.0.yaml`.
