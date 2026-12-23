# u6g-aiml

The framework's process in an AI/ML domain (specification Sections 16.1 and 16.2): admission and the registry
with its relay, on the bus, behind one HTTP interface, in one pod (`python -m u6g_aiml run`,
docs/design/aiml-domain.md).

```
helm install aiml-1 deploy/charts/u6g-aiml -n u6g-aiml -f <the site's values>
```

`deploy/site/aiml-1.values.yaml` is an example of a site's values. Nothing has a default: Helm refuses values
that lack one, with each problem (`values.schema.json`).

| Value | What it is |
| --- | --- |
| `image`, `imagePullPolicy` | the process's image (`services/aiml/Dockerfile`), with its tag or digest |
| `resources` | the pod's requests and its memory limit |
| `terminationGracePeriodSeconds` | the time the pod has to stop the HTTP interface, the relay and the bus's clients |
| `mounts` | the Secrets and ConfigMaps of the release's namespace that hold the files the configuration names, each mounted read only at its path: the signing key and the registry's credentials, placed from OpenBao, the catalog's snapshot and the trust store |
| `nodeSelector` | the labels of the nodes the process runs on, where the site chooses them (the one optional value) |
| `networkPolicy` | the peers of the pod's network policy: `clients`, who calls the HTTP interface; `probes`, where the kubelet's probes come from (the nodes' address blocks); and `egress`, the egress rules that reach the bus (`bus`), the registry of the descriptors (`descriptors`), the node's Collector of `config.telemetry` (`collector`), the domain's PostgreSQL of `config.store` (`store`, empty where the store is the process's own) and the Kubernetes API server's endpoints (`kubernetes`, empty where `config.workflow` runs the steps in the process) |
| `workflowSteps` | where `config.workflow` is `argo`: the step of admission's workflows, its resources, how many times Argo runs it again after it fails (`retries`), the wait before the first of them, doubled at each (`backoffSeconds`), and the seconds a run of it has (`deadlineSeconds`) |
| `config` | the process's configuration (`schemas/aiml/aiml-config.schema.json`), written into a ConfigMap and read at `/etc/u6g/aiml.yaml` |

What the chart makes:

- a service account whose token the pod carries only where `config.workflow` is `argo`, for the workflows it
  creates; where the steps run in the process, the pod calls no API of Kubernetes and carries none;
- the Deployment, one pod that Recreate replaces, as a request's run waits for the DMO's answers in the
  process that asked and the relay publishes from one process, and where `config.store` says `inProcess` the
  registry's store and admission's records are the process's too; its probes ask `/v1/health`, and the key set
  the process writes lies in a directory of the pod's own (`config.keySetOut`), served at `/v1/keys` for the
  DMOs' agent hosts;
- the Service of the HTTP interface, named after the release, on the port of `config.listen`;
- the pod's network policy, which lets nothing in or out but the clients and the kubelet's probes on the HTTP
  interface's port, the steps of admission's workflows on it, the name service of kube-system, and the egress
  rules of `networkPolicy.egress`;
- where `config.workflow` is `argo` (Section 16.1, `u6g_aiml.workflows`): the WorkflowTemplate of
  `config.workflow.template`, whose one step runs `python -m u6g_aiml admit` in the process's image against
  the release's Service and which Argo runs again, with `retryPolicy: Always`, where the step fails; the role
  that lets the process read that template and create and list workflows in the namespace; the steps' service
  account, whose role holds the reports of Argo's executor alone (`workflowtaskresults`); and the steps'
  network policy, which lets them reach the name service, the process's port and the Kubernetes API alone. The
  site's Argo Workflows controller watches the namespace, with its executor of Argo 3.4 or later.

`values.schema.json` is written by `python -m u6g_aiml chart` from the code; the templates check what the
schema cannot: the key set's directory, that no mount covers the configuration's file, `/tmp` or that
directory, that the feature service names its readers, that a PostgreSQL store names the egress rules that
reach it, and that workflows of Argo are created in the release's namespace with the step's values and the
egress rules that reach the Kubernetes API.
