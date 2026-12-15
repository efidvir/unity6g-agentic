# u6g-agenthost

The agent host of a DMO's domain (specification Section 15): Kopf's operator over the agents' namespace, the
AuthorityService the runtimes watch their authority on, and the endpoint on the bus that takes the requests to
start and stop an agent, in one pod (`python -m u6g_agenthost run`, docs/design/agent-host.md).

```
helm install agenthost deploy/charts/u6g-agenthost -n u6g-system -f <the site's values>
```

`deploy/site/tx-1.values.yaml` is an example of a site's values. Nothing has a default: Helm refuses values
that lack one, with each problem (`values.schema.json`).

| Value | What it is |
| --- | --- |
| `image`, `imagePullPolicy` | the agent host's image (`services/agenthost/Dockerfile`), with its tag or digest |
| `resources` | the pod's requests and its memory limit |
| `terminationGracePeriodSeconds` | the time the pod has to stop its parts, the operator last |
| `mounts` | the Secrets and ConfigMaps of the release's namespace that hold the files the configuration names, each mounted read only at its path |
| `nodeSelector` | the labels of the nodes the agent host runs on, where the site chooses them (the one optional value) |
| `networkPolicy` | the peers of the pod's network policy: `probes`, where the kubelet's probes come from (the nodes' address blocks), and `egress`, the egress rules that reach the Kubernetes API (`apiServer`), the bus (`bus`), the registry of the admitted descriptors (`descriptors`, none where they are files), the Data Continuum's stream layer (`streamLayer`) and the node's Collector (`collector`) |
| `config` | the agent host's configuration (`schemas/agenthost/agenthost-config.schema.json`), written into a ConfigMap and read at `/etc/u6g/agenthost.yaml` |

What the chart makes:

- the custom resources of Annex A.4 (`crds/`), which Helm installs with the first release and neither
  upgrades nor deletes: a new version of them is applied with `kubectl apply -f crds/`;
- a service account, and in the agents' namespace and the stream layer's a Role and a RoleBinding with the
  access of `files/rules-*.yaml`: the kinds the agent host creates in each, the status of its custom resources,
  the operator's watches and Kopf's events, nothing beyond the two namespaces;
- the Deployment, one pod that Recreate replaces, its liveness probe Kopf's endpoint and its readiness the
  AuthorityService's port;
- the AuthorityService's Service, named after the address the runtimes reach it at (`config.site.authority`,
  `<service>.<release namespace>.svc:<port>`);
- the pod's network policy, which lets nothing in or out but the runtimes of the agents' namespace on the
  AuthorityService's port, the kubelet's probes from the nodes, the name service of kube-system, and the egress
  rules of `networkPolicy.egress`. A registry of descriptors with no rule to reach it is refused.

The agents' namespace and the stream layer's are the site's, as are the Secrets and ConfigMaps the mounts name.
`crds/`, `values.schema.json` and `files/` are written by `python -m u6g_agenthost chart` from the code; the
templates check what the schema cannot (the authority's address, the liveness URL, the mounts' paths).
