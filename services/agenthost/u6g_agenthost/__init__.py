"""The agent host of a DMO: the operator, realization, placement, gate and enforced copy (specification
Section 15): its custom resources (u6g_agenthost.crds), the runtime configuration of each capability it
realizes (u6g_agenthost.configuration), the resolved configuration (u6g_agenthost.record), the grant it
verifies (u6g_agenthost.grant, over u6g_agenthost.jws), the objects it creates (u6g_agenthost.objects), the
binding manager (u6g_agenthost.bindings), realization all or nothing and termination
(u6g_agenthost.realization) over the systems it acts on (u6g_agenthost.ports), with stand-ins of each
(u6g_agenthost.memory) and the Kubernetes API's side of the cluster (u6g_agenthost.kube), the enforced copies
(u6g_agenthost.copies) and their service (u6g_agenthost.service), and the operator that runs them with Kopf
(u6g_agenthost.operator)."""
