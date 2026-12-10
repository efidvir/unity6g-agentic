"""Admission of an AI/ML domain (specification Sections 16.1 and 19.2): an instantiation request runs the
steps of Section 16.1, from the descriptor's integrity to the instantiation sent to the DMO, and the first
step that refuses ends it with every violation it found.

- u6g_admission.admission: the steps, the grant and the request's record, once per request identity.
- u6g_admission.classify: the classes and the ceiling ([FW] 3.3.6, 3.4.1 and 3.4.7).
- u6g_admission.exchange: AgentFeasibilityRequest and AgentInstantiationRequest to the DMOs over the bus.
- u6g_admission.ports and u6g_admission.memory: the descriptors, the trust service and the fabric's
  registration, and their stand-ins.
- u6g_admission.oci: the descriptors and their referrers in the platform's registries."""
