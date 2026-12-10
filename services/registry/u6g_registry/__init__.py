"""The registry of an AI/ML domain (specification Section 16.2; [FW] 3.5.22): the entry of each instance the
domain admitted, the history of its authority state, and the authority records that raise and lower the DMOs'
enforced copies.

- u6g_registry.store: the store's port, the entry, its history and the outbox changing together;
  u6g_registry.memory holds them in the process.
- u6g_registry.registry: the registry on the bus, deciding the first authority state from the activation gate,
  the states evaluation and the operators decide, and recording the lowerings the DMOs report.
- u6g_registry.relay: the relay of the outbox, which signs each record with the AI/ML domain's key and
  publishes it on the agent's topic once."""
