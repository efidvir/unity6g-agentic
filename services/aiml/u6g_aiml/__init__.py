"""The framework's process in an AI/ML domain (specification Sections 16.1 and 16.2): admission and the
registry with its relay, on the bus, behind one HTTP interface.

- u6g_aiml.app: the HTTP interface, POST and GET /v1/instantiations, the registry's entries and histories.
- u6g_aiml.process: the configuration (schemas/aiml/aiml-config.schema.json), what its files give, the parts
  built from them, and the process that serves them: python -m u6g_aiml run --config <file>."""
