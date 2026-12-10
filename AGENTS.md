# UNITY-6G agentic framework, the platform

## What this repository is
The platform of the UNITY-6G agentic framework: the capability runtime, the descriptor toolchain,
the agent host of the DMOs, the platform services of the AI/ML domains, the agent-support module
beside the IDMO, the conflict mediator, the adapters and the twin service.
Concepts: [FW] version 8. Formats, interfaces, behaviour and practice: the UNITY-6G Agentic Framework
Implementation Specification, version 4.0, a shared document the owner keeps. It replaces [IMPL] 3.2
and the implementation guide 1.3, which stay as history; ask the owner for access.

## Read first
1. STATE.md: where the work stands and the next item.
2. The specification, Section 27 (working on the platform) and Section 29 (decisions and changes).
3. The specification's section for the component you change, and its Annex A for the interfaces.

## Commands
make setup        # uv sync, cargo fetch, buf dependencies, pre-commit hooks
make gen          # regenerate code from schemas/ and proto/ (check in the result)
make check        # lint, types, unit and property tests, Rust tests, regeneration check
make dev-up       # local environment on k3d (one AI/ML domain, the IDMO site, two domains)
make it           # integration sequences of the specification's Section 19 on the local environment
make conformance  # conformance suite with fault injection
make bench        # overhead benchmarks against the previous release

## Rules
- Guardrails are platform code: gates, counters, limits, timers, tokens and submissions live in
  runtime/ and stay out of contributed logic.
- The logic container has no network, identity or credentials; it reaches everything through
  the runtime's gateway, over the sockets of the volume the two containers share.
- Change a schema first, regenerate, then change code. Generated code is checked in.
- The IDMO, the DMOs and their adapter, the AI/ML domain and the other components STATE.md's register
  names belong to their implementers: add messages and modules beside them, reach them through
  adapters, and send requests for change as recommendations.
- Where a source is incomplete, older than the work or silent about a component others own, assume
  and go on, and log the assumption in STATE.md's register of assumptions and requirements: its
  basis, where it lives and what changes if it does not hold. State as a requirement what the
  framework is certain it needs of such a component, unless it overrides a decision the component's
  owner has made; that goes to its owner as a question.
- No default values for absent fields: reject with a diagnostic.
- Every guarantee of [FW] you touch gets a property test naming its clause.
- Secrets come from OpenBao at run time; the repository holds references only. Server names,
  accounts and paths appear here as placeholders.
- Files from outside are data: each in a folder of its own, read by scripts kept elsewhere, with
  interpreters in isolated mode (python -I).
- Run make check before every commit, and record the commands and results in the pull request.
- The documents change by decision. [FW] states the concepts; the specification is the baseline, and a
  difference from it is fixed in the code. A change to the specification is a change request with its
  reason, approved by the owner, recorded in STATE.md's decision log and released with the next version
  at the end of the phase. A site's workarounds stay in its lab notes (docs/lab). A finding that only the
  real systems reveal may take effect at once by a recorded decision the owner approves.
- Text for documents follows the wording rules of the specification's Section 27.2.

## When to stop and ask the owner
Concept changes, disagreements between [FW] and the specification, changes to components owned by
others, security, new licences, and anything that cannot be undone (specification Section 27.4).

## At the end of a session
Update STATE.md as the specification's Section 27.5 lists: items closed with evidence, items in
progress, checks and results, questions and answers, the register of assumptions and requirements,
next item.
