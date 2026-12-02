# The descriptor toolchain (item 0.5)

The specification's item 0.5 is done when the reference descriptor lints clean, a mutated corpus triggers every
rule group with SARIF output, sign and verify round trip, and publication works with referrers. The toolchain
holds `u6g descriptor lint`, `resolve`, `sign`, `verify`, `keygen` and `diff`, and `u6g publish`; `init` and
the registration of a published version in the catalog follow.

| Piece | Where |
| --- | --- |
| the descriptor as read, with the line and column of each node | `cli/u6g_cli/descriptor/document.py` |
| the catalog, as code or a signed snapshot | `cli/u6g_cli/descriptor/catalog.py` |
| the rules of [FW] 3.5.18 | `cli/u6g_cli/descriptor/rules.py` |
| lint, its text and its SARIF | `cli/u6g_cli/descriptor/lint.py` |
| the content hash, the signature, the signers, the trust store | `cli/u6g_cli/descriptor/integrity.py` |
| the increment a change requires | `cli/u6g_cli/descriptor/diff.py` |
| the client of the OCI distribution API | `cli/u6g_cli/descriptor/oci.py` |
| publication with referrers | `cli/u6g_cli/descriptor/publish.py` |
| the commands | `cli/u6g_cli/descriptor/commands.py` |
| the example trust store | `examples/contracts/keys/publishers.json` |
| the tests | `tests/test_descriptor_toolchain.py` |

## The commands

```text
u6g descriptor lint <descriptor> --catalog <dir> [--trust <file>] [--sarif <file>] [--format text|sarif]
u6g descriptor resolve <descriptor> --catalog <dir>
u6g descriptor sign <descriptor> --key <jwk file>
u6g descriptor sign <descriptor> --transit <address> --transit-key <name> --kid <kid>    (BAO_TOKEN)
u6g descriptor verify <descriptor> --trust <file>
u6g descriptor keygen --kid <kid> --out <jwk file>
u6g descriptor diff <old descriptor> <new descriptor>
u6g publish <descriptor> --registry <url> --repository <name> --trust <file> [--sbom <artifact>=<file>]...
            [--provenance <file>] [--username <user>]    (U6G_REGISTRY_PASSWORD)
```

The catalog is the catalog as code, or an AI/ML domain's signed snapshot offline (`--snapshot`,
`--snapshot-signature`, `--snapshot-key`), verified before its index is read. A catalog that builds with findings
is refused. `lint` exits 0 when it finds nothing, 1 with violations, 2 when it cannot run; `resolve` exits 1 when
a reference does not resolve.

## Lint

`lint` checks the schema (the model generated from `schemas/descriptor`), then every rule, and reports every
violation at once: as text, one line each, `<file>:<line>:<column>: <rule> <group>: <message> (<JSON Pointer>)`,
and as SARIF 2.1.0, a run whose driver lists every rule with its group and clause and whose results name the
rule, the message, the line and column and the JSON Pointer. The line is that of the node's key in the source.

The rules follow the thirteen groups of [FW] 3.5.18, each with the clause it comes from:

| Rule | Group | The rule | Source |
| --- | --- | --- | --- |
| SCH-01 | schema | The descriptor validates against the descriptor schema. | specification Annex A, schemas/descriptor |
| STR-01 | structure | The descriptor follows a supported version of the descriptor structure. | [FW] 3.5.18, 3.5.19 |
| STR-02 | structure | A global agent descriptor exactly when the primary domain is the inter-domain level. | [FW] 3.5.18, 3.4.2 |
| CMP-01 | composition | The capability modes form a composition class. | [FW] 3.3.5, 3.3.6 |
| CMP-02 | composition | Every partial capability lists a subset within the declared scope, insight types or action space. | [FW] 3.3.5 |
| CMP-03 | composition | Every delegated capability names its provider and its pinned interface; a full or absent capability names none. | [FW] 3.5.5 |
| CMP-04 | composition | Delegations of the Monitoring System and the Actuator stay within the domain. | [FW] 3.3.5 |
| BEH-01 | declared behavior | Every capability the agent performs has its function declared. | [FW] 3.5.9, 3.3.5 |
| BEH-02 | declared behavior | A complete failure policy is declared for every capability present. | [FW] 3.5.14 |
| BEH-03 | declared behavior | A safe intent is declared where one is selected, of an action type of the action space. | [FW] 3.5.14 |
| BEH-04 | declared behavior | Closed-loop and open-loop agents declare at least one objective, each resolving in the catalog as an objective KPI. | [FW] 3.5.6, 3.5.18 |
| BEH-05 | declared behavior | The Decision Engine's reason codes are decision codes of the catalog. | [FW] 3.5.9, 3.6 |
| CON-01 | clean contracts | The observation contract carries measurements only. | [FW] 3.5.18, 3.5.9 |
| CON-02 | clean contracts | Insight schemas carry no action content. | [FW] 3.5.18 |
| CON-03 | clean contracts | The intent schema carries no controller commands. | [FW] 3.5.18, 3.5.8 |
| ACS-01 | actions and scopes | Every action type is an action type of the catalog, appears once and declares every mandatory attribute in its form. | [FW] 3.5.8 |
| ACS-02 | actions and scopes | Every action type lies within the control scope. | [FW] 3.5.8, 3.5.18 |
| ACS-03 | actions and scopes | The control scope lies within the observation-justified scope. | [FW] 3.5.7, 3.5.18 |
| ACS-04 | actions and scopes | An action space belongs to an agent with a Decision Engine; an Actuator acts on an action space. | [FW] 3.5.8, 3.3.6 |
| CND-01 | conditions | Every condition follows the fixed structure, names only operands declared in the descriptor and stays within the permitted depth. | [FW] 3.5.18 |
| TIM-01 | timing | The loop budget lies within the range of the declared class. | [FW] 3.8.1, 3.5.11 |
| TIM-02 | timing | An offline agent has no action space and no Actuator. | [FW] 3.8.1, 3.5.18 |
| TIM-03 | timing | Every capability present has a deployment entry and a declared latency. | [FW] 3.5.11, 3.5.12 |
| TIM-04 | timing | The trigger of the entry capability agrees with the operating mode. | [FW] 3.5.11 |
| TIM-05 | timing | The actions of an agent meet the conditions of its latency class. | [FW] 3.8.1, 3.8.3 |
| MED-01 | mediation and actuation | Every action type on the envelope path is covered by the requested envelopes. | [FW] 3.5.13, 3.9.2 |
| MED-02 | mediation and actuation | A direct retry is declared only for idempotent action types. | [FW] 3.5.14, 3.5.18 |
| MED-03 | mediation and actuation | The Actuator's technique is deterministic. | [FW] 3.4.6, 3.5.18 |
| MED-04 | mediation and actuation | Only closed-loop agents declare an authority mode above advisory. | [FW] 3.4.7 |
| TEC-01 | techniques and models | Each capability's technique is admissible in that capability. | [FW] 3.4.6 |
| TEC-02 | techniques and models | A generative Decision Engine declares only read-only tools that resolve in the catalog. | [FW] 3.4.6, 3.5.18 |
| TEC-03 | techniques and models | Every model is pinned by version and digest, and every model the Analytics Engine names has its hook. | [FW] 3.5.15, 3.5.18 |
| EXT-01 | extensions, bindings and references | The permitted bindings of every flow lie within those allowed for its kind. | [FW] 3.5.10 |
| EXT-02 | extensions, bindings and references | Every reference to the catalog resolves to an existing entry version. | [FW] 3.5.17, 3.5.18 |
| EXT-03 | extensions, bindings and references | Every flow joins two capabilities the agent performs, and every exposed contract names a flow of the agent. | [FW] 3.5.10 |
| INT-01 | integrity | The content hash matches the canonical form and the signature verifies against the publisher's key. | [FW] 3.5.16, 3.5.18 |
| GLB-01 | global agents | A global agent's Actuator binds the IDMO's delegation interface and its action types operate on delegations. | [FW] 3.4.2, 3.5.18 |
| GLB-02 | global agents | A global agent is of class closed-loop, open-loop or analytics, non-real-time or offline. | [FW] 3.3.6, 3.4.2 |
| TMA-01 | tenancy, metrics and authority | An agent of a tenant or end user includes the tenant among its selectors. | [FW] 3.5.16 |
| TMA-02 | tenancy, metrics and authority | Every metric lies within the observation scope, with sources its catalog entry permits. | [FW] 3.5.18, 3.6 |
| TMA-03 | tenancy, metrics and authority | An agent whose decision logic is not declared interpretable has a ceiling no higher than the closed loop with reduced authority. | [FW] 3.4.7, 3.5.18 |

The schema leaves some vocabularies open; the rules close them with the terms of the clauses, written as the
descriptor writes them:

| Field | Values | Source |
| --- | --- | --- |
| `policies.authorityMode` | `autoExecute`, `guardedAutoExecute`, `humanApproval`, `advisory` | [FW] 3.4.7 |
| `operations.mode` and the entry capability's trigger | `continuous`: `periodic`; `eventDriven`: `onEvent`, `onInput`; `scheduled`: `scheduled`; `onDemand`: `onRequest` | [FW] 3.5.11 |
| `functions.<capability>.technique` | `deterministic`, `optimization`, `classicalMl`, `reinforcementLearning`, `generative`, `digitalTwin`, by capability | [FW] 3.4.6 |
| `interfaces.flows[].permitted` | observation: `localRuntime`, `dataContinuum`; insight: `localRuntime`, `direct`, `dataContinuum`; intent and outcome: `localRuntime`, `direct` | [FW] 3.5.10, the management bus being the specification's direct binding within a domain |
| `actionSpace[].verification` | method `msObservation`, `controllerQuery`, `unverifiable`; timing `inTransaction`, `deferred` | [FW] 3.5.8 |
| `actionSpace[].authorization` | `mediation`, `envelope`, `policy` | [FW] 3.5.8, 3.9.2 |
| `operations.loopBudget` | real time below 10 ms; near real time from 10 ms to below 1 s; non-real time 1 s and above | [FW] 3.8.1 |
| `scope.domain` of a global agent | `inter-domain` | [FW] 3.4.2 |

A global agent's Actuator binds `platform/binding/idmo-delegation` and requests action types
`platform/action/delegation-*`; the catalog holds neither yet, so a global agent lints clean once they enter it.

## Sign and verify

The canonical form is RFC 8785's form of the descriptor without `integrity.contentHash` and
`integrity.signature`; the content hash is SHA-256 over it, `sha256:<64 hexadecimal digits>`, as the platform
computes every digest (`u6g.runtime.canonical_digest`). The signature is a JWS in the compact form with its
payload detached: the protected header `{"alg":"EdDSA","kid":"<key>"}`, the payload the content hash as written,
Ed25519 over the two. It verifies with the key the trust store registers under its kid for the descriptor's trust
domain (`ownership.trustDomain`). A trust store is JSON: `{"trustDomains": {"<domain>": {"keys": [<JWK>]}}}`,
each key a JWK of kty OKP and crv Ed25519.

`sign` writes the two values into the source and leaves every other byte as written. Its signer is a private
JWK file, for development and tests, or a key of OpenBao's transit engine, which signs without the key leaving
it: `POST /v1/<mount>/sign/<key>`, the token in `BAO_TOKEN`.

The reference descriptor is signed with a key made for it by `u6g descriptor keygen`, whose public part the
example trust store registers for `unity6g.example` under `example-publisher`. The private part is kept nowhere:
a change to the descriptor is signed with a new key, whose public part replaces the old one in the store.

## The increment a change requires

`diff` compares two descriptors ([FW] 3.5.19). The same content needs no new version. Otherwise the major part
increases where an exposed contract changes incompatibly, the minor part where one is extended compatibly, and
the patch part where every exposed contract is unchanged. An exposed contract is a flow of
`interfaces.exposed`, with its kind, pattern, interface profile and trust domains, and the catalog entries it
carries: an insight flow's insight types, an observation flow's contract, an intent flow's action types.

| Change | Increment |
| --- | --- |
| a contract withdrawn; its kind, pattern or profile changed; a trust domain withdrawn; an entry carried no more or moved to another major version | major |
| a contract exposed anew; a trust domain added; an entry carried anew or moved to a later minor version | minor |
| every exposed contract unchanged | patch |

`diff` prints the increment and its reasons, and exits 1 when the new version number does not increase the old
one by that part.

## Publication

`u6g publish` pushes a descriptor that verifies against the trust store to an OCI registry, speaking the
distribution API v1.1 itself, with the token authentication registries such as Harbor ask for. Its artifacts are
those ORAS writes, an image manifest with its artifactType, the empty configuration and its layers, so that ORAS
and the registry read them alike.

| Artifact | artifactType | Layer | Annotations |
| --- | --- | --- | --- |
| the descriptor, tagged with its version | `application/vnd.unity6g.agent.descriptor.v1` | the source as written, `application/vnd.unity6g.agent.descriptor.v1+yaml` | its identity, version and content hash |
| its signature, a referrer | `application/vnd.unity6g.agent.descriptor.signature.v1` | the detached JWS, `application/jose` | the content hash and the key |
| each bill of materials, a referrer | `application/spdx+json` | the SPDX document | the artifact it describes |
| the provenance, a referrer | `application/vnd.in-toto+json` | the in-toto statement | the content hash |

A published version is immutable: the tag of a version whose content hash differs is refused, and content
written another way is the same version. A referrer already attached is left as it is. A registry without the
referrers API is refused.

## What lint found in the reference descriptor

| Rule | Finding | Correction |
| --- | --- | --- |
| TIM-04 | the agent was `eventDriven` while its entry capability, the Monitoring System, is triggered `periodic` | `operations.mode: continuous` |
| TMA-02 | the catalog's `transport/metric/modulation` comes from `transport/source/sdn-device-state`, which the agent did not declare | the Monitoring System's sources and the service tree add `sdn-device-state`, polled every 5 s |
| INT-01 | the content hash and the signature were placeholders | signed; the runtime configurations pin the content hash as the descriptor's digest |

## The tests

- The reference descriptor lints clean against the catalog and the example trust store; the runtime
  configurations pin its content hash.
- The mutated corpus: one mutation for each rule, 41 in all, each triggering its rule; together they trigger every
  group of [FW] 3.5.18 and the schema, and every report's SARIF names its rules, their groups and the lines.
- A descriptor changed after signing fails its integrity alone.
- Sign and verify round trip; what fails verification: a changed descriptor, a trust domain without keys, a
  spoiled signature, a payload not detached, a header with more than alg and kid, a key the trust domain does not
  register; the transit signer against a stand-in of OpenBao, and its refusals.
- `test_fw_3_5_16_a_descriptor_yields_one_digest_however_it_was_written`: over generated orders of every
  object's keys and four ways of writing it, the content hash is the one signed and the signature verifies.
- The catalog from a signed snapshot, and a tampered snapshot refused; a catalog with findings refused; the
  commands.
- `diff`: the increment of each kind of change, a version that satisfies it or not, and
  `test_fw_3_5_19_the_increment_is_the_largest_its_changes_require` over generated sets of changes.
- Publication against a stand-in of an OCI registry (`tests/oci_standin.py`): the descriptor and its four
  referrers, each naming it as its subject; a version published once; only a descriptor that verifies; the
  registry's token authentication; a registry without the referrers API; `u6g publish` over TCP.

## What is left for item 0.5

The registration of a published version in the catalog, with the registry of descriptors; `u6g descriptor init`;
publication to the lab's registry. The catalog's radio metrics naming the monitoring component's source kind, and
the reference descriptor moving to it (the decision of 2026-11-30).
