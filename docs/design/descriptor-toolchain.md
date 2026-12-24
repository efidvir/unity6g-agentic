# The descriptor toolchain (item 0.5)

The specification's item 0.5 is done when the reference descriptor lints clean, a mutated corpus triggers every
rule group with SARIF output, sign and verify round trip, and publication works with referrers. The toolchain
holds `u6g descriptor init`, `lint`, `resolve`, `sign`, `verify`, `keygen` and `diff`, and `u6g publish`,
which publishes the descriptor and registers its version in the catalog.

| Piece | Where |
| --- | --- |
| init: the template of the functional specification, its workbook read, the draft | `cli/u6g_cli/descriptor/workbook.py` |
| a workbook's file (.xlsx), read and written with the standard library | `cli/u6g_cli/descriptor/xlsx.py` |
| the descriptor as read, with the line and column of each node | `cli/u6g_cli/descriptor/document.py` |
| the catalog: its service, the catalog as code or a signed snapshot | `cli/u6g_cli/descriptor/catalog.py` |
| the rules of [FW] 3.5.18 | `cli/u6g_cli/descriptor/rules.py` |
| lint, its text and its SARIF | `cli/u6g_cli/descriptor/lint.py` |
| the content hash, the trust store and verification, shared by every party | `runtime/python/u6g/integrity.py` |
| the signature and the signers | `cli/u6g_cli/descriptor/integrity.py` |
| OpenBao: the transit engine's keys and signatures, policies, entities | `cli/u6g_cli/openbao.py` |
| `u6g publisher create` | `cli/u6g_cli/publisher.py` |
| the increment a change requires | `cli/u6g_cli/descriptor/diff.py` |
| the client of the OCI distribution API, and the artifact's names | `services/catalog/u6g_catalog/oci.py` |
| publication with referrers | `cli/u6g_cli/descriptor/publish.py` |
| the catalog's register of published versions | `services/catalog/u6g_catalog/register.py` |
| the commands | `cli/u6g_cli/descriptor/commands.py` |
| the example trust store | `examples/contracts/keys/publishers.json` |
| the tests | `tests/test_descriptor_toolchain.py`, `tests/test_descriptor_init.py`, `tests/test_registration.py`, `tests/test_publisher.py` |

## The commands

```text
u6g descriptor init --from-workbook <file> -o <dir>
u6g descriptor init --template <file>
u6g descriptor lint <descriptor> --catalog <url|dir> [--trust <file>] [--sarif <file>] [--format text|sarif]
u6g descriptor resolve <descriptor> --catalog <url|dir>
u6g descriptor sign <descriptor> --key openbao://<mount>/keys/<name>    (BAO_ADDR, BAO_TOKEN)
u6g descriptor sign <descriptor> --key <jwk file>
u6g descriptor verify <descriptor | oci://<registry>/<publisher>/<name>@sha256:<hex>> --trust <file>
            [--plain-http] [--username <user>]    (U6G_REGISTRY_PASSWORD)
u6g descriptor keygen --kid <kid> --out <jwk file>
u6g descriptor diff <old descriptor> <new descriptor>
u6g publish <dir | descriptor> --registry <registry> --catalog <url> --trust <file>
            --key <openbao://<mount>/keys/<name> | jwk file>
            [--sbom <artifact>=<file>]... [--provenance <file>] [--plain-http] [--username <user>]
u6g publisher create <org> --trust-domain <domain> [--mount <transit mount>] [--trust <file>]
            (BAO_ADDR, BAO_TOKEN)
```

The catalog is an AI/ML domain's catalog service by its URL, the catalog as code, or an AI/ML domain's signed
snapshot offline (`--snapshot`, `--snapshot-signature`, `--snapshot-key`), verified before its index is read. A
catalog that builds with findings is refused. Against the service, `lint` asks for each entry and reason code it
needs (`/v1/entries/{ref}`, `/v1/reason-codes/{code}`) and `resolve` resolves each reference
(`/v1/resolve?ref=`). `lint` exits 0 when it finds nothing, 1 with violations, 2 when it cannot run; `resolve`
prints each reference with the kind and digest of its entry, and exits 1 when a reference does not resolve.

## Init: the draft from the functional specification

The functional specification states what the agent is for; it is the contributor's workbook, and [FW] 3.4 has
it follow the tuple specification template: the loop's objectives and, for each capability, its role,
placement, inputs, processing, outputs, configurable parameters and non-functional requirements. The template
here is the toolchain's own (a change request in STATE.md). `u6g descriptor init --template <file>` writes it,
made from the descriptor's schema, so each field of the schema has its row:

| Sheet | Rows |
| --- | --- |
| Guide | how to fill the workbook; init reads the other sheets |
| Agent | the descriptor's fields outside the four capabilities: descriptor, identity, scope, action space, interfaces, operations, deployment groups and migration, policies, model hooks, service tree, ownership, and integrity's bills of materials and requirements |
| Objectives | one row per objective of the loop: KPI, Direction, Target, Window, At-risk margin, Rank |
| MS, AE, DE, ACT | the fields of each capability, by the groups of [FW] 3.4: Role (`tuple.<cap>`), Placement (`deployment.<cap>`), Inputs, Processing and Outputs (`functions.<cap>`, each field in its group), Configurable parameters, Non-functional requirements (`operations.capabilityLatencyP99.<cap>`, `failurePolicy.<cap>`) |

A row of Agent and of the capability sheets holds Group, Field, Value and Description. Field is the path of the
field the row fills: `identity.version`, `functions.ms.sources[0].kind`, `functions.ms.windows.default`. A list
of objects takes one row per field of each item, numbered from 0; a map takes its keys one row each, or the
whole map on one row; a condition, a map, a free object and a list of scalars take one row, whole. Value holds
text, a list or an object in YAML's flow form (`[edge, regional]`, `{cpu: 500m, memory: 512Mi}`), with JSON's
types. Each value is typed by its field: text as written, a whole number, a number, true or false, a list or an
object. The template formats the Value column as text, so a spreadsheet application keeps `3.0` and `1.4.1` as
typed. The Target of an objective is a number, an object (`{min: 0.5, max: 0.9}`) or the moment it is bound
(`instantiation`). Group and Description are there to read; init reads neither.

`u6g descriptor init --from-workbook <file> -o <dir>` writes the agent directory's `descriptor.yaml`, a new
file, which `u6g publish <dir>` then finds:

- Each field is filled from its row alone. A required field the workbook leaves empty is written as null, with
  the comment `# to fill:` and what the field takes; an object it requires is written with its own required
  fields to fill; an optional field left empty stays out. Nothing is filled by a default the contributor has not
  seen ([FW] 9.2), and `u6g descriptor lint` lists what is left: its schema findings on the draft are the fields
  to fill and the two values `sign` writes.
- `identity.functionalSpecification` names the workbook: its path from the agent's directory and the SHA-256
  digest of its bytes. `integrity.contentHash` and `integrity.signature` are null, with the comment
  `# u6g descriptor sign writes it`, on lines of their own where `sign` writes them.
- The fields of each object follow the schema's order; the draft reads back as the value it was made from.
- init prints the number of values from the workbook and each field to fill, by its JSON Pointer.

A workbook that holds anything init cannot place is refused, every problem at once with its sheet and row, and
nothing is written (exit 1): a sheet the template lacks, a header of another form, a field of no form or that
the descriptor lacks, a field on a sheet other than its own, a field the toolchain writes, a field filled twice
or both whole and in parts, a list without one of its items, a value without its field, a value its field's
type refuses, a date or a time (the descriptor writes them as text), an error value, a formula saved without its
value, and a value the schema refuses.

The workbook is read and the template written with Python's standard library (`zipfile` and ElementTree), so
the toolchain takes no new dependency. A part larger than 32 MiB or with a document type declaration is
refused, so no entity can be declared, and expat bounds what remains. The reader takes shared, inline and rich
strings, numbers, booleans and formulas with their values, as spreadsheet applications write them (checked
with copies saved by LibreOffice and openpyxl); a number in a date or time format comes back marked. The template's bytes depend on its content alone.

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
| TEC-04 | techniques and models | Each service of the tree is of the four kinds, and every model served at an endpoint has its model endpoint in the tree, the Analytics Engine's, naming its hook. | [FW] 3.5.15, 3.5.20 |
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
Ed25519 over the two. It verifies with the key the trust store registers under its kid for the descriptor's publisher
(`identity.publisher.org`) in its trust domain (`ownership.trustDomain`), as [FW] 3.5.16 has it: a key of one
publisher verifies no descriptor of another. A trust store is JSON, as the trust domain's key registry holds
the keys: `{"trustDomains": {"<domain>": {"publishers": {"<org>": {"keys": [<JWK>]}}}}}`, each key a JWK of kty
OKP and crv Ed25519.

`sign` writes the two values into the source and leaves every other byte as written. Its key is named as the
specification's forms name a signing key, `openbao://<mount>/keys/<name>`, a key of OpenBao's transit engine,
which signs without the key leaving it: `POST /v1/<mount>/sign/<name>` at `BAO_ADDR` with the token in
`BAO_TOKEN`, as OpenBao's own clients take them; the key's name is the signature's kid. A path names a private JWK
file, for development and tests.

The verification is `u6g.integrity`'s, which the catalog uses when it registers a version and admission will
use before any other check. `verify` takes a file or a published artifact, which it pulls by its digest.

The reference descriptor is signed with a key made for it by `u6g descriptor keygen`, whose public part the
example trust store registers for `unity6g.example` under `example-publisher`. The private part is kept nowhere:
a change to the descriptor is signed with a new key, whose public part replaces the old one in the store.

## Publishers

`u6g publisher create <org> --trust-domain <domain>` is the first step of a contributor's onboarding: the
publisher's identity and its signing key in OpenBao.

| What it makes | Name | What it holds |
| --- | --- | --- |
| the signing key, in the transit engine | `<org>-publisher`, the signature's kid | an Ed25519 key, which stays in OpenBao; a key of that name already there is taken as it is, when it is an Ed25519 key |
| the policy | `u6g-publisher-<org>` | the signing with that key and the reading of its public part |
| the identity, an entity | `publisher-<org>` | the policy, and the metadata of the organization and the trust domain |

It prints the key's reference for `sign`, `openbao://<mount>/keys/<org>-publisher`, and the entry of the trust
domain's key registry: the trust domain, the publisher and its key as a JWK. With `--trust <file>` it writes the
key into a trust store file, as the examples and the lab keep one until the registry holds the keys; a kid the
store holds for the publisher with another key is refused. The signature's kid is the key's name, so a rotated
transit key verifies with its latest version alone until the kids name versions.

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

`u6g publish` takes an agent's directory, whose agent file (`u6g-agent.yaml`) names the descriptor, or which
holds `descriptor.yaml`, or the descriptor itself. It pushes a descriptor that verifies against the trust store to
an OCI registry, speaking the distribution API v1.1 itself, with the token authentication registries such as
Harbor ask for, then registers its version in the catalog. Its artifacts are those ORAS writes, an image manifest
with its artifactType, the empty configuration and its layers, so that ORAS and the registry read them alike.

The descriptor artifact is the specification's form (Section 3.2):
`oci://<registry>/<publisher>/<descriptor-name>@sha256:<hex>`, in the repository of the publisher's organization
and the last part of the descriptor's identity (`example/link-assurance` for `example.link-assurance`), named by
its manifest's digest. The registry is reached over HTTPS, unless `--plain-http` or a URL with its scheme says
otherwise.

| Artifact | artifactType | Layer | Annotations |
| --- | --- | --- | --- |
| the descriptor, tagged with its version | `application/vnd.unity6g.agent-descriptor.v3+json` | the descriptor in RFC 8785's form, of the same media type | its identity, version and content hash |
| its signature, a referrer | `application/vnd.unity6g.agent-descriptor.signature.v1` | the detached JWS, `application/jose` | the content hash and the key |
| each bill of materials, a referrer | `application/spdx+json` | the SPDX document | the artifact it describes |
| the provenance, a referrer | `application/vnd.in-toto+json` | the in-toto statement | the content hash |

Before the descriptor, `u6g publish` signs each logic image the descriptor's deployment names by its digest, as
cosign signs an image with a key (`u6g_cli.descriptor.images`, the format of `u6g_catalog.cosign`; decision log
2026-12-23): the simple-signing payload naming the image's digest and repository, signed with the publisher's
key that `--key` names, a key of OpenBao's transit engine or a JWK file, and added as a layer to the image's
signature manifest, tagged `sha256-<hex>.sig` in the image's repository, its signature in the layer's
annotation `dev.cosignproject.cosign/signature`. Admission verifies it at its fetch with the keys the trust store
registers for the publisher. The key is one the trust store registers for the publisher by its kid, and each
signature verifies with it before it is pushed; each image lies in the registry the descriptor is published
to and is in its repository already, as the build pushes it first. An image signed with the key already is left
as it is, and a signature of another key stands beside the new one. Every image is checked and every signature
made before the first is pushed, so that a refused publication leaves the registry as it found it.

The same descriptor is the same artifact, by the same digest, however it was written. A published version is
immutable: the tag of a version whose content hash differs is refused. A version with build metadata is refused,
as an OCI tag cannot hold it; so is a descriptor of another structure than 3.x, which the media type names. A
referrer already attached is left as it is. A registry without the referrers API is refused. What the toolchain
pulls by digest, a manifest or a blob, it checks against that digest.

## Registration in the catalog

The specification has `u6g publish` register the version in the catalog, and the catalog's interface is
read-only; the register below fills that gap, as the change request of 2026-12-07 in STATE.md's decision log
proposes. The catalog service keeps a register of published versions beside the type catalog, one file for each
version, created once:

```text
PUT /v1/agents/{id}@{version}      {"artifact": "oci://<registry>/<publisher>/<descriptor-name>@sha256:<hex>"}
GET /v1/agents?publisher=&domain=  the registered versions
GET /v1/agents/{id}                its versions, by SemVer's precedence, and the latest
GET /v1/agents/{id}@{version}      the record: identity, version, kind, name, publisher, domain, trust domain,
                                   artifact, content hash, kid, the time of the registration
```

The catalog records a version once it has checked, in this order, and answers with the status of the first
check that fails:

| Check | Refused with |
| --- | --- |
| the identity and the version are of their forms, without build metadata, and the reference is of its form | 400 |
| the reference names a registry the catalog pulls from, one named when the service starts | 422 |
| the register holds no other artifact for the version; the same artifact again is answered as it stands, 200 | 409 |
| the registry answers | 502 |
| the reference resolves to a descriptor artifact by its digest, one layer of the descriptor's media type | 422 |
| the descriptor is valid against its schema, of the identity and version asked for, in its publisher's repository | 422 |
| its content hash and its signature verify against the keys of its trust domain ([FW] 3.5.16) | 422 |
| every catalog reference it makes resolves in this catalog ([FW] 3.6) | 422 |

The full validity rules of [FW] 3.5.18 stay with `lint` before publication and with admission. The catalog pulls
from the platform's registries alone, so that a registration sends no request to a host its caller names, and
anonymously, as a public project of Harbor allows. `python -m u6g_catalog serve --index <index.json> --register
<dir> --trust <file> --registry <host>... [--plain-http <host>]...` runs the service with its register.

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
- Signing keys named `openbao://<mount>/keys/<name>` against a stand-in of OpenBao, and keys named otherwise
  refused.
- Publishers (`tests/test_publisher.py`, against a stand-in of OpenBao, `tests/openbao_standin.py`): the key,
  its policy and its entity, found again by a second run; a descriptor signed through the transit engine verifies
  against the trust store the key was written into, and a key of another publisher does not; a kid held with
  another key refused; names of other forms, a key of another type and a refusing OpenBao refused; the command;
  `test_fw_3_5_16_a_key_verifies_the_descriptors_of_its_publisher_alone` over generated registries.
- Publication against a stand-in of an OCI registry (`tests/oci_standin.py`), which keeps each repository's tags
  and manifests apart: the descriptor artifact in the specification's form and its four referrers, each naming it
  as its subject; a version published once; what an artifact cannot carry; only a descriptor that verifies; the
  registry's token authentication; a registry without the referrers API; what is pulled by digest checked against
  it; `test_fw_3_5_16_a_descriptor_published_however_written_is_one_artifact` over generated orders of keys and
  three ways of writing it.
- Init (`tests/test_descriptor_init.py`): the template has one row for each field a contributor fills, on the
  sheet of its part and in its group, reads back as written, and its bytes depend on its content alone; the blank
  template drafts the 21 required fields to fill and nothing else, which lint's schema check finds with the two
  values sign writes; `test_fw_3_4_the_reference_agents_functional_specification_drafts_its_descriptor`: the
  reference agent's workbook drafts its descriptor, 256 values, which signs and lints clean;
  `test_fw_9_2_a_field_of_the_draft_comes_from_its_row_alone` over workbooks holding generated parts of the
  reference's fields; eighteen refusals, each with its sheet and row and nothing written; cells as spreadsheet
  applications save them, and files that hold no workbook; the command, and `sign` on its draft.
- Registration (`tests/test_registration.py`): a version registered once its checks pass, and the same artifact
  answered as it stands without a pull; each refusal with its status, fourteen cases;
  `test_fw_3_5_19_a_registered_version_is_immutable` over generated sequences of registrations; versions ordered
  by SemVer's precedence; the service's routes; `u6g publish` over TCP against a registry and two catalog
  services, one that registers and one that refuses, with `verify` of the published artifact and `resolve` and
  `lint` against the service.

## What is left for item 0.5

Publication to the lab's registry; kids that name the version of a rotated transit key;
the login of a contributor's pipeline bound to its publisher's entity; the caller's identity on the register's
interface, with the policies of the platform's services.
