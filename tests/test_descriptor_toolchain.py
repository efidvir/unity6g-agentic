"""Work item 0.5, the descriptor toolchain (u6g_cli.descriptor): lint, resolve, sign and verify.

- The reference descriptor lints clean against the catalog and the example trust store.
- A mutated corpus, one mutation for each rule, triggers every rule and so every group of [FW] 3.5.18 and the
  schema, with SARIF 2.1.0 output whose results name the rules and the lines at fault.
- Sign and verify round trip: the content hash over the canonical form, the publisher's detached JWS over it,
  the key of the trust domain; a signer of OpenBao's transit engine signs alike.
- [FW] 3.5.16: a descriptor yields one digest however it was written (a property test).
- The catalog from a directory or a signed snapshot; the commands of u6g descriptor."""

import base64
import copy
import json
import random
import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
import rfc8785
import yaml
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from hypothesis import given, settings
from hypothesis import strategies as st
from oci_standin import OciRegistry, SyncAsgi
from u6g_catalog.build import build_index, load
from u6g_catalog.oci import ArtifactReference, Registry, RegistryError
from u6g_catalog.snapshot import archive, keygen
from u6g_catalog.snapshot import sign as sign_snapshot
from u6g_cli.descriptor import (
    CatalogError,
    CatalogView,
    Document,
    IntegrityError,
    LocalSigner,
    TransitSigner,
    TrustStore,
    content_hash,
    lint,
    parse,
    sign,
    verify,
)
from u6g_cli.descriptor.diff import diff
from u6g_cli.descriptor.integrity import (
    b64url,
    canonical_form,
    private_jwk,
    public_jwk,
    sign_detached,
    signer_for,
)
from u6g_cli.descriptor.lint import SCHEMA, every_rule
from u6g_cli.descriptor.publish import (
    CONTENT_HASH,
    DESCRIPTOR,
    PROVENANCE,
    SBOM,
    SIGNATURE,
    PublishError,
    publish,
    repository,
)
from u6g_cli.descriptor.rules import GROUPS, RULES
from u6g_cli.main import main

ROOT = Path(__file__).resolve().parents[1]
REFERENCE = ROOT / "examples" / "contracts" / "descriptor" / "link-assurance.yaml"
TRUST = ROOT / "examples" / "contracts" / "keys" / "publishers.json"
CATALOG = CatalogView.from_directory(ROOT / "catalog")
DOMAIN = "unity6g.example"
KEY = Ed25519PrivateKey.generate()
SIGNER = LocalSigner("example-publisher", KEY)
TEST_TRUST = TrustStore({DOMAIN: {"example": {"example-publisher": KEY.public_key()}}})

INSIGHT_WITH_ACTION = "transport/insight/u6g-test-insight@1.0.0"
ACTION_WITH_COMMANDS = "transport/action/u6g-test-action@1.0.0"


def with_test_entries() -> CatalogView:
    """The catalog with two entries no real catalog holds: an insight type whose payload carries an action and
    an action type whose parameters carry controller commands."""
    entries = dict(CATALOG.entries)
    entries[INSIGHT_WITH_ACTION] = {
        "kind": "InsightType",
        "payload": {"type": "object", "properties": {"actionType": {"type": "string"}}},
    }
    entries[ACTION_WITH_COMMANDS] = {
        "kind": "ActionType",
        "targets": {"objectClass": "mw-link", "parameters": ["transport/param/modulation-profile@1.0.0"]},
        "parameters": {"type": "object", "properties": {"config_rules": {"type": "array"}}},
    }
    return CatalogView(entries, CATALOG.codes, "the test catalog")


TEST_CATALOG = with_test_entries()


def reference() -> dict[str, Any]:
    value: dict[str, Any] = yaml.safe_load(REFERENCE.read_text())
    return value


def signed(value: dict[str, Any]) -> Document:
    return Document(sign(value, SIGNER), {})


# The reference


def test_the_reference_descriptor_lints_clean() -> None:
    report = lint(parse(REFERENCE.read_text(), REFERENCE), CATALOG, TrustStore.load(TRUST))
    assert report.passed, report.text()
    assert report.text() == f"no violation of the schema or of the {len(RULES)} rules"


def test_the_runtime_configurations_pin_the_descriptors_content_hash() -> None:
    digest = content_hash(reference())
    assert digest == reference()["integrity"]["contentHash"]
    for capability in ("ms", "ae", "de", "act"):
        config = yaml.safe_load(
            (ROOT / f"examples/contracts/runtime/runtime-config.{capability}.yaml").read_text()
        )
        assert config["descriptor"]["digest"] == digest, capability


def test_every_group_of_fw_3_5_18_has_its_rules() -> None:
    assert {rule.group for rule, _ in RULES.values()} == set(GROUPS.values())
    assert len(GROUPS) == 13 and all(rule.clause.startswith("[FW]") for rule, _ in RULES.values())


# The mutated corpus


def at(path: list[str | int]) -> Callable[[Any], Any]:
    def walk(value: Any) -> Any:
        for step in path:
            value = value[step]
        return value

    return walk


def change(path: list[str | int], value: Any) -> Callable[[dict[str, Any]], None]:
    def apply(d: dict[str, Any]) -> None:
        at(path[:-1])(d)[path[-1]] = value

    return apply


def drop(path: list[str | int]) -> Callable[[dict[str, Any]], None]:
    def apply(d: dict[str, Any]) -> None:
        del at(path[:-1])(d)[path[-1]]

    return apply


def append(path: list[str | int], value: Any) -> Callable[[dict[str, Any]], None]:
    def apply(d: dict[str, Any]) -> None:
        at(path)(d).append(value)

    return apply


def both(*changes: Callable[[dict[str, Any]], None]) -> Callable[[dict[str, Any]], None]:
    def apply(d: dict[str, Any]) -> None:
        for each in changes:
            each(d)

    return apply


def global_agent(d: dict[str, Any]) -> None:
    d["kind"] = "GlobalAgentDescriptor"
    d["scope"]["domain"] = "inter-domain"


SAFE = "catalog://transport/action/switch-protection@1.0.0"
CORPUS: list[tuple[str, str, Callable[[dict[str, Any]], None]]] = [
    ("SCH-01", "a version that is no semantic version", change(["identity", "version"], "1.4")),
    ("STR-01", "a structure of no supported version", change(["descriptorVersion"], "2.0")),
    ("STR-02", "a global agent descriptor of a domain", change(["kind"], "GlobalAgentDescriptor")),
    ("CMP-01", "an Actuator without a Decision Engine", change(["tuple", "de"], {"mode": "none"})),
    ("CMP-02", "a partial capability without its subset", change(["tuple", "ae"], {"mode": "partial"})),
    ("CMP-03", "a delegation without its provider", change(["tuple", "ms"], {"mode": "delegated"})),
    (
        "CMP-04",
        "an Actuator delegated across domains",
        change(
            ["tuple", "act"],
            {
                "mode": "delegated",
                "provider": {
                    "ref": "agent://ran/act-service",
                    "interface": "catalog://transport/binding/tfs-nbi@2.0.0",
                    "accepted": ">=1.0 <2.0",
                },
            },
        ),
    ),
    ("BEH-01", "a Decision Engine without its function", drop(["functions", "de"])),
    ("BEH-02", "a failure policy without its health cadence", drop(["failurePolicy", "ms", "healthCadence"])),
    (
        "BEH-03",
        "a safe intent outside the action space",
        change(["failurePolicy", "de", "safeIntent", "actionType"], SAFE),
    ),
    ("BEH-04", "a closed-loop agent without objectives", change(["objectives"], [])),
    (
        "BEH-05",
        "a reason code the catalog does not hold",
        append(["functions", "de", "reasonCodes"], "DEC-NOT-THERE"),
    ),
    (
        "CON-01",
        "an observation contract of another flow",
        change(["functions", "ms", "contract"], "catalog://transport/contract/link-forecast@1.0.0"),
    ),
    (
        "CON-02",
        "an insight type carrying an action",
        change(["functions", "ae", "insightTypes", 0, "schema"], f"catalog://{INSIGHT_WITH_ACTION}"),
    ),
    (
        "CON-03",
        "an action type carrying controller commands",
        change(["actionSpace", 1, "actionType"], f"catalog://{ACTION_WITH_COMMANDS}"),
    ),
    ("ACS-01", "an action type twice", lambda d: d["actionSpace"].append(copy.deepcopy(d["actionSpace"][0]))),
    (
        "ACS-02",
        "an action on an object class outside the control scope",
        change(["actionSpace", 0, "targets", "objectClass"], "mw-radio"),
    ),
    (
        "ACS-03",
        "a control scope beyond the observed",
        append(["scope", "control", "objectClasses"], "eth-port"),
    ),
    (
        "ACS-04",
        "an action space without Decision Engine or Actuator",
        both(change(["tuple", "de"], {"mode": "none"}), change(["tuple", "act"], {"mode": "none"})),
    ),
    (
        "CND-01",
        "a precondition on an undeclared metric",
        change(["actionSpace", 0, "preconditions"], [{"all": [{"metric": "rain", "eq": "up"}]}]),
    ),
    ("TIM-01", "a budget outside the class", change(["operations", "loopBudget"], "PT0.5S")),
    ("TIM-02", "an offline agent with an Actuator", change(["operations", "latencyClass"], "offline")),
    ("TIM-03", "a capability without its deployment", drop(["deployment", "ae"])),
    (
        "TIM-04",
        "an entry capability triggered against the mode",
        change(["operations", "mode"], "eventDriven"),
    ),
    (
        "TIM-05",
        "a non-real-time action verified later",
        change(["actionSpace", 0, "verification", "timing"], "deferred"),
    ),
    (
        "MED-01",
        "an envelope path without its envelope",
        change(["actionSpace", 0, "authorization"], "envelope"),
    ),
    ("MED-02", "a retried action that is not idempotent", change(["actionSpace", 1, "idempotent"], False)),
    (
        "MED-03",
        "an Actuator translating with machine learning",
        change(["functions", "act", "technique"], "classicalMl"),
    ),
    ("MED-04", "an open-loop agent executing automatically", change(["tuple", "act"], {"mode": "none"})),
    ("TEC-01", "a twin in the Monitoring System", change(["functions", "ms", "technique"], "digitalTwin")),
    (
        "TEC-02",
        "tools of a deterministic Decision Engine",
        change(["functions", "de", "tools"], ["catalog://transport/metric/rsl@1.2.0"]),
    ),
    ("TEC-03", "a model without its hook", append(["functions", "ae", "models"], "unhooked")),
    (
        "TEC-04",
        "a model served at an endpoint without its model endpoint in the tree",
        change(["modelHooks", 0, "serving"], "kserve"),
    ),
    (
        "EXT-01",
        "an observation flow bound directly",
        append(["interfaces", "flows", 0, "permitted"], "direct"),
    ),
    (
        "EXT-02",
        "a reference the catalog does not hold",
        append(["scope", "observation", "metrics"], "catalog://transport/metric/rsl@9.9.9"),
    ),
    ("EXT-03", "an exposed contract of no flow", change(["interfaces", "exposed", 0, "flow"], "nowhere")),
    ("GLB-01", "a global agent's Actuator on a controller", global_agent),
    (
        "GLB-02",
        "a near-real-time global agent",
        both(
            global_agent,
            change(["operations", "latencyClass"], "nearRealTime"),
            change(["operations", "loopBudget"], "PT0.5S"),
        ),
    ),
    (
        "TMA-01",
        "a tenant's agent without the tenant selector",
        change(["ownership", "stakeholderRole"], "verticalTenant"),
    ),
    ("TMA-02", "a metric no source provides", lambda d: d["functions"]["ms"]["sources"].pop(1)),
    (
        "TMA-03",
        "automatic execution without interpretable logic",
        change(["functions", "de", "interpretable"], False),
    ),
]


@pytest.mark.parametrize(("rule", "what", "mutate"), CORPUS, ids=[f"{r} {w}" for r, w, _ in CORPUS])
def test_each_mutation_triggers_its_rule(
    rule: str, what: str, mutate: Callable[[dict[str, Any]], None]
) -> None:
    value = reference()
    mutate(value)
    report = lint(signed(value), TEST_CATALOG, TEST_TRUST)
    assert rule in {v.rule.id for v in report.violations}, report.text()


MODEL_ENDPOINT = {
    "kind": "modelEndpoint",
    "capability": "ae",
    "contract": "catalog://platform/model-endpoint@1.0.0",
    "hook": "link-fade-forecaster",
}
SERVED = change(["modelHooks", 0, "serving"], "kserve")
ENDPOINTS = [
    (
        "the endpoint of a hook served at one",
        both(SERVED, append(["serviceTree", "services"], MODEL_ENDPOINT)),
        [],
    ),
    (
        "an endpoint of a hook the logic serves",
        append(["serviceTree", "services"], MODEL_ENDPOINT),
        ["the model endpoint names link-fade-forecaster, which is no model hook served at an endpoint"],
    ),
    (
        "an endpoint of another capability",
        both(SERVED, append(["serviceTree", "services"], {**MODEL_ENDPOINT, "capability": "de"})),
        [
            "a model endpoint is a service of the Analytics Engine",
            "the model hook link-fade-forecaster has no model endpoint in the tree",
        ],
    ),
    (
        "two endpoints of one hook",
        both(
            SERVED,
            append(["serviceTree", "services"], MODEL_ENDPOINT),
            append(["serviceTree", "services"], MODEL_ENDPOINT),
        ),
        ["the model hook link-fade-forecaster has its model endpoint already"],
    ),
    (
        "a hook named by a service of another kind",
        lambda d: d["serviceTree"]["services"][3].update(hook="link-fade-forecaster"),
        ["a service of the kind platformService names no model hook"],
    ),
]


@pytest.mark.parametrize(("what", "mutate", "expected"), ENDPOINTS, ids=[w for w, _, _ in ENDPOINTS])
def test_fw_3_5_20_tec_04_gives_each_model_served_at_an_endpoint_one_endpoint_in_the_tree(
    what: str, mutate: Callable[[dict[str, Any]], None], expected: list[str]
) -> None:
    """[FW] 3.5.20: the tree declares one model endpoint, the Analytics Engine's, for each hook served
    outside the logic, and none for a hook the logic serves; no service of another kind names a hook."""
    value = reference()
    mutate(value)
    report = lint(signed(value), TEST_CATALOG, TEST_TRUST)
    assert [v.message for v in report.violations if v.rule.id == "TEC-04"] == expected, report.text()


def test_the_unmutated_reference_resigned_lints_clean_against_the_test_catalog() -> None:
    assert lint(signed(reference()), TEST_CATALOG, TEST_TRUST).passed


def test_a_descriptor_changed_after_signing_fails_its_integrity() -> None:
    value = sign(reference(), SIGNER)
    value["operations"]["loopBudget"] = "PT6S"
    report = lint(Document(value, {}), TEST_CATALOG, TEST_TRUST)
    assert [(v.rule.id, v.pointer) for v in report.violations] == [("INT-01", "/integrity/contentHash")]


def test_the_corpus_triggers_every_rule_and_so_every_group_with_sarif_output() -> None:
    rules = {rule for rule, _, _ in CORPUS} | {"INT-01"}
    assert rules == {r.id for r in every_rule()}, "one mutation for each rule"
    groups: set[str] = set()
    for rule, _, mutate in CORPUS:
        value = reference()
        mutate(value)
        report = lint(signed(value), TEST_CATALOG, TEST_TRUST)
        groups |= report.groups
        log = report.sarif()
        assert log["version"] == "2.1.0" and log["$schema"].endswith("sarif-2.1.0.json")
        run = log["runs"][0]
        driver = run["tool"]["driver"]
        assert [r["id"] for r in driver["rules"]] == [r.id for r in every_rule()]
        assert all(r["properties"]["group"] and r["shortDescription"]["text"] for r in driver["rules"])
        assert run["results"] and all(
            driver["rules"][result["ruleIndex"]]["id"] == result["ruleId"]
            and result["level"] == "error"
            and result["message"]["text"]
            and result["locations"][0]["physicalLocation"]["region"]["startLine"] >= 1
            for result in run["results"]
        )
        assert rule in {result["ruleId"] for result in run["results"]}
    assert groups | {"integrity"} == {*GROUPS.values(), SCHEMA.group}


def test_sarif_names_the_line_and_column_of_each_finding(tmp_path: Path) -> None:
    text = REFERENCE.read_text().replace("  mode: continuous", "  mode: eventDriven")
    path = tmp_path / "descriptor.yaml"
    path.write_text(text)
    report = lint(parse(text, path), CATALOG, TrustStore.load(TRUST))
    lines = text.splitlines()
    found = {v.rule.id: report.document.position(v.pointer) for v in report.violations}
    assert set(found) == {"TIM-04", "INT-01"}
    line, column = found["TIM-04"]
    assert lines[line - 1][column - 1 :].startswith("trigger: periodic")
    result = next(r for r in report.sarif()["runs"][0]["results"] if r["ruleId"] == "TIM-04")
    region = result["locations"][0]["physicalLocation"]["region"]
    assert (region["startLine"], region["startColumn"]) == (line, column)
    assert result["locations"][0]["physicalLocation"]["artifactLocation"]["uri"] == str(path)


# Sign and verify


def test_sign_and_verify_round_trip_with_the_publishers_key() -> None:
    value = sign(reference(), SIGNER)
    assert value["integrity"]["contentHash"] == content_hash(value)
    header, payload, signature = value["integrity"]["signature"].split(".")
    assert payload == "" and json.loads(base64.urlsafe_b64decode(header + "==")) == {
        "alg": "EdDSA",
        "kid": "example-publisher",
    }
    KEY.public_key().verify(
        base64.urlsafe_b64decode(signature + "=="),
        f"{header}.{b64url(value['integrity']['contentHash'].encode())}".encode(),
    )
    assert verify(value, TEST_TRUST) == "example-publisher"


@pytest.mark.parametrize(
    ("spoil", "expected"),
    [
        (lambda v: v["identity"].update(name="Another"), "the content hash is"),
        (
            lambda v: sign(v | {"ownership": {**v["ownership"], "trustDomain": "unity6g.other"}}, SIGNER),
            "holds no keys",
        ),
        (
            lambda v: v["integrity"].update(signature=v["integrity"]["signature"][:-4] + "AAAA"),
            "does not verify",
        ),
        (lambda v: v["integrity"].update(signature="abc.def.ghi"), "whose payload is detached"),
        (lambda v: v.pop("integrity"), "carries no integrity"),
    ],
)
def test_what_fails_verification(spoil: Callable[[dict[str, Any]], Any], expected: str) -> None:
    value = sign(reference(), SIGNER)
    spoiled = spoil(value)
    with pytest.raises(IntegrityError, match=expected):
        verify(spoiled if isinstance(spoiled, dict) and "integrity" in spoiled else value, TEST_TRUST)


def test_a_key_the_trust_domain_does_not_register_or_a_header_with_more_fails() -> None:
    other = LocalSigner("another-key", Ed25519PrivateKey.generate())
    with pytest.raises(IntegrityError, match="registers no key 'another-key'"):
        verify(sign(reference(), other), TEST_TRUST)
    value = sign(reference(), SIGNER)
    digest = value["integrity"]["contentHash"].encode()
    header = b64url(json.dumps({"alg": "EdDSA", "kid": "example-publisher", "b64": False}).encode())
    signature = KEY.sign(f"{header}.{b64url(digest)}".encode())
    value["integrity"]["signature"] = f"{header}..{b64url(signature)}"
    with pytest.raises(IntegrityError, match="header holds"):
        verify(value, TEST_TRUST)


def test_the_canonical_form_leaves_out_the_values_computed_from_it() -> None:
    value = reference()
    form = json.loads(canonical_form(value))
    assert "contentHash" not in form["integrity"] and "signature" not in form["integrity"]
    assert form["integrity"]["sbom"] == value["integrity"]["sbom"]
    assert canonical_form(sign(value, SIGNER)) == canonical_form(value)


def test_a_signer_of_openbaos_transit_engine_signs_alike() -> None:
    """The key named as the specification's forms name a signing key, openbao://<mount>/keys/<name>, at the
    address and with the token of OpenBao's own clients; its name is the signature's kid."""
    seen: list[httpx.Request] = []

    def openbao(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        data = base64.b64decode(json.loads(request.content)["input"])
        encoded = base64.b64encode(KEY.sign(data)).decode()
        return httpx.Response(200, json={"data": {"signature": f"vault:v2:{encoded}", "key_version": 2}})

    environ = {"BAO_ADDR": "http://openbao:8200/", "BAO_TOKEN": "s.token"}
    signer = signer_for("openbao://transit/keys/example-publisher", environ, httpx.MockTransport(openbao))
    assert isinstance(signer, TransitSigner) and signer.kid == "example-publisher"
    value = sign(reference(), signer)
    assert verify(value, TEST_TRUST) == "example-publisher"
    assert str(seen[0].url) == "http://openbao:8200/v1/transit/sign/example-publisher"
    assert seen[0].headers["X-Vault-Token"] == "s.token"
    nested = signer_for("openbao://publishers/transit/keys/k-1", environ, httpx.MockTransport(openbao))
    sign_detached(b"payload", nested)
    assert str(seen[-1].url) == "http://openbao:8200/v1/publishers/transit/sign/k-1"


@pytest.mark.parametrize(
    ("key", "environ", "expected"),
    [
        ("openbao://transit/example-publisher", {"BAO_ADDR": "a", "BAO_TOKEN": "t"}, "no key of the form"),
        ("openbao://transit/keys/example-publisher", {"BAO_ADDR": "http://openbao:8200"}, "BAO_TOKEN"),
        ("openbao://transit/keys/example-publisher", {"BAO_TOKEN": "t"}, "at BAO_ADDR"),
        ("no-such.jwk", {}, "No such file"),
    ],
)
def test_a_key_named_otherwise_is_refused(key: str, environ: dict[str, str], expected: str) -> None:
    with pytest.raises(IntegrityError, match=expected):
        signer_for(key, environ)


@pytest.mark.parametrize(
    ("answer", "expected"),
    [
        (httpx.Response(403, json={"errors": ["permission denied"]}), "OpenBao answered 403"),
        (httpx.Response(200, json={"data": {"signature": "plain"}}), "answered the signature"),
    ],
)
def test_a_transit_engine_that_refuses_fails_the_signing(answer: httpx.Response, expected: str) -> None:
    signer = TransitSigner(
        "k", "http://openbao:8200", "publisher", "t", transport=httpx.MockTransport(lambda _: answer)
    )
    with pytest.raises(IntegrityError, match=expected):
        sign_detached(b"payload", signer)


def test_keys_and_trust_stores_of_another_form_are_refused() -> None:
    with pytest.raises(IntegrityError, match="kty OKP and crv Ed25519"):
        LocalSigner.from_jwk({"kty": "EC", "crv": "P-256", "kid": "k", "x": "a"})
    with pytest.raises(IntegrityError, match="no private part"):
        LocalSigner.from_jwk(public_jwk(KEY.public_key(), "k"))
    assert LocalSigner.from_jwk(private_jwk(KEY, "k")).sign(b"x") == KEY.sign(b"x")
    with pytest.raises(IntegrityError, match="holds trustDomains"):
        TrustStore.parse({"keys": []})
    with pytest.raises(IntegrityError, match="lists no publishers"):
        TrustStore.parse({"trustDomains": {DOMAIN: {}}})
    with pytest.raises(IntegrityError, match=r"the publisher example of unity6g\.example lists no keys"):
        TrustStore.parse({"trustDomains": {DOMAIN: {"publishers": {"example": {"keys": []}}}}})


# [FW] 3.5.16


def shuffled(value: Any, rng: random.Random) -> Any:
    if isinstance(value, dict):
        keys = list(value)
        rng.shuffle(keys)
        return {k: shuffled(value[k], rng) for k in keys}
    if isinstance(value, list):
        return [shuffled(v, rng) for v in value]
    return value


@settings(max_examples=40, deadline=None)
@given(seed=st.integers(0, 2**32 - 1), form=st.sampled_from(["block", "flow", "json", "json-indented"]))
def test_fw_3_5_16_a_descriptor_yields_one_digest_however_it_was_written(seed: int, form: str) -> None:
    """Over generated orders of every object's keys and four ways of writing the descriptor, the content hash
    is the one the publisher signed, and the signature verifies."""
    value = reference()
    rewritten = shuffled(value, random.Random(seed))  # noqa: S311 - an order of keys, no secret
    text = {
        "block": lambda: yaml.safe_dump(rewritten, sort_keys=False, default_flow_style=False),
        "flow": lambda: yaml.safe_dump(rewritten, sort_keys=False, default_flow_style=True, width=60),
        "json": lambda: json.dumps(rewritten),
        "json-indented": lambda: json.dumps(rewritten, indent=3),
    }[form]()
    found = parse(text).value
    assert content_hash(found) == value["integrity"]["contentHash"]
    assert verify(found, TrustStore.load(TRUST)) == "example-publisher"


# The catalog


def test_the_catalog_from_a_signed_snapshot_resolves_offline() -> None:
    catalog = load(ROOT / "catalog")
    snapshot = archive(catalog, build_index(catalog))
    private_pem, public_pem = keygen()
    signature = sign_snapshot(snapshot, private_pem)
    view = CatalogView.from_snapshot(snapshot, signature, public_pem)
    assert view.kind("catalog://transport/metric/rsl@1.2.0") == "Metric"
    assert lint(parse(REFERENCE.read_text()), view, TrustStore.load(TRUST)).passed
    with pytest.raises(CatalogError, match="does not verify"):
        CatalogView.from_snapshot(snapshot + b"\0", signature, public_pem)


def test_a_catalog_with_findings_is_refused(tmp_path: Path) -> None:
    shutil.copytree(ROOT / "catalog", tmp_path / "catalog")
    entry = tmp_path / "catalog/transport/metric/rsl/1.2.0.yaml"
    entry.write_text(
        entry.read_text().replace("transport/source/sdn-telemetry@1.0.0", "transport/source/nothing@1.0.0")
    )
    with pytest.raises(CatalogError, match="findings"):
        CatalogView.from_directory(tmp_path / "catalog")


# The commands


def test_the_commands_of_u6g_descriptor(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path = tmp_path / "descriptor.yaml"
    shutil.copy(REFERENCE, path)
    sarif = tmp_path / "lint.sarif"
    common = ["--catalog", str(ROOT / "catalog")]
    assert main(["descriptor", "lint", str(path), *common, "--trust", str(TRUST), "--sarif", str(sarif)]) == 0
    assert json.loads(sarif.read_text())["runs"][0]["results"] == []
    assert main(["descriptor", "resolve", str(path), *common]) == 0
    resolved = capsys.readouterr().out.splitlines()
    assert resolved[-1].startswith("every reference resolves")
    rsl = CATALOG.records["transport/metric/rsl@1.3.0"]
    assert (
        f"/scope/observation/metrics/0: catalog://transport/metric/rsl@1.3.0 Metric {rsl['digest']}"
        in resolved
    )

    key = tmp_path / "publisher.jwk"
    assert main(["descriptor", "keygen", "--kid", "example-publisher", "--out", str(key)]) == 0
    public = json.loads(capsys.readouterr().out)
    assert key.stat().st_mode & 0o777 == 0o600 and "d" not in public
    trust = tmp_path / "trust.json"
    trust.write_text(json.dumps({"trustDomains": {DOMAIN: {"publishers": {"example": {"keys": [public]}}}}}))
    before = path.read_text()
    path.write_text(before.replace("loopBudget: PT5S", "loopBudget: PT6S"))
    assert main(["descriptor", "lint", str(path), *common, "--trust", str(trust)]) == 1
    printed = capsys.readouterr().out.splitlines()
    assert printed[0].startswith(f"{path}:") and " INT-01 integrity: " in printed[0]
    assert main(["descriptor", "sign", str(path), "--key", str(key)]) == 0
    after = path.read_text()
    changed = [(a, b) for a, b in zip(before.splitlines(), after.splitlines(), strict=True) if a != b]
    assert [a.split(":")[0].strip() for a, _ in changed] == ["loopBudget", "contentHash", "signature"]
    assert main(["descriptor", "verify", str(path), "--trust", str(trust)]) == 0
    assert main(["descriptor", "lint", str(path), *common, "--trust", str(trust), "--format", "sarif"]) == 0
    capsys.readouterr()

    path.write_text(after.replace("rsl@1.3.0", "rsl@9.9.9"))
    assert main(["descriptor", "resolve", str(path), *common]) == 1
    assert main(["descriptor", "lint", str(path)]) == 2
    assert "name the catalog" in capsys.readouterr().err
    assert main(["descriptor", "verify", str(path), "--trust", str(trust)]) == 2


def test_the_design_note_lists_every_rule() -> None:
    text = (ROOT / "docs" / "design" / "descriptor-toolchain.md").read_text()
    missing = [r.id for r in every_rule() if f"| {r.id} | {r.group} | {r.text} | {r.clause} |" not in text]
    assert missing == [], "docs/design/descriptor-toolchain.md lists each rule as lint.every_rule() has it"


# Publication with referrers


def registry_on(
    standin: OciRegistry, repository: str = "example/link-assurance", **credentials: Any
) -> Registry:
    """A client of the stand-in, in process."""
    return Registry("http://registry", repository, transport=SyncAsgi(standin.app), **credentials)


def test_publication_pushes_the_descriptor_and_attaches_its_referrers() -> None:
    """Specification Section 3.2: oci://<registry>/<publisher>/<descriptor-name>@sha256:<hex>, of the media
    type application/vnd.unity6g.agent-descriptor.v3+json, the layer the descriptor in RFC 8785's form."""
    standin = OciRegistry()
    registry = registry_on(standin)
    sboms = {
        "link-assurance-ms": b'{"spdxVersion": "SPDX-2.3", "name": "ms"}',
        "link-assurance-ae": b'{"name": "ae"}',
    }
    done = publish(
        parse(REFERENCE.read_text()), registry, TrustStore.load(TRUST), sboms=sboms, provenance=b"{}"
    )
    assert DESCRIPTOR == "application/vnd.unity6g.agent-descriptor.v3+json"
    assert str(done.artifact) == f"oci://registry/example/link-assurance@{done.subject['digest']}"
    assert done.tag == "registry/example/link-assurance:1.4.2" and not done.kept
    assert ArtifactReference.parse(str(done.artifact)) == done.artifact
    found = registry.manifest("1.4.2")
    assert found is not None and found[0] == done.subject["digest"]
    manifest = found[2]
    assert (
        manifest["artifactType"] == DESCRIPTOR
        and manifest["config"]["mediaType"] == "application/vnd.oci.empty.v1+json"
        and [layer["mediaType"] for layer in manifest["layers"]] == [DESCRIPTOR]
    )
    assert standin.blobs[manifest["layers"][0]["digest"]] == rfc8785.dumps(reference())
    assert manifest["annotations"][CONTENT_HASH] == reference()["integrity"]["contentHash"]
    assert registry.pull_descriptor(done.subject["digest"]) == reference()
    referrers = registry.referrers(done.subject["digest"])
    assert sorted(r["artifactType"] for r in referrers) == sorted([SIGNATURE, SBOM, SBOM, PROVENANCE])
    (signature,) = registry.referrers(done.subject["digest"], SIGNATURE)
    body = json.loads(standin.manifests[signature["digest"]])
    assert body["subject"]["digest"] == done.subject["digest"]
    assert standin.blobs[body["layers"][0]["digest"]].decode() == reference()["integrity"]["signature"]
    assert signature["annotations"]["io.unity6g.key"] == "example-publisher"


def test_a_published_version_is_immutable_and_its_referrers_attached_once() -> None:
    standin = OciRegistry()
    registry = registry_on(standin)
    first = publish(parse(REFERENCE.read_text()), registry, TrustStore.load(TRUST))
    again = publish(parse(json.dumps(reference(), indent=3)), registry, TrustStore.load(TRUST))
    assert again.subject == first.subject and not again.attached and len(again.kept) == 1
    changed = reference()
    changed["operations"]["loopBudget"] = "PT6S"
    with pytest.raises(PublishError, match="is published with the content hash"):
        publish(Document(sign(changed, SIGNER), {}), registry, TEST_TRUST)


@settings(max_examples=25, deadline=None)
@given(seed=st.integers(0, 2**32 - 1), form=st.sampled_from(["block", "flow", "json-indented"]))
def test_fw_3_5_16_a_descriptor_published_however_written_is_one_artifact(seed: int, form: str) -> None:
    """Over generated orders of every object's keys and three ways of writing it, the descriptor is published
    as the same artifact, by the same digest, into a registry of its own each time."""
    rewritten = shuffled(reference(), random.Random(seed))  # noqa: S311 - an order of keys, no secret
    text = {
        "block": lambda: yaml.safe_dump(rewritten, sort_keys=False, default_flow_style=False),
        "flow": lambda: yaml.safe_dump(rewritten, sort_keys=False, default_flow_style=True, width=60),
        "json-indented": lambda: json.dumps(rewritten, indent=3),
    }[form]()
    done = publish(parse(text), registry_on(OciRegistry()), TrustStore.load(TRUST))
    expected = publish(parse(REFERENCE.read_text()), registry_on(OciRegistry()), TrustStore.load(TRUST))
    assert done.artifact == expected.artifact


def test_what_a_descriptor_artifact_cannot_carry() -> None:
    standin = OciRegistry()
    changed = reference()
    changed["operations"]["loopBudget"] = "PT6S"
    with pytest.raises(IntegrityError, match="the content hash is"):
        publish(Document(changed, {}), registry_on(standin), TrustStore.load(TRUST))
    assert standin.manifests == {} and standin.blobs == {}
    with pytest.raises(PublishError, match="is published in example/link-assurance"):
        publish(
            parse(REFERENCE.read_text()),
            registry_on(standin, "descriptors/link-assurance"),
            TrustStore.load(TRUST),
        )
    other = reference()
    other["descriptorVersion"] = "4.0"
    with pytest.raises(PublishError, match=r"of structure 3\.x"):
        publish(Document(sign(other, SIGNER), {}), registry_on(standin), TEST_TRUST)
    build = reference()
    build["identity"]["version"] = "1.4.1+build.7"
    with pytest.raises(PublishError, match="build metadata"):
        publish(Document(sign(build, SIGNER), {}), registry_on(standin), TEST_TRUST)
    assert standin.manifests == {}
    nameless = reference()
    nameless["identity"]["publisher"] = {"org": "Example"}
    with pytest.raises(PublishError, match="no repository name"):
        repository(nameless)
    assert repository(reference()) == "example/link-assurance"


def test_the_registry_s_token_authentication() -> None:
    standin = OciRegistry(credentials=("publisher", "s3cret"))
    document = parse(REFERENCE.read_text())
    registry = registry_on(standin, username="publisher", password="s3cret")  # noqa: S106 - the stand-in's
    assert publish(document, registry, TrustStore.load(TRUST)).attached
    with pytest.raises(RegistryError, match="token service answered 401"):
        publish(document, registry_on(standin), TrustStore.load(TRUST))


def test_a_registry_without_the_referrers_api_is_refused() -> None:
    standin = OciRegistry()
    standin.referrers_api = False
    with pytest.raises(RegistryError, match="no referrers API"):
        publish(parse(REFERENCE.read_text()), registry_on(standin), TrustStore.load(TRUST))
    with pytest.raises(RegistryError, match="no repository name"):
        Registry("http://registry", "Descriptors/Upper")


def test_what_is_pulled_by_digest_is_checked_against_it() -> None:
    standin = OciRegistry()
    registry = registry_on(standin)
    done = publish(parse(REFERENCE.read_text()), registry, TrustStore.load(TRUST))
    manifest = json.loads(standin.manifests[done.subject["digest"]])
    layer = manifest["layers"][0]["digest"]
    standin.blobs[layer] = standin.blobs[layer].replace(b"Wireless", b"Wirelass")
    with pytest.raises(RegistryError, match="other bytes than the blob"):
        registry.pull_descriptor(done.subject["digest"])
    standin.manifests[done.subject["digest"]] += b" "
    with pytest.raises(RegistryError, match="other bytes than the manifest"):
        registry.pull_descriptor(done.subject["digest"])
    (signature,) = registry.referrers(done.subject["digest"], SIGNATURE)
    with pytest.raises(RegistryError, match="no descriptor artifact"):
        registry.pull_descriptor(signature["digest"])
    with pytest.raises(RegistryError, match="holds no manifest"):
        registry.pull_descriptor("sha256:" + "0" * 64)
    with pytest.raises(RegistryError, match="no artifact reference"):
        ArtifactReference.parse("oci://registry/Example/link-assurance@sha256:" + "0" * 64)


# The increment a change requires


def with_exposed(change_: Callable[[dict[str, Any]], Any]) -> dict[str, Any]:
    value = reference()
    change_(value)
    return value


@pytest.mark.parametrize(
    ("what", "mutate", "increment"),
    [
        ("the same content", lambda d: None, "none"),
        ("a longer loop budget", lambda d: d["operations"].update(loopBudget="PT6S"), "patch"),
        ("the contract withdrawn", lambda d: d["interfaces"].update(exposed=[]), "major"),
        (
            "another profile",
            lambda d: d["interfaces"]["exposed"][0].update(profile="link-forecast-v2"),
            "major",
        ),
        (
            "another pattern",
            lambda d: d["interfaces"]["exposed"][0].update(pattern="requestResponse"),
            "major",
        ),
        (
            "a trust domain added",
            lambda d: d["interfaces"]["exposed"][0]["trustDomains"].append("unity6g.other"),
            "minor",
        ),
        (
            "a trust domain withdrawn",
            lambda d: d["interfaces"]["exposed"][0].update(trustDomains=[]),
            "major",
        ),
        (
            "the insight type's next minor version",
            lambda d: d["functions"]["ae"]["insightTypes"][0].update(
                schema="catalog://transport/insight/link-fade-forecast@1.4.0"
            ),
            "minor",
        ),
        (
            "the insight type's next major version",
            lambda d: d["functions"]["ae"]["insightTypes"][0].update(
                schema="catalog://transport/insight/link-fade-forecast@2.0.0"
            ),
            "major",
        ),
        (
            "an insight type carried anew",
            lambda d: d["functions"]["ae"]["insightTypes"].append(
                {"type": "trend", "schema": "catalog://transport/insight/link-trend@1.0.0"}
            ),
            "minor",
        ),
    ],
)
def test_the_increment_each_kind_of_change_requires(
    what: str, mutate: Callable[[dict[str, Any]], Any], increment: str
) -> None:
    change_ = diff(reference(), with_exposed(mutate))
    assert change_.increment == increment, change_.reasons
    assert change_.reasons


def test_a_version_satisfies_the_increment_or_not() -> None:
    assert diff(reference(), reference()).satisfied_by("1.4.0", "1.4.0")
    patch = diff(reference(), with_exposed(lambda d: d["operations"].update(loopBudget="PT6S")))
    assert patch.satisfied_by("1.4.0", "1.4.1") and not patch.satisfied_by("1.4.0", "1.4.0")
    major = diff(reference(), with_exposed(lambda d: d["interfaces"].update(exposed=[])))
    assert major.satisfied_by("1.4.0", "2.0.0") and not major.satisfied_by("1.4.0", "1.5.0")


def test_u6g_descriptor_diff(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    changed = reference()
    changed["interfaces"]["exposed"][0]["trustDomains"].append("unity6g.other")
    new = tmp_path / "new.yaml"
    new.write_text(yaml.safe_dump(changed, sort_keys=False))
    assert main(["descriptor", "diff", str(REFERENCE), str(new)]) == 1
    changed["identity"]["version"] = "1.5.0"
    new.write_text(yaml.safe_dump(changed, sort_keys=False))
    assert main(["descriptor", "diff", str(REFERENCE), str(new)]) == 0
    printed = capsys.readouterr().out.splitlines()
    assert printed[-3:] == [
        "the change requires a minor increment:",
        "  ins-forecast is exposed to the trust domain unity6g.other",
        "1.4.2 to 1.5.0 satisfies it",
    ]


EXPOSED_CHANGES: list[tuple[Callable[[dict[str, Any]], Any], str]] = [
    (lambda d: d["interfaces"].update(exposed=[]), "major"),
    (lambda d: d["interfaces"]["exposed"][0].update(profile="link-forecast-v2"), "major"),
    (lambda d: d["interfaces"]["exposed"][0]["trustDomains"].append("unity6g.other"), "minor"),
]
SCHEMA_CHANGES: list[tuple[Callable[[dict[str, Any]], Any], str]] = [
    (
        lambda d: d["functions"]["ae"]["insightTypes"][0].update(
            schema="catalog://transport/insight/link-fade-forecast@1.4.0"
        ),
        "minor",
    ),
    (
        lambda d: d["functions"]["ae"]["insightTypes"][0].update(
            schema="catalog://transport/insight/link-fade-forecast@2.0.0"
        ),
        "major",
    ),
]


@settings(max_examples=60, deadline=None)
@given(
    budget=st.booleans(),
    exposed_change=st.none() | st.sampled_from(EXPOSED_CHANGES),
    schema_change=st.none() | st.sampled_from(SCHEMA_CHANGES),
)
def test_fw_3_5_19_the_increment_is_the_largest_its_changes_require(
    budget: bool,
    exposed_change: tuple[Callable[[dict[str, Any]], Any], str] | None,
    schema_change: tuple[Callable[[dict[str, Any]], Any], str] | None,
) -> None:
    """Over generated sets of changes to the content and to the exposed contracts, the increment required is
    the largest each change requires, none for the same content, and patch for content alone."""
    value = reference()
    levels = ["none"]
    if budget:
        value["operations"]["loopBudget"] = "PT6S"
        levels.append("patch")
    for chosen in (exposed_change, schema_change):
        if chosen is not None:
            chosen[0](value)
            levels.append(chosen[1])
    order = ["none", "patch", "minor", "major"]
    assert diff(reference(), value).increment == max(levels, key=order.index)
