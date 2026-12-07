"""Work item 0.5, u6g publisher create and the publishers' keys (u6g_cli.publisher, u6g.integrity).

- publisher create makes the publisher's Ed25519 key in OpenBao's transit engine, its policy and its entity,
  and prints the entry of the trust domain's key registry; a second run finds the key and changes nothing.
- A descriptor signed with that key through the transit engine verifies against the trust store it was written
  into.
- What publisher create refuses: names of other forms, a key of another type, OpenBao refusing or unnamed.
- [FW] 3.5.16: a key verifies the descriptors of the publisher it is registered for, and of no other (a
  property test over generated registries)."""

import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from hypothesis import given, settings
from hypothesis import strategies as st
from openbao_standin import OpenBaoStandin
from u6g.integrity import IntegrityError, TrustStore, public_jwk, raw
from u6g_cli.descriptor import LocalSigner, sign, verify
from u6g_cli.descriptor.integrity import signer_for
from u6g_cli.main import main
from u6g_cli.openbao import OpenBao
from u6g_cli.publisher import create, register_in

ROOT = Path(__file__).resolve().parents[1]
REFERENCE = ROOT / "examples" / "contracts" / "descriptor" / "link-assurance.yaml"
DOMAIN = "unity6g.example"
ADDRESS = "http://openbao:8200"


def reference() -> dict[str, Any]:
    value: dict[str, Any] = yaml.safe_load(REFERENCE.read_text())
    return value


def bao(standin: OpenBaoStandin, token: str = "s.token") -> OpenBao:  # noqa: S107 - the stand-in's
    return OpenBao(ADDRESS, token, standin.transport)


def test_publisher_create_makes_the_key_its_policy_and_its_entity() -> None:
    standin = OpenBaoStandin()
    done = create(bao(standin), "example", DOMAIN)
    assert (done.key, done.version, done.created) == ("openbao://transit/keys/example-publisher", 1, True)
    public = standin.keys["example-publisher"][0].public_key()
    assert done.entry == {
        "trustDomain": DOMAIN,
        "publisher": "example",
        "key": public_jwk(public, "example-publisher"),
    }
    assert standin.types["example-publisher"] == "ed25519"
    rules = standin.policies["u6g-publisher-example"]
    assert 'path "transit/sign/example-publisher" {\n  capabilities = ["update"]\n}' in rules
    assert 'path "transit/keys/example-publisher" {\n  capabilities = ["read"]\n}' in rules
    entity = standin.entities["publisher-example"]
    assert entity["policies"] == ["u6g-publisher-example"]
    assert entity["metadata"] == {"organization": "example", "trustDomain": DOMAIN}
    again = create(bao(standin), "example", DOMAIN)
    assert not again.created and again.entry == done.entry and len(standin.keys["example-publisher"]) == 1


def test_a_descriptor_signed_through_the_transit_engine_verifies_against_the_registry_entry(
    tmp_path: Path,
) -> None:
    standin = OpenBaoStandin()
    done = create(bao(standin), "example", DOMAIN)
    trust = tmp_path / "trust.json"
    assert register_in(trust, done) and not register_in(trust, done)
    held = json.loads(trust.read_text())
    assert held == {"trustDomains": {DOMAIN: {"publishers": {"example": {"keys": [done.entry["key"]]}}}}}
    environ = {"BAO_ADDR": ADDRESS, "BAO_TOKEN": "s.token"}
    value = sign(reference(), signer_for(done.key, environ, standin.transport))
    assert verify(value, TrustStore.load(trust)) == "example-publisher"
    other = create(bao(standin), "other", DOMAIN)
    assert register_in(trust, other)
    foreign = sign(reference(), signer_for(other.key, environ, standin.transport))
    with pytest.raises(IntegrityError, match="registers no key 'other-publisher' for the publisher example"):
        verify(foreign, TrustStore.load(trust))


def test_a_kid_held_with_another_key_is_refused(tmp_path: Path) -> None:
    trust = tmp_path / "trust.json"
    stranger = public_jwk(Ed25519PrivateKey.generate().public_key(), "example-publisher")
    trust.write_text(
        json.dumps({"trustDomains": {DOMAIN: {"publishers": {"example": {"keys": [stranger]}}}}})
    )
    done = create(bao(OpenBaoStandin()), "example", DOMAIN)
    with pytest.raises(IntegrityError, match="registers the key example-publisher with another value"):
        register_in(trust, done)
    assert json.loads(trust.read_text())["trustDomains"][DOMAIN]["publishers"]["example"]["keys"] == [
        stranger
    ]


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("an organization of another form", "is no organization's name"),
        ("a trust domain of another form", "is no trust domain's name"),
        ("a key of another type", "is of the type aes256-gcm96; a publisher signs with ed25519"),
        ("OpenBao refusing the token", "OpenBao answered 403 to the reading of the key example-publisher"),
    ],
)
def test_what_publisher_create_refuses(case: str, expected: str) -> None:
    standin = OpenBaoStandin()
    org, domain, token = "example", DOMAIN, "s.token"
    if case == "an organization of another form":
        org = "Example Org"
    elif case == "a trust domain of another form":
        domain = "Unity 6G"
    elif case == "a key of another type":
        standin.keys["example-publisher"] = [Ed25519PrivateKey.generate()]
        standin.types["example-publisher"] = "aes256-gcm96"
    elif case == "OpenBao refusing the token":
        token = "s.other"  # noqa: S105 - a token the stand-in refuses
    with pytest.raises(IntegrityError, match=expected):
        create(bao(standin, token), org, domain)
    assert "u6g-publisher-example" not in standin.policies


def test_the_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    standin = OpenBaoStandin()
    monkeypatch.setattr(OpenBao, "from_environ", classmethod(lambda _cls: bao(standin)))
    trust = tmp_path / "trust.json"
    args = ["publisher", "create", "example", "--trust-domain", DOMAIN, "--trust", str(trust)]
    assert main(args) == 0
    printed = capsys.readouterr().out.splitlines()
    assert (
        printed[0]
        == "created the signing key openbao://transit/keys/example-publisher, version 1, of the publisher "
        "example"
    )
    assert json.loads(printed[1])["key"]["kid"] == "example-publisher"
    assert printed[2] == f"registered for example of {DOMAIN} in {trust}"
    assert main(args) == 0
    printed = capsys.readouterr().out.splitlines()
    assert printed[0].startswith("found the signing key") and printed[2].startswith("already registered")
    monkeypatch.undo()
    monkeypatch.delenv("BAO_ADDR", raising=False)
    assert main(args) == 2
    assert "OpenBao is reached at BAO_ADDR with the token in BAO_TOKEN" in capsys.readouterr().err


# [FW] 3.5.16

POOL = [Ed25519PrivateKey.generate() for _ in range(4)]
ORGS = ["example", "other", "third"]


@settings(max_examples=60, deadline=None)
@given(
    registered=st.dictionaries(
        st.sampled_from(ORGS), st.sets(st.integers(0, len(POOL) - 1), min_size=1), min_size=1
    ),
    signer=st.integers(0, len(POOL) - 1),
    org=st.sampled_from(ORGS),
)
def test_fw_3_5_16_a_key_verifies_the_descriptors_of_its_publisher_alone(
    registered: dict[str, set[int]], signer: int, org: str
) -> None:
    """Over generated registries of a trust domain, each publisher with some keys of a pool under their kids:
    a descriptor of a publisher, signed with a key of the pool, verifies exactly when that key is registered
    for that publisher."""
    trust = TrustStore(
        {
            DOMAIN: {
                o: {f"key-{i}": POOL[i].public_key() for i in sorted(held)} for o, held in registered.items()
            }
        }
    )
    value = reference()
    value["identity"]["publisher"]["org"] = org
    signed = sign(value, LocalSigner(f"key-{signer}", POOL[signer]))
    if signer in registered.get(org, set()):
        assert verify(signed, trust) == f"key-{signer}"
    else:
        with pytest.raises(IntegrityError, match="registers no key"):
            verify(signed, trust)
    assert TrustStore.parse(trust.to_json()).to_json() == trust.to_json()
    assert all(
        raw(TrustStore.parse(trust.to_json()).key(DOMAIN, o, kid)) == raw(key)
        for o, keys in trust.domains[DOMAIN].items()
        for kid, key in keys.items()
    )
