"""u6g publisher create <org> --trust-domain <domain>: a contributor's publisher identity and its signing key
in OpenBao (specification, the onboarding of a contributor: its first step; the CLI's table: a publisher
identity and its signing key).

- The signing key is the transit engine's Ed25519 key <org>-publisher, which stays in OpenBao; the descriptor
  toolchain names it openbao://<mount>/keys/<org>-publisher, and its name is the signature's kid. A key of
  that name already there is taken as it is, when it is an Ed25519 key.
- The publisher's identity is OpenBao's entity publisher-<org>, with the policy u6g-publisher-<org>, which
  allows the signing with that key and the reading of its public part, and the metadata of its organization
  and trust domain; the platform's administrator binds the login of the contributor's pipeline to it.
- The entry for the trust domain's key registry is printed: the trust domain, the publisher and its key, a
  JWK. Registering it is the next step of the onboarding; --trust <file> writes it into a trust store file, as
  the examples and the lab keep one until the registry holds the keys.

OpenBao is reached at BAO_ADDR with the token in BAO_TOKEN, a token that may create keys, policies and
entities."""

import argparse
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from u6g.integrity import IntegrityError, TrustStore, okp, public_jwk

from u6g_cli.openbao import OpenBao

ORG = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
TRUST_DOMAIN = re.compile(r"^[a-z0-9]+(?:[._-][a-z0-9]+)*$")


@dataclass(frozen=True)
class Publisher:
    org: str
    trust_domain: str
    key: str
    """The signing key's reference, openbao://<mount>/keys/<name>."""
    version: int
    created: bool
    entry: dict[str, Any]
    """The entry of the trust domain's key registry."""


def policy(mount: str, name: str) -> str:
    """The ACL policy of a publisher: the signing with its key and the reading of its public part."""
    return (
        f'path "{mount}/sign/{name}" {{\n  capabilities = ["update"]\n}}\n'
        f'path "{mount}/keys/{name}" {{\n  capabilities = ["read"]\n}}\n'
    )


def create(bao: OpenBao, org: str, trust_domain: str, mount: str = "transit") -> Publisher:
    if not ORG.match(org):
        raise IntegrityError(f"{org!r} is no organization's name: lower-case words joined by hyphens")
    if not TRUST_DOMAIN.match(trust_domain):
        raise IntegrityError(f"{trust_domain!r} is no trust domain's name")
    name = f"{org}-publisher"
    created = bao.transit_key(mount, name) is None
    if created:
        bao.create_transit_key(mount, name)
    version, key = bao.public_key(mount, name)
    rules = f"u6g-publisher-{org}"
    bao.put_policy(rules, policy(mount, name))
    bao.put_entity(f"publisher-{org}", [rules], {"organization": org, "trustDomain": trust_domain})
    entry = {"trustDomain": trust_domain, "publisher": org, "key": public_jwk(key, name)}
    return Publisher(org, trust_domain, f"openbao://{mount}/keys/{name}", version, created, entry)


def register_in(path: Path, publisher: Publisher) -> bool:
    """Writes the publisher's key into a trust store file, made when absent; False when it holds it
    already."""
    store = TrustStore.load(path) if path.exists() else TrustStore({})
    kid, x, _ = okp(publisher.entry["key"])
    key = Ed25519PublicKey.from_public_bytes(x)
    updated = store.with_key(publisher.trust_domain, publisher.org, kid, key)
    if updated.to_json() == store.to_json():
        return False
    path.write_text(json.dumps(updated.to_json(), indent=2) + "\n")
    return True


def cmd_create(args: argparse.Namespace) -> int:
    done = create(OpenBao.from_environ(), args.org, args.trust_domain, args.mount)
    found = "created" if done.created else "found"
    print(f"{found} the signing key {done.key}, version {done.version}, of the publisher {done.org}")
    print(json.dumps(done.entry))
    if args.trust:
        written = register_in(Path(args.trust), done)
        state = "registered" if written else "already registered"
        print(f"{state} for {done.org} of {done.trust_domain} in {args.trust}")
    return 0


def register(commands: Any) -> None:
    publisher = commands.add_parser("publisher", help="publishers: their identities and signing keys")
    sub = publisher.add_subparsers(dest="publisher_command")
    create_ = sub.add_parser("create", help="a publisher identity and its signing key in OpenBao")
    create_.add_argument("org", help="the publisher's organization, as descriptors name it")
    create_.add_argument("--trust-domain", required=True, help="the trust domain the publisher signs in")
    create_.add_argument("--mount", default="transit", help="the transit engine's mount")
    create_.add_argument("--trust", help="also write the key into this trust store file")
    create_.set_defaults(handler=cmd_create)


__all__ = ["Publisher", "create", "policy", "register", "register_in"]
