"""The commands of the descriptor toolchain:

u6g descriptor lint <descriptor> --catalog <dir> [--trust <file>] [--sarif <file>] [--format text|sarif]
u6g descriptor resolve <descriptor> --catalog <dir>
u6g descriptor sign <descriptor> (--key <jwk file> | --transit <address> --transit-key <name> --kid <kid>)
u6g descriptor verify <descriptor> --trust <file>
u6g descriptor keygen --kid <kid> --out <jwk file>

The catalog is the catalog as code (--catalog) or an AI/ML domain's signed snapshot, offline (--snapshot with
--snapshot-signature and --snapshot-key). lint exits 1 when it finds a violation; sign writes the content hash
and the signature into the descriptor's source, leaving every other byte as written. The transit signer's
token comes from the environment, BAO_TOKEN, as OpenBao's own clients take it."""

import argparse
import json
import os
import re
from pathlib import Path
from typing import Any

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from u6g_cli.descriptor.catalog import CatalogError, CatalogView
from u6g_cli.descriptor.document import DocumentError, load
from u6g_cli.descriptor.integrity import (
    IntegrityError,
    LocalSigner,
    Signer,
    TransitSigner,
    TrustStore,
    private_jwk,
    public_jwk,
    sign,
    verify,
)
from u6g_cli.descriptor.lint import lint
from u6g_cli.descriptor.rules import references

ERRORS = (CatalogError, DocumentError, IntegrityError)


def _catalog(args: argparse.Namespace) -> CatalogView:
    if args.catalog is not None:
        return CatalogView.from_directory(Path(args.catalog))
    if args.snapshot is not None:
        if args.snapshot_signature is None or args.snapshot_key is None:
            raise CatalogError("a snapshot comes with its signature and the AI/ML domain's key")
        signature = json.loads(Path(args.snapshot_signature).read_text())
        return CatalogView.from_snapshot(
            Path(args.snapshot).read_bytes(), signature, Path(args.snapshot_key).read_bytes()
        )
    raise CatalogError("name the catalog: --catalog <dir>, or --snapshot with its signature and key")


def cmd_lint(args: argparse.Namespace) -> int:
    document = load(Path(args.descriptor))
    trust = TrustStore.load(Path(args.trust)) if args.trust else None
    report = lint(document, _catalog(args), trust)
    if args.sarif:
        Path(args.sarif).write_text(json.dumps(report.sarif(), indent=1) + "\n")
    if args.format == "sarif":
        print(json.dumps(report.sarif(), indent=1))
    else:
        print(report.text())
    return 0 if report.passed else 1


def cmd_resolve(args: argparse.Namespace) -> int:
    document = load(Path(args.descriptor))
    catalog = _catalog(args)
    unresolved = 0
    for at, ref in references(document.value):
        entry = catalog.get(ref)
        if entry is None:
            unresolved += 1
            print(f"{at}: {ref} does not resolve")
        else:
            print(f"{at}: {ref} {entry.get('kind')}{' (deprecated)' if entry.get('deprecated') else ''}")
    print(
        f"{unresolved} of the references do not resolve in {catalog.source}"
        if unresolved
        else f"every reference resolves in {catalog.source}"
    )
    return 1 if unresolved else 0


def _signer(args: argparse.Namespace) -> Signer:
    if args.key is not None:
        return LocalSigner.load(Path(args.key))
    if args.transit is not None:
        token = os.environ.get("BAO_TOKEN")
        if not token or not args.transit_key or not args.kid:
            raise IntegrityError("the transit signer takes --transit-key, --kid and the token in BAO_TOKEN")
        return TransitSigner(args.kid, args.transit, args.transit_key, token, mount=args.transit_mount)
    raise IntegrityError("name the key: --key <jwk file>, or --transit <address> with its key")


INTEGRITY_VALUE = (
    r"^(?P<lead>[ \t]*{name}:[ \t]*)(?P<quote>[\"']?)[^\"'\s#]*(?P=quote)(?P<tail>[ \t]*(#.*)?)$"
)


def write_integrity(text: str, signed: dict[str, Any]) -> str:
    """The source with the content hash and the signature written in place, every other byte as it was."""
    integrity = signed["integrity"]
    for name in ("contentHash", "signature"):
        pattern = re.compile(INTEGRITY_VALUE.format(name=name), re.MULTILINE)
        matches = list(pattern.finditer(text))
        if len(matches) != 1:
            raise IntegrityError(
                f"the source writes integrity.{name} on one line of its own, once; found {len(matches)}"
            )
        found = matches[0]
        text = (
            text[: found.start()] + f'{found["lead"]}"{integrity[name]}"{found["tail"]}' + text[found.end() :]
        )
    return text


def cmd_sign(args: argparse.Namespace) -> int:
    path = Path(args.descriptor)
    document = load(path)
    signed = sign(document.value, _signer(args))
    text = write_integrity(path.read_text(), signed)
    out = Path(args.out) if args.out else path
    out.write_text(text)
    print(f"signed {out}: {signed['integrity']['contentHash']}")
    return 0


def cmd_verify(args: argparse.Namespace) -> int:
    document = load(Path(args.descriptor))
    kid = verify(document.value, TrustStore.load(Path(args.trust)))
    print(f"verified: {document.value['integrity']['contentHash']}, signed with {kid}")
    return 0


def cmd_keygen(args: argparse.Namespace) -> int:
    key = Ed25519PrivateKey.generate()
    out = Path(args.out)
    out.touch(mode=0o600, exist_ok=False)
    out.write_text(json.dumps(private_jwk(key, args.kid)) + "\n")
    print(json.dumps(public_jwk(key.public_key(), args.kid)))
    return 0


def register(commands: Any) -> None:
    descriptor = commands.add_parser(
        "descriptor", help="the descriptor toolchain: lint, resolve, sign, verify"
    )
    sub = descriptor.add_subparsers(dest="descriptor_command")

    def catalog_options(parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--catalog", help="the catalog as code, a directory")
        parser.add_argument("--snapshot", help="an AI/ML domain's signed snapshot of its catalog")
        parser.add_argument("--snapshot-signature", help="the snapshot's signature, JSON")
        parser.add_argument("--snapshot-key", help="the AI/ML domain's public key, PEM")

    lint_ = sub.add_parser("lint", help="the schema and the validity rules of [FW] 3.5.18, every violation")
    lint_.add_argument("descriptor")
    catalog_options(lint_)
    lint_.add_argument("--trust", help="the trust store of the publishers' keys, JSON")
    lint_.add_argument("--sarif", help="also write the findings as SARIF 2.1.0 to this file")
    lint_.add_argument("--format", choices=("text", "sarif"), default="text")
    lint_.set_defaults(handler=cmd_lint)

    resolve = sub.add_parser("resolve", help="every catalog reference against a catalog")
    resolve.add_argument("descriptor")
    catalog_options(resolve)
    resolve.set_defaults(handler=cmd_resolve)

    sign_ = sub.add_parser("sign", help="the content hash and the publisher's detached signature")
    sign_.add_argument("descriptor")
    sign_.add_argument("--key", help="a private key, a JWK file (development and tests)")
    sign_.add_argument("--transit", help="OpenBao's address, whose transit engine holds the key")
    sign_.add_argument("--transit-key", help="the transit engine's key")
    sign_.add_argument("--transit-mount", default="transit", help="the transit engine's mount")
    sign_.add_argument("--kid", help="the key's identity in the trust store")
    sign_.add_argument("--out", help="write the signed descriptor here; default: in place")
    sign_.set_defaults(handler=cmd_sign)

    verify_ = sub.add_parser("verify", help="the content hash and the signature against the trust store")
    verify_.add_argument("descriptor")
    verify_.add_argument("--trust", required=True, help="the trust store of the publishers' keys, JSON")
    verify_.set_defaults(handler=cmd_verify)

    keygen = sub.add_parser("keygen", help="a new Ed25519 key, private JWK to a file, public JWK printed")
    keygen.add_argument("--kid", required=True)
    keygen.add_argument("--out", required=True, help="the private key's file, written with mode 0600")
    keygen.set_defaults(handler=cmd_keygen)


__all__ = ["ERRORS", "register", "write_integrity"]
