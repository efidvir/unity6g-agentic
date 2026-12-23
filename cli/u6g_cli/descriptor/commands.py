"""The commands of the descriptor toolchain (specification Section 4.4 and Annex F.13):

u6g descriptor init --from-workbook <file> -o <dir>
u6g descriptor init --template <file>
u6g descriptor lint <descriptor> --catalog <url|dir> [--trust <file>] [--sarif <file>] [--format text|sarif]
u6g descriptor resolve <descriptor> --catalog <url|dir>
u6g descriptor sign <descriptor> --key <openbao://<mount>/keys/<name> | jwk file> [--out <file>]
u6g descriptor verify <descriptor | oci://<registry>/<publisher>/<name>@sha256:<hex>> --trust <file>
u6g descriptor keygen --kid <kid> --out <jwk file>
u6g descriptor diff <old descriptor> <new descriptor>
u6g publish <dir | descriptor> --registry <registry> --catalog <url> --trust <file>
            --key <openbao://<mount>/keys/<name> | jwk file> [--sbom <artifact>=<file>]...

init drafts the descriptor of an agent's directory, its descriptor.yaml, from the agent's functional
specification, a workbook in the template init --template writes; it exits 1 when the workbook holds anything
it cannot place, each with its sheet and row (u6g_cli.descriptor.workbook).

The catalog is an AI/ML domain's catalog service (--catalog <url>), the catalog as code (--catalog <dir>), or
a signed snapshot, offline (--snapshot with --snapshot-signature and --snapshot-key). lint exits 1 when it
finds a violation; resolve prints each reference with its kind and digest; sign writes the content hash and
the signature into the descriptor's source, leaving every other byte as written. A key of OpenBao's transit
engine is reached at BAO_ADDR with the token in BAO_TOKEN, as OpenBao's own clients take them.

u6g publish takes an agent's directory, whose agent file (u6g-agent.yaml) names the descriptor, or which holds
descriptor.yaml, or the descriptor itself. It signs each logic image the descriptor names with the publisher's
key, as cosign signs an image (u6g_cli.descriptor.images), publishes the descriptor in the repository
<publisher>/<descriptor-name> of the registry, https://<registry> unless --plain-http or a URL with its scheme
says otherwise, then registers the version in the catalog."""

import argparse
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

import yaml
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from u6g_catalog.oci import ArtifactReference, Registry, RegistryError, registry_url

from u6g_cli.descriptor.catalog import CatalogError, CatalogService, CatalogView
from u6g_cli.descriptor.diff import diff
from u6g_cli.descriptor.document import DocumentError, load
from u6g_cli.descriptor.images import sign_images
from u6g_cli.descriptor.integrity import (
    IntegrityError,
    TrustStore,
    private_jwk,
    public_jwk,
    sign,
    signer_for,
    verify,
)
from u6g_cli.descriptor.lint import lint
from u6g_cli.descriptor.publish import PublishError, publish, repository
from u6g_cli.descriptor.rules import references
from u6g_cli.descriptor.workbook import InitError, SpecificationError, write_draft, write_template
from u6g_cli.descriptor.xlsx import WorkbookError

ERRORS = (CatalogError, DocumentError, InitError, IntegrityError, PublishError, RegistryError, WorkbookError)
AGENT_FILE = "u6g-agent.yaml"
DESCRIPTOR_FILE = "descriptor.yaml"


def _catalog(args: argparse.Namespace) -> CatalogView:
    if args.catalog is not None:
        return CatalogView.at(args.catalog)
    if args.snapshot is not None:
        if args.snapshot_signature is None or args.snapshot_key is None:
            raise CatalogError("a snapshot comes with its signature and the AI/ML domain's key")
        signature = json.loads(Path(args.snapshot_signature).read_text())
        return CatalogView.from_snapshot(
            Path(args.snapshot).read_bytes(), signature, Path(args.snapshot_key).read_bytes()
        )
    raise CatalogError("name the catalog: --catalog <url|dir>, or --snapshot with its signature and key")


def cmd_init(args: argparse.Namespace) -> int:
    if args.template is not None:
        write_template(Path(args.template))
        print(f"wrote the template of the functional specification to {args.template}")
        return 0
    if args.out is None:
        raise InitError("init takes the agent's directory: --from-workbook <file> -o <dir>")
    try:
        draft, target = write_draft(Path(args.from_workbook), Path(args.out))
    except SpecificationError as err:
        for problem in err.problems:
            print(f"{args.from_workbook}: {problem}", file=sys.stderr)
        count = len(err.problems)
        print(
            f"{count} problem{'s' if count != 1 else ''} in {args.from_workbook}; nothing written",
            file=sys.stderr,
        )
        return 1
    print(
        f"drafted {target} from {args.from_workbook}: {draft.filled} values from the workbook, "
        f"{len(draft.to_fill)} fields to fill"
    )
    for at in draft.to_fill:
        print(f"to fill: {at}")
    return 0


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
        found = catalog.resolve(ref)
        if found is None:
            unresolved += 1
            print(f"{at}: {ref} does not resolve")
        else:
            deprecated = " (deprecated)" if found.get("deprecated") else ""
            print(f"{at}: {ref} {found.get('kind')} {found.get('digest')}{deprecated}")
    print(
        f"{unresolved} of the references do not resolve in {catalog.source}"
        if unresolved
        else f"every reference resolves in {catalog.source}"
    )
    return 1 if unresolved else 0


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
    signed = sign(document.value, signer_for(args.key))
    text = write_integrity(path.read_text(), signed)
    out = Path(args.out) if args.out else path
    out.write_text(text)
    print(f"signed {out}: {signed['integrity']['contentHash']}")
    return 0


def cmd_verify(args: argparse.Namespace) -> int:
    trust = TrustStore.load(Path(args.trust))
    if args.ref.startswith("oci://"):
        reference = ArtifactReference.parse(args.ref)
        url = registry_url(reference.registry, args.plain_http)
        password = os.environ.get("U6G_REGISTRY_PASSWORD") if args.username else None
        with Registry(url, reference.repository, username=args.username, password=password) as registry:
            value = registry.pull_descriptor(reference.digest)
        kid = verify(value, trust)
        print(f"verified {reference}: {value['integrity']['contentHash']}, signed with {kid}")
        return 0
    document = load(Path(args.ref))
    kid = verify(document.value, trust)
    print(f"verified: {document.value['integrity']['contentHash']}, signed with {kid}")
    return 0


def cmd_keygen(args: argparse.Namespace) -> int:
    key = Ed25519PrivateKey.generate()
    out = Path(args.out)
    out.touch(mode=0o600, exist_ok=False)
    out.write_text(json.dumps(private_jwk(key, args.kid)) + "\n")
    print(json.dumps(public_jwk(key.public_key(), args.kid)))
    return 0


def cmd_diff(args: argparse.Namespace) -> int:
    old, new = load(Path(args.old)).value, load(Path(args.new)).value
    change = diff(old, new)
    before, after = str(old["identity"]["version"]), str(new["identity"]["version"])
    required = "no new version" if change.increment == "none" else f"a {change.increment} increment"
    print(f"the change requires {required}:")
    for reason in change.reasons:
        print(f"  {reason}")
    satisfied = change.satisfied_by(before, after)
    print(f"{before} to {after} {'satisfies' if satisfied else 'does not satisfy'} it")
    return 0 if satisfied else 1


def descriptor_in(path: Path) -> Path:
    """The descriptor of an agent's directory: the one its agent file names, or its descriptor.yaml; a file is
    the descriptor itself."""
    if not path.is_dir():
        return path
    agent_file = path / AGENT_FILE
    if agent_file.is_file():
        try:
            named = yaml.safe_load(agent_file.read_text())
        except yaml.YAMLError as err:
            raise PublishError(f"{agent_file}: {err}") from err
        descriptor = named.get("descriptor") if isinstance(named, dict) else None
        if not isinstance(descriptor, str):
            raise PublishError(f"{agent_file} names no descriptor")
        return agent_file.parent / descriptor
    if (path / DESCRIPTOR_FILE).is_file():
        return path / DESCRIPTOR_FILE
    raise PublishError(f"{path} holds neither an agent file {AGENT_FILE} nor {DESCRIPTOR_FILE}")


def cmd_publish(args: argparse.Namespace) -> int:
    document = load(descriptor_in(Path(args.dir)))
    sboms = {}
    for item in args.sbom or []:
        name, _, file = item.partition("=")
        if not name or not file:
            raise PublishError(f"a bill of materials is given as <artifact>=<file>: {item!r}")
        sboms[name] = Path(file).read_bytes()
    provenance = Path(args.provenance).read_bytes() if args.provenance else None
    trust = TrustStore.load(Path(args.trust))
    signer = signer_for(args.key)
    url = args.registry if "://" in args.registry else registry_url(args.registry, args.plain_http)
    password = os.environ.get("U6G_REGISTRY_PASSWORD") if args.username else None
    with Registry(url, repository(document.value), username=args.username, password=password) as registry:
        images = sign_images(document.value, registry, trust, signer)
        done = publish(document, registry, trust, sboms=sboms, provenance=provenance)
    for image in images.signed:
        print(f"signed the image {image}")
    for image in images.kept:
        print(f"the image {image} is signed already")
    print(f"published {done.artifact}, tagged {done.tag}")
    for referrer in done.attached:
        print(f"attached {referrer['artifactType']} {referrer['digest']}")
    for referrer in done.kept:
        print(f"already attached {referrer['artifactType']} {referrer['digest']}")
    identity = document.value["identity"]
    with CatalogService(args.catalog) as catalog:
        added, record = catalog.register(str(identity["id"]), str(identity["version"]), str(done.artifact))
    state = "registered" if added else "already registered"
    print(f"{state} {record['id']}@{record['version']} in {args.catalog} on {record['registered']}")
    return 0


def register(commands: Any) -> None:
    descriptor = commands.add_parser(
        "descriptor", help="the descriptor toolchain: init, lint, resolve, sign, verify, keygen, diff"
    )
    sub = descriptor.add_subparsers(dest="descriptor_command")

    init = sub.add_parser("init", help="a draft of the descriptor from the agent's functional specification")
    source = init.add_mutually_exclusive_group(required=True)
    source.add_argument(
        "--from-workbook",
        metavar="FILE",
        help="the functional specification, a workbook (.xlsx) in the template",
    )
    source.add_argument(
        "--template", metavar="FILE", help="write the template of the functional specification to a new file"
    )
    init.add_argument(
        "-o", "--out", metavar="DIR", help="the agent's directory; the draft is its descriptor.yaml"
    )
    init.set_defaults(handler=cmd_init)

    def catalog_options(parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "--catalog", help="an AI/ML domain's catalog service, a URL, or the catalog as code"
        )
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

    resolve = sub.add_parser("resolve", help="every catalog reference to its kind and digest")
    resolve.add_argument("descriptor")
    catalog_options(resolve)
    resolve.set_defaults(handler=cmd_resolve)

    sign_ = sub.add_parser("sign", help="the content hash and the publisher's detached signature")
    sign_.add_argument("descriptor")
    sign_.add_argument(
        "--key", required=True, help="openbao://<mount>/keys/<name>, or a JWK file (development and tests)"
    )
    sign_.add_argument("--out", help="write the signed descriptor here; default: in place")
    sign_.set_defaults(handler=cmd_sign)

    verify_ = sub.add_parser("verify", help="the content hash and the signature against the trust store")
    verify_.add_argument(
        "ref", help="a descriptor's file, or a published one: oci://<registry>/<repository>@<digest>"
    )
    verify_.add_argument("--trust", required=True, help="the trust store of the publishers' keys, JSON")
    verify_.add_argument("--plain-http", action="store_true", help="reach the registry in plain HTTP")
    verify_.add_argument("--username", help="the registry's user; the password in U6G_REGISTRY_PASSWORD")
    verify_.set_defaults(handler=cmd_verify)

    keygen = sub.add_parser("keygen", help="a new Ed25519 key, private JWK to a file, public JWK printed")
    keygen.add_argument("--kid", required=True)
    keygen.add_argument("--out", required=True, help="the private key's file, written with mode 0600")
    keygen.set_defaults(handler=cmd_keygen)

    diff_ = sub.add_parser("diff", help="the increment of the version a change requires ([FW] 3.5.19)")
    diff_.add_argument("old")
    diff_.add_argument("new")
    diff_.set_defaults(handler=cmd_diff)

    publish_ = commands.add_parser(
        "publish",
        help="the signed descriptor and its referrers to an OCI registry, its version to the catalog",
    )
    publish_.add_argument("dir", help="the agent's directory, or the descriptor")
    publish_.add_argument("--registry", required=True, help="the registry: host[:port], or its URL")
    publish_.add_argument(
        "--catalog", required=True, help="the catalog service that registers the version, a URL"
    )
    publish_.add_argument("--trust", required=True, help="the trust store the signature is verified against")
    publish_.add_argument(
        "--key",
        required=True,
        help="the publisher's key that signs the logic images: openbao://<mount>/keys/<name>, or a JWK file",
    )
    publish_.add_argument("--sbom", action="append", help="<artifact>=<file>, an SPDX bill of materials")
    publish_.add_argument("--provenance", help="the SLSA provenance, an in-toto statement")
    publish_.add_argument("--plain-http", action="store_true", help="reach the registry in plain HTTP")
    publish_.add_argument("--username", help="the registry's user; the password in U6G_REGISTRY_PASSWORD")
    publish_.set_defaults(handler=cmd_publish)


__all__ = ["ERRORS", "descriptor_in", "register", "write_integrity"]
