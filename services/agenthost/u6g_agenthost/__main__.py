"""python -m u6g_agenthost crds [--out <dir>]: writes the custom resource definitions of the agent host, one
file per kind, from u6g_agenthost.crds."""

import argparse
import sys
from pathlib import Path

import yaml

from u6g_agenthost.crds import KINDS, definition, file_name

HEADER = (
    "# Written by python -m u6g_agenthost crds from u6g_agenthost.crds; change that module and write again.\n"
)


def render(kind: str) -> str:
    return HEADER + yaml.safe_dump(definition(kind), sort_keys=False, width=110)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="python -m u6g_agenthost")
    commands = parser.add_subparsers(dest="command", required=True)
    crds = commands.add_parser("crds", help="write the custom resource definitions")
    crds.add_argument("--out", default="crds", help="the directory the definitions are written to")
    args = parser.parse_args(argv)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    for kind in KINDS:
        (out / file_name(kind)).write_text(render(kind))
        print(f"wrote {out / file_name(kind)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
