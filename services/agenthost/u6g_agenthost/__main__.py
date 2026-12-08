"""The agent host's commands:

python -m u6g_agenthost run [--config /etc/u6g/agenthost.yaml]
    runs the agent host (u6g_agenthost.process) until SIGTERM or SIGINT; exit status 2 where its
    configuration is refused, each problem printed
python -m u6g_agenthost crds [--out <dir>]
    writes the agent host's custom resource definitions, one file per kind, from u6g_agenthost.crds"""

import argparse
import sys
from pathlib import Path

import yaml

from u6g_agenthost.crds import KINDS, definition, file_name

CONFIG = Path("/etc/u6g/agenthost.yaml")

HEADER = (
    "# Written by python -m u6g_agenthost crds from u6g_agenthost.crds; change that module and write again.\n"
)


def render(kind: str) -> str:
    return HEADER + yaml.safe_dump(definition(kind), sort_keys=False, width=110)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="python -m u6g_agenthost")
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("run", help="run the agent host")
    serve.add_argument("--config", type=Path, default=CONFIG, help="the agent host's configuration")
    crds = commands.add_parser("crds", help="write the custom resource definitions")
    crds.add_argument("--out", default="crds", help="the directory the definitions are written to")
    args = parser.parse_args(argv)
    if args.command == "run":
        from u6g_agenthost.process import run

        return run(args.config)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    for kind in KINDS:
        (out / file_name(kind)).write_text(render(kind))
        print(f"wrote {out / file_name(kind)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
