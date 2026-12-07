"""Entry point of the u6g command line. The commands arrive with their work items (specification Annex F.13):

u6g run --replay <file> [--agent <dir or agent file>] [--state <url>] [--show <kinds>] [--json <file>]
u6g test --conformance [--agent ...] [--replay <file>] [--state <url>] [--json <file>]
u6g agent new --capability <cap> --technique <technique> [--package <name>] [--out <dir>]
u6g descriptor init|lint|resolve|sign|verify|keygen|diff ..., u6g publish (u6g_cli.descriptor.commands)
u6g publisher create <org> --trust-domain <domain> (u6g_cli.publisher)"""

import argparse
import json
import sys
from pathlib import Path

import u6g

from u6g_cli import publisher, templates
from u6g_cli.descriptor import commands as descriptor_commands
from u6g_cli.harness.agent import AgentError, load_agent
from u6g_cli.harness.conformance import conformance
from u6g_cli.harness.replay import ReplayError, load_replay
from u6g_cli.harness.report import KINDS
from u6g_cli.harness.run import Options, run_agent
from u6g_cli.harness.store import NoStore

SHOWN = ("emitted:insight", "emitted:intent", "emitted:outcome", "suppressed", "failed", "fault")
"""What u6g run prints by default: every emitted document but the observations, every suppressed output,
failure and fault; the refusals and the events are counted in the summary."""


def _replay_path(given: str | None, named: Path | None) -> Path:
    if given is not None:
        return Path(given)
    if named is None:
        raise AgentError("no replay: give --replay, or name one in the agent file")
    return named


def cmd_run(args: argparse.Namespace) -> int:
    agent = load_agent(Path(args.agent))
    replay = load_replay(_replay_path(args.replay, agent.replay))
    done = run_agent(agent, replay, Options(state=args.state))
    shown = set(SHOWN)
    if args.show:
        listed = {s.strip() for s in args.show.split(",") if s.strip()}
        shown = set(KINDS) | {f"emitted:{f}" for f in ("observation", "insight", "intent", "outcome")}
        if "all" not in listed:
            shown = listed
    done.report.write(sys.stdout, capabilities=list(agent.capabilities), show=shown)
    print(f"ran {done.report.span_s:g} s of the replay's clock in {done.seconds:.2f} s")
    if args.json:
        Path(args.json).write_text(json.dumps(done.report.to_json(list(agent.capabilities)), indent=1))
    return 0


def cmd_test(args: argparse.Namespace) -> int:
    if not args.conformance:
        print("u6g test runs local conformance: u6g test --conformance", file=sys.stderr)
        return 2
    agent = load_agent(Path(args.agent))
    replay = load_replay(_replay_path(args.replay, agent.replay))
    result = conformance(agent, replay, state=args.state)
    for check in result.checks:
        print(check.line())
    passed = sum(c.passed for c in result.checks)
    print(
        f"{passed} of {len(result.checks)} checks pass: {'conformant' if result.passed else 'not conformant'}"
    )
    if args.json:
        found = [
            {"group": c.group, "name": c.name, "passed": c.passed, "detail": c.detail} for c in result.checks
        ]
        Path(args.json).write_text(json.dumps({"passed": result.passed, "checks": found}, indent=1))
    return 0 if result.passed else 1


def cmd_agent_new(args: argparse.Namespace) -> int:
    written = templates.write(args.capability, args.technique, Path(args.out), args.package)
    for path in written:
        print(f"wrote {path}")
    print(f"declare it in the agent file: capabilities.{args.capability}.logic: {templates.entry(args)}")
    return 0


def parser() -> argparse.ArgumentParser:
    made = argparse.ArgumentParser(prog="u6g", description="UNITY-6G agentic framework command line")
    made.add_argument("--version", action="version", version=f"u6g {u6g.__version__}")
    commands = made.add_subparsers(dest="command")

    run = commands.add_parser("run", help="run an agent's logic under the real runtime on recorded inputs")
    run.add_argument("--replay", help="the recorded inputs, JSON lines; default: the agent file's replay")
    run.add_argument("--agent", default=".", help="the agent's directory or agent file (u6g-agent.yaml)")
    run.add_argument("--state", help="the state store's address; default: a local server for the run")
    run.add_argument("--show", help=f"what to print, of {', '.join(KINDS)}, emitted:<flow>, or all")
    run.add_argument("--json", help="also write the whole report to this file")
    run.set_defaults(handler=cmd_run)

    test = commands.add_parser("test", help="local conformance of one agent")
    test.add_argument("--conformance", action="store_true", help="run the local conformance checks")
    test.add_argument("--agent", default=".", help="the agent's directory or agent file (u6g-agent.yaml)")
    test.add_argument("--replay", help="the recorded inputs; default: the agent file's replay")
    test.add_argument("--state", help="the state store's address; default: a local server for each run")
    test.add_argument("--json", help="also write the checks to this file")
    test.set_defaults(handler=cmd_test)

    agents = commands.add_parser("agent", help="agents in the development kit")
    agent_commands = agents.add_subparsers(dest="agent_command")
    new = agent_commands.add_parser("new", help="the template of a capability's logic for a technique")
    new.add_argument("--capability", required=True, choices=templates.CAPABILITIES)
    new.add_argument("--technique", required=True, choices=templates.TECHNIQUES)
    new.add_argument("--package", default="agent_logic", help="the package the logic is written in")
    new.add_argument("--out", default=".", help="the directory the package is written in")
    new.set_defaults(handler=cmd_agent_new)

    descriptor_commands.register(commands)
    publisher.register(commands)
    return made


def main(argv: list[str] | None = None) -> int:
    made = parser()
    args = made.parse_args(argv)
    handler = getattr(args, "handler", None)
    if handler is None:
        made.print_help()
        return 0
    try:
        code: int = handler(args)
    except (AgentError, ReplayError, NoStore, templates.TemplateError, *descriptor_commands.ERRORS) as err:
        print(f"u6g: {err}", file=sys.stderr)
        return 2
    return code


if __name__ == "__main__":
    sys.exit(main())
