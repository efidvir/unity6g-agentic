"""The framework's process in an AI/ML domain (u6g_aiml.process):

python -m u6g_aiml run --config <file>
    serves admission and the registry until SIGTERM or SIGINT
python -m u6g_aiml check --config <file>
    checks the configuration and its files, every problem printed
python -m u6g_aiml chart [--out deploy/charts/u6g-aiml] [--schemas schemas]
    writes the part of the process's chart that follows the code (u6g_aiml.chart)
python -m u6g_aiml admit --request <id> --service <url>
    the step of a request's workflow (u6g_aiml.workflows): has the process at the URL run the request's
    steps; 0 once the request is decided, admitted or refused, 1 otherwise"""

import argparse
import asyncio
import logging
import sys
from pathlib import Path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m u6g_aiml", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name, said in (("run", "serve admission and the registry"), ("check", "check the configuration")):
        command = commands.add_parser(name, help=said)
        command.add_argument("--config", required=True, type=Path, help="the process's configuration")
    chart = commands.add_parser("chart", help="write the chart's part that follows the code")
    chart.add_argument("--out", default="deploy/charts/u6g-aiml", help="the chart's directory")
    chart.add_argument("--schemas", default="schemas", help="the repository's schemas")
    admit = commands.add_parser("admit", help="the step of a request's workflow")
    admit.add_argument("--request", required=True, help="the request's identity")
    admit.add_argument("--service", required=True, help="the URL of the process's HTTP interface")
    args = parser.parse_args(argv)
    if args.command == "admit":
        return asyncio.run(_admit(args.request, args.service))
    if args.command == "chart":
        from u6g_aiml.chart import files

        for path, content in files(Path(args.schemas)).items():
            target = Path(args.out) / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content)
            print(f"wrote {target}")
        return 0
    from u6g_aiml.process import ConfigRefused, load, materials_of, run

    try:
        config = load(args.config)
        materials = materials_of(config)
    except ConfigRefused as err:
        for problem in err.problems:
            print(f"{args.config}: {problem}", file=sys.stderr)
        return 1
    if args.command == "check":
        print(f"{args.config}: the configuration of the AI/ML domain {config.domain} holds")
        return 0
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(run(config, materials))
    return 0


async def _admit(request_id: str, service: str) -> int:
    import httpx

    from u6g_aiml.workflows import step

    async with httpx.AsyncClient(timeout=httpx.Timeout(10.0, read=None)) as client:
        return await step(service, request_id, client)


if __name__ == "__main__":
    sys.exit(main())
