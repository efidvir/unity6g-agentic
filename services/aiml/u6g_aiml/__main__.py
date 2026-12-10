"""python -m u6g_aiml run --config <file>: the framework's process in an AI/ML domain (u6g_aiml.process);
python -m u6g_aiml check --config <file>: the configuration and its files checked, every problem printed."""

import argparse
import asyncio
import logging
import sys
from pathlib import Path

from u6g_aiml.process import ConfigRefused, load, materials_of, run


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m u6g_aiml")
    parser.add_argument("command", choices=["run", "check"])
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args(argv)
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


if __name__ == "__main__":
    sys.exit(main())
