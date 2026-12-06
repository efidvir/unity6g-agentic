"""Runs the fault proxy: python -m u6g_faultproxy <settings.yaml>.

One process serves the proxy and its administration port (settings.py names every field); the faults armed and
the log live in the process and go with it."""

import argparse
import asyncio
import logging
import socket
import sys
from pathlib import Path

import httpx
import uvicorn

from u6g_faultproxy.app import Dispatch, Proxy, admin_app
from u6g_faultproxy.faults import FaultTable
from u6g_faultproxy.settings import Settings, load_settings

GRACE_S = 5
"""How long a stop waits for requests in progress, held ones among them."""


def bind(address: tuple[str, int]) -> socket.socket:
    host, port = address
    family = socket.AF_INET6 if ":" in host else socket.AF_INET
    listener = socket.socket(family, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind((host, port))
    listener.set_inheritable(True)
    return listener


def server(
    settings: Settings, client: httpx.AsyncClient, table: FaultTable, admin_port: int
) -> uvicorn.Server:
    """The server of both ports, its application dispatching on the port a request arrived at."""
    app = Dispatch(Proxy(settings, table, client), admin_app(table), admin_port)
    config = uvicorn.Config(app, lifespan="off", log_level="info", timeout_graceful_shutdown=GRACE_S)
    return uvicorn.Server(config)


def upstream_client(settings: Settings) -> httpx.AsyncClient:
    """The client of the controller. Each of its requests waits for the controller as long as the settings
    allow, connecting, sending and reading alike: httpx's own default of 5 s would answer a slower controller
    504 while it goes on with the request."""
    return httpx.AsyncClient(
        base_url=settings.upstream, follow_redirects=False, timeout=settings.upstream_timeout_s
    )


async def serve(settings: Settings) -> None:
    listeners = [bind(settings.listen), bind(settings.admin)]
    admin_port = int(listeners[1].getsockname()[1])
    table = FaultTable()
    async with upstream_client(settings) as client:
        await server(settings, client, table, admin_port).serve(sockets=listeners)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="u6g_faultproxy", description=__doc__)
    parser.add_argument("settings", type=Path, help="the settings, a YAML file")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        settings = load_settings(args.settings.read_text(encoding="utf-8"), args.settings.parent)
    except (OSError, ValueError) as err:
        print(f"u6g_faultproxy: {err}", file=sys.stderr)
        return 2
    asyncio.run(serve(settings))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
