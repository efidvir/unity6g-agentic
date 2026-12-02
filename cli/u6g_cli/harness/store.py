"""The state store of a run: a server of the Redis protocol given by its address, or one the harness starts on
a free local port for the length of the run, without persistence. The runtimes keep their counters, limits
and transactions there exactly as in a deployment: the scripts of Annex F.8 run on the server."""

import shutil
import socket
import subprocess
import tempfile
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from typing import cast

from u6g.names import InstanceName
from u6g.state import StateStore
from valkey.asyncio import Valkey

from u6g_cli.harness.clock import Tracked, VirtualTime

SERVERS = ("valkey-server", "redis-server")


class NoStore(RuntimeError):
    """No state store: none given and no server of the Redis protocol installed."""


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


@contextmanager
def local_server() -> Iterator[str]:
    """A server of the Redis protocol on a free local port, in a directory of its own; its address."""
    binary = next((found for name in SERVERS if (found := shutil.which(name)) is not None), None)
    if binary is None:
        raise NoStore("the harness needs a state store: install valkey-server, or give --state <url>")
    with tempfile.TemporaryDirectory(prefix="u6g-run-") as directory:
        port = _free_port()
        options = ["--port", str(port), "--bind", "127.0.0.1", "--dir", directory, "--save", ""]
        options += ["--appendonly", "no", "--protected-mode", "no"]
        process = subprocess.Popen(  # noqa: S603 - the server found on the PATH, with the harness's options
            [binary, *options], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
        try:
            deadline = time.monotonic() + 10
            while True:
                try:
                    socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
                    break
                except OSError:
                    if time.monotonic() > deadline or process.poll() is not None:
                        raise NoStore(f"{binary} did not start on port {port}") from None
                    time.sleep(0.02)
            yield f"redis://127.0.0.1:{port}/0"
        finally:
            process.terminate()
            process.wait(timeout=10)


def run_prefix(instance: str) -> str:
    """A key space of its own for each run: the instance's prefix of Annex F.8 with the run's mark."""
    name = InstanceName.parse(instance)
    return f"u6g:{name.domain}:{name.resource_name}-run{uuid.uuid4().hex[:8]}:"


async def open_store(url: str, prefix: str, time: VirtualTime) -> StateStore:
    """The state store of the run, its calls tracked as real input and output on the virtual clock."""
    store = StateStore(cast(Valkey, Tracked(Valkey.from_url(url), time)), prefix)
    await store.load()
    return store


__all__ = ["SERVERS", "NoStore", "local_server", "open_store", "run_prefix"]
