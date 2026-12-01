"""A server of the Redis protocol for the tests that need the state store: Valkey, or Redis where Valkey is
absent, started on a free port with append-only persistence in a directory of its own. Shared by the tests of
the state store layer and of the Decision Engine runtime."""

import os
import shutil
import socket
import subprocess
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager

import pytest

BINARY = shutil.which("valkey-server") or shutil.which("redis-server")


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class Server:
    """A server of the Redis protocol with append-only persistence, in a directory of its own."""

    def __init__(self, directory: str) -> None:
        self.directory = directory
        self.port = _free_port()
        self.process: subprocess.Popen[bytes] | None = None
        self.start()

    @property
    def url(self) -> str:
        return f"redis://127.0.0.1:{self.port}/0"

    def start(self) -> None:
        assert BINARY is not None
        options = ["--port", str(self.port), "--bind", "127.0.0.1", "--dir", self.directory, "--save", ""]
        options += ["--appendonly", "yes", "--appendfsync", "always", "--protected-mode", "no"]
        command = [BINARY, *options]  # the server found on the PATH, with the tests' own options
        self.process = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)  # noqa: S603
        deadline = time.monotonic() + 10
        while True:
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=0.2).close()
                return
            except OSError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.02)

    def stop(self) -> None:
        if self.process is not None:
            self.process.terminate()  # the server writes its append-only file and exits
            self.process.wait(timeout=10)
            self.process = None

    def restart(self) -> None:
        self.stop()
        self.start()


@contextmanager
def running() -> Iterator[Server]:
    """A server for the length of a test module; the module is skipped where no server is installed,
    and fails in the pipeline, which installs one."""
    if BINARY is None:
        if os.environ.get("CI"):
            pytest.fail("the pipeline installs a server of the Redis protocol")
        pytest.skip("no server of the Redis protocol on this machine")
    with tempfile.TemporaryDirectory(prefix="u6g-state-") as directory:
        instance = Server(directory)
        try:
            yield instance
        finally:
            instance.stop()
