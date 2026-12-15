"""A PostgreSQL server for the tests of the registry's store: a cluster of its own in a temporary directory,
started on a free port with trust authentication on the loopback, fsync off. Where the tests run as root, as
in a development container, the cluster runs as the user postgres. The module of a test is skipped where no
server is installed, and fails in the pipeline, which installs one."""

import glob
import os
import shutil
import socket
import subprocess
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest


def _binaries() -> Path | None:
    found = shutil.which("initdb")
    if found is not None:
        return Path(found).parent
    versions = sorted(glob.glob("/usr/lib/postgresql/*/bin/initdb"), key=lambda p: int(Path(p).parts[-3]))
    return Path(versions[-1]).parent if versions else None


BINARIES = _binaries()


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class Server:
    """A PostgreSQL cluster of its own, the database postgres reached as the user u6g."""

    def __init__(self, directory: str) -> None:
        assert BINARIES is not None
        self.directory = Path(directory)
        self.data = self.directory / "data"
        self.port = _free_port()
        self.as_postgres = os.geteuid() == 0
        if self.as_postgres:
            shutil.chown(self.directory, "postgres")
        self._run("initdb", "-D", str(self.data), "-U", "u6g", "--auth=trust", "-E", "UTF8", "--no-sync")
        self.start()

    @property
    def dsn(self) -> str:
        return f"postgresql://u6g@127.0.0.1:{self.port}/postgres"

    def _run(self, binary: str, *args: str) -> None:
        command = [str(BINARIES / binary), *args]  # type: ignore[operator]
        if self.as_postgres:
            command = ["runuser", "-u", "postgres", "--", *command]
        subprocess.run(command, check=True, capture_output=True)  # noqa: S603 - the tests' own server

    def start(self) -> None:
        options = f"-p {self.port} -k {self.directory} -c listen_addresses=127.0.0.1 -c fsync=off"
        self._run(
            "pg_ctl", "-D", str(self.data), "-o", options, "-w", "-l", str(self.directory / "log"), "start"
        )

    def stop(self) -> None:
        self._run("pg_ctl", "-D", str(self.data), "-m", "fast", "-w", "stop")


@contextmanager
def running() -> Iterator[Server]:
    """A server for the length of a test module."""
    if BINARIES is None:
        if os.environ.get("CI"):
            pytest.fail("the pipeline installs PostgreSQL")
        pytest.skip("no PostgreSQL on this machine")
    with tempfile.TemporaryDirectory(prefix="u6g-pg-") as directory:
        instance = Server(directory)
        try:
            yield instance
        finally:
            instance.stop()
