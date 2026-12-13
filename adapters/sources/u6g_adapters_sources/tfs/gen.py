"""Generate the Python code of monitoring.proto and device.proto beside them: python -m
u6g_adapters_sources.tfs.gen.

The protoc that grpcio-tools bundles and the plugins of mypy-protobuf write each file's _pb2 and _pb2_grpc,
with their type stubs; the import of the messages in the gRPC module is made relative to this package. A test
compares the checked-in modules with a fresh generation."""

import re
import shutil
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROTOS = ("monitoring", "device")
SUFFIXES = ("_pb2.py", "_pb2.pyi", "_pb2_grpc.py", "_pb2_grpc.pyi")
RELATIVE = re.compile(r"^import (monitoring|device)_pb2( as \w+)?$", re.MULTILINE)


def generate(into: Path) -> list[Path]:
    from grpc_tools import protoc

    plugins = Path(sys.executable).parent
    args = [
        "grpc_tools.protoc",
        f"-I{HERE}",
        f"--plugin=protoc-gen-mypy={shutil.which('protoc-gen-mypy', path=str(plugins))}",
        f"--plugin=protoc-gen-mypy_grpc={shutil.which('protoc-gen-mypy_grpc', path=str(plugins))}",
        f"--python_out={into}",
        f"--grpc_python_out={into}",
        f"--mypy_out={into}",
        f"--mypy_grpc_out={into}",
        *(str(HERE / f"{name}.proto") for name in PROTOS),
    ]
    if protoc.main(args) != 0:
        raise SystemExit("gen: protoc failed")
    written = [into / f"{name}{suffix}" for name in PROTOS for suffix in SUFFIXES]
    for path in written:
        text = RELATIVE.sub(r"from . import \1_pb2\2", path.read_text())
        path.write_text(text)
    return written


def main() -> int:
    with tempfile.TemporaryDirectory() as scratch:
        for path in generate(Path(scratch)):
            shutil.copyfile(path, HERE / path.name)
    return 0


if __name__ == "__main__":
    sys.exit(main())
