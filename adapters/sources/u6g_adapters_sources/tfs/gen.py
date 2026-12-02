"""Generate the Python code of monitoring.proto beside it: python -m u6g_adapters_sources.tfs.gen.

The protoc that grpcio-tools bundles and the plugins of mypy-protobuf write monitoring_pb2 and
monitoring_pb2_grpc, with their type stubs; the import of the messages in the gRPC module is made relative to
this package. A test compares the checked-in modules with a fresh generation."""

import re
import shutil
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
OUTPUTS = ("monitoring_pb2.py", "monitoring_pb2.pyi", "monitoring_pb2_grpc.py", "monitoring_pb2_grpc.pyi")
RELATIVE = re.compile(r"^import monitoring_pb2( as \w+)?$", re.MULTILINE)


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
        str(HERE / "monitoring.proto"),
    ]
    if protoc.main(args) != 0:
        raise SystemExit("gen: protoc failed")
    written = [into / name for name in OUTPUTS]
    for path in written:
        text = RELATIVE.sub(r"from . import monitoring_pb2\1", path.read_text())
        path.write_text(text)
    return written


def main() -> int:
    with tempfile.TemporaryDirectory() as scratch:
        for path in generate(Path(scratch)):
            shutil.copyfile(path, HERE / path.name)
    return 0


if __name__ == "__main__":
    sys.exit(main())
