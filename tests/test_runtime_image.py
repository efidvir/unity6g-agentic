"""Item 1.10, the runtime's image and its entrypoint (runtime/python/Dockerfile, u6g.entrypoint;
docs/design/runtime-process.md).

- The image installs the third-party packages of uv.lock with their hashes and builds the runtime and its
  adapters with the platform's lock of its build backend; its entrypoint is python -m u6g.
- An environment or a configuration refused exits 2, each problem printed; an identity that does not come in
  time exits 1.
- The systems of each capability: a Monitoring System's source adapters and an Actuator's adapter of its
  controller binding from their settings, closed after.
- The process runs until stopped and stops within its grace; a Decision Engine is refused, naming the current
  state of its targets the image gives none of yet."""

import asyncio
import copy
import shutil
import subprocess
import tempfile
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
import yaml
from test_ae_runtime import BASE as AE_BASE
from test_agenthost import CONFIGS
from test_copies import realized, serve, until
from test_runtime_process import Analyst, Plaintext, environ, logic_serving, pinned
from u6g import entrypoint, telemetry
from u6g.authority.v1 import authority_pb2
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.identity import WorkloadIdentity
from u6g.process import VARIABLES, ProcessRefused, read_configuration, read_environment
from u6g_adapters_sources.tfs.component import MonitoringComponent
from u6g_adapters_southbound.tfs import TfsAdapter
from u6g_agenthost.service import Events

ROOT = Path(__file__).resolve().parents[1]
PACKAGES = ("runtime/python", "adapters/sources", "adapters/southbound")


@pytest.fixture
def sockets() -> Iterator[Path]:
    """A directory of a short path, as a socket's path is limited in length."""
    found = Path(tempfile.mkdtemp(prefix="u6g-"))
    try:
        yield found
    finally:
        shutil.rmtree(found)


# The image


def test_the_images_requirements_are_those_of_the_lock() -> None:
    """runtime/python/requirements.lock, which the image installs, follows uv.lock for the two packages of
    adapters and the runtime they take."""
    uv = shutil.which("uv")
    if uv is None:
        pytest.skip("uv is not installed")
    command = [uv, "export", "--frozen", "--no-dev", "--no-emit-workspace"]
    command += ["--package", "u6g-adapters-sources", "--package", "u6g-adapters-southbound"]
    found = subprocess.run(command, capture_output=True, text=True, check=True, cwd=ROOT)  # noqa: S603 - uv, from the PATH

    def pins(text: str) -> list[str]:
        return [line for line in text.splitlines() if line.strip() and not line.strip().startswith("#")]

    assert pins(found.stdout) == pins((ROOT / "runtime" / "python" / "requirements.lock").read_text())


def test_the_images_packages_are_built_with_the_locked_backend() -> None:
    """The image builds the runtime and its two packages of adapters from the repository with the platform's
    lock of its build backend, takes pip's index from its build arguments before each install of a lock, runs
    python -m u6g, and its build context holds what it copies."""
    import tomllib

    from packaging.requirements import Requirement

    lock = (ROOT / "services" / "agenthost" / "build-requirements.lock").read_text()
    blocks = [b for b in lock.split("\n") if b and not b.startswith(("#", " "))]
    pins = {b.split("==")[0]: b.split("==")[1].split()[0] for b in blocks}
    dockerfile = (ROOT / "runtime" / "python" / "Dockerfile").read_text()
    ignore = (ROOT / "runtime" / "python" / "Dockerfile.dockerignore").read_text().splitlines()
    assert "COPY services/agenthost/build-requirements.lock /tmp/build-requirements.lock" in dockerfile
    assert "!services/agenthost/build-requirements.lock" in ignore
    for folder in PACKAGES:
        assert (
            f"COPY {folder} /src/{folder}" in dockerfile
            and f"/src/{folder}" in dockerfile.split("pip wheel")[1]
        )
        assert f"!{folder}" in ignore, folder
        project = tomllib.loads((ROOT / folder / "pyproject.toml").read_text())
        for text in project["build-system"]["requires"]:
            requirement = Requirement(text)
            assert requirement.name in pins, f"{folder} builds with {requirement.name}, which the lock lacks"
            assert pins[requirement.name] in requirement.specifier, f"{folder}: {text}"
    for stage in dockerfile.split("FROM ")[1:]:
        if "--require-hashes" in stage:
            before = stage.split("RUN pip install --require-hashes")[0]
            assert "ARG PIP_INDEX_URL" in before and "ARG PIP_TRUSTED_HOST" in before
    assert 'ENTRYPOINT ["python", "-m", "u6g"]' in dockerfile and "USER 10001" in dockerfile


IMAGE_ONLY = r"""
import importlib, importlib.abc, importlib.machinery, importlib.metadata, importlib.util, json, os, pkgutil
import re, site, sys, sysconfig

locked, packages, scripts, generators = json.loads(sys.argv[1])
roots = [os.path.realpath(folder) for folder in packages.values()]
paths = sysconfig.get_paths()
python = [os.path.realpath(paths[k]) for k in ("stdlib", "platstdlib")]
installed = [os.path.realpath(p) for p in [*site.getsitepackages(), paths["purelib"], paths["platlib"]]]


def norm(name):
    return re.sub(r"[-_.]+", "-", name).lower()


def under(origin, folders):
    return any(origin.startswith(folder + os.sep) for folder in folders)


owner = {}
for dist in importlib.metadata.distributions():
    base = os.path.realpath(dist.locate_file(""))
    for file in dist.files or ():
        owner[os.path.normpath(os.path.join(base, str(file)))] = norm(dist.metadata["Name"])


class Image(importlib.abc.MetaPathFinder):
    # A module the image would lack: neither Python's own, nor one of the image's packages, nor a package of
    # its lock. Raised as the image would raise it, so that an optional import falls back as it would there.
    def find_spec(self, name, path=None, target=None):
        if name.partition(".")[0] in sys.stdlib_module_names:
            return None
        spec = importlib.machinery.PathFinder.find_spec(name, path)
        if spec is None or spec.origin is None:
            return None
        origin = os.path.realpath(spec.origin)
        if under(origin, python) and not under(origin, installed):
            return None
        if under(origin, roots) or owner.get(origin) in locked:
            return None
        raise ModuleNotFoundError(f"No module named {name!r} in the image", name=name)


sys.meta_path.insert(0, Image())
failed = []
for top in packages:
    package = importlib.import_module(top)
    unimported = lambda name: failed.append(f"{name}: the package cannot be imported")
    for found in pkgutil.walk_packages(package.__path__, top + ".", onerror=unimported):
        if any(found.name == g or found.name.startswith(g + ".") for g in generators):
            continue
        try:
            importlib.import_module(found.name)
        except ImportError as err:
            failed.append(f"{found.name}: {err}")
for number, script in enumerate(scripts):
    spec = importlib.util.spec_from_file_location(f"u6g_image_script_{number}", script)
    try:
        spec.loader.exec_module(importlib.util.module_from_spec(spec))
    except ImportError as err:
        failed.append(f"{script}: {err}")
print(json.dumps(failed))
"""

IMAGES = ("runtime/python", "services/agenthost", "services/aiml", "services/faultproxy")
GENERATORS = ["u6g.tools", "u6g_adapters_sources.tfs.gen"]
"""The generators that make gen runs, with the development dependencies."""


@pytest.mark.parametrize("image", IMAGES)
def test_the_modules_of_an_image_import_with_the_packages_of_its_lock_alone(image: str) -> None:
    """An image builds each package of the repository that its packages take, and each module of those
    packages, and each script it copies, imports with Python's own modules, those packages and the packages
    of the image's requirements.lock alone, as in the image: a dependency its packages do not declare is
    missing there. The packages, the lock and the scripts are read from the image's Dockerfile."""
    import json
    import re
    import sys
    import tomllib

    from packaging.requirements import Requirement

    members = {}
    for pattern in tomllib.loads((ROOT / "pyproject.toml").read_text())["tool"]["uv"]["workspace"]["members"]:
        for found_path in ROOT.glob(f"{pattern}/pyproject.toml"):
            name = tomllib.loads(found_path.read_text())["project"]["name"]
            members[name] = found_path.parent.relative_to(ROOT).as_posix()
    dockerfile = (ROOT / image / "Dockerfile").read_text()
    wheel = dockerfile.split("RUN pip wheel")[1].split("\n\n")[0]
    folders = re.findall(r"/src/(\S+)", wheel)
    packages = {}
    for folder in folders:
        project = tomllib.loads((ROOT / folder / "pyproject.toml").read_text())
        for name in project["tool"]["hatch"]["build"]["targets"]["wheel"]["packages"]:
            packages[name] = str(ROOT / folder / name)
        for text in project["project"]["dependencies"]:
            taken = Requirement(text).name
            assert members.get(taken, folders[0]) in folders, f"{folder} takes {taken}, which {image} lacks"
    (lock_path,) = re.findall(r"^COPY (\S+requirements\.lock) /tmp/requirements\.lock$", dockerfile, re.M)
    locked = sorted(
        re.sub(r"[-_.]+", "-", line.split("==")[0]).lower()
        for line in (ROOT / lock_path).read_text().splitlines()
        if line and not line.startswith(("#", " "))
    )
    scripts = [str(ROOT / s) for s in re.findall(r"^COPY (\S+\.py) /opt/u6g/\S+$", dockerfile, re.M)]
    assert folders and packages and locked
    found = subprocess.run(  # noqa: S603 - this interpreter, isolated
        [sys.executable, "-I", "-c", IMAGE_ONLY, json.dumps([locked, packages, scripts, GENERATORS])],
        capture_output=True,
        text=True,
        check=True,
        cwd=ROOT,
    )
    failed = json.loads(found.stdout)
    assert failed == [], "\n".join(failed)


# The entrypoint


@dataclass
class Exported:
    """The export the entrypoint made, as the stand-in of u6g.telemetry records it."""

    asked: list[tuple[str, str, dict[str, Any], float | None]] = field(default_factory=list)
    installed: int = 0
    shutdowns: int = 0

    def exporting(
        self, endpoint: str, service: str, attributes: Mapping[str, Any], *, sampling: float | None = None
    ) -> Any:
        self.asked.append((endpoint, service, dict(attributes), sampling))
        return self

    def install(self, found: Any) -> None:
        self.installed += 1

    def shutdown(self) -> None:
        self.shutdowns += 1


@pytest.fixture
def exported(monkeypatch: pytest.MonkeyPatch) -> Exported:
    """The entrypoint's export, recorded and left unmade: a test installs no provider of its process."""
    found = Exported()
    monkeypatch.setattr(telemetry, "exporting", found.exporting)
    monkeypatch.setattr(telemetry, "install", found.install)
    return found


def test_an_environment_or_a_configuration_refused_exits_2_with_each_problem(
    sockets: Path, exported: Exported
) -> None:
    printed: list[str] = []
    assert entrypoint.run({}, out=printed.append) == 2
    assert printed[0] == "the runtime's environment or configuration: U6G_CONFIG is not set"
    assert len(printed) == len(VARIABLES)
    printed.clear()
    found = environ(sockets, "ae")
    (sockets / "runtime.yaml").write_text(yaml.safe_dump({**AE_BASE, "capability": "de"}))
    assert entrypoint.run(found, out=printed.append) == 2
    assert printed and all(p.startswith("the runtime's environment or configuration: ") for p in printed)
    assert exported.asked == []  # nothing exported for a configuration refused


def test_without_its_identity_in_time_the_process_exits_1_having_exported_to_its_collector(
    sockets: Path, monkeypatch: pytest.MonkeyPatch, exported: Exported
) -> None:
    monkeypatch.setattr(entrypoint, "IDENTITY_S", 0.2)
    found = environ(sockets, "ae", SPIFFE_ENDPOINT_SOCKET=f"unix://{sockets / 'absent.sock'}")
    (sockets / "runtime.yaml").write_text(yaml.safe_dump(AE_BASE))
    assert entrypoint.run(found, out=print) == 1
    ((endpoint, service, attributes, sampling),) = exported.asked
    assert (endpoint, service, sampling) == (
        AE_BASE["telemetry"]["endpoint"],
        "u6g-ae",
        AE_BASE["telemetry"]["sampling"],
    )
    assert attributes["u6g.instance"] == AE_BASE["instance"] and attributes["u6g.capability"] == "ae"
    assert attributes["latency_class"] == AE_BASE["latencyClass"]
    assert (exported.installed, exported.shutdowns) == (1, 1)


def test_the_systems_of_each_capability_hold_its_adapters_made_from_their_settings() -> None:
    telemetry = CONFIGS["ms"]["monitoring"]["sources"][0]
    ms = RuntimeConfig.model_validate(
        {**CONFIGS["ms"], "monitoring": {**CONFIGS["ms"]["monitoring"], "sources": [telemetry]}}
    )
    act = RuntimeConfig.model_validate(CONFIGS["act"])
    ae = RuntimeConfig.model_validate(CONFIGS["ae"])
    identity = WorkloadIdentity("unix:///run/spire/agent.sock")

    async def made() -> list[Any]:
        found = []
        for capability, config in (("ms", ms), ("act", act), ("ae", ae)):
            systems = await entrypoint.systems_of(capability, config, identity)
            found.append(systems)
            await entrypoint.close(systems)
        return found

    ms_systems, act_systems, ae_systems = asyncio.run(made())
    assert isinstance(ms_systems.sources["sdn-telemetry"], MonitoringComponent)
    assert ms_systems.sources["sdn-telemetry"]._nbi.is_closed and ms_systems.credentials.values == {}
    assert isinstance(act_systems.adapter, TfsAdapter) and act_systems.adapter._client.is_closed
    assert ae_systems.sources is None and ae_systems.adapter is None
    assert all(s.identity is identity for s in (ms_systems, act_systems, ae_systems))


def test_the_process_runs_until_stopped_and_stops_within_its_grace(sockets: Path) -> None:
    _, copies = realized()
    events = Events()

    async def scenario() -> tuple[bool, str]:
        host, target = await serve(copies, events)
        try:
            env = read_environment(environ(sockets, "ae"))
            config = copy.deepcopy(AE_BASE)
            config["authority"] = {"address": target, "lease": "PT5S"}
            (sockets / "runtime.yaml").write_text(yaml.safe_dump(config))
            stop = asyncio.Event()
            options = {"retry": (0.01, 0.05), "readiness_s": 0.02}
            identity: Any = Plaintext()
            async with logic_serving(Analyst(), "ae", sockets / "logic.sock", pinned(AE_BASE, models=True)):
                serving = asyncio.ensure_future(
                    entrypoint.serve(
                        env, read_configuration(env), identity, stop, grace_s=2, process_options=options
                    )
                )
                await until(lambda: ready(events) == ["true"])
                stop.set()
                await asyncio.wait_for(serving, 5)
            de_env = read_environment(environ(sockets, "de"))
            decision = {k: v for k, v in CONFIGS["de"]["decision"].items() if k != "stateRead"}
            (sockets / "runtime.yaml").write_text(
                yaml.safe_dump({**CONFIGS["de"], "authority": config["authority"], "decision": decision})
            )
            with pytest.raises(ProcessRefused) as refused:
                await entrypoint.serve(de_env, read_configuration(de_env), identity, asyncio.Event())
            return serving.done(), refused.value.problems[0]
        finally:
            await host.stop(None)

    def ready(found: Events) -> list[str]:
        kept = found.latest.get(("tx-1/example.link-assurance/0042-88e3ed9f", 4), ())
        return [
            str(e.detail["ready"]) for e in kept if e.kind == authority_pb2.RuntimeEvent.READINESS_CHANGED
        ]

    done, problem = asyncio.run(scenario())
    assert done and ready(events) == ["true", "false"]
    assert problem == (
        "a Decision Engine needs the current state of its targets: the site gives none and the configuration"
        " names no Monitoring System to read it from"
    )
