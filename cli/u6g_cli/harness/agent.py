"""The agent file of the development kit, u6g-agent.yaml: where an agent's descriptor, runtime
configurations, logic, twin and recorded data are.

The runtime configurations are those the agent host resolves from the descriptor at instantiation (Annex
B); until the agent host resolves them for the kit, the agent file names them. Each logic is named by its
entry point, module:attribute, importable from the agent file's directory; a class is instantiated without
arguments.

    descriptor: <path>                     the descriptor, authoring form
    catalog: <path>                        the type catalog as code
    capabilities:
      <ms|ae|de|act>: { config: <path>, logic: <module:attribute> }
    twin: <module:attribute>               optional: the controller and the sources' closed loop
    replay: <path>                         optional: the recorded data u6g run replays by default

Paths are relative to the agent file. A field that is not one of these, or a required one that is absent,
refuses the agent file with its diagnostic."""

import importlib
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.names import InstanceName

AGENT_FILE = "u6g-agent.yaml"
CAPABILITIES = ("ms", "ae", "de", "act")
FIELDS = frozenset({"descriptor", "catalog", "capabilities", "twin", "replay"})


class AgentError(ValueError):
    """The agent file cannot be used; the message lists every problem found."""


@dataclass(frozen=True)
class Capability:
    name: str
    config: RuntimeConfig
    config_path: Path
    logic: str
    """The entry point of the logic, module:attribute."""


@dataclass(frozen=True)
class Agent:
    path: Path
    descriptor: Mapping[str, Any]
    descriptor_path: Path
    catalog: Path
    capabilities: Mapping[str, Capability]
    twin: str | None
    replay: Path | None

    @property
    def root(self) -> Path:
        return self.path.parent

    @property
    def instance(self) -> str:
        return str(next(iter(self.capabilities.values())).config.instance)

    @property
    def generation(self) -> int:
        return int(next(iter(self.capabilities.values())).config.generation)

    @property
    def trust_domain(self) -> str:
        return str(self.descriptor["ownership"]["trustDomain"])

    @property
    def domain(self) -> str:
        return InstanceName.parse(self.instance).domain

    def load(self, entry: str) -> Any:
        """The object of an entry point of the agent, a class instantiated without arguments."""
        return load_entry(entry, self.root)


def load_entry(entry: str, root: Path) -> Any:
    module_name, _, attribute = entry.partition(":")
    if not module_name or not attribute:
        raise AgentError(f"an entry point is module:attribute: {entry!r} names none")
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    try:
        found = getattr(importlib.import_module(module_name), attribute)
    except (ImportError, AttributeError) as err:
        raise AgentError(f"the entry point {entry} cannot be loaded from {root}: {err}") from err
    return found() if isinstance(found, type) else found


def find_agent(start: Path) -> Path:
    """The agent file: the path given, or the agent file in the directory given."""
    path = start / AGENT_FILE if start.is_dir() else start
    if not path.is_file():
        raise AgentError(f"no agent file at {path}: u6g runs in an agent's directory, or with --agent")
    return path


def load_agent(path: Path) -> Agent:
    path = find_agent(path).resolve()
    data = yaml.safe_load(path.read_text())
    problems: list[str] = []
    if not isinstance(data, dict):
        raise AgentError(f"{path}: the agent file is a mapping")
    for name in sorted(set(data) - FIELDS):
        problems.append(f"{name}: not a field of the agent file")
    for name in ("descriptor", "catalog", "capabilities"):
        if name not in data:
            problems.append(f"{name}: required")
    if problems:
        raise AgentError(f"{path}: " + "; ".join(problems))
    root = path.parent
    descriptor_path = (root / str(data["descriptor"])).resolve()
    catalog = (root / str(data["catalog"])).resolve()
    if not descriptor_path.is_file():
        problems.append(f"descriptor: no file at {descriptor_path}")
    if not catalog.is_dir():
        problems.append(f"catalog: no directory at {catalog}")
    capabilities: dict[str, Capability] = {}
    declared = data["capabilities"]
    if not isinstance(declared, dict) or not declared:
        problems.append("capabilities: a mapping of at least one capability")
        declared = {}
    for name, entry in declared.items():
        if name not in CAPABILITIES:
            problems.append(f"capabilities.{name}: not a capability; one of {', '.join(CAPABILITIES)}")
            continue
        if not isinstance(entry, dict) or set(entry) != {"config", "logic"}:
            problems.append(f"capabilities.{name}: config and logic, and nothing else")
            continue
        config_path = (root / str(entry["config"])).resolve()
        try:
            config = RuntimeConfig.model_validate(yaml.safe_load(config_path.read_text()))
        except FileNotFoundError:
            problems.append(f"capabilities.{name}.config: no file at {config_path}")
            continue
        except ValidationError as err:
            problems.append(
                f"capabilities.{name}.config: {err.error_count()} problems, first: {err.errors()[0]}"
            )
            continue
        if str(config.capability) != name:
            problems.append(f"capabilities.{name}.config: the configuration is of {config.capability}")
        capabilities[name] = Capability(name, config, config_path, str(entry["logic"]))
    instances = {(str(c.config.instance), int(c.config.generation)) for c in capabilities.values()}
    if len(instances) > 1:
        problems.append(
            f"capabilities: the configurations name several instances or generations: {instances}"
        )
    replay = (root / str(data["replay"])).resolve() if "replay" in data else None
    if replay is not None and not replay.is_file():
        problems.append(f"replay: no file at {replay}")
    if problems:
        raise AgentError(f"{path}: " + "; ".join(problems))
    descriptor = yaml.safe_load(descriptor_path.read_text())
    if not isinstance(descriptor, dict):
        raise AgentError(f"{descriptor_path}: a descriptor is a mapping")
    return Agent(
        path=path,
        descriptor=descriptor,
        descriptor_path=descriptor_path,
        catalog=catalog,
        capabilities=dict(sorted(capabilities.items(), key=lambda c: CAPABILITIES.index(c[0]))),
        twin=str(data["twin"]) if "twin" in data else None,
        replay=replay,
    )


__all__ = [
    "AGENT_FILE",
    "CAPABILITIES",
    "Agent",
    "AgentError",
    "Capability",
    "find_agent",
    "load_agent",
    "load_entry",
]
