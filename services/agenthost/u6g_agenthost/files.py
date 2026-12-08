"""Systems the agent host reads from files its pod mounts, where the site has no service for them yet:

- the admitted descriptors, each the file sha256-<hex>.yaml by the digest of its reference, standing for the
  OCI registry (u6g_agenthost.ports.Descriptors);
- for development, the placements of the instantiations, each the file <resource name>-g<generation>.yaml in
  the form of schemas/agenthost/placement.schema.json, where the agent host's own feasibility answers do not
  fix them (u6g_agenthost.ports.Placements).

A file is read when it is asked for, so a file added while the agent host runs is found; a file that cannot be
read or does not hold what it should refuses the request with its problem (FileRefused)."""

import re
from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError
from u6g.generated.agenthost.placement_schema import AgentHostPlacement
from u6g.names import InstanceName

from u6g_agenthost.configuration import Placement

DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")


class FileRefused(LookupError):
    """A file that is missing or does not hold what it should."""


class DirectoryDescriptors:
    """The admitted descriptors in a directory, by the digest of their reference."""

    def __init__(self, path: Path) -> None:
        self.path = path

    async def fetch(self, reference: str) -> dict[str, Any]:
        digest = reference.rpartition("@")[2]
        if DIGEST.match(digest) is None:
            raise FileRefused(f"{reference} names no digest")
        file = self.path / f"{digest.replace(':', '-')}.yaml"
        if not file.is_file():
            raise FileRefused(f"the directory {self.path} holds no descriptor {digest}")
        try:
            found = yaml.safe_load(file.read_text())
        except (OSError, UnicodeDecodeError, yaml.YAMLError) as err:
            raise FileRefused(f"{file}: {err}") from err
        if not isinstance(found, dict):
            raise FileRefused(f"{file} holds no descriptor")
        return found


class DirectoryPlacements:
    """The placements fixed, by instance and generation; none where the directory holds no file of them."""

    def __init__(self, path: Path) -> None:
        self.path = path

    async def fixed(self, instance: str, generation: int) -> Placement | None:
        file = self.path / f"{InstanceName.parse(instance).resource_name}-g{generation}.yaml"
        if not file.is_file():
            return None
        try:
            found = AgentHostPlacement.model_validate(yaml.safe_load(file.read_text()))
        except (OSError, UnicodeDecodeError, ValidationError, yaml.YAMLError) as err:
            raise FileRefused(f"{file}: {err}") from err
        return Placement(
            latency_class=found.latency_class,
            deadlines={str(capability): deadline for capability, deadline in found.deadlines.items()},
            mediation_deadline=found.mediation_deadline,
            transport=dict(found.transport),
            budget=found.budget,
            tiers={str(capability): str(tier) for capability, tier in found.tiers.items()},
        )
