"""The configuration of one capability runtime (guide Annex F.11).

The agent host writes it at realization, one file per capability and generation, and mounts it read-only at
/etc/u6g/runtime.yaml. The runtime reads it once at start and on every change of generation."""

import re
from pathlib import Path

import yaml

from u6g.generated.runtime.runtime_config_schema import RuntimeConfig

CONFIG_PATH = Path("/etc/u6g/runtime.yaml")

_DURATION = re.compile(
    r"^P(?:(?P<weeks>\d+)W)?(?:(?P<days>\d+)D)?"
    r"(?:T(?:(?P<hours>\d+(?:\.\d+)?)H)?(?:(?P<minutes>\d+(?:\.\d+)?)M)?(?:(?P<seconds>\d+(?:\.\d+)?)S)?)?$"
)
_SECONDS = {"weeks": 604800.0, "days": 86400.0, "hours": 3600.0, "minutes": 60.0, "seconds": 1.0}


def duration_seconds(text: str) -> float:
    """The length in seconds of an ISO 8601 duration such as PT2S, PT0.5S or P1DT2H.

    Years and months have no fixed length, so a deadline, a lease or a timer written with them is refused."""
    match = _DURATION.match(text)
    if match is None or text in ("P", "PT"):
        raise ValueError(f"not a duration of fixed length: {text!r}")
    parts = match.groupdict().items()
    return sum(float(value) * _SECONDS[unit] for unit, value in parts if value is not None)


def load_config(path: Path = CONFIG_PATH) -> RuntimeConfig:
    """The runtime configuration at path, validated against its schema."""
    return RuntimeConfig.model_validate(yaml.safe_load(path.read_text()))
