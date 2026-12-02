"""The settings of the fault proxy, from a YAML file; every field is required.

upstream                the controller's northbound interface, http://nbiservice.u6g-tfs.svc.cluster.local:8080
listen                  host:port of the proxy, where the Actuators' adapters connect
admin                   host:port of the administration port, where faults are armed and the log read
release                 the controller's release whose interface the build carries, such as 7.0.0
bindingEntry            the catalog's entry of the controller binding, such as
                        catalog/transport/binding/tfs-nbi/2.0.0.yaml: the proxy reports the release only
                        where it lies within the versions the binding accepts, and refuses to start otherwise
buildInfo               the directory of the mounted ConfigMap tfs-build-info
buildComponent          the component whose image revision the version path reports, nbi
upstreamTimeoutSeconds  how long a forwarded request waits for the controller, after which it is answered
                        504"""

import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from u6g.act.adapter import VersionRange

FIELDS = (
    "upstream",
    "listen",
    "admin",
    "release",
    "bindingEntry",
    "buildInfo",
    "buildComponent",
    "upstreamTimeoutSeconds",
)


@dataclass(frozen=True)
class Binding:
    """The controller binding as the catalog's entry declares it."""

    reference: str
    """<id>@<version>, such as transport/binding/tfs-nbi@2.0.0."""
    controller: str
    interface: str
    versions: VersionRange


@dataclass(frozen=True)
class Settings:
    upstream: str
    listen: tuple[str, int]
    admin: tuple[str, int]
    release: str
    binding: Binding
    build_info: Path
    build_component: str
    upstream_timeout_s: float


def read_binding(path: Path) -> Binding:
    """The binding's entry of the catalog; ValueError where it is no controller binding."""
    data: Any = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or data.get("kind") != "ControllerBinding":
        raise ValueError(f"{path} holds no ControllerBinding")
    missing = [f for f in ("id", "version", "controller", "interface", "versions") if not data.get(f)]
    if missing:
        raise ValueError(f"{path}: the binding lacks {missing}")
    return Binding(
        reference=f"{data['id']}@{data['version']}",
        controller=str(data["controller"]),
        interface=str(data["interface"]),
        versions=VersionRange.parse(str(data["versions"])),
    )


def _address(value: Any, name: str) -> tuple[str, int]:
    host, _, port = str(value).rpartition(":")
    if not host or not port.isdigit() or not 0 <= int(port) < 65536:
        raise ValueError(f"{name} is host:port, found {value!r}")
    return host, int(port)


def load_settings(text: str, base: Path | None = None) -> Settings:
    """The settings from their YAML; relative paths resolve against base. ValueError names every problem."""
    data: Any = yaml.safe_load(text)
    if not isinstance(data, dict):
        raise ValueError("the settings are a mapping")
    missing = [f for f in FIELDS if f not in data]
    unknown = sorted(set(data) - set(FIELDS))
    if missing or unknown:
        raise ValueError(f"settings missing {missing} or unknown {unknown}")
    upstream = str(data["upstream"]).rstrip("/")
    if not upstream.startswith(("http://", "https://")):
        raise ValueError(f"upstream is an http or https address, found {upstream!r}")
    listen, admin = _address(data["listen"], "listen"), _address(data["admin"], "admin")
    if listen[1] == admin[1] and listen[1] != 0:
        raise ValueError("listen and admin are on different ports")
    root = base or Path.cwd()
    entry = root / str(data["bindingEntry"])
    binding = read_binding(entry)
    release = str(data["release"]).strip()
    if not binding.versions.accepts(release):
        raise ValueError(
            f"the release {release} lies outside {binding.reference}'s versions {binding.versions}"
        )
    timeout = data["upstreamTimeoutSeconds"]
    if (
        isinstance(timeout, bool)
        or not isinstance(timeout, int | float)
        or not math.isfinite(timeout)
        or timeout <= 0
    ):
        raise ValueError("upstreamTimeoutSeconds is a positive number of seconds")
    component = str(data["buildComponent"]).strip()
    if not component:
        raise ValueError("buildComponent names a component of tfs-build-info's images")
    return Settings(
        upstream=upstream,
        listen=listen,
        admin=admin,
        release=release,
        binding=binding,
        build_info=root / str(data["buildInfo"]),
        build_component=component,
        upstream_timeout_s=float(timeout),
    )


__all__ = ["FIELDS", "Binding", "Settings", "load_settings", "read_binding"]
