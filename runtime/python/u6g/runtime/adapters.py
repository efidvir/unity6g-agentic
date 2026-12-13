"""The adapters of a capability, made from its runtime configuration (specification Section 9.1 and Annex
A.6; decision of 2026-12-13).

The catalog names the adapter of each source kind and controller binding as module:attribute, its factory,
and the runtime configuration gives each adapter the site's settings, which the agent host writes from its
site configuration: endpoints, labels and the like, each the keyword parameter of the factory it sets. A
factory names in SETTINGS the parameters a site may set. The credentials stay in OpenBao: an adapter of a
controller binding takes the generation's as its parameter credentials, from the process, and a source
adapter as it opens a source.

sources() makes a Monitoring System's source adapters, by the names its configuration gives its sources, and
controller() an Actuator's adapter of its controller binding. Each refuses with every problem it finds
(AdaptersRefused), before it makes any adapter: a factory that cannot be loaded or names no settings, a
setting it does not let a site set, and a parameter it needs that the settings lack; a factory's own refusal
of a value refuses too, the adapters made before it closed."""

import inspect
from collections.abc import Callable, Mapping
from typing import Any

from u6g.act.adapter import SouthboundAdapter, load_adapter
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.ms.source import SourceAdapter, load_source

CREDENTIALS = "credentials"
"""The parameter of a controller binding's factory that takes the generation's credentials."""
_NAMED = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)


class AdaptersRefused(ValueError):
    """Adapters that cannot be made from the configuration: every problem found."""

    def __init__(self, problems: list[str]) -> None:
        super().__init__("; ".join(problems))
        self.problems = problems


def arguments_of(
    what: str, factory: Callable[..., Any], settings: Mapping[str, Any], given: frozenset[str]
) -> tuple[dict[str, Any], list[str]]:
    """The keyword arguments of a factory from the site's settings, and the problems that keep them from
    holding; the parameters in given come from the process."""
    allowed = getattr(factory, "SETTINGS", None)
    if not isinstance(allowed, tuple) or not all(isinstance(name, str) for name in allowed):
        return {}, [f"{what}: its adapter names no settings a site may give it (SETTINGS)"]
    try:
        parameters = inspect.signature(factory).parameters
    except (TypeError, ValueError) as err:
        return {}, [f"{what}: its adapter's parameters cannot be read: {err}"]
    problems = []
    unknown = sorted(name for name in settings if name not in allowed or name in given)
    if unknown:
        problems.append(f"{what}: its adapter lets a site set none of {unknown}")
    needed = [
        p.name
        for p in parameters.values()
        if p.kind in _NAMED and p.default is inspect.Parameter.empty and p.name not in given
    ]
    missing = [name for name in needed if name not in settings]
    if missing:
        problems.append(f"{what}: the settings lack {missing}, which its adapter needs")
    return {name: value for name, value in settings.items() if name not in unknown}, problems


def _plain(value: Any) -> Any:
    """A setting as the adapter takes it: a whole number written as one, as YAML and JSON give it."""
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, list):
        return [_plain(v) for v in value]
    return value


async def _close(adapters: Mapping[str, Any]) -> None:
    for adapter in adapters.values():
        closer = getattr(adapter, "aclose", None)
        if closer is not None:
            await closer()


async def sources(config: RuntimeConfig) -> dict[str, SourceAdapter]:
    """A Monitoring System's source adapters, by the names its configuration gives its sources."""
    if config.monitoring is None:
        raise AdaptersRefused(["the configuration has no monitoring settings"])
    problems: list[str] = []
    planned: list[tuple[str, str, Callable[..., SourceAdapter], dict[str, Any]]] = []
    for source in config.monitoring.sources:
        name, what = str(source.name), f"the source {source.name}"
        try:
            factory = load_source(str(source.adapter))
        except (ImportError, ValueError) as err:
            problems.append(f"{what}: its adapter {source.adapter} cannot be loaded: {err}")
            continue
        arguments, refused = arguments_of(what, factory, source.settings, frozenset())
        problems += refused
        planned.append((name, what, factory, arguments))
    if problems:
        raise AdaptersRefused(problems)
    made: dict[str, SourceAdapter] = {}
    for name, what, factory, arguments in planned:
        try:
            made[name] = factory(**{k: _plain(v) for k, v in arguments.items()})
        except (TypeError, ValueError) as err:
            await _close(made)
            raise AdaptersRefused([f"{what}: its adapter refused its settings: {err}"]) from err
    return made


async def controller(config: RuntimeConfig, credentials: Mapping[str, str] | None) -> SouthboundAdapter:
    """An Actuator's adapter of its controller binding, with the generation's credentials where its factory
    takes them."""
    actuation = config.actuation
    if actuation is None:
        raise AdaptersRefused(["the configuration has no actuation settings"])
    what = f"the controller binding {actuation.binding}"
    try:
        factory = load_adapter(str(actuation.adapter))
    except (ImportError, ValueError) as err:
        raise AdaptersRefused([f"{what}: its adapter {actuation.adapter} cannot be loaded: {err}"]) from err
    try:
        takes = CREDENTIALS in inspect.signature(factory).parameters
    except (TypeError, ValueError):
        takes = False
    given = frozenset({CREDENTIALS}) if takes else frozenset()
    arguments, problems = arguments_of(what, factory, actuation.settings, given)
    if problems:
        raise AdaptersRefused(problems)
    found = {k: _plain(v) for k, v in arguments.items()}
    if takes:
        found[CREDENTIALS] = dict(credentials) if credentials is not None else None
    try:
        return factory(**found)
    except (TypeError, ValueError) as err:
        raise AdaptersRefused([f"{what}: its adapter refused its settings: {err}"]) from err


__all__ = ["CREDENTIALS", "AdaptersRefused", "arguments_of", "controller", "sources"]
