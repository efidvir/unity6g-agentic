"""Item 1.10, the adapters of a capability made from its runtime configuration (u6g.runtime.adapters; decision
of 2026-12-13: the site's settings of each adapter reach the runtime configuration from the agent host's site
configuration, the credentials staying in OpenBao).

- A Monitoring System's source adapter from its source's settings: TeraFlowSDN's monitoring component with
  the endpoints and the label the site gives, a whole number given as one.
- An Actuator's adapter of its controller binding from its settings, with the generation's credentials.
- Every problem is refused at once, before any adapter is made: a factory that cannot be loaded or names no
  settings, a setting no site may set (the credentials among them), a parameter the settings lack; a factory's
  refusal of a value refuses too, the adapters made before it closed."""

import asyncio
import copy
from collections.abc import Mapping
from typing import Any

import pytest
from test_agenthost import CONFIGS
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.runtime.adapters import AdaptersRefused, controller, sources
from u6g_adapters_sources.tfs.component import MonitoringComponent
from u6g_adapters_southbound.tfs import TfsAdapter

TELEMETRY = CONFIGS["ms"]["monitoring"]["sources"][0]
CLOSED: list[str] = []
"""The stand-ins closed, by their names."""


class Recorder:
    """A source adapter's factory that keeps what it was given; one named refused refuses its value."""

    SETTINGS = ("name", "window_s", "kinds")

    def __init__(self, name: str, *, window_s: float = 60.0, kinds: list[Any] | None = None) -> None:
        if name == "refused":
            raise ValueError("the name refused is no name")
        self.name = name
        self.window_s = window_s
        self.kinds = kinds

    async def aclose(self) -> None:
        CLOSED.append(self.name)


class Unnamed:
    """A factory that names no settings."""

    def __init__(self, endpoint: str) -> None:
        self.endpoint = endpoint


class Careless:
    """A controller binding's factory that names the credentials among the settings a site may give it."""

    SETTINGS = ("endpoint", "credentials")

    def __init__(self, endpoint: str, credentials: Mapping[str, str] | None = None) -> None:
        self.endpoint = endpoint
        self.credentials = credentials


def configuration(base: Mapping[str, Any], **changes: Any) -> RuntimeConfig:
    data = copy.deepcopy(dict(base))
    data.update(changes)
    return RuntimeConfig.model_validate(data)


def monitoring(*listed: Mapping[str, Any]) -> RuntimeConfig:
    return configuration(CONFIGS["ms"], monitoring={**CONFIGS["ms"]["monitoring"], "sources": list(listed)})


def source(name: str, adapter: str, settings: Mapping[str, Any]) -> dict[str, Any]:
    return {**TELEMETRY, "name": name, "adapter": adapter, "settings": dict(settings)}


def test_a_monitoring_system_s_source_adapter_comes_from_its_settings() -> None:
    async def made() -> dict[str, Any]:
        found = await sources(monitoring(TELEMETRY))
        adapter = found["sdn-telemetry"]
        assert isinstance(adapter, MonitoringComponent)
        seen = {
            "label": adapter.label,
            "monitoring": adapter._address,
            "nbi": str(adapter._nbi.base_url).rstrip("/"),
            "questdb": str(adapter._questdb.base_url).rstrip("/"),
        }
        await adapter.aclose()
        return seen

    assert asyncio.run(made()) == {
        "label": "u6g-tx-1",
        "monitoring": "monitoringservice.tfs.svc:7070",
        "nbi": "http://nbiservice.tfs.svc:8080",
        "questdb": "http://questdb-public.qdb.svc:9000",
    }

    async def recorded() -> Recorder:
        settings = {"name": "kept", "window_s": 3600, "kinds": [12, "PT1S", 0.5]}
        found = await sources(monitoring(source("kept", "test_runtime_adapters:Recorder", settings)))
        adapter = found["kept"]
        assert isinstance(adapter, Recorder)
        return adapter

    kept = asyncio.run(recorded())
    assert (kept.window_s, kept.kinds) == (3600, [12, "PT1S", 0.5])
    assert type(kept.window_s) is int and type(kept.kinds[0]) is int  # type: ignore[index]


def test_an_actuator_s_controller_adapter_comes_from_its_settings_with_the_credentials() -> None:
    async def made(credentials: Mapping[str, str] | None) -> tuple[str, str | None]:
        adapter = await controller(configuration(CONFIGS["act"]), credentials)
        assert isinstance(adapter, TfsAdapter)
        try:
            return adapter.endpoint, adapter._client.headers.get("Authorization")
        finally:
            await adapter.close()

    assert asyncio.run(made({"token": "generation-4"})) == (
        "http://nbiservice.tfs.svc:8080",
        "Bearer generation-4",
    )
    assert asyncio.run(made(None)) == ("http://nbiservice.tfs.svc:8080", None)


def test_what_the_settings_cannot_make_is_refused_with_every_problem_before_any_adapter_is_made() -> None:
    lacking = {k: v for k, v in TELEMETRY["settings"].items() if k != "questdb"}
    listed = [
        source("open", "test_runtime_adapters:Recorder", {"name": "open"}),
        source("unknown", "u6g_adapters_sources.restconf:RadioCounters", {}),
        source("unnamed", "test_runtime_adapters:Unnamed", {"endpoint": "http://radio.example"}),
        source("lacking", TELEMETRY["adapter"], lacking),
        source(
            "excess",
            TELEMETRY["adapter"],
            {**TELEMETRY["settings"], "credentials": "a token", "transport": "a test's"},
        ),
    ]
    CLOSED.clear()
    with pytest.raises(AdaptersRefused) as raised:
        asyncio.run(sources(monitoring(*listed)))
    problems = raised.value.problems
    assert len(problems) == 4, problems
    assert problems[0].startswith(
        "the source unknown: its adapter u6g_adapters_sources.restconf:RadioCounters cannot be loaded: "
    )
    assert problems[1:] == [
        "the source unnamed: its adapter names no settings a site may give it (SETTINGS)",
        "the source lacking: the settings lack ['questdb'], which its adapter needs",
        "the source excess: its adapter lets a site set none of ['credentials', 'transport']",
    ]
    assert CLOSED == []

    act = CONFIGS["act"]
    cases = [
        (
            {"endpoint": "http://nbiservice.tfs.svc:8080", "credentials": "x"},
            "lets a site set none of ['credentials']",
        ),
        ({}, "the settings lack ['endpoint'], which its adapter needs"),
        ({"endpoint": "nbiservice.tfs.svc:8080"}, "its adapter refused its settings: the endpoint"),
    ]
    for settings, expected in cases:
        actuation = {**act["actuation"], "settings": settings}
        with pytest.raises(AdaptersRefused) as refused:
            asyncio.run(controller(configuration(act, actuation=actuation), None))
        assert refused.value.problems[0].startswith(
            "the controller binding transport/binding/tfs-nbi@2.0.0: "
        )
        assert expected in refused.value.problems[0], refused.value.problems
    careless = {
        **act["actuation"],
        "adapter": "test_runtime_adapters:Careless",
        "settings": {"endpoint": "http://nbiservice.tfs.svc:8080", "credentials": "a token"},
    }
    with pytest.raises(AdaptersRefused, match=r"its adapter lets a site set none of \['credentials'\]"):
        asyncio.run(controller(configuration(act, actuation=careless), None))
    loose = {**act["actuation"], "adapter": "u6g_adapters_southbound.tfs:Unknown"}
    with pytest.raises(AdaptersRefused, match=r"its adapter u6g_adapters_southbound.tfs:Unknown cannot be"):
        asyncio.run(controller(configuration(act, actuation=loose), None))


def test_a_factory_refusing_a_value_refuses_the_adapters_and_closes_those_made() -> None:
    listed = [
        source("first", "test_runtime_adapters:Recorder", {"name": "first"}),
        source("second", "test_runtime_adapters:Recorder", {"name": "refused"}),
        source("third", "test_runtime_adapters:Recorder", {"name": "third"}),
    ]
    CLOSED.clear()
    with pytest.raises(AdaptersRefused) as raised:
        asyncio.run(sources(monitoring(*listed)))
    assert raised.value.problems == [
        "the source second: its adapter refused its settings: the name refused is no name"
    ]
    assert CLOSED == ["first"]
