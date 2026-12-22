"""The entrypoint of the runtime's image, python -m u6g: the process that hosts one capability's runtime in
its pod (u6g.process; docs/design/runtime-process.md).

It reads the pod's environment and the runtime configuration, refusing them with every problem found; takes
the runtime's identity from the node's SPIRE agent within IDENTITY_S (u6g.identity); makes the capability's
adapters from the configuration's settings (u6g.runtime.adapters), an Analytics Engine's feature gateway on
the feature store its configuration names (u6g.ae.features) and its model gateway on the model serving it
names for the models served outside the logic (u6g.ae.models); and starts the process with the binding layer
(u6g.binding.flows) and the site's systems the capability takes. On SIGTERM or SIGINT it stops the process
within GRACE_S, inside the pod's grace of 30 s, closes the adapters and the gateways, and ends.

What the image gives no capability yet (the design note's open points): the generation's credentials from
OpenBao, so the adapters take none, as the lab's TeraFlowSDN asks none; and an Actuator's domain outcome
stream, so its feedback goes on its outcome bindings alone. A Decision Engine reads its targets' state
through the Monitoring System its configuration names (u6g.de.states); one whose configuration names none is
refused, the problem named.

The process exports its spans and metrics over OTLP to the Collector its configuration's telemetry names, at
its sampling ratio (u6g.telemetry), the service u6g-<capability> with the instance's attributes and its
latency class as their resource, and exports what it holds as it ends.

The exit status is 0 after a stop; 2 for an environment, a configuration or adapters refused, each problem
printed; 1 where the identity does not come within IDENTITY_S."""

import asyncio
import logging
import os
import signal
import sys
from collections.abc import Callable, Mapping
from typing import Any

from u6g import telemetry
from u6g.ae.features import FeatureGateway
from u6g.ae.models import Gateways, ServedModels, served_of
from u6g.binding.flows import FlowBindings
from u6g.generated.runtime.runtime_config_schema import RuntimeConfig
from u6g.identity import IdentityUnavailable, WorkloadIdentity
from u6g.ms import Credentials
from u6g.names import InstanceName
from u6g.process import (
    Environment,
    ProcessRefused,
    RuntimeProcess,
    Systems,
    read_configuration,
    read_environment,
)
from u6g.runtime.adapters import AdaptersRefused, controller, sources

IDENTITY_S = 30.0
"""How long the process waits for its first SVID from the node's SPIRE agent."""
GRACE_S = 25.0
"""The time the process gives its stop, inside the pod's grace of 30 s."""

logger = logging.getLogger("u6g")


async def systems_of(capability: str, config: RuntimeConfig, identity: WorkloadIdentity) -> Systems:
    """The site's systems the image gives the capability: the identity, the binding layer, and a Monitoring
    System's source adapters, an Actuator's adapter of its controller binding, or an Analytics Engine's
    feature gateway on the feature store of its configuration, reading from now on, and its model gateway on
    the model serving of its configuration."""
    bindings = FlowBindings(identity)
    if capability == "ms":
        return Systems(
            identity=identity, bindings=bindings, sources=await sources(config), credentials=Credentials({})
        )
    if capability == "act":
        return Systems(identity=identity, bindings=bindings, adapter=await controller(config, None))
    analytics = config.analytics if capability == "ae" else None
    if analytics is None:
        return Systems(identity=identity, bindings=bindings)
    features = None
    if analytics.feature_set is not None and analytics.feature_store is not None:
        features = FeatureGateway(analytics.feature_store, analytics.feature_set)
        await features.start()
    pins = list(analytics.models or [])
    serving = analytics.model_serving
    found, problems = served_of(pins, serving)
    served = ServedModels(serving, pins) if serving is not None and found and not problems else None
    if features is None and served is None:
        return Systems(identity=identity, bindings=bindings)
    return Systems(
        identity=identity,
        bindings=bindings,
        features=features,
        gateway=Gateways(served, features),
        feature_reads=features,
        models=served,
    )


async def close(systems: Systems) -> None:
    """Closes the adapters and the gateways the systems hold."""
    for adapter in (systems.sources or {}).values():
        closer = getattr(adapter, "aclose", None)
        if closer is not None:
            await closer()
    closing = getattr(systems.adapter, "close", None)
    if closing is not None:
        await closing()
    if isinstance(systems.feature_reads, FeatureGateway):
        await systems.feature_reads.aclose()
    if systems.models is not None:
        await systems.models.aclose()


async def serve(
    env: Environment,
    config: RuntimeConfig,
    identity: WorkloadIdentity,
    stop: asyncio.Event,
    *,
    grace_s: float = GRACE_S,
    process_options: Mapping[str, Any] | None = None,
) -> None:
    """Runs the process with the systems of its capability until stop is set, then stops it within the
    grace."""
    systems = await systems_of(env.capability, config, identity)
    try:
        process = RuntimeProcess(env, config, systems, **dict(process_options or {}))
        try:
            await process.start()
            await stop.wait()
        finally:
            sent = await process.stop(grace_s)
            if not sent:
                logger.warning("the process stopped with events it could not send to the agent host")
    finally:
        await close(systems)


async def main(env: Environment, config: RuntimeConfig) -> int:
    identity = WorkloadIdentity(env.spiffe_socket)
    try:
        await identity.start(IDENTITY_S)
    except IdentityUnavailable as err:
        logger.error("the runtime's identity: %s", err)
        await identity.stop()
        return 1
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    try:
        await serve(env, config, identity, stop)
    finally:
        await identity.stop()
    return 0


def export(env: Environment, config: RuntimeConfig) -> telemetry.Exporting:
    """The export of the process's spans and metrics to the Collector its configuration names, made the
    process's own."""
    sampling = config.telemetry.sampling
    found = telemetry.exporting(
        str(config.telemetry.endpoint),
        f"u6g-{env.capability}",
        {
            "u6g.instance": env.instance,
            "u6g.generation": env.generation,
            "u6g.capability": env.capability,
            "u6g.domain": InstanceName.parse(env.instance).domain,
            "latency_class": str(config.latency_class),
        },
        sampling=None if sampling is None else float(sampling),
    )
    telemetry.install(found)
    return found


def run(environ: Mapping[str, str], *, out: Callable[[str], None] = print) -> int:
    """The process of the pod's environment, until SIGTERM or SIGINT; its exit status."""
    try:
        env = read_environment(environ)
        config = read_configuration(env)
    except ProcessRefused as err:
        for problem in err.problems:
            out(f"the runtime's environment or configuration: {problem}")
        return 2
    logging.basicConfig(level=env.log_level.upper(), format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    exported = export(env, config)
    try:
        return asyncio.run(main(env, config))
    except (ProcessRefused, AdaptersRefused) as err:
        for problem in err.problems:
            out(f"the runtime's {env.capability}: {problem}")
        return 2
    finally:
        exported.shutdown()


def entry() -> None:
    sys.exit(run(os.environ))


__all__ = ["GRACE_S", "IDENTITY_S", "close", "export", "main", "run", "serve", "systems_of"]
