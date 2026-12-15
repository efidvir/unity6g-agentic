"""Runs a domain endpoint of the conflict fabric: python -m u6g_mediator <settings.yaml>.

The settings name the domain, the trust domain, the platform services allowed to register, the address to
listen on, the X.509 SVID and trust bundle of mutual TLS, the catalog's index, the signing key, the path
where the public key set is written for the Actuators, the domain's stream layer, on which each verdict goes
to u6g.verdicts.<domain> for evaluation, and the telemetry: the node's Collector (http://<host>:<port>, or
https:// for TLS), to which the endpoint exports its telemetry over OTLP as the service u6g-fabric, and
the ratio at which a trace started in the process is sampled. Every field is required."""

import asyncio
import contextlib
import json
import logging
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import grpc
import yaml
from u6g import telemetry
from u6g.fabric.token import LocalSigner
from u6g.stream import KafkaProducer, QueuedPublisher, verdict_record

from u6g_mediator.mediator import CatalogActions, Mediator, MediatorConfig
from u6g_mediator.service import FabricService, serve, verdicts_of

FIELDS = (
    "domain",
    "trustDomain",
    "platformServices",
    "listen",
    "tls",
    "catalogIndex",
    "signingKey",
    "keySetOut",
    "streamLayer",
    "telemetry",
)
TLS_FIELDS = ("certificate", "key", "trustBundle")
TELEMETRY_FIELDS = ("endpoint", "sampling")
COLLECTOR = re.compile(r"^https?://[^\s/]+$")
SERVICE = "u6g-fabric"
"""The service the endpoint's telemetry names."""


@dataclass(frozen=True)
class Settings:
    config: MediatorConfig
    listen: str
    certificate: Path
    key: Path
    trust_bundle: Path
    catalog_index: Path
    signing_key: Path
    key_set_out: Path
    stream_layer: str
    """The bootstrap address of the domain's stream layer, host:port."""
    collector: str
    """The node's Collector, http://<host>:<port> or https://<host>:<port>."""
    sampling: float
    """The ratio at which a trace started in the process is sampled."""


def load_settings(text: str) -> Settings:
    data: Any = yaml.safe_load(text)
    if not isinstance(data, dict):
        raise ValueError("the settings are a mapping")
    missing = [f for f in FIELDS if f not in data]
    tls = data.get("tls")
    if not isinstance(tls, dict):
        missing.append("tls")
        tls = {}
    missing += [f"tls.{f}" for f in TLS_FIELDS if f not in tls]
    exported = data.get("telemetry")
    if not isinstance(exported, dict):
        missing.append("telemetry")
        exported = {}
    missing += [f"telemetry.{f}" for f in TELEMETRY_FIELDS if f not in exported]
    unknown = (
        sorted(set(data) - set(FIELDS))
        + sorted(f"tls.{f}" for f in set(tls) - set(TLS_FIELDS))
        + sorted(f"telemetry.{f}" for f in set(exported) - set(TELEMETRY_FIELDS))
    )
    if missing or unknown:
        raise ValueError(f"settings missing {sorted(set(missing))} or unknown {unknown}")
    collector, sampling = exported["endpoint"], exported["sampling"]
    if not isinstance(collector, str) or not COLLECTOR.match(collector):
        raise ValueError(f"telemetry.endpoint is http://<host>:<port> or https://, found {collector!r}")
    if isinstance(sampling, bool) or not isinstance(sampling, int | float) or not 0 <= sampling <= 1:
        raise ValueError(f"telemetry.sampling is a ratio within [0, 1], found {sampling!r}")
    services = data["platformServices"]
    if not isinstance(services, list) or not services or not all(isinstance(s, str) and s for s in services):
        raise ValueError("platformServices lists the services allowed to register")
    return Settings(
        config=MediatorConfig(
            domain=str(data["domain"]),
            trust_domain=str(data["trustDomain"]),
            platform_services=frozenset(services),
        ),
        listen=str(data["listen"]),
        certificate=Path(tls["certificate"]),
        key=Path(tls["key"]),
        trust_bundle=Path(tls["trustBundle"]),
        catalog_index=Path(data["catalogIndex"]),
        signing_key=Path(data["signingKey"]),
        key_set_out=Path(data["keySetOut"]),
        stream_layer=str(data["streamLayer"]),
        collector=collector,
        sampling=float(sampling),
    )


async def run(settings: Settings) -> None:
    """Serves the endpoint with its telemetry exported, the export stopped when the endpoint stops."""
    exported = telemetry.exporting(
        settings.collector, SERVICE, {"u6g.domain": settings.config.domain}, sampling=settings.sampling
    )
    telemetry.install(exported)
    try:
        await serve_endpoint(settings)
    finally:
        exported.shutdown()


async def serve_endpoint(settings: Settings) -> None:
    mediator = Mediator(settings.config, CatalogActions.from_file(settings.catalog_index))
    domain = settings.config.domain
    producer = KafkaProducer(settings.stream_layer, client_id=f"u6g-fabric-{domain}", delivery="atLeastOnce")
    verdicts = QueuedPublisher(
        producer, verdicts_of(domain), verdict_record, name=lambda v: f"verdict {v['verdict']}"
    )
    publishing = asyncio.create_task(verdicts.run(), name="verdicts")
    service = FabricService(
        mediator, LocalSigner.from_pem(settings.signing_key.read_bytes()), verdicts=verdicts
    )
    settings.key_set_out.write_text(json.dumps(service.key_set().to_jwks(), indent=2) + "\n")
    credentials = grpc.ssl_server_credentials(
        [(settings.key.read_bytes(), settings.certificate.read_bytes())],
        root_certificates=settings.trust_bundle.read_bytes(),
        require_client_auth=True,
    )
    server, port = serve(service, settings.listen, credentials)
    await server.start()
    logging.getLogger("u6g_mediator").info(
        "fabric endpoint %s serving on port %d", settings.config.issuer, port
    )
    try:
        await server.wait_for_termination()
    finally:
        publishing.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await publishing


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print("usage: python -m u6g_mediator <settings.yaml>", file=sys.stderr)
        return 2
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run(load_settings(Path(argv[1]).read_text())))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
