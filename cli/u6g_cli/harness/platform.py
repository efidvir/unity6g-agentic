"""The platform services a run stands in for, in the harness's process: the enforced copy of the instance's
authority, the domain's fabric endpoint with the reference mediator, and the registration admission makes.

The fabric is the reference mediator of work item 1.14 behind the gRPC service's own Submit, so that the
verdicts, the tokens the Actuator checks at the last mile and the refusals are the endpoint's; the Decision
Engine's workload identity stands for its mutual TLS session, and admission's for the registration."""

import asyncio
from collections.abc import Callable, Iterable, Mapping
from typing import Any, cast

from opentelemetry import propagate
from u6g.authority import AuthorityView
from u6g.authority.v1 import authority_pb2
from u6g.common.v1 import common_pb2
from u6g.de import FabricRefused, FabricUnavailable
from u6g.de.transport import RESOLVER_TIMEOUT
from u6g.errors import error_info
from u6g.fabric import KeySet, LocalSigner
from u6g.fabric.v1 import fabric_pb2
from u6g.names import InstanceName, service_identity
from u6g_catalog.build import build_index, load
from u6g_mediator import CatalogActions, FabricService, Mediator, MediatorConfig

from u6g_cli.harness.agent import Agent

ADMISSION_SITE = "aiml-1"
AUTHORITY = {"autoExecute": common_pb2.CLOSED_LOOP_FULL, "advisory": common_pb2.ADVISORY}
"""The state of the enforced copy for each authority mode a descriptor requests."""
DIRECTION = {
    "maximize": fabric_pb2.ObjectiveKpi.MAXIMIZE,
    "minimize": fabric_pb2.ObjectiveKpi.MINIMIZE,
    "holdBelow": fabric_pb2.ObjectiveKpi.HOLD_BELOW,
    "holdAbove": fabric_pb2.ObjectiveKpi.HOLD_ABOVE,
    "holdWithin": fabric_pb2.ObjectiveKpi.HOLD_WITHIN,
}
POLICY = {
    "priority": fabric_pb2.Registration.PRIORITY,
    "arbitration": fabric_pb2.Registration.ARBITRATION,
    "negotiation": fabric_pb2.Registration.NEGOTIATION,
    "hierarchical": fabric_pb2.Registration.HIERARCHICAL,
}


class PlatformError(ValueError):
    """The descriptor asks for what the harness cannot stand in for."""


def control_scope(agent: Agent, scope: Mapping[str, Iterable[str]]) -> dict[str, list[str]]:
    """The objects of the control scope: those of the scope view in the descriptor's control classes."""
    classes = list(agent.descriptor["scope"]["control"]["objectClasses"])
    return {c: sorted(scope.get(c, ())) for c in classes if scope.get(c)}


class StaticAuthority:
    """The enforced copy of the instance's authority for the run: the state the descriptor's authority mode
    asks for and the control scope of the scope view."""

    def __init__(self, agent: Agent, scope: Mapping[str, Iterable[str]]) -> None:
        mode = str(agent.descriptor["policies"]["authorityMode"])
        if mode not in AUTHORITY:
            raise PlatformError(f"the authority mode {mode} is not one the harness runs")
        snapshot = authority_pb2.AuthoritySnapshot(
            instance=agent.instance, generation=agent.generation, state=AUTHORITY[mode], version=1
        )
        for object_class, objects in control_scope(agent, scope).items():
            snapshot.control_scope.objects[object_class].ids.extend(objects)
        self.copy = snapshot

    def snapshot(self) -> AuthorityView:
        return AuthorityView(snapshot=self.copy)


class _Aborted(Exception):
    def __init__(self, code: Any, message: str, trailing: Any) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.trailing = trailing


class _Context:
    """The servicer context of one in-process call: the caller's identity, the call's metadata with the trace
    context current at the call, as the gRPC client sends it, and abort as an exception."""

    def __init__(self, identity: str) -> None:
        self.identity = identity
        carrier: dict[str, str] = {}
        propagate.inject(carrier)
        self.metadata = tuple(carrier.items())

    def invocation_metadata(self) -> tuple[tuple[str, str], ...]:
        return self.metadata

    async def abort(self, code: Any, message: str, trailing_metadata: Any = ()) -> None:
        raise _Aborted(code, message, trailing_metadata)


def registration(agent: Agent, scope: Mapping[str, Iterable[str]]) -> fabric_pb2.Registration:
    """The registration admission makes for the instance, from its descriptor and control scope."""
    descriptor = agent.descriptor
    policies = descriptor["policies"]
    policy = str(policies["conflictPolicy"]["kind"])
    if policy not in POLICY:
        raise PlatformError(f"the conflict policy {policy} is not one the mediator knows")
    config = next(iter(agent.capabilities.values())).config
    made = fabric_pb2.Registration(
        instance=agent.instance,
        generation=agent.generation,
        descriptor_digest=str(config.descriptor.digest),
        policy=POLICY[policy],
        band=common_pb2.PriorityBand(name=str(policies["priorityBand"]["requested"]), rank=1),
        admitting_aiml_domain=ADMISSION_SITE,
    )
    objects = sorted(o for listed in control_scope(agent, scope).values() for o in listed)
    for target in objects:
        for parameter in descriptor["scope"]["control"]["parameters"]:
            made.control_parameters.add(object=target, parameter=str(parameter))
    for objective in descriptor.get("objectives", []):
        direction = DIRECTION.get(str(objective["direction"]))
        if direction is None:
            raise PlatformError(f"the direction {objective['direction']} is not one the mediator knows")
        made.objective_kpis.add(kpi=str(objective["kpi"]), objects=objects, direction=direction)
    return made


class LocalFabric:
    """The domain's fabric endpoint, in process, with the instance registered."""

    def __init__(self, agent: Agent, scope: Mapping[str, Iterable[str]], wall: Callable[[], float]) -> None:
        config = MediatorConfig(
            domain=agent.domain,
            trust_domain=agent.trust_domain,
            platform_services=frozenset({"admission"}),
        )
        self.mediator = Mediator(config, CatalogActions(build_index(load(agent.catalog))), wall=wall)
        self.service = FabricService(
            self.mediator, LocalSigner.generate(), identify=lambda context: context.identity
        )
        self.caller = InstanceName.parse(agent.instance).workload_identity(agent.trust_domain, "de")
        admission = service_identity(agent.trust_domain, ADMISSION_SITE, "admission")
        self.mediator.register(registration(agent, scope), admission)

    def keys(self) -> dict[str, KeySet]:
        """The key set the Actuator checks the endpoint's tokens with, by issuer."""
        return {self.mediator.config.issuer: self.service.key_set()}

    async def submit(self, submission: fabric_pb2.Submission, deadline_s: float) -> fabric_pb2.Verdict:
        try:
            async with asyncio.timeout(deadline_s):
                return await self.service.Submit(submission, cast(Any, _Context(self.caller)))
        except _Aborted as err:
            info = error_info(err.trailing)
            reason = info.reason if info is not None else None
            if reason == RESOLVER_TIMEOUT:
                raise FabricUnavailable(err.message) from err
            raise FabricRefused(reason, err.message) from err
        except TimeoutError as err:
            raise FabricUnavailable(f"no verdict within {deadline_s} s") from err

    async def health(self, deadline_s: float) -> fabric_pb2.HealthReply:
        async with asyncio.timeout(deadline_s):
            return await self.service.Health(fabric_pb2.HealthRequest(), cast(Any, _Context(self.caller)))


__all__ = [
    "AUTHORITY",
    "LocalFabric",
    "PlatformError",
    "StaticAuthority",
    "control_scope",
    "registration",
]
