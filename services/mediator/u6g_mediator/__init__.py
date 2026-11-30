"""The conflict fabric: the domain and cross-domain mediator endpoints (guide Chapter 13).

This release serves the domain endpoint with the reference resolver: registration by the platform,
submission with the four verdicts, the token of Section 13.6, retirement and deregistration."""

from u6g_mediator.mediator import (
    ActionModel,
    CatalogActions,
    Decision,
    Mediator,
    MediatorConfig,
    Occupancy,
    Registered,
)
from u6g_mediator.service import FabricService, peer_spiffe_id, serve

__all__ = [
    "ActionModel",
    "CatalogActions",
    "Decision",
    "FabricService",
    "Mediator",
    "MediatorConfig",
    "Occupancy",
    "Registered",
    "peer_spiffe_id",
    "serve",
]
