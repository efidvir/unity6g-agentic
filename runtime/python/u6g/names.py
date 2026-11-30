"""The names the platform assigns (guide Annex F.9): identities of instances and workloads, resource names,
issuers of tokens and catalog references."""

import re
from dataclasses import dataclass

_INSTANCE = re.compile(
    r"^(?P<domain>[a-z0-9]+(?:-[a-z0-9]+)*)/(?P<descriptor>[a-z0-9]+(?:[.-][a-z0-9]+)*)"
    r"/(?P<local>[a-z0-9]+(?:-[a-z0-9]+)*)$"
)
_SERVICE_IDENTITY = re.compile(r"^spiffe://(?P<trust>[^/]+)/s/(?P<site>[^/]+)/(?P<service>[^/]+)$")
CATALOG_SCHEME = "catalog://"


@dataclass(frozen=True)
class InstanceName:
    """An instance identity, <domain>/<descriptor-id>/<local-id>, and the names derived from it."""

    domain: str
    descriptor_id: str
    local_id: str

    @classmethod
    def parse(cls, instance: str) -> "InstanceName":
        match = _INSTANCE.match(instance)
        if match is None:
            raise ValueError(f"not an instance identity: {instance!r}")
        return cls(match["domain"], match["descriptor"], match["local"])

    def __str__(self) -> str:
        return f"{self.domain}/{self.descriptor_id}/{self.local_id}"

    @property
    def descriptor_name(self) -> str:
        """The last part of the descriptor's identity."""
        return self.descriptor_id.rsplit(".", 1)[-1]

    @property
    def resource_name(self) -> str:
        """<domain>-<descriptor-name>-<local-id>, as Kubernetes resources and topics carry it."""
        return f"{self.domain}-{self.descriptor_name}-{self.local_id}"

    def workload_identity(self, trust_domain: str, capability: str) -> str:
        """The SPIFFE identity of one capability of the instance."""
        return (
            f"spiffe://{trust_domain}/d/{self.domain}/agent/"
            f"{self.descriptor_name}-{self.local_id}/{capability}"
        )


def service_identity(trust_domain: str, site: str, service: str) -> str:
    """The SPIFFE identity of a platform service at a site."""
    return f"spiffe://{trust_domain}/s/{site}/{service}"


def service_of(identity: str, trust_domain: str) -> str | None:
    """The platform service an identity belongs to, or None when it is not a platform service's identity in
    the trust domain."""
    match = _SERVICE_IDENTITY.match(identity)
    if match is None or match["trust"] != trust_domain:
        return None
    return match["service"]


def fabric_issuer(domain: str) -> str:
    """The fabric endpoint of a domain or an AI/ML domain, as the issuer of its tokens."""
    return f"fabric://{domain}"


def bare_ref(ref: str) -> str:
    """A catalog reference as catalog entries and tokens write it, <kind-path>@<version>."""
    return ref.removeprefix(CATALOG_SCHEME)


def catalog_identity(ref: str) -> str:
    """The identity of a catalog entry, its kind-path, whatever the version and the notation."""
    return bare_ref(ref).split("@", 1)[0]
