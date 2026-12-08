"""The topics of the service-based management bus (specification Section 14.1), named as the domain service
adapter of the IDMO's reference implementation names them ([IDMO-RI], unity_shared/management_topics.py:
ManagementServiceTopic), and the agent's topic of Section 14.1.

- The registration pair, fixed: a domain's registration request and the IDMO's response.
- The pair of each domain, named from the identifier the IDMO assigns it at registration: down, from the IDMO
  and the AI/ML domains toward the domain; up, from the domain.
- The topic of each service, named from its identifier.
- The topic of each agent instance, named from its resource name, which the orchestrator running the agent
  opens."""

REGISTRATION_REQUEST = "unity6g.domain.registration.request"
REGISTRATION_RESPONSE = "unity6g.domain.registration.response"
_DOMAIN_UP = "unity6g.domain.up."
_DOMAIN_DOWN = "unity6g.domain.down."
_SERVICE = "unity6g.service."
_AGENT = "unity6g.agent."


def domain_up(domain_id: str) -> str:
    """The topic from the domain toward the IDMO."""
    return _DOMAIN_UP + _named(domain_id)


def domain_down(domain_id: str) -> str:
    """The topic toward the domain, from the IDMO and the AI/ML domains."""
    return _DOMAIN_DOWN + _named(domain_id)


def service(service_id: str) -> str:
    """The topic of a service among the domains that realize it."""
    return _SERVICE + _named(service_id)


def agent(resource_name: str) -> str:
    """The topic of an agent instance: its lifecycle and authority events."""
    return _AGENT + _named(resource_name)


def agent_resource(topic: str) -> str | None:
    """The resource name of the instance whose topic this is; None for any other topic."""
    return topic.removeprefix(_AGENT) if topic.startswith(_AGENT) and topic != _AGENT else None


def _named(identifier: str) -> str:
    if not identifier:
        raise ValueError("a topic is named from a non-empty identifier")
    return identifier
