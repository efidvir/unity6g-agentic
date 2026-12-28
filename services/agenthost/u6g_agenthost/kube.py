"""The Cluster port over the Kubernetes API (u6g_agenthost.ports.Cluster), the agent host's side of the
domain's cluster. It logs in as Kopf does, with the pod's service account in the cluster and with the
kubeconfig outside it, builds its connection from Kopf's credentials (kopf.ConnectionInfo), and speaks the API
with aiohttp, which Kopf brings:

- apply: server-side apply, as the field manager u6g-agenthost, forcing its fields, with the object's kind,
  name, namespace, labels, annotations and content; what the API server owns (the status, the resource
  version, the managed fields) stays out of the request;
- replace: an update at the resource version read, which the API server refuses with 409 where the object
  changed since (Conflict);
- status: a merge patch of the status subresource;
- delete: in the background, an absent object being no error;
- labelled: one list per kind it manages, in the namespace it creates that kind in, by label selector, a kind
  the cluster does not serve being skipped;
- ready: the Deployment's status read until every replica of its current generation is available.

An answer 401 logs in again, once, and repeats the request: a projected service account token is renewed
while the agent host runs. rules() is the role-based access these calls and the operator's watches need in
each of the two namespaces, which the agent host's chart grants (deploy/charts/u6g-agenthost)."""

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import aiohttp
import kopf

from u6g_agenthost.ports import Conflict, NotReady

FIELD_MANAGER = "u6g-agenthost"
POLL = 1.0
"""The seconds between two reads of a workload's status."""

Login = Callable[[], Awaitable[kopf.ConnectionInfo]]


@dataclass(frozen=True)
class Resource:
    """Where the API serves a kind: its group (empty for the core group), version and plural."""

    group: str
    version: str
    plural: str

    @property
    def api_version(self) -> str:
        return f"{self.group}/{self.version}" if self.group else self.version

    def base(self) -> str:
        return f"/apis/{self.group}/{self.version}" if self.group else f"/api/{self.version}"

    def path(self, namespace: str, name: str | None = None) -> str:
        found = f"{self.base()}/namespaces/{quote(namespace, safe='')}/{self.plural}"
        return f"{found}/{quote(name, safe='')}" if name is not None else found


RESOURCES = {
    "ConfigMap": Resource("", "v1", "configmaps"),
    "ServiceAccount": Resource("", "v1", "serviceaccounts"),
    "Service": Resource("", "v1", "services"),
    "Deployment": Resource("apps", "v1", "deployments"),
    "NetworkPolicy": Resource("networking.k8s.io", "v1", "networkpolicies"),
    "KafkaTopic": Resource("kafka.strimzi.io", "v1beta2", "kafkatopics"),
    "KafkaUser": Resource("kafka.strimzi.io", "v1beta2", "kafkausers"),
    "AgentInstance": Resource("agents.unity6g.io", "v1alpha1", "agentinstances"),
    "Capability": Resource("agents.unity6g.io", "v1alpha1", "capabilities"),
    "Binding": Resource("agents.unity6g.io", "v1alpha1", "bindings"),
    "AuthorityCopy": Resource("agents.unity6g.io", "v1alpha1", "authoritycopies"),
    "Hold": Resource("agents.unity6g.io", "v1alpha1", "holds"),
    "Delegation": Resource("agents.unity6g.io", "v1alpha1", "delegations"),
}
"""The kinds the agent host creates or reads."""

STREAM_KINDS = frozenset({"KafkaTopic", "KafkaUser"})
"""The kinds the agent host creates in the stream layer's namespace; it creates the others in the agents'."""

WATCHED = ("AgentInstance", "AuthorityCopy", "Binding", "Hold")
"""The kinds the operator watches (u6g_agenthost.operator)."""

VERBS = ("get", "list", "create", "patch", "update", "delete")
"""What the agent host does to each kind it manages: reads it, lists it by label, applies it (a server-side
apply creates or patches), replaces it at the version read, and deletes it."""


class ApiError(Exception):
    """An answer of the API server the agent host did not expect: its status and its message."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"{status}: {message}")
        self.status = status


def resource_of(kind: str) -> Resource:
    found = RESOURCES.get(kind)
    if found is None:
        raise ValueError(f"the agent host manages no kind {kind!r}")
    return found


@dataclass(frozen=True)
class Namespaces:
    """The namespaces the agent host acts in: the agents' and the stream layer's, which may be one."""

    agents: str
    stream: str

    def of(self, kind: str) -> str:
        """The namespace the agent host creates the kind in."""
        resource_of(kind)
        return self.stream if kind in STREAM_KINDS else self.agents


def rules(place: str) -> list[dict[str, Any]]:
    """The role-based access the agent host needs in the agents' namespace (place "agents") or the stream
    layer's (place "stream"), as the rules of a Role: its calls on the kinds it creates there, the status of
    its custom resources, the operator's watches and the events Kopf posts."""
    if place not in ("agents", "stream"):
        raise ValueError(f"{place!r} is neither the agents' namespace nor the stream layer's")
    kinds = [k for k in RESOURCES if (k in STREAM_KINDS) == (place == "stream")]
    groups: dict[str, list[str]] = {}
    for kind in kinds:
        groups.setdefault(RESOURCES[kind].group, []).append(RESOURCES[kind].plural)
    found = [
        {"apiGroups": [group], "resources": sorted(plurals), "verbs": list(VERBS)}
        for group, plurals in sorted(groups.items())
    ]
    if place == "agents":
        custom = sorted(RESOURCES[k].plural for k in kinds if RESOURCES[k].group == "agents.unity6g.io")
        found += [
            {
                "apiGroups": ["agents.unity6g.io"],
                "resources": [f"{plural}/status" for plural in custom],
                "verbs": ["patch"],
            },
            {
                "apiGroups": ["agents.unity6g.io"],
                "resources": sorted(RESOURCES[k].plural for k in WATCHED),
                "verbs": ["watch"],
            },
            {"apiGroups": [""], "resources": ["events"], "verbs": ["create"]},
        ]
    return found


def applicable(obj: Mapping[str, Any]) -> dict[str, Any]:
    """What a server-side apply sends of an object: its kind, identity, labels, annotations and content,
    leaving out what the API server owns."""
    meta = obj["metadata"]
    found = {k: v for k, v in obj.items() if k not in ("metadata", "status")}
    found["metadata"] = {k: meta[k] for k in ("name", "namespace", "labels", "annotations") if k in meta}
    return found


async def connection() -> kopf.ConnectionInfo:
    """The credentials Kopf logs in with: the pod's service account, else the kubeconfig."""
    settings = kopf.OperatorSettings()
    found = kopf.login_with_service_account(settings=settings)
    found = found or kopf.login_with_kubeconfig(settings=settings)
    if found is None:
        raise kopf.LoginError("neither a service account nor a kubeconfig to log in with")
    return found


def session_of(info: kopf.ConnectionInfo) -> aiohttp.ClientSession:
    """An HTTP session with the credentials, the TLS and the proxy Kopf would use."""
    return aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(ssl=info.as_ssl_context()),
        headers={**info.as_http_headers(), "Accept": "application/json", "User-Agent": FIELD_MANAGER},
        proxy=info.proxy_url,
        trust_env=info.trust_env,
        timeout=aiohttp.ClientTimeout(total=30),
    )


class KubeCluster:
    """The domain's cluster through its API server: the namespaces the agent host acts in, the agents' and
    the stream layer's."""

    def __init__(self, info: kopf.ConnectionInfo, namespaces: Namespaces, login: Login | None) -> None:
        self.server = info.server.rstrip("/")
        self.session = session_of(info)
        self.namespaces = namespaces
        self._login = login

    @classmethod
    async def connect(cls, namespaces: Namespaces, login: Login = connection) -> "KubeCluster":
        """Logs in, and logs in again with the same function when the API server answers 401."""
        return cls(await login(), namespaces, login)

    async def close(self) -> None:
        await self.session.close()

    async def _relogin(self) -> bool:
        if self._login is None:
            return False
        info = await self._login()
        await self.session.close()
        self.server = info.server.rstrip("/")
        self.session = session_of(info)
        return True

    async def _call(
        self,
        method: str,
        path: str,
        *,
        body: Mapping[str, Any] | None = None,
        content_type: str = "application/json",
        params: Mapping[str, str] | None = None,
        absent: bool = False,
    ) -> dict[str, Any] | None:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {"Content-Type": content_type} if data is not None else {}
        for attempt in (1, 2):
            async with self.session.request(
                method, self.server + path, data=data, headers=headers, params=params
            ) as answer:
                if answer.status == 401 and attempt == 1 and await self._relogin():
                    continue
                if answer.status == 404 and absent:
                    return None
                text = await answer.text()
                if answer.status >= 300:
                    raise ApiError(answer.status, _message(text))
                found: dict[str, Any] = json.loads(text) if text else {}
                return found
        raise ApiError(401, "refused after logging in again")

    async def apply(self, obj: Mapping[str, Any]) -> None:
        resource = resource_of(obj["kind"])
        meta = obj["metadata"]
        await self._call(
            "PATCH",
            resource.path(meta["namespace"], meta["name"]),
            body=applicable(obj),
            content_type="application/apply-patch+yaml",
            params={"fieldManager": FIELD_MANAGER, "force": "true"},
        )

    async def replace(self, obj: Mapping[str, Any]) -> None:
        meta = obj["metadata"]
        try:
            await self._call(
                "PUT",
                resource_of(obj["kind"]).path(meta["namespace"], meta["name"]),
                body=obj,
                params={"fieldManager": FIELD_MANAGER},
            )
        except ApiError as err:
            if err.status == 409:
                raise Conflict(str(err)) from err
            if err.status == 404:
                raise LookupError(f"no {obj['kind']} {meta['name']} in {meta['namespace']}") from err
            raise

    async def delete(self, kind: str, namespace: str, name: str) -> None:
        await self._call(
            "DELETE",
            resource_of(kind).path(namespace, name),
            body={"kind": "DeleteOptions", "apiVersion": "v1", "propagationPolicy": "Background"},
            absent=True,
        )

    async def status(
        self, kind: str, namespace: str, name: str, status: Mapping[str, Any], at: str | None = None
    ) -> None:
        body: dict[str, Any] = {"status": dict(status)}
        if at is not None:  # the API server applies the patch only at this version, and answers 409 otherwise
            body["metadata"] = {"resourceVersion": at}
        try:
            await self._call(
                "PATCH",
                resource_of(kind).path(namespace, name) + "/status",
                body=body,
                content_type="application/merge-patch+json",
                params={"fieldManager": FIELD_MANAGER},
            )
        except ApiError as err:
            if err.status == 409:
                raise Conflict(str(err)) from err
            if err.status == 404:
                raise LookupError(f"no {kind} {name} in {namespace}") from err
            raise

    async def get(self, kind: str, namespace: str, name: str) -> dict[str, Any] | None:
        resource = resource_of(kind)
        found = await self._call("GET", resource.path(namespace, name), absent=True)
        if found is not None:
            found.setdefault("kind", kind)
            found.setdefault("apiVersion", resource.api_version)
        return found

    async def listed(self, kind: str, namespace: str) -> list[dict[str, Any]]:
        resource = resource_of(kind)
        listed = await self._call("GET", resource.path(namespace), absent=True)
        found = []
        for item in (listed or {}).get("items", []):
            item.setdefault("kind", kind)
            item.setdefault("apiVersion", resource.api_version)
            found.append(item)
        return found

    async def labelled(self, selector: Mapping[str, str]) -> list[dict[str, Any]]:
        found = []
        query = ",".join(f"{k}={v}" for k, v in sorted(selector.items()))
        for kind, resource in RESOURCES.items():
            listed = await self._call(
                "GET", resource.path(self.namespaces.of(kind)), params={"labelSelector": query}, absent=True
            )
            for item in (listed or {}).get("items", []):
                item.setdefault("kind", kind)
                item.setdefault("apiVersion", resource.api_version)
                found.append(item)
        return found

    async def ready(self, kind: str, namespace: str, name: str, within: float) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + within
        while True:
            found = await self.get(kind, namespace, name)
            if found is not None and available(found):
                return
            if loop.time() >= deadline:
                raise NotReady(f"{kind} {name} within {within:g} s")
            await asyncio.sleep(min(POLL, max(deadline - loop.time(), 0.0)))


def available(workload: Mapping[str, Any]) -> bool:
    """Every replica of the workload's current generation updated and available."""
    status = workload.get("status") or {}
    wanted = (workload.get("spec") or {}).get("replicas", 1)
    observed = status.get("observedGeneration", 0) >= (workload.get("metadata") or {}).get("generation", 0)
    updated = status.get("updatedReplicas", 0) >= wanted
    return bool(observed and updated and status.get("availableReplicas", 0) >= wanted)


def _message(text: str) -> str:
    """The message of a Status the API server answers with, else its text."""
    try:
        found = json.loads(text)
    except ValueError:
        return text
    return str(found.get("message", text)) if isinstance(found, dict) else text
