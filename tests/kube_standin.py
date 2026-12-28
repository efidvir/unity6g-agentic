"""A stand-in of the Kubernetes API server for the tests of the agent host's operator (u6g_agenthost.operator)
and of its side of the cluster (u6g_agenthost.kube): the part of the API the two use, in memory, served over
HTTP on 127.0.0.1 by aiohttp.

- Discovery: /version, /api, /api/v1, /apis and /apis/<group>/<version>, for the kinds it serves: ConfigMap,
  ServiceAccount, Service, Event and Namespace of the core group, Deployment, NetworkPolicy and the six kinds
  of agents.unity6g.io, and Strimzi's KafkaTopic and KafkaUser where asked (strimzi=True).
- Objects by kind, namespace and name, each with a uid, its creation time, a resource version from a counter
  that every change of every object renews, and a generation that every change of its content renews.
- GET of an object; lists in a namespace or across them, by label selector (k=v, k==v, k!=v, k, !k);
  watches from a resource version, sending ADDED, MODIFIED and DELETED as JSON lines until the server stops or
  the time asked passes.
- POST creates, a name generated where asked; PUT replaces at the resource version read, 409 where the object
  changed since; PATCH as server-side apply (application/apply-patch+yaml, sent as JSON), merge patch (RFC
  7386, 409 where it carries a resource version the object holds no more) or JSON patch (RFC 6902, 422 where a
  test fails), of the object or of its status subresource; DELETE
  marks an object with finalizers deleted (deletionTimestamp), and the object goes when its last finalizer
  does.
- A ConfigMap marked immutable keeps its data (422).
- A Deployment is available once written, unless its name is held back (stuck).
- Every request carries the bearer token, or is refused (401); refuse holds the (method, kind, name) the
  server answers 500 to."""

import asyncio
import copy
import json
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from aiohttp import web

VERBS = ["create", "delete", "deletecollection", "get", "list", "patch", "update", "watch"]


@dataclass(frozen=True)
class Kind:
    group: str
    version: str
    kind: str
    plural: str
    namespaced: bool
    status: bool
    """Whether the kind has a status subresource."""

    @property
    def api_version(self) -> str:
        return f"{self.group}/{self.version}" if self.group else self.version


AGENTS = [
    Kind("agents.unity6g.io", "v1alpha1", kind, plural, True, True)
    for kind, plural in (
        ("AgentInstance", "agentinstances"),
        ("Capability", "capabilities"),
        ("Binding", "bindings"),
        ("AuthorityCopy", "authoritycopies"),
        ("Hold", "holds"),
        ("Delegation", "delegations"),
    )
]
SERVED = [
    Kind("", "v1", "ConfigMap", "configmaps", True, False),
    Kind("", "v1", "ServiceAccount", "serviceaccounts", True, False),
    Kind("", "v1", "Service", "services", True, True),
    Kind("", "v1", "Event", "events", True, False),
    Kind("", "v1", "Namespace", "namespaces", False, True),
    Kind("apps", "v1", "Deployment", "deployments", True, True),
    Kind("networking.k8s.io", "v1", "NetworkPolicy", "networkpolicies", True, False),
    *AGENTS,
]
STRIMZI = [
    Kind("kafka.strimzi.io", "v1beta2", "KafkaTopic", "kafkatopics", True, True),
    Kind("kafka.strimzi.io", "v1beta2", "KafkaUser", "kafkausers", True, True),
]
SERVER_FIELDS = ("uid", "creationTimestamp", "resourceVersion", "generation", "deletionTimestamp")

Key = tuple[str, str, str, str]
"""An object by its group, plural, namespace ("" for a cluster-wide object) and name."""


class Refused(Exception):
    def __init__(self, code: int, reason: str, message: str) -> None:
        super().__init__(message)
        self.code, self.reason, self.message = code, reason, message


def failure(code: int, reason: str, message: str) -> web.Response:
    status = {"kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Failure"}
    return web.json_response({**status, "message": message, "reason": reason, "code": code}, status=code)


def merged(target: Any, patch: Any) -> Any:
    """RFC 7386: the target with the merge patch applied."""
    if not isinstance(patch, dict):
        return copy.deepcopy(patch)
    found = copy.deepcopy(target) if isinstance(target, dict) else {}
    for key, value in patch.items():
        if value is None:
            found.pop(key, None)
        else:
            found[key] = merged(found.get(key), value)
    return found


def _tokens(pointer: str) -> list[str]:
    return [t.replace("~1", "/").replace("~0", "~") for t in pointer.split("/")[1:]] if pointer else []


def _at(doc: Any, tokens: list[str]) -> Any:
    for token in tokens:
        doc = doc[int(token)] if isinstance(doc, list) else doc[token]
    return doc


def _add(doc: Any, tokens: list[str], value: Any) -> None:
    parent, last = _at(doc, tokens[:-1]), tokens[-1]
    if isinstance(parent, list):
        parent.insert(len(parent) if last == "-" else int(last), value)
    else:
        parent[last] = value


def _remove(doc: Any, tokens: list[str]) -> Any:
    parent, last = _at(doc, tokens[:-1]), tokens[-1]
    return parent.pop(int(last)) if isinstance(parent, list) else parent.pop(last)


def patched(doc: Mapping[str, Any], ops: list[dict[str, Any]]) -> dict[str, Any]:
    """RFC 6902: the document with the operations applied, all or none; Refused (422) where one fails."""
    found = copy.deepcopy(dict(doc))
    try:
        for op in ops:
            tokens = _tokens(op["path"])
            if op["op"] == "test":
                if _at(found, tokens) != op["value"]:
                    raise Refused(422, "Invalid", f"the test of {op['path']} failed")
            elif op["op"] == "add":
                _add(found, tokens, copy.deepcopy(op["value"]))
            elif op["op"] == "remove":
                _remove(found, tokens)
            elif op["op"] == "replace":
                _remove(found, tokens)
                _add(found, tokens, copy.deepcopy(op["value"]))
            elif op["op"] in ("move", "copy"):
                source = _tokens(op["from"])
                value = _remove(found, source) if op["op"] == "move" else copy.deepcopy(_at(found, source))
                _add(found, tokens, value)
            else:
                raise Refused(422, "Invalid", f"no operation {op['op']!r}")
    except (KeyError, IndexError, ValueError, TypeError) as err:
        raise Refused(422, "Invalid", f"the patch does not apply: {err!r}") from err
    return found


def selected(labels: Mapping[str, str], selector: str) -> bool:
    for term in filter(None, (t.strip() for t in selector.split(","))):
        if "!=" in term:
            key, value = term.split("!=", 1)
            if labels.get(key) == value:
                return False
        elif "=" in term:
            key, value = term.replace("==", "=").split("=", 1)
            if labels.get(key) != value:
                return False
        elif term.startswith("!"):
            if term[1:] in labels:
                return False
        elif term not in labels:
            return False
    return True


def _content(obj: Mapping[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in obj.items() if k not in ("metadata", "status", "kind", "apiVersion")}


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


class KubeStandin:
    def __init__(self, token: str = "standin-token", *, strimzi: bool = False) -> None:  # noqa: S107 - the stand-in's
        self.token = token
        self.kinds = [*SERVED, *(STRIMZI if strimzi else [])]
        self.objects: dict[Key, dict[str, Any]] = {}
        self.version = 0
        self.events: list[tuple[int, str, Key, dict[str, Any]]] = []
        self.changed = asyncio.Condition()
        self.stuck: set[str] = set()
        self.refuse: set[tuple[str, str, str]] = set()
        self.requests: list[tuple[str, str]] = []
        self.stopping = False
        self.runner: web.AppRunner | None = None
        self.url = ""

    async def start(self) -> str:
        app = web.Application()
        app.router.add_route("*", "/{tail:.*}", self.handle)
        self.runner = web.AppRunner(app, shutdown_timeout=0.5)
        await self.runner.setup()
        site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await site.start()
        self.url = f"http://127.0.0.1:{self.runner.addresses[0][1]}"
        return self.url

    async def stop(self) -> None:
        self.stopping = True
        async with self.changed:
            self.changed.notify_all()
        if self.runner is not None:
            await self.runner.cleanup()

    # What the tests read and change directly.

    def find(self, kind: str, namespace: str, name: str) -> dict[str, Any] | None:
        found = self._kind_named(kind)
        return copy.deepcopy(self.objects.get((found.group, found.plural, namespace, name)))

    def named(self, selector: str = "") -> list[str]:
        """Kind/name of every object whose labels the selector selects, Events aside."""
        return sorted(
            f"{o['kind']}/{o['metadata']['name']}"
            for o in self.objects.values()
            if o["kind"] != "Event" and selected(o["metadata"].get("labels") or {}, selector)
        )

    def _kind_named(self, kind: str) -> Kind:
        return next(k for k in self.kinds if k.kind == kind)

    # The API.

    async def handle(self, request: web.Request) -> web.StreamResponse:
        self.requests.append((request.method, request.path_qs))
        if request.headers.get("Authorization") != f"Bearer {self.token}":
            return failure(401, "Unauthorized", "the token is not the server's")
        try:
            return await self._handle(request)
        except Refused as err:
            return failure(err.code, err.reason, err.message)

    async def _handle(self, request: web.Request) -> web.StreamResponse:
        path = request.path
        if path == "/version":
            return web.json_response({"major": "1", "minor": "31", "gitVersion": "v1.31.0-standin"})
        if path == "/api":
            return web.json_response({"kind": "APIVersions", "versions": ["v1"]})
        if path == "/apis":
            return web.json_response(self._groups())
        parts = [p for p in path.split("/") if p]
        if parts[:1] == ["api"] and len(parts) >= 2:
            group, version, rest = "", parts[1], parts[2:]
        elif parts[:1] == ["apis"] and len(parts) >= 3:
            group, version, rest = parts[1], parts[2], parts[3:]
        else:
            raise Refused(404, "NotFound", "the server could not find the requested resource")
        if not rest:
            return self._resources(group, version)
        namespace = ""
        if rest[0] == "namespaces" and len(rest) >= 3 and rest[2] != "status":
            namespace, rest = rest[1], rest[2:]
        kind = next(
            (k for k in self.kinds if (k.group, k.version, k.plural) == (group, version, rest[0])), None
        )
        if kind is None or len(rest) > 3 or (len(rest) == 3 and rest[2] != "status"):
            raise Refused(404, "NotFound", "the server could not find the requested resource")
        name = rest[1] if len(rest) >= 2 else None
        status = len(rest) == 3
        if name is not None and (request.method, kind.kind, name) in self.refuse:
            raise Refused(500, "InternalError", f"{request.method} of {kind.kind} {name} refused by the test")
        if name is None:
            if request.method == "GET" and request.query.get("watch") in ("true", "1"):
                return await self._watch(request, kind, namespace)
            if request.method == "GET":
                return web.json_response(self._list(kind, namespace, request.query.get("labelSelector", "")))
            if request.method == "POST":
                return await self._create(kind, namespace, await request.json())
            raise Refused(405, "MethodNotAllowed", f"{request.method} of a collection")
        key = (kind.group, kind.plural, namespace, name)
        if request.method == "GET":
            return web.json_response(self._held(key, kind))
        if request.method == "DELETE":
            return web.json_response(await self._delete(key, kind))
        body = json.loads(await request.text())
        if request.method == "PUT":
            return web.json_response(await self._replace(key, kind, body))
        if request.method == "PATCH":
            kind_of_patch = request.content_type
            return web.json_response(
                await self._patch(key, kind, namespace, name, kind_of_patch, body, status)
            )
        raise Refused(405, "MethodNotAllowed", f"{request.method} of an object")

    def _groups(self) -> dict[str, Any]:
        groups: dict[str, str] = {}
        for kind in self.kinds:
            if kind.group:
                groups[kind.group] = kind.version
        return {
            "kind": "APIGroupList",
            "apiVersion": "v1",
            "groups": [
                {
                    "name": group,
                    "versions": [{"groupVersion": f"{group}/{version}", "version": version}],
                    "preferredVersion": {"groupVersion": f"{group}/{version}", "version": version},
                }
                for group, version in groups.items()
            ],
        }

    def _resources(self, group: str, version: str) -> web.Response:
        kinds = [k for k in self.kinds if (k.group, k.version) == (group, version)]
        if not kinds:
            raise Refused(404, "NotFound", "the server could not find the requested resource")
        resources = []
        for k in kinds:
            common = {"namespaced": k.namespaced, "kind": k.kind}
            resources.append({"name": k.plural, "singularName": k.kind.lower(), "verbs": VERBS, **common})
            if k.status:
                resources.append(
                    {
                        "name": f"{k.plural}/status",
                        "singularName": "",
                        "verbs": ["get", "patch", "update"],
                        **common,
                    }
                )
        group_version = f"{group}/{version}" if group else version
        return web.json_response(
            {"kind": "APIResourceList", "groupVersion": group_version, "resources": resources}
        )

    def _held(self, key: Key, kind: Kind) -> dict[str, Any]:
        found = self.objects.get(key)
        if found is None:
            raise Refused(404, "NotFound", f'{kind.plural} "{key[3]}" not found')
        return copy.deepcopy(found)

    def _list(self, kind: Kind, namespace: str, selector: str) -> dict[str, Any]:
        items = []
        for (group, plural, held_in, _), obj in sorted(self.objects.items()):
            if (group, plural) != (kind.group, kind.plural) or (namespace and held_in != namespace):
                continue
            if selected(obj["metadata"].get("labels") or {}, selector):
                items.append({k: v for k, v in copy.deepcopy(obj).items() if k not in ("kind", "apiVersion")})
        return {
            "kind": f"{kind.kind}List",
            "apiVersion": kind.api_version,
            "metadata": {"resourceVersion": str(self.version)},
            "items": items,
        }

    async def _watch(self, request: web.Request, kind: Kind, namespace: str) -> web.StreamResponse:
        since = int(request.query.get("resourceVersion") or self.version)
        selector = request.query.get("labelSelector", "")
        loop = asyncio.get_running_loop()
        deadline = loop.time() + float(request.query.get("timeoutSeconds") or 300)
        response = web.StreamResponse(headers={"Content-Type": "application/json"})
        await response.prepare(request)
        position = next((i for i, e in enumerate(self.events) if e[0] > since), len(self.events))
        try:
            while not self.stopping:
                async with self.changed:
                    if position >= len(self.events):
                        remaining = deadline - loop.time()
                        if remaining <= 0:
                            break
                        try:
                            await asyncio.wait_for(self.changed.wait(), remaining)
                        except TimeoutError:
                            break
                    batch, position = self.events[position:], len(self.events)
                for _, event, (group, plural, held_in, _), obj in batch:
                    if (group, plural) != (kind.group, kind.plural) or (namespace and held_in != namespace):
                        continue
                    if not selected(obj["metadata"].get("labels") or {}, selector):
                        continue
                    await response.write((json.dumps({"type": event, "object": obj}) + "\n").encode())
        except ConnectionError:
            pass
        return response

    async def _commit(self, key: Key, obj: dict[str, Any], event: str) -> dict[str, Any]:
        self.version += 1
        obj["metadata"]["resourceVersion"] = str(self.version)
        if event == "DELETED":
            self.objects.pop(key, None)
        else:
            self.objects[key] = obj
        self.events.append((self.version, event, key, copy.deepcopy(obj)))
        async with self.changed:
            self.changed.notify_all()
        if (
            event != "DELETED"
            and obj["metadata"].get("deletionTimestamp")
            and not obj["metadata"].get("finalizers")
        ):
            await self._commit(key, copy.deepcopy(obj), "DELETED")
        return copy.deepcopy(obj)

    def _settled(self, kind: Kind, obj: dict[str, Any], old: Mapping[str, Any] | None) -> dict[str, Any]:
        """The object as the server keeps it: its generation, and a Deployment's availability."""
        meta = obj["metadata"]
        if old is None:
            meta["generation"] = 1
        else:
            meta["generation"] = old["metadata"]["generation"] + (_content(obj) != _content(old))
            if old.get("immutable") and (obj.get("data"), obj.get("binaryData")) != (
                old.get("data"),
                old.get("binaryData"),
            ):
                raise Refused(422, "Invalid", "the data of a ConfigMap marked immutable does not change")
        if kind.kind == "Deployment" and meta["name"] not in self.stuck:
            replicas = (obj.get("spec") or {}).get("replicas", 1)
            obj["status"] = {
                "observedGeneration": meta["generation"],
                "replicas": replicas,
                "updatedReplicas": replicas,
                "readyReplicas": replicas,
                "availableReplicas": replicas,
            }
        obj["kind"], obj["apiVersion"] = kind.kind, kind.api_version
        return obj

    def _fresh(self, kind: Kind, namespace: str, body: Mapping[str, Any]) -> dict[str, Any]:
        obj = copy.deepcopy(dict(body))
        meta = obj.setdefault("metadata", {})
        for server_field in SERVER_FIELDS:
            meta.pop(server_field, None)
        if kind.namespaced:
            meta["namespace"] = namespace
        meta["uid"] = str(uuid.uuid4())
        meta["creationTimestamp"] = _now()
        if kind.status:
            obj.pop("status", None)
        return obj

    async def _create(self, kind: Kind, namespace: str, body: Mapping[str, Any]) -> web.Response:
        obj = self._fresh(kind, namespace, body)
        meta = obj["metadata"]
        if "name" not in meta:
            meta["name"] = f"{meta.get('generateName', 'object-')}{uuid.uuid4().hex[:5]}"
        key = (kind.group, kind.plural, namespace, meta["name"])
        if key in self.objects:
            raise Refused(409, "AlreadyExists", f'{kind.plural} "{meta["name"]}" already exists')
        return web.json_response(await self._commit(key, self._settled(kind, obj, None), "ADDED"), status=201)

    async def _replace(self, key: Key, kind: Kind, body: Mapping[str, Any]) -> dict[str, Any]:
        old = self._held(key, kind)
        read = (body.get("metadata") or {}).get("resourceVersion")
        if read is not None and read != old["metadata"]["resourceVersion"]:
            raise Refused(
                409, "Conflict", "the object has been modified; apply your changes to the latest version"
            )
        obj = copy.deepcopy(dict(body))
        meta = obj.setdefault("metadata", {})
        for server_field in SERVER_FIELDS:
            if server_field in old["metadata"]:
                meta[server_field] = old["metadata"][server_field]
            else:
                meta.pop(server_field, None)
        if kind.status:
            obj.pop("status", None)
            if "status" in old:
                obj["status"] = old["status"]
        return await self._commit(key, self._settled(kind, obj, old), "MODIFIED")

    async def _patch(
        self,
        key: Key,
        kind: Kind,
        namespace: str,
        name: str,
        content_type: str,
        body: Any,
        status: bool,
    ) -> dict[str, Any]:
        old = self.objects.get(key)
        if content_type == "application/apply-patch+yaml":
            if status:
                raise Refused(415, "UnsupportedMediaType", "the stand-in applies no status")
            if old is None:
                obj = self._fresh(kind, namespace, body)
                obj["metadata"]["name"] = name
                return await self._commit(key, self._settled(kind, obj, None), "ADDED")
            obj = {k: copy.deepcopy(v) for k, v in old.items() if k in ("metadata", "status")}
            obj.update({k: copy.deepcopy(v) for k, v in body.items() if k not in ("metadata", "status")})
            if not kind.status and "status" in body:
                obj["status"] = copy.deepcopy(body["status"])
            applied = body.get("metadata") or {}
            for field_name in ("labels", "annotations"):
                if field_name in applied:
                    obj["metadata"][field_name] = {
                        **old["metadata"].get(field_name, {}),
                        **applied[field_name],
                    }
            return await self._commit(key, self._settled(kind, obj, old), "MODIFIED")
        if old is None:
            raise Refused(404, "NotFound", f'{kind.plural} "{name}" not found')
        if content_type == "application/merge-patch+json":
            read = ((body.get("metadata") or {}) if isinstance(body, dict) else {}).get("resourceVersion")
            if read is not None and read != old["metadata"]["resourceVersion"]:
                raise Refused(
                    409, "Conflict", "the object has been modified; apply your changes to the latest version"
                )
            if status:
                obj = copy.deepcopy(old)
                obj["status"] = merged(old.get("status"), body.get("status"))
            else:
                main = {k: v for k, v in body.items() if not (kind.status and k == "status")}
                obj = merged(old, main)
        elif content_type == "application/json-patch+json":
            obj = patched(old, body)
            if kind.status and not status:
                obj["status"] = copy.deepcopy(old.get("status"))
                if obj["status"] is None:
                    obj.pop("status")
            elif status:
                kept = copy.deepcopy(old)
                kept["status"] = obj.get("status")
                kept["metadata"]["resourceVersion"] = obj["metadata"]["resourceVersion"]
                obj = kept
        else:
            raise Refused(415, "UnsupportedMediaType", f"no patch of the type {content_type}")
        for server_field in ("uid", "creationTimestamp", "generation", "deletionTimestamp"):
            if server_field in old["metadata"]:
                obj["metadata"][server_field] = old["metadata"][server_field]
        return await self._commit(key, self._settled(kind, obj, old), "MODIFIED")

    async def _delete(self, key: Key, kind: Kind) -> dict[str, Any]:
        obj = self._held(key, kind)
        if obj["metadata"].get("finalizers"):
            if not obj["metadata"].get("deletionTimestamp"):
                obj["metadata"]["deletionTimestamp"] = _now()
                return await self._commit(key, obj, "MODIFIED")
            return obj
        return await self._commit(key, obj, "DELETED")
