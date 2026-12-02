"""The proxy and its administration port.

The proxy forwards every request to the controller's northbound interface and returns its answer, except where
a request meets an armed fault (faults.py), and except its own path, /u6g/version, which reports the
controller's interface version: the release the build carries, checked against the binding's versions when the
proxy starts, with the revision of the component's image from tfs-build-info, or the version of an armed
versionChange.

    GET /u6g/version    {"controller", "interface", "version", "binding", "versions",
                         "build": {"component", "revision", "image", "imageId", "source", "tag",
                                   "deployFilesRevision", "deployedAt"}}
                        503 where tfs-build-info cannot be read

The administration port arms and clears the faults and reads the log of the latest requests:

    GET /faults, POST /faults, DELETE /faults, DELETE /faults/<id>, GET /log, DELETE /log, GET /healthz

A forwarded request reaches the controller with its method, path, query, headers and body, the hop-by-hop
headers left out; a controller that cannot be reached is answered 502, one that does not answer in time
504."""

import asyncio
import re
from collections.abc import Awaitable, Callable, MutableMapping
from datetime import UTC, datetime
from typing import Any

import httpx
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from u6g_faultproxy.buildinfo import BuildInfoError, read_build_info
from u6g_faultproxy.faults import Entry, Fault, FaultError, FaultTable
from u6g_faultproxy.settings import Settings

Scope = MutableMapping[str, Any]
Message = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]

OWN_PREFIX = "/u6g/"
VERSION_PATH = "/u6g/version"
IDEMPOTENCY_HEADER = "idempotency-key"
HOP_BY_HOP = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
        "host",
        "content-length",
        "content-encoding",
    }
)
ACKNOWLEDGEMENTS: tuple[tuple[re.Pattern[str], Callable[[re.Match[str]], dict[str, Any]]], ...] = (
    (re.compile(r"^/tfs-api/device/(?P<d>.+)$"), lambda m: {"device_uuid": {"uuid": m["d"]}}),
    (re.compile(r"^/tfs-api/link/(?P<l>.+)$"), lambda m: {"link_uuid": {"uuid": m["l"]}}),
    (
        re.compile(r"^/tfs-api/context/(?P<c>[^/]+)/service/(?P<s>.+)$"),
        lambda m: {"context_id": {"context_uuid": {"uuid": m["c"]}}, "service_uuid": {"uuid": m["s"]}},
    ),
    (
        re.compile(r"^/tfs-api/context/(?P<c>[^/]+)/slice/(?P<s>.+)$"),
        lambda m: {"context_id": {"context_uuid": {"uuid": m["c"]}}, "slice_uuid": {"uuid": m["s"]}},
    ),
)
"""The acknowledgement of the tfs-api for a request that changes an object: the object's identifier."""


def acknowledgement(path: str) -> dict[str, Any]:
    for pattern, answer in ACKNOWLEDGEMENTS:
        match = pattern.match(path)
        if match is not None:
            return answer(match)
    return {}


def _describe(err: BaseException) -> str:
    return f"{type(err).__name__}: {err}" if str(err) else type(err).__name__


class Proxy:
    """The proxy's ASGI application."""

    def __init__(self, settings: Settings, table: FaultTable, client: httpx.AsyncClient) -> None:
        self.settings = settings
        self.table = table
        self.client = client

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            return
        loop = asyncio.get_running_loop()
        arrived = loop.time()
        request = Request(scope, receive)
        body = await request.body()
        method, path = request.method, str(scope["path"])
        key = request.headers.get(IDEMPOTENCY_HEADER)

        def record(fault: Fault | None, forwarded: bool, upstream: int | None, answered: int | None) -> None:
            behavior = fault.behavior if fault is not None else None
            entry = Entry(
                datetime.now(UTC),
                method,
                path,
                fault.id if fault else None,
                behavior,
                forwarded,
                upstream,
                answered,
                key,
            )
            self.table.record(entry)

        if path == VERSION_PATH and method == "GET":
            status, data, change = self.version()
            record(change, False, None, status)
            await JSONResponse(data, status)(scope, receive, send)
            return
        if path.startswith(OWN_PREFIX):
            record(None, False, None, 404)
            await JSONResponse({"message": f"the proxy has no {method} {path}"}, 404)(scope, receive, send)
            return
        fault = self.table.take(method, path)
        upstream: int | None = None
        response: Response
        if fault is None:
            upstream, response = await self.forward(scope, method, request, body)
            record(None, True, upstream, response.status_code)
            await response(scope, receive, send)
            return
        try:
            if fault.behavior in ("timeout", "silence") and fault.forward:
                upstream, _ = await self.forward(scope, method, request, body)
            if fault.behavior == "reject":
                response = JSONResponse({"message": fault.message}, fault.status)
            elif fault.behavior == "ackWithoutEffect":
                response = JSONResponse(acknowledgement(path), 200)
            elif fault.behavior == "timeout":
                remaining = fault.delay_s - (loop.time() - arrived)
                if remaining > 0:
                    await asyncio.sleep(remaining)
                response = JSONResponse({"message": "the controller did not answer in time"}, 504)
            else:
                if await self._hold(receive, fault.delay_s - (loop.time() - arrived)):
                    record(fault, fault.forward, upstream, None)
                    return
                response = JSONResponse({"message": "the controller did not answer in time"}, 504)
        except asyncio.CancelledError:
            record(fault, fault.forward, upstream, None)
            raise
        record(fault, fault.forward, upstream, response.status_code)
        await response(scope, receive, send)

    @staticmethod
    async def _hold(receive: Receive, limit_s: float) -> bool:
        """Holds the request without an answer until the client leaves (True) or the limit passes (False)."""
        try:
            async with asyncio.timeout(max(0.0, limit_s)):
                while True:
                    message = await receive()
                    if message["type"] == "http.disconnect":
                        return True
        except TimeoutError:
            return False

    async def forward(
        self, scope: Scope, method: str, request: Request, body: bytes
    ) -> tuple[int | None, Response]:
        """The controller's answer to the request: its status and the response to return."""
        raw = scope.get("raw_path") or str(scope["path"]).encode()
        target = raw.decode("latin-1")
        query = scope.get("query_string") or b""
        if query:
            target += "?" + query.decode("latin-1")
        headers = [(k, v) for k, v in request.headers.items() if k.lower() not in HOP_BY_HOP]
        try:
            async with asyncio.timeout(self.settings.upstream_timeout_s):
                answer = await self.client.request(method, target, headers=headers, content=body)
        except (TimeoutError, httpx.TimeoutException):
            return None, JSONResponse({"message": "the controller did not answer in time"}, 504)
        except httpx.HTTPError as err:
            return None, JSONResponse({"message": f"the controller cannot be reached: {_describe(err)}"}, 502)
        response = Response(answer.content, answer.status_code)
        response.raw_headers = [
            (k.encode("latin-1"), v.encode("latin-1"))
            for k, v in answer.headers.multi_items()
            if k.lower() not in HOP_BY_HOP
        ] + [(b"content-length", str(len(answer.content)).encode())]
        return answer.status_code, response

    def version(self) -> tuple[int, dict[str, Any], Fault | None]:
        """The answer of the version path: its status, its body and the version change it reports."""
        settings = self.settings
        try:
            build = read_build_info(settings.build_info).to_json(settings.build_component)
        except BuildInfoError as err:
            return 503, {"message": f"tfs-build-info cannot be read: {err}"}, None
        change = self.table.version()
        data = {
            "controller": settings.binding.controller,
            "interface": settings.binding.interface,
            "version": change.version if change is not None else settings.release,
            "binding": settings.binding.reference,
            "versions": str(settings.binding.versions),
            "build": build,
        }
        return 200, data, change


def admin_app(table: FaultTable) -> Starlette:
    """The administration port's ASGI application."""

    async def faults(request: Request) -> Response:
        if request.method == "GET":
            return JSONResponse({"faults": [f.to_json() for f in table.faults()]})
        if request.method == "DELETE":
            return JSONResponse({"cleared": table.clear()})
        try:
            data = await request.json()
        except ValueError:
            return JSONResponse({"message": "the body is not JSON"}, 400)
        try:
            fault = table.arm(data)
        except FaultError as err:
            return JSONResponse({"message": str(err)}, 400)
        return JSONResponse({"fault": fault.to_json()}, 201)

    async def fault(request: Request) -> Response:
        name = request.path_params["fault"]
        if table.clear(name) == 0:
            return JSONResponse({"message": f"no fault {name}"}, 404)
        return JSONResponse({"cleared": 1})

    async def log(request: Request) -> Response:
        if request.method == "DELETE":
            cleared = len(table.log)
            table.log.clear()
            return JSONResponse({"cleared": cleared})
        return JSONResponse({"entries": [e.to_json() for e in table.log]})

    async def health(request: Request) -> Response:
        return JSONResponse({"status": "ok"})

    return Starlette(
        routes=[
            Route("/faults", faults, methods=["GET", "POST", "DELETE"]),
            Route("/faults/{fault}", fault, methods=["DELETE"]),
            Route("/log", log, methods=["GET", "DELETE"]),
            Route("/healthz", health, methods=["GET"]),
        ]
    )


class Dispatch:
    """One application for the two ports: a request on the administration port goes to the administration
    application, every other to the proxy."""

    def __init__(self, proxy: Proxy, admin: Starlette, admin_port: int) -> None:
        self.proxy = proxy
        self.admin = admin
        self.admin_port = admin_port

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        server = scope.get("server")
        if scope["type"] == "http" and server is not None and server[1] == self.admin_port:
            await self.admin(scope, receive, send)
        else:
            await self.proxy(scope, receive, send)


__all__ = ["OWN_PREFIX", "VERSION_PATH", "Dispatch", "Proxy", "acknowledgement", "admin_app"]
