"""A stand-in of an OCI registry for the tests of u6g publish: the part of the distribution API v1.1 the
toolchain uses, in memory.

- Blobs: HEAD and GET by digest; an upload begun with POST /blobs/uploads/ (202 and its Location) and ended
  with PUT on that location, ?digest=, which the registry checks.
- Manifests: PUT by tag or digest, the digest the registry's own over the bytes; GET and HEAD by either; a
  manifest whose blobs are missing is refused (400), as registries refuse it. Tags and manifests belong to
  their repository; blobs are shared by digest.
- Referrers: GET /referrers/<digest>, an image index of the repository's manifests whose subject is that
  digest, each with its artifactType and annotations; filtered by ?artifactType=.
- Optionally token authentication: 401 with a Bearer challenge naming the token service, which answers a
  token to the basic credentials given.
- Images: an image's manifest held in a repository as a build pushes it (image), for the images a descriptor
  names."""

import asyncio
import base64
import hashlib
import json
import re
import uuid
from typing import Any

import httpx
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

MANIFEST = "application/vnd.oci.image.manifest.v1+json"
INDEX = "application/vnd.oci.image.index.v1+json"
PATH = re.compile(
    r"^(?P<name>[a-z0-9._/-]+?)/(?P<kind>blobs/uploads|blobs|manifests|referrers)/?(?P<ref>[^/]*)$"
)


def sha256(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


class OciRegistry:
    def __init__(self, credentials: tuple[str, str] | None = None) -> None:
        self.blobs: dict[str, bytes] = {}
        self.manifests: dict[str, bytes] = {}
        self.held: set[tuple[str, str]] = set()  # (repository, manifest digest)
        self.tags: dict[tuple[str, str], str] = {}  # (repository, tag) -> manifest digest
        self.uploads: set[str] = set()
        self.credentials = credentials
        self.token = uuid.uuid4().hex
        self.referrers_api = True
        self.requests: list[tuple[str, str]] = []
        self.app = Starlette(
            routes=[
                Route("/token", self.issue, methods=["GET"]),
                Route("/v2/{rest:path}", self.handle, methods=["GET", "HEAD", "POST", "PUT"]),
            ]
        )

    def image(self, repository: str, name: str) -> str:
        """An image's manifest held in the repository, as a build pushes it, with no layers; its digest."""
        config = json.dumps({"architecture": "amd64", "os": "linux", "config": {"Labels": {"name": name}}})
        self.blobs[sha256(config.encode())] = config.encode()
        body = json.dumps(
            {
                "schemaVersion": 2,
                "mediaType": MANIFEST,
                "config": {
                    "mediaType": "application/vnd.oci.image.config.v1+json",
                    "digest": sha256(config.encode()),
                    "size": len(config.encode()),
                },
                "layers": [],
            }
        ).encode()
        self.manifests[sha256(body)] = body
        self.held.add((repository, sha256(body)))
        return sha256(body)

    async def issue(self, request: Request) -> Response:
        expected = "Basic " + base64.b64encode(":".join(self.credentials or ("", "")).encode()).decode()
        if request.headers.get("authorization") != expected:
            return JSONResponse({"errors": [{"code": "UNAUTHORIZED"}]}, 401)
        return JSONResponse({"token": self.token})

    def _denied(self, request: Request) -> Response | None:
        if self.credentials is None or request.headers.get("authorization") == f"Bearer {self.token}":
            return None
        challenge = f'Bearer realm="{request.base_url}token",service="standin",scope="repository:x:pull,push"'
        return JSONResponse(
            {"errors": [{"code": "UNAUTHORIZED"}]}, 401, headers={"WWW-Authenticate": challenge}
        )

    async def handle(self, request: Request) -> Response:
        self.requests.append((request.method, request.url.path))
        denied = self._denied(request)
        if denied is not None:
            return denied
        found = PATH.match(request.path_params["rest"])
        if found is None:
            return JSONResponse({"errors": [{"code": "NAME_UNKNOWN"}]}, 404)
        name, kind, ref = found["name"], found["kind"], found["ref"]
        body = await request.body()
        if kind == "blobs/uploads":
            return self._upload(request, name, ref, body)
        if kind == "blobs":
            if ref not in self.blobs:
                return Response(status_code=404)
            return Response(b"" if request.method == "HEAD" else self.blobs[ref], 200)
        if kind == "manifests":
            return self._manifest(request, name, ref, body)
        return self._referrers(request, name, ref)

    def _upload(self, request: Request, name: str, ref: str, body: bytes) -> Response:
        if request.method == "POST" and not ref:
            upload = uuid.uuid4().hex
            self.uploads.add(upload)
            return Response(status_code=202, headers={"Location": f"/v2/{name}/blobs/uploads/{upload}"})
        if request.method == "PUT" and ref in self.uploads:
            digest = request.query_params.get("digest")
            if digest != sha256(body):
                return JSONResponse({"errors": [{"code": "DIGEST_INVALID"}]}, 400)
            self.uploads.discard(ref)
            self.blobs[digest] = body
            return Response(status_code=201, headers={"Location": f"/v2/{name}/blobs/{digest}"})
        return JSONResponse({"errors": [{"code": "BLOB_UPLOAD_UNKNOWN"}]}, 404)

    def _manifest(self, request: Request, name: str, ref: str, body: bytes) -> Response:
        if request.method == "PUT":
            if request.headers.get("content-type") != MANIFEST:
                return JSONResponse({"errors": [{"code": "MANIFEST_INVALID"}]}, 400)
            value = json.loads(body)
            needed = [value["config"]["digest"], *(layer["digest"] for layer in value["layers"])]
            if any(d not in self.blobs for d in needed):
                return JSONResponse({"errors": [{"code": "MANIFEST_BLOB_UNKNOWN"}]}, 400)
            digest = sha256(body)
            if ref.startswith("sha256:") and ref != digest:
                return JSONResponse({"errors": [{"code": "DIGEST_INVALID"}]}, 400)
            self.manifests[digest] = body
            self.held.add((name, digest))
            if not ref.startswith("sha256:"):
                self.tags[(name, ref)] = digest
            headers = {"Docker-Content-Digest": digest, "Location": f"/v2/{name}/manifests/{digest}"}
            if "subject" in value:
                headers["OCI-Subject"] = value["subject"]["digest"]
            return Response(status_code=201, headers=headers)
        digest = self.tags.get((name, ref), ref)
        if (name, digest) not in self.held:
            return JSONResponse({"errors": [{"code": "MANIFEST_UNKNOWN"}]}, 404)
        content = b"" if request.method == "HEAD" else self.manifests[digest]
        return Response(content, 200, media_type=MANIFEST, headers={"Docker-Content-Digest": digest})

    def _referrers(self, request: Request, name: str, subject: str) -> Response:
        if not self.referrers_api:
            return JSONResponse({"errors": [{"code": "NAME_UNKNOWN"}]}, 404)
        wanted = request.query_params.get("artifactType")
        found: list[dict[str, Any]] = []
        for digest, raw in sorted(self.manifests.items()):
            if (name, digest) not in self.held:
                continue
            value = json.loads(raw)
            if value.get("subject", {}).get("digest") != subject:
                continue
            if wanted is not None and value.get("artifactType") != wanted:
                continue
            found.append(
                {
                    "mediaType": MANIFEST,
                    "digest": digest,
                    "size": len(raw),
                    "artifactType": value.get("artifactType"),
                    "annotations": value.get("annotations", {}),
                }
            )
        return JSONResponse({"schemaVersion": 2, "mediaType": INDEX, "manifests": found}, media_type=INDEX)


class SyncAsgi(httpx.BaseTransport):
    """A synchronous transport to an ASGI application, each request run to its end on a loop of its own: the
    client of the toolchain is synchronous, as the command line is."""

    def __init__(self, app: Any) -> None:
        self.app = app

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        async def call() -> tuple[int, list[tuple[str, str]], bytes]:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(self.app)) as client:
                answer = await client.request(
                    request.method, request.url, headers=request.headers, content=request.read()
                )
                return answer.status_code, list(answer.headers.multi_items()), await answer.aread()

        status, headers, content = asyncio.run(call())
        kept = [(k, v) for k, v in headers if k.lower() not in ("content-length", "content-encoding")]
        return httpx.Response(status, headers=kept, content=content)


__all__ = ["INDEX", "MANIFEST", "OciRegistry", "SyncAsgi", "sha256"]
