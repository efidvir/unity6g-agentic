"""The REST interface of the catalog service u6g-catalog: the type catalog, read-only over a built index
(specification Section 6.5), and the register of published descriptor versions (u6g_catalog.register).

- GET /v1/entries?kind=&area=        the references of the entries, filtered
- GET /v1/entries/{id}@{version}     one entry, with its kind, owner, deprecation and digest
- GET /v1/resolve?ref=               a reference of a descriptor or an envelope, resolved to its digest
- GET /v1/latest/{id}                the latest version of an entry
- GET /v1/reason-codes/{code}        the entry of a reason code
- GET /v1/health                     readiness, with the digest of the index served
- PUT /v1/agents/{id}@{version}      registers a published version: {"artifact": "oci://..."}; 201 when
                                     recorded, 200 when the register holds that artifact for it already
- GET /v1/agents?publisher=&domain=  the registered versions, filtered
- GET /v1/agents/{id}                the versions registered for a descriptor, and the latest
- GET /v1/agents/{id}@{version}      the record of a registered version

The register's routes exist where the service keeps a register."""

import asyncio
import json
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from u6g_catalog.build import parse_ref
from u6g_catalog.register import Registrar, RegistrationError
from u6g_catalog.snapshot import sha256

REGISTRATION = '{"artifact": "oci://<registry>/<publisher>/<descriptor-name>@sha256:<hex>"}'


def create_app(
    index: dict[str, Any], index_digest: str | None = None, registrar: Registrar | None = None
) -> FastAPI:
    app = FastAPI(title="u6g-catalog", description=__doc__)
    entries: dict[str, dict[str, Any]] = index["entries"]
    served = index_digest or sha256(repr(sorted(entries)).encode())

    @app.exception_handler(StarletteHTTPException)
    async def http_error(_request: Request, err: StarletteHTTPException) -> JSONResponse:
        return JSONResponse(status_code=err.status_code, content={"message": err.detail})

    def summary(ref: str) -> dict[str, Any]:
        e = entries[ref]
        return {"ref": ref, "kind": e["kind"], "deprecated": e["deprecated"], "digest": e["digest"]}

    @app.get("/v1/health")
    async def health() -> dict[str, Any]:
        found: dict[str, Any] = {"status": "ok", "entries": len(entries), "index": served}
        if registrar is not None:
            found["registered"] = len(registrar.register.records())
        return found

    @app.get("/v1/entries")
    async def list_entries(
        kind: str | None = Query(default=None),
        area: str | None = Query(default=None),
    ) -> dict[str, Any]:
        refs = [
            ref
            for ref, e in entries.items()
            if (kind is None or e["kind"] == kind) and (area is None or e["id"].split("/")[0] == area)
        ]
        return {"entries": [summary(ref) for ref in refs]}

    @app.get("/v1/entries/{ref:path}")
    async def get_entry(ref: str) -> dict[str, Any]:
        if ref not in entries:
            raise HTTPException(status_code=404, detail=f"no entry {ref}")
        return entries[ref]

    @app.get("/v1/resolve")
    async def resolve(ref: str = Query(...)) -> dict[str, Any]:
        parsed = parse_ref(ref)
        if parsed is None:
            raise HTTPException(status_code=400, detail=f"{ref!r} is not a catalog reference with a version")
        key = f"{parsed[0]}@{parsed[1]}"
        if key not in entries:
            raise HTTPException(status_code=404, detail=f"{ref} does not resolve")
        return summary(key)

    @app.get("/v1/latest/{entry_id:path}")
    async def latest(entry_id: str) -> dict[str, Any]:
        version = index["latest"].get(entry_id)
        if version is None:
            raise HTTPException(status_code=404, detail=f"no entry {entry_id}")
        return summary(f"{entry_id}@{version}")

    @app.get("/v1/reason-codes/{code}")
    async def reason_code(code: str) -> dict[str, Any]:
        ref = index["reasonCodes"].get(code)
        if ref is None:
            raise HTTPException(status_code=404, detail=f"no reason code {code}")
        return entries[ref]

    if registrar is not None:
        _register_routes(app, registrar)
    return app


def _register_routes(app: FastAPI, registrar: Registrar) -> None:
    register = registrar.register

    @app.put("/v1/agents/{ref:path}")
    async def add(ref: str, request: Request) -> JSONResponse:
        agent_id, at, version = ref.partition("@")
        if not at:
            raise HTTPException(status_code=400, detail="a registration names <id>@<version>")
        try:
            body = json.loads(await request.body())
        except (json.JSONDecodeError, UnicodeDecodeError):
            body = None
        if not isinstance(body, dict) or set(body) != {"artifact"} or not isinstance(body["artifact"], str):
            raise HTTPException(status_code=400, detail=f"the body of a registration is {REGISTRATION}")
        try:
            status, record = await asyncio.to_thread(registrar.add, agent_id, version, body["artifact"])
        except RegistrationError as err:
            raise HTTPException(status_code=err.status, detail=str(err)) from err
        return JSONResponse(status_code=status, content=record)

    @app.get("/v1/agents")
    async def listed(
        publisher: str | None = Query(default=None),
        domain: str | None = Query(default=None),
    ) -> dict[str, Any]:
        return {
            "agents": [
                record
                for record in register.records()
                if (publisher is None or record["publisher"] == publisher)
                and (domain is None or record.get("domain") == domain)
            ]
        }

    @app.get("/v1/agents/{ref:path}")
    async def get(ref: str) -> dict[str, Any]:
        agent_id, at, version = ref.partition("@")
        if at:
            record = register.get(agent_id, version)
            if record is None:
                raise HTTPException(status_code=404, detail=f"no registered version {ref}")
            return record
        versions = register.versions(agent_id)
        if not versions:
            raise HTTPException(status_code=404, detail=f"no registered version of {agent_id}")
        return {"id": agent_id, "versions": versions, "latest": versions[-1]}
