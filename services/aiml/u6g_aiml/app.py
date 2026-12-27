"""The HTTP interface of the framework's process in an AI/ML domain (specification Sections 16.1 and 16.2):

- POST /v1/instantiations            an instantiation request (schemas/admission/instantiation-request);
                                     202 and its record in progress, at its Location, while admission runs
                                     its steps; 200 and its record for a request taken already, which a run
                                     that stopped runs again; 409 for its identity with other content; 422 for
                                     a request of another form
- GET  /v1/instantiations/{id}       the record of a request, with the steps run so far
- GET  /v1/entries/{instance}        the registry's entry of an instance
- GET  /v1/history/{instance}        the transitions of its authority state, in their order
- GET  /v1/keys                      the public key set of the AI/ML domain's signing key, a JWKS, which the
                                     agent hosts of the DMOs verify its grants and records with, once a site
                                     has taken it into their key sets
- GET  /v1/health                    the AI/ML domain and the requests running
- POST /v1/evaluations               an immediate evaluation of one instance at the generation the registry
                                     holds (schemas/eval/immediate-evaluation): 200 and the evaluation
                                     (schemas/eval/evaluation), its report published on the agent's topic;
                                     409 for an instance the registry does not hold, another generation, or
                                     an instance evaluation does not evaluate; 422 for a body of another
                                     form; 404 where the domain evaluates nothing
- GET  /v1/evaluations/{id}          an evaluation by its identity
- GET  /v1/assurance/{instance}      the latest evaluation of an instance, with its report

An instance's identity, <domain>/<descriptor-id>/<local-id>, stands in the path as it is written."""

import asyncio
import logging
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException
from u6g.fabric.token import KeySet
from u6g.generated.admission.instantiation_request_schema import InstantiationRequest
from u6g.generated.eval.immediate_evaluation_schema import ImmediateEvaluation
from u6g_admission.admission import Admission, Conflict
from u6g_eval.service import EvaluationRefused, EvaluationService
from u6g_registry.registry import Registry

logger = logging.getLogger(__name__)


def _json(model: BaseModel) -> Any:
    return model.model_dump(mode="json", by_alias=True, exclude_none=True)


def _whole(model: BaseModel) -> Any:
    """The JSON form of a model whose schema requires every field, its nulls with it (an evaluation)."""
    return model.model_dump(mode="json", by_alias=True)


def _problems(err: ValidationError) -> list[str]:
    return [
        f"{'.'.join(str(p) for p in e['loc']) or 'the whole'}: {e['msg']}"
        for e in err.errors(include_url=False)
    ]


def create_app(
    admission: Admission, registry: Registry, evaluation: EvaluationService | None = None
) -> FastAPI:
    app = FastAPI(title="u6g-aiml", description=__doc__)
    running: set[asyncio.Task[Any]] = set()

    @app.exception_handler(StarletteHTTPException)
    async def http_error(_request: Request, err: StarletteHTTPException) -> JSONResponse:
        return JSONResponse(status_code=err.status_code, content={"message": err.detail})

    def missing(what: str) -> JSONResponse:
        return JSONResponse(status_code=404, content={"message": f"no {what}"})

    def ended(task: asyncio.Task[Any]) -> None:
        running.discard(task)
        if not task.cancelled() and task.exception() is not None:
            logger.warning("an admission stopped, its record left in progress: %s", task.exception())

    @app.post("/v1/instantiations")
    async def instantiate(request: Request) -> JSONResponse:
        try:
            asked = InstantiationRequest.model_validate(await request.json())
        except ValidationError as err:
            return JSONResponse(
                status_code=422, content={"message": "no instantiation request", "problems": _problems(err)}
            )
        except ValueError as err:
            return JSONResponse(status_code=422, content={"message": f"no JSON: {err}", "problems": []})
        try:
            taken = await admission.take(asked)
        except Conflict as err:
            return JSONResponse(status_code=409, content={"message": str(err)})
        if not taken.runs:
            return JSONResponse(status_code=200, content=_json(taken.record))
        task = asyncio.create_task(admission.run(asked), name=f"admission {asked.id}")
        running.add(task)
        task.add_done_callback(ended)
        headers = {"Location": f"/v1/instantiations/{asked.id}"}
        return JSONResponse(
            status_code=202 if taken.new else 200, content=_json(taken.record), headers=headers
        )

    @app.get("/v1/instantiations/{request_id}")
    async def instantiation(request_id: str) -> JSONResponse:
        found = await admission.record(request_id)
        return missing(f"request {request_id}") if found is None else JSONResponse(content=_json(found))

    @app.get("/v1/entries/{instance:path}")
    async def entry(instance: str, generation: int | None = None) -> JSONResponse:
        found = await registry.store.entry(instance, generation)
        named = (
            f"entry of {instance}"
            if generation is None
            else f"entry of generation {generation} of {instance}"
        )
        return missing(named) if found is None else JSONResponse(content=_json(found))

    @app.get("/v1/history/{instance:path}")
    async def history(instance: str) -> JSONResponse:
        if await registry.store.entry(instance) is None:
            return missing(f"entry of {instance}")
        return JSONResponse(content=[_json(t) for t in await registry.store.history(instance)])

    @app.get("/v1/keys")
    async def keys() -> dict[str, Any]:
        return KeySet.of(admission.signer.public_key()).to_jwks()

    @app.get("/v1/health")
    async def health() -> dict[str, Any]:
        return {"status": "ok", "domain": admission.issuer, "running": len(running)}

    @app.post("/v1/evaluations")
    async def evaluate(request: Request) -> JSONResponse:
        if evaluation is None:
            return missing("evaluation in this AI/ML domain")
        try:
            asked = ImmediateEvaluation.model_validate(await request.json())
        except ValidationError as err:
            return JSONResponse(
                status_code=422, content={"message": "no immediate evaluation", "problems": _problems(err)}
            )
        except ValueError as err:
            return JSONResponse(status_code=422, content={"message": f"no JSON: {err}", "problems": []})
        try:
            found = await evaluation.evaluate(asked.instance, asked.generation)
        except EvaluationRefused as err:
            return JSONResponse(status_code=409, content={"message": str(err), "problems": err.reasons})
        return JSONResponse(content=_whole(found), headers={"Location": f"/v1/evaluations/{found.id}"})

    @app.get("/v1/evaluations/{evaluation_id}")
    async def evaluated(evaluation_id: str) -> JSONResponse:
        found = None if evaluation is None else evaluation.kept(evaluation_id)
        return (
            missing(f"evaluation {evaluation_id}") if found is None else JSONResponse(content=_whole(found))
        )

    @app.get("/v1/assurance/{instance:path}")
    async def assurance(instance: str) -> JSONResponse:
        found = None if evaluation is None else evaluation.latest(instance)
        return missing(f"evaluation of {instance}") if found is None else JSONResponse(content=_whole(found))

    return app


__all__ = ["create_app"]
