"""Admission's runs as Argo Workflows (specification Section 16.1; decision log 2026-12-23), for
config.workflow of kind argo: each request taken runs as a Workflow in the AI/ML domain's namespace, from the
WorkflowTemplate the chart installs (deploy/charts/u6g-aiml), whose one step, python -m u6g_aiml admit, calls
the process back to run the request's steps (POST /v1/instantiations/{id}/run, u6g_aiml.app) and ends once the
request is decided, admitted or refused. A step that ends otherwise fails, and Argo runs it again by the
template's retry strategy: after a run that stopped on an error of what admission reaches, and after the
process restarted, the steps run again as admission's steps repeat (u6g_admission.admission), and the workflow
keeps the history of each attempt.

A request's workflows carry the label unity6g.io/request, the first 32 hexadecimal digits of the SHA-256 of
the request's identity, which a label and a name of Kubernetes can hold whatever the identity, and the
identity itself in the annotation unity6g.io/request-id; each is named u6g-admission-<those digits>-<its
attempt>. A request taken again finds its workflow while one stands, and makes the next attempt where each
before it ended, so that a request whose workflow failed every retry runs again when it is posted again, as a
run that stopped does in the process.

The process reaches the Kubernetes API with its pod's service account, the token read at each call, as a
projected token is renewed while the process runs, and the role the chart grants it: the reading of its
WorkflowTemplate, which it checks at its start, and the creation and listing of workflows in its namespace.
The call back takes the identity of a request taken already and runs nothing a post of the request would not
run, so it opens nothing beyond what POST /v1/instantiations does."""

import asyncio
import hashlib
import os
import ssl
import sys
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol, TextIO
from urllib.parse import quote

import httpx
from pydantic import ValidationError
from u6g.generated.admission.instantiation_record_schema import InstantiationRecord

ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")
"""Where a pod's service account token and the cluster's certificate authority are mounted."""
REQUEST = "unity6g.io/request"
"""The label of a request's workflows: the digits of key_of."""
REQUEST_ID = "unity6g.io/request-id"
"""The annotation of a request's workflows: the request's identity."""
ENDED = frozenset({"Succeeded", "Failed", "Error"})
"""The phases of a workflow that has ended; one without a phase yet stands."""
POLL_S = 2.0
"""How long the step waits before it asks again while the request's steps run in the process."""
ARGO = "/apis/argoproj.io/v1alpha1/namespaces/{namespace}/{kind}"


class WorkflowRefused(Exception):
    """A workflow or template the Kubernetes API did not give or take, with its answer."""


class Workflows(Protocol):
    async def submit(self, request_id: str) -> str:
        """The name of the request's workflow that stands, or of the one it creates where none stands.
        WorkflowRefused where the API refuses it."""
        ...


def key_of(request_id: str) -> str:
    """The label of a request's workflows."""
    return hashlib.sha256(request_id.encode()).hexdigest()[:32]


def name_of(request_id: str, attempt: int) -> str:
    """The name of a request's workflow of an attempt, counted from 1."""
    return f"u6g-admission-{key_of(request_id)}-{attempt}"


def workflow_of(request_id: str, attempt: int, namespace: str, template: str) -> dict[str, Any]:
    """The Workflow of a request's attempt, from the template, with the request its argument."""
    return {
        "apiVersion": "argoproj.io/v1alpha1",
        "kind": "Workflow",
        "metadata": {
            "name": name_of(request_id, attempt),
            "namespace": namespace,
            "labels": {
                REQUEST: key_of(request_id),
                "app.kubernetes.io/part-of": "unity6g",
                "app.kubernetes.io/component": "admission",
            },
            "annotations": {REQUEST_ID: request_id},
        },
        "spec": {
            "workflowTemplateRef": {"name": template},
            "arguments": {"parameters": [{"name": "request", "value": request_id}]},
        },
    }


def attempt_of(workflow: Mapping[str, Any], request_id: str) -> int | None:
    """The attempt of one of the request's workflows; None for an object of another name or request."""
    metadata = workflow.get("metadata", {})
    name, prefix = str(metadata.get("name", "")), f"u6g-admission-{key_of(request_id)}-"
    held = metadata.get("annotations", {}).get(REQUEST_ID)
    suffix = name.removeprefix(prefix)
    if held != request_id or not name.startswith(prefix) or not suffix.isdigit():
        return None
    return int(suffix)


@dataclass(frozen=True)
class Account:
    """How the process reaches the Kubernetes API: the API server, the token's file and the certificate
    authority's file."""

    server: str
    token: Path
    authority: Path

    @classmethod
    def in_cluster(cls, environ: Mapping[str, str] = os.environ, mounted: Path = ACCOUNT) -> "Account":
        """The pod's service account; ValueError where the cluster names no API server or the pod carries no
        token."""
        host, port = environ.get("KUBERNETES_SERVICE_HOST"), environ.get("KUBERNETES_SERVICE_PORT")
        if not host or not port:
            raise ValueError("config.workflow is argo, and the pod names no Kubernetes API server")
        token, authority = mounted / "token", mounted / "ca.crt"
        if not token.is_file() or not authority.is_file():
            raise ValueError(f"config.workflow is argo, and the pod carries no service account at {mounted}")
        server = f"[{host}]" if ":" in host else host
        return cls(f"https://{server}:{port}", token, authority)

    def client(self) -> httpx.AsyncClient:
        """A client that trusts the cluster's certificate authority alone."""
        return httpx.AsyncClient(verify=ssl.create_default_context(cafile=str(self.authority)), timeout=10.0)


class ArgoWorkflows:
    """The workflows of config.workflow, through the Kubernetes API with the account's client."""

    def __init__(self, account: Account, namespace: str, template: str, client: httpx.AsyncClient) -> None:
        self.account = account
        self.namespace = namespace
        self.template = template
        self._client = client

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _call(self, method: str, path: str, **asked: Any) -> httpx.Response:
        try:
            token = self.account.token.read_text().strip()
            headers = {"Authorization": f"Bearer {token}"}
            return await self._client.request(method, self.account.server + path, headers=headers, **asked)
        except (OSError, httpx.HTTPError) as err:
            raise WorkflowRefused(f"the Kubernetes API gave no answer: {err!r}") from err

    def _path(self, kind: str) -> str:
        return ARGO.format(namespace=quote(self.namespace, safe=""), kind=kind)

    async def check(self) -> None:
        """WorkflowRefused unless the API gives the template, which the process checks at its start."""
        answer = await self._call("GET", f"{self._path('workflowtemplates')}/{quote(self.template, safe='')}")
        if answer.status_code != httpx.codes.OK:
            raise WorkflowRefused(
                f"the WorkflowTemplate {self.template} of namespace {self.namespace}: the Kubernetes API "
                f"answered {answer.status_code}: {answer.text[:300]}"
            )

    async def submit(self, request_id: str) -> str:
        selector = {"labelSelector": f"{REQUEST}={key_of(request_id)}"}
        answer = await self._call("GET", self._path("workflows"), params=selector)
        if answer.status_code != httpx.codes.OK:
            raise WorkflowRefused(f"the Kubernetes API answered {answer.status_code}: {answer.text[:300]}")
        attempts: dict[int, str] = {}
        for workflow in answer.json().get("items", []):
            attempt = attempt_of(workflow, request_id)
            if attempt is not None:
                attempts[attempt] = str(workflow.get("status", {}).get("phase") or "")
        standing = sorted(a for a, phase in attempts.items() if phase not in ENDED)
        if standing:
            return name_of(request_id, standing[-1])
        attempt = max(attempts, default=0) + 1
        body = workflow_of(request_id, attempt, self.namespace, self.template)
        answer = await self._call("POST", self._path("workflows"), json=body)
        if answer.status_code not in (httpx.codes.CREATED, httpx.codes.CONFLICT):
            raise WorkflowRefused(f"the Kubernetes API answered {answer.status_code}: {answer.text[:300]}")
        return name_of(request_id, attempt)  # a conflict is the same attempt, made by a call at the same time


async def step(
    service: str,
    request_id: str,
    client: httpx.AsyncClient,
    *,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    out: TextIO | None = None,
) -> int:
    """The workflow's step: has the process at service run the request's steps, and asks again while they run
    there; 0 once the request is decided, admitted or refused, 1 where the process did not decide it, which
    the template's retry strategy runs again. What it says goes to out, the standard error where none is
    given."""
    url = f"{service.rstrip('/')}/v1/instantiations/{quote(request_id, safe='')}/run"
    out = sys.stderr if out is None else out
    while True:
        try:
            answer = await client.post(url)
        except httpx.HTTPError as err:
            print(f"{request_id}: the process at {service} gave no answer: {err!r}", file=out)
            return 1
        if answer.status_code == httpx.codes.CONFLICT:
            await sleep(POLL_S)
            continue
        if answer.status_code != httpx.codes.OK:
            print(f"{request_id}: the process answered {answer.status_code}: {answer.text[:300]}", file=out)
            return 1
        try:
            record = InstantiationRecord.model_validate(answer.json())
        except (ValueError, ValidationError) as err:
            print(f"{request_id}: the process answered no record: {err}", file=out)
            return 1
        if record.state == "inProgress":
            print(f"{request_id}: the process answered its record in progress", file=out)
            return 1
        print(f"{request_id}: {record.state}", file=out)
        return 0


__all__ = [
    "ACCOUNT",
    "ENDED",
    "POLL_S",
    "REQUEST",
    "REQUEST_ID",
    "Account",
    "ArgoWorkflows",
    "WorkflowRefused",
    "Workflows",
    "attempt_of",
    "key_of",
    "name_of",
    "step",
    "workflow_of",
]
