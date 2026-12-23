"""Admission's runs as Argo Workflows (u6g_aiml.workflows; specification Section 16.1, decision log
2026-12-23).

- The workflows through the Kubernetes API, against an API in the test: a request's workflow is created from
  the template with the request's label, identity and argument and the token read at each call; a request
  taken again finds the workflow that stands and makes the next attempt where each before it ended, objects of
  another request or name counting for none and attempts the controller removed leaving their numbers taken; a
  conflict is the attempt made at the same time; what the API refuses or does not answer is WorkflowRefused;
  and the template is checked at the start.
- The names and labels hold any identity within the limits of Kubernetes, one per request and attempt.
- The pod's account: the API server and the token are the pod's, refused where either is missing.
- The step: a decided request is 0, a run in the process is asked again, and the rest is 1.
- The HTTP interface with workflows: a request taken is handed to its workflow and runs nowhere else; the call
  back runs it, answers 409 while it runs, 503 where it stopped and 404 for a request not taken; a workflow
  the API did not take answers 503, and the request posted again hands it on; the step against the process
  admits the request, and python -m u6g_aiml admit says when the process gives no answer.
- The process makes no workflows where the steps run in it, and refuses workflows outside a pod.
"""

import asyncio
import io
import json
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from test_admission import CATALOG, IMAGES_KEY, TRUST_STORE, AnsweringDomains
from test_agenthost import DESCRIPTOR
from test_aiml import BODY, INSTANCE, config_of
from test_lifecycle import until
from test_realization import NOW, REQUEST, SIGNER
from u6g_adapters_idmo.bus import Handler
from u6g_adapters_idmo.memory import MemoryBroker, MemoryBus
from u6g_admission.memory import MemoryDescriptors
from u6g_aiml.__main__ import main
from u6g_aiml.app import create_app
from u6g_aiml.process import Materials, Parts, load, parts_of, workflows_of
from u6g_aiml.workflows import (
    POLL_S,
    REQUEST_ID,
    Account,
    ArgoWorkflows,
    WorkflowRefused,
    attempt_of,
    key_of,
    name_of,
    step,
    workflow_of,
)
from u6g_aiml.workflows import REQUEST as LABEL

NAMESPACE = "u6g-aiml"
TEMPLATE = "u6g-admission"
LISTED = f"/apis/argoproj.io/v1alpha1/namespaces/{NAMESPACE}/workflows"
TEMPLATES = f"/apis/argoproj.io/v1alpha1/namespaces/{NAMESPACE}/workflowtemplates/"
DNS_LABEL = re.compile(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")


class Api:
    """The Kubernetes API of a namespace, for the workflows and the template: the workflows it holds by name,
    the calls it took with their tokens, and the code it answers each method with, where refusing sets one."""

    def __init__(self) -> None:
        self.workflows: dict[str, dict[str, Any]] = {}
        self.templates = {TEMPLATE}
        self.calls: list[tuple[str, str, str]] = []
        self.refusing: dict[str, int] = {}
        self.racing = False

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls.append((request.method, request.url.path, request.headers["authorization"]))
        refused = self.refusing.get(request.method)
        if refused is not None:
            return httpx.Response(refused, json={"kind": "Status", "code": refused})
        if request.url.path.startswith(TEMPLATES):
            name = request.url.path.rsplit("/", 1)[1]
            return httpx.Response(200 if name in self.templates else 404, json={"metadata": {"name": name}})
        assert request.url.path == LISTED
        if request.method == "GET":
            key, value = request.url.params["labelSelector"].split("=")
            items = [w for w in self.workflows.values() if w["metadata"]["labels"].get(key) == value]
            return httpx.Response(200, json={"kind": "WorkflowList", "items": items})
        body = json.loads(request.content)
        name = body["metadata"]["name"]
        if self.racing:  # another call made the same attempt between the listing and the creation
            self.workflows[name] = body
        if name in self.workflows:
            return httpx.Response(409, json={"kind": "Status", "reason": "AlreadyExists"})
        self.workflows[name] = body
        return httpx.Response(201, json=body)

    def ended(self, name: str, phase: str) -> None:
        self.workflows[name]["status"] = {"phase": phase}


def account_of(tmp_path: Path) -> Account:
    (tmp_path / "token").write_text("token-1\n")
    (tmp_path / "ca.crt").write_text("a certificate authority\n")
    return Account("https://10.43.0.1:443", tmp_path / "token", tmp_path / "ca.crt")


def workflows_with(api: Callable[[httpx.Request], httpx.Response], account: Account) -> ArgoWorkflows:
    client = httpx.AsyncClient(transport=httpx.MockTransport(api))
    return ArgoWorkflows(account, NAMESPACE, TEMPLATE, client)


# The workflows through the Kubernetes API


def test_a_requests_workflow_is_made_from_the_template_with_its_label_identity_and_argument(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        api, account = Api(), account_of(tmp_path)
        workflows = workflows_with(api, account)
        await workflows.check()
        assert await workflows.submit("req-0042") == name_of("req-0042", 1)
        made = api.workflows[name_of("req-0042", 1)]
        assert made == workflow_of("req-0042", 1, NAMESPACE, TEMPLATE)
        assert made["metadata"]["labels"][LABEL] == key_of("req-0042")
        assert made["metadata"]["annotations"][REQUEST_ID] == "req-0042"
        assert made["spec"] == {
            "workflowTemplateRef": {"name": TEMPLATE},
            "arguments": {"parameters": [{"name": "request", "value": "req-0042"}]},
        }
        account.token.write_text("token-2\n")  # the kubelet renews the projected token
        assert await workflows.submit("req-0042") == name_of("req-0042", 1)  # it stands, without a phase
        assert [(m, t) for m, _, t in api.calls] == [
            ("GET", "Bearer token-1"),
            ("GET", "Bearer token-1"),
            ("POST", "Bearer token-1"),
            ("GET", "Bearer token-2"),
        ]
        await workflows.aclose()

    asyncio.run(scenario())


def test_a_request_taken_again_finds_the_workflow_that_stands_and_makes_the_next_where_each_ended(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        api = Api()
        workflows = workflows_with(api, account_of(tmp_path))
        first = await workflows.submit("req-0042")
        api.ended(first, "Running")
        assert await workflows.submit("req-0042") == first and len(api.workflows) == 1
        api.ended(first, "Failed")  # every retry of its step failed
        second = await workflows.submit("req-0042")
        assert second == name_of("req-0042", 2)
        api.ended(second, "Error")
        api.workflows["u6g-admission-other"] = workflow_of("req-0042", 9, NAMESPACE, TEMPLATE) | {
            "metadata": {"name": "u6g-admission-other", "labels": {LABEL: key_of("req-0042")}}
        }  # the request's label on an object of another name
        foreign = workflow_of("req-0042", 7, NAMESPACE, TEMPLATE)
        foreign["metadata"]["annotations"][REQUEST_ID] = "req-other"  # the label of another identity
        api.workflows[foreign["metadata"]["name"]] = foreign
        assert await workflows.submit("req-0042") == name_of("req-0042", 3)
        api.ended(name_of("req-0042", 3), "Succeeded")
        assert await workflows.submit("req-0042") == name_of("req-0042", 4)
        api.ended(name_of("req-0042", 4), "Failed")
        for attempt in (1, 2, 3):  # the controller removed the attempts its time to live let go
            del api.workflows[name_of("req-0042", attempt)]
        assert await workflows.submit("req-0042") == name_of("req-0042", 5)
        assert await workflows.submit("req-0043") == name_of("req-0043", 1)
        await workflows.aclose()

    asyncio.run(scenario())


def test_a_conflict_is_the_attempt_made_at_the_same_time_and_refusals_are_workflow_refused(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        api = Api()
        api.racing = True
        workflows = workflows_with(api, account_of(tmp_path))
        assert await workflows.submit("req-0042") == name_of("req-0042", 1)
        api.racing = False
        for method, code in (("GET", 403), ("POST", 500)):
            api.refusing = {method: code}
            with pytest.raises(WorkflowRefused, match=f"answered {code}"):
                await workflows.submit("req-0043")
        api.refusing = {"GET": 404}
        with pytest.raises(WorkflowRefused, match=f"WorkflowTemplate {TEMPLATE} of namespace {NAMESPACE}"):
            await workflows.check()
        api.refusing = {}
        api.templates = set()
        with pytest.raises(WorkflowRefused, match="answered 404"):
            await workflows.check()
        await workflows.aclose()

        def silent(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        unanswered = workflows_with(silent, account_of(tmp_path))
        with pytest.raises(WorkflowRefused, match="gave no answer"):
            await unanswered.submit("req-0042")
        (tmp_path / "token").unlink()  # the pod's token is gone
        with pytest.raises(WorkflowRefused, match="gave no answer"):
            await unanswered.check()
        await unanswered.aclose()

    asyncio.run(scenario())


@settings(max_examples=200, deadline=None)
@given(
    first=st.text(min_size=1, max_size=300),
    second=st.text(min_size=1, max_size=300),
    attempt=st.integers(min_value=1, max_value=10**6),
)
def test_the_names_and_labels_hold_any_identity_within_the_limits_of_kubernetes(
    first: str, second: str, attempt: int
) -> None:
    name, label = name_of(first, attempt), key_of(first)
    assert len(name) <= 63 and DNS_LABEL.match(name) and len(label) <= 63 and DNS_LABEL.match(label)
    made = workflow_of(first, attempt, NAMESPACE, TEMPLATE)
    assert attempt_of(made, first) == attempt
    assert first == second or (key_of(first) != key_of(second) and attempt_of(made, second) is None)


# The pod's account


def test_the_account_is_the_pods_and_refused_where_the_pod_carries_none(tmp_path: Path) -> None:
    account_of(tmp_path)
    environ = {"KUBERNETES_SERVICE_HOST": "10.43.0.1", "KUBERNETES_SERVICE_PORT": "443"}
    found = Account.in_cluster(environ, tmp_path)
    assert found == Account("https://10.43.0.1:443", tmp_path / "token", tmp_path / "ca.crt")
    six = Account.in_cluster(environ | {"KUBERNETES_SERVICE_HOST": "fd00::1"}, tmp_path)
    assert six.server == "https://[fd00::1]:443"
    with pytest.raises(ValueError, match="names no Kubernetes API server"):
        Account.in_cluster({"KUBERNETES_SERVICE_HOST": "10.43.0.1"}, tmp_path)
    (tmp_path / "ca.crt").unlink()
    with pytest.raises(ValueError, match="carries no service account"):
        Account.in_cluster(environ, tmp_path)


# The step


def test_the_step_is_0_once_decided_asks_again_while_the_run_is_in_the_process_and_is_1_otherwise() -> None:
    record = {"id": "req/0042", "instance": INSTANCE, "generation": 4, "steps": [], "diagnosis": []}
    answers: list[httpx.Response] = []
    asked: list[str] = []
    waited: list[float] = []

    def process(request: httpx.Request) -> httpx.Response:
        asked.append(request.url.raw_path.decode())
        return answers.pop(0)

    async def sleep(seconds: float) -> None:
        waited.append(seconds)

    async def stepped(*given: httpx.Response) -> tuple[int, str]:
        answers[:] = given
        out = io.StringIO()
        async with httpx.AsyncClient(transport=httpx.MockTransport(process)) as client:
            code = await step("http://aiml-1.u6g-aiml.svc:8080/", "req/0042", client, sleep=sleep, out=out)
        return code, out.getvalue()

    async def scenario() -> None:
        running = httpx.Response(409, json=record | {"state": "inProgress"})
        assert await stepped(running, running, httpx.Response(200, json=record | {"state": "admitted"})) == (
            0,
            "req/0042: admitted\n",
        )
        assert waited == [POLL_S, POLL_S]
        assert asked == ["/v1/instantiations/req%2F0042/run"] * 3
        refused = httpx.Response(200, json=record | {"state": "refused"})
        assert await stepped(refused) == (0, "req/0042: refused\n")
        code, said = await stepped(httpx.Response(503, json={"message": "the run stopped"}))
        assert code == 1 and "answered 503" in said
        code, said = await stepped(httpx.Response(404, json={"message": "no request req/0042"}))
        assert code == 1 and "answered 404" in said
        code, said = await stepped(httpx.Response(200, json=record | {"state": "inProgress"}))
        assert code == 1 and "in progress" in said
        code, said = await stepped(httpx.Response(200, content=b"no record"))
        assert code == 1 and "no record" in said

        def silent(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        out = io.StringIO()
        async with httpx.AsyncClient(transport=httpx.MockTransport(silent)) as client:
            assert await step("http://aiml-1:8080", "req/0042", client, sleep=sleep, out=out) == 1
        assert "gave no answer" in out.getvalue()

    asyncio.run(scenario())


def test_python_m_u6g_aiml_admit_is_1_where_the_process_gives_no_answer(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["admit", "--request", "req-0042", "--service", "http://127.0.0.1:9"]) == 1
    assert "req-0042: the process at http://127.0.0.1:9 gave no answer" in capsys.readouterr().err


# The HTTP interface with workflows


class Submitted:
    """Workflows that take each request's identity, or refuse as many as refusing says."""

    def __init__(self, refusing: int = 0) -> None:
        self.taken: list[str] = []
        self.refusing = refusing

    async def submit(self, request_id: str) -> str:
        if self.refusing:
            self.refusing -= 1
            raise WorkflowRefused("the Kubernetes API answered 403: forbidden")
        self.taken.append(request_id)
        return name_of(request_id, len(self.taken))


def parts_for(tmp_path: Path, domains: AnsweringDomains) -> Parts:
    config = load(config_of(tmp_path))
    broker = MemoryBroker()

    async def ignore(topic: str, message: Any) -> None:
        return None

    def bus_of(group: str, handler: Handler) -> MemoryBus:
        return MemoryBus(broker, group=group, handler=ignore)

    materials = Materials(SIGNER, TRUST_STORE, CATALOG, None)
    descriptors = MemoryDescriptors.published({REQUEST.descriptor_ref: DESCRIPTOR}, signer=IMAGES_KEY)
    parts = parts_of(config, materials, bus_of, lambda: NOW, descriptors)
    parts.admission.domains = domains
    return parts


def test_a_request_taken_is_handed_to_its_workflow_whose_call_back_runs_it(tmp_path: Path) -> None:
    async def scenario() -> None:
        answering = asyncio.Event()
        domains = AnsweringDomains(failing=1, answering=answering)
        parts, workflows = parts_for(tmp_path, domains), Submitted()
        app = create_app(parts.admission, parts.registry, None, workflows)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://aiml") as c:
            taken = await c.post("/v1/instantiations", json=BODY)
            assert taken.status_code == 202 and taken.headers["location"] == "/v1/instantiations/req-0042"
            assert taken.json()["state"] == "inProgress" and workflows.taken == ["req-0042"]
            assert not parts.admission.running("req-0042") and domains.asked == 0  # it runs in the workflow
            again = await c.post("/v1/instantiations", json=BODY)
            assert again.status_code == 200 and workflows.taken == ["req-0042", "req-0042"]  # it stands
            assert (await c.post("/v1/instantiations/req-0099/run")).status_code == 404
            first = asyncio.create_task(c.post("/v1/instantiations/req-0042/run"))
            await until(lambda: parts.admission.running("req-0042"), "the run of the call back")
            meanwhile = await c.post("/v1/instantiations/req-0042/run")
            assert meanwhile.status_code == 409 and meanwhile.json()["state"] == "inProgress"
            posted = await c.post("/v1/instantiations", json=BODY)  # it runs, and is handed to no workflow
            assert posted.status_code == 200 and len(workflows.taken) == 2
            answering.set()
            stopped = await first  # the bus did not take the instantiation
            assert stopped.status_code == 503 and "the run stopped" in stopped.json()["message"]
            assert (await c.get("/v1/instantiations/req-0042")).json()["state"] == "inProgress"
            admitted = await c.post("/v1/instantiations/req-0042/run")  # Argo runs the step again
            assert admitted.status_code == 200 and admitted.json()["state"] == "admitted"
            assert [r.grant.ref for r in domains.sent] == ["grt-req-0042"]
            decided = await c.post("/v1/instantiations/req-0042/run")
            assert decided.status_code == 200 and decided.json() == admitted.json()
            assert (await c.post("/v1/instantiations", json=BODY)).json() == admitted.json()
            assert len(workflows.taken) == 2 and domains.asked == 2
            health = (await c.get("/v1/health")).json()
            assert health["running"] == 0

    asyncio.run(scenario())


def test_a_workflow_the_api_did_not_take_answers_503_and_the_request_posted_again_hands_it_on(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        parts, workflows = parts_for(tmp_path, AnsweringDomains()), Submitted(refusing=1)
        app = create_app(parts.admission, parts.registry, None, workflows)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://aiml") as c:
            refused = await c.post("/v1/instantiations", json=BODY)
            assert refused.status_code == 503 and refused.headers["location"] == "/v1/instantiations/req-0042"
            assert "the request's workflow was not taken" in refused.json()["message"]
            assert (await c.get("/v1/instantiations/req-0042")).json()["state"] == "inProgress"
            again = await c.post("/v1/instantiations", json=BODY)
            assert again.status_code == 200 and workflows.taken == ["req-0042"]
            other = await c.post("/v1/instantiations", json=BODY | {"tier": "gold"})
            assert other.status_code == 409 and workflows.taken == ["req-0042"]
            code = await step("http://aiml", "req-0042", c, out=io.StringIO())
            assert code == 0 and (await c.get("/v1/instantiations/req-0042")).json()["state"] == "admitted"

    asyncio.run(scenario())


# The process


def test_the_process_makes_no_workflows_in_the_process_and_refuses_them_outside_a_pod(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert asyncio.run(workflows_of(load(config_of(tmp_path)))) is None
    argo = {"kind": "argo", "namespace": NAMESPACE, "template": TEMPLATE}
    config = load(config_of(tmp_path, changes={"workflow": argo}))
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)
    with pytest.raises(ValueError, match="names no Kubernetes API server"):
        asyncio.run(workflows_of(config))
    api = Api()
    monkeypatch.setattr(Account, "in_cluster", classmethod(lambda cls: account_of(tmp_path)))
    monkeypatch.setattr(Account, "client", lambda self: httpx.AsyncClient(transport=httpx.MockTransport(api)))
    found = asyncio.run(workflows_of(config))
    assert found is not None and found.template == TEMPLATE and api.calls[0][0] == "GET"
    asyncio.run(found.aclose())
    api.templates = set()
    with pytest.raises(WorkflowRefused, match="WorkflowTemplate u6g-admission"):
        asyncio.run(workflows_of(config))
