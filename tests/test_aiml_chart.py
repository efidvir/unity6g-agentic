"""The deployment of the framework's process in an AI/ML domain: its chart (deploy/charts/u6g-aiml) and its
image (services/aiml/Dockerfile).

- The chart's part that follows the code (u6g_aiml.chart) is the one the code writes: the values' schema with
  the process's configuration in it.
- The values' schema refuses values that leave out what a site names, since nothing has a default; the example
  of a site's values (deploy/site/aiml-1.values.yaml) holds, its configuration is the example's
  (examples/aiml/aiml-config.yaml) and one the process reads, and each file it names lies under a mount or in
  the image, apart from the key set the process writes.
- Rendered by Helm where it is installed (the pipeline has it): the chart lints, its objects hold the
  example's values, one pod, its network policy reaching the domain's PostgreSQL where the store is there;
  where config.workflow is argo, admission's WorkflowTemplate with its step against the release's Service, the
  roles of the process and the steps, the steps' policy, and the pod with its token; where the steps run in
  the process, none of these and no token of the cluster; and a mount over the configuration's file or the key
  set's directory, a key set in /tmp, a PostgreSQL store without the rules that reach it, workflows without
  the step's values, the rules that reach the Kubernetes API or in another namespace, and values without what
  a site names are refused.
- The image installs the lock's packages with their hashes, and builds the platform's seven with the locked
  backend."""

import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

import jsonschema
import pytest
import yaml
from u6g.generated.agenthost.agenthost_config_schema import AgentHostBasicAuth, AgentHostCatalogSnapshot
from u6g.generated.aiml.aiml_config_schema import AimlPostgresStore
from u6g_aiml import chart
from u6g_aiml.process import load

ROOT = Path(__file__).resolve().parents[1]
CHART = ROOT / "deploy" / "charts" / "u6g-aiml"
EXAMPLE = ROOT / "deploy" / "site" / "aiml-1.values.yaml"
CONFIG_FILE = "/etc/u6g/aiml.yaml"
PACKAGES = (
    "runtime/python",
    "adapters/idmo",
    "services/catalog",
    "cli",
    "services/mediator",
    "services/registry",
    "services/admission",
    "services/eval",
    "services/aiml",
)


def example() -> dict[str, Any]:
    found: dict[str, Any] = yaml.safe_load(EXAMPLE.read_text())
    return found


def problems(values: Any) -> list[str]:
    schema = json.loads((CHART / "values.schema.json").read_text())
    validator = jsonschema.Draft7Validator(schema)
    return sorted(
        f"{'/'.join(map(str, e.absolute_path))}: {e.message}" for e in validator.iter_errors(values)
    )


# The chart's written part


def test_the_charts_written_part_is_that_of_the_code() -> None:
    for path, content in chart.files(ROOT / "schemas").items():
        assert (CHART / path).read_text() == content, f"{path}: python -m u6g_aiml chart writes it again"


def test_the_sites_example_holds_and_names_each_file_under_a_mount(tmp_path: Path) -> None:
    values = example()
    assert problems(values) == []
    assert values["config"] == yaml.safe_load((ROOT / "examples" / "aiml" / "aiml-config.yaml").read_text())
    file = tmp_path / "aiml.yaml"
    file.write_text(yaml.safe_dump(values["config"]))
    config = load(file)
    named = [config.signing_key, config.trust_store]
    if isinstance(config.descriptors.auth, AgentHostBasicAuth):
        named += [config.descriptors.auth.username, config.descriptors.auth.password]
    assert isinstance(config.catalog, AgentHostCatalogSnapshot)
    named += [config.catalog.snapshot, config.catalog.signature, config.catalog.key]
    assert config.features is not None and isinstance(config.store, AimlPostgresStore)
    named += [config.features.scenario, config.store.password_file]
    mounted = [m["path"] for m in values["mounts"]]
    for path in named:
        assert any(path.startswith(f"{m}/") for m in mounted), f"{path} lies under no mount"
    keys = str(Path(config.key_set_out).parent)
    assert all(not keys.startswith(m) and not m.startswith(keys) for m in mounted)


def test_values_without_what_a_site_names_are_refused() -> None:
    for key in (
        "image",
        "imagePullPolicy",
        "resources",
        "terminationGracePeriodSeconds",
        "mounts",
        "networkPolicy",
        "config",
    ):
        values = example()
        del values[key]
        assert problems(values) == [f": '{key}' is a required property"]
    values = example()
    del values["config"]["platform"]
    values["config"]["policy"]["validity"] = "a day"
    values["mounts"].append({"name": "both", "path": "/etc/x", "secret": "s", "configMap": "c"})
    found = problems(values)
    assert any(p.startswith("config: 'platform' is a required property") for p in found), found
    assert any(p.startswith("config/policy/validity") for p in found), found
    assert any(p.startswith(f"mounts/{len(values['mounts']) - 1}") for p in found), found
    for key in ("resources", "retries", "backoffSeconds", "deadlineSeconds"):
        values = example()
        del values["workflowSteps"][key]
        assert problems(values) == [f"workflowSteps: '{key}' is a required property"]
    values = example()
    del values["workflowSteps"]  # the schema takes it; the chart refuses workflows of Argo without it
    assert problems(values) == []
    values["workflowSteps"] = example()["workflowSteps"] | {"retries": 21, "deadlineSeconds": 10}
    assert sorted(p.split(":")[0] for p in problems(values)) == [
        "workflowSteps/deadlineSeconds",
        "workflowSteps/retries",
    ]


def test_the_network_policys_values_name_its_clients_probes_and_rules() -> None:
    for key in ("clients", "probes"):
        values = example()
        values["networkPolicy"][key] = []
        assert problems(values) == [f"networkPolicy/{key}: [] should be non-empty"]
        del values["networkPolicy"][key]
        assert problems(values) == [f"networkPolicy: '{key}' is a required property"]
    values = example()
    values["networkPolicy"]["featureClients"] = []  # the schema takes it; the chart refuses it with features
    assert problems(values) == []
    del values["networkPolicy"]["featureClients"]
    assert problems(values) == ["networkPolicy: 'featureClients' is a required property"]
    for key in ("bus", "descriptors", "collector"):
        values = example()
        values["networkPolicy"]["egress"][key] = []
        assert problems(values) == [f"networkPolicy/egress/{key}: [] should be non-empty"]
        del values["networkPolicy"]["egress"][key]
        assert problems(values) == [f"networkPolicy/egress: '{key}' is a required property"]
    for key in ("store", "kubernetes"):  # taken empty here; the chart refuses them for PostgreSQL and Argo
        values = example()
        values["networkPolicy"]["egress"][key] = []
        assert problems(values) == []
        del values["networkPolicy"]["egress"][key]
        assert problems(values) == [f"networkPolicy/egress: '{key}' is a required property"]
    values = example()
    values["networkPolicy"]["clients"] = [{"podSelector": {}, "ipBlock": {"cidr": "10.0.0.0/8"}}]
    values["networkPolicy"]["egress"]["bus"][0]["ports"] = [{"port": 9092}]
    found = problems(values)
    assert any(p.startswith("networkPolicy/clients/0: ") for p in found), found
    assert "networkPolicy/egress/bus/0/ports/0: 'protocol' is a required property" in found


# The chart rendered by Helm


def helm() -> str:
    found = shutil.which("helm")
    if found is None:
        if os.environ.get("CI"):
            pytest.fail("the pipeline renders the AI/ML domain's chart with Helm, which is missing")
        pytest.skip("Helm is not installed here; the pipeline renders the chart")
    return found


def rendered(binary: str, values: dict[str, Any], tmp: Path) -> subprocess.CompletedProcess[str]:
    file = tmp / "values.yaml"
    file.write_text(yaml.safe_dump(values))
    command = [binary, "template", "aiml-1", str(CHART), "--namespace", "u6g-aiml", "-f", str(file)]
    return subprocess.run(command, capture_output=True, text=True, check=False, cwd=ROOT)  # noqa: S603 - helm


def test_the_chart_renders_a_sites_values(tmp_path: Path) -> None:
    binary = helm()
    lint = [binary, "lint", "--strict", str(CHART), "--namespace", "u6g-aiml", "-f", str(EXAMPLE)]
    linted = subprocess.run(lint, capture_output=True, text=True, check=False, cwd=ROOT)  # noqa: S603 - helm
    assert linted.returncode == 0, linted.stdout + linted.stderr
    values = example()
    found = rendered(binary, values, tmp_path)
    assert found.returncode == 0, found.stderr
    by_kind: dict[str, list[dict[str, Any]]] = {}
    for obj in (o for o in yaml.safe_load_all(found.stdout) if o):
        by_kind.setdefault(obj["kind"], []).append(obj)
    assert {kind: len(found) for kind, found in by_kind.items()} == {
        "ServiceAccount": 2,
        "ConfigMap": 1,
        "Service": 1,
        "Deployment": 1,
        "NetworkPolicy": 2,
        "Role": 2,
        "RoleBinding": 2,
        "WorkflowTemplate": 1,
    }
    accounts = {a["metadata"]["name"]: a for a in by_kind["ServiceAccount"]}
    assert accounts["aiml-1"]["automountServiceAccountToken"] is False
    assert "automountServiceAccountToken" not in accounts["aiml-1-steps"]  # the executor's reports
    assert yaml.safe_load(by_kind["ConfigMap"][0]["data"]["aiml.yaml"]) == values["config"]

    spec = by_kind["Deployment"][0]["spec"]
    assert spec["replicas"] == 1 and spec["strategy"] == {"type": "Recreate"}
    pod = spec["template"]["spec"]
    assert pod["serviceAccountName"] == "aiml-1" and pod["automountServiceAccountToken"] is True
    assert pod["terminationGracePeriodSeconds"] == 30 and pod["securityContext"]["runAsNonRoot"] is True
    assert len(spec["template"]["metadata"]["annotations"]["checksum/config"]) == 64
    (container,) = pod["containers"]
    assert container["image"] == values["image"] and container["args"] == ["run", "--config", CONFIG_FILE]
    assert container["ports"] == [
        {"name": "http", "containerPort": 8080, "protocol": "TCP"},
        {"name": "features", "containerPort": 6566, "protocol": "TCP"},
        {"name": "feature-reg", "containerPort": 6572, "protocol": "TCP"},
    ]
    assert container["livenessProbe"]["httpGet"] == {"path": "/v1/health", "port": "http"}
    assert container["readinessProbe"]["httpGet"] == {"path": "/v1/health", "port": "http"}
    assert container["resources"] == values["resources"]
    assert container["securityContext"]["readOnlyRootFilesystem"] is True
    mounts = {m["mountPath"]: m for m in container["volumeMounts"]}
    volumes = {v["name"]: v for v in pod["volumes"]}
    assert mounts[CONFIG_FILE]["subPath"] == "aiml.yaml"
    assert volumes[mounts["/var/run/u6g/keys"]["name"]] == {"name": "keys", "emptyDir": {}}
    for mount in values["mounts"]:
        assert mounts[mount["path"]]["readOnly"] is True
        source = volumes[mounts[mount["path"]]["name"]]
        if "secret" in mount:
            assert source["secret"] == {"secretName": mount["secret"]}
        else:
            assert source["configMap"] == {"name": mount["configMap"]}

    policies = {p["metadata"]["name"]: p["spec"] for p in by_kind["NetworkPolicy"]}
    policy = policies["aiml-1"]
    assert policy["podSelector"] == {"matchLabels": spec["selector"]["matchLabels"]}
    assert policy["policyTypes"] == ["Ingress", "Egress"]
    http = [{"protocol": "TCP", "port": "http"}]
    named = values["networkPolicy"]
    features = [{"protocol": "TCP", "port": "features"}, {"protocol": "TCP", "port": "feature-reg"}]
    stepping = {"app.kubernetes.io/name": "u6g-aiml-steps", "app.kubernetes.io/instance": "aiml-1"}
    assert policy["ingress"] == [
        {"from": named["clients"], "ports": http},
        {"from": named["probes"], "ports": http},
        {"from": [{"podSelector": {"matchLabels": stepping}}], "ports": http},
        {"from": named["featureClients"], "ports": features},
    ]
    names = {"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}}}
    dns = {"to": [names], "ports": [{"protocol": "UDP", "port": 53}, {"protocol": "TCP", "port": 53}]}
    assert policy["egress"] == [
        dns,
        *named["egress"]["bus"],
        *named["egress"]["descriptors"],
        *named["egress"]["collector"],
        *named["egress"]["store"],
        *named["egress"]["kubernetes"],
    ]
    steps_policy = policies["aiml-1-steps"]
    assert steps_policy["podSelector"] == {"matchLabels": stepping}
    assert steps_policy["policyTypes"] == ["Ingress", "Egress"] and "ingress" not in steps_policy
    assert steps_policy["egress"] == [
        dns,
        {"to": [{"podSelector": {"matchLabels": spec["selector"]["matchLabels"]}}], "ports": http},
        *named["egress"]["kubernetes"],
    ]

    (template,) = by_kind["WorkflowTemplate"]
    assert template["metadata"]["name"] == values["config"]["workflow"]["template"]
    assert template["metadata"]["namespace"] == "u6g-aiml"
    flow = template["spec"]
    assert flow["entrypoint"] == "admit" and flow["serviceAccountName"] == "aiml-1-steps"
    assert flow["arguments"] == {"parameters": [{"name": "request"}]}
    assert flow["podMetadata"] == {"labels": stepping} and flow["securityContext"]["runAsNonRoot"] is True
    (admit,) = flow["templates"]
    steps = values["workflowSteps"]
    assert admit["activeDeadlineSeconds"] == steps["deadlineSeconds"]
    assert admit["retryStrategy"] == {
        "limit": steps["retries"],
        "retryPolicy": "Always",
        "backoff": {"duration": f"{steps['backoffSeconds']}s", "factor": 2},
    }
    stepped = admit["container"]
    assert stepped["image"] == values["image"] and stepped["resources"] == steps["resources"]
    assert stepped["args"] == [
        "admit",
        "--request",
        "{{workflow.parameters.request}}",
        "--service",
        "http://aiml-1.u6g-aiml.svc:8080",
    ]
    assert stepped["securityContext"]["readOnlyRootFilesystem"] is True
    roles = {r["metadata"]["name"]: r["rules"] for r in by_kind["Role"]}
    assert roles == {
        "aiml-1-workflows": [
            {
                "apiGroups": ["argoproj.io"],
                "resources": ["workflowtemplates"],
                "resourceNames": [values["config"]["workflow"]["template"]],
                "verbs": ["get"],
            },
            {"apiGroups": ["argoproj.io"], "resources": ["workflows"], "verbs": ["create", "list"]},
        ],
        "aiml-1-steps": [
            {"apiGroups": ["argoproj.io"], "resources": ["workflowtaskresults"], "verbs": ["create", "patch"]}
        ],
    }
    bound = {b["roleRef"]["name"]: [s["name"] for s in b["subjects"]] for b in by_kind["RoleBinding"]}
    assert bound == {"aiml-1-workflows": ["aiml-1"], "aiml-1-steps": ["aiml-1-steps"]}

    service = by_kind["Service"][0]
    assert service["metadata"]["name"] == "aiml-1"
    assert [(p["name"], p["port"], p["targetPort"]) for p in service["spec"]["ports"]] == [
        ("http", 8080, "http"),
        ("features", 6566, "features"),
        ("feature-reg", 6572, "feature-reg"),
    ]

    values["config"]["workflow"] = {"kind": "inProcess"}  # steps in the process: no workflow and no token
    values["networkPolicy"]["egress"]["kubernetes"] = []
    found = rendered(binary, values, tmp_path)
    assert found.returncode == 0, found.stderr
    objects = [o for o in yaml.safe_load_all(found.stdout) if o]
    assert sorted(o["kind"] for o in objects) == [
        "ConfigMap",
        "Deployment",
        "NetworkPolicy",
        "Service",
        "ServiceAccount",
    ]
    (deployment,) = [o for o in objects if o["kind"] == "Deployment"]
    assert deployment["spec"]["template"]["spec"]["automountServiceAccountToken"] is False
    (policy_found,) = [o for o in objects if o["kind"] == "NetworkPolicy"]
    assert [rule["from"] for rule in policy_found["spec"]["ingress"]] == [
        named["clients"],
        named["probes"],
        named["featureClients"],
    ]

    values["config"]["features"] = None  # a domain without the feature service opens no port of it
    found = rendered(binary, values, tmp_path)
    assert found.returncode == 0, found.stderr
    objects = [o for o in yaml.safe_load_all(found.stdout) if o]
    (deployment,) = [o for o in objects if o["kind"] == "Deployment"]
    assert [p["name"] for p in deployment["spec"]["template"]["spec"]["containers"][0]["ports"]] == ["http"]
    (policy_found,) = [o for o in objects if o["kind"] == "NetworkPolicy"]
    assert len(policy_found["spec"]["ingress"]) == 2

    values["config"]["store"] = {"kind": "inProcess"}  # a store in the process reaches no database
    values["networkPolicy"]["egress"]["store"] = []
    found = rendered(binary, values, tmp_path)
    assert found.returncode == 0, found.stderr
    (policy_found,) = [o for o in yaml.safe_load_all(found.stdout) if o and o["kind"] == "NetworkPolicy"]
    assert policy_found["spec"]["egress"][1:] == [
        *named["egress"]["bus"],
        *named["egress"]["descriptors"],
        *named["egress"]["collector"],
    ]


def test_the_chart_refuses_what_it_cannot_serve(tmp_path: Path) -> None:
    binary = helm()
    for path, said in (("/etc/u6g", "/etc/u6g/aiml.yaml"), ("/var/run/u6g", "/var/run/u6g/keys")):
        values = example()
        values["mounts"].append({"name": "over", "path": path, "configMap": "c"})
        found = rendered(binary, values, tmp_path)
        assert found.returncode != 0 and f"covers {said}" in found.stderr, found.stderr
    values = example()
    values["config"]["keySetOut"] = "/tmp/aiml-1.jwks.json"  # noqa: S108 - a path the chart refuses
    found = rendered(binary, values, tmp_path)
    assert found.returncode != 0 and "a directory of its own" in found.stderr, found.stderr
    values = example()
    values["networkPolicy"]["featureClients"] = []  # an ingress rule without peers lets everyone in
    found = rendered(binary, values, tmp_path)
    assert found.returncode != 0 and "networkPolicy.featureClients" in found.stderr, found.stderr
    values = example()
    values["networkPolicy"]["egress"]["store"] = []  # the PostgreSQL store without the rules that reach it
    found = rendered(binary, values, tmp_path)
    assert found.returncode != 0 and "networkPolicy.egress.store" in found.stderr, found.stderr
    values = example()
    del values["workflowSteps"]  # workflows of Argo without the step's values
    found = rendered(binary, values, tmp_path)
    assert found.returncode != 0 and "workflowSteps: config.workflow" in found.stderr, found.stderr
    values = example()
    values["networkPolicy"]["egress"]["kubernetes"] = []  # workflows of Argo without the API's rules
    found = rendered(binary, values, tmp_path)
    assert found.returncode != 0 and "networkPolicy.egress.kubernetes" in found.stderr, found.stderr
    values = example()
    values["config"]["workflow"]["namespace"] = "elsewhere"  # workflows in another namespace
    found = rendered(binary, values, tmp_path)
    assert found.returncode != 0 and "the release's namespace" in found.stderr, found.stderr
    found = rendered(binary, {}, tmp_path)
    assert found.returncode != 0 and "image" in found.stderr, found.stderr


# The image


def test_the_images_requirements_are_those_of_the_lock() -> None:
    """services/aiml/requirements.lock, which the image installs, follows uv.lock."""
    uv = shutil.which("uv")
    if uv is None:
        pytest.skip("uv is not installed")
    command = [uv, "export", "--frozen", "--no-dev", "--no-emit-workspace", "--package", "u6g-aiml"]
    found = subprocess.run(command, capture_output=True, text=True, check=True, cwd=ROOT)  # noqa: S603 - uv, from the PATH

    def pins(text: str) -> list[str]:
        return [line for line in text.splitlines() if line.strip() and not line.strip().startswith("#")]

    assert pins(found.stdout) == pins((ROOT / "services" / "aiml" / "requirements.lock").read_text())


def test_the_images_packages_are_built_with_the_locked_backend() -> None:
    """The image builds the platform's eight packages from the repository with the platform's lock of its
    build backend, whose pins each package's build requirements accept, and its build context holds what it
    copies."""
    import tomllib

    from packaging.requirements import Requirement

    lock = (ROOT / "services" / "agenthost" / "build-requirements.lock").read_text()
    blocks = [b for b in lock.split("\n") if b and not b.startswith(("#", " "))]
    pins = {b.split("==")[0]: b.split("==")[1].split()[0] for b in blocks}
    dockerfile = (ROOT / "services" / "aiml" / "Dockerfile").read_text()
    ignore = (ROOT / "services" / "aiml" / "Dockerfile.dockerignore").read_text().splitlines()
    assert "COPY services/agenthost/build-requirements.lock /tmp/build-requirements.lock" in dockerfile
    assert "!services/agenthost/build-requirements.lock" in ignore
    for folder in PACKAGES:
        assert (
            f"COPY {folder} /src/{folder}" in dockerfile
            and f"/src/{folder}" in dockerfile.split("pip wheel")[1]
        )
        assert f"!{folder}" in ignore, folder
        project = tomllib.loads((ROOT / folder / "pyproject.toml").read_text())
        for text in project["build-system"]["requires"]:
            requirement = Requirement(text)
            assert requirement.name in pins, f"{folder} builds with {requirement.name}, which the lock lacks"
            assert pins[requirement.name] in requirement.specifier, f"{folder}: {text}"
    project = tomllib.loads((ROOT / "services" / "aiml" / "pyproject.toml").read_text())
    workspace = {Requirement(r).name for r in project["project"]["dependencies"]} & {
        tomllib.loads((ROOT / f / "pyproject.toml").read_text())["project"]["name"] for f in PACKAGES
    }
    assert workspace == {
        "u6g",
        "u6g-adapters-idmo",
        "u6g-admission",
        "u6g-catalog",
        "u6g-cli",
        "u6g-eval",
        "u6g-registry",
    }
