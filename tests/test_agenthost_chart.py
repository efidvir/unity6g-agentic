"""Work item 1.9, the agent host's deployment: its chart (deploy/charts/u6g-agenthost), its access, its image.

- The chart's parts that follow the code (u6g_agenthost.chart) are those the code writes: the custom resource
  definitions, the values' schema with the agent host's configuration in it, and the access rules.
- The values' schema refuses values that leave out what a site names, since nothing has a default; the example
  of a site's values (deploy/site/tx-1.values.yaml) holds, its configuration is one the agent host reads, and
  each file it names lies under a mount or in the image.
- The access rules are the calls of the cluster over the API and the operator's watches, in the namespace the
  agent host creates each kind in, and nothing more; the operator's handlers watch the kinds the rules let it
  watch.
- Rendered by Helm where it is installed (the pipeline has it): the chart lints, its objects hold the
  example's values, and an address of the AuthorityService other than the release's, a mount over the
  configuration's file and values without what a site names are refused.
- The image installs the lock's packages with their hashes, and builds the platform's with a locked
  backend."""

import json
import os
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

import jsonschema
import kopf
import pytest
import yaml
from test_realization import NOW, world
from u6g.generated.agenthost.agenthost_config_schema import (
    AgentHostBasicAuth,
    AgentHostConfig,
    AgentHostDirectory,
)
from u6g_agenthost import chart
from u6g_agenthost.copies import Copies
from u6g_agenthost.kube import RESOURCES, STREAM_KINDS, VERBS, WATCHED, rules
from u6g_agenthost.operator import AgentHost, registry_of
from u6g_agenthost.process import Loader, load

ROOT = Path(__file__).resolve().parents[1]
CHART = ROOT / "deploy" / "charts" / "u6g-agenthost"
EXAMPLE = ROOT / "deploy" / "site" / "tx-1.values.yaml"
IMAGE_CATALOG = "/opt/u6g/catalog"
CONFIG_FILE = "/etc/u6g/agenthost.yaml"


def example() -> dict[str, Any]:
    found: dict[str, Any] = yaml.load(EXAMPLE.read_text(), Loader=Loader)  # noqa: S506 - a safe loader
    return found


def schema() -> dict[str, Any]:
    found: dict[str, Any] = json.loads((CHART / "values.schema.json").read_text())
    return found


def problems(values: Any) -> list[str]:
    validator = jsonschema.Draft7Validator(schema())
    return sorted(
        f"{'/'.join(map(str, e.absolute_path))}: {e.message}" for e in validator.iter_errors(values)
    )


# The chart's written parts


def test_the_charts_written_parts_are_those_of_the_code() -> None:
    written = chart.files(ROOT / "schemas")
    for path, content in written.items():
        assert (CHART / path).read_text() == content, path
    assert sorted(p.name for p in (CHART / "crds").iterdir()) == sorted(
        Path(p).name for p in written if p.startswith("crds/")
    )
    for definition in (CHART / "crds").iterdir():
        in_repository = (ROOT / "crds" / definition.name).read_text()
        assert yaml.safe_load(definition.read_text()) == yaml.safe_load(in_repository)


def test_the_values_schema_is_draft_7_with_patterns_go_reads() -> None:
    found = schema()
    jsonschema.Draft7Validator.check_schema(found)
    assert found["$schema"] == "http://json-schema.org/draft-07/schema#"
    text = json.dumps(found)
    assert "$defs" not in text and "../" not in text and "dependentRequired" not in text
    for ref in re.findall(r'"\$ref": "#/definitions/([^"]+)"', text):
        assert ref in found["definitions"], ref
    patterns: list[str] = []

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            for key, value in node.items():
                if key == "pattern" and isinstance(value, str):
                    patterns.append(value)
                walk(value)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    walk(found)
    assert patterns
    for pattern in patterns:  # Go's regular expressions take no lookaround and no backreference
        assert not re.search(r"\(\?[=!<]|\\[1-9]", pattern), pattern
        re.compile(pattern)


# The values


def test_values_that_leave_out_what_a_site_names_are_refused() -> None:
    assert problems({}) == [
        f": '{key}' is a required property"
        for key in sorted(
            [
                "image",
                "imagePullPolicy",
                "resources",
                "terminationGracePeriodSeconds",
                "mounts",
                "networkPolicy",
                "config",
            ]
        )
    ]
    values = example()
    assert problems(values) == []
    del values["config"]["bus"]
    values["image"] = "u6g.local/agenthost"
    both, long_name = len(values["mounts"]), len(values["mounts"]) + 1
    values["mounts"].append({"name": "both", "path": "/etc/u6g/both", "secret": "s", "configMap": "c"})
    values["mounts"].append({"name": "n" * 62, "path": "/etc/u6g/long", "secret": "s"})
    values["resources"]["limits"] = {"cpu": "1"}
    values["extra"] = 1
    found = problems(values)
    assert ": Additional properties are not allowed ('extra' was unexpected)" in found
    assert "config: 'bus' is a required property" in found
    assert any(p.startswith("image: 'u6g.local/agenthost' does not match") for p in found)
    assert any(p.startswith(f"mounts/{both}: ") and "is valid under each of" in p for p in found)
    assert any(p.startswith(f"mounts/{long_name}/name: ") for p in found)
    assert "resources/limits: 'memory' is a required property" in found
    for image in ("u6g.local/agenthost:71539a4", "registry:5000/u6g/agenthost@sha256:" + "a" * 64):
        assert problems({**example(), "image": image}) == [], image
    values = example()
    del values["config"]["site"]["featureStoreReach"]
    assert problems(values) == ["config/site: 'featureStoreReach' is a dependency of 'featureStore'"]


def test_the_network_policys_values_name_each_peer_and_rule_whole() -> None:
    values = example()
    policy = values["networkPolicy"]
    policy["probes"] = [
        {"ipBlock": {"cidr": "10.0.0.0/24"}, "podSelector": {"matchLabels": {"app": "x"}}},
        {},
        {"ipBlock": {"cidr": "nodes"}},
    ]
    policy["egress"]["bus"] = []
    policy["egress"]["apiServer"][0]["ports"] = [{"protocol": "TCP"}, {"protocol": "ICMP", "port": 1}]
    policy["egress"]["descriptors"][0]["to"] = []
    del policy["egress"]["apiServer"][0]["to"]
    found = problems(values)
    assert any(p.startswith("networkPolicy/probes/0: ") and "is not valid under any of" in p for p in found)
    assert any(p.startswith("networkPolicy/probes/1: ") and "is not valid under any of" in p for p in found)
    assert any(p.startswith("networkPolicy/probes/2/ipBlock/cidr: 'nodes' does not match") for p in found)
    assert "networkPolicy/egress/bus: [] should be non-empty" in found
    assert "networkPolicy/egress/apiServer/0: 'to' is a required property" in found
    assert "networkPolicy/egress/apiServer/0/ports/0: 'port' is a required property" in found
    assert any(p.startswith("networkPolicy/egress/apiServer/0/ports/1/protocol: 'ICMP'") for p in found)
    assert "networkPolicy/egress/descriptors/0/to: [] should be non-empty" in found
    values = example()
    del values["networkPolicy"]["egress"]["descriptors"]
    assert problems(values) == ["networkPolicy/egress: 'descriptors' is a required property"]
    for key in ("streamLayer", "collector"):
        values = example()
        values["networkPolicy"]["egress"][key] = []
        assert problems(values) == [f"networkPolicy/egress/{key}: [] should be non-empty"]
        del values["networkPolicy"]["egress"][key]
        assert problems(values) == [f"networkPolicy/egress: '{key}' is a required property"]
    values = example()
    del values["networkPolicy"]["probes"]
    assert problems(values) == ["networkPolicy: 'probes' is a required property"]
    values["networkPolicy"]["probes"] = []
    assert problems(values) == ["networkPolicy/probes: [] should be non-empty"]
    values = example()
    values["networkPolicy"]["egress"]["descriptors"] = []
    assert problems(values) == []  # the chart refuses it where the descriptors come from a registry


def test_the_example_values_hold_a_configuration_the_agent_host_reads_from_its_mounts(tmp_path: Path) -> None:
    values = example()
    config_file = tmp_path / "agenthost.yaml"
    config_file.write_text(yaml.safe_dump(values["config"]))
    config = load(config_file)
    assert config.site.authority == "agenthost.u6g-system.svc:8443"
    links = config.systems.links
    assert links.kind == "flows" and links.achievable["local"].latency_p99 == 0.00005
    named = [found.key_set for found in config.aiml_domains.values()]
    descriptors = config.systems.descriptors
    if isinstance(descriptors, AgentHostDirectory):
        named.append(descriptors.path)
    elif isinstance(descriptors.auth, AgentHostBasicAuth):
        named += [descriptors.auth.username, descriptors.auth.password]
    if isinstance(config.systems.placements, AgentHostDirectory):
        named.append(config.systems.placements.path)
    for tls in (config.bus.tls, config.authority.tls):
        if tls is not None:
            named += [tls.certificate, tls.key, tls.ca]
    catalog = config.catalog
    named += (
        [catalog.directory]
        if hasattr(catalog, "directory")
        else [catalog.snapshot, catalog.signature, catalog.key]
    )
    roots = [m["path"] for m in values["mounts"]] + [IMAGE_CATALOG]
    for path in named:
        assert any(path == root or path.startswith(root + "/") for root in roots), path
    for mount in values["mounts"]:
        assert not CONFIG_FILE.startswith(mount["path"] + "/") and mount["path"] != "/tmp"  # noqa: S108 - a path


def test_a_configuration_with_numbers_as_helms_to_yaml_writes_them_is_read(tmp_path: Path) -> None:
    values = example()
    text = yaml.safe_dump(values["config"]).replace("latencyP99: 5.0e-05", "latencyP99: 5e-05")
    assert "latencyP99: 5e-05" in text
    config_file = tmp_path / "agenthost.yaml"
    config_file.write_text(text)
    assert load(config_file).systems.links.achievable["local"].latency_p99 == 0.00005


# The access


def test_the_access_rules_are_the_calls_of_the_cluster_in_the_namespace_of_each_kind() -> None:
    granted: dict[str, dict[tuple[str, str], set[str]]] = {}
    for place in ("agents", "stream"):
        found: dict[tuple[str, str], set[str]] = {}
        for rule in rules(place):
            assert set(rule) == {"apiGroups", "resources", "verbs"}
            assert "*" not in rule["verbs"] and "*" not in rule["resources"]
            for group in rule["apiGroups"]:
                for resource in rule["resources"]:
                    found.setdefault((group, resource), set()).update(rule["verbs"])
        granted[place] = found
    for kind, resource in RESOURCES.items():
        place = "stream" if kind in STREAM_KINDS else "agents"
        other = "agents" if place == "stream" else "stream"
        assert granted[place][(resource.group, resource.plural)] >= set(VERBS), kind
        assert (resource.group, resource.plural) not in granted[other], kind
    for kind in WATCHED:
        assert "watch" in granted["agents"][(RESOURCES[kind].group, RESOURCES[kind].plural)]
    watched = {r for r, verbs in granted["agents"].items() if "watch" in verbs}
    assert watched == {(RESOURCES[k].group, RESOURCES[k].plural) for k in WATCHED}
    custom = [r for r in RESOURCES.values() if r.group == "agents.unity6g.io"]
    assert {(r.group, f"{r.plural}/status") for r in custom} <= {
        key for key, verbs in granted["agents"].items() if verbs == {"patch"}
    }
    assert granted["agents"][("", "events")] == {"create"}
    expected = {(r.group, r.plural) for k, r in RESOURCES.items() if k not in STREAM_KINDS}
    expected |= {(r.group, f"{r.plural}/status") for r in custom} | {("", "events")}
    assert set(granted["agents"]) == expected
    assert set(granted["stream"]) == {(RESOURCES[k].group, RESOURCES[k].plural) for k in STREAM_KINDS}
    with pytest.raises(ValueError, match="'system' is neither"):
        rules("system")


def test_the_operator_watches_the_kinds_its_access_rules_let_it_watch() -> None:
    """The kinds of the operator's handlers are the kinds the role grants the watch of (WATCHED)."""
    w = world()
    copies = Copies(w.cluster, w.host.site.namespace, {}, w.reports, lambda: NOW)
    agent_host = AgentHost(w.host, copies, retry=1.0, sweep_interval=1.0)

    async def login() -> kopf.ConnectionInfo:
        return kopf.ConnectionInfo(server="https://kube.invalid")

    registry = registry_of(agent_host, login)
    kinds = (registry._changing, registry._watching, registry._spawning, registry._indexing)
    selected = {(s.group, s.plural or s.any_name) for r in kinds for s in r.get_all_selectors()}
    assert selected == {(RESOURCES[k].group, RESOURCES[k].plural) for k in WATCHED}


# The chart rendered by Helm


def helm() -> str:
    found = shutil.which("helm")
    if found is None:
        if os.environ.get("CI"):
            pytest.fail("the pipeline renders the agent host's chart with Helm, which is missing")
        pytest.skip("Helm is not installed here; the pipeline renders the chart")
    return found


def rendered(binary: str, values: dict[str, Any], tmp: Path) -> subprocess.CompletedProcess[str]:
    file = tmp / "values.yaml"
    file.write_text(yaml.safe_dump(values))
    command = [binary, "template", "agenthost", str(CHART), "--namespace", "u6g-system", "-f", str(file)]
    return subprocess.run(command, capture_output=True, text=True, check=False, cwd=ROOT)  # noqa: S603 - helm


def test_the_chart_renders_a_sites_values(tmp_path: Path) -> None:
    binary = helm()
    lint = [binary, "lint", "--strict", str(CHART), "--namespace", "u6g-system", "-f", str(EXAMPLE)]
    linted = subprocess.run(lint, capture_output=True, text=True, check=False, cwd=ROOT)  # noqa: S603 - helm
    assert linted.returncode == 0, linted.stdout + linted.stderr
    values = example()
    found = rendered(binary, values, tmp_path)
    assert found.returncode == 0, found.stderr
    objects = [o for o in yaml.safe_load_all(found.stdout) if o]
    by_kind: dict[str, list[dict[str, Any]]] = {}
    for obj in objects:
        by_kind.setdefault(obj["kind"], []).append(obj)
    counts = {kind: len(found) for kind, found in by_kind.items()}
    assert counts == {
        "ServiceAccount": 1,
        "Role": 2,
        "RoleBinding": 2,
        "ConfigMap": 1,
        "Service": 1,
        "Deployment": 1,
        "NetworkPolicy": 1,
    }
    namespaces = {"agents": "u6g-agents", "stream": "u6g-aeros"}
    for role in by_kind["Role"]:
        place = role["metadata"]["name"].removeprefix("agenthost-")
        assert role["metadata"]["namespace"] == namespaces[place]
        assert role["rules"] == rules(place)
    for binding in by_kind["RoleBinding"]:
        assert binding["subjects"] == [
            {"kind": "ServiceAccount", "name": "agenthost", "namespace": "u6g-system"}
        ]
        assert binding["roleRef"]["name"] == binding["metadata"]["name"]

    config_map = by_kind["ConfigMap"][0]
    config = yaml.load(config_map["data"]["agenthost.yaml"], Loader=Loader)  # noqa: S506 - a safe loader
    assert config == values["config"]
    AgentHostConfig.model_validate(config)

    deployment = by_kind["Deployment"][0]
    spec = deployment["spec"]
    assert spec["replicas"] == 1 and spec["strategy"] == {"type": "Recreate"}
    pod = spec["template"]["spec"]
    assert pod["serviceAccountName"] == "agenthost" and pod["terminationGracePeriodSeconds"] == 60
    assert pod["securityContext"]["runAsNonRoot"] is True
    assert len(spec["template"]["metadata"]["annotations"]["checksum/config"]) == 64
    (container,) = pod["containers"]
    assert container["image"] == values["image"] and container["args"] == ["run", "--config", CONFIG_FILE]
    assert {p["name"]: p["containerPort"] for p in container["ports"]} == {
        "authority": 8443,
        "liveness": 8080,
    }
    assert container["livenessProbe"]["httpGet"] == {"path": "/healthz", "port": "liveness"}
    assert container["readinessProbe"]["tcpSocket"] == {"port": "authority"}
    assert container["resources"] == values["resources"]
    assert container["securityContext"]["readOnlyRootFilesystem"] is True
    mounts = {m["mountPath"]: m for m in container["volumeMounts"]}
    assert mounts[CONFIG_FILE]["subPath"] == "agenthost.yaml"
    volumes = {v["name"]: v for v in pod["volumes"]}
    for mount in values["mounts"]:
        assert mounts[mount["path"]]["readOnly"] is True
        source = volumes[mounts[mount["path"]]["name"]]
        if "secret" in mount:
            assert source["secret"] == {"secretName": mount["secret"]}
        else:
            assert source["configMap"] == {"name": mount["configMap"]}

    policy = by_kind["NetworkPolicy"][0]["spec"]
    assert policy["podSelector"] == {"matchLabels": spec["selector"]["matchLabels"]}
    assert policy["policyTypes"] == ["Ingress", "Egress"]
    agents = {"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "u6g-agents"}}}
    assert policy["ingress"] == [
        {"from": [agents], "ports": [{"protocol": "TCP", "port": "authority"}]},
        {
            "from": values["networkPolicy"]["probes"],
            "ports": [{"protocol": "TCP", "port": "liveness"}, {"protocol": "TCP", "port": "authority"}],
        },
    ]
    names = {"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}}}
    reached = values["networkPolicy"]["egress"]
    assert policy["egress"] == [
        {"to": [names], "ports": [{"protocol": "UDP", "port": 53}, {"protocol": "TCP", "port": 53}]},
        *reached["apiServer"],
        *reached["bus"],
        *reached["descriptors"],
        *reached["streamLayer"],
        *reached["collector"],
    ]
    assert {p["name"] for p in container["ports"]} >= {"authority", "liveness"}

    service = by_kind["Service"][0]
    assert service["metadata"]["name"] == "agenthost"
    assert (
        service["spec"]["ports"][0]["port"] == 8443
        and service["spec"]["ports"][0]["targetPort"] == "authority"
    )


def test_the_chart_refuses_what_it_cannot_serve(tmp_path: Path) -> None:
    binary = helm()
    for authority in (
        "agenthost.elsewhere.svc:8443",
        "agenthost.u6g-system.svc:9443",
        "Agent.u6g-system.svc:8443",
    ):
        values = example()
        values["config"]["site"]["authority"] = authority
        found = rendered(binary, values, tmp_path)
        assert found.returncode != 0 and "at <service>.u6g-system.svc:8443" in found.stderr, found.stderr
    values = example()
    values["mounts"].append({"name": "over", "path": "/etc/u6g", "configMap": "c"})
    found = rendered(binary, values, tmp_path)
    assert found.returncode != 0 and "covers the configuration's file" in found.stderr, found.stderr
    values = example()
    values["networkPolicy"]["egress"]["descriptors"] = []
    found = rendered(binary, values, tmp_path)
    assert found.returncode != 0 and "networkPolicy.egress.descriptors is empty" in found.stderr, found.stderr
    values["config"]["systems"]["descriptors"] = {"kind": "directory", "path": "/etc/u6g/descriptors"}
    found = rendered(binary, values, tmp_path)
    assert found.returncode == 0, found.stderr
    objects = [o for o in yaml.safe_load_all(found.stdout) if o and o["kind"] == "NetworkPolicy"]
    # the name service, the API server, the bus, the stream layer and the Collector
    assert len(objects[0]["spec"]["egress"]) == 5
    found = rendered(binary, {}, tmp_path)
    assert found.returncode != 0 and "image" in found.stderr, found.stderr


# The image


def test_the_images_requirements_are_those_of_the_lock() -> None:
    """services/agenthost/requirements.lock, which the image installs, follows uv.lock."""
    uv = shutil.which("uv")
    if uv is None:
        pytest.skip("uv is not installed")
    command = [uv, "export", "--frozen", "--no-dev", "--no-emit-workspace", "--package", "u6g-agenthost"]
    found = subprocess.run(command, capture_output=True, text=True, check=True, cwd=ROOT)  # noqa: S603 - uv, from the PATH

    def pins(text: str) -> list[str]:
        return [line for line in text.splitlines() if line.strip() and not line.strip().startswith("#")]

    assert pins(found.stdout) == pins((ROOT / "services" / "agenthost" / "requirements.lock").read_text())


def test_the_images_build_backend_is_locked_with_its_hashes() -> None:
    """services/agenthost/build-requirements.lock pins a version of each build requirement of the four
    packages the image builds that the requirement accepts, each pin with its hashes."""
    import tomllib

    from packaging.requirements import Requirement

    lock = (ROOT / "services" / "agenthost" / "build-requirements.lock").read_text()
    blocks = [b for b in lock.split("\n") if b and not b.startswith(("#", " "))]
    pins = {b.split("==")[0]: b.split("==")[1].split()[0] for b in blocks}
    assert pins and all(f"{name}=={version} \\\n    --hash=sha256:" in lock for name, version in pins.items())
    dockerfile = (ROOT / "services" / "agenthost" / "Dockerfile").read_text()
    for folder in ("runtime/python", "adapters/idmo", "services/catalog", "services/agenthost"):
        assert f"COPY {folder} /src/{folder}" in dockerfile, folder
        project = tomllib.loads((ROOT / folder / "pyproject.toml").read_text())
        for text in project["build-system"]["requires"]:
            requirement = Requirement(text)
            assert requirement.name in pins, f"{folder} builds with {requirement.name}, which the lock lacks"
            assert pins[requirement.name] in requirement.specifier, f"{folder}: {text}"
