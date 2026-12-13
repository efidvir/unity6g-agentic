"""The southbound adapter of TeraFlowSDN's northbound interface, the binding transport/binding/tfs-nbi@2.0.0.

It speaks the tfs-api of TeraFlowSDN 7.0 (the fork's interface is upstream v7.0.0's, byte for byte), in the
lab through the fault proxy u6g-faultproxy, whose own path reports the controller's interface version since
TeraFlowSDN's interface reports none:

    version()   GET <endpoint>/u6g/version
    probe()     GET <endpoint>/tfs-api/context_ids
    query()     GET /tfs-api/link/<link>, then GET /tfs-api/device/<device> for each end of the link
    submit()    PUT /tfs-api/device/<device> for each end of the link of each command, in order

The operation device.config.set acts on a radio link, an object of the class mw-link named as the controller
names the link. Its command carries configuration rules of the controller's device service, as Translate forms
them:

    {"config_rules": [{"action": "CONFIGACTION_SET",
                       "custom": {"resource_key": "/interface[name=<if>]/acm",
                                  "resource_value": {"min_modulation": "qam-64", "max_modulation": "qam-64",
                                                     "adaptive_enabled": false}}}]}

The adapter sets the rules on the device at each end of the link, with <if> replaced by the name of the end's
interface and the value written as the JSON text the device service stores. A whole number travels as an
integer: the body reaches the adapter through a protobuf Struct, which holds every number as a double.

What an answer means for a submission:

    every end answered 2xx                         acknowledged
    the first end refused (4xx), or was not        rejected: nothing was applied
    reached (no connection)
    a later end refused, or was not reached        the ends configured before it are restored with their
                                                   earlier rules: rejected once every restore is acknowledged,
                                                   otherwise BindingFault ACT-REJECTED, the ends may disagree
    504, or no answer within the timeout           timeout: the outcome is unknown until read back
    any other answer, or a broken exchange         BindingFault ACT-TIMEOUT: the outcome is unknown

The adapter stops at the first end whose outcome is unknown, so that the reading after it finds the link as
the controller left it. Reading the link or its devices before anything is sent, a failure rejects the
submission; in a query, it raises BindingFault: ACT-TIMEOUT for no answer, a broken exchange, 502, 503 or 504,
and ACT-REJECTED for any other answer (an unknown object answers 500 through the interface).

TeraFlowSDN keeps no idempotency key: a repeated submission sets the same rules again, which the action types
of the binding declare idempotent. The key travels in the header Idempotency-Key, where the fault proxy logs
it.

The controller's state is its context, which the device service writes after the driver has applied a rule
(stateReflectsDevice false): a query answers the rules the context holds, under the attributes of the
catalog's control parameters, each where both ends of the link agree on it. The operations service.update and
slice.update of the binding have no realization in the catalog yet; a command of either is refused before
anything is sent."""

import asyncio
import json
import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import TracebackType
from typing import Any, Literal
from urllib.parse import quote

import httpx
from u6g.act.adapter import (
    BindingFault,
    Command,
    ControllerVersion,
    ObjectState,
    ProbeResult,
    QueryResult,
    RollbackRoute,
    SubmitResult,
)

BINDING = "transport/binding/tfs-nbi@2.0.0"
ROLLBACK_ROUTE: RollbackRoute = "readOnly"
REFLECTS_DEVICE = False
API = "/tfs-api"
VERSION_PATH = "/u6g/version"
DEVICE_CONFIG_SET = "device.config.set"
SET = "CONFIGACTION_SET"
PLACEHOLDER = "<if>"
IDEMPOTENCY_HEADER = "Idempotency-Key"

TIMEOUT = "ACT-TIMEOUT"
REJECTED = "ACT-REJECTED"
VERSION = "ACT-BINDING-VERSION"
UNAVAILABLE = frozenset({502, 503, 504})
"""The answers of a gateway that could not reach the controller, or of a controller not answering in time."""

INTERFACE_KEY = re.compile(
    r"^/interface\[(?:name=)?(?P<interface>[^\]]*)\]/(?P<domain>[A-Za-z0-9_\-]+)(?:\[(?P<instance>[^\]]*)\])?$"
)
"""The resource keys of the Ceragon driver's control domains, as its routing module reads them."""
DOMAIN_ALIASES = {"modulation": "acm", "radio_tuning": "radio"}

PARAMETERS = {
    "modulation-profile": ("acm", ("min_modulation", "max_modulation", "adaptive_enabled")),
    "modulation-min": ("acm", ("min_modulation",)),
    "modulation-max": ("acm", ("max_modulation",)),
    "tx-power": ("radio", ("tx_power_dbm",)),
}
"""The control parameters a query reads, each with the control domain of its rule and the rule's fields, as
the catalog's entries name them (transport/param/<name>: teraflowsdn.resourceKey and field). With
adaptive_enabled false the device runs the minimum, which the driver writes as the profile."""

Wall = Callable[[], datetime]


def _now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class End:
    """One end of a link: its device, the endpoint and the interface's name, and the custom rules the
    controller's context holds for the device, each resource key with its value as stored."""

    device: str
    endpoint: str
    interface: str
    rules: Mapping[str, str] = field(default_factory=dict)

    def value(self, domain: str) -> Mapping[str, Any] | None:
        """The value of the end's rule of a control domain: the rule on its interface, by name or by
        endpoint."""
        for key, text in self.rules.items():
            match = INTERFACE_KEY.match(key)
            if match is None or match["instance"] is not None:
                continue
            found = match["domain"].lower()
            if DOMAIN_ALIASES.get(found, found) != domain:
                continue
            if match["interface"] not in (self.interface, self.endpoint):
                continue
            try:
                value = json.loads(text)
            except ValueError:
                return None
            return value if isinstance(value, Mapping) else None
        return None


def end_attributes(end: End) -> dict[str, Any]:
    """The control parameters an end's rules set, read as the Ceragon driver reads its rules."""
    found: dict[str, Any] = {}
    acm = end.value("acm")
    if acm is not None:
        low = acm.get("min_modulation") or acm.get("min_profile")
        high = acm.get("max_modulation") or acm.get("max_profile") or acm.get("target_modulation")
        adaptive = acm.get("adaptive_enabled", acm.get("acm_enabled", True))
        if isinstance(low, str):
            found["modulation-min"] = low.lower()
        if isinstance(high, str):
            found["modulation-max"] = high.lower()
        if adaptive is False and isinstance(low, str):
            found["modulation-profile"] = low.lower()
    radio = end.value("radio")
    if radio is not None:
        power = radio.get("tx_power_dbm")
        if isinstance(power, int | float) and not isinstance(power, bool):
            found["tx-power"] = _whole(power)
    return found


def link_attributes(ends: Sequence[End]) -> dict[str, Any]:
    """The attributes of a link: each control parameter on which every end agrees. Ends that disagree leave
    the parameter unknown."""
    each = [end_attributes(end) for end in ends]
    if not each:
        return {}
    names = set(each[0]).intersection(*each[1:])
    return {name: each[0][name] for name in sorted(names) if all(e[name] == each[0][name] for e in each)}


def _whole(value: Any) -> Any:
    if isinstance(value, float) and math.isfinite(value) and value.is_integer() and abs(value) < 2**53:
        return int(value)
    if isinstance(value, Mapping):
        return {str(k): _whole(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_whole(v) for v in value]
    return value


def parse_rules(body: Mapping[str, Any]) -> list[tuple[str, str]]:
    """The rules of a command of device.config.set: each resource key with its value as JSON text. ValueError
    names what the body lacks."""
    extra = sorted(set(body) - {"config_rules"})
    if extra:
        raise ValueError(f"fields outside config_rules: {extra}")
    rules = body.get("config_rules")
    if not isinstance(rules, list) or not rules:
        raise ValueError("config_rules holds no rule")
    parsed = []
    for i, rule in enumerate(rules):
        if not isinstance(rule, Mapping) or set(rule) != {"action", "custom"}:
            raise ValueError(f"rule {i} holds action and custom")
        if rule["action"] != SET:
            raise ValueError(f"rule {i}: device.config.set sets rules, with the action {SET}")
        custom = rule["custom"]
        if not isinstance(custom, Mapping) or set(custom) != {"resource_key", "resource_value"}:
            raise ValueError(f"rule {i}: custom holds resource_key and resource_value")
        key, value = custom["resource_key"], custom["resource_value"]
        if not isinstance(key, str) or not key.startswith("/"):
            raise ValueError(f"rule {i}: resource_key is a path")
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except ValueError as err:
                raise ValueError(f"rule {i}: resource_value is not JSON") from err
        if not isinstance(value, Mapping):
            raise ValueError(f"rule {i}: resource_value is a JSON object")
        parsed.append((key, json.dumps(_whole(value), sort_keys=True)))
    return parsed


def _excerpt(response: httpx.Response) -> str:
    text = response.text.strip().replace("\n", " ")
    return f": {text[:200]}" if text else ""


def _describe(err: BaseException) -> str:
    return f"{type(err).__name__}: {err}" if str(err) else type(err).__name__


def _uuid(item: Any, *path: str) -> str:
    for name in path:
        item = item.get(name) if isinstance(item, Mapping) else None
    found = item.get("uuid") if isinstance(item, Mapping) else None
    if not isinstance(found, str) or not found:
        raise BindingFault(REJECTED, f"the controller's answer holds no {'.'.join(path)}.uuid")
    return found


def _credentials(credentials: Mapping[str, str] | None) -> tuple[httpx.Auth | None, dict[str, str]]:
    if not credentials:
        return None, {}
    if set(credentials) == {"username", "password"}:
        return httpx.BasicAuth(credentials["username"], credentials["password"]), {}
    if set(credentials) == {"token"}:
        return None, {"Authorization": f"Bearer {credentials['token']}"}
    raise ValueError("the credentials hold a username and a password, or a token")


PutKind = Literal["applied", "refused", "unsent", "timeout", "fault"]


@dataclass(frozen=True)
class _Put:
    kind: PutKind
    detail: str = ""


class TfsAdapter:
    """The adapter of one Actuator: its client of the northbound interface at the endpoint, with the
    generation's credentials where the interface asks for them (the tfs-api of v7.0.0 asks for none)."""

    binding = BINDING
    SETTINGS = ("endpoint", "timeout_s", "version_path")
    """The parameters a site sets, from the runtime configuration's settings of the binding
    (u6g.runtime.adapters); the credentials come from the process, the others are the tests'."""

    def __init__(
        self,
        endpoint: str,
        credentials: Mapping[str, str] | None = None,
        *,
        timeout_s: float = 10.0,
        version_path: str = VERSION_PATH,
        transport: httpx.AsyncBaseTransport | None = None,
        wall: Wall | None = None,
    ) -> None:
        if not endpoint.startswith(("http://", "https://")):
            raise ValueError(f"the endpoint {endpoint!r} is an http or https address")
        if not timeout_s > 0:
            raise ValueError("the timeout is a positive number of seconds")
        auth, headers = _credentials(credentials)
        self.endpoint = endpoint.rstrip("/")
        self.timeout_s = timeout_s
        self.version_path = version_path
        self._wall = wall or _now
        self._client = httpx.AsyncClient(
            base_url=self.endpoint,
            auth=auth,
            headers=headers,
            timeout=timeout_s,
            transport=transport,
            follow_redirects=False,
        )

    async def close(self) -> None:
        await self._client.aclose()

    async def __aenter__(self) -> "TfsAdapter":
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        await self.close()

    # The exchanges

    async def _request(
        self, method: str, path: str, *, body: Any = None, headers: Mapping[str, str] | None = None
    ) -> httpx.Response:
        async with asyncio.timeout(self.timeout_s):
            return await self._client.request(method, path, json=body, headers=headers)

    async def _get(self, path: str) -> dict[str, Any]:
        try:
            response = await self._request("GET", path)
        except (TimeoutError, httpx.TimeoutException) as err:
            raise BindingFault(TIMEOUT, f"GET {path}: no answer within {self.timeout_s} s") from err
        except httpx.HTTPError as err:
            raise BindingFault(TIMEOUT, f"GET {path}: {_describe(err)}") from err
        if response.status_code != 200:
            reason = TIMEOUT if response.status_code in UNAVAILABLE else REJECTED
            raise BindingFault(reason, f"GET {path} answered {response.status_code}{_excerpt(response)}")
        try:
            data = response.json()
        except ValueError as err:
            raise BindingFault(REJECTED, f"GET {path}: the answer is not JSON") from err
        if not isinstance(data, dict):
            raise BindingFault(REJECTED, f"GET {path}: the answer is not a JSON object")
        return data

    async def _put(self, device: str, rules: Sequence[tuple[str, str]], key: str) -> _Put:
        path = f"{API}/device/{quote(device, safe='')}"
        body = {
            "device_id": {"device_uuid": {"uuid": device}},
            "device_config": {
                "config_rules": [
                    {"action": SET, "custom": {"resource_key": k, "resource_value": v}} for k, v in rules
                ]
            },
        }
        try:
            response = await self._request("PUT", path, body=body, headers={IDEMPOTENCY_HEADER: key})
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as err:
            return _Put("unsent", f"PUT {path}: no connection, nothing was sent ({_describe(err)})")
        except (TimeoutError, httpx.TimeoutException):
            return _Put("timeout", f"PUT {path}: no answer within {self.timeout_s} s")
        except httpx.HTTPError as err:
            return _Put("fault", f"PUT {path}: {_describe(err)}")
        status = response.status_code
        if 200 <= status < 300:
            return _Put("applied")
        if status == 504:
            return _Put("timeout", f"PUT {path} answered 504{_excerpt(response)}")
        if 400 <= status < 500:
            return _Put("refused", f"PUT {path} answered {status}{_excerpt(response)}")
        return _Put("fault", f"PUT {path} answered {status}{_excerpt(response)}")

    async def ends(self, link: str) -> list[End]:
        """The ends of a link as the controller holds them: each endpoint's device, interface and rules."""
        record = await self._get(f"{API}/link/{quote(link, safe='')}")
        endpoint_ids = record.get("link_endpoint_ids")
        if not isinstance(endpoint_ids, list) or not endpoint_ids:
            raise BindingFault(REJECTED, f"the controller holds no endpoint of the link {link}")
        devices: dict[str, dict[str, Any]] = {}
        found = []
        for item in endpoint_ids:
            device = _uuid(item, "device_id", "device_uuid")
            endpoint = _uuid(item, "endpoint_uuid")
            if device not in devices:
                devices[device] = await self._get(f"{API}/device/{quote(device, safe='')}")
            found.append(_end(devices[device], device, endpoint))
        return found

    # The adapter's calls

    async def version(self) -> ControllerVersion:
        try:
            response = await self._request("GET", self.version_path)
        except (TimeoutError, httpx.TimeoutException) as err:
            detail = f"GET {self.version_path}: no answer within {self.timeout_s} s"
            raise BindingFault(TIMEOUT, detail) from err
        except httpx.HTTPError as err:
            raise BindingFault(TIMEOUT, f"GET {self.version_path}: {_describe(err)}") from err
        if response.status_code == 404:
            detail = f"the controller reports no interface version at {self.version_path}"
            raise BindingFault(VERSION, detail)
        if response.status_code != 200:
            detail = f"GET {self.version_path} answered {response.status_code}{_excerpt(response)}"
            raise BindingFault(TIMEOUT if response.status_code in UNAVAILABLE else REJECTED, detail)
        try:
            data = response.json()
        except ValueError as err:
            raise BindingFault(VERSION, f"GET {self.version_path}: the answer is not JSON") from err
        version = data.get("version") if isinstance(data, dict) else None
        if not isinstance(version, str) or not version:
            raise BindingFault(VERSION, f"GET {self.version_path}: the answer holds no version")
        build = data.get("build")
        revision = build.get("revision") if isinstance(build, dict) else None
        return ControllerVersion(version, f"build {revision}" if isinstance(revision, str) else "")

    async def probe(self) -> ProbeResult:
        try:
            await self._get(f"{API}/context_ids")
        except BindingFault as fault:
            return ProbeResult(False, ROLLBACK_ROUTE, fault.detail)
        return ProbeResult(True, ROLLBACK_ROUTE)

    async def query(self, targets: Sequence[str]) -> QueryResult:
        states = {}
        for target in targets:
            ends = await self.ends(target)
            states[target] = ObjectState(target, link_attributes(ends), self._wall())
        return QueryResult(states, REFLECTS_DEVICE)

    async def submit(self, commands: Sequence[Command], idempotency_key: str) -> SubmitResult:
        plan: list[tuple[End, list[tuple[str, str]]]] = []
        for command in commands:
            if command.operation != DEVICE_CONFIG_SET:
                detail = f"{command.operation} has no realization in the catalog; nothing was sent"
                return SubmitResult("rejected", detail=detail)
            try:
                rules = parse_rules(command.body)
            except ValueError as err:
                return SubmitResult("rejected", detail=f"the command on {command.target}: {err}")
            try:
                ends = await self.ends(command.target)
            except BindingFault as fault:
                return SubmitResult("rejected", detail=f"{fault.detail}; nothing was sent")
            for end in ends:
                plan.append((end, [(k.replace(PLACEHOLDER, end.interface), v) for k, v in rules]))
        applied: list[tuple[End, list[tuple[str, str]]]] = []
        for end, rules in plan:
            put = await self._put(end.device, rules, idempotency_key)
            if put.kind == "applied":
                applied.append((end, rules))
                continue
            before = ", ".join(f"{e.device} ({e.interface})" for e, _ in applied)
            if put.kind in ("refused", "unsent"):
                if not applied:
                    return SubmitResult("rejected", detail=put.detail)
                problems = await self._restore(applied, idempotency_key)
                if not problems:
                    detail = f"{put.detail}; the ends configured before it were restored: {before}"
                    return SubmitResult("rejected", detail=detail)
                raise BindingFault(
                    REJECTED, f"{put.detail}; the restore failed, the ends may disagree: {problems}"
                )
            configured = f"; configured before it: {before}" if applied else ""
            if put.kind == "timeout":
                return SubmitResult("timeout", detail=put.detail + configured)
            raise BindingFault(TIMEOUT, put.detail + configured)
        refs = " ".join(dict.fromkeys(f"device/{end.device}" for end, _ in applied))
        return SubmitResult("acknowledged", controller_ref=refs)

    async def _restore(self, applied: Sequence[tuple[End, Sequence[tuple[str, str]]]], key: str) -> str:
        """Sets the earlier rules again on the ends a refused submission configured, the last first; what
        could not be restored, empty where every restore was acknowledged."""
        problems = []
        for end, rules in reversed(applied):
            missing = [k for k, _ in rules if k not in end.rules]
            if missing:
                problems.append(f"{end.device} held no earlier rule {missing}")
                continue
            put = await self._put(end.device, [(k, end.rules[k]) for k, _ in rules], f"{key}-restore")
            if put.kind != "applied":
                problems.append(put.detail)
        return "; ".join(problems)


def _end(device: Mapping[str, Any], uuid: str, endpoint: str) -> End:
    interface = endpoint
    for item in device.get("device_endpoints") or []:
        if not isinstance(item, Mapping):
            continue
        try:
            found = _uuid(item, "endpoint_id", "endpoint_uuid")
        except BindingFault:
            continue
        if found == endpoint:
            name = item.get("name")
            interface = name if isinstance(name, str) and name else endpoint
            break
    rules: dict[str, str] = {}
    config = device.get("device_config")
    for rule in (config.get("config_rules") if isinstance(config, Mapping) else None) or []:
        if not isinstance(rule, Mapping) or rule.get("action") != SET:
            continue
        custom = rule.get("custom")
        if not isinstance(custom, Mapping):
            continue
        key, value = custom.get("resource_key"), custom.get("resource_value")
        if isinstance(key, str) and isinstance(value, str):
            rules[key] = value
    return End(uuid, endpoint, interface, rules)


__all__ = [
    "API",
    "BINDING",
    "DEVICE_CONFIG_SET",
    "IDEMPOTENCY_HEADER",
    "PARAMETERS",
    "PLACEHOLDER",
    "ROLLBACK_ROUTE",
    "VERSION_PATH",
    "End",
    "TfsAdapter",
    "end_attributes",
    "link_attributes",
    "parse_rules",
]
