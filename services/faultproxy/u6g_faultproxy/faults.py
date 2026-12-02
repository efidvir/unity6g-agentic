"""The faults the proxy injects: what each does, on which requests, how often, and the log of every request.

A fault is armed through the administration port as a JSON object with every field its behavior names:

    reject            {"behavior": "reject", "methods": [...], "path": "<glob>", "count": n,
                       "status": <4xx>, "message": "..."}
                      answered at once with the status and the message; the controller sees nothing
    timeout           {"behavior": "timeout", "methods": [...], "path": "<glob>", "count": n,
                       "delaySeconds": s, "forward": true|false}
                      answered 504 once s seconds have passed since the request arrived; with forward, the
                      request reaches the controller first and its answer is discarded
    silence           {"behavior": "silence", "methods": [...], "path": "<glob>", "count": n,
                       "holdSeconds": s, "forward": true|false}
                      no answer: the connection is held until the client leaves, or answered 504 after s
                      seconds; with forward, the request reaches the controller first
    versionChange     {"behavior": "versionChange", "count": n, "version": "<version>"}
                      the proxy's version path reports this version
    ackWithoutEffect  {"behavior": "ackWithoutEffect", "methods": [...], "path": "<glob>", "count": n}
                      answered 200 with the acknowledgement the controller gives, the controller seeing
                      nothing; for requests that change the controller's state (POST, PUT, PATCH, DELETE)

The count is the number of requests the fault answers, or null for every request until the fault is cleared.
The path is a glob over the request's path, such as /tfs-api/device/*. A request meets the first armed fault
that matches it and has requests left."""

import fnmatch
import itertools
import math
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal, cast

Behavior = Literal["reject", "timeout", "silence", "versionChange", "ackWithoutEffect"]
BEHAVIORS: tuple[Behavior, ...] = ("reject", "timeout", "silence", "versionChange", "ackWithoutEffect")
METHODS = frozenset({"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"})
CHANGING = frozenset({"POST", "PUT", "PATCH", "DELETE"})
COMMON = ("behavior", "count")
MATCHING = ("methods", "path")
FIELDS: dict[Behavior, tuple[str, ...]] = {
    "reject": (*COMMON, *MATCHING, "status", "message"),
    "timeout": (*COMMON, *MATCHING, "delaySeconds", "forward"),
    "silence": (*COMMON, *MATCHING, "holdSeconds", "forward"),
    "versionChange": (*COMMON, "version"),
    "ackWithoutEffect": (*COMMON, *MATCHING),
}
LOG_LENGTH = 1000


class FaultError(ValueError):
    """A fault the proxy cannot arm; the message names the field."""


@dataclass
class Fault:
    id: str
    behavior: Behavior
    count: int | None
    methods: frozenset[str] = frozenset()
    path: str = ""
    status: int = 0
    message: str = ""
    delay_s: float = 0.0
    forward: bool = False
    version: str = ""
    armed: datetime = field(default_factory=lambda: datetime.now(UTC))
    answered: int = 0

    @property
    def left(self) -> int | None:
        return None if self.count is None else max(0, self.count - self.answered)

    def matches(self, method: str, path: str) -> bool:
        if self.behavior == "versionChange" or self.left == 0:
            return False
        return method in self.methods and fnmatch.fnmatchcase(path, self.path)

    def to_json(self) -> dict[str, Any]:
        data: dict[str, Any] = {"id": self.id, "behavior": self.behavior, "count": self.count}
        if self.behavior != "versionChange":
            data.update(methods=sorted(self.methods), path=self.path)
        if self.behavior == "reject":
            data.update(status=self.status, message=self.message)
        if self.behavior == "timeout":
            data.update(delaySeconds=self.delay_s, forward=self.forward)
        if self.behavior == "silence":
            data.update(holdSeconds=self.delay_s, forward=self.forward)
        if self.behavior == "versionChange":
            data["version"] = self.version
        data.update(armed=self.armed.isoformat(), answered=self.answered, left=self.left)
        return data


def _seconds(data: Mapping[str, Any], name: str) -> float:
    value = data[name]
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value) or value < 0:
        raise FaultError(f"{name} is a number of seconds, zero or more")
    return float(value)


def _flag(data: Mapping[str, Any], name: str) -> bool:
    if not isinstance(data[name], bool):
        raise FaultError(f"{name} is true or false")
    return bool(data[name])


def parse_fault(data: Any, fault_id: str) -> Fault:
    """A fault from the JSON of the administration port; FaultError names what is missing or wrong."""
    if not isinstance(data, dict):
        raise FaultError("a fault is a JSON object")
    behavior = data.get("behavior")
    if behavior not in BEHAVIORS:
        raise FaultError(f"behavior is one of {', '.join(BEHAVIORS)}")
    known = cast(Behavior, behavior)
    expected = set(FIELDS[known])
    missing, extra = sorted(expected - set(data)), sorted(set(data) - expected)
    if missing or extra:
        raise FaultError(f"a fault of {known} holds {sorted(expected)}: missing {missing}, unknown {extra}")
    count = data["count"]
    if count is not None and (isinstance(count, bool) or not isinstance(count, int) or count < 1):
        raise FaultError("count is a whole number of requests, one or more, or null until cleared")
    fault = Fault(fault_id, known, count)
    if "methods" in expected:
        methods = data["methods"]
        if not isinstance(methods, list) or not methods or not all(m in METHODS for m in methods):
            raise FaultError(f"methods lists HTTP methods among {sorted(METHODS)}")
        fault.methods = frozenset(methods)
        path = data["path"]
        if not isinstance(path, str) or not path.startswith("/"):
            raise FaultError("path is a glob over the request's path, starting with /")
        fault.path = path
    if known == "reject":
        status, message = data["status"], data["message"]
        if isinstance(status, bool) or not isinstance(status, int) or not 400 <= status < 500:
            raise FaultError("status is a status of refusal, 400 to 499")
        if not isinstance(message, str) or not message:
            raise FaultError("message says why the request is refused")
        fault.status, fault.message = status, message
    elif known == "timeout":
        fault.delay_s, fault.forward = _seconds(data, "delaySeconds"), _flag(data, "forward")
    elif known == "silence":
        fault.delay_s, fault.forward = _seconds(data, "holdSeconds"), _flag(data, "forward")
    elif known == "versionChange":
        version = data["version"]
        if not isinstance(version, str) or not version.strip():
            raise FaultError("version is the interface version to report")
        fault.version = version.strip()
    elif not fault.methods <= CHANGING:
        raise FaultError(
            f"ackWithoutEffect answers requests that change state: methods among {sorted(CHANGING)}"
        )
    return fault


@dataclass(frozen=True)
class Entry:
    """A request through the proxy: what it met and how it was answered (answered None: no answer)."""

    at: datetime
    method: str
    path: str
    fault: str | None
    behavior: str | None
    forwarded: bool
    upstream: int | None
    answered: int | None
    idempotency_key: str | None

    def to_json(self) -> dict[str, Any]:
        return {
            "at": self.at.isoformat(),
            "method": self.method,
            "path": self.path,
            "fault": self.fault,
            "behavior": self.behavior,
            "forwarded": self.forwarded,
            "upstream": self.upstream,
            "answered": self.answered,
            "idempotencyKey": self.idempotency_key,
        }


class FaultTable:
    """The armed faults, in the order they were armed, and the log of the latest requests."""

    def __init__(self, log_length: int = LOG_LENGTH) -> None:
        self._faults: list[Fault] = []
        self._ids = itertools.count(1)
        self.log: deque[Entry] = deque(maxlen=log_length)

    def arm(self, data: Any) -> Fault:
        fault = parse_fault(data, f"f{next(self._ids)}")
        self._faults.append(fault)
        return fault

    def faults(self) -> list[Fault]:
        return list(self._faults)

    def clear(self, fault_id: str | None = None) -> int:
        kept = [f for f in self._faults if fault_id is not None and f.id != fault_id]
        cleared = len(self._faults) - len(kept)
        self._faults = kept
        return cleared

    def take(self, method: str, path: str) -> Fault | None:
        """The fault a request meets, counted as answered; None where the request goes to the controller."""
        for fault in self._faults:
            if fault.matches(method, path):
                fault.answered += 1
                return fault
        return None

    def version(self) -> Fault | None:
        """The version change the version path reports, counted as answered; None where there is none."""
        for fault in self._faults:
            if fault.behavior == "versionChange" and fault.left != 0:
                fault.answered += 1
                return fault
        return None

    def record(self, entry: Entry) -> None:
        self.log.append(entry)


__all__ = [
    "BEHAVIORS",
    "CHANGING",
    "FIELDS",
    "Behavior",
    "Entry",
    "Fault",
    "FaultError",
    "FaultTable",
    "parse_fault",
]
