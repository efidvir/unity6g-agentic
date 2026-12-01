"""What a run did: each document emitted, each input refused, each output suppressed, each fault, with why,
in the order of the run's clock; and the summary by capability."""

import json
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, TextIO

from u6g.names import catalog_identity

KINDS = ("emitted", "refused", "suppressed", "failed", "fault", "event")
"""emitted: a document published; refused: an input the logic did not get, or an output the runtime withheld
by its declared response; suppressed: an output the post-gate stopped; failed: the logic failed or overran;
fault: a fault counted; event: what the runtime reports beside them."""


@dataclass(frozen=True)
class Entry:
    at: datetime
    capability: str
    kind: str
    code: str
    text: str
    flow: str | None = None
    document: Mapping[str, Any] | None = None

    def line(self) -> str:
        moment = self.at.astimezone(UTC).strftime("%H:%M:%S.%f")[:-3]
        code = f"{self.code} " if self.code and self.kind != "emitted" else ""
        return f"{moment}  {self.capability:<6} {self.kind:<10} {code}{self.text}".rstrip()

    def to_json(self) -> dict[str, Any]:
        found: dict[str, Any] = {
            "at": self.at.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "capability": self.capability,
            "kind": self.kind,
            "code": self.code,
            "text": self.text,
        }
        if self.flow is not None:
            found["flow"] = self.flow
        if self.document is not None:
            found["document"] = self.document
        return found


def _short(ref: Any) -> str:
    return catalog_identity(str(ref)).rsplit("/", 1)[-1]


def _value(value: Any) -> str:
    if isinstance(value, float):
        return f"{value:.4g}"
    if isinstance(value, dict):
        return " ".join(f"{k}={_value(v)}" for k, v in value.items())
    if isinstance(value, list):
        return ",".join(_value(v) for v in value)
    return str(value)


def describe(flow: str, document: Mapping[str, Any]) -> str:
    """One line on a document of a flow."""
    envelope = document.get("envelope", {})
    if flow == "observation":
        flags = envelope.get("quality", {}).get("flags", [])
        value = _value(document["value"]) if "value" in document else "(no value)"
        marks = f" [{','.join(flags)}]" if flags else ""
        return f"{document['object']} {_short(document['metric'])}={value} {document['unit']}{marks}"
    if flow == "insight":
        tail = " fallback" if envelope.get("fallback") else ""
        return (
            f"{document['type']} {document['subject']} {_value(document['payload'])} "
            f"confidence={document['confidence']:.2f} validity={envelope.get('validity')}{tail}"
        )
    if flow == "intent":
        verdict = envelope.get("verdict", {}).get("kind", "none")
        reason = envelope.get("rationale", {}).get("reasonCode", "")
        return (
            f"{_short(document['actionType'])} {','.join(document['targets'])} "
            f"{_value(document['parameters'])} urgency={envelope.get('urgency')} {reason} verdict={verdict}"
        )
    if flow == "outcome":
        final = "" if "final" not in document else " final" if document["final"] else " provisional"
        return (
            f"{document['outcome']} {document.get('reasonCode', '')} {','.join(document['targets'])}{final}"
        )
    return json.dumps(document, sort_keys=True)[:160]


@dataclass
class Report:
    entries: list[Entry] = field(default_factory=list)
    replay: str = ""
    start: datetime | None = None
    end: datetime | None = None
    calls: dict[str, int] = field(default_factory=dict)
    latency: dict[str, dict[str, float | None]] = field(default_factory=dict)

    @property
    def span_s(self) -> float:
        """The time of the run's clock the report covers."""
        if self.start is None or self.end is None:
            return 0.0
        return (self.end - self.start).total_seconds()

    def add(self, entry: Entry) -> None:
        """Adds an entry; a fault and the runtime's own report of the same situation are one entry."""
        recent = self.entries[-12:]
        same = [e for e in recent if (e.at, e.capability, e.code) == (entry.at, entry.capability, entry.code)]
        if entry.kind == "fault" and any(e.kind != "fault" for e in same):
            return
        if entry.kind not in ("fault", "emitted"):
            for found in [e for e in same if e.kind == "fault"]:
                self.entries.remove(found)
        self.entries.append(entry)

    def emitted(self, capability: str | None = None, flow: str | None = None) -> list[Mapping[str, Any]]:
        return [
            e.document
            for e in self.entries
            if e.kind == "emitted"
            and e.document is not None
            and (capability is None or e.capability == capability)
            and (flow is None or e.flow == flow)
        ]

    def of(self, capability: str | None = None, kind: str | None = None) -> list[Entry]:
        return [
            e
            for e in self.entries
            if (capability is None or e.capability == capability) and (kind is None or e.kind == kind)
        ]

    def codes(self, capability: str | None = None, kind: str | None = None) -> Counter[str]:
        return Counter(e.code for e in self.of(capability, kind))

    def summary(self, capabilities: Sequence[str]) -> list[str]:
        lines = []
        if self.start is not None and self.end is not None:
            span = (self.end - self.start).total_seconds()
            lines.append(f"replay {self.replay}: {_iso(self.start)} to {_iso(self.end)}, {span:g} s")
        for capability in capabilities:
            flows = Counter(e.flow for e in self.of(capability, "emitted"))
            parts = [f"{n} {flow}" for flow, n in sorted(flows.items()) if flow is not None] or ["nothing"]
            line = f"{capability:<4} emitted {', '.join(parts)}; logic called {self.calls.get(capability, 0)}"
            for kind in ("refused", "suppressed", "failed", "fault"):
                counted = self.codes(capability, kind)
                if counted:
                    listed = ", ".join(f"{code} x{n}" for code, n in counted.most_common())
                    line += f"; {kind} {sum(counted.values())} ({listed})"
            timing = self.latency.get(capability, {})
            measured = [f"{k} {v * 1000:.2f} ms" for k, v in timing.items() if v is not None]
            if measured:
                line += f"; p99 {', '.join(measured)}"
            lines.append(line)
        return lines

    def write(self, out: TextIO, *, capabilities: Sequence[str], show: Iterable[str]) -> None:
        """The entries of the kinds shown, then the summary."""
        kinds = set(show)
        for entry in self.entries:
            if entry.kind in kinds or (entry.kind == "emitted" and f"emitted:{entry.flow}" in kinds):
                print(entry.line(), file=out)
        for line in self.summary(capabilities):
            print(line, file=out)

    def to_json(self, capabilities: Sequence[str]) -> dict[str, Any]:
        return {
            "replay": self.replay,
            "start": _iso(self.start) if self.start else None,
            "end": _iso(self.end) if self.end else None,
            "summary": self.summary(capabilities),
            "calls": self.calls,
            "latency": self.latency,
            "entries": [e.to_json() for e in self.entries],
        }


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


__all__ = ["KINDS", "Entry", "Report", "describe"]
