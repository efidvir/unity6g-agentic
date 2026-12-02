"""u6g descriptor diff: the increment of the version a change requires ([FW] 3.5.19).

Any change to a descriptor's content makes a new version. Its major part increases where an exposed contract
changes incompatibly, its minor part where one is extended compatibly, and its patch part where every exposed
contract is unchanged. An exposed contract is a flow the agent exposes with its pattern, interface profile and
trust domains, and the catalog entries the flow carries: the insight types of an insight flow, the observation
contract of an observation flow, the action types of an intent flow.

- incompatible: an exposed contract withdrawn; its kind, pattern or profile changed; an entry it carries
  withdrawn or moved to another major version; a trust domain withdrawn.
- compatible: a contract exposed anew; an entry carried anew or moved to a later minor version; a trust domain
  added."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from u6g_catalog.build import parse_ref, semver

from u6g_cli.descriptor.integrity import content_hash
from u6g_cli.descriptor.rules import get, items

ORDER = {"none": 0, "patch": 1, "minor": 2, "major": 3}


@dataclass(frozen=True)
class Exposed:
    kind: str
    pattern: str
    profile: str
    trust_domains: frozenset[str]
    carries: Mapping[str, str] = field(default_factory=dict)
    """The catalog entries the flow carries, their version by their identity."""


def exposed(descriptor: Mapping[str, Any]) -> dict[str, Exposed]:
    flows = {get(f, "id"): f for f in items(descriptor, "interfaces", "flows")}
    found = {}
    for contract in items(descriptor, "interfaces", "exposed"):
        flow = flows.get(get(contract, "flow"), {})
        kind = str(get(flow, "kind"))
        refs: list[Any] = []
        if kind == "insight":
            refs = [get(t, "schema") for t in items(descriptor, "functions", "ae", "insightTypes")]
        elif kind == "observation":
            refs = [get(descriptor, "functions", "ms", "contract")]
        elif kind == "intent":
            refs = [get(a, "actionType") for a in items(descriptor, "actionSpace")]
        carries = {}
        for ref in refs:
            parsed = parse_ref(ref) if isinstance(ref, str) else None
            if parsed is not None:
                carries[parsed[0]] = parsed[1]
        found[str(get(contract, "flow"))] = Exposed(
            kind,
            str(get(contract, "pattern")),
            str(get(contract, "profile")),
            frozenset(str(d) for d in items(contract, "trustDomains")),
            carries,
        )
    return found


@dataclass(frozen=True)
class Change:
    increment: str
    reasons: list[str]

    def satisfied_by(self, old: str, new: str) -> bool:
        """Whether the new version number increases the old one by at least the part the change requires."""
        before, after = semver(old), semver(new)
        if self.increment == "none":
            return after == before
        if after <= before:
            return False
        if self.increment == "major":
            return after[0] > before[0]
        if self.increment == "minor":
            return after[:2] > before[:2]
        return True


def diff(old: Mapping[str, Any], new: Mapping[str, Any]) -> Change:
    if content_hash(old) == content_hash(new):
        return Change("none", ["the content is the same"])
    reasons: list[tuple[str, str]] = []
    before, after = exposed(old), exposed(new)
    for flow in sorted(set(before) - set(after)):
        reasons.append(("major", f"the contract of {flow} is withdrawn"))
    for flow in sorted(set(after) - set(before)):
        reasons.append(("minor", f"the contract of {flow} is exposed anew"))
    for flow in sorted(set(before) & set(after)):
        was, now = before[flow], after[flow]
        for name in ("kind", "pattern", "profile"):
            if getattr(was, name) != getattr(now, name):
                reasons.append(
                    (
                        "major",
                        f"the {name} of {flow} changes from {getattr(was, name)} to {getattr(now, name)}",
                    )
                )
        for domain in sorted(was.trust_domains - now.trust_domains):
            reasons.append(("major", f"{flow} is withdrawn from the trust domain {domain}"))
        for domain in sorted(now.trust_domains - was.trust_domains):
            reasons.append(("minor", f"{flow} is exposed to the trust domain {domain}"))
        for entry in sorted(set(was.carries) | set(now.carries)):
            v_was, v_now = was.carries.get(entry), now.carries.get(entry)
            if v_now is None:
                reasons.append(("major", f"{flow} carries {entry} no more"))
            elif v_was is None:
                reasons.append(("minor", f"{flow} carries {entry}@{v_now} anew"))
            elif semver(v_now)[0] != semver(v_was)[0]:
                reasons.append(
                    ("major", f"{flow} carries {entry} at {v_now}, of another major version than {v_was}")
                )
            elif semver(v_now)[1] > semver(v_was)[1]:
                reasons.append(("minor", f"{flow} carries {entry} at {v_now}, extending {v_was}"))
            elif v_now != v_was:
                reasons.append(("patch", f"{flow} carries {entry} at {v_now}, for {v_was}"))
    increment = max((r[0] for r in reasons), key=ORDER.__getitem__, default="patch")
    explained = [text for level, text in reasons if level == increment] or [
        "every exposed contract is unchanged"
    ]
    return Change(increment, explained)


__all__ = ["Change", "Exposed", "diff", "exposed"]
