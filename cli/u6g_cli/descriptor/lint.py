"""u6g descriptor lint: the descriptor checked against its schema, then against every validity rule of [FW]
3.5.18, every violation reported at once, as text and as SARIF 2.1.0 (specification, the descriptor
toolchain)."""

from dataclasses import dataclass
from importlib.metadata import version
from typing import Any

from pydantic import ValidationError
from u6g.contracts import AgentDescriptor

from u6g_cli.descriptor.catalog import CatalogView
from u6g_cli.descriptor.document import Document, pointer
from u6g_cli.descriptor.integrity import TrustStore
from u6g_cli.descriptor.rules import GROUPS, RULES, Context, Rule, Violation

SCHEMA = Rule(
    "SCH-01",
    "schema",
    "schema",
    "The descriptor validates against the descriptor schema.",
    "specification Annex A, schemas/descriptor",
)
SARIF_SCHEMA = "https://json.schemastore.org/sarif-2.1.0.json"
INFORMATION = "https://github.com/efidvir/unity6g-agentic/blob/main/docs/design/descriptor-toolchain.md"


def every_rule() -> list[Rule]:
    return [SCHEMA, *(rule for rule, _ in RULES.values())]


def schema_violations(value: Any) -> list[Violation]:
    try:
        AgentDescriptor.model_validate(value)
    except ValidationError as err:
        return [Violation(SCHEMA, pointer(*e["loc"]), e["msg"]) for e in err.errors(include_url=False)]
    return []


@dataclass(frozen=True)
class Report:
    document: Document
    violations: list[Violation]

    @property
    def passed(self) -> bool:
        return not self.violations

    @property
    def groups(self) -> set[str]:
        return {v.rule.group for v in self.violations}

    @property
    def uri(self) -> str:
        return str(self.document.path) if self.document.path is not None else "descriptor"

    def text(self) -> str:
        lines = []
        for v in self.violations:
            line, column = self.document.position(v.pointer)
            lines.append(
                f"{self.uri}:{line}:{column}: {v.rule.id} {v.rule.group}: {v.message} ({v.pointer or '/'})"
            )
        groups = len(self.groups)
        lines.append(
            f"{len(self.violations)} violations in {groups} groups of rules"
            if self.violations
            else f"no violation of the schema or of the {len(RULES)} rules"
        )
        return "\n".join(lines)

    def sarif(self) -> dict[str, Any]:
        rules = every_rule()
        index = {rule.id: i for i, rule in enumerate(rules)}
        results = []
        for v in self.violations:
            line, column = self.document.position(v.pointer)
            results.append(
                {
                    "ruleId": v.rule.id,
                    "ruleIndex": index[v.rule.id],
                    "level": "error",
                    "message": {"text": v.message},
                    "locations": [
                        {
                            "physicalLocation": {
                                "artifactLocation": {"uri": self.uri, "index": 0},
                                "region": {"startLine": line, "startColumn": column},
                            },
                            "logicalLocations": [{"fullyQualifiedName": v.pointer or "/", "kind": "member"}],
                        }
                    ],
                }
            )
        return {
            "$schema": SARIF_SCHEMA,
            "version": "2.1.0",
            "runs": [
                {
                    "tool": {
                        "driver": {
                            "name": "u6g descriptor lint",
                            "version": version("u6g-cli"),
                            "informationUri": INFORMATION,
                            "rules": [
                                {
                                    "id": rule.id,
                                    "name": rule.name,
                                    "shortDescription": {"text": rule.text},
                                    "fullDescription": {"text": f"{rule.text} ({rule.clause})"},
                                    "defaultConfiguration": {"level": "error"},
                                    "properties": {
                                        "group": rule.group,
                                        "clause": rule.clause,
                                        "tags": [rule.group],
                                    },
                                }
                                for rule in rules
                            ],
                        }
                    },
                    "artifacts": [{"location": {"uri": self.uri}}],
                    "results": results,
                }
            ],
        }


def lint(document: Document, catalog: CatalogView, trust: TrustStore | None) -> Report:
    """Every violation of the descriptor: its schema's, then each rule's, in the order of the source."""
    found = schema_violations(document.value)
    context = Context(document.value, catalog, trust)
    for rule, check in RULES.values():
        found += [Violation(rule, at, message) for at, message in check(context)]
    found.sort(key=lambda v: (document.position(v.pointer), v.rule.id))
    return Report(document, found)


__all__ = ["GROUPS", "SCHEMA", "Report", "every_rule", "lint", "schema_violations"]
