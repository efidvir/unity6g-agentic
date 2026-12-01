"""The templates of the development kit (specification Section 24.9): u6g agent new --capability <cap>
--technique <technique> writes the skeleton of one capability's logic, in a package of the agent's agent,
for the techniques of Section 11.1 that apply to the capability."""

import argparse
import keyword
import re
from importlib import resources
from pathlib import Path
from string import Template

CAPABILITIES = ("ms", "ae", "de", "act")
TECHNIQUES = ("deterministic", "classicalMl", "optimization", "learnedPolicy")
SUPPORTED = {
    "ms": ("deterministic",),
    "ae": ("deterministic", "classicalMl"),
    "de": ("deterministic", "optimization", "learnedPolicy"),
    "act": ("deterministic",),
}
CLASSES = {"ms": "Collector", "ae": "Analyzer", "de": "Decider", "act": "Translator"}
_PACKAGE = re.compile(r"^[a-z_][a-z0-9_]*$")


class TemplateError(ValueError):
    """No template for the request, or a file it would overwrite."""


def source(capability: str, technique: str, package: str) -> str:
    if technique not in SUPPORTED.get(capability, ()):
        offered = ", ".join(SUPPORTED.get(capability, ())) or "none"
        raise TemplateError(f"no template of {capability} for {technique}; for {capability}: {offered}")
    text = resources.files("u6g_cli").joinpath("skeletons", f"{capability}-{technique}.py.tmpl").read_text()
    return Template(text).substitute(package=package, cls=CLASSES[capability])


def write(capability: str, technique: str, out: Path, package: str) -> list[Path]:
    """Writes the template into the package of the directory; the files written."""
    if not _PACKAGE.match(package) or keyword.iskeyword(package):
        raise TemplateError(f"{package!r} is not the name of a Python package")
    text = source(capability, technique, package)
    directory = out / package
    module = directory / f"{capability}.py"
    if module.exists():
        raise TemplateError(f"{module} exists; the template writes no file over another")
    directory.mkdir(parents=True, exist_ok=True)
    written = []
    marker = directory / "__init__.py"
    if not marker.exists():
        marker.write_text('"""The logic of the agent, written from the templates of u6g agent new."""\n')
        written.append(marker)
    module.write_text(text)
    written.append(module)
    return written


def entry(args: argparse.Namespace) -> str:
    return f"{args.package}.{args.capability}:{CLASSES[args.capability]}"


__all__ = ["CAPABILITIES", "CLASSES", "SUPPORTED", "TECHNIQUES", "TemplateError", "entry", "source", "write"]
