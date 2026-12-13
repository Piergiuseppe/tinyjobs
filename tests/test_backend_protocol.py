from __future__ import annotations

import ast
import re
import unittest
from dataclasses import fields
from pathlib import Path

import tinyjobs
from tinyjobs.backends import Backend, BaseBackend, Capabilities

PACKAGE = Path(tinyjobs.__file__).resolve().parent
TEMPLATE = Path(__file__).resolve().parent / "ram_backend.py"
STORES = {PACKAGE / "backends" / name for name in ("sqlite", "redis", "postgres")}
DJANGO = PACKAGE / "contrib" / "django"
A_STORE = r"(?:\w+\.)*(?:_?backend|_inner)"
ASKED_BY_NAME = re.compile(rf"(?:getattr|hasattr)\(\s*{A_STORE}\s*,\s*\"(\w+)\"")
ASKED_DIRECTLY = re.compile(rf"\b{A_STORE}\.([a-z]\w*)")

REQUIRED = {
    "enqueue", "claim", "heartbeat", "complete", "fail", "release", "cancel", "requeue",
    "delete", "get", "list", "executions", "reap_expired", "counts_by_status", "stats",
}
ADDED_BY_THE_WRAPPER = {"alive", "claims_by_id", "wakes_workers"}
BUILT_IN_STORES_ONLY = {
    "enqueue_in", "aenqueue_in", "refuse_held_transaction",
}


def declared() -> set[str]:
    return set(Backend.__protocol_attrs__)


def core_sources() -> list[Path]:
    return [
        source
        for source in sorted(PACKAGE.rglob("*.py"))
        if not (STORES | {DJANGO}) & set(source.parents)
    ]


def asked_of_a_store() -> set[str]:
    asked: set[str] = set()
    for source in core_sources():
        text = source.read_text()
        asked.update(ASKED_BY_NAME.findall(text))
        asked.update(ASKED_DIRECTLY.findall(text))
    return asked


def imports_of(source: Path) -> dict[str, set[str]]:
    found: dict[str, set[str]] = {}
    for node in ast.walk(ast.parse(source.read_text())):
        if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("tinyjobs"):
            found.setdefault(node.module, set()).update(alias.name for alias in node.names)
    return found


class DeclaredProtocolTests(unittest.TestCase):
    def test_everything_the_core_asks_of_a_store_is_declared(self):
        undeclared = asked_of_a_store() - declared() - ADDED_BY_THE_WRAPPER

        self.assertEqual(undeclared, BUILT_IN_STORES_ONLY)

    def test_the_base_class_offers_every_member_of_the_protocol(self):
        offered = set(dir(BaseBackend))

        self.assertEqual(declared() - offered, set())

    def test_the_base_class_leaves_the_fifteen_required_methods_to_write(self):
        self.assertEqual(set(BaseBackend.__abstractmethods__), REQUIRED)

    def test_a_store_declares_nothing_it_was_not_asked_to(self):
        capabilities = {field.name: field.default for field in fields(Capabilities)}

        self.assertEqual(capabilities["claim_by_id"], False)
        self.assertEqual(capabilities["wakes_workers"], False)
        self.assertEqual(BaseBackend.transient_errors, ())


class TemplateTests(unittest.TestCase):
    def test_the_template_imports_only_public_names(self):
        imports = imports_of(TEMPLATE)

        self.assertEqual(set(imports), {"tinyjobs", "tinyjobs.backends"})
        self.assertLessEqual(imports["tinyjobs"], set(tinyjobs.__all__))
        self.assertLessEqual(imports["tinyjobs.backends"], {"Backend", "BaseBackend", "Capabilities"})
