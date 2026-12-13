from __future__ import annotations

import importlib
import importlib.util
import re
import unittest
import warnings
from pathlib import Path

from tinyjobs import TinyJobs
from tinyjobs.app import INTERNAL_NAMES

MOVED = {
    "process_setup": "_process_setup",
    "serialization": "_serialization",
    "dispatch": "_dispatch",
    "lifecycle": "_lifecycle",
    "execution": "_execution",
    "stepping": "_stepping",
    "scheduling": "_scheduling",
    "health": "_health",
    "loop_bound": "_loop_bound",
    "bind": "_bind",
    "send_settled": "_send_settled",
    "settle": "_settle_job",
    "ensure_connected": "_ensure_connected",
    "reopen": "_reopen",
    "forget_inherited_connection": "_forget_inherited_connection",
    "host": "_host",
    "unhost": "_unhost",
    "lane": "_lane",
    "attach": "_attach",
    "detach": "_detach",
    "close_by": "_close_by",
    "close_after": "_close_after",
}

PUBLIC_NAMES = {
    "task", "on_job_start", "on_job_success", "on_job_failure", "codec",
    "send", "asend", "enqueue_in", "aenqueue_in",
    "get", "aget", "jobs", "ajobs", "counts", "acounts", "stats", "astats",
    "executions", "aexecutions", "steps", "asteps", "decode", "check", "acheck",
    "cancel", "acancel", "retry", "aretry", "purge", "apurge",
    "schedules", "aschedules", "pause_schedule", "apause_schedule",
    "resume_schedule", "aresume_schedule", "run_schedule", "arun_schedule",
    "worker", "scheduler", "drain", "adrain", "serve", "lifespan", "run_sync",
    "start", "ready", "close", "aclose",
    "url", "clock", "eager", "retention", "registry", "metrics", "backend",
}


class PublicNamesTests(unittest.TestCase):
    def test_the_app_has_no_name_without_an_underscore_beyond_its_public_ones(self):
        shown = {name for name in dir(TinyJobs) if not name.startswith("_")}

        self.assertEqual(shown, PUBLIC_NAMES)

    def test_a_started_app_holds_no_name_without_an_underscore_of_its_own(self):
        app = TinyJobs("memory://").start()
        self.addCleanup(app.close)

        held = {name for name in vars(app) if not name.startswith("_")}

        self.assertEqual(held, set())

    def test_the_names_that_moved_are_the_22_the_changelog_lists(self):
        self.assertEqual(INTERNAL_NAMES, MOVED)


class InternalNamesTests(unittest.TestCase):
    def setUp(self) -> None:
        self.app = TinyJobs("memory://").start()
        self.addCleanup(self.app.close)

    def test_an_internal_name_warns_and_names_where_it_went(self):
        with self.assertWarns(DeprecationWarning) as caught:
            self.app.lane

        self.assertEqual(
            str(caught.warning),
            "TinyJobs.lane was never part of the public API and goes away in 0.24; "
            "it is TinyJobs._lane until then",
        )

    def test_the_warning_points_at_the_line_that_used_the_name(self):
        with self.assertWarns(DeprecationWarning) as caught:
            self.app.lane

        self.assertEqual(caught.filename, __file__)

    def test_an_internal_name_still_gives_what_it_gave(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            old = self.app.serialization

        self.assertIs(old, self.app._serialization)

    def test_every_name_that_moved_still_resolves(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            missing = [name for name in MOVED if getattr(self.app, name, self) is self]

        self.assertEqual(missing, [])

    def test_an_error_inside_a_property_is_not_replaced(self):
        unbuilt = TinyJobs.__new__(TinyJobs)

        with self.assertRaises(AttributeError) as caught:
            unbuilt.backend

        self.assertEqual(str(caught.exception), "'TinyJobs' object has no attribute '_backend'")

    def test_a_name_the_app_never_had_is_an_attribute_error(self):
        with self.assertRaises(AttributeError) as caught:
            self.app.no_such_thing

        self.assertEqual(str(caught.exception), "'TinyJobs' object has no attribute 'no_such_thing'")


PUBLIC_MODULES = {
    "tinyjobs": None,
    "tinyjobs.testing": {"BackendContract"},
    "tinyjobs.dashboard": {"Dashboard", "asgi", "wsgi"},
    "tinyjobs.logs": {"JSONFormatter", "TextFormatter"},
    "tinyjobs.metrics": {"CONTENT_TYPE"},
    "tinyjobs.backends": {"Backend", "BaseBackend", "Capabilities"},
    "tinyjobs.contrib.django": {"Task", "TinyJobsBackend", "task"},
    "tinyjobs.contrib.django.exceptions": {"JobCancelled", "WorkerLost"},
}
NEEDS_DJANGO = {"tinyjobs.contrib.django", "tinyjobs.contrib.django.exceptions"}
REPOSITORY = Path(__file__).resolve().parent.parent
PAGES = [REPOSITORY / "README.md", *sorted((REPOSITORY / "docs").glob("*.md"))]
IMPORT_LINE = re.compile(r"^\s*from (tinyjobs[\w.]*) import ([\w, ]+)", re.MULTILINE)
DOTTED_NAME = re.compile(r"[`\"](tinyjobs(?:\.\w+)+)[`\"]")
TABLE_ROW = re.compile(r"^\| `(tinyjobs[\w.]*)` \| (.+) \|$", re.MULTILINE)
COMPATIBILITY_PAGE = REPOSITORY / "docs" / "compatibility.md"


def exported(module: str) -> set[str]:
    return set(importlib.import_module(module).__all__)


def imports_shown(page: Path) -> list[tuple[str, str]]:
    return [
        (module, name.strip())
        for module, names in IMPORT_LINE.findall(page.read_text())
        for name in names.split(",")
    ]


def names_shown_on_public_modules(page: Path) -> list[tuple[str, str]]:
    shown = []
    for dotted in DOTTED_NAME.findall(page.read_text()):
        module, _, name = dotted.rpartition(".")
        on_the_package = module == "tinyjobs" and name[0].isupper()
        on_another_module = module != "tinyjobs" and module in PUBLIC_MODULES
        if dotted not in PUBLIC_MODULES and (on_the_package or on_another_module):
            shown.append((module, name))
    return shown


def modules_table() -> dict[str, set[str]]:
    section = COMPATIBILITY_PAGE.read_text().split("## The modules")[1].split("\n## ")[0]
    return {module: set(re.findall(r"`(\w+)`", names)) for module, names in TABLE_ROW.findall(section)}


class PublicModulesTests(unittest.TestCase):
    def test_each_public_module_exports_the_names_the_pages_promise(self):
        for module, names in PUBLIC_MODULES.items():
            if names is None or module in NEEDS_DJANGO:
                continue
            with self.subTest(module=module):
                self.assertEqual(exported(module), names)

    @unittest.skipUnless(importlib.util.find_spec("django"), "needs Django")
    def test_the_django_modules_export_the_names_the_pages_promise(self):
        for module in sorted(NEEDS_DJANGO):
            with self.subTest(module=module):
                self.assertEqual(exported(module), PUBLIC_MODULES[module])

    def test_every_name_a_public_module_exports_is_there(self):
        for module in sorted(set(PUBLIC_MODULES) - NEEDS_DJANGO):
            loaded = importlib.import_module(module)
            for name in loaded.__all__:
                with self.subTest(module=module, name=name):
                    self.assertTrue(hasattr(loaded, name))

    def test_the_pages_import_only_public_names_from_public_modules(self):
        everything = exported("tinyjobs")
        for page in PAGES:
            for module, name in imports_shown(page):
                with self.subTest(page=page.name, module=module, name=name):
                    self.assertIn(module, PUBLIC_MODULES)
                    self.assertIn(name, PUBLIC_MODULES[module] or everything)

    def test_the_pages_name_only_what_a_public_module_exports(self):
        everything = exported("tinyjobs")
        for page in PAGES:
            for module, name in names_shown_on_public_modules(page):
                with self.subTest(page=page.name, module=module, name=name):
                    self.assertIn(name, PUBLIC_MODULES[module] or everything)

    def test_the_compatibility_page_lists_the_public_modules_and_their_names(self):
        table = modules_table()

        self.assertEqual(set(table), set(PUBLIC_MODULES))
        for module, names in PUBLIC_MODULES.items():
            if names is not None:
                with self.subTest(module=module):
                    self.assertEqual(table[module], names)
