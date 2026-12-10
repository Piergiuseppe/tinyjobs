from __future__ import annotations

import unittest
import warnings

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
