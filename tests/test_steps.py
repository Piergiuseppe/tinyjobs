from __future__ import annotations

import asyncio
import contextvars
import importlib.util
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from dataclasses import replace
from pathlib import Path
from unittest import mock

from tinyjobs import steps
from tinyjobs import (
    JobLostError,
    ResultTooLarge,
    RunningStep,
    Step,
    StepError,
    TinyJobs,
    UnencodableResult,
    UnsupportedCapabilityError,
    astep,
    current_job,
    current_step,
    step,
)
from tinyjobs.backends.sqlite.backend import DatabaseBusyError
from tinyjobs.services import stepping
from tinyjobs.status import JobStatus
from tests.test_isolated import REPO, REPO_ON_PATH, run_script
from tests.test_worker import WorkerTestCase

THREADS_INHERIT = bool(getattr(sys.flags, "thread_inherit_context", 0))
RETRYING = dict(max_attempts=3, retry_base=0, retry_jitter=False)


class StepTestCase(WorkerTestCase):
    def fail_first_attempt(self) -> None:
        if current_job.get().attempts == 1:
            raise ConnectionError("down")

    async def ran(self, task, *args) -> "tuple[JobStatus, dict[str, Step]]":
        job = await task.aenqueue(*args)
        await self.app.adrain()
        steps = {found.name: found for found in await self.app.asteps(job.id)}
        return (await self.app.aget(job.id)).status, steps


class RecordedStepTests(StepTestCase):
    async def test_a_step_that_finished_is_not_run_again_by_a_retry(self):
        @self.app.task(**RETRYING)
        def handler():
            step("fetch", self.calls.append, "fetch")
            self.fail_first_attempt()

        status, steps = await self.ran(handler)

        self.assertEqual((status, self.calls), (JobStatus.SUCCESS, ["fetch"]))
        self.assertEqual((steps["fetch"].done, steps["fetch"].starts), (True, 1))

    async def test_a_retry_gets_the_value_the_step_returned(self):
        seen = []

        @self.app.task(**RETRYING)
        def handler():
            seen.append(step("fetch", lambda: {"id": 7, "tags": ("a", "b")}))
            self.fail_first_attempt()

        await self.ran(handler)

        self.assertEqual(seen, [{"id": 7, "tags": ("a", "b")}] * 2)

    async def test_an_async_task_awaits_its_steps_and_a_retry_skips_them(self):
        async def fetch(number):
            self.calls.append("fetch")
            return number + 1

        @self.app.task(**RETRYING)
        async def handler():
            self.calls.append(await astep("fetch", fetch, 1))
            self.fail_first_attempt()

        status, _ = await self.ran(handler)

        self.assertEqual((status, self.calls), (JobStatus.SUCCESS, ["fetch", 2, 2]))

    async def test_astep_takes_a_plain_function_too(self):
        @self.app.task(store_result=True)
        async def handler():
            return await astep("fetch", lambda: 7)

        job = await handler.aenqueue()
        await self.app.adrain()

        self.assertEqual((await self.app.aget(job.id)).result(), 7)

    async def test_the_value_handed_back_is_the_recorded_one_on_the_first_run_too(self):
        made = [1, 2]
        same = []

        @self.app.task
        def handler():
            returned = step("fetch", lambda: made)
            same.append((returned is made, returned))

        await self.ran(handler)

        self.assertEqual(same, [(False, [1, 2])])

    async def test_a_step_that_returns_nothing_is_skipped_by_a_retry_as_well(self):
        @self.app.task(**RETRYING)
        def handler():
            self.calls.append(step("email", self.calls.append, "sent"))
            self.fail_first_attempt()

        _, steps = await self.ran(handler)

        self.assertEqual(self.calls, ["sent", None, None])
        self.assertEqual((steps["email"].done, steps["email"].value), (True, None))

    async def test_arguments_reach_the_function_whatever_their_names(self):
        def named(name, function, *, key):
            return [name, function, key]

        @self.app.task(store_result=True)
        def handler():
            return step("fetch", named, "a", function="b", key="c")

        job = await handler.aenqueue()
        await self.app.adrain()

        self.assertEqual((await self.app.aget(job.id)).result(), ["a", "b", "c"])

    async def test_steps_run_at_once_are_each_recorded(self):
        async def double(number):
            await asyncio.sleep(0)
            return number * 2

        @self.app.task(store_result=True)
        async def handler():
            async with asyncio.TaskGroup() as group:
                doubled = [
                    group.create_task(astep(f"item:{number}", double, number))
                    for number in range(20)
                ]
            return [task.result() for task in doubled]

        job = await handler.aenqueue()
        await self.app.adrain()

        steps = await self.app.asteps(job.id)
        self.assertEqual((await self.app.aget(job.id)).result(), [n * 2 for n in range(20)])
        self.assertEqual({found.done for found in steps}, {True})
        self.assertEqual(len(steps), 20)

    async def test_a_job_keeps_its_steps_when_it_is_retried_by_hand(self):
        @self.app.task
        def handler():
            step("fetch", self.calls.append, "fetch")
            step("email", self.fail_first_attempt)

        job = await handler.aenqueue()
        await self.app.adrain()
        failed = (await self.app.aget(job.id)).status

        await self.app.aretry(job.id)
        await self.app.adrain()

        again = await self.app.aget(job.id)
        self.assertEqual((failed, self.calls), (JobStatus.FAILED, ["fetch"]))
        self.assertEqual((again.status, again.attempts), (JobStatus.FAILED, 1))


class InterruptedStepTests(StepTestCase):
    async def test_a_step_that_raised_runs_again_and_knows_it_was_interrupted(self):
        seen = []

        def send():
            here = current_step.get()
            seen.append((here.interrupted, here.starts))
            self.fail_first_attempt()

        @self.app.task(**RETRYING)
        def handler():
            step("email", send)

        status, steps = await self.ran(handler)

        self.assertEqual((status, seen), (JobStatus.SUCCESS, [(False, 1), (True, 2)]))
        self.assertEqual((steps["email"].done, steps["email"].starts), (True, 2))

    async def test_a_step_has_one_key_on_every_attempt_made_of_the_job_and_its_name(self):
        keys = []

        def send():
            keys.append(current_step.get().key)
            self.fail_first_attempt()

        @self.app.task(**RETRYING)
        def handler():
            step("email", send)

        job = await handler.aenqueue()
        await self.app.adrain()

        self.assertEqual(keys, [f"{job.id}:email"] * 2)

    async def test_what_a_step_saved_is_there_when_it_starts_again(self):
        seen = []

        def push():
            here = current_step.get()
            seen.append(here.saved)
            here.save({"offset": 500})
            seen.append(here.saved)
            self.fail_first_attempt()

        @self.app.task(**RETRYING)
        def handler():
            step("import", push)

        _, steps = await self.ran(handler)

        self.assertEqual(seen, [None, {"offset": 500}, {"offset": 500}, {"offset": 500}])
        self.assertEqual((steps["import"].done, steps["import"].value), (True, None))

    async def test_an_async_step_saves_with_asave(self):
        seen = []

        async def push():
            here = current_step.get()
            seen.append(here.saved)
            await here.asave(3)
            self.fail_first_attempt()

        @self.app.task(**RETRYING)
        async def handler():
            await astep("import", push)

        await self.ran(handler)

        self.assertEqual(seen, [None, 3])

    async def test_a_step_that_has_ended_saves_nothing_more(self):
        kept: list[RunningStep] = []

        @self.app.task
        def handler():
            step("fetch", lambda: kept.append(current_step.get()))
            kept[0].save(1)

        job = await handler.aenqueue()
        await self.app.adrain()

        failed = await self.app.aget(job.id)
        self.assertEqual(failed.status, JobStatus.FAILED)
        self.assertIn("has ended, so it saves nothing more", failed.last_error)

    async def test_a_save_overtaken_by_the_end_of_its_step_leaves_the_attempt_its_job(self):
        late = []

        async def slow(job, name, value, done=False):
            if not done:
                await asyncio.sleep(0.1)
            return await save(job, name, value, done)

        async def fetch():
            late.append(asyncio.ensure_future(current_step.get().asave(1)))
            await asyncio.sleep(0)

        @self.app.task(store_result=True)
        async def handler():
            await astep("fetch", fetch)
            with self.assertRaises(StepError):
                await late[0]
            return await astep("email", lambda: "sent")

        job = await handler.aenqueue()
        backend = self.app.backend
        save = backend.save_step
        with mock.patch.object(backend, "save_step", slow):
            await self.app.adrain()

        done = await self.app.aget(job.id)
        self.assertEqual((done.status, done.result()), (JobStatus.SUCCESS, "sent"))

    async def test_outside_a_step_there_is_no_current_step(self):
        @self.app.task
        def handler():
            step("fetch", lambda: None)
            self.calls.append(current_step.get(None))

        await self.ran(handler)

        self.assertEqual(self.calls, [None])

    async def test_asking_for_the_current_step_outside_one_is_a_lookup_error(self):
        @self.app.task
        def handler():
            try:
                current_step.get()
            except LookupError as nowhere:
                self.calls.append(str(nowhere))

        await self.ran(handler)

        self.assertEqual(self.calls, ["no step of the running job is being run here"])

    async def test_an_exception_that_refuses_new_attributes_passes_through_a_step_as_it_is(self):
        from tests.isolated import Frozen, raise_frozen

        @self.app.task(max_attempts=2, retry_base=0, retry_jitter=False, retry_on=(Frozen,))
        def threaded():
            step("email", raise_frozen)

        @self.app.task(max_attempts=2, retry_base=0, retry_jitter=False, retry_on=(Frozen,))
        async def on_the_loop():
            await astep("email", raise_frozen)

        for task in (threaded, on_the_loop):
            with self.subTest(task=task.name):
                job = await task.aenqueue()
                await self.app.adrain()

                runs = await self.app.aexecutions(job.id)
                self.assertEqual([run.error_type for run in runs], ["Frozen", "Frozen"])

    async def test_a_step_whose_value_could_not_be_recorded_saves_nothing_more(self):
        kept: list[RunningStep] = []

        def fetch():
            kept.append(current_step.get())
            return object()

        @self.app.task
        def handler():
            try:
                step("fetch", fetch)
            except UnencodableResult:
                kept[0].save(1)

        status, steps = await self.ran(handler)

        self.assertIs(status, JobStatus.FAILED)
        self.assertEqual((steps["fetch"].done, steps["fetch"].value), (False, None))

    async def test_only_the_steps_of_the_claim_that_holds_the_job_are_running(self):
        reached, resume = asyncio.Event(), asyncio.Event()

        async def wait_here():
            reached.set()
            await resume.wait()

        @self.app.task(**RETRYING)
        async def handler():
            if current_job.get().attempts == 1:
                await astep("draft", self.fail_first_attempt)
            await astep("email", wait_here)

        job = await handler.aenqueue()
        worker = self.make_worker()
        runner = asyncio.create_task(worker.start())
        await asyncio.wait_for(reached.wait(), 10)
        held = await self.app.aget(job.id)
        listed = await self.app.asteps(job.id)
        shown = {found.name: steps.step_status(held, found) for found in listed}
        resume.set()
        worker.stop()
        await asyncio.wait_for(runner, 10)

        self.assertEqual(shown, {"draft": "interrupted", "email": "running"})


class NamedStepTests(StepTestCase):
    async def test_a_step_inside_a_step_is_named_after_both(self):
        def outer():
            return step("inner", lambda: current_step.get().name)

        @self.app.task(store_result=True)
        def handler():
            return step("outer", outer)

        job = await handler.aenqueue()
        await self.app.adrain()

        steps = [found.name for found in await self.app.asteps(job.id)]
        self.assertEqual((await self.app.aget(job.id)).result(), "outer/inner")
        self.assertEqual(steps, ["outer", "outer/inner"])

    async def test_an_interrupted_step_skips_the_steps_inside_it_that_finished(self):
        def outer():
            step("first", self.calls.append, "first")
            self.fail_first_attempt()
            step("second", self.calls.append, "second")

        @self.app.task(**RETRYING)
        def handler():
            step("outer", outer)

        status, _ = await self.ran(handler)

        self.assertEqual((status, self.calls), (JobStatus.SUCCESS, ["first", "second"]))

    async def test_a_name_called_twice_in_one_attempt_is_refused(self):
        @self.app.task
        def handler():
            step("fetch", self.calls.append, 1)
            step("fetch", self.calls.append, 2)

        job = await handler.aenqueue()
        await self.app.adrain()

        failed = await self.app.aget(job.id)
        self.assertEqual((failed.status, self.calls), (JobStatus.FAILED, [1]))
        self.assertIn("step 'fetch' was already called in this attempt", failed.last_error)

    async def test_a_name_called_from_two_threads_at_once_runs_once(self):
        class SlowToAnswer(set):
            def __contains__(self, name):
                found = super().__contains__(name)
                time.sleep(0.05)
                return found

        outcomes = []

        def from_its_own_loop():
            try:
                asyncio.run(astep("fetch", self.calls.append, 1))
            except StepError as refused:
                outcomes.append(str(refused))

        @self.app.task
        def handler():
            steps.attempt_steps.get()._called = SlowToAnswer()
            context = contextvars.copy_context()
            threads = [
                threading.Thread(target=context.copy().run, args=(from_its_own_loop,))
                for _ in range(2)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

        job = await handler.aenqueue()
        await self.app.adrain()

        self.assertIs((await self.app.aget(job.id)).status, JobStatus.SUCCESS)
        self.assertEqual(self.calls, [1])
        self.assertEqual(len(outcomes), 1)
        self.assertIn("step 'fetch' was already called in this attempt", outcomes[0])

    async def test_a_name_that_is_not_one_to_two_hundred_printable_characters_is_refused(self):
        refused = []

        @self.app.task
        def handler():
            for name in ("", "x" * 201, "line\nbreak", 7, None):
                try:
                    step(name, self.calls.append, name)
                except StepError as error:
                    refused.append(str(error))

        _, steps = await self.ran(handler)

        self.assertEqual((len(refused), self.calls, steps), (5, [], {}))
        self.assertIn("a step name is 1 to 200 printable characters", refused[0])

    async def test_a_name_with_the_mark_that_joins_nested_names_is_refused(self):
        refused = []

        @self.app.task
        def handler():
            try:
                step("upload/report", self.calls.append, 1)
            except StepError as error:
                refused.append(str(error))

        _, steps = await self.ran(handler)

        self.assertEqual((self.calls, steps), ([], {}))
        self.assertIn("a step name cannot contain '/'", refused[0])

    async def test_a_context_kept_from_an_attempt_that_ended_runs_no_step(self):
        kept = []

        @self.app.task
        def handler():
            kept.append(contextvars.copy_context())

        job = await handler.aenqueue()
        await self.app.adrain()
        with self.assertRaises(JobLostError) as refused:
            await asyncio.to_thread(kept[0].run, step, "late", self.calls.append, 1)

        self.assertEqual((self.calls, await self.app.asteps(job.id)), ([], []))
        self.assertIn("the attempt this step was called for has ended", str(refused.exception))

    async def test_a_nested_name_counts_the_names_around_it(self):
        refused = []

        def outer():
            try:
                step("y" * 100, self.calls.append, "inner")
            except StepError as error:
                refused.append(str(error))

        @self.app.task
        def handler():
            step("x" * 100, outer)

        await self.ran(handler)

        self.assertEqual((len(refused), self.calls), (1, []))

    async def test_a_name_of_two_hundred_characters_is_kept(self):
        @self.app.task
        def handler():
            step("x" * 200, self.calls.append, 1)

        _, steps = await self.ran(handler)

        self.assertEqual((self.calls, list(steps)), ([1], ["x" * 200]))


class MisuseTests(StepTestCase):
    async def test_a_step_called_outside_a_job_is_refused(self):
        with self.assertRaisesRegex(StepError, "no running job is known"):
            step("fetch", self.calls.append, 1)
        with self.assertRaisesRegex(StepError, "no running job is known"):
            await astep("fetch", self.calls.append, 1)
        self.assertEqual(self.calls, [])

    @unittest.skipUnless(THREADS_INHERIT, "this Python starts a thread with an empty context")
    async def test_a_thread_the_task_starts_itself_reaches_the_job_where_python_hands_it_on(self):
        @self.app.task
        def handler():
            thread = threading.Thread(target=step, args=("fetch", self.calls.append, 1))
            thread.start()
            thread.join()

        _, steps = await self.ran(handler)

        self.assertEqual((self.calls, steps["fetch"].done), ([1], True))

    @unittest.skipIf(THREADS_INHERIT, "this Python hands a new thread the context of its starter")
    async def test_a_thread_the_task_starts_itself_does_not_reach_the_job(self):
        raised = []

        def alone():
            try:
                step("fetch", self.calls.append, 1)
            except StepError as error:
                raised.append(str(error))

        @self.app.task
        def handler():
            thread = threading.Thread(target=alone)
            thread.start()
            thread.join()

        await self.ran(handler)

        self.assertEqual((len(raised), self.calls), (1, []))

    async def test_a_thread_started_with_to_thread_reaches_the_job(self):
        def blocking(number):
            return [number, current_step.get().name]

        @self.app.task(store_result=True)
        async def handler():
            return await astep("fetch", asyncio.to_thread, blocking, 7)

        job = await handler.aenqueue()
        await self.app.adrain()

        self.assertEqual((await self.app.aget(job.id)).result(), [7, "fetch"])

    async def test_step_refuses_an_async_function_before_recording_anything(self):
        async def fetch():
            self.calls.append("fetch")

        @self.app.task
        def handler():
            step("fetch", fetch)

        status, steps = await self.ran(handler)

        self.assertEqual((status, steps, self.calls), (JobStatus.FAILED, {}, []))

    async def test_a_step_given_what_a_call_returned_is_refused_before_recording_anything(self):
        refused = []

        @self.app.task
        async def handler():
            for call in (step, astep):
                try:
                    made = call("send", {"sent": True})
                    await made
                except StepError as error:
                    refused.append(str(error))

        _, steps = await self.ran(handler)

        self.assertEqual((len(refused), steps), (2, {}))
        self.assertIn("step 'send' was given a value of type dict", refused[0])

    async def test_step_inside_an_async_task_names_astep(self):
        @self.app.task
        async def handler():
            step("fetch", self.calls.append, 1)

        job = await handler.aenqueue()
        await self.app.adrain()

        self.assertIn("astep", (await self.app.aget(job.id)).last_error)
        self.assertEqual(self.calls, [])

    async def test_a_store_that_keeps_no_steps_refuses_them(self):
        @self.app.task
        def handler():
            step("fetch", self.calls.append, 1)

        job = await handler.aenqueue()
        await self.app._ensure_connected()
        backend = self.app.backend
        backend.capabilities = replace(backend.capabilities, steps=False)
        await self.app.adrain()

        failed = await self.app.aget(job.id)
        self.assertEqual(self.calls, [])
        self.assertIn(UnsupportedCapabilityError.__name__, failed.last_error)

    async def test_a_step_inside_a_transaction_the_thread_holds_is_refused_at_once(self):
        @self.app.task
        def handler():
            with self.app.backend._inner.transaction():
                step("fetch", self.calls.append, 1)

        job = await handler.aenqueue()
        await self.app.adrain()

        failed = await self.app.aget(job.id)
        self.assertEqual((failed.status, self.calls), (JobStatus.FAILED, []))
        self.assertIn("RuntimeError", failed.last_error)

    async def test_a_store_that_keeps_no_steps_is_not_asked_to_list_them(self):
        await self.app._ensure_connected()
        backend = self.app.backend
        backend.capabilities = replace(backend.capabilities, steps=False)

        with mock.patch.object(backend, "steps", side_effect=AttributeError("steps")):
            listed = await self.app.asteps("any")

        self.assertEqual(listed, [])


class UnrecordableValueTests(StepTestCase):
    async def test_a_value_the_codec_cannot_encode_fails_the_job_without_a_retry(self):
        @self.app.task(**RETRYING)
        def handler():
            self.calls.append("ran")
            step("fetch", object)

        status, steps = await self.ran(handler)

        self.assertEqual((status, self.calls), (JobStatus.FAILED, ["ran"]))
        self.assertEqual((steps["fetch"].done, steps["fetch"].starts), (False, 1))

    async def test_a_value_the_codec_cannot_encode_is_reported_with_the_name_of_its_step(self):
        @self.app.task
        def handler():
            step("fetch", object)

        job = await handler.aenqueue()
        await self.app.adrain()

        failed = await self.app.aget(job.id)
        self.assertIn("the value of step 'fetch' cannot be recorded", failed.last_error)

    async def test_a_value_over_the_result_cap_fails_the_job_without_a_retry(self):
        await self.app.aclose()
        self.app = TinyJobs(self.app.url, max_result_bytes=8)

        @self.app.task(**RETRYING)
        def handler():
            self.calls.append("ran")
            step("fetch", lambda: "x" * 50)

        job = await handler.aenqueue()
        await self.app.adrain()

        failed = await self.app.aget(job.id)
        self.assertEqual((failed.status, self.calls), (JobStatus.FAILED, ["ran"]))
        self.assertIn(ResultTooLarge.__name__, failed.last_error)
        self.assertIn("the value of step 'fetch' is 52 bytes", failed.last_error)

    async def test_a_store_that_is_busy_for_a_moment_still_records_the_step(self):
        await self.app._ensure_connected()
        inner = self.app.backend._inner
        save, failures = inner.save_step, [DatabaseBusyError("database is locked")] * 2

        async def flaky(*args):
            if failures:
                raise failures.pop()
            return await save(*args)

        @self.app.task(**RETRYING)
        def handler():
            step("email", self.calls.append, "sent")

        with (
            mock.patch.object(inner, "save_step", flaky),
            mock.patch.object(stepping, "WRITE_RETRY_SECONDS", (0.0,) * 5),
            self.assertLogs("tinyjobs.worker", "WARNING"),
        ):
            status, steps = await self.ran(handler)

        self.assertEqual((status, self.calls), (JobStatus.SUCCESS, ["sent"]))
        self.assertEqual((steps["email"].done, failures), (True, []))

    async def test_a_value_exactly_at_the_result_cap_is_recorded(self):
        await self.app.aclose()
        self.app = TinyJobs(self.app.url, max_result_bytes=12)

        @self.app.task(store_result=True)
        def handler():
            return step("fetch", lambda: "x" * 10)

        status, steps = await self.ran(handler)

        self.assertIs(status, JobStatus.SUCCESS)
        self.assertEqual((steps["fetch"].done, steps["fetch"].value), (True, b'"xxxxxxxxxx"'))

    async def test_a_store_that_times_out_for_a_moment_still_records_the_step(self):
        await self.app._ensure_connected()
        inner = self.app.backend._inner
        save, failures = inner.save_step, [TimeoutError("no answer in time")] * 2

        async def slow(*args):
            if failures:
                raise failures.pop()
            return await save(*args)

        @self.app.task(**RETRYING)
        def handler():
            step("email", self.calls.append, "sent")

        with (
            mock.patch.object(inner, "save_step", slow),
            mock.patch.object(stepping, "WRITE_RETRY_SECONDS", (0.0,) * 5),
            self.assertLogs("tinyjobs.worker", "WARNING"),
        ):
            status, steps = await self.ran(handler)

        self.assertEqual((status, self.calls), (JobStatus.SUCCESS, ["sent"]))
        self.assertEqual((steps["email"].done, failures), (True, []))


class LostJobTests(StepTestCase):
    async def held(self, handler):
        job = await handler.aenqueue()
        worker = self.make_worker()
        runner = asyncio.create_task(worker.start())
        await asyncio.wait_for(self.reached.wait(), 10)
        return job, worker, runner

    async def ended(self, worker, runner) -> None:
        self.resume.set()
        await asyncio.wait_for(self.finished.wait(), 10)
        worker.stop()
        await asyncio.wait_for(runner, 10)

    def setUp(self) -> None:
        super().setUp()
        self.reached, self.resume, self.finished = (asyncio.Event() for _ in range(3))

    async def pause(self) -> None:
        self.reached.set()
        await self.resume.wait()

    async def test_a_cancelled_job_stops_at_its_next_step(self):
        @self.app.task
        async def handler():
            try:
                await astep("fetch", self.pause)
                await astep("email", self.calls.append, "sent")
            except JobLostError as lost:
                self.calls.append(str(lost))
            finally:
                self.finished.set()

        job, worker, runner = await self.held(handler)
        await self.app.acancel(job.id)
        await self.ended(worker, runner)

        self.assertEqual(len(self.calls), 1)
        self.assertIn("is no longer held by this attempt", self.calls[0])
        self.assertIn("step 'fetch' ran and its result was not recorded", self.calls[0])
        self.assertIs((await self.app.aget(job.id)).status, JobStatus.CANCELLED)

    async def test_a_recorded_step_still_gives_its_value_to_an_attempt_that_lost_the_job(self):
        @self.app.task(max_attempts=2, retry_base=0, retry_jitter=False)
        async def handler():
            if current_job.get().attempts == 1:
                await astep("fetch", lambda: "profile")
                raise ConnectionError("down")
            try:
                await self.pause()
                self.calls.append(await astep("fetch", self.calls.append, "fetched again"))
                await astep("email", self.calls.append, "sent")
            except JobLostError:
                self.calls.append("lost at email")
            finally:
                self.finished.set()

        job, worker, runner = await self.held(handler)
        await self.app.acancel(job.id)
        await self.ended(worker, runner)

        self.assertEqual(self.calls, ["profile", "lost at email"])

    async def test_once_the_job_is_lost_every_later_step_is_refused_without_asking_again(self):
        @self.app.task
        async def handler():
            for name in ("fetch", "email", "save"):
                try:
                    await astep(name, self.pause)
                except JobLostError:
                    self.calls.append(f"lost {name}")
            self.finished.set()

        job, worker, runner = await self.held(handler)
        await self.app.acancel(job.id)
        with mock.patch.object(self.app.backend, "start_step") as start:
            await self.ended(worker, runner)

        self.assertEqual(self.calls, ["lost fetch", "lost email", "lost save"])
        start.assert_not_called()
        self.assertEqual([found.name for found in await self.app.asteps(job.id)], ["fetch"])

    async def test_an_attempt_that_lost_the_job_and_refreshes_it_is_still_refused(self):
        taken_again, release = asyncio.Event(), asyncio.Event()
        runs = []

        @self.app.task
        async def handler():
            runs.append(len(runs))
            if len(runs) > 1:
                taken_again.set()
                await release.wait()
                return
            try:
                await self.pause()
                await current_job.get().arefresh()
                await astep("email", self.calls.append, "sent by the attempt that lost the job")
            except JobLostError:
                self.calls.append("refused")
            finally:
                self.finished.set()

        job, worker, runner = await self.held(handler)
        await self.app.acancel(job.id)
        await self.app.aretry(job.id)
        await asyncio.wait_for(taken_again.wait(), 10)
        self.resume.set()
        await asyncio.wait_for(self.finished.wait(), 10)
        release.set()
        await self.ended(worker, runner)

        self.assertEqual(self.calls, ["refused"])

    async def test_a_step_progress_is_refused_once_the_job_is_lost(self):
        async def push():
            await self.pause()
            await current_step.get().asave(500)

        @self.app.task
        async def handler():
            try:
                await astep("import", push)
            except JobLostError as lost:
                self.calls.append(str(lost))
            finally:
                self.finished.set()

        job, worker, runner = await self.held(handler)
        await self.app.acancel(job.id)
        await self.ended(worker, runner)

        [step_kept] = await self.app.asteps(job.id)
        self.assertIn("step 'import' did not save its progress", self.calls[0])
        self.assertIsNone(step_kept.value)

    async def test_once_a_save_is_refused_every_later_step_is_refused_without_asking_again(self):
        async def push():
            await self.pause()
            await current_step.get().asave(500)

        @self.app.task
        async def handler():
            try:
                await astep("import", push)
            except JobLostError:
                self.calls.append("lost import")
            try:
                await astep("email", self.calls.append, "sent")
            except JobLostError:
                self.calls.append("lost email")
            finally:
                self.finished.set()

        job, worker, runner = await self.held(handler)
        await self.app.acancel(job.id)
        with mock.patch.object(self.app.backend, "start_step") as start:
            await self.ended(worker, runner)

        self.assertEqual(self.calls, ["lost import", "lost email"])
        start.assert_not_called()

    async def test_a_context_kept_from_an_attempt_that_lost_the_job_is_refused_for_the_loss(self):
        kept = []

        @self.app.task
        async def handler():
            kept.append(contextvars.copy_context())
            try:
                await astep("fetch", self.pause)
            except JobLostError:
                pass
            finally:
                self.finished.set()

        job, worker, runner = await self.held(handler)
        await self.app.acancel(job.id)
        await self.ended(worker, runner)
        with self.assertRaises(JobLostError) as refused:
            await asyncio.to_thread(kept[0].run, step, "late", self.calls.append, 1)

        self.assertEqual(self.calls, [])
        self.assertIn("step 'fetch' ran and its result was not recorded", str(refused.exception))


class HandedBackStepTests(StepTestCase):
    async def test_a_step_cut_by_a_shutdown_is_interrupted_for_the_run_that_follows(self):
        reached, seen = asyncio.Event(), []

        async def send():
            here = current_step.get()
            seen.append((here.interrupted, here.starts))
            reached.set()
            if len(seen) == 1:
                await asyncio.sleep(60)

        @self.app.task
        async def handler():
            await astep("email", send)

        job = await handler.aenqueue()
        worker = self.make_worker(shutdown_timeout=0.1)
        runner = asyncio.create_task(worker.start())
        await asyncio.wait_for(reached.wait(), 10)
        worker.stop()
        await asyncio.wait_for(runner, 10)
        await self.settle(self.make_worker(), [job])

        again = await self.app.aget(job.id)
        self.assertEqual(seen, [(False, 1), (True, 2)])
        self.assertIs(again.status, JobStatus.SUCCESS)


class EagerStepTests(unittest.TestCase):
    def setUp(self) -> None:
        self.app = TinyJobs("memory://", eager=True)
        self.addCleanup(self.app.close)

    def test_an_eager_job_records_its_steps(self):
        @self.app.task(store_result=True)
        def handler():
            return step("fetch", lambda: 7)

        job = handler.enqueue()

        self.assertEqual((job.status, job.result()), (JobStatus.SUCCESS, 7))
        self.assertEqual([(found.name, found.done) for found in self.app.steps(job.id)], [("fetch", True)])

    def test_an_eager_async_task_records_its_steps(self):
        @self.app.task(store_result=True)
        async def handler():
            return await astep("fetch", lambda: 7)

        job = handler.enqueue()

        self.assertEqual((job.status, job.result()), (JobStatus.SUCCESS, 7))
        self.assertEqual([found.name for found in self.app.steps(job.id)], ["fetch"])

    def test_a_job_started_inside_a_step_has_steps_and_a_current_step_of_its_own(self):
        seen = []

        @self.app.task
        async def child():
            seen.append(current_step.get(None))
            await astep("fetch", lambda: seen.append(current_step.get().name))

        @self.app.task
        async def parent():
            async def notify():
                return (await child.aenqueue()).id

            return await astep("notify", notify)

        parent.enqueue()

        [sent] = [job for job in self.app.jobs().items if job.task == child.name]
        self.assertEqual(seen, [None, "fetch"])
        self.assertEqual([found.name for found in self.app.steps(sent.id)], ["fetch"])

    def test_a_job_without_steps_lists_none(self):
        @self.app.task
        def handler():
            return None

        self.assertEqual(self.app.steps(handler.enqueue().id), [])


ISOLATED_SCRIPT = """
import os
import threading

from tinyjobs import TinyJobs, current_job, current_step, step

app = TinyJobs("sqlite:///{database}")


def fetch():
    with open("{ledger}", "a") as ledger:
        ledger.write("fetch\\n")
    return os.getpid()


def send():
    here = current_step.get()
    with open("{ledger}", "a") as ledger:
        ledger.write(f"email interrupted={{here.interrupted}} saved={{here.saved}}\\n")
    here.save("half")
    if current_job.get().attempts == 1:
        os._exit(7)


@app.task(isolated=True, store_result=True, max_attempts=2, retry_base=0, retry_jitter=False)
def onboard() -> bool:
    first = step("fetch", fetch)
    step("email", send)
    return first != os.getpid()


if __name__ == "__main__":
    job = onboard.enqueue()
    worker = app.worker(concurrency=1, handle_signals=False, scheduler=False)
    threading.Thread(target=lambda: (job.wait(timeout=30), worker.stop()), daemon=True).start()
    worker.run()
    job.refresh()
    print(job.status.value, job.attempts, job.result())
    print(*(f"{{found.name}}:{{found.done}}:{{found.starts}}" for found in app.steps(job.id)))
    app.close()
"""

IN_MEMORY_SCRIPT = """
import threading

from tinyjobs import TinyJobs, step

app = TinyJobs("memory://")


@app.task(isolated=True)
def onboard() -> None:
    step("fetch", lambda: 1)


if __name__ == "__main__":
    job = onboard.enqueue()
    app.drain()
    print(job.refresh().status.value, job.last_error)
    app.close()
"""


class IsolatedStepTests(unittest.TestCase):
    def test_a_job_process_that_dies_leaves_its_finished_step_to_the_next_one(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = Path(directory) / "ledger"
            completed = run_script(
                ISOLATED_SCRIPT.format(database=Path(directory) / "jobs.db", ledger=ledger)
            )
            written = ledger.read_text().splitlines()

        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertEqual(
            completed.stdout.splitlines(), ["success 2 True", "fetch:True:1 email:True:2"]
        )
        self.assertEqual(
            written,
            [
                "fetch",
                "email interrupted=False saved=None",
                "email interrupted=True saved=half",
            ],
        )

    def test_a_job_process_cannot_record_steps_in_a_store_kept_in_memory(self):
        completed = run_script(IN_MEMORY_SCRIPT)

        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertIn("failed StepError: an in-memory store lives in the process", completed.stdout)


class StoredStepTests(StepTestCase):
    async def test_a_job_without_steps_never_reads_or_writes_them(self):
        @self.app.task
        def handler():
            return None

        await self.app._ensure_connected()
        inner = self.app.backend._inner
        with (
            mock.patch.object(inner, "steps") as read,
            mock.patch.object(inner, "start_step") as start,
            mock.patch.object(inner, "save_step") as save,
        ):
            job = await handler.aenqueue()
            await self.app.adrain()

        self.assertIs((await self.app.aget(job.id)).status, JobStatus.SUCCESS)
        self.assertEqual((read.call_count, start.call_count, save.call_count), (0, 0, 0))

    async def test_a_step_under_a_write_lock_its_own_task_holds_fails_as_a_busy_database(self):
        await self.app.aclose()
        self.app = TinyJobs(self.app.url, busy_timeout=0.05)
        refused = []

        @self.app.task
        def handler():
            mine = sqlite3.connect(self.app.backend.database, isolation_level=None)
            mine.execute("BEGIN IMMEDIATE")
            try:
                step("order", self.calls.append, 1)
            except sqlite3.OperationalError as busy:
                refused.append(type(busy))
            finally:
                mine.execute("ROLLBACK")
                mine.close()

        with mock.patch.object(stepping, "WRITE_RETRY_SECONDS", (0.0,) * 5):
            status, steps = await self.ran(handler)

        self.assertEqual((refused, self.calls, steps), ([DatabaseBusyError], [], {}))
        self.assertIs(status, JobStatus.SUCCESS)

    async def test_the_steps_of_a_job_are_read_once_per_attempt(self):
        @self.app.task
        def handler():
            for number in range(5):
                step(f"item:{number}", lambda: None)

        await self.app._ensure_connected()
        inner = self.app.backend._inner
        with mock.patch.object(inner, "steps", wraps=inner.steps) as read:
            job = await handler.aenqueue()
            await self.app.adrain()

        self.assertEqual(read.call_count, 1)
        self.assertEqual(len(await self.app.asteps(job.id)), 5)

    async def test_steps_started_together_share_one_read(self):
        @self.app.task
        async def handler():
            async with asyncio.TaskGroup() as group:
                for number in range(20):
                    group.create_task(astep(f"item:{number}", lambda: None))

        await self.app._ensure_connected()
        inner = self.app.backend._inner
        with mock.patch.object(inner, "steps", wraps=inner.steps) as read:
            job = await handler.aenqueue()
            await self.app.adrain()

        self.assertEqual(read.call_count, 1)
        self.assertEqual(len(await self.app.asteps(job.id)), 20)

    async def test_a_read_that_failed_is_made_again_by_the_next_step(self):
        @self.app.task(store_result=True)
        async def handler():
            try:
                await astep("first", lambda: 1)
            except ConnectionError:
                pass
            return await astep("second", lambda: 2)

        await self.app._ensure_connected()
        inner = self.app.backend._inner
        failing = mock.AsyncMock(side_effect=[ConnectionError("gone"), []])
        with mock.patch.object(inner, "steps", failing):
            job = await handler.aenqueue()
            await self.app.adrain()

        self.assertEqual((await self.app.aget(job.id)).result(), 2)
        self.assertEqual(failing.call_count, 2)

    async def test_steps_go_when_their_job_is_pruned(self):
        @self.app.task
        def handler():
            step("fetch", lambda: 1)

        job = await handler.aenqueue()
        await self.app.adrain()
        database = self.app.url.removeprefix("sqlite:///")
        with sqlite3.connect(database) as connection:
            connection.execute("UPDATE tinyjobs_jobs SET finished_at = 1")

        await self.app.apurge()

        with sqlite3.connect(database) as connection:
            left = connection.execute("SELECT count(*) FROM tinyjobs_steps").fetchone()[0]
        self.assertEqual((left, await self.app.aget(job.id)), (0, None))

    async def test_a_step_whose_read_failed_can_be_called_again_by_its_name(self):
        @self.app.task(store_result=True)
        async def handler():
            try:
                await astep("fetch", lambda: 1)
            except ConnectionError:
                pass
            return await astep("fetch", lambda: 2)

        await self.app._ensure_connected()
        inner = self.app.backend._inner
        failing = mock.AsyncMock(side_effect=[ConnectionError("gone"), []])
        with mock.patch.object(inner, "steps", failing):
            job = await handler.aenqueue()
            await self.app.adrain()

        self.assertEqual((await self.app.aget(job.id)).result(), 2)


TYPED_FUNCTIONS = """
import asyncio
from functools import partial
from typing import assert_type

from tinyjobs import astep, step


def fetch_profile(user_id: int, *, fresh: bool = False) -> dict[str, str]:
    return {}


async def fetch_remote(user_id: int) -> dict[str, str]:
    return {}


def render_pdf(document_id: int) -> bytes:
    return b""
"""

WELL_TYPED_CALLS = (
    TYPED_FUNCTIONS
    + """

def onboard(user_id: int) -> None:
    assert_type(step("fetch", fetch_profile, user_id), dict[str, str])
    assert_type(step("fresh", fetch_profile, user_id, fresh=True), dict[str, str])
    assert_type(step("lambda", lambda: fetch_profile(user_id)), dict[str, str])
    assert_type(step("partial", partial(fetch_profile, user_id)), dict[str, str])


async def aonboard(user_id: int) -> None:
    assert_type(await astep("remote", fetch_remote, user_id), dict[str, str])
    assert_type(await astep("local", fetch_profile, user_id), dict[str, str])
    assert_type(await astep("lambda", lambda: fetch_remote(user_id)), dict[str, str])
    assert_type(await astep("partial", partial(fetch_remote, user_id)), dict[str, str])
    assert_type(await astep("thread", lambda: asyncio.to_thread(render_pdf, user_id)), bytes)
"""
)

BADLY_TYPED_CALLS = (
    TYPED_FUNCTIONS
    + """

def onboard() -> None:
    step("text for a number", fetch_profile, "seven")
    step("nothing for a number", fetch_profile)
    step("unknown keyword", fetch_profile, 7, stale=True)
    step("text inside a lambda", lambda: fetch_profile("seven"))


async def aonboard() -> None:
    await astep("text for a number", fetch_remote, "seven")
    await astep("nothing for a number", fetch_remote)
    await astep("text inside a lambda", lambda: fetch_remote("seven"))
"""
)

MYPY = [
    sys.executable,
    "-m",
    "mypy",
    "--config-file=",
    "--follow-imports=silent",
    "--no-error-summary",
    "--hide-error-context",
    f"--cache-dir={os.devnull}",
]
MYPY_ERROR = re.compile(r":(\d+): error: .*\[([a-z-]+)\]$", re.MULTILINE)


def type_checked(source: str) -> subprocess.CompletedProcess:
    with tempfile.TemporaryDirectory() as directory:
        script = Path(directory) / "typed_steps.py"
        script.write_text(source)
        return subprocess.run(
            [*MYPY, str(script)],
            capture_output=True,
            text=True,
            timeout=120,
            cwd=REPO,
            env=REPO_ON_PATH,
        )


def refused_calls(source: str) -> dict[str, str]:
    lines = source.splitlines()
    report = type_checked(source).stdout
    return {lines[int(number) - 1].strip(): code for number, code in MYPY_ERROR.findall(report)}


@unittest.skipUnless(importlib.util.find_spec("mypy"), "needs mypy to check the types")
class TypedStepTests(unittest.TestCase):
    def test_a_step_has_the_type_its_function_returns(self):
        checked = type_checked(WELL_TYPED_CALLS)

        self.assertEqual((checked.returncode, checked.stdout), (0, ""), checked.stderr)

    def test_a_step_given_arguments_its_function_does_not_take_is_refused(self):
        refused = refused_calls(BADLY_TYPED_CALLS)

        self.assertEqual(
            refused,
            {
                'step("text for a number", fetch_profile, "seven")': "arg-type",
                'step("nothing for a number", fetch_profile)': "call-arg",
                'step("unknown keyword", fetch_profile, 7, stale=True)': "call-arg",
                'step("text inside a lambda", lambda: fetch_profile("seven"))': "arg-type",
                'await astep("text for a number", fetch_remote, "seven")': "call-overload",
                'await astep("nothing for a number", fetch_remote)': "call-overload",
                'await astep("text inside a lambda", lambda: fetch_remote("seven"))': "arg-type",
            },
        )
