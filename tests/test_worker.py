from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import os
import signal as signal_module
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from tinyjobs import Abandon, Retry, TinyJobs, current_job
from tinyjobs.exceptions import ConfigurationError, UnknownTaskError
from tinyjobs.status import ExecutionStatus, JobStatus
from tests.support import PROCESS_EXIT_SECONDS, seconds_to_exit

SETTLE_TIMEOUT = 15.0


class WorkerTestCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.app = TinyJobs(f"sqlite:///{Path(self.directory.name) / 'jobs.db'}")
        self.calls: list[str] = []

    def tearDown(self) -> None:
        self.app.close()
        self.directory.cleanup()

    def make_worker(self, **options):
        options.setdefault("concurrency", 4)
        options.setdefault("lease_seconds", 60.0)
        options.setdefault("reap_interval", 60.0)
        options.setdefault("shutdown_timeout", 5.0)
        return self.app.worker(**options)

    async def settle(self, worker, jobs, timeout: float = SETTLE_TIMEOUT) -> None:
        runner = asyncio.create_task(worker.start())
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            await asyncio.sleep(0.02)
            statuses = [(await self.app.aget(job.id)).status for job in jobs]
            if all(status.is_terminal for status in statuses):
                break
        worker.stop()
        await asyncio.wait_for(runner, timeout=10)

    async def run_briefly(self, worker, seconds: float = 0.5) -> None:
        runner = asyncio.create_task(worker.start())
        await asyncio.sleep(seconds)
        worker.stop()
        await asyncio.wait_for(runner, timeout=10)

    async def status_of(self, job) -> JobStatus:
        return (await self.app.aget(job.id)).status


class LoopsOptionTests(WorkerTestCase):
    def test_loops_must_fit_within_concurrency(self):
        for loops, concurrency in ((0, 4), (5, 4), (-1, 1)):
            with self.subTest(loops=loops, concurrency=concurrency):
                with self.assertRaisesRegex(ConfigurationError, "loops must be at least 1"):
                    self.make_worker(loops=loops, concurrency=concurrency)

    def test_a_single_loop_keeps_the_concurrency_checks_it_had(self):
        worker = self.make_worker(concurrency=1, async_concurrency=0)
        self.assertEqual((worker._concurrency, worker._async_concurrency), (1, 0))

    def test_loops_split_concurrency_between_them(self):
        worker = self.make_worker(loops=3, concurrency=8, async_concurrency=4)
        self.assertEqual(worker._concurrency, 3)
        self.assertEqual(worker._async_concurrency, 2)
        self.assertEqual(
            [(options["concurrency"], options["async_concurrency"]) for options in worker._lane_options],
            [(3, 1), (2, 1)],
        )
        self.assertTrue(all(not options["scheduler"] for options in worker._lane_options))

    async def test_loops_above_one_refuse_a_backend_without_its_own_connections(self):
        worker = self.make_worker(loops=2)
        with self.assertRaisesRegex(ConfigurationError, "loops above 1"):
            await worker.start()
        self.assertTrue(worker.finished)


class GilWarningTests(WorkerTestCase):
    async def run_until_serving(self, worker) -> None:
        runner = asyncio.create_task(worker.start())
        deadline = time.monotonic() + SETTLE_TIMEOUT
        while not worker._serving and not runner.done() and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        worker.stop()
        await asyncio.wait_for(runner, timeout=10)

    async def test_a_free_threaded_build_with_the_gil_back_on_is_reported(self):
        for disabled, enabled, warned in ((1, True, True), (1, False, False), (0, True, False)):
            with self.subTest(disabled=disabled, enabled=enabled):
                worker = self.make_worker()
                with mock.patch("sysconfig.get_config_var", return_value=disabled), mock.patch(
                    "sys._is_gil_enabled", return_value=enabled, create=True
                ), self.assertLogs("tinyjobs.worker", "INFO") as logs:
                    await self.run_until_serving(worker)
                self.assertEqual(any("GIL enabled" in line for line in logs.output), warned)


class ExecutionTests(WorkerTestCase):
    async def test_async_task_runs_and_succeeds(self):
        @self.app.task
        async def handler(value):
            self.calls.append(f"async:{value}")
            return value * 2

        job = await handler.aenqueue(21)
        await self.settle(self.make_worker(), [job])
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)
        self.assertEqual(self.calls, ["async:21"])

    async def test_sync_task_runs_in_a_thread(self):
        @self.app.task
        def handler(value):
            self.calls.append(f"sync:{value}")
            return value

        job = await handler.aenqueue("x")
        await self.settle(self.make_worker(), [job])
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)
        self.assertEqual(self.calls, ["sync:x"])

    async def test_async_and_sync_tasks_share_one_worker(self):
        @self.app.task
        async def first():
            self.calls.append("first")

        @self.app.task
        def second():
            self.calls.append("second")

        jobs = [await first.aenqueue(), await second.aenqueue()]
        await self.settle(self.make_worker(), jobs)
        self.assertEqual(sorted(self.calls), ["first", "second"])

    async def test_arguments_survive_the_round_trip(self):
        from datetime import datetime
        from decimal import Decimal

        received = {}

        @self.app.task
        def handler(when, amount, tags):
            received.update(when=when, amount=amount, tags=tags)

        job = await handler.aenqueue(
            datetime(2026, 8, 31, 12, 0), Decimal("19.99"), {"a", "b"}
        )
        await self.settle(self.make_worker(), [job])
        self.assertEqual(received["when"], datetime(2026, 8, 31, 12, 0))
        self.assertEqual(received["amount"], Decimal("19.99"))
        self.assertEqual(received["tags"], {"a", "b"})


class ForcedStopTests(WorkerTestCase):
    async def test_a_forced_stop_waits_for_the_releases_it_started(self):
        started = asyncio.Event()

        @self.app.task
        async def long_job():
            started.set()
            await asyncio.sleep(10)

        job = await long_job.aenqueue()
        worker = self.make_worker()
        runner = asyncio.create_task(worker.start())
        await asyncio.wait_for(started.wait(), 5)
        inner = self.app.backend._inner
        release = inner.release

        async def slow_release(job, delay=0.0):
            await asyncio.sleep(0.05)
            return await release(job, delay)

        with mock.patch.object(inner, "release", slow_release):
            worker.stop()
            worker._request_force()
            await asyncio.wait_for(runner, timeout=10)
        self.assertEqual(await self.status_of(job), JobStatus.QUEUED)


class CurrentJobTests(WorkerTestCase):
    async def test_a_sync_task_sees_the_job_it_runs_as(self):
        @self.app.task
        def handler():
            self.calls.append(current_job.get().id)

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        self.assertEqual(self.calls, [job.id])

    async def test_an_async_task_sees_the_job_it_runs_as(self):
        @self.app.task
        async def handler():
            self.calls.append(current_job.get().id)

        jobs = [await handler.aenqueue() for _ in range(3)]
        await self.settle(self.make_worker(), jobs)
        self.assertEqual(sorted(self.calls), sorted(job.id for job in jobs))

    async def test_the_job_is_unset_once_a_drain_returns(self):
        @self.app.task
        def handler():
            return None

        await handler.aenqueue()
        await self.app.adrain()
        self.assertIsNone(current_job.get(None))

    async def test_what_a_task_does_to_the_job_it_sees_does_not_reach_the_worker(self):
        @self.app.task
        def threaded():
            job = current_job.get()
            job.worker_id, job.claims, job.attempts = "another", job.claims + 1, 9

        @self.app.task
        async def on_the_loop():
            job = current_job.get()
            job.worker_id, job.claims, job.attempts = "another", job.claims + 1, 9

        jobs = [await threaded.aenqueue(), await on_the_loop.aenqueue()]
        await self.settle(self.make_worker(), jobs)
        for job in jobs:
            with self.subTest(task=job.task):
                fresh = await self.app.aget(job.id)
                self.assertEqual((fresh.status, fresh.attempts), (JobStatus.SUCCESS, 1))

    async def test_a_task_can_refresh_the_job_it_sees(self):
        @self.app.task
        async def handler():
            job = await current_job.get().arefresh()
            self.calls.append(str(job.status))

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        self.assertEqual(self.calls, [str(JobStatus.RUNNING)])

    async def test_outside_a_job_asking_for_it_raises_a_lookup_error(self):
        with self.assertRaises(LookupError):
            current_job.get()

    async def test_every_attempt_sees_the_same_id_and_its_own_number(self):
        seen: list[tuple[str, str, int]] = []

        @self.app.task(max_attempts=3, retry_base=0.01, retry_jitter=False)
        def threaded():
            job = current_job.get()
            seen.append(("threaded", job.id, job.attempts))
            if job.attempts < 3:
                raise ConnectionError("again")

        @self.app.task(max_attempts=3, retry_base=0.01, retry_jitter=False)
        async def on_the_loop():
            job = current_job.get()
            seen.append(("on_the_loop", job.id, job.attempts))
            if job.attempts < 3:
                raise ConnectionError("again")

        jobs = {"threaded": await threaded.aenqueue(), "on_the_loop": await on_the_loop.aenqueue()}
        await self.settle(self.make_worker(), list(jobs.values()))
        for name, job in jobs.items():
            with self.subTest(task=name):
                self.assertEqual(
                    [entry for entry in seen if entry[0] == name],
                    [(name, job.id, attempt) for attempt in (1, 2, 3)],
                )

    async def test_a_task_and_a_thread_the_job_starts_see_the_job(self):
        async def asked() -> str:
            return current_job.get().id

        @self.app.task
        async def handler():
            self.calls.append(await asyncio.create_task(asked()))
            self.calls.append(await asyncio.to_thread(lambda: current_job.get().id))

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        self.assertEqual(self.calls, [job.id, job.id])

    async def test_the_job_a_task_sees_is_the_claimed_one_with_its_key_and_queue(self):
        seen: list = []

        @self.app.task(queue="mail")
        def handler():
            seen.append(current_job.get())

        job = await handler.with_options(key="welcome:7").aenqueue()
        await self.settle(self.make_worker(queues=["mail"]), [job])
        [running] = seen
        self.assertEqual(
            (running.id, running.task, running.queue, running.dedup_key, running.status),
            (job.id, handler.name, "mail", "welcome:7", JobStatus.RUNNING),
        )


class FailureTests(WorkerTestCase):
    async def test_failing_task_without_retries_is_terminal(self):
        @self.app.task(max_attempts=1)
        def handler():
            raise ValueError("boom")

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        stored = await self.app.aget(job.id)
        self.assertIs(stored.status, JobStatus.FAILED)
        self.assertIn("boom", stored.last_error)
        self.assertEqual(stored.attempts, 1)

    async def test_a_task_that_raises_a_cancellation_nobody_asked_for_fails_as_any_error(self):
        async def cancelled_inside():
            child = asyncio.ensure_future(asyncio.sleep(60))
            child.cancel()
            await child

        def raised_by_hand():
            raise asyncio.CancelledError

        on_the_loop = self.app.task(max_attempts=3, retry_base=0, name="loop")(cancelled_inside)
        on_a_thread = self.app.task(max_attempts=3, retry_base=0, name="thread")(raised_by_hand)

        jobs = [await on_the_loop.aenqueue(), await on_a_thread.aenqueue()]
        with self.assertLogs("tinyjobs.worker", "WARNING"):
            await self.settle(self.make_worker(), jobs)

        stored = [await self.app.aget(job.id) for job in jobs]
        self.assertEqual([found.status for found in stored], [JobStatus.FAILED] * 2)
        self.assertEqual([found.attempts for found in stored], [3, 3])
        self.assertIn("RuntimeError: loop raised asyncio.CancelledError", stored[0].last_error)
        self.assertIn("RuntimeError: thread raised asyncio.CancelledError", stored[1].last_error)

    async def test_a_cancellation_raised_by_a_task_leaves_drain_able_to_run_the_next_job(self):
        @self.app.task
        async def cancelled():
            raise asyncio.CancelledError

        @self.app.task(store_result=True)
        def fine():
            return 1

        first = await cancelled.aenqueue()
        await self.app.adrain()
        second = await fine.aenqueue()
        await self.app.adrain()

        self.assertIs((await self.app.aget(first.id)).status, JobStatus.FAILED)
        self.assertEqual((await self.app.aget(second.id)).result(), 1)

    async def test_the_traceback_is_recorded_on_the_execution(self):
        @self.app.task(max_attempts=1)
        def handler():
            raise ValueError("boom")

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        execution = (await self.app.aexecutions(job.id))[0]
        self.assertIs(execution.status, ExecutionStatus.FAILED)
        self.assertEqual(execution.error_type, "ValueError")
        self.assertIn("ValueError: boom", execution.traceback)

    async def test_task_retries_until_it_succeeds(self):
        attempts = []

        @self.app.task(max_attempts=3, retry_base=0.01, retry_jitter=False)
        def handler():
            attempts.append(1)
            if len(attempts) < 3:
                raise ConnectionError("flaky")
            return "ok"

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)
        self.assertEqual((await self.app.aget(job.id)).attempts, 3)
        self.assertEqual(len(await self.app.aexecutions(job.id)), 3)

    async def test_retries_stop_when_the_budget_is_spent(self):
        @self.app.task(max_attempts=3, retry_base=0.01, retry_jitter=False)
        def handler():
            self.calls.append("try")
            raise ConnectionError("always")

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        self.assertIs(await self.status_of(job), JobStatus.FAILED)
        self.assertEqual(len(self.calls), 3)

    async def test_unlisted_exceptions_are_not_retried(self):
        @self.app.task(max_attempts=5, retry_on=(ConnectionError,), retry_base=0.01)
        def handler():
            self.calls.append("try")
            raise ValueError("permanent")

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        self.assertIs(await self.status_of(job), JobStatus.FAILED)
        self.assertEqual(len(self.calls), 1)

    async def test_abandon_skips_the_remaining_attempts(self):
        @self.app.task(max_attempts=5, retry_base=0.01)
        def handler():
            self.calls.append("try")
            raise Abandon("nothing to do")

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        self.assertIs(await self.status_of(job), JobStatus.FAILED)
        self.assertEqual(len(self.calls), 1)

    async def test_explicit_retry_controls_its_own_delay(self):
        @self.app.task(max_attempts=3, retry_base=100.0)
        def handler():
            self.calls.append("try")
            if len(self.calls) == 1:
                raise Retry(in_=0.01)
            return "ok"

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)
        self.assertEqual(len(self.calls), 2)


class AttemptBudgetTests(WorkerTestCase):
    async def test_the_budget_recorded_on_the_job_wins_over_the_declaration(self):
        @self.app.task(max_attempts=5, retry_base=0.01, retry_jitter=False)
        def handler():
            self.calls.append("try")
            raise ConnectionError("always")

        job = await handler.with_options(max_attempts=2).aenqueue()
        await self.settle(self.make_worker(), [job])
        self.assertIs(await self.status_of(job), JobStatus.FAILED)
        self.assertEqual(len(self.calls), 2)
        self.assertEqual((await self.app.aget(job.id)).attempts, 2)

    async def test_a_job_sent_by_name_retries_like_the_registered_task(self):
        @self.app.task(name="known.task", max_attempts=3, retry_base=0.01)
        def handler():
            self.calls.append("try")
            raise ConnectionError("always")

        job = await self.app.asend("known.task")
        await self.settle(self.make_worker(), [job])
        self.assertEqual(len(self.calls), 3)


class TimeoutTests(WorkerTestCase):
    async def test_async_task_is_cancelled_at_the_timeout(self):
        @self.app.task(timeout=0.05, max_attempts=1)
        async def handler():
            await asyncio.sleep(30)

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        self.assertIs(await self.status_of(job), JobStatus.FAILED)
        self.assertIs(
            (await self.app.aexecutions(job.id))[0].status, ExecutionStatus.TIMEOUT
        )

    async def test_sync_task_timeout_fails_the_job_without_killing_the_thread(self):
        finished = []

        @self.app.task(timeout=0.05, max_attempts=1)
        def handler():
            time.sleep(0.4)
            finished.append(True)

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        self.assertIs(await self.status_of(job), JobStatus.FAILED)
        self.assertIs(
            (await self.app.aexecutions(job.id))[0].status, ExecutionStatus.TIMEOUT
        )
        await asyncio.sleep(0.5)
        self.assertEqual(finished, [True])

    async def test_a_thread_failing_after_its_timeout_leaves_the_loop_quiet(self):
        import gc

        failures: list[dict] = []
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda loop, context: failures.append(context))
        self.addCleanup(loop.set_exception_handler, None)
        ended = asyncio.Event()

        @self.app.task(timeout=0.05, max_attempts=1)
        def handler():
            time.sleep(0.3)
            loop.call_soon_threadsafe(ended.set)
            raise ValueError("late")

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        await asyncio.wait_for(ended.wait(), SETTLE_TIMEOUT)
        await asyncio.sleep(0.05)
        gc.collect()
        await asyncio.sleep(0)
        self.assertIs(await self.status_of(job), JobStatus.FAILED)
        self.assertEqual([context["message"] for context in failures], [])


    async def test_a_thread_still_running_after_its_timeout_keeps_its_place_from_the_next_job(self):
        import threading

        held = threading.Event()
        self.addCleanup(held.set)

        @self.app.task(timeout=0.1, max_attempts=1)
        def runaway():
            held.wait(10)

        @self.app.task(timeout=0.3, max_attempts=1)
        def charge():
            return "charged"

        first = await runaway.aenqueue()
        await asyncio.sleep(0.01)
        job = await charge.aenqueue()
        worker = self.make_worker(concurrency=1, lease_seconds=2.0)
        runner = asyncio.create_task(worker.start())
        try:
            with self.assertLogs("tinyjobs.worker", "WARNING") as logs:
                while await self.status_of(first) is not JobStatus.FAILED:
                    await asyncio.sleep(0.02)
                await asyncio.sleep(1.0)
            self.assertIs(await self.status_of(job), JobStatus.QUEUED)
            self.assertTrue(any("thread still runs" in line for line in logs.output))
            held.set()
            deadline = time.monotonic() + SETTLE_TIMEOUT
            while await self.status_of(job) is not JobStatus.SUCCESS:
                self.assertLess(time.monotonic(), deadline)
                await asyncio.sleep(0.02)
        finally:
            held.set()
            worker.stop()
            await asyncio.wait_for(runner, 10)


class StrayAtExitTests(unittest.TestCase):
    def test_a_process_whose_worker_left_a_stuck_thread_exits(self):
        import subprocess
        import sys

        with tempfile.TemporaryDirectory() as folder:
            script = f"""
import asyncio, threading
from tinyjobs import TinyJobs, JobStatus
app = TinyJobs("sqlite:///{Path(folder) / 'jobs.db'}")

@app.task(timeout=0.2, max_attempts=1)
def stuck():
    threading.Event().wait()

async def main():
    job = await stuck.aenqueue()
    worker = app.worker(concurrency=1, handle_signals=False, shutdown_timeout=1.0)
    running = asyncio.create_task(worker.start())
    while (await app.aget(job.id)).status is not JobStatus.FAILED:
        await asyncio.sleep(0.02)
    worker.stop()
    await running
    await app.aclose()

asyncio.run(main())
"""
            process = subprocess.Popen(
                [sys.executable, "-c", script],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                env=dict(os.environ, PYTHONPATH=os.getcwd()),
            )
            try:
                output, _ = process.communicate(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                output, _ = process.communicate()
                self.fail(f"the process did not exit: {output[-800:]}")
        self.assertEqual(process.returncode, 0, output[-800:])
        self.assertIn("still running after their job ended (__main__.stuck)", output)


class UndecodableJobTests(WorkerTestCase):
    async def test_a_payload_the_worker_cannot_decode_fails_the_job(self):
        @self.app.task(max_attempts=1)
        def handler(value):
            self.calls.append(value)

        job = await handler.aenqueue(1)
        import sqlite3

        outside = sqlite3.connect(self.app.backend.database, isolation_level=None)
        outside.execute(
            "UPDATE tinyjobs_jobs SET payload = ? WHERE id = ?",
            (b'{"args":[{"$t":"gone","$v":1}],"kwargs":{}}', job.id),
        )
        outside.close()

        await self.settle(self.make_worker(), [job])
        stored = await self.app.aget(job.id)
        self.assertIs(stored.status, JobStatus.FAILED)
        self.assertIn("gone", stored.last_error)
        self.assertEqual(self.calls, [])

    async def test_a_result_that_cannot_be_encoded_fails_the_job(self):
        class Unserializable:
            pass

        @self.app.task(store_result=True, max_attempts=1)
        def handler():
            return Unserializable()

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        self.assertIs(await self.status_of(job), JobStatus.FAILED)

    async def test_a_result_the_pickle_codec_cannot_write_is_not_retried_either(self):
        import threading

        await self.app.aclose()
        self.app = TinyJobs(
            f"sqlite:///{Path(self.directory.name) / 'pickled.db'}", allow_pickle=True
        )

        @self.app.task(store_result=True, max_attempts=3, retry_base=0.01, codec="pickle")
        def handler():
            self.calls.append("ran")
            return threading.Lock()

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        stored = await self.app.aget(job.id)
        self.assertEqual((stored.status, stored.attempts), (JobStatus.FAILED, 1))
        self.assertEqual(self.calls, ["ran"])
        self.assertIn("UnencodableResult", stored.last_error)
        self.assertIn("lock", stored.last_error)

    async def test_a_result_that_cannot_be_encoded_is_not_retried(self):
        class Unserializable:
            pass

        @self.app.task(store_result=True, max_attempts=3, retry_base=0.01)
        def handler():
            self.calls.append("ran")
            return Unserializable()

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        stored = await self.app.aget(job.id)
        self.assertEqual((stored.status, stored.attempts), (JobStatus.FAILED, 1))
        self.assertEqual(self.calls, ["ran"])
        self.assertIn("UnencodableResult", stored.last_error)


class StructuredLogTests(WorkerTestCase):
    async def test_job_outcomes_carry_the_job_fields(self):
        @self.app.task(queue="mail", max_attempts=2, retry_base=0.01)
        def handler(value):
            if value == "fail":
                raise ValueError("boom")
            return value

        done = await handler.aenqueue("ok")
        failing = await handler.aenqueue("fail")
        worker = self.make_worker(queues=("mail",))
        with self.assertLogs("tinyjobs.worker", level="INFO") as logs:
            await self.settle(worker, [done, failing])
        succeeded = next(r for r in logs.records if r.msg.startswith("job %s succeeded"))
        self.assertEqual(
            (succeeded.job_id, succeeded.task, succeeded.queue, succeeded.attempt, succeeded.worker_id),
            (done.id, handler.name, "mail", 1, worker.id),
        )
        self.assertGreaterEqual(succeeded.duration_ms, 0)
        failed = [r for r in logs.records if r.msg.startswith("job %s failed")]
        self.assertEqual([(r.job_id, r.attempt, r.error, r.will_retry) for r in failed],
                         [(failing.id, 1, "ValueError", True), (failing.id, 2, "ValueError", False)])
        self.assertEqual([r.error_message for r in failed], ["boom", "boom"])
        self.assertEqual([hasattr(r, "traceback") for r in failed], [False, True])
        self.assertIn("raise ValueError", failed[1].traceback)
        self.assertEqual([r.exc_info is None for r in failed], [True, False])
        self.assertIn("ValueError: boom", next(o for o in logs.output if "attempt 2/2" in o))

    async def test_an_error_whose_str_fails_is_still_recorded_and_logged(self):
        class Weird(Exception):
            def __str__(self):
                raise RuntimeError("no words")

        @self.app.task(max_attempts=1)
        def handler():
            raise Weird()

        job = await handler.aenqueue()
        with self.assertLogs("tinyjobs.worker", level="WARNING") as logs:
            await self.settle(self.make_worker(), [job])
        self.assertIs(await self.status_of(job), JobStatus.FAILED)
        execution = (await self.app.aexecutions(job.id))[0]
        self.assertEqual(execution.error_type, "Weird")
        self.assertIn("<Weird: str() failed>", (await self.app.aget(job.id)).last_error)
        failed = next(r for r in logs.records if r.msg.startswith("job %s failed"))
        self.assertEqual(failed.error_message, "<Weird: str() failed>")
        self.assertIn("raise Weird()", failed.traceback)


class EndEventTests(WorkerTestCase):
    async def test_a_listener_that_raises_at_the_end_is_logged_and_the_job_unaffected(self):
        from tinyjobs.services.hooks import END

        @self.app.task
        def handler():
            return "done"

        def broken(job):
            raise RuntimeError("boom")

        self.app._hooks.add(END, broken)
        job = await handler.aenqueue()
        with self.assertLogs("tinyjobs.hooks", "ERROR") as logs:
            await self.settle(self.make_worker(), [job])
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)
        self.assertEqual(logs.records[0].job_id, job.id)
        self.assertIn("job-end listener", logs.output[0])


class ResultCapTests(WorkerTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.app.close()
        self.app = TinyJobs(self.app.url, max_result_bytes=16)

    async def test_a_result_over_the_cap_fails_the_job_without_a_retry(self):
        @self.app.task(store_result=True, max_attempts=3, retry_base=0.01)
        def handler():
            self.calls.append("ran")
            return "x" * 100

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        stored = await self.app.aget(job.id)
        self.assertEqual((stored.status, stored.attempts), (JobStatus.FAILED, 1))
        self.assertEqual(self.calls, ["ran"])
        self.assertIn("ResultTooLarge", stored.last_error)
        self.assertIn("102 bytes, over max_result_bytes=16", stored.last_error)
        self.assertIsNone(stored.result())

    async def test_a_result_within_the_cap_is_stored(self):
        @self.app.task(store_result=True)
        def handler():
            return "ok"

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        self.assertEqual((await self.app.aget(job.id)).result(), "ok")

    async def test_a_result_that_is_not_stored_is_never_measured(self):
        @self.app.task
        def handler():
            return "x" * 100

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)


class RoutingTests(WorkerTestCase):
    async def test_a_worker_only_consumes_the_queues_it_subscribes_to(self):
        @self.app.task(queue="slow")
        def handler():
            self.calls.append("ran")

        job = await handler.aenqueue()
        await self.run_briefly(self.make_worker(queues=["default"]))
        self.assertIs(await self.status_of(job), JobStatus.QUEUED)
        self.assertEqual(self.calls, [])

        await self.settle(self.make_worker(queues=["slow"]), [job])
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)

    async def test_higher_priority_jobs_run_first(self):
        order = []

        @self.app.task
        def handler(label):
            order.append(label)

        low = await handler.with_options(priority=0).aenqueue("low")
        high = await handler.with_options(priority=10).aenqueue("high")
        await self.settle(self.make_worker(concurrency=1), [low, high])
        self.assertEqual(order[0], "high")

    async def test_cancelled_jobs_are_never_executed(self):
        @self.app.task
        def handler():
            self.calls.append("ran")

        job = await handler.aenqueue()
        await self.app.acancel(job.id)
        await self.run_briefly(self.make_worker())
        self.assertEqual(self.calls, [])
        self.assertIs(await self.status_of(job), JobStatus.CANCELLED)

    async def test_an_unregistered_task_is_left_queued_not_failed(self):
        job = await self.app.asend("nobody.knows.this", args=[1])
        await self.run_briefly(self.make_worker(unknown_task_delay=30.0))
        stored = await self.app.aget(job.id)
        self.assertIs(stored.status, JobStatus.QUEUED)
        self.assertGreater(stored.run_at, self.app.clock.now())

    async def test_a_sub_second_hand_back_delay_is_logged_as_it_is(self):
        await self.app.asend("nobody.knows.this")
        worker = self.make_worker(unknown_task_delay=0.25, unknown_task_max_delay=0.25)
        with self.assertLogs("tinyjobs.worker", "ERROR") as logs:
            await self.run_briefly(worker, seconds=0.1)
        self.assertIn("retrying it in 0.25s", logs.output[0])

    async def test_a_drain_hands_back_a_task_it_does_not_know(self):
        job = await self.app.asend("nobody.knows.this")
        with self.assertRaises(UnknownTaskError):
            await self.app.adrain()
        stored = await self.app.aget(job.id)
        self.assertEqual(
            (stored.status, stored.attempts, stored.hand_backs), (JobStatus.QUEUED, 0, 1)
        )
        self.assertEqual(await self.app.aexecutions(job.id), [])

    async def test_a_cancelled_drain_puts_its_job_back(self):
        @self.app.task
        async def slow():
            await asyncio.sleep(1.0)

        job = await slow.aenqueue()
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.app.adrain(), 0.2)
        self.assertIs(await self.status_of(job), JobStatus.QUEUED)

    async def test_a_release_failing_after_a_second_cancel_leaves_the_loop_quiet(self):
        import gc

        failures: list[dict] = []
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda loop, context: failures.append(context))
        self.addCleanup(loop.set_exception_handler, None)
        releasing = asyncio.Event()
        failed = asyncio.Event()

        async def release(job):
            releasing.set()
            try:
                await asyncio.sleep(0.2)
                raise RuntimeError("late")
            finally:
                failed.set()

        @self.app.task
        async def slow():
            await asyncio.sleep(5.0)

        job = await slow.aenqueue()
        with mock.patch.object(self.app.backend, "release", release):
            running = asyncio.ensure_future(self.app.adrain())
            while await self.status_of(job) is not JobStatus.RUNNING:
                await asyncio.sleep(0.01)
            running.cancel()
            await asyncio.wait_for(releasing.wait(), SETTLE_TIMEOUT)
            running.cancel()
            await asyncio.wait({running})
            await asyncio.wait_for(failed.wait(), SETTLE_TIMEOUT)
            await asyncio.sleep(0.05)
        gc.collect()
        await asyncio.sleep(0)
        self.assertEqual([context["message"] for context in failures], [])

    async def test_a_stopped_drain_puts_back_a_job_that_outlasts_its_grace(self):
        from tinyjobs.worker import Drain

        @self.app.task
        async def slow():
            await asyncio.sleep(5.0)

        job = await slow.aenqueue()
        drain = Drain(self.app, shutdown_timeout=0.1)
        running = asyncio.create_task(drain.run())
        while await self.status_of(job) is not JobStatus.RUNNING:
            await asyncio.sleep(0.01)
        drain.stop()
        self.assertEqual(await asyncio.wait_for(running, 2.0), 0)
        self.assertTrue(drain.finished)
        self.assertIs(await self.status_of(job), JobStatus.QUEUED)

    async def test_closing_the_app_under_a_worker_logs_no_errors(self):
        worker = self.make_worker(reap_interval=0.05, poll_maximum=0.02)
        runner = asyncio.create_task(worker.start())
        await asyncio.sleep(0.2)
        with self.assertNoLogs("tinyjobs.worker", "ERROR"):
            await self.app.aclose()
            await asyncio.wait_for(runner, timeout=10)

    async def test_an_unregistered_task_is_handed_back_less_and_less_often(self):
        job = await self.app.asend("nobody.knows.this")
        worker = self.make_worker(
            unknown_task_delay=0.1, unknown_task_max_delay=0.4, poll_maximum=0.02
        )
        await self.run_briefly(worker, seconds=2.0)
        stored = await self.app.aget(job.id)
        self.assertLessEqual(stored.hand_backs, 8)
        self.assertEqual(stored.attempts, 0)

    async def test_attempts_that_ran_before_a_hand_back_do_not_lengthen_it(self):
        @self.app.task(max_attempts=10)
        def flaky():
            raise Retry(in_=0.3)

        job = await flaky.aenqueue()
        knowing = self.make_worker(poll_maximum=0.02)
        runner = asyncio.create_task(knowing.start())
        while (await self.app.aget(job.id)).attempts < 3:
            await asyncio.sleep(0.02)
        knowing.stop()
        await asyncio.wait_for(runner, timeout=10)

        unaware = TinyJobs(self.app.url)
        try:
            await asyncio.sleep(0.3)
            await self.run_briefly(unaware.worker(poll_maximum=0.02), seconds=0.5)
        finally:
            await unaware.aclose()
        stored = await self.app.aget(job.id)
        self.assertEqual((stored.attempts, stored.hand_backs), (3, 1))
        self.assertLessEqual(stored.run_at - self.app.clock.now(), 60.0)

    async def test_a_hand_back_does_not_use_up_an_attempt(self):
        job = await self.app.asend("tests.flaky_once", max_attempts=2)
        unaware = self.make_worker(
            unknown_task_delay=0.05, unknown_task_max_delay=0.05, poll_maximum=0.02
        )
        await self.run_briefly(unaware, seconds=0.5)
        self.assertGreaterEqual((await self.app.aget(job.id)).hand_backs, 2)

        failures = []

        @self.app.task(name="tests.flaky_once", max_attempts=2, retry_base=0.05)
        def flaky_once():
            if not failures:
                failures.append(1)
                raise RuntimeError("first attempt")

        await asyncio.sleep(0.1)
        await self.settle(self.make_worker(poll_maximum=0.02), [job])
        stored = await self.app.aget(job.id)
        self.assertIs(stored.status, JobStatus.SUCCESS)
        self.assertEqual(stored.attempts, 2)
        self.assertEqual(
            [execution.attempt for execution in await self.app.aexecutions(job.id)],
            [1, 2],
        )

    async def test_a_hand_back_delay_above_the_maximum_is_kept(self):
        job = await self.app.asend("nobody.knows.this")
        await self.run_briefly(self.make_worker(unknown_task_delay=7200.0))
        stored = await self.app.aget(job.id)
        self.assertGreater(stored.run_at - self.app.clock.now(), 7000.0)

    async def test_the_hand_back_delay_never_exceeds_its_maximum(self):
        job = await self.app.asend("nobody.knows.this")
        worker = self.make_worker(
            unknown_task_delay=0.05, unknown_task_max_delay=0.1, poll_maximum=0.02
        )
        await self.run_briefly(worker, seconds=1.0)
        stored = await self.app.aget(job.id)
        self.assertLessEqual(stored.run_at - self.app.clock.now(), 0.1)


class SignalHandlerTests(WorkerTestCase):
    async def test_a_stopped_worker_puts_back_the_handlers_it_replaced(self):
        import signal

        def mine(signum, frame) -> None:
            return None

        numbers = (signal.SIGINT, signal.SIGTERM)
        for number in numbers:
            self.addCleanup(signal.signal, number, signal.signal(number, mine))
        await self.run_briefly(self.make_worker(), 0.2)
        self.assertEqual([signal.getsignal(number) for number in numbers], [mine, mine])

    async def test_handing_the_handlers_back_never_passes_through_the_defaults(self):
        import signal
        from unittest import mock

        def mine(signum, frame) -> None:
            return None

        numbers = (signal.SIGINT, signal.SIGTERM)
        for number in numbers:
            self.addCleanup(signal.signal, number, signal.signal(number, mine))
        real = signal.signal
        installed: list[tuple[int, object]] = []

        def recorded(number, handler):
            installed.append((number, handler))
            return real(number, handler)

        with mock.patch("signal.signal", recorded):
            await self.run_briefly(self.make_worker(), 0.2)
        defaults = (signal.SIG_DFL, signal.default_int_handler)
        passed = [entry for entry in installed if entry[0] in numbers and entry[1] in defaults]
        self.assertEqual(passed, [])
        self.assertEqual([signal.getsignal(number) for number in numbers], [mine, mine])

    async def wait_until(self, condition, timeout: float = 5.0) -> None:
        deadline = time.monotonic() + timeout
        while not condition():
            self.assertLess(time.monotonic(), deadline)
            await asyncio.sleep(0.01)

    async def test_a_worker_stopping_first_hands_the_signals_to_the_one_still_running(self):
        import os
        import signal

        received: list[int] = []
        previous = signal.signal(signal.SIGTERM, lambda number, frame: received.append(number))
        self.addCleanup(signal.signal, signal.SIGTERM, previous)
        mine = signal.getsignal(signal.SIGTERM)
        first, second = self.make_worker(queues=["a"]), self.make_worker(queues=["b"])
        running = asyncio.create_task(first.start())
        await asyncio.sleep(0.1)
        stopping = asyncio.create_task(second.start())
        await asyncio.sleep(0.1)
        second.stop()
        await asyncio.wait_for(stopping, timeout=10)
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(running, timeout=10)
        self.assertEqual(received, [])
        self.assertIs(signal.getsignal(signal.SIGTERM), mine)

    async def test_a_stopped_worker_gives_the_loop_its_own_handler_back(self):
        import os
        import signal

        received: list[str] = []
        loop = asyncio.get_running_loop()
        loop.add_signal_handler(signal.SIGTERM, received.append, "mine")
        self.addCleanup(loop.remove_signal_handler, signal.SIGTERM)
        await self.run_briefly(self.make_worker(), 0.2)
        os.kill(os.getpid(), signal.SIGTERM)
        await self.wait_until(lambda: received)
        self.assertEqual(received, ["mine"])

    @unittest.skipUnless(os.name == "posix", "needs sigaction")
    async def test_a_stopped_worker_puts_back_a_handler_set_outside_python(self):
        import ctypes
        import signal

        from tinyjobs.worker import signals

        libc = ctypes.CDLL(None)
        libc.signal.restype = ctypes.c_void_p
        libc.signal.argtypes = [ctypes.c_int, ctypes.c_void_p]
        before = signals._raw_action(signal.SIGTERM)
        self.addCleanup(signals._set_raw_action, signal.SIGTERM, before)
        libc.signal(signal.SIGTERM, ctypes.c_void_p(1))
        ignored = signals._raw_action(signal.SIGTERM)
        await self.run_briefly(self.make_worker(), 0.2)
        self.assertEqual(
            signals._pointer(signals._raw_action(signal.SIGTERM)), signals._pointer(ignored)
        )

    @unittest.skipUnless(os.name == "posix", "needs sigaction")
    async def test_a_stopped_worker_keeps_sigint_ignored_outside_python(self):
        import ctypes
        import signal

        from tinyjobs.worker import signals

        libc = ctypes.CDLL(None)
        libc.signal.restype = ctypes.c_void_p
        libc.signal.argtypes = [ctypes.c_int, ctypes.c_void_p]
        self.addCleanup(signal.signal, signal.SIGINT, signal.getsignal(signal.SIGINT))
        self.addCleanup(signals._set_raw_action, signal.SIGINT, signals._raw_action(signal.SIGINT))
        libc.signal(signal.SIGINT, ctypes.c_void_p(1))
        ignored = signals._raw_action(signal.SIGINT)
        await self.run_briefly(self.make_worker(), 0.2)
        self.assertEqual(
            signals._pointer(signals._raw_action(signal.SIGINT)), signals._pointer(ignored)
        )

    async def test_one_signal_stops_every_worker_on_the_loop(self):
        import os
        import signal

        self.addCleanup(signal.signal, signal.SIGTERM, signal.getsignal(signal.SIGTERM))
        workers = [self.make_worker(queues=["a"]), self.make_worker(queues=["b"])]
        runners = [asyncio.create_task(worker.start()) for worker in workers]
        await asyncio.sleep(0.2)
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(asyncio.gather(*runners), timeout=10)
        self.assertEqual([worker.finished for worker in workers], [True, True])

    async def test_a_handler_replaced_while_a_worker_ran_outlives_the_next_worker(self):
        import signal

        def mine(signum, frame) -> None:
            return None

        self.addCleanup(signal.signal, signal.SIGINT, signal.getsignal(signal.SIGINT))
        worker = self.make_worker()
        runner = asyncio.create_task(worker.start())
        await asyncio.sleep(0.2)
        signal.signal(signal.SIGINT, mine)
        worker.stop()
        await asyncio.wait_for(runner, timeout=10)
        await self.run_briefly(self.make_worker(), 0.2)
        self.assertIs(signal.getsignal(signal.SIGINT), mine)

    async def test_a_loop_handler_added_while_a_worker_ran_outlives_the_next_worker(self):
        import os
        import signal

        received: list[str] = []
        loop = asyncio.get_running_loop()
        fallback = signal.signal(signal.SIGTERM, lambda number, frame: None)
        self.addCleanup(signal.signal, signal.SIGTERM, fallback)
        self.addCleanup(loop.remove_signal_handler, signal.SIGTERM)
        worker = self.make_worker()
        runner = asyncio.create_task(worker.start())
        await asyncio.sleep(0.2)
        loop.add_signal_handler(signal.SIGTERM, received.append, "mine")
        worker.stop()
        await asyncio.wait_for(runner, timeout=10)
        await self.run_briefly(self.make_worker(), 0.2)
        os.kill(os.getpid(), signal.SIGTERM)
        await self.wait_until(lambda: received)
        self.assertEqual(received, ["mine"])

    def test_a_worker_on_uvloop_stops_on_a_signal_and_puts_back_the_handler(self):
        import os
        import signal

        try:
            import uvloop
        except ImportError:
            self.skipTest("needs uvloop")
        received: list[int] = []
        self.addCleanup(signal.signal, signal.SIGTERM, signal.getsignal(signal.SIGTERM))
        signal.signal(signal.SIGTERM, lambda number, frame: received.append(number))
        mine = signal.getsignal(signal.SIGTERM)
        worker = self.make_worker()

        async def main() -> None:
            asyncio.get_running_loop().call_later(0.2, os.kill, os.getpid(), signal.SIGTERM)
            await asyncio.wait_for(worker.start(), timeout=10)

        uvloop.run(main())
        self.assertEqual(received, [])
        self.assertIs(signal.getsignal(signal.SIGTERM), mine)
        os.kill(os.getpid(), signal.SIGTERM)
        deadline = time.monotonic() + 5
        while not received and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(received, [signal.SIGTERM])

    def uvloop_or_skip(self):
        try:
            import uvloop
        except ImportError:
            self.skipTest("needs uvloop")
        return uvloop

    def run_uvloop_with_a_loop_handler(self, added_while_running: bool) -> list[str]:
        import os
        import signal

        uvloop = self.uvloop_or_skip()
        received: list[str] = []
        self.addCleanup(signal.signal, signal.SIGTERM, signal.getsignal(signal.SIGTERM))
        worker = self.make_worker()

        async def main() -> None:
            loop = asyncio.get_running_loop()
            if not added_while_running:
                loop.add_signal_handler(signal.SIGTERM, received.append, "mine")
            runner = asyncio.create_task(worker.start())
            await asyncio.sleep(0.2)
            if added_while_running:
                loop.add_signal_handler(signal.SIGTERM, received.append, "mine")
            worker.stop()
            await asyncio.wait_for(runner, timeout=10)
            try:
                self.assertIsNot(signal.getsignal(signal.SIGTERM), signal.SIG_DFL)
                os.kill(os.getpid(), signal.SIGTERM)
                await self.wait_until(lambda: received)
            finally:
                loop.remove_signal_handler(signal.SIGTERM)

        uvloop.run(main())
        return received

    def test_a_loop_handler_added_on_uvloop_while_a_worker_ran_outlives_it(self):
        self.assertEqual(self.run_uvloop_with_a_loop_handler(added_while_running=True), ["mine"])

    def test_a_stopped_worker_on_uvloop_keeps_the_loop_handler_it_found(self):
        self.assertEqual(self.run_uvloop_with_a_loop_handler(added_while_running=False), ["mine"])

    def test_a_worker_on_uvloop_sees_a_signal_alongside_the_loop_handler_it_found(self):
        import os
        import signal

        uvloop = self.uvloop_or_skip()
        received: list[str] = []
        self.addCleanup(signal.signal, signal.SIGTERM, signal.getsignal(signal.SIGTERM))
        worker = self.make_worker()

        async def main() -> None:
            loop = asyncio.get_running_loop()
            loop.add_signal_handler(signal.SIGTERM, received.append, "mine")
            try:
                loop.call_later(0.2, os.kill, os.getpid(), signal.SIGTERM)
                await asyncio.wait_for(worker.start(), timeout=10)
                await self.wait_until(lambda: received)
            finally:
                loop.remove_signal_handler(signal.SIGTERM)

        uvloop.run(main())
        self.assertEqual(received, ["mine"])

    async def test_without_loop_signals_the_worker_still_running_keeps_the_signals(self):
        import os
        import signal

        received: list[int] = []
        previous = signal.signal(signal.SIGTERM, lambda number, frame: received.append(number))
        self.addCleanup(signal.signal, signal.SIGTERM, previous)
        mine = signal.getsignal(signal.SIGTERM)
        loop = asyncio.get_running_loop()
        with mock.patch.object(loop, "add_signal_handler", side_effect=NotImplementedError):
            first, second = self.make_worker(queues=["a"]), self.make_worker(queues=["b"])
            stopping = asyncio.create_task(first.start())
            await asyncio.sleep(0.1)
            running = asyncio.create_task(second.start())
            await asyncio.sleep(0.1)
            first.stop()
            await asyncio.wait_for(stopping, timeout=10)
            os.kill(os.getpid(), signal.SIGTERM)
            await asyncio.wait_for(running, timeout=5)
        self.assertEqual(received, [])
        self.assertIs(signal.getsignal(signal.SIGTERM), mine)

    def test_a_worker_off_the_main_thread_runs_without_signal_handlers(self):
        import threading

        worker = self.make_worker()
        errors: list[BaseException] = []

        def run() -> None:
            try:
                worker.run()
            except BaseException as error:
                errors.append(error)

        thread = threading.Thread(target=run)
        thread.start()
        deadline = time.monotonic() + 5
        while worker._loop is None and time.monotonic() < deadline:
            time.sleep(0.01)
        worker.stop()
        thread.join(10)
        self.assertEqual(errors, [])


class AbandonedClaimTests(unittest.TestCase):
    def test_a_claim_cancelled_as_its_loop_ends_hands_its_job_back(self):
        import threading

        with tempfile.TemporaryDirectory() as directory:
            app = TinyJobs(f"sqlite:///{Path(directory) / 'jobs.db'}")
            self.addCleanup(app.close)
            app.task(name="noted")(lambda: None)
            job = app.send("noted")
            inner = app.backend._inner
            entered, proceed = threading.Event(), threading.Event()
            claim_sync = inner._claim_sync

            def held_claim(*args):
                entered.set()
                proceed.wait(5)
                return claim_sync(*args)

            async def main() -> None:
                caller = asyncio.ensure_future(
                    app.backend.claim(
                        worker_id="w", queues=("default",), limit=1, lease_seconds=3600.0
                    )
                )
                while not entered.is_set():
                    await asyncio.sleep(0.005)
                caller.cancel()

            with mock.patch.object(inner, "_claim_sync", held_claim):
                asyncio.run(main())
                proceed.set()
                deadline = time.monotonic() + 5
                while app.get(job.id).status is not JobStatus.QUEUED:
                    self.assertLess(time.monotonic(), deadline, app.get(job.id).status)
                    time.sleep(0.01)
            self.assertEqual(app.get(job.id).hand_backs, 1)

    def test_a_sync_drain_interrupted_as_the_process_exits_hands_its_job_back(self):
        import subprocess
        import sys

        script = (
            "import os, signal, sqlite3, sys, threading, time\n"
            "signal.signal(signal.SIGINT, signal.default_int_handler)\n"
            "from tinyjobs import TinyJobs\n"
            "app = TinyJobs(sys.argv[1])\n"
            "app.task(name='noted')(lambda: None)\n"
            "app.send('noted')\n"
            "def block():\n"
            "    other = sqlite3.connect(sys.argv[2], isolation_level=None)\n"
            "    other.execute('BEGIN IMMEDIATE')\n"
            "    time.sleep(1.0)\n"
            "    other.execute('COMMIT')\n"
            "    other.close()\n"
            "threading.Thread(target=block).start()\n"
            "time.sleep(0.1)\n"
            "threading.Timer(0.3, os.kill, (os.getpid(), signal.SIGINT)).start()\n"
            "app.drain()\n"
        )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "jobs.db"
            url = f"sqlite:///{path}"
            finished = subprocess.run(
                [sys.executable, "-c", script, url, str(path)],
                capture_output=True,
                text=True,
                timeout=60,
            )
            self.assertIn("KeyboardInterrupt", finished.stderr)
            app = TinyJobs(url)
            try:
                jobs = app.jobs().items
            finally:
                app.close()
        self.assertEqual([(job.status, job.attempts) for job in jobs], [(JobStatus.QUEUED, 0)])


    def test_a_worker_outliving_the_main_thread_fails_no_job_it_cannot_start(self):
        import subprocess
        import sys

        script = (
            "import sys, threading, time\n"
            "from tinyjobs import TinyJobs\n"
            "app = TinyJobs(sys.argv[1])\n"
            "app.task(name='slow', max_attempts=1)(lambda: time.sleep(0.02))\n"
            "for _ in range(200):\n"
            "    app.send('slow')\n"
            "worker = app.worker(handle_signals=False, concurrency=4, scheduler=False,\n"
            "                    poll_minimum=0.01, poll_maximum=0.05)\n"
            "threading.Thread(target=worker.run).start()\n"
            "threading.Timer(1.5, worker.stop).start()\n"
            "time.sleep(0.2)\n"
        )
        with tempfile.TemporaryDirectory() as directory:
            url = f"sqlite:///{Path(directory) / 'jobs.db'}"
            finished = subprocess.run(
                [sys.executable, "-c", script, url],
                capture_output=True,
                text=True,
                timeout=60,
            )
            self.assertEqual(finished.returncode, 0, finished.stderr)
            app = TinyJobs(url)
            try:
                counts = app.counts()
            finally:
                app.close()
        self.assertEqual(counts.get("failed", 0), 0, counts)
        self.assertEqual(counts.get("running", 0), 0, counts)


    def test_a_daemon_worker_alive_at_exit_does_not_crash_the_process(self):
        import subprocess
        import sys

        script = (
            "import sys, threading, time\n"
            "from tinyjobs import TinyJobs\n"
            "app = TinyJobs(sys.argv[1])\n"
            "@app.task\n"
            "async def hop():\n"
            "    await hop.aenqueue()\n"
            "for _ in range(8):\n"
            "    hop.enqueue()\n"
            "worker = app.worker(handle_signals=False, scheduler=False, concurrency=8)\n"
            "threading.Thread(target=worker.run, daemon=True).start()\n"
            "time.sleep(float(sys.argv[2]))\n"
        )
        with tempfile.TemporaryDirectory() as directory:
            for run in range(5):
                url = f"sqlite:///{Path(directory) / f'jobs{run}.db'}"
                finished = subprocess.run(
                    [sys.executable, "-c", script, url, str(0.3 + run * 0.05)],
                    capture_output=True,
                    text=True,
                    timeout=60,
                )
                self.assertEqual(finished.returncode, 0, finished.stderr[-2000:])
                self.assertNotIn("Exception ignored", finished.stderr)


INTERRUPTED_WORKER = """
import asyncio
import sys
import time

from tinyjobs import TinyJobs

app = TinyJobs(sys.argv[1])


@app.task(name="stubborn")
async def stubborn():
    open(sys.argv[2], "w").close()
    busy = time.monotonic() + 0.5
    while time.monotonic() < busy:
        pass
    while True:
        try:
            await asyncio.sleep(0.2)
        except asyncio.CancelledError:
            pass


stubborn.enqueue()
try:
    app.worker(handle_signals=False, shutdown_timeout=1.0, scheduler=False).run()
except KeyboardInterrupt:
    pass
"""


RERUN_WORKER = """
import asyncio
import os
import signal
import sys
import threading
import time

from tinyjobs import TinyJobs

app = TinyJobs(sys.argv[1])
started = threading.Event()


@app.task(name="cleanup", max_attempts=1)
async def cleanup():
    started.set()
    cancels = 0
    while True:
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancels += 1
            if cancels >= 3:
                time.sleep(4)
                raise


@app.task(name="quick")
def quick():
    pass


def presses():
    started.wait()
    for pause in (0.0, 3.2):
        time.sleep(pause)
        os.kill(os.getpid(), signal.SIGINT)


cleanup.enqueue()
worker = app.worker(handle_signals=False, concurrency=1, shutdown_timeout=2.0, scheduler=False)
threading.Thread(target=presses, daemon=True).start()
try:
    worker.run()
except KeyboardInterrupt:
    pass
time.sleep(1.5)
job = quick.enqueue()
threading.Timer(3.0, worker.stop).start()
worker.run()
print(app.get(job.id).status.value, flush=True)
app.close()
"""


FOREIGN_SIGINT_WORKER = """
import logging
import os
import signal
import sys
import threading
import time

from tinyjobs import TinyJobs

hits = []
signal.signal(signal.SIGINT, lambda number, frame: hits.append(number))
app = TinyJobs(sys.argv[1])


class Late(logging.Handler):
    def emit(self, record):
        if record.getMessage().endswith(" stopped"):
            os.kill(os.getpid(), signal.SIGTERM)
            time.sleep(0.6)


logging.getLogger("tinyjobs.worker").addHandler(Late())
logging.getLogger("tinyjobs.worker").setLevel(logging.INFO)
threading.Timer(1.0, os.kill, (os.getpid(), signal.SIGTERM)).start()
app.worker(shutdown_timeout=1.0, scheduler=False).run()
print(len(hits), flush=True)
"""


FORCED_WORKER = """
import asyncio
import sys
import time

from tinyjobs import TinyJobs

url, marker, handling, shape, timeout = sys.argv[1:6]
if shape == "unhandled":
    class Loop(asyncio.SelectorEventLoop):
        def add_signal_handler(self, *args):
            raise NotImplementedError

    class Policy(asyncio.DefaultEventLoopPolicy):
        def new_event_loop(self):
            return Loop()

    asyncio.set_event_loop_policy(Policy())
app = TinyJobs(url)


@app.task(name="forced", max_attempts=1)
async def forced():
    open(marker, "w").close()
    if shape == "late":
        try:
            await asyncio.sleep(1)
        finally:
            time.sleep(30)
    elif shape == "awaiting":
        await asyncio.sleep(60)
    elif shape == "swallowing":
        try:
            time.sleep(20)
        except BaseException:
            pass
        await asyncio.sleep(60)
    elif shape == "stubborn":
        end = time.monotonic() + 20
        while time.monotonic() < end:
            try:
                time.sleep(0.05)
            except KeyboardInterrupt:
                pass
    elif shape in ("cleanup", "settling"):
        cancels = 0
        while True:
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                cancels += 1
                if cancels >= 3 and shape == "cleanup":
                    time.sleep(15)
                    raise
                if cancels >= 3:
                    end = time.monotonic() + 20
                    while time.monotonic() < end:
                        try:
                            time.sleep(0.05)
                        except KeyboardInterrupt:
                            pass
                    raise
    else:
        time.sleep(20)


jobs = [forced.enqueue() for _ in range(3 if shape == "several" else 1)]
try:
    app.worker(
        handle_signals=handling == "own", shutdown_timeout=float(timeout), scheduler=False
    ).run()
    outcome = "returned"
except KeyboardInterrupt:
    outcome = "raised"
print(outcome, *(app.get(job.id).status.value for job in jobs), flush=True)
"""


SLEEPING_WORKER = """
import asyncio
import logging
import sys

from tinyjobs import TinyJobs

logging.basicConfig(level=logging.WARNING)
app = TinyJobs(sys.argv[1])


@app.task(name="sleeping")
async def sleeping():
    open(sys.argv[2], "w").close()
    await asyncio.sleep(10)


job = sleeping.enqueue()
app.worker(shutdown_timeout=5.0, scheduler=False).run()
print(app.get(job.id).status)
"""


LATE_WORKER = """
import asyncio
import sys

from tinyjobs import TinyJobs

app = TinyJobs(sys.argv[1])


@app.task(name="stubborn")
async def stubborn():
    open(sys.argv[2], "w").close()
    while True:
        try:
            await asyncio.sleep(0.2)
        except asyncio.CancelledError:
            pass


stubborn.enqueue()
app.worker(shutdown_timeout=1.0, scheduler=False).run()
"""


NUDGED_WORKER = """
import signal
import sys
import threading
import time

from tinyjobs import TinyJobs, runtime

order, handling = sys.argv[2:4]
number = signal.SIGINT if handling == "raise" else signal.SIGTERM
if handling == "bare":
    import asyncio

    class Loop(asyncio.SelectorEventLoop):
        def add_signal_handler(self, *args):
            raise NotImplementedError

    class Policy(asyncio.DefaultEventLoopPolicy):
        def new_event_loop(self):
            return Loop()

    asyncio.set_event_loop_policy(Policy())
app = TinyJobs(sys.argv[1])


@app.task(name="blocking", max_attempts=1)
async def blocking():
    def press():
        time.sleep(0.5)
        main, other = threading.main_thread().ident, runtime._control_ident
        targets = {
            "main": (main, main),
            "second": (main, other),
            "first": (other, main),
            "neither": (other, other),
        }
        for target in targets[order]:
            signal.pthread_kill(target, number)
            time.sleep(0.3)

    threading.Thread(target=press, daemon=True).start()
    time.sleep(20)


blocking.enqueue()
began = time.monotonic()
try:
    app.worker(handle_signals=handling != "raise", shutdown_timeout=1.0, scheduler=False).run()
except KeyboardInterrupt:
    pass
print(
    time.monotonic() - began,
    signal.getsignal(signal.SIGURG) is signal.SIG_DFL,
    signal.set_wakeup_fd(-1),
    flush=True,
)
"""


class SQLiteBusyTests(unittest.TestCase):
    def test_an_outcome_written_while_another_process_holds_the_lock_is_recorded(self):
        import sqlite3
        import threading

        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "jobs.db"
            app = TinyJobs(f"sqlite:///{database}", busy_timeout=0.2)
            started = threading.Event()

            @app.task(name="held")
            async def held():
                started.set()
                await asyncio.sleep(0.3)

            job = held.enqueue()
            worker = app.worker(handle_signals=False, scheduler=False, shutdown_timeout=1.0)
            running = threading.Thread(target=worker.run)
            running.start()
            try:
                self.assertTrue(started.wait(10))
                logs = self.enterContext(self.assertLogs("tinyjobs", level="WARNING"))
                lock = sqlite3.connect(database, isolation_level=None)
                lock.execute("BEGIN IMMEDIATE")
                time.sleep(1.0)
                lock.execute("ROLLBACK")
                lock.close()
                deadline = time.monotonic() + 10
                while app.get(job.id).status is not JobStatus.SUCCESS:
                    self.assertLess(time.monotonic(), deadline)
                    time.sleep(0.05)
            finally:
                worker.stop()
                running.join(15)
            self.assertEqual(len(app.executions(job.id)), 1)
            self.assertFalse([line for line in logs.output if line.startswith("ERROR")])
            app.close()

    def test_a_busy_error_keeps_the_sqlite_error_code(self):
        import sqlite3

        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "jobs.db"
            app = TinyJobs(f"sqlite:///{database}", busy_timeout=0.1)
            self.addCleanup(app.close)

            @app.task(name="noop")
            def noop():
                pass

            noop.enqueue()
            lock = sqlite3.connect(database, isolation_level=None)
            lock.execute("BEGIN IMMEDIATE")
            try:
                with self.assertRaises(sqlite3.OperationalError) as raised:
                    noop.enqueue()
            finally:
                lock.execute("ROLLBACK")
                lock.close()
            self.assertEqual(raised.exception.sqlite_errorcode, sqlite3.SQLITE_BUSY)
            self.assertEqual(raised.exception.sqlite_errorname, "SQLITE_BUSY")


class PressTests(unittest.TestCase):
    def test_a_poke_sent_while_the_run_ends_never_reaches_the_caller(self):
        import signal
        import threading

        from tinyjobs.worker.signals import RunInterrupts

        previous = signal.signal(signal.SIGINT, signal.default_int_handler)
        self.addCleanup(signal.signal, signal.SIGINT, previous)
        loop = asyncio.new_event_loop()
        self.addCleanup(loop.close)
        entered = threading.Event()

        class Slow(RunInterrupts):
            def running(self) -> bool:
                entered.set()
                time.sleep(0.2)
                return True

        interrupts = Slow(loop, lambda: None, lambda: None, lambda: None)
        interrupts.unanswered = 1
        interrupts._watch()
        self.assertTrue(entered.wait(2))
        interrupts.restore()
        time.sleep(0.4)
        self.assertIs(signal.getsignal(signal.SIGINT), signal.default_int_handler)


@unittest.skipUnless(
    hasattr(signal_module, "SIGURG") and hasattr(signal_module, "pthread_kill"),
    "needs SIGURG and pthread_kill",
)
class NudgeTests(unittest.TestCase):
    def setUp(self) -> None:
        from tinyjobs.worker import signals

        self.signals = signals
        for thread in self.nudge_threads():
            thread.join(5)
        self.loop = asyncio.new_event_loop()
        self.loop.set_debug(False)
        self.addCleanup(self.loop.close)
        self.addCleanup(signal_module.signal, signal_module.SIGURG, signal_module.SIG_DFL)
        self.addCleanup(signals._nudges.forget, self.loop)
        self.seen: list[int] = []
        nudged = mock.patch.object(signals, "_nudged", lambda number, frame: self.seen.append(number))
        nudged.start()
        self.addCleanup(nudged.stop)

    def presses(self):
        default = signal_module.default_int_handler
        before = signal_module.signal(signal_module.SIGINT, default)
        self.addCleanup(signal_module.signal, signal_module.SIGINT, before)
        made = self.signals.RunInterrupts(self.loop, lambda: None, lambda: None, lambda: None)
        self.addCleanup(made.restore)
        return made

    def wakeup(self) -> int:
        woken = signal_module.set_wakeup_fd(-1)
        signal_module.set_wakeup_fd(woken)
        return woken

    def arrive(self, *numbers: int) -> None:
        self.loop._csock.send(bytes(numbers))

    def wait(self, seconds: float) -> None:
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            time.sleep(0.005)

    def nudge_threads(self) -> list[threading.Thread]:
        return [t for t in threading.enumerate() if t.name == self.signals.NUDGE_THREAD]

    def nudge_signal(self):
        return signal_module.getsignal(signal_module.SIGURG)

    def worker_took(self, order: str, handling: str = "own") -> float:
        import subprocess
        import sys

        with tempfile.TemporaryDirectory() as directory:
            ran = subprocess.run(
                [sys.executable, "-c", NUDGED_WORKER,
                 f"sqlite:///{Path(directory) / 'jobs.db'}", order, handling],
                capture_output=True, text=True, timeout=60,
            )
        self.assertEqual(ran.returncode, 0, ran.stderr[-2000:])
        took, restored, wakeup = ran.stdout.split()
        self.assertEqual((restored, wakeup), ("True", "-1"))
        return float(took)

    def test_two_stop_signals_force_the_stop_whichever_thread_received_each(self):
        for order in ("main", "second", "first", "neither"):
            with self.subTest(order=order):
                self.assertLess(self.worker_took(order), 8.0)

    def test_two_ctrl_c_end_a_run_that_leaves_signals_alone_whichever_thread_received_each(self):
        for order in ("second", "first", "neither"):
            with self.subTest(order=order):
                self.assertLess(self.worker_took(order, "raise"), 8.0)

    def test_two_stop_signals_force_the_stop_on_a_loop_that_takes_no_signal_handlers(self):
        for order in ("second", "first", "neither"):
            with self.subTest(order=order):
                self.assertLess(self.worker_took(order, "bare"), 8.0)

    def test_a_watcher_on_a_loop_that_takes_no_signal_handlers_has_the_loop_woken(self):
        async def installed():
            watcher = self.signals.ShutdownWatcher(lambda: None, lambda: None)
            watcher.install()
            try:
                return self.wakeup(), self.nudge_signal()
            finally:
                watcher.uninstall()

        for number in (signal_module.SIGINT, signal_module.SIGTERM):
            self.addCleanup(signal_module.signal, number, signal_module.getsignal(number))
        refusing = mock.patch.object(
            self.loop, "add_signal_handler", side_effect=NotImplementedError
        )
        with refusing:
            woken, handler = self.loop.run_until_complete(installed())
        self.assertEqual(woken, self.loop._csock.fileno())
        self.assertIs(handler, self.signals._nudged)
        self.assertEqual(self.wakeup(), -1)
        self.assertIs(self.nudge_signal(), signal_module.SIG_DFL)

    def test_a_stop_signal_a_blocked_loop_did_not_read_nudges_the_main_thread_once(self):
        self.signals._nudges.watch(self.loop, self)
        self.assertIs(self.nudge_signal(), self.signals._nudged)
        self.arrive(signal_module.SIGTERM)
        self.wait(0.6)
        self.assertEqual(self.seen, [signal_module.SIGURG])
        self.arrive(signal_module.SIGINT)
        self.wait(0.6)
        self.assertEqual(self.seen, [signal_module.SIGURG] * 2)

    def test_a_stop_signal_the_loop_reads_in_time_nudges_nothing(self):
        with mock.patch.object(self.signals, "NUDGE_GRACE_SECONDS", 0.5):
            self.signals._nudges.watch(self.loop, self)
            self.arrive(signal_module.SIGTERM)
            self.loop.run_until_complete(asyncio.sleep(1.0))
        self.assertEqual(self.seen, [])

    def test_what_is_not_a_stop_signal_nudges_nothing(self):
        self.signals._nudges.watch(self.loop, self)
        self.arrive(0, signal_module.SIGURG, signal_module.SIGCHLD)
        self.wait(0.4)
        self.assertEqual(self.seen, [])

    def test_the_nudges_end_when_the_last_watcher_of_a_loop_leaves(self):
        first, second = object(), object()
        self.signals._nudges.watch(self.loop, first)
        self.signals._nudges.watch(self.loop, second)
        self.assertEqual(len(self.nudge_threads()), 1)
        self.signals._nudges.unwatch(self.loop, first)
        self.assertIs(self.nudge_signal(), self.signals._nudged)
        self.signals._nudges.unwatch(self.loop, second)
        self.assertIs(self.nudge_signal(), signal_module.SIG_DFL)
        self.arrive(signal_module.SIGTERM)
        self.wait(0.4)
        self.assertEqual(self.seen, [])
        for thread in self.nudge_threads():
            thread.join(5)
        self.assertEqual(self.nudge_threads(), [])

    def test_a_loop_that_ended_is_watched_no_more(self):
        self.signals._nudges.watch(self.loop, self)
        self.signals.loop_ended(self.loop)
        self.assertIs(self.nudge_signal(), signal_module.SIG_DFL)
        self.assertEqual(len(self.signals._nudges._watched), 0)

    def test_a_loop_closed_while_watched_is_forgotten_at_the_next_watch(self):
        closed = asyncio.new_event_loop()
        self.signals._nudges.watch(closed, self, waking=True)
        self.assertEqual(self.wakeup(), closed._csock.fileno())
        closed.close()
        self.signals._nudges.watch(self.loop, self)
        self.assertEqual(list(self.signals._nudges._watched), [self.loop])
        self.assertEqual(self.wakeup(), -1)

    def test_the_thread_of_a_loop_closed_under_it_ends(self):
        with mock.patch.object(self.signals, "NUDGE_IDLE_SECONDS", 0.05):
            self.signals._nudges.watch(self.loop, self)
            self.loop.close()
            for thread in self.nudge_threads():
                thread.join(5)
        self.assertEqual(self.nudge_threads(), [])

    def test_a_run_watches_its_loop_and_takes_the_wakeup_channel_until_it_is_restored(self):
        presses = self.presses()
        self.assertIs(self.nudge_signal(), self.signals._nudged)
        self.assertEqual(self.wakeup(), self.loop._csock.fileno())
        presses.restore()
        self.assertIs(self.nudge_signal(), signal_module.SIG_DFL)
        self.assertEqual(signal_module.set_wakeup_fd(-1), -1)

    def test_a_run_leaves_a_wakeup_channel_that_is_not_its_own_alone(self):
        import socket

        ours, theirs = socket.socketpair()
        self.addCleanup(ours.close)
        self.addCleanup(theirs.close)
        ours.setblocking(False)
        signal_module.set_wakeup_fd(ours.fileno())
        self.addCleanup(signal_module.set_wakeup_fd, -1)
        self.presses().restore()
        self.assertEqual(signal_module.set_wakeup_fd(-1), ours.fileno())

    def test_a_run_keeps_the_wakeup_channel_when_the_loop_hands_its_signals_back(self):
        self.presses()
        stack = self.signals._LoopStack(self.loop)
        self.signals._loop_stacks.setdefault(self.loop, {})[signal_module.SIGTERM] = stack
        self.addCleanup(self.signals._loop_stacks.pop, self.loop, None)
        self.addCleanup(signal_module.signal, signal_module.SIGTERM, signal_module.SIG_DFL)
        stack.take(signal_module.SIGTERM)
        stack.leave(signal_module.SIGTERM)
        self.assertEqual(self.wakeup(), self.loop._csock.fileno())

    def test_a_run_takes_no_wakeup_channel_when_the_nudge_signal_is_handled(self):
        signal_module.signal(signal_module.SIGURG, lambda number, frame: None)
        self.presses()
        self.assertEqual(self.wakeup(), -1)

    def test_a_handler_the_application_set_for_the_nudge_signal_is_left_alone(self):
        own_seen = []

        def own(number, frame) -> None:
            own_seen.append(number)

        signal_module.signal(signal_module.SIGURG, own)
        self.signals._nudges.watch(self.loop, self)
        self.arrive(signal_module.SIGTERM)
        self.wait(0.4)
        self.assertEqual((own_seen, self.seen, self.nudge_threads()), ([], [], []))
        self.signals._nudges.unwatch(self.loop, self)
        self.assertIs(self.nudge_signal(), own)

    def test_a_handler_the_application_sets_while_watched_is_sent_nothing(self):
        own_seen = []
        self.signals._nudges.watch(self.loop, self)
        signal_module.signal(signal_module.SIGURG, lambda number, frame: own_seen.append(number))
        own = self.nudge_signal()
        self.arrive(signal_module.SIGTERM)
        self.wait(0.4)
        self.signals._nudges.unwatch(self.loop, self)
        self.assertEqual((own_seen, self.seen), ([], []))
        self.assertIs(self.nudge_signal(), own)

    def outside_handler(self):
        import ctypes

        libc = ctypes.CDLL(None, use_errno=True)
        libc.signal.restype = ctypes.c_void_p
        libc.signal.argtypes = [ctypes.c_int, ctypes.c_void_p]
        self.addCleanup(
            self.signals._set_raw_action,
            signal_module.SIGURG,
            self.signals._raw_action(signal_module.SIGURG),
        )
        return lambda: libc.signal(
            signal_module.SIGURG, ctypes.cast(libc.abs, ctypes.c_void_p).value
        )

    def raw_handler(self) -> bytes:
        return self.signals._pointer(self.signals._raw_action(signal_module.SIGURG))

    @unittest.skipUnless(os.name == "posix", "needs sigaction")
    def test_a_handler_set_outside_python_for_the_nudge_signal_is_left_alone(self):
        self.outside_handler()()
        outside = self.raw_handler()
        self.signals._nudges.watch(self.loop, self)
        self.assertEqual(self.nudge_threads(), [])
        self.assertEqual(self.raw_handler(), outside)
        self.signals._nudges.unwatch(self.loop, self)
        self.assertEqual(self.raw_handler(), outside)

    @unittest.skipUnless(os.name == "posix", "needs sigaction")
    def test_a_handler_set_outside_python_while_watched_is_left_alone(self):
        install = self.outside_handler()
        default = self.raw_handler()
        self.signals._nudges.watch(self.loop, self)
        self.assertNotEqual(self.raw_handler(), default)
        install()
        outside = self.raw_handler()
        self.signals._nudges.unwatch(self.loop, self)
        self.assertEqual(self.raw_handler(), outside)

    def test_a_watch_off_the_main_thread_starts_nothing(self):
        thread = threading.Thread(target=self.signals._nudges.watch, args=(self.loop, self))
        thread.start()
        thread.join(5)
        self.assertEqual(self.nudge_threads(), [])
        self.assertIs(self.nudge_signal(), signal_module.SIG_DFL)

    @unittest.skipUnless(hasattr(os, "fork"), "needs os.fork")
    def test_a_child_forked_while_a_loop_is_watched_starts_from_nothing(self):
        self.presses()
        child = os.fork()
        if child == 0:
            code = 1
            try:
                nudges = self.signals._nudges
                clean = len(nudges._watched) == 0 and nudges._previous is None
                default = self.nudge_signal() is signal_module.SIG_DFL
                code = 0 if clean and default and self.wakeup() == -1 else 2
            finally:
                os._exit(code)
        _, status = os.waitpid(child, 0)
        self.assertEqual(os.waitstatus_to_exitcode(status), 0)
        self.assertIs(self.nudge_signal(), self.signals._nudged)
        self.assertEqual(self.wakeup(), self.loop._csock.fileno())


@unittest.skipUnless(os.name == "posix", "needs sigaction")
class OutsidePythonHandlerTests(unittest.TestCase):
    def ignore_outside_python(self, number: int) -> bytes:
        import ctypes
        import signal

        from tinyjobs.worker import signals

        libc = ctypes.CDLL(None)
        libc.signal.restype = ctypes.c_void_p
        libc.signal.argtypes = [ctypes.c_int, ctypes.c_void_p]
        self.addCleanup(signal.signal, number, signal.getsignal(number))
        self.addCleanup(signals._set_raw_action, number, signals._raw_action(number))
        libc.signal(number, ctypes.c_void_p(1))
        return signals._raw_action(number)

    def run_and_check_outside_python(self, number: int) -> None:
        import threading

        from tinyjobs.worker import signals

        ignored = self.ignore_outside_python(number)
        with tempfile.TemporaryDirectory() as directory:
            app = TinyJobs(f"sqlite:///{Path(directory) / 'jobs.db'}")
            worker = app.worker(shutdown_timeout=1.0, scheduler=False)
            threading.Timer(0.3, worker.stop).start()
            worker.run()
            app.close()
        self.assertEqual(signals._pointer(signals._raw_action(number)), signals._pointer(ignored))

    def test_a_run_puts_back_a_sigint_action_set_outside_python(self):
        import signal

        self.run_and_check_outside_python(signal.SIGINT)

    def test_a_run_puts_back_a_sigterm_action_set_outside_python(self):
        import signal

        self.run_and_check_outside_python(signal.SIGTERM)

    def test_leaving_a_loop_stack_puts_back_a_previous_handler_python_never_knew(self):
        import signal

        from tinyjobs.worker import signals

        ignored = self.ignore_outside_python(signal.SIGTERM)
        loop = asyncio.new_event_loop()
        self.addCleanup(loop.close)
        stack = signals._LoopStack(loop)
        stack.take(signal.SIGTERM)
        stack.previous = (None, ignored)
        signals._loop_stacks.setdefault(loop, {})[signal.SIGTERM] = stack
        stack.leave(signal.SIGTERM)
        self.assertEqual(
            signals._pointer(signals._raw_action(signal.SIGTERM)), signals._pointer(ignored)
        )


class SQLiteExitTests(unittest.TestCase):
    def test_a_late_ctrl_c_does_not_turn_a_clean_stop_into_an_interrupt(self):
        import signal
        import subprocess
        import sys

        for late in (1.05, 1.1, 1.15):
            with self.subTest(late=late), tempfile.TemporaryDirectory() as directory:
                marker = Path(directory) / "started"
                worker = subprocess.Popen(
                    [
                        sys.executable, "-c", LATE_WORKER,
                        f"sqlite:///{Path(directory) / 'jobs.db'}", str(marker),
                    ],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                try:
                    deadline = time.monotonic() + 30
                    while not marker.exists():
                        self.assertLess(time.monotonic(), deadline)
                        self.assertIsNone(worker.poll())
                        time.sleep(0.01)
                    worker.send_signal(signal.SIGINT)
                    time.sleep(late)
                    if worker.poll() is None:
                        worker.send_signal(signal.SIGINT)
                    _, errors = worker.communicate(timeout=20)
                finally:
                    if worker.poll() is None:
                        worker.kill()
                        worker.wait(10)
                self.assertEqual(worker.returncode, 0, errors[-2000:])
    def test_a_second_ctrl_c_waits_for_the_release_of_the_job_it_cancels(self):
        import signal
        import subprocess
        import sys

        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory) / "started"
            worker = subprocess.Popen(
                [
                    sys.executable, "-c", SLEEPING_WORKER,
                    f"sqlite:///{Path(directory) / 'jobs.db'}", str(marker),
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                deadline = time.monotonic() + 30
                while not marker.exists():
                    self.assertLess(time.monotonic(), deadline)
                    self.assertIsNone(worker.poll())
                    time.sleep(0.01)
                worker.send_signal(signal.SIGINT)
                time.sleep(0.3)
                worker.send_signal(signal.SIGINT)
                printed, errors = worker.communicate(timeout=20)
            finally:
                if worker.poll() is None:
                    worker.kill()
                    worker.wait(10)
        self.assertEqual(worker.returncode, 0, errors[-2000:])
        self.assertNotIn("release of", errors)
        self.assertNotIn("could not release", errors)
        self.assertEqual(printed.strip(), "queued")

    def test_a_second_ctrl_c_ends_a_run_whose_loop_a_job_blocks(self):
        for handling in ("caller", "own"):
            with self.subTest(handling=handling):
                took, printed = self.forced_exit(handling, "blocking", 1.0, (0.3,))
                self.assertLess(took, 1.25 + 0.5)
                self.assertEqual(printed, self.forced_outcome(handling))

    def test_a_second_stop_signal_of_either_kind_ends_a_run_whose_loop_a_job_blocks(self):
        for first, then in (("SIGTERM", "SIGTERM"), ("SIGTERM", "SIGINT"), ("SIGINT", "SIGTERM")):
            with self.subTest(first=first, then=then):
                took, printed = self.forced_exit(
                    "own", "blocking", 1.0, (0.3,), first=first, then=then
                )
                self.assertLess(took, 1.25 + 0.5)
                self.assertEqual(printed, self.forced_outcome("own"))

    def test_a_second_ctrl_c_releases_every_job_claimed_with_the_one_that_blocks(self):
        for handling in ("caller", "own"):
            with self.subTest(handling=handling):
                took, printed = self.forced_exit(handling, "several", 1.0, (0.3,))
                self.assertLess(took, 1.25 + 0.5)
                self.assertEqual(printed, self.forced_outcome(handling) + " queued queued")

    def test_a_second_ctrl_c_ends_a_run_whose_job_blocks_after_the_first(self):
        for handling in ("caller", "own"):
            with self.subTest(handling=handling):
                took, printed = self.forced_exit(handling, "late", 5.0, (1.5,))
                self.assertLess(took, 1.25 + 0.5)
                self.assertEqual(printed, self.forced_outcome(handling))

    def test_two_ctrl_c_back_to_back_force_the_exit(self):
        for attempt in range(8):
            with self.subTest(attempt=attempt):
                took, printed = self.forced_exit("own", "awaiting", 30.0, (0.05,))
                self.assertLess(took, 1.25 + 0.5)
                self.assertEqual(printed, self.forced_outcome("own"))

    def test_a_second_ctrl_c_forces_the_stop_when_a_blocked_job_swallows_it(self):
        for handling in ("caller", "own"):
            with self.subTest(handling=handling):
                took, printed = self.forced_exit(handling, "swallowing", 30.0, (0.3,))
                self.assertLess(took, 1.25 + 0.5)
                self.assertEqual(printed, self.forced_outcome(handling))

    def test_a_forced_stop_the_loop_never_answers_ends_the_process(self):
        took, printed = self.forced_exit("own", "stubborn", 30.0, (0.5,), status=130)
        self.assertLess(took, 1.0 + 0.5)
        self.assertEqual(printed, "")

    def test_the_first_ctrl_c_after_the_watcher_forces_a_run_that_is_settling(self):
        took, printed = self.forced_exit("own", "cleanup", 2.0, (3.0,))
        self.assertLess(took, 1.25 + 0.5)
        self.assertEqual(printed.split()[0], "returned")

    def test_a_run_forced_while_settling_frees_its_slots_for_the_next_run(self):
        import subprocess
        import sys

        with tempfile.TemporaryDirectory() as directory:
            done = subprocess.run(
                [sys.executable, "-c", RERUN_WORKER, f"sqlite:///{Path(directory) / 'jobs.db'}"],
                capture_output=True,
                text=True,
                timeout=60,
            )
        self.assertEqual(done.returncode, 0, done.stderr[-2000:])
        self.assertEqual(done.stdout.split()[-1], "success")

    def test_a_stop_signal_never_reaches_a_sigint_handler_the_program_kept(self):
        import subprocess
        import sys

        with tempfile.TemporaryDirectory() as directory:
            done = subprocess.run(
                [sys.executable, "-c", FOREIGN_SIGINT_WORKER, f"sqlite:///{Path(directory) / 'jobs.db'}"],
                capture_output=True,
                text=True,
                timeout=60,
            )
        self.assertEqual(done.returncode, 0, done.stderr[-2000:])
        self.assertEqual(done.stdout.split()[-1], "0")

    def test_a_settling_run_whose_loop_never_answers_the_force_ends_the_process(self):
        took, printed = self.forced_exit("own", "settling", 2.0, (3.0,), status=130)
        self.assertLess(took, 0.2 + 1.0 + 0.5)

    def test_a_forced_ctrl_c_while_a_run_settles_keeps_the_clean_exit(self):
        took, printed = self.forced_exit("own", "cleanup", 2.0, (3.2, 0.6))
        self.assertLess(took, 1.25 + 0.5)
        self.assertEqual(printed.split()[0], "returned")

    @unittest.skipUnless(importlib.util.find_spec("psycopg_pool"), "needs psycopg_pool")
    def test_a_stop_before_the_run_ends_it_while_the_backend_never_answers(self):
        import socket

        with socket.socket() as silent:
            silent.bind(("127.0.0.1", 0))
            silent.listen(8)
            app = TinyJobs(f"postgresql://postgres@127.0.0.1:{silent.getsockname()[1]}/silent")
            worker = app.worker(handle_signals=False, shutdown_timeout=1.0, scheduler=False)
            worker.stop()
            began = time.monotonic()
            worker.run()
            self.assertLess(time.monotonic() - began, 1.25 + 0.5)

    def test_a_second_ctrl_c_ends_a_blocked_run_on_a_loop_without_signal_handlers(self):
        took, printed = self.forced_exit("own", "unhandled", 1.0, (0.3,))
        self.assertLess(took, 1.25 + 0.5)
        self.assertEqual(printed, self.forced_outcome("own"))

    @unittest.skipUnless(importlib.util.find_spec("psycopg_pool"), "needs psycopg_pool")
    def test_a_ctrl_c_ends_a_run_whose_backend_never_answers_within_the_budget(self):
        import signal
        import socket
        import subprocess
        import sys

        script = (
            "import sys\n"
            "from tinyjobs import TinyJobs\n"
            "app = TinyJobs(sys.argv[1])\n"
            "try:\n"
            "    app.worker(handle_signals=sys.argv[2] == 'own', shutdown_timeout=1.0,"
            " scheduler=False).run()\n"
            "    print('returned', flush=True)\n"
            "except KeyboardInterrupt:\n"
            "    print('raised', flush=True)\n"
        )
        for handling in ("caller", "own"):
            with self.subTest(handling=handling), socket.socket() as silent:
                silent.bind(("127.0.0.1", 0))
                silent.listen(8)
                url = f"postgresql://postgres@127.0.0.1:{silent.getsockname()[1]}/silent"
                worker = subprocess.Popen(
                    [sys.executable, "-c", script, url, handling],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                try:
                    time.sleep(1.5)
                    self.assertIsNone(worker.poll())
                    interrupted = time.monotonic()
                    worker.send_signal(signal.SIGINT)
                    printed, errors = worker.communicate(timeout=30)
                    took = time.monotonic() - interrupted
                finally:
                    if worker.poll() is None:
                        worker.kill()
                        worker.communicate(timeout=10)
                self.assertEqual(worker.returncode, 0, errors[-2000:])
                self.assertEqual(printed.strip(), "returned" if handling == "own" else "raised")
                self.assertLess(took, 1.25 + 0.5)

    def test_a_ctrl_c_after_a_run_ends_leaves_the_next_run_unstopped(self):
        import signal
        import threading

        with tempfile.TemporaryDirectory() as directory:
            app = TinyJobs(f"sqlite:///{Path(directory) / 'jobs.db'}")
            worker = app.worker(shutdown_timeout=0.2, scheduler=False)
            preparing = worker._prepare_run

            def interrupted() -> None:
                preparing()
                signal.raise_signal(signal.SIGINT)

            previous = signal.signal(signal.SIGINT, signal.default_int_handler)
            self.addCleanup(signal.signal, signal.SIGINT, previous)
            stopper = threading.Timer(0.3, worker.stop)
            stopper.start()
            with mock.patch.object(worker, "_prepare_run", interrupted):
                worker.run()
            stopper.join()
            self.assertFalse(worker._stopping.is_set())

    @staticmethod
    def forced_outcome(handling: str) -> str:
        return ("returned" if handling == "own" else "raised") + " queued"

    def forced_exit(
        self,
        handling: str,
        shape: str,
        timeout: float,
        pauses: tuple[float, ...],
        status: int = 0,
        first: str = "SIGINT",
        then: str = "SIGINT",
    ) -> tuple[float, str]:
        import signal
        import subprocess
        import sys

        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory) / "started"
            worker = subprocess.Popen(
                [
                    sys.executable, "-c", FORCED_WORKER,
                    f"sqlite:///{Path(directory) / 'jobs.db'}", str(marker), handling,
                    shape, str(timeout),
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                deadline = time.monotonic() + 30
                while not marker.exists():
                    self.assertLess(time.monotonic(), deadline)
                    self.assertIsNone(worker.poll())
                    time.sleep(0.01)
                worker.send_signal(getattr(signal, first))
                for pause in pauses:
                    time.sleep(pause)
                    worker.send_signal(getattr(signal, then))
                interrupted = time.monotonic()
                try:
                    printed, errors = worker.communicate(timeout=15)
                except subprocess.TimeoutExpired:
                    self.fail(f"the worker ignored a second Ctrl-C ({handling}, {shape})")
                took = time.monotonic() - interrupted
            finally:
                if worker.poll() is None:
                    worker.kill()
                    worker.communicate(timeout=10)
        self.assertEqual(worker.returncode, status, errors[-2000:])
        return took, printed.strip()

    def test_the_cli_exits_within_its_budget_while_a_job_waits_on_the_default_executor(self):
        errors: list[str] = []
        with tempfile.TemporaryDirectory() as directory:
            took = seconds_to_exit(
                f"sqlite:///{Path(directory) / 'jobs.db'}",
                seconds=8.0,
                count=2,
                timeout=0.3,
                lock=contextlib.nullcontext,
                task="lingering",
                errors=errors,
            )
        self.assertLess(took, 1.25 + PROCESS_EXIT_SECONDS)
        self.assertEqual(errors, [""], errors)

    def test_a_second_run_does_not_inherit_the_jobs_the_first_left_behind(self):
        import threading

        with tempfile.TemporaryDirectory() as directory:
            app = TinyJobs(f"sqlite:///{Path(directory) / 'jobs.db'}")
            self.addCleanup(app.close)
            started = threading.Event()

            @app.task(name="stubborn")
            async def stubborn():
                started.set()
                while True:
                    try:
                        await asyncio.sleep(100)
                    except asyncio.CancelledError:
                        pass

            @app.task(name="quick")
            async def quick():
                return None

            stubborn.enqueue()
            worker = app.worker(
                concurrency=1, lease_seconds=3.0, reap_interval=1.0, shutdown_timeout=0.5,
                scheduler=False, handle_signals=False,
            )
            with self.assertLogs("tinyjobs.worker", "WARNING"):
                first = threading.Thread(target=worker.run, daemon=True)
                first.start()
                self.assertTrue(started.wait(10))
                worker.stop()
                first.join(10)
            job = quick.enqueue()
            failures: list[BaseException] = []

            def again() -> None:
                try:
                    worker.run()
                except BaseException as error:
                    failures.append(error)

            second = threading.Thread(target=again, daemon=True)
            second.start()
            deadline = time.monotonic() + 15
            while app.get(job.id).status is not JobStatus.SUCCESS:
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.05)
            worker.stop()
            second.join(10)
        self.assertFalse(second.is_alive())
        self.assertEqual(failures, [])

    def test_run_refuses_a_running_loop_and_leaves_it_in_place(self):
        with tempfile.TemporaryDirectory() as directory:
            app = TinyJobs(f"sqlite:///{Path(directory) / 'jobs.db'}")
            self.addCleanup(app.close)
            worker = app.worker(scheduler=False)

            async def inside():
                loop = asyncio.get_running_loop()
                with self.assertRaisesRegex(RuntimeError, "running event loop"):
                    worker.run()
                self.assertIs(asyncio.get_event_loop(), loop)

            asyncio.run(inside())
    def test_an_interrupted_run_without_signal_handling_exits_within_its_budget(self):
        import signal
        import subprocess
        import sys

        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory) / "started"
            worker = subprocess.Popen(
                [
                    sys.executable, "-c", INTERRUPTED_WORKER,
                    f"sqlite:///{Path(directory) / 'jobs.db'}", str(marker),
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                deadline = time.monotonic() + 30
                while not marker.exists():
                    self.assertLess(time.monotonic(), deadline)
                    self.assertIsNone(worker.poll())
                    time.sleep(0.01)
                interrupted = time.monotonic()
                worker.send_signal(signal.SIGINT)
                try:
                    _, errors = worker.communicate(timeout=20)
                except subprocess.TimeoutExpired:
                    self.fail("the interrupted worker did not exit")
                took = time.monotonic() - interrupted
            finally:
                if worker.poll() is None:
                    worker.kill()
                    worker.wait(10)
        self.assertEqual(worker.returncode, 0, errors[-2000:])
        self.assertLess(took, 0.5 + 1.25 + PROCESS_EXIT_SECONDS)
    def test_the_cli_exits_within_the_shutdown_timeout_with_its_writes_stuck_on_a_lock(self):
        import sqlite3

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "jobs.db"

            @contextlib.contextmanager
            def locked():
                holder = sqlite3.connect(path, isolation_level=None)
                try:
                    holder.execute("BEGIN EXCLUSIVE")
                    yield
                    holder.execute("ROLLBACK")
                finally:
                    holder.close()

            took = seconds_to_exit(
                f"sqlite:///{path}", seconds=0.6, count=4, timeout=2.0, lock=locked, settle=0.8
            )
        self.assertLess(took, 2.0 + PROCESS_EXIT_SECONDS)

    def test_the_cli_exit_is_not_held_by_a_heartbeat_waiting_on_a_lock(self):
        import sqlite3

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "jobs.db"

            @contextlib.contextmanager
            def locked():
                holder = sqlite3.connect(path, isolation_level=None)
                try:
                    holder.execute("BEGIN EXCLUSIVE")
                    yield
                    holder.execute("ROLLBACK")
                finally:
                    holder.close()

            took = seconds_to_exit(
                f"sqlite:///{path}",
                seconds=1.5,
                count=1,
                timeout=0.0,
                lock=locked,
                options=("--lease", "1.5"),
            )
        self.assertLess(took, 1.5 + 1.25 + PROCESS_EXIT_SECONDS)

    def test_the_cli_exits_within_its_shutdown_timeout_while_a_job_ignores_cancellation(self):
        errors: list[str] = []
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "jobs.db"
            took = seconds_to_exit(
                f"sqlite:///{path}",
                seconds=0.2,
                count=2,
                timeout=2.0,
                lock=contextlib.nullcontext,
                task="stubborn",
                errors=errors,
            )
        self.assertLess(took, 2.0 + PROCESS_EXIT_SECONDS)
        self.assertEqual(errors, [""], errors)

    def test_a_zero_shutdown_timeout_still_releases_async_jobs(self):
        with tempfile.TemporaryDirectory() as directory:
            url = f"sqlite:///{Path(directory) / 'jobs.db'}"
            took = seconds_to_exit(
                url, seconds=30, count=3, timeout=0.0, lock=contextlib.nullcontext, task="nap"
            )
            with TinyJobs(url) as app:
                statuses = [job.status for job in app.jobs().items]
        self.assertLess(took, 1.25 + PROCESS_EXIT_SECONDS)
        self.assertEqual(statuses, [JobStatus.QUEUED] * 3)

    def test_a_zero_shutdown_timeout_records_def_jobs_whose_threads_end(self):
        with tempfile.TemporaryDirectory() as directory:
            url = f"sqlite:///{Path(directory) / 'jobs.db'}"
            took = seconds_to_exit(
                url, seconds=0.5, count=3, timeout=0.0, lock=contextlib.nullcontext
            )
            with TinyJobs(url) as app:
                statuses = [job.status for job in app.jobs().items]
        self.assertLess(took, 0.5 + 1.25 + PROCESS_EXIT_SECONDS)
        self.assertEqual(statuses, [JobStatus.SUCCESS] * 3)


class CancelledClaimTests(WorkerTestCase):
    async def wait_for_status(self, job, status: JobStatus) -> None:
        deadline = time.monotonic() + 5
        while await self.status_of(job) is not status:
            self.assertLess(time.monotonic(), deadline)
            await asyncio.sleep(0.01)

    async def test_a_claim_cancelled_in_flight_hands_its_jobs_back(self):
        import threading

        @self.app.task
        async def noted():
            self.calls.append("ran")

        job = await noted.aenqueue()
        inner = self.app.backend._inner
        entered, proceed = threading.Event(), threading.Event()
        claim_sync = inner._claim_sync

        def held_claim(*args):
            entered.set()
            proceed.wait(5)
            return claim_sync(*args)

        with mock.patch.object(inner, "_claim_sync", held_claim):
            claiming = asyncio.ensure_future(
                self.app.backend.claim(
                    worker_id="w", queues=("default",), limit=1, lease_seconds=60.0
                )
            )
            while not entered.is_set():
                await asyncio.sleep(0.005)
            claiming.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await claiming
            proceed.set()
            await self.wait_for_status(job, JobStatus.QUEUED)
        stored = await self.app.aget(job.id)
        self.assertEqual((stored.attempts, stored.hand_backs), (0, 1))

    async def test_closing_waits_for_the_jobs_a_cancelled_claim_hands_back(self):
        import threading

        @self.app.task
        async def noted():
            self.calls.append("ran")

        await noted.aenqueue()
        backend = self.app.backend
        inner = backend._inner
        entered, proceed = threading.Event(), threading.Event()
        claim_sync, hand_back, close = inner._claim_sync, inner.hand_back, inner.close
        order: list[str] = []

        def held_claim(*args):
            entered.set()
            proceed.wait(5)
            return claim_sync(*args)

        async def slow_hand_back(*args, **kwargs):
            await asyncio.sleep(0.2)
            result = await hand_back(*args, **kwargs)
            order.append("handed back")
            return result

        async def noted_close():
            order.append("closed")
            await close()

        with mock.patch.object(inner, "_claim_sync", held_claim), mock.patch.object(
            inner, "hand_back", slow_hand_back
        ), mock.patch.object(inner, "close", noted_close):
            claiming = asyncio.ensure_future(
                backend.claim(
                    worker_id="w", queues=("default",), limit=1, lease_seconds=60.0
                )
            )
            while not entered.is_set():
                await asyncio.sleep(0.005)
            claiming.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await claiming
            proceed.set()
            await backend.close()
        self.assertEqual(order, ["handed back", "closed"])

    async def test_a_claim_the_worker_gave_up_is_handed_back_before_its_shutdown_ends(self):
        import threading

        @self.app.task
        async def noted():
            self.calls.append("ran")

        job = await noted.aenqueue()
        backend = self.app.backend
        inner = backend._inner
        entered, proceed = threading.Event(), threading.Event()
        claim_sync, hand_back, close = inner._claim_sync, inner.hand_back, inner.close
        order: list[str] = []

        def held_claim(*args):
            entered.set()
            proceed.wait(5)
            return claim_sync(*args)

        async def slow_hand_back(*args, **kwargs):
            await asyncio.sleep(0.2)
            result = await hand_back(*args, **kwargs)
            order.append("handed back")
            return result

        async def noted_close():
            order.append("closed")
            await close()

        worker = self.make_worker(shutdown_timeout=2.0)
        with mock.patch.object(inner, "_claim_sync", held_claim), mock.patch.object(
            inner, "hand_back", slow_hand_back
        ), mock.patch.object(inner, "close", noted_close):
            runner = asyncio.create_task(worker.start())
            while not entered.is_set():
                await asyncio.sleep(0.005)
            stopped = time.monotonic()
            worker.stop()
            await asyncio.wait_for(runner, timeout=5)
            await asyncio.sleep(0.1)
            proceed.set()
            await backend.close()
            closed = time.monotonic() - stopped
        self.assertEqual(order, ["handed back", "closed"])
        self.assertLess(closed, 2.0)
        self.assertEqual(self.calls, [])
        reader = TinyJobs(f"sqlite:///{Path(self.directory.name) / 'jobs.db'}")
        try:
            stored = await reader.aget(job.id)
        finally:
            await reader.aclose()
        self.assertEqual((stored.status, stored.hand_backs), (JobStatus.QUEUED, 1))

    async def test_a_drain_cancelled_while_it_claims_puts_the_job_back(self):
        import threading

        @self.app.task
        async def noted():
            self.calls.append("ran")

        job = await noted.aenqueue()
        inner = self.app.backend._inner
        entered, proceed = threading.Event(), threading.Event()
        claim_sync = inner._claim_sync

        def held_claim(*args):
            entered.set()
            proceed.wait(5)
            return claim_sync(*args)

        with mock.patch.object(inner, "_claim_sync", held_claim):
            draining = asyncio.ensure_future(self.app.adrain())
            while not entered.is_set():
                await asyncio.sleep(0.005)
            draining.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await draining
            proceed.set()
            await self.wait_for_status(job, JobStatus.QUEUED)
        self.assertEqual(self.calls, [])
        self.assertEqual(await self.app.adrain(), 1)
        self.assertEqual(self.calls, ["ran"])

    async def test_a_worker_job_cancelled_before_it_starts_is_released(self):
        @self.app.task
        async def noted():
            self.calls.append("ran")

        job = await noted.aenqueue()
        worker = self.make_worker()
        launch, cancelled = worker._launch, []

        def launch_cancelled(claimed) -> None:
            launch(claimed)
            if not cancelled:
                cancelled.append(claimed.id)
                for task in worker._running:
                    task.cancel()
                worker.stop()

        with mock.patch.object(worker, "_launch", launch_cancelled):
            await asyncio.wait_for(worker.start(), 10)
        self.assertEqual(cancelled, [job.id])
        self.assertEqual(self.calls, [])
        self.assertIs(await self.status_of(job), JobStatus.QUEUED)


class ShutdownTests(WorkerTestCase):
    async def test_in_flight_jobs_finish_during_a_graceful_stop(self):
        @self.app.task
        async def handler():
            await asyncio.sleep(0.3)
            self.calls.append("finished")

        job = await handler.aenqueue()
        worker = self.make_worker(shutdown_timeout=5.0)
        runner = asyncio.create_task(worker.start())
        await asyncio.sleep(0.1)
        worker.stop()
        await asyncio.wait_for(runner, timeout=10)
        self.assertEqual(self.calls, ["finished"])
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)

    async def test_a_claim_the_backend_never_answers_does_not_outlast_the_shutdown_timeout(self):
        await self.app.ready()
        claimed = asyncio.Event()
        given_up: list[bool] = []

        async def stuck(**_):
            claimed.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                given_up.append(True)
                raise

        worker = self.make_worker(shutdown_timeout=0.5)
        with mock.patch.object(self.app.backend, "claim", stuck):
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(claimed.wait(), 5)
            started = time.monotonic()
            worker.stop()
            await asyncio.wait_for(runner, timeout=5)
        self.assertLess(time.monotonic() - started, 1.5)
        self.assertEqual(given_up, [True])

    async def test_a_second_signal_gives_up_a_claim_still_waiting_at_once(self):
        await self.app.ready()
        claimed = asyncio.Event()

        async def stuck(**_):
            claimed.set()
            await asyncio.Event().wait()

        worker = self.make_worker(shutdown_timeout=10.0)
        with mock.patch.object(self.app.backend, "claim", stuck):
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(claimed.wait(), 5)
            started = time.monotonic()
            worker.stop()
            await asyncio.sleep(0.1)
            worker._request_force()
            await asyncio.wait_for(runner, timeout=15)
        self.assertLess(time.monotonic() - started, 2)

    async def test_a_stop_with_the_database_locked_returns_within_the_shutdown_timeout(self):
        import sqlite3

        await self.app.ready()
        running = asyncio.Event()

        @self.app.task
        async def handler():
            running.set()
            await asyncio.sleep(0.3)

        await handler.aenqueue()
        worker = self.make_worker(shutdown_timeout=2.0, handle_signals=False)
        runner = asyncio.create_task(worker.start())
        await asyncio.wait_for(running.wait(), 5)
        holder = sqlite3.connect(Path(self.directory.name) / "jobs.db", isolation_level=None)
        self.addCleanup(holder.close)
        holder.execute("BEGIN EXCLUSIVE")
        try:
            stopped = time.monotonic()
            worker.stop()
            await asyncio.wait_for(asyncio.shield(runner), 15)
            took = time.monotonic() - stopped
        finally:
            holder.execute("ROLLBACK")
            await asyncio.wait_for(runner, 15)
        self.assertLess(took, 2.0 + 0.15)

    async def test_a_write_given_up_at_shutdown_stops_waiting_for_the_locked_database(self):
        import sqlite3

        await self.app.ready()
        running = asyncio.Event()

        @self.app.task
        async def handler():
            running.set()
            await asyncio.sleep(0.3)

        await handler.aenqueue()
        worker = self.make_worker(shutdown_timeout=1.0, handle_signals=False)
        runner = asyncio.create_task(worker.start())
        await asyncio.wait_for(running.wait(), 5)
        holder = sqlite3.connect(Path(self.directory.name) / "jobs.db", isolation_level=None)
        self.addCleanup(holder.close)
        holder.execute("BEGIN EXCLUSIVE")
        executor = self.app.backend._inner._executor
        try:
            worker.stop()
            await asyncio.wait_for(asyncio.shield(runner), 15)
            returned = time.monotonic()
            while not executor.idle and time.monotonic() - returned < 3:
                await asyncio.sleep(0.01)
            idle = time.monotonic() - returned
        finally:
            holder.execute("ROLLBACK")
            await asyncio.wait_for(runner, 15)
        self.assertLess(idle, 0.5)

    async def test_a_forced_stop_leaves_no_give_up_for_the_next_run_of_the_worker(self):
        await self.app.ready()

        @self.app.task
        async def handler():
            self.calls.append("finished")

        claim = self.app.backend.claim
        claimed = asyncio.Event()
        given_up: list[int] = []
        slowed: list[int] = []

        async def stuck(**_):
            claimed.set()
            await asyncio.Event().wait()

        async def slow(**options):
            if not slowed:
                slowed.append(1)
                try:
                    await asyncio.sleep(1.6)
                except asyncio.CancelledError:
                    given_up.append(1)
                    raise
            return await claim(**options)

        worker = self.make_worker(shutdown_timeout=2.0)
        with mock.patch.object(self.app.backend, "claim", stuck):
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(claimed.wait(), 5)
            worker.stop()
            await asyncio.sleep(0.1)
            worker._request_force()
            await asyncio.wait_for(runner, timeout=15)
        job = await handler.aenqueue()
        with mock.patch.object(self.app.backend, "claim", slow):
            runner = asyncio.create_task(worker.start())
            deadline = time.monotonic() + 5
            while not self.calls and time.monotonic() < deadline:
                await asyncio.sleep(0.05)
            worker.stop()
            await asyncio.wait_for(runner, timeout=15)
        self.assertEqual(given_up, [])
        self.assertEqual((await self.app.aget(job.id)).status, JobStatus.SUCCESS)

    async def test_a_claim_answering_during_the_shutdown_timeout_still_runs_its_jobs(self):
        @self.app.task
        async def handler():
            self.calls.append("finished")

        job = await handler.aenqueue()
        claim = self.app.backend.claim
        stopping = asyncio.Event()

        async def slow(**options):
            await stopping.wait()
            await asyncio.sleep(0.2)
            return await claim(**options)

        worker = self.make_worker(shutdown_timeout=5.0)
        with mock.patch.object(self.app.backend, "claim", slow):
            runner = asyncio.create_task(worker.start())
            await asyncio.sleep(0.1)
            worker.stop()
            stopping.set()
            await asyncio.wait_for(runner, timeout=10)
        self.assertEqual(self.calls, ["finished"])
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)

    async def test_a_graceful_stop_keeps_heartbeating_the_jobs_it_waits_for(self):
        @self.app.task
        async def handler():
            await asyncio.sleep(1.5)

        job = await handler.aenqueue()
        beats: list[float] = []
        heartbeat = self.app.backend.heartbeat

        async def counted(*args, **kwargs):
            beats.append(time.monotonic())
            return await heartbeat(*args, **kwargs)

        worker = self.make_worker(lease_seconds=3.0, shutdown_timeout=5.0)
        with mock.patch.object(self.app.backend, "heartbeat", counted):
            runner = asyncio.create_task(worker.start())
            await asyncio.sleep(0.1)
            stopped = time.monotonic()
            worker.stop()
            await asyncio.wait_for(runner, timeout=10)
        self.assertTrue([beat for beat in beats if beat > stopped])
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)

    async def test_a_kept_thread_heartbeat_waits_out_a_lock_taken_after_the_worker_end(self):
        import sqlite3

        @self.app.task
        def handler():
            time.sleep(3.0)

        job = await handler.aenqueue()
        beats: list[object] = []
        heartbeat = self.app.backend.heartbeat

        async def counted(*args, **kwargs):
            try:
                renewed = await heartbeat(*args, **kwargs)
            except Exception as error:
                beats.append(error)
                raise
            beats.append("renewed")
            return renewed

        worker = self.make_worker(lease_seconds=2.0, shutdown_timeout=0.4)
        with mock.patch.object(self.app.backend, "heartbeat", counted):
            runner = asyncio.create_task(worker.start())
            await asyncio.sleep(0.3)
            worker.stop()
            await asyncio.sleep(0.6)
            holder = sqlite3.connect(Path(self.directory.name) / "jobs.db", isolation_level=None)
            try:
                holder.execute("BEGIN EXCLUSIVE")
                await asyncio.sleep(1.2)
                holder.execute("ROLLBACK")
            finally:
                holder.close()
            await asyncio.wait_for(runner, timeout=15)
        self.assertIn("renewed", beats)
        self.assertEqual([beat for beat in beats if beat != "renewed"], [])
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)

    async def test_a_release_that_never_answers_ends_with_the_shutdown_timeout(self):
        @self.app.task
        async def handler():
            await asyncio.sleep(30)

        async def silent(*args, **kwargs):
            await asyncio.Event().wait()

        await handler.aenqueue()
        worker = self.make_worker(shutdown_timeout=0.5)
        with mock.patch.object(self.app.backend, "release", silent):
            runner = asyncio.create_task(worker.start())
            await asyncio.sleep(0.3)
            stopped = time.monotonic()
            worker.stop()
            await asyncio.wait_for(runner, timeout=30)
        self.assertLess(time.monotonic() - stopped, 0.5 + 1.5)

    async def test_a_second_signal_gives_a_release_that_never_answers_a_second(self):
        @self.app.task
        async def handler():
            await asyncio.sleep(30)

        async def silent(*args, **kwargs):
            await asyncio.Event().wait()

        await handler.aenqueue()
        worker = self.make_worker(shutdown_timeout=30.0)
        with mock.patch.object(self.app.backend, "release", silent):
            runner = asyncio.create_task(worker.start())
            await asyncio.sleep(0.3)
            worker.stop()
            await asyncio.sleep(0.1)
            forced = time.monotonic()
            worker._request_force()
            await asyncio.wait_for(runner, timeout=30)
        self.assertLess(time.monotonic() - forced, 1.5)

    async def test_a_job_that_outlives_the_grace_period_returns_to_the_queue(self):
        @self.app.task
        async def handler():
            await asyncio.sleep(10)

        job = await handler.aenqueue()
        worker = self.make_worker(shutdown_timeout=0.2)
        runner = asyncio.create_task(worker.start())
        await asyncio.sleep(0.2)
        worker.stop()
        await asyncio.wait_for(runner, timeout=10)
        self.assertIs(await self.status_of(job), JobStatus.QUEUED)


if __name__ == "__main__":
    unittest.main()


class RefreshAgainstAWorkerTests(WorkerTestCase):
    async def test_arefresh_follows_a_job_all_the_way_to_success(self):
        @self.app.task(store_result=True)
        async def handler(value):
            return value * 2

        job = await handler.aenqueue(21)
        self.assertIs(job.status, JobStatus.QUEUED)

        await self.settle(self.make_worker(), [job])

        await job.arefresh()
        self.assertIs(job.status, JobStatus.SUCCESS)
        self.assertEqual(job.attempts, 1)
        self.assertEqual(job.result(), 42)

    async def test_arefresh_shows_the_attempts_climbing(self):
        @self.app.task(max_attempts=3, retry_base=0.05, retry_jitter=False)
        async def handler():
            raise ConnectionError("nope")

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])

        await job.arefresh()
        self.assertIs(job.status, JobStatus.FAILED)
        self.assertEqual(job.attempts, 3)
        self.assertIn("nope", job.last_error)

    async def test_the_sync_refresh_is_refused_inside_a_loop(self):
        from tinyjobs.exceptions import SynchronousCallInsideEventLoopError

        @self.app.task
        async def handler():
            return None

        job = await handler.aenqueue()
        with self.assertRaises(SynchronousCallInsideEventLoopError) as caught:
            job.refresh()
        self.assertIn("arefresh", str(caught.exception))


class WaitTests(WorkerTestCase):
    async def test_awaited_blocks_until_the_job_is_done_and_yields_the_result(self):
        @self.app.task(store_result=True)
        async def handler(value):
            await asyncio.sleep(0.2)
            return value * 2

        job = await handler.aenqueue(21)
        worker = self.make_worker()
        runner = asyncio.create_task(worker.start())

        settled = await job.awaited(timeout=10)

        self.assertIs(settled, job)
        self.assertIs(job.status, JobStatus.SUCCESS)
        self.assertEqual(job.result(), 42)

        worker.stop()
        await asyncio.wait_for(runner, timeout=10)

    async def test_awaited_returns_on_failure_rather_than_raising(self):
        @self.app.task(max_attempts=1)
        async def handler():
            raise ValueError("boom")

        job = await handler.aenqueue()
        worker = self.make_worker()
        runner = asyncio.create_task(worker.start())

        await job.awaited(timeout=10)

        self.assertIs(job.status, JobStatus.FAILED)
        self.assertIn("boom", job.last_error)
        self.assertIsNone(job.result())

        worker.stop()
        await asyncio.wait_for(runner, timeout=10)

    async def test_awaited_survives_retries_and_reports_the_attempts(self):
        tries = []

        @self.app.task(max_attempts=3, retry_base=0.05, retry_jitter=False,
                       store_result=True)
        async def handler():
            tries.append(1)
            if len(tries) < 3:
                raise ConnectionError("nope")
            return "recovered"

        job = await handler.aenqueue()
        worker = self.make_worker()
        runner = asyncio.create_task(worker.start())

        await job.awaited(timeout=10)

        self.assertIs(job.status, JobStatus.SUCCESS)
        self.assertEqual(job.attempts, 3)
        self.assertEqual(job.result(), "recovered")

        worker.stop()
        await asyncio.wait_for(runner, timeout=10)

    async def test_awaited_times_out_when_nothing_is_consuming(self):
        from tinyjobs.exceptions import WaitTimeout

        @self.app.task
        async def handler():
            return None

        job = await handler.aenqueue()
        with self.assertRaises(WaitTimeout) as caught:
            await job.awaited(timeout=0.3)
        self.assertIn("queued", str(caught.exception))
        self.assertIsInstance(caught.exception, TimeoutError)

    async def test_awaited_returns_at_once_for_an_already_finished_job(self):
        @self.app.task
        async def handler():
            return None

        job = await handler.aenqueue()
        await self.app.acancel(job.id)
        started = time.monotonic()
        await job.awaited(timeout=5)
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertIs(job.status, JobStatus.CANCELLED)

    async def test_the_sync_wait_is_refused_inside_a_loop(self):
        from tinyjobs.exceptions import SynchronousCallInsideEventLoopError

        @self.app.task
        async def handler():
            return None

        job = await handler.aenqueue()
        with self.assertRaises(SynchronousCallInsideEventLoopError) as caught:
            job.wait(timeout=1)
        self.assertIn("awaited", str(caught.exception))


class BackendOutageTests(WorkerTestCase):
    async def test_a_store_that_cannot_record_success_does_not_fail_the_job(self):
        @self.app.task
        def handler():
            self.calls.append("ran")

        job = await handler.aenqueue()
        await self.app.ready()
        backend = self.app.backend
        original = backend.complete

        async def unreachable(*args, **kwargs):
            raise ConnectionError("store unreachable")

        backend.complete = unreachable
        try:
            with self.assertLogs("tinyjobs.worker", "ERROR") as logs:
                await self.run_briefly(self.make_worker(), 0.5)
        finally:
            backend.complete = original
        stored = await self.app.aget(job.id)
        self.assertEqual(self.calls, ["ran"])
        self.assertIs(stored.status, JobStatus.RUNNING)
        self.assertIsNone(stored.last_error)
        self.assertIn("could not record the outcome", "\n".join(logs.output))

    async def flaky_store(self, method: str, failures: int, *, lost_reply: bool = False):
        await self.app.ready()
        backend = self.app.backend
        original = getattr(backend, method)
        calls = []

        async def flaky(*args, **kwargs):
            calls.append(1)
            if len(calls) <= failures:
                if lost_reply:
                    await original(*args, **kwargs)
                raise ConnectionError("store unreachable")
            return await original(*args, **kwargs)

        setattr(backend, method, flaky)
        backend.transient_errors = (ConnectionError,)
        self.addCleanup(vars(backend).pop, "transient_errors", None)
        self.addCleanup(setattr, backend, method, original)
        return calls

    async def test_a_success_survives_an_outage_shorter_than_the_lease(self):
        @self.app.task
        def handler():
            self.calls.append("ran")

        job = await handler.aenqueue()
        calls = await self.flaky_store("complete", 2)
        with self.assertLogs("tinyjobs.worker", "WARNING") as logs:
            await self.settle(self.make_worker(), [job])
        stored = await self.app.aget(job.id)
        self.assertEqual((self.calls, stored.status, stored.attempts), (["ran"], JobStatus.SUCCESS, 1))
        self.assertEqual(len(calls), 3)
        self.assertIn("trying again", "\n".join(logs.output))

    async def test_a_success_whose_reply_was_lost_still_counts_as_recorded(self):
        succeeded = []

        @self.app.task
        def handler():
            return None

        self.app.on_job_success(lambda job, result, duration: succeeded.append(job.id))
        job = await handler.aenqueue()
        await self.flaky_store("complete", 1, lost_reply=True)
        with self.assertLogs("tinyjobs.worker", "INFO") as logs:
            await self.settle(self.make_worker(), [job])
        self.assertEqual((await self.app.aget(job.id)).status, JobStatus.SUCCESS)
        self.assertNotIn("no longer held", "\n".join(logs.output))
        self.assertEqual(succeeded, [job.id])

    async def test_a_failure_survives_an_outage_shorter_than_the_lease(self):
        @self.app.task
        def handler():
            raise ValueError("bad input")

        job = await handler.aenqueue()
        calls = await self.flaky_store("fail", 1)
        await self.settle(self.make_worker(), [job])
        stored = await self.app.aget(job.id)
        self.assertEqual((stored.status, len(calls)), (JobStatus.FAILED, 2))
        self.assertIn("bad input", stored.last_error)

    async def test_an_attempt_cancelled_during_the_outage_is_not_counted_as_recorded(self):
        succeeded = []

        @self.app.task
        def handler():
            return None

        self.app.on_job_success(lambda job, result, duration: succeeded.append(job.id))
        job = await handler.aenqueue()
        await self.app.ready()
        backend = self.app.backend
        original = backend.complete
        calls = []

        async def cancelled_meanwhile(*args, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                await self.app.acancel(job.id)
                raise ConnectionError("store unreachable")
            return await original(*args, **kwargs)

        backend.complete = cancelled_meanwhile
        backend.transient_errors = (ConnectionError,)
        self.addCleanup(vars(backend).pop, "transient_errors", None)
        self.addCleanup(setattr, backend, "complete", original)
        with self.assertLogs("tinyjobs.worker", "WARNING") as logs:
            await self.run_briefly(self.make_worker(), 1.0)
        self.assertEqual(len(calls), 2)
        self.assertEqual(succeeded, [])
        self.assertIn("no longer held", "\n".join(logs.output))

    async def test_an_earlier_attempt_with_the_same_number_is_not_taken_for_this_one(self):
        failures = []

        @self.app.task(max_attempts=1)
        def handler():
            raise ValueError("bad input")

        self.app.on_job_failure(lambda job, error, will_retry: failures.append(job.attempts))
        job = await handler.aenqueue()
        await self.settle(self.make_worker(worker_id="host-a"), [job])
        self.assertTrue(await self.app.aretry(job.id))
        backend = self.app.backend
        original = backend.fail
        calls = []

        async def cancelled_meanwhile(*args, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                await self.app.acancel(job.id)
                raise ConnectionError("store unreachable")
            return await original(*args, **kwargs)

        backend.fail = cancelled_meanwhile
        backend.transient_errors = (ConnectionError,)
        self.addCleanup(vars(backend).pop, "transient_errors", None)
        self.addCleanup(setattr, backend, "fail", original)
        with self.assertLogs("tinyjobs.worker", "WARNING") as logs:
            await self.run_briefly(self.make_worker(worker_id="host-a"), 1.0)
        self.assertEqual((await self.app.aget(job.id)).status, JobStatus.CANCELLED)
        self.assertEqual(failures, [1])
        self.assertIn("no longer held", "\n".join(logs.output))

    async def test_a_recorded_failure_stays_recorded_when_its_retry_has_already_started(self):
        failures, runs = [], []

        @self.app.task(max_attempts=3)
        async def handler():
            runs.append(1)
            if len(runs) == 1:
                raise Retry(in_=0)
            await asyncio.sleep(3)

        self.app.on_job_failure(lambda job, error, will_retry: failures.append(job.attempts))
        await handler.aenqueue()
        await self.flaky_store("fail", 1, lost_reply=True)
        with self.assertLogs("tinyjobs.worker", "INFO") as logs:
            await self.run_briefly(self.make_worker(), 1.0)
        self.assertEqual(failures, [1])
        self.assertNotIn("no longer held", "\n".join(logs.output))
        self.assertEqual(len(runs), 2)

    async def test_a_finished_job_stopped_while_its_outcome_waits_is_not_put_back(self):
        runs = []

        @self.app.task(max_attempts=1)
        def handler():
            runs.append(1)

        job = await handler.aenqueue()
        await self.app.ready()
        backend = self.app.backend
        original = backend.complete
        back = {"at": float("inf")}

        async def flaky(*args, **kwargs):
            if time.monotonic() < back["at"]:
                raise ConnectionError("store unreachable")
            return await original(*args, **kwargs)

        backend.complete = flaky
        backend.transient_errors = (ConnectionError,)
        self.addCleanup(vars(backend).pop, "transient_errors", None)
        self.addCleanup(setattr, backend, "complete", original)
        worker = self.make_worker(shutdown_timeout=1.0)
        runner = asyncio.create_task(worker.start())
        while not runs:
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.05)
        back["at"] = time.monotonic() + 0.9
        with self.assertLogs("tinyjobs.worker", "WARNING") as logs:
            worker.stop()
            await asyncio.wait_for(runner, timeout=10)
        self.assertIn("reaper takes it back", "\n".join(logs.output))
        self.assertIs((await self.app.aget(job.id)).status, JobStatus.RUNNING)
        await self.run_briefly(self.make_worker(), 0.5)
        self.assertEqual(len(runs), 1)

    async def test_a_recorded_job_stopped_inside_a_slow_hook_is_not_reported_unrecorded(self):
        started = []

        @self.app.task
        def handler():
            return None

        async def slow(job, result, duration):
            started.append(1)
            await asyncio.sleep(30)

        self.app.on_job_success(slow)
        job = await handler.aenqueue()
        worker = self.make_worker(shutdown_timeout=0.3)
        runner = asyncio.create_task(worker.start())
        while not started:
            await asyncio.sleep(0.01)
        with self.assertLogs("tinyjobs.worker", "INFO") as logs:
            worker.stop()
            await asyncio.wait_for(runner, timeout=10)
        self.assertIs((await self.app.aget(job.id)).status, JobStatus.SUCCESS)
        self.assertNotIn("while its outcome was being recorded", "\n".join(logs.output))

    async def test_a_history_read_that_fails_once_is_tried_again(self):
        succeeded = []

        @self.app.task
        def handler():
            return None

        self.app.on_job_success(lambda job, result, duration: succeeded.append(job.id))
        job = await handler.aenqueue()
        await self.flaky_store("complete", 1, lost_reply=True)
        backend = self.app.backend
        executions = backend.executions
        reads = []

        async def blip(*args, **kwargs):
            reads.append(1)
            if len(reads) == 1:
                raise ConnectionError("store unreachable")
            return await executions(*args, **kwargs)

        backend.executions = blip
        self.addCleanup(setattr, backend, "executions", executions)
        with self.assertNoLogs("tinyjobs.worker", "ERROR"):
            await self.settle(self.make_worker(), [job])
        self.assertEqual(succeeded, [job.id])

    async def test_the_retry_window_ends_before_the_lease_can_run_out(self):
        @self.app.task
        def handler():
            return None

        await handler.aenqueue()
        await self.app.ready()
        execution = self.app._execution
        real = execution.execute
        windows = []

        async def watched(*args, **kwargs):
            windows.append(kwargs["held_until"]() - time.monotonic())
            return await real(*args, **kwargs)

        execution.execute = watched
        self.addCleanup(vars(execution).pop, "execute", None)
        await self.run_briefly(self.make_worker(lease_seconds=30.0), 0.5)
        self.assertEqual(len(windows), 1)
        self.assertAlmostEqual(windows[0], 30.0, delta=0.5)

    async def test_an_outage_that_began_before_the_job_ended_is_waited_out_only_within_the_lease(self):
        @self.app.task
        async def handler():
            await asyncio.sleep(0.3)

        job = await handler.aenqueue()
        await self.app.ready()
        backend = self.app.backend
        completes = []

        async def unreachable(*args, **kwargs):
            raise ConnectionError("store unreachable")

        async def never_recorded(*args, **kwargs):
            completes.append(time.monotonic())
            raise ConnectionError("store unreachable")

        for method in ("complete", "heartbeat"):
            self.addCleanup(setattr, backend, method, getattr(backend, method))
        backend.complete = never_recorded
        backend.heartbeat = unreachable
        backend.transient_errors = (ConnectionError,)
        self.addCleanup(vars(backend).pop, "transient_errors", None)
        with self.assertLogs("tinyjobs.worker", "ERROR"):
            await self.run_briefly(self.make_worker(lease_seconds=2.0), 4.0)
        self.assertEqual((await self.app.aget(job.id)).status, JobStatus.RUNNING)
        self.assertGreater(len(completes), 1)
        self.assertLess(completes[-1] - completes[0], 2.2)

    async def test_an_error_the_backend_does_not_call_transient_is_not_retried(self):
        @self.app.task
        def handler():
            return None

        job = await handler.aenqueue()
        await self.app.ready()
        backend = self.app.backend
        original = backend.complete
        calls = []

        async def broken(*args, **kwargs):
            calls.append(1)
            raise ValueError("not a connection problem")

        backend.complete = broken
        self.addCleanup(setattr, backend, "complete", original)
        with self.assertLogs("tinyjobs.worker", "ERROR"):
            await self.run_briefly(self.make_worker(), 0.5)
        self.assertEqual(calls, [1])
        self.assertIs((await self.app.aget(job.id)).status, JobStatus.RUNNING)

    async def test_an_outage_longer_than_the_lease_gives_up_and_leaves_it_to_the_reaper(self):
        @self.app.task
        def handler():
            return None

        job = await handler.aenqueue()
        calls = await self.flaky_store("complete", 1000)
        started = time.monotonic()
        with self.assertLogs("tinyjobs.worker", "ERROR") as logs:
            await self.run_briefly(self.make_worker(lease_seconds=3.0), 3.5)
        self.assertLess(time.monotonic() - started, 7)
        self.assertGreater(len(calls), 1)
        self.assertIn("could not record the outcome", "\n".join(logs.output))
        self.assertIs((await self.app.aget(job.id)).status, JobStatus.RUNNING)


class HookTests(WorkerTestCase):
    async def test_start_and_success_see_the_job_the_result_and_the_duration(self):
        seen = []

        @self.app.task
        async def handler(value):
            return value * 2

        @self.app.on_job_start
        def started(job):
            seen.append(("start", job.task, job.attempts))

        @self.app.on_job_success
        async def succeeded(job, result, duration):
            seen.append(("success", result, duration >= 0))

        job = await handler.aenqueue(21)
        await self.settle(self.make_worker(), [job])
        self.assertEqual(
            seen, [("start", handler.name, 1), ("success", 42, True)]
        )

    async def test_failure_says_whether_the_job_will_be_retried(self):
        seen = []

        @self.app.task(max_attempts=2, retry_base=0.01, retry_jitter=False)
        def flaky():
            raise ConnectionError("down")

        @self.app.on_job_failure
        def failed(job, error, will_retry):
            seen.append((job.attempts, type(error).__name__, will_retry))

        job = await flaky.aenqueue()
        await self.settle(self.make_worker(), [job])
        self.assertEqual(
            seen, [(1, "ConnectionError", True), (2, "ConnectionError", False)]
        )

    async def test_a_hook_that_raises_leaves_the_job_alone(self):
        @self.app.task(store_result=True)
        def handler():
            return "done"

        @self.app.on_job_success
        def broken(job, result, duration):
            raise RuntimeError("metrics are down")

        job = await handler.aenqueue()
        with self.assertLogs("tinyjobs.hooks", "ERROR") as logs:
            await self.settle(self.make_worker(), [job])
        self.assertIn("metrics are down", "\n".join(logs.output))
        stored = await self.app.aget(job.id)
        self.assertIs(stored.status, JobStatus.SUCCESS)
        self.assertEqual(stored.result(), "done")

    async def test_hooks_get_a_bound_job(self):
        statuses = []

        @self.app.task
        async def handler():
            return None

        @self.app.on_job_success
        async def succeeded(job, result, duration):
            statuses.append((await job.arefresh()).status)

        job = await handler.aenqueue()
        await self.settle(self.make_worker(), [job])
        self.assertEqual(statuses, [JobStatus.SUCCESS])


    async def test_no_hook_fires_for_an_outcome_the_backend_did_not_record(self):
        seen = []

        @self.app.task
        async def cancelled_meanwhile():
            await self.app.acancel(current_job.get().id)
            return "late"

        @self.app.task
        async def failing_meanwhile():
            await self.app.acancel(current_job.get().id)
            raise ConnectionError("late")

        self.app.on_job_success(lambda job, result, duration: seen.append("success"))
        self.app.on_job_failure(lambda job, error, will_retry: seen.append("failure"))
        jobs = [await cancelled_meanwhile.aenqueue(), await failing_meanwhile.aenqueue()]
        with self.assertLogs("tinyjobs.worker", "WARNING") as logs:
            await self.settle(self.make_worker(), jobs)
        self.assertEqual(seen, [])
        self.assertEqual(
            sum("its outcome was not recorded" in line for line in logs.output), 2
        )
        self.assertNotIn("succeeded", "\n".join(logs.output))
        for job in jobs:
            self.assertIs(await self.status_of(job), JobStatus.CANCELLED)


class HeartbeatTests(WorkerTestCase):
    async def test_the_heartbeat_stops_once_the_app_is_closed(self):
        from unittest import mock

        from tinyjobs.exceptions import AppClosedError

        calls = []

        async def closed(*args, **kwargs):
            calls.append(args)
            raise AppClosedError("closed")

        @self.app.task
        async def slow():
            await asyncio.sleep(2.5)

        job = await slow.aenqueue()
        with mock.patch.object(self.app.backend, "heartbeat", closed):
            await self.settle(self.make_worker(lease_seconds=3.0), [job])
        self.assertEqual(len(calls), 1)

    async def test_a_heartbeat_that_never_answers_is_given_up_before_the_lease_lapses(self):
        from unittest import mock

        calls: list[float] = []

        @self.app.task
        async def slow():
            await asyncio.sleep(4.5)

        job = await slow.aenqueue()
        heartbeat = self.app.backend.heartbeat

        async def silent_once(*args, **kwargs):
            calls.append(time.monotonic())
            if len(calls) == 1:
                await asyncio.Event().wait()
            return await heartbeat(*args, **kwargs)

        worker = self.make_worker(lease_seconds=3.0, reap_interval=0.2, concurrency=1)
        with mock.patch.object(self.app.backend, "heartbeat", silent_once):
            await self.settle(worker, [job])
        self.assertLess(calls[1] - calls[0], 1.6)
        stored = await self.app.aget(job.id)
        self.assertEqual((stored.status, stored.attempts), (JobStatus.SUCCESS, 1))


class StaleHeartbeatTests(WorkerTestCase):
    async def test_a_worker_that_lost_its_job_does_not_keep_the_new_holder_alive(self):
        @self.app.task(max_attempts=3)
        async def slow():
            await asyncio.sleep(4.0)

        job = await slow.aenqueue()
        worker = self.make_worker(lease_seconds=3.0, reap_interval=0.2, concurrency=1)
        runner = asyncio.create_task(worker.start())
        while await self.status_of(job) is not JobStatus.RUNNING:
            await asyncio.sleep(0.02)
        await self.app.acancel(job.id)
        await self.app.aretry(job.id)
        await self.app.backend.claim(
            worker_id="crashed", queues=["default"], limit=1, lease_seconds=1.5
        )
        await asyncio.sleep(2.5)
        holder = (await self.app.aget(job.id)).worker_id
        worker.stop()
        await asyncio.wait_for(runner, timeout=15)
        self.assertNotEqual(holder, "crashed")


class HousekeepingTests(WorkerTestCase):
    async def test_the_worker_prunes_on_its_own(self):
        from tinyjobs.retention import RetentionPolicy

        @self.app.task
        async def handler(value):
            return value

        jobs = [await handler.aenqueue(n) for n in range(6)]
        worker = self.make_worker(
            retention=RetentionPolicy(
                success=0.05, cancelled=0.05, failed=0.05, interval=0.0
            )
        )
        runner = asyncio.create_task(worker.start())
        deadline = time.monotonic() + 20
        remaining = len(jobs)
        while time.monotonic() < deadline:
            await asyncio.sleep(0.1)
            remaining = len((await self.app.ajobs(limit=100)).items)
            if remaining == 0:
                break
        worker.stop()
        await asyncio.wait_for(runner, timeout=10)
        self.assertEqual(remaining, 0)

    async def test_a_sweep_that_reaches_its_cap_goes_on_until_nothing_has_expired(self):
        from tinyjobs.retention import RetentionPolicy

        @self.app.task
        async def handler(value):
            return value

        jobs = [await handler.aenqueue(n) for n in range(12)]
        worker = self.make_worker(
            retention=RetentionPolicy(
                success=1e-9, cancelled=1e-9, failed=1e-9, interval=4.0,
                batch=2, maximum_per_sweep=5,
            )
        )
        runner = asyncio.create_task(worker.start())
        deadline = time.monotonic() + 3.0
        remaining = len(jobs)
        while time.monotonic() < deadline and remaining:
            await asyncio.sleep(0.1)
            remaining = len((await self.app.ajobs(limit=100)).items)
        worker.stop()
        await asyncio.wait_for(runner, timeout=10)
        self.assertEqual(remaining, 0)

    async def test_results_are_dropped_after_their_ttl_and_the_job_stays(self):
        from tinyjobs.retention import KEEP_EVERYTHING

        @self.app.task(store_result=True, result_ttl=0.2)
        async def keeper(value):
            return value

        @self.app.task(store_result=True)
        async def forever(value):
            return value

        kept = await keeper.aenqueue(1)
        held = await forever.aenqueue(2)
        worker = self.make_worker(retention=KEEP_EVERYTHING)
        with mock.patch.object(
            type(worker._retention), "check_interval", property(lambda policy: 0.1)
        ):
            runner = asyncio.create_task(worker.start())
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                await asyncio.sleep(0.1)
                stored = await self.app.aget(kept.id)
                if stored.status is JobStatus.SUCCESS and stored.result_payload is None:
                    break
            worker.stop()
            await asyncio.wait_for(runner, timeout=10)
        self.assertIs(stored.status, JobStatus.SUCCESS)
        self.assertIsNone(stored.result())
        self.assertEqual((await self.app.aget(held.id)).result(), 2)

    async def test_a_capped_sweep_goes_on_until_every_task_is_swept(self):
        from tinyjobs.retention import RetentionPolicy

        @self.app.task(store_result=True, result_ttl=0.2)
        async def busy(value):
            return value

        @self.app.task(store_result=True, result_ttl=0.2)
        async def quiet(value):
            return value

        jobs = [await busy.aenqueue(n) for n in range(12)] + [await quiet.aenqueue(n) for n in range(3)]
        policy = RetentionPolicy(success=0, cancelled=0, failed=0, batch=3, maximum_per_sweep=5)
        worker = self.make_worker(retention=policy)
        with mock.patch.object(
            type(worker._retention), "check_interval", property(lambda policy: 0.1)
        ):
            runner = asyncio.create_task(worker.start())
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                await asyncio.sleep(0.1)
                stored = [await self.app.aget(job.id) for job in jobs]
                if all(
                    job.status is JobStatus.SUCCESS and job.result_payload is None
                    for job in stored
                ):
                    break
            worker.stop()
            await asyncio.wait_for(runner, timeout=10)
        self.assertTrue(all(job.result_payload is None for job in stored))

    async def test_a_task_that_fills_every_batch_does_not_starve_the_others(self):
        from tinyjobs.retention import RetentionPolicy

        @self.app.task(store_result=True, result_ttl=0.2)
        async def busy(value):
            return value

        @self.app.task(store_result=True, result_ttl=0.2)
        async def quiet(value):
            return value

        policy = RetentionPolicy(success=0, cancelled=0, failed=0, batch=3, maximum_per_sweep=5)
        worker = self.make_worker(retention=policy)
        swept = []

        left = {busy.name: 13, quiet.name: 0}

        async def expire_results(task, ttl, now, batch, since=0.0):
            swept.append((task, batch))
            dropped = min(batch, left[task])
            left[task] -= dropped
            return dropped

        await self.app.ready()
        with mock.patch.object(worker._home.backend, "expire_results", expire_results):
            self.assertTrue(await asyncio.wait_for(worker._expire_results(), 5))
        self.assertEqual(
            swept,
            [
                (busy.name, 3), (busy.name, 2),
                (quiet.name, 3), (busy.name, 3), (busy.name, 2),
                (quiet.name, 3), (busy.name, 3), (busy.name, 2),
            ],
        )
        self.assertEqual(left[busy.name], 0)

    async def test_a_task_whose_expiry_fails_sits_out_the_rest_of_the_check(self):
        from tinyjobs.retention import RetentionPolicy

        @self.app.task(store_result=True, result_ttl=0.2)
        async def busy(value):
            return value

        @self.app.task(store_result=True, result_ttl=0.2)
        async def broken(value):
            return value

        policy = RetentionPolicy(success=0, cancelled=0, failed=0, batch=3, maximum_per_sweep=5)
        worker = self.make_worker(retention=policy)
        left = {busy.name: 20}

        async def expire_results(task, ttl, now, batch, since=0.0):
            if task == broken.name:
                raise RuntimeError("statement timeout")
            dropped = min(batch, left[task])
            left[task] -= dropped
            return dropped

        await self.app.ready()
        with mock.patch.object(worker._home.backend, "expire_results", expire_results):
            with self.assertLogs("tinyjobs.worker", level="ERROR") as logs:
                self.assertTrue(await asyncio.wait_for(worker._expire_results(), 5))
        self.assertEqual(
            [r.getMessage() for r in logs.records],
            [f"dropping the results of {broken.name} failed"],
        )
        self.assertEqual(left[busy.name], 0)

    async def test_housekeeping_ends_at_once_with_nothing_to_prune_or_expire(self):
        from tinyjobs.retention import KEEP_EVERYTHING

        worker = self.make_worker(retention=KEEP_EVERYTHING)
        await self.app.ready()
        await asyncio.wait_for(worker._housekeeping_loop(), 1)

    async def test_a_disabled_policy_leaves_everything_alone(self):
        from tinyjobs.retention import KEEP_EVERYTHING

        @self.app.task
        async def handler(value):
            return value

        jobs = [await handler.aenqueue(n) for n in range(4)]
        worker = self.make_worker(retention=KEEP_EVERYTHING)
        await self.settle(worker, jobs)
        self.assertEqual(len((await self.app.ajobs(limit=100)).items), 4)

    async def test_pruning_never_removes_work_still_to_do(self):
        from tinyjobs.retention import RetentionPolicy

        running = asyncio.Event()

        @self.app.task
        async def handler(value):
            running.set()
            await asyncio.sleep(1.0)
            return value

        job = await handler.aenqueue(1)
        queued = await handler.aenqueue(2)
        worker = self.make_worker(
            retention=RetentionPolicy(
                success=1e-9, cancelled=1e-9, failed=1e-9, interval=0.0
            ),
            concurrency=1,
        )
        runner = asyncio.create_task(worker.start())
        await asyncio.wait_for(running.wait(), timeout=10)
        await asyncio.sleep(0.4)

        in_flight = await self.app.aget(job.id)
        waiting = await self.app.aget(queued.id)
        self.assertIsNotNone(in_flight, "a running job was pruned")
        self.assertIs(in_flight.status, JobStatus.RUNNING)
        self.assertIsNotNone(waiting, "a queued job was pruned")
        self.assertIs(waiting.status, JobStatus.QUEUED)

        worker.stop()
        await asyncio.wait_for(runner, timeout=15)


class ShutdownBudgetTests(WorkerTestCase):
    async def test_a_stop_with_a_stuck_claim_and_stuck_jobs_ends_within_the_timeout(self):
        await self.app.ready()
        running = asyncio.Event()

        @self.app.task
        async def endless():
            running.set()
            await asyncio.Event().wait()

        await endless.aenqueue()
        real = self.app.backend.claim
        claims: list[int] = []

        given_up: list[float] = []

        async def stuck_after_the_first(**options):
            claims.append(1)
            if len(claims) == 1:
                return await real(**options)
            try:
                await asyncio.Event().wait()
            finally:
                given_up.append(time.monotonic())

        worker = self.make_worker(shutdown_timeout=4.0, concurrency=2)
        with mock.patch.object(self.app.backend, "claim", stuck_after_the_first):
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(running.wait(), 5)
            while len(claims) < 2:
                await asyncio.sleep(0.02)
            started = time.monotonic()
            worker.stop()
            await asyncio.wait_for(runner, timeout=15)
        self.assertLess(time.monotonic() - started, 4.0 + 0.3)
        self.assertAlmostEqual(given_up[0] - started, 4.0 - 1.0, delta=0.3)

    async def test_unfinished_jobs_are_released_together_in_one_call(self):
        await self.app.ready()
        started = asyncio.Event()

        @self.app.task
        async def endless():
            started.set()
            await asyncio.Event().wait()

        jobs = [await endless.aenqueue() for _ in range(4)]
        backend = self.app.backend
        batches: list[int] = []
        real = backend.release_many

        async def counted(released):
            batches.append(len(released))
            return await real(released)

        worker = self.make_worker(shutdown_timeout=0.5, concurrency=4)
        with mock.patch.object(backend, "release_many", counted):
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(started.wait(), 5)
            while len([job for job in jobs if await self.status_of(job) is JobStatus.RUNNING]) < 4:
                await asyncio.sleep(0.02)
            worker.stop()
            await asyncio.wait_for(runner, timeout=10)
        self.assertEqual(batches, [4])
        self.assertEqual({await self.status_of(job) for job in jobs}, {JobStatus.QUEUED})

    async def test_slow_releases_still_fit_in_the_shutdown_timeout(self):
        await self.app.ready()
        started = asyncio.Event()

        @self.app.task
        async def endless():
            started.set()
            await asyncio.Event().wait()

        jobs = [await endless.aenqueue() for _ in range(4)]
        backend = self.app.backend
        real = backend.release_many

        async def slow(released):
            await asyncio.sleep(1.0)
            return await real(released)

        worker = self.make_worker(shutdown_timeout=6.0, concurrency=4)
        with mock.patch.object(backend, "release_many", slow):
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(started.wait(), 5)
            while len([job for job in jobs if await self.status_of(job) is JobStatus.RUNNING]) < 4:
                await asyncio.sleep(0.02)
            began = time.monotonic()
            worker.stop()
            await asyncio.wait_for(runner, timeout=15)
        self.assertLess(time.monotonic() - began, 6.0 + 0.3)
        self.assertEqual({await self.status_of(job) for job in jobs}, {JobStatus.QUEUED})


    async def test_a_second_signal_says_it_forces_the_stop_rather_than_exiting(self):
        await self.app.ready()
        worker = self.make_worker(shutdown_timeout=1.0)
        runner = asyncio.create_task(worker.start())
        await asyncio.sleep(0.2)
        with self.assertLogs("tinyjobs.worker", "WARNING") as logs:
            worker.stop()
            worker._request_force()
            await asyncio.wait_for(runner, timeout=10)
        printed = "\n".join(logs.output)
        self.assertIn("second signal received; forcing the stop", printed)
        self.assertNotIn("exiting now", printed)

    async def test_a_release_the_backend_refuses_is_reported_with_its_error(self):
        await self.app.ready()
        started = asyncio.Event()

        @self.app.task
        async def endless():
            started.set()
            await asyncio.Event().wait()

        await endless.aenqueue()
        backend = self.app.backend

        async def refused(released):
            raise RuntimeError("disk I/O error")

        worker = self.make_worker(shutdown_timeout=1.0)
        with mock.patch.object(backend, "release_many", refused), self.assertLogs(
            "tinyjobs.worker", "WARNING"
        ) as logs:
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(started.wait(), 5)
            worker.stop()
            await asyncio.wait_for(runner, timeout=15)
        printed = "\n".join(logs.output)
        self.assertIn("could not release job", printed)
        self.assertIn("(disk I/O error); the reaper takes it back", printed)
        self.assertNotIn("did not answer in time", printed)

    async def test_a_release_cut_off_by_the_deadline_is_not_reported_as_failed(self):
        await self.app.ready()
        started = asyncio.Event()

        @self.app.task
        async def endless():
            started.set()
            await asyncio.Event().wait()

        await endless.aenqueue()
        backend = self.app.backend
        real = backend.release_many

        async def slow(released):
            await asyncio.sleep(10.0)
            return await real(released)

        worker = self.make_worker(shutdown_timeout=1.0)
        with mock.patch.object(backend, "release_many", slow), self.assertLogs(
            "tinyjobs.worker", "WARNING"
        ) as logs:
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(started.wait(), 5)
            worker.stop()
            await asyncio.wait_for(runner, timeout=15)
        printed = "\n".join(logs.output)
        self.assertIn("did not answer in time; unless it went through", printed)
        self.assertNotIn("could not release", printed)

class ThreadOutlivingShutdownTests(WorkerTestCase):
    async def test_a_thread_still_running_at_shutdown_keeps_its_lease_and_its_outcome(self):
        await self.app.ready()
        started = asyncio.Event()
        loop = asyncio.get_running_loop()

        @self.app.task
        def blocking():
            loop.call_soon_threadsafe(started.set)
            time.sleep(2.5)
            return "done"

        job = await blocking.aenqueue()
        backend = self.app.backend
        beats: list[float] = []
        real = backend.heartbeat

        async def counted(*args, **kwargs):
            beats.append(time.monotonic())
            return await real(*args, **kwargs)

        worker = self.make_worker(shutdown_timeout=0.3, lease_seconds=1.5)
        with (
            mock.patch.object(backend, "heartbeat", counted),
            self.assertLogs("tinyjobs.worker", "WARNING") as logs,
        ):
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(started.wait(), 5)
            stopped = time.monotonic()
            worker.stop()
            await asyncio.wait_for(runner, timeout=10)
        stored = await self.app.aget(job.id)
        self.assertEqual((stored.status, stored.attempts), (JobStatus.SUCCESS, 1))
        self.assertTrue(any(beat > stopped + 1.0 for beat in beats))
        self.assertTrue(any("cannot be stopped" in line for line in logs.output))
        self.assertFalse(any("releasing" in line for line in logs.output))

    async def test_a_late_thread_gets_only_the_release_window_to_record_its_outcome(self):
        await self.app.ready()
        started = asyncio.Event()
        loop = asyncio.get_running_loop()

        @self.app.task
        def blocking():
            loop.call_soon_threadsafe(started.set)
            time.sleep(1.0)

        await blocking.aenqueue()
        backend = self.app.backend

        async def unreachable(*args, **kwargs):
            raise ConnectionError("store unreachable")

        backend.transient_errors = (ConnectionError,)
        self.addCleanup(vars(backend).pop, "transient_errors", None)
        worker = self.make_worker(shutdown_timeout=2.0, lease_seconds=6.0)
        with (
            mock.patch.object(backend, "complete", unreachable),
            self.assertLogs("tinyjobs.worker", "WARNING"),
        ):
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(started.wait(), 5)
            stopped = time.monotonic()
            worker.stop()
            await asyncio.wait_for(runner, timeout=15)
        self.assertLess(time.monotonic() - stopped, 1.0 + 1.0 + 0.5)

    async def test_a_second_signal_does_not_release_a_job_its_thread_still_runs(self):
        await self.app.ready()
        started = asyncio.Event()
        loop = asyncio.get_running_loop()

        @self.app.task
        def blocking():
            loop.call_soon_threadsafe(started.set)
            time.sleep(1.0)
            return "done"

        job = await blocking.aenqueue()
        worker = self.make_worker(shutdown_timeout=5.0, lease_seconds=3.0)
        runner = asyncio.create_task(worker.start())
        await asyncio.wait_for(started.wait(), 5)
        worker.stop()
        worker._request_force()
        await asyncio.wait_for(runner, timeout=10)
        stored = await self.app.aget(job.id)
        self.assertEqual((stored.status, stored.attempts), (JobStatus.SUCCESS, 1))


class LostLeaseTests(WorkerTestCase):
    async def test_a_lease_the_heartbeat_did_not_renew_is_named_and_no_longer_renewed(self):
        await self.app.ready()

        @self.app.task
        async def slow():
            await asyncio.sleep(2.2)

        job = await slow.aenqueue()
        backend = self.app.backend
        asked: list[list[str]] = []

        async def renews_nothing(job_ids, *args, **kwargs):
            asked.append(list(job_ids))
            return []

        worker = self.make_worker(lease_seconds=3.0)
        with (
            mock.patch.object(backend, "heartbeat", renews_nothing),
            self.assertLogs("tinyjobs.worker", "WARNING") as logs,
        ):
            await self.settle(worker, [job])
        self.assertEqual(asked, [[job.id]])
        self.assertTrue(
            any(f"no longer holds job {job.id}" in line for line in logs.output)
        )

    async def test_a_heartbeat_that_times_out_is_a_warning_not_an_error(self):
        await self.app.ready()

        @self.app.task
        async def slow():
            await asyncio.sleep(4.5)

        job = await slow.aenqueue()
        backend = self.app.backend

        async def silent(*args, **kwargs):
            await asyncio.Event().wait()

        worker = self.make_worker(lease_seconds=3.0)
        with (
            mock.patch.object(backend, "heartbeat", silent),
            self.assertNoLogs("tinyjobs.worker", "ERROR"),
            self.assertLogs("tinyjobs.worker", "WARNING") as logs,
        ):
            await self.settle(worker, [job])
        self.assertTrue(any("got no answer in time" in line for line in logs.output))
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)


def honouring_deadlines(write):
    from tinyjobs.deadlines import left

    async def honoured(*args, **kwargs):
        if left() <= 0:
            raise TimeoutError("the deadline had passed")
        return await write(*args, **kwargs)

    return honoured


class ShutdownOutcomeTests(WorkerTestCase):
    async def test_a_second_signal_keeps_the_outcome_of_a_thread_ending_during_the_wait(self):
        await self.app.ready()
        started = asyncio.Event()
        loop = asyncio.get_running_loop()

        @self.app.task
        def blocking():
            loop.call_soon_threadsafe(started.set)
            time.sleep(2.0)
            return "done"

        job = await blocking.aenqueue()
        backend = self.app.backend
        worker = self.make_worker(shutdown_timeout=6.0, lease_seconds=6.0)
        with (
            mock.patch.object(backend, "complete", honouring_deadlines(backend.complete)),
            mock.patch.object(backend, "executions", honouring_deadlines(backend.executions)),
        ):
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(started.wait(), 5)
            worker.stop()
            await asyncio.sleep(0.2)
            worker._request_force()
            await asyncio.wait_for(runner, timeout=10)
        stored = await self.app.aget(job.id)
        self.assertEqual((stored.status, stored.attempts), (JobStatus.SUCCESS, 1))

    async def test_a_job_behind_a_busy_thread_stays_queued_and_never_runs_here(self):
        await self.app.ready()
        ran: list[str] = []

        @self.app.task(timeout=0.2, max_attempts=1)
        def stuck():
            time.sleep(2.0)

        @self.app.task
        def long():
            time.sleep(2.5)

        @self.app.task(timeout=30)
        def waiting():
            ran.append("waiting")

        first = await stuck.aenqueue()
        await long.aenqueue()
        queued = await waiting.aenqueue()
        worker = self.make_worker(concurrency=2, shutdown_timeout=0.5)
        runner = asyncio.create_task(worker.start())
        deadline = time.monotonic() + 5
        while await self.status_of(first) is not JobStatus.FAILED:
            self.assertLess(time.monotonic(), deadline)
            await asyncio.sleep(0.02)
        await asyncio.sleep(0.3)
        self.assertIs(await self.status_of(queued), JobStatus.QUEUED)
        worker.stop()
        await asyncio.wait_for(runner, timeout=10)
        self.assertEqual(ran, [])
        self.assertIs(await self.status_of(queued), JobStatus.QUEUED)

    async def test_an_outcome_still_being_written_when_the_wait_ends_is_recorded(self):
        await self.app.ready()
        succeeded: list[str] = []
        started = asyncio.Event()

        @self.app.task
        async def quick():
            started.set()

        @self.app.on_job_success
        def noted(job, *args):
            succeeded.append(job.id)

        job = await quick.aenqueue()
        backend = self.app.backend
        real = backend.complete

        async def slow(*args, **kwargs):
            await asyncio.sleep(1.2)
            return await real(*args, **kwargs)

        worker = self.make_worker(shutdown_timeout=2.0)
        with mock.patch.object(backend, "complete", slow):
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(started.wait(), 5)
            worker.stop()
            await asyncio.wait_for(runner, timeout=10)
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)
        self.assertEqual(succeeded, [job.id])

    async def test_an_outcome_whose_answer_is_lost_is_verified_before_the_worker_ends(self):
        await self.app.ready()
        succeeded: list[str] = []
        started = asyncio.Event()

        @self.app.task
        async def quick():
            started.set()

        @self.app.on_job_success
        def noted(job, *args):
            succeeded.append(job.id)

        job = await quick.aenqueue()
        backend = self.app.backend
        real = backend.complete

        async def landed_unanswered(*args, **kwargs):
            from tinyjobs.deadlines import left

            await real(*args, **kwargs)
            await asyncio.sleep(max(0.0, left()))
            raise TimeoutError("the answer was lost")

        worker = self.make_worker(shutdown_timeout=2.0)
        with (
            mock.patch.object(backend, "complete", landed_unanswered),
            mock.patch.object(backend, "executions", honouring_deadlines(backend.executions)),
            self.assertNoLogs("tinyjobs.worker", "ERROR"),
        ):
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(started.wait(), 5)
            worker.stop()
            await asyncio.wait_for(runner, timeout=10)
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)
        self.assertEqual(succeeded, [job.id])

    async def test_a_job_whose_cleanup_ignores_the_stop_is_left_behind_within_the_timeout(self):
        await self.app.ready()
        started = asyncio.Event()

        @self.app.task
        async def stubborn():
            started.set()
            try:
                await asyncio.sleep(30)
            finally:
                await asyncio.shield(asyncio.sleep(10))

        job = await stubborn.aenqueue()
        worker = self.make_worker(shutdown_timeout=1.0)
        with self.assertLogs("tinyjobs.worker", "WARNING") as logs:
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(started.wait(), 5)
            stopped = time.monotonic()
            worker.stop()
            await asyncio.wait_for(runner, timeout=20)
        self.assertLess(time.monotonic() - stopped, 1.0 + 0.5 + 0.5)
        self.assertTrue(any("leaves them behind" in line for line in logs.output))
        self.assertFalse(any("release of" in line for line in logs.output))
        self.assertFalse(any("could not release" in line for line in logs.output))
        self.assertIs(await self.status_of(job), JobStatus.RUNNING)


class ClosedDuringClaimTests(WorkerTestCase):
    async def test_a_claim_failing_as_the_app_closes_stops_the_worker_cleanly(self):
        await self.app.ready()
        backend = self.app.backend

        async def claim(**_):
            self.app._backend = None
            self.app._closed = True
            raise ConnectionResetError("the backend went away mid-claim")

        worker = self.make_worker(concurrency=1, shutdown_timeout=1.0)
        try:
            with (
                mock.patch.object(backend, "claim", claim),
                self.assertLogs("tinyjobs.worker", "INFO") as logs,
            ):
                await asyncio.wait_for(worker.start(), 5)
        finally:
            self.app._backend = backend
            self.app._closed = False
        self.assertTrue(any("is stopping" in line for line in logs.output))


class HeartbeatAnswerTests(WorkerTestCase):
    async def beaten(self, answer, seconds: float = 3.5) -> tuple[int, list[str]]:
        await self.app.ready()

        @self.app.task
        async def slow():
            await asyncio.sleep(seconds)

        job = await slow.aenqueue()
        calls: list[int] = []

        async def answered(*args, **kwargs):
            calls.append(1)
            return answer

        worker = self.make_worker(lease_seconds=3.0)
        with (
            mock.patch.object(self.app.backend, "heartbeat", answered),
            self.assertLogs("tinyjobs.worker", "INFO") as logs,
        ):
            await self.settle(worker, [job])
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)
        return len(calls), logs.output

    async def test_a_heartbeat_answering_a_count_keeps_beating_and_warns_once(self):
        beats, output = await self.beaten(1)
        self.assertGreaterEqual(beats, 2)
        self.assertEqual(sum("rather than the ids" in line for line in output), 1)

    async def test_a_heartbeat_answering_ids_that_are_not_text_loses_no_job(self):
        beats, output = await self.beaten([1, 2])
        self.assertGreaterEqual(beats, 2)
        self.assertFalse(any("no longer holds" in line for line in output))
        self.assertEqual(sum("rather than the ids" in line for line in output), 1)

    async def test_a_heartbeat_slower_than_a_quarter_of_the_lease_still_renews_it(self):
        await self.app.ready()

        @self.app.task
        async def slow():
            await asyncio.sleep(3.5)

        job = await slow.aenqueue()
        backend = self.app.backend
        real = backend.heartbeat
        calls: list[float] = []

        async def slow_link(*args, **kwargs):
            calls.append(time.monotonic())
            await asyncio.sleep(1.4)
            return await real(*args, **kwargs)

        worker = self.make_worker(lease_seconds=3.0)
        with (
            mock.patch.object(backend, "heartbeat", slow_link),
            self.assertNoLogs("tinyjobs.worker", "WARNING"),
        ):
            await self.settle(worker, [job])
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)
        self.assertGreaterEqual(len(calls), 2)


class CutOutcomeTests(WorkerTestCase):
    async def test_an_outcome_cut_while_sqlite_waits_on_a_lock_lands_and_runs_its_hooks(self):
        import sqlite3

        succeeded: list[str] = []

        @self.app.task
        async def quick():
            return 1

        @self.app.on_job_success
        def noted(job, *args):
            succeeded.append(job.id)

        await self.app.ready()
        job = await quick.aenqueue()
        path = str(Path(self.directory.name) / "jobs.db")
        other = sqlite3.connect(path, isolation_level=None)
        self.addCleanup(other.close)
        started = asyncio.Event()
        real = self.app.backend.claim

        async def locked_after_claim(**options):
            jobs = await real(**options)
            if jobs:
                other.execute("BEGIN IMMEDIATE")
                started.set()
            return jobs

        worker = self.make_worker(lease_seconds=1.0, concurrency=1)
        with mock.patch.object(self.app.backend, "claim", locked_after_claim):
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(started.wait(), 5)
            await asyncio.sleep(2.5)
            other.execute("COMMIT")
            deadline = time.monotonic() + 5
            while not succeeded and time.monotonic() < deadline:
                await asyncio.sleep(0.05)
            worker.stop()
            await asyncio.wait_for(runner, timeout=10)
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)
        self.assertEqual(succeeded, [job.id])


class ShutdownReleaseTests(WorkerTestCase):
    async def test_a_thread_returning_while_another_job_ignores_its_cancel_keeps_its_outcome(self):
        await self.app.ready()
        loop = asyncio.get_running_loop()
        started = asyncio.Event()
        stopped = [0.0]

        @self.app.task
        def transfer():
            loop.call_soon_threadsafe(started.set)
            while not stopped[0]:
                time.sleep(0.01)
            time.sleep(max(0.0, stopped[0] + 1.9 - time.monotonic()))
            return "sent"

        @self.app.task
        async def stubborn():
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.shield(asyncio.sleep(1.0))

        kept = await transfer.aenqueue()
        await stubborn.aenqueue()
        backend = self.app.backend
        worker = self.make_worker(concurrency=2, shutdown_timeout=2.0, lease_seconds=30.0)
        with (
            mock.patch.object(backend, "complete", honouring_deadlines(backend.complete)),
            mock.patch.object(backend, "executions", honouring_deadlines(backend.executions)),
        ):
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(started.wait(), 5)
            await asyncio.sleep(0.2)
            stopped[0] = time.monotonic()
            worker.stop()
            await asyncio.wait_for(runner, timeout=15)
        stored = await self.app.aget(kept.id)
        self.assertEqual((stored.status, stored.attempts), (JobStatus.SUCCESS, 1))

    async def test_a_def_job_waiting_for_a_free_thread_gets_its_whole_timeout(self):
        await self.app.ready()
        runs: list[float] = []

        @self.app.task(timeout=0.2)
        def slow():
            time.sleep(1.2)

        @self.app.task(timeout=0.3, max_attempts=1)
        def charge():
            runs.append(time.monotonic())

        await slow.aenqueue()
        await asyncio.sleep(0.01)
        job = await charge.aenqueue()
        await self.settle(self.make_worker(concurrency=1), [job])
        executions = await self.app.backend.executions(job.id)
        self.assertEqual(await self.status_of(job), JobStatus.SUCCESS)
        self.assertEqual(len(runs), 1)
        self.assertEqual([e.status for e in executions], [ExecutionStatus.SUCCESS])

    async def test_a_job_slow_to_cancel_is_no_longer_renewed_once_the_releases_began(self):
        await self.app.ready()
        started = asyncio.Event()

        @self.app.task
        async def endless():
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.shield(asyncio.sleep(1.3))

        job = await endless.aenqueue()
        backend = self.app.backend
        real = backend.heartbeat
        beats: list[tuple[float, list[str]]] = []

        async def counted(job_ids, *args, **kwargs):
            beats.append((time.monotonic(), list(job_ids)))
            return await real(job_ids, *args, **kwargs)

        worker = self.make_worker(shutdown_timeout=6.0, lease_seconds=3.0)
        with mock.patch.object(backend, "heartbeat", counted):
            runner = asyncio.create_task(worker.start())
            await asyncio.wait_for(started.wait(), 5)
            worker.stop()
            releasing = worker._admitting.at
            await asyncio.wait_for(runner, timeout=15)
        self.assertTrue(any(at < releasing and job.id in ids for at, ids in beats))
        self.assertFalse([at for at, ids in beats if at > releasing + 0.05 and job.id in ids])

    async def test_a_stop_asks_the_backend_once_for_a_spare_connection(self):
        await self.app.ready()
        backend = self.app.backend
        asked: list[float] = []

        async def spare():
            asked.append(time.monotonic())

        worker = self.make_worker()
        with mock.patch.object(backend, "spare", spare, create=True):
            runner = asyncio.create_task(worker.start())
            await asyncio.sleep(0.3)
            worker.stop()
            worker.stop()
            await asyncio.wait_for(runner, timeout=10)
        self.assertEqual(len(asked), 1)

    async def test_a_stop_reserves_a_connection_for_each_running_job_until_the_worker_returns(self):
        await self.app.ready()
        backend = self.app.backend
        told: list[tuple[object, int]] = []
        held = asyncio.Event()

        @self.app.task
        async def slow():
            held.set()
            await asyncio.sleep(0.3)

        await slow.aenqueue()
        await slow.aenqueue()
        worker = self.make_worker(concurrency=7)
        reserving = lambda owner, jobs: told.append((owner, jobs)) or 1
        with mock.patch.object(backend, "reserve", reserving, create=True):
            runner = asyncio.create_task(worker.start())
            await held.wait()
            await asyncio.sleep(0.05)
            worker.stop()
            await asyncio.wait_for(runner, 10)
        self.assertEqual(told, [(worker, 2), (worker, -1)])

    async def test_a_stop_outside_a_run_reserves_nothing(self):
        await self.app.ready()
        backend = self.app.backend
        told: list[tuple[object, int]] = []
        early, worker = self.make_worker(concurrency=3), self.make_worker(concurrency=3)
        reserving = lambda owner, jobs: told.append((owner, jobs)) or 1
        with mock.patch.object(backend, "reserve", reserving, create=True):
            early.stop()
            await asyncio.sleep(0.05)
            self.assertEqual(told, [])
            await self.run_briefly(worker, 0.2)
            self.assertEqual(told, [(worker, 0), (worker, -1)])
            worker.stop()
            await asyncio.sleep(0.05)
        self.assertEqual(told, [(worker, 0), (worker, -1)])

    async def test_a_claim_without_an_answer_is_a_warning_not_an_error(self):
        await self.app.ready()
        backend = self.app.backend

        async def unreachable(*args, **kwargs):
            raise ConnectionError("store unreachable")

        backend.transient_errors = (ConnectionError,)
        self.addCleanup(vars(backend).pop, "transient_errors", None)
        with (
            mock.patch.object(backend, "claim", unreachable),
            self.assertNoLogs("tinyjobs.worker", "ERROR"),
            self.assertLogs("tinyjobs.worker", "WARNING") as logs,
        ):
            await self.run_briefly(self.make_worker(), 0.5)
        self.assertTrue(any("claim got no answer in time" in line for line in logs.output))

    async def test_a_heartbeat_whose_first_call_never_answers_is_hedged_by_a_second(self):
        await self.app.ready()

        @self.app.task
        async def slow():
            await asyncio.sleep(2.3)

        job = await slow.aenqueue()
        backend = self.app.backend
        real = backend.heartbeat
        calls: list[float] = []

        async def first_lost(*args, **kwargs):
            calls.append(time.monotonic())
            if len(calls) % 2:
                await asyncio.Event().wait()
            return await real(*args, **kwargs)

        worker = self.make_worker(lease_seconds=3.0)
        with (
            mock.patch.object(backend, "heartbeat", first_lost),
            self.assertNoLogs("tinyjobs.worker", "WARNING"),
        ):
            await self.settle(worker, [job])
        self.assertIs(await self.status_of(job), JobStatus.SUCCESS)
        self.assertGreaterEqual(len(calls), 2)
        self.assertGreater(calls[1] - calls[0], 0.6)
        self.assertLess(calls[1] - calls[0], 1.0)
