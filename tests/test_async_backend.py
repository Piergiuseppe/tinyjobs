from __future__ import annotations

import asyncio
import copy
import threading
import time
import unittest
from contextlib import ExitStack
from dataclasses import replace
from unittest import mock

from tinyjobs import TinyJobs
from tinyjobs.backends import Backend, BaseBackend, Capabilities, register_builtin
from tinyjobs.backends.managed import ManagedBackend
from tinyjobs.exceptions import AppClosedError, SynchronousCallInsideEventLoopError
from tinyjobs.models import Job
from tinyjobs.runtime import LoopRunner
from tinyjobs.status import JobStatus
from tinyjobs.testing import BackendContract

from tests.ram_backend import RamBackend


register_builtin("ram", RamBackend.from_url)


class RamContractTests(BackendContract, unittest.IsolatedAsyncioTestCase):
    independent_clients = False

    async def make_backend(self, clock):
        return RamBackend("ram://", clock=clock)


class NativeAsyncBackendTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.app = TinyJobs("ram://")
        await self.app.ready()

    async def asyncTearDown(self) -> None:
        await self.app.aclose()

    async def test_a_pure_async_backend_satisfies_the_protocol(self):
        self.assertIsInstance(self.app.backend, Backend)

    async def test_claims_run_on_the_apps_loop_and_every_other_call_where_it_was_made(self):
        done = []

        @self.app.task
        async def handler(value):
            done.append(value)
            return value

        threads: dict[str, set[str]] = {}

        def watched(name, method):
            async def called(*args, **kwargs):
                threads.setdefault(name, set()).add(threading.current_thread().name)
                return await method(*args, **kwargs)

            return called

        with ExitStack() as watching:
            for name in ("enqueue", "claim", "complete", "get"):
                watching.enter_context(
                    mock.patch.object(RamBackend, name, watched(name, getattr(RamBackend, name)))
                )
            jobs = [await handler.aenqueue(n) for n in range(5)]
            worker = self.app.worker(concurrency=4, reap_interval=60)
            runner = asyncio.create_task(worker.start())
            for _ in range(200):
                await asyncio.sleep(0.01)
                statuses = [(await self.app.aget(job.id)).status for job in jobs]
                if all(status.is_terminal for status in statuses):
                    break
            worker.stop()
            await asyncio.wait_for(runner, timeout=10)

        here = {threading.current_thread().name}
        self.assertEqual(sorted(done), [0, 1, 2, 3, 4])
        self.assertEqual(threads.pop("claim"), {"tinyjobs-loop"})
        self.assertEqual(threads, {"enqueue": here, "complete": here, "get": here})

    async def test_eager_mode_runs_jobs_on_a_backend_that_cannot_claim_one_by_id(self):
        self.assertFalse(RamBackend.capabilities.claim_by_id)
        app = TinyJobs("ram://", eager=True)
        await app.ready()
        self.addAsyncCleanup(app.aclose)

        ran: list[int] = []

        @app.task
        async def handler(value):
            ran.append(value)

        job = await handler.aenqueue(21)
        self.assertIs(job.status, JobStatus.SUCCESS)
        self.assertEqual(ran, [21])

    async def test_retries_work_against_a_third_party_backend(self):
        tries = []

        @self.app.task(max_attempts=3, retry_base=0.01, retry_jitter=False)
        async def flaky():
            tries.append(1)
            if len(tries) < 3:
                raise ConnectionError("nope")

        job = await flaky.aenqueue()
        worker = self.app.worker(concurrency=2, reap_interval=60)
        runner = asyncio.create_task(worker.start())
        for _ in range(200):
            await asyncio.sleep(0.01)
            if (await self.app.aget(job.id)).status.is_terminal:
                break
        worker.stop()
        await asyncio.wait_for(runner, timeout=10)

        self.assertIs((await self.app.aget(job.id)).status, JobStatus.SUCCESS)
        self.assertEqual(len(tries), 3)


class SyncFacadeTests(unittest.IsolatedAsyncioTestCase):
    async def test_calling_the_sync_api_inside_a_loop_is_refused_clearly(self):
        app = TinyJobs("ram://")

        @app.task
        async def handler():
            return None

        with self.assertRaises(SynchronousCallInsideEventLoopError) as caught:
            handler.enqueue()
        message = str(caught.exception)
        self.assertIn("aenqueue", message)
        self.assertIn("running event loop", message)
        await app.aclose()


class SyncOnlyUsageTests(unittest.TestCase):
    def test_everything_works_from_plain_sync_code(self):
        app = TinyJobs("ram://")

        @app.task
        async def handler(value):
            return value

        job = handler.enqueue(1)
        self.assertIs(app.get(job.id).status, JobStatus.QUEUED)
        self.assertEqual(len(app.jobs(limit=10).items), 1)
        self.assertTrue(app.cancel(job.id))
        self.assertIs(app.get(job.id).status, JobStatus.CANCELLED)
        app.close()



class ThirdPartyRetentionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.app = TinyJobs("ram://")
        await self.app.ready()

    async def asyncTearDown(self) -> None:
        await self.app.aclose()

    async def test_a_plugin_can_implement_its_own_pruning(self):
        from tinyjobs.retention import RetentionPolicy

        @self.app.task
        async def handler(value):
            return value

        job = await handler.aenqueue(1)
        claimed = await self.app.backend.claim(
            worker_id="w", queues=("default",), limit=1, lease_seconds=60
        )
        await self.app.backend.complete(claimed[0], None)
        self.app.backend._jobs[job.id] = replace(
            self.app.backend._jobs[job.id], finished_at=100.0
        )

        removed = await self.app.apurge(
            RetentionPolicy(success=10.0, cancelled=0, failed=0, interval=0.0)
        )
        self.assertEqual(removed, 1)
        self.assertIsNone(await self.app.aget(job.id))

    async def test_counts_come_from_the_plugin(self):
        @self.app.task
        async def handler(value):
            return value

        await handler.aenqueue(1)
        await handler.aenqueue(2)
        self.assertEqual(await self.app.acounts(), {"queued": 2})


class Releasing:
    capabilities = Capabilities()

    def __init__(self) -> None:
        self.released: list[tuple[Job, float]] = []

    async def release(self, job: Job, delay: float = 0.0) -> bool:
        self.released.append((job, delay))
        return True


class HandBackFallbackTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_base_backend_without_hand_back_releases_instead(self):
        class Legacy(RamBackend):
            hand_back = BaseBackend.hand_back

        backend = Legacy("legacy://")
        await backend.enqueue(Job("id", "task", b"", "json", "default", JobStatus.QUEUED))
        claimed = (
            await backend.claim(
                worker_id="w", queues=["default"], limit=1, lease_seconds=60.0
            )
        )[0]
        self.assertTrue(await backend.hand_back(claimed, 5.0))
        stored = await backend.get("id")
        self.assertEqual(
            (stored.status, stored.attempts, stored.hand_backs), (JobStatus.QUEUED, 1, 0)
        )

    async def test_a_plugin_without_hand_back_is_released_instead(self):
        plugin = Releasing()
        runner = LoopRunner()
        job = Job("id", "task", b"", "json", "default", JobStatus.RUNNING)
        try:
            self.assertTrue(await ManagedBackend(plugin, runner).hand_back(job, 5.0))
        finally:
            runner.close()
        self.assertEqual(plugin.released, [(job, 5.0)])


class ClaimHandBackTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_given_up_claim_hands_back_until_its_callers_end_and_names_what_failed(self):
        from tinyjobs import deadlines

        class Timed(Releasing):
            def __init__(self) -> None:
                super().__init__()
                self.left: list[float] = []

            async def release(self, job: Job, delay: float = 0.0) -> bool:
                self.left.append(deadlines.left())
                if job.id == "broken":
                    raise OSError("gone")
                return await super().release(job, delay)

        plugin = Timed()
        runner = LoopRunner()
        jobs = [
            Job(name, "task", b"", "json", "default", JobStatus.RUNNING)
            for name in ("kept", "broken")
        ]
        try:
            wrapper = ManagedBackend(plugin, runner)
            with deadlines.until(time.monotonic() - 1):
                with self.assertLogs("tinyjobs.backend", "WARNING") as logs:
                    end = deadlines.Deadline(time.monotonic() + 30)
                    await wrapper._hand_back_all(jobs, end)
        finally:
            runner.close()
        self.assertEqual(plugin.released, [(jobs[0], 0.0)])
        self.assertTrue(all(20 < left <= 30 for left in plugin.left))
        self.assertIn("broken", logs.output[0])
        self.assertIn("gone", logs.output[0])

    async def test_a_cancelled_hand_back_still_names_the_jobs_that_failed(self):
        handing = asyncio.Event()

        class Stuck(Releasing):
            async def release(self, job: Job, delay: float = 0.0) -> bool:
                if job.id == "broken":
                    raise OSError("gone")
                handing.set()
                await asyncio.sleep(60)
                return True

        runner = LoopRunner()
        jobs = [
            Job(name, "task", b"", "json", "default", JobStatus.RUNNING)
            for name in ("broken", "stuck")
        ]
        try:
            wrapper = ManagedBackend(Stuck(), runner)
            with self.assertLogs("tinyjobs.backend", "WARNING") as logs:
                task = asyncio.ensure_future(wrapper._hand_back_all(jobs, None))
                await asyncio.wait_for(handing.wait(), 5)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
        finally:
            runner.close()
        self.assertEqual(len(logs.output), 2)
        self.assertIn("stuck", logs.output[0])
        self.assertIn("cancelled", logs.output[0])
        self.assertIn("broken", logs.output[1])
        self.assertIn("gone", logs.output[1])


class GivenUpClaimCloseTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_slow_hand_back_holds_neither_close_nor_the_loop(self):
        for loop_bound in (True, False):
            with self.subTest(loop_bound=loop_bound):
                await self.closes_at_once(loop_bound)

    async def closes_at_once(self, loop_bound: bool) -> None:
        from tinyjobs import deadlines

        caller = asyncio.current_task()
        loop = asyncio.get_running_loop()
        job = Job("id", "task", b"", "json", "default", JobStatus.RUNNING)
        handing = threading.Event()

        class Sleepy(Releasing):
            capabilities = Capabilities(loop_bound=loop_bound)

            async def claim(self, **_) -> list[Job]:
                await asyncio.sleep(0.3)
                loop.call_soon_threadsafe(caller.cancel)
                return [job]

            async def hand_back(self, job: Job, delay: float = 0.0) -> bool:
                handing.set()
                await asyncio.sleep(60)
                return True

            async def close(self) -> None:
                return None

        runner = LoopRunner()
        wrapper = ManagedBackend(Sleepy(), runner)
        try:
            with self.assertRaises(asyncio.CancelledError):
                with deadlines.until(time.monotonic() + 0.2):
                    await wrapper.claim(
                        worker_id="w", queues=["default"], limit=1, lease_seconds=60
                    )
            caller.uncancel()
            self.assertTrue(await asyncio.to_thread(handing.wait, 5))
            started = time.monotonic()
            await asyncio.wait_for(wrapper.close(), 15)
            self.assertLess(time.monotonic() - started, 1.0)
        finally:
            started = time.monotonic()
            with self.assertLogs("tinyjobs.backend", "WARNING") as logs:
                await asyncio.to_thread(runner.close)
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertIn("id", logs.output[0])
        self.assertIn("cancelled", logs.output[0])


class ManagedBackendTests(unittest.TestCase):
    def test_a_half_built_wrapper_has_no_attributes_to_forward(self):
        with self.assertRaises(AttributeError):
            ManagedBackend.__new__(ManagedBackend).anything

    def test_a_heartbeat_is_told_which_worker_holds_the_jobs(self):
        beats = []

        class Aware(Releasing):
            async def heartbeat(self, job_ids, lease_seconds, worker_id=None):
                beats.append((list(job_ids), lease_seconds, worker_id))

        class KeywordOnly(Releasing):
            async def heartbeat(self, job_ids, lease_seconds, *, worker_id=None):
                beats.append((list(job_ids), lease_seconds, worker_id))

        runner = LoopRunner()
        try:
            for plugin in (Aware(), KeywordOnly()):
                wrapper = ManagedBackend(plugin, runner)
                runner.run(lambda: wrapper.heartbeat(["a"], 30.0, worker_id="w"))
        finally:
            runner.close()
        self.assertEqual(
            beats,
            [(["a"], 30.0, "w"), (["a"], 30.0, "w")],
        )

    def test_calls_that_fail_or_are_refused_leave_nothing_counted(self):
        class Broken(Releasing):
            def cancel(self, job_id):
                raise RuntimeError("broken")

            async def close(self):
                return None

        runner = LoopRunner()
        try:
            wrapper = ManagedBackend(Broken(), runner)
            with self.assertRaises(RuntimeError):
                runner.run(lambda: wrapper.cancel("id"))
            self.assertEqual(wrapper._active, 0)
            runner.run(lambda: wrapper.close())
            with self.assertRaises(AppClosedError):
                runner.run(lambda: wrapper.cancel("id"))
            self.assertEqual(wrapper._active, 0)
        finally:
            runner.close()

    def test_a_wrapper_can_be_copied(self):
        runner = LoopRunner()
        try:
            wrapper = ManagedBackend(Releasing(), runner)
            self.assertIs(copy.copy(wrapper).capabilities, wrapper.capabilities)
        finally:
            runner.close()


if __name__ == "__main__":
    unittest.main()
