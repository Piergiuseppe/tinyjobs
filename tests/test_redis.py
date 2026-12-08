from __future__ import annotations

import asyncio
import json
import math
import os
import signal
import sys
import time
import unittest
import uuid
from contextlib import suppress
from unittest import mock

import tinyjobs.clock
from tinyjobs import JobStatus, TinyJobs
from tinyjobs.exceptions import AppClosedError, ConfigurationError, NewerStoreError
from tinyjobs.limits import Limit
from tinyjobs.runtime import run_on
from tinyjobs.status import ExecutionStatus
from tinyjobs.testing import BackendContract
from tinyjobs.testing.contract import ERROR, START, make_job
from tests.support import (
    LoopBoundAppCases,
    Untouched,
    fork_without_warning,
    later_by,
    revealed,
    skewed,
)

REDIS_URL = os.environ.get("TINYJOBS_REDIS_URL")

try:
    from redis.exceptions import ConnectionError as RedisConnectionError

    from tinyjobs.backends.redis import RedisBackend
except ImportError:
    RedisBackend = None


@unittest.skipUnless(REDIS_URL, "set TINYJOBS_REDIS_URL to run the redis tests")
@unittest.skipIf(RedisBackend is None, "pip install 'tinyjobs[redis]' to run the redis tests")
class RedisContractTests(BackendContract, unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.prefix = f"tinyjobs-test-{uuid.uuid4().hex}"

    async def make_backend(self, clock):
        return RedisBackend.from_url(REDIS_URL, prefix=self.prefix, clock=clock)

    async def asyncTearDown(self) -> None:
        client = self.backend._client
        keys = [key async for key in client.scan_iter(match=f"{{{self.prefix}}}:*", count=10_000)]
        if keys:
            await client.delete(*keys)
        await super().asyncTearDown()

    async def test_steps_whose_job_an_older_release_deleted_go_at_the_next_sweep(self):
        from tinyjobs.retention import RetentionPolicy

        gone, kept = await self.claimed_one(), await self.claimed_one()
        for job in (gone, kept):
            await self.backend.start_step(job, "fetch")
        client = self.backend._client
        await client.delete(f"{{{self.prefix}}}:job:{gone.id}")
        self.clock.advance(1)

        await self.backend.purge(RetentionPolicy(success=60.0), self.clock.now())

        left = await client.exists(f"{{{self.prefix}}}:steps:{gone.id}")
        tracked = await client.zrange(f"{{{self.prefix}}}:stepped", 0, -1)
        self.assertEqual((left, tracked), (0, [kept.id.encode()]))
        self.assertEqual(await self.step_names(kept), ["fetch"])

    async def test_a_job_sent_under_an_id_whose_steps_were_left_behind_starts_without_them(self):
        job = await self.claimed_one()
        await self.backend.start_step(job, "fetch")
        await self.backend.save_step(job, "fetch", b"1", True)
        await self.backend._client.delete(f"{{{self.prefix}}}:job:{job.id}")

        await self.backend.enqueue(make_job(id=job.id))

        self.assertEqual(await self.backend.steps(job.id), [])

    async def test_a_purge_with_retention_off_still_drops_the_steps_left_behind(self):
        from tinyjobs.retention import KEEP_EVERYTHING

        job = await self.claimed_one()
        await self.backend.start_step(job, "fetch")
        client = self.backend._client
        await client.delete(f"{{{self.prefix}}}:job:{job.id}")
        self.clock.advance(1)

        removed = await self.backend.purge(KEEP_EVERYTHING, self.clock.now())

        self.assertIsNone(removed)
        self.assertEqual(await client.exists(f"{{{self.prefix}}}:steps:{job.id}"), 0)

    async def test_a_sweep_looks_at_no_more_steps_than_it_would_prune_jobs(self):
        from tinyjobs.backends.redis import backend
        from tinyjobs.retention import RetentionPolicy

        client = self.backend._client
        for _ in range(3):
            job = await self.claimed_one()
            await self.backend.start_step(job, "fetch")
            await client.delete(f"{{{self.prefix}}}:job:{job.id}")
        self.clock.advance(1)

        with mock.patch.object(backend, "SWEEP_BATCH", 1):
            await self.backend.purge(
                RetentionPolicy(success=60.0, maximum_per_sweep=2), self.clock.now()
            )

        self.assertEqual(await client.zcard(f"{{{self.prefix}}}:stepped"), 1)

    async def test_a_claim_whose_answer_was_lost_hands_its_jobs_back_as_never_claimed(self):
        real = self.backend._scripts.run

        async def lost(name, *arguments, **options):
            answer = await real(name, *arguments, **options)
            if name in ("claim", "claim_job"):
                raise RedisConnectionError("the answer was lost")
            return answer

        for claiming in (self.claim_any, self.claim_by_id):
            with self.subTest(claiming=claiming.__name__):
                job = await self.enqueue(run_at=START - 1)
                with mock.patch.object(self.backend._scripts, "run", lost):
                    with self.assertRaises(RedisConnectionError):
                        await claiming(job)
                self.assertIs((await self.stored(job)).status, JobStatus.RUNNING)
                self.backend._swept = -math.inf
                [again] = await self.claim()
                self.assertEqual(again.id, job.id)
                self.assertEqual((again.attempts, again.hand_backs, again.claims), (1, 0, 2))
                self.assertEqual([e.claim for e in await self.backend.executions(job.id)], [2])
                self.assertTrue(await self.backend.complete(again, None))

    async def test_closing_hands_back_the_jobs_of_a_claim_whose_answer_was_lost(self):
        job = await self.enqueue(run_at=START - 1)
        other = RedisBackend.from_url(REDIS_URL, prefix=self.prefix, clock=self.backend._clock)
        real = other._scripts.run

        async def lost(name, *arguments, **options):
            answer = await real(name, *arguments, **options)
            if name == "claim":
                raise RedisConnectionError("the answer was lost")
            return answer

        with mock.patch.object(other._scripts, "run", lost):
            with self.assertRaises(RedisConnectionError):
                await other.claim(
                    worker_id="w", queues=["default"], limit=1, lease_seconds=60
                )
        self.assertIs((await self.stored(job)).status, JobStatus.RUNNING)
        await other.close()
        self.assertIs((await self.stored(job)).status, JobStatus.QUEUED)

    async def test_a_claim_answers_without_its_token(self):
        await self.enqueue(run_at=START - 1)
        now = await self.backend._now()
        [blob] = await self.backend._scripts.run(
            "claim", now, "worker", str(now + 60), 1, "a-token", 1, "default"
        )
        names = [item.partition(b"=")[0] for item in blob.partition(b"\n")[0].split(b",")]
        self.assertNotIn(b"claim_token", names)
        self.assertIn(b"claims", names)

    async def test_a_script_the_server_lost_is_loaded_again_and_run_once(self):
        job = await self.enqueue(run_at=START - 1)
        script = self.backend._scripts._scripts["cancel"]
        real = script.sha
        script.sha = "0" * 40
        self.assertTrue(await self.backend.cancel(job.id))
        self.assertEqual(script.sha, real)
        self.assertIs((await self.stored(job)).status, JobStatus.CANCELLED)

    async def test_a_script_call_given_up_before_its_answer_leaves_no_answer_behind(self):
        job = await self.enqueue(run_at=START - 1)
        scripts = self.backend._scripts

        async def unanswered(connection, name, stamp, arguments):
            await connection.send_command(
                "EVALSHA", scripts._scripts[name].sha, 1, scripts._root, stamp, *arguments
            )
            await asyncio.sleep(10)

        with mock.patch.object(scripts, "_sent", unanswered):
            calling = asyncio.ensure_future(self.backend.cancel(job.id))
            await asyncio.sleep(0.2)
            calling.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await calling
        for _ in range(5):
            self.assertIs((await self.stored(job)).status, JobStatus.CANCELLED)
            self.assertFalse(await self.backend.cancel(job.id))

    async def test_a_claim_given_up_by_its_caller_hands_its_jobs_back_as_never_claimed(self):
        real = self.backend._scripts.run

        async def unanswered(name, *arguments, **options):
            answer = await real(name, *arguments, **options)
            if name in ("claim", "claim_job"):
                await asyncio.sleep(10)
            return answer

        for claiming in (self.claim_any, self.claim_by_id):
            with self.subTest(claiming=claiming.__name__):
                job = await self.enqueue(run_at=START - 1)
                with mock.patch.object(self.backend._scripts, "run", unanswered):
                    with self.assertRaises(TimeoutError):
                        await asyncio.wait_for(claiming(job), 0.2)
                self.assertIs((await self.stored(job)).status, JobStatus.RUNNING)
                self.backend._swept = -math.inf
                [again] = await self.claim()
                self.assertEqual((again.id, again.attempts, again.hand_backs), (job.id, 1, 0))
                self.assertTrue(await self.backend.complete(again, None))

    async def test_a_call_on_a_connection_the_server_reset_fails_as_a_connection_error(self):
        job = await self.enqueue()
        pool = self.backend._client.connection_pool
        connections = list(pool._available_connections)
        self.assertTrue(connections)
        for connection in connections:
            connection._writer.transport.abort()
        await asyncio.sleep(0.05)
        with mock.patch.object(pool, "ensure_connection", mock.AsyncMock()):
            with self.assertRaises(RedisConnectionError):
                await self.backend.get(job.id)
        self.assertEqual((await self.backend.get(job.id)).id, job.id)

    async def test_a_call_after_the_server_reset_idle_connections_answers_or_fails_cleanly(self):
        job = await self.enqueue()
        pool = self.backend._client.connection_pool
        connections = list(pool._available_connections)
        for connection in connections:
            connection._writer.transport.abort()
        await asyncio.sleep(0.05)

        answers = await asyncio.gather(self.backend.get(job.id), return_exceptions=True)
        again = await self.backend.get(job.id)

        self.assertIsInstance(answers[0], (type(again), RedisConnectionError))
        self.assertEqual(again.id, job.id)

    async def test_jobs_that_leave_running_leave_no_claim_behind(self):
        jobs = [await self.enqueue(run_at=START - 1, max_attempts=3) for _ in range(5)]
        claimed = {job.id: job for job in await self.claim(limit=5)}
        first, second, third, fourth, fifth = (claimed[job.id] for job in jobs)
        client = self.backend._client
        tokens = self.backend._keys("claim_tokens")
        self.assertEqual(await client.zcard(tokens), 5)
        self.assertTrue(await self.backend.complete(first, None))
        self.assertTrue(await self.backend.fail(second, ERROR, None))
        self.assertTrue(await self.backend.release(third))
        self.assertTrue(await self.backend.hand_back(fourth))
        self.assertTrue(await self.backend.fail(fifth, ERROR, START + 5))
        left = [key async for key in client.scan_iter(match=self.backend._keys("claim", "*"))]
        self.assertEqual(left, [])
        self.assertEqual(await client.zcard(tokens), 0)
        for job in jobs:
            stored = await client.hgetall(self.backend._keys("job", job.id))
            self.assertNotIn(b"claim_token", stored)

    async def claim_any(self, job):
        return await self.claim()

    async def claim_by_id(self, job):
        return await self.backend.claim_job(job.id, worker_id="worker-a", lease_seconds=60.0)

    async def test_a_retried_job_takes_its_dedup_key_over_from_a_vanished_holder(self):
        failed = await self.claimed_one(dedup_key="invoice:1")
        await self.backend.fail(failed, ERROR, None)
        await self.backend._client.set(self.backend._keys("dedup", "invoice:1"), "ghost")
        self.assertTrue(await self.backend.requeue(failed.id))
        self.assertEqual((await self.enqueue(dedup_key="invoice:1")).id, failed.id)

    async def test_a_job_retried_before_any_claim_is_due_from_when_it_was_sent(self):
        job = await self.enqueue(run_at=START + 3600, created_at=START)
        self.assertTrue(await self.backend.cancel(job.id))
        self.clock.advance(10)
        self.assertTrue(await self.backend.requeue(job.id))
        self.assertEqual((await self.stored(job)).run_at, START)
        self.assertEqual(len(await self.claim()), 1)

    async def test_a_store_written_by_0_6_is_moved_past_what_0_6_accepts(self):
        from tinyjobs.backends.redis.backend import SCHEMA_VERSION

        version = self.backend._keys("schema_version")
        await self.backend._client.set(version, 1)
        await self.backend.setup()
        self.assertEqual(int(await self.backend._client.get(version)), SCHEMA_VERSION)

    async def test_a_store_from_a_newer_release_is_refused_and_left_alone(self):
        from tinyjobs.backends.redis.backend import SCHEMA_VERSION

        version = self.backend._keys("schema_version")
        since = self.backend._keys("compatible_since")
        await self.backend._client.set(version, SCHEMA_VERSION + 1)
        await self.backend._client.set(since, SCHEMA_VERSION + 1)
        with self.assertRaisesRegex(NewerStoreError, "newer than this tinyjobs"):
            await self.backend.setup()
        await self.backend._client.delete(since)
        with self.assertRaisesRegex(NewerStoreError, "newer than this tinyjobs"):
            await self.backend.setup()
        self.assertEqual(
            int(await self.backend._client.get(version)), SCHEMA_VERSION + 1
        )

    async def test_a_newer_store_that_says_this_release_works_on_it_is_used_as_it_is(self):
        from tinyjobs.backends.redis.backend import COMPATIBLE_SINCE, SCHEMA_VERSION

        client = self.backend._client
        version = self.backend._keys("schema_version")
        since = self.backend._keys("compatible_since")
        self.assertEqual(int(await client.get(since)), COMPATIBLE_SINCE)
        await client.set(version, SCHEMA_VERSION + 1)
        beside = await self.open()
        self.assertEqual(
            (int(await client.get(version)), int(await client.get(since))),
            (SCHEMA_VERSION + 1, COMPATIBLE_SINCE),
        )
        job = await beside.enqueue(make_job())
        self.assertEqual([claimed.id for claimed in await self.claim()], [job.id])

    async def test_a_job_stored_before_claims_existed_keeps_its_history(self):
        claimed = await self.claimed_one()
        await self.backend.fail(claimed, ERROR, None)
        await self.backend._client.hdel(self.backend._keys("job", claimed.id), "claims")
        self.assertTrue(await self.backend.requeue(claimed.id))
        again = (await self.claim())[0]
        self.assertTrue(await self.backend.complete(again, None))
        history = [(e.attempt, e.status) for e in await self.backend.executions(claimed.id)]
        self.assertEqual(
            history, [(1, ExecutionStatus.FAILED), (1, ExecutionStatus.SUCCESS)]
        )

    async def legacy(self, job_id: str, executions: dict[int, tuple[str, float]]) -> None:
        client = self.backend._client
        await client.hdel(self.backend._keys("job", job_id), "claims")
        hash = self.backend._keys("executions", job_id)
        await client.delete(hash)
        for attempt, (status, started_at) in executions.items():
            await client.hset(
                hash,
                attempt,
                json.dumps(
                    {"status": status, "worker_id": "old", "started_at": started_at}
                ),
            )

    async def test_a_job_retried_before_claims_existed_keeps_every_row_in_order(self):
        claimed = await self.claimed_one(max_attempts=2)
        await self.backend.fail(claimed, ERROR, None)
        self.assertTrue(await self.backend.requeue(claimed.id))
        await self.legacy(claimed.id, {1: ("failed", 30.0), 2: ("failed", 20.0)})
        again = (await self.claim())[0]
        self.assertEqual(again.claims, 3)
        self.assertTrue(await self.backend.complete(again, None))
        history = [
            (e.attempt, e.status, e.started_at)
            for e in await self.backend.executions(claimed.id)
        ]
        self.assertEqual(
            history,
            [
                (2, ExecutionStatus.FAILED, 20.0),
                (1, ExecutionStatus.FAILED, 30.0),
                (1, ExecutionStatus.SUCCESS, history[2][2]),
            ],
        )

    async def test_history_written_before_claims_existed_reads_in_order_at_once(self):
        claimed = await self.claimed_one(max_attempts=3)
        await self.backend.fail(claimed, ERROR, None)
        await self.legacy(claimed.id, {1: ("failed", 30.0), 2: ("failed", 20.0)})
        history = [e.started_at for e in await self.backend.executions(claimed.id)]
        self.assertEqual(history, [20.0, 30.0])
        await self.legacy(claimed.id, {1: ("failed", 30.0), 2: ("failed", 20.0)})
        stored = await self.backend.get(claimed.id)
        self.assertEqual(stored.claims, 2)
        await self.legacy(claimed.id, {1: ("failed", 30.0), 2: ("failed", 20.0)})
        listed = (await self.backend.list(limit=10)).items
        self.assertEqual([job.claims for job in listed if job.id == claimed.id], [2])

    async def test_history_that_started_together_keeps_its_field_order(self):
        claimed = await self.claimed_one(max_attempts=5)
        await self.backend.fail(claimed, ERROR, None)
        await self.legacy(
            claimed.id, {number: ("failed", 5.0) for number in (5, 4, 3, 2, 1)}
        )
        history = [e.attempt for e in await self.backend.executions(claimed.id)]
        self.assertEqual(history, [1, 2, 3, 4, 5])

    async def test_a_job_running_before_claims_existed_is_reaped_as_lost(self):
        claimed = await self.claimed_one(max_attempts=3)
        await self.legacy(
            claimed.id, {2: ("failed", 40.0), 1: ("running", 50.0)}
        )
        self.clock.advance(61)
        self.assertEqual(await self.backend.reap_expired(), 1)
        history = [(e.attempt, e.status) for e in await self.backend.executions(claimed.id)]
        self.assertEqual(
            history, [(2, ExecutionStatus.FAILED), (1, ExecutionStatus.LOST)]
        )
        self.assertEqual((await self.stored(claimed)).claims, 2)

    async def a_store_holding_jobs(self, task: str = "tests.noop") -> dict:
        client = self.backend._client
        counts = await client.hgetall(self.backend._keys("counts"))
        return {
            "held": await self.held_lines(task),
            "held_due": await client.zcard(self.backend._keys("held_due", "default")),
            "index": await client.zcard(self.backend._keys("index", "status", "held")),
            "counts": sorted(
                field.decode() for field in counts if field.decode().endswith("\theld")
            ),
            "running_tasks": {
                name.decode(): int(count)
                for name, count in (
                    await client.hgetall(self.backend._keys("running_tasks"))
                ).items()
            },
        }

    async def test_held_jobs_leave_no_index_behind_once_admitted_and_finished(self):
        limits = {"tests.noop": Limit(concurrency=1)}
        jobs = [await self.enqueue(run_at=float(index)) for index in range(3)]
        [running] = await self.limited(**limits)
        self.assertEqual(
            await self.a_store_holding_jobs(),
            {
                "held": {"default": 2},
                "held_due": 2,
                "index": 2,
                "counts": ["default\theld"],
                "running_tasks": {"tests.noop": 1},
            },
        )
        finished = []
        for _ in jobs:
            self.assertTrue(await self.backend.complete(running, None))
            finished.append(running.id)
            admitted = await self.limited(**limits)
            running = admitted[0] if admitted else running
        self.assertEqual(finished, [job.id for job in jobs])
        self.assertEqual(
            await self.a_store_holding_jobs(),
            {"held": {}, "held_due": 0, "index": 0, "counts": [], "running_tasks": {}},
        )
        self.assertEqual((await self.backend.stats(self.clock.now())).queued_tasks, {})

    async def test_a_held_job_keeps_its_dedup_key_until_it_finishes(self):
        limits = {"tests.noop": Limit(concurrency=1)}
        await self.enqueue()
        held = await self.enqueue(run_at=1.0, dedup_key="invoice:1")
        await self.limited(**limits)
        self.assertEqual(await self.statuses(held), [JobStatus.HELD])
        self.assertEqual((await self.enqueue(dedup_key="invoice:1")).id, held.id)
        taken = await self.backend.claim_job(held.id, worker_id="worker-b", lease_seconds=60.0)
        self.assertEqual(taken.id, held.id)
        self.assertEqual(
            await self.a_store_holding_jobs(),
            {
                "held": {},
                "held_due": 0,
                "index": 0,
                "counts": [],
                "running_tasks": {"tests.noop": 2},
            },
        )
        self.assertTrue(await self.backend.complete(taken, None))
        self.assertNotEqual((await self.enqueue(dedup_key="invoice:1")).id, held.id)

    async def keyspace(self) -> dict:
        client = self.backend._client
        stored = {}
        async for name in client.scan_iter(match=self.backend._keys("*"), count=10_000):
            kind = (await client.type(name)).decode()
            if kind == "hash":
                value = await client.hgetall(name)
            elif kind == "zset":
                value = await client.zrange(name, 0, -1, withscores=True)
            elif kind == "set":
                value = await client.smembers(name)
            else:
                value = await client.get(name)
            stored[name.decode().split(":", 1)[1]] = value
        return stored

    async def test_a_claim_without_limits_is_the_claim_it_always_was(self):
        jobs = [
            make_job(task=f"tests.task{index % 3}", queue=("default", "mail")[index % 2],
                     priority=index % 4, run_at=float(index))
            for index in range(10)
        ]
        delayed = make_job(task="tests.task0", priority=3, run_at=START + 5)
        await self.backend.enqueue_many([*jobs, delayed])
        self.clock.advance(10)
        before = await self.keyspace()
        claimed = await self.claim(limit=5, queues=("default", "mail"))
        after = await self.keyspace()
        order = sorted([*jobs, delayed], key=lambda job: (-job.priority, job.run_at, job.id))
        taken, left = order[:5], order[5:]
        self.assertEqual([job.id for job in claimed], [job.id for job in taken])
        self.assertEqual({job.status for job in claimed}, {JobStatus.RUNNING})
        touched = {name for name in before.keys() | after.keys() if before.get(name) != after.get(name)}
        self.assertEqual(
            touched,
            {f"job:{job.id}" for job in taken}
            | {f"executions:{job.id}" for job in taken}
            | {
                "ready:default", "ready:mail", "waiting:default", "queued:default",
                "queued:mail", "leases", "claim_tokens", "index:status:queued",
                "index:status:running", "counts", "queued_tasks", "running_tasks",
            },
        )
        self.assertFalse(
            [name for name in after if name.split(":", 1)[0] in ("held", "held_queues", "held_due", "limit")]
        )
        for queue in ("default", "mail"):
            self.assertEqual(
                [member.decode().split("|", 1)[1] for member, _ in after[f"ready:{queue}"]],
                [job.id for job in left if job.queue == queue],
            )
        self.assertNotIn("waiting:default", after)
        self.assertEqual(
            {member.decode() for member, _ in after["index:status:running"]},
            {job.id for job in taken},
        )

        def tally(group, field):
            counted = {}
            for job in group:
                name = field(job)
                counted[name] = counted.get(name, 0) + 1
            return {name.encode(): str(count).encode() for name, count in counted.items()}

        self.assertEqual(
            after["counts"],
            tally(left, lambda job: f"{job.queue}\tqueued") | tally(taken, lambda job: f"{job.queue}\trunning"),
        )
        self.assertEqual(after["queued_tasks"], tally(left, lambda job: job.task))
        self.assertEqual(after["running_tasks"], tally(taken, lambda job: job.task))

    async def test_names_holding_a_separator_keep_their_held_lines_apart(self):
        for first, first_queue, second, second_queue in (
            ("tests.a:b", "c", "tests.a", "b:c"),
            ("tests.t\tb", "e", "tests.t", "b\te"),
        ):
            with self.subTest(first=first, second_queue=second_queue):
                await self.held_apart(first, first_queue, second, second_queue)

    async def held_apart(self, first, first_queue, second, second_queue):
        limits = {first: Limit(concurrency=1), second: Limit(concurrency=1)}
        for task, queue in ((first, first_queue), (second, second_queue)):
            await self.enqueue(task=task, queue=queue, run_at=0.0)
            await self.enqueue(task=task, queue=queue, run_at=1.0)
        running = await self.limited(queues=(first_queue, second_queue), **limits)
        self.assertEqual(sorted(job.task for job in running), sorted([first, second]))
        self.assertEqual(await self.held_lines(first), {first_queue: 1})
        self.assertEqual(await self.held_lines(second), {second_queue: 1})
        self.assertTrue(await self.backend.complete(next(job for job in running if job.task == second), None))
        self.assertEqual(await self.limited(queues=(first_queue,), **limits), [])
        [admitted] = await self.limited(queues=(second_queue,), **limits)
        self.assertEqual((admitted.task, admitted.queue), (second, second_queue))
        self.assertEqual(await self.backend.release_held(tasks=(second,)), 0)
        self.assertEqual(await self.held_lines(first), {first_queue: 1})
        self.assertEqual(await self.backend.release_held(tasks=(first,)), 1)
        self.assertEqual(await self.held_lines(first), {})

    async def zrange_calls(self) -> int:
        stats = await self.backend._client.info("commandstats")
        return stats.get("cmdstat_zrange", {}).get("calls", 0)

    async def test_a_short_read_that_held_jobs_makes_one_slice(self):
        limits = {"tests.noop": Limit(concurrency=1)}
        await self.enqueue(run_at=0.0)
        await self.limited(**limits)
        for index in range(3):
            await self.enqueue(run_at=1.0 + index)
        before = await self.zrange_calls()
        self.assertEqual(await self.limited(limit=10, **limits), [])
        self.assertEqual(await self.zrange_calls() - before, 1)
        self.assertEqual((await self.backend.counts_by_status())["held"], 3)

    async def test_a_stale_head_of_a_held_line_is_dropped_and_the_line_read_on(self):
        limits = {"tests.noop": Limit(concurrency=1)}
        running = await self.enqueue(run_at=0.0)
        held = await self.enqueue(run_at=1.0)
        await self.limited(**limits)
        client = self.backend._client
        line = self.held_line("tests.noop", "default")
        gone, moved = make_job(), await self.enqueue(task="tests.other", run_at=0.5)
        await client.zadd(line, {f"{0:020.6f}|{gone.id}": -9, f"{0.5:020.6f}|{moved.id}": -8})
        await client.zadd(self.backend._keys("held_due", "default"), {gone.id: 0.0})
        self.assertTrue(await self.backend.complete(await self.stored(running), None))
        self.assertEqual([job.id for job in await self.limited(**limits)], [moved.id, held.id])
        self.assertEqual(await client.zrange(line, 0, -1), [])
        self.assertEqual(await self.held_lines("tests.noop"), {})
        self.assertEqual(
            await client.zrange(self.backend._keys("held_due", "default"), 0, -1), []
        )
        self.assertEqual(await self.statuses(moved), [JobStatus.RUNNING])

    async def test_one_reap_pass_a_minute_writes_running_tasks_back_from_the_running_jobs(self):
        await self.backend.enqueue_many([make_job(task=("tests.a", "tests.b")[index % 2]) for index in range(3)])
        await self.claim(limit=3, lease_seconds=3600.0)
        counter = self.backend._keys("running_tasks")
        exact = {"tests.a": 2, "tests.b": 1}

        async def corrupt():
            await self.backend._client.delete(counter)
            await self.backend._client.hset(counter, mapping={"tests.a": 5, "tests.gone": 2})

        await corrupt()
        self.assertEqual(await self.backend.reap_expired(), 0)
        self.assertEqual((await self.a_store_holding_jobs())["running_tasks"], exact)
        await corrupt()
        self.clock.advance(59)
        self.assertEqual(await (await self.open()).reap_expired(), 0)
        self.assertEqual(
            (await self.a_store_holding_jobs())["running_tasks"], {"tests.a": 5, "tests.gone": 2}
        )
        self.clock.advance(1)
        self.assertEqual(await self.backend.reap_expired(), 0)
        self.assertEqual((await self.a_store_holding_jobs())["running_tasks"], exact)

    async def test_one_claim_reads_four_slices_past_the_jobs_it_holds(self):
        limits = {"tests.noop": Limit(concurrency=1)}
        running = await self.enqueue(run_at=0.0)
        await self.limited(limit=4, **limits)
        flood = [await self.enqueue(run_at=1.0 + index, priority=5) for index in range(12)]
        other = await self.enqueue(task="tests.mail", run_at=100.0)
        later = await self.enqueue(task="tests.mail", run_at=101.0)
        claimed = await self.limited(limit=4, **limits)
        self.assertEqual([job.id for job in claimed], [other.id, later.id])
        self.assertEqual(await self.statuses(*flood), [JobStatus.HELD] * len(flood))
        self.assertEqual(await self.statuses(running), [JobStatus.RUNNING])

    def held_line(self, task: str, queue: str) -> str:
        return self.backend._keys("held", f"{len(task.encode())}:{task}:{queue}")

    async def held_lines(self, task: str) -> dict[str, int]:
        client = self.backend._client
        queues = await client.smembers(self.backend._keys("held_queues", task))
        return {
            queue.decode(): await client.zcard(self.held_line(task, queue.decode()))
            for queue in queues
        }

    async def test_releasing_held_jobs_empties_their_lines_in_batches_and_keeps_the_rest(self):
        from tinyjobs.backends.redis.backend import RELEASE_BATCH

        limits = {"tests.noop": Limit(concurrency=1), "tests.mail": Limit(concurrency=1)}
        await self.backend.enqueue_many(
            [make_job(run_at=float(index)) for index in range(RELEASE_BATCH + 6)]
        )
        kept = [await self.enqueue(task="tests.mail", run_at=float(index)) for index in range(3)]
        await self.limited(limit=RELEASE_BATCH, **limits)
        stale = make_job(task="tests.noop")
        await self.backend._client.zadd(
            self.held_line("tests.noop", "default"), {f"{0:020.6f}|{stale.id}": -9}
        )
        self.assertEqual((await self.backend.counts_by_status())["held"], RELEASE_BATCH + 7)
        self.assertEqual(await self.held_lines("tests.noop"), {"default": RELEASE_BATCH + 6})
        self.assertEqual(await self.backend.release_held(tasks=()), 0)
        released = await self.backend.release_held(tasks=("tests.noop", "tests.other"))
        self.assertEqual(released, RELEASE_BATCH + 5)
        self.assertEqual(await self.held_lines("tests.noop"), {})
        self.assertEqual(await self.held_lines("tests.mail"), {"default": 2})
        self.assertEqual(await self.statuses(*kept[1:]), [JobStatus.HELD, JobStatus.HELD])
        self.assertEqual(
            (await self.backend.stats(self.clock.now())).queued_tasks,
            {"tests.noop": RELEASE_BATCH + 5, "tests.mail": 2},
        )
        claimed = await self.claim(limit=3)
        self.assertEqual([job.run_at for job in claimed], [1.0, 2.0, 3.0])
        self.assertEqual(await self.backend.release_held(tasks=("tests.mail",)), 2)
        holding = await self.a_store_holding_jobs("tests.mail")
        self.assertEqual((holding["held"], holding["held_due"], holding["index"]), ({}, 0, 0))

    async def test_a_released_held_job_keeps_its_dedup_key(self):
        limits = {"tests.noop": Limit(concurrency=1)}
        await self.enqueue()
        held = await self.enqueue(run_at=1.0, dedup_key="invoice:1")
        await self.limited(**limits)
        self.assertEqual(await self.backend.release_held(tasks=("tests.noop",)), 1)
        self.assertEqual(await self.statuses(held), [JobStatus.QUEUED])
        self.assertEqual((await self.enqueue(dedup_key="invoice:1")).id, held.id)

    async def test_a_held_job_of_one_queue_is_not_hidden_by_the_held_jobs_of_another(self):
        limits = {"tests.noop": Limit(concurrency=1)}
        running = await self.enqueue(queue="a", run_at=0.0)
        await self.backend.enqueue_many(
            [make_job(queue="a", run_at=1.0 + index) for index in range(60)]
        )
        late = await self.enqueue(queue="b", run_at=100.0)
        [first] = await self.limited(queues=("a",), limit=100, **limits)
        self.assertEqual(first.id, running.id)
        self.assertEqual(await self.limited(queues=("b",), **limits), [])
        self.assertEqual(await self.held_lines("tests.noop"), {"a": 60, "b": 1})
        self.assertTrue(await self.backend.complete(first, None))
        fresh = await self.enqueue(queue="b", run_at=200.0)
        self.assertEqual([job.id for job in await self.limited(queues=("b",), **limits)], [late.id])
        self.assertEqual(await self.statuses(fresh), [JobStatus.HELD])

    async def test_a_held_job_passed_over_in_one_slice_is_read_again_in_the_next(self):
        limits = {"tests.noop": Limit(concurrency=1), "tests.video": Limit(concurrency=1)}
        await self.enqueue(run_at=0.0)
        await self.enqueue(task="tests.video", run_at=0.0)
        video = await self.enqueue(task="tests.video", run_at=1.0)
        running = await self.limited(**limits)
        self.assertEqual(await self.statuses(video), [JobStatus.HELD])
        await self.backend.complete(next(job for job in running if job.task == "tests.video"), None)
        flood = [await self.enqueue(run_at=2.0 + index, priority=9) for index in range(2)]
        self.assertEqual([job.id for job in await self.limited(limit=2, **limits)], [video.id])
        self.assertEqual(await self.statuses(*flood), [JobStatus.HELD, JobStatus.HELD])

    async def test_a_rate_limit_stamps_the_start_with_the_claim_time(self):
        await self.enqueue()
        self.clock.advance(5)
        await self.limited(**{"tests.noop": Limit(interval=10.0)})
        last_at = await self.backend._client.hget(self.backend._keys("limit", "tests.noop"), "last_at")
        self.assertEqual(float(last_at), START + 5)

    async def test_running_tasks_follows_a_cancel_a_reap_and_the_sweep_of_a_lost_claim(self):
        limits = {"tests.noop": Limit(concurrency=2)}
        real = self.backend._scripts.run

        async def lost(name, *arguments, **options):
            await real(name, *arguments, **options)
            raise RedisConnectionError("the answer was lost")

        async def cancel(job):
            [running] = await self.limited(**limits)
            self.assertTrue(await self.backend.cancel(running.id))

        async def reap(job):
            await self.limited(**limits)
            self.assertEqual(await self.reap_after_the_lease(), 1)

        async def sweep(job):
            with mock.patch.object(self.backend._scripts, "run", lost):
                with self.assertRaises(RedisConnectionError):
                    await self.limited(**limits)
            self.assertIs((await self.stored(job)).status, JobStatus.RUNNING)
            self.assertEqual(
                (await self.a_store_holding_jobs())["running_tasks"], {"tests.noop": 1}
            )
            self.backend._swept = -math.inf
            await self.backend._laid()
            self.assertIs((await self.stored(job)).status, JobStatus.QUEUED)

        for way in (cancel, reap, sweep):
            with self.subTest(way=way.__name__):
                job = await self.enqueue(run_at=START - 1)
                await way(job)
                self.assertEqual((await self.a_store_holding_jobs())["running_tasks"], {})
                await self.backend.cancel(job.id)

    async def test_a_store_written_by_0_14_is_moved_to_the_version_that_knows_held(self):
        jobs = [make_job(task=("tests.noop", "tests.mail")[index % 3 == 0]) for index in range(6)]
        await self.backend.enqueue_many(jobs)
        running = await self.claim(limit=4)
        client = self.backend._client
        counter = self.backend._keys("running_tasks")
        await client.delete(counter)
        await client.hset(counter, "tests.gone", 7)
        version = self.backend._keys("schema_version")
        await client.set(version, 2)
        await self.backend.setup()
        self.assertEqual(int(await client.get(version)), 5)
        tasks = [job.task for job in running]
        self.assertEqual(
            (await self.a_store_holding_jobs())["running_tasks"],
            {task: tasks.count(task) for task in set(tasks)},
        )
        await self.backend.setup()
        for job in running:
            self.assertTrue(await self.backend.complete(job, None))
        self.assertEqual((await self.a_store_holding_jobs())["running_tasks"], {})


SKEWED_HOST = """
import os, sys, time, types
import tinyjobs.clock
real = time.time
tinyjobs.clock.time = types.SimpleNamespace(
    time=lambda: real() + float(sys.argv[3]), monotonic=time.monotonic
)
import redis
from tinyjobs import TinyJobs
url, prefix = sys.argv[1], sys.argv[2]
app = TinyJobs(url, prefix=prefix)
marks = redis.Redis.from_url(url)

@app.task(name="mark")
def mark(value):
    time.sleep(0.2)
    marks.rpush("{" + prefix + "}:ran", f"{value}:skewed")

print("ready", flush=True)
app.worker(concurrency=4, poll_maximum=0.05, lease_seconds=5.0, reap_interval=0.2).run()
app.close()
"""


@unittest.skipUnless(REDIS_URL, "set TINYJOBS_REDIS_URL to run the redis tests")
@unittest.skipIf(RedisBackend is None, "pip install 'tinyjobs[redis]' to run the redis tests")
class RedisClockTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.prefix = f"tinyjobs-test-{uuid.uuid4().hex}"
        self.opened: list = []

    async def asyncTearDown(self) -> None:
        if not self.opened:
            await self.open()
        for backend in self.opened:
            with suppress(Exception):
                await delete_prefix(backend._client, self.prefix)
        for backend in self.opened:
            await backend.close()

    async def open(self, clock=None, url: str = REDIS_URL):
        backend = RedisBackend.from_url(url, prefix=self.prefix, clock=clock)
        self.opened.append(backend)
        await backend.setup()
        return backend

    async def server_time(self, backend) -> float:
        seconds, microseconds = await backend._client.time()
        return seconds + microseconds / 1_000_000

    async def counted_reads(self, backend) -> list:
        reads: list = []
        original = backend._time

        async def counted(connection):
            reads.append(1)
            return await original(connection)

        backend._time = counted
        return reads

    async def test_a_host_whose_clock_runs_an_hour_ahead_leaves_live_leases_alone(self):
        here = await self.open()
        now = await self.server_time(here)
        job = await here.enqueue(make_job(run_at=now - 1.0, created_at=now - 1.0))
        [claimed] = await here.claim(
            worker_id="here", queues=["default"], limit=1, lease_seconds=30.0
        )
        self.assertEqual(claimed.id, job.id)
        with skewed(3600.0):
            ahead = await self.open()
            self.assertEqual(await ahead.reap_expired(), 0)
        self.assertEqual((await here.get(job.id)).status, JobStatus.RUNNING)

    async def test_a_host_whose_clock_runs_behind_still_claims_jobs_that_are_due(self):
        with skewed(600.0):
            ahead = await self.open()
            job = await ahead.enqueue(make_job(run_at=ahead._clock.now() + 1.0))
        await asyncio.sleep(1.5)
        with skewed(-600.0):
            behind = await self.open()
            claimed = await behind.claim(
                worker_id="behind", queues=["default"], limit=1, lease_seconds=30.0
            )
        self.assertEqual([job.id for job in claimed], [job.id])

    async def test_every_host_stamps_times_from_the_redis_clock(self):
        for skew in (-7200.0, 0.0, 7200.0):
            with skewed(skew):
                backend = await self.open()
                await backend.enqueue(make_job(run_at=0.0))
                [claimed] = await backend.claim(
                    worker_id=f"w{skew}", queues=["default"], limit=1, lease_seconds=30.0
                )
                now = backend._clock.now()
            server = await self.server_time(backend)
            self.assertAlmostEqual(claimed.lease_expires_at, server + 30.0, delta=2.0)
            self.assertAlmostEqual(now, server, delta=2.0)

    async def test_a_step_of_the_local_clock_moves_nothing_even_before_the_next_call(self):
        app = TinyJobs(REDIS_URL, prefix=self.prefix)
        self.addAsyncCleanup(app.aclose)

        @app.task(name="noted")
        def noted() -> None:
            return None

        await app.ready()
        self.opened.append(await self.open())
        for step in (3600.0, -3600.0):
            with skewed(step):
                job = await noted.with_options(delay=60).aenqueue()
            server = await self.server_time(self.opened[0])
            self.assertAlmostEqual(job.run_at, server + 60.0, delta=2.0)
            self.assertAlmostEqual(job.created_at, server, delta=2.0)

    async def test_a_step_while_the_clock_is_read_leaves_no_error_behind(self):
        backend = await self.open()
        original = backend._time
        stepped = []

        async def stepping(connection):
            reply = await original(connection)
            stepped.append(skewed(3600.0))
            stepped[-1].__enter__()
            return reply

        backend._time = stepping
        backend._clock.forget()
        try:
            await backend.reap_expired()
            now = backend._clock.now()
        finally:
            for step in stepped:
                step.__exit__(None, None, None)
        backend._time = original
        self.assertEqual(len(stepped), 1)
        self.assertAlmostEqual(now, await self.server_time(backend), delta=1.0)

    async def test_a_slow_reading_does_not_replace_a_good_one(self):
        backend = await self.open()
        original = backend._time

        async def slow(connection):
            reply = await original(connection)
            await asyncio.sleep(1.0)
            return reply

        backend._time = slow
        backend._clock.forget()
        await backend.reap_expired()
        backend._time = original
        self.assertAlmostEqual(
            backend._clock.now(), await self.server_time(backend), delta=0.3
        )

    async def test_a_slow_reading_is_not_retried_on_every_call(self):
        backend = await self.open()
        original = backend._time

        async def slow(connection):
            reply = await original(connection)
            await asyncio.sleep(0.6)
            return reply

        backend._time = slow
        backend._clock.forget()
        await backend.reap_expired()
        reads = await self.counted_reads(backend)
        await backend.reap_expired()
        await backend.reap_expired()
        self.assertEqual(reads, [])

    async def slow_reads(self, backend) -> list:
        reads: list = []
        original = backend._time

        async def slow(connection):
            reads.append(1)
            await asyncio.sleep(1.0)
            return await original(connection)

        backend._time = slow
        return reads

    async def test_an_old_clock_is_read_again_beside_the_call_that_found_it_old(self):
        from tinyjobs.backends.redis import backend as module
        from tinyjobs.clock import FOLLOW_SECONDS

        backend = await self.open()
        reads = await self.slow_reads(backend)
        await backend.reap_expired()
        self.assertEqual(reads, [])
        with later_by(FOLLOW_SECONDS + 1, module):
            started = time.monotonic()
            await backend.reap_expired()
            self.assertLess(time.monotonic() - started, 0.5)
            await backend._refreshing
            self.assertFalse(backend._clock.due())
        self.assertEqual(reads, [1])

    async def test_a_clock_left_unread_for_too_long_is_read_before_the_call_goes_on(self):
        from tinyjobs.backends.redis import backend as module
        from tinyjobs.clock import FOLLOW_SECONDS

        backend = await self.open()
        reads = await self.slow_reads(backend)
        with later_by(2 * FOLLOW_SECONDS + 1, module):
            started = time.monotonic()
            await backend.reap_expired()
            self.assertGreater(time.monotonic() - started, 1.0)
        self.assertEqual(reads, [1])

    async def test_a_stop_leaves_spare_connections_open_for_the_releases(self):
        from tinyjobs.backends.redis.backend import SPARE_CONNECTIONS

        backend = await self.open()
        pool = backend._client.connection_pool
        await backend.spare()
        idle = [
            connection for connection in pool._available_connections if connection.is_connected
        ]
        self.assertGreaterEqual(len(idle), SPARE_CONNECTIONS)

    async def test_a_stop_opens_a_connection_for_each_running_job_within_the_pool(self):
        from tinyjobs.backends.redis.backend import SPARE_CONNECTIONS

        backend = RedisBackend.from_url(REDIS_URL, prefix=self.prefix, max_connections=8)
        self.opened.append(backend)
        pool = backend._client.connection_pool
        owner = object()
        backend.reserve(owner, 4)
        await backend.spare()
        connected = [c for c in pool._available_connections if c.is_connected]
        self.assertEqual(len(connected), 4 + SPARE_CONNECTIONS)
        backend.reserve(object(), 4)
        await backend.spare()
        connected = [c for c in pool._available_connections if c.is_connected]
        self.assertEqual(len(connected), 8)
        self.assertEqual(len(pool._in_use_connections), 0)

    async def test_a_spare_cancelled_while_it_connects_leaves_the_pool_usable(self):
        from redis.asyncio.connection import Connection

        backend = RedisBackend.from_url(REDIS_URL, prefix=self.prefix, pool_timeout=2.0)
        self.opened.append(backend)
        pool = backend._client.connection_pool
        original = Connection.connect
        entered = asyncio.Event()

        async def slow(connection):
            entered.set()
            await asyncio.sleep(0.5)
            await original(connection)

        with mock.patch.object(Connection, "connect", slow):
            spare = asyncio.ensure_future(backend.spare())
            await entered.wait()
            started = time.monotonic()
            spare.cancel()
            await asyncio.gather(spare, return_exceptions=True)
            stopped = time.monotonic() - started
        self.assertLess(stopped, 0.5)
        self.assertEqual(len(pool._in_use_connections), 0)
        async with asyncio.timeout(1.0):
            await backend.setup()

    async def test_a_spare_cut_after_one_connection_returns_it_to_the_pool(self):
        from redis.asyncio.connection import Connection

        from tinyjobs.backends.redis.backend import _acquire

        backend = RedisBackend.from_url(
            REDIS_URL, prefix=self.prefix, max_connections=2, pool_timeout=20.0
        )
        self.opened.append(backend)
        pool = backend._client.connection_pool
        original = Connection.connect
        opened: list[object] = []

        async def one_then_none(connection):
            if opened:
                await asyncio.sleep(30)
            opened.append(connection)
            await original(connection)

        with mock.patch.object(Connection, "connect", one_then_none):
            with self.assertRaises(TimeoutError):
                async with asyncio.timeout(0.5):
                    await backend.spare()
        self.assertEqual(len(pool._in_use_connections), 0)
        self.assertEqual(sum(1 for c in pool._available_connections if c.is_connected), 1)
        async with asyncio.timeout(1.0):
            taken = [await _acquire(pool), await _acquire(pool)]
        for connection in taken:
            await pool.release(connection)

    async def test_a_spare_leaves_open_connections_free_while_it_opens_the_rest(self):
        from redis.asyncio.connection import Connection

        from tinyjobs.backends.redis.backend import _acquire

        backend = RedisBackend.from_url(REDIS_URL, prefix=self.prefix, max_connections=10)
        self.opened.append(backend)
        pool = backend._client.connection_pool
        warm = [await _acquire(pool), await _acquire(pool)]
        for connection in warm:
            await pool.release(connection)
        original = Connection.connect

        async def slowly(connection):
            if not connection.is_connected:
                await asyncio.sleep(1.0)
            await original(connection)

        backend.reserve(self, 4)
        with mock.patch.object(Connection, "connect", slowly):
            sparing = asyncio.ensure_future(backend.spare())
            await asyncio.sleep(0.1)
            started = time.monotonic()
            connection = await _acquire(pool)
            took = time.monotonic() - started
            await pool.release(connection)
            await sparing
        self.assertLess(took, 0.3)
        self.assertEqual(sum(1 for c in pool._available_connections if c.is_connected), 6)

    async def test_outcomes_waiting_for_a_connection_are_sent_in_one_round_trip(self):
        from tinyjobs.backends.redis.backend import _acquire

        backend = RedisBackend.from_url(REDIS_URL, prefix=self.prefix, max_connections=1)
        self.opened.append(backend)
        await backend.setup()
        for _ in range(3):
            await backend.enqueue(make_job())
        jobs = await backend.claim(worker_id="w", queues=["default"], limit=3, lease_seconds=60)
        pool = backend._client.connection_pool
        alone: list[str] = []
        real = backend._scripts.run

        async def counted(name, *args, **kwargs):
            alone.append(name)
            return await real(name, *args, **kwargs)

        with mock.patch.object(backend._scripts, "run", counted):
            held = await _acquire(pool)
            writes = asyncio.gather(*(backend.complete(job, None) for job in jobs))
            await asyncio.sleep(0.2)
            await pool.release(held)
            self.assertEqual(await writes, [True, True, True])
        self.assertNotIn("complete", alone)
        self.assertEqual(
            [(await backend.get(job.id)).status for job in jobs], [JobStatus.SUCCESS] * 3
        )
        self.assertFalse(await backend.complete(jobs[0], None))

    async def single(self) -> RedisBackend:
        backend = RedisBackend.from_url(REDIS_URL, prefix=self.prefix, max_connections=1)
        self.opened.append(backend)
        await backend.setup()
        return backend

    async def claimed(self, backend: RedisBackend, count: int) -> list:
        for _ in range(count):
            await backend.enqueue(make_job())
        return await backend.claim(
            worker_id="w", queues=["default"], limit=count, lease_seconds=60
        )

    async def test_an_outcome_its_text_cannot_encode_leaves_the_rest_of_its_batch(self):
        from tinyjobs.backends.redis.backend import _acquire
        from tinyjobs.models import ExecutionError

        backend = await self.single()
        good, bad = await self.claimed(backend, 2)
        hostile = b"no such file: report-\xff.csv".decode("utf-8", "surrogateescape")
        error = ExecutionError("FileNotFoundError", hostile, f"Traceback: {hostile}")
        pool = backend._client.connection_pool
        held = await _acquire(pool)
        writes = asyncio.gather(backend.complete(good, None), backend.fail(bad, error, None))
        await asyncio.sleep(0.2)
        await pool.release(held)
        self.assertEqual(await writes, [True, True])
        stored = await backend.get(bad.id)
        self.assertEqual(stored.status, JobStatus.FAILED)
        self.assertIn("report-\\udcff.csv", stored.last_error)
        self.assertEqual((await backend.get(good.id)).status, JobStatus.SUCCESS)

    async def test_a_batched_outcome_opens_a_free_slot_rather_than_wait_for_one_alone(self):
        from tinyjobs.backends.redis.backend import _acquire
        from tinyjobs.deadlines import bounded

        backend = RedisBackend.from_url(REDIS_URL, prefix=self.prefix, max_connections=10)
        self.opened.append(backend)
        await backend.setup()
        first, second = await self.claimed(backend, 2)
        pool = backend._client.connection_pool
        real = backend._script

        async def slow(name, now, *arguments):
            if name == "complete":
                held = await _acquire(pool)
                await asyncio.sleep(2.5)
                await pool.release(held)
            return await real(name, now, *arguments)

        with mock.patch.object(backend, "_script", slow):
            alone = asyncio.ensure_future(backend.complete(first, None))
            await asyncio.sleep(0.05)
            started = time.monotonic()
            async with bounded(time.monotonic() + 1.0):
                self.assertTrue(await backend.complete(second, None))
            self.assertLess(time.monotonic() - started, 0.5)
            self.assertTrue(await alone)

    async def test_a_batched_outcome_on_a_full_pool_takes_the_next_connection_freed(self):
        from tinyjobs.backends.redis.backend import _acquire
        from tinyjobs.deadlines import bounded

        backend = await self.single()
        [job] = await self.claimed(backend, 1)
        pool = backend._client.connection_pool
        held = await _acquire(pool)
        writing = asyncio.ensure_future(self.bounded_complete(backend, job, bounded))
        await asyncio.sleep(0.3)
        await pool.release(held)
        self.assertTrue(await asyncio.wait_for(writing, 2))

    async def test_a_batch_given_up_before_its_answers_leaves_none_behind(self):
        from tinyjobs.deadlines import bounded

        backend = await self.single()
        jobs = await self.claimed(backend, 2)
        borrowed = backend._borrowed
        lent = []

        async def unanswered():
            connection = await borrowed()
            lent.append(connection)

            async def silent(*args, **kwargs):
                await asyncio.sleep(10)

            connection.read_response = silent
            return connection

        with mock.patch.object(backend, "_spare_connections", lambda: 0), mock.patch.object(
            backend, "_borrowed", unanswered
        ):
            with self.assertRaises(Exception):
                async with bounded(time.monotonic() + 0.5):
                    await asyncio.gather(*(backend.complete(job, None) for job in jobs))
        del lent[0].read_response
        for _ in range(3):
            for job in jobs:
                self.assertEqual((await backend.get(job.id)).status, JobStatus.SUCCESS)
                self.assertFalse(await backend.complete(job, None))

    async def test_scripts_the_server_lost_load_again_on_a_full_pool(self):
        backend = RedisBackend.from_url(
            REDIS_URL, prefix=self.prefix, max_connections=3, pool_timeout=5
        )
        self.opened.append(backend)
        await backend.setup()
        jobs = [await backend.enqueue(make_job()) for _ in range(3)]
        script = backend._scripts._scripts["cancel"]
        real, script.sha = script.sha, "0" * 40
        started = time.monotonic()
        cancels = asyncio.gather(*(backend.cancel(job.id) for job in jobs))
        self.assertEqual(await asyncio.wait_for(cancels, 4), [True, True, True])
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertEqual(script.sha, real)

    async def bounded_complete(self, backend, job, bounded):
        async with bounded(time.monotonic() + 1.5):
            return await backend.complete(job, None)

    async def test_closing_settles_outcomes_still_waiting_for_their_batch(self):
        backend = await self.open()
        first, second = await self.claimed(backend, 2)
        borrowed = backend._borrowed

        async def slow():
            await asyncio.sleep(1.0)
            return await borrowed()

        with mock.patch.object(backend, "_spare_connections", lambda: 0), mock.patch.object(
            backend, "_borrowed", slow
        ):
            sending = asyncio.ensure_future(backend.complete(first, None))
            await asyncio.sleep(0.2)
            waiting = asyncio.ensure_future(backend.complete(second, None))
            await asyncio.sleep(0.2)
            await asyncio.wait_for(backend.close(), 10)
        done, pending = await asyncio.wait((sending, waiting), timeout=5)
        for write in pending:
            write.cancel()
        self.assertEqual(len(done), 2)
        for write in done:
            self.assertFalse(write.cancelled())
            self.assertIsInstance(write.exception(), AppClosedError)

    async def test_an_outcome_after_close_is_refused_and_never_written(self):
        backend = await self.single()
        [job] = await self.claimed(backend, 1)
        await backend.close()
        with self.assertRaises(AppClosedError):
            await backend.complete(job, None)
        pool = backend._client.connection_pool
        self.assertEqual([c for c in pool._available_connections if c.is_connected], [])
        reader = await self.single()
        self.assertEqual((await reader.get(job.id)).status, JobStatus.RUNNING)

    async def test_a_script_missing_from_the_server_is_loaded_once_for_its_batch(self):
        backend = await self.open()
        jobs = await self.claimed(backend, 10)
        script = backend._scripts._scripts["complete"]
        known, script.sha = script.sha, "0" * 40
        loads: list[str] = []
        load = backend._scripts.load

        async def counted(name):
            loads.append(name)
            await load(name)
            script.sha = known

        with mock.patch.object(backend, "_spare_connections", lambda: 0), mock.patch.object(
            backend._scripts, "load", counted
        ):
            results = await asyncio.gather(*(backend.complete(job, None) for job in jobs))
        self.assertEqual(results, [True] * 10)
        self.assertEqual(loads, ["complete"])

    async def test_a_lost_connection_reads_the_clock_again(self):
        backend = await self.open()
        reads = await self.counted_reads(backend)
        original = backend._scripts.run

        async def broken(*args, **kwargs):
            raise RedisConnectionError("gone")

        backend._scripts.run = broken
        with self.assertRaises(RedisConnectionError):
            await backend.reap_expired()
        backend._scripts.run = original
        reads.clear()
        await backend.reap_expired()
        self.assertEqual(reads, [1])

    async def test_a_client_on_one_connection_reads_the_clock_on_it(self):
        backend = RedisBackend.from_url(
            REDIS_URL,
            prefix=self.prefix,
            max_connections=1,
            pool_timeout=2,
            single_connection_client=True,
        )
        self.opened.append(backend)
        await backend.setup()
        backend._clock.forget()
        self.assertEqual(await backend.reap_expired(), 0)

    async def test_a_reading_waiting_on_a_client_closed_meanwhile_fails_as_a_lost_connection(self):
        backend = RedisBackend.from_url(
            REDIS_URL, prefix=self.prefix, single_connection_client=True
        )
        self.opened.append(backend)
        await backend.setup()
        backend._clock.forget()
        client = backend._client
        lock = client._single_conn_lock
        real = client.initialize

        async def close_soon() -> None:
            await asyncio.sleep(0.05)
            await client.aclose()
            lock.release()

        async def initialize():
            found = await real()
            await lock.acquire()
            closing.append(asyncio.create_task(close_soon()))
            return found

        closing: list[asyncio.Task] = []
        with mock.patch.object(client, "initialize", initialize):
            with self.assertRaises(RedisConnectionError):
                await backend.reap_expired()
        await asyncio.gather(*closing)

    async def test_opening_a_connection_is_not_counted_in_a_reading(self):
        from redis.asyncio.connection import Connection

        backend = await self.open()
        await backend._client.connection_pool.disconnect()
        backend._clock.forget()
        real = Connection._connect

        async def slowly(connection, *args, **kwargs):
            await asyncio.sleep(0.3)
            return await real(connection, *args, **kwargs)

        with mock.patch.object(Connection, "_connect", slowly):
            await backend.reap_expired()
        self.assertAlmostEqual(
            backend._clock.now(), await self.server_time(backend), delta=0.1
        )

    async def test_a_health_check_is_not_counted_in_a_reading(self):
        from redis.asyncio.connection import AbstractConnection

        backend = await self.open()
        backend._clock.forget()
        real = AbstractConnection.check_health

        async def slowly(connection):
            await asyncio.sleep(0.3)
            return await real(connection)

        with mock.patch.object(AbstractConnection, "check_health", slowly):
            await backend.reap_expired()
        self.assertAlmostEqual(
            backend._clock.now(), await self.server_time(backend), delta=0.1
        )

    async def test_one_clock_cannot_follow_two_servers_whose_times_differ(self):
        from tinyjobs.clock import FollowingClock

        clock = FollowingClock()
        await self.open(clock)
        second = REDIS_URL.rsplit("/", 1)[0] + "/1"
        other = RedisBackend.from_url(second, prefix=self.prefix, clock=clock)
        self.opened.append(other)
        original = other._time

        async def elsewhere(connection):
            seconds, microseconds = await original(connection)
            return seconds + 120, microseconds

        other._time = elsewhere
        with self.assertRaises(ConfigurationError):
            await other.setup()

    async def test_one_clock_follows_one_server_however_its_url_is_spelled(self):
        from tinyjobs.clock import FollowingClock

        clock = FollowingClock()
        await self.open(clock)
        spelled = REDIS_URL.replace("127.0.0.1", "localhost").rsplit("/", 1)[0] + "/1"
        other = await self.open(clock, url=spelled)
        reads = await self.counted_reads(other)
        clock.forget()
        for _ in range(3):
            await other.reap_expired()
        self.assertEqual(reads, [1])

    async def test_readings_due_at_once_share_one_round_trip(self):
        backend = await self.open()
        reads = await self.counted_reads(backend)
        backend._clock.forget()
        await asyncio.gather(*(backend.reap_expired() for _ in range(50)))
        self.assertEqual(reads, [1])

    async def test_a_timeout_reads_the_clock_again(self):
        from redis.exceptions import TimeoutError as RedisTimeoutError

        backend = await self.open()
        reads = await self.counted_reads(backend)
        original = backend._scripts.run

        async def stalled(*args, **kwargs):
            raise RedisTimeoutError("stalled")

        backend._scripts.run = stalled
        with self.assertRaises(RedisTimeoutError):
            await backend.reap_expired()
        backend._scripts.run = original
        reads.clear()
        await backend.reap_expired()
        self.assertEqual(reads, [1])

    async def test_cron_fired_by_a_host_behind_is_due_at_its_slot(self):
        app = TinyJobs(REDIS_URL, prefix=self.prefix)
        self.addAsyncCleanup(app.aclose)

        @app.task(cron="* * * * *")
        def tick() -> None:
            return None

        backend = await self.open()
        with skewed(-900.0):
            await app.ready()
            await app._scheduling.register()
            [state] = await app.aschedules()
            slot = await self.server_time(backend) - 1
            await on_backend_loop(
                app,
                app.backend._client.hset(
                    app.backend._keys("schedule", state.name), "next_run_at", repr(slot)
                ),
            )
            await app._scheduling.fire_due(60.0)
        [job] = (await app.ajobs()).items
        self.assertAlmostEqual(job.run_at, slot, delta=0.01)
        claimed = await backend.claim(
            worker_id="due", queues=["default"], limit=1, lease_seconds=30.0
        )
        self.assertEqual([found.id for found in claimed], [job.id])

    async def test_jobs_list_newest_first_whichever_host_sent_them(self):
        apps = [TinyJobs(REDIS_URL, prefix=self.prefix) for _ in range(2)]
        for app in apps:
            self.addAsyncCleanup(app.aclose)

            @app.task(name="listed")
            def listed() -> None:
                return None

        await apps[0].ready()
        first = await apps[0].asend("listed")
        await asyncio.sleep(0.1)
        with skewed(-900.0):
            await apps[1].ready()
            second = await apps[1].asend("listed")
        listing = [job.id for job in (await apps[0].ajobs()).items]
        self.assertEqual(listing, [second.id, first.id])

    async def test_a_clock_given_by_the_caller_is_used_as_it_is(self):
        backend = await self.open(Untouched())
        await backend.enqueue(make_job(run_at=0.0))
        [claimed] = await backend.claim(
            worker_id="given", queues=["default"], limit=1, lease_seconds=30.0
        )
        self.assertAlmostEqual(claimed.lease_expires_at, time.time() + 930.0, delta=2.0)

    async def wrong_by(self, backend, seconds: float) -> None:
        from tinyjobs.clock import elapsed

        server = await self.server_time(backend)
        started = elapsed()
        backend._clock.follow(server + seconds, started, started, backend._server())

    async def test_a_host_still_on_an_old_time_ahead_cannot_reap_a_live_lease(self):
        here = await self.open()
        job = await here.enqueue(make_job(run_at=0.0))
        await here.claim(worker_id="here", queues=["default"], limit=1, lease_seconds=60.0)
        stale = await self.open()
        await self.wrong_by(stale, 120.0)
        self.assertGreater(stale._clock.now() - await self.server_time(stale), 100)
        self.assertEqual(await stale.reap_expired(), 0)
        self.assertEqual((await here.get(job.id)).status, JobStatus.RUNNING)

    async def test_a_host_still_on_an_old_time_ahead_runs_no_job_before_it_is_due(self):
        here = await self.open()
        server = await self.server_time(here)
        delayed = await here.enqueue(make_job(run_at=server + 60.0))
        stale = await self.open()
        await self.wrong_by(stale, 120.0)
        entered = await stale.enqueue(make_job(run_at=server + 60.0))
        claimed = await stale.claim(
            worker_id="stale", queues=["default"], limit=5, lease_seconds=30.0
        )
        self.assertEqual(claimed, [])
        for job in (delayed, entered):
            self.assertEqual((await here.get(job.id)).status, JobStatus.QUEUED)

    async def test_a_host_still_on_an_old_time_ahead_stamps_reaped_jobs_with_redis_time(self):
        here = await self.open()
        retried = await here.enqueue(make_job(run_at=0.0, max_attempts=2))
        await here.claim(worker_id="here", queues=["default"], limit=1, lease_seconds=0.2)
        failed = await here.enqueue(make_job(run_at=0.0, max_attempts=1))
        await here.claim(worker_id="here", queues=["default"], limit=1, lease_seconds=0.2)
        await asyncio.sleep(0.5)
        stale = await self.open()
        await self.wrong_by(stale, 120.0)
        self.assertEqual(await stale.reap_expired(), 2)
        server = await self.server_time(here)
        self.assertAlmostEqual((await here.get(retried.id)).run_at, server, delta=2.0)
        self.assertAlmostEqual((await here.get(failed.id)).finished_at, server, delta=2.0)

    async def test_a_host_still_on_an_old_time_ahead_keeps_results_as_long_as_asked(self):
        from tinyjobs.retention import RetentionPolicy

        here = await self.open()
        job = await here.enqueue(make_job(run_at=0.0))
        [claimed] = await here.claim(
            worker_id="here", queues=["default"], limit=1, lease_seconds=30.0
        )
        await here.complete(claimed, None)
        stale = await self.open()
        await self.wrong_by(stale, 120.0)
        policy = RetentionPolicy(success=60.0, cancelled=0, failed=0, interval=1.0)
        self.assertEqual(await stale.purge(policy, stale._clock.now()), 0)
        self.assertIsNotNone(await here.get(job.id))

    async def test_a_host_still_on_an_old_time_behind_stamps_leases_from_redis_time(self):
        behind = await self.open()
        await self.wrong_by(behind, -120.0)
        job = await behind.enqueue(make_job(run_at=0.0))
        [claimed] = await behind.claim(
            worker_id="behind", queues=["default"], limit=1, lease_seconds=60.0
        )
        server = await self.server_time(behind)
        self.assertGreater(claimed.lease_expires_at, server + 55.0)
        await behind.heartbeat([job.id], 60.0, worker_id="behind")
        renewed = await behind.get(job.id)
        self.assertGreater(renewed.lease_expires_at, server + 55.0)
        here = await self.open()
        self.assertEqual(await here.reap_expired(), 0)

    async def test_a_clock_that_must_be_read_again_is_read_before_a_job_is_built(self):
        app = TinyJobs(REDIS_URL, prefix=self.prefix)
        self.addAsyncCleanup(app.aclose)

        @app.task(name="built")
        def built() -> None:
            return None

        await app.ready()
        from tinyjobs.clock import elapsed

        started = elapsed()
        server = await self.server_time(await self.open())
        app.clock.follow(server - 30.0, started, started, app.backend._server())
        with skewed(30.0):
            job = await built.aenqueue()
        self.assertAlmostEqual(job.created_at, await self.server_time(self.opened[0]), delta=2.0)

    async def test_two_sentinel_services_are_two_servers_to_one_clock(self):
        from tinyjobs.clock import FollowingClock

        clock = FollowingClock()
        first = RedisBackend.from_url(REDIS_URL, prefix=self.prefix, clock=clock)
        second = RedisBackend.from_url(REDIS_URL, prefix=self.prefix, clock=clock)
        self.opened.extend([first, second])
        first._client.connection_pool.service_name = "one"
        second._client.connection_pool.service_name = "two"
        await first.setup()
        original = second._time

        async def elsewhere(connection):
            seconds, microseconds = await original(connection)
            return seconds + 120, microseconds

        second._time = elsewhere
        with self.assertRaises(ConfigurationError):
            await second.setup()

    async def test_a_frozen_clock_still_decides_what_now_is(self):
        from tinyjobs import FrozenClock

        clock = FrozenClock(1_000_000.0)
        backend = await self.open(clock)
        await backend.enqueue(make_job(run_at=999_999.0))
        [claimed] = await backend.claim(
            worker_id="frozen", queues=["default"], limit=1, lease_seconds=30.0
        )
        self.assertEqual(claimed.lease_expires_at, 1_000_030.0)
        self.assertEqual(clock.now(), 1_000_000.0)

    async def test_times_given_by_the_caller_are_read_on_the_local_clock(self):
        from datetime import datetime, timezone

        app = TinyJobs(REDIS_URL, prefix=self.prefix)
        self.addAsyncCleanup(app.aclose)

        @app.task(name="later")
        def later() -> None:
            return None

        with skewed(900.0):
            await app.ready()
            local = tinyjobs.clock.time.time()
            by_number = await later.with_options(run_at=local + 60).aenqueue()
            moment = datetime.fromtimestamp(local + 120, tz=timezone.utc)
            by_datetime = await later.with_options(run_at=moment).aenqueue()
        server = await self.server_time(await self.open())
        self.assertAlmostEqual(by_number.run_at, server + 60.0, delta=2.0)
        self.assertAlmostEqual(by_datetime.run_at, server + 120.0, delta=2.0)

    async def test_a_retry_at_a_local_time_waits_as_long_as_asked(self):
        from tinyjobs import Retry

        app = TinyJobs(REDIS_URL, prefix=self.prefix)
        self.addAsyncCleanup(app.aclose)

        @app.task(name="again", max_attempts=3)
        def again() -> None:
            raise Retry(at=tinyjobs.clock.time.time() + 30)

        with skewed(900.0):
            await app.ready()
            job = await again.aenqueue()
            worker = app.worker(concurrency=1, poll_maximum=0.05)
            runner = asyncio.create_task(worker.start())
            deadline = time.monotonic() + 10
            while (await app.aget(job.id)).attempts == 0:
                self.assertLess(time.monotonic(), deadline)
                await asyncio.sleep(0.05)
            await asyncio.sleep(0.3)
            worker.stop()
            await asyncio.wait_for(runner, timeout=10)
        stored = await app.aget(job.id)
        server = await self.server_time(await self.open())
        self.assertEqual(stored.status, JobStatus.QUEUED)
        self.assertAlmostEqual(stored.run_at, server + 30.0, delta=3.0)

    async def test_a_host_fifteen_minutes_ahead_runs_every_job_once_beside_this_one(self):
        backend = await self.open()
        app = TinyJobs(REDIS_URL, prefix=self.prefix)
        marks = f"{{{self.prefix}}}:ran"

        @app.task(name="mark")
        async def mark(value: int) -> None:
            await asyncio.sleep(1.0)
            await backend._client.rpush(marks, f"{value}:here")

        await app.ready()
        jobs = [await mark.aenqueue(value) for value in range(24)]
        worker = app.worker(
            concurrency=8, poll_maximum=0.05, lease_seconds=5.0, reap_interval=0.2
        )
        runner = asyncio.create_task(worker.start())
        host = None
        try:
            deadline = time.monotonic() + 10
            while (await app.acounts()).get("running", 0) < 8:
                self.assertLess(time.monotonic(), deadline)
                await asyncio.sleep(0.02)
            host = await asyncio.create_subprocess_exec(
                sys.executable, "-c", SKEWED_HOST, REDIS_URL, self.prefix, "900",
                stdout=asyncio.subprocess.PIPE,
            )
            self.assertEqual(await asyncio.wait_for(host.stdout.readline(), 20), b"ready\n")
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                await asyncio.sleep(0.1)
                if (await app.acounts()).get("success", 0) >= 24:
                    break
            await asyncio.sleep(2.0)
            self.assertIsNone(host.returncode)
            marked = [value.decode() for value in await backend._client.lrange(marks, 0, -1)]
            ran = sorted(int(value.split(":")[0]) for value in marked)
            self.assertEqual(ran, list(range(24)))
            self.assertIn("skewed", {value.split(":")[1] for value in marked})
            stored = [await app.aget(job.id) for job in jobs]
            self.assertEqual([job.status for job in stored], [JobStatus.SUCCESS] * 24)
            self.assertEqual([job.attempts for job in stored], [1] * 24)
        finally:
            worker.stop()
            await asyncio.wait_for(runner, timeout=10)
            if host is not None:
                if host.returncode is None:
                    host.send_signal(signal.SIGTERM)
                await asyncio.wait_for(host.wait(), 20)
            await forget(app, self.prefix)
            await app.aclose()


@unittest.skipIf(RedisBackend is None, "pip install 'tinyjobs[redis]' to run the redis tests")
@unittest.skipUnless(hasattr(os, "fork"), "needs os.fork")
class RedisClaimTokenTests(unittest.TestCase):
    def test_claim_tokens_are_unique_and_new_in_a_forked_child(self):
        from tinyjobs.backends.redis.tokens import claim_token

        tokens = {claim_token() for _ in range(10_000)}
        self.assertEqual(len(tokens), 10_000)
        self.assertTrue(all("|" not in token for token in tokens))
        reading, writing = os.pipe()
        child = os.fork()
        if child == 0:
            try:
                os.close(reading)
                os.write(writing, claim_token().encode())
            finally:
                os._exit(0)
        os.close(writing)
        with os.fdopen(reading) as pipe:
            theirs = pipe.read()
        os.waitpid(child, 0)
        ours = claim_token()
        self.assertNotEqual(theirs.split("-")[0], ours.split("-")[0])
        self.assertNotIn(theirs, tokens | {ours})


@unittest.skipUnless(REDIS_URL, "set TINYJOBS_REDIS_URL to run the redis tests")
@unittest.skipIf(RedisBackend is None, "pip install 'tinyjobs[redis]' to run the redis tests")
@unittest.skipUnless(hasattr(os, "fork"), "needs os.fork")
class RedisForkTests(unittest.TestCase):
    def test_forking_an_idle_started_app_raises_no_thread_warning(self):
        import redis

        prefix = f"tinyjobs-test-{uuid.uuid4().hex}"
        client = redis.Redis.from_url(REDIS_URL)
        self.addCleanup(client.close)
        self.addCleanup(
            lambda: [client.delete(key) for key in client.scan_iter(match=f"{{{prefix}}}:*")]
        )
        fork_without_warning(self, REDIS_URL, f"prefix={prefix}")


async def on_backend_loop(app: TinyJobs, coroutine):
    return await run_on(app.backend._loop, coroutine, "test")


async def forget(app: TinyJobs, prefix: str) -> None:
    await on_backend_loop(app, delete_prefix(app.backend._client, prefix))


async def delete_prefix(client, prefix: str) -> None:
    keys = [key async for key in client.scan_iter(match=f"{{{prefix}}}:*", count=10_000)]
    if keys:
        await client.delete(*keys)


@unittest.skipUnless(REDIS_URL, "set TINYJOBS_REDIS_URL to run the redis tests")
@unittest.skipIf(RedisBackend is None, "pip install 'tinyjobs[redis]' to run the redis tests")
class RedisAppTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.prefix = f"tinyjobs-test-{uuid.uuid4().hex}"
        self.app = TinyJobs(REDIS_URL, prefix=self.prefix)
        await self.app.ready()

    async def asyncTearDown(self) -> None:
        await forget(self.app, self.prefix)
        await self.app.aclose()

    async def run_worker(self, jobs, **options) -> None:
        worker = self.app.worker(concurrency=4, poll_maximum=0.05, **options)
        runner = asyncio.create_task(worker.start())
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            await asyncio.sleep(0.05)
            statuses = [(await job.arefresh()).status for job in jobs]
            if all(status.is_terminal for status in statuses):
                break
        worker.stop()
        await asyncio.wait_for(runner, timeout=10)

    async def test_an_eager_call_whose_job_a_lost_claim_left_running_runs_it(self):
        @self.app.task(store_result=True)
        async def quick():
            return "quick"

        job = await quick.aenqueue()
        inner = self.app.backend._inner
        real = inner._scripts.run

        async def lost(name, *arguments, **options):
            answer = await real(name, *arguments, **options)
            if name == "claim":
                raise RedisConnectionError("the answer was lost")
            return answer

        inner._swept = time.monotonic()
        with mock.patch.object(inner._scripts, "run", lost):
            with self.assertRaises(RedisConnectionError):
                await self.app.backend.claim(
                    worker_id="drain", queues=["default"], limit=1, lease_seconds=60.0
                )
        self.assertIs((await job.arefresh()).status, JobStatus.RUNNING)
        self.app._eager = True
        settled = await self.app._settle_job(job, inserted=True)
        self.assertEqual((settled.status, settled.result()), (JobStatus.SUCCESS, "quick"))

    async def test_threads_kept_at_a_stop_record_their_outcomes_where_connections_open_slowly(self):
        from redis.asyncio.connection import Connection

        @self.app.task(max_attempts=1)
        def steady(i):
            time.sleep(4.5)

        jobs = [await steady.aenqueue(i) for i in range(6)]
        original = Connection._connect

        async def slowly(connection):
            await asyncio.sleep(1.5)
            await original(connection)

        worker = self.app.worker(
            concurrency=6, poll_maximum=0.05, shutdown_timeout=3.0, handle_signals=False
        )
        with mock.patch.object(Connection, "_connect", slowly):
            runner = asyncio.create_task(worker.start())
            while JobStatus.QUEUED in [(await job.arefresh()).status for job in jobs]:
                await asyncio.sleep(0.05)
            pool = self.app.backend._inner._client.connection_pool
            await on_backend_loop(self.app, pool.disconnect(inuse_connections=False))
            worker.stop()
            await asyncio.wait_for(runner, 15)
        statuses = [(await job.arefresh()).status for job in jobs]
        self.assertEqual(statuses, [JobStatus.SUCCESS] * 6)

    async def test_a_worker_runs_jobs_and_retries_against_redis(self):
        attempts = []

        @self.app.task(store_result=True)
        async def double(value):
            return value * 2

        @self.app.task(max_attempts=3, retry_base=0.01, retry_jitter=False)
        def flaky():
            attempts.append(1)
            if len(attempts) < 3:
                raise ConnectionError("down")

        jobs = [await double.aenqueue(21), await flaky.aenqueue()]
        await self.run_worker(jobs)
        self.assertEqual(jobs[0].result(), 42)
        self.assertEqual((jobs[1].status, jobs[1].attempts), (JobStatus.SUCCESS, 3))
        self.assertEqual(len(await self.app.aexecutions(jobs[1].id)), 3)

    async def test_the_worker_fires_cron_against_redis(self):
        ran = []

        @self.app.task(cron="* * * * *")
        def tick():
            ran.append(1)

        await self.app._scheduling.register()
        state = (await self.app.aschedules())[0]
        await on_backend_loop(
            self.app,
            self.app.backend._client.hset(
                self.app.backend._keys("schedule", state.name),
                "next_run_at",
                repr(time.time() - 1),
            )
        )
        worker = self.app.worker(concurrency=2, poll_maximum=0.05)
        runner = asyncio.create_task(worker.start())
        deadline = time.monotonic() + 10
        while not ran and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        worker.stop()
        await asyncio.wait_for(runner, timeout=10)
        self.assertEqual(ran[:1], [1])
        self.assertLessEqual(len(ran), 2)

    async def test_check_and_stats_work_against_redis(self):
        @self.app.task
        def noop():
            return None

        await noop.aenqueue()
        await self.app.asend("elsewhere.task")
        stats = await self.app.astats()
        self.assertEqual(stats.queues[0].counts, {"queued": 2})
        with mock.patch.object(self.app.backend, "audit", mock.AsyncMock(return_value=[])):
            failures = [f.message for f in await self.app.acheck() if not f.ok]
        self.assertEqual(len(failures), 1)
        self.assertIn("elsewhere.task", failures[0])

    async def test_the_audit_follows_the_server_settings(self):
        from redis.exceptions import ResponseError

        from tinyjobs.backends.redis.audit import audit

        client = self.app.backend._client
        info = await on_backend_loop(self.app, client.info())
        self.assertIn("role", info)
        self.assertIn("aof_enabled", info)
        persisted = {
            **info, "aof_enabled": 1, "aof_last_write_status": "ok",
            "rdb_last_bgsave_status": "ok", "role": "master", "maxmemory": 0,
            "used_memory": 1024,
        }
        live = await self.app.backend.audit()
        self.assertTrue(live)
        self.assertTrue(all(isinstance(finding.ok, bool) for finding in live))
        self.assertFalse(any("replica" in finding.message for finding in live))
        for answer in (info, persisted):
            with mock.patch.object(client, "info", mock.AsyncMock(return_value=answer)):
                self.assertEqual(await self.app.backend.audit(), audit(answer))
        refused = ResponseError("NOPERM this user has no permissions to run the 'info' command")
        with mock.patch.object(client, "info", mock.AsyncMock(side_effect=refused)):
            [finding] = await self.app.backend.audit()
        self.assertTrue(finding.ok)
        self.assertIn("the server did not answer INFO", finding.message)
        with mock.patch.object(client, "info", mock.AsyncMock(return_value=persisted)):
            [finding] = await self.app.backend.audit()
        self.assertTrue(finding.ok, finding.message)
        self.assertIn("appendonly on", finding.message)

    async def test_a_burst_larger_than_the_pool_waits_instead_of_failing(self):
        small = TinyJobs(REDIS_URL, prefix=self.prefix, max_connections=4)

        @small.task
        async def noop(value):
            return value

        try:
            jobs = await asyncio.gather(*(noop.aenqueue(n) for n in range(200)))
            self.assertEqual(len({job.id for job in jobs}), 200)
        finally:
            await small.aclose()

    async def test_a_client_option_still_reaches_the_client(self):
        single = TinyJobs(REDIS_URL, prefix=self.prefix, single_connection_client=True)
        try:
            await single.ready()
            self.assertEqual(await single.acounts(), {})
            self.assertTrue(single.backend._client.single_connection_client)
        finally:
            await single.aclose()

    async def test_an_exhausted_pool_gives_up_after_its_timeout(self):
        small = TinyJobs(
            REDIS_URL, prefix=self.prefix, max_connections=1, pool_timeout=0.2
        )

        @small.task
        async def noop():
            return None

        await small.ready()
        holding = asyncio.create_task(
            on_backend_loop(small, small.backend._client.blpop("tinyjobs-test-nothing", 2))
        )
        try:
            await asyncio.sleep(0.1)
            with self.assertRaises(RedisConnectionError):
                await noop.aenqueue()
        finally:
            await holding
            await small.aclose()

    async def test_two_prefixes_on_one_server_do_not_see_each_other(self):
        other_prefix = f"tinyjobs-test-{uuid.uuid4().hex}"
        other = TinyJobs(REDIS_URL, prefix=other_prefix)
        await other.ready()
        try:
            await self.app.asend("a.task")
            self.assertEqual(len((await other.ajobs()).items), 0)
        finally:
            await forget(other, other_prefix)
            await other.aclose()


@unittest.skipUnless(REDIS_URL, "set TINYJOBS_REDIS_URL to run the redis tests")
@unittest.skipIf(RedisBackend is None, "pip install 'tinyjobs[redis]' to run the redis tests")
class RedisEventLoopTests(LoopBoundAppCases, unittest.TestCase):
    backend_class = RedisBackend

    def new_prefix(self) -> str:
        return f"tinyjobs-test-{uuid.uuid4().hex}"

    def make_app(self) -> TinyJobs:
        return TinyJobs(REDIS_URL, prefix=self.prefix)

    async def forget(self, app: TinyJobs) -> None:
        await forget(app, self.prefix)


@unittest.skipIf(RedisBackend is None, "pip install 'tinyjobs[redis]' to run the redis tests")
class RedisUrlTests(unittest.TestCase):
    def test_a_url_redis_cannot_read_is_refused_without_its_password(self):
        for url, secret in (
            ("redis://:q7x/zz9k@cache.internal:6379/0", "q7x/zz9k"),
            ("redis://user:hun#ter2@cache.internal/0", "hun#ter2"),
            ("redis://:hunter2@cache.internal/0?socket_timeout=abc", "hunter2"),
        ):
            with self.subTest(url=url), self.assertRaises(ConfigurationError) as caught:
                RedisBackend.from_url(url)
            text = revealed(caught.exception)
            for piece in {secret, *secret.replace("#", "/").split("/")}:
                self.assertNotIn(piece, text)

    def test_a_password_holding_a_question_mark_is_refused_without_the_password(self):
        with self.assertRaises(ConfigurationError) as caught:
            RedisBackend.from_url("redis://app:123?TopSecretPw@127.0.0.1:6379/0?db=0")
        self.assertNotIn("TopSecretPw", revealed(caught.exception))

    def test_an_option_the_redis_client_does_not_take_is_named(self):
        with self.assertRaises(ConfigurationError) as caught:
            RedisBackend.from_url("redis://127.0.0.1:6379/0?sockettimeout=2")
        self.assertIn("sockettimeout", str(caught.exception))

    def test_an_unknown_option_is_not_named_when_a_password_is_in_the_query(self):
        for url in (
            "redis://127.0.0.1:6379/0?password=s3cr&Zq9=wXy",
            "unix:///tmp/redis.sock?db=0&password=s3cr&Zq9=wXy",
            "redis://127.0.0.1:6379/0?%70assword=s3cr&Zq9=wXy",
            "redis://127.0.0.1:6379/0?pass%77ORD=s3cr&Zq9=wXy",
        ):
            with self.subTest(url=url), self.assertRaises(ConfigurationError) as caught:
                RedisBackend.from_url(url)
            self.assertNotIn("Zq9", revealed(caught.exception))

    def test_a_socket_path_holding_part_of_a_password_is_refused(self):
        with self.assertRaises(ConfigurationError) as caught:
            RedisBackend.from_url("unix://:s3cr/Zq9@/tmp/redis.sock")
        self.assertNotIn("Zq9", revealed(caught.exception))
        self.assertIn("percent-encode", str(caught.exception))
        RedisBackend.from_url("unix:///tmp/a@b.sock")

    def test_options_that_would_break_every_call_are_refused(self):
        with self.assertRaises(ConfigurationError) as caught:
            RedisBackend.from_url("redis://127.0.0.1:6379/0?decode_responses=true")
        self.assertIn("decode_responses", str(caught.exception))
        with self.assertRaises(ConfigurationError):
            RedisBackend.from_url("redis://127.0.0.1:6379/0?decode_responses=1&timeout=abc")
        backend = RedisBackend.from_url("redis://127.0.0.1:6379/0?timeout=3")
        self.assertEqual(backend._client.connection_pool.timeout, 3.0)

    def test_options_that_would_send_a_call_twice_are_refused(self):
        from redis.asyncio.retry import Retry
        from redis.backoff import NoBackoff

        for url, options in (
            ("redis://127.0.0.1:6379/0?retry_on_timeout=true", {}),
            ("redis://127.0.0.1:6379/0", {"retry": Retry(NoBackoff(), 3)}),
            ("redis://127.0.0.1:6379/0", {"retry_on_error": [RedisConnectionError]}),
        ):
            with self.subTest(url=url, options=options):
                with self.assertRaises(ConfigurationError) as caught:
                    RedisBackend.from_url(url, **options)
                self.assertIn("retry_on_timeout", str(caught.exception))
        backend = RedisBackend.from_url(
            "redis://127.0.0.1:6379/0?retry_on_timeout=false", retry=Retry(NoBackoff(), 0)
        )
        connection = backend._client.connection_pool.make_connection()
        self.assertEqual(connection.retry._retries, 0)

    def test_a_client_handed_in_lends_its_settings_and_is_left_as_it_was(self):
        from redis.asyncio import BlockingConnectionPool, ConnectionPool, Redis
        from redis.asyncio.retry import Retry
        from redis.asyncio.sentinel import Sentinel
        from redis.backoff import NoBackoff

        blocking = BlockingConnectionPool.from_url(
            "redis://127.0.0.1:6379/3", max_connections=7, timeout=4, retry_on_timeout=True
        )
        for client in (
            Redis(host="127.0.0.1", port=6379),
            Redis(connection_pool=ConnectionPool.from_url(
                "redis://127.0.0.1:6379/0", retry=Retry(NoBackoff(), 2), retry_on_timeout=True
            )),
            Redis(connection_pool=blocking),
            Sentinel([("127.0.0.1", 26379)]).master_for("primary"),
        ):
            with self.subTest(client=client):
                pool = client.connection_pool
                kind, settings = type(pool), dict(pool.connection_kwargs)
                existing = pool.make_connection()
                retries = existing.retry._retries
                pool._available_connections.append(existing)
                own = RedisBackend(client)._client.connection_pool
                self.assertIsNot(own, pool)
                self.assertIs(type(pool), kind)
                self.assertEqual(pool.connection_kwargs, settings)
                self.assertEqual(existing.retry._retries, retries)
                self.assertEqual(own.make_connection().retry._retries, 0)
                self.assertEqual(own.max_connections, pool.max_connections)
                for name in ("host", "port", "db"):
                    self.assertEqual(own.connection_kwargs.get(name), settings.get(name))
        copied = RedisBackend(Redis(connection_pool=blocking))._client.connection_pool
        self.assertEqual(copied.timeout, 4)
        sentinel = Sentinel([("127.0.0.1", 26379)]).master_for("primary")
        own = RedisBackend(sentinel)._client.connection_pool
        self.assertEqual(own.service_name, "primary")
        self.assertIs(own.sentinel_manager, sentinel.connection_pool.sentinel_manager)

    def test_a_url_without_a_password_keeps_its_reason(self):
        with self.assertRaises(ConfigurationError) as caught:
            RedisBackend.from_url("redis://cache.internal:port/0")
        self.assertIn("Port could not be cast", str(caught.exception))


class RedisInstallTests(unittest.TestCase):
    def test_redis_urls_are_known_without_importing_redis(self):
        from tinyjobs.backends import available_schemes

        self.assertIn("redis", available_schemes())
        self.assertIn("rediss", available_schemes())

    def test_a_missing_client_library_says_how_to_install_it(self):
        import builtins
        import sys

        real_import = builtins.__import__

        def without_redis(name, globals=None, locals=None, fromlist=(), level=0):
            if level == 0 and name.split(".")[0] == "redis":
                raise ImportError("No module named 'redis'")
            return real_import(name, globals, locals, fromlist, level)

        saved = {name: module for name, module in sys.modules.items() if "redis" in name}
        for name in saved:
            del sys.modules[name]
        builtins.__import__ = without_redis
        try:
            with self.assertRaises(ConfigurationError) as caught:
                TinyJobs("redis://localhost:1/0").start()
        finally:
            builtins.__import__ = real_import
            sys.modules.update(saved)
        self.assertIn("pip install 'tinyjobs[redis]'", str(caught.exception))


if __name__ == "__main__":
    unittest.main()


@unittest.skipIf(RedisBackend is None, "pip install 'tinyjobs[redis]' to run the redis tests")
class RedisInternalsTests(unittest.TestCase):
    def test_the_private_redis_names_tinyjobs_relies_on_are_still_there(self):
        import inspect

        from redis.asyncio import ConnectionPool
        from redis.asyncio.connection import Connection

        pool = ConnectionPool.from_url("redis://127.0.0.1:1/0")
        self.assertIsInstance(pool._available_connections, list)
        self.assertIsInstance(pool._in_use_connections, set)
        for name in ("send_command", "send_packed_command", "pack_commands", "read_response"):
            self.assertTrue(callable(getattr(Connection, name)), name)
        self.assertTrue(isinstance(Connection.is_connected, property))
        self.assertIn("nowait", inspect.signature(Connection.disconnect).parameters)
        packed = Connection(host="127.0.0.1", port=1).pack_commands([("PING",)])
        self.assertEqual(b"".join(packed), b"*1\r\n$4\r\nPING\r\n")
