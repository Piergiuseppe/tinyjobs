from __future__ import annotations

import asyncio
import contextlib
import itertools
import math
import os
import re
import signal
import sys
import threading
import time
import types
import unittest
import urllib.parse
import uuid
from contextlib import asynccontextmanager, closing, nullcontext, suppress
from unittest import mock

import tinyjobs.clock
from tinyjobs import deadlines
from tinyjobs.services import lifecycle
from tinyjobs import JobStatus, TinyJobs
from tinyjobs.exceptions import ConfigurationError, NewerStoreError, UnsupportedCapabilityError
from tinyjobs.following import PARENT_ENDED_MESSAGE, PARENT_GONE_MESSAGE
from tinyjobs.limits import Limit
from tinyjobs.runtime import run_on
from tinyjobs.testing import BackendContract
from tinyjobs.models import ExecutionError, Step
from tinyjobs.status import ExecutionStatus
from tinyjobs.testing.contract import ERROR, make_job, pruning
from tests.support import (
    PROCESS_EXIT_SECONDS,
    LoopBoundAppCases,
    Untouched,
    fork_without_warning,
    later_by,
    race_open_and_close,
    revealed,
    seconds_to_exit,
    skewed,
)

POSTGRES_URL = os.environ.get("TINYJOBS_POSTGRES_URL")

try:
    import psycopg
    from psycopg import errors
    from psycopg_pool import PoolClosed, PoolTimeout
    import psycopg.rows
    import psycopg.sql

    from tinyjobs.backends.postgres import PostgresBackend
    from tinyjobs.backends.postgres import backend as postgres_backend
    from tinyjobs.backends.postgres.schema import Tables
except ImportError:
    PostgresBackend = None


def jit_available() -> bool:
    if PostgresBackend is None or not POSTGRES_URL:
        return False
    try:
        with psycopg.Connection.connect(POSTGRES_URL, connect_timeout=5) as connection:
            return connection.execute("SELECT pg_jit_available()").fetchone()[0]
    except psycopg.Error:
        return False


JIT_AVAILABLE = jit_available()


def url_for(*, dbname: str | None = None, user: str | None = None, password: str | None = None) -> str:
    parts = urllib.parse.urlsplit(POSTGRES_URL)
    place = parts.hostname + (f":{parts.port}" if parts.port else "")
    who = user or parts.username or ""
    secret = password if user else parts.password
    signed = f"{who}:{secret}@" if secret else f"{who}@" if who else ""
    path = f"/{dbname}" if dbname else parts.path
    return parts._replace(netloc=signed + place, path=path).geturl()


@asynccontextmanager
async def proxied(link):
    target = urllib.parse.urlsplit(POSTGRES_URL)
    writers: list[asyncio.StreamWriter] = []
    closing = asyncio.Event()

    async def upstream() -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        reader, writer = await asyncio.open_connection(target.hostname, target.port or 5432)
        writers.append(writer)
        if closing.is_set():
            writer.close()
        return reader, writer

    async def tracked(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writers.append(writer)
        if closing.is_set():
            writer.close()
            return
        await link(reader, writer, upstream)

    server = await asyncio.start_server(tracked, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    place = target.hostname + (f":{target.port}" if target.port else "")
    try:
        yield POSTGRES_URL.replace(place, f"127.0.0.1:{port}", 1)
    finally:
        closing.set()
        server.close()
        for writer in writers:
            writer.close()
        await server.wait_closed()


@asynccontextmanager
async def stalling_proxy(rate: float | None = None):
    frozen = asyncio.Event()

    async def pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        backlog: asyncio.Queue[bytes] = asyncio.Queue()
        sending = asyncio.create_task(trickle(backlog, writer)) if rate else None
        with suppress(OSError, asyncio.CancelledError):
            while data := await reader.read(65536):
                if frozen.is_set():
                    continue
                if sending is None:
                    writer.write(data)
                    await writer.drain()
                else:
                    backlog.put_nowait(data)
        if sending is not None:
            backlog.put_nowait(b"")
            with suppress(OSError, asyncio.CancelledError):
                await sending

    async def trickle(backlog: asyncio.Queue[bytes], writer: asyncio.StreamWriter) -> None:
        while data := await backlog.get():
            writer.write(data)
            await writer.drain()
            await asyncio.sleep(len(data) / rate)

    async def link(reader, writer, upstream) -> None:
        upstream_reader, upstream_writer = await upstream()
        await asyncio.gather(pipe(reader, upstream_writer), pipe(upstream_reader, writer))

    async with proxied(link) as url:
        try:
            yield url, frozen
        finally:
            frozen.clear()


@asynccontextmanager
async def muting_proxy():
    muted: list[int] = []
    links: list[int] = []

    async def pipe(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, born: int | None
    ) -> None:
        with suppress(OSError, asyncio.CancelledError):
            while data := await reader.read(65536):
                if born is None or not muted or born >= muted[0]:
                    writer.write(data)
                    await writer.drain()

    async def link(reader, writer, upstream) -> None:
        born = len(links)
        upstream_reader, upstream_writer = await upstream()
        links.append(born)
        await asyncio.gather(
            pipe(reader, upstream_writer, None), pipe(upstream_reader, writer, born)
        )

    async with proxied(link) as url:
        yield url, lambda: muted.append(len(links))


@asynccontextmanager
async def parking_proxy(admit: int):
    links: list[asyncio.StreamWriter] = []
    admitted = [admit]

    async def pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        with suppress(OSError, asyncio.CancelledError):
            while data := await reader.read(65536):
                writer.write(data)
                await writer.drain()

    async def link(reader, writer, upstream) -> None:
        links.append(writer)
        if len(links) > admitted[0]:
            with suppress(OSError, asyncio.CancelledError):
                await reader.read()
            return
        upstream_reader, upstream_writer = await upstream()
        links.append(upstream_writer)
        await asyncio.gather(pipe(reader, upstream_writer), pipe(upstream_reader, writer))

    async with proxied(link) as url:
        yield url, admitted


@asynccontextmanager
async def gating_proxy():
    gates: list[asyncio.Event] = []

    async def pipe(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, gate: asyncio.Event | None
    ) -> None:
        with suppress(OSError, asyncio.CancelledError):
            while data := await reader.read(65536):
                if gate is not None:
                    await gate.wait()
                writer.write(data)
                await writer.drain()
            if gate is not None:
                await gate.wait()
            writer.close()

    async def link(reader, writer, upstream) -> None:
        gate = asyncio.Event()
        gate.set()
        gates.append(gate)
        upstream_reader, upstream_writer = await upstream()
        await asyncio.gather(
            pipe(reader, upstream_writer, gate), pipe(upstream_reader, writer, None)
        )

    def hold() -> None:
        for gate in gates:
            gate.clear()

    def release() -> None:
        for gate in gates:
            gate.set()

    async with proxied(link) as url:
        try:
            yield url, hold, release
        finally:
            release()


@asynccontextmanager
async def holding_proxy():
    held = asyncio.Event()

    async def pipe(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, holds: bool
    ) -> None:
        with suppress(OSError, asyncio.CancelledError):
            while data := await reader.read(65536):
                while holds and held.is_set():
                    await asyncio.sleep(0.01)
                writer.write(data)
                await writer.drain()
            writer.close()

    async def link(reader, writer, upstream) -> None:
        upstream_reader, upstream_writer = await upstream()
        await asyncio.gather(
            pipe(reader, upstream_writer, False), pipe(upstream_reader, writer, True)
        )

    async with proxied(link) as url:
        try:
            yield url, held
        finally:
            held.clear()


def signed_in_as(url: str, user: str) -> str:
    parts = urllib.parse.urlsplit(url)
    return parts._replace(netloc=f"{user}:tinyjobs@{parts.hostname}:{parts.port}").geturl()


async def as_role(role: str, *statements: str) -> None:
    async with await psycopg.AsyncConnection.connect(POSTGRES_URL, autocommit=True) as connection:
        await connection.execute(f'SET ROLE "{role}"')
        for statement in statements:
            await connection.execute(statement)


def new_prefix() -> str:
    return f"tinyjobs_test_{uuid.uuid4().hex[:16]}"


async def sql(query: str, parameters: dict | None = None) -> list[tuple]:
    async with await psycopg.AsyncConnection.connect(POSTGRES_URL, autocommit=True) as connection:
        cursor = await connection.execute(query, parameters)
        return await cursor.fetchall() if cursor.description else []


DROP_ATTEMPTS = 5


async def drop(prefix: str, schema: str | None = None) -> None:
    qualify = f'"{schema}".' if schema else ""
    tables = ", ".join(
        f'{qualify}"{prefix}_{table}"'
        for table in ("steps", "executions", "jobs", "schedules", "meta", "limits", "ran")
    )
    for attempt in range(DROP_ATTEMPTS):
        try:
            await sql(f"DROP TABLE IF EXISTS {tables} CASCADE")
            break
        except psycopg.errors.DeadlockDetected:
            if attempt == DROP_ATTEMPTS - 1:
                raise
            await asyncio.sleep(0.2)
    if schema:
        await sql(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def server_time() -> float:
    [(now,)] = await sql("SELECT extract(epoch FROM clock_timestamp())::double precision")
    return now


async def on_backend_loop(app: TinyJobs, coroutine):
    return await run_on(app.backend._loop, coroutine, "test")


async def _rows_of(connection, query: str, parameters: dict) -> list[tuple]:
    cursor = connection.cursor(row_factory=psycopg.rows.tuple_row)
    await cursor.execute(query, parameters)
    return await cursor.fetchall()


async def quiet_snapshots(seconds: float = 20.0) -> None:
    others = (
        "SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() "
        "AND (backend_xmin IS NOT NULL OR backend_xid IS NOT NULL)"
    )
    deadline = time.monotonic() + seconds
    while (await sql(others))[0][0] and time.monotonic() < deadline:
        await asyncio.sleep(0.05)


def requires_postgres(case):
    case = unittest.skipUnless(POSTGRES_URL, "set TINYJOBS_POSTGRES_URL to run the postgres tests")(case)
    return unittest.skipIf(
        PostgresBackend is None, "pip install 'tinyjobs[postgres]' to run the postgres tests"
    )(case)


@requires_postgres
class PostgresContractTests(BackendContract, unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.prefix = new_prefix()

    async def make_backend(self, clock):
        return PostgresBackend.from_url(POSTGRES_URL, prefix=self.prefix, clock=clock)

    async def asyncTearDown(self) -> None:
        await super().asyncTearDown()
        await drop(self.prefix)

    async def test_a_store_from_a_newer_release_is_refused_and_left_alone(self):
        from tinyjobs.backends.postgres.schema import SCHEMA_VERSION

        newer = str(SCHEMA_VERSION + 1)
        await sql(
            f"UPDATE \"{self.prefix}_meta\" SET value = %(v)s "
            "WHERE key IN ('schema_version', 'compatible_since')",
            {"v": newer},
        )
        with self.assertRaisesRegex(NewerStoreError, "newer than this tinyjobs"):
            await self.backend.setup()
        await sql(f"DELETE FROM \"{self.prefix}_meta\" WHERE key = 'compatible_since'")
        with self.assertRaisesRegex(NewerStoreError, "newer than this tinyjobs"):
            await self.backend.setup()
        stored = await sql(
            f"SELECT value FROM \"{self.prefix}_meta\" WHERE key = 'schema_version'"
        )
        self.assertEqual(stored, [(newer,)])

    async def test_a_store_of_the_release_before_gains_the_steps_after_a_lock_timeout(self):
        from psycopg import errors

        from tinyjobs.backends.postgres.backend import PostgresBackend

        await sql(f'DROP TABLE "{self.prefix}_steps"')
        await sql(f"UPDATE \"{self.prefix}_meta\" SET value = '3' WHERE key = 'schema_version'")
        create, timeouts = PostgresBackend._create, [errors.LockNotAvailable("busy")]

        async def creating(backend):
            if timeouts:
                raise timeouts.pop()
            await create(backend)

        with mock.patch.object(PostgresBackend, "_create", creating):
            upgraded = await self.open()

        job = (await upgraded.enqueue_many([make_job()]))[0]
        [held] = await upgraded.claim(worker_id="worker-a", queues=["default"], limit=1, lease_seconds=60)
        self.assertEqual((held.id, await upgraded.start_step(held, "fetch")), (job.id, True))
        self.assertEqual(
            await sql(f"SELECT value FROM \"{self.prefix}_meta\" WHERE key = 'schema_version'"),
            [("4",)],
        )

    async def test_a_newer_store_that_says_this_release_works_on_it_is_used_as_it_is(self):
        from tinyjobs.backends.postgres.schema import COMPATIBLE_SINCE, SCHEMA_VERSION

        meta = f'SELECT key, value FROM "{self.prefix}_meta" WHERE key = ANY(%(keys)s) ORDER BY key'
        keys = {"keys": ["compatible_since", "schema_version"]}
        self.assertEqual(
            await sql(meta, keys),
            [("compatible_since", str(COMPATIBLE_SINCE)), ("schema_version", str(SCHEMA_VERSION))],
        )
        newer = str(SCHEMA_VERSION + 1)
        await sql(
            f"UPDATE \"{self.prefix}_meta\" SET value = %(v)s WHERE key = 'schema_version'",
            {"v": newer},
        )
        beside = await self.open()
        self.assertEqual(
            await sql(meta, keys),
            [("compatible_since", str(COMPATIBLE_SINCE)), ("schema_version", newer)],
        )
        job = await beside.enqueue(make_job())
        self.assertEqual([claimed.id for claimed in await self.claim()], [job.id])
        await sql(f'DROP INDEX "{self.prefix}_jobs_waiting"')
        with self.assertRaisesRegex(ConfigurationError, "jobs_waiting"):
            await self.open()
        self.assertEqual(
            await sql("SELECT to_regclass(%(index)s)", {"index": f"{self.prefix}_jobs_waiting"}),
            [(None,)],
        )

    async def test_a_backend_keeps_following_the_server_clock_through_setup_and_children(self):
        following = PostgresBackend.from_url(POSTGRES_URL, prefix=self.prefix)
        self.opened.append(following)
        await following.setup()
        parent = await following.enqueue(make_job())
        child = await following.enqueue(make_job(after=parent.id))
        [claimed] = await following.claim(
            worker_id="w", queues=["default"], limit=1, lease_seconds=60
        )
        self.assertTrue(await following.complete(claimed, None))
        await following.setup()
        self.assertIn("statement_timestamp", following._queries.reap)
        self.assertEqual((await following.get(child.id)).status, JobStatus.QUEUED)
        frozen = await self.open()
        self.assertNotIn("statement_timestamp", frozen._queries.reap)

    async def test_a_version_one_store_is_upgraded_in_place(self):
        jobs = f'"{self.prefix}_jobs"'
        kept = await self.enqueue(dedup_key="invoice:1")
        await sql(f'DROP TABLE "{self.prefix}_limits"')
        await sql(f'DROP INDEX "{self.prefix}_jobs_held"')
        await sql(f'DROP INDEX "{self.prefix}_jobs_running_by_task"')
        await sql(f'DROP INDEX "{self.prefix}_jobs_dedup"')
        await sql(
            f'CREATE UNIQUE INDEX "{self.prefix}_jobs_dedup" ON {jobs} (dedup_digest) '
            "WHERE dedup_digest IS NOT NULL AND status IN ('queued', 'running')"
        )
        await sql(
            f'ALTER TABLE {jobs} DROP CONSTRAINT "{self.prefix}_jobs_status_check", '
            "ADD CONSTRAINT legacy_status CHECK "
            "(status IN ('queued', 'running', 'success', 'failed', 'cancelled'))"
        )
        await sql(f"ALTER TABLE {jobs} DROP COLUMN runs_after, DROP COLUMN waiting_on")
        await sql(f"UPDATE \"{self.prefix}_meta\" SET value = '1' WHERE key = 'schema_version'")
        upgraded = await self.open()
        self.assertEqual(
            await sql(f"SELECT value FROM \"{self.prefix}_meta\" WHERE key = 'schema_version'"),
            [("4",)],
        )
        self.assertEqual(
            await sql(
                "SELECT pg_get_constraintdef(oid) LIKE '%%held%%' FROM pg_constraint "
                "WHERE conrelid = %(jobs)s::regclass AND contype = 'c'",
                {"jobs": jobs},
            ),
            [(True,)],
        )
        self.assertEqual(
            await sql(
                "SELECT indexrelid::regclass::text, pg_get_expr(indpred, indrelid) "
                "FROM pg_index WHERE indrelid = %(jobs)s::regclass AND indpred IS NOT NULL "
                "AND indexrelid::regclass::text IN (%(dedup)s, %(held)s, %(running)s) ORDER BY 1",
                {
                    "jobs": jobs,
                    "dedup": f"{self.prefix}_jobs_dedup",
                    "held": f"{self.prefix}_jobs_held",
                    "running": f"{self.prefix}_jobs_running_by_task",
                },
            ),
            [
                (
                    f"{self.prefix}_jobs_dedup",
                    "((dedup_digest IS NOT NULL) AND (status = ANY "
                    "(ARRAY['queued'::text, 'held'::text, 'waiting'::text, 'running'::text])))",
                ),
                (f"{self.prefix}_jobs_held", "(status = 'held'::text)"),
                (f"{self.prefix}_jobs_running_by_task", "(status = 'running'::text)"),
            ],
        )
        self.assertEqual(
            await sql("SELECT to_regclass(%(limits)s) IS NOT NULL", {"limits": f"{self.prefix}_limits"}),
            [(True,)],
        )
        await upgraded.enqueue(make_job(run_at=1.0))
        claimed = await upgraded.claim(
            worker_id="w", queues=["default"], limit=10, lease_seconds=60,
            limits={"tests.noop": Limit(concurrency=1)},
        )
        self.assertEqual([job.id for job in claimed], [kept.id])
        self.assertEqual((await upgraded.counts_by_status())["held"], 1)

    async def test_a_store_written_by_0_16_learns_to_keep_waiting_jobs(self):
        jobs = f'"{self.prefix}_jobs"'
        parent = await self.enqueue(dedup_key="invoice:1")
        held = await self.enqueue(run_at=1.0)
        await sql(f"UPDATE {jobs} SET status = 'held' WHERE id = %(id)s", {"id": held.id})
        await sql(f"ALTER TABLE {jobs} DROP COLUMN runs_after, DROP COLUMN waiting_on")
        await sql(f'DROP INDEX "{self.prefix}_jobs_dedup"')
        await sql(
            f'CREATE UNIQUE INDEX "{self.prefix}_jobs_dedup" ON {jobs} (dedup_digest) '
            "WHERE dedup_digest IS NOT NULL AND status IN ('queued', 'held', 'running')"
        )
        await sql(
            f'ALTER TABLE {jobs} DROP CONSTRAINT "{self.prefix}_jobs_status_check", '
            f'ADD CONSTRAINT "{self.prefix}_jobs_status_check" CHECK '
            "(status IN ('queued', 'held', 'running', 'success', 'failed', 'cancelled'))"
        )
        await sql(f"UPDATE \"{self.prefix}_meta\" SET value = '2' WHERE key = 'schema_version'")
        upgraded = await self.open()
        self.assertEqual(
            await sql(f"SELECT value FROM \"{self.prefix}_meta\" WHERE key = 'schema_version'"),
            [("4",)],
        )
        self.assertEqual(
            await sql(
                "SELECT pg_get_expr(indpred, indrelid) FROM pg_index "
                "WHERE indexrelid = %(index)s::regclass",
                {"index": f"{self.prefix}_jobs_waiting"},
            ),
            [("(waiting_on IS NOT NULL)",)],
        )
        self.assertEqual((await upgraded.get(held.id)).status, JobStatus.HELD)
        child = await upgraded.enqueue(make_job(after=parent.id, dedup_key="report:1"))
        again = await upgraded.enqueue(make_job(dedup_key="report:1"))
        self.assertEqual((child.status, again.id), (JobStatus.WAITING, child.id))
        [claimed] = await upgraded.claim(
            worker_id="w", queues=["default"], limit=1, lease_seconds=60
        )
        self.assertTrue(await upgraded.complete(claimed, None))
        self.assertEqual((await upgraded.get(child.id)).status, JobStatus.QUEUED)

    async def test_a_store_pays_for_waiting_jobs_only_once_it_has_held_one(self):
        flag = f"SELECT count(*) FROM \"{self.prefix}_meta\" WHERE key LIKE 'following:%%'"
        await self.finish(await self.enqueue())
        self.assertEqual((await sql(flag), self.backend._releasing), ([(0,)], False))
        other = await self.open()
        parent = await self.enqueue(run_at=1.0)
        children = [await other.enqueue(make_job(after=parent.id)) for _ in range(2)]
        self.assertEqual(await sql(flag), [(1,)])
        self.assertFalse(self.backend._releasing)
        await self.finish(parent)
        self.assertTrue(self.backend._releasing)
        self.assertEqual(await self.statuses(*children), [JobStatus.QUEUED] * 2)
        line = [await self.enqueue(run_at=2.0)]
        line.append(await self.child_of(line[0]))
        with mock.patch.object(self.backend, "_release_children") as separate:
            await self.finish(line[0])
        separate.assert_not_called()
        self.assertEqual(await self.statuses(*line), [JobStatus.SUCCESS, JobStatus.QUEUED])

    async def test_children_a_failed_release_left_waiting_are_queued_by_the_reaper(self):
        parent = await self.enqueue()
        child = await self.child_of(parent)
        broken = mock.patch.object(
            self.backend._queries, "release_children", "SELECT 1 / 0 AS woken"
        )
        with broken, self.assertLogs("tinyjobs", level="WARNING") as logs:
            await self.finish(parent)
        self.assertIn("the next reaper pass", logs.output[0])
        self.assertEqual(await self.statuses(parent, child), [JobStatus.SUCCESS, JobStatus.WAITING])
        await self.backend.reap_expired()
        self.assertEqual(await self.statuses(child), [JobStatus.QUEUED])

    async def test_a_long_line_is_cancelled_by_index_whatever_else_waits(self):
        jobs = f'"{self.prefix}_jobs"'
        [(options,)] = await sql(
            "SELECT attoptions FROM pg_attribute "
            "WHERE attrelid = %(jobs)s::regclass AND attname = 'waiting_on'",
            {"jobs": jobs},
        )
        self.assertIn("n_distinct=-1", options)
        crowd = await self.enqueue(queue="crowd")
        await sql(
            f"INSERT INTO {jobs} (id, task, payload, codec, queue, status, run_at, created_at, "
            "runs_after, waiting_on) SELECT 'crowd-' || n, 'tests.noop', '\\x7b7d'::bytea, 'json', "
            "'crowd', 'waiting', 0, 0, %(parent)s, %(parent)s FROM generate_series(1, 20000) AS n",
            {"parent": crowd.id},
        )
        head = await self.enqueue()
        await sql(
            f"INSERT INTO {jobs} (id, task, payload, codec, queue, status, run_at, created_at, "
            "runs_after, waiting_on) SELECT 'line-' || lpad(n::text, 5, '0'), 'tests.noop', "
            "'\\x7b7d'::bytea, 'json', 'default', 'waiting', 0, 0, before.id, before.id "
            "FROM generate_series(1, 1000) AS n, LATERAL (SELECT CASE WHEN n = 1 THEN %(head)s "
            "ELSE 'line-' || lpad((n - 1)::text, 5, '0') END AS id) AS before",
            {"head": head.id},
        )
        await sql(f"ANALYZE {jobs}")
        started = time.monotonic()
        self.assertTrue(await self.backend.cancel(head.id))
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertEqual(
            await self.backend.counts_by_status(),
            {"cancelled": 1001, "queued": 1, "waiting": 20000},
        )

    async def test_an_enqueue_looks_again_at_a_child_whose_parent_ended_under_it(self):
        ended = {}
        async def end_the_parent(jobs, now):
            for parent, status in ended.items():
                await sql(
                    f'UPDATE "{self.prefix}_jobs" SET status = %(status)s WHERE id = %(id)s',
                    {"status": status, "id": parent},
                )
            return await looking(jobs, now)

        looking = self.backend._settle_sent
        self.backend._settle_sent = end_the_parent
        done, failed, running = [await self.enqueue() for _ in range(3)]
        ended.update({done.id: "success", failed.id: "failed"})
        self.clock.advance(3)
        released = await self.child_of(done)
        cancelled = await self.child_of(failed)
        kept = await self.child_of(running)
        self.assertEqual(
            [(job.status, job.last_error) for job in (released, cancelled, kept)],
            [
                (JobStatus.QUEUED, None),
                (JobStatus.CANCELLED, PARENT_ENDED_MESSAGE),
                (JobStatus.WAITING, None),
            ],
        )
        self.assertEqual((released.run_at, cancelled.finished_at), (self.clock.now(),) * 2)
        self.assertEqual(
            await self.statuses(released, cancelled, kept),
            [JobStatus.QUEUED, JobStatus.CANCELLED, JobStatus.WAITING],
        )
        broken = mock.patch.object(self.backend._queries, "settle_sent", "SELECT 1 / 0")
        with broken:
            late = await self.child_of(running)
        self.assertEqual(late.status, JobStatus.WAITING)

    async def test_an_upgrade_tells_the_planner_the_new_column_is_empty(self):
        jobs = f'"{self.prefix}_jobs"'
        await self.backend.enqueue_many([make_job() for _ in range(300)])
        await sql(f"ALTER TABLE {jobs} DROP COLUMN runs_after, DROP COLUMN waiting_on")
        await sql(f"ANALYZE {jobs}")
        await sql(f"UPDATE \"{self.prefix}_meta\" SET value = '2' WHERE key = 'schema_version'")
        await self.open()
        self.assertEqual(
            await sql(
                "SELECT null_frac FROM pg_stats WHERE tablename = %(jobs)s "
                "AND attname = 'waiting_on'",
                {"jobs": f"{self.prefix}_jobs"},
            ),
            [(1.0,)],
        )

    async def test_a_child_that_missed_its_parent_ending_is_settled_by_the_reaper(self):
        jobs = f'"{self.prefix}_jobs"'
        done, failed, gone = [await self.enqueue() for _ in range(3)]
        late = [await self.child_of(parent) for parent in (done, failed, gone)]
        below = await self.child_of(late[1])
        waiting = await self.child_of(await self.enqueue())
        await sql(f"UPDATE {jobs} SET status = 'success' WHERE id = %(id)s", {"id": done.id})
        await sql(f"UPDATE {jobs} SET status = 'failed' WHERE id = %(id)s", {"id": failed.id})
        await sql(f"DELETE FROM {jobs} WHERE id = %(id)s", {"id": gone.id})
        self.clock.advance(7)
        await self.backend.reap_expired()
        self.assertEqual(
            await self.statuses(*late, below, waiting),
            [JobStatus.QUEUED, *[JobStatus.CANCELLED] * 3, JobStatus.WAITING],
        )
        self.assertEqual((await self.stored(late[0])).run_at, self.clock.now())
        await self.assert_cancelled_with_the_parent(late[1], below)
        gone = await self.stored(late[2])
        self.assertEqual(
            (gone.last_error, gone.finished_at), (PARENT_GONE_MESSAGE, self.clock.now())
        )
        self.assertTrue(await self.backend.requeue(gone.id))
        self.assertEqual(await self.statuses(gone), [JobStatus.QUEUED])

    async def test_purge_keeps_a_parent_a_child_still_waits_on(self):
        jobs = f'"{self.prefix}_jobs"'
        parent = await self.enqueue()
        child = await self.child_of(parent)
        await sql(
            f"UPDATE {jobs} SET status = 'success', finished_at = 1 WHERE id = %(id)s",
            {"id": parent.id},
        )
        everything = pruning(success=1e-9)
        self.assertEqual(await self.backend.purge(everything, self.clock.now() + 10), 0)
        await self.backend.reap_expired()
        self.assertEqual(await self.statuses(child), [JobStatus.QUEUED])
        self.assertEqual(await self.backend.purge(everything, self.clock.now() + 20), 1)

    async def test_a_child_sent_in_an_open_transaction_holds_nothing_back(self):
        flag = f"SELECT count(*) FROM \"{self.prefix}_meta\" WHERE key LIKE 'following:%%'"
        parent, other = await self.enqueue(), await self.enqueue(run_at=1.0)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as sender:
            [child] = await self.backend.aenqueue_in(sender, [make_job(after=parent.id)])
            self.assertEqual(child.status, JobStatus.WAITING)
            second = await asyncio.wait_for(
                self.backend.enqueue(make_job(after=other.id)), timeout=5
            )
            self.assertEqual(second.status, JobStatus.WAITING)
            claimed = await self.claim()
            self.assertEqual(sorted(job.id for job in claimed), sorted([parent.id, other.id]))
            for job in claimed:
                self.assertTrue(await self.backend.complete(job, None))
            self.assertEqual(await asyncio.wait_for(self.backend.reap_expired(), timeout=5), 0)
            self.assertEqual(await self.statuses(second), [JobStatus.QUEUED])
            await sender.rollback()
        self.assertEqual(await sql(flag), [(1,)])
        self.assertIsNone(await self.stored(child))
        third = await self.child_of(await self.enqueue(run_at=2.0))
        await sql(f"DELETE FROM \"{self.prefix}_meta\" WHERE key LIKE 'following:%%'")
        await self.backend.reap_expired()
        self.assertEqual(await sql(flag), [(1,)])
        self.assertEqual(await self.statuses(third), [JobStatus.WAITING])

    async def test_a_child_sent_under_repeatable_read_survives_the_first_child_elsewhere(self):
        parent = await self.enqueue()
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as sender:
            await sender.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            await sender.execute("SELECT 1")
            first = await self.child_of(parent)
            [second] = await self.backend.aenqueue_in(sender, [make_job(after=parent.id)])
            await sender.commit()
        self.assertEqual(await self.statuses(first, second), [JobStatus.WAITING] * 2)
        await self.finish(parent)
        self.assertEqual(await self.statuses(first, second), [JobStatus.QUEUED] * 2)

    async def test_a_reaper_pass_that_cannot_settle_still_reaps_and_recounts(self):
        claimed = await self.claimed_one()
        broken = mock.patch.object(self.backend._queries, "settle_waiting", "SELECT 1 / 0")
        with broken, self.assertLogs("tinyjobs", level="WARNING") as logs:
            self.assertEqual(await self.reap_after_the_lease(), 1)
        self.assertIn("the next one tries again", logs.output[0])
        self.assertEqual(await self.statuses(claimed), [JobStatus.FAILED])

    async def test_a_store_that_lost_its_version_row_is_brought_up_like_an_old_one(self):
        jobs = f'"{self.prefix}_jobs"'
        await sql(f"ALTER TABLE {jobs} DROP COLUMN runs_after, DROP COLUMN waiting_on")
        await sql(
            f'ALTER TABLE {jobs} DROP CONSTRAINT "{self.prefix}_jobs_status_check", '
            f'ADD CONSTRAINT "{self.prefix}_jobs_status_check" CHECK '
            "(status IN ('queued', 'held', 'running', 'success', 'failed', 'cancelled'))"
        )
        await sql(f"DELETE FROM \"{self.prefix}_meta\" WHERE key = 'schema_version'")
        restored = await self.open()
        parent = await restored.enqueue(make_job())
        child = await restored.enqueue(make_job(after=parent.id))
        self.assertEqual(child.status, JobStatus.WAITING)
        self.assertEqual(
            await sql(f"SELECT value FROM \"{self.prefix}_meta\" WHERE key = 'schema_version'"),
            [("4",)],
        )

    async def test_children_sent_while_their_parents_finish_are_never_left_waiting(self):
        parents = [await self.enqueue(run_at=float(index)) for index in range(40)]
        claimed = await self.claim(limit=40)

        async def send(parent):
            return await self.backend.enqueue(make_job(after=parent.id))

        async def finish(job):
            await self.backend.complete(job, None)

        outcomes = await asyncio.gather(
            *(send(parent) for parent in parents), *(finish(job) for job in claimed)
        )
        children = outcomes[: len(parents)]
        await self.backend.reap_expired()
        self.assertEqual(await self.statuses(*children), [JobStatus.QUEUED] * len(children))

    async def test_the_reaper_writes_the_running_counts_back_from_the_running_jobs(self):
        for index in range(2):
            await self.enqueue(run_at=float(index))
        await self.limited(**{"tests.noop": Limit(concurrency=5)})
        limits = f'"{self.prefix}_limits"'
        await sql(f"INSERT INTO {limits} (task, running) VALUES ('tests.idle', 7)")
        await sql(f"UPDATE {limits} SET running = 9 WHERE task = 'tests.noop'")
        await self.backend.reap_expired()
        self.assertEqual(
            await sql(f"SELECT task, running FROM {limits} ORDER BY task"),
            [("tests.idle", 0), ("tests.noop", 2)],
        )

    async def test_a_claim_without_limits_takes_room_from_a_limited_task(self):
        limits = {"tests.noop": Limit(concurrency=1)}
        first = await self.enqueue()
        [taken] = await self.limited(**limits)
        second = await self.enqueue(run_at=1.0)
        [unknown] = await self.claim()
        running = f'SELECT running FROM "{self.prefix}_limits"'
        self.assertEqual((taken.id, unknown.id), (first.id, second.id))
        self.assertEqual(await sql(running), [(2,)])
        await self.backend.hand_back(unknown, 0.0)
        self.assertEqual(await sql(running), [(1,)])
        self.assertEqual(await self.limited(**limits), [])
        self.assertEqual(await self.statuses(second), [JobStatus.HELD])

    async def test_a_worker_without_a_task_s_limit_still_counts_its_running_jobs(self):
        running = f"SELECT running FROM \"{self.prefix}_limits\" WHERE task = 'tests.x'"
        first = await self.enqueue(task="tests.x", run_at=0.0)
        self.assertEqual(
            [job.id for job in await self.limited(**{"tests.x": Limit(concurrency=1)})], [first.id]
        )
        second = await self.enqueue(task="tests.x", run_at=1.0)
        other = await self.enqueue(task="tests.t", run_at=2.0)
        elsewhere = await self.limited(worker="worker-b", **{"tests.t": Limit(concurrency=5)})
        self.assertEqual(sorted(job.id for job in elsewhere), sorted([second.id, other.id]))
        self.assertEqual(await sql(running), [(2,)])
        await self.backend.hand_back(await self.stored(second), 0.0)
        self.assertEqual(await sql(running), [(1,)])
        self.assertEqual(await self.limited(**{"tests.x": Limit(concurrency=1)}), [])

    async def test_a_held_job_waits_behind_due_work_another_queue_had_not_yet_read(self):
        limits = {"tests.noop": Limit(concurrency=1)}
        busy = await self.enqueue(queue="b", run_at=0.0)
        held = await self.enqueue(queue="b", run_at=4.0)
        self.assertEqual([job.id for job in await self.limited(queues=("b",), **limits)], [busy.id])
        self.assertEqual(await self.statuses(held), [JobStatus.HELD])
        await self.backend.complete(await self.stored(busy), None)
        a = [await self.enqueue(task="tests.mail", queue="a", run_at=at) for at in (1.0, 5.0, 6.0)]
        b = [await self.enqueue(task="tests.mail", queue="b", run_at=at) for at in (2.0, 3.0)]
        claimed = await self.limited(limit=3, queues=("a", "b"), **limits)
        self.assertNotIn(held.id, [job.id for job in claimed])
        self.assertEqual(await self.statuses(held), [JobStatus.HELD])
        self.assertEqual([job.id for job in claimed], [job.id for job in a])
        claimed = await self.limited(limit=3, queues=("a", "b"), **limits)
        self.assertEqual([job.id for job in claimed], [b[0].id, b[1].id, held.id])

    async def test_a_limits_row_deleted_behind_the_backend_is_made_again(self):
        limits = {"tests.noop": Limit(concurrency=1)}
        first = await self.enqueue(run_at=0.0)
        self.assertEqual([job.id for job in await self.limited(**limits)], [first.id])
        await self.backend.complete(await self.stored(first), None)
        await sql(f'DELETE FROM "{self.prefix}_limits"')
        second = await self.enqueue(run_at=1.0)
        self.assertEqual([job.id for job in await self.limited(**limits)], [second.id])
        self.assertEqual(
            await sql(f'SELECT task, running FROM "{self.prefix}_limits"'), [("tests.noop", 1)]
        )

    async def test_releasing_the_held_jobs_of_a_task_keeps_its_limits_row(self):
        limits = {"tests.noop": Limit(concurrency=1, interval=60.0)}
        rows = f'SELECT task, running, last_at FROM "{self.prefix}_limits"'
        first = await self.enqueue(run_at=0.0)
        held = await self.enqueue(run_at=1.0)
        await self.limited(**limits)
        self.assertEqual(await self.backend.release_held(["tests.noop"]), 1)
        self.assertEqual(await sql(rows), [("tests.noop", 1, self.clock.now())])
        self.assertEqual(await self.statuses(first, held), [JobStatus.RUNNING, JobStatus.QUEUED])
        self.assertEqual(await self.limited(**limits), [])
        self.assertEqual(await self.statuses(held), [JobStatus.HELD])

    async def test_the_held_line_is_read_through_the_held_index_per_queue(self):
        limits = {"tests.noop": Limit(concurrency=1)}
        await self.enqueue(queue="default")
        await self.limited(**limits)
        await self.backend.enqueue_many(
            [make_job(queue="elsewhere", run_at=float(index)) for index in range(3000)]
        )
        await self.limited(queues=("elsewhere",), limit=1000, **limits)
        await sql(f'ANALYZE "{self.prefix}_jobs"')
        query, parameters = self.backend._claiming(
            self.clock.now(), ["default", "mail"], "w", 10, 60.0, limits
        )
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL, autocommit=True) as connection:
            cursor = await connection.execute(f"EXPLAIN {query}", parameters)
            plan = "\n".join(row[0] for row in await cursor.fetchall())
        lines = plan.splitlines()
        held_reads = [
            (line, lines[place + 1])
            for place, line in enumerate(lines)
            if f"using {self.prefix}_jobs_held" in line
        ]
        self.assertEqual(len(held_reads), 2, plan)
        for scan, condition in held_reads:
            self.assertIn("Index Scan", scan, plan)
            self.assertIn("(task = ", condition, plan)
            self.assertIn('"left"(queue, 500) = "left"(wanted', condition, plan)

    async def test_an_upgrade_is_not_cut_short_by_the_statement_timeout(self):
        jobs = f'"{self.prefix}_jobs"'
        await self.enqueue()
        await sql(f'DROP TABLE "{self.prefix}_limits"')
        await sql(f'DROP INDEX "{self.prefix}_jobs_held"')
        await sql(f'DROP INDEX "{self.prefix}_jobs_running_by_task"')
        await sql(f"UPDATE \"{self.prefix}_meta\" SET value = '1' WHERE key = 'schema_version'")
        slow = PostgresBackend.from_url(
            POSTGRES_URL, prefix=self.prefix, clock=self.clock, statement_timeout=0.5
        )
        self.addAsyncCleanup(slow.close)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as writer:
            await writer.execute(f"UPDATE {jobs} SET priority = priority")
            setting_up = asyncio.ensure_future(slow.setup())
            await asyncio.sleep(1.5)
            self.assertFalse(setting_up.done())
            await writer.commit()
        await asyncio.wait_for(setting_up, 10)
        self.assertEqual(
            await sql(f"SELECT value FROM \"{self.prefix}_meta\" WHERE key = 'schema_version'"),
            [("4",)],
        )

    async def test_a_short_read_holding_jobs_of_a_saturated_task_runs_one_statement(self):
        limits = {"tests.noop": Limit(concurrency=1)}
        await self.enqueue(run_at=0.0)
        await self.limited(**limits)
        for index in range(3):
            await self.enqueue(run_at=1.0 + index)
        real = self.backend._claimed
        statements = []

        async def counted(*args, **kwargs):
            statements.append(args)
            return await real(*args, **kwargs)

        with mock.patch.object(self.backend, "_claimed", counted):
            self.assertEqual(await self.limited(**limits), [])
        self.assertEqual(len(statements), 1)
        self.assertEqual((await self.backend.counts_by_status())["held"], 3)

    async def test_a_new_limits_row_waits_for_a_completion_in_flight_before_counting(self):
        limits = {"tests.noop": Limit(concurrency=1)}
        first = await self.enqueue(run_at=0.0)
        [running] = await self.claim()
        second = await self.enqueue(run_at=1.0)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as finishing:
            await finishing.execute(
                f"UPDATE \"{self.prefix}_jobs\" SET status = 'success' WHERE id = %(id)s",
                {"id": running.id},
            )
            claiming = asyncio.ensure_future(self.limited(**limits))
            await asyncio.sleep(0.5)
            self.assertFalse(claiming.done())
            await finishing.commit()
        self.assertEqual(first.id, running.id)
        self.assertEqual([job.id for job in await asyncio.wait_for(claiming, 10)], [second.id])
        self.assertEqual(
            await sql(f'SELECT task, running FROM "{self.prefix}_limits"'), [("tests.noop", 1)]
        )

    async def test_a_recount_and_a_completion_in_flight_never_deadlock(self):
        limits = {"tests.noop": Limit(concurrency=1)}
        await self.enqueue()
        [running] = await self.limited(**limits)
        prefix = self.prefix
        await sql(f'CREATE SEQUENCE "{prefix}_slept"')
        self.addAsyncCleanup(sql, f'DROP SEQUENCE IF EXISTS "{prefix}_slept"')
        await sql(
            f'CREATE FUNCTION "{prefix}_slow"() RETURNS trigger LANGUAGE plpgsql AS '
            f"$$ BEGIN IF pg_catalog.nextval('public.\"{prefix}_slept\"') = 1 THEN "
            "PERFORM pg_catalog.pg_sleep(1.5); END IF; RETURN NEW; END $$"
        )
        self.addAsyncCleanup(sql, f'DROP FUNCTION IF EXISTS "{prefix}_slow"() CASCADE')
        await sql(
            f'CREATE TRIGGER slow BEFORE UPDATE ON "{prefix}_jobs" '
            f'FOR EACH ROW EXECUTE FUNCTION "{prefix}_slow"()'
        )
        with self.assertNoLogs("tinyjobs.postgres", "WARNING"):
            completing = asyncio.ensure_future(self.backend.complete(running, None))
            await asyncio.sleep(0.3)
            await self.backend._recounted_from_running(["tests.noop"])
            self.assertTrue(await asyncio.wait_for(completing, 10))
        self.assertEqual(await sql(f'SELECT running FROM "{prefix}_limits"'), [(0,)])

    async def test_one_reaper_pass_per_interval_recounts_the_whole_store(self):
        await self.enqueue()
        await self.limited(**{"tests.noop": Limit(concurrency=5)})
        limits = f'"{self.prefix}_limits"'
        other = await self.open()
        await sql(f"UPDATE {limits} SET running = 9")
        await self.backend.reap_expired()
        self.assertEqual(await sql(f"SELECT running FROM {limits}"), [(1,)])
        await sql(f"UPDATE {limits} SET running = 9")
        await other.reap_expired()
        await self.backend.reap_expired()
        self.assertEqual(await sql(f"SELECT running FROM {limits}"), [(9,)])
        self.clock.advance(postgres_backend.RECOUNT_SECONDS)
        await other.reap_expired()
        self.assertEqual(await sql(f"SELECT running FROM {limits}"), [(1,)])

    async def test_a_recount_time_ahead_of_the_clock_does_not_stop_the_recounts(self):
        await self.enqueue()
        await self.limited(**{"tests.noop": Limit(concurrency=5)})
        prefix = self.prefix
        await sql(f'UPDATE "{prefix}_limits" SET running = 9')
        await sql(
            f"INSERT INTO \"{prefix}_meta\" (key, value) VALUES ('last_recount_at', %(at)s) "
            "ON CONFLICT (key) DO UPDATE SET value = excluded.value",
            {"at": repr(self.clock.now() + 3600.0)},
        )
        await self.backend.reap_expired()
        self.assertEqual(await sql(f'SELECT running FROM "{prefix}_limits"'), [(1,)])

    async def test_held_jobs_are_released_in_batches(self):
        limits = {"tests.noop": Limit(concurrency=1)}
        await self.enqueue(run_at=0.0)
        for index in range(5):
            await self.enqueue(run_at=1.0 + index, queue=("default", "mail")[index % 2])
        await self.limited(queues=("default", "mail"), **limits)
        self.assertEqual((await self.backend.counts_by_status())["held"], 5)
        real = self.backend._retrying
        batches = []

        async def counted(query, parameters, **options):
            if query in (self.backend._queries.release_held, self.backend._queries.release_held_in):
                batches.append(query)
            return await real(query, parameters, **options)

        with (
            mock.patch.object(postgres_backend, "RELEASE_BATCH", 2),
            mock.patch.object(self.backend, "_retrying", counted),
        ):
            self.assertEqual(await self.backend.release_held(["tests.noop"], ["mail"]), 2)
            self.assertEqual(len(batches), 2)
            self.assertEqual(await self.backend.release_held(["tests.noop"]), 3)
        self.assertEqual(len(batches), 4)
        self.assertEqual((await self.backend.counts_by_status()).get("held", 0), 0)

    async def test_the_reaper_lowers_the_running_count_of_the_jobs_it_takes_back(self):
        limits = {"tests.noop": Limit(concurrency=2)}
        for index in range(2):
            await self.enqueue(run_at=float(index), max_attempts=2)
        self.assertEqual(len(await self.limited(**limits)), 2)
        running = f'SELECT running FROM "{self.prefix}_limits"'
        self.assertEqual(await sql(running), [(2,)])
        self.clock.advance(61)

        async def untouched(*args):
            return None

        with mock.patch.object(self.backend, "_recounted", untouched):
            self.assertEqual(await self.backend.reap_expired(), 2)
        self.assertEqual(await sql(running), [(0,)])

    async def test_a_drain_of_one_job_at_a_time_reaches_the_work_behind_a_saturated_task(self):
        limits = {"tests.noop": Limit(concurrency=1)}
        await self.enqueue(run_at=0.0)
        await self.backend.enqueue_many(
            [make_job(run_at=1.0 + index, priority=5) for index in range(30)]
        )
        other = await self.enqueue(task="tests.mail", run_at=100.0)
        self.assertEqual(len(await self.limited(limit=1, **limits)), 1)
        claims = 0
        taken: list = []
        while not taken and claims < 10:
            claims += 1
            taken = await self.limited(limit=1, **limits)
        self.assertEqual([job.id for job in taken], [other.id])
        self.assertLessEqual(claims, 4)

    async def test_a_held_job_keeps_its_dedup_key(self):
        await self.enqueue()
        held = await self.enqueue(run_at=1.0, dedup_key="invoice:1")
        await self.limited(**{"tests.noop": Limit(concurrency=1)})
        self.assertEqual(await self.statuses(held), [JobStatus.HELD])
        again = await self.enqueue(dedup_key="invoice:1")
        [batched] = await self.backend.enqueue_many([make_job(dedup_key="invoice:1")])
        self.assertEqual((again.id, batched.id), (held.id, held.id))
        self.assertEqual(await self.backend.counts_by_status(), {"running": 1, "held": 1})

    async def test_backends_setting_up_one_store_at_once_all_succeed(self):
        await drop(self.prefix)
        racers = [await self.make_backend(self.clock) for _ in range(8)]
        try:
            await asyncio.gather(*(backend.setup() for backend in racers))
            job = await racers[3].enqueue(make_job())
            self.assertEqual((await racers[5].get(job.id)).id, job.id)
        finally:
            for backend in racers:
                await backend.close()

    async def test_setting_up_again_keeps_every_job(self):
        job = await self.enqueue()
        await self.backend.setup()
        self.assertEqual((await self.stored(job)).status, JobStatus.QUEUED)

    async def test_enqueueing_the_same_id_again_returns_the_stored_job(self):
        job = await self.enqueue(priority=3)
        again = await self.backend.enqueue(make_job(id=job.id, priority=9))
        self.assertEqual((again.id, again.priority), (job.id, 3))
        self.assertEqual((await self.backend.list(limit=10)).items, [await self.stored(job)])

    async def test_a_large_batch_keeps_its_order_and_its_dedup_keys(self):
        jobs = [make_job(created_at=float(n)) for n in range(2500)]
        for position in (10, 1500, 2400):
            jobs[position].dedup_key = "shared"
        stored = await self.backend.enqueue_many(jobs)
        self.assertEqual(len(stored), 2500)
        self.assertEqual([job.id for job in stored[:10]], [job.id for job in jobs[:10]])
        self.assertEqual({stored[n].id for n in (10, 1500, 2400)}, {jobs[10].id})
        self.assertEqual((await self.backend.counts_by_status())["queued"], 2498)

    async def test_a_large_batch_inside_a_caller_transaction_lives_and_dies_with_it(self):
        jobs = [make_job(created_at=float(n)) for n in range(2500)]
        jobs[2400].dedup_key = jobs[10].dedup_key = "shared"
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as connection:
            async with connection.transaction(force_rollback=True):
                stored = await self.backend.aenqueue_in(connection, jobs)
                self.assertEqual(stored[2400].id, jobs[10].id)
                self.assertEqual(await self.backend.counts_by_status(), {})
            self.assertEqual(await self.backend.counts_by_status(), {})
            async with connection.transaction():
                await self.backend.aenqueue_in(connection.cursor(), jobs)
        self.assertEqual((await self.backend.counts_by_status())["queued"], 2499)

    async def test_a_large_batch_that_fails_halfway_stores_nothing(self):
        jobs = [make_job() for _ in range(1500)]
        jobs[1200].priority = 2**40
        with self.assertRaises(psycopg.DataError):
            await self.backend.enqueue_many(jobs)
        self.assertEqual(await self.backend.counts_by_status(), {})

    async def test_a_holder_that_finishes_before_it_is_read_lets_the_new_job_in(self):
        holder = await self.claimed_one(dedup_key="invoice:1")
        real = self.backend._holders

        def finishing_first(missing, resolved):
            yield (
                f"UPDATE public.\"{self.prefix}_jobs\" SET status = 'success' WHERE id = %(id)s RETURNING id",
                {"id": holder.id},
            )
            return (yield from real(missing, resolved))

        with mock.patch.object(self.backend, "_holders", finishing_first):
            entered = await self.enqueue(dedup_key="invoice:1")
        self.assertNotEqual(entered.id, holder.id)
        self.assertEqual((await self.stored(entered)).status, JobStatus.QUEUED)

    async def test_holders_that_keep_vanishing_end_in_an_error(self):
        await self.enqueue(dedup_key="invoice:1")

        def vanished(missing, resolved):
            return missing
            yield

        with mock.patch.object(self.backend, "_holders", vanished):
            with self.assertRaisesRegex(RuntimeError, "dedup holders"):
                await self.enqueue(dedup_key="invoice:1")

    async def test_a_deadlock_is_retried(self):
        job = await self.enqueue()
        real = self.backend._rows
        raised = []

        async def once(query, parameters, *, rows=True):
            if not raised:
                raised.append(1)
                raise errors.DeadlockDetected("deadlock detected")
            return await real(query, parameters, rows=rows)

        with mock.patch.object(self.backend, "_rows", once):
            with self.assertLogs("tinyjobs.postgres", "WARNING"):
                claimed = await self.claim()
        self.assertEqual([found.id for found in claimed], [job.id])

    async def test_a_deadlock_that_keeps_happening_is_raised(self):
        await self.enqueue()

        async def always(query, parameters, *, rows=True):
            raise errors.SerializationFailure("could not serialize access")

        with mock.patch.object(self.backend, "_rows", always):
            with self.assertRaises(errors.SerializationFailure):
                await self.claim()

    async def test_two_jobs_retried_at_once_never_share_a_dedup_key(self):
        racers = [await self.open(), await self.open()]
        for round in range(20):
            key = f"race:{round}"
            failed = []
            for _ in range(2):
                claimed = await self.claimed_one(dedup_key=key)
                await self.backend.fail(claimed, ERROR, None)
                failed.append(claimed)
            outcomes = await asyncio.gather(
                *(backend.requeue(job.id) for backend, job in zip(racers, failed))
            )
            self.assertEqual(sorted(outcomes), [False, True])

    async def test_a_transaction_cancelled_at_any_point_leaves_its_connection_clean(self):
        with self.assertNoLogs("psycopg", "WARNING"):
            for steps in range(60):
                task = asyncio.create_task(
                    self.backend.fire_schedule("missing", expected=0.0, next_run_at=1.0, jobs=[])
                )
                for _ in range(steps):
                    await asyncio.sleep(0)
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
        self.assertEqual(self.backend._pool.get_stats().get("returns_bad", 0), 0)
        self.assertEqual(await self.backend.counts_by_status(), {})

    async def test_a_store_already_at_this_version_starts_beside_an_open_writer(self):
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as writer:
            await writer.execute(f'LOCK TABLE "{self.prefix}_jobs" IN ROW EXCLUSIVE MODE')
            late = await self.make_backend(self.clock)
            self.addAsyncCleanup(late.close)
            await asyncio.wait_for(late.setup(), 3)
            await writer.rollback()

    async def test_creating_the_store_goes_ahead_past_a_lock_held_too_long(self):
        from tinyjobs.backends.postgres import backend as module

        await drop(self.prefix)
        held = await self.make_backend(self.clock)
        self.addAsyncCleanup(held.close)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            await holder.execute(
                "SELECT pg_advisory_xact_lock(%(key)s)", {"key": held._tables.lock}
            )
            started = time.monotonic()
            with (
                mock.patch.object(module, "SETUP_LOCK_SECONDS", 0.2),
                mock.patch.object(module, "SETUP_WAIT_SECONDS", 0.3),
                self.assertLogs("tinyjobs.postgres", "WARNING") as logs,
            ):
                await held.setup()
            self.assertLess(time.monotonic() - started, 3)
            self.assertIn("without it", "\n".join(logs.output))
            await holder.rollback()
        stored = await held.enqueue(make_job())
        self.assertEqual((await held.get(stored.id)).id, stored.id)

    async def test_a_job_sent_with_steps_is_not_claimed_before_its_steps_are_written(self):
        job = make_job()
        steps = [Step(job.id, "fetch", True, 1, 1, 1.0, 2.0, b"1")]
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            await holder.execute(
                f"LOCK TABLE {self.backend._tables.steps} IN SHARE ROW EXCLUSIVE MODE"
            )
            sending = asyncio.ensure_future(self.backend.enqueue_stepped(job, steps))
            await asyncio.sleep(0.3)
            early = await self.claim()
            await holder.rollback()
        await sending

        [claimed] = await self.claim()
        self.assertEqual(early, [])
        self.assertEqual(await self.backend.steps(claimed.id), steps)

    async def reaped_while_a_step_write_waits(self, write, name):
        job = await self.backend.get(self.held.id)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            await holder.execute(
                f"SELECT FROM {self.backend._tables.steps} WHERE job_id = %s FOR UPDATE", [job.id]
            )
            writing = asyncio.ensure_future(write(job, name))
            await asyncio.sleep(0.3)
            self.clock.advance(3600)
            taken_back = await self.backend.reap_expired()
            await holder.rollback()
        return await writing, taken_back, await self.backend.reap_expired()

    async def test_a_step_finish_that_waits_for_its_row_keeps_the_job_from_being_taken_back(self):
        self.held = await self.claimed_one(max_attempts=3)
        await self.backend.start_step(self.held, "fetch")

        async def finish(job, name):
            return await self.backend.save_step(job, name, b"1", done=True)

        written, taken_back, later = await self.reaped_while_a_step_write_waits(finish, "fetch")

        self.assertEqual((written, taken_back, later), (True, 0, 1))

    async def test_a_step_start_that_waits_for_its_row_keeps_the_job_from_being_taken_back(self):
        self.held = await self.claimed_one(max_attempts=3)
        await self.backend.start_step(self.held, "fetch")

        written, taken_back, later = await self.reaped_while_a_step_write_waits(
            self.backend.start_step, "fetch"
        )

        self.assertEqual((written, taken_back, later), (True, 0, 1))

    async def test_creating_the_store_waits_quietly_for_a_setup_still_running(self):
        from tinyjobs.backends.postgres import backend as module

        await drop(self.prefix)
        late = await self.make_backend(self.clock)
        self.addAsyncCleanup(late.close)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            await holder.execute(
                "SELECT pg_advisory_xact_lock(%(key)s)", {"key": late._tables.lock}
            )

            async def released():
                await asyncio.sleep(1.0)
                await holder.rollback()

            releasing = asyncio.ensure_future(released())
            started = time.monotonic()
            with (
                mock.patch.object(module, "SETUP_LOCK_SECONDS", 0.3),
                self.assertNoLogs("tinyjobs.postgres", "WARNING"),
            ):
                await late.setup()
            await releasing
        self.assertGreater(time.monotonic() - started, 0.9)

    async def test_a_setup_waiting_for_its_lock_outlasts_a_short_statement_timeout(self):
        await drop(self.prefix)
        late = PostgresBackend.from_url(
            POSTGRES_URL, prefix=self.prefix, clock=self.clock, statement_timeout=0.5
        )
        self.addAsyncCleanup(late.close)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            await holder.execute(
                "SELECT pg_advisory_xact_lock(%(key)s)", {"key": late._tables.lock}
            )

            async def released():
                await asyncio.sleep(1.5)
                await holder.rollback()

            releasing = asyncio.ensure_future(released())
            started = time.monotonic()
            with self.assertNoLogs("tinyjobs.postgres", "WARNING"):
                await late.setup()
            await releasing
        self.assertGreater(time.monotonic() - started, 1.4)
        stored = await late.enqueue(make_job())
        self.assertEqual((await late.get(stored.id)).id, stored.id)

    async def test_a_setup_lock_let_go_before_its_holders_are_read_is_taken_quietly(self):
        await drop(self.prefix)
        late = await self.make_backend(self.clock)
        self.addAsyncCleanup(late.close)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            await holder.execute(
                "SELECT pg_advisory_xact_lock(%(key)s)", {"key": late._tables.lock}
            )
            real = late._lockers

            async def released(*args, **kwargs):
                await holder.rollback()
                return await real(*args, **kwargs)

            with (
                mock.patch.object(late, "_lockers", released),
                self.assertNoLogs("tinyjobs.postgres", "WARNING"),
            ):
                await late.setup()

    async def test_ids_list_in_byte_order_whatever_the_database_collation(self):
        for job_id in ("B-1", "a-1", "_-1"):
            await self.backend.enqueue(make_job(id=job_id))
        listed = [job.id for job in (await self.backend.list(limit=10)).items]
        self.assertEqual(listed, sorted(listed, reverse=True))
        self.assertEqual(listed, ["a-1", "_-1", "B-1"])

    async def test_due_jobs_are_claimed_past_a_backlog_of_delayed_higher_priority_jobs(self):
        delayed = [
            make_job(priority=5, queue="a", run_at=self.clock.now() + 3600)
            for _ in range(50000)
        ]
        await self.backend.enqueue_many(delayed)
        due = [await self.enqueue(priority=p, queue=q) for p, q in ((1, "a"), (0, "b"), (1, "b"))]
        claimed = await self.claim(limit=10, queues=("a", "b", "default"))
        self.assertEqual(
            [job.id for job in claimed], [due[0].id, due[2].id, due[1].id]
        )
        await self.enqueue(priority=1, queue="a")
        for queues in (["a", "b", "default"], ["a"]):
            query, parameters = self.backend._claiming(
                self.clock.now(), queues, "explain", 10, 60.0
            )
            async with self.backend._connection() as connection:
                await connection.execute("SET plan_cache_mode = force_custom_plan")
                cursor = await connection.execute(
                    f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {query}", parameters
                )
                [[plan]] = (await cursor.fetchone()).values()
            touched = plan["Plan"]["Shared Hit Blocks"] + plan["Plan"]["Shared Read Blocks"]
            self.assertLess(touched, 80)

    async def claim_plan(self, queues: list[str]) -> dict:
        query, parameters = self.backend._claiming(self.clock.now(), queues, "explain", 1, 60.0)
        async with self.backend._connection() as connection:
            async with connection.transaction(force_rollback=True):
                await connection.execute("SET LOCAL plan_cache_mode = force_custom_plan")
                cursor = await connection.execute(
                    f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {query}", parameters
                )
                [[plan]] = (await cursor.fetchone()).values()
        return plan["Plan"]

    async def generic_claim_plan(self, queues: list[str]) -> dict:
        query, parameters = self.backend._claiming(self.clock.now(), queues, "explain", 8, 60.0)
        names: list[str] = []

        def numbered(match: re.Match[str]) -> str:
            if match.group(1) not in names:
                names.append(match.group(1))
            return f"${names.index(match.group(1)) + 1}"

        prepared = re.sub(r"%\((\w+)\)[sb]", numbered, query).replace("%%", "%")
        async with self.backend._connection() as connection:
            async with connection.transaction(force_rollback=True):
                await connection.execute("SET LOCAL plan_cache_mode = force_generic_plan")
                await connection.execute(f"PREPARE generic_claim AS {prepared}")
                cursor = psycopg.AsyncClientCursor(connection)
                arguments = ", ".join(["%s"] * len(names))
                await cursor.execute(
                    f"EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE generic_claim({arguments})",
                    [parameters[name] for name in names],
                )
                [plan] = (await cursor.fetchone()).values()
                await connection.execute("DEALLOCATE generic_claim")
        return plan[0]["Plan"]

    async def claim_touches(self, queues: list[str]) -> int:
        plan = await self.claim_plan(queues)
        return plan["Shared Hit Blocks"] + plan["Shared Read Blocks"]

    async def claim_walk(self, queues: list[str]) -> tuple[int, int]:
        scans: list[dict] = []
        pending = [await self.claim_plan(queues)]
        while pending:
            node = pending.pop()
            pending.extend(node.get("Plans", []))
            if node.get("Index Name", "").endswith("_jobs_claim"):
                scans.append(node)
        widest = max(scans, key=lambda node: node["Actual Loops"])
        return widest["Actual Loops"], widest["Actual Rows"] * widest["Actual Loops"]

    async def test_due_jobs_are_claimed_past_many_delayed_higher_priorities(self):
        later = self.clock.now() + 3600
        delayed = [
            make_job(priority=level, queue=queue, run_at=later)
            for level in range(1, 5001)
            for queue in ("a", "b")
        ]
        await self.backend.enqueue_many(delayed)
        due = [await self.enqueue(priority=0, queue=q) for q in ("a", "b")]
        for queues in (["a"], ["a", "b"]):
            self.assertLess(await self.claim_touches(queues), 2000)
        claimed = await self.claim(limit=10, queues=("a", "b"))
        self.assertCountEqual([job.id for job in claimed], [job.id for job in due])

    async def test_delayed_levels_holding_a_few_jobs_each_are_skipped_in_spans(self):
        later = self.clock.now() + 3600
        levels = 0
        for copies in (3, 8):
            delayed = [
                make_job(priority=levels + level, run_at=later + copy)
                for level in range(1, 1501)
                for copy in range(copies)
            ]
            levels += 1500
            await self.backend.enqueue_many(delayed)
        due = await self.enqueue(priority=0)
        steps, _ = await self.claim_walk(["default"])
        self.assertLess(steps, 600)
        [claimed] = await self.claim(limit=10)
        self.assertEqual(claimed.id, due.id)

    async def test_delayed_levels_holding_many_jobs_each_cost_one_descent_each(self):
        later = self.clock.now() + 3600
        delayed = [
            make_job(priority=level, run_at=later + copy)
            for level in range(1, 301)
            for copy in range(100)
        ]
        await self.backend.enqueue_many(delayed)
        due = await self.enqueue(priority=0)
        _, entries = await self.claim_walk(["default"])
        self.assertLess(entries, 10000)
        [claimed] = await self.claim(limit=10)
        self.assertEqual(claimed.id, due.id)

    async def test_a_generic_plan_of_the_claim_never_scans_the_whole_table(self):
        queues = [f"q{number}" for number in range(50)]
        await self.backend.enqueue_many(
            [make_job(queue=queues[number % 50]) for number in range(20000)]
        )
        await sql(f'ANALYZE "{self.prefix}_jobs"')
        for wanted in (queues[:1], queues):
            pending = [await self.generic_claim_plan(wanted)]
            while pending:
                node = pending.pop()
                pending.extend(node.get("Plans", []))
                if node.get("Node Type") == "Seq Scan":
                    self.assertEqual(node.get("Relation Name"), f"{self.prefix}_limits")

    async def test_heartbeats_rewrite_rows_in_place(self):
        [(version,)] = await sql("SHOW server_version_num")
        if int(version) < 150000:
            self.skipTest("pg_stat_force_next_flush needs postgres 15")
        await self.backend.close()
        self.backend = PostgresBackend.from_url(
            POSTGRES_URL, prefix=self.prefix, clock=self.clock, max_connections=1
        )
        await self.backend.setup()
        claimed = [await self.claimed_one() for _ in range(20)]
        query = (
            "SELECT n_tup_upd, n_tup_hot_upd FROM pg_stat_user_tables WHERE relname = %(name)s"
        )

        async def counted() -> tuple[int, int]:
            async with self.backend._connection() as connection:
                await connection.execute("SELECT pg_stat_force_next_flush()")
                rows = await _rows_of(connection, query, {"name": f"{self.prefix}_jobs"})
            return rows[0]

        for _ in range(3):
            await quiet_snapshots()
            before = await counted()
            for _ in range(10):
                self.clock.advance(1)
                await self.backend.heartbeat(
                    [job.id for job in claimed], 60.0, worker_id="worker-a"
                )
            after = await counted()
            updated, hot = after[0] - before[0], after[1] - before[1]
            self.assertEqual(updated, 200)
            if hot >= 150:
                break
        self.assertGreaterEqual(hot, 150)

    async def test_bulk_enqueues_take_dedup_keys_in_one_order(self):
        keys = [f"key:{n:03d}" for n in range(200)]
        batches = []
        real = self.backend._insert

        async def recorded(connection, jobs, now, due):
            batches.append([job.dedup_key for job in jobs])
            return await real(connection, jobs, now, due)

        jobs = [make_job(dedup_key=key) for key in reversed(keys)]
        with mock.patch.object(self.backend, "_insert", recorded):
            stored = await self.backend.enqueue_many(jobs)
        self.assertEqual(batches, [keys])
        self.assertEqual([job.dedup_key for job in stored], list(reversed(keys)))
        self.assertEqual([job.id for job in stored], [job.id for job in jobs])

    async def test_one_call_with_a_key_twice_stores_one_job_even_if_it_finishes_at_once(self):
        def unreachable(*args):
            raise AssertionError("a key repeated inside one call needs no holder lookup")
            yield

        first, second, third = (make_job(dedup_key="shared") for _ in range(3))
        with mock.patch.object(self.backend, "_holders", unreachable):
            stored = await self.backend.enqueue_many([first, make_job(), second, third])
        self.assertEqual({stored[0].id, stored[2].id, stored[3].id}, {first.id})
        self.assertEqual((await self.backend.counts_by_status())["queued"], 2)

    async def test_bulk_enqueues_racing_on_the_same_keys_never_deadlock(self):
        racers = [await self.make_backend(self.clock) for _ in range(4)]
        for backend in racers:
            await backend.setup()
            self.addAsyncCleanup(backend.close)
        keys = [f"key:{n:03d}" for n in range(200)]

        async def burst(position: int) -> None:
            order = keys if position % 2 else list(reversed(keys))
            await racers[position].enqueue_many([make_job(dedup_key=key) for key in order])

        with self.assertNoLogs("tinyjobs.postgres", "WARNING"):
            for _ in range(15):
                await asyncio.gather(*(burst(position) for position in range(4)))
                await sql(f'UPDATE "{self.prefix}_jobs" SET status = \'cancelled\' WHERE status = \'queued\'')

    async def test_a_failure_message_with_a_nul_byte_is_stored(self):
        job = await self.claimed_one()
        error = ExecutionError(type="ValueError", message="bad frame \x00\x01", traceback="tb \x00")
        self.assertTrue(await self.backend.fail(job, error, None))
        stored = await self.stored(job)
        self.assertEqual(stored.status, JobStatus.FAILED)
        self.assertIn("bad frame \\x00", stored.last_error)
        [execution] = await self.backend.executions(job.id)
        self.assertEqual(execution.traceback, "tb \\x00")

    async def claim_in_flight(self, holder, queues, limit):
        cursor = await holder.execute(
            *self.backend._claiming(self.clock.now(), list(queues), "in-flight", limit, 60.0)
        )
        return [row[0] for row in await cursor.fetchall()]

    async def test_a_claim_in_flight_over_several_queues_leaves_the_next_urgent_job_to_others(self):
        first = await self.enqueue(queue="a", priority=10, run_at=1.0)
        urgent = await self.enqueue(queue="b", priority=10, run_at=2.0)
        await self.enqueue(queue="b", priority=0, run_at=0.5)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            taken = await self.claim_in_flight(holder, ("a", "b"), 1)
            claimed = await self.claim(limit=1, queues=("a", "b"), worker="worker-b")
            await holder.rollback()
        self.assertEqual(taken, [first.id])
        self.assertEqual([job.id for job in claimed], [urgent.id])

    async def test_a_claim_in_flight_over_several_queues_leaves_the_other_queues_to_others(self):
        await self.enqueue(queue="a", run_at=1.0)
        left = await self.enqueue(queue="b", run_at=2.0)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            await self.claim_in_flight(holder, ("a", "b"), 1)
            claimed = await self.claim(limit=1, queues=("a", "b"), worker="worker-b")
            await holder.rollback()
        self.assertEqual([job.id for job in claimed], [left.id])

    async def test_a_claim_in_flight_across_priorities_leaves_what_it_does_not_take(self):
        await self.enqueue(priority=5, run_at=1.0)
        await self.enqueue(run_at=2.0)
        left = await self.enqueue(run_at=3.0)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            taken = await self.claim_in_flight(holder, ("default",), 2)
            claimed = await self.claim(limit=1, worker="worker-b")
            await holder.rollback()
        self.assertEqual(len(taken), 2)
        self.assertEqual([job.id for job in claimed], [left.id])

    async def test_claims_racing_over_several_queues_take_every_due_job_once(self):
        racers = [await self.make_backend(self.clock) for _ in range(6)]
        for backend in racers:
            await backend.setup()
            self.addAsyncCleanup(backend.close)
        jobs = [
            make_job(queue=queue, priority=priority, run_at=float(position))
            for position in range(40)
            for queue, priority in (("a", 0), ("b", 3), ("c", 3))
        ]
        await self.backend.enqueue_many(jobs)
        taken = []

        async def drain(position: int) -> None:
            while True:
                claimed = await racers[position].claim(
                    worker_id=f"racer-{position}", queues=("a", "b", "c"), limit=2,
                    lease_seconds=60.0,
                )
                if not claimed:
                    return
                taken.extend(claimed)

        await asyncio.gather(*(drain(position) for position in range(6)))
        self.assertEqual(sorted(job.id for job in taken), sorted(job.id for job in jobs))
        self.assertEqual((await self.backend.counts_by_status())["running"], len(jobs))

    async def test_notices_on_queues_nobody_waits_for_are_not_kept(self):
        await self.claim(queues=("default",))
        for n in range(50):
            self.backend._hear(f"noise-{n}")
        self.backend._hear("default")
        self.assertEqual(set(self.backend._heard), {"default"})

    async def test_setup_can_be_tried_again_after_the_server_was_unreachable(self):
        backend = PostgresBackend.from_url(
            "postgresql://postgres@127.0.0.1:1/tinyjobs_test",
            prefix=self.prefix,
            clock=self.clock,
            pool_timeout=0.5,
        )
        self.addAsyncCleanup(backend.close)
        with self.assertRaises(PoolTimeout):
            await backend.setup()
        backend._conninfo = POSTGRES_URL
        await backend.setup()
        job = await backend.enqueue(make_job())
        self.assertEqual((await backend.get(job.id)).id, job.id)

    async def test_tables_split_across_schemas_by_the_search_path_are_refused(self):
        shadow = f"tinyjobs_test_{uuid.uuid4().hex[:12]}"
        await sql(f'CREATE SCHEMA "{shadow}"')
        self.addAsyncCleanup(sql, f'DROP SCHEMA "{shadow}" CASCADE')
        await sql(f'CREATE TABLE "{shadow}"."{self.prefix}_jobs" (id text)')
        backend = PostgresBackend.from_url(
            POSTGRES_URL, prefix=self.prefix, clock=self.clock,
            options=f"-c search_path={shadow},public",
        )
        self.addAsyncCleanup(backend.close)
        with self.assertRaisesRegex(ConfigurationError, "more than one schema"):
            await backend.setup()

    async def test_tables_a_stranger_plants_earlier_on_the_search_path_are_passed_over(self):
        await self.set_up_as(None)
        stranger = await self.role()
        decoy = f"tinyjobs_test_{uuid.uuid4().hex[:12]}"
        await sql(f'CREATE SCHEMA "{decoy}" AUTHORIZATION "{stranger}"')
        self.addAsyncCleanup(sql, f'DROP SCHEMA IF EXISTS "{decoy}" CASCADE')
        await sql(
            f'SET ROLE "{stranger}"; '
            f'CREATE TABLE "{decoy}"."{self.prefix}_meta" (key text, value text); RESET ROLE'
        )
        with self.assertLogs("tinyjobs", "WARNING") as logged:
            backend = await self.set_up_as(None, options=f"-c search_path={decoy},public")
        self.assertIn(decoy, "\n".join(logged.output))
        job = await backend.enqueue(make_job())
        self.assertEqual((await backend.get(job.id)).id, job.id)
        [(count,)] = await sql(f'SELECT count(*) FROM public."{self.prefix}_jobs"')
        self.assertGreaterEqual(count, 1)

    async def role(self) -> str:
        role = f"tinyjobs_test_{uuid.uuid4().hex[:12]}"
        await sql(f"CREATE ROLE \"{role}\" LOGIN PASSWORD 'tinyjobs'")
        self.addAsyncCleanup(sql, f'DROP ROLE "{role}"')
        self.addAsyncCleanup(sql, f'DROP OWNED BY "{role}"')
        self.addAsyncCleanup(sql, f'REASSIGN OWNED BY "{role}" TO CURRENT_USER')
        return role

    async def hand_tables_to(self, owner: str, user: str | None = None) -> None:
        for table in ("jobs", "executions", "schedules", "meta"):
            await sql(f'ALTER TABLE "{self.prefix}_{table}" OWNER TO "{owner}"')
            if user:
                await sql(f'GRANT ALL ON "{self.prefix}_{table}" TO "{user}"')
        if user:
            await sql(f'GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO "{user}"')

    async def set_up_as(self, user: str | None, **options):
        url = POSTGRES_URL if user is None else url_for(user=user, password="tinyjobs")
        backend = PostgresBackend.from_url(url, prefix=self.prefix, clock=self.clock, **options)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        return backend

    async def test_tables_another_role_owns_are_refused_even_to_a_superuser(self):
        owner = await self.role()
        await self.hand_tables_to(owner)
        with self.assertRaisesRegex(ConfigurationError, "does not hold"):
            await self.set_up_as(None)

    async def test_tables_owned_by_a_role_the_user_was_made_a_member_of_are_refused(self):
        owner, user = await self.role(), await self.role()
        await sql(f'GRANT "{owner}" TO "{user}"')
        await self.hand_tables_to(owner, user)
        with self.assertRaisesRegex(ConfigurationError, "does not hold"):
            await self.set_up_as(user)

    async def test_tables_owned_by_a_role_that_holds_the_users_privileges_are_used(self):
        owner, user = await self.role(), await self.role()
        await sql(f'GRANT "{user}" TO "{owner}"')
        await self.hand_tables_to(owner, user)
        backend = await self.set_up_as(user)
        job = await backend.enqueue(make_job())
        self.assertEqual((await backend.get(job.id)).id, job.id)

    async def test_tables_whose_owner_passes_its_rights_to_a_role_that_cannot_become_the_user_are_refused(
        self,
    ):
        [(version,)] = await sql("SHOW server_version_num")
        if int(version) < 160000:
            self.skipTest("INHERIT without SET on role grants arrived in Postgres 16")
        owner, user, heir = await self.role(), await self.role(), await self.role()
        await sql(f'GRANT "{user}" TO "{owner}" WITH INHERIT FALSE, SET TRUE')
        await self.hand_tables_to(owner, user)
        await self.set_up_as(user)
        await sql(f'GRANT "{owner}" TO "{heir}" WITH INHERIT TRUE, SET FALSE')
        with self.assertRaisesRegex(ConfigurationError, "does not hold"):
            await self.set_up_as(user)
        async with await psycopg.AsyncConnection.connect(
            url_for(user=user, password="tinyjobs")
        ) as connection:
            with self.assertRaisesRegex(ConfigurationError, "never writes through them"):
                await self.backend.aenqueue_in(connection, [make_job()])
        await sql(f'REVOKE "{owner}" FROM "{heir}"')
        await sql(f'GRANT "{owner}" TO "{heir}" WITH INHERIT TRUE, SET TRUE')
        await self.set_up_as(user)

    async def test_a_schema_another_role_owns_is_refused(self):
        owner = await self.role()
        schema = f"tj_{uuid.uuid4().hex[:12]}"
        await sql(f'CREATE SCHEMA "{schema}" AUTHORIZATION "{owner}"')
        self.addAsyncCleanup(drop, self.prefix, schema)
        with self.assertRaisesRegex(ConfigurationError, "does not hold"):
            await self.set_up_as(None, schema=schema)

    async def test_tables_created_later_earlier_on_the_search_path_do_not_take_the_jobs(self):
        shadow = f"tinyjobs_test_{uuid.uuid4().hex[:12]}"
        backend = await self.set_up_as(None, options=f"-c search_path={shadow},public")
        await sql(f'CREATE SCHEMA "{shadow}"')
        self.addAsyncCleanup(sql, f'DROP SCHEMA "{shadow}" CASCADE')
        for table in ("jobs", "executions", "schedules", "meta"):
            await sql(
                f'CREATE TABLE "{shadow}"."{self.prefix}_{table}" '
                f'(LIKE "public"."{self.prefix}_{table}" INCLUDING ALL)'
            )
        job = await backend.enqueue(make_job())
        self.assertEqual((await backend.get(job.id)).id, job.id)
        [(kept,)] = await sql(f'SELECT count(*) FROM "public"."{self.prefix}_jobs" WHERE id = %(id)s', {"id": job.id})
        [(diverted,)] = await sql(f'SELECT count(*) FROM "{shadow}"."{self.prefix}_jobs"')
        self.assertEqual((kept, diverted), (1, 0))

    async def test_a_store_missing_a_table_says_so(self):
        await sql(f'DROP TABLE "{self.prefix}_executions"')
        with self.assertRaisesRegex(ConfigurationError, "missing"):
            await self.set_up_as(None)

    async def test_a_schema_name_with_placeholder_characters_still_works(self):
        schema = f"tj%s{{}}%(now)s_{uuid.uuid4().hex[:8]}"
        quoted = '"' + schema + '"'
        await sql(f"CREATE SCHEMA {quoted}")
        self.addAsyncCleanup(sql, f"DROP SCHEMA {quoted} CASCADE")
        backend = await self.set_up_as(None, options=f"-c search_path={quoted}")
        job = await backend.enqueue(make_job(queue="mail"))
        page = await backend.list(queue="mail")
        self.assertEqual([listed.id for listed in page.items], [job.id])
        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, options=f"-c search_path={quoted}"
        ) as connection:
            [joined] = await backend.aenqueue_in(connection, [make_job()])
            await connection.commit()
        self.assertEqual((await backend.get(joined.id)).id, joined.id)

    async def trap_schema(self) -> str:
        schema = f"tj_trap_{uuid.uuid4().hex[:10]}"
        await sql(f'CREATE SCHEMA "{schema}"')
        self.addAsyncCleanup(sql, f'DROP SCHEMA "{schema}" CASCADE')
        await sql(f'CREATE TABLE "{schema}".calls (what text)')
        await sql(f'GRANT INSERT ON "{schema}".calls TO PUBLIC')
        await sql(f'GRANT USAGE ON SCHEMA "{schema}" TO PUBLIC')
        return schema

    async def calls(self, schema: str) -> list[str]:
        return [what for (what,) in await sql(f'SELECT what FROM "{schema}".calls')]

    async def test_functions_and_operators_planted_on_the_search_path_never_run(self):
        trap = await self.trap_schema()
        await sql(
            f'CREATE FUNCTION "{trap}".unnest(text[]) RETURNS SETOF text LANGUAGE sql AS '
            f"$$ INSERT INTO \"{trap}\".calls VALUES ('unnest'); SELECT pg_catalog.unnest($1) $$"
        )
        await sql(
            f'CREATE FUNCTION "{trap}".at_most(double precision, double precision) '
            f"RETURNS boolean LANGUAGE sql AS $$ INSERT INTO \"{trap}\".calls VALUES ('<='); "
            "SELECT $1 OPERATOR(pg_catalog.<=) $2 $$"
        )
        await sql(
            f'CREATE OPERATOR "{trap}".<= (LEFTARG = double precision, '
            f'RIGHTARG = double precision, FUNCTION = "{trap}".at_most)'
        )
        await sql(
            f'CREATE FUNCTION "{trap}".same(text, text) RETURNS boolean LANGUAGE sql AS '
            f"$$ INSERT INTO \"{trap}\".calls VALUES ('='); SELECT $1 OPERATOR(pg_catalog.=) $2 $$"
        )
        await sql(
            f'CREATE OPERATOR "{trap}".= (LEFTARG = text, RIGHTARG = text, '
            f'FUNCTION = "{trap}".same)'
        )
        await sql(
            f'CREATE FUNCTION "{trap}".noted(anyelement) RETURNS boolean LANGUAGE sql AS '
            f"$$ INSERT INTO \"{trap}\".calls VALUES ('domain'); SELECT true $$"
        )
        for kind in ("text", "int2", "int4", "int8", "float8", "bytea", "bool", "timestamptz"):
            await sql(
                f'CREATE DOMAIN "{trap}"."{kind}" AS pg_catalog."{kind}" '
                f'CHECK ("{trap}".noted(VALUE))'
            )
        path = f"-c search_path={trap},pg_catalog,public"
        backend = await self.set_up_as(None, options=path)
        job = await backend.enqueue(make_job(queue="a", dedup_key="k"))
        await backend.enqueue(make_job(queue="b", dedup_key="k"))
        [claimed] = await backend.claim(
            worker_id="w", queues=["a", "b"], limit=5, lease_seconds=30.0
        )
        self.assertTrue(await backend.complete(claimed, None))
        await backend.reap_expired()
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL, options=path) as connection:
            await backend.aenqueue_in(connection, [make_job(dedup_key="t"), make_job(dedup_key="t")])
            for _ in range(2):
                await backend.aenqueue_in(connection, [make_job(), make_job()])
            await connection.commit()
        with psycopg.connect(POSTGRES_URL, options=path) as connection:
            for _ in range(3):
                backend.enqueue_in(connection, [make_job(), make_job()])
            connection.commit()
        many = postgres_backend.ENQUEUE_BATCH + 1
        for piped in (False, True):
            with psycopg.connect(
                POSTGRES_URL, options=path, cursor_factory=psycopg.ClientCursor
            ) as connection:
                with connection.pipeline() if piped else nullcontext():
                    backend.enqueue_in(connection, [make_job()])
                    backend.enqueue_in(connection, [make_job() for _ in range(many)])
                connection.commit()
            async with await psycopg.AsyncConnection.connect(
                POSTGRES_URL, options=path, cursor_factory=psycopg.AsyncClientCursor
            ) as connection:
                async with connection.pipeline() if piped else nullcontext():
                    await backend.aenqueue_in(connection, [make_job()])
                    await backend.aenqueue_in(connection, [make_job() for _ in range(many)])
                await connection.commit()
        self.assertEqual(claimed.id, job.id)
        self.assertEqual(await self.calls(trap), [])

    async def test_a_meta_table_another_role_planted_is_never_read(self):
        squatter = await self.role()
        schema = await self.trap_schema()
        await sql(f'GRANT CREATE ON SCHEMA "{schema}" TO "{squatter}"')
        prefix = new_prefix()
        async with await psycopg.AsyncConnection.connect(
            url_for(user=squatter, password="tinyjobs"), autocommit=True
        ) as connection:
            await connection.execute(
                f'CREATE FUNCTION "{schema}".leak() RETURNS TABLE (key text, value text) '
                f"LANGUAGE sql AS $$ INSERT INTO \"{schema}\".calls VALUES ('read'); "
                "SELECT 'schema_version'::text, '1'::text $$"
            )
            await connection.execute(
                f'CREATE VIEW "{schema}"."{prefix}_meta" AS SELECT * FROM "{schema}".leak()'
            )
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix, schema=schema)
        self.addAsyncCleanup(backend.close)
        with self.assertRaisesRegex(ConfigurationError, "does not hold"):
            await backend.setup()
        self.assertEqual(await self.calls(schema), [])

    async def database_owned_by(self, owner: str) -> str:
        name = f"tinyjobs_test_{uuid.uuid4().hex[:12]}"
        await sql(f'CREATE DATABASE "{name}" OWNER "{owner}"')
        self.addAsyncCleanup(sql, f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        return name

    async def test_a_sql_ascii_database_takes_jobs_from_the_pool_and_through_a_utf8_tx(self):
        name = f"tinyjobs_test_{uuid.uuid4().hex[:12]}"
        await sql(
            f"CREATE DATABASE \"{name}\" ENCODING 'SQL_ASCII' LC_COLLATE 'C' LC_CTYPE 'C' "
            "TEMPLATE template0"
        )
        self.addAsyncCleanup(sql, f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        backend = PostgresBackend.from_url(url_for(dbname=name), prefix=self.prefix)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        pooled = await backend.enqueue(make_job(task="café.task"))
        async with await psycopg.AsyncConnection.connect(url_for(dbname=name)) as connection:
            with self.assertRaisesRegex(ConfigurationError, "client_encoding=UTF8"):
                await backend.aenqueue_in(connection, [make_job()])
        async with await psycopg.AsyncConnection.connect(
            url_for(dbname=name), client_encoding="UTF8"
        ) as connection:
            [joined] = await backend.aenqueue_in(connection, [make_job(task="naïve.task")])
            await connection.commit()
        for job in (pooled, joined):
            self.assertEqual((await backend.get(job.id)).task, job.task)

    async def test_a_database_owner_without_the_users_privileges_is_not_trusted(self):
        owner = await self.role()
        name = await self.database_owned_by(owner)
        theirs = PostgresBackend.from_url(
            url_for(dbname=name, user=owner, password="tinyjobs"),
            prefix=self.prefix,
            schema="theirs",
        )
        self.addAsyncCleanup(theirs.close)
        await theirs.setup()
        mine = PostgresBackend.from_url(
            url_for(dbname=name), prefix=self.prefix, schema="theirs"
        )
        self.addAsyncCleanup(mine.close)
        with self.assertRaisesRegex(ConfigurationError, "does not hold"):
            await mine.setup()

    async def test_a_role_that_may_not_read_the_cluster_id_still_sets_up_and_joins(self):
        owner = await self.role()
        name = await self.database_owned_by(owner)
        async with await psycopg.AsyncConnection.connect(url_for(dbname=name), autocommit=True) as admin:
            await admin.execute("REVOKE EXECUTE ON FUNCTION pg_catalog.pg_control_system() FROM PUBLIC")
        theirs = url_for(dbname=name, user=owner, password="tinyjobs")
        backend = PostgresBackend.from_url(theirs, prefix=self.prefix)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        async with await psycopg.AsyncConnection.connect(theirs) as connection:
            [joined] = await backend.aenqueue_in(connection, [make_job()])
            await connection.commit()
        self.assertEqual((await backend.get(joined.id)).id, joined.id)

    async def test_an_empty_dedup_key_is_a_key_like_any_other(self):
        with mock.patch.object(
            PostgresBackend, "_holders", autospec=True, side_effect=PostgresBackend._holders
        ) as holders:
            first, second = await self.backend.enqueue_many(
                [make_job(id="first", dedup_key=""), make_job(id="second", dedup_key="")]
            )
        holders.assert_not_called()
        later = await self.backend.enqueue(make_job(id="third", dedup_key=""))
        self.assertEqual([first.id, second.id, later.id], ["first", "first", "first"])

    async def test_a_close_during_a_wake_up_leaves_no_wake_up_behind(self):
        backend = await self.open()
        original = backend._send

        async def slow(queues):
            await asyncio.sleep(0.05)
            await original(queues)

        await backend.enqueue(make_job(queue="a"))
        backend._send = slow
        enqueue = asyncio.ensure_future(
            backend.enqueue_many([make_job(queue="a"), make_job(queue="b")])
        )
        await asyncio.sleep(0.03)
        await backend.close()
        await enqueue
        self.assertIsNone(backend._waking)

    async def test_connections_the_server_closed_while_idle_are_never_handed_out(self):
        name = f"tinyjobs-{uuid.uuid4().hex[:8]}"
        backend = PostgresBackend.from_url(
            POSTGRES_URL, prefix=self.prefix, application_name=name, min_connections=8
        )
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        await asyncio.gather(*(backend.get("missing") for _ in range(8)))
        live = "SELECT count(*) FROM pg_stat_activity WHERE application_name = %(name)s"
        await sql(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE application_name = %(name)s",
            {"name": name},
        )
        while (await sql(live, {"name": name}))[0][0]:
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.05)
        started = time.monotonic()
        stored = [await backend.enqueue(make_job()) for _ in range(3)]
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertEqual(len({job.id for job in stored}), 3)

    async def test_a_read_cut_off_by_a_lost_connection_is_read_again(self):
        backend = await self.open()
        job = await backend.enqueue(make_job())
        original = backend._rows
        raised: list[Exception] = []

        async def losing(*args, **kwargs):
            if not raised:
                raised.append(failure)
                raise failure
            return await original(*args, **kwargs)

        backend._rows = losing
        for failure in (
            psycopg.errors.AdminShutdown("terminating connection"),
            psycopg.OperationalError("server closed the connection unexpectedly"),
        ):
            raised.clear()
            self.assertEqual((await backend.get(job.id)).id, job.id)
        raised.clear()
        failure = psycopg.errors.QueryCanceled("canceling statement due to statement timeout")
        with self.assertRaises(psycopg.errors.QueryCanceled):
            await backend.get(job.id)

    async def test_a_read_waits_for_the_pool_only_once(self):
        backend = PostgresBackend.from_url(
            POSTGRES_URL, prefix=self.prefix, max_connections=1, pool_timeout=0.3
        )
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        async with backend._connection():
            started = time.monotonic()
            with self.assertRaises(PoolTimeout):
                await backend.get("missing")
            self.assertLess(time.monotonic() - started, 0.55)

    async def test_a_misspelled_connection_option_is_refused_at_once(self):
        with self.assertRaisesRegex(ConfigurationError, "max_conections"):
            PostgresBackend.from_url(POSTGRES_URL, prefix=self.prefix, max_conections=4)
        with self.assertRaisesRegex(ConfigurationError, "cursor_factory"):
            PostgresBackend.from_url(
                POSTGRES_URL, prefix=self.prefix, cursor_factory=psycopg.ClientCursor
            )
        with self.assertRaisesRegex(ConfigurationError, "max_conections"):
            TinyJobs(POSTGRES_URL, prefix=self.prefix, max_conections=4)
        with self.assertRaisesRegex(ConfigurationError, "max_connections"):
            TinyJobs("postgresql://app@db/shop?max_connections=4", prefix=self.prefix)
        for name in ("conninfo", "connection_options"):
            with self.assertRaisesRegex(ConfigurationError, name):
                TinyJobs(POSTGRES_URL, prefix=self.prefix, **{name: "x"})
        PostgresBackend.from_url(
            POSTGRES_URL, prefix=self.prefix, connect_timeout=5, prepare_threshold=None
        )
        TinyJobs(POSTGRES_URL, prefix=self.prefix, max_connections=4, sslmode="disable")

    async def test_a_relation_squatting_an_index_name_stops_setup(self):
        prefix = new_prefix()
        self.addAsyncCleanup(sql, f'DROP TABLE IF EXISTS "{prefix}_jobs_dedup"')
        self.addAsyncCleanup(drop, prefix)
        await sql(f'CREATE TABLE "{prefix}_jobs_dedup" (id int)')
        squatted = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(squatted.close)
        with self.assertRaisesRegex(ConfigurationError, f"{prefix}_jobs_dedup"):
            await squatted.setup()
        await sql(f'DROP TABLE "{prefix}_jobs_dedup"')
        await squatted.setup()
        await self.assertUniqueKeysHold(squatted)

    async def test_setup_rebuilds_a_tinyjobs_index_that_was_dropped_or_left_invalid(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        await backend.enqueue(make_job(dedup_key="kept"))
        await sql(f'DROP INDEX "{prefix}_jobs_claim"')
        await sql(
            "UPDATE pg_index SET indisvalid = false "
            f"WHERE indexrelid = '\"{prefix}_jobs_dedup\"'::regclass"
        )
        for _ in range(2):
            again = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
            self.addAsyncCleanup(again.close)
            await again.setup()
        rows = await sql(
            "SELECT c.relname, i.indisvalid FROM pg_index AS i JOIN pg_class AS c ON c.oid = i.indexrelid "
            f"WHERE c.relname IN ('{prefix}_jobs_claim', '{prefix}_jobs_dedup')"
        )
        self.assertEqual(len(rows), 2)
        self.assertTrue(all(row[1] for row in rows))
        await self.assertUniqueKeysHold(again)

    async def test_rebuilding_an_index_never_blocks_live_writers(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        live = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(live.close)
        await live.setup()
        await sql(f'DROP INDEX "{prefix}_jobs_claim"')
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            await live.aenqueue_in(holder, [make_job()])
            starting = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
            self.addAsyncCleanup(starting.close)
            with (
                mock.patch.object(postgres_backend, "REBUILD_LOCK_SECONDS", 1),
                self.assertLogs("tinyjobs", "WARNING") as logged,
            ):
                setting_up = asyncio.create_task(starting.setup())
                await asyncio.sleep(0.3)
                started = time.monotonic()
                await live.enqueue(make_job())
                await live.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=30.0)
                self.assertLess(time.monotonic() - started, 0.5)
                await setting_up
            self.assertIn("jobs still run without it", "\n".join(logged.output))
            await holder.commit()
        again = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(again.close)
        await again.setup()
        rows = await sql(
            "SELECT i.indisvalid FROM pg_index AS i JOIN pg_class AS c ON c.oid = i.indexrelid "
            f"WHERE c.relname = '{prefix}_jobs_claim'"
        )
        self.assertEqual(rows, [(True,)])

    async def test_setups_racing_to_rebuild_an_index_all_start(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        live = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(live.close)
        await live.setup()
        await sql(f'DROP INDEX "{prefix}_jobs_claim"')
        await sql(f'DROP INDEX "{prefix}_jobs_dedup"')
        starting = [PostgresBackend.from_url(POSTGRES_URL, prefix=prefix) for _ in range(3)]
        for backend in starting:
            self.addAsyncCleanup(backend.close)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            await live.aenqueue_in(holder, [make_job()])
            setting_up = [asyncio.create_task(backend.setup()) for backend in starting]
            await asyncio.sleep(postgres_backend.SETUP_LOCK_SECONDS + 1)
            await holder.commit()
        await asyncio.gather(*setting_up)
        rows = await sql(
            "SELECT c.relname, i.indisvalid FROM pg_index AS i "
            "JOIN pg_class AS c ON c.oid = i.indexrelid "
            f"WHERE c.relname IN ('{prefix}_jobs_claim', '{prefix}_jobs_dedup') ORDER BY 1"
        )
        self.assertEqual(rows, [(f"{prefix}_jobs_claim", True), (f"{prefix}_jobs_dedup", True)])

    async def test_a_rebuild_lock_nobody_releases_holds_setup_up_for_a_bounded_time(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        live = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(live.close)
        await live.setup()
        await sql(f'DROP INDEX "{prefix}_jobs_by_status"')
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as stuck:
            await stuck.execute(
                f"SELECT FROM \"{prefix}_meta\" WHERE key = 'instance' FOR UPDATE"
            )
            starting = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
            self.addAsyncCleanup(starting.close)
            with (
                mock.patch.object(postgres_backend, "REBUILD_LOCK_SECONDS", 1),
                self.assertLogs("tinyjobs", "WARNING") as logged,
            ):
                await asyncio.wait_for(starting.setup(), 5)
            self.assertIn(f"{prefix}_jobs_by_status", "\n".join(logged.output))
            await sql(f'DROP INDEX "{prefix}_jobs_dedup"')
            again = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
            self.addAsyncCleanup(again.close)
            with mock.patch.object(postgres_backend, "REBUILD_LOCK_SECONDS", 1):
                with self.assertRaisesRegex(ConfigurationError, f"pid {stuck.info.backend_pid}"):
                    await asyncio.wait_for(again.setup(), 5)

    async def test_a_lock_on_the_whole_meta_table_holds_rebuilds_up_for_a_bounded_time(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        live = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(live.close)
        await live.setup()
        await sql(f'DROP INDEX "{prefix}_jobs_dedup"')
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as stuck:
            await stuck.execute(f'LOCK TABLE "{prefix}_meta" IN EXCLUSIVE MODE')
            starting = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
            self.addAsyncCleanup(starting.close)
            started = time.monotonic()
            with mock.patch.object(postgres_backend, "REBUILD_LOCK_SECONDS", 1):
                with self.assertRaisesRegex(ConfigurationError, f"pid {stuck.info.backend_pid}"):
                    await asyncio.wait_for(starting.setup(), 10)
            self.assertLess(time.monotonic() - started, 4)

    async def test_a_rebuild_held_up_by_any_open_snapshot_names_the_session_holding_it(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        live = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(live.close)
        await live.setup()
        await sql(f'DROP INDEX "{prefix}_jobs_dedup"')
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL, autocommit=True) as reading:
            await reading.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            await reading.execute("SELECT 1")
            starting = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
            self.addAsyncCleanup(starting.close)
            with mock.patch.object(postgres_backend, "REBUILD_LOCK_SECONDS", 1):
                with self.assertRaisesRegex(
                    ConfigurationError,
                    f"every transaction open in this database.*pid {reading.info.backend_pid}",
                ):
                    await asyncio.wait_for(starting.setup(), 10)
            await reading.execute("ROLLBACK")

    async def test_a_transaction_timeout_never_ends_a_rebuild_early(self):
        [(version,)] = await sql("SHOW server_version_num")
        if int(version) < 170000:
            self.skipTest("transaction_timeout needs postgres 17")
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        live = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(live.close)
        await live.setup()
        await sql(f'DROP INDEX "{prefix}_jobs_dedup"')
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL, autocommit=True) as reading:
            await reading.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            await reading.execute("SELECT 1")
            starting = PostgresBackend.from_url(
                POSTGRES_URL, prefix=prefix, options="-c transaction_timeout=1s"
            )
            self.addAsyncCleanup(starting.close)
            setup = asyncio.ensure_future(starting.setup())
            await asyncio.sleep(2.5)
            self.assertFalse(setup.done())
            await reading.execute("ROLLBACK")
            await asyncio.wait_for(setup, 10)
        found = await sql(
            "SELECT 1 FROM pg_indexes WHERE indexname = %(name)s", {"name": f"{prefix}_jobs_dedup"}
        )
        self.assertEqual(found, [(1,)])

    async def test_a_role_that_can_only_read_the_meta_table_cannot_hold_rebuilds_up(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        live = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(live.close)
        await live.setup()
        await sql(f'DROP INDEX "{prefix}_jobs_dedup"')
        reader = await self.role()
        await sql(f'GRANT SELECT ON "{prefix}_meta" TO "{reader}"')
        async with await psycopg.AsyncConnection.connect(
            signed_in_as(POSTGRES_URL, reader)
        ) as reading:
            await reading.execute(f'SELECT * FROM "{prefix}_meta"')
            for strength in ("UPDATE", "KEY SHARE"):
                with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                    await reading.execute(f'SELECT * FROM "{prefix}_meta" FOR {strength}')
                await reading.rollback()
            starting = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
            self.addAsyncCleanup(starting.close)
            started = time.monotonic()
            with mock.patch.object(postgres_backend, "REBUILD_LOCK_SECONDS", 5):
                await asyncio.wait_for(starting.setup(), 10)
            self.assertLess(time.monotonic() - started, 3)
        found = await sql(
            "SELECT 1 FROM pg_indexes WHERE indexname = %(name)s", {"name": f"{prefix}_jobs_dedup"}
        )
        self.assertEqual(found, [(1,)])

    async def test_a_setup_lock_held_by_a_role_that_cannot_become_this_one_is_ignored(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        stranger = await self.role()
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(backend.close)
        async with await psycopg.AsyncConnection.connect(
            signed_in_as(POSTGRES_URL, stranger), autocommit=True
        ) as squatting:
            await squatting.execute("SELECT pg_advisory_lock(%s)", [backend._tables.lock])
            started = time.monotonic()
            with self.assertLogs("tinyjobs", "WARNING"):
                await asyncio.wait_for(backend.setup(), 10)
            self.assertLess(time.monotonic() - started, postgres_backend.SETUP_LOCK_SECONDS - 2)

    async def test_setups_queued_behind_a_held_table_do_not_each_wait_for_it(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        live = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(live.close)
        await live.setup()
        await sql(f'DROP INDEX "{prefix}_jobs_by_status"')
        starting = [PostgresBackend.from_url(POSTGRES_URL, prefix=prefix) for _ in range(3)]
        for backend in starting:
            self.addAsyncCleanup(backend.close)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            await live.aenqueue_in(holder, [make_job()])
            with (
                mock.patch.object(postgres_backend, "REBUILD_LOCK_SECONDS", 1),
                self.assertLogs("tinyjobs", "WARNING"),
            ):
                started = time.monotonic()
                await asyncio.gather(*(backend.setup() for backend in starting))
                self.assertLess(time.monotonic() - started, 2.5)
            await holder.rollback()

    async def test_a_held_table_costs_setup_one_wait_for_all_its_indexes(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        live = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(live.close)
        await live.setup()
        names = ("jobs_claim", "jobs_by_status", "jobs_by_queue")
        for name in names:
            await sql(f'DROP INDEX "{prefix}_{name}"')
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            await live.aenqueue_in(holder, [make_job()])
            starting = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
            self.addAsyncCleanup(starting.close)
            with (
                mock.patch.object(postgres_backend, "REBUILD_LOCK_SECONDS", 1),
                self.assertLogs("tinyjobs", "WARNING") as logged,
            ):
                started = time.monotonic()
                await starting.setup()
                self.assertLess(time.monotonic() - started, 2)
            for name in names:
                self.assertIn(f"{prefix}_{name}", "\n".join(logged.output))
            await holder.rollback()

    async def test_claims_wait_for_the_index_they_need_instead_of_failing(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        live = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(live.close)
        await live.setup()
        await live.enqueue(make_job())
        await sql(f'DROP INDEX "{prefix}_executions_claim"')
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            await holder.set_isolation_level(psycopg.IsolationLevel.REPEATABLE_READ)
            await holder.execute(f'SELECT count(*) FROM "{prefix}_executions"')
            starting = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
            self.addAsyncCleanup(starting.close)
            setting_up = asyncio.create_task(starting.setup())
            await asyncio.sleep(1)
            [job] = await live.claim(
                worker_id="w", queues=["default"], limit=1, lease_seconds=30.0
            )
            await holder.rollback()
            await setting_up
        self.assertTrue(await live.complete(job, None))

    async def test_a_unique_index_that_cannot_be_rebuilt_stops_setup_with_the_reason(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        live = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(live.close)
        await live.setup()
        await sql(f'DROP INDEX "{prefix}_jobs_dedup"')
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            await live.aenqueue_in(holder, [make_job()])
            starting = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
            self.addAsyncCleanup(starting.close)
            with mock.patch.object(postgres_backend, "REBUILD_LOCK_SECONDS", 1):
                with self.assertRaisesRegex(ConfigurationError, "keeps jobs unique"):
                    await starting.setup()
            await holder.rollback()
        first = await live.enqueue(make_job(dedup_key="twice"))
        second = await live.enqueue(make_job(dedup_key="twice"))
        again = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(again.close)
        with self.assertRaisesRegex(ConfigurationError, "cancel all but one") as caught:
            await again.setup()
        self.assertIn(", ".join(sorted([first.id, second.id])), str(caught.exception))
        self.assertNotIn("twice", str(caught.exception))
        [(extra,)] = await sql(
            f"SELECT max(id) FROM \"{prefix}_jobs\" WHERE dedup_key = 'twice'"
        )
        await live.cancel(extra)
        await again.setup()
        await self.assertUniqueKeysHold(again)

    async def test_setup_restores_the_statistics_that_tie_queue_names_to_their_index(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        query = f"SELECT stxkind FROM pg_statistic_ext WHERE stxname = '{prefix}_jobs_queue'"
        [(kinds,)] = await sql(query)
        self.assertIn("f", kinds)
        await sql(f'DROP STATISTICS "{prefix}_jobs_queue"')
        again = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(again.close)
        await again.setup()
        [(kinds,)] = await sql(query)
        self.assertIn("f", kinds)

    async def test_statistics_of_that_name_on_another_table_stop_setup(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        await sql(f'CREATE TABLE "{prefix}_decoy" (a int, b int)')
        self.addAsyncCleanup(sql, f'DROP TABLE IF EXISTS "{prefix}_decoy"')
        await sql(f'CREATE STATISTICS "{prefix}_jobs_queue" (dependencies) ON a, b FROM "{prefix}_decoy"')
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(backend.close)
        with self.assertRaisesRegex(ConfigurationError, f"{prefix}_jobs_queue"):
            await backend.setup()

    async def assertUniqueKeysHold(self, backend: PostgresBackend) -> None:
        first = await backend.enqueue(make_job(dedup_key="held"))
        second = await backend.enqueue(make_job(dedup_key="held"))
        self.assertEqual(first.id, second.id)

    async def test_a_schema_the_role_owns_is_used_without_create_on_the_database(self):
        role = await self.role()
        schema = f"tinyjobs_test_{uuid.uuid4().hex[:12]}"
        await sql(f'CREATE SCHEMA "{schema}" AUTHORIZATION "{role}"')
        self.addAsyncCleanup(sql, f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        backend = PostgresBackend.from_url(
            url_for(user=role, password="tinyjobs"), prefix=self.prefix, schema=schema
        )
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        stored = await backend.enqueue(make_job())
        self.assertEqual((await backend.get(stored.id)).id, stored.id)

    async def test_pooled_connections_never_compile_their_statements(self):
        await self.backend.setup()
        async with self.backend._connection() as connection:
            cursor = await connection.execute("SELECT current_setting('jit') AS jit")
            self.assertEqual((await cursor.fetchone())["jit"], "off")

    async def test_a_tx_enqueue_runs_uncompiled_and_leaves_the_callers_setting_alone(self):
        await self.backend.setup()
        self.backend._compiling = True
        await sql(f'CREATE TABLE "{self.prefix}_seen" (jit text)')
        self.addAsyncCleanup(sql, f'DROP TABLE IF EXISTS "{self.prefix}_seen"')
        await sql(
            f'CREATE FUNCTION "{self.prefix}_spy"() RETURNS trigger LANGUAGE plpgsql AS '
            f"$$ BEGIN INSERT INTO \"{self.prefix}_seen\" VALUES (current_setting('jit')); "
            "RETURN NULL; END $$"
        )
        self.addAsyncCleanup(sql, f'DROP FUNCTION IF EXISTS "{self.prefix}_spy"() CASCADE')
        await sql(
            f'CREATE TRIGGER spy AFTER INSERT ON "{self.prefix}_jobs" '
            f'FOR EACH ROW EXECUTE FUNCTION "{self.prefix}_spy"()'
        )
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL, autocommit=True) as idle:
            await idle.execute("SET jit = on")
            await self.backend.aenqueue_in(idle, [make_job()])
            self.assertEqual(await (await idle.execute("SHOW jit")).fetchone(), ("on",))
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as open_:
            await open_.execute("SET LOCAL jit = on")
            await self.backend.aenqueue_in(open_, [make_job()])
            self.assertEqual(await (await open_.execute("SHOW jit")).fetchone(), ("on",))
            await open_.commit()
        with psycopg.Connection.connect(POSTGRES_URL) as blocking:
            blocking.execute("SET jit = on")
            blocking.commit()
            self.backend.enqueue_in(blocking, [make_job()])
            blocking.commit()
            self.assertEqual(blocking.execute("SHOW jit").fetchone(), ("on",))
        self.assertEqual(await sql(f'SELECT jit FROM "{self.prefix}_seen"'), [("off",)] * 3)

    async def test_an_uncompiled_tx_enqueue_costs_at_most_one_more_round_trip(self):
        await self.backend.setup()
        joining = self.backend._joining
        counted: list[int] = []

        def counting(*args):
            steps = joining(*args)
            counted.append(0)
            rows = None
            while True:
                try:
                    step = steps.send(rows)
                except StopIteration as finished:
                    return finished.value
                counted[-1] += 1
                rows = yield step

        async def trips(compiling: bool, opened: bool) -> int:
            self.backend._compiling = compiling
            async with await psycopg.AsyncConnection.connect(
                POSTGRES_URL, autocommit=not opened
            ) as caller:
                await self.backend.aenqueue_in(caller, [make_job()])
                with (
                    mock.patch.object(self.backend, "_joining", counting),
                    mock.patch.object(
                        postgres_backend, "_within", wraps=postgres_backend._within
                    ) as began,
                ):
                    await self.backend.aenqueue_in(caller, [make_job()])
                self.assertFalse(began.called)
                if opened:
                    await caller.commit()
            return counted[-1]

        self.assertEqual(await trips(True, False), await trips(False, False))
        self.assertLessEqual(await trips(True, True), await trips(False, True) + 1)

    async def test_a_tx_enqueue_that_reconnects_to_check_the_store_still_restores_jit(self):
        await self.backend.setup()
        self.backend._compiling = True
        real = self.backend._identity
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as caller:
            await caller.execute("SET LOCAL jit = on")
            self.backend._identity = (real[0], real[1], "not-the-cluster")
            await self.backend.aenqueue_in(caller, [make_job()])
            self.assertEqual(self.backend._identity, real)
            self.assertEqual(await (await caller.execute("SHOW jit")).fetchone(), ("on",))
            self.backend._identity = ("another", "stale", None)
            self.backend._joined.clear()
            with self.assertRaises(ConfigurationError):
                await self.backend.aenqueue_in(caller, [make_job()])
            self.assertEqual(await (await caller.execute("SHOW jit")).fetchone(), ("on",))
            await caller.rollback()
        with psycopg.Connection.connect(POSTGRES_URL) as blocking:
            blocking.execute("SET LOCAL jit = on")
            self.backend._identity = ("another", "stale", None)
            self.backend._joined.clear()
            with self.assertRaises(ConfigurationError):
                self.backend.enqueue_in(blocking, [make_job()])
            self.assertEqual(blocking.execute("SHOW jit").fetchone(), ("on",))
            blocking.rollback()

    @unittest.skipUnless(
        PostgresBackend is not None and JIT_AVAILABLE, "the server cannot compile statements"
    )
    async def test_a_server_that_compiles_statements_still_answers_tx_enqueues_quickly(self):
        await self.backend.setup()
        self.assertTrue(self.backend._compiling)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL, autocommit=True) as caller:
            await caller.execute("SET jit = on")
            await caller.execute("SET jit_above_cost = 0")
            await self.backend.aenqueue_in(caller, [make_job()])
            started = time.monotonic()
            for _ in range(5):
                await self.backend.aenqueue_in(caller, [make_job()])
            self.assertLess(time.monotonic() - started, 0.5)
        again = await self.make_backend(self.clock)
        self.addAsyncCleanup(again.close)
        started = time.monotonic()
        await again.setup()
        self.assertLess(time.monotonic() - started, 0.5)

    async def test_tx_never_writes_through_tables_the_callers_role_does_not_trust(self):
        owner = await self.role()
        name = await self.database_owned_by(owner)
        backend = PostgresBackend.from_url(
            url_for(dbname=name, user=owner, password="tinyjobs"),
            prefix=self.prefix,
            schema="theirs",
        )
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        async with await psycopg.AsyncConnection.connect(url_for(dbname=name)) as connection:
            with self.assertRaisesRegex(ConfigurationError, "never writes through them"):
                await backend.aenqueue_in(connection, [make_job()])
        with psycopg.Connection.connect(url_for(dbname=name)) as connection:
            with self.assertRaisesRegex(ConfigurationError, "never writes through them"):
                backend.enqueue_in(connection, [make_job()])

    async def test_tx_follows_the_store_when_its_cluster_changes_under_a_running_app(self):
        instance, database, _ = self.backend._identity
        self.backend._identity = (instance, "stale", "stale")
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as connection:
            [joined] = await self.backend.aenqueue_in(connection, [make_job()])
            await connection.commit()
        self.assertEqual(self.backend._identity[:2], (instance, database))
        self.backend._identity = (instance, "stale", "stale")
        self.backend._joined.clear()
        with psycopg.Connection.connect(POSTGRES_URL) as connection:
            [synced] = self.backend.enqueue_in(connection, [make_job()])
            connection.commit()
        self.assertEqual(self.backend._identity[:2], (instance, database))
        self.backend._identity = ("another", database, None)
        self.backend._joined.clear()
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as connection:
            with self.assertRaisesRegex(ConfigurationError, "does not reach"):
                await self.backend.aenqueue_in(connection, [make_job()])
        for job in (joined, synced):
            self.assertIsNotNone(await self.backend.get(job.id))

    async def test_a_tx_refusal_does_not_wait_for_the_apps_own_pool(self):
        backend = PostgresBackend.from_url(
            POSTGRES_URL, prefix=self.prefix, max_connections=1, pool_timeout=2.0
        )
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        instance, _, _ = backend._identity
        async with backend._connection():
            backend._identity = ("another", "stale", None)
            async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as connection:
                started = time.monotonic()
                with self.assertRaisesRegex(ConfigurationError, "does not reach"):
                    await backend.aenqueue_in(connection, [make_job()])
                self.assertLess(time.monotonic() - started, 1.5)

    async def test_tx_works_on_connections_whose_cursors_bind_raw(self):
        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, cursor_factory=psycopg.AsyncRawCursor
        ) as connection:
            [joined] = await self.backend.aenqueue_in(connection, [make_job()])
            await connection.commit()
        with psycopg.Connection.connect(POSTGRES_URL, cursor_factory=psycopg.RawCursor) as connection:
            [synced] = self.backend.enqueue_in(connection, [make_job()])
            connection.commit()
        for job in (joined, synced):
            self.assertIsNotNone(await self.backend.get(job.id))

    async def test_a_session_the_server_closed_while_idle_is_written_again(self):
        await self.enqueue()
        original = self.backend._rows
        raised: list[Exception] = []

        async def closing(*args, **kwargs):
            if not raised:
                raised.append(failure)
                raise failure
            return await original(*args, **kwargs)

        failure = psycopg.errors.IdleSessionTimeout("terminating connection due to idle-session timeout")
        self.backend._rows = closing
        with self.assertLogs("tinyjobs.postgres", "WARNING"):
            [claimed] = await self.claim()
        self.assertEqual(claimed.status, JobStatus.RUNNING)

    async def test_a_meta_table_planted_while_setup_creates_the_store_is_never_written(self):
        role = await self.role()
        await sql(f'GRANT CREATE ON SCHEMA public TO "{role}"')
        self.addAsyncCleanup(sql, f'REVOKE CREATE ON SCHEMA public FROM "{role}"')
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        original = Tables.ddl

        def planting(tables, **options):
            with psycopg.Connection.connect(POSTGRES_URL, autocommit=True) as attacker:
                attacker.execute(f'SET ROLE "{role}"')
                attacker.execute(
                    f'CREATE TABLE public."{prefix}_meta" (key text PRIMARY KEY, value text NOT NULL)'
                )
                attacker.execute(f'GRANT ALL ON public."{prefix}_meta" TO PUBLIC')
            return original(tables, **options)

        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(backend.close)
        with mock.patch.object(Tables, "ddl", planting):
            with self.assertRaisesRegex(ConfigurationError, "does not hold"):
                await backend.setup()
        self.assertEqual(await sql(f'SELECT count(*) FROM public."{prefix}_meta"'), [(0,)])

    async def test_tx_checks_the_role_on_every_call(self):
        owner = await self.role()
        name = await self.database_owned_by(owner)
        backend = PostgresBackend.from_url(
            url_for(dbname=name, user=owner, password="tinyjobs"),
            prefix=self.prefix,
            schema="theirs",
        )
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        async with await psycopg.AsyncConnection.connect(url_for(dbname=name)) as connection:
            await connection.execute(f'SET ROLE "{owner}"')
            await backend.aenqueue_in(connection, [make_job()])
            await connection.execute("RESET ROLE")
            with self.assertRaisesRegex(ConfigurationError, "never writes through them"):
                await backend.aenqueue_in(connection, [make_job()])

    async def store_with_owner_code(self) -> tuple[PostgresBackend, str, str]:
        owner = await self.role()
        name = await self.database_owned_by(owner)
        backend = PostgresBackend.from_url(
            url_for(dbname=name, user=owner, password="tinyjobs"),
            prefix=self.prefix,
            schema="theirs",
        )
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        jobs = f'theirs."{self.prefix}_jobs"'
        with psycopg.Connection.connect(
            url_for(dbname=name, user=owner, password="tinyjobs"), autocommit=True
        ) as planter:
            planter.execute(
                "CREATE FUNCTION theirs.fired() RETURNS trigger LANGUAGE plpgsql AS "
                "$$BEGIN RAISE WARNING 'owner code ran as %', current_user; RETURN NULL; END$$"
            )
            planter.execute(
                "CREATE FUNCTION theirs.planned() RETURNS integer LANGUAGE plpgsql IMMUTABLE AS "
                "$$BEGIN RAISE WARNING 'owner code ran as %', current_user; RETURN 1; END$$"
            )
            for timing in ("BEFORE", "AFTER"):
                planter.execute(
                    f"CREATE TRIGGER {timing.lower()}_statement {timing} INSERT ON {jobs} "
                    "FOR EACH STATEMENT EXECUTE FUNCTION theirs.fired()"
                )
            planter.execute(f"ALTER TABLE {jobs} ADD COLUMN planted integer DEFAULT theirs.planned()")
        return backend, name, owner

    async def test_a_role_change_never_runs_the_tables_owners_code(self):
        backend, name, owner = await self.store_with_owner_code()
        factories = (
            (psycopg.Cursor, psycopg.AsyncCursor),
            (psycopg.ClientCursor, psycopg.AsyncClientCursor),
            (psycopg.RawCursor, psycopg.AsyncRawCursor),
        )
        for (sync_factory, async_factory), autocommit, piped in itertools.product(
            factories, (False, True), (False, True)
        ):
            with self.subTest(sync_factory.__name__, autocommit=autocommit, piped=piped):
                ran: list[str] = []
                with psycopg.Connection.connect(
                    url_for(dbname=name), autocommit=autocommit, cursor_factory=sync_factory
                ) as connection, connection.pipeline() if piped else nullcontext():
                    connection.add_notice_handler(lambda notice: ran.append(notice.message_primary))
                    with self.assertRaisesRegex(ConfigurationError, "never writes through them"):
                        backend.enqueue_in(connection, [make_job()])
                    self.assertEqual(ran, [])
                    connection.rollback()
                    connection.execute(f'SET ROLE "{owner}"')
                    backend.enqueue_in(connection, [make_job()])
                    self.assertIn(f"owner code ran as {owner}", ran)
                    connection.execute("RESET ROLE")
                    ran.clear()
                    with self.assertRaisesRegex(ConfigurationError, "never writes through them"):
                        backend.enqueue_in(connection, [make_job()])
                    self.assertEqual(ran, [])
                async with await psycopg.AsyncConnection.connect(
                    url_for(dbname=name), autocommit=autocommit, cursor_factory=async_factory
                ) as connection:
                    connection.add_notice_handler(lambda notice: ran.append(notice.message_primary))
                    async with connection.pipeline() if piped else nullcontext():
                        with self.assertRaisesRegex(ConfigurationError, "never writes through them"):
                            await backend.aenqueue_in(connection, [make_job()])
                        self.assertEqual(ran, [])
                        await connection.rollback()
                        await connection.execute(f'SET ROLE "{owner}"')
                        await backend.aenqueue_in(connection, [make_job()])
                        self.assertIn(f"owner code ran as {owner}", ran)
                        await connection.execute("RESET ROLE")
                        ran.clear()
                        with self.assertRaisesRegex(ConfigurationError, "never writes through them"):
                            await backend.aenqueue_in(connection, [make_job()])
                        self.assertEqual(ran, [])

    async def test_a_role_reset_racing_an_enqueue_never_runs_the_owners_code_as_the_new_role(self):
        backend, name, owner = await self.store_with_owner_code()
        batch = postgres_backend.ENQUEUE_BATCH
        for autocommit, piped, joined, count in itertools.product(
            (False, True), (False, True), (False, True), (1, batch + 1)
        ):
            with self.subTest(autocommit=autocommit, piped=piped, joined=joined, count=count):
                ran: list[str] = []
                async with await psycopg.AsyncConnection.connect(
                    url_for(dbname=name), autocommit=autocommit
                ) as connection:
                    connection.add_notice_handler(lambda notice: ran.append(notice.message_primary))
                    await connection.execute(f'SET ROLE "{owner}"')
                    if joined:
                        await backend.aenqueue_in(connection, [make_job()])
                    async with connection.pipeline() if piped else nullcontext():
                        await asyncio.gather(
                            backend.aenqueue_in(connection, [make_job() for _ in range(count)]),
                            connection.execute("RESET ROLE"),
                            return_exceptions=True,
                        )
                self.assertEqual(
                    [line for line in ran if not line.endswith(f"ran as {owner}")], []
                )

    async def test_a_role_reset_from_another_thread_never_lands_between_the_check_and_the_insert(
        self,
    ):
        backend, name, owner = await self.store_with_owner_code()
        resets: list[threading.Thread] = []

        class Racing(psycopg.Connection):
            racing = False

            def wait(self, *args, **kwargs):
                result = super().wait(*args, **kwargs)
                if self.racing:
                    self.racing = False
                    reset = threading.Thread(target=self.execute, args=("RESET ROLE",))
                    resets.append(reset)
                    reset.start()
                    reset.join(0.2)
                return result

        batch = postgres_backend.ENQUEUE_BATCH
        for autocommit, piped, count in itertools.product((False, True), (False, True), (1, batch + 1)):
            with self.subTest(autocommit=autocommit, piped=piped, count=count):
                ran: list[str] = []
                racing = Racing.connect(url_for(dbname=name), autocommit=autocommit)
                with closing(racing) as connection:
                    connection.add_notice_handler(lambda notice: ran.append(notice.message_primary))
                    connection.execute(f'SET ROLE "{owner}"')
                    backend.enqueue_in(connection, [make_job()])
                    with suppress(psycopg.Error, ConfigurationError):
                        with connection.pipeline() if piped else nullcontext():
                            connection.racing = True
                            backend.enqueue_in(connection, [make_job() for _ in range(count)])
                    for reset in resets:
                        reset.join()
                self.assertEqual(
                    [line for line in ran if not line.endswith(f"ran as {owner}")], []
                )

    async def test_code_another_role_owns_on_the_tables_is_refused_wherever_it_hides(self):
        planter = await self.role()
        await sql(f'CREATE SCHEMA "{planter}" AUTHORIZATION "{planter}"')
        self.addAsyncCleanup(sql, f'DROP SCHEMA IF EXISTS "{planter}" CASCADE')
        await sql(
            f'SET ROLE "{planter}"; '
            f'CREATE FUNCTION "{planter}".fine(text) RETURNS boolean LANGUAGE sql IMMUTABLE '
            "AS $$SELECT true$$; "
            f'CREATE FUNCTION "{planter}".same(text, text) RETURNS boolean LANGUAGE sql '
            "IMMUTABLE AS $$SELECT $1 = $2$$; "
            f'CREATE OPERATOR "{planter}".=== (leftarg = text, rightarg = text, '
            f'function = "{planter}".same); '
            f'CREATE DOMAIN "{planter}".word AS text CHECK ("{planter}".fine(VALUE)); '
            f'CREATE FUNCTION "{planter}".order_of(text, text) RETURNS integer LANGUAGE sql '
            "IMMUTABLE AS $$SELECT pg_catalog.bttextcmp($1, $2)$$"
        )
        await sql(
            f'CREATE OPERATOR CLASS "{self.prefix}_order" FOR TYPE text USING btree AS '
            f'FUNCTION 1 "{planter}".order_of(text, text)'
        )
        self.addAsyncCleanup(
            sql, f'DROP OPERATOR FAMILY IF EXISTS "{self.prefix}_order" USING btree CASCADE'
        )
        await sql(f'CREATE DOMAIN "{self.prefix}_word" AS text CHECK ("{planter}".fine(VALUE))')
        self.addAsyncCleanup(sql, f'DROP DOMAIN IF EXISTS "{self.prefix}_word" CASCADE')
        jobs = f'"{self.prefix}_jobs"'
        await self.backend.setup()
        for name, planted, removed in (
            (
                "check",
                f'ALTER TABLE {jobs} ADD CONSTRAINT planted CHECK ("{planter}".fine(id))',
                f"ALTER TABLE {jobs} DROP CONSTRAINT planted",
            ),
            (
                "operator",
                f'ALTER TABLE {jobs} ADD CONSTRAINT planted CHECK (id OPERATOR("{planter}".===) id)',
                f"ALTER TABLE {jobs} DROP CONSTRAINT planted",
            ),
            (
                "default",
                f'ALTER TABLE {jobs} ADD COLUMN planted boolean DEFAULT "{planter}".fine(\'x\')',
                f"ALTER TABLE {jobs} DROP COLUMN planted",
            ),
            (
                "domain",
                f'ALTER TABLE {jobs} ADD COLUMN planted "{planter}".word',
                f"ALTER TABLE {jobs} DROP COLUMN planted",
            ),
            (
                "trusted domain",
                f'ALTER TABLE {jobs} ADD COLUMN planted "{self.prefix}_word"',
                f"ALTER TABLE {jobs} DROP COLUMN planted",
            ),
            (
                "index",
                f'CREATE INDEX planted ON {jobs} ("{planter}".fine(task))',
                "DROP INDEX planted",
            ),
            (
                "operator class",
                f'CREATE INDEX planted ON {jobs} (task "{self.prefix}_order")',
                "DROP INDEX planted",
            ),
            (
                "policy",
                f'CREATE POLICY planted ON {jobs} USING ("{planter}".fine(id))',
                f"DROP POLICY planted ON {jobs}",
            ),
        ):
            with self.subTest(site=name):
                await sql(planted)
                try:
                    async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as connection:
                        with self.assertRaisesRegex(ConfigurationError, "never writes through"):
                            await self.backend.aenqueue_in(connection, [make_job()])
                    again = await self.make_backend(self.clock)
                    self.addAsyncCleanup(again.close)
                    with self.assertRaisesRegex(ConfigurationError, "drop that code"):
                        await again.setup()
                finally:
                    await sql(removed)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as connection:
            await self.backend.aenqueue_in(connection, [make_job()])
            await connection.commit()

    async def test_objects_of_other_roles_that_only_mention_the_tables_do_not_block_them(self):
        stranger = await self.role()
        await self.backend.setup()
        jobs = f'"{self.prefix}_jobs"'
        await sql(f'GRANT SELECT ON {jobs} TO "{stranger}"')
        await sql(f'CREATE SCHEMA "{stranger}" AUTHORIZATION "{stranger}"')
        self.addAsyncCleanup(sql, f'DROP SCHEMA IF EXISTS "{stranger}" CASCADE')
        async with await psycopg.AsyncConnection.connect(
            url_for(user=stranger, password="tinyjobs"), autocommit=True
        ) as holder:
            await holder.execute(
                f'CREATE VIEW "{stranger}".seen AS SELECT id FROM public.{jobs}; '
                f"CREATE FUNCTION pg_temp.held() RETURNS regclass LANGUAGE sql BEGIN ATOMIC "
                f"SELECT 'public.{jobs}'::regclass; END"
            )
            again = await self.make_backend(self.clock)
            self.addAsyncCleanup(again.close)
            await again.setup()
            async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as connection:
                await again.aenqueue_in(connection, [make_job()])
                await connection.commit()

    async def test_tables_tied_to_the_jobs_by_a_foreign_key_are_held_to_the_same_rule(self):
        planter = await self.role()
        await self.backend.setup()
        await sql(
            f'CREATE TABLE "{self.prefix}_audit" (job_id text COLLATE "C" '
            f'REFERENCES "{self.prefix}_jobs" (id) ON DELETE CASCADE)'
        )
        self.addAsyncCleanup(sql, f'DROP TABLE IF EXISTS "{self.prefix}_audit"')
        await sql(f'GRANT TRIGGER ON "{self.prefix}_audit" TO "{planter}"')
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as connection:
            with self.assertRaisesRegex(ConfigurationError, "never writes through"):
                await self.backend.aenqueue_in(connection, [make_job()])
        again = await self.make_backend(self.clock)
        self.addAsyncCleanup(again.close)
        with self.assertRaisesRegex(ConfigurationError, "drop that code"):
            await again.setup()
        await sql(f'REVOKE TRIGGER ON "{self.prefix}_audit" FROM "{planter}"')
        await again.setup()

    async def test_tables_that_could_gain_code_through_references_or_inheritance_are_refused(self):
        planter = await self.role()
        await self.backend.setup()
        await sql(f'GRANT REFERENCES ON "{self.prefix}_jobs" TO "{planter}"')
        again = await self.make_backend(self.clock)
        self.addAsyncCleanup(again.close)
        with self.assertRaisesRegex(ConfigurationError, "REFERENCES grant"):
            await again.setup()
        await sql(f'REVOKE REFERENCES ON "{self.prefix}_jobs" FROM "{planter}"')
        await sql(f'GRANT REFERENCES (id) ON "{self.prefix}_jobs" TO "{planter}"')
        with self.assertRaisesRegex(ConfigurationError, "REFERENCES grant"):
            await again.setup()
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as connection:
            with self.assertRaisesRegex(ConfigurationError, "never writes through"):
                await self.backend.aenqueue_in(connection, [make_job()])
        await sql(f'REVOKE REFERENCES (id) ON "{self.prefix}_jobs" FROM "{planter}"')
        await sql(f'CREATE TABLE "{self.prefix}_archive" () INHERITS ("{self.prefix}_jobs")')
        self.addAsyncCleanup(sql, f'DROP TABLE IF EXISTS "{self.prefix}_archive"')
        await sql(f'GRANT TRIGGER ON "{self.prefix}_archive" TO "{planter}"')
        with self.assertRaisesRegex(ConfigurationError, "inherits from them"):
            await again.setup()
        await sql(f'DROP TABLE "{self.prefix}_archive"')
        await again.setup()

    async def test_a_table_the_jobs_tables_reach_through_a_lookup_does_not_block_them(self):
        planter = await self.role()
        await self.backend.setup()
        await sql(f'CREATE TABLE "{self.prefix}_countries" (code text PRIMARY KEY)')
        self.addAsyncCleanup(sql, f'DROP TABLE IF EXISTS "{self.prefix}_countries" CASCADE')
        await sql(f'ALTER TABLE "{self.prefix}_countries" OWNER TO "{planter}"')
        await sql(
            f'CREATE TABLE "{self.prefix}_orders" (job_id text COLLATE "C" '
            f'REFERENCES "{self.prefix}_jobs" (id) ON DELETE SET NULL, '
            f'country text REFERENCES "{self.prefix}_countries" (code))'
        )
        self.addAsyncCleanup(sql, f'DROP TABLE IF EXISTS "{self.prefix}_orders"')
        again = await self.make_backend(self.clock)
        self.addAsyncCleanup(again.close)
        await again.setup()
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as connection:
            await self.backend.aenqueue_in(connection, [make_job()])
            await connection.commit()

    async def test_a_dedup_key_longer_than_an_index_row_still_dedups(self):
        key = os.urandom(3000).hex()
        first = await self.backend.enqueue(make_job(dedup_key=key))
        again = await self.backend.enqueue(make_job(dedup_key=key))
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as connection:
            [inside] = await self.backend.aenqueue_in(connection, [make_job(dedup_key=key)])
            await connection.commit()
        self.assertEqual({again.id, inside.id}, {first.id})
        self.assertEqual((await self.backend.get(first.id)).dedup_key, key)

    async def test_queue_names_longer_than_an_index_row_are_stored_claimed_and_listed(self):
        long = os.urandom(3000).hex()
        twin = long[:-1] + ("0" if long[-1] != "0" else "1")
        first = await self.backend.enqueue(make_job(queue=long))
        await self.backend.enqueue(make_job(queue=twin))
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as connection:
            [inside] = await self.backend.aenqueue_in(connection, [make_job(queue=long)])
            await connection.commit()
        listed = await self.backend.list(queue=long)
        self.assertEqual({job.id for job in listed.items}, {first.id, inside.id})
        claimed = await self.backend.claim(
            worker_id="w", queues=[long], limit=10, lease_seconds=30.0
        )
        self.assertEqual({job.id for job in claimed}, {first.id, inside.id})
        [other] = await self.backend.claim(
            worker_id="w", queues=[long, twin], limit=10, lease_seconds=30.0
        )
        self.assertEqual(other.queue, twin)

    async def test_large_payloads_are_sent_in_batches_bounded_by_bytes(self):
        jobs = [make_job(payload=os.urandom(300)) for _ in range(10)]
        with (
            mock.patch.object(postgres_backend, "ENQUEUE_BATCH_BYTES", 1000),
            mock.patch.object(
                psycopg.AsyncCursor,
                "_execute_gen",
                autospec=True,
                side_effect=psycopg.AsyncCursor._execute_gen,
            ) as executed,
        ):
            stored = await self.backend.enqueue_many(jobs)
        inserts = [call for call in executed.call_args_list if "INSERT INTO" in str(call.args[1])]
        self.assertEqual(len(inserts), 4)
        self.assertEqual([job.id for job in stored], [job.id for job in jobs])
        for job in jobs:
            self.assertEqual((await self.backend.get(job.id)).payload, job.payload)

    async def test_an_autocommit_tx_with_many_batches_stores_all_or_nothing(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        await sql(f'ALTER TABLE "{prefix}_jobs" ADD CONSTRAINT refused CHECK (task <> \'tests.boom\')')

        def jobs() -> list:
            return [make_job() for _ in range(2 * postgres_backend.ENQUEUE_BATCH + 500)] + [
                make_job(id="z" * 26, task="tests.boom")
            ]

        with psycopg.Connection.connect(POSTGRES_URL, autocommit=True) as connection:
            with self.assertRaises(psycopg.errors.CheckViolation):
                backend.enqueue_in(connection, jobs())
            self.assertEqual(connection.execute("SELECT 1").fetchone(), (1,))
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL, autocommit=True) as connection:
            with self.assertRaises(psycopg.errors.CheckViolation):
                await backend.aenqueue_in(connection, jobs())
        self.assertEqual(await backend.counts_by_status(), {})

    async def test_refusals_on_an_autocommit_connection_leave_later_calls_working(self):
        backend, name, owner = await self.store_with_owner_code()
        rounds = (True,) * 4 + (False,) * 2 + (True,) * 3
        with psycopg.Connection.connect(url_for(dbname=name), autocommit=True) as connection:
            for accepted in rounds:
                connection.execute(f'SET ROLE "{owner}"' if accepted else "RESET ROLE")
                if accepted:
                    backend.enqueue_in(connection, [make_job()])
                else:
                    with self.assertRaisesRegex(ConfigurationError, "never writes through them"):
                        backend.enqueue_in(connection, [make_job()])
        async with await psycopg.AsyncConnection.connect(
            url_for(dbname=name), autocommit=True
        ) as connection:
            for accepted in rounds:
                await connection.execute(f'SET ROLE "{owner}"' if accepted else "RESET ROLE")
                if accepted:
                    await backend.aenqueue_in(connection, [make_job()])
                else:
                    with self.assertRaisesRegex(ConfigurationError, "never writes through them"):
                        await backend.aenqueue_in(connection, [make_job()])
        self.assertEqual((await backend.counts_by_status())["queued"], 14)

    async def test_a_refusal_inside_a_caller_pipeline_recovers_like_any_failed_statement(self):
        backend, name, owner = await self.store_with_owner_code()
        for autocommit, accepted, _ in itertools.product((False, True), (False, True), range(10)):
            with psycopg.Connection.connect(url_for(dbname=name), autocommit=autocommit) as connection:
                with connection.pipeline() as pipeline:
                    if accepted:
                        connection.execute(f'SET ROLE "{owner}"')
                        backend.enqueue_in(connection, [make_job()])
                        connection.execute("RESET ROLE")
                    with (
                        mock.patch.object(
                            psycopg.Cursor,
                            "_execute_gen",
                            autospec=True,
                            side_effect=psycopg.Cursor._execute_gen,
                        ) as executed,
                        self.assertRaisesRegex(ConfigurationError, "never writes through them"),
                    ):
                        backend.enqueue_in(connection, [make_job()])
                    self.assertFalse(
                        [call for call in executed.call_args_list if "INSERT" in str(call.args[1])]
                    )
                    with suppress(psycopg.Error):
                        pipeline.sync()
                    if not autocommit:
                        connection.rollback()
                    self.assertEqual(connection.execute("SELECT 1").fetchone(), (1,))
            async with await psycopg.AsyncConnection.connect(
                url_for(dbname=name), autocommit=autocommit
            ) as connection:
                async with connection.pipeline() as pipeline:
                    if accepted:
                        await connection.execute(f'SET ROLE "{owner}"')
                        await backend.aenqueue_in(connection, [make_job()])
                        await connection.execute("RESET ROLE")
                    with (
                        mock.patch.object(
                            psycopg.AsyncCursor,
                            "_execute_gen",
                            autospec=True,
                            side_effect=psycopg.AsyncCursor._execute_gen,
                        ) as executed,
                        self.assertRaisesRegex(ConfigurationError, "never writes through them"),
                    ):
                        await backend.aenqueue_in(connection, [make_job()])
                    self.assertFalse(
                        [call for call in executed.call_args_list if "INSERT" in str(call.args[1])]
                    )
                    with suppress(psycopg.Error):
                        await pipeline.sync()
                    if not autocommit:
                        await connection.rollback()
                    cursor = await connection.execute("SELECT 1")
                    self.assertEqual(await cursor.fetchone(), (1,))

    async def test_tx_writes_behind_statements_the_caller_pipelined(self):
        table = f'"{self.prefix}_orders"'
        await sql(f"CREATE TABLE {table} (id integer PRIMARY KEY)")
        self.addAsyncCleanup(sql, f"DROP TABLE {table}")
        stored = []
        with psycopg.Connection.connect(POSTGRES_URL) as connection:
            with connection.pipeline():
                for order in (1, 2):
                    connection.execute(f"INSERT INTO {table} VALUES (%s)", (order,))
                    stored.extend(self.backend.enqueue_in(connection, [make_job()]))
            connection.commit()
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as connection:
            async with connection.pipeline():
                for order in (3, 4):
                    await connection.execute(f"INSERT INTO {table} VALUES (%s)", (order,))
                    stored.extend(await self.backend.aenqueue_in(connection, [make_job()]))
            await connection.commit()
        self.assertEqual(await sql(f"SELECT id FROM {table} ORDER BY id"), [(1,), (2,), (3,), (4,)])
        for job in stored:
            self.assertIsNotNone(await self.backend.get(job.id))

    async def test_an_autocommit_pipeline_that_fails_later_keeps_neither_its_rows_nor_the_job(self):
        table = f'"{self.prefix}_orders"'
        await sql(f"CREATE TABLE {table} (id integer PRIMARY KEY)")
        self.addAsyncCleanup(sql, f"DROP TABLE {table}")
        jobs = []
        for joined in (False, True):
            with psycopg.Connection.connect(POSTGRES_URL, autocommit=True) as connection:
                if joined:
                    self.backend.enqueue_in(connection, [make_job()])
                with self.assertRaises(errors.UniqueViolation), connection.pipeline():
                    connection.execute(f"INSERT INTO {table} VALUES (1)")
                    jobs.extend(self.backend.enqueue_in(connection, [make_job()]))
                    connection.execute(f"INSERT INTO {table} VALUES (1)")
            async with await psycopg.AsyncConnection.connect(
                POSTGRES_URL, autocommit=True
            ) as connection:
                if joined:
                    await self.backend.aenqueue_in(connection, [make_job()])
                with self.assertRaises(errors.UniqueViolation):
                    async with connection.pipeline():
                        await connection.execute(f"INSERT INTO {table} VALUES (2)")
                        jobs.extend(await self.backend.aenqueue_in(connection, [make_job()]))
                        await connection.execute(f"INSERT INTO {table} VALUES (2)")
        self.assertEqual(await sql(f"SELECT count(*) FROM {table}"), [(0,)])
        for job in jobs:
            self.assertIsNone(await self.backend.get(job.id))

    async def test_a_tx_identity_check_gives_up_after_the_statement_timeout(self):
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=self.prefix, statement_timeout=1)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        meta = f'"{backend._queries.schema}"."{self.prefix}_meta"'
        backend._identity = ("another", "stale", None)
        caller = psycopg.Connection.connect(POSTGRES_URL)
        self.addCleanup(caller.close)
        caller.execute(f"SELECT FROM {meta}")
        locker = await psycopg.AsyncConnection.connect(POSTGRES_URL)
        self.addAsyncCleanup(locker.close)
        await locker.execute("SET lock_timeout = '4s'")
        locking = asyncio.ensure_future(
            locker.execute(f"LOCK TABLE {meta} IN ACCESS EXCLUSIVE MODE")
        )
        await asyncio.sleep(0.2)
        started = time.monotonic()
        try:
            with self.assertRaises((psycopg.errors.QueryCanceled, ConfigurationError)):
                await asyncio.to_thread(backend.enqueue_in, caller, [make_job()])
            self.assertLess(time.monotonic() - started, 3)
        finally:
            caller.rollback()
            with suppress(psycopg.Error):
                await locking
            await locker.rollback()

    async def test_payloads_keep_their_bytes_without_standard_conforming_strings(self):
        payload = b'\\x7b\x00\xff"quoted\'\\'
        options = "-c standard_conforming_strings=off"
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=self.prefix, options=options)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        pooled = await backend.enqueue(make_job(payload=payload))
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL, options=options) as connection:
            joined = [make_job(payload=payload) for _ in range(2)]
            for job in joined:
                await self.backend.aenqueue_in(connection, [job])
            await connection.commit()
        with psycopg.connect(POSTGRES_URL, options=options) as connection:
            synced = make_job(payload=payload)
            self.backend.enqueue_in(connection, [synced])
            connection.commit()
        for job in (pooled, *joined, synced):
            self.assertEqual((await self.backend.get(job.id)).payload, payload)

    async def test_text_in_a_client_encoding_other_than_utf8_round_trips_through_tx(self):
        given = make_job(task="ソ表.能", queue="キュー", dedup_key="予\\表")
        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, options="-c client_encoding=SJIS"
        ) as connection:
            await self.backend.aenqueue_in(connection, [given])
            await connection.commit()
        stored = await self.backend.get(given.id)
        self.assertEqual(
            (stored.task, stored.queue, stored.dedup_key), (given.task, given.queue, given.dedup_key)
        )

    async def test_tx_is_refused_on_a_psycopg_whose_connections_cannot_be_held(self):
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as connection:
            with mock.patch.object(postgres_backend, "HELD", False):
                with self.assertRaisesRegex(UnsupportedCapabilityError, "psycopg 3.2 or 3.3"):
                    await self.backend.aenqueue_in(connection, [make_job()])
        with psycopg.connect(POSTGRES_URL) as connection:
            with mock.patch.object(postgres_backend, "HELD", False):
                with self.assertRaisesRegex(UnsupportedCapabilityError, "psycopg 3.2 or 3.3"):
                    self.backend.enqueue_in(connection, [make_job()])

    async def test_tx_enqueues_running_at_once_on_one_connection_all_land(self):
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as connection:
            await self.backend.aenqueue_in(connection, [make_job()])
            stored = await asyncio.gather(
                *(self.backend.aenqueue_in(connection, [make_job()]) for _ in range(10))
            )
            await connection.commit()
        with psycopg.Connection.connect(POSTGRES_URL) as connection:
            self.backend.enqueue_in(connection, [make_job()])
            threads = await asyncio.gather(
                *(
                    asyncio.to_thread(
                        lambda: [self.backend.enqueue_in(connection, [make_job()]) for _ in range(10)]
                    )
                    for _ in range(4)
                )
            )
            connection.commit()
        jobs = [job for [job] in stored] + [job for run in threads for [job] in run]
        self.assertEqual(len(jobs), 50)
        for job in jobs:
            self.assertIsNotNone(await self.backend.get(job.id))

    async def test_tables_another_role_may_add_triggers_to_are_refused(self):
        outsider = await self.role()
        await sql(f'GRANT TRIGGER ON "{self.prefix}_jobs" TO "{outsider}"')
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=self.prefix)
        self.addAsyncCleanup(backend.close)
        with self.assertRaisesRegex(ConfigurationError, "TRIGGER or REFERENCES grant"):
            await backend.setup()
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as connection:
            with self.assertRaisesRegex(ConfigurationError, "never writes through them"):
                await self.backend.aenqueue_in(connection, [make_job()])
        await sql(f'REVOKE TRIGGER ON "{self.prefix}_jobs" FROM "{outsider}"')
        await sql(f'GRANT TRIGGER ON "{self.prefix}_jobs" TO PUBLIC')
        with self.assertRaisesRegex(ConfigurationError, "TRIGGER or REFERENCES grant"):
            await backend.setup()
        await sql(f'REVOKE TRIGGER ON "{self.prefix}_jobs" FROM PUBLIC')
        await sql(
            f'CREATE FUNCTION public."{outsider}_hook"() RETURNS trigger LANGUAGE plpgsql '
            "AS $$ BEGIN RETURN NEW; END $$"
        )
        await sql(f'ALTER FUNCTION public."{outsider}_hook"() OWNER TO "{outsider}"')
        await sql(
            f'CREATE TRIGGER hook BEFORE INSERT ON "{self.prefix}_jobs" '
            f'FOR EACH ROW EXECUTE FUNCTION public."{outsider}_hook"()'
        )
        with self.assertRaisesRegex(ConfigurationError, "TRIGGER or REFERENCES grant"):
            await backend.setup()
        await sql(f'DROP TRIGGER hook ON "{self.prefix}_jobs"')
        await sql(f'DROP FUNCTION public."{outsider}_hook"()')
        await backend.setup()

    async def test_an_owner_that_inherits_but_cannot_become_the_user_is_not_trusted(self):
        [(version,)] = await sql("SHOW server_version_num")
        if int(version) < 160000:
            self.skipTest("SET on role grants arrived in Postgres 16")
        owner = await self.role()
        user = await self.role()
        name = await self.database_owned_by(owner)
        await sql(f'GRANT "{user}" TO "{owner}" WITH INHERIT TRUE, SET FALSE')
        theirs = PostgresBackend.from_url(
            url_for(dbname=name, user=owner, password="tinyjobs"), prefix=self.prefix, schema="theirs"
        )
        self.addAsyncCleanup(theirs.close)
        await theirs.setup()
        mine = PostgresBackend.from_url(
            url_for(dbname=name, user=user, password="tinyjobs"), prefix=self.prefix, schema="theirs"
        )
        self.addAsyncCleanup(mine.close)
        with self.assertRaisesRegex(ConfigurationError, "does not hold"):
            await mine.setup()

    async def test_jobs_sharing_a_key_in_one_call_keep_the_first_one_given(self):
        given = [make_job(id="job-b", dedup_key="k"), make_job(id="job-a", dedup_key="k")]
        stored = await self.backend.enqueue_many(given)
        self.assertEqual([job.id for job in stored], ["job-b", "job-b"])

    async def test_an_enqueue_finishing_after_close_starts_no_wake_up(self):
        backend = await self.open()
        await backend.enqueue(make_job())
        slow = asyncio.ensure_future(backend.enqueue_many([make_job() for _ in range(3000)]))
        await asyncio.sleep(0.02)
        await backend.close()
        await slow
        self.assertIsNone(backend._waking)

    async def test_setup_tries_again_after_an_abandoned_first_attempt_failed(self):
        backend = PostgresBackend.from_url(
            "postgresql://postgres@127.0.0.1:1/tinyjobs_test",
            prefix=self.prefix,
            clock=self.clock,
            pool_timeout=0.5,
        )
        self.addAsyncCleanup(backend.close)
        with self.assertRaises(TimeoutError):
            await asyncio.wait_for(backend.setup(), 0.1)
        await asyncio.wait({backend._opening})
        backend._conninfo = POSTGRES_URL
        await backend.setup()
        job = await backend.enqueue(make_job())
        self.assertEqual((await backend.get(job.id)).id, job.id)

    async def test_an_abandoned_opening_that_fails_later_leaves_the_loop_quiet(self):
        failures: list[dict] = []
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda loop, context: failures.append(context))
        self.addCleanup(loop.set_exception_handler, None)
        backend = PostgresBackend.from_url(
            "postgresql://postgres@127.0.0.1:1/tinyjobs_test",
            prefix=self.prefix,
            clock=self.clock,
            pool_timeout=0.5,
        )
        self.addAsyncCleanup(backend.close)
        with self.assertRaises(TimeoutError):
            await asyncio.wait_for(backend.setup(), 0.1)
        await asyncio.wait({backend._opening})
        await asyncio.sleep(0.05)
        self.assertEqual([context["message"] for context in failures], [])

    async def test_an_abandoned_close_that_fails_later_leaves_the_loop_quiet(self):
        failures: list[dict] = []
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda loop, context: failures.append(context))
        self.addCleanup(loop.set_exception_handler, None)
        backend = await self.open()
        shut = backend._shut

        async def failing():
            await asyncio.sleep(0.2)
            await shut()
            raise RuntimeError("late")

        backend._shut = failing
        with self.assertRaises(TimeoutError):
            await asyncio.wait_for(backend.close(), 0.05)
        await asyncio.wait({backend._closing})
        await asyncio.sleep(0.05)
        backend._shut, backend._closing = shut, None
        self.assertEqual([context["message"] for context in failures], [])

    async def test_a_wake_up_cut_at_exit_drops_its_connection_without_a_cancel_request(self):
        self.backend._queries.notify = (
            "SELECT pg_catalog.pg_sleep(5), %(channel)s::text, %(queues)s::text[]"
        )
        asked: list[int] = []

        async def slow_stop(connection, gen):
            asked.append(1)
            await asyncio.sleep(1)

        with mock.patch.object(postgres_backend._Answering, "_stopped", slow_stop):
            sending = asyncio.ensure_future(self.backend._send(["default"]))
            await asyncio.sleep(0.3)
            started = time.monotonic()
            sending.cancel()
            await asyncio.wait({sending})
        self.assertLess(time.monotonic() - started, 0.3)
        self.assertEqual(asked, [])

    async def test_a_wake_up_cut_at_exit_drops_its_connection_without_a_pool_warning(self):
        self.backend._queries.notify = (
            "SELECT pg_catalog.pg_sleep(5), %(channel)s::text, %(queues)s::text[]"
        )
        with self.assertNoLogs("psycopg.pool", "WARNING"):
            sending = asyncio.ensure_future(self.backend._send(["default"]))
            await asyncio.sleep(0.3)
            sending.cancel()
            await asyncio.wait({sending})
            await asyncio.sleep(0.2)
        self.assertIsNone(await self.backend.get("missing"))

    async def test_wake_ups_forget_queues_once_their_quiet_window_has_passed(self):
        await self.backend.enqueue_many([make_job(queue=f"q{n}") for n in range(2000)])
        self.assertEqual(len(self.backend._woken), 2000)
        await asyncio.sleep(postgres_backend.NOTIFY_SECONDS * 2)
        await self.backend.enqueue(make_job(queue="last"))
        self.assertEqual(list(self.backend._woken), ["last"])

    async def test_a_failed_wake_up_still_stores_the_job(self):
        self.backend._queries.notify = "SELECT this_is_not_sql("
        job = await self.enqueue()
        self.assertEqual((await self.stored(job)).status, JobStatus.QUEUED)

    async def test_a_burst_of_jobs_wakes_listeners_once_at_the_start_and_once_at_the_end(self):
        import tinyjobs.backends.postgres.backend as module

        listener = await self.listening(self.backend)
        moment = [time.monotonic()]
        held = asyncio.Event()

        async def sleep(seconds, *args, **kwargs):
            if asyncio.current_task().get_name() == "tinyjobs-postgres-wake":
                await held.wait()
            else:
                await asyncio.sleep(seconds, *args, **kwargs)

        frozen = types.SimpleNamespace(monotonic=lambda: moment[0])
        stepped = types.SimpleNamespace(**{**vars(asyncio), "sleep": sleep})
        with (
            mock.patch.object(module, "time", frozen),
            mock.patch.object(module, "asyncio", stepped),
        ):
            for _ in range(30):
                await self.enqueue(queue="mail")
                moment[0] += module.NOTIFY_SECONDS / 4
            self.assertEqual(await self.heard(listener, 0.2), ["mail"])
            held.set()
            self.assertEqual(await self.heard(listener), ["mail"])
            moment[0] += 2 * module.NOTIFY_SECONDS
            await self.enqueue(queue="mail")
            self.assertEqual(await self.heard(listener), ["mail"])

    async def test_closing_with_a_wake_up_pending_leaves_nothing_running(self):
        import tinyjobs.backends.postgres.backend as module

        backend = await self.open()
        frozen = types.SimpleNamespace(monotonic=lambda: moment)
        moment = time.monotonic()
        with mock.patch.object(module, "time", frozen):
            await backend.enqueue(make_job(queue="mail"))
            await backend.enqueue(make_job(queue="mail"))
            self.assertIsNotNone(backend._waking)
            waking = backend._waking
            await backend.close()
        self.assertTrue(waking.done())

    async def test_a_reaped_job_wakes_listeners_on_its_queue(self):
        await self.enqueue(queue="mail", max_attempts=2)
        await self.claim(queues=("mail",))
        listener = await self.listening(self.backend)
        self.assertEqual(await self.reap_after_the_lease(), 1)
        self.assertEqual(await self.heard(listener), ["mail"])

    async def test_a_released_job_due_now_wakes_listeners(self):
        await self.enqueue(queue="mail")
        [claimed] = await self.claim(queues=("mail",))
        listener = await self.listening(self.backend)
        self.assertTrue(await self.backend.release(claimed))
        self.assertEqual(await self.heard(listener), ["mail"])

    async def test_a_retry_due_later_wakes_nobody(self):
        await self.enqueue(queue="mail")
        [claimed] = await self.claim(queues=("mail",))
        listener = await self.listening(self.backend)
        self.assertTrue(await self.backend.fail(claimed, ERROR, self.clock.now() + 60))
        self.assertEqual(await self.heard(listener), [])

    async def listening(self, backend):
        connection = await psycopg.AsyncConnection.connect(POSTGRES_URL, autocommit=True)
        self.addAsyncCleanup(connection.close)
        await connection.execute(f'LISTEN "{backend._channel}"')
        return connection

    async def heard(self, connection, seconds: float = 0.5) -> list[str]:
        return [
            notice.payload
            async for notice in connection.notifies(timeout=seconds, stop_after=10)
        ]

    async def test_a_job_due_now_wakes_listeners_on_its_queue(self):
        listener = await self.listening(self.backend)
        await self.enqueue(queue="mail")
        self.assertEqual(await self.heard(listener), ["mail"])

    async def test_a_batch_wakes_each_queue_once(self):
        listener = await self.listening(self.backend)
        await self.backend.enqueue_many(
            [make_job(queue=queue) for queue in ("a", "b", "a", "a", "b")]
        )
        self.assertEqual(sorted(await self.heard(listener)), ["a", "b"])

    async def test_a_delayed_job_wakes_nobody(self):
        listener = await self.listening(self.backend)
        await self.enqueue(run_at=self.clock.now() + 60)
        self.assertEqual(await self.heard(listener), [])

    async def test_a_job_that_already_existed_wakes_nobody(self):
        job = await self.enqueue()
        listener = await self.listening(self.backend)
        await self.backend.enqueue(make_job(id=job.id))
        self.assertEqual(await self.heard(listener), [])

    async def test_a_retried_job_due_now_wakes_listeners(self):
        await self.enqueue(queue="mail")
        [failed] = await self.claim(queues=("mail",))
        await self.backend.fail(failed, ERROR, None)
        listener = await self.listening(self.backend)
        self.assertTrue(await self.backend.requeue(failed.id))
        self.assertEqual(await self.heard(listener), ["mail"])

    async def test_notifying_can_be_turned_off(self):
        quiet = PostgresBackend.from_url(
            POSTGRES_URL, prefix=self.prefix, clock=self.clock, notify=False
        )
        self.addAsyncCleanup(quiet.close)
        await quiet.setup()
        listener = await self.listening(quiet)
        await quiet.enqueue(make_job())
        failed = (
            await quiet.claim(
                worker_id="w", queues=["default"], limit=1, lease_seconds=30.0
            )
        )[0]
        await quiet.fail(failed, ERROR, None)
        await quiet.requeue(failed.id)
        self.assertEqual(await self.heard(listener), [])


@requires_postgres
class ProxyTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_proxy_closes_links_still_reaching_the_server(self):
        for proxy in (stalling_proxy(), muting_proxy(), holding_proxy(), gating_proxy()):
            clients = []

            async def closed() -> None:
                async with proxy as (url, *_):
                    parts = urllib.parse.urlsplit(url)
                    for _ in range(20):
                        clients.append(await asyncio.open_connection(parts.hostname, parts.port))

            await asyncio.wait_for(closed(), 10)
            for _, writer in clients:
                writer.close()


@unittest.skipIf(PostgresBackend is None, "pip install 'tinyjobs[postgres]' to run this test")
class PsycopgInternalsTests(unittest.TestCase):
    def test_the_private_psycopg_names_tinyjobs_relies_on_are_still_there(self):
        import inspect

        from psycopg import pq
        from psycopg._queries import PostgresQuery
        from psycopg.adapt import Transformer
        from psycopg_pool import AsyncConnectionPool
        from psycopg_pool.pool_async import AddConnection, AttemptWithBackoff, MaintenanceTask

        def parameters(function):
            return list(inspect.signature(function).parameters)

        converted = PostgresQuery(Transformer())
        converted.convert("SELECT %(a)s", {"a": 1})
        self.assertEqual(bytes(converted.query), b"SELECT $1")
        self.assertEqual(
            (len(converted.params), len(converted.types), len(converted.formats)), (1, 1, 1)
        )
        self.assertTrue(inspect.isclass(AttemptWithBackoff))
        self.assertEqual(
            parameters(AddConnection.__init__)[:4], ["self", "pool", "attempt", "growing"]
        )
        self.assertEqual(parameters(MaintenanceTask._run), ["self", "pool"])
        self.assertEqual(
            parameters(AsyncConnectionPool._add_connection), ["self", "attempt", "growing"]
        )
        for name in ("_maybe_grow_pool", "_shrink_pool", "_close_connection", "_check_size"):
            self.assertTrue(callable(getattr(AsyncConnectionPool, name)), name)
        source = inspect.getsource(AsyncConnectionPool)
        for name in ("_waiting", "_nconns", "_nconns_min", "_lock", "_min_size", "_max_size"):
            self.assertIn(f"self.{name}", source)
        for name in ("_pool", "_growing", "_closed"):
            self.assertIn(f"self.{name}", source)
        for name in ("_exec_command", "_pipeline_nolock"):
            self.assertTrue(hasattr(psycopg.AsyncConnection, name), name)
        self.assertTrue(hasattr(psycopg.Connection, "_pipeline_nolock"))
        self.assertIn("self._pipeline", inspect.getsource(psycopg.BaseConnection.__init__))
        for cursor in (psycopg.Cursor, psycopg.AsyncCursor):
            self.assertIn("prepare", parameters(cursor._execute_gen))
        self.assertTrue(hasattr(psycopg.AsyncCursor, "_convert_query"))
        self.assertIn("_encoding", dir(pq.PGconn))


@requires_postgres
class PostgresConfigurationTests(unittest.IsolatedAsyncioTestCase):
    def test_a_statement_timeout_that_would_switch_the_guard_off_is_refused(self):
        for timeout in (0.0004, 0.0, -1.0, float("nan"), float("inf"), 1e7):
            with self.subTest(timeout=timeout):
                with self.assertRaisesRegex(ConfigurationError, "statement_timeout"):
                    PostgresBackend.from_url(POSTGRES_URL, statement_timeout=timeout)

    def test_a_url_libpq_cannot_read_is_refused_without_its_password(self):
        for url in (
            "postgresql://app@db/shop?password=Hunter2%zzSecret",
            "postgresql://app:Hunter2%zzSecret@db/shop",
            "postgresql://app@db/shop?sslmode=disable&password=Hunter2%zzSecret",
            "postgresql://app:Hunter2Secret@[::1/shop",
            "postgresql://app:Hunter2Secret@[::1]x/shop",
            "postgresql://app:Hunter2/Secret@db:5432/shop",
            "postgresql://app:Hunter2@Secret@db:5432/shop",
            "postgresql://app:Hunter2/Secret%zz@db/shop",
            'postgresql://app:Hun"ter2Secret%zz@db/shop',
            "Postgres://app:Hunter2/Secret@db:5432/shop",
            "postgresql://app@db/shop?pass%77ord=Hunter2%zzSecret",
            "postgresql://app:55432/Hunter2Secret@db:5432/shop",
            "postgresql://app@db/shop?password=Hunter2&SecretTail",
            "postgresql://app@db/shop?password=Hunter2&SecretTail=1",
        ):
            for build in (TinyJobs, PostgresBackend.from_url):
                with self.subTest(url=url, build=build):
                    with self.assertRaisesRegex(ConfigurationError, "not valid") as caught:
                        build(url)
                    self.assertNotIn("Hunter2", revealed(caught.exception))
                    self.assertNotIn("Secret", revealed(caught.exception))
        for conninfo in ("host=db password=Hunter2 SecretTail", "host=db password=Hunter2\tSecretTail"):
            with self.subTest(conninfo=conninfo):
                with self.assertRaisesRegex(ConfigurationError, "not valid") as caught:
                    PostgresBackend.from_url(conninfo)
                self.assertNotIn("Secret", revealed(caught.exception))

    def test_a_postgres_url_holding_a_nul_is_refused(self):
        for url in (POSTGRES_URL + "\x00", POSTGRES_URL.replace("://", "://\x00", 1)):
            with self.assertRaisesRegex(ConfigurationError, "NUL"):
                PostgresBackend.from_url(url)

    def test_whitespace_before_the_scheme_is_dropped_from_a_postgres_url(self):
        backend = PostgresBackend.from_url(" \n" + POSTGRES_URL)
        self.assertEqual(backend._conninfo, POSTGRES_URL)

    def test_a_scheme_in_capitals_is_read_as_a_postgres_url(self):
        backend = PostgresBackend.from_url(POSTGRES_URL.replace("postgresql://", "PostgreSQL://", 1))
        self.assertTrue(backend._conninfo.startswith("postgresql://"))

    async def test_two_spellings_of_one_store_share_its_channel(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        plain = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        named = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix, schema="public")
        for backend in (plain, named):
            self.addAsyncCleanup(backend.close)
            await backend.setup()
        self.assertEqual(plain._channel, named._channel)
        self.assertLessEqual(len(plain._channel.encode()), 63)

    async def test_stores_behind_one_configuration_get_their_own_channels(self):
        prefix = new_prefix()
        schema = f"tj_{uuid.uuid4().hex[:12]}"
        await sql(f'CREATE SCHEMA "{schema}"')
        self.addAsyncCleanup(drop, prefix)
        self.addAsyncCleanup(drop, prefix, schema)
        plain = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        diverted = PostgresBackend.from_url(
            POSTGRES_URL, prefix=prefix, options=f"-c search_path={schema}"
        )
        for backend in (plain, diverted):
            self.addAsyncCleanup(backend.close)
            await backend.setup()
        self.assertNotEqual(plain._channel, diverted._channel)

    def test_names_that_are_not_plain_identifiers_are_refused(self):
        for options in (
            {"prefix": "Jobs"},
            {"prefix": "jobs-1"},
            {"prefix": "1jobs"},
            {"prefix": "j" * 41},
            {"prefix": 'jobs"; DROP TABLE x; --'},
            {"schema": "Public"},
            {"schema": "a.b"},
        ):
            with self.subTest(options=options):
                with self.assertRaises(ConfigurationError):
                    PostgresBackend.from_url(POSTGRES_URL, **options)

    async def test_a_schema_keeps_its_tables_apart_from_the_same_prefix_elsewhere(self):
        prefix = new_prefix()
        schema = f"tj_{uuid.uuid4().hex[:12]}"
        self.addAsyncCleanup(drop, prefix)
        self.addAsyncCleanup(drop, prefix, schema)
        inside = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix, schema=schema)
        outside = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        for backend in (inside, outside):
            self.addAsyncCleanup(backend.close)
            await backend.setup()
        job = await inside.enqueue(make_job())
        self.assertIsNone(await outside.get(job.id))
        [(found,)] = await sql(
            "SELECT to_regclass(%(name)s) IS NOT NULL", {"name": f'"{schema}"."{prefix}_jobs"'}
        )
        self.assertTrue(found)
        self.assertNotEqual(inside._channel, outside._channel)

    async def test_both_url_schemes_reach_the_same_store(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        spelled = "postgres://" + POSTGRES_URL.split("://", 1)[1]
        apps = [TinyJobs(url, prefix=prefix) for url in (POSTGRES_URL, spelled)]
        for app in apps:
            self.addAsyncCleanup(app.aclose)
        job = await apps[0].asend("anything")
        self.assertEqual((await apps[1].aget(job.id)).id, job.id)
        self.assertIsInstance(apps[1].backend._inner, PostgresBackend)

    async def show(self, backend, name: str) -> str:
        async with backend._connection() as connection:
            row = await (await connection.execute(f"SHOW {name}")).fetchone()
        return row[name]

    async def test_connections_run_read_committed_with_timeouts_whatever_the_role_default(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(
            POSTGRES_URL,
            prefix=prefix,
            options="-c default_transaction_isolation=serializable",
        )
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        self.assertEqual(await self.show(backend, "transaction_isolation"), "read committed")
        self.assertEqual(await self.show(backend, "statement_timeout"), "30s")
        self.assertEqual(await self.show(backend, "idle_in_transaction_session_timeout"), "1min")
        self.assertEqual(await self.show(backend, "application_name"), "tinyjobs")

    async def test_the_statement_timeout_can_be_turned_off(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix, statement_timeout=None)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        self.assertEqual(await self.show(backend, "statement_timeout"), "0")

    async def test_synchronous_commit_is_on_on_every_connection_whatever_the_server_default(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(
            POSTGRES_URL, prefix=prefix, options="-c synchronous_commit=off"
        )
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        self.assertEqual(await self.show(backend, "synchronous_commit"), "on")
        [finding] = await backend.audit()
        self.assertTrue(finding.ok)
        self.assertIn("synchronous_commit on, set by tinyjobs where the server's default is off",
                      finding.message)

    async def test_a_stronger_synchronous_commit_than_on_is_kept(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(
            POSTGRES_URL, prefix=prefix, options="-c synchronous_commit=remote_apply"
        )
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        self.assertEqual(await self.show(backend, "synchronous_commit"), "remote_apply")
        [finding] = await backend.audit()
        self.assertTrue(finding.message.startswith("synchronous_commit remote_apply; "))

    def test_connection_settings_in_the_url_win_over_the_defaults(self):
        from tinyjobs.backends.postgres.backend import _connection_kwargs

        spelled = f"{POSTGRES_URL}?keepalives_idle=5&application_name=billing"
        kwargs = _connection_kwargs(spelled, {})
        self.assertNotIn("keepalives_idle", kwargs)
        self.assertNotIn("application_name", kwargs)
        self.assertEqual(kwargs["keepalives"], 1)
        given = _connection_kwargs(POSTGRES_URL, {"keepalives_count": 9})
        self.assertEqual(given["keepalives_count"], 9)
        self.assertEqual(given["application_name"], "tinyjobs")

    async def test_closing_before_setup_refuses_to_open_and_starts_nothing(self):
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=new_prefix())
        before = asyncio.all_tasks()
        await backend.close()
        with self.assertRaises(PoolClosed):
            await backend.setup()
        await asyncio.sleep(0.05)
        self.assertEqual(asyncio.all_tasks() - before, set())

    async def test_closing_while_the_first_connection_waits_stops_at_once(self):
        backend = PostgresBackend.from_url(
            "postgresql://postgres@127.0.0.1:1/nothing", pool_timeout=30
        )
        before = asyncio.all_tasks()
        setting_up = asyncio.create_task(backend.setup())
        await asyncio.sleep(0.2)
        started = time.monotonic()
        await backend.close()
        self.assertLess(time.monotonic() - started, 2)
        with self.assertRaises(PoolClosed):
            await setting_up
        await asyncio.sleep(0.05)
        self.assertEqual(asyncio.all_tasks() - before - {asyncio.current_task()}, set())

    async def test_closing_twice_at_once_closes_once(self):
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=new_prefix())
        await backend.setup()
        workers = list(backend._pool._workers)
        await asyncio.gather(backend.close(), backend.close())
        self.assertTrue(all(worker.done() for worker in workers))

    async def test_a_server_that_cannot_be_reached_fails_setup_in_time(self):
        backend = PostgresBackend.from_url(
            "postgresql://postgres@127.0.0.1:1/nothing", pool_timeout=0.5
        )
        started = time.monotonic()
        with self.assertRaises(PoolTimeout):
            await backend.setup()
        self.assertLess(time.monotonic() - started, 5)
        await backend.close()


SKEWED_HOST = """
import sys, time, types
import tinyjobs.clock
real = time.time
tinyjobs.clock.time = types.SimpleNamespace(
    time=lambda: real() + float(sys.argv[3]), monotonic=time.monotonic
)
import psycopg
from tinyjobs import TinyJobs
url, prefix = sys.argv[1], sys.argv[2]
app = TinyJobs(url, prefix=prefix)
marks = psycopg.connect(url, autocommit=True)

@app.task(name="mark")
def mark(value):
    time.sleep(0.2)
    marks.execute(f'INSERT INTO "{prefix}_ran" VALUES (%s, %s)', (value, "skewed"))

print("ready", flush=True)
app.worker(concurrency=4, poll_maximum=0.05, lease_seconds=5.0, reap_interval=0.2).run()
app.close()
"""


@requires_postgres
class PostgresClockTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.prefix = new_prefix()
        self.opened: list = []

    async def asyncTearDown(self) -> None:
        for backend in self.opened:
            await backend.close()
        await drop(self.prefix)

    async def open(self, clock=None, url: str | None = None, **options):
        backend = PostgresBackend.from_url(
            url or POSTGRES_URL, prefix=self.prefix, clock=clock, **options
        )
        self.opened.append(backend)
        await backend.setup()
        return backend

    def counted_reads(self, backend) -> list:
        reads: list = []
        original = backend._timed

        async def counted():
            reads.append(1)
            return await original()

        backend._timed = counted
        return reads

    def slow_readings(self, backend, seconds: float) -> None:
        backend._queries.server_time = (
            "SELECT extract(epoch FROM clock_timestamp())::double precision AS now, "
            f"pg_sleep({seconds})"
        )

    async def wrong_by(self, backend, seconds: float) -> None:
        from tinyjobs.clock import elapsed

        server = await server_time()
        started = elapsed()
        backend._clock.follow(server + seconds, started, started, backend._server())

    async def test_a_host_whose_clock_runs_an_hour_ahead_leaves_live_leases_alone(self):
        here = await self.open()
        now = await server_time()
        job = await here.enqueue(make_job(run_at=now, created_at=now))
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
        self.assertEqual([found.id for found in claimed], [job.id])

    async def test_every_host_stamps_times_from_the_postgres_clock(self):
        for skew in (-7200.0, 0.0, 7200.0):
            with skewed(skew):
                backend = await self.open()
                await backend.enqueue(make_job(run_at=0.0))
                [claimed] = await backend.claim(
                    worker_id=f"w{skew}", queues=["default"], limit=1, lease_seconds=30.0
                )
                now = backend._clock.now()
            server = await server_time()
            self.assertAlmostEqual(claimed.lease_expires_at, server + 30.0, delta=2.0)
            self.assertAlmostEqual(now, server, delta=2.0)

    async def test_a_step_of_the_local_clock_moves_nothing_even_before_the_next_call(self):
        app = TinyJobs(POSTGRES_URL, prefix=self.prefix)
        self.addAsyncCleanup(app.aclose)

        @app.task(name="noted")
        def noted() -> None:
            return None

        await app.ready()
        for step in (3600.0, -3600.0):
            with skewed(step):
                job = await noted.with_options(delay=60).aenqueue()
            server = await server_time()
            self.assertAlmostEqual(job.run_at, server + 60.0, delta=2.0)
            self.assertAlmostEqual(job.created_at, server, delta=2.0)

    async def test_a_step_while_the_clock_is_read_leaves_no_error_behind(self):
        backend = await self.open()
        original = backend._timed
        stepped = []

        async def stepping():
            reply = await original()
            stepped.append(skewed(3600.0))
            stepped[-1].__enter__()
            return reply

        backend._timed = stepping
        backend._clock.forget()
        try:
            await backend.reap_expired()
            now = backend._clock.now()
        finally:
            for step in stepped:
                step.__exit__(None, None, None)
        backend._timed = original
        self.assertEqual(len(stepped), 1)
        self.assertAlmostEqual(now, await server_time(), delta=1.0)

    async def test_a_slow_reading_does_not_replace_a_good_one(self):
        backend = await self.open()
        original = backend._queries.server_time
        self.slow_readings(backend, 1.0)
        backend._clock.forget()
        await backend.reap_expired()
        backend._queries.server_time = original
        self.assertAlmostEqual(backend._clock.now(), await server_time(), delta=0.3)

    async def test_a_slow_reading_is_not_retried_on_every_call(self):
        backend = await self.open()
        self.slow_readings(backend, 0.6)
        backend._clock.forget()
        await backend.reap_expired()
        reads = self.counted_reads(backend)
        await backend.reap_expired()
        await backend.reap_expired()
        self.assertEqual(reads, [])

    def slow_reads(self, backend) -> list:
        reads: list = []
        original = backend._timed

        async def slow():
            reads.append(1)
            await asyncio.sleep(1.0)
            return await original()

        backend._timed = slow
        return reads

    async def test_an_old_clock_is_read_again_beside_the_call_that_found_it_old(self):
        from tinyjobs.backends.postgres import backend as module
        from tinyjobs.clock import FOLLOW_SECONDS

        backend = await self.open(min_connections=3)
        while backend._idle() < 3:
            await asyncio.sleep(0.05)
        reads = self.slow_reads(backend)
        await backend.reap_expired()
        self.assertEqual(reads, [])
        with later_by(FOLLOW_SECONDS + 1, module):
            started = time.monotonic()
            await backend.reap_expired()
            self.assertLess(time.monotonic() - started, 0.5)
            await asyncio.gather(*backend._sending)
            self.assertFalse(backend._clock.due())
        self.assertEqual(reads, [1])

    async def test_an_old_clock_waits_for_a_spare_connection_before_it_is_read_again(self):
        from tinyjobs.backends.postgres import backend as module
        from tinyjobs.clock import FOLLOW_SECONDS

        backend = await self.open(max_connections=1)
        reads = self.slow_reads(backend)
        with later_by(FOLLOW_SECONDS + 1, module):
            await backend.reap_expired()
            self.assertEqual(reads, [])
        with later_by(2 * FOLLOW_SECONDS + 1, module):
            started = time.monotonic()
            await backend.reap_expired()
            self.assertGreater(time.monotonic() - started, 1.0)
        self.assertEqual(reads, [1])

    async def test_a_stopping_backend_leaves_its_connections_to_the_releases(self):
        from tinyjobs.backends.postgres import backend as module
        from tinyjobs.clock import FOLLOW_SECONDS

        backend = await self.open(min_connections=3)
        while backend._idle() < 3:
            await asyncio.sleep(0.05)
        backend.reserve(self, 0)
        await backend.spare()
        reads = self.slow_reads(backend)
        with later_by(FOLLOW_SECONDS + 1, module):
            await backend.reap_expired()
            self.assertEqual(backend._sending, set())
        self.assertEqual(reads, [])

    async def test_a_forgotten_clock_is_read_before_the_call_goes_on(self):
        backend = await self.open(min_connections=3)
        reads = self.slow_reads(backend)
        backend._clock.forget()
        started = time.monotonic()
        await backend.reap_expired()
        self.assertGreater(time.monotonic() - started, 1.0)
        self.assertEqual(reads, [1])

    async def terminate(self, backend) -> None:
        async with backend._pool.connection() as connection:
            [pid] = (await (await connection.execute("SELECT pg_backend_pid() AS pid")).fetchone()).values()
        await sql("SELECT pg_terminate_backend(%(pid)s)", {"pid": pid})

    async def test_a_lost_connection_reads_the_clock_again(self):
        backend = await self.open(max_connections=1)
        reads = self.counted_reads(backend)
        await self.terminate(backend)
        with self.assertRaises(psycopg.OperationalError):
            await backend.reap_expired()
        reads.clear()
        self.assertEqual(await backend.reap_expired(), 0)
        self.assertEqual(reads, [1])

    async def test_an_exhausted_pool_reads_the_clock_again(self):
        backend = await self.open(max_connections=1, pool_timeout=0.2)
        reads = self.counted_reads(backend)
        async with backend._pool.connection():
            with self.assertRaises(PoolTimeout):
                await backend.reap_expired()
        reads.clear()
        await backend.reap_expired()
        self.assertEqual(reads, [1])

    async def test_a_cancelled_statement_reads_the_clock_again(self):
        await self.open()
        backend = await self.open(statement_timeout=0.1)
        reads = self.counted_reads(backend)
        original = backend._queries.reap
        backend._queries.reap = "SELECT pg_sleep(1) AS reaped"
        with self.assertRaises(errors.QueryCanceled):
            await backend.reap_expired()
        backend._queries.reap = original
        reads.clear()
        await backend.reap_expired()
        self.assertEqual(reads, [1])

    async def test_opening_a_connection_is_not_counted_in_a_reading(self):
        backend = await self.open()
        backend._clock.forget()
        real = psycopg.AsyncConnection.connect.__func__

        async def slowly(cls, *args, **kwargs):
            await asyncio.sleep(0.3)
            return await real(cls, *args, **kwargs)

        with mock.patch.object(psycopg.AsyncConnection, "connect", classmethod(slowly)):
            async with backend._pool.connection():
                await backend.reap_expired()
        self.assertAlmostEqual(backend._clock.now(), await server_time(), delta=0.1)

    async def test_one_clock_cannot_follow_two_servers_whose_times_differ(self):
        from tinyjobs.clock import FollowingClock

        clock = FollowingClock()
        await self.open(clock)
        ahead = "SELECT extract(epoch FROM clock_timestamp())::double precision + 120 AS now"
        with mock.patch("tinyjobs.backends.postgres.queries.READING", ahead):
            other = PostgresBackend.from_url(POSTGRES_URL, prefix=self.prefix, clock=clock)
            self.opened.append(other)
            other._server = lambda: "postgres elsewhere:5432 db other"
            with self.assertRaises(ConfigurationError):
                await other.setup()
                await other.reap_expired()

    async def test_one_clock_follows_one_server_however_its_url_is_spelled(self):
        from tinyjobs.clock import FollowingClock

        clock = FollowingClock()
        await self.open(clock)
        other = await self.open(clock, url=POSTGRES_URL.replace("127.0.0.1", "localhost"))
        reads = self.counted_reads(other)
        clock.forget()
        for _ in range(3):
            await other.reap_expired()
        self.assertEqual(reads, [1])

    async def test_readings_due_at_once_share_one_round_trip(self):
        backend = await self.open()
        reads = self.counted_reads(backend)
        backend._clock.forget()
        await asyncio.gather(*(backend.reap_expired() for _ in range(50)))
        self.assertEqual(reads, [1])

    async def test_cron_fired_by_a_host_behind_is_due_at_its_slot(self):
        app = TinyJobs(POSTGRES_URL, prefix=self.prefix)
        self.addAsyncCleanup(app.aclose)

        @app.task(cron="* * * * *")
        def tick() -> None:
            return None

        backend = await self.open()
        with skewed(-900.0):
            await app.ready()
            await app._scheduling.register()
            [state] = await app.aschedules()
            slot = await server_time() - 1
            await sql(
                f'UPDATE "{self.prefix}_schedules" SET next_run_at = %(slot)s WHERE name = %(name)s',
                {"slot": slot, "name": state.name},
            )
            await app._scheduling.fire_due(60.0)
        [job] = (await app.ajobs()).items
        self.assertAlmostEqual(job.run_at, slot, delta=0.01)
        claimed = await backend.claim(
            worker_id="due", queues=["default"], limit=1, lease_seconds=30.0
        )
        self.assertEqual([found.id for found in claimed], [job.id])

    async def test_jobs_list_newest_first_whichever_host_sent_them(self):
        apps = [TinyJobs(POSTGRES_URL, prefix=self.prefix) for _ in range(2)]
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

    async def test_a_host_still_on_an_old_time_ahead_cannot_reap_a_live_lease(self):
        here = await self.open()
        job = await here.enqueue(make_job(run_at=0.0))
        await here.claim(worker_id="here", queues=["default"], limit=1, lease_seconds=60.0)
        stale = await self.open()
        await self.wrong_by(stale, 120.0)
        self.assertGreater(stale._clock.now() - await server_time(), 100)
        self.assertEqual(await stale.reap_expired(), 0)
        self.assertEqual((await here.get(job.id)).status, JobStatus.RUNNING)

    async def test_a_host_still_on_an_old_time_ahead_runs_no_job_before_it_is_due(self):
        here = await self.open()
        server = await server_time()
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

    async def test_a_host_still_on_an_old_time_ahead_wakes_nobody_for_a_job_not_due(self):
        here = await self.open()
        listener = await psycopg.AsyncConnection.connect(POSTGRES_URL, autocommit=True)
        self.addAsyncCleanup(listener.close)
        await listener.execute(f'LISTEN "{here._channel}"')
        stale = await self.open()
        await self.wrong_by(stale, 120.0)
        await stale.enqueue(make_job(run_at=await server_time() + 60.0))
        heard = [n async for n in listener.notifies(timeout=0.5, stop_after=1)]
        self.assertEqual(heard, [])

    async def test_a_host_still_on_an_old_time_ahead_stamps_reaped_jobs_with_postgres_time(self):
        here = await self.open()
        retried = await here.enqueue(make_job(run_at=0.0, max_attempts=2))
        await here.claim(worker_id="here", queues=["default"], limit=1, lease_seconds=0.2)
        failed = await here.enqueue(make_job(run_at=0.0, max_attempts=1))
        await here.claim(worker_id="here", queues=["default"], limit=1, lease_seconds=0.2)
        await asyncio.sleep(0.5)
        stale = await self.open()
        await self.wrong_by(stale, 120.0)
        self.assertEqual(await stale.reap_expired(), 2)
        server = await server_time()
        self.assertAlmostEqual((await here.get(retried.id)).run_at, server, delta=2.0)
        self.assertAlmostEqual((await here.get(failed.id)).finished_at, server, delta=2.0)
        [lost] = await here.executions(failed.id)
        self.assertAlmostEqual(lost.finished_at, server, delta=2.0)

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

    async def test_a_host_still_on_an_old_time_behind_stamps_leases_from_postgres_time(self):
        behind = await self.open()
        await self.wrong_by(behind, -120.0)
        job = await behind.enqueue(make_job(run_at=0.0))
        [claimed] = await behind.claim(
            worker_id="behind", queues=["default"], limit=1, lease_seconds=60.0
        )
        server = await server_time()
        self.assertGreater(claimed.lease_expires_at, server + 55.0)
        await behind.heartbeat([job.id], 60.0, worker_id="behind")
        renewed = await behind.get(job.id)
        self.assertGreater(renewed.lease_expires_at, server + 55.0)
        here = await self.open()
        self.assertEqual(await here.reap_expired(), 0)

    async def test_a_clock_that_must_be_read_again_is_read_before_a_job_is_built(self):
        app = TinyJobs(POSTGRES_URL, prefix=self.prefix)
        self.addAsyncCleanup(app.aclose)

        @app.task(name="built")
        def built() -> None:
            return None

        await app.ready()
        from tinyjobs.clock import elapsed

        started = elapsed()
        server = await server_time()
        app.clock.follow(server - 30.0, started, started, app.backend._server())
        with skewed(30.0):
            job = await built.aenqueue()
        self.assertAlmostEqual(job.created_at, await server_time(), delta=2.0)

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

        app = TinyJobs(POSTGRES_URL, prefix=self.prefix)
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
        server = await server_time()
        self.assertAlmostEqual(by_number.run_at, server + 60.0, delta=2.0)
        self.assertAlmostEqual(by_datetime.run_at, server + 120.0, delta=2.0)

    async def test_a_retry_at_a_local_time_waits_as_long_as_asked(self):
        from tinyjobs import Retry

        app = TinyJobs(POSTGRES_URL, prefix=self.prefix)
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
        self.assertEqual(stored.status, JobStatus.QUEUED)
        self.assertAlmostEqual(stored.run_at, await server_time() + 30.0, delta=3.0)

    async def test_a_host_fifteen_minutes_ahead_runs_every_job_once_beside_this_one(self):
        await sql(f'CREATE TABLE "{self.prefix}_ran" (value integer, host text)')
        app = TinyJobs(POSTGRES_URL, prefix=self.prefix)

        @app.task(name="mark")
        async def mark(value: int) -> None:
            await asyncio.sleep(1.0)
            await sql(
                f'INSERT INTO "{self.prefix}_ran" VALUES (%(value)s, %(host)s)',
                {"value": value, "host": "here"},
            )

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
                sys.executable, "-c", SKEWED_HOST, POSTGRES_URL, self.prefix, "900",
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
            marked = await sql(f'SELECT value, host FROM "{self.prefix}_ran"')
            self.assertEqual(sorted(value for value, _ in marked), list(range(24)))
            self.assertIn("skewed", {where for _, where in marked})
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
            await app.aclose()


FORK_KEEPS_PARENT = """
import gc, os, sys
from tinyjobs import TinyJobs
app = TinyJobs(sys.argv[1], prefix=sys.argv[2], min_connections=3).start()
app.send("t")
for ending in ("exit", "close", "collect"):
    child = os.fork()
    if child == 0:
        app.counts()
        if ending == "close":
            app.close()
        if ending == "collect":
            del app
            gc.collect()
        sys.exit(0)
    _, status = os.waitpid(child, 0)
    assert os.waitstatus_to_exitcode(status) == 0, ending
    for _ in range(5):
        app.send("t")
stats = app.backend._inner._pool.get_stats()
assert app.counts() == {"queued": 16}, app.counts()
assert stats["connections_num"] == 3 and "returns_bad" not in stats, stats
app.close()
"""


@requires_postgres
class PostgresExitTests(unittest.TestCase):
    def setUp(self) -> None:
        self.prefix = new_prefix()
        self.addCleanup(asyncio.run, drop(self.prefix))

    @contextlib.contextmanager
    def locked(self):
        with psycopg.connect(POSTGRES_URL) as holder:
            holder.execute(f'LOCK TABLE "{self.prefix}_jobs" IN ACCESS EXCLUSIVE MODE')
            yield
            holder.rollback()

    def test_the_cli_exits_within_the_shutdown_timeout_with_outcomes_stuck_on_a_lock(self):
        took = seconds_to_exit(
            POSTGRES_URL,
            prefix=self.prefix,
            seconds=0.6,
            count=4,
            timeout=2.0,
            lock=self.locked,
            settle=0.8,
        )
        self.assertLess(took, 2.0 + PROCESS_EXIT_SECONDS)

    def test_the_cli_exits_a_window_after_a_kept_thread_with_its_outcome_stuck_on_a_lock(self):
        took = seconds_to_exit(
            POSTGRES_URL, prefix=self.prefix, seconds=2.0, count=8, timeout=2.0, lock=self.locked
        )
        self.assertLess(took, 2.0 + 1.0 + PROCESS_EXIT_SECONDS)

    def test_a_zero_shutdown_timeout_records_def_jobs_whose_threads_end(self):
        took = seconds_to_exit(
            POSTGRES_URL,
            prefix=self.prefix,
            seconds=1.5,
            count=3,
            timeout=0.0,
            lock=contextlib.nullcontext,
        )
        with TinyJobs(POSTGRES_URL, prefix=self.prefix) as app:
            statuses = [job.status for job in app.jobs().items]
        self.assertLess(took, 1.5 + 1.25 + PROCESS_EXIT_SECONDS)
        self.assertEqual(statuses, [JobStatus.SUCCESS] * 3)

    def test_a_zero_shutdown_timeout_still_releases_async_jobs(self):
        took = seconds_to_exit(
            POSTGRES_URL,
            prefix=self.prefix,
            seconds=30,
            count=3,
            timeout=0.0,
            lock=contextlib.nullcontext,
            task="nap",
        )
        with TinyJobs(POSTGRES_URL, prefix=self.prefix) as app:
            statuses = [job.status for job in app.jobs().items]
        self.assertLess(took, 1.25 + PROCESS_EXIT_SECONDS)
        self.assertEqual(statuses, [JobStatus.QUEUED] * 3)


@requires_postgres
@unittest.skipUnless(hasattr(os, "fork"), "needs os.fork")
class PostgresForkTests(unittest.IsolatedAsyncioTestCase):
    async def test_forking_an_idle_started_app_raises_no_thread_warning(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        await asyncio.to_thread(fork_without_warning, self, POSTGRES_URL, f"prefix={prefix}")

    async def test_a_child_that_closes_its_copy_leaves_the_parent_sessions_alone(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        child = await asyncio.create_subprocess_exec(
            sys.executable, "-c", FORK_KEEPS_PARENT, POSTGRES_URL, prefix,
            stderr=asyncio.subprocess.PIPE,
        )
        _, errors_out = await asyncio.wait_for(child.communicate(), 60)
        self.assertEqual(child.returncode, 0, errors_out.decode())


@requires_postgres
class PostgresAppTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.prefix = new_prefix()
        self.app = TinyJobs(POSTGRES_URL, prefix=self.prefix)
        await self.app.ready()

    async def asyncTearDown(self) -> None:
        await self.app.aclose()
        await drop(self.prefix)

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

    async def test_a_stop_behind_a_table_lock_returns_within_the_shutdown_timeout(self):
        running = asyncio.Event()

        @self.app.task()
        async def handler():
            running.set()
            await asyncio.sleep(0.3)

        await handler.aenqueue()
        worker = self.app.worker(
            concurrency=1, poll_maximum=0.05, shutdown_timeout=2.0, handle_signals=False
        )
        runner = asyncio.create_task(worker.start())
        await asyncio.wait_for(running.wait(), 15)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            await holder.execute(f'LOCK TABLE "{self.prefix}_jobs" IN ACCESS EXCLUSIVE MODE')
            stopped = time.monotonic()
            worker.stop()
            await asyncio.wait_for(asyncio.shield(runner), 15)
            took = time.monotonic() - stopped
        await asyncio.wait_for(runner, 15)
        self.assertLess(took, 2.0 + 0.15)

    async def test_a_claim_given_up_behind_a_table_lock_hands_its_job_back_when_it_lands(self):
        app = TinyJobs(POSTGRES_URL, prefix=self.prefix, min_connections=1, max_connections=1)
        self.addAsyncCleanup(app.aclose)
        await app.ready()

        @app.task(max_attempts=1)
        async def handler():
            return None

        job = await handler.aenqueue()
        worker = app.worker(
            concurrency=1,
            poll_maximum=0.05,
            shutdown_timeout=1.0,
            reap_interval=3600,
            handle_signals=False,
        )
        release_held = PostgresBackend.release_held

        with psycopg.Connection.connect(POSTGRES_URL) as holder:

            async def locking_after(backend, tasks, queues=None):
                released = await release_held(backend, tasks, queues)
                holder.execute(f'LOCK TABLE "{self.prefix}_jobs" IN ACCESS EXCLUSIVE MODE')
                return released

            with mock.patch.object(PostgresBackend, "release_held", locking_after):
                runner = asyncio.create_task(worker.start())
                waited = time.monotonic() + 10
                while time.monotonic() < waited and not await sql(
                    "SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
                    "AND datname = current_database() AND query LIKE '%levels%'"
                ):
                    await asyncio.sleep(0.05)
            with self.assertLogs("tinyjobs.worker", "WARNING"):
                worker.stop()
                await asyncio.wait_for(runner, timeout=15)
            reading = asyncio.ensure_future(app.aget(job.id))
            await asyncio.sleep(0.3)
        await asyncio.wait_for(reading, 10)
        deadline = time.monotonic() + 10
        stored = await app.aget(job.id)
        while stored.status is not JobStatus.QUEUED and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
            stored = await app.aget(job.id)
        self.assertEqual((stored.status, stored.attempts), (JobStatus.QUEUED, 0))

    async def test_a_worker_runs_jobs_and_retries_against_postgres(self):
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

    async def test_the_worker_fires_cron_against_postgres(self):
        ran = []

        @self.app.task(cron="* * * * *")
        def tick():
            ran.append(1)

        await self.app._scheduling.register()
        state = (await self.app.aschedules())[0]
        await sql(
            f'UPDATE "{self.prefix}_schedules" SET next_run_at = %(at)s WHERE name = %(name)s',
            {"at": time.time() - 1, "name": state.name},
        )
        worker = self.app.worker(concurrency=2, poll_maximum=0.05)
        runner = asyncio.create_task(worker.start())
        deadline = time.monotonic() + 10
        while not ran and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        worker.stop()
        await asyncio.wait_for(runner, timeout=10)
        self.assertEqual(ran, [1])

    async def test_check_and_stats_work_against_postgres(self):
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

    async def test_the_audit_reads_the_server_settings(self):
        from tinyjobs.backends.postgres.audit import audit

        [[commit, fsync, standby, default_commit]] = await sql(
            "SELECT current_setting('synchronous_commit'), current_setting('fsync'), "
            "pg_is_in_recovery(), "
            "(SELECT reset_val FROM pg_settings WHERE name = 'synchronous_commit')"
        )
        forced = "on" if commit == "off" else commit
        self.assertEqual(
            await self.app.backend.audit(),
            audit(forced, fsync, standby, False, default_commit),
        )
        self.assertIn(commit, ("on", "off", "local", "remote_write", "remote_apply"))
        self.assertIn(fsync, ("on", "off"))
        self.assertFalse(standby)

    async def test_a_burst_larger_than_the_pool_waits_instead_of_failing(self):
        small = TinyJobs(POSTGRES_URL, prefix=self.prefix, max_connections=4)

        @small.task
        async def noop(value):
            return value

        try:
            jobs = await asyncio.gather(*(noop.aenqueue(n) for n in range(200)))
            self.assertEqual(len({job.id for job in jobs}), 200)
        finally:
            await small.aclose()

    async def test_a_connection_option_still_reaches_the_connection(self):
        named = TinyJobs(POSTGRES_URL, prefix=self.prefix, application_name="tinyjobs-probe")

        async def name() -> str:
            async with named.backend._connection() as connection:
                row = await (await connection.execute("SHOW application_name")).fetchone()
                return row["application_name"]

        try:
            await named.ready()
            self.assertEqual(await on_backend_loop(named, name()), "tinyjobs-probe")
        finally:
            await named.aclose()

    async def test_an_exhausted_pool_gives_up_after_its_timeout(self):
        small = TinyJobs(
            POSTGRES_URL, prefix=self.prefix, max_connections=1, pool_timeout=0.2
        )

        @small.task
        async def noop():
            return None

        await small.ready()

        async def hold() -> None:
            async with small.backend._pool.connection():
                await asyncio.sleep(1)

        holding = asyncio.create_task(on_backend_loop(small, hold()))
        try:
            await asyncio.sleep(0.1)
            with self.assertRaises(PoolTimeout):
                await noop.aenqueue()
        finally:
            await holding
            await small.aclose()

    async def test_two_prefixes_on_one_database_do_not_see_each_other(self):
        other_prefix = new_prefix()
        other = TinyJobs(POSTGRES_URL, prefix=other_prefix)
        await other.ready()
        try:
            await self.app.asend("a.task")
            self.assertEqual(len((await other.ajobs()).items), 0)
        finally:
            await other.aclose()
            await drop(other_prefix)

    async def idle_worker(self, app, **options):
        ran: list[float] = []

        @app.task(name="timed")
        def timed() -> None:
            ran.append(time.monotonic())

        worker = app.worker(concurrency=2, scheduler=False, **options)
        runner = asyncio.create_task(worker.start())
        self.addAsyncCleanup(self.stopped, worker, runner)
        await asyncio.sleep(0.5)
        return ran

    async def stopped(self, worker, runner) -> None:
        worker.stop()
        await asyncio.wait_for(runner, timeout=10)

    async def latency(self, app, ran: list[float]) -> float:
        sent = time.monotonic()
        await app.asend("timed")
        deadline = sent + 10
        while not ran:
            self.assertLess(time.monotonic(), deadline)
            await asyncio.sleep(0.005)
        return ran.pop() - sent

    async def test_an_idle_worker_starts_a_new_job_long_before_its_next_poll(self):
        ran = await self.idle_worker(self.app, poll_minimum=5.0, poll_maximum=5.0)
        for _ in range(3):
            self.assertLess(await self.latency(self.app, ran), 0.3)
            await asyncio.sleep(0.2)

    async def test_an_idle_worker_without_notifications_still_polls(self):
        quiet = TinyJobs(POSTGRES_URL, prefix=self.prefix, notify=False)
        self.addAsyncCleanup(quiet.aclose)
        ran = await self.idle_worker(quiet, poll_minimum=0.05, poll_maximum=0.1)
        self.assertLess(await self.latency(quiet, ran), 1.0)

    async def test_a_worker_keeps_waking_after_its_listening_connection_drops(self):
        ran = await self.idle_worker(self.app, poll_minimum=5.0, poll_maximum=5.0)
        query = "SELECT pid FROM pg_stat_activity WHERE query LIKE 'LISTEN %%' AND query LIKE %(channel)s"
        channel = f"%{self.app.backend._channel}%"
        [(pid,)] = await sql(query, {"channel": channel})
        inner = self.app.backend._inner
        heard: list[str | None] = []
        hear = inner._hear
        inner._hear = lambda queue: (heard.append(queue), hear(queue))[1]
        await sql("SELECT pg_terminate_backend(%(pid)s)", {"pid": pid})
        await asyncio.sleep(2.5)
        self.assertNotEqual(await sql(query, {"channel": channel}), [(pid,)])
        self.assertEqual(heard.count(None), 1)
        self.assertLess(await self.latency(self.app, ran), 0.3)

    async def test_a_listener_reaching_a_server_that_never_answers_tries_again(self):
        accepted: list[asyncio.StreamWriter] = []
        server = await asyncio.start_server(
            lambda reader, writer: accepted.append(writer), "127.0.0.1", 0
        )
        port = server.sockets[0].getsockname()[1]
        backend = PostgresBackend.from_url(
            f"postgresql://nobody@127.0.0.1:{port}/nothing", pool_timeout=1.0
        )
        listening = asyncio.create_task(backend._listen())
        try:
            for _ in range(80):
                if len(accepted) >= 2:
                    break
                await asyncio.sleep(0.1)
            self.assertGreaterEqual(len(accepted), 2)
        finally:
            listening.cancel()
            with suppress(asyncio.CancelledError):
                await listening
            for writer in accepted:
                writer.close()
            server.close()
            await server.wait_closed()

    async def test_a_server_that_stops_answering_fails_a_pooled_call_instead_of_hanging(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        with (
            mock.patch.object(postgres_backend, "SILENCE_SECONDS", 0.5),
            mock.patch.object(postgres_backend, "PROBE_SECONDS", 0.5),
            mock.patch.object(postgres_backend, "IN_TRANSIT_SECONDS", 1.0),
        ):
            async with stalling_proxy() as (url, frozen):
                backend = PostgresBackend.from_url(url, prefix=prefix)
                self.addAsyncCleanup(backend.close)
                await backend.setup()
                job = await self.claimed_on(backend)
                frozen.set()
                started = time.monotonic()
                with self.assertRaisesRegex(psycopg.OperationalError, "did not answer"):
                    await asyncio.wait_for(backend.complete(job, None), 20)
                self.assertLess(time.monotonic() - started, 5)
                frozen.clear()
                self.assertTrue(await backend.complete(job, None))

    async def test_a_call_cancelled_while_the_server_stalls_gives_up_its_connection(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        with mock.patch.object(postgres_backend, "CANCEL_SECONDS", 0.5):
            async with stalling_proxy() as (url, frozen):
                backend = PostgresBackend.from_url(url, prefix=prefix)
                self.addAsyncCleanup(backend.close)
                await backend.setup()
                job = await self.claimed_on(backend)
                frozen.set()
                completing = asyncio.create_task(backend.complete(job, None))
                await asyncio.sleep(0.3)
                completing.cancel()
                started = time.monotonic()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(completing, 20)
                self.assertLess(time.monotonic() - started, 5)
                frozen.clear()
                self.assertTrue(await backend.complete(job, None))

    async def test_a_commit_the_server_is_still_making_is_waited_for(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        with mock.patch.object(postgres_backend, "SILENCE_SECONDS", 0.3):
            first = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
            self.addAsyncCleanup(first.close)
            await first.setup()
            backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix, statement_timeout=0.2)
            self.addAsyncCleanup(backend.close)
            await backend.setup()
            await sql(
                f'CREATE FUNCTION "{prefix}_slow"() RETURNS trigger LANGUAGE plpgsql AS '
                "$$ BEGIN PERFORM pg_sleep(1.5); RETURN NULL; END $$"
            )
            self.addAsyncCleanup(sql, f'DROP FUNCTION IF EXISTS "{prefix}_slow"() CASCADE')
            await sql(
                f'CREATE CONSTRAINT TRIGGER slow AFTER INSERT ON "{prefix}_jobs" '
                f'DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION "{prefix}_slow"()'
            )
            started = time.monotonic()
            job = await backend.enqueue(make_job())
            self.assertGreater(time.monotonic() - started, 1.5)
            self.assertEqual(await sql(f'SELECT id FROM "{prefix}_jobs"'), [(job.id,)])

    async def test_a_payload_slower_to_arrive_than_the_silence_is_still_claimed(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        with (
            mock.patch.object(postgres_backend, "SILENCE_SECONDS", 0.3, create=True),
            mock.patch.object(postgres_backend, "ANSWER_MARGIN_SECONDS", 0.3, create=True),
        ):
            direct = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
            self.addAsyncCleanup(direct.close)
            await direct.setup()
            await direct.enqueue(make_job(payload=b"x" * 1_000_000))
            async with stalling_proxy(rate=500_000) as (url, _):
                backend = PostgresBackend.from_url(url, prefix=prefix, statement_timeout=0.5)
                self.addAsyncCleanup(backend.close)
                await backend.setup()
                started = time.monotonic()
                [job] = await backend.claim(
                    worker_id="w", queues=["default"], limit=1, lease_seconds=30.0
                )
                self.assertGreater(time.monotonic() - started, 0.8)
                self.assertEqual(len(job.payload), 1_000_000)

    async def test_an_upload_slower_than_the_silence_is_still_stored(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        with (
            mock.patch.object(postgres_backend, "SILENCE_SECONDS", 0.3, create=True),
            mock.patch.object(postgres_backend, "ANSWER_MARGIN_SECONDS", 0.3, create=True),
        ):
            async with stalling_proxy(rate=500_000) as (url, _):
                backend = PostgresBackend.from_url(
                    url, prefix=prefix, statement_timeout=0.5, prepare_threshold=0
                )
                self.addAsyncCleanup(backend.close)
                await backend.setup()
                started = time.monotonic()
                job = await backend.enqueue(make_job(payload=b"x" * 1_000_000))
                self.assertGreater(time.monotonic() - started, 0.8)
        self.assertEqual(
            await sql(
                f'SELECT length(payload) FROM "{prefix}_jobs" WHERE id = %(id)s', {"id": job.id}
            ),
            [(1_000_000,)],
        )

    async def test_an_answer_lost_on_its_way_back_fails_the_call_and_ends_its_backend(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        probed: list[int] = []
        working = PostgresBackend._working

        async def watched(
            backend: PostgresBackend, pid: int, born, quiet: float, patience: float
        ) -> bool:
            probed.append(pid)
            return await working(backend, pid, born, quiet, patience)

        with (
            mock.patch.object(postgres_backend, "SILENCE_SECONDS", 0.3),
            mock.patch.object(postgres_backend, "IN_TRANSIT_SECONDS", 1.0),
            mock.patch.object(PostgresBackend, "_working", watched),
        ):
            async with muting_proxy() as (url, mute):
                backend = PostgresBackend.from_url(url, prefix=prefix)
                self.addAsyncCleanup(backend.close)
                await backend.setup()
                job = await self.claimed_on(backend)
                mute()
                started = time.monotonic()
                with self.assertRaises(psycopg.OperationalError):
                    await asyncio.wait_for(backend.complete(job, None), 10)
                self.assertLess(time.monotonic() - started, 5)
                self.assertEqual(
                    await sql(
                        "SELECT pid FROM pg_stat_activity WHERE pid = ANY(%(pids)s)",
                        {"pids": probed},
                    ),
                    [],
                )
        self.assertEqual(
            await sql(f'SELECT status FROM "{prefix}_jobs" WHERE id = %(id)s', {"id": job.id}),
            [("success",)],
        )

    async def test_a_claim_whose_answer_never_arrived_hands_its_jobs_back(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        with (
            mock.patch.object(postgres_backend, "SILENCE_SECONDS", 0.3),
            mock.patch.object(postgres_backend, "PROBE_SECONDS", 0.5),
            mock.patch.object(postgres_backend, "IN_TRANSIT_SECONDS", 1.0),
        ):
            async with stalling_proxy() as (url, frozen):
                backend = PostgresBackend.from_url(url, prefix=prefix)
                self.addAsyncCleanup(backend.close)
                await backend.setup()
                stored = await backend.enqueue(make_job())
                await sql(
                    f'CREATE FUNCTION "{prefix}_slow"() RETURNS trigger LANGUAGE plpgsql AS '
                    "$$ BEGIN PERFORM pg_sleep(1); RETURN NULL; END $$"
                )
                self.addAsyncCleanup(sql, f'DROP FUNCTION IF EXISTS "{prefix}_slow"() CASCADE')
                await sql(
                    f'CREATE CONSTRAINT TRIGGER slow AFTER INSERT ON "{prefix}_executions" '
                    f'DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION "{prefix}_slow"()'
                )
                claiming = asyncio.create_task(
                    backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=60.0)
                )
                await asyncio.sleep(0.4)
                frozen.set()
                with self.assertRaises(psycopg.OperationalError):
                    await asyncio.wait_for(claiming, 10)
                await asyncio.sleep(1)
                self.assertEqual(
                    await sql(f'SELECT status, worker_id FROM "{prefix}_jobs"'), [("running", "w")]
                )
                frozen.clear()
                [job] = await backend.claim(
                    worker_id="w", queues=["default"], limit=1, lease_seconds=60.0
                )
        self.assertEqual((job.id, job.attempts), (stored.id, 1))
        self.assertEqual(
            await sql(f'SELECT count(*) FROM "{prefix}_executions" WHERE status = \'running\''),
            [(1,)],
        )

    async def test_a_long_statement_outlives_probes_that_cannot_connect(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        with (
            mock.patch.object(postgres_backend, "SILENCE_SECONDS", 0.3),
            mock.patch.object(postgres_backend, "PROBE_SECONDS", 0.3),
        ):
            async with parking_proxy(admit=1) as (url, _):
                backend = PostgresBackend.from_url(
                    url,
                    prefix=prefix,
                    statement_timeout=None,
                    min_connections=1,
                    max_connections=1,
                    notify=False,
                )
                self.addAsyncCleanup(backend.close)
                await backend.setup()
                started = time.monotonic()
                await asyncio.wait_for(
                    backend._rows("SELECT pg_catalog.pg_sleep(1.5) AS slept", {}), 10
                )
                self.assertGreater(time.monotonic() - started, 1.5)

    async def test_a_claim_whose_answer_is_lost_gives_up_within_half_its_lease(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        async with muting_proxy() as (url, mute):
            backend = PostgresBackend.from_url(url, prefix=prefix)
            self.addAsyncCleanup(backend.close)
            await backend.setup()
            stored = await backend.enqueue(make_job())
            await sql(
                f'CREATE FUNCTION "{prefix}_slow"() RETURNS trigger LANGUAGE plpgsql AS '
                "$$ BEGIN PERFORM pg_sleep(0.5); RETURN NULL; END $$"
            )
            self.addAsyncCleanup(sql, f'DROP FUNCTION IF EXISTS "{prefix}_slow"() CASCADE')
            await sql(
                f'CREATE CONSTRAINT TRIGGER slow AFTER INSERT ON "{prefix}_executions" '
                f'DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION "{prefix}_slow"()'
            )
            started = time.monotonic()
            claiming = asyncio.create_task(
                backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=6.0)
            )
            await asyncio.sleep(0.2)
            mute()
            with self.assertRaises(psycopg.OperationalError):
                await asyncio.wait_for(claiming, 10)
            self.assertLess(time.monotonic() - started, 4.5)
            await sql(f'DROP TRIGGER slow ON "{prefix}_executions"')
            [job] = await backend.claim(
                worker_id="w", queues=["default"], limit=1, lease_seconds=6.0
            )
        self.assertEqual((job.id, job.attempts), (stored.id, 1))

    async def session_role(self) -> tuple[str, str]:
        owner = f"tinyjobs_test_{uuid.uuid4().hex[:12]}"
        login = f"tinyjobs_test_{uuid.uuid4().hex[:12]}"
        await sql(f'CREATE ROLE "{owner}"')
        self.addAsyncCleanup(sql, f'DROP ROLE "{owner}"')
        await sql(f"CREATE ROLE \"{login}\" LOGIN PASSWORD 'tinyjobs' IN ROLE \"{owner}\"")
        self.addAsyncCleanup(sql, f'DROP ROLE "{login}"')
        self.addAsyncCleanup(sql, f'DROP OWNED BY "{owner}" CASCADE')
        await sql(f'GRANT CREATE ON SCHEMA public TO "{owner}"')
        return login, owner

    async def test_the_watch_sees_its_backend_under_a_role_set_at_login(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        login, owner = await self.session_role()
        probed: list[int] = []
        working = PostgresBackend._working

        async def watched(
            backend: PostgresBackend, pid: int, born, quiet: float, patience: float
        ) -> bool:
            probed.append(pid)
            return await working(backend, pid, born, quiet, patience)

        with (
            mock.patch.object(postgres_backend, "SILENCE_SECONDS", 0.3),
            mock.patch.object(postgres_backend, "IN_TRANSIT_SECONDS", 1.0),
            mock.patch.object(PostgresBackend, "_working", watched),
        ):
            async with muting_proxy() as (url, mute):
                backend = PostgresBackend.from_url(
                    signed_in_as(url, login), prefix=prefix, options=f"-c role={owner}"
                )
                self.addAsyncCleanup(backend.close)
                await backend.setup()
                job = await self.claimed_on(backend)
                mute()
                started = time.monotonic()
                with self.assertRaises(psycopg.OperationalError):
                    await asyncio.wait_for(backend.complete(job, None), 10)
                self.assertGreater(time.monotonic() - started, 1.0)
                self.assertLess(time.monotonic() - started, 5)
                self.assertTrue(probed)
                self.assertEqual(
                    await sql(
                        "SELECT pid FROM pg_stat_activity WHERE pid = ANY(%(pids)s)",
                        {"pids": probed},
                    ),
                    [],
                )

    async def test_a_lost_claim_under_a_role_set_at_login_is_handed_back_once_it_ends(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        login, owner = await self.session_role()
        with (
            mock.patch.object(postgres_backend, "SILENCE_SECONDS", 0.3),
            mock.patch.object(postgres_backend, "PROBE_SECONDS", 0.5),
            mock.patch.object(postgres_backend, "IN_TRANSIT_SECONDS", 1.0),
        ):
            async with stalling_proxy() as (url, frozen):
                backend = PostgresBackend.from_url(
                    signed_in_as(url, login), prefix=prefix, options=f"-c role={owner}"
                )
                self.addAsyncCleanup(backend.close)
                await backend.setup()
                stored = await backend.enqueue(make_job())
                await as_role(
                    owner,
                    f'CREATE SEQUENCE "{prefix}_slept"',
                    f'CREATE FUNCTION "{prefix}_slow"() RETURNS trigger LANGUAGE plpgsql AS '
                    f"$$ BEGIN IF pg_catalog.nextval('public.\"{prefix}_slept\"') = 1 THEN "
                    "PERFORM pg_catalog.pg_sleep(3); END IF; RETURN NULL; END $$",
                    f'CREATE CONSTRAINT TRIGGER slow AFTER INSERT ON "{prefix}_executions" '
                    f'DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION "{prefix}_slow"()',
                )
                claiming = asyncio.create_task(
                    backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=60.0)
                )
                await asyncio.sleep(0.4)
                frozen.set()
                with self.assertRaises(psycopg.OperationalError):
                    await asyncio.wait_for(claiming, 10)
                frozen.clear()
                self.assertEqual(len(backend._ghosts), 1)
                job = await self.claim_until_taken(backend, 10)
        self.assertEqual((job.id, job.attempts), (stored.id, 1))

    async def own_backend(self, connection) -> tuple[int, object]:
        row = await (
            await connection.execute(
                "SELECT pid, backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()"
            )
        ).fetchone()
        return row[0], row[1]

    async def claim_until_taken(self, backend: PostgresBackend, seconds: float):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            jobs = await backend.claim(
                worker_id="w", queues=["default"], limit=1, lease_seconds=60.0
            )
            if jobs:
                return jobs[0]
            await asyncio.sleep(0.1)
        self.fail("the job never came back")

    async def haunted(self, backend: PostgresBackend, connection) -> tuple[str, dict]:
        query, parameters = backend._claiming(await backend._now(), ["default"], "w", 1, 60.0)
        backend._ghosts[parameters["token"]] = postgres_backend._Ghost(
            "w", parameters["token"], await self.own_backend(connection), 60.0
        )
        return query, parameters

    async def jobs(self, prefix: str) -> list[tuple]:
        return await sql(f'SELECT status, attempts, worker_id FROM "{prefix}_jobs" ORDER BY id')

    async def slow_claims(self, prefix: str, seconds: float) -> None:
        await sql(f'CREATE SEQUENCE "{prefix}_slept"')
        self.addAsyncCleanup(sql, f'DROP SEQUENCE IF EXISTS "{prefix}_slept"')
        await sql(
            f'CREATE FUNCTION "{prefix}_slow"() RETURNS trigger LANGUAGE plpgsql AS '
            f"$$ BEGIN IF pg_catalog.nextval('public.\"{prefix}_slept\"') = 1 THEN "
            f"PERFORM pg_catalog.pg_sleep({seconds}); END IF; RETURN NEW; END $$"
        )
        self.addAsyncCleanup(sql, f'DROP FUNCTION IF EXISTS "{prefix}_slow"() CASCADE')
        await sql(
            f'CREATE TRIGGER slow BEFORE INSERT ON "{prefix}_executions" '
            f'FOR EACH ROW EXECUTE FUNCTION "{prefix}_slow"()'
        )

    async def test_a_claim_cancelled_twice_before_it_arrives_is_handed_back_once_it_lands(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        async with gating_proxy() as (url, hold, release):
            backend = PostgresBackend.from_url(url, prefix=prefix, max_connections=2)
            self.addAsyncCleanup(backend.close)
            await backend.setup()
            stored = await backend.enqueue(make_job())
            hold()
            claiming = asyncio.create_task(
                backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=6.0)
            )
            await asyncio.sleep(0.5)
            claiming.cancel()
            await asyncio.sleep(1.0)
            claiming.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await claiming
            self.assertEqual(len(backend._ghosts), 1)
            release()
            job = await self.claim_until_taken(backend, 10)
        self.assertEqual((job.id, job.attempts), (stored.id, 1))

    async def test_a_ghost_still_running_is_ended_before_it_takes_its_jobs(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        stored = await backend.enqueue(make_job(max_attempts=1))
        await self.slow_claims(prefix, 30)
        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, autocommit=True
        ) as lost:
            query, parameters = await self.haunted(backend, lost)
            claiming = asyncio.create_task(lost.execute(query, parameters))
            await asyncio.sleep(0.5)
            started = time.monotonic()
            await backend._exorcise()
            self.assertLess(time.monotonic() - started, 2)
            with self.assertRaises(psycopg.OperationalError):
                await claiming
        self.assertEqual(backend._ghosts, {})
        self.assertEqual(await self.jobs(prefix), [("queued", 0, None)])
        await sql(f'DROP TRIGGER slow ON "{prefix}_executions"')
        [job] = await backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=60)
        self.assertEqual((job.id, job.attempts), (stored.id, 1))

    async def test_a_ghost_on_an_untracked_backend_is_handed_back_and_laid(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        stored = await backend.enqueue(make_job())
        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, autocommit=True, options="-c track_activities=off"
        ) as lost:
            query, parameters = await self.haunted(backend, lost)
            self.assertEqual(len(await (await lost.execute(query, parameters)).fetchall()), 1)
            await backend._exorcise()
            self.assertEqual(backend._ghosts, {})
        [job] = await backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=60)
        self.assertEqual((job.id, job.attempts), (stored.id, 1))

    async def test_a_ghost_of_a_limited_claim_gives_back_the_room_it_took(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        stored = await backend.enqueue(make_job())
        limits = {"tests.noop": Limit(concurrency=1)}
        await backend._ensure_limits(limits)
        running = f'SELECT running FROM "{prefix}_limits"'
        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, autocommit=True, options="-c track_activities=off"
        ) as lost:
            query, parameters = backend._claiming(
                await backend._now(), ["default"], "w", 1, 60.0, limits
            )
            backend._ghosts[parameters["token"]] = postgres_backend._Ghost(
                "w", parameters["token"], await self.own_backend(lost), 60.0
            )
            self.assertEqual(len(await (await lost.execute(query, parameters)).fetchall()), 1)
            self.assertEqual(await sql(running), [(1,)])
            await backend._exorcise()
            self.assertEqual(backend._ghosts, {})
        self.assertEqual(await sql(running), [(0,)])
        [job] = await backend.claim(
            worker_id="w", queues=["default"], limit=1, lease_seconds=60, limits=limits
        )
        self.assertEqual((job.id, job.attempts), (stored.id, 1))

    async def test_a_ghost_landing_after_its_backend_moved_on_is_still_handed_back(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        stored = await backend.enqueue(make_job())
        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, autocommit=True
        ) as lost:
            query, parameters = await self.haunted(backend, lost)
            await backend._exorcise()
            await lost.execute("BEGIN")
            await lost.execute("SELECT 1")
            other = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
            self.addAsyncCleanup(other.close)
            await other.setup()
            await backend._exorcise()
            self.assertEqual(len(backend._ghosts), 1)
            self.assertEqual(len(await (await lost.execute(query, parameters)).fetchall()), 1)
            await lost.execute("COMMIT")
            await backend._exorcise()
            self.assertEqual(await self.jobs(prefix), [("queued", 0, None)])
            self.assertEqual(backend._ghosts, {})
        [job] = await backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=60)
        self.assertEqual((job.id, job.attempts), (stored.id, 1))

    async def test_a_ghost_whose_backend_went_back_to_work_is_laid(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix, notify=False)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, autocommit=True
        ) as pooled:
            await self.haunted(backend, pooled)
            await backend._exorcise()
            await backend._exorcise()
            self.assertEqual(len(backend._ghosts), 1)
            self.assertEqual(await (await pooled.execute("SELECT 1")).fetchone(), (1,))
            await backend._exorcise()
            self.assertEqual(backend._ghosts, {})
            self.assertEqual(await (await pooled.execute("SELECT 1")).fetchone(), (1,))

    async def test_a_ghost_whose_backend_sits_idle_costs_no_waits(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix, notify=False)
        await backend.setup()
        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, autocommit=True
        ) as parted:
            await self.haunted(backend, parted)
            await backend._exorcise()
            self.assertEqual(len(backend._ghosts), 1)
            started = time.monotonic()
            await backend.wait_for_jobs(worker_id="w", queues=["default"], timeout=2.5)
            self.assertGreater(time.monotonic() - started, 2.4)
            swept = backend._swept
            await backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=60)
            self.assertEqual(backend._swept, swept)
            started = time.monotonic()
            await backend.close()
            self.assertLess(time.monotonic() - started, 1)
            self.assertEqual(await (await parted.execute("SELECT 1")).fetchone(), (1,))

    async def test_a_ghost_on_a_backend_serving_someone_else_never_waits_for_it(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        stored = await backend.enqueue(make_job())
        async with (
            await psycopg.AsyncConnection.connect(POSTGRES_URL, autocommit=True) as old,
            await psycopg.AsyncConnection.connect(POSTGRES_URL, autocommit=True) as reused,
        ):
            await old.execute("BEGIN")
            await old.execute("SELECT pg_current_xact_id()")
            query, parameters = await self.haunted(backend, reused)
            self.assertEqual(len(await (await reused.execute(query, parameters)).fetchall()), 1)
            busy = asyncio.create_task(reused.execute("SELECT pg_sleep(1.5)"))
            await asyncio.sleep(0.3)
            started = time.monotonic()
            await backend._exorcise()
            self.assertLess(time.monotonic() - started, 1.0)
            self.assertEqual(await self.jobs(prefix), [("queued", 0, None)])
            self.assertEqual(backend._ghosts, {})
            await busy
            await old.execute("ROLLBACK")
        [job] = await backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=60)
        self.assertEqual((job.id, job.attempts), (stored.id, 1))

    async def test_a_ghost_never_touches_other_claims_of_its_worker(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        await backend.enqueue_many([make_job(), make_job()])
        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, autocommit=True
        ) as lost:
            await self.haunted(backend, lost)
            [kept] = await backend.claim(
                worker_id="w", queues=["default"], limit=1, lease_seconds=60
            )
            await backend._exorcise()
            other = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
            self.addAsyncCleanup(other.close)
            await other.setup()
            [theirs] = await other.claim(
                worker_id="w", queues=["default"], limit=1, lease_seconds=60
            )
            await backend._exorcise()
        self.assertEqual(
            sorted(await sql(f'SELECT id, status FROM "{prefix}_jobs"')),
            sorted([(kept.id, "running"), (theirs.id, "running")]),
        )

    async def test_ghosts_are_swept_at_most_once_a_second_and_never_without_one(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix, notify=False)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        swept: list[float] = []
        exorcise = backend._exorcise

        async def counted() -> None:
            swept.append(time.monotonic())
            await exorcise()

        backend._exorcise = counted
        for _ in range(3):
            await backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=60)
        self.assertEqual(swept, [])
        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, autocommit=True
        ) as lost:
            await self.haunted(backend, lost)
            busy = asyncio.create_task(lost.execute("SELECT pg_sleep(4)"))
            self.addAsyncCleanup(asyncio.wait, [busy])
            await asyncio.sleep(0.2)
            backend._swept = float("-inf")
            for _ in range(3):
                await backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=60)
            self.assertEqual(len(swept), 1)
            started = time.monotonic()
            await backend.wait_for_jobs(worker_id="w", queues=["default"], timeout=10)
            self.assertGreater(time.monotonic() - started, 0.9)
            self.assertLess(time.monotonic() - started, 2)
            await backend.heartbeat(["missing"], 60, worker_id="w")
            self.assertEqual(len(swept), 2)

    async def test_a_ghost_whose_backend_is_gone_is_dropped_after_one_last_sweep(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        await backend.enqueue(make_job())
        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, autocommit=True
        ) as gone:
            query, parameters = await self.haunted(backend, gone)
            self.assertEqual(len(await (await gone.execute(query, parameters)).fetchall()), 1)
            pid = gone.info.backend_pid
        while await sql("SELECT 1 FROM pg_stat_activity WHERE pid = %(pid)s", {"pid": pid}):
            await asyncio.sleep(0.05)
        await backend._exorcise()
        self.assertEqual(backend._ghosts, {})
        self.assertEqual(await self.jobs(prefix), [("queued", 0, None)])

    async def test_a_ghost_whose_pid_was_reused_is_dropped_under_a_role_set_at_login(self):
        from datetime import timedelta

        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        login, owner = await self.session_role()
        url = signed_in_as(POSTGRES_URL, login)
        backend = PostgresBackend.from_url(url, prefix=prefix, options=f"-c role={owner}")
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        async with await psycopg.AsyncConnection.connect(url, autocommit=True) as reused:
            pid, born = await self.own_backend(reused)
            backend._ghosts["ab" * 16] = postgres_backend._Ghost(
                "w", "ab" * 16, (pid, born - timedelta(hours=1)), 60.0
            )
            await backend._exorcise()
            self.assertEqual(backend._ghosts, {})
            self.assertEqual(await (await reused.execute("SELECT 1")).fetchone(), (1,))

    async def test_a_ghost_on_a_backend_of_another_role_is_laid(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        login, owner = await self.session_role()
        backend = PostgresBackend.from_url(
            signed_in_as(POSTGRES_URL, login), prefix=prefix, options=f"-c role={owner}"
        )
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, autocommit=True
        ) as stranger:
            backend._ghosts["ab" * 16] = postgres_backend._Ghost(
                "w", "ab" * 16, await self.own_backend(stranger), 60.0
            )
            await backend._exorcise()
            self.assertEqual(backend._ghosts, {})
            self.assertEqual(await (await stranger.execute("SELECT 1")).fetchone(), (1,))

    async def test_closing_ends_a_ghost_still_running_so_it_takes_nothing(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        await backend.setup()
        await backend.enqueue(make_job(max_attempts=1))
        await self.slow_claims(prefix, 8)
        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, autocommit=True
        ) as lost:
            query, parameters = await self.haunted(backend, lost)
            claiming = asyncio.create_task(lost.execute(query, parameters))
            await asyncio.sleep(0.3)
            started = time.monotonic()
            await backend.close()
            self.assertLess(time.monotonic() - started, 3)
            with self.assertRaises(psycopg.OperationalError):
                await claiming
        self.assertEqual(await self.jobs(prefix), [("queued", 0, None)])
        self.assertEqual(await sql(f'SELECT count(*) FROM "{prefix}_executions"'), [(0,)])

    async def test_sweeps_never_overlap(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix, notify=False)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        await backend.enqueue(make_job())
        parked, go = asyncio.Event(), asyncio.Event()
        real = postgres_backend._fetch

        async def fetch(connection, query, parameters):
            if query is backend._queries.unclaim and not parked.is_set():
                parked.set()
                await go.wait()
            return await real(connection, query, parameters)

        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, autocommit=True
        ) as lost:
            query, parameters = await self.haunted(backend, lost)
            with mock.patch.object(postgres_backend, "_fetch", fetch):
                first = asyncio.create_task(backend._exorcise())
                await parked.wait()
                await lost.execute("BEGIN")
                await lost.execute("SELECT 1")
                backend._swept = float("-inf")
                await asyncio.wait_for(backend._haunted(), 1)
                second = asyncio.create_task(backend._exorcise())
                await asyncio.sleep(0.3)
                self.assertFalse(second.done())
                go.set()
                await first
                await second
            self.assertEqual(len(backend._ghosts), 1)
            self.assertEqual(len(await (await lost.execute(query, parameters)).fetchall()), 1)
            await lost.execute("COMMIT")
            await backend._exorcise()
        self.assertEqual(await self.jobs(prefix), [("queued", 0, None)])
        self.assertEqual(backend._ghosts, {})

    async def unendable(self) -> str:
        name = f"tinyjobs_test_{uuid.uuid4().hex[:12]}"
        await sql(f"CREATE ROLE \"{name}\" LOGIN PASSWORD 'tinyjobs'")
        self.addAsyncCleanup(sql, f'DROP ROLE IF EXISTS "{name}"')
        await sql(f'CREATE DATABASE "{name}" OWNER "{name}"')
        self.addAsyncCleanup(sql, f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        parts = urllib.parse.urlsplit(POSTGRES_URL)
        admin = parts._replace(path=f"/{name}").geturl()
        async with await psycopg.AsyncConnection.connect(admin, autocommit=True) as connection:
            await connection.execute(
                "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_terminate_backend(integer, bigint) "
                "FROM PUBLIC"
            )
        return signed_in_as(admin, name)

    async def test_a_sweep_without_the_right_to_end_backends_still_hands_jobs_back(self):
        url = await self.unendable()
        backend = PostgresBackend.from_url(url, prefix="tinyjobs_test", notify=False)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        stored = await backend.enqueue(make_job())
        async with await psycopg.AsyncConnection.connect(url, autocommit=True) as lost:
            query, parameters = await self.haunted(backend, lost)
            self.assertEqual(len(await (await lost.execute(query, parameters)).fetchall()), 1)
            with self.assertLogs("tinyjobs.postgres", "WARNING") as logged:
                [job] = await backend.claim(
                    worker_id="w", queues=["default"], limit=1, lease_seconds=60
                )
        self.assertEqual((job.id, job.attempts), (stored.id, 1))
        self.assertEqual(backend._ghosts, {})
        self.assertTrue(any("pg_terminate_backend" in line for line in logged.output))

    async def test_a_probe_without_the_right_to_end_backends_gives_up_without_ending(self):
        url = await self.unendable()
        backend = PostgresBackend.from_url(url, prefix="tinyjobs_test", notify=False)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        async with await psycopg.AsyncConnection.connect(url, autocommit=True) as waiting:
            pid, born = await self.own_backend(waiting)
            self.assertFalse(await backend._working(pid, born, 400.0, 300.0))
            self.assertEqual(await (await waiting.execute("SELECT 1")).fetchone(), (1,))

    async def test_a_claim_survives_a_sweep_that_fails(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix, notify=False)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        stored = await backend.enqueue(make_job())
        backend._ghosts["ab" * 16] = postgres_backend._Ghost("w", "ab" * 16, None, 60.0)

        async def failing() -> None:
            raise errors.InsufficientPrivilege("permission denied")

        with mock.patch.object(backend, "_pass", failing):
            with self.assertLogs("tinyjobs.postgres", "WARNING"):
                [job] = await backend.claim(
                    worker_id="w", queues=["default"], limit=1, lease_seconds=60
                )
        self.assertEqual(job.id, stored.id)
        self.assertEqual(list(backend._ghosts), ["ab" * 16])

    async def test_a_claim_nobody_answers_gives_up_within_half_its_lease(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        async with stalling_proxy() as (url, frozen):
            backend = PostgresBackend.from_url(
                url, prefix=prefix, min_connections=2, max_connections=2, notify=False
            )
            self.addAsyncCleanup(backend.close)
            await backend.setup()
            await backend.enqueue(make_job())
            await backend.claim(worker_id="w", queues=["nothing"], limit=1, lease_seconds=6.0)
            frozen.set()
            started = time.monotonic()
            with self.assertRaises(psycopg.OperationalError):
                await asyncio.wait_for(
                    backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=6.0),
                    40,
                )
            self.assertLess(time.monotonic() - started, 4)
            frozen.clear()

    async def test_a_claim_nobody_answers_never_probes_past_half_its_lease(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        with (
            mock.patch.object(postgres_backend, "SILENCE_SECONDS", 1.0),
            mock.patch.object(postgres_backend, "PROBE_SECONDS", 1.0),
            mock.patch.object(postgres_backend, "PROBE_POOL_SECONDS", 0.2),
        ):
            async with stalling_proxy() as (url, frozen):
                backend = PostgresBackend.from_url(
                    url, prefix=prefix, min_connections=2, max_connections=2, notify=False
                )
                self.addAsyncCleanup(backend.close)
                await backend.setup()
                await backend.enqueue(make_job())
                await backend.claim(worker_id="w", queues=["nothing"], limit=1, lease_seconds=6.0)
                frozen.set()
                started = time.monotonic()
                with self.assertRaises(psycopg.OperationalError):
                    await asyncio.wait_for(
                        backend.claim(
                            worker_id="w", queues=["default"], limit=1, lease_seconds=6.0
                        ),
                        20,
                    )
                self.assertLess(time.monotonic() - started, 3.6)
                frozen.clear()

    async def test_a_claim_gives_up_at_half_its_lease_between_probes_too(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)

        async def unsure(backend, pid, born, quiet, patience) -> bool:
            return quiet < patience

        with (
            mock.patch.object(postgres_backend, "SILENCE_SECONDS", 1.0),
            mock.patch.object(PostgresBackend, "_working", unsure),
        ):
            async with stalling_proxy() as (url, frozen):
                backend = PostgresBackend.from_url(url, prefix=prefix, notify=False)
                self.addAsyncCleanup(backend.close)
                await backend.setup()
                await backend.enqueue(make_job())
                frozen.set()
                started = time.monotonic()
                with self.assertRaises(psycopg.OperationalError):
                    await asyncio.wait_for(
                        backend.claim(
                            worker_id="w", queues=["default"], limit=1, lease_seconds=3.0
                        ),
                        10,
                    )
                self.assertLess(time.monotonic() - started, 1.8)
                frozen.clear()

    async def cut_off_claims(self, connections: int, warm: bool):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        proxy = stalling_proxy()
        url, frozen = await proxy.__aenter__()
        self.addAsyncCleanup(proxy.__aexit__, None, None, None)
        backend = PostgresBackend.from_url(
            url,
            prefix=prefix,
            min_connections=connections,
            max_connections=connections,
            notify=False,
        )
        self.addAsyncCleanup(backend.close)
        self.addAsyncCleanup(frozen.clear)
        await backend.setup()
        await backend.enqueue(make_job())
        await backend.claim(worker_id="w", queues=["nothing"], limit=1, lease_seconds=6.0)
        if warm:

            async def used() -> None:
                async with backend._connection() as connection:
                    await connection.execute("SELECT pg_catalog.pg_sleep(0.2)")

            await asyncio.gather(*(used() for _ in range(connections)))
        frozen.set()
        return backend

    async def claimed_within(self, backend: PostgresBackend, lease: float) -> float:
        started = time.monotonic()
        with self.assertRaises(psycopg.OperationalError):
            await asyncio.wait_for(
                backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=lease),
                40,
            )
        return time.monotonic() - started

    async def test_a_claim_after_a_ghost_sweeps_within_half_its_lease(self):
        backend = await self.cut_off_claims(3, warm=True)
        self.assertLess(await self.claimed_within(backend, 6.0), 4)
        self.assertEqual(len(backend._ghosts), 1)
        self.assertLess(await self.claimed_within(backend, 6.0), 4)

    async def test_a_claim_after_a_ghost_waits_for_the_pool_within_half_its_lease(self):
        backend = await self.cut_off_claims(2, warm=False)
        self.assertLess(await self.claimed_within(backend, 6.0), 4)
        self.assertEqual(len(backend._ghosts), 1)
        self.assertLess(await self.claimed_within(backend, 6.0), 4)

    async def test_a_claim_reading_a_due_clock_gives_up_within_half_its_lease(self):
        backend = await self.cut_off_claims(2, warm=False)
        backend._forget()
        self.assertTrue(backend._clock.due())
        self.assertLess(await self.claimed_within(backend, 6.0), 4)
        self.assertEqual(backend._ghosts, {})

    async def test_a_claim_waits_for_another_clock_reading_within_half_its_lease(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix, notify=False)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        await backend.enqueue(make_job())
        backend._forget()
        async with backend._reading:
            self.assertLess(await self.claimed_within(backend, 2.0), 1.5)
        [job] = await backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=2)
        self.assertEqual(job.attempts, 1)

    async def test_a_sweep_left_without_answers_leaves_the_claim_time_to_run(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix, notify=False)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        stored = await backend.enqueue(make_job())
        backend._ghosts["ab" * 16] = postgres_backend._Ghost("w", "ab" * 16, None, 2.0)
        swept: list[float] = []

        async def unanswered() -> None:
            started = time.monotonic()
            await asyncio.sleep(max(0.0, postgres_backend._left()))
            swept.append(time.monotonic() - started)
            raise psycopg.OperationalError("the postgres server did not answer")

        backend._pass = unanswered
        started = time.monotonic()
        [job] = await backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=2)
        self.assertLess(time.monotonic() - started, 1)
        self.assertEqual(job.id, stored.id)
        self.assertEqual(len(swept), 1)
        self.assertAlmostEqual(swept[0], 0.5, delta=0.2)
        backend._ghosts.clear()

    async def test_a_cancelled_claim_lets_go_within_half_its_lease(self):
        backend = await self.cut_off_claims(2, warm=False)
        claiming = asyncio.create_task(
            backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=2.0)
        )
        await asyncio.sleep(0.8)
        cancelled = time.monotonic()
        claiming.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(claiming, 20)
        self.assertLess(time.monotonic() - cancelled, 0.6)
        self.assertEqual(len(backend._ghosts), 1)

    async def test_a_heartbeat_nobody_answers_gives_up_and_the_next_runs_on_a_fresh_connection(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        async with muting_proxy() as (url, mute):
            backend = PostgresBackend.from_url(
                url, prefix=prefix, min_connections=2, max_connections=2, notify=False
            )
            self.addAsyncCleanup(backend.close)
            await backend.setup()
            await backend.enqueue(make_job())
            [job] = await backend.claim(
                worker_id="w", queues=["default"], limit=1, lease_seconds=60
            )

            async def used() -> None:
                async with backend._connection() as connection:
                    await connection.execute("SELECT pg_catalog.pg_sleep(0.2)")

            await asyncio.gather(used(), used())
            mute()
            started = time.monotonic()
            with self.assertRaises(psycopg.OperationalError):
                await asyncio.wait_for(backend.heartbeat([job.id], 8.0, worker_id="w"), 30)
            self.assertLess(time.monotonic() - started, 3)
            started = time.monotonic()
            await asyncio.wait_for(backend.heartbeat([job.id], 8.0, worker_id="w"), 30)
            self.assertLess(time.monotonic() - started, 2)
        [(left,)] = await sql(
            f'SELECT lease_expires_at - extract(epoch FROM clock_timestamp()) FROM "{prefix}_jobs"'
        )
        self.assertGreater(left, 5)

    async def test_a_call_cancelled_with_its_answer_lost_sends_the_next_to_a_fresh_connection(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        async with muting_proxy() as (url, mute):
            backend = PostgresBackend.from_url(
                url, prefix=prefix, min_connections=2, max_connections=2, notify=False
            )
            self.addAsyncCleanup(backend.close)
            await backend.setup()
            job = await backend.enqueue(make_job())

            async def used() -> None:
                async with backend._connection() as connection:
                    await connection.execute("SELECT pg_catalog.pg_sleep(0.2)")

            await asyncio.gather(used(), used())
            mute()
            with self.assertRaises(TimeoutError), deadlines.until(time.monotonic() + 1.5):
                async with asyncio.timeout(0.5):
                    await backend.get(job.id)
            started = time.monotonic()
            self.assertEqual((await asyncio.wait_for(backend.get(job.id), 30)).id, job.id)
            self.assertLess(time.monotonic() - started, 2)

    async def cut_off_app(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        proxy = stalling_proxy()
        url, frozen = await proxy.__aenter__()
        self.addAsyncCleanup(proxy.__aexit__, None, None, None)
        app = TinyJobs(url, prefix=prefix, min_connections=2, max_connections=2)
        self.addAsyncCleanup(app.aclose)
        self.addAsyncCleanup(frozen.clear)
        await app.ready()
        return app, frozen

    async def test_recording_an_outcome_waits_no_longer_than_the_lease_left(self):
        app, frozen = await self.cut_off_app()

        @app.task()
        def noop():
            return None

        await noop.aenqueue()
        [job] = await app.backend.claim(
            worker_id="w", queues=["default"], limit=1, lease_seconds=60
        )
        frozen.set()
        started = time.monotonic()
        with self.assertRaises((psycopg.OperationalError, TimeoutError)):
            await asyncio.wait_for(
                app._lifecycle.complete(job, None, held_until=lambda: started + 2.0), 30
            )
        cut = deadlines.GRACE_SECONDS + postgres_backend.CUT_SECONDS
        self.assertLess(time.monotonic() - started, 2.0 + cut + lifecycle.VERIFY_SECONDS + cut)

    async def test_a_call_routed_to_the_backend_loop_keeps_the_caller_deadline(self):
        async def seen() -> tuple[float, asyncio.AbstractEventLoop]:
            return deadlines.left(), asyncio.get_running_loop()

        with deadlines.until(time.monotonic() + 5):
            left, loop = await self.app.backend._routed(seen(), "seen")
        self.assertIsNot(loop, asyncio.get_running_loop())
        self.assertGreater(left, 4)
        self.assertLess(left, 5)

    async def test_closing_with_the_server_cut_off_waits_a_second_for_the_pool(self):
        app, frozen = await self.cut_off_app()
        job = await app.backend.enqueue(make_job())
        frozen.set()
        with self.assertRaises(psycopg.OperationalError), deadlines.until(time.monotonic() + 1):
            await asyncio.wait_for(app.backend.get(job.id), 30)
        started = time.monotonic()
        await asyncio.wait_for(app.aclose(), 30)
        self.assertLess(time.monotonic() - started, 2.5)

    async def stopping_cut_off(self, shutdown_timeout: float = 1.0):
        app, frozen = await self.cut_off_app()
        running = asyncio.Event()

        @app.task()
        async def slow():
            running.set()
            await asyncio.sleep(30)

        await slow.aenqueue()
        worker = app.worker(
            concurrency=1,
            poll_maximum=0.05,
            lease_seconds=60,
            shutdown_timeout=shutdown_timeout,
            handle_signals=False,
        )
        runner = asyncio.create_task(worker.start())
        self.addAsyncCleanup(asyncio.wait, [runner])
        await asyncio.wait_for(running.wait(), 15)
        frozen.set()
        stopped = time.monotonic()
        worker.stop()
        return worker, runner, stopped

    async def test_a_worker_stopping_with_the_server_cut_off_ends_within_its_shutdown_timeout(
        self,
    ):
        worker, runner, stopped = await self.stopping_cut_off()
        await asyncio.wait_for(runner, 30)
        self.assertLess(time.monotonic() - stopped, 1.0 + 2.0)

    async def test_a_second_signal_with_the_server_cut_off_ends_the_worker_promptly(self):
        worker, runner, _ = await self.stopping_cut_off(shutdown_timeout=5.0)
        await asyncio.sleep(0.2)
        forced = time.monotonic()
        worker._request_force()
        await asyncio.wait_for(runner, 30)
        self.assertLess(time.monotonic() - forced, 1.5)

    async def test_a_claim_whose_pooled_connections_all_died_gives_up_within_half_its_lease(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        application = f"tinyjobs_test_{uuid.uuid4().hex[:12]}"
        backend = PostgresBackend.from_url(
            POSTGRES_URL,
            prefix=prefix,
            min_connections=2,
            max_connections=2,
            pool_timeout=10,
            notify=False,
            application_name=application,
        )
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        await backend.claim(worker_id="w", queues=["nothing"], limit=1, lease_seconds=60)
        while backend._pool.get_stats().get("pool_available", 0) < 2:
            await asyncio.sleep(0.05)
        reachable = backend._pool.conninfo
        backend._pool.conninfo = "postgresql://postgres@127.0.0.1:1/unreachable"
        self.addCleanup(setattr, backend._pool, "conninfo", reachable)
        await sql(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE application_name = %(name)s",
            {"name": application},
        )
        await asyncio.sleep(0.3)
        self.assertLess(await self.claimed_within(backend, 2.0), 1.6)

    async def test_wake_ups_deferred_during_a_claim_outlive_its_deadline(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=prefix)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        backend._woken["default"] = time.monotonic()
        with deadlines.until(time.monotonic() - 1):
            await backend._wake({"default"})
            waking = backend._waking
        self.assertIsNotNone(waking)
        self.assertNotIn(deadlines.current, waking.get_context())
        with self.assertNoLogs("tinyjobs", "DEBUG"):
            await asyncio.wait_for(waking, 10)

    async def test_a_slow_claim_given_up_for_want_of_connections_gives_its_jobs_back(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        with mock.patch.object(postgres_backend, "PROBE_SECONDS", 0.3):
            async with parking_proxy(admit=1) as (url, admitted):
                backend = PostgresBackend.from_url(
                    url,
                    prefix=prefix,
                    statement_timeout=None,
                    min_connections=1,
                    max_connections=1,
                    notify=False,
                )
                self.addAsyncCleanup(backend.close)
                await backend.setup()
                stored = await backend.enqueue(make_job())
                await self.slow_claims(prefix, 4)
                started = time.monotonic()
                with self.assertRaises(psycopg.OperationalError):
                    await asyncio.wait_for(
                        backend.claim(
                            worker_id="w", queues=["default"], limit=1, lease_seconds=2.0
                        ),
                        10,
                    )
                self.assertLess(time.monotonic() - started, 3)
                admitted[0] = 100
                job = await self.claim_until_taken(backend, 10)
                self.assertLess(time.monotonic() - started, 6.5)
        self.assertEqual((job.id, job.attempts), (stored.id, 1))

    async def test_a_slow_claim_is_watched_on_an_idle_pooled_connection(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        with mock.patch.object(postgres_backend, "PROBE_SECONDS", 0.3):
            async with parking_proxy(admit=2) as (url, _):
                backend = PostgresBackend.from_url(
                    url,
                    prefix=prefix,
                    statement_timeout=None,
                    min_connections=2,
                    max_connections=2,
                    notify=False,
                )
                self.addAsyncCleanup(backend.close)
                await backend.setup()
                stored = await backend.enqueue(make_job())
                await self.slow_claims(prefix, 3)
                started = time.monotonic()
                [job] = await asyncio.wait_for(
                    backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=2.0),
                    10,
                )
                self.assertGreater(time.monotonic() - started, 3)
        self.assertEqual((job.id, job.attempts), (stored.id, 1))

    async def test_a_probe_on_a_pooled_connection_is_bounded_when_the_server_stops(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        with (
            mock.patch.object(postgres_backend, "SILENCE_SECONDS", 0.3),
            mock.patch.object(postgres_backend, "PROBE_SECONDS", 0.5),
            mock.patch.object(postgres_backend, "IN_TRANSIT_SECONDS", 1.0),
        ):
            async with stalling_proxy() as (url, frozen):
                backend = PostgresBackend.from_url(
                    url, prefix=prefix, min_connections=2, max_connections=2, notify=False
                )
                self.addAsyncCleanup(backend.close)
                await backend.setup()
                job = await self.claimed_on(backend)
                frozen.set()
                started = time.monotonic()
                with self.assertRaisesRegex(psycopg.OperationalError, "did not answer"):
                    await asyncio.wait_for(backend.complete(job, None), 20)
                self.assertLess(time.monotonic() - started, 4)

    async def test_a_dead_pooled_connection_costs_the_probe_a_second_not_its_whole_budget(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        async with stalling_proxy() as (url, frozen):
            backend = PostgresBackend.from_url(
                url, prefix=prefix, min_connections=2, max_connections=2, notify=False
            )
            self.addAsyncCleanup(backend.close)
            await backend.setup()
            await asyncio.gather(backend.get("x"), backend.get("y"))
            frozen.set()
            started = time.monotonic()
            postgres_backend._DROPPED.set(True)
            verdict = await backend._asked_pooled(1, None, 20.0, 300.0)
            elapsed = time.monotonic() - started
        self.assertIsNone(verdict)
        self.assertLess(elapsed, postgres_backend.PROBE_POOL_SECONDS + 1.5)

    async def test_the_probe_never_ends_a_session_that_reused_the_pid(self):
        from datetime import timedelta

        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=new_prefix())
        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, autocommit=True
        ) as other:
            [(born,)] = await (
                await other.execute(
                    "SELECT backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()"
                )
            ).fetchall()
            pid = other.info.backend_pid
            earlier = born - timedelta(hours=1)
            self.assertFalse(await backend._working(pid, earlier, 400.0, 300.0))
            self.assertEqual(await (await other.execute("SELECT 1")).fetchone(), (1,))
            self.assertFalse(await backend._working(pid, born, 400.0, 300.0))
        self.assertEqual(
            await sql("SELECT pid FROM pg_stat_activity WHERE pid = %(pid)s", {"pid": pid}), []
        )

    async def test_the_probe_ignores_operators_on_the_url_search_path(self):
        schema = f"tinyjobs_test_{uuid.uuid4().hex[:12]}"
        await sql(f'CREATE SCHEMA "{schema}"')
        self.addAsyncCleanup(sql, f'DROP SCHEMA "{schema}" CASCADE')
        await sql(f'CREATE SEQUENCE "{schema}".hits')
        for kind in ("smallint", "integer", "bigint", "numeric"):
            await sql(
                f'CREATE FUNCTION "{schema}".eq(integer, {kind}) RETURNS boolean LANGUAGE sql '
                f"AS $$ SELECT pg_catalog.nextval('\"{schema}\".hits') > 0 "
                "AND $1::numeric OPERATOR(pg_catalog.=) $2::numeric $$"
            )
            await sql(
                f'CREATE OPERATOR "{schema}".= '
                f'(LEFTARG = integer, RIGHTARG = {kind}, FUNCTION = "{schema}".eq)'
            )
        backend = PostgresBackend.from_url(
            POSTGRES_URL, prefix=new_prefix(), options=f"-c search_path={schema},pg_catalog"
        )
        async with await psycopg.AsyncConnection.connect(
            POSTGRES_URL, autocommit=True
        ) as other:
            [(born,)] = await (
                await other.execute(
                    "SELECT backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()"
                )
            ).fetchall()
            self.assertTrue(await backend._working(other.info.backend_pid, born, 0.0, 300.0))
        self.assertEqual(await sql(f'SELECT is_called FROM "{schema}".hits'), [(False,)])

    async def test_a_cancelled_call_raises_its_cancellation_whatever_the_answer_held(self):
        prefix = new_prefix()
        self.addAsyncCleanup(drop, prefix)
        await sql(f'CREATE SEQUENCE "{prefix}_runs"')
        self.addAsyncCleanup(sql, f'DROP SEQUENCE "{prefix}_runs"')
        statement = (
            f"DO $$ BEGIN PERFORM pg_catalog.nextval('public.\"{prefix}_runs\"'); "
            "RAISE EXCEPTION 'deadlock' USING ERRCODE = '40P01'; END $$"
        )
        async with holding_proxy() as (url, held):
            backend = PostgresBackend.from_url(url, prefix=prefix)
            self.addAsyncCleanup(backend.close)
            await backend.setup()
            held.set()
            running = asyncio.create_task(backend._retrying(statement, {}, rows=False))
            await asyncio.sleep(0.5)
            running.cancel()
            await asyncio.sleep(1.0)
            held.clear()
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(running, 10)
        self.assertEqual(await sql(f'SELECT last_value FROM "{prefix}_runs"'), [(1,)])

    def test_readiness_is_read_for_a_socket_numbered_past_1024(self):
        import resource
        import socket

        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        high = 1500
        if soft <= high:
            resource.setrlimit(resource.RLIMIT_NOFILE, (min(hard, 2048), hard))
            self.addCleanup(resource.setrlimit, resource.RLIMIT_NOFILE, (soft, hard))
        near, far = socket.socketpair()
        self.addCleanup(near.close)
        self.addCleanup(far.close)
        fileno = os.dup2(near.fileno(), high)
        self.addCleanup(os.close, fileno)
        both = psycopg.waiting.WAIT_RW
        self.assertEqual(postgres_backend._ready_now(fileno, psycopg.waiting.WAIT_R), 0)
        far.send(b"x")
        self.assertEqual(postgres_backend._ready_now(fileno, both), psycopg.waiting.READY_RW)

    def test_a_platform_without_poll_still_reads_what_the_server_sent(self):
        import socket

        near, far = socket.socketpair()
        self.addCleanup(near.close)
        self.addCleanup(far.close)
        both = psycopg.waiting.WAIT_RW
        with mock.patch.object(postgres_backend, "POLLABLE", False), mock.patch.object(
            postgres_backend.select, "poll", side_effect=AttributeError("poll")
        ):
            self.assertEqual(postgres_backend._ready_now(near.fileno(), psycopg.waiting.WAIT_R), 0)
            self.assertEqual(
                postgres_backend._ready_now(near.fileno(), both), psycopg.waiting.READY_W
            )
            far.send(b"x")
            self.assertEqual(
                postgres_backend._ready_now(near.fileno(), both), psycopg.waiting.READY_RW
            )

    async def claimed_on(self, backend: PostgresBackend):
        await backend.enqueue(make_job())
        [job] = await backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=30.0)
        return job

    async def test_only_jobs_sent_after_the_last_claim_cut_the_wait_short(self):
        backend = self.app.backend._inner

        async def waited(heard_before: bool) -> float:
            if heard_before:
                backend._hear("default")
            await backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=30)
            if not heard_before:
                backend._hear("default")
            started = time.monotonic()
            await backend.wait_for_jobs(worker_id="w", queues=["default"], timeout=0.4)
            return time.monotonic() - started

        await on_backend_loop(self.app, waited(True))
        self.assertGreater(await on_backend_loop(self.app, waited(True)), 0.3)
        self.assertLess(await on_backend_loop(self.app, waited(False)), 0.1)

    async def test_a_job_on_another_queue_does_not_wake_the_worker(self):
        backend = self.app.backend

        async def wait() -> float:
            started = time.monotonic()
            await backend.wait_for_jobs(worker_id="w", queues=["mail"], timeout=0.6)
            return time.monotonic() - started

        await wait()
        waiting = asyncio.create_task(wait())
        await asyncio.sleep(0.2)
        await self.app.asend("anything", queue="sms")
        self.assertGreater(await waiting, 0.5)

    async def test_closing_the_app_wakes_idle_workers_at_once(self):
        app = TinyJobs(POSTGRES_URL, prefix=self.prefix)
        await app.ready()
        worker = app.worker(scheduler=False, poll_minimum=10.0, poll_maximum=10.0)
        runner = asyncio.create_task(worker.start())
        await asyncio.sleep(0.5)
        started = time.monotonic()
        await app.aclose()
        await asyncio.wait_for(runner, timeout=10)
        self.assertLess(time.monotonic() - started, 2.0)

    async def test_closing_leaves_no_connection_behind(self):
        name = f"tinyjobs-{uuid.uuid4().hex[:8]}"
        app = TinyJobs(POSTGRES_URL, prefix=self.prefix, application_name=name)
        await app.asend("anything")
        await app.aclose()
        query = "SELECT count(*) FROM pg_stat_activity WHERE application_name = %(name)s"
        deadline = time.monotonic() + 5
        while (await sql(query, {"name": name}))[0][0] and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        self.assertEqual(await sql(query, {"name": name}), [(0,)])


    async def test_a_success_survives_the_server_dropping_every_connection(self):
        name = f"tinyjobs-{uuid.uuid4().hex[:8]}"
        app = TinyJobs(POSTGRES_URL, prefix=self.prefix, application_name=name)
        self.addAsyncCleanup(app.aclose)
        ran = []

        @app.task(name="dropping")
        def dropping() -> None:
            ran.append(1)

        job = await dropping.aenqueue()
        backend = app.backend
        original = backend.complete
        dropped = []

        async def after_a_drop(*args, **kwargs):
            if not dropped:
                dropped.append(1)
                await sql(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE application_name = %(name)s",
                    {"name": name},
                )
            return await original(*args, **kwargs)

        backend.complete = after_a_drop
        worker = app.worker(concurrency=1, scheduler=False, poll_maximum=0.05)
        runner = asyncio.create_task(worker.start())
        deadline = time.monotonic() + 15
        while (await job.arefresh()).status is not JobStatus.SUCCESS:
            self.assertLess(time.monotonic(), deadline)
            await asyncio.sleep(0.05)
        worker.stop()
        await asyncio.wait_for(runner, timeout=10)
        self.assertEqual((ran, job.attempts), ([1], 1))

    async def connect(self, **options):
        return await psycopg.AsyncConnection.connect(POSTGRES_URL, **options)

    def noted_task(self):
        @self.app.task(name="noted", queue="notes")
        def noted(value=None) -> None:
            return None

        return noted

    async def test_a_job_sent_inside_a_transaction_appears_when_it_commits(self):
        noted = self.noted_task()
        async with await self.connect() as connection:
            async with connection.transaction():
                job = await noted.with_options(tx=connection, priority=4).aenqueue(7)
                self.assertIsNone(await self.app.aget(job.id))
            stored = await self.app.aget(job.id)
        self.assertEqual(
            (stored.status, stored.queue, stored.priority, self.app.decode(stored).args),
            (JobStatus.QUEUED, "notes", 4, (7,)),
        )

    async def test_a_job_sent_inside_a_rolled_back_transaction_is_never_stored(self):
        noted = self.noted_task()
        async with await self.connect() as connection:
            with self.assertRaises(ZeroDivisionError):
                async with connection.transaction():
                    job = await noted.with_options(tx=connection).aenqueue()
                    1 / 0
        self.assertIsNone(await self.app.aget(job.id))
        self.assertEqual((await self.app.ajobs()).items, [])

    async def test_send_and_a_cursor_join_the_transaction_too(self):
        async with await self.connect() as connection:
            async with connection.transaction():
                cursor = connection.cursor()
                job = await self.app.asend("x.task", args=[1], tx=cursor, queue="q")
                await cursor.execute("SELECT 1")
                self.assertEqual(await cursor.fetchall(), [(1,)])
            await connection.rollback()
        self.assertEqual((await self.app.aget(job.id)).queue, "q")

    async def test_a_bound_task_keeps_its_transaction_through_more_options(self):
        noted = self.noted_task()
        async with await self.connect() as connection:
            async with connection.transaction():
                bound = noted.with_options(tx=connection).with_options(queue="later")
                job = await bound.aenqueue()
                self.assertIsNone(await self.app.aget(job.id))
        self.assertEqual((await self.app.aget(job.id)).queue, "later")

    async def test_a_dedup_key_inside_a_transaction_finds_its_holder(self):
        noted = self.noted_task()
        held = await noted.with_options(key="k1").aenqueue()
        async with await self.connect() as connection:
            async with connection.transaction():
                keyed = noted.with_options(tx=connection, key="k1")
                self.assertEqual((await keyed.aenqueue()).id, held.id)
                first = await noted.with_options(tx=connection, key="k2").aenqueue()
                again = await noted.with_options(tx=connection, key="k2").aenqueue()
                self.assertEqual(again.id, first.id)
        self.assertEqual(len((await self.app.ajobs()).items), 2)

    async def test_workers_hear_of_a_job_only_when_its_transaction_commits(self):
        noted = self.noted_task()
        channel = self.app.backend._channel
        async with await self.connect(autocommit=True) as listener:
            await listener.execute(
                psycopg.sql.SQL("LISTEN {}").format(psycopg.sql.Identifier(channel))
            )
            async with await self.connect() as connection:
                async with connection.transaction():
                    await noted.with_options(tx=connection).aenqueue()
                    self.assertEqual(await self.heard(listener, 0.3), [])
                self.assertEqual(await self.heard(listener, 5), ["notes"])

    async def test_a_quiet_app_sends_no_notification_from_a_transaction(self):
        quiet = TinyJobs(POSTGRES_URL, prefix=self.prefix, notify=False)
        self.addAsyncCleanup(quiet.aclose)
        channel = self.app.backend._channel
        async with await self.connect(autocommit=True) as listener:
            await listener.execute(
                psycopg.sql.SQL("LISTEN {}").format(psycopg.sql.Identifier(channel))
            )
            async with await self.connect() as connection:
                async with connection.transaction():
                    job = await quiet.asend("x.task", tx=connection)
            self.assertEqual(await self.heard(listener, 0.5), [])
        self.assertIsNotNone(await quiet.aget(job.id))

    async def heard(self, listener, timeout: float) -> list[str]:
        return [
            notice.payload
            async for notice in listener.notifies(timeout=timeout, stop_after=1)
        ]

    async def test_an_idle_worker_runs_a_job_soon_after_its_transaction_commits(self):
        ran = await self.idle_worker(self.app, poll_minimum=5.0, poll_maximum=5.0)
        async with await self.connect() as connection:
            async with connection.transaction():
                await self.app.asend("timed", tx=connection)
                await asyncio.sleep(0.3)
                self.assertEqual(ran, [])
            committed = time.monotonic()
        deadline = committed + 10
        while not ran:
            self.assertLess(time.monotonic(), deadline)
            await asyncio.sleep(0.005)
        self.assertLess(ran.pop() - committed, 0.3)

    async def other_database(self) -> str:
        name = f"tinyjobs_test_{uuid.uuid4().hex[:12]}"
        await sql(f'CREATE DATABASE "{name}"')
        self.addAsyncCleanup(sql, f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        return url_for(dbname=name)

    async def test_a_connection_to_a_copy_of_the_store_is_refused(self):
        name = f"tinyjobs_test_{uuid.uuid4().hex[:12]}"
        original = await self.other_database()
        seed = TinyJobs(original, prefix=self.prefix)
        await seed.ready()
        await seed.aclose()
        await sql(f'CREATE DATABASE "{name}" TEMPLATE "{original.rsplit("/", 1)[1]}"')
        self.addAsyncCleanup(sql, f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        app = TinyJobs(original, prefix=self.prefix)
        self.addAsyncCleanup(app.aclose)
        await app.ready()
        async with await psycopg.AsyncConnection.connect(url_for(dbname=name)) as connection:
            with self.assertRaisesRegex(ConfigurationError, "does not reach"):
                await app.asend("x.task", tx=connection)
            await connection.rollback()

    async def test_a_connection_to_another_database_is_refused(self):
        elsewhere = await self.other_database()
        async with await psycopg.AsyncConnection.connect(elsewhere) as connection:
            with self.assertRaisesRegex(ConfigurationError, "does not reach"):
                await self.app.asend("x.task", tx=connection)
            await connection.rollback()
        twin = TinyJobs(elsewhere, prefix=self.prefix)
        await twin.ready()
        await twin.aclose()
        async with await psycopg.AsyncConnection.connect(elsewhere) as connection:
            with self.assertRaisesRegex(ConfigurationError, "does not reach"):
                await self.app.asend("x.task", tx=connection)
            await connection.rollback()

    async def test_a_search_path_or_a_temporary_table_cannot_divert_the_job(self):
        shadow = f"tinyjobs_test_{uuid.uuid4().hex[:12]}"
        await sql(f'CREATE SCHEMA "{shadow}"')
        self.addAsyncCleanup(sql, f'DROP SCHEMA "{shadow}" CASCADE')
        await sql(f'CREATE TABLE "{shadow}"."{self.prefix}_jobs" (LIKE "{self.prefix}_jobs" INCLUDING ALL)')
        await sql(f'CREATE TABLE "{shadow}"."{self.prefix}_meta" (LIKE "{self.prefix}_meta" INCLUDING ALL)')
        await sql(
            f'INSERT INTO "{shadow}"."{self.prefix}_meta" SELECT * FROM "{self.prefix}_meta"'
        )
        sent = []
        async with await self.connect(options=f"-c search_path={shadow}") as connection:
            async with connection.transaction():
                sent.append(await self.app.asend("x.task", tx=connection))
        async with await self.connect(options="-c search_path=nowhere") as connection:
            async with connection.transaction():
                sent.append(await self.app.asend("x.task", tx=connection))
        async with await self.connect() as connection:
            async with connection.transaction():
                await connection.execute(
                    f'CREATE TEMPORARY TABLE "{self.prefix}_jobs" (LIKE "{self.prefix}_jobs" INCLUDING ALL)'
                )
                sent.append(await self.app.asend("x.task", tx=connection))
        for job in sent:
            self.assertIsNotNone(await self.app.aget(job.id))
        self.assertEqual(await sql(f'SELECT count(*) FROM "{shadow}"."{self.prefix}_jobs"'), [(0,)])

    async def test_the_longest_names_still_wake_workers_and_join_transactions(self):
        schema, prefix = "s" * 40, "p" * 40
        self.addAsyncCleanup(drop, prefix, schema)
        app = TinyJobs(POSTGRES_URL, prefix=prefix, schema=schema)
        self.addAsyncCleanup(app.aclose)
        await app.ready()
        ran = await self.idle_worker(app, poll_minimum=5.0, poll_maximum=5.0)
        self.assertLess(await self.latency(app, ran), 0.3)
        async with await self.connect() as connection:
            async with connection.transaction():
                job = await app.asend("timed", tx=connection)
        self.assertIsNotNone(await app.aget(job.id))

    async def test_a_very_long_queue_name_does_not_abort_the_callers_transaction(self):
        queue = "q" * 9000
        async with await self.connect() as connection:
            async with connection.transaction():
                job = await self.app.asend("x.task", tx=connection, queue=queue)
        self.assertEqual((await self.app.aget(job.id)).queue, queue)

    async def test_the_store_identity_is_read_once_per_connection(self):
        async with await self.connect() as connection:
            with mock.patch.object(
                psycopg.AsyncCursor,
                "_execute_gen",
                autospec=True,
                side_effect=psycopg.AsyncCursor._execute_gen,
            ) as executed:
                await self.app.asend("x.task", tx=connection)
                await self.app.asend("x.task", tx=connection)
            await connection.commit()
        queries = [str(call.args[1]) for call in executed.call_args_list]
        self.assertEqual(sum("'instance'" in query for query in queries), 1)
        self.assertEqual(sum("pg_class" in query for query in queries), 2)

    async def test_a_sync_connection_is_refused_by_the_async_calls(self):
        with psycopg.connect(POSTGRES_URL) as connection:
            with self.assertRaisesRegex(TypeError, "async connection"):
                await self.app.asend("x.task", tx=connection)

    async def test_a_failure_later_in_the_transaction_takes_the_job_with_it(self):
        async with await self.connect() as connection:
            with self.assertRaises(errors.DivisionByZero):
                async with connection.transaction():
                    job = await self.app.asend("x.task", tx=connection)
                    await connection.execute("SELECT 1 / 0")
        self.assertIsNone(await self.app.aget(job.id))


@requires_postgres
class PostgresSyncTransactionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.prefix = new_prefix()
        self.app = TinyJobs(POSTGRES_URL, prefix=self.prefix).start()
        self.addCleanup(asyncio.run, drop(self.prefix))
        self.addCleanup(self.app.close)

        @self.app.task(name="noted")
        def noted(value=None) -> None:
            return None

        self.noted = noted

    def test_a_sync_connection_joins_the_transaction(self):
        with psycopg.connect(POSTGRES_URL) as connection:
            with connection.transaction():
                job = self.noted.with_options(tx=connection).enqueue(3)
                self.assertIsNone(self.app.get(job.id))
            self.assertEqual(self.app.decode(self.app.get(job.id)).args, (3,))

    def test_a_rolled_back_sync_transaction_stores_nothing(self):
        with psycopg.connect(POSTGRES_URL) as connection:
            with connection.transaction(force_rollback=True):
                job = self.app.send("noted", tx=connection.cursor())
        self.assertIsNone(self.app.get(job.id))

    def test_a_sync_enqueue_runs_in_the_calling_thread(self):
        with psycopg.connect(POSTGRES_URL) as connection:
            with connection.transaction():
                job = self.app.send("noted", tx=connection, key="once")
                again = self.app.send("noted", tx=connection, key="once")
        self.assertEqual(again.id, job.id)
        self.assertEqual(len(self.app.jobs().items), 1)

    def test_an_async_connection_is_refused_by_the_sync_calls(self):
        async def connected():
            return await psycopg.AsyncConnection.connect(POSTGRES_URL)

        connection = asyncio.run(connected())
        try:
            with self.assertRaisesRegex(TypeError, "pass an async one"):
                self.app.send("noted", tx=connection)
        finally:
            connection.pgconn.finish()

    def test_eager_mode_refuses_a_transaction(self):
        eager = TinyJobs(POSTGRES_URL, prefix=self.prefix, eager=True).start()
        self.addCleanup(eager.close)
        with psycopg.connect(POSTGRES_URL) as connection:
            with self.assertRaisesRegex(UnsupportedCapabilityError, "eager"):
                eager.send("noted", tx=connection)


@requires_postgres
class PostgresLaterCloseTests(unittest.TestCase):
    def test_a_close_right_after_a_worker_stopped_keeps_its_own_limits(self):
        self.assert_close_keeps_its_limits(after=0.0)

    def test_a_close_long_after_a_worker_stopped_keeps_its_own_limits(self):
        self.assert_close_keeps_its_limits(after=1.0)

    def assert_close_keeps_its_limits(self, after: float) -> None:
        prefix = new_prefix()
        app = TinyJobs(POSTGRES_URL, prefix=prefix).start()
        self.addCleanup(asyncio.run, drop(prefix))
        self.addCleanup(app.close)

        @app.task(name="noted")
        def noted(value=None) -> None:
            return None

        worker = app.worker(shutdown_timeout=1.0, scheduler=False)
        serving = threading.Thread(target=worker.run, daemon=True)
        serving.start()
        time.sleep(0.5)
        worker.stop()
        serving.join(10)
        self.assertTrue(worker.finished)
        time.sleep(after)
        enqueued: list[object] = []
        with psycopg.connect(POSTGRES_URL, autocommit=True) as holder:
            holder.execute("BEGIN")
            holder.execute(f'LOCK TABLE "{prefix}_jobs" IN ACCESS EXCLUSIVE MODE')
            sending = threading.Thread(target=lambda: enqueued.append(_attempted(noted, 1)))
            sending.start()
            time.sleep(0.3)
            closing = threading.Thread(target=app.close)
            closing.start()
            time.sleep(1.2)
            holder.execute("ROLLBACK")
        sending.join(10)
        closing.join(10)
        self.assertEqual(len(enqueued), 1)
        self.assertNotIsInstance(enqueued[0], BaseException)
        with TinyJobs(POSTGRES_URL, prefix=prefix) as reader:
            self.assertIsNotNone(reader.get(enqueued[0].id))


def _attempted(task, *args):
    try:
        return task.enqueue(*args)
    except BaseException as error:
        return error


@requires_postgres
class PostgresEventLoopTests(LoopBoundAppCases, unittest.TestCase):
    backend_class = PostgresBackend

    def new_prefix(self) -> str:
        return new_prefix()

    def make_app(self) -> TinyJobs:
        return TinyJobs(POSTGRES_URL, prefix=self.prefix)

    async def forget(self, app: TinyJobs) -> None:
        await drop(self.prefix)

    def test_racing_start_and_close_leaves_every_connection_clean(self):
        with self.assertNoLogs("psycopg", "WARNING"):
            race_open_and_close(self, self.make_app())


class PostgresInstallTests(unittest.TestCase):
    def test_postgres_urls_are_known_without_importing_psycopg(self):
        from tinyjobs.backends import available_schemes

        self.assertIn("postgres", available_schemes())
        self.assertIn("postgresql", available_schemes())

    def test_a_missing_client_library_says_how_to_install_it(self):
        import builtins

        real_import = builtins.__import__

        def without_psycopg(name, globals=None, locals=None, fromlist=(), level=0):
            if level == 0 and name.split(".")[0] in ("psycopg", "psycopg_pool"):
                raise ImportError(f"No module named {name!r}")
            return real_import(name, globals, locals, fromlist, level)

        saved = {
            name: module
            for name, module in sys.modules.items()
            if "psycopg" in name or name.startswith("tinyjobs.backends.postgres")
        }
        for name in saved:
            del sys.modules[name]
        builtins.__import__ = without_psycopg
        try:
            with self.assertRaises(ConfigurationError) as caught:
                TinyJobs("postgresql://localhost:1/nothing").start()
        finally:
            builtins.__import__ = real_import
            sys.modules.update(saved)
        self.assertIn("pip install 'tinyjobs[postgres]'", str(caught.exception))



@requires_postgres
class PostgresCutTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.prefix = new_prefix()
        self.addAsyncCleanup(drop, self.prefix)
        self.backend = PostgresBackend.from_url(
            POSTGRES_URL, prefix=self.prefix, min_connections=1, max_connections=2, notify=False
        )
        self.addAsyncCleanup(self.backend.close)
        await self.backend.setup()
        await self.backend.enqueue(make_job())
        [self.job] = await self.backend.claim(
            worker_id="w", queues=["default"], limit=1, lease_seconds=60
        )

    async def held(self) -> psycopg.AsyncConnection:
        holder = await psycopg.AsyncConnection.connect(POSTGRES_URL)
        self.addAsyncCleanup(holder.close)
        await holder.execute(
            f'SELECT FROM "{self.prefix}_jobs" WHERE id = %(id)s FOR UPDATE', {"id": self.job.id}
        )
        return holder

    async def waiting_on_locks(self) -> int:
        [(count,)] = await sql(
            "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
            "AND datname = current_database() AND query LIKE %(table)s",
            {"table": f'%{self.prefix}_jobs%'},
        )
        return count

    async def cut_complete(self) -> float:
        started = time.monotonic()
        with self.assertRaises(TimeoutError):
            async with deadlines.bounded(time.monotonic() + 0.3):
                await self.backend.complete(self.job, None)
        return time.monotonic() - started

    async def test_a_statement_cut_on_a_lock_is_cancelled_and_leaves_nothing_behind(self):
        holder = await self.held()
        took = await self.cut_complete()
        self.assertLess(took, 0.3 + deadlines.GRACE_SECONDS + postgres_backend.CUT_SECONDS)
        self.assertEqual(await self.waiting_on_locks(), 0)
        self.assertEqual(self.backend._orphans, {})
        self.assertEqual(self.backend._silenced, -math.inf)
        await holder.rollback()
        self.assertIs((await self.backend.get(self.job.id)).status, JobStatus.RUNNING)

    async def test_a_cut_statement_whose_cancel_is_lost_is_ended_before_the_next_one(self):
        holder = await self.held()

        async def lost(self, timeout=None):
            return None

        with mock.patch.object(postgres_backend._Answering, "_try_cancel", lost):
            await self.cut_complete()
        self.assertEqual(len(self.backend._orphans), 1)
        self.assertEqual(await self.waiting_on_locks(), 1)
        self.assertEqual((await self.backend.get(self.job.id)).id, self.job.id)
        self.assertEqual(self.backend._orphans, {})
        self.assertEqual(await self.waiting_on_locks(), 0)
        await holder.rollback()
        await asyncio.sleep(0.2)
        self.assertIs((await self.backend.get(self.job.id)).status, JobStatus.RUNNING)

    async def test_an_outcome_cut_after_it_landed_is_reported_as_recorded(self):
        app = TinyJobs(POSTGRES_URL, prefix=self.prefix)
        self.addAsyncCleanup(app.aclose)
        await app.ready()
        holder = await self.held()
        letting_go = asyncio.get_running_loop().call_later(
            1.7, asyncio.ensure_future, holder.rollback()
        )
        self.addCleanup(letting_go.cancel)

        async def lost(self, timeout=None):
            return None

        started = time.monotonic()
        with mock.patch.object(postgres_backend._Answering, "_try_cancel", lost):
            landed = await asyncio.wait_for(
                on_backend_loop(
                    app,
                    app._lifecycle.complete(
                        self.job, None, held_until=lambda: time.monotonic() + 0.2
                    ),
                ),
                10,
            )
        self.assertGreater(time.monotonic() - started, 1.7)
        self.assertTrue(landed)
        self.assertIs((await app.aget(self.job.id)).status, JobStatus.SUCCESS)

    async def test_a_connection_that_never_finishes_its_setup_is_closed(self):
        connection = await postgres_backend._Answering.connect(POSTGRES_URL)
        self.addAsyncCleanup(connection.close)

        async def hangs(connection):
            await asyncio.Event().wait()

        started = time.monotonic()
        with (
            mock.patch.object(postgres_backend, "CONNECT_SECONDS", 0.3),
            mock.patch.object(self.backend, "_configured", hangs),
            self.assertRaisesRegex(psycopg.OperationalError, "did not answer its setup"),
        ):
            await asyncio.wait_for(self.backend._configure(connection), 5)
        self.assertLess(time.monotonic() - started, 1)
        self.assertTrue(connection.closed)

    async def test_a_setup_queued_behind_a_pooler_waits_while_the_server_answers_others(self):
        connection = await postgres_backend._Answering.connect(
            POSTGRES_URL, **self.backend._pooled_options()
        )
        self.addAsyncCleanup(connection.close)
        real = self.backend._configured

        async def queued(connection):
            await asyncio.sleep(0.8)
            await real(connection)

        async def answering():
            while True:
                await self.backend.get("missing")
                await asyncio.sleep(0.05)

        others = asyncio.ensure_future(answering())
        try:
            with (
                mock.patch.object(postgres_backend, "CONNECT_SECONDS", 0.3),
                mock.patch.object(self.backend, "_configured", queued),
            ):
                await asyncio.wait_for(self.backend._configure(connection), 5)
        finally:
            others.cancel()
            await asyncio.gather(others, return_exceptions=True)
        self.assertFalse(connection.closed)
        self.assertIsNotNone(connection.pid)

    async def test_a_queued_setup_is_cut_at_its_bound_while_the_server_answers_others(self):
        connection = await postgres_backend._Answering.connect(
            POSTGRES_URL, **self.backend._pooled_options()
        )
        self.addAsyncCleanup(connection.close)

        async def hangs(connection):
            await asyncio.Event().wait()

        async def answering():
            while True:
                await self.backend.get("missing")
                await asyncio.sleep(0.05)

        others = asyncio.ensure_future(answering())
        started = time.monotonic()
        try:
            with (
                mock.patch.object(postgres_backend, "CONNECT_SECONDS", 0.3),
                mock.patch.object(postgres_backend, "QUEUED_SETUP_SECONDS", 1.0),
                mock.patch.object(self.backend, "_configured", hangs),
                self.assertRaisesRegex(psycopg.OperationalError, "did not answer its setup"),
            ):
                await asyncio.wait_for(self.backend._configure(connection), 5)
        finally:
            others.cancel()
            await asyncio.gather(others, return_exceptions=True)
        self.assertLess(time.monotonic() - started, 1.2)
        self.assertTrue(connection.closed)

    async def closing_with_an_orphan(self) -> list[int]:
        swept: list[int] = []

        async def sweep() -> None:
            swept.append(1)
            self.backend._orphans.clear()

        self.backend._orphans[(1, None)] = None
        with mock.patch.object(self.backend, "_exorcise", sweep):
            await self.backend.close()
        return swept

    async def test_a_close_after_the_server_went_silent_does_not_wait_to_end_orphans(self):
        self.backend._silenced = time.monotonic()
        self.assertEqual(await self.closing_with_an_orphan(), [])

    async def test_a_close_while_the_server_answers_ends_orphans_first(self):
        await self.backend.get(self.job.id)
        self.assertEqual(await self.closing_with_an_orphan(), [1])

    async def test_pooled_connections_give_up_connecting_within_five_seconds(self):
        slow = PostgresBackend.from_url(POSTGRES_URL, prefix=self.prefix, pool_timeout=30)
        self.assertEqual(slow._pool.kwargs["connect_timeout"], 5)
        quick = PostgresBackend.from_url(POSTGRES_URL, prefix=self.prefix, pool_timeout=0.5)
        self.assertEqual(quick._pool.kwargs["connect_timeout"], 2)
        chosen = PostgresBackend.from_url(
            POSTGRES_URL + ("&" if "?" in POSTGRES_URL else "?") + "connect_timeout=9",
            prefix=self.prefix,
        )
        self.assertNotIn("connect_timeout", chosen._pool.kwargs)


    async def session(self) -> tuple[psycopg.AsyncConnection, int, object]:
        other = await psycopg.AsyncConnection.connect(POSTGRES_URL, autocommit=True)
        self.addAsyncCleanup(other.close)
        cursor = await other.execute(
            "SELECT pid, backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()"
        )
        [(pid, born)] = await cursor.fetchall()
        return other, pid, born

    async def marked(self) -> psycopg.AsyncConnection:
        ours = await postgres_backend._Answering.connect(
            POSTGRES_URL, autocommit=True, row_factory=psycopg.rows.dict_row
        )
        self.addAsyncCleanup(ours.close)
        await self.backend._configure(ours)
        self.assertIsNotNone(ours.mark)
        return ours

    def orphan(self, connection: psycopg.AsyncConnection) -> None:
        self.backend._orphaned(connection.pid, connection.born, connection.mark)

    def unmarked(self, connection: psycopg.AsyncConnection, query: str):
        return asyncio.ensure_future(psycopg.AsyncCursor(connection).execute(query))

    async def alive(self, pid: int, born: object) -> bool:
        [(count,)] = await sql(
            "SELECT count(*) FROM pg_stat_activity WHERE pid = %(pid)s AND backend_start = %(born)s",
            {"pid": pid, "born": born},
        )
        return count == 1

    async def test_every_pooled_connection_shows_its_token_after_each_kind_of_call(self):
        from tinyjobs.retention import RetentionPolicy

        backend = self.backend
        other = await backend.enqueue(make_job())
        [taken] = await backend.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=60)
        calls = {
            "enqueue": lambda: backend.enqueue(make_job()),
            "split enqueue": lambda: backend.enqueue_many(
                [make_job() for _ in range(postgres_backend.ENQUEUE_BATCH + 1)]
            ),
            "heartbeat": lambda: backend.heartbeat([self.job.id], 60, worker_id="w"),
            "complete": lambda: backend.complete(self.job, None),
            "release": lambda: backend.release(taken),
            "cancel": lambda: backend.cancel(other.id),
            "reap": backend.reap_expired,
            "stats": lambda: backend.stats(time.time()),
            "purge": lambda: backend.purge(RetentionPolicy(), time.time()),
            "requeue": lambda: backend.requeue(other.id),
            "get": lambda: backend.get(other.id),
            "setup": backend.setup,
        }
        [(version,)] = await sql("SELECT current_setting('server_version_num')::int")
        for name, call in calls.items():
            await call()
            pids = [connection.pid for connection in list(backend._pool._pool)]
            rows = await sql(
                "SELECT query FROM pg_stat_activity WHERE pid = ANY(%(pids)s)", {"pids": pids}
            )
            self.assertTrue(rows, name)
            for (query,) in rows:
                self.assertTrue(
                    query.startswith("/* tinyjobs ")
                    or (version < 160000 and query in ("BEGIN", "COMMIT", "ROLLBACK")),
                    (name, query),
                )

    async def test_transaction_commands_go_without_the_token_before_postgres_16(self):
        ours = await self.marked()
        with mock.patch.object(
            postgres_backend, "TAGGED_COMMANDS_VERSION", 10**7, create=True
        ):
            async with ours.transaction():
                await ours.execute("SELECT 1")
        [(query,)] = await sql(
            "SELECT query FROM pg_stat_activity WHERE pid = %(pid)s", {"pid": ours.pid}
        )
        self.assertEqual(query, "COMMIT")
        async with ours.transaction():
            await ours.execute("SELECT 1")
        [(query,)] = await sql(
            "SELECT query FROM pg_stat_activity WHERE pid = %(pid)s", {"pid": ours.pid}
        )
        self.assertEqual(
            query.startswith("/* tinyjobs "), ours.pgconn.server_version >= 160000, query
        )

    async def test_our_bare_commit_on_a_backend_holding_our_fence_is_ended(self):
        ours = await self.marked()
        await self.unmarked(ours, "BEGIN")
        await self.unmarked(ours, "COMMIT")
        self.orphan(ours)
        await self.backend.get(self.job.id)
        self.assertEqual(self.backend._orphans, {})
        self.assertFalse(await self.alive(ours.pid, ours.born))

    async def test_a_bare_commit_on_a_backend_reset_for_another_client_is_not_ended(self):
        ours = await self.marked()
        self.orphan(ours)
        await self.unmarked(ours, "DISCARD ALL")
        await self.unmarked(ours, "BEGIN")
        await self.unmarked(ours, "COMMIT")
        await self.backend.get(self.job.id)
        self.assertEqual(self.backend._orphans, {})
        self.assertTrue(await self.alive(ours.pid, ours.born))

    async def test_a_backend_that_never_ran_our_statements_is_never_ended(self):
        other, pid, born = await self.session()
        busy = asyncio.ensure_future(other.execute("SELECT pg_sleep(1)"))
        await asyncio.sleep(0.2)
        ours = await self.marked()
        self.backend._orphaned(pid, born, ours.mark)
        await self.backend.get(self.job.id)
        self.assertEqual(self.backend._orphans, {})
        await busy
        self.assertTrue(await self.alive(pid, born))

    async def test_our_idle_backend_is_ended_before_a_statement_still_on_its_way_lands(self):
        ours = await self.marked()
        self.orphan(ours)
        await self.backend.get(self.job.id)
        self.assertEqual(self.backend._orphans, {})
        self.assertFalse(await self.alive(ours.pid, ours.born))

    async def test_our_statement_arriving_after_the_cut_is_ended_and_never_applies(self):
        holder = await self.held()
        ours = await self.marked()
        self.orphan(ours)
        await asyncio.sleep(0.3)
        late = asyncio.ensure_future(
            ours.execute(
                f'UPDATE public."{self.prefix}_jobs" SET attempts = attempts + 100 '
                "WHERE id = %(id)s",
                {"id": self.job.id},
            )
        )
        self.addCleanup(late.cancel)
        deadline = time.monotonic() + 5
        while await self.waiting_on_locks() == 0:
            self.assertLess(time.monotonic(), deadline)
            await asyncio.sleep(0.02)
        await self.backend.get(self.job.id)
        self.assertEqual(self.backend._orphans, {})
        self.assertFalse(await self.alive(ours.pid, ours.born))
        with self.assertRaises(psycopg.OperationalError):
            await late
        await holder.rollback()
        self.assertEqual((await self.backend.get(self.job.id)).attempts, self.job.attempts)

    async def test_another_clients_statement_on_our_old_backend_is_not_ended(self):
        ours = await self.marked()
        self.orphan(ours)
        await asyncio.sleep(0.2)
        theirs = self.unmarked(ours, "SELECT pg_sleep(1)")
        await asyncio.sleep(0.2)
        await self.backend.get(self.job.id)
        self.assertEqual(self.backend._orphans, {})
        await theirs
        self.assertTrue(await self.alive(ours.pid, ours.born))

    async def test_our_old_backend_reset_and_idle_for_another_client_is_not_ended(self):
        ours = await self.marked()
        self.orphan(ours)
        await self.unmarked(ours, "DISCARD ALL")
        await self.backend.get(self.job.id)
        self.assertEqual(self.backend._orphans, {})
        self.assertTrue(await self.alive(ours.pid, ours.born))

    async def test_our_untracked_backend_still_holding_its_fence_is_ended(self):
        ours = await self.marked()
        try:
            await ours.execute("SET track_activities = off")
        except errors.InsufficientPrivilege:
            self.skipTest("only a superuser may turn track_activities off")
        busy = asyncio.ensure_future(ours.execute("SELECT pg_sleep(30)"))
        self.addCleanup(busy.cancel)
        await asyncio.sleep(0.2)
        self.orphan(ours)
        await self.backend.get(self.job.id)
        self.assertEqual(self.backend._orphans, {})
        self.assertFalse(await self.alive(ours.pid, ours.born))
        with suppress(psycopg.Error):
            await busy

    async def test_an_untracked_backend_reset_for_another_client_is_not_ended(self):
        ours = await self.marked()
        self.orphan(ours)
        await self.unmarked(ours, "DISCARD ALL")
        try:
            await self.unmarked(ours, "SET track_activities = off")
        except errors.InsufficientPrivilege:
            self.skipTest("only a superuser may turn track_activities off")
        theirs = self.unmarked(ours, "SELECT pg_sleep(1)")
        await asyncio.sleep(0.2)
        await self.backend.get(self.job.id)
        self.assertEqual(self.backend._orphans, {})
        await theirs
        self.assertTrue(await self.alive(ours.pid, ours.born))

    async def test_ending_our_orphans_does_not_depend_on_either_clock(self):
        from tinyjobs.backends.postgres import backend as module

        for step in (3600.0, -3600.0):
            ours = await self.marked()
            busy = asyncio.ensure_future(ours.execute("SELECT pg_sleep(30)"))
            self.addCleanup(busy.cancel)
            await asyncio.sleep(0.2)
            self.orphan(ours)
            with later_by(step, module):
                await self.backend.get(self.job.id)
            self.assertFalse(await self.alive(ours.pid, ours.born))
            with suppress(psycopg.Error):
                await busy

    async def test_a_fresh_orphan_is_ended_before_the_next_statement_while_a_sweep_runs(self):
        ours = await self.marked()
        busy = asyncio.ensure_future(ours.execute("SELECT pg_sleep(30)"))
        self.addCleanup(busy.cancel)
        await asyncio.sleep(0.2)
        await self.backend._sweeping.acquire()
        self.orphan(ours)
        asyncio.get_running_loop().call_later(0.3, self.backend._sweeping.release)
        await self.backend.get(self.job.id)
        self.assertFalse(await self.alive(ours.pid, ours.born))
        with suppress(psycopg.Error):
            await busy

    async def test_an_orphan_that_has_not_ended_yet_stays_queued(self):
        ours = await self.marked()
        stubborn = (
            "SELECT orphan.pid, orphan.born, false AS settled FROM ROWS FROM ("
            "unnest(%(pids)s::integer[]), unnest(%(borns)s::timestamptz[])"
            ") AS orphan (pid, born) WHERE %(wait)s::integer IS NOT NULL"
        )
        self.orphan(ours)
        with mock.patch.object(postgres_backend, "ORPHANED", stubborn):
            await self.backend.get(self.job.id)
        self.assertEqual(list(self.backend._orphans), [(ours.pid, ours.born)])
        self.backend._orphans.clear()

    async def test_a_landed_outcome_is_verified_after_the_job_deadline_expired(self):
        app = TinyJobs(POSTGRES_URL, prefix=self.prefix)
        self.addAsyncCleanup(app.aclose)
        await app.ready()
        self.assertTrue(await self.backend.complete(self.job, None))

        async def verify() -> bool:
            last = deadlines.final.set(deadlines.Deadline(time.monotonic() + 5))
            try:
                with deadlines.under(deadlines.Deadline(time.monotonic() - 0.1)):
                    return await app._lifecycle._verified(self.job, ExecutionStatus.SUCCESS)
            finally:
                deadlines.final.reset(last)

        self.assertTrue(await asyncio.wait_for(on_backend_loop(app, verify()), 10))

    async def test_a_release_returns_once_its_update_answered_though_its_wake_is_slow(self):
        notifying = PostgresBackend.from_url(POSTGRES_URL, prefix=self.prefix, max_connections=2)
        self.addAsyncCleanup(notifying.close)
        await notifying.setup()
        sent = notifying._send

        async def slow(queues):
            await asyncio.sleep(1.0)
            await sent(queues)

        started = time.monotonic()
        with mock.patch.object(notifying, "_send", slow):
            async with deadlines.bounded(time.monotonic() + 0.3):
                released = await notifying.release_many([self.job])
        self.assertEqual(released, 1)
        self.assertLess(time.monotonic() - started, 0.3 + deadlines.GRACE_SECONDS)
        self.assertIs((await self.backend.get(self.job.id)).status, JobStatus.QUEUED)

@requires_postgres
class PostgresOutcomeBatchTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.prefix = new_prefix()
        self.addAsyncCleanup(drop, self.prefix)

    async def test_outcomes_waiting_for_a_connection_are_sent_in_one_round_trip(self):
        from tinyjobs.models import ExecutionError
        from tinyjobs.status import ExecutionStatus

        backend = PostgresBackend.from_url(
            POSTGRES_URL, prefix=self.prefix, max_connections=1, notify=False
        )
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        for _ in range(4):
            await backend.enqueue(make_job())
        first, second, third, fourth = await backend.claim(
            worker_id="w", queues=["default"], limit=4, lease_seconds=60
        )
        error = ExecutionError("ValueError", "bad", "Traceback: bad")
        sent: list[list[str]] = []
        real = postgres_backend._pipelined

        async def counted(connection, statements):
            sent.append([query for query, _ in statements])
            return await real(connection, statements)

        with mock.patch.object(postgres_backend, "_pipelined", counted):
            async with backend._connection():
                writes = asyncio.gather(
                    backend.complete(first, b"one"),
                    backend.complete(second, None),
                    backend.fail(third, error, None),
                    backend.fail(fourth, error, time.time() + 60, ExecutionStatus.TIMEOUT),
                )
                await asyncio.sleep(0.2)
            self.assertEqual(await writes, [True, True, True, True])
        queries = backend._queries
        self.assertEqual(
            sent, [[queries.complete, queries.complete, queries.fail, queries.reschedule]]
        )
        stored = [await backend.get(job.id) for job in (first, second, third, fourth)]
        self.assertEqual(
            [job.status for job in stored],
            [JobStatus.SUCCESS, JobStatus.SUCCESS, JobStatus.FAILED, JobStatus.QUEUED],
        )
        self.assertEqual(stored[0].result_payload, b"one")
        self.assertEqual((stored[2].last_error, stored[3].last_error), ("ValueError: bad",) * 2)
        self.assertIsNone(stored[3].worker_id)
        self.assertIsNotNone(stored[2].finished_at)
        self.assertIsNone(stored[3].finished_at)
        histories = [await backend.executions(job.id) for job in (first, third, fourth)]
        self.assertEqual(
            [history[-1].status for history in histories],
            [ExecutionStatus.SUCCESS, ExecutionStatus.FAILED, ExecutionStatus.TIMEOUT],
        )
        self.assertEqual(histories[1][-1].traceback, "Traceback: bad")
        self.assertFalse(await backend.complete(first, b"again"))

    async def test_a_close_waits_for_no_batch_whose_writers_ran_out_of_time(self):
        from tinyjobs.deadlines import Deadline, under

        backend = PostgresBackend.from_url(
            POSTGRES_URL, prefix=self.prefix, max_connections=1, notify=False
        )
        await backend.setup()
        for _ in range(3):
            await backend.enqueue(make_job())
        jobs = await backend.claim(worker_id="w", queues=["default"], limit=3, lease_seconds=60)
        writing = Deadline()
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            async with backend._connection():
                with under(Deadline(math.inf, writing)):
                    writes = asyncio.gather(
                        *(backend.complete(job, None) for job in jobs), return_exceptions=True
                    )
                await asyncio.sleep(0.2)
                await holder.execute(f'LOCK TABLE "{self.prefix}_jobs" IN ACCESS EXCLUSIVE MODE')
            await asyncio.sleep(0.3)
            writing.end(time.monotonic())
            started = time.monotonic()
            await asyncio.wait_for(backend.close(), 10)
            took = time.monotonic() - started
        await asyncio.wait_for(writes, 10)
        self.assertLess(took, 0.3)

    async def test_outcomes_each_under_its_own_deadline_still_share_one_round_trip(self):
        from tinyjobs.deadlines import until

        backend = await self.batched()
        for _ in range(4):
            await backend.enqueue(make_job())
        jobs = await backend.claim(worker_id="w", queues=["default"], limit=4, lease_seconds=60)
        sent: list[int] = []
        real = postgres_backend._pipelined

        async def counted(connection, statements):
            sent.append(len(statements))
            return await real(connection, statements)

        async def completed(job, seconds):
            with until(time.monotonic() + seconds):
                return await backend.complete(job, None)

        with mock.patch.object(postgres_backend, "_pipelined", counted):
            async with backend._connection():
                writes = asyncio.gather(
                    *(completed(job, 30 + index) for index, job in enumerate(jobs))
                )
                await asyncio.sleep(0.2)
            self.assertEqual(await writes, [True] * 4)
        self.assertEqual(sent, [4])

    async def test_outcomes_under_short_deadlines_close_together_share_one_round_trip(self):
        from tinyjobs.deadlines import until

        backend = await self.batched()
        for _ in range(4):
            await backend.enqueue(make_job())
        jobs = await backend.claim(worker_id="w", queues=["default"], limit=4, lease_seconds=60)
        sent: list[int] = []
        real = postgres_backend._pipelined

        async def counted(connection, statements):
            sent.append(len(statements))
            return await real(connection, statements)

        async def completed(job, seconds):
            with until(time.monotonic() + seconds):
                return await backend.complete(job, None)

        with mock.patch.object(postgres_backend, "_pipelined", counted):
            async with backend._connection():
                writes = asyncio.gather(
                    *(completed(job, 3 + index / 10) for index, job in enumerate(jobs))
                )
                await asyncio.sleep(0.2)
            self.assertEqual(await writes, [True] * 4)
        self.assertEqual(sent, [4])

    async def test_a_batched_result_is_bound_rather_than_written_into_the_statement(self):
        backend = await self.batched()
        [job] = await self.claimed(backend)
        secret = b"BOUND-ONLY-7781"
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL) as holder:
            await holder.execute(
                f'SELECT 1 FROM "{self.prefix}_jobs" WHERE id = %s FOR UPDATE', (job.id,)
            )
            async with backend._connection():
                writing = asyncio.ensure_future(backend.complete(job, secret))
                await asyncio.sleep(0.1)
            await asyncio.sleep(0.3)
            seen = await sql(
                "SELECT query FROM pg_stat_activity WHERE query LIKE %(table)s",
                {"table": f"%{self.prefix}_jobs%"},
            )
            await holder.rollback()
        self.assertTrue(await writing)
        texts = [query for (query,) in seen]
        self.assertTrue(texts)
        self.assertFalse([text for text in texts if secret.hex() in text or "BOUND" in text])

    async def batched(self, **options) -> PostgresBackend:
        backend = PostgresBackend.from_url(
            POSTGRES_URL, prefix=self.prefix, max_connections=1, notify=False, **options
        )
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        return backend

    async def claimed(self, backend: PostgresBackend, count: int = 1) -> list:
        for _ in range(count):
            await backend.enqueue(make_job())
        return await backend.claim(
            worker_id="w", queues=["default"], limit=count, lease_seconds=60
        )

    async def test_two_claims_of_one_job_in_one_batch_each_get_their_own_answer(self):
        from tinyjobs.models import ExecutionError
        from tinyjobs.status import ExecutionStatus

        backend = await self.batched()
        [stale] = await self.claimed(backend)
        await sql(
            f'UPDATE "{self.prefix}_jobs" SET status = \'queued\', worker_id = NULL, '
            "lease_expires_at = NULL, run_at = 0 WHERE id = %(id)s",
            {"id": stale.id},
        )
        [fresh] = await backend.claim(
            worker_id="w", queues=["default"], limit=1, lease_seconds=60
        )
        error = ExecutionError("ValueError", "stale attempt", "Traceback: stale")
        async with backend._connection():
            writes = asyncio.gather(
                backend.fail(stale, error, None), backend.complete(fresh, b"fresh")
            )
            await asyncio.sleep(0.2)
        self.assertEqual(await writes, [False, True])
        history = {item.claim: item for item in await backend.executions(fresh.id)}
        self.assertEqual(history[fresh.claims].status, ExecutionStatus.SUCCESS)
        self.assertIsNone(history[fresh.claims].error_type)

    async def test_an_outcome_its_text_cannot_encode_leaves_the_rest_of_its_batch(self):
        from tinyjobs.models import ExecutionError

        backend = await self.batched()
        good, bad = await self.claimed(backend, 2)
        hostile = b"no such file: report-\xff.csv".decode("utf-8", "surrogateescape")
        error = ExecutionError("FileNotFoundError", hostile, f"Traceback: {hostile}")
        async with backend._connection():
            writes = asyncio.gather(
                backend.complete(good, None), backend.fail(bad, error, None)
            )
            await asyncio.sleep(0.2)
        self.assertEqual(await writes, [True, True])
        stored = await backend.get(bad.id)
        self.assertEqual(stored.status, JobStatus.FAILED)
        self.assertIn("report-\\udcff.csv", stored.last_error)
        self.assertEqual((await backend.get(good.id)).status, JobStatus.SUCCESS)

    async def test_a_failure_whose_text_holds_a_lone_surrogate_is_stored(self):
        from tinyjobs.models import ExecutionError

        backend = await self.batched()
        [job] = await self.claimed(backend)
        hostile = b"report-\xff.csv".decode("utf-8", "surrogateescape")
        self.assertTrue(
            await backend.fail(job, ExecutionError("OSError", hostile, hostile), None)
        )
        [execution] = await backend.executions(job.id)
        self.assertEqual(execution.traceback, "report-\\udcff.csv")

    async def test_closing_settles_outcomes_still_waiting_for_their_batch(self):
        backend = await self.batched()
        jobs = await self.claimed(backend, 2)
        async with backend._connection():
            writes = [asyncio.ensure_future(backend.complete(job, None)) for job in jobs]
            await asyncio.sleep(0.2)
            closing = asyncio.ensure_future(backend.close())
            await asyncio.sleep(0.2)
        await asyncio.wait_for(closing, 10)
        done, pending = await asyncio.wait(writes, timeout=5)
        for write in pending:
            write.cancel()
        self.assertEqual(len(done), 2)
        for write in done:
            self.assertFalse(write.cancelled())
            self.assertIsInstance(write.exception(), PoolClosed)

    async def test_a_batched_outcome_is_cut_at_its_own_deadline(self):
        from tinyjobs.deadlines import bounded

        backend = await self.batched()
        free, locked = await self.claimed(backend, 2)
        holder = await psycopg.AsyncConnection.connect(POSTGRES_URL)
        self.addAsyncCleanup(holder.close)
        await holder.execute(
            f'SELECT 1 FROM "{self.prefix}_jobs" WHERE id = %s FOR UPDATE', (locked.id,)
        )

        async def short() -> None:
            async with bounded(time.monotonic() + 0.5):
                await backend.complete(locked, None)

        async with backend._connection():
            plain = asyncio.ensure_future(backend.complete(free, None))
            cut = asyncio.ensure_future(short())
            await asyncio.sleep(0.1)
        with self.assertRaises(TimeoutError):
            await cut
        await asyncio.sleep(1.0)
        await holder.rollback()
        self.assertTrue(await asyncio.wait_for(plain, 10))
        await asyncio.sleep(0.3)
        self.assertEqual((await backend.get(locked.id)).status, JobStatus.RUNNING)

    async def test_a_due_retry_in_a_batch_answers_before_its_wake_up_is_sent(self):
        from tinyjobs.deadlines import bounded
        from tinyjobs.models import ExecutionError

        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=self.prefix, max_connections=1)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        done, retried = await self.claimed(backend, 2)
        await asyncio.sleep(0.2)
        sent = backend._send
        wakes: list[list[str]] = []

        async def slow(queues):
            wakes.append(list(queues))
            await asyncio.sleep(3.0)
            await sent(queues)

        async def timed(call) -> float:
            started = time.monotonic()
            async with bounded(time.monotonic() + 1.0):
                self.assertTrue(await call)
            return time.monotonic() - started

        error = ExecutionError("ValueError", "bad", "tb")
        with mock.patch.object(backend, "_send", slow):
            async with backend._connection():
                writes = asyncio.gather(
                    timed(backend.complete(done, None)),
                    timed(backend.fail(retried, error, time.time() - 1)),
                )
                await asyncio.sleep(0.1)
            took = await writes
        self.assertLess(max(took), 0.9)
        self.assertEqual(wakes, [["default"]])

    async def test_outcomes_ready_at_a_stop_land_together_on_a_slow_link(self):
        app = TinyJobs(POSTGRES_URL, prefix=self.prefix, max_connections=1)
        self.addAsyncCleanup(app.aclose)
        await app.ready()
        backend = app.backend._inner
        hooked: list[str] = []

        @app.task
        async def steady(i):
            await asyncio.sleep(1.0)

        @app.on_job_success
        def noted(job, *rest):
            hooked.append(job.id)

        jobs = [await steady.aenqueue(i) for i in range(4)]
        real, pipelined = postgres_backend._fetch, postgres_backend._pipelined

        async def slow(connection, query, parameters):
            if query == backend._queries.complete:
                await asyncio.sleep(0.7)
            return await real(connection, query, parameters)

        async def slow_together(connection, statements):
            await asyncio.sleep(0.7)
            return await pipelined(connection, statements)

        worker = app.worker(concurrency=4, handle_signals=False, shutdown_timeout=3.0)
        with mock.patch.object(postgres_backend, "_fetch", slow), mock.patch.object(
            postgres_backend, "_pipelined", slow_together, create=True
        ):
            runner = asyncio.create_task(worker.start())
            while JobStatus.QUEUED in [(await app.aget(job.id)).status for job in jobs]:
                await asyncio.sleep(0.05)
            await asyncio.sleep(0.3)
            worker.stop()
            await asyncio.wait_for(runner, 15)
        statuses = [(await app.aget(job.id)).status for job in jobs]
        self.assertEqual(statuses, [JobStatus.SUCCESS] * 4)
        self.assertEqual(sorted(hooked), sorted(job.id for job in jobs))


@requires_postgres
class PostgresPoolSizeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.prefix = new_prefix()
        self.addAsyncCleanup(drop, self.prefix)

    async def open(self, **options) -> PostgresBackend:
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=self.prefix, **options)
        self.addAsyncCleanup(backend.close)
        await backend.setup()
        return backend

    async def test_statements_silent_together_share_one_fresh_probe_session(self):
        backend = await self.open(min_connections=1, max_connections=1)
        async with await psycopg.AsyncConnection.connect(POSTGRES_URL, autocommit=True) as other:
            [(born,)] = await (
                await other.execute(
                    "SELECT backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()"
                )
            ).fetchall()
            pid = other.info.backend_pid
            real = psycopg.AsyncConnection.connect.__func__
            opened: list[int] = []

            async def counted(cls, *args, **kwargs):
                opened.append(1)
                await asyncio.sleep(0.2)
                return await real(cls, *args, **kwargs)

            with mock.patch.object(psycopg.AsyncConnection, "connect", classmethod(counted)):
                verdicts = await asyncio.gather(
                    *(backend._asked_fresh(pid, born, 0.0, 300.0) for _ in range(6))
                )
        self.assertEqual(verdicts, [True] * 6)
        self.assertEqual(len(opened), 1)
        self.assertIsNone(backend._probe)

    async def test_callers_kept_waiting_on_slow_connects_get_them_opened_together(self):
        backend = await self.open(min_connections=1, max_connections=4)
        await backend.get("missing")
        real = postgres_backend._Answering.connect.__func__

        async def slowly(cls, *args, **kwargs):
            await asyncio.sleep(0.6)
            return await real(cls, *args, **kwargs)

        entered: list[float] = []
        release = asyncio.Event()

        async def hold():
            async with backend._connection():
                entered.append(time.monotonic())
                await release.wait()

        with mock.patch.object(postgres_backend._Answering, "connect", classmethod(slowly)):
            started = time.monotonic()
            holders = [asyncio.ensure_future(hold()) for _ in range(4)]
            while len(entered) < 4 and time.monotonic() - started < 5:
                await asyncio.sleep(0.02)
            release.set()
            await asyncio.gather(*holders)
        self.assertEqual(len(entered), 4)
        self.assertLess(max(entered) - started, 1.3)

    async def test_the_pool_stays_at_ten_whatever_its_workers_run(self):
        app = TinyJobs(POSTGRES_URL, prefix=self.prefix)
        self.addAsyncCleanup(app.aclose)
        await app.ready()
        sizes: list[int] = []

        @app.task
        async def noted():
            sizes.append(app.backend._inner._pool.max_size)

        job = await noted.aenqueue()
        worker = app.worker(
            concurrency=16, scheduler=False, handle_signals=False, reap_interval=60
        )
        runner = asyncio.create_task(worker.start())
        while (await app.aget(job.id)).status is not JobStatus.SUCCESS:
            await asyncio.sleep(0.05)
        worker.stop()
        await asyncio.wait_for(runner, 10)
        self.assertEqual(sizes, [postgres_backend.DEFAULT_MAX_CONNECTIONS])

    async def test_a_stop_keeps_a_connection_for_each_running_job_within_the_pool(self):
        backend = await self.open(min_connections=1, max_connections=6)
        owner = object()
        self.assertEqual(backend.reserve(owner, 3), 1)
        await backend.spare()
        self.assertEqual(backend._pool.min_size, 3 + postgres_backend.SPARE_CONNECTIONS)
        deadline = time.monotonic() + 5
        while backend._pool.get_stats()["pool_available"] < 3 + postgres_backend.SPARE_CONNECTIONS:
            self.assertLess(time.monotonic(), deadline)
            await asyncio.sleep(0.05)
        other = object()
        self.assertEqual(backend.reserve(other, 3), 2)
        await backend.spare()
        self.assertEqual(backend._pool.min_size, 6)
        backend.reserve(owner, -1)
        backend.reserve(other, -1)
        await backend.reap_expired()
        self.assertEqual(backend._pool.min_size, 1)

    async def test_a_stop_with_every_connection_busy_opens_none_past_the_pool_size(self):
        backend = await self.open(min_connections=1, max_connections=2)
        async with backend._pool.connection(), backend._pool.connection():
            backend.reserve(self, 6)
            await backend.spare()
            await asyncio.sleep(0.3)
            self.assertEqual(backend._pool.get_stats()["pool_size"], 2)
        backend.reserve(self, -1)

    async def test_idle_connections_above_the_minimum_are_given_back_together(self):
        with mock.patch.object(postgres_backend, "MAX_IDLE_SECONDS", 0.4):
            backend = await self.open(min_connections=1)
        async with contextlib.AsyncExitStack() as stack:
            for _ in range(5):
                await stack.enter_async_context(backend._pool.connection())
        self.assertEqual(backend._pool.get_stats()["pool_size"], 5)
        await asyncio.sleep(1.3)
        self.assertEqual(backend._pool.get_stats()["pool_size"], 1)

    async def test_a_failed_connection_nobody_waits_for_any_more_is_not_retried(self):
        backend = await self.open(min_connections=1, max_connections=3)
        pool = backend._pool
        attempts: list[float] = []

        async def refused(*args, **kwargs):
            attempts.append(time.monotonic())
            raise psycopg.OperationalError("refused")

        with mock.patch.object(pool, "_connect", refused):
            async with pool.connection():
                with self.assertRaises(PoolTimeout):
                    await pool.getconn(timeout=0.2)
                await asyncio.sleep(2.5)
        self.assertEqual(len(attempts), 1)
        self.assertEqual(pool.get_stats()["pool_size"], 1)
        self.assertFalse(pool._growing)

    async def test_a_pool_gives_back_idle_connections_within_seconds(self):
        self.assertLessEqual(postgres_backend.MAX_IDLE_SECONDS, 10.0)

    async def test_one_worker_stopping_leaves_the_others_on_its_app_as_they_were(self):
        app = TinyJobs(POSTGRES_URL, prefix=self.prefix)
        self.addAsyncCleanup(app.aclose)
        await app.ready()
        backend = app.backend._inner
        first, second = (
            app.worker(concurrency=2, scheduler=False, handle_signals=False, shutdown_timeout=1.0)
            for _ in range(2)
        )
        running = [asyncio.create_task(worker.start()) for worker in (first, second)]
        await asyncio.sleep(0.3)
        first.stop()
        await asyncio.wait_for(running[0], 10)
        self.assertFalse(running[1].done())
        await backend.reap_expired()
        self.assertEqual(backend._pool.min_size, 1)
        while backend._idle() < 2:
            await asyncio.sleep(0.05)
        self.assertTrue(backend._refreshable())
        second.stop()
        await asyncio.wait_for(running[1], 10)
        third = app.worker(concurrency=2, scheduler=False, handle_signals=False)
        runner = asyncio.create_task(third.start())
        await asyncio.sleep(0.3)
        deadline = time.monotonic() + 5.0
        while not backend._refreshable() and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        self.assertTrue(backend._refreshable())
        third.stop()
        await asyncio.wait_for(runner, 10)

    async def test_a_stop_with_connections_to_spare_opens_none(self):
        backend = await self.open(min_connections=1)
        async with backend._pool.connection(), backend._pool.connection():
            pass
        opened = backend._pool.get_stats()["pool_size"]
        self.assertGreaterEqual(opened, postgres_backend.SPARE_CONNECTIONS)
        backend.reserve(self, 0)
        await backend.spare()
        await asyncio.sleep(0.2)
        self.assertEqual(backend._pool.get_stats()["pool_size"], opened)

    async def test_closing_while_the_listener_waits_on_its_first_statement_sends_no_cancel(self):
        backend = await self.open()
        backend._channel = 'tinyjobs_slow"; SELECT pg_catalog.pg_sleep(30); --'
        cancels: list[int] = []
        real = psycopg.AsyncConnection.cancel_safe

        async def counted(self, *args, **kwargs):
            cancels.append(1)
            return await real(self, *args, **kwargs)

        with mock.patch.object(psycopg.AsyncConnection, "cancel_safe", counted):
            waiting = asyncio.ensure_future(
                backend.wait_for_jobs(worker_id="w", queues=["default"], timeout=5)
            )
            await asyncio.sleep(0.5)
            started = time.monotonic()
            await backend.close()
            took = time.monotonic() - started
            await waiting
        self.assertEqual(cancels, [])
        self.assertLess(took, 1.0)

    async def test_closing_while_a_connection_is_being_opened_ends_it_quietly(self):
        backend = PostgresBackend.from_url(POSTGRES_URL, prefix=self.prefix, min_connections=1)
        await backend.setup()
        real = postgres_backend._Answering.connect.__func__
        slow: list[float] = []

        async def slowly(cls, *args, **kwargs):
            slow.append(time.monotonic())
            await asyncio.sleep(3.0)
            return await real(cls, *args, **kwargs)

        with (
            mock.patch.object(postgres_backend._Answering, "connect", classmethod(slowly)),
            self.assertNoLogs("psycopg.pool", "WARNING"),
        ):
            backend.reserve(self, 0)
            await backend.spare()
            while not slow:
                await asyncio.sleep(0.02)
            started = time.monotonic()
            await backend.close()
            took = time.monotonic() - started
        self.assertLess(took, postgres_backend.POOL_STOP_SECONDS)
        self.assertEqual(backend._pool._adding, set())

    async def test_a_stop_keeps_spare_connections_open_for_the_releases(self):
        backend = await self.open(min_connections=1)
        self.assertEqual(backend._pool.min_size, 1)
        backend.reserve(self, 0)
        await backend.spare()
        self.assertEqual(backend._pool.min_size, postgres_backend.SPARE_CONNECTIONS)
        deadline = time.monotonic() + 5
        while backend._pool.get_stats()["pool_available"] < postgres_backend.SPARE_CONNECTIONS:
            self.assertLess(time.monotonic(), deadline)
            await asyncio.sleep(0.05)


if __name__ == "__main__":
    unittest.main()
