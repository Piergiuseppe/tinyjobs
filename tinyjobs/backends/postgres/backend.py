from __future__ import annotations

import asyncio
import contextvars
import hashlib
import inspect
import json
import logging
import math
import re
import secrets
import select
import threading
import time
import weakref
from collections import OrderedDict
from contextlib import (
    AsyncExitStack,
    asynccontextmanager,
    contextmanager,
    nullcontext,
    suppress,
)
from dataclasses import dataclass
from functools import cache, partial
from typing import (
    Any,
    AsyncIterator,
    Awaitable,
    Callable,
    Collection,
    Generator,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
    TypeVar,
)
from urllib.parse import unquote

import psycopg
import psycopg.sql
from psycopg import errors, pq, waiting
from psycopg._queries import PostgresQuery
from psycopg.adapt import Transformer
from psycopg.conninfo import conninfo_to_dict
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool, PoolClosed, PoolTimeout
from psycopg_pool.pool_async import AddConnection, AttemptWithBackoff, MaintenanceTask

from ...clock import Clock, FollowingClock, elapsed
from ...deadlines import final_left
from ...deadlines import left as _left
from ...deadlines import until
from ...exceptions import (
    AppClosedError,
    ConfigurationError,
    JobNotFoundError,
    NewerStoreError,
    UnsupportedCapabilityError,
)
from ...following import PARENT_MISSING_MESSAGE, refuse_parents_among
from ...limits import Limit
from ...models import (
    Execution,
    ExecutionError,
    Finding,
    Job,
    Page,
    QueueStats,
    ScheduleState,
    Stats,
    Step,
)
from ...retention import RetentionPolicy
from ...runtime import spared_until_close
from ...sheltered import sheltered
from ...status import ExecutionStatus, JobStatus
from ..base import LEASE_EXPIRED_MESSAGE, BaseBackend, Capabilities
from .audit import SETTINGS
from .audit import audit as audit_settings
from ..batching import AGAIN, Batches, Entry
from .queries import FOLLOWING, NOTICE_CHARACTERS, REFUSAL, Queries, queue_is
from .records import (
    JOB_COLUMNS,
    dedup_digest,
    execution_from_row,
    job_arrays,
    job_from_row,
    schedule_from_row,
    step_from_row,
)
from .schema import (
    ARBITERS,
    EXTENDABLE_VERSIONS,
    INDEXES,
    SCHEMA_VERSION,
    STATISTICS,
    UPGRADABLE_VERSIONS,
    Tables,
)

DEFAULT_PREFIX = "tinyjobs"
DEFAULT_MIN_CONNECTIONS = 1
DEFAULT_MAX_CONNECTIONS = 10
SPARE_CONNECTIONS = 2
DEFAULT_POOL_TIMEOUT = 20.0
DEFAULT_STATEMENT_TIMEOUT = 30.0
SHORTEST_STATEMENT_SECONDS = 0.001
LONGEST_STATEMENT_SECONDS = (2**31 - 1) / 1000
SAFE_SEARCH_PATH = "pg_catalog, pg_temp"
TABLE_KINDS = ("jobs", "executions", "schedules", "meta", "limits", "steps")
IDLE_IN_TRANSACTION_SECONDS = 60
SETUP_LOCK_SECONDS = 5
SETUP_WAIT_SECONDS = 60.0
REBUILD_LOCK_SECONDS = 30
REBUILD_LOCK_PAUSE = 0.5
SETUP_ATTEMPTS = 3
CREATION_RACES = (errors.UniqueViolation, errors.DuplicateTable, errors.DuplicateObject)
UNREBUILT = (
    errors.LockNotAvailable,
    errors.QueryCanceled,
    errors.DeadlockDetected,
    errors.ObjectInUse,
)
MAX_IDLE_SECONDS = 10.0
POOL_WORKERS = 8
WIDEN_SECONDS = 0.25
MAX_LIFETIME_SECONDS = 1800.0
NOTIFY_SECONDS = 0.05
LISTEN_RETRY_SECONDS = 1.0
KEEPALIVES = {
    "keepalives": 1,
    "keepalives_idle": 30,
    "keepalives_interval": 10,
    "keepalives_count": 3,
    "tcp_user_timeout": 60000,
}
SILENCE_SECONDS = 10.0
SHORTEST_SILENCE_SECONDS = 1.0
PROBE_SECONDS = 10.0
CANCEL_SECONDS = 5.0
ENDING_MILLISECONDS = 5000
WAIT_INTERVAL = 0.1
UNKNOWN_STATES = frozenset({None, "disabled"})
IN_TRANSIT_SECONDS = 300.0
UNROLED = "SELECT pg_catalog.set_config('role', 'none', true)"
PROBING = (
    "SELECT pg_catalog.set_config('search_path', %(path)s, false), "
    "pg_catalog.set_config('role', 'none', false)"
)
BORN = (
    "SELECT backend_start AS born "
    "FROM pg_catalog.pg_stat_get_activity(pg_catalog.pg_backend_pid())"
)
RUNNING = (
    "SELECT state, wait_event, state_change FROM pg_catalog.pg_stat_activity "
    "WHERE pid OPERATOR(pg_catalog.=) %(pid)s AND backend_start OPERATOR(pg_catalog.=) %(born)s"
)
_LEFT: contextvars.ContextVar[tuple[int, Any] | None] = contextvars.ContextVar(
    "tinyjobs_postgres_left", default=None
)
_DROPPED: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "tinyjobs_postgres_dropped", default=False
)
ALIVE = """
    SELECT pid, backend_start, state, state_change,
           usesysid OPERATOR(pg_catalog.=) (
               SELECT usesysid FROM pg_catalog.pg_stat_activity
                WHERE pid OPERATOR(pg_catalog.=) pg_catalog.pg_backend_pid()
           ) AS mine
      FROM pg_catalog.pg_stat_activity
     WHERE pid OPERATOR(pg_catalog.=) ANY(%(pids)s::integer[])
"""
CLAIMING = """
    SELECT pg_catalog.pg_terminate_backend(activity.pid, %(wait)s) AS ended
      FROM ROWS FROM (
               pg_catalog.unnest(%(pids)s::integer[]),
               pg_catalog.unnest(%(borns)s::pg_catalog.timestamptz[]),
               pg_catalog.unnest(%(highs)s::bigint[]),
               pg_catalog.unnest(%(lows)s::bigint[])
           ) AS ghost (pid, born, high, low)
      JOIN pg_catalog.pg_stat_activity AS activity
        ON activity.pid OPERATOR(pg_catalog.=) ghost.pid
       AND activity.backend_start OPERATOR(pg_catalog.=) ghost.born
     WHERE EXISTS (
           SELECT FROM pg_catalog.pg_locks AS held
            WHERE held.pid OPERATOR(pg_catalog.=) ghost.pid
              AND held.locktype OPERATOR(pg_catalog.=) 'advisory' AND held.granted
              AND held.database OPERATOR(pg_catalog.=) (
                  SELECT oid FROM pg_catalog.pg_database
                   WHERE datname OPERATOR(pg_catalog.=) pg_catalog.current_database()
              )
              AND held.classid OPERATOR(pg_catalog.=) ghost.high::pg_catalog.oid
              AND held.objid OPERATOR(pg_catalog.=) ghost.low::pg_catalog.oid
              AND held.objsubid OPERATOR(pg_catalog.=) 1
     )
"""
ORPHANED = """
    SELECT orphan.pid, orphan.born,
           CASE
               WHEN activity.pid IS NULL THEN true
               WHEN activity.usesysid IS DISTINCT FROM (
                   SELECT oid FROM pg_catalog.pg_roles
                    WHERE rolname OPERATOR(pg_catalog.=) SESSION_USER
               ) THEN true
               WHEN pg_catalog.left(activity.query, pg_catalog.length(orphan.token))
                    OPERATOR(pg_catalog.=) orphan.token
               THEN pg_catalog.pg_terminate_backend(activity.pid, %(wait)s)
               WHEN (
                   activity.state IS NULL
                   OR activity.state OPERATOR(pg_catalog.=) 'disabled'
                   OR activity.query OPERATOR(pg_catalog.~) %(bare)s
               ) AND EXISTS (
                   SELECT FROM pg_catalog.pg_locks AS held
                    WHERE held.pid OPERATOR(pg_catalog.=) activity.pid
                      AND held.locktype OPERATOR(pg_catalog.=) 'advisory' AND held.granted
                      AND held.database OPERATOR(pg_catalog.=) (
                          SELECT oid FROM pg_catalog.pg_database
                           WHERE datname OPERATOR(pg_catalog.=) pg_catalog.current_database()
                      )
                      AND held.classid OPERATOR(pg_catalog.=) orphan.high::pg_catalog.oid
                      AND held.objid OPERATOR(pg_catalog.=) orphan.low::pg_catalog.oid
                      AND held.objsubid OPERATOR(pg_catalog.=) 1
               )
               THEN pg_catalog.pg_terminate_backend(activity.pid, %(wait)s)
               ELSE true
           END AS settled
      FROM ROWS FROM (
               pg_catalog.unnest(%(pids)s::integer[]),
               pg_catalog.unnest(%(borns)s::pg_catalog.timestamptz[]),
               pg_catalog.unnest(%(tokens)s::pg_catalog.text[]),
               pg_catalog.unnest(%(highs)s::bigint[]),
               pg_catalog.unnest(%(lows)s::bigint[])
           ) AS orphan (pid, born, token, high, low)
      LEFT JOIN pg_catalog.pg_stat_activity AS activity
        ON activity.pid OPERATOR(pg_catalog.=) orphan.pid
       AND activity.backend_start OPERATOR(pg_catalog.=) orphan.born
"""
FENCING = "pg_catalog.pg_advisory_lock(%(fence)s::bigint) AS fenced"
BARE_COMMANDS = r"^(BEGIN|COMMIT|ROLLBACK|SAVEPOINT|RELEASE)\y"
TAGGED_COMMANDS_VERSION = 160000
ENDING_CLAIM_MILLISECONDS = 1000
CUT_SECONDS = 0.5
CONNECT_SECONDS = 5
QUEUED_SETUP_SECONDS = 60.0
CLOCK_SECONDS = 5.0
ENDABLE = (
    "SELECT pg_catalog.has_function_privilege("
    "'pg_catalog.pg_terminate_backend(integer, bigint)', 'EXECUTE') AS may"
)
PROBE_POOL_SECONDS = 1.0
GHOST_SECONDS = 1.0
SETTLE_SECONDS = 5.0
POOL_STOP_SECONDS = 1.0
LAST_CUT_SECONDS = 0.05
SETTLE_PASS_SECONDS = 0.5
ENDING = (
    "SELECT pg_catalog.pg_terminate_backend(pid, %(wait)s) FROM pg_catalog.pg_stat_activity "
    "WHERE pid OPERATOR(pg_catalog.=) %(pid)s AND backend_start OPERATOR(pg_catalog.=) %(born)s "
    "AND state_change OPERATOR(pg_catalog.=) %(seen)s"
)
HOLDERS = """
    SELECT pg_catalog.count(*) AS holders
      FROM pg_catalog.pg_locks AS held
      JOIN pg_catalog.pg_stat_activity AS activity
        ON activity.pid OPERATOR(pg_catalog.=) held.pid
     WHERE held.locktype OPERATOR(pg_catalog.=) 'advisory' AND held.granted
       AND held.database OPERATOR(pg_catalog.=) (
           SELECT oid FROM pg_catalog.pg_database
            WHERE datname OPERATOR(pg_catalog.=) pg_catalog.current_database()
       )
       AND held.classid OPERATOR(pg_catalog.=) %(high)s::pg_catalog.oid
       AND held.objid OPERATOR(pg_catalog.=) %(low)s::pg_catalog.oid
       AND held.objsubid OPERATOR(pg_catalog.=) 1
       AND pg_catalog.pg_has_role(activity.usesysid, ({role}), 'MEMBER')
"""
SETTERS = HOLDERS.format(
    role="SELECT oid FROM pg_catalog.pg_roles WHERE rolname OPERATOR(pg_catalog.=) CURRENT_USER"
)
JIT_AVAILABLE = "SELECT pg_catalog.pg_jit_available() AS available"
UNTIMED = (
    "SELECT pg_catalog.set_config(name, '0', false) FROM pg_catalog.pg_settings "
    "WHERE name OPERATOR(pg_catalog.=) ANY ('{transaction_timeout,"
    "idle_in_transaction_session_timeout}'::pg_catalog.text[])"
)
HOLDING_META = (
    "SELECT a.pid, a.usename AS role, a.application_name AS application "
    "FROM pg_catalog.pg_locks l JOIN pg_catalog.pg_stat_activity a "
    "ON a.pid OPERATOR(pg_catalog.=) l.pid "
    "WHERE l.locktype OPERATOR(pg_catalog.=) 'relation' AND l.granted "
    "AND l.mode OPERATOR(pg_catalog.<>) 'AccessShareLock' "
    "AND l.relation OPERATOR(pg_catalog.=) %(meta)s::pg_catalog.regclass "
    "AND l.pid OPERATOR(pg_catalog.<>) ALL (%(ours)s::pg_catalog.int4[]) "
    "GROUP BY a.pid, a.usename, a.application_name, a.xact_start "
    "ORDER BY a.xact_start NULLS LAST, a.pid LIMIT 5"
)
OLDEST_SNAPSHOTS = (
    "SELECT a.pid, a.usename AS role, a.application_name AS application "
    "FROM pg_catalog.pg_stat_activity a "
    "WHERE a.datname OPERATOR(pg_catalog.=) pg_catalog.current_database() "
    "AND (a.backend_xmin IS NOT NULL OR a.backend_xid IS NOT NULL) "
    "AND a.pid OPERATOR(pg_catalog.<>) ALL (%(ours)s::pg_catalog.int4[]) "
    "ORDER BY a.xact_start NULLS LAST, a.pid LIMIT 5"
)
UNCOMPILED = ("SELECT pg_catalog.set_config('jit', 'off', true)", {})
KEPT_UNCOMPILED = (
    "SELECT pg_catalog.set_config('tinyjobs.jit', CASE WHEN kept.jit "
    "OPERATOR(pg_catalog.<>) ''::pg_catalog.text THEN kept.jit "
    "ELSE pg_catalog.current_setting('jit') END, true), "
    "pg_catalog.set_config('jit', 'off', true) "
    "FROM (SELECT pg_catalog.current_setting('tinyjobs.jit', true) AS jit) AS kept",
    {},
)
RECOMPILED = (
    "SELECT pg_catalog.set_config('jit', kept.jit, true), "
    "pg_catalog.set_config('tinyjobs.jit', '', true) "
    "FROM (SELECT pg_catalog.current_setting('tinyjobs.jit', true) AS jit) AS kept "
    "WHERE kept.jit OPERATOR(pg_catalog.<>) ''::pg_catalog.text"
)
ENQUEUE_BATCH = 1000
ENQUEUE_BATCH_BYTES = 64 * 2**20
INSERT_ROUNDS = 50
RETRIED_ERRORS = (errors.DeadlockDetected, errors.SerializationFailure, errors.IdleSessionTimeout)
RETRIES = 3
LIMITED_SLICES = 8
RECOUNT_SECONDS = 30.0
RELEASE_BATCH = 5000
UNTIMED_UPGRADE = "SELECT pg_catalog.set_config('statement_timeout', '0', true)"
SETTLE_BATCH = 100
READS_TO_SEE_A_CLOSE = 2
PSYCOPG_OPTIONS = frozenset({"prepare_threshold", "context"})
PIPELINED = psycopg.Pipeline.is_supported()
POLLABLE = hasattr(select, "poll")
HELD = all(
    hasattr(kind, name)
    for kind, name in (
        (psycopg.Connection, "_pipeline_nolock"),
        (psycopg.AsyncConnection, "_pipeline_nolock"),
        (psycopg.Cursor, "_execute_gen"),
        (psycopg.AsyncCursor, "_execute_gen"),
        (psycopg.Pipeline, "_fetch_gen"),
        (psycopg.AsyncPipeline, "_fetch_gen"),
    )
)
URI_SCHEME = re.compile(r"^\s*postgres(?:ql)?://", re.IGNORECASE)
SECRET_SETTING = re.compile(r"password\s*=\s*(?:'((?:[^'\\]|\\.)*)'|([^\s&]+))")
LOST_STATES = frozenset({"57P01", "57P02", "57P05"})
WAKE_ERRORS = (psycopg.Error, PoolTimeout)

logger = logging.getLogger("tinyjobs.postgres")

T = TypeVar("T")
Steps = Generator[tuple[Any, ...], list[dict[str, Any]], T]


class PostgresBackend(BaseBackend):
    transient_errors = (psycopg.OperationalError, PoolTimeout)
    capabilities = Capabilities(
        priority=True,
        delayed=True,
        dedup=True,
        transactional_enqueue=True,
        retention=True,
        schedules=True,
        max_payload_bytes=None,
        result_ttl=True,
        loop_bound=True,
        limits=True,
        after=True,
        steps=True,
        claim_by_id=True,
        wakes_workers=True,
    )

    def __init__(
        self,
        conninfo: str,
        *,
        prefix: str = DEFAULT_PREFIX,
        schema: str | None = None,
        clock: Clock | None = None,
        min_connections: int = DEFAULT_MIN_CONNECTIONS,
        max_connections: int = DEFAULT_MAX_CONNECTIONS,
        pool_timeout: float = DEFAULT_POOL_TIMEOUT,
        statement_timeout: float | None = DEFAULT_STATEMENT_TIMEOUT,
        notify: bool = True,
        **connection_options: Any,
    ) -> None:
        if statement_timeout is not None and not (
            SHORTEST_STATEMENT_SECONDS <= statement_timeout <= LONGEST_STATEMENT_SECONDS
        ):
            raise ConfigurationError(
                f"statement_timeout must be None or between {SHORTEST_STATEMENT_SECONDS} "
                f"and {LONGEST_STATEMENT_SECONDS:g} seconds, not {statement_timeout!r}"
            )
        conninfo = _lowered(conninfo)
        _parsed(conninfo)
        _refuse_unknown(connection_options)
        self._conninfo = conninfo
        self._tables = Tables(prefix, schema)
        self._clock = FollowingClock() if clock is None else clock
        self._following = isinstance(self._clock, FollowingClock)
        self._queries = Queries(self._tables, self._following)
        self._reading = asyncio.Lock()
        self._read = False
        self._notify = notify
        self._woken: OrderedDict[str, float] = OrderedDict()
        self._waiting: set[str] = set()
        self._waking: asyncio.Task | None = None
        self._sending: set[asyncio.Task] = set()
        self._heard: dict[str, int] = {}
        self._listened: set[str] = set()
        self._hearing = 0
        self._marks: dict[str, int] = {}
        self._ghosts: dict[str, _Ghost] = {}
        self._limited: set[str] = set()
        self._probing: asyncio.Lock | None = None
        self._probe: psycopg.AsyncConnection | None = None
        self._probers = 0
        self._orphans: dict[tuple[int, Any], _Mark] = {}
        self._fresh = False
        self._unended = False
        self._swept = -math.inf
        self._silenced = -math.inf
        self._answered = -math.inf
        self._progressed = -math.inf
        self._sweeping = asyncio.Lock()
        self._waiters: dict[asyncio.Event, frozenset[str]] = {}
        self._listening: asyncio.Task | None = None
        self._connection_options = connection_options
        self._joined: weakref.WeakKeyDictionary[Any, bool] = weakref.WeakKeyDictionary()
        self._unplaced = self._queries
        self._schemas: list[str] | None = None
        self._identity: tuple[Any, ...] | None = None
        self._compiling = False
        self._channel: str | None = None
        self._releasing = False
        self._beside = False
        self._statement_timeout = statement_timeout
        self._pool_timeout = pool_timeout
        self._opening: asyncio.Future[None] | None = None
        self._closing: asyncio.Future[None] | None = None
        self._closed = False
        self._spent = False
        self._largest = max_connections
        self._smallest = min_connections
        self._demanding = threading.Lock()
        self._reserved: dict[object, int] = {}
        self._batches = Batches(self._settled_batch, SETTLE_BATCH)
        self._alone = 0
        self._sizes = self._wanted()
        self._pool = self._new_pool()

    def reserve(self, owner: object, jobs: int) -> int:
        with self._demanding:
            if jobs < 0:
                self._reserved.pop(owner, None)
            else:
                self._reserved[owner] = jobs + SPARE_CONNECTIONS
            reserved = sum(self._reserved.values())
        return max(1, math.ceil(reserved / self._largest))

    def _wanted(self) -> tuple[int, int]:
        with self._demanding:
            reserved = sum(self._reserved.values())
        return min(max(self._smallest, reserved), self._largest), self._largest

    async def _resized(self) -> None:
        wanted = self._wanted()
        if wanted != self._sizes:
            self._sizes = wanted
            await self._pool.resize(*wanted)

    async def spare(self) -> None:
        if not self._closed:
            await self._resized()

    def _new_pool(self) -> AsyncConnectionPool:
        smallest, largest = self._sizes
        return _Pool(
            self._conninfo,
            min_size=smallest,
            max_size=largest,
            timeout=self._pool_timeout,
            max_idle=MAX_IDLE_SECONDS,
            num_workers=POOL_WORKERS,
            max_lifetime=MAX_LIFETIME_SECONDS,
            open=False,
            kwargs=self._pooled_options(),
            connection_class=_Answering,
            configure=self._configure,
            name="tinyjobs",
        )

    @classmethod
    def check_options(cls, conninfo: str, /, **options: Any) -> None:
        named = {
            name
            for name, parameter in inspect.signature(cls.__init__).parameters.items()
            if parameter.kind is inspect.Parameter.KEYWORD_ONLY
        }
        _parsed(_lowered(conninfo))
        _refuse_unknown({key: value for key, value in options.items() if key not in named})

    @classmethod
    def from_url(
        cls, url: str, *, clock: Clock | None = None, **options: Any
    ) -> "PostgresBackend":
        return cls(url, clock=clock, **options)

    async def setup(self) -> None:
        await self._open()
        async with self._connection() as connection:
            placed = await self._placed(connection)
            stored = await self._stored_version(connection, placed) if placed.meta else None
            complete = (
                placed.tables == len(TABLE_KINDS)
                and stored == SCHEMA_VERSION
                and (self._beside or not await self._misplaced(connection, placed))
            )
        if not complete:
            for attempt in range(SETUP_ATTEMPTS):
                try:
                    await self._create()
                    break
                except (*CREATION_RACES, errors.LockNotAvailable):
                    if attempt == SETUP_ATTEMPTS - 1:
                        raise
        skipped: set[str] = set()
        if not complete:
            async with self._connection() as connection:
                placed = await self._placed(connection)
                rebuilding = placed.tables == len(TABLE_KINDS) and bool(
                    await self._misplaced(connection, placed)
                )
            if rebuilding:
                skipped = await self._rebuild_indexes()
        async with self._connection() as connection:
            placed = await self._placed(connection)
            if placed.tables != len(TABLE_KINDS):
                raise ConfigurationError(
                    f"some tinyjobs tables for prefix {self._tables.prefix!r} are missing "
                    f"although the meta table records schema version {SCHEMA_VERSION}; "
                    "restore them or drop the rest so setup creates them again"
                )
            await self._check_indexes(connection, placed, skipped)
            queries = placed.queries
            rows = await _fetch(connection, queries.identity, {})
            if not rows:
                await connection.execute(placed.within.instance(), {})
                rows = await _fetch(connection, queries.identity, {})
            cluster = await _fetch(connection, queries.cluster_readable, {})
            if cluster[0]["readable"]:
                cluster = await _fetch(connection, queries.cluster, {})
            async with _within(connection):
                await connection.execute("SELECT pg_catalog.set_config('jit', 'on', true)")
                [compiling] = await _fetch(connection, JIT_AVAILABLE, {})
        self._compiling = compiling["available"]
        self._identity = _identity_of(rows[0], cluster[0].get("cluster"))
        self._channel = f"tinyjobs_{hashlib.sha256(rows[0]['instance'].encode()).hexdigest()[:24]}"
        self._queries = queries
        self._limited.clear()
        await self._now()

    def _trusted_placement(self, found: list[dict[str, Any]]) -> list[dict[str, Any]]:
        trusted = {row["name"] for row in found if row["owned"]}
        first: dict[str, dict[str, Any]] = {}
        kept: dict[str, dict[str, Any]] = {}
        for row in found:
            first.setdefault(row["name"], row)
            if row["owned"] or row["name"] not in trusted:
                kept.setdefault(row["name"], row)
        ignored = sorted(
            {row["schema"] for name, row in first.items() if row is not kept[name]}
        )
        if ignored:
            logger.warning(
                "setup passed over tinyjobs tables for prefix %r in schemas %s, which roles "
                "this one does not trust own, for those of the same names later on the "
                "search_path",
                self._tables.prefix,
                ", ".join(repr(name) for name in ignored),
            )
        return list(kept.values())

    async def _placed(self, connection: psycopg.AsyncConnection) -> "_Placement":
        tables = self._tables
        schemas = [tables.requested] if tables.requested else list(self._schemas or ())
        found = await _fetch(
            connection,
            self._unplaced.placement,
            {
                "names": [f"{tables.prefix}_{kind}" for kind in TABLE_KINDS],
                "schemas": schemas,
            },
        )
        if found:
            found = self._trusted_placement(found)
            if len({row["schema"] for row in found}) > 1:
                raise ConfigurationError(
                    f"the tinyjobs tables for prefix {tables.prefix!r} resolve to more "
                    "than one schema on this connection's search_path; pass schema= "
                    "to name the one to use"
                )
            schema, count = found[0]["schema"], len(found)
            owned = all(row["owned"] for row in found)
            meta = any(row["name"] == f"{tables.prefix}_meta" for row in found)
            schema_missing = False
        else:
            meta = False
            schema = schemas[0] if schemas else None
            if schema is None:
                raise ConfigurationError(
                    "no schema on this connection's search_path exists to create the "
                    "tinyjobs tables in; pass schema= or fix the search_path"
                )
            kept = await _fetch(connection, self._unplaced.schema_trust, {"schema": schema})
            owned, count, schema_missing = all(row["owned"] for row in kept), 0, not kept
        if not owned:
            raise ConfigurationError(
                f"the tinyjobs tables for prefix {tables.prefix!r} or their schema "
                f"{schema!r} belong to a role that does not hold the connecting user's "
                "privileges, or carry a TRIGGER or REFERENCES grant to such a role or code it owns "
                "(a trigger, constraint, default, index or policy function, operator or type), "
                "on them or on a table that inherits from them or references them by a foreign "
                "key; "
                "tinyjobs only uses tables and schemas owned by its own role or by a role "
                "that can act as it, so pass schema= with one it owns, or revoke the grant "
                "or drop that code"
            )
        within = tables.within(schema)
        return _Placement(within, Queries(within, self._following), count, meta, schema_missing)

    async def _misplaced(
        self, connection: psycopg.AsyncConnection, placed: "_Placement"
    ) -> list[dict[str, Any]]:
        prefix = self._tables.prefix
        schema = placed.within.schema
        indexes = await _fetch(
            connection,
            self._unplaced.misplaced_indexes,
            {
                "schema": schema,
                "indexes": [f"{prefix}_{name}" for name, _, _ in INDEXES],
                "tables": [f"{prefix}_{kind}" for _, kind, _ in INDEXES],
                "uniques": [unique for _, _, unique in INDEXES],
            },
        )
        statistics = await _fetch(
            connection,
            self._unplaced.missing_statistics,
            {
                "schema": schema,
                "statistics": [f"{prefix}_{name}" for name, _ in STATISTICS],
                "described": [f"{prefix}_{kind}" for _, kind in STATISTICS],
            },
        )
        return indexes + statistics

    async def _rebuild_indexes(self) -> set[str]:
        prefix = self._tables.prefix
        unique = {f"{prefix}_{name}" for name, _, is_unique in INDEXES if is_unique}
        skipped: set[str] = set()
        async with (
            await psycopg.AsyncConnection.connect(
                self._conninfo, **self._direct_options()
            ) as connection,
            await psycopg.AsyncConnection.connect(
                self._conninfo, **self._direct_options()
            ) as holding,
        ):
            for statement, parameters in self._settings():
                await connection.execute(statement, parameters)
                await holding.execute(statement, parameters)
            await connection.execute(
                "SELECT pg_catalog.set_config('statement_timeout', '0', false), "
                "pg_catalog.set_config('lock_timeout', %(wait)s, false)",
                {"wait": f"{REBUILD_LOCK_SECONDS}s"},
            )
            await holding.execute(
                "SELECT pg_catalog.set_config('lock_timeout', %(pause)s, false)",
                {"pause": f"{int(REBUILD_LOCK_PAUSE * 1000)}ms"},
            )
            for untimed in (connection, holding):
                await untimed.execute(UNTIMED)
            placed = await self._placed(connection)
            if not await _fetch(connection, placed.queries.identity, {}):
                await connection.execute(placed.within.instance(), {})
            ours = [connection.info.backend_pid, holding.info.backend_pid]
            first = await self._lock_for_rebuild(connection, holding, placed)
            if first is None:
                return skipped
            placed = await self._placed(connection)
            schema = placed.within.schema.replace('"', '""').replace("%", "%%")
            statements = {
                f"{prefix}_{name}": statement
                for name, statement in {
                    **placed.within.indexes(concurrently=True),
                    **placed.within.statistics(),
                }.items()
            }
            arbiters = {f"{prefix}_{name}" for name in ARBITERS}
            waited = not first
            misplaced = await self._misplaced(connection, placed)
            for row in sorted(misplaced, key=lambda row: row["name"] not in unique):
                name = row["name"]
                if not first and name in unique:
                    held = await self._sessions(
                        connection, HOLDING_META, ours, meta=placed.within.meta
                    )
                    raise ConfigurationError(
                        f"setup could not rebuild the tinyjobs index {name}, which keeps jobs "
                        f"unique: the rebuild lock, a row lock on the tinyjobs meta table, stayed "
                        f"taken for {REBUILD_LOCK_SECONDS}s{held}; another tinyjobs setup lets "
                        "go once it ends, any other session must end its transaction, then run "
                        "setup again"
                    )
                if waited and name not in unique:
                    logger.warning(
                        "setup left the tinyjobs index %s for the next setup, since a "
                        "transaction still holds its table; jobs still run without it, more "
                        "slowly",
                        name,
                    )
                    skipped.add(name)
                    continue
                dropping = "" if name in arbiters else "CONCURRENTLY "
                try:
                    if row["on_its_table"]:
                        await connection.execute(
                            f'DROP INDEX {dropping}IF EXISTS "{schema}"."{name}"', {}
                        )
                    await connection.execute(statements[name], {})
                except errors.UniqueViolation:
                    raise ConfigurationError(
                        await self._duplicates(connection, name, placed.within.jobs)
                    ) from None
                except UNREBUILT as error:
                    waited = True
                    if name in unique:
                        oldest = await self._sessions(
                            connection, OLDEST_SNAPSHOTS, ours
                        )
                        raise ConfigurationError(
                            f"setup could not rebuild the tinyjobs index {name}, which keeps "
                            f"jobs unique, within {REBUILD_LOCK_SECONDS}s ({error}); building "
                            "it concurrently waits for every transaction open in this database, "
                            f"not only those using the table{oldest}; end them, then run setup "
                            "again"
                        ) from None
                    logger.warning(
                        "setup could not rebuild the tinyjobs index %s within %ss (%s); jobs "
                        "still run without it, more slowly, and the next setup tries again",
                        name,
                        REBUILD_LOCK_SECONDS,
                        error,
                    )
                    skipped.add(name)
        return skipped

    async def _lock_for_rebuild(
        self,
        connection: psycopg.AsyncConnection,
        holding: psycopg.AsyncConnection,
        placed: "_Placement",
    ) -> bool | None:
        deadline = time.monotonic() + REBUILD_LOCK_SECONDS
        waited = False
        while True:
            taken = await _held(holding, placed.within.meta)
            if taken and not waited:
                return True
            if not await self._misplaced(connection, placed):
                return None
            if taken or time.monotonic() >= deadline:
                return False
            waited = True
            await asyncio.sleep(REBUILD_LOCK_PAUSE)

    async def _sessions(
        self, connection: psycopg.AsyncConnection, query: str, ours: list[int], **parameters: Any
    ) -> str:
        try:
            rows = await _fetch(connection, query, {"ours": ours, **parameters})
        except psycopg.Error:
            return ""
        if not rows:
            return ""
        named = ", ".join(
            f"pid {row['pid']} (role {row['role']!r}, application {row['application']!r})"
            for row in rows
        )
        return f"; open now: {named}"

    async def _lockers(
        self, connection: psycopg.AsyncConnection, query: str, key: int, **parameters: Any
    ) -> int:
        key %= 2**64
        [row] = await _fetch(
            connection, query, {"high": key >> 32, "low": key & 0xFFFFFFFF, **parameters}
        )
        return row["holders"]

    async def _duplicates(
        self, connection: psycopg.AsyncConnection, name: str, jobs: str
    ) -> str:
        if name != f"{self._tables.prefix}_jobs_dedup":
            return (
                f"setup could not rebuild the tinyjobs index {name} because rows it must keep "
                "unique are duplicated"
            )
        cursor = await connection.execute(
            f"SELECT pg_catalog.string_agg(id, ', ' ORDER BY id) AS ids FROM {jobs} "
            "WHERE dedup_digest IS NOT NULL "
            "AND status IN ('queued', 'held', 'waiting', 'running') "
            "GROUP BY dedup_digest HAVING pg_catalog.count(*) > 1 LIMIT 5",
            {},
        )
        groups = "; ".join(row["ids"] for row in await cursor.fetchall())
        return (
            f"setup could not rebuild the tinyjobs index {name}: while it was missing, "
            f"jobs sharing a dedup key became active more than once (jobs {groups}); cancel "
            "all but one of each group and run setup again"
        )

    async def _check_indexes(
        self, connection: psycopg.AsyncConnection, placed: "_Placement", skipped: set[str]
    ) -> None:
        rows = [row for row in await self._misplaced(connection, placed) if row["name"] not in skipped]
        if rows:
            names = ", ".join(row["name"] for row in rows)
            raise ConfigurationError(
                f"the tinyjobs indexes {names} in schema {placed.within.schema!r} are "
                "missing or are not the ones tinyjobs creates, which happens when another "
                "relation already holds their names; drop or rename it and run setup again"
            )

    async def _create(self) -> None:
        async with self._transaction() as connection:
            await connection.execute(
                f"SET LOCAL lock_timeout = '{SETUP_LOCK_SECONDS}s'"
            )
            await self._lock_for_setup(connection)
            placed = await self._placed(connection)
            stored = await self._stored_version(connection, placed) if placed.meta else None
            if stored is None and placed.tables:
                stored = UPGRADABLE_VERSIONS[0]
            if stored is not None and stored > SCHEMA_VERSION:
                raise NewerStoreError(
                    f"postgres schema version {stored} is newer than this tinyjobs "
                    f"build understands ({SCHEMA_VERSION}); upgrade the package"
                )
            if stored == SCHEMA_VERSION:
                return
            if stored in UPGRADABLE_VERSIONS:
                await connection.execute(UNTIMED_UPGRADE)
            statements = (
                placed.within.extension()
                if stored in EXTENDABLE_VERSIONS
                else placed.within.ddl(schema_missing=placed.schema_missing)
            )
            for statement in statements:
                await connection.execute(statement, {})
            created = await self._placed(connection)
            if created.tables != len(TABLE_KINDS) or created.within.schema != placed.within.schema:
                raise ConfigurationError(
                    f"the tinyjobs tables for prefix {self._tables.prefix!r} changed while "
                    "setup created them; run setup again"
                )
            if stored in UPGRADABLE_VERSIONS:
                checks = await _fetch(
                    connection,
                    self._unplaced.status_checks,
                    {"schema": created.within.schema, "table": f"{self._tables.prefix}_jobs"},
                )
                for statement in created.within.upgrade([row["name"] for row in checks]):
                    await connection.execute(statement, {})
            if stored in EXTENDABLE_VERSIONS:
                await connection.execute(created.within.versioned(), {})
            for statement in created.within.seeds():
                await connection.execute(statement, {})

    async def _lock_for_setup(self, connection: psycopg.AsyncConnection) -> None:
        key = {"key": self._tables.lock}
        for _ in range(2):
            cursor = await connection.execute(
                "SELECT pg_catalog.pg_try_advisory_xact_lock(%(key)s) AS taken", key
            )
            if (await cursor.fetchone())["taken"]:
                return
            if await self._lockers(connection, SETTERS, self._tables.lock):
                break
        else:
            logger.warning(
                "a session whose role cannot become this one holds the tinyjobs setup "
                "lock for prefix %r; creating the tables without it",
                self._tables.prefix,
            )
            return
        patience = max(SETUP_LOCK_SECONDS, min(SETUP_WAIT_SECONDS, _left() - SETUP_LOCK_SECONDS))
        try:
            async with connection.transaction():
                await connection.execute(
                    "SELECT pg_catalog.set_config('lock_timeout', %(wait)s, true), "
                    "pg_catalog.set_config('statement_timeout', %(statement)s, true)",
                    {
                        "wait": f"{int(patience * 1000)}ms",
                        "statement": f"{int((patience + SETUP_LOCK_SECONDS) * 1000)}ms",
                    },
                )
                await connection.execute("SELECT pg_catalog.pg_advisory_xact_lock(%(key)s)", key)
        except errors.LockNotAvailable:
            logger.warning(
                "another session has held the tinyjobs setup lock for prefix %r for "
                "%.0fs; creating the tables without it",
                self._tables.prefix,
                patience,
            )
        await connection.execute(
            "SELECT pg_catalog.set_config('lock_timeout', %(wait)s, true), "
            "pg_catalog.set_config('statement_timeout', %(statement)s, true)",
            {"wait": f"{SETUP_LOCK_SECONDS}s", "statement": self._statement_setting()},
        )

    async def _open(self) -> None:
        failed = self._opening
        if failed is not None and failed.done() and not self._closed and (
            failed.cancelled() or failed.exception() is not None
        ):
            self._opening, self._spent = None, self._pool.closed
        if self._opening is None:
            if self._closed:
                raise PoolClosed(f"the pool {self._pool.name!r} is closed")
            if self._spent:
                self._pool, self._spent = self._new_pool(), False
            with spared_until_close():
                self._opening = asyncio.ensure_future(
                    self._pool.open(wait=True, timeout=self._pool_timeout)
                )
            self._opening.add_done_callback(_settled)
        opening = self._opening
        try:
            await self._forgetting(sheltered(opening))
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if self._closed and opening.cancelled() and not (current and current.cancelling()):
                raise PoolClosed(f"the pool {self._pool.name!r} is closed") from None
            raise
        except BaseException:
            if self._opening is opening:
                self._opening = None
                self._spent = self._pool.closed
            raise

    async def close(self) -> None:
        self._closed = True
        if self._closing is None:
            with spared_until_close():
                self._closing = asyncio.ensure_future(self._shut())
            self._closing.add_done_callback(_settled)
        await sheltered(self._closing)

    async def _shut(self) -> None:
        waking, self._waking = self._waking, None
        if waking is not None:
            waking.cancel()
        sending = tuple(self._sending)
        if sending:
            _, unsent = await asyncio.wait(
                sending, timeout=min(SETTLE_PASS_SECONDS, max(0.0, final_left()))
            )
            for task in unsent:
                task.cancel()
            if unsent:
                await asyncio.wait(unsent)
        opening = self._opening
        if opening is not None and not opening.done():
            opening.cancel()
            await asyncio.wait({opening})
        listening, self._listening = self._listening, None
        if listening is not None:
            listening.cancel()
            await asyncio.wait({listening})
        for event in self._waiters:
            event.set()
        settling = min(SETTLE_SECONDS, final_left())
        if (self._ghosts or self._orphans) and self._answered >= self._silenced and settling > 0:
            with suppress(psycopg.Error, PoolTimeout, PoolClosed, TimeoutError):
                async with asyncio.timeout(settling):
                    while True:
                        passing = min(SETTLE_PASS_SECONDS, max(0.0, final_left()))
                        with until(time.monotonic() + passing):
                            async with asyncio.timeout(passing):
                                await self._exorcise()
                        if not self._orphans and all(
                            ghost.stale for ghost in self._ghosts.values()
                        ):
                            break
                        await asyncio.sleep(GHOST_SECONDS)
        await self._pool.stop_connecting()
        await self._pool.close(timeout=POOL_STOP_SECONDS)
        await self._batches.close(
            PoolClosed("the backend was closed"),
            min(SETTLE_PASS_SECONDS, max(0.0, final_left())),
        )

    async def wait_for_jobs(
        self, *, worker_id: str, queues: Sequence[str], timeout: float
    ) -> None:
        if self._ghosts or self._orphans:
            timeout = min(timeout, self._pause())
        if not self._notify or self._closed or self._channel is None:
            await asyncio.sleep(timeout)
            return
        if self._listening is None:
            with spared_until_close():
                self._listening = asyncio.create_task(
                    self._listen(), name="tinyjobs-postgres-listen"
                )
        wanted = frozenset(_noticed(queue) for queue in queues)
        self._listened.update(wanted)
        mark = self._marks.get(worker_id, 0)
        if any(self._heard.get(queue, 0) > mark for queue in wanted):
            return
        event = asyncio.Event()
        self._waiters[event] = wanted
        try:
            with suppress(TimeoutError):
                await asyncio.wait_for(event.wait(), timeout)
        finally:
            self._waiters.pop(event, None)

    async def _listen(self) -> None:
        options = {
            key: value for key, value in self._direct_options().items() if key != "row_factory"
        }
        while True:
            try:
                async with await _Answering.connect(self._conninfo, **options) as connection:
                    await connection.execute(f'LISTEN "{self._channel}"')
                    self._hear(None)
                    async for notice in connection.notifies():
                        self._hear(notice.payload)
            except psycopg.Error as error:
                logger.debug("listening for new jobs failed: %s", error)
            await asyncio.sleep(LISTEN_RETRY_SECONDS)

    def _hear(self, queue: str | None) -> None:
        self._hearing += 1
        for event, wanted in self._waiters.items():
            if queue is None or queue in wanted:
                event.set()
        if queue is not None and queue in self._listened:
            self._heard[queue] = self._hearing

    async def follow_clock(self) -> None:
        await self._now()

    async def enqueue(self, job: Job) -> Job:
        return (await self.enqueue_many([job]))[0]

    async def enqueue_many(self, jobs: Sequence[Job]) -> list[Job]:
        if not jobs:
            return []
        refuse_parents_among(jobs)
        now = await self._now()
        due: set[str] = set()
        ordered, places, copies = _lock_order(jobs)
        for attempt in range(RETRIES):
            try:
                if not _split(ordered):
                    async with self._connection() as connection:
                        stored = await self._insert(connection, ordered, now, due)
                else:
                    async with self._transaction() as connection:
                        stored = []
                        for batch in _batches(ordered):
                            stored.extend(await self._insert(connection, batch, now, due))
                break
            except RETRIED_ERRORS as error:
                if attempt == RETRIES - 1:
                    raise
                logger.warning("retrying a postgres enqueue after %s", error)
        await self._wake(due)
        await self._settle_sent(stored, now)
        return _in_order(places, copies, len(jobs), stored)

    async def _settle_sent(self, jobs: Sequence[Job], now: float) -> None:
        waiting = {job.id: job for job in jobs if job.status is JobStatus.WAITING}
        if not waiting:
            return
        try:
            settled = await self._rows(
                self._queries.settle_sent, self._at(now, ids=list(waiting))
            )
            if not settled[0]["settled"]:
                return
            await self._wake(set(json.loads(settled[0]["woken"])))
            for row in await self._rows(self._queries.by_ids, {"ids": list(waiting)}):
                placed = job_from_row(row)
                job = waiting[placed.id]
                job.status, job.run_at = placed.status, placed.run_at
                job.finished_at, job.last_error = placed.finished_at, placed.last_error
        except AppClosedError:
            raise
        except Exception as error:
            logger.debug(
                "could not look again at the jobs just sent after another (%s); "
                "the reaper pass settles them",
                str(error) or type(error).__name__,
            )

    async def claim(
        self,
        *,
        worker_id: str,
        queues: Sequence[str],
        limit: int,
        lease_seconds: float,
        limits: Mapping[str, Limit] | None = None,
    ) -> list[Job]:
        if limit <= 0 or not queues:
            return []
        self._marks[worker_id] = self._hearing
        self._listened.update(_noticed(queue) for queue in queues)
        wanted = list(dict.fromkeys(queues))
        if not limits:
            rows, _ = await self._claimed(
                worker_id,
                lease_seconds,
                partial(self._claiming, wanted=wanted, worker_id=worker_id, limit=limit),
            )
            return [job_from_row(row) for row in rows]
        await self._ensure_limits(limits)
        claimed: list[Job] = []
        tokens: list[str] = []
        try:
            with until(time.monotonic() + lease_seconds / 2):
                for _ in range(LIMITED_SLICES):
                    asked = limit - len(claimed)
                    rows, token = await self._claimed(
                        worker_id,
                        lease_seconds,
                        partial(
                            self._claiming,
                            wanted=wanted,
                            worker_id=worker_id,
                            limit=asked,
                            limits=limits,
                        ),
                    )
                    tokens.append(token)
                    claimed += [job_from_row(row) for row in rows if row["id"] is not None]
                    missing = rows[0]["missing"]
                    if missing:
                        self._limited.difference_update(missing)
                        await self._ensure_limits(limits)
                    full = rows[0]["fresh_total"] == asked
                    if len(claimed) >= limit or not (missing or (rows[0]["held_total"] and full)):
                        break
        except BaseException:
            for token in tokens:
                self._ghosts[token] = _Ghost(worker_id, token, None, lease_seconds)
            if tokens:
                self._swept = -math.inf
            raise
        return claimed

    async def _ensure_limits(self, limits: Mapping[str, Limit]) -> None:
        missing = sorted(task for task in limits if task not in self._limited)
        if not missing:
            return
        inserted = await self._retrying(self._queries.ensure_limits, {"tasks": missing})
        if inserted:
            await self._recounted_from_running(sorted(row["task"] for row in inserted))
        self._limited.update(missing)

    async def _recounted_from_running(self, tasks: list[str]) -> None:
        queries = self._queries
        await self._recounted(
            (queries.settle_running, queries.lock_tasks), queries.recount_tasks, {"tasks": tasks}
        )

    async def claim_job(
        self, job_id: str, *, worker_id: str, lease_seconds: float
    ) -> Job | None:
        self._marks[worker_id] = self._hearing
        rows, _ = await self._claimed(
            worker_id,
            lease_seconds,
            partial(self._claiming_one, job_id=job_id, worker_id=worker_id),
        )
        return job_from_row(rows[0]) if rows else None

    async def _claimed(
        self,
        worker_id: str,
        lease_seconds: float,
        claiming: Callable[..., tuple[str, dict[str, Any]]],
    ) -> tuple[list[dict[str, Any]], str]:
        with until(time.monotonic() + lease_seconds / 2):
            if self._ghosts or self._orphans:
                await self._swept_within()
            now = await self._now()
            query, parameters = claiming(now=now, lease_seconds=lease_seconds)
            _LEFT.set(None)
            try:
                rows = await self._retrying(query, parameters)
            except BaseException as error:
                if _unanswered(error):
                    token = parameters["token"]
                    self._ghosts[token] = _Ghost(worker_id, token, _LEFT.get(), lease_seconds)
                    self._swept = -math.inf
                raise
        return rows, parameters["token"]

    async def _swept_within(self) -> None:
        with until(time.monotonic() + max(0.0, _left()) / 2):
            try:
                await self._haunted()
            except (psycopg.Error, PoolTimeout, TimeoutError) as error:
                logger.warning(
                    "could not hand back the jobs of postgres claims whose answer never arrived, "
                    "trying again later: %s",
                    error,
                )

    def _orphaned(self, pid: int, born: Any, mark: "_Mark") -> None:
        self._orphans[pid, born] = mark
        self._fresh = True
        self._swept = -math.inf

    def _pause(self) -> float:
        ghosts = self._ghosts.values()
        if self._orphans or not all(ghost.stale for ghost in ghosts):
            return GHOST_SECONDS
        return max(GHOST_SECONDS, min(ghost.lease for ghost in ghosts) / 3)

    async def _haunted(self) -> None:
        if self._fresh:
            left = _left()
            async with asyncio.timeout(None if left == math.inf else max(0.0, left)):
                await self._sweeping.acquire()
            try:
                woken = await self._pass() if self._fresh else set()
            finally:
                self._sweeping.release()
            await self._wake(woken)
            return
        if self._sweeping.locked() or time.monotonic() - self._swept < self._pause():
            return
        await self._exorcise()

    async def _exorcise(self) -> None:
        async with self._sweeping:
            woken = await self._pass()
        await self._wake(woken)

    async def _pass(self) -> set[str]:
        self._swept = time.monotonic()
        self._fresh = False
        ghosts = list(self._ghosts.values())
        orphans = list(self._orphans)
        async with self._connection() as connection:
            if orphans:
                await self._ended(connection, orphans)
            if not ghosts:
                return set()
            haunting = [ghost for ghost in ghosts if ghost.backend is not None]
            seen: list[dict[str, Any]] = []
            if haunting:
                keys = [_claim_key(ghost.token) % 2**64 for ghost in haunting]
                async with _within(connection):
                    await connection.execute(UNROLED)
                    [endable] = await _fetch(connection, ENDABLE, {})
                    if endable["may"]:
                        await connection.execute(
                            CLAIMING,
                            {
                                "pids": [ghost.backend[0] for ghost in haunting],
                                "borns": [ghost.backend[1] for ghost in haunting],
                                "highs": [key >> 32 for key in keys],
                                "lows": [key & 0xFFFFFFFF for key in keys],
                                "wait": ENDING_CLAIM_MILLISECONDS,
                            },
                        )
                    elif not all(ghost.warned for ghost in haunting):
                        for ghost in haunting:
                            ghost.warned = True
                        logger.warning(
                            "the postgres login role may not run pg_terminate_backend, so a claim "
                            "whose answer never arrived is not ended while it runs; its jobs come "
                            "back once it commits"
                        )
                async with _within(connection):
                    await connection.execute(UNROLED)
                    seen = await _fetch(
                        connection, ALIVE, {"pids": sorted({ghost.backend[0] for ghost in haunting})}
                    )
            rows = await _fetch(
                connection,
                self._queries.unclaim,
                {
                    "workers": sorted({ghost.worker_id for ghost in ghosts}),
                    "tokens": [ghost.token for ghost in ghosts],
                },
            )
        landed = {row["token"] for row in rows}
        for ghost in ghosts:
            if ghost.token in landed or _laid(ghost, seen):
                self._ghosts.pop(ghost.token, None)
        if rows:
            logger.warning(
                "handed back %d job(s) a postgres claim leased although its answer never arrived",
                len(rows),
            )
        return {row["queue"] for row in rows}

    async def _ended(
        self, connection: psycopg.AsyncConnection, orphans: list[tuple[int, Any]]
    ) -> None:
        unmarked = [orphan for orphan in orphans if self._orphans.get(orphan) is None]
        orphans = [orphan for orphan in orphans if orphan not in unmarked]
        marks = [self._orphans[orphan] for orphan in orphans]
        for orphan in unmarked:
            self._orphans.pop(orphan, None)
        if not orphans:
            return
        async with _within(connection):
            await connection.execute(UNROLED)
            [endable] = await _fetch(connection, ENDABLE, {})
            if endable["may"]:
                rows = await _fetch(
                    connection,
                    ORPHANED,
                    {
                        "pids": [pid for pid, _ in orphans],
                        "borns": [born for _, born in orphans],
                        "tokens": [mark.token for mark in marks],
                        "highs": [mark.fence >> 32 for mark in marks],
                        "lows": [mark.fence & 0xFFFFFFFF for mark in marks],
                        "wait": ENDING_CLAIM_MILLISECONDS,
                        "bare": BARE_COMMANDS,
                    },
                )
                settled = [(row["pid"], row["born"]) for row in rows if row["settled"]]
            else:
                settled = orphans
                if not self._unended:
                    self._unended = True
                    logger.warning(
                        "the postgres login role may not run pg_terminate_backend, so a "
                        "statement that did not stop when its time ran out keeps running "
                        "until it ends"
                    )
        for orphan in settled:
            self._orphans.pop(orphan, None)

    def _claiming(
        self,
        now: float,
        wanted: list[str],
        worker_id: str,
        limit: int,
        lease_seconds: float,
        limits: Mapping[str, Limit] | None = None,
    ) -> tuple[str, dict[str, Any]]:
        token = secrets.token_hex(16)
        parameters = self._at(
            now,
            queues=wanted,
            queue=wanted[0],
            limit=limit,
            worker=worker_id,
            lease=now + lease_seconds,
            seconds=lease_seconds,
            token=token,
            key=_claim_key(token),
        )
        queries = self._queries
        if not limits:
            query = queries.claim_one_queue if len(wanted) == 1 else queries.claim_many_queues
            return query, parameters
        query = (
            queries.claim_one_queue_limited
            if len(wanted) == 1
            else queries.claim_many_queues_limited
        )
        return query, {
            **parameters,
            "tasks": list(limits),
            "concurrencies": [rule.concurrency for rule in limits.values()],
            "intervals": [rule.interval for rule in limits.values()],
        }

    def _claiming_one(
        self, *, now: float, job_id: str, worker_id: str, lease_seconds: float
    ) -> tuple[str, dict[str, Any]]:
        token = secrets.token_hex(16)
        return self._queries.claim_by_id, self._at(
            now,
            id=job_id,
            worker=worker_id,
            lease=now + lease_seconds,
            seconds=lease_seconds,
            token=token,
            key=_claim_key(token),
        )

    async def heartbeat(
        self,
        job_ids: Sequence[str],
        lease_seconds: float,
        worker_id: str | None = None,
    ) -> list[str]:
        if not job_ids:
            return []
        with until(time.monotonic() + lease_seconds / 4):
            if self._ghosts or self._orphans:
                await self._swept_within()
            now = await self._now()
            rows = await self._retrying(
                self._queries.heartbeat,
                self._at(
                    now,
                    ids=list(job_ids),
                    worker=worker_id,
                    lease=now + lease_seconds,
                    seconds=lease_seconds,
                ),
            )
        return [row["id"] for row in rows]

    async def complete(self, job: Job, result: bytes | None) -> bool:
        answer: dict[str, Any] = {}
        finishing = await self._finishing(
            job, ExecutionStatus.SUCCESS, None, result=result, answer=answer
        )
        if self._releasing:
            changed = await self._outcome(self._queries.complete_releasing, finishing)
        else:
            changed = await self._outcome(self._queries.complete, finishing)
            if answer.get("following") == "1":
                self._releasing = True
                if changed:
                    answer = await self._release_children(job, finishing["now"])
        await self._wake(set(json.loads(answer.get("woken", "[]"))))
        return changed

    async def _release_children(self, job: Job, now: float) -> dict[str, Any]:
        try:
            rows = await self._retrying(self._queries.release_children, self._at(now, id=job.id))
        except Exception as error:
            logger.warning(
                "the jobs waiting on %s were not queued with it (%s); the next reaper pass "
                "queues them",
                job.id,
                str(error) or type(error).__name__,
            )
            return {}
        return rows[0]

    async def fail(
        self,
        job: Job,
        error: ExecutionError,
        retry_at: float | None,
        execution_status: ExecutionStatus = ExecutionStatus.FAILED,
    ) -> bool:
        parameters = await self._finishing(
            job, execution_status, error, summary=_storable(error.summary), run_at=retry_at
        )
        if retry_at is None:
            return await self._outcome(self._queries.fail, parameters)
        changed = await self._outcome(self._queries.reschedule, parameters)
        if changed and retry_at <= parameters["now"]:
            await self._wake({job.queue})
        return changed

    async def _outcome(self, query: str, parameters: dict[str, Any]) -> bool:
        if self._closed or (not self._batches.waiting and self._idle() > self._alone):
            self._alone += 1
            try:
                return await self._changed(query, parameters)
            finally:
                self._alone -= 1
        return await self._batches.submit((query, parameters))

    async def _settled_batch(self, take: Callable[[], list[Entry]]) -> list[Any]:
        if self._orphans:
            await self._swept_within()
        batch: list[Entry] = []
        try:
            async with self._connection() as connection:
                batch = take()
                if not batch:
                    return []
                answers = await _pipelined(connection, [entry.payload for entry in batch])
        except RETRIED_ERRORS as error:
            if not batch:
                raise
            answers = [error] * len(batch)
        return [self._answered_by(entry, answer) for entry, answer in zip(batch, answers)]

    def _answered_by(self, entry: Entry, answer: Any) -> Any:
        if not isinstance(answer, BaseException):
            _note_answer(entry.payload[1], answer[0])
            return int(answer[0]["changed"]) == 1
        if isinstance(answer, RETRIED_ERRORS) and entry.attempts < RETRIES:
            logger.warning("retrying a postgres statement after %s", answer)
            return AGAIN
        return answer

    async def release(self, job: Job, delay: float = 0.0) -> bool:
        now = await self._now()
        return await self._requeued(
            job, self._queries.release, self._held(job, now, run_at=now + delay)
        )

    async def release_many(self, jobs: Sequence[Job]) -> int:
        if not jobs:
            return 0
        now = await self._now()
        rows = await self._retrying(
            self._queries.release_many,
            self._at(
                now,
                ids=[job.id for job in jobs],
                workers=[job.worker_id for job in jobs],
                claims=[job.claims for job in jobs],
            ),
        )
        await self._wake({row["queue"] for row in rows})
        return len(rows)

    async def hand_back(self, job: Job, delay: float = 0.0) -> bool:
        now = await self._now()
        return await self._requeued(
            job, self._queries.hand_back, self._held(job, now, run_at=now + delay)
        )

    async def _requeued(self, job: Job, query: str, parameters: dict[str, Any]) -> bool:
        changed = await self._changed(query, parameters)
        if changed and parameters["run_at"] <= parameters["now"]:
            await self._wake({job.queue})
        return changed

    async def release_held(
        self, tasks: Collection[str], queues: Sequence[str] | None = None
    ) -> int:
        if not tasks or (queues is not None and not queues):
            return 0
        parameters: dict[str, Any] = {"tasks": sorted(tasks), "batch": RELEASE_BATCH}
        query = self._queries.release_held
        if queues is not None:
            query = self._queries.release_held_in
            parameters["queues"] = list(dict.fromkeys(queues))
        released = 0
        woken: set[str] = set()
        while True:
            rows = await self._retrying(query, parameters)
            batch = sum(row["total"] for row in rows)
            released += batch
            woken.update(row["queue"] for row in rows)
            if batch < RELEASE_BATCH:
                break
        await self._wake(woken)
        return released

    async def cancel(self, job_id: str) -> bool:
        now = await self._now()
        return await self._changed(self._queries.cancel, self._at(now, id=job_id))

    async def requeue(self, job_id: str) -> bool:
        now = await self._now()
        try:
            rows = await self._rows(self._queries.requeue, self._at(now, id=job_id))
        except errors.UniqueViolation:
            return False
        await self._wake({row["queue"] for row in rows if row["due"]})
        return bool(rows)

    async def delete(self, job_id: str) -> bool:
        return await self._changed(self._queries.delete, {"id": job_id})

    async def get(self, job_id: str) -> Job | None:
        rows = await self._lookup(self._queries.get, {"id": job_id})
        return job_from_row(rows[0]) if rows else None

    async def list(
        self,
        *,
        status: JobStatus | None = None,
        queue: str | None = None,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Page:
        conditions: list[str] = []
        parameters: dict[str, Any] = {"limit": limit + 1}
        if status is not None:
            conditions.append("status = %(status)s")
            parameters["status"] = str(status)
        if queue is not None:
            conditions.append(queue_is("%(queue)s"))
            parameters["queue"] = queue
        if cursor is not None:
            conditions.append("id < %(cursor)s")
            parameters["cursor"] = cursor
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        rows = await self._lookup(
            f"{self._queries.listed}{where} ORDER BY id DESC LIMIT %(limit)s", parameters
        )
        jobs = [job_from_row(row) for row in rows[:limit]]
        next_cursor = jobs[-1].id if len(rows) > limit and jobs else None
        return Page(items=jobs, cursor=next_cursor)

    async def executions(self, job_id: str) -> list[Execution]:
        rows = await self._lookup(self._queries.executions, {"id": job_id})
        return [execution_from_row(row) for row in rows]

    async def steps(self, job_id: str) -> list[Step]:
        rows = await self._lookup(self._queries.steps, {"id": job_id})
        return [step_from_row(row) for row in rows]

    async def start_step(self, job: Job, name: str) -> bool:
        now = await self._now()
        return await self._changed(self._queries.start_step, self._held(job, now, name=name))

    async def save_step(
        self, job: Job, name: str, value: bytes | None, done: bool = False
    ) -> bool:
        now = await self._now()
        return await self._changed(
            self._queries.save_step, self._held(job, now, name=name, value=value, done=done)
        )

    async def enqueue_stepped(self, job: Job, steps: Sequence[Step]) -> Job:
        refuse_parents_among([job])
        now = await self._now()
        due: set[str] = set()
        for attempt in range(RETRIES):
            try:
                async with self._transaction() as connection:
                    stored = await self._insert(connection, [job], now, due)
                    if stored[0].id == job.id and steps:
                        await connection.execute(self._queries.copy_steps, _copied(job, steps))
                break
            except RETRIED_ERRORS as error:
                if attempt == RETRIES - 1:
                    raise
                logger.warning("retrying a postgres enqueue after %s", error)
        await self._wake(due)
        await self._settle_sent(stored, now)
        return stored[0]

    async def reap_expired(self) -> int:
        now = await self._now()
        rows = await self._retrying(
            self._queries.reap, self._at(now, message=LEASE_EXPIRED_MESSAGE)
        )
        await self._wake(set(rows[0]["queues"]))
        await self._settle_waiting(now)
        if await self._rows(
            self._queries.claim_recount,
            {
                "now": repr(float(now)),
                "cutoff": now - RECOUNT_SECONDS,
                "ahead": now + RECOUNT_SECONDS,
            },
        ):
            await self._recounted(
                (self._queries.lock_limits,), self._queries.recount_limits, {}
            )
        return rows[0]["reaped"]

    async def _settle_waiting(self, now: float) -> None:
        try:
            settled = await self._retrying(self._queries.settle_waiting, self._at(now))
        except AppClosedError:
            raise
        except Exception as error:
            logger.warning(
                "the jobs waiting on jobs that ended were not settled in this pass (%s); "
                "the next one tries again",
                str(error) or type(error).__name__,
            )
            return
        await self._wake(set(json.loads(settled[0]["woken"])))

    async def _recounted(
        self, locks: tuple[str, ...], recount: str, parameters: dict[str, Any]
    ) -> None:
        for attempt in range(RETRIES):
            try:
                async with self._transaction() as connection:
                    for lock in locks:
                        await connection.execute(lock, parameters)
                    await connection.execute(recount, parameters)
                return
            except RETRIED_ERRORS as error:
                if attempt == RETRIES - 1:
                    raise
                logger.warning("retrying a postgres statement after %s", error)

    async def counts_by_status(self) -> dict[str, int]:
        rows = await self._lookup(self._queries.count_by_status, {})
        return {row["status"]: row["total"] for row in rows}

    async def stats(self, now: float) -> Stats:
        counted, oldest, expired, queued = await _again(partial(self._counted, now))
        counts: dict[str, dict[str, int]] = {}
        for row in counted:
            counts.setdefault(row["queue"], {})[row["status"]] = row["total"]
        due = {row["queue"]: row["oldest"] for row in oldest}
        return Stats(
            queues=[
                QueueStats(queue, counts[queue], due.get(queue)) for queue in sorted(counts)
            ],
            expired_leases=expired[0]["total"],
            queued_tasks={row["task"]: row["total"] for row in queued},
        )

    async def audit(self) -> list[Finding]:
        commit, fsync, standby, neon, default_commit = await _again(self._settings_row)
        return audit_settings(commit, fsync, standby, neon, default_commit)

    async def _settings_row(
        self,
    ) -> tuple[str | None, str | None, bool, bool, str | None]:
        async with self._connection() as connection:
            row = await (await connection.execute(SETTINGS)).fetchone()
        return (
            _setting(row["commit"]), _setting(row["fsync"]), bool(row["standby"]),
            bool(row["neon"]), _setting(row["default_commit"]),
        )

    async def _counted(self, now: float) -> list[list[dict[str, Any]]]:
        queries = self._queries
        async with self._connection() as connection:
            return [
                await _fetch(connection, queries.count_by_queue, {}),
                await _fetch(connection, queries.oldest_due_by_queue, {"now": now}),
                await _fetch(connection, queries.count_expired, {"now": now}),
                await _fetch(connection, queries.queued_by_task, {}),
            ]

    async def purge(self, policy: RetentionPolicy, now: float) -> int | None:
        if not policy.enabled:
            return None
        won = await self._rows(
            self._queries.claim_sweep,
            {"now": repr(float(now)), "cutoff": now - policy.interval},
        )
        if not won:
            return None
        removed = 0
        for status, cutoff in policy.horizons(now).items():
            while removed < policy.maximum_per_sweep:
                batch = min(policy.batch, policy.maximum_per_sweep - removed)
                rows = await self._retrying(
                    self._queries.purge_batch,
                    self._at(now, status=str(status), cutoff=cutoff, batch=batch),
                )
                gone = rows[0]["removed"]
                removed += gone
                if gone < batch:
                    break
        return removed

    async def expire_results(
        self, task: str, ttl: float, now: float, batch: int = 500, since: float = 0.0
    ) -> int:
        rows = await self._retrying(
            self._queries.expire_results,
            self._at(now, task=task, since=since, cutoff=now - ttl, batch=batch),
        )
        return rows[0]["expired"]

    async def schedules(self) -> list[ScheduleState]:
        await self._now()
        rows = await self._lookup(self._queries.schedules, {})
        return [schedule_from_row(row) for row in rows]

    async def register_schedules(self, states: Sequence[ScheduleState]) -> None:
        if not states:
            return
        await self._rows(
            self._queries.register_schedules,
            {
                "names": [state.name for state in states],
                "crons": [state.cron for state in states],
                "timezones": [state.timezone for state in states],
                "next_runs": [state.next_run_at for state in states],
            },
            rows=False,
        )

    async def fire_schedule(
        self,
        name: str,
        *,
        expected: float,
        next_run_at: float,
        jobs: Sequence[Job],
    ) -> list[Job] | None:
        now = await self._now()
        ordered, places, copies = _lock_order(jobs)
        for attempt in range(RETRIES):
            due: set[str] = set()
            try:
                async with self._transaction() as connection:
                    cursor = await connection.execute(
                        self._queries.advance_schedule,
                        {"name": name, "expected": expected, "next_run_at": next_run_at},
                    )
                    if cursor.rowcount != 1:
                        return None
                    stored = _in_order(
                        places,
                        copies,
                        len(jobs),
                        await self._insert(connection, ordered, now, due) if jobs else [],
                    )
                    if stored:
                        await connection.execute(
                            self._queries.record_schedule_run,
                            {"now": now, "job_id": stored[-1].id, "name": name},
                        )
                break
            except RETRIED_ERRORS as error:
                if attempt == RETRIES - 1:
                    raise
                logger.warning("retrying a postgres schedule firing after %s", error)
        await self._wake(due)
        return stored

    async def _insert(
        self,
        connection: psycopg.AsyncConnection,
        jobs: Sequence[Job],
        now: float,
        due: set[str],
    ) -> list[Job]:
        return await _driven(connection, self._inserting(jobs, now, due))

    def enqueue_in(self, tx: Any, jobs: Sequence[Job]) -> list[Job]:
        connection = _connection_of(tx)
        if not isinstance(connection, psycopg.Connection):
            raise TypeError(
                "tx must be a psycopg connection or cursor; pass an async one to "
                "aenqueue or asend"
            )
        _check_held(connection)
        owned = _owned(connection)
        wrapping = self._wrapping(jobs, owned)
        with self._refusing():
            try:
                try:
                    with _atomic(connection, wrapping):
                        return _stepped(connection, self._joining(connection, jobs, owned))
                except _Elsewhere as elsewhere:
                    with psycopg.Connection.connect(
                        self._conninfo, **self._direct_options()
                    ) as own:
                        for statement, parameters in self._settings():
                            own.execute(statement, parameters)
                        self._settle(_stepped(own, self._identifying()), elsewhere.identity)
                    with _atomic(connection, wrapping):
                        return _stepped(connection, self._joining(connection, jobs, owned))
            except Exception:
                if self._compiling and not owned and _restorable(connection):
                    with suppress(psycopg.Error):
                        _stepped(connection, _recompiling())
                raise

    async def aenqueue_in(self, tx: Any, jobs: Sequence[Job]) -> list[Job]:
        connection = _connection_of(tx)
        if not isinstance(connection, psycopg.AsyncConnection):
            raise TypeError(
                "tx must be a psycopg async connection or cursor; pass a sync one to "
                "enqueue or send"
            )
        _check_held(connection)
        owned = _owned(connection)
        wrapping = self._wrapping(jobs, owned)
        with self._refusing():
            try:
                try:
                    async with _atomic(connection, wrapping):
                        return await _driven(connection, self._joining(connection, jobs, owned))
                except _Elsewhere as elsewhere:
                    async with await psycopg.AsyncConnection.connect(
                        self._conninfo, **self._direct_options()
                    ) as own:
                        for statement, parameters in self._settings():
                            await own.execute(statement, parameters)
                        self._settle(
                            await _driven(own, self._identifying()), elsewhere.identity
                        )
                    async with _atomic(connection, wrapping):
                        return await _driven(connection, self._joining(connection, jobs, owned))
            except Exception:
                if self._compiling and not owned and _restorable(connection):
                    with suppress(psycopg.Error):
                        await _driven(connection, _recompiling())
                raise

    def _wrapping(self, jobs: Sequence[Job], owned: bool) -> bool:
        return owned and (_split(jobs) or (self._compiling and not PIPELINED))

    @contextmanager
    def _refusing(self) -> Iterator[None]:
        try:
            yield
        except errors.InvalidTextRepresentation as error:
            if REFUSAL not in (error.diag.message_primary or ""):
                raise
            raise ConfigurationError(
                f"the tinyjobs tables for prefix {self._tables.prefix!r} that the connection "
                "passed as tx reaches belong to a role that does not hold that connection's "
                "privileges, or carry a TRIGGER or REFERENCES grant to such a role or code it owns "
                "(a trigger, constraint, default, index or policy function, operator or type), "
                "on them or on a table that inherits from them or references them by a foreign "
                "key; "
                "tinyjobs never writes through them"
            ) from None

    def _joining(self, connection: Any, jobs: Sequence[Job], owned: bool) -> Steps[list[Job]]:
        queries = self._queries
        if self._identity is None:
            raise RuntimeError("call setup() before enqueueing inside a transaction")
        prefix = self._tables.prefix
        located = (
            queries.located,
            {
                "schema": queries.schema,
                "names": [f"{prefix}_{kind}" for kind in TABLE_KINDS],
                "meta": f"{prefix}_meta",
            },
        )
        uncompiled: tuple[Any, ...] = ()
        if self._compiling:
            uncompiled = (UNCOMPILED,) if owned else (KEPT_UNCOMPILED,)
        guards = (*uncompiled, located)
        if connection not in self._joined:
            [found] = yield (*located, *uncompiled)
            identity = None
            if found["tables"] == len(TABLE_KINDS) and found["meta"]:
                identity = yield from self._identifying()
            if not _same_store(self._identity, identity):
                raise _Elsewhere(identity)
            self._joined[connection] = True
            guards = uncompiled
        refuse_parents_among(jobs)
        now = self._clock.now()
        due: set[str] = set()
        ordered, places, copies = _lock_order(jobs)
        stored: list[Job] = []
        for batch in _batches(ordered):
            stored.extend((yield from self._inserting(batch, now, due, guards, uncompiled)))
            guards = uncompiled
        notify: tuple[Any, ...] = ()
        if self._notify and due:
            notify = ((queries.notify, {"channel": self._channel, "queues": sorted(due)}),)
        if self._compiling and not owned:
            yield (RECOMPILED, {}, *notify)
        elif notify:
            yield notify[0]
        return _in_order(places, copies, len(jobs), stored)

    def _identifying(self) -> Steps[tuple[Any, ...] | None]:
        queries = self._queries
        rows = yield queries.identity, {}
        if not rows:
            return None
        [readable] = yield queries.cluster_readable, {}
        cluster = None
        if readable["readable"]:
            [read] = yield queries.cluster, {}
            cluster = read["cluster"]
        return _identity_of(rows[0], cluster)

    def _settle(self, mine: tuple[Any, ...] | None, theirs: tuple[Any, ...] | None) -> None:
        known = self._identity
        if mine is None or known is None or mine[0] != known[0] or not _same_store(mine, theirs):
            raise ConfigurationError(
                f"the connection passed as tx does not reach the tinyjobs store this "
                f"app uses ({self._server()}, prefix {self._tables.prefix!r}); "
                "enqueue through a connection to that database"
            )
        self._identity = mine

    def _direct_options(self) -> dict[str, Any]:
        return self._timed_options(max(2, math.ceil(self._pool_timeout)))

    def _pooled_options(self) -> dict[str, Any]:
        return self._timed_options(max(2, math.ceil(min(self._pool_timeout, CONNECT_SECONDS))))

    def _timed_options(self, seconds: int) -> dict[str, Any]:
        options = _connection_kwargs(self._conninfo, self._connection_options)
        try:
            given = conninfo_to_dict(self._conninfo)
        except psycopg.ProgrammingError:
            given = {}
        if "connect_timeout" not in given and "connect_timeout" not in options:
            options["connect_timeout"] = seconds
        return options

    def _statement_setting(self) -> str:
        timeout = self._statement_timeout
        return "0" if timeout is None else f"{int(timeout * 1000)}ms"

    def _settings(self) -> list[tuple[str, dict[str, Any]]]:
        statement = self._statement_setting()
        return [
            (
                "SELECT pg_catalog.set_config('search_path', %(path)s, false)",
                {"path": SAFE_SEARCH_PATH},
            ),
            (
                "SELECT set_config('default_transaction_isolation', 'read committed', false), "
                "set_config('statement_timeout', %(statement)s, false), "
                "set_config('idle_in_transaction_session_timeout', %(idle)s, false), "
                "set_config('jit', 'off', false), "
                "set_config('synchronous_commit', CASE WHEN "
                "current_setting('synchronous_commit') OPERATOR(pg_catalog.=) 'off' THEN 'on' "
                "ELSE current_setting('synchronous_commit') END, false), "
                "pg_catalog.pg_backend_pid() AS pid, (SELECT backend_start FROM "
                "pg_catalog.pg_stat_get_activity(pg_catalog.pg_backend_pid())) AS born",
                {"statement": statement, "idle": f"{IDLE_IN_TRANSACTION_SECONDS}s"},
            ),
        ]

    def _inserting(
        self,
        jobs: Sequence[Job],
        now: float,
        due: set[str],
        guards: tuple[Any, ...] = (),
        uncompiled: tuple[Any, ...] = (),
    ) -> Steps[list[Job]]:
        queries = self._queries
        resolved: dict[int, Job] = {}
        pending = list(enumerate(jobs))
        for _ in range(INSERT_ROUNDS):
            batch = [job for _, job in pending]
            parameters = dict(zip(JOB_COLUMNS, job_arrays(batch)))
            following = any(job.after is not None for job in batch)
            insert = queries.insert_after if following else queries.insert
            if following:
                parameters["flag"] = FOLLOWING + batch[0].id
            rows = yield (insert, self._at(now, **parameters), *guards)
            guards = uncompiled
            if following:
                _place(batch, rows)
            inserted = {row["id"] for row in rows}
            due.update(row["queue"] for row in rows if row["due"])
            missing = [(index, job) for index, job in pending if job.id not in inserted]
            for index, job in pending:
                if job.id in inserted:
                    resolved[index] = job
            if not missing:
                break
            pending = yield from self._holders(missing, resolved)
            if not pending:
                break
        else:
            raise RuntimeError(
                "enqueue kept meeting dedup holders that finished before they could "
                "be read; try again"
            )
        return [resolved[index] for index in range(len(jobs))]

    def _holders(
        self,
        missing: list[tuple[int, Job]],
        resolved: dict[int, Job],
    ) -> Steps[list[tuple[int, Job]]]:
        queries = self._queries
        rows = yield queries.by_ids, {"ids": [job.id for _, job in missing]}
        existing = {row["id"]: job_from_row(row) for row in rows}
        keys = [
            job.dedup_key
            for _, job in missing
            if job.id not in existing and job.dedup_key is not None
        ]
        holders: dict[str, Job] = {}
        if keys:
            rows = yield queries.active_by_keys, {"digests": [dedup_digest(key) for key in keys]}
            holders = {row["dedup_key"]: job_from_row(row) for row in rows}
        retry = []
        for index, job in missing:
            found = existing.get(job.id) or holders.get(job.dedup_key)
            if found is None:
                retry.append((index, job))
            else:
                resolved[index] = found
        return retry

    async def _finishing(
        self,
        job: Job,
        execution_status: ExecutionStatus,
        error: ExecutionError | None,
        **extra: Any,
    ) -> dict[str, Any]:
        now = await self._now()
        return self._held(
            job,
            now,
            execution_status=str(execution_status),
            error_type=_storable(error.type) if error else None,
            traceback=_storable(error.traceback) if error else None,
            **extra,
        )

    def _held(self, job: Job, now: float, **extra: Any) -> dict[str, Any]:
        return self._at(
            now, id=job.id, worker=job.worker_id, claims=job.claims, **extra
        )

    def _at(self, now: float, **extra: Any) -> dict[str, Any]:
        return {"now": now, **extra}

    async def _changed(self, query: str, parameters: dict[str, Any]) -> bool:
        rows = await self._retrying(query, parameters)
        _note_answer(parameters, rows[0])
        return rows[0]["changed"] == 1

    async def _retrying(
        self, query: str, parameters: dict[str, Any], *, rows: bool = True
    ) -> list[dict[str, Any]]:
        for attempt in range(RETRIES):
            try:
                return await self._rows(query, parameters, rows=rows)
            except RETRIED_ERRORS as error:
                if attempt == RETRIES - 1:
                    raise
                logger.warning("retrying a postgres statement after %s", error)
        raise AssertionError("unreachable")

    async def _lookup(self, query: str, parameters: dict[str, Any]) -> list[dict[str, Any]]:
        return await _again(partial(self._rows, query, parameters))

    async def _rows(
        self, query: str, parameters: dict[str, Any], *, rows: bool = True
    ) -> list[dict[str, Any]]:
        if self._orphans:
            await self._swept_within()
        async with self._connection() as connection:
            if not rows:
                await connection.execute(query, parameters)
                return []
            return await _fetch(connection, query, parameters)

    @asynccontextmanager
    async def _connection(self) -> AsyncIterator[psycopg.AsyncConnection]:
        _LEFT.set(None)
        try:
            connection = await self._live()
            try:
                yield connection
            except BaseException:
                _LEFT.set(_abandoned(connection))
                raise
            finally:
                if getattr(connection, "silent", False):
                    self._silenced = time.monotonic()
                elif _alive(connection):
                    self._answered = max(self._answered, getattr(connection, "heard", -math.inf))
                    self._progressed = max(self._progressed, self._answered)
                await self._pool.putconn(connection)
        except (psycopg.OperationalError, PoolTimeout):
            self._forget()
            raise

    async def _live(self) -> psycopg.AsyncConnection:
        await self._resized()
        for _ in range(self._sizes[1]):
            connection = await self._pool.getconn(timeout=self._waited())
            if _alive(connection) and getattr(connection, "heard", math.inf) >= self._silenced:
                return connection
            await connection.close()
            await self._pool.putconn(connection)
        return await self._pool.getconn(timeout=self._waited())

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[psycopg.AsyncConnection]:
        async with self._connection() as connection, _within(connection):
            yield connection

    async def _configure(self, connection: psycopg.AsyncConnection) -> None:
        started = time.monotonic()
        configuring = asyncio.ensure_future(self._configured(connection))
        try:
            while True:
                mark = time.monotonic()
                left = QUEUED_SETUP_SECONDS - (mark - started)
                await asyncio.wait({configuring}, timeout=min(CONNECT_SECONDS, max(0.0, left)))
                if configuring.done():
                    break
                if self._progressed <= mark or time.monotonic() - started >= QUEUED_SETUP_SECONDS:
                    configuring.cancel()
                    await asyncio.wait({configuring})
                    connection.pgconn.finish()
                    raise psycopg.OperationalError(
                        "a new postgres connection did not answer its setup within "
                        f"{time.monotonic() - started:.0f} seconds; it was closed and another "
                        "is opened"
                    ) from None
        except asyncio.CancelledError:
            configuring.cancel()
            await asyncio.wait({configuring})
            raise
        configuring.result()
        self._progressed = time.monotonic()

    async def _configured(self, connection: psycopg.AsyncConnection) -> None:
        if self._schemas is None:
            cursor = await connection.execute(
                "SELECT pg_catalog.current_schemas(false)::pg_catalog.text[] AS schemas"
            )
            self._schemas = (await cursor.fetchone())["schemas"]
        settings = self._settings()
        if isinstance(connection, _Answering):
            mark = _Mark(f"/* tinyjobs {secrets.token_hex(16)} */ ", secrets.randbits(64))
            connection.mark = mark
            statement, parameters = settings[0]
            settings[0] = (
                f"{statement}, {FENCING}",
                {**parameters, "fence": mark.fence - (1 << 64 if mark.fence >> 63 else 0)},
            )
        for statement, parameters in settings:
            cursor = await connection.execute(statement, parameters)
        if isinstance(connection, _Answering):
            row = await cursor.fetchone()
            born = row["born"]
            if born is None:
                async with _within(connection):
                    await connection.execute(UNROLED)
                    born = (await (await connection.execute(BORN)).fetchone())["born"]
            if born is not None:
                connection.pid, connection.born = row["pid"], born
                connection.working = self._working
                connection.orphaned = self._orphaned
            connection.heard = time.monotonic()

    async def _working(self, pid: int, born: Any, quiet: float, patience: float) -> bool:
        started = time.monotonic()
        budget = max(patience - quiet, _silence(patience))
        dropped = _DROPPED.set(True)
        try:
            verdict = await self._asked_pooled(
                pid, born, quiet, patience, min(PROBE_POOL_SECONDS, budget)
            )
            left = budget - (time.monotonic() - started)
            if verdict is None and left > 0:
                last = left < PROBE_SECONDS + _silence(patience)
                verdict = await self._asked_fresh(
                    pid, born, quiet, patience, left if last else PROBE_SECONDS
                )
        finally:
            _DROPPED.reset(dropped)
        quiet += time.monotonic() - started
        return quiet < patience if verdict is None else verdict

    async def _asked_pooled(
        self,
        pid: int,
        born: Any,
        quiet: float,
        patience: float,
        seconds: float = PROBE_POOL_SECONDS,
    ) -> bool | None:
        if not self._pool.get_stats().get("pool_available"):
            return None
        try:
            probe = await self._pool.getconn(timeout=seconds)
        except (PoolTimeout, PoolClosed, psycopg.Error):
            return None
        seen: list[dict[str, Any] | None] = []
        try:
            async with asyncio.timeout(seconds) as limit, _within(probe):
                await probe.execute(UNROLED)
                return await _asking(probe, pid, born, quiet, patience, seen, limit)
        except (TimeoutError, psycopg.Error):
            return False if seen else None
        finally:
            await self._pool.putconn(probe)

    async def _asked_fresh(
        self,
        pid: int,
        born: Any,
        quiet: float,
        patience: float,
        seconds: float = PROBE_SECONDS,
    ) -> bool | None:
        seen: list[dict[str, Any] | None] = []
        if self._probing is None:
            self._probing = asyncio.Lock()
        self._probers += 1
        try:
            async with asyncio.timeout(seconds) as limit, self._probing:
                probe, self._probe = self._probe, None
                if probe is None or probe.closed:
                    probe = await psycopg.AsyncConnection.connect(
                        self._conninfo, **self._direct_options()
                    )
                    fresh = True
                else:
                    fresh = False
                try:
                    if fresh:
                        await probe.execute(PROBING, {"path": SAFE_SEARCH_PATH})
                    verdict = await _asking(probe, pid, born, quiet, patience, seen, limit)
                except BaseException:
                    await _closed_quietly(probe)
                    raise
                self._probe = probe
                return verdict
        except (TimeoutError, psycopg.Error):
            return False if seen else None
        finally:
            self._probers -= 1
            if not self._probers and self._probe is not None:
                probe, self._probe = self._probe, None
                await _closed_quietly(probe)

    async def _wake(self, queues: set[str]) -> None:
        if not self._notify or not queues or self._closed or self._channel is None:
            return
        moment = time.monotonic()
        quiet = [
            queue
            for queue in sorted(queues)
            if queue not in self._waiting
            and moment - self._woken.get(queue, float("-inf")) >= NOTIFY_SECONDS
        ]
        self._waiting.update(queues.difference(quiet))
        if quiet:
            self._mark_woken(quiet, moment)
            sending = asyncio.create_task(
                self._send(quiet), name="tinyjobs-postgres-notify", context=contextvars.Context()
            )
            self._sending.add(sending)
            sending.add_done_callback(self._sending.discard)
            if _left() == math.inf:
                await asyncio.wait({sending})
        if self._waiting and self._waking is None and not self._closed:
            self._waking = asyncio.create_task(
                self._wake_later(), name="tinyjobs-postgres-wake", context=contextvars.Context()
            )

    def _mark_woken(self, queues: Iterable[str], moment: float) -> None:
        woken = self._woken
        for queue in queues:
            woken[queue] = moment
            woken.move_to_end(queue)
        while woken and moment - next(iter(woken.values())) >= NOTIFY_SECONDS:
            woken.popitem(last=False)

    async def _wake_later(self) -> None:
        try:
            while self._waiting:
                await asyncio.sleep(NOTIFY_SECONDS)
                queues, self._waiting = self._waiting, set()
                self._mark_woken(queues, time.monotonic())
                await self._send(sorted(queues))
        finally:
            if self._waking is asyncio.current_task():
                self._waking = None

    async def _send(self, queues: Sequence[str]) -> None:
        _DROPPED.set(True)
        try:
            await self._rows(
                self._queries.notify,
                {"channel": self._channel, "queues": list(queues)},
                rows=False,
            )
        except WAKE_ERRORS as error:
            logger.debug("could not wake workers on %s: %s", ", ".join(queues), error)

    async def _stored_version(
        self, connection: psycopg.AsyncConnection, placed: "_Placement"
    ) -> int | None:
        rows = await _fetch(connection, placed.queries.schema_version, {})
        if not rows:
            return None
        stored, since = int(rows[0]["value"]), rows[0]["compatible_since"]
        self._beside = (
            stored > SCHEMA_VERSION and since is not None and int(since) <= SCHEMA_VERSION
        )
        return SCHEMA_VERSION if self._beside else stored

    async def _now(self) -> float:
        clock = self._clock
        if not isinstance(clock, FollowingClock):
            return clock.now()
        if self._read and clock.trusted and not clock.overdue():
            if clock.due() and self._refreshable():
                self._refresh()
            return clock.now()
        if not self._read or not clock.trusted or clock.due():
            async with _taken(self._reading):
                if not self._read or not clock.trusted or clock.due():
                    await self._follow(clock)
        return clock.now()

    def _refreshable(self) -> bool:
        return not self._reading.locked() and not self._reserved and self._idle() > 1

    def _idle(self) -> int:
        if self._closed:
            return 0
        stats = self._pool.get_stats()
        return stats.get("pool_available", 0) - stats.get("requests_waiting", 0)

    async def _follow(self, clock: FollowingClock) -> None:
        clock.follow(*await self._forgetting(_again(self._timed)), self._server())
        self._read = True

    def _refresh(self) -> None:
        refreshing = asyncio.create_task(
            self._refreshed(), name="tinyjobs-postgres-clock", context=contextvars.Context()
        )
        self._sending.add(refreshing)
        refreshing.add_done_callback(self._sending.discard)

    async def _refreshed(self) -> None:
        clock = self._clock
        if self._reading.locked() or not isinstance(clock, FollowingClock):
            return
        async with self._reading:
            if not clock.due():
                return
            try:
                with until(time.monotonic() + CLOCK_SECONDS):
                    await self._follow(clock)
            except (psycopg.Error, PoolTimeout, PoolClosed, TimeoutError) as error:
                logger.debug("could not read the server clock: %s", error)

    def _waited(self) -> float:
        left = _left()
        if left <= 0:
            raise PoolTimeout("the call ran out of time before it could get a connection")
        return min(self._pool_timeout, left)

    async def _timed(self) -> tuple[float, float, float]:
        async with self._connection() as connection:
            started = elapsed()
            cursor = await connection.execute(self._queries.server_time)
            row = await cursor.fetchone()
            return row["now"], started, elapsed()

    async def _forgetting(self, call: Awaitable[T]) -> T:
        try:
            return await call
        except (psycopg.OperationalError, PoolTimeout):
            self._forget()
            raise

    def _forget(self) -> None:
        if isinstance(self._clock, FollowingClock):
            self._clock.forget()

    def _server(self) -> str:
        try:
            settings = conninfo_to_dict(self._conninfo)
        except psycopg.ProgrammingError:
            settings = {}
        place = settings.get("host") or "local socket"
        return f"postgres {place}:{settings.get('port', 5432)} db {settings.get('dbname', '')}"


def _alive(connection: psycopg.AsyncConnection) -> bool:
    try:
        for _ in range(READS_TO_SEE_A_CLOSE):
            connection.pgconn.consume_input()
    except psycopg.OperationalError:
        return False
    return True


def _setting(value: Any) -> str | None:
    return None if value is None else str(value)


async def _again(call: Callable[[], Awaitable[T]]) -> T:
    try:
        return await call()
    except (PoolTimeout, PoolClosed):
        raise
    except psycopg.OperationalError as error:
        if error.sqlstate is not None and error.sqlstate not in LOST_STATES:
            raise
        logger.debug("reading again on a fresh connection after %s", error)
        return await call()


def _check_held(connection: Any) -> None:
    if connection.info.parameter_status("client_encoding") == "SQL_ASCII":
        raise ConfigurationError(
            "tx= needs a connection whose client_encoding is not SQL_ASCII, since psycopg "
            "reads every text value on it as bytes; connect it with client_encoding=UTF8"
        )
    if not HELD:
        raise UnsupportedCapabilityError(
            "tx= needs a psycopg that tinyjobs can hold a connection's lock with for a whole "
            f"call, which psycopg {psycopg.__version__} is not; use psycopg 3.2 or 3.3"
        )


def _parsed(conninfo: str) -> dict[str, Any]:
    if "\x00" in conninfo:
        raise ConfigurationError("the postgres url is not valid: it holds a NUL character")
    reason = None
    try:
        parsed = conninfo_to_dict(conninfo)
    except psycopg.ProgrammingError as error:
        reason = _unrevealing(conninfo, str(error).strip())
    if reason is not None:
        raise ConfigurationError(f"the postgres url is not valid: {reason}")
    ports = str(parsed.get("port") or "").split(",")
    if (_userinfo_secret(conninfo) and not parsed.get("password")) or "@" in str(
        parsed.get("host") or ""
    ) or not all(
        port.strip().isdigit() for port in ports if port.strip()
    ):
        raise ConfigurationError(
            "the postgres url is not valid: its host or port is malformed; a password "
            "holding '@', '/', '?' or '#' must have them percent-encoded"
        )
    return parsed


def _unrevealing(conninfo: str, reason: str) -> str:
    secrets = _secrets(conninfo)
    if not secrets and "password" not in conninfo.lower():
        return reason
    head, quote, _ = reason.partition('"')
    if quote:
        reason = head + '"***" (hidden, since the url holds a password)'
    for secret in sorted(secrets, key=len, reverse=True):
        reason = reason.replace(secret, "***")
    return reason


def _secrets(conninfo: str) -> set[str]:
    found = {
        match.group(1) or match.group(2)
        for spelling in (conninfo, unquote(conninfo))
        for match in SECRET_SETTING.finditer(spelling)
    }
    found.add(_userinfo_secret(conninfo))
    found |= {unquote(secret) for secret in found}
    return {secret for secret in found if secret}


def _userinfo_secret(conninfo: str) -> str:
    if "://" not in conninfo:
        return ""
    userinfo = conninfo.partition("://")[2].rpartition("@")[0]
    return userinfo.partition(":")[2]


def _lowered(conninfo: str) -> str:
    return URI_SCHEME.sub(lambda match: match.group(0).lstrip().lower(), conninfo, count=1)


def _refuse_unknown(options: dict[str, Any]) -> None:
    unknown = sorted(set(options).difference(_known_options()))
    if unknown:
        raise ConfigurationError(
            f"unknown postgres options {', '.join(unknown)}; besides the tinyjobs ones, "
            "PostgresBackend takes libpq connection parameters and the psycopg options "
            f"{', '.join(sorted(PSYCOPG_OPTIONS))}"
        )


@cache
def _known_options() -> frozenset[str]:
    return frozenset(
        option.keyword.decode() for option in pq.Conninfo.get_defaults()
    ) | PSYCOPG_OPTIONS


def _connection_kwargs(conninfo: str, options: dict[str, Any]) -> dict[str, Any]:
    try:
        given = {**conninfo_to_dict(conninfo), **options}
    except psycopg.ProgrammingError:
        given = dict(options)
    defaults = {"application_name": "tinyjobs", "client_encoding": "UTF8", **KEEPALIVES}
    kept = {key: value for key, value in defaults.items() if key not in given}
    return {**kept, **options, "autocommit": True, "row_factory": dict_row}


def _settled(future: asyncio.Future[Any]) -> None:
    if not future.cancelled():
        future.exception()


@asynccontextmanager
async def _within(connection: psycopg.AsyncConnection) -> AsyncIterator[None]:
    async with AsyncExitStack() as stack:
        transaction = psycopg.AsyncTransaction(connection)
        await _begin(transaction)
        stack.push_async_exit(transaction)
        yield


async def _begin(transaction: psycopg.AsyncTransaction) -> None:
    try:
        await transaction.__aenter__()
    except BaseException as error:
        if _started(transaction):
            await transaction.__aexit__(type(error), error, error.__traceback__)
        raise


def _started(transaction: psycopg.AsyncTransaction) -> bool:
    status = getattr(transaction, "status", None)
    if status is None:
        return transaction._entered and not transaction._exited
    return status is type(transaction).Status.ACTIVE


def _place(jobs: Sequence[Job], rows: Sequence[Mapping[str, Any]]) -> None:
    for row in rows:
        if row["orphan"] is not None:
            raise JobNotFoundError(PARENT_MISSING_MESSAGE.format(after=row["orphan"]))
    stored = {row["id"]: row for row in rows}
    for job in jobs:
        row = stored.get(job.id)
        if row is not None and job.after is not None:
            job.status = JobStatus(row["status"])
            job.finished_at = row["finished_at"]
            job.last_error = row["last_error"]


def _note_answer(parameters: Mapping[str, Any], row: Mapping[str, Any]) -> None:
    answer = parameters.get("answer")
    if answer is not None:
        answer.update(row)


def _split(jobs: Sequence[Job]) -> bool:
    return len(jobs) > ENQUEUE_BATCH or sum(map(_weight, jobs)) > ENQUEUE_BATCH_BYTES


def _batches(jobs: Sequence[Job]) -> Iterator[Sequence[Job]]:
    start, weight = 0, 0
    for index, job in enumerate(jobs):
        weight += _weight(job)
        if index > start and (index - start == ENQUEUE_BATCH or weight > ENQUEUE_BATCH_BYTES):
            yield jobs[start:index]
            start, weight = index, _weight(job)
    if start < len(jobs):
        yield jobs[start:]


def _weight(job: Job) -> int:
    return (
        len(job.payload)
        + len(job.result_payload or b"")
        + len(job.dedup_key or "")
        + len(job.last_error or "")
    )


def _copied(job: Job, steps: Sequence[Step]) -> dict[str, Any]:
    return {
        "id": job.id,
        "names": [step.name for step in steps],
        "dones": [step.done for step in steps],
        "starts": [step.starts for step in steps],
        "claims": [step.claim for step in steps],
        "started": [step.started_at for step in steps],
        "finished": [step.finished_at for step in steps],
        "values": [step.value for step in steps],
    }


def _lock_order(jobs: Sequence[Job]) -> tuple[list[Job], list[int], dict[int, int]]:
    firsts, copies = _firsts(jobs)
    firsts.sort(key=lambda pair: (pair[1].dedup_key is None, pair[1].dedup_key or "", pair[1].id))
    return [job for _, job in firsts], [index for index, _ in firsts], copies


def _firsts(jobs: Sequence[Job]) -> tuple[list[tuple[int, Job]], dict[int, int]]:
    seen: dict[tuple[str, str], int] = {}
    firsts: list[tuple[int, Job]] = []
    copies: dict[int, int] = {}
    for index, job in enumerate(jobs):
        marks = [("id", job.id)] + ([("key", job.dedup_key)] if job.dedup_key is not None else [])
        earlier = next((seen[mark] for mark in marks if mark in seen), None)
        if earlier is None:
            seen.update((mark, index) for mark in marks)
            firsts.append((index, job))
        else:
            copies[index] = earlier
    return firsts, copies


def _in_order(
    places: list[int], copies: dict[int, int], size: int, stored: list[Job]
) -> list[Job]:
    placed: list[Job | None] = [None] * size
    for index, job in zip(places, stored):
        placed[index] = job
    for index, first in copies.items():
        placed[index] = placed[first]
    return placed


@dataclass(slots=True)
class _Ghost:
    worker_id: str
    token: str
    backend: tuple[int, Any] | None
    lease: float
    seen: tuple[Any] | None = None
    stale: bool = False
    warned: bool = False


def _silence(patience: float) -> float:
    return min(SILENCE_SECONDS, max(SHORTEST_SILENCE_SECONDS, patience / 3))


async def _held(holding: psycopg.AsyncConnection, meta: str) -> bool:
    await holding.execute("BEGIN")
    try:
        await holding.execute(
            f"SELECT FROM {meta} WHERE key OPERATOR(pg_catalog.=) 'instance' FOR UPDATE NOWAIT",
            {},
        )
    except (errors.LockNotAvailable, errors.QueryCanceled):
        await holding.execute("ROLLBACK")
        return False
    return True


def _claim_key(token: str) -> int:
    return int(token[:16], 16) - 2**63


def _laid(ghost: _Ghost, seen: list[dict[str, Any]]) -> bool:
    if ghost.backend is None:
        return True
    pid, born = ghost.backend
    row = next(
        (row for row in seen if row["pid"] == pid and row["mine"] and row["backend_start"] == born),
        None,
    )
    if row is None:
        return True
    if ghost.seen is None:
        ghost.seen = (row["state_change"],)
    elif row["state"] == "idle" and row["state_change"] != ghost.seen[0]:
        return True
    ghost.stale = row["state"] == "idle" and row["state_change"] == ghost.seen[0]
    return False


@asynccontextmanager
async def _taken(lock: asyncio.Lock) -> AsyncIterator[None]:
    left = _left()
    try:
        async with asyncio.timeout(None if left == math.inf else max(0.0, left)):
            await lock.acquire()
    except TimeoutError:
        raise psycopg.OperationalError(
            "the call ran out of time waiting for another call to read the server clock"
        ) from None
    try:
        yield
    finally:
        lock.release()


def _unanswered(error: BaseException) -> bool:
    if not isinstance(error, psycopg.Error) or error.sqlstate is None:
        return True
    return error.sqlstate in LOST_STATES or error.sqlstate.startswith("08")


def _abandoned(connection: psycopg.AsyncConnection) -> tuple[int, Any] | None:
    if not connection.closed or not isinstance(connection, _Answering) or connection.pid is None:
        return None
    return connection.pid, connection.born


@dataclass(frozen=True, slots=True)
class _Placement:
    within: Tables
    queries: Queries
    tables: int
    meta: bool
    schema_missing: bool


def _identity_of(row: dict[str, Any], cluster: str | None) -> tuple[Any, ...]:
    return (row["instance"], row["database"], cluster)


def _same_store(mine: tuple[Any, ...], theirs: tuple[Any, ...] | None) -> bool:
    if theirs is None or mine[:2] != theirs[:2]:
        return False
    return mine[2] is None or theirs[2] is None or mine[2] == theirs[2]


def _noticed(queue: str) -> str:
    return queue[:NOTICE_CHARACTERS]


def _storable(text: str) -> str:
    return (
        text.replace("\x00", "\\x00").encode("utf-8", "backslashreplace").decode("utf-8")
    )


def _connection_of(tx: Any) -> Any:
    if isinstance(tx, (psycopg.Cursor, psycopg.AsyncCursor)):
        return tx.connection
    return tx


_ADDING: contextvars.ContextVar["_Pool | None"] = contextvars.ContextVar(
    "tinyjobs_postgres_adding", default=None
)


class _Abandoned(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        arguments = record.args if isinstance(record.args, tuple) else ()
        if any(isinstance(argument, _Answering) and argument.dropped for argument in arguments):
            return False
        pool = _ADDING.get()
        return pool is None or not pool._stopping


logging.getLogger("psycopg.pool").addFilter(_Abandoned())


class _Pool(AsyncConnectionPool):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._adding: set[asyncio.Task] = set()
        self._stopping = False
        self._opening = 0
        self._widening: asyncio.TimerHandle | None = None

    def run_task(self, task: Any) -> None:
        if isinstance(task, AddConnection):
            self._opening += 1
        super().run_task(task)

    def _maybe_grow_pool(self) -> None:
        super()._maybe_grow_pool()
        if self._widening is None and self._starved():
            self._widening = asyncio.get_running_loop().call_later(
                WIDEN_SECONDS, self.run_task, _Widen(self)
            )

    def _starved(self) -> int:
        return sum(1 for client in self._waiting if client.conn is None and client.error is None)

    async def widen(self) -> None:
        async with self._lock:
            self._widening = None
            if self._closed or self._stopping:
                return
            starved = self._starved()
            for _ in range(min(self._max_size - self._nconns, starved - self._opening)):
                self._nconns += 1
                self.run_task(AddConnection(self))
            if starved:
                self._maybe_grow_pool()

    async def resize(self, min_size: int, max_size: int | None = None) -> None:
        min_size, max_size = self._check_size(min_size, max_size)
        async with self._lock:
            self._min_size = min_size
            self._max_size = max_size
            missing = max(0, min_size - self._nconns)
            self._nconns += missing
        for _ in range(missing):
            self.run_task(AddConnection(self))

    async def _shrink_pool(self) -> None:
        closing = []
        async with self._lock:
            unused = self._nconns_min
            self._nconns_min = len(self._pool)
            while self._nconns > self._min_size and unused > 0 and self._pool:
                closing.append(self._pool.popleft())
                self._nconns -= 1
                self._nconns_min -= 1
                unused -= 1
        for connection in closing:
            await self._close_connection(connection)

    async def _add_connection(
        self, attempt: AttemptWithBackoff | None, growing: bool = False
    ) -> None:
        try:
            await self._added(attempt, growing)
        finally:
            self._opening -= 1

    async def _added(self, attempt: AttemptWithBackoff | None, growing: bool) -> None:
        if self._stopping or (attempt is not None and await self._unneeded(growing)):
            return
        context = contextvars.copy_context()
        context.run(_ADDING.set, self)
        adding = asyncio.get_running_loop().create_task(
            super()._add_connection(attempt, growing), context=context
        )
        self._adding.add(adding)
        adding.add_done_callback(self._adding.discard)
        try:
            await asyncio.wait({adding})
        except asyncio.CancelledError:
            adding.cancel()
            await asyncio.wait({adding})
            raise
        if not adding.cancelled():
            adding.result()

    async def _unneeded(self, growing: bool) -> bool:
        async with self._lock:
            waiting = any(
                client.conn is None and client.error is None for client in self._waiting
            )
            if self._nconns <= self._min_size or waiting:
                return False
            self._nconns -= 1
            if growing:
                self._growing = False
            return True

    async def stop_connecting(self) -> None:
        self._stopping = True
        if self._widening is not None:
            self._widening.cancel()
            self._widening = None
        adding = tuple(self._adding)
        for task in adding:
            task.cancel()
        if adding:
            await asyncio.wait(adding)


class _Widen(MaintenanceTask):
    async def _run(self, pool: Any) -> None:
        await pool.widen()


@dataclass(frozen=True, slots=True)
class _Mark:
    token: str
    fence: int


class _Marked(psycopg.AsyncCursor):
    def _convert_query(self, query: Any, params: Any = None) -> Any:
        converted = super()._convert_query(query, params)
        mark = getattr(self._conn, "mark", None)
        if mark is not None:
            converted.query = mark.token.encode() + converted.query
        return converted


def _cursor_for(connection: psycopg.AsyncConnection) -> type[psycopg.AsyncCursor]:
    return _Marked if isinstance(connection, _Answering) else psycopg.AsyncCursor


class _Answering(psycopg.AsyncConnection):
    pid: int | None = None
    born: Any = None
    working: Callable[[int, Any, float, float], Awaitable[bool]] | None = None
    orphaned: Callable[[int, Any, "_Mark"], None] | None = None
    mark: "_Mark | None" = None

    heard: float = 0.0
    silent: bool = False
    dropped: bool = False

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.cursor_factory = _Marked

    def _drop(self) -> None:
        self.dropped = True
        self.pgconn.finish()

    def _exec_command(self, command: Any, *args: Any, **kwargs: Any) -> Any:
        mark = self.mark
        if (
            mark is not None
            and not self.closed
            and self.pgconn.server_version >= TAGGED_COMMANDS_VERSION
        ):
            if isinstance(command, str):
                command = command.encode(self.pgconn._encoding)
            elif isinstance(command, psycopg.sql.Composable):
                command = command.as_bytes(self)
            command = mark.token.encode() + bytes(command)
        return super()._exec_command(command, *args, **kwargs)

    async def wait(self, gen: Any, *args: Any, **kwargs: Any) -> Any:
        if args or kwargs:
            answer = await super().wait(gen, *args, **kwargs)
            self.heard = time.monotonic()
            return answer
        if self.working is None or self.pid is None:
            try:
                answer = await waiting.wait_async(gen, self.pgconn.socket, interval=WAIT_INTERVAL)
            except (asyncio.CancelledError, KeyboardInterrupt):
                self._drop()
                raise
            self.heard = time.monotonic()
            return answer
        try:
            return await self._heard(gen)
        except (asyncio.CancelledError, KeyboardInterrupt):
            if _DROPPED.get():
                self._drop()
            elif self.pgconn.transaction_status == pq.TransactionStatus.ACTIVE:
                await self._stopped(gen)
            raise

    async def _heard(self, gen: Any) -> Any:
        self.heard = time.monotonic()
        patience = min(IN_TRANSIT_SECONDS, max(0.0, _left()))
        silence = min(SILENCE_SECONDS, max(SHORTEST_SILENCE_SECONDS, patience / 3))
        try:
            state = next(gen)
            while True:
                state = gen.send(await self._answer(state, silence, patience))
        except StopIteration as finished:
            return finished.value
        except OSError as error:
            raise psycopg.OperationalError("connection socket closed") from error

    async def _answer(self, state: int, silence: float, patience: float) -> int:
        ready = _ready_now(self.pgconn.socket, state) if state & waiting.WAIT_W else 0
        if ready:
            self.heard = time.monotonic()
            return ready
        ready = await _ready(self.pgconn.socket, state, silence)
        while not ready:
            quiet = time.monotonic() - self.heard
            if not await self.working(self.pid, self.born, quiet, patience):
                ready = _ready_now(self.pgconn.socket, state)
                if ready:
                    return ready
                self.silent = True
                self._drop()
                raise psycopg.OperationalError(
                    "the postgres server did not answer: it finished or stopped the statement "
                    "but its answer never arrived, or it cannot be reached; the connection was "
                    "closed"
                )
            left = patience - (time.monotonic() - self.heard)
            wait = min(silence, left) if left > 0 else silence
            ready = await _ready(self.pgconn.socket, state, wait)
        self.heard = time.monotonic()
        return ready

    async def _stopped(self, gen: Any) -> None:
        window = max(CUT_SECONDS, min(CANCEL_SECONDS, _left()))
        window = min(window, max(LAST_CUT_SECONDS, final_left()))
        pipelined = self.pgconn.pipeline_status != pq.PipelineStatus.OFF
        try:
            async with asyncio.timeout(window):
                await self._try_cancel(timeout=window)
                if not pipelined:
                    await waiting.wait_async(gen, self.pgconn.socket, interval=WAIT_INTERVAL)
        except (TimeoutError, psycopg.Error, OSError):
            pass
        finally:
            if self.pgconn.transaction_status == pq.TransactionStatus.ACTIVE:
                self.silent = True
                self._drop()
                if self.orphaned is not None and self.pid is not None and self.mark is not None:
                    self.orphaned(self.pid, self.born, self.mark)


def _busy(row: dict[str, Any], quiet: float, patience: float) -> bool:
    if row["state"] in UNKNOWN_STATES:
        return True
    if row["wait_event"] == "ClientWrite":
        return False
    return row["wait_event"] != "ClientRead" or quiet < patience


def _ready_now(fileno: int, state: int) -> int:
    if not POLLABLE:
        return _selected_now(fileno, state)
    poller = select.poll()
    poller.register(
        fileno,
        (select.POLLIN if state & waiting.WAIT_R else 0)
        | (select.POLLOUT if state & waiting.WAIT_W else 0),
    )
    seen = 0
    for _, mask in poller.poll(0):
        seen |= mask
    broken = seen & (select.POLLERR | select.POLLHUP | select.POLLNVAL)
    return (waiting.READY_R if state & waiting.WAIT_R and seen & select.POLLIN or broken else 0) | (
        waiting.READY_W if state & waiting.WAIT_W and seen & select.POLLOUT or broken else 0
    )


def _selected_now(fileno: int, state: int) -> int:
    readable, writable, broken = select.select(
        [fileno] if state & waiting.WAIT_R else [],
        [fileno] if state & waiting.WAIT_W else [],
        [fileno],
        0,
    )
    return (waiting.READY_R if readable or broken and state & waiting.WAIT_R else 0) | (
        waiting.READY_W if writable or broken and state & waiting.WAIT_W else 0
    )


async def _ready(fileno: int, state: int, seconds: float) -> int:
    loop = asyncio.get_running_loop()
    heard = loop.create_future()
    ready = 0

    def wake(flag: int) -> None:
        nonlocal ready
        ready |= flag
        if not heard.done():
            heard.set_result(None)

    if state & waiting.WAIT_R:
        loop.add_reader(fileno, wake, waiting.READY_R)
    if state & waiting.WAIT_W:
        loop.add_writer(fileno, wake, waiting.READY_W)
    timer = loop.call_later(seconds, wake, 0)
    try:
        await heard
    finally:
        timer.cancel()
        loop.remove_reader(fileno)
        loop.remove_writer(fileno)
    return ready


class _Elsewhere(Exception):
    def __init__(self, identity: tuple[Any, ...] | None) -> None:
        super().__init__(identity)
        self.identity = identity


def _owned(connection: Any) -> bool:
    return (
        connection.autocommit
        and connection._pipeline is None
        and connection.info.transaction_status == pq.TransactionStatus.IDLE
    )


def _restorable(connection: Any) -> bool:
    status = connection.info.transaction_status
    return not connection.closed and (
        status == pq.TransactionStatus.INTRANS
        or (connection._pipeline is not None and status != pq.TransactionStatus.INERROR)
    )


def _recompiling() -> Steps[None]:
    yield RECOMPILED, {}


def _atomic(connection: Any, wrapping: bool) -> Any:
    if wrapping:
        if isinstance(connection, psycopg.AsyncConnection):
            return _within(connection)
        return connection.transaction()
    return nullcontext()


def _stepped(connection: psycopg.Connection, steps: Steps[T]) -> T:
    rows: list[dict[str, Any]] | None = None
    with (
        connection.lock,
        psycopg.Cursor(connection, row_factory=dict_row) as checking,
        psycopg.Cursor(connection, row_factory=dict_row) as cursor,
    ):
        while True:
            try:
                query, parameters, *guards = steps.send(rows)
            except StopIteration as finished:
                return finished.value
            pipeline = connection._pipeline
            if pipeline is not None:
                for guard in guards:
                    connection.wait(checking._execute_gen(*guard))
                    connection.wait(pipeline._fetch_gen(flush=True))
                connection.wait(cursor._execute_gen(query, parameters))
                connection.wait(pipeline._fetch_gen(flush=True))
            elif guards and PIPELINED:
                with connection._pipeline_nolock():
                    for guard in guards:
                        connection.wait(checking._execute_gen(*guard))
                    connection.wait(cursor._execute_gen(query, parameters, prepare=False))
            else:
                for guard in guards:
                    connection.wait(checking._execute_gen(*guard))
                connection.wait(cursor._execute_gen(query, parameters))
            rows = cursor.fetchall()


async def _driven(connection: psycopg.AsyncConnection, steps: Steps[T]) -> T:
    rows: list[dict[str, Any]] | None = None
    async with (
        connection.lock,
        _cursor_for(connection)(connection, row_factory=dict_row) as checking,
        _cursor_for(connection)(connection, row_factory=dict_row) as cursor,
    ):
        while True:
            try:
                query, parameters, *guards = steps.send(rows)
            except StopIteration as finished:
                return finished.value
            pipeline = connection._pipeline
            if pipeline is not None:
                for guard in guards:
                    await connection.wait(checking._execute_gen(*guard))
                    await connection.wait(pipeline._fetch_gen(flush=True))
                await connection.wait(cursor._execute_gen(query, parameters))
                await connection.wait(pipeline._fetch_gen(flush=True))
            elif guards and PIPELINED:
                async with connection._pipeline_nolock():
                    for guard in guards:
                        await connection.wait(checking._execute_gen(*guard))
                    await connection.wait(cursor._execute_gen(query, parameters, prepare=False))
            else:
                for guard in guards:
                    await connection.wait(checking._execute_gen(*guard))
                await connection.wait(cursor._execute_gen(query, parameters))
            rows = await cursor.fetchall()


async def _closed_quietly(connection: psycopg.AsyncConnection) -> None:
    connection.pgconn.finish()
    with suppress(psycopg.Error):
        await connection.close()


async def _asking(
    probe: psycopg.AsyncConnection,
    pid: int,
    born: Any,
    quiet: float,
    patience: float,
    seen: list[dict[str, Any] | None],
    limit: asyncio.Timeout | None = None,
) -> bool:
    row = await (await probe.execute(RUNNING, {"pid": pid, "born": born})).fetchone()
    seen.append(row)
    if limit is not None:
        limit.reschedule(asyncio.get_running_loop().time() + PROBE_SECONDS)
    if row is None or _busy(row, quiet, patience):
        return row is not None
    cursor = await probe.execute(
        ENDING,
        {"pid": pid, "born": born, "seen": row["state_change"], "wait": ENDING_MILLISECONDS},
    )
    return await cursor.fetchone() is None


async def _pipelined(
    connection: psycopg.AsyncConnection, statements: list[tuple[str, dict[str, Any]]]
) -> list[Any]:
    if not psycopg.AsyncPipeline.is_supported():
        return [await _one(connection, query, parameters) for query, parameters in statements]
    answers: list[Any] = [None] * len(statements)
    texts: list[tuple[int, tuple[Any, ...]]] = []
    adapting = Transformer(connection)
    mark = getattr(connection, "mark", None)
    token = b"" if mark is None else mark.token.encode()
    encoding = connection.info.encoding
    for index, (query, parameters) in enumerate(statements):
        converted = PostgresQuery(adapting)
        try:
            converted.convert(query, parameters)
        except Exception as error:
            answers[index] = error
            continue
        texts.append(
            (
                index,
                (
                    token + bytes(converted.query),
                    converted.params,
                    converted.types,
                    converted.formats,
                ),
            )
        )
    if texts:
        pgconn = connection.pgconn
        try:
            results = await connection.wait(_pipeline(pgconn, [text for _, text in texts]))
        except BaseException:
            if pgconn.pipeline_status != pq.PipelineStatus.OFF:
                if isinstance(connection, _Answering):
                    connection.dropped = True
                pgconn.finish()
            raise
        for (index, _), result in zip(texts, results):
            answers[index] = _answer(result, encoding)
    return answers


async def _one(
    connection: psycopg.AsyncConnection, query: str, parameters: dict[str, Any]
) -> Any:
    try:
        return await _fetch(connection, query, parameters)
    except psycopg.OperationalError:
        raise
    except Exception as error:
        return error


def _pipeline(
    pgconn: Any, statements: list[tuple[Any, ...]]
) -> Generator[Any, Any, list[list[Any]]]:
    pgconn.enter_pipeline_mode()
    for query, parameters, types, formats in statements:
        pgconn.send_query_params(query, parameters, types, formats)
        pgconn.pipeline_sync()
    while pgconn.flush() != 0:
        while not (ready := (yield waiting.Wait.RW)):
            continue
        if ready & waiting.Ready.R:
            pgconn.consume_input()
    answers = []
    for _ in statements:
        results = []
        while (result := (yield from _result(pgconn))) is not None:
            results.append(result)
        answers.append(results)
        yield from _result(pgconn)
    pgconn.exit_pipeline_mode()
    return answers


def _result(pgconn: Any) -> Generator[Any, Any, Any]:
    while pgconn.is_busy():
        while not (yield waiting.Wait.R):
            continue
        pgconn.consume_input()
    return pgconn.get_result()


def _answer(results: list[Any], encoding: str) -> Any:
    rows: list[dict[str, Any]] = []
    for result in results:
        if result.status == pq.ExecStatus.FATAL_ERROR:
            return errors.error_from_result(result, encoding=encoding)
        if result.status == pq.ExecStatus.TUPLES_OK:
            names = [result.fname(column).decode(encoding) for column in range(result.nfields)]
            rows = [
                {
                    name: _text(result.get_value(row, column), encoding)
                    for column, name in enumerate(names)
                }
                for row in range(result.ntuples)
            ]
    return rows


def _text(value: bytes | None, encoding: str) -> str | None:
    return None if value is None else value.decode(encoding)


async def _fetch(
    connection: psycopg.AsyncConnection, query: str, parameters: dict[str, Any]
) -> list[dict[str, Any]]:
    cursor = await connection.execute(query, parameters)
    return await cursor.fetchall()
