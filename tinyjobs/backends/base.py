from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Collection, Mapping, Protocol, Sequence, runtime_checkable

from ..limits import Limit
from ..exceptions import UnsupportedCapabilityError
from ..models import Execution, ExecutionError, Finding, Job, Page, ScheduleState, Stats, Step
from ..retention import RetentionPolicy
from ..status import ExecutionStatus, JobStatus


LEASE_EXPIRED_MESSAGE = (
    "lease expired: the worker holding this job stopped reporting"
)

NO_STEPS_MESSAGE = "this backend does not keep the steps of a job"


@dataclass(frozen=True, slots=True)
class Capabilities:
    priority: bool = True
    delayed: bool = True
    dedup: bool = False
    transactional_enqueue: bool = False
    retention: bool = False
    schedules: bool = False
    max_payload_bytes: int | None = None
    loop_bound: bool = False
    result_ttl: bool = False
    limits: bool = False
    after: bool = False
    steps: bool = False
    claim_by_id: bool = False
    wakes_workers: bool = False


@runtime_checkable
class Backend(Protocol):
    capabilities: Capabilities
    transient_errors: tuple[type[BaseException], ...]

    async def setup(self) -> None: ...

    async def close(self) -> None: ...

    async def follow_clock(self) -> None: ...

    def reserve(self, owner: object, jobs: int) -> int: ...

    async def spare(self) -> None: ...

    async def enqueue(self, job: Job) -> Job: ...

    async def enqueue_many(self, jobs: Sequence[Job]) -> list[Job]: ...

    async def claim(
        self,
        *,
        worker_id: str,
        queues: Sequence[str],
        limit: int,
        lease_seconds: float,
        limits: Mapping[str, Limit] | None = None,
    ) -> list[Job]: ...

    async def claim_job(
        self, job_id: str, *, worker_id: str, lease_seconds: float
    ) -> Job | None: ...

    async def wait_for_jobs(
        self, *, worker_id: str, queues: Sequence[str], timeout: float
    ) -> None: ...

    async def heartbeat(
        self,
        job_ids: Sequence[str],
        lease_seconds: float,
        worker_id: str | None = None,
    ) -> Collection[str] | None: ...

    async def complete(self, job: Job, result: bytes | None) -> bool: ...

    async def fail(
        self,
        job: Job,
        error: ExecutionError,
        retry_at: float | None,
        execution_status: ExecutionStatus = ExecutionStatus.FAILED,
    ) -> bool: ...

    async def release(self, job: Job, delay: float = 0.0) -> bool: ...

    async def release_many(self, jobs: Sequence[Job]) -> int: ...

    async def hand_back(self, job: Job, delay: float = 0.0) -> bool: ...

    async def release_held(
        self, tasks: Collection[str], queues: Sequence[str] | None = None
    ) -> int: ...

    async def cancel(self, job_id: str) -> bool: ...

    async def requeue(self, job_id: str) -> bool: ...

    async def delete(self, job_id: str) -> bool: ...

    async def get(self, job_id: str) -> Job | None: ...

    async def list(
        self,
        *,
        status: JobStatus | None = None,
        queue: str | None = None,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Page: ...

    async def executions(self, job_id: str) -> list[Execution]: ...

    async def steps(self, job_id: str) -> list[Step]: ...

    async def start_step(self, job: Job, name: str) -> bool: ...

    async def save_step(
        self, job: Job, name: str, value: bytes | None, done: bool = False
    ) -> bool: ...

    async def enqueue_stepped(self, job: Job, steps: Sequence[Step]) -> Job: ...

    async def reap_expired(self) -> int: ...

    async def counts_by_status(self) -> dict[str, int]: ...

    async def stats(self, now: float) -> Stats: ...

    async def audit(self) -> list[Finding]: ...

    async def purge(
        self, policy: RetentionPolicy, now: float
    ) -> int | None: ...

    async def expire_results(
        self, task: str, ttl: float, now: float, batch: int = 500, since: float = 0.0
    ) -> int: ...

    async def schedules(self) -> list[ScheduleState]: ...

    async def register_schedules(self, states: Sequence[ScheduleState]) -> None: ...

    async def fire_schedule(
        self,
        name: str,
        *,
        expected: float,
        next_run_at: float,
        jobs: Sequence[Job],
    ) -> list[Job] | None: ...


class BaseBackend(ABC):
    capabilities: Capabilities = Capabilities()
    transient_errors: tuple[type[BaseException], ...] = ()

    async def setup(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def follow_clock(self) -> None:
        return None

    def reserve(self, owner: object, jobs: int) -> int:
        return 1

    async def spare(self) -> None:
        return None

    @abstractmethod
    async def enqueue(self, job: Job) -> Job: ...

    @abstractmethod
    async def delete(self, job_id: str) -> bool: ...

    @abstractmethod
    async def claim(
        self,
        *,
        worker_id: str,
        queues: Sequence[str],
        limit: int,
        lease_seconds: float,
        limits: Mapping[str, Limit] | None = None,
    ) -> list[Job]: ...

    @abstractmethod
    async def heartbeat(
        self,
        job_ids: Sequence[str],
        lease_seconds: float,
        worker_id: str | None = None,
    ) -> Collection[str] | None: ...

    @abstractmethod
    async def complete(self, job: Job, result: bytes | None) -> bool: ...

    @abstractmethod
    async def fail(
        self,
        job: Job,
        error: ExecutionError,
        retry_at: float | None,
        execution_status: ExecutionStatus = ExecutionStatus.FAILED,
    ) -> bool: ...

    @abstractmethod
    async def release(self, job: Job, delay: float = 0.0) -> bool: ...

    @abstractmethod
    async def cancel(self, job_id: str) -> bool: ...

    @abstractmethod
    async def requeue(self, job_id: str) -> bool: ...

    @abstractmethod
    async def get(self, job_id: str) -> Job | None: ...

    @abstractmethod
    async def list(
        self,
        *,
        status: JobStatus | None = None,
        queue: str | None = None,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Page: ...

    @abstractmethod
    async def executions(self, job_id: str) -> list[Execution]: ...

    @abstractmethod
    async def reap_expired(self) -> int: ...

    @abstractmethod
    async def counts_by_status(self) -> dict[str, int]: ...

    @abstractmethod
    async def stats(self, now: float) -> Stats: ...

    async def claim_job(
        self, job_id: str, *, worker_id: str, lease_seconds: float
    ) -> Job | None:
        return None

    async def wait_for_jobs(
        self, *, worker_id: str, queues: Sequence[str], timeout: float
    ) -> None:
        await asyncio.sleep(timeout)

    async def audit(self) -> list[Finding]:
        return []

    async def enqueue_many(self, jobs: Sequence[Job]) -> list[Job]:
        return [await self.enqueue(job) for job in jobs]

    async def hand_back(self, job: Job, delay: float = 0.0) -> bool:
        return await self.release(job, delay)

    async def release_many(self, jobs: Sequence[Job]) -> int:
        released = await asyncio.gather(*(self.release(job) for job in jobs))
        return sum(map(bool, released))

    async def release_held(
        self, tasks: Collection[str], queues: Sequence[str] | None = None
    ) -> int:
        return 0

    async def steps(self, job_id: str) -> list[Step]:
        return []

    async def start_step(self, job: Job, name: str) -> bool:
        raise UnsupportedCapabilityError(NO_STEPS_MESSAGE)

    async def save_step(
        self, job: Job, name: str, value: bytes | None, done: bool = False
    ) -> bool:
        raise UnsupportedCapabilityError(NO_STEPS_MESSAGE)

    async def enqueue_stepped(self, job: Job, steps: Sequence[Step]) -> Job:
        raise UnsupportedCapabilityError(NO_STEPS_MESSAGE)

    async def purge(self, policy: RetentionPolicy, now: float) -> int | None:
        return None

    async def expire_results(
        self, task: str, ttl: float, now: float, batch: int = 500, since: float = 0.0
    ) -> int:
        return 0

    async def schedules(self) -> list[ScheduleState]:
        return []

    async def register_schedules(self, states: Sequence[ScheduleState]) -> None:
        return None

    async def fire_schedule(
        self,
        name: str,
        *,
        expected: float,
        next_run_at: float,
        jobs: Sequence[Job],
    ) -> list[Job] | None:
        return None

    async def __aenter__(self) -> "BaseBackend":
        await self.setup()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()
