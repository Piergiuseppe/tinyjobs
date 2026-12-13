from __future__ import annotations

import threading
from collections import Counter
from dataclasses import replace
from functools import wraps
from itertools import count

from tinyjobs import (
    Clock,
    Execution,
    ExecutionError,
    ExecutionStatus,
    Job,
    JobStatus,
    Page,
    QueueStats,
    Stats,
    Step,
)
from tinyjobs.backends import BaseBackend, Capabilities

LEASE_EXPIRED_MESSAGE = "lease expired: the worker holding this job stopped reporting"


def locked(method):
    @wraps(method)
    async def called(self, *args, **kwargs):
        with self._lock:
            return await method(self, *args, **kwargs)

    return called


class RamBackend(BaseBackend):
    capabilities = Capabilities(retention=True, steps=True)

    def __init__(self, url: str, *, clock: Clock | None = None, **options) -> None:
        self._clock = clock or Clock()
        self._jobs: dict[str, Job] = {}
        self._order: dict[str, int] = {}
        self._sent = count()
        self._runs: dict[str, list[Execution]] = {}
        self._steps: dict[str, dict[str, Step]] = {}
        self._purged_at: float | None = None
        self._lock = threading.Lock()

    @classmethod
    def from_url(cls, url: str, **options) -> "RamBackend":
        return cls(url, **options)

    @locked
    async def enqueue(self, job: Job) -> Job:
        if job.id in self._jobs:
            return replace(self._jobs[job.id])
        self._jobs[job.id] = replace(job)
        self._order[job.id] = next(self._sent)
        self._runs[job.id] = []
        return job

    @locked
    async def claim(
        self, *, worker_id, queues, limit, lease_seconds, limits=None
    ) -> list[Job]:
        now = self._clock.now()
        due = [
            job
            for job in self._jobs.values()
            if job.status is JobStatus.QUEUED and job.queue in queues and job.run_at <= now
        ]
        due.sort(key=lambda job: (-job.priority, job.run_at, self._order[job.id]))
        claimed = []
        for job in due[:limit]:
            taken = self._put(
                job,
                status=JobStatus.RUNNING,
                worker_id=worker_id,
                attempts=job.attempts + 1,
                claims=job.claims + 1,
                lease_expires_at=now + lease_seconds,
            )
            self._runs[job.id].append(
                Execution(
                    job.id,
                    taken.attempts,
                    ExecutionStatus.RUNNING,
                    worker_id,
                    started_at=now,
                    claim=taken.claims,
                )
            )
            claimed.append(replace(taken))
        return claimed

    @locked
    async def heartbeat(self, job_ids, lease_seconds, worker_id=None) -> list[str]:
        renewed = []
        for job_id in job_ids:
            job = self._jobs.get(job_id)
            if job is None or job.status is not JobStatus.RUNNING:
                continue
            if worker_id is not None and job.worker_id != worker_id:
                continue
            self._put(job, lease_expires_at=self._clock.now() + lease_seconds)
            renewed.append(job_id)
        return renewed

    @locked
    async def complete(self, job: Job, result: bytes | None) -> bool:
        held = self._held(job)
        if held is None:
            return False
        self._end(
            held,
            JobStatus.SUCCESS,
            ExecutionStatus.SUCCESS,
            result_payload=result,
            last_error=None,
        )
        return True

    @locked
    async def fail(
        self,
        job: Job,
        error: ExecutionError,
        retry_at: float | None,
        execution_status: ExecutionStatus = ExecutionStatus.FAILED,
    ) -> bool:
        held = self._held(job)
        if held is None:
            return False
        if retry_at is None:
            self._end(held, JobStatus.FAILED, execution_status, error, last_error=error.summary)
        else:
            self._requeue(held, execution_status, error, run_at=retry_at, last_error=error.summary)
        return True

    @locked
    async def release(self, job: Job, delay: float = 0.0) -> bool:
        held = self._held(job)
        if held is None:
            return False
        self._requeue(held, ExecutionStatus.LOST, run_at=self._clock.now() + delay)
        return True

    @locked
    async def hand_back(self, job: Job, delay: float = 0.0) -> bool:
        held = self._held(job)
        if held is None:
            return False
        self._runs[held.id].pop()
        self._put(
            held,
            status=JobStatus.QUEUED,
            run_at=self._clock.now() + delay,
            attempts=held.attempts - 1,
            hand_backs=held.hand_backs + 1,
            worker_id=None,
            lease_expires_at=None,
        )
        return True

    @locked
    async def cancel(self, job_id: str) -> bool:
        job = self._jobs.get(job_id)
        if job is None or job.status.is_terminal:
            return False
        if job.status is JobStatus.RUNNING:
            self._close(job, ExecutionStatus.CANCELLED)
        self._put(
            job,
            status=JobStatus.CANCELLED,
            finished_at=self._clock.now(),
            lease_expires_at=None,
            hand_backs=0,
        )
        return True

    @locked
    async def requeue(self, job_id: str) -> bool:
        job = self._jobs.get(job_id)
        if job is None or job.status not in (JobStatus.FAILED, JobStatus.CANCELLED):
            return False
        self._put(
            job,
            status=JobStatus.QUEUED,
            run_at=job.created_at if job.claims == 0 else self._clock.now(),
            attempts=0,
            last_error=None,
            finished_at=None,
            worker_id=None,
            lease_expires_at=None,
        )
        return True

    @locked
    async def delete(self, job_id: str) -> bool:
        job = self._jobs.get(job_id)
        if job is None or job.status not in (
            JobStatus.QUEUED, JobStatus.HELD, JobStatus.WAITING
        ):
            return False
        if any(
            other.after == job_id and other.status is JobStatus.WAITING
            for other in self._jobs.values()
        ):
            return False
        self._forget(job_id)
        return True

    @locked
    async def get(self, job_id: str) -> Job | None:
        job = self._jobs.get(job_id)
        return None if job is None else replace(job)

    @locked
    async def list(self, *, status=None, queue=None, limit=100, cursor=None) -> Page:
        found = [
            job
            for job in sorted(self._jobs.values(), key=lambda job: -self._order[job.id])
            if (cursor is None or self._order[job.id] < int(cursor))
            and (status is None or job.status is status)
            and (queue is None or job.queue == queue)
        ]
        page = found[:limit]
        more = len(found) > limit
        return Page(
            items=[replace(job) for job in page],
            cursor=str(self._order[page[-1].id]) if more else None,
        )

    @locked
    async def executions(self, job_id: str) -> list[Execution]:
        return [replace(run) for run in self._runs.get(job_id, [])]

    @locked
    async def steps(self, job_id: str) -> list[Step]:
        steps = self._steps.get(job_id, {}).values()
        return sorted(steps, key=lambda step: (step.started_at, step.name))

    @locked
    async def start_step(self, job: Job, name: str) -> bool:
        held = self._held(job)
        if held is None:
            return False
        steps = self._steps.setdefault(job.id, {})
        step = steps.get(name)
        if step is None:
            steps[name] = Step(job.id, name, claim=held.claims, started_at=self._clock.now())
        elif not step.done and step.claim != held.claims:
            steps[name] = replace(step, starts=step.starts + 1, claim=held.claims)
        return True

    @locked
    async def save_step(
        self, job: Job, name: str, value: bytes | None, done: bool = False
    ) -> bool:
        step = self._steps.get(job.id, {}).get(name)
        if self._held(job) is None or step is None or (step.done and not done):
            return False
        finished_at = self._clock.now() if done else None
        self._steps[job.id][name] = replace(
            step, value=value, done=done, finished_at=finished_at
        )
        return True

    async def enqueue_stepped(self, job: Job, steps) -> Job:
        stored = await self.enqueue(job)
        if stored.id == job.id:
            held = self._steps.setdefault(job.id, {})
            for step in steps:
                held.setdefault(step.name, replace(step, job_id=job.id))
        return stored

    @locked
    async def reap_expired(self) -> int:
        now = self._clock.now()
        expired = [
            job
            for job in self._jobs.values()
            if job.status is JobStatus.RUNNING and job.lease_expires_at < now
        ]
        for job in expired:
            if job.attempts < job.max_attempts:
                self._requeue(
                    job, ExecutionStatus.LOST, run_at=now, last_error=LEASE_EXPIRED_MESSAGE
                )
            else:
                self._end(
                    job,
                    JobStatus.FAILED,
                    ExecutionStatus.LOST,
                    run_at=now,
                    worker_id=None,
                    last_error=LEASE_EXPIRED_MESSAGE,
                )
        return len(expired)

    @locked
    async def counts_by_status(self) -> dict[str, int]:
        return dict(Counter(str(job.status) for job in self._jobs.values()))

    @locked
    async def stats(self, now: float) -> Stats:
        queues = []
        for queue in sorted({job.queue for job in self._jobs.values()}):
            jobs = [job for job in self._jobs.values() if job.queue == queue]
            due = [
                job.run_at
                for job in jobs
                if job.status is JobStatus.QUEUED and job.run_at <= now
            ]
            queues.append(
                QueueStats(
                    queue,
                    dict(Counter(str(job.status) for job in jobs)),
                    min(due, default=None),
                )
            )
        running = [job for job in self._jobs.values() if job.status is JobStatus.RUNNING]
        queued = [job for job in self._jobs.values() if job.status is JobStatus.QUEUED]
        return Stats(
            queues=queues,
            expired_leases=sum(job.lease_expires_at < now for job in running),
            queued_tasks=dict(Counter(job.task for job in queued)),
        )

    @locked
    async def purge(self, policy, now: float) -> int | None:
        if not policy.enabled:
            return None
        if self._purged_at is not None and now - self._purged_at < policy.interval:
            return None
        self._purged_at = now
        doomed: list[Job] = []
        for status, horizon in policy.horizons(now).items():
            past = [
                job
                for job in self._jobs.values()
                if job.status is status
                and job.finished_at is not None
                and job.finished_at < horizon
            ]
            past.sort(key=lambda job: job.finished_at)
            doomed.extend(past[: policy.maximum_per_sweep - len(doomed)])
        for job in doomed:
            self._forget(job.id)
        return len(doomed)

    def _forget(self, job_id: str) -> None:
        del self._jobs[job_id], self._runs[job_id], self._order[job_id]
        self._steps.pop(job_id, None)

    def _held(self, job: Job) -> Job | None:
        current = self._jobs.get(job.id)
        if (
            current is None
            or current.status is not JobStatus.RUNNING
            or current.worker_id != job.worker_id
            or current.claims != job.claims
        ):
            return None
        return current

    def _put(self, job: Job, **changes) -> Job:
        self._jobs[job.id] = replace(job, **changes)
        return self._jobs[job.id]

    def _close(
        self, job: Job, status: ExecutionStatus, error: ExecutionError | None = None
    ) -> None:
        run = self._runs[job.id][-1]
        run.status = status
        run.finished_at = self._clock.now()
        if error is not None:
            run.error_type, run.traceback = error.type, error.traceback

    def _end(
        self,
        job: Job,
        status: JobStatus,
        ran: ExecutionStatus,
        error: ExecutionError | None = None,
        **changes,
    ) -> None:
        self._close(job, ran, error)
        self._put(
            job,
            status=status,
            finished_at=self._clock.now(),
            lease_expires_at=None,
            hand_backs=0,
            **changes,
        )

    def _requeue(
        self,
        job: Job,
        ran: ExecutionStatus,
        error: ExecutionError | None = None,
        **changes,
    ) -> None:
        self._close(job, ran, error)
        self._put(
            job,
            status=JobStatus.QUEUED,
            worker_id=None,
            lease_expires_at=None,
            hand_backs=0,
            **changes,
        )
