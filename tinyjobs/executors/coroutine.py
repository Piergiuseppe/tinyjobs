from __future__ import annotations

import asyncio
from typing import Any, TYPE_CHECKING

from ..models import Job, JobPayload
from .base import Executor, cancelled_itself

if TYPE_CHECKING:
    from ..task import Task


class CoroutineExecutor(Executor):
    def __init__(self, concurrency: int) -> None:
        self._slots = asyncio.Semaphore(concurrency)

    async def execute(self, task: "Task", payload: JobPayload, *, job: Job | None = None) -> Any:
        async with self._slots:
            if task.timeout is None:
                return await _called(task, payload)
            async with asyncio.timeout(task.timeout):
                return await _called(task, payload)


async def _called(task: "Task", payload: JobPayload) -> Any:
    try:
        return await task.function(*payload.args, **payload.kwargs)
    except asyncio.CancelledError as cancelled:
        running = asyncio.current_task()
        if running is None or running.cancelling():
            raise
        raise cancelled_itself(task) from cancelled
