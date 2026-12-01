from __future__ import annotations

import asyncio
import logging
from functools import partial
from typing import Any, Awaitable, Callable

from ..backends.base import NO_STEPS_MESSAGE, Backend
from ..exceptions import (
    JobLostError,
    ResultTooLarge,
    UnencodableResult,
    UnsupportedCapabilityError,
    error_message,
)
from ..logs import job_fields
from ..models import Job, Step
from .serialization import SerializationService

WRITE_RETRY_SECONDS = (0.25, 0.5, 1.0, 2.0, 4.0)

LOST_MESSAGE = (
    "job {job} is no longer held by this attempt: it was cancelled, it timed out, or its "
    "lease ended and it went back to the queue; step {name!r} {refused}"
)
NOT_STARTED = "was not started"
NOT_RECORDED = "ran and its result was not recorded"
NOT_SAVED = "did not save its progress"

UNENCODABLE_MESSAGE = "the value of step {name!r} cannot be recorded: {reason}"
TOO_LARGE_MESSAGE = (
    "the value of step {name!r} is {size} bytes, over max_result_bytes={cap}; "
    "store it elsewhere and keep a key to it"
)

logger = logging.getLogger("tinyjobs.worker")


class StepService:
    def __init__(
        self,
        backend: Backend,
        serialization: SerializationService,
        max_result_bytes: int | None = None,
    ) -> None:
        self._backend = backend
        self._serialization = serialization
        self._max_result_bytes = max_result_bytes

    async def recorded(self, job: Job) -> dict[str, Step]:
        if not self._backend.capabilities.steps:
            raise UnsupportedCapabilityError(NO_STEPS_MESSAGE)
        return {step.name: step for step in await self._backend.steps(job.id)}

    async def start(self, job: Job, name: str) -> None:
        started = await self._written(job, partial(self._backend.start_step, job, name))
        if not started:
            raise JobLostError(LOST_MESSAGE.format(job=job.id, name=name, refused=NOT_STARTED))

    async def finish(self, job: Job, name: str, result: Any) -> bytes | None:
        return await self._saved(job, name, result, done=True)

    async def save(self, job: Job, name: str, progress: Any) -> bytes | None:
        return await self._saved(job, name, progress, done=False)

    def decode(self, job: Job, encoded: bytes | None) -> Any:
        if encoded is None:
            return None
        return self._serialization.decode_result(encoded, job.codec)

    async def _saved(self, job: Job, name: str, value: Any, *, done: bool) -> bytes | None:
        encoded = self._encode(job, name, value)
        write = partial(self._backend.save_step, job, name, encoded, done)
        if not await self._written(job, write):
            refused = NOT_RECORDED if done else NOT_SAVED
            raise JobLostError(LOST_MESSAGE.format(job=job.id, name=name, refused=refused))
        return encoded

    def _encode(self, job: Job, name: str, value: Any) -> bytes | None:
        if value is None:
            return None
        try:
            encoded = self._serialization.encode_result(value, job.codec)
        except Exception as error:
            reason = error_message(error) or type(error).__name__
            raise UnencodableResult(UNENCODABLE_MESSAGE.format(name=name, reason=reason)) from error
        cap = self._max_result_bytes
        if cap is not None and len(encoded) > cap:
            raise ResultTooLarge(TOO_LARGE_MESSAGE.format(name=name, size=len(encoded), cap=cap))
        return encoded

    async def _written(self, job: Job, write: Callable[[], Awaitable[bool]]) -> bool:
        transient = (*getattr(self._backend, "transient_errors", ()), TimeoutError)
        for pause in WRITE_RETRY_SECONDS:
            try:
                return await write()
            except transient as error:
                logger.warning(
                    "could not record a step of job %s (%s); trying again in %.2gs",
                    job.id,
                    error_message(error) or type(error).__name__,
                    pause,
                    extra=job_fields(job),
                )
                await asyncio.sleep(pause)
        return await write()
