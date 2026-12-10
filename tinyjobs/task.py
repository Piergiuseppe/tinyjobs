from __future__ import annotations

import inspect
from functools import partial
from typing import Any, Callable, TYPE_CHECKING

from .limits import Limit
from .models import Job, JobPayload
from .options import EnqueueOptions
from .retry import RetryPolicy
from .schedules import Schedule

if TYPE_CHECKING:
    from .app import TinyJobs

Locator = tuple[str, str, tuple[Any, ...]]


class Task:
    def __init__(
        self,
        app: "TinyJobs",
        function: Callable[..., Any],
        *,
        name: str,
        options: EnqueueOptions,
        retry_policy: RetryPolicy,
        timeout: float | None = None,
        store_result: bool = False,
        result_ttl: float | None = None,
        schedule: Schedule | None = None,
        isolated: bool = False,
        registered_in: str | None = None,
        limit: Limit | None = None,
        locator: Locator | None = None,
    ) -> None:
        self._app = app
        self._function = function
        self._name = name
        self._options = options
        self._retry_policy = retry_policy
        self._timeout = timeout
        self._store_result = store_result
        self._result_ttl = result_ttl
        self._schedule = schedule
        self._isolated = isolated
        self._limit = limit
        self._locator = locator
        self._registered_in = registered_in or function.__module__
        self._signature = inspect.signature(function)
        self._is_coroutine = inspect.iscoroutinefunction(function)

    @property
    def app(self) -> "TinyJobs":
        return self._app

    @property
    def name(self) -> str:
        return self._name

    @property
    def function(self) -> Callable[..., Any]:
        return self._function

    @property
    def registered_in(self) -> str:
        return self._registered_in

    @property
    def options(self) -> EnqueueOptions:
        return self._options

    @property
    def retry_policy(self) -> RetryPolicy:
        return self._retry_policy

    @property
    def timeout(self) -> float | None:
        return self._timeout

    @property
    def store_result(self) -> bool:
        return self._store_result

    @property
    def result_ttl(self) -> float | None:
        return self._result_ttl

    @property
    def schedule(self) -> Schedule | None:
        return self._schedule

    @property
    def is_coroutine(self) -> bool:
        return self._is_coroutine

    @property
    def isolated(self) -> bool:
        return self._isolated

    @property
    def limit(self) -> Limit | None:
        return self._limit

    @property
    def locator(self) -> Locator | None:
        return self._locator

    def bind(self, args: tuple, kwargs: dict) -> JobPayload:
        bound = self._signature.bind(*args, **kwargs)
        return JobPayload(args=tuple(bound.args), kwargs=dict(bound.kwargs))

    def with_options(self, *, tx: Any = None, **overrides: Any) -> "BoundTask":
        return BoundTask(self, self._options.merged_with(**overrides), tx)

    async def aenqueue_with(
        self, options: EnqueueOptions, args: tuple, kwargs: dict
    ) -> Job:
        payload = self.bind(args, kwargs)
        await self._app._ensure_connected()
        return await self._app._send_settled(self._name, payload, options)

    async def aenqueue(self, *args: Any, **kwargs: Any) -> Job:
        return await self.aenqueue_with(self._options, args, kwargs)

    def enqueue(self, *args: Any, **kwargs: Any) -> Job:
        return self._app.run_sync(
            partial(self.aenqueue_with, self._options, args, kwargs), name="enqueue"
        )

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._function(*args, **kwargs)

    def __repr__(self) -> str:
        return f"<Task {self._name}>"


class BoundTask:
    def __init__(self, task: Task, options: EnqueueOptions, tx: Any = None) -> None:
        self._task = task
        self._options = options
        self._tx = tx

    def with_options(self, *, tx: Any = None, **overrides: Any) -> "BoundTask":
        return BoundTask(
            self._task,
            self._options.merged_with(**overrides),
            self._tx if tx is None else tx,
        )

    async def aenqueue(self, *args: Any, **kwargs: Any) -> Job:
        if self._tx is not None:
            return await self._task.app.aenqueue_in(
                self._tx, self._task.name, self._task.bind(args, kwargs), self._options
            )
        return await self._task.aenqueue_with(self._options, args, kwargs)

    def enqueue(self, *args: Any, **kwargs: Any) -> Job:
        if self._tx is not None:
            return self._task.app.enqueue_in(
                self._tx, self._task.name, self._task.bind(args, kwargs), self._options
            )
        return self._task.app.run_sync(
            partial(self._task.aenqueue_with, self._options, args, kwargs),
            name="enqueue",
        )
