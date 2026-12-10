from __future__ import annotations

import asyncio
import inspect
import threading
from concurrent.futures import Future
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from functools import partial
from typing import TYPE_CHECKING, Any, Awaitable, Callable, ParamSpec, TypeVar, overload

from .backends.loader import in_memory
from .current import current_job
from .exceptions import JobLostError, StepError, described
from .models import Job, Step
from .status import JobStatus

if TYPE_CHECKING:
    from .app import TinyJobs
    from .services.stepping import StepService

P = ParamSpec("P")
R = TypeVar("R")

NAME_CHARACTERS = 200
NESTING = "/"

OUTSIDE_MESSAGE = (
    "step {name!r} was called where no running job is known: call it from the task, or "
    "from a thread or a coroutine the task's context reaches (asyncio.to_thread and "
    "asyncio tasks carry it, a thread you start yourself needs "
    "contextvars.copy_context().run); to test a task with "
    "steps, run it through an eager or an in-memory app"
)
NAME_MESSAGE = (
    "a step name is 1 to {limit} printable characters, the names of the steps around it "
    "included, got {name}"
)
REPEATED_MESSAGE = (
    "step {name!r} was already called in this attempt; a step runs once per job, so give "
    "each call a name of its own, such as one ending in the id of the item it handles"
)
ASYNC_FUNCTION_MESSAGE = (
    "step {name!r} was given an async function, which step() cannot await; "
    "use await astep() from an async task"
)
NOT_A_FUNCTION_MESSAGE = (
    "step {name!r} was given a value of type {given}, which cannot be called: pass the function and its "
    "arguments apart, step(name, send, user), not what send(user) returned"
)
NO_STEP_MESSAGE = "no step of the running job is being run here"
ENDED_MESSAGE = "step {name!r} has ended, so it saves nothing more"
NESTING_MESSAGE = (
    "a step name cannot contain {nesting!r}, which joins the name of a step to the name "
    "of the step around it, got {name}"
)
OVER_MESSAGE = (
    "the attempt this step was called for has ended: it finished, timed out or was "
    "cancelled while this code still ran, or this runs in a thread or a pool that "
    "outlived it and kept its context; hand a pool of your own each call with "
    "contextvars.copy_context().run"
)
APART_MESSAGE = (
    "an in-memory store lives in the process that opened it, so the job process of an "
    "isolated task cannot record steps in it; use a file or a server"
)


@dataclass(slots=True, eq=False)
class RunningStep:
    name: str
    key: str
    interrupted: bool
    starts: int
    saved: Any = None
    _ledger: "StepLedger | None" = field(default=None, repr=False)
    _ended: bool = field(default=False, repr=False)

    def save(self, progress: Any) -> None:
        self._ledger.app.run_sync(partial(self.asave, progress), name="save", async_name="asave")

    async def asave(self, progress: Any) -> None:
        self.saved = await self._ledger.saved(self, progress)


@dataclass(frozen=True, slots=True)
class Entry:
    running: RunningStep | None = None
    value: Any = None


attempt_steps: ContextVar["StepLedger"] = ContextVar("tinyjobs_attempt_steps")
entered_step: ContextVar[RunningStep] = ContextVar("tinyjobs_entered_step")


def step_of_this_attempt() -> RunningStep | None:
    entered = entered_step.get(None)
    if entered is None or entered._ledger is not attempt_steps.get(None):
        return None
    return entered


class CurrentStep:
    def get(self, *otherwise: Any) -> Any:
        running = step_of_this_attempt()
        if running is not None:
            return running
        if otherwise:
            return otherwise[0]
        raise LookupError(NO_STEP_MESSAGE)


current_step = CurrentStep()


class StepLedger:
    def __init__(self, job: Job, *, apart: bool = False) -> None:
        self._job = job
        self._apart = apart
        self._recorded: dict[str, Step] | None = None
        self._reading: Future[None] | None = None
        self._guard = threading.Lock()
        self._called: set[str] = set()
        self._lost: str | None = None

    @property
    def app(self) -> "TinyJobs":
        return self._job._app_or_fail()

    async def entered(self, name: str) -> Entry:
        steps = await self._steps()
        recorded = await self._known(steps)
        self._call_once(name)
        found = recorded.get(name)
        if found is not None and found.done:
            return Entry(value=steps.decode(self._job, found.value))
        await self._holding(steps.start(self._job, name))
        return Entry(running=self._running(name, found, steps))

    async def finished(self, running: RunningStep, result: Any) -> Any:
        running._ended = True
        steps = await self._steps()
        encoded = await self._holding(steps.finish(self._job, running.name, result))
        return steps.decode(self._job, encoded)

    async def saved(self, running: RunningStep, progress: Any) -> Any:
        if running._ended:
            raise StepError(ENDED_MESSAGE.format(name=running.name))
        steps = await self._steps()
        try:
            encoded = await steps.save(self._job, running.name, progress)
        except JobLostError as lost:
            if running._ended:
                raise StepError(ENDED_MESSAGE.format(name=running.name)) from None
            self._lost = str(lost)
            raise
        return steps.decode(self._job, encoded)

    async def _steps(self) -> "StepService":
        if self._lost is not None:
            raise JobLostError(self._lost)
        app = self.app
        if self._apart and in_memory(app.url):
            raise StepError(APART_MESSAGE)
        await app._ensure_connected()
        return app._stepping

    async def _known(self, steps: "StepService") -> dict[str, Step]:
        while self._recorded is None:
            reading, mine = self._claimed_reading()
            if mine:
                await self._read(steps, reading)
            else:
                await asyncio.wait([asyncio.wrap_future(reading)])
        return self._recorded

    def _claimed_reading(self) -> tuple[Future[None], bool]:
        with self._guard:
            if self._reading is not None:
                return self._reading, False
            self._reading = Future()
            return self._reading, True

    async def _read(self, steps: "StepService", reading: Future[None]) -> None:
        try:
            self._recorded = await steps.recorded(self._job)
        finally:
            self._reading = None
            reading.set_result(None)

    def over(self) -> None:
        if self._lost is None:
            self._lost = OVER_MESSAGE

    def _call_once(self, name: str) -> None:
        with self._guard:
            if name in self._called:
                raise StepError(REPEATED_MESSAGE.format(name=name))
            self._called.add(name)

    async def _holding(self, writing: Any) -> Any:
        try:
            return await writing
        except JobLostError as lost:
            self._lost = str(lost)
            raise

    def _running(self, name: str, found: Step | None, steps: "StepService") -> RunningStep:
        return RunningStep(
            name=name,
            key=f"{self._job.id}:{name}",
            interrupted=found is not None,
            starts=1 if found is None else found.starts + 1,
            saved=None if found is None else steps.decode(self._job, found.value),
            _ledger=self,
        )


class attempting:
    def __init__(self, job: Job, *, apart: bool = False) -> None:
        self._job = job
        self._ledger = StepLedger(replace(job), apart=apart)

    def __enter__(self) -> None:
        self._running_as = current_job.set(self._job)
        self._recording = attempt_steps.set(self._ledger)

    def __exit__(self, *raised: object) -> None:
        self._ledger.over()
        attempt_steps.reset(self._recording)
        current_job.reset(self._running_as)


def step(name: str, function: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> R:
    ledger, name = _entering(name, function)
    if inspect.iscoroutinefunction(function):
        raise StepError(ASYNC_FUNCTION_MESSAGE.format(name=name))
    run = partial(ledger.app.run_sync, name="step", async_name="astep")
    entry = run(partial(ledger.entered, name))
    if entry.running is None:
        return entry.value
    with _inside(entry.running):
        result = function(*args, **kwargs)
    return run(partial(ledger.finished, entry.running, result))


@overload
async def astep(
    name: str, function: Callable[P, Awaitable[R]], /, *args: P.args, **kwargs: P.kwargs
) -> R: ...


@overload
async def astep(
    name: str, function: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs
) -> R: ...


async def astep(name: str, function: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
    ledger, name = _entering(name, function)
    entry = await ledger.entered(name)
    if entry.running is None:
        return entry.value
    with _inside(entry.running):
        result = function(*args, **kwargs)
        if inspect.isawaitable(result):
            result = await result
    return await ledger.finished(entry.running, result)


def _entering(name: str, function: Any) -> tuple[StepLedger, str]:
    ledger = attempt_steps.get(None)
    if ledger is None:
        raise StepError(OUTSIDE_MESSAGE.format(name=name))
    if not callable(function):
        raise StepError(NOT_A_FUNCTION_MESSAGE.format(name=name, given=type(function).__name__))
    own, around = _own(name), step_of_this_attempt()
    return ledger, own if around is None else _named(f"{around.name}{NESTING}{own}")


def _own(name: Any) -> str:
    own = _named(name)
    if NESTING in own:
        raise StepError(NESTING_MESSAGE.format(nesting=NESTING, name=described(name)))
    return own


def _named(name: Any) -> str:
    valid = isinstance(name, str) and 0 < len(name) <= NAME_CHARACTERS and name.isprintable()
    if not valid:
        raise StepError(NAME_MESSAGE.format(limit=NAME_CHARACTERS, name=described(name)))
    return name


class _inside:
    def __init__(self, running: RunningStep) -> None:
        self._running = running

    def __enter__(self) -> None:
        self._around = entered_step.set(self._running)

    def __exit__(self, *raised: object) -> None:
        entered_step.reset(self._around)


STEP_DONE = "done"
STEP_RUNNING = "running"
STEP_INTERRUPTED = "interrupted"


def step_status(job: Job, step: Step) -> str:
    if step.done:
        return STEP_DONE
    if job.status is JobStatus.RUNNING and step.claim == job.claims:
        return STEP_RUNNING
    return STEP_INTERRUPTED
