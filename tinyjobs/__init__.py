import sys

MINIMUM_PYTHON = (3, 12)

if sys.version_info < MINIMUM_PYTHON:
    raise RuntimeError(
        "tinyjobs needs Python {}.{} or newer, but this is Python {}.{} at {}. "
        "Run it with a newer interpreter, for example: "
        "python3.12 -m examples.demo".format(
            *MINIMUM_PYTHON,
            sys.version_info.major,
            sys.version_info.minor,
            sys.executable,
        )
    )

__version__ = "0.20.0"

from .app import TinyJobs
from .clock import Clock, FrozenClock
from .current import current_job
from .limits import Limit
from .exceptions import (
    Abandon,
    AppClosedError,
    BackendNotReadyError,
    ConfigurationError,
    EventLoopStoppedError,
    ExecutorClosedError,
    ForcedInterrupt,
    InterruptedCallError,
    IsolatedTaskError,
    JobLostError,
    JobNotFoundError,
    NewerStoreError,
    ProcessDied,
    ResultError,
    ResultTooLarge,
    Retry,
    SerializationError,
    StepError,
    SynchronousCallInsideEventLoopError,
    TaskAlreadyRegisteredError,
    TinyJobsError,
    UnencodableResult,
    UnknownBackendError,
    UnknownCodecError,
    UnknownTaskError,
    UnsupportedCapabilityError,
    WaitTimeout,
)
from .models import (
    Execution,
    ExecutionError,
    Finding,
    Job,
    JobPayload,
    Page,
    QueueStats,
    ScheduleState,
    Stats,
    Step,
)
from .retention import KEEP_EVERYTHING, RetentionPolicy
from .retry import RetryPolicy
from .scheduler import Scheduler
from .schedules import MisfirePolicy, Schedule
from .status import ExecutionStatus, JobStatus
from .steps import RunningStep, astep, current_step, step
from .task import Task
from .worker import Worker

__all__ = [
    "Abandon",
    "AppClosedError",
    "BackendNotReadyError",
    "Clock",
    "ConfigurationError",
    "EventLoopStoppedError",
    "Execution",
    "ExecutionError",
    "ExecutionStatus",
    "ExecutorClosedError",
    "Finding",
    "ForcedInterrupt",
    "FrozenClock",
    "InterruptedCallError",
    "IsolatedTaskError",
    "Job",
    "JobLostError",
    "JobNotFoundError",
    "JobPayload",
    "JobStatus",
    "KEEP_EVERYTHING",
    "Limit",
    "MisfirePolicy",
    "NewerStoreError",
    "Page",
    "ProcessDied",
    "QueueStats",
    "ResultError",
    "ResultTooLarge",
    "RetentionPolicy",
    "Retry",
    "RetryPolicy",
    "RunningStep",
    "Schedule",
    "Scheduler",
    "ScheduleState",
    "SerializationError",
    "Stats",
    "Step",
    "StepError",
    "SynchronousCallInsideEventLoopError",
    "Task",
    "TaskAlreadyRegisteredError",
    "TinyJobs",
    "TinyJobsError",
    "UnencodableResult",
    "UnknownBackendError",
    "UnknownCodecError",
    "UnknownTaskError",
    "UnsupportedCapabilityError",
    "WaitTimeout",
    "Worker",
    "__version__",
    "astep",
    "current_job",
    "current_step",
    "step",
]
