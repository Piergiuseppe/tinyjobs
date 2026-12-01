from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, TYPE_CHECKING

from ..models import Job, JobPayload

if TYPE_CHECKING:
    from ..task import Task


class Executor(ABC):
    @abstractmethod
    async def execute(
        self, task: "Task", payload: JobPayload, *, job: Job | None = None
    ) -> Any: ...

    def shutdown(self) -> None:
        return None


CANCELLED_ITSELF_MESSAGE = (
    "{name} raised asyncio.CancelledError while nothing was cancelling its attempt, as a "
    "task that awaits a task it has cancelled does"
)


def cancelled_itself(task: "Task") -> RuntimeError:
    return RuntimeError(CANCELLED_ITSELF_MESSAGE.format(name=task.name))
