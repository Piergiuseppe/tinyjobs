from __future__ import annotations

__all__ = ["JobCancelled", "WorkerLost"]


class JobCancelled(Exception):
    pass


class WorkerLost(Exception):
    pass
