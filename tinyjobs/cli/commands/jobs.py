from __future__ import annotations

import argparse

from ...models import Job, Step
from ...status import STATUS_NOTES, JobStatus
from ...steps import step_status
from ..formatting import format_duration, format_timestamp, render_table, shorten
from .base import Command

STEP_HEADERS = ("STEP", "STATUS", "STARTS", "FIRST STARTED", "DONE")
LIST_HEADERS = ("ID", "TASK", "STATUS", "QUEUE", "ATT", "CREATED")


def described_status(job: Job) -> str:
    note = STATUS_NOTES.get(job.status.value)
    return f"{job.status} ({note})" if note else str(job.status)


class JobsCommand(Command):
    name = "jobs"
    help = "inspect and control jobs"

    def configure(
        self, parser: argparse.ArgumentParser, shared: argparse.ArgumentParser
    ) -> None:
        actions = parser.add_subparsers(dest="action", required=True)

        listing = actions.add_parser(
            "list", help="list jobs, newest first", parents=[shared]
        )
        listing.add_argument(
            "--status", choices=[str(s) for s in JobStatus], default=None
        )
        listing.add_argument("--queue", default=None)
        listing.add_argument("--limit", type=int, default=50)

        show = actions.add_parser(
            "show", help="show one job and every attempt", parents=[shared]
        )
        show.add_argument("job_id")

        retry = actions.add_parser(
            "retry", help="requeue a failed or cancelled job", parents=[shared]
        )
        retry.add_argument("job_id")

        cancel = actions.add_parser(
            "cancel", help="cancel a job that has not finished", parents=[shared]
        )
        cancel.add_argument("job_id")

    def run(self, args: argparse.Namespace) -> int:
        app = self.resolve_app(args)
        handler = getattr(self, f"_{args.action}")
        return handler(app, args)

    def _list(self, app, args: argparse.Namespace) -> int:
        page = app.jobs(
            status=JobStatus(args.status) if args.status else None,
            queue=args.queue,
            limit=args.limit,
        )
        rows = [
            (
                job.id,
                shorten(job.task, 34),
                str(job.status),
                job.queue,
                f"{job.attempts}/{job.max_attempts}",
                format_timestamp(job.created_at),
            )
            for job in page.items
        ]
        print(render_table(LIST_HEADERS, rows))
        if page.cursor:
            print(f"\nmore results available after {page.cursor}")
        return 0

    def _show(self, app, args: argparse.Namespace) -> int:
        job = app.get(args.job_id)
        if job is None:
            print(f"no job with id {args.job_id}")
            return 1
        payload = app.decode(job)
        print(f"id         {job.id}")
        print(f"task       {job.task}")
        print(f"status     {described_status(job)}")
        print(f"queue      {job.queue}  priority {job.priority}")
        print(f"attempts   {job.attempts}/{job.max_attempts}")
        print(f"args       {payload.args!r}")
        print(f"kwargs     {payload.kwargs!r}")
        print(f"created    {format_timestamp(job.created_at)}")
        print(f"run at     {format_timestamp(job.run_at)}")
        print(f"finished   {format_timestamp(job.finished_at)}")
        if job.after:
            print(f"after      {job.after}")
        if job.last_error:
            print(f"last error {job.last_error}")
        print("\nattempts")
        for execution in app.executions(job.id):
            print(
                f"  {execution.attempt:>3}  {str(execution.status):<8} "
                f"{format_duration(execution.duration):>8}  "
                f"{execution.worker_id}  {execution.error_type or ''}"
            )
        self._show_steps(job, app.steps(job.id))
        return 0

    def _show_steps(self, job: Job, steps: list[Step]) -> None:
        if not steps:
            return
        print("\nsteps")
        rows = [
            (
                step.name,
                step_status(job, step),
                str(step.starts),
                format_timestamp(step.started_at),
                format_timestamp(step.finished_at),
            )
            for step in steps
        ]
        print(render_table(STEP_HEADERS, rows))

    def _retry(self, app, args: argparse.Namespace) -> int:
        if not app.retry(args.job_id):
            print(
                f"job {args.job_id} is not failed or cancelled, the job it runs after did "
                "not succeed, another active job holds its dedup key, or it is not in the store"
            )
            return 1
        job = app.get(args.job_id)
        if job is not None and job.status is JobStatus.WAITING:
            print(f"job {args.job_id} waits for job {job.after}")
        else:
            print(f"job {args.job_id} requeued")
        return 0

    def _cancel(self, app, args: argparse.Namespace) -> int:
        if not app.cancel(args.job_id):
            print(f"job {args.job_id} has finished already, or is not in the store")
            return 1
        print(f"job {args.job_id} cancelled")
        return 0
