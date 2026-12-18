import os
import signal
import subprocess
import sys
import time

import redis

JOBS = 80_000
WORKERS = 3
CELERY_URL = os.environ.get("CELERY_URL", "redis://localhost:6379/1")
store = redis.Redis.from_url(CELERY_URL)


def spins_for_a_millisecond() -> int:
    spins = 20_000
    best = 1.0
    for _ in range(30):
        started = time.perf_counter()
        total = 0
        for number in range(spins):
            total += number
        best = min(best, time.perf_counter() - started)
    return int(spins * 0.001 / best)


def middle_rate(remaining) -> float:
    upper = lower = None
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline:
        left = remaining()
        now = time.monotonic()
        if upper is None and left <= JOBS * 0.9:
            upper = now
        if left <= JOBS * 0.1:
            lower = now
            break
        time.sleep(0.02)
    if upper is None or lower is None:
        return float("nan")
    return JOBS * 0.8 / (lower - upper)


def stop(workers) -> None:
    for worker in workers:
        worker.send_signal(signal.SIGTERM)
    for worker in workers:
        try:
            worker.wait(30)
        except subprocess.TimeoutExpired:
            worker.kill()
            worker.wait()


def tinyjobs_run(task: str) -> float:
    store.flushall()
    import tj_tasks

    started = time.monotonic()
    send = getattr(tj_tasks, task).enqueue
    for _ in range(JOBS):
        send()
    print(f"  tinyjobs enqueued {JOBS / (time.monotonic() - started):.0f}/s", flush=True)
    command = [sys.executable, "-m", "tinyjobs", "worker", "--app", "tj_tasks:app", "--concurrency", "128",
               "--no-scheduler", "--no-purge", "--log-level", "WARNING"]
    workers = [subprocess.Popen(command) for _ in range(WORKERS)]

    def remaining() -> int:
        counts = tj_tasks.app.counts()
        return counts.get("queued", 0) + counts.get("running", 0)

    rate = middle_rate(remaining)
    stop(workers)
    return rate


def celery_run(task: str, pool: list[str]) -> float:
    store.flushall()
    import ce_tasks

    started = time.monotonic()
    send = getattr(ce_tasks, task).delay
    for _ in range(JOBS):
        send()
    print(f"  celery enqueued {JOBS / (time.monotonic() - started):.0f}/s", flush=True)
    command = [sys.executable, "-m", "celery", "-A", "ce_tasks", "worker", *pool, "--without-heartbeat",
               "--without-gossip", "--without-mingle", "-l", "WARNING"]
    workers = [subprocess.Popen(command)]
    rate = middle_rate(lambda: store.llen("celery"))
    stop(workers)
    return rate


os.environ["SPINS"] = str(spins_for_a_millisecond())
print("spins for 1 ms:", os.environ["SPINS"], flush=True)
import celery, tinyjobs
print("tinyjobs", tinyjobs.__version__, "celery", celery.__version__, sys.version.split()[0], flush=True)
for round_number in (1, 2):
    for task in ("noop", "cpu"):
        print(f"round {round_number} {task}", flush=True)
        print(f"RESULT tinyjobs {task} {tinyjobs_run(task):.0f}", flush=True)
        print(f"RESULT celery-prefork {task} {celery_run(task, ['--pool', 'prefork', '-c', '3']):.0f}", flush=True)
print("BENCH DONE", flush=True)
