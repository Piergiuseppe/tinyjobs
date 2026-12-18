import os

from celery import Celery

SPINS = int(os.environ.get("SPINS", "0"))
app = Celery("ce_tasks", broker=os.environ.get("CELERY_URL", "redis://localhost:6379/1"))
app.conf.task_ignore_result = True
app.conf.broker_connection_retry_on_startup = True


@app.task
def noop() -> None:
    return None


@app.task
def cpu() -> None:
    total = 0
    for number in range(SPINS):
        total += number
