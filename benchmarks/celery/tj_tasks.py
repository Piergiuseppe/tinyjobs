import os

from tinyjobs import TinyJobs

SPINS = int(os.environ.get("SPINS", "0"))
app = TinyJobs(os.environ.get("TINYJOBS_URL", "redis://localhost:6379/0"))


@app.task
def noop() -> None:
    return None


@app.task
def cpu() -> None:
    total = 0
    for number in range(SPINS):
        total += number
