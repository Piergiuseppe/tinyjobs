# Other backends

The core package doesn't know about third-party backends. It looks an unknown URL scheme up in the
`tinyjobs.backends` entry point group, so a package registers itself with:

```toml
[project.entry-points."tinyjobs.backends"]
mysql = "tinyjobs_mysql:MySQLBackend.from_url"
```

The entry point names a factory, called as `factory(url, clock=clock, **options)` with the URL given
to `TinyJobs`, the app's clock and the keyword options the app was built with. A store reads the
time from `clock.now()`, never from `time.time()`, which is what lets tests and
[eager mode](testing-your-tasks.md) move it.

This seam is provisional until 1.0: see [Compatibility](compatibility.md) for what may still change
and how a change is announced.

Backends declare what they support (`priority`, `delayed`, `dedup`, ...) and asking for something
unsupported raises when you enqueue rather than failing quietly later. The protocol is `async`, and
`tinyjobs.testing.BackendContract` is the test suite a backend has to pass, the same one SQLite,
Postgres and Redis run:

```python
class MySQLContractTests(BackendContract, unittest.IsolatedAsyncioTestCase):
    async def make_backend(self, clock):
        return MySQLBackend.from_url(URL, clock=clock)
```

Subclassing `tinyjobs.backends.BaseBackend` leaves fifteen methods to write: `enqueue`, `claim`,
`heartbeat`, `complete`, `fail`, `release`, `cancel`, `requeue`, `delete`, `get`, `list`,
`executions`, `reap_expired`, `counts_by_status` and `stats`. From 0.24 all fifteen are abstract,
so a store that misses one cannot be built, and `tinyjobs.backends.Backend` declares every member
the package reads on a third-party store: the fifteen, and the optional ones `BaseBackend`
answers for until a store overrides them. `heartbeat` takes `worker_id=` and
returns the ids whose lease it renewed. `delete`, new in 0.19, removes a job that has not started
and that nothing waits behind, with its attempts and its deduplication key, and returns False
for any other job without touching it; and `enqueue` of an id the store already holds writes
nothing and returns the job it holds, unless the job names a parent the store does not hold,
which is refused first. `claim_job(job_id, worker_id=, lease_seconds=)` is optional: a store that implements it declares
`claim_by_id` in its capabilities, and the contract tests that claim by id are skipped
without it, or run without that step. Without it, an eager call drains every due job, as earlier
releases did, and waits for a job it inserted. A store that does not declare `loop_bound` is called
from more than one thread: claims, and the hand-backs of a claim given up, run on the app's own
loop, and every other call on the loop that made it, so state it keeps in the process needs a lock.
The template's lock is a `threading.Lock` held for a whole call, which is safe only because none of
its methods awaits anything; a store that does real I/O under it would stall its loop. The race
tests open several instances of the store; a test class whose store keeps its jobs in the process,
where two instances share nothing, sets `independent_clients = False` and races one instance against
itself. A backend that enforces [limits](limits.md) declares `limits` in its capabilities and takes
`limits=`, a mapping of task name to `tinyjobs.Limit` (`concurrency`, and `interval` in seconds), on
`claim`, and implements `release_held(tasks=, queues=)`, which returns the held jobs of the tasks
named, in the queues named or in every queue, to the queue; the contract tests for them are skipped
without the capability, and a worker or a drain whose app registers a limited task refuses such a
backend at start. A backend that keeps [a job waiting on another](jobs.md#one-job-after-another)
declares `after`: it places a job whose `after` names a parent by that parent's status when it is
inserted, raising `JobNotFoundError` for a parent it does not hold; it queues the waiting children
of a job as it completes it and cancels every waiting descendant of a job that fails for good or is
cancelled; `requeue` asks the parent again; and a waiting job holds its dedup key, which a job
placed cancelled does not, and stays out of the queued figures of `stats`. Without the capability
`after=` raises at enqueue and those contract tests are skipped; one of them cancels a job with
4,000 jobs waiting on it within `wide_cancel_seconds`, one second unless the test class sets
another. A backend that records [steps](steps.md) declares `steps` and implements four methods.
`start_step(job, name)` and `save_step(job, name, value, done)` write only while the job is
running under the worker and the claim on `job`, and return False otherwise; `start_step` creates
the step or, for one that is not done, raises `starts` once per claim; `save_step` replaces the
value of a started step and refuses to reopen a done one. `steps(job_id)` lists them by first
start, and `enqueue_stepped(job, steps)`, which `tinyjobs move` calls, stores the job as `enqueue`
does and its steps as given in the same atomic write, so that no claim sees the job without them;
for a job the store already holds it adds the steps that are missing and leaves the others as
they are, and for a job that met its deduplication key it writes none. A job's steps go when the job is deleted or pruned. Without the capability
`step` fails the job with `UnsupportedCapabilityError` and those contract tests are skipped.

The other optional members ask nothing of a store that leaves them alone. `transient_errors` is a
tuple of the exception classes that mean "the store is unreachable for now": the worker tries
again after one of them where it would give up on any other. `audit()` returns the `Finding`s that
`tinyjobs check` and the dashboard show for the store, none by default. `wait_for_jobs(worker_id=,
queues=, timeout=)` returns when a job may be ready or the timeout passes, and an idle worker
awaits it only on a store that declares `wakes_workers`; without it the worker polls. A store that
keeps a pool of connections learns its demand from `reserve(owner, jobs)`, which a worker calls
with the jobs it runs at once, and with a negative number as it leaves; it returns a whole number
of at least 1, the rounds of hand-backs the worker should allow for when it stops, and `spare()`
has the store size its pool to what was reserved. `follow_clock()` is for a store that reads its
own server's time.

Three things the built-in stores do are not part of the protocol, and a third-party store cannot
offer them: enqueueing inside the caller's transaction, `tx=`, which needs the store to share a
connection with the application; the checks a store runs on its options before it is opened; and
the hooks that make a store safe across `os.fork`.

`tests/ram_backend.py` in the repository holds `RamBackend`, an in-memory backend of about
400 lines that passes the contract with the defaults and `retention`, if you want a template. It
imports only from `tinyjobs` and `tinyjobs.backends`, which a test holds it to.
