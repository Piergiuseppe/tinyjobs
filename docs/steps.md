# Steps

A retry runs a task again from its first line. When the task calls an API, sends an email with what
it got and then writes to its database, a failure between the second and the third does all three
again. A step is a call the job remembers: once it has finished, a retry gets its recorded value
and the function is not called.

```python
from tinyjobs import step


@app.task(max_attempts=5)
def onboard(user_id: int) -> None:
    profile = step("fetch", fetch_profile, user_id)
    step("email", send_welcome, profile["email"])
    mark_onboarded(user_id)
```

`step(name, function, *args, **kwargs)` calls `function(*args, **kwargs)` and records what it
returns under `name`, in the store, with the job. In an `async def` task it is
`await astep(name, function, ...)`, which awaits the function if it is async.

A step that finished needs no code of yours. If `mark_onboarded` raises, the next attempt calls
neither `fetch_profile` nor `send_welcome`: `step` finds both recorded, hands the profile back
from the store and sends no second email. There is nothing to check and nothing to skip by hand.

Both are typed after the function they are given: a type checker refuses arguments
`fetch_profile` does not take, and knows that `profile` is what it returns. A lambda is checked
the same way and reads as the call itself: `step("fetch", lambda: fetch_profile(user_id))`.

Delivery is still [at-least-once](guarantees.md), one step at a time instead of one job at a time:
a worker that dies after the email left and before the step was recorded runs that step again.
What steps add is that the next attempt knows.

## A step that did not finish

The one case left to you is the step that started and never finished: the worker died, the job
was taken back, or the function raised, somewhere around the call. Did the email leave? tinyjobs
cannot know, only the provider does. So tinyjobs records that a step has started before it calls
the function, runs that step again on the next attempt, and gives the function what it needs to
decide.

With a provider that takes an idempotency key, that is one value and no branch:

```python
from tinyjobs import current_step


def send_welcome(email: str) -> None:
    provider.send(to=email, template="welcome", idempotency_key=current_step.get().key)
```

The key is the same on every attempt, so the provider drops the second request itself, for as
long as it remembers the key. With a provider that takes none, ask it first, and only on the
attempt that has a reason to:

```python
def send_welcome(email: str) -> None:
    here = current_step.get()
    if here.interrupted and provider.was_sent(reference=here.key):
        return
    provider.send(to=email, template="welcome", reference=here.key)
```

`interrupted` is true only there, on a step an earlier attempt started and did not finish; on a
first run the question is not asked. Without a key this makes a second send unlikely, not
impossible: an attempt that lost its job may still be inside the function when the next one asks.

`current_step.get()` is the step the function runs as; outside a step's function, the task's
own body included, it raises `LookupError` and `current_step.get(None)` returns `None`:

| | |
| --- | --- |
| `interrupted` | an earlier attempt started this step and recorded no result: the worker died, the job was taken back, or the function raised |
| `key` | the job's id and the step's name, `"<job id>:email"`, the same on every attempt: the idempotency key to give a provider |
| `starts` | how many attempts have started the step, this one included |
| `name` | the step's full name |
| `saved`, `save()` | its progress, below |

A function that raised leaves its step started, the same as a worker that died: a timeout raised
after the provider took the request is as uncertain as a crash. What to do about it is the
function's choice: ask the provider, send again with the same key, or raise `Abandon` because a
second try would be worse.

`current_step` is read from the context, not handed over, so a function that reads it has to run
as a step's function. A function that should not know about the queue takes the key as an
argument, and the task reads it inside the step's lambda:

```python
def send_welcome(email: str, idempotency_key: str) -> None:
    provider.send(to=email, template="welcome", idempotency_key=idempotency_key)


step("email", lambda: send_welcome(profile["email"], current_step.get().key))
```

The lambda is the step's function, so `current_step.get()` inside it is the step, and
`send_welcome` stays a plain function a test calls with any key.

## Progress inside a step

A step that works through many items can save how far it got, and find it again:

```python
def import_rows(file_id: int) -> None:
    here = current_step.get()
    for offset in range(here.saved or 0, row_count(file_id), 500):
        push_rows(file_id, offset, 500)
        here.save(offset + 500)
```

`here.saved` is `None` until the step saves, then the last value saved, on this attempt or an
earlier one. In an async function it is `await here.asave(value)`. Save after the work the value
stands for, and once per batch, since each save is a write to the store. The saved value goes when
the step finishes and its result takes its place.

## Names

A step is found by its name, so a name means one thing for the whole life of a job:

- A name is used once per attempt; a second call with it is refused. In a loop, end the name with
  the id of the item, `f"invoice:{invoice.id}"`, not with its position: the list may come back in
  another order on the next attempt, unless it is itself the value of an earlier step.
- A step called inside a step's function is named after both, `"outer/inner"`, and is skipped or
  run again on its own. A name of your own cannot contain `/`.
- Renaming a step, or giving a name a new meaning, starts a new step: after a deploy the retry of a
  job that was halfway runs it again, with a new key. Steps that are added, removed or moved
  around are no problem, since nothing depends on their order.
- A name is 1 to 200 printable characters, the names around it included.

## Values

What a step returns is encoded with the job's [codec](jobs.md) and decoded again before the task
gets it, on the first run as on a retry, so both see the same value; with the JSON codec that is
what the types it knows allow. A value the codec cannot encode, or one over the app's
`max_result_bytes`, fails the job with no retry, as a result does: the function has already run. Its
step stays started.

A job retried by hand, with `tinyjobs jobs retry` or the dashboard, resumes from its steps like
any other retry. Step values stay in the store for as long as their job does, which
[retention](keeping-the-database-from-growing-forever.md) decides; `result_ttl` drops the job's
result, not its steps. Return identifiers and what the next step needs, not whole documents or
personal data you would not keep in the queue.

## A transaction of your own

A step is recorded on the queue's own connection and commits at once, whatever transaction the
task has open. A step called inside `transaction.atomic()`, or any transaction of yours, stays
recorded when that transaction rolls back: the retry gets the id of a row that was never
committed, and the function is not called again. Open the transaction inside the step's function,
so that it has committed when the step is recorded:

```python
def create_order(cart_id: int) -> int:
    with transaction.atomic():
        return Order.objects.create(cart_id=cart_id).id


order_id = step("order", create_order, cart_id)
```

With the queue in the same SQLite file as your tables, a step called while the task holds a
write transaction on that file waits for a lock its own task holds and, after several times the
busy timeout, fails with `DatabaseBusyError`, an `sqlite3.OperationalError`.

## When the job is no longer this attempt's

Every write of a step is accepted only while this attempt still holds the job. Once the job was
cancelled, or its lease ended and it went back to the queue, the next step that has to run raises
`JobLostError` instead of running, and so does every step after it. A cancelled job therefore
stops at the next step it would run, and an attempt that outlived its lease does not run its steps
beside the attempt that replaced it. Let `JobLostError` end the task rather than catching it.

A step that is already recorded writes nothing, so it is not refused: an attempt that lost the job
still gets its recorded value, the one the attempt that replaced it may have just stored, and goes
on to the code after it. Code outside a step runs in an attempt that lost its job as it always
has; put in a step what must not run twice.

## Where it works

In `async def` tasks, in `def` tasks on their thread, in [isolated](isolated-tasks.md) tasks in
their job process, under `eager=True` and `app.drain()`, and in `django.tasks` tasks. A step
reaches its job through the same context `current_job` uses, so `asyncio` tasks and
`asyncio.to_thread` carry it. A thread you start yourself has it only where Python hands a new
thread its starter's context, which free-threaded 3.14 does by default and other builds do with
`-X thread_inherit_context=1`; elsewhere start it with `contextvars.copy_context().run`. A pool
of your own that outlives the job keeps, on those builds, the context of the job that first
started its threads: submit each call with `pool.submit(contextvars.copy_context().run, work)`.
A step called for an attempt that has ended raises `JobLostError`. Where no job is known,
`step` raises `StepError` rather than running the function unrecorded. Steps belong in the task
and the functions it calls, not in the `on_job_*` hooks: a hook that runs after the job has
ended can record nothing. To test a task with
steps, run it through an [eager or in-memory app](testing-your-tasks.md). The job process of an
isolated task has a store of its own on `memory://`, so isolated steps need a file or a server.

A blocking function in an async task goes through a thread:
`await astep("render", lambda: asyncio.to_thread(render_pdf, document_id))`. Handing
`asyncio.to_thread` and its arguments to `astep` one by one runs the same, but pyright reports
the call, as it does for any helper that takes a function and its arguments. Steps run at once
need names of their own and an `asyncio.TaskGroup`, which cancels the others when one fails;
`asyncio.gather` leaves them running after the attempt has ended, where their results are refused.

## Things steps are used for

- **Wait and look again.** `raise Retry(in_=60)` after the steps done so far: the next attempt
  skips them and reaches the same line. Each `Retry` uses one of the task's `max_attempts`.
- **Try one step harder than the job.** Loop inside the step's function; the job's own retries
  apply to whatever it raises in the end.
- **Start other jobs once.** `step("notify", lambda: notify.enqueue(user_id).id)` records that
  the job was sent, so a retry does not send it twice. The step returns the id because a `Job`
  is not a value the codec can record.

tinyjobs stops here: no timers that outlive a worker, no waiting for an event, no workflow of jobs
with a state of its own. [One job after another](jobs.md#one-job-after-another) chains jobs.

## Seeing them

`app.steps(job_id)`, or `await app.asteps(job_id)`, lists a job's steps in the order they first
started, and by name those that started at the same instant: `name`, `done`, `starts`,
`started_at`, `finished_at` and `value`, the encoded bytes.
`tinyjobs jobs show <id>` prints them, and the [dashboard](dashboard.md) shows them on the job's
page, each one done, running or interrupted.

## What it costs

A job that calls no step reads and writes nothing more than before. The first step of an attempt
reads the job's steps once; each step that runs then writes twice, once before the function and
once after, and a step skipped on a retry writes nothing. [Measured](measured.md) has the numbers.

An attempt reads all of its job's steps at once, so keep a job to hundreds or a few thousand of
them: 5,000 took 35 ms to read back on Redis and under 10 ms on SQLite and Postgres. For a larger
collection, save progress inside one step, or enqueue a job per item.
