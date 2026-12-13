# Compatibility

tinyjobs is at 0.x: it works and it is measured, and parts of it are still being settled. This page
says what a release may change, how you find out, and what has to be true before a 1.0.

## What is public

Public, and treated with the care described below:

- every name in `tinyjobs.__all__`, whether or not a page here shows it, and the names the
  other public modules export, [listed below](#the-modules);
- the options of `@app.task`, `with_options` and `TinyJobs(...)` that these pages show;
- on a `TinyJobs` app, every name without a leading underscore, [listed below](#the-app);
- the `tinyjobs` commands and their flags, and their exit statuses where a page states them;
- the Prometheus metric names and labels, and the fields of the JSON log lines;
- the URL schemes, the store options tinyjobs defines itself, and the Django settings keys.

Not public, even where nothing hides it:

- any module, class, method or attribute these pages do not show. Many modules of the package
  have no leading underscore, and an import that works is not a promise: the public modules
  are the ones [listed below](#the-modules), and a name is public when its module's `__all__`
  has it. On a `TinyJobs` app the line is in the code from 0.23: what the worker and the
  integrations use between themselves starts with an underscore;
- the tables, columns and keys of a store. Read them for a one-off question, as
  [How it works](how-it-works.md) shows, and expect a release to change them through its own
  migration;
- the JSON behind the dashboard, and the exact wording of messages, log lines and command output.

Provisional:

- the [backend protocol](other-backends.md), which is `BaseBackend`, `Backend` and `Capabilities`
  in `tinyjobs.backends`, and its contract tests in `tinyjobs.testing`. Every release that added a
  feature a store must carry has changed them. From 0.24 `Backend` declares every member the
  package reads on a store, except the three behind `tx=` that only the built-in stores have,
  and a test fails when the package reads one it does not declare. A
  third-party store should pin the minor release it was tested on.
  `Job`, `Page`, `Stats`, `QueueStats`, `Execution` and `Finding` are public for the code that
  reads them; the fields a store has to fill in are part of this protocol and may grow with it.

## What a release may change

- From 0.18, a patch release fixes defects and changes nothing else that is public or provisional,
  nor a store's layout, and needs no stop.
- A minor release, 0.x, adds things and may change something public. Every such change is listed
  in the [changelog](https://github.com/Piergiuseppe/tinyjobs/blob/main/CHANGELOG.md) under
  *Changed*, with what to do about it.
- From 0.18, a public name that is renamed or removed keeps working for at least one minor release
  and warns with a `DeprecationWarning` that names its replacement. Where that cannot be done, the
  changelog says so in the release that breaks it.
- `JobStatus` and `ExecutionStatus` may gain members in a minor release, as `held` and `waiting`
  were added; code that handles every status should have a default branch.

## Stores and upgrades

- A release that changes a store's layout upgrades it on the first call. Upgrading to 0.17 itself
  needed every process stopped; every release after it keeps the previous minor release working
  beside it unless its upgrade note says otherwise, so a rolling deploy from one minor to the next
  needs no stop. The upgrade notes are in the changelog, under *Upgrading*. A feature that a
  release adds works once every process has it: a 0.20 worker cannot import a tasks module that
  imports `step`, so deploy tasks with steps once every worker runs 0.21.
- A process of a release that a store no longer allows is refused when it starts: every call
  raises and nothing is written. From 0.18 the error is `tinyjobs.NewerStoreError`, and a command
  prints it and exits with status 2; older releases raise a `RuntimeError`. A process already
  running when the store is upgraded does not notice, which is why an upgrade that drops the
  previous minor asks for every process to be stopped first.
- A rolling deploy covers one minor at a time. An upgrade that skips a minor is not one: stop every
  process of the older release first, and follow the upgrade note of each release it passes.
- Going back works only to a release the store still allows, the previous minor unless the upgrade
  note says otherwise. Going further back means restoring a backup taken before the upgrade.

## Python and dependencies

tinyjobs runs on the Python versions its package metadata lists, 3.12 and newer today. From 0.18,
support for a Python version ends in a minor release, after that version has reached its own end
of life.

## The app

These are the names of a `TinyJobs` app, and the whole of its public surface. A method that
starts with `a` is the `async` twin of the one before it.

| | |
| --- | --- |
| Declaring | `task`, `on_job_start`, `on_job_success`, `on_job_failure`, `codec` |
| Sending | `send`, `asend`, `enqueue_in`, `aenqueue_in` |
| Looking | `get`, `aget`, `jobs`, `ajobs`, `counts`, `acounts`, `stats`, `astats`, `executions`, `aexecutions`, `steps`, `asteps`, `decode`, `check`, `acheck` |
| Acting on a job | `cancel`, `acancel`, `retry`, `aretry`, `purge`, `apurge` |
| Schedules | `schedules`, `aschedules`, `pause_schedule`, `apause_schedule`, `resume_schedule`, `aresume_schedule`, `run_schedule`, `arun_schedule` |
| Running | `worker`, `scheduler`, `drain`, `adrain`, `serve`, `lifespan`, `run_sync` |
| Opening and closing | `start`, `ready`, `close`, `aclose`, and the app as a `with` or `async with` block |
| What it was built with | `url`, `clock`, `eager`, `retention`, `registry`, `metrics`, `backend` |

`backend` is the store behind the app, and what it offers is the provisional protocol above.

Until 0.23 the app also showed 22 names its own worker and integrations used: `attach`,
`detach`, `bind`, `host`, `unhost`, `lane`, `settle`, `send_settled`, `ensure_connected`,
`reopen`, `forget_inherited_connection`, `close_by`, `close_after`, `loop_bound`,
`process_setup`, `serialization`, `dispatch`, `lifecycle`, `execution`, `stepping`,
`scheduling` and `health`. They were never public. In 0.23 reading one on an app still
answers, with a `DeprecationWarning` that names where it went, and in 0.24 they are gone. A
value assigned to an old name, a patch on it or an override in a subclass is not what the
package calls any more.

## The modules

These are the modules to import from, and the names each one exports in its `__all__`. Every
other module of the package is its own business, whatever its name looks like.

| | |
| --- | --- |
| `tinyjobs` | everything in its `__all__`: the app, the task, the models, the exceptions |
| `tinyjobs.testing` | `BackendContract` |
| `tinyjobs.dashboard` | `Dashboard`, `asgi`, `wsgi` |
| `tinyjobs.logs` | `JSONFormatter`, `TextFormatter` |
| `tinyjobs.metrics` | `CONTENT_TYPE` |
| `tinyjobs.backends` | `BaseBackend`, `Backend`, `Capabilities` |
| `tinyjobs.contrib.django` | `TinyJobsBackend`, `Task`, `task` |
| `tinyjobs.contrib.django.exceptions` | `JobCancelled`, `WorkerLost` |

The three in `tinyjobs.backends` are the provisional protocol. A test holds this table and each
module's `__all__` to one another, and checks every import and every `tinyjobs.module.Name`
these pages show against them.

## Before 1.0

1.0 is a promise that the public surface above, and the backend protocol with it, stops changing
in incompatible ways outside a new major version. It will not be made until:

- the backend protocol declares everything the core asks of a store, which it does from 0.24 for
  all but the three names behind `tx=`, and a feature release has gone by without changing it;
- what is public is separated in the code from what is not. On the app it is from 0.23, and
  for the modules from 0.24;
- a release that changes a store's layout has passed the upgrade check every release runs, with
  the previous minor working beside it on SQLite, Postgres and Redis. The check exists from 0.18
  and has not yet met a change of layout.
