# pgconveyor for Python

Client and worker for [pgconveyor](https://github.com/wilmer-FP/pgconveyor), a job queue that lives in PostgreSQL. A job can be enqueued in the same transaction as the data it refers to, and completed in the same transaction as its result. Go and Python services share the queue: both clients call the same SQL functions and pass the same contract tests.

Requires Python 3.11 or later, PostgreSQL 16 or 17 and [psycopg 3](https://www.psycopg.org/). SQLAlchemy is optional.

```sh
pip install https://github.com/wilmer-FP/pgconveyor/releases/download/v0.2.0/pgconveyor-0.2.0-py3-none-any.whl
```

## Install the schema

Run once per deploy. It is safe to run from several processes at once, and it does nothing if the schema is current.

```python
import psycopg
import pgconveyor

with psycopg.connect(DATABASE_URL) as connection:
    pgconveyor.migrate(connection)
```

The role that enqueues or runs jobs needs only `GRANT conveyor_worker TO your_role`.

## Enqueue

`enqueue` takes a psycopg connection, or a SQLAlchemy session or connection that uses the `postgresql+psycopg` driver. It never commits: the job exists only if your transaction commits.

```python
with Session(engine) as session:
    analysis = Analysis(image_id=image_id, status="pending")
    session.add(analysis)
    session.flush()  # assigns analysis.id
    pgconveyor.enqueue(
        session,
        "dermai.analyze_image",
        {"analysis_id": str(analysis.id)},
        queue="analysis",
        idempotency_key=f"analysis-{analysis.id}",
    )
    session.commit()
```

Other options are `priority`, `run_at` (with a time zone) and `max_attempts` (5 by default). An invalid job raises `InvalidJob` before it reaches the database. `pgconveyor.cancel(session, job_id)` cancels a job that has not finished.

## Run a worker

```python
import signal


def analyze_image(job: pgconveyor.Job) -> None:
    result = run_pipeline(job.args["analysis_id"])
    job.raise_if_interrupted()
    with Session(engine) as session:
        save(session, result)
        job.complete(session)  # commits together with the result
        session.commit()


worker = pgconveyor.Worker(
    DATABASE_URL,
    {"dermai.analyze_image": analyze_image},
    queue="analysis",
    concurrency=2,
)
signal.signal(signal.SIGTERM, lambda *_: worker.stop())
signal.signal(signal.SIGINT, lambda *_: worker.stop())
worker.run()  # until stopped and drained
```

Handlers run in threads. What a handler does decides what happens to its job:

| Handler | Job |
|---|---|
| returns | succeeded |
| calls `job.complete(db)` and commits | succeeded, atomically with whatever else was written in `db` |
| raises an exception | retried after `min(1h, 5s·2^(attempt−1))` scaled by a random factor in [0.5, 1); discarded after the last attempt |
| raises `RetryIn(seconds, message)` | retried after that delay |
| raises `Cancel(message)` | discarded without retrying |

`job.is_last_attempt` tells a handler whether a failure now is final.

Delivery is **at least once**. A worker that dies is noticed when its lease expires (30 seconds by default) and the job runs again, so a handler must either be idempotent or finish with `job.complete` in the transaction that stores its result.

## Metrics and logs

```sh
pip install 'pgconveyor[prometheus] @ https://github.com/wilmer-FP/pgconveyor/releases/download/v0.2.0/pgconveyor-0.2.0-py3-none-any.whl'
```

```python
import prometheus_client
import pgconveyor.prometheus

worker = pgconveyor.Worker(DATABASE_URL, handlers, on_attempt=pgconveyor.prometheus.observer())
prometheus_client.start_http_server(9000)
```

It exports `conveyor_job_attempts_total`, by queue, kind and outcome, and the histogram `conveyor_job_duration_seconds`, with the same names as the Go worker ([what they mean](https://github.com/wilmer-FP/pgconveyor/blob/main/docs/design.md#12-observability)). For another system, pass your own `on_attempt`: it receives an `Attempt` after each one.

The worker logs to the logger `pgconveyor`. Records about a job carry `queue`, `worker_id`, `job_id`, `kind` and `attempt` as extra fields, for formatters that write them, such as JSON ones.

## Limits of threads

- A thread cannot be stopped from outside. When a job is lost, or the worker is stopped and `shutdown_timeout` passes, `job.interrupted` becomes true; a handler that never checks it runs to its end, and `run` waits for it. The leases of such handlers are still renewed, so nobody else starts the same job meanwhile.
- Heartbeats run in a thread of the same process. A C extension that holds the GIL for longer than the lease stops them, and the job may run twice. Raise `lease` for such work.
- Pure Python handlers share one CPU core. For CPU-bound work start several worker processes.
- There is no asyncio API. From an `AsyncSession`, use `await session.run_sync(lambda s: pgconveyor.enqueue(s, ...))` with the psycopg driver.

## Development

```sh
pip install -e . --group dev   # pip 25.1 or later, in a virtual environment
ruff check . && ruff format --check . && mypy
export PGCONVEYOR_TEST_DATABASE_URL='postgresql://postgres:postgres@localhost:5432/postgres'
export PGCONVEYOR_REQUIRE_DB=1   # fail instead of skipping without a database
pytest
```

`src/pgconveyor/_schema` is a copy of the repository's [`schema/`](../schema) directory, so that the package can install it. A test fails if they differ; copy the files again after adding a migration.

## License

[MIT](LICENSE)
