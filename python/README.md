# pgconveyor for Python

Client for [pgconveyor](https://github.com/wilmer-FP/pgconveyor), a job queue that lives in PostgreSQL. A job can be enqueued in the same transaction as the data it refers to. Go and Python services share the queue: both clients call the same SQL functions and pass the same contract tests.

Requires Python 3.11 or later, PostgreSQL 16 or 17 and [psycopg 3](https://www.psycopg.org/). SQLAlchemy is optional.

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
