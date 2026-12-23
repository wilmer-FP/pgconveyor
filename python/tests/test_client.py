from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest
import sqlalchemy
from conftest import get_job
from psycopg.conninfo import conninfo_to_dict
from psycopg.rows import dict_row
from sqlalchemy.orm import Session

import pgconveyor

Connection = psycopg.Connection[Any]


@pytest.fixture
def engine(database: str) -> Any:
    engine = sqlalchemy.create_engine("postgresql+psycopg://", connect_args=conninfo_to_dict(database))
    yield engine
    engine.dispose()


def count_jobs(db: Connection) -> int:
    [count] = db.execute("SELECT count(*) FROM conveyor.jobs").fetchone() or [None]
    assert isinstance(count, int)
    return count


def test_enqueue_stores_the_job(db: Connection) -> None:
    job_id = pgconveyor.enqueue(
        db,
        "dermai.analyze_image",
        {"image_id": "abc", "sizes": [1, 2.5, None], "note": "piel ñ"},
        queue="analysis",
        priority=-3,
        run_at=datetime.now(UTC) + timedelta(minutes=10),
        max_attempts=7,
        idempotency_key="analysis-abc",
    )

    job = get_job(db, job_id)
    assert job.args == {"image_id": "abc", "sizes": [1, 2.5, None], "note": "piel ñ"}
    assert (job.state, job.queue, job.priority, job.max_attempts, job.idempotency_key) == (
        *("available", "analysis", -3, 7, "analysis-abc"),
    )
    assert job.due_in == pytest.approx(600, abs=10)


def test_enqueue_uses_the_database_defaults(db: Connection) -> None:
    job = get_job(db, pgconveyor.enqueue(db, "test.echo"))
    assert (job.queue, job.args, job.priority, job.max_attempts, job.idempotency_key) == (
        *("default", {}, 0, 5, None),
    )
    assert job.due_in <= 0


def test_enqueue_follows_the_callers_transaction(database: str, db: Connection) -> None:
    with psycopg.connect(database) as connection:
        pgconveyor.enqueue(connection, "test.echo")
        assert count_jobs(db) == 0
        connection.rollback()
        pgconveyor.enqueue(connection, "test.echo")
        connection.commit()
    assert count_jobs(db) == 1


def test_enqueue_ignores_the_connections_row_factory(database: str) -> None:
    with psycopg.connect(database, row_factory=dict_row) as connection:
        assert pgconveyor.enqueue(connection, "test.echo") > 0


def test_enqueue_follows_the_sqlalchemy_session(engine: sqlalchemy.Engine, db: Connection) -> None:
    with Session(engine) as session:
        session.execute(sqlalchemy.text("CREATE TABLE analyses (id int)"))
        session.commit()

        session.execute(sqlalchemy.text("INSERT INTO analyses VALUES (1)"))
        pgconveyor.enqueue(session, "dermai.analyze_image", {"analysis_id": 1})
        session.rollback()
        assert count_jobs(db) == 0

        session.execute(sqlalchemy.text("INSERT INTO analyses VALUES (2)"))
        job_id = pgconveyor.enqueue(session, "dermai.analyze_image", {"analysis_id": 2})
        assert count_jobs(db) == 0
        session.commit()

    assert get_job(db, job_id).args == {"analysis_id": 2}
    assert db.execute("SELECT id FROM analyses").fetchall() == [(2,)]


def test_enqueue_accepts_a_sqlalchemy_connection(engine: sqlalchemy.Engine, db: Connection) -> None:
    with engine.begin() as connection:
        job_id = pgconveyor.enqueue(connection, "test.echo", {"n": 1})
    assert get_job(db, job_id).args == {"n": 1}


def test_idempotency_key_returns_the_unfinished_job(db: Connection) -> None:
    first = pgconveyor.enqueue(db, "test.echo", {"n": 1}, idempotency_key="k")
    assert pgconveyor.enqueue(db, "test.echo", {"n": 2}, idempotency_key="k") == first
    assert get_job(db, first).args == {"n": 1}

    assert pgconveyor.cancel(db, first)
    assert pgconveyor.enqueue(db, "test.echo", {"n": 3}, idempotency_key="k") != first


def test_cancel_reports_whether_the_job_was_unfinished(db: Connection) -> None:
    job_id = pgconveyor.enqueue(db, "test.echo")
    assert pgconveyor.cancel(db, job_id)
    assert get_job(db, job_id).state == "cancelled"
    assert not pgconveyor.cancel(db, job_id)
    assert not pgconveyor.cancel(db, 999_999)


INVALID_JOBS: list[Any] = [
    pytest.param({"queue": "Analysis"}, id="uppercase queue"),
    pytest.param({"queue": ""}, id="empty queue"),
    pytest.param({"queue": "analysis\n"}, id="queue with a trailing newline"),
    pytest.param({"queue": "q" * 49}, id="long queue"),
    pytest.param({"kind": ""}, id="empty kind"),
    pytest.param({"kind": "k" * 256}, id="long kind"),
    pytest.param({"max_attempts": 0}, id="no attempts"),
    pytest.param({"max_attempts": 2**31}, id="too many attempts"),
    pytest.param({"priority": 2**15}, id="priority over 16 bits"),
    pytest.param({"idempotency_key": ""}, id="empty idempotency key"),
    pytest.param({"idempotency_key": "k" * 256}, id="long idempotency key"),
    pytest.param({"run_at": datetime(2030, 1, 1)}, id="run_at without a time zone"),
    pytest.param({"args": ["not", "an", "object"]}, id="args that are a list"),
    pytest.param({"args": {"when": datetime.now(UTC)}}, id="args that are not JSON"),
    pytest.param({"args": {"score": float("nan")}}, id="args with NaN"),
]


@pytest.mark.parametrize("options", INVALID_JOBS)
def test_enqueue_validates_before_the_database(options: dict[str, Any]) -> None:
    # A closed connection proves that nothing was sent.
    closed = object()
    with pytest.raises(pgconveyor.InvalidJob):
        pgconveyor.enqueue(closed, **{"kind": "test.echo", **options})  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "options",
    [
        {"queue": "q" * 48, "kind": "k" * 255, "idempotency_key": "k" * 255},
        {"queue": "a", "kind": "ñ" * 255, "idempotency_key": "ñ" * 255},
        {"max_attempts": 2**31 - 1, "priority": 2**15 - 1},
        {"max_attempts": 1, "priority": -(2**15)},
    ],
)
def test_the_database_accepts_what_validation_accepts(db: Connection, options: dict[str, Any]) -> None:
    assert pgconveyor.enqueue(db, **{"kind": "test.echo", **options}) > 0
