"""Fixtures for tests that need PostgreSQL.

They run against the server in PGCONVEYOR_TEST_DATABASE_URL, as the Go tests do, and are skipped
without it unless PGCONVEYOR_REQUIRE_DB=1. Each test gets its own database.
"""

import os
import secrets
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from typing import Any

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row

import pgconveyor


@pytest.fixture(scope="session")
def server() -> str:
    url = os.environ.get("PGCONVEYOR_TEST_DATABASE_URL", "")
    if not url:
        message = "PGCONVEYOR_TEST_DATABASE_URL is not set"
        if os.environ.get("PGCONVEYOR_REQUIRE_DB") == "1":
            pytest.fail(message)
        pytest.skip(message)
    return url


@pytest.fixture
def empty_database(server: str) -> Iterator[str]:
    """Connection string of a new database without the conveyor schema."""
    name = f"conveyor_test_{secrets.token_hex(6)}"
    with psycopg.connect(server, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    yield make_conninfo(server, dbname=name)
    with psycopg.connect(server, autocommit=True) as admin:
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


@pytest.fixture
def database(empty_database: str) -> str:
    """Connection string of a new, migrated database."""
    with psycopg.connect(empty_database) as connection:
        pgconveyor.migrate(connection)
    return empty_database


@pytest.fixture
def db(database: str) -> Iterator[psycopg.Connection[Any]]:
    """An autocommit connection to a new, migrated database."""
    with psycopg.connect(database, autocommit=True) as connection:
        yield connection


@dataclass(frozen=True)
class JobRow:
    state: str
    attempt: int
    args: dict[str, Any]
    errors: list[str]
    due_in: float
    queue: str
    priority: int
    max_attempts: int
    idempotency_key: str | None


def get_job(db: psycopg.Connection[Any], job_id: int) -> JobRow:
    with db.cursor(row_factory=dict_row) as cursor:
        row = cursor.execute(
            """SELECT state::text, attempt, args, errors, queue, priority, max_attempts, idempotency_key,
                extract(epoch FROM run_at - now())::float AS due_in
            FROM conveyor.jobs WHERE id = %s""",
            [job_id],
        ).fetchone()
    assert row is not None, f"job {job_id} does not exist"
    row["errors"] = [entry["message"] for entry in row["errors"]]
    return JobRow(**row)


def wait_until(condition: Callable[[], bool], what: str, timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.01)


class RunningWorker:
    """A worker running in a thread of the test."""

    def __init__(self, worker: pgconveyor.Worker) -> None:
        self.worker = worker
        self._thread = threading.Thread(target=worker.run)
        self._thread.start()

    def stop(self) -> None:
        self.worker.stop()

    def join(self, timeout: float = 15) -> None:
        self._thread.join(timeout)
        assert not self._thread.is_alive(), "worker did not stop"

    def is_running(self) -> bool:
        return self._thread.is_alive()


StartWorker = Callable[..., RunningWorker]


@pytest.fixture
def start_worker(database: str) -> Iterator[StartWorker]:
    """Start workers that are stopped when the test ends."""
    started: list[RunningWorker] = []

    def start(handlers: Mapping[str, pgconveyor.Handler], **options: Any) -> RunningWorker:
        running = RunningWorker(pgconveyor.Worker(database, handlers, **options))
        started.append(running)
        return running

    yield start
    for running in started:
        running.stop()
    for running in started:
        running.join()
