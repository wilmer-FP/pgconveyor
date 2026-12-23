"""One function per SQL function of the ``conveyor`` schema, without validation or policy.

The contract tests run the shared vectors through this module, so it is held to the same behavior
as every other client.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, LiteralString, Protocol

import psycopg
from psycopg.rows import tuple_row


class SQLAlchemyConnection(Protocol):
    """The part of ``sqlalchemy.Connection`` this package uses."""

    def exec_driver_sql(self, statement: str, parameters: Any = ..., /) -> Any: ...


class SQLAlchemySession(Protocol):
    """The part of ``sqlalchemy.orm.Session`` this package uses."""

    def connection(self) -> SQLAlchemyConnection: ...


Database = psycopg.Connection[Any] | SQLAlchemyConnection | SQLAlchemySession
"""A psycopg connection, or a SQLAlchemy connection or session that uses the psycopg driver."""


@dataclass(frozen=True, slots=True)
class ClaimedJob:
    id: int
    kind: str
    args: dict[str, Any]
    priority: int
    attempt: int
    max_attempts: int


def enqueue(
    db: Database,
    *,
    queue: str | None,
    kind: str | None,
    args: str | None = None,
    run_at: datetime | None = None,
    priority: int | None = None,
    max_attempts: int | None = None,
    idempotency_key: str | None = None,
) -> int:
    """Insert a job and return its id. ``args`` is JSON text; None means the default."""
    job_id: int = _scalar(
        db,
        """SELECT conveyor.enqueue(
            queue => %(queue)s, kind => %(kind)s, args => %(args)s::jsonb, run_at => %(run_at)s,
            priority => %(priority)s::smallint, max_attempts => %(max_attempts)s::integer,
            idempotency_key => %(idempotency_key)s)""",
        {
            "queue": queue,
            "kind": kind,
            "args": args,
            "run_at": run_at,
            "priority": priority,
            "max_attempts": max_attempts,
            "idempotency_key": idempotency_key,
        },
    )
    return job_id


def claim(
    db: Database, *, queue: str | None, worker_id: str | None, batch_size: int | None, lease: timedelta | None
) -> list[ClaimedJob]:
    rows = _rows(
        db,
        """SELECT id, kind, args, priority, attempt, max_attempts FROM conveyor.claim(
            queue => %(queue)s, worker_id => %(worker_id)s,
            batch_size => %(batch_size)s::integer, lease => %(lease)s::interval)""",
        {"queue": queue, "worker_id": worker_id, "batch_size": batch_size, "lease": lease},
    )
    return [ClaimedJob(*row) for row in rows]


def heartbeat(db: Database, job_id: int, attempt: int, lease: timedelta | None) -> bool:
    return bool(
        _scalar(
            db,
            "SELECT conveyor.heartbeat(%(job_id)s::bigint, %(attempt)s::integer, %(lease)s::interval)",
            {"job_id": job_id, "attempt": attempt, "lease": lease},
        )
    )


def complete(db: Database, job_id: int, attempt: int) -> bool:
    return bool(
        _scalar(
            db,
            "SELECT conveyor.complete(%(job_id)s::bigint, %(attempt)s::integer)",
            {"job_id": job_id, "attempt": attempt},
        )
    )


def fail(
    db: Database,
    job_id: int,
    attempt: int,
    message: str | None,
    retry_in: timedelta | None = None,
    discard: bool | None = None,
) -> str | None:
    """Record a failure and return the job's new state, or None if this attempt no longer runs."""
    state: str | None = _scalar(
        db,
        """SELECT conveyor.fail(%(job_id)s::bigint, %(attempt)s::integer, %(message)s::text,
            %(retry_in)s::interval, %(discard)s::boolean)::text""",
        {"job_id": job_id, "attempt": attempt, "message": message, "retry_in": retry_in, "discard": discard},
    )
    return state


def cancel(db: Database, job_id: int) -> bool:
    return bool(_scalar(db, "SELECT conveyor.cancel(%(job_id)s::bigint)", {"job_id": job_id}))


def _scalar(db: Database, query: LiteralString, params: Mapping[str, Any]) -> Any:
    [[value]] = _rows(db, query, params)
    return value


def _rows(db: Database, query: LiteralString, params: Mapping[str, Any]) -> list[tuple[Any, ...]]:
    if isinstance(db, psycopg.Connection):
        with db.cursor(row_factory=tuple_row) as cursor:
            return cursor.execute(query, params).fetchall()
    connection = db if hasattr(db, "exec_driver_sql") else db.connection()
    return [tuple(row) for row in connection.exec_driver_sql(query, params)]
