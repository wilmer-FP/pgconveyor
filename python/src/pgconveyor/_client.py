"""Enqueuing and cancelling jobs."""

import json
import re
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from pgconveyor import _protocol
from pgconveyor._errors import InvalidJob
from pgconveyor._protocol import Database

DEFAULT_QUEUE = "default"

_QUEUE_NAME = re.compile(r"[a-z][a-z0-9_]{0,47}")
_MAX_INT16 = 2**15 - 1
_MAX_INT32 = 2**31 - 1


def enqueue(
    db: Database,
    kind: str,
    args: Mapping[str, Any] | None = None,
    *,
    queue: str = DEFAULT_QUEUE,
    priority: int = 0,
    run_at: datetime | None = None,
    max_attempts: int | None = None,
    idempotency_key: str | None = None,
) -> int:
    """Insert a job and return its id.

    The job belongs to the caller's transaction: it exists, and workers are notified, only if that
    transaction commits.

    ``kind`` names the handler that runs the job and ``args`` is stored as a JSON object. A higher
    ``priority`` runs first. ``run_at``, which must have a time zone, delays the job.
    ``max_attempts`` defaults to 5. While an unfinished job in the same queue holds
    ``idempotency_key``, that job's id is returned and nothing is inserted.

    Raises InvalidJob if the job is not valid.
    """
    if not is_queue_name(queue):
        raise InvalidJob(
            f"queue {queue!r} must be 1 to 48 lowercase letters, digits or underscores, "
            "starting with a letter"
        )
    if not 1 <= len(kind) <= 255:
        raise InvalidJob(f"kind must be 1 to 255 characters, got {len(kind)}")
    if not -_MAX_INT16 - 1 <= priority <= _MAX_INT16:
        raise InvalidJob(f"priority must fit in 16 bits, got {priority}")
    if run_at is not None and run_at.utcoffset() is None:
        raise InvalidJob("run_at must have a time zone")
    if max_attempts is not None and not 1 <= max_attempts <= _MAX_INT32:
        raise InvalidJob(f"max_attempts must be positive and fit in 32 bits, got {max_attempts}")
    if idempotency_key is not None and not 1 <= len(idempotency_key) <= 255:
        raise InvalidJob(f"idempotency_key must be 1 to 255 characters, got {len(idempotency_key)}")

    return _protocol.enqueue(
        db,
        queue=queue,
        kind=kind,
        args=_encode_args(kind, args),
        run_at=run_at,
        priority=priority,
        max_attempts=max_attempts,
        idempotency_key=idempotency_key,
    )


def cancel(db: Database, job_id: int) -> bool:
    """Cancel a job that has not finished, in the caller's transaction.

    Returns False if the job does not exist or has already finished. A handler that is running the
    job sees it as interrupted at its next heartbeat.
    """
    return _protocol.cancel(db, job_id)


def is_queue_name(name: str) -> bool:
    return _QUEUE_NAME.fullmatch(name) is not None


def _encode_args(kind: str, args: Mapping[str, Any] | None) -> str:
    if args is None:
        return "{}"
    if not isinstance(args, Mapping):
        raise InvalidJob(f"args of {kind} must be a mapping, got {type(args).__name__}")
    try:
        return json.dumps(dict(args), allow_nan=False, separators=(",", ":"))
    except (TypeError, ValueError, RecursionError) as error:
        raise InvalidJob(f"encode args of {kind}: {error}") from error
