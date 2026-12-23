"""The job a handler receives."""

import threading
import time
from dataclasses import dataclass, field
from typing import Any

from pgconveyor import _protocol
from pgconveyor._errors import JobInterrupted, JobLost, WorkerStopped
from pgconveyor._protocol import Database


@dataclass(eq=False)
class Job:
    """A claimed job.

    ``attempt`` starts at 1. Python threads cannot be interrupted from outside, so a long handler
    should call ``raise_if_interrupted`` between steps.
    """

    id: int
    kind: str
    args: dict[str, Any]
    priority: int = 0
    attempt: int = 1
    max_attempts: int = 5

    # Shared with the worker. The lock is held during a heartbeat, so that none is in flight once
    # complete or the worker has decided to stop renewing the lease.
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    _lease_ends: float = field(default=float("inf"), init=False, repr=False)
    _lost: bool = field(default=False, init=False, repr=False)
    _stopped: bool = field(default=False, init=False, repr=False)
    _completed: bool = field(default=False, init=False, repr=False)
    _returned: bool = field(default=False, init=False, repr=False)

    @property
    def is_last_attempt(self) -> bool:
        """Whether a failure of this attempt discards the job."""
        return self.attempt >= self.max_attempts

    @property
    def interrupted(self) -> bool:
        """Whether the handler should stop: the job was lost or the worker is shutting down."""
        return self._interruption() is not None

    def raise_if_interrupted(self) -> None:
        """Raise JobLost or WorkerStopped if the handler should stop."""
        if cause := self._interruption():
            raise cause

    def complete(self, db: Database) -> None:
        """Mark the job succeeded in the caller's transaction, which the caller then commits.

        Results written to the same database and the completion commit together, or neither does.
        Raises JobLost if this attempt no longer owns the job; let it propagate so that the
        transaction is rolled back. Call it last: the lease is not renewed afterwards.
        """
        with self._lock:
            # A heartbeat would wait for the row lock this transaction is about to take.
            self._completed = True
        owned = False
        try:
            owned = _protocol.complete(db, self.id, self.attempt)
        finally:
            self._completed = owned
        if not owned:
            self._lost = True
            raise JobLost(f"job {self.id} is no longer owned by attempt {self.attempt}")

    def _interruption(self) -> JobInterrupted | None:
        if self._completed:
            return None
        if self._lost or time.monotonic() >= self._lease_ends:
            self._lost = True
            return JobLost(f"job {self.id} is no longer owned by attempt {self.attempt}")
        if self._stopped:
            return WorkerStopped("the worker is shutting down")
        return None
