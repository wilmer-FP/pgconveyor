"""What a worker reports about each attempt at a job."""

from dataclasses import dataclass
from enum import StrEnum


class Outcome(StrEnum):
    """How an attempt at a job ended."""

    SUCCEEDED = "succeeded"
    """The job is done."""
    RETRIED = "retried"
    """The attempt failed and the job will run again."""
    DISCARDED = "discarded"
    """The attempt failed and was the last one."""
    LOST = "lost"
    """The result was not recorded: the job was cancelled, another worker took it after its lease
    expired, or the database could not be reached."""
    INTERRUPTED = "interrupted"
    """The worker stopped before the handler finished. The job runs again after its lease expires."""


@dataclass(frozen=True, slots=True)
class Attempt:
    """An attempt that has ended.

    ``number`` is 1 for the first attempt at the job. ``duration`` is the time spent in the handler,
    in seconds. ``error`` is what the handler raised, or NoHandler if there was none for ``kind``.
    """

    job_id: int
    queue: str
    kind: str
    number: int
    outcome: Outcome
    duration: float
    error: BaseException | None
