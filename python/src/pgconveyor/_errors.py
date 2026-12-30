"""Exceptions raised by the client and exceptions that handlers raise to steer the worker."""


class InvalidJob(ValueError):
    """The job was rejected before it reached the database."""


class MigrationError(RuntimeError):
    """The database does not match the migrations packaged with this version."""


class NoHandler(Exception):
    """The worker that claimed the job has no handler for its kind."""


class Cancel(Exception):
    """Raised by a handler to discard the job without retrying it.

    Use it for failures that no retry can fix, such as invalid input.
    """


class RetryIn(Exception):
    """Raised by a handler to retry the job after ``delay`` seconds instead of the default backoff.

    The job is still discarded once it runs out of attempts.
    """

    def __init__(self, delay: float, message: str = "retry requested by handler") -> None:
        super().__init__(message)
        self.delay = max(delay, 0.0)


class JobInterrupted(Exception):
    """The handler should stop: its result will not be used, or the worker is shutting down."""


class JobLost(JobInterrupted):
    """The worker no longer owns the job.

    Another worker reclaimed it after its lease expired, the job was cancelled, or the lease could
    not be renewed in time.
    """


class WorkerStopped(JobInterrupted):
    """The worker is shutting down and the shutdown timeout has passed.

    The attempt is not recorded as a failure: the job is reclaimed once its lease expires.
    """
