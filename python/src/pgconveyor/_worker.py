"""The worker loop: claims jobs, runs their handlers in threads and records the results."""

import inspect
import logging
import os
import random
import re
import secrets
import socket
import threading
import time
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from datetime import timedelta
from queue import Empty, SimpleQueue
from typing import Any, TypeVar

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict

from pgconveyor import _protocol
from pgconveyor._attempt import Attempt, Outcome
from pgconveyor._client import DEFAULT_QUEUE, is_queue_name
from pgconveyor._errors import Cancel, JobLost, NoHandler, RetryIn
from pgconveyor._job import Job

Handler = Callable[[Job], object]
T = TypeVar("T")

logger = logging.getLogger("pgconveyor")

_MIN_LEASE = 0.3
_BACKOFF_BASE = 5.0
_BACKOFF_MAX = 3600.0
_LISTEN_CHECK_INTERVAL = 0.5
_SQLALCHEMY_SCHEME = re.compile(r"^postgresql\+\w+://")


class Worker:
    """Claims and runs the jobs of one queue.

    ``conninfo`` is a libpq connection string or URL; the SQLAlchemy form of the URL,
    ``postgresql+psycopg://``, is accepted too. The worker opens two connections of its own,
    whatever its concurrency: one shared by claims, heartbeats and results, one for LISTEN.
    Handlers open their own. Durations are in seconds.

    ``handlers`` maps each kind to the function that runs it. Returning completes the job; an
    exception retries it with exponential backoff, or as RetryIn and Cancel say. A job whose kind
    has no handler is retried, so that a later deploy can still run it.

    ``on_attempt`` is called after each attempt, once its result has been recorded. Several threads
    call it at once, and a slow call takes up one of the ``concurrency`` slots. pgconveyor.prometheus
    provides one that exports metrics.

    Everything is logged to the logger "pgconveyor". Records about a job have the extra attributes
    queue, worker_id, job_id, kind and attempt.
    """

    def __init__(
        self,
        conninfo: str,
        handlers: Mapping[str, Handler],
        *,
        queue: str = DEFAULT_QUEUE,
        concurrency: int = 10,
        batch_size: int | None = None,
        lease: float = 30.0,
        poll_interval: float = 1.0,
        shutdown_timeout: float = 10.0,
        worker_id: str | None = None,
        on_attempt: Callable[[Attempt], object] | None = None,
    ) -> None:
        if not is_queue_name(queue):
            raise ValueError(f"invalid queue {queue!r}")
        if not handlers:
            raise ValueError("no handlers registered")
        for kind, handler in handlers.items():
            if inspect.iscoroutinefunction(handler):
                raise TypeError(f"handler of {kind!r} is async; wrap it with asyncio.run")
        if concurrency < 1:
            raise ValueError(f"concurrency must be positive, got {concurrency}")
        if batch_size is None:
            batch_size = min(concurrency, 100)
        if not 1 <= batch_size <= 1000:
            raise ValueError(f"batch_size must be between 1 and 1000, got {batch_size}")
        if lease < _MIN_LEASE:
            raise ValueError(f"lease must be at least {_MIN_LEASE} seconds, got {lease}")
        if poll_interval <= 0:
            raise ValueError(f"poll_interval must be positive, got {poll_interval}")
        if shutdown_timeout < 0:
            raise ValueError(f"shutdown_timeout must not be negative, got {shutdown_timeout}")

        self.queue = queue
        self.worker_id = worker_id or _default_worker_id()
        self._handlers = dict(handlers)
        self._on_attempt = on_attempt
        self._concurrency = concurrency
        self._batch_size = batch_size
        self._lease = lease
        self._poll_interval = poll_interval
        self._shutdown_timeout = shutdown_timeout

        self._conninfo = _with_defaults(conninfo, lease)
        self._control = _ControlConnection(self._connect)
        self._running: set[Job] = set()
        self._running_lock = threading.Lock()
        self._stopping = False
        self._drained = threading.Event()
        # Wakes the main loop. SimpleQueue.put is reentrant, unlike Event.set, so stop can be
        # called from a signal handler.
        self._wake: SimpleQueue[None] = SimpleQueue()

    def stop(self) -> None:
        """Ask run to shut down. Safe to call from a signal handler or from another thread."""
        self._stopping = True
        self._wake_up()

    def run(self) -> None:
        """Claim and run jobs until stop is called, then shut down. A worker runs only once.

        Shutting down stops claiming and lets running jobs finish, still renewing their leases, for
        up to ``shutdown_timeout``. After that ``job.interrupted`` becomes true. run returns once
        every handler has returned, so one that never checks delays it.
        """
        listener = threading.Thread(target=self._listen, name="pgconveyor-listen")
        heartbeats = threading.Thread(target=self._renew_leases, name="pgconveyor-heartbeat")
        executor = ThreadPoolExecutor(self._concurrency, thread_name_prefix="pgconveyor-job")
        logger.info("worker %s started on queue %s", self.worker_id, self.queue)
        listener.start()
        heartbeats.start()
        try:
            self._claim_until_stopped(executor)
        finally:
            self._stopping = True
            try:
                self._wait_for_jobs()
            finally:
                self._interrupt_jobs()
                executor.shutdown(wait=True)
                self._drained.set()
                heartbeats.join()
                listener.join()
                self._control.close()
        logger.info("worker %s stopped", self.worker_id)

    def _claim_until_stopped(self, executor: ThreadPoolExecutor) -> None:
        while not self._stopping:
            free = self._concurrency - self._running_count()
            jobs = self._claim(min(free, self._batch_size)) if free else []
            for job in jobs:
                with self._running_lock:
                    self._running.add(job)
                executor.submit(self._run_job, job)
            if not jobs:
                self._sleep(self._poll_interval)

    def _claim(self, count: int) -> list[Job]:
        lease_ends = time.monotonic() + self._lease
        try:
            claimed = self._control.call(
                lambda db: _protocol.claim(
                    db,
                    queue=self.queue,
                    worker_id=self.worker_id,
                    batch_size=count,
                    lease=timedelta(seconds=self._lease),
                )
            )
        except psycopg.Error as error:
            logger.error("claim failed: %s", error)
            return []
        jobs = []
        for row in claimed:
            job = Job(row.id, row.kind, row.args, row.priority, row.attempt, row.max_attempts)
            job._lease_ends = lease_ends
            jobs.append(job)
        return jobs

    def _wait_for_jobs(self) -> None:
        deadline = time.monotonic() + self._shutdown_timeout
        if count := self._running_count():
            logger.info("shutting down; waiting up to %gs for %d jobs", self._shutdown_timeout, count)
        while self._running_count() and (remaining := deadline - time.monotonic()) > 0:
            self._sleep(remaining)

    def _interrupt_jobs(self) -> None:
        with self._running_lock:
            for job in self._running:
                self._log(job).warning("shutdown timeout reached; interrupting job %d (%s)", job.id, job.kind)
                job._stopped = True

    def _sleep(self, timeout: float) -> None:
        with suppress(Empty):
            self._wake.get(timeout=timeout)

    def _wake_up(self) -> None:
        # One pending wake-up is enough, and more would pile up while the worker is busy.
        if self._wake.empty():
            self._wake.put(None)

    def _running_count(self) -> int:
        with self._running_lock:
            return len(self._running)

    # Listening. Polling covers the time this connection is down.

    def _listen(self) -> None:
        listen = sql.SQL("LISTEN {}").format(sql.Identifier(f"conveyor_{self.queue}"))
        while not self._stopping:
            try:
                with self._connect() as connection:
                    connection.execute(listen)
                    self._wake_up()  # jobs may have arrived while nobody was listening
                    while not self._stopping:
                        for _ in connection.notifies(timeout=_LISTEN_CHECK_INTERVAL):
                            self._wake_up()
            except psycopg.Error as error:
                logger.warning("listener disconnected; polling until it reconnects: %s", error)
                time.sleep(min(self._poll_interval, _LISTEN_CHECK_INTERVAL))

    # Heartbeats.

    def _renew_leases(self) -> None:
        while not self._drained.wait(self._lease / 3):
            with self._running_lock:
                jobs = list(self._running)
            for job in jobs:
                try:
                    self._renew_lease(job)
                except psycopg.errors.LockNotAvailable:
                    self._log(job).warning("heartbeat of job %d skipped: its row is locked", job.id)
                except psycopg.Error as error:
                    logger.warning("heartbeats failed: %s", error)
                    break

    def _renew_lease(self, job: Job) -> None:
        with job._lock:
            if job._completed or job._returned or job._lost:
                return
            lease_ends = time.monotonic() + self._lease
            if self._control.call(
                lambda db: _protocol.heartbeat(db, job.id, job.attempt, timedelta(seconds=self._lease))
            ):
                job._lease_ends = lease_ends
            else:
                job._lost = True
                self._log(job).warning(
                    "job %d (%s) was lost during attempt %d", job.id, job.kind, job.attempt
                )

    # Running jobs. These methods run in the executor's threads.

    def _run_job(self, job: Job) -> None:
        try:
            started = time.monotonic()
            error = self._handle(job)
            duration = time.monotonic() - started
            with job._lock:
                job._returned = True
            try:
                outcome = self._record(job, error)
            except Exception:
                self._log(job).exception("result of job %d (%s) was not recorded", job.id, job.kind)
                outcome = Outcome.LOST
            self._report(job, outcome, duration, error)
        finally:
            with self._running_lock:
                self._running.discard(job)
            self._wake_up()

    def _report(self, job: Job, outcome: Outcome, duration: float, error: BaseException | None) -> None:
        if self._on_attempt is None:
            return
        try:
            self._on_attempt(Attempt(job.id, self.queue, job.kind, job.attempt, outcome, duration, error))
        except Exception:
            self._log(job).exception("on_attempt failed for job %d (%s)", job.id, job.kind)

    def _log(self, job: Job) -> "logging.LoggerAdapter[logging.Logger]":
        return logging.LoggerAdapter(
            logger,
            {
                "queue": self.queue,
                "worker_id": self.worker_id,
                "job_id": job.id,
                "kind": job.kind,
                "attempt": job.attempt,
            },
        )

    def _handle(self, job: Job) -> BaseException | None:
        handler = self._handlers.get(job.kind)
        if handler is None:
            return NoHandler(f'no handler registered for kind "{job.kind}"')
        try:
            handler(job)
        except BaseException as error:  # SystemExit must not end the thread silently either
            return error
        return None

    def _record(self, job: Job, error: BaseException | None) -> Outcome:
        log = self._log(job)
        if error is None:
            # A success is always recorded: fencing rejects it if the job was lost.
            if not job._completed and not self._until_connected(
                lambda db: _protocol.complete(db, job.id, job.attempt)
            ):
                log.warning("job %d (%s) was lost before it could be completed", job.id, job.kind)
                return Outcome.LOST
            log.debug("job %d (%s) succeeded", job.id, job.kind)
            return Outcome.SUCCEEDED

        # A failure after an interruption is usually the interruption itself. Recording it would
        # spend a retry, or discard a job on its last attempt; fencing or lease expiry handle it.
        if cause := job._interruption():
            log.info("job %d (%s) interrupted: %s", job.id, job.kind, cause)
            return Outcome.LOST if isinstance(cause, JobLost) else Outcome.INTERRUPTED

        message, retry_in, discard = _failure(error, job.attempt)
        state = self._until_connected(
            lambda db: _protocol.fail(
                db, job.id, job.attempt, message, timedelta(seconds=retry_in), discard=discard
            )
        )
        if state is None:
            log.warning("job %d (%s) failed but was no longer running", job.id, job.kind, exc_info=error)
            return Outcome.LOST
        log.warning(
            "job %d (%s) failed on attempt %d of %d and is now %s",
            *(job.id, job.kind, job.attempt, job.max_attempts, state),
            exc_info=error,
        )
        return Outcome.DISCARDED if state == "discarded" else Outcome.RETRIED

    def _until_connected(self, call: Callable[[psycopg.Connection[Any]], T]) -> T:
        """Run call, retrying for up to a lease while the database is unreachable."""
        deadline = time.monotonic() + self._lease
        while True:
            try:
                return self._control.call(call)
            except psycopg.OperationalError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(min(self._poll_interval, self._lease / 10))

    def _connect(self) -> psycopg.Connection[Any]:
        connection = psycopg.connect(**self._conninfo, autocommit=True)
        # No call may wait long for a row, or it would hold back the heartbeats of other jobs.
        connection.execute(
            "SELECT set_config('lock_timeout', %s, false)", [f"{int(self._lease * 1000 / 3)}ms"]
        )
        return connection


class _ControlConnection:
    """A connection shared by the worker's threads and replaced after it breaks.

    Repeating a call whose reply was lost is safe: heartbeat is idempotent, complete and fail are
    fenced, and the jobs of a lost claim are reclaimed when their leases expire.
    """

    def __init__(self, connect: Callable[[], psycopg.Connection[Any]]) -> None:
        self._connect = connect
        self._connection: psycopg.Connection[Any] | None = None
        self._lock = threading.Lock()

    def call(self, call: Callable[[psycopg.Connection[Any]], T]) -> T:
        with self._lock:
            if self._connection is None or self._connection.closed:
                self._connection = self._connect()
            return call(self._connection)

    def close(self) -> None:
        with self._lock:
            if self._connection is not None:
                self._connection.close()


def _failure(error: BaseException, attempt: int) -> tuple[str, float, bool]:
    """The message to record, the delay before the next attempt and whether to give up."""
    if isinstance(error, Cancel):
        return _storable(str(error) or "cancelled by handler"), 0.0, True
    if isinstance(error, RetryIn):
        return _storable(str(error)), error.delay, False
    if isinstance(error, NoHandler):
        return _storable(str(error)), backoff(attempt), False
    text = str(error)
    name = type(error).__name__
    return _storable(f"{name}: {text}" if text else name), backoff(attempt), False


def _storable(text: str) -> str:
    """Replace what a PostgreSQL text value cannot hold: NUL characters and lone surrogates."""
    return text.replace("\x00", "\ufffd").encode("utf-8", "replace").decode("utf-8")


def backoff(attempt: int, uniform: Callable[[], float] = random.random) -> float:
    """Seconds before retrying after ``attempt`` failed, the same policy as the Go worker.

    min(1h, 5s * 2^(attempt-1)) scaled by a factor in [0.5, 1), so that jobs failing together do
    not retry together.
    """
    delay = min(_BACKOFF_MAX, _BACKOFF_BASE * 2.0 ** min(attempt - 1, 10))
    return delay * (0.5 + 0.5 * uniform())


def _with_defaults(conninfo: str, lease: float) -> dict[str, Any]:
    """Connection parameters that notice a dead network within about one lease."""
    return {
        "fallback_application_name": "pgconveyor",
        "connect_timeout": 10,
        "keepalives_idle": 30,
        "keepalives_interval": 10,
        "keepalives_count": 3,
        "tcp_user_timeout": int(lease * 1000),
        **conninfo_to_dict(_SQLALCHEMY_SCHEME.sub("postgresql://", conninfo)),
    }


def _default_worker_id() -> str:
    return f"{socket.gethostname()}-{os.getpid()}-{secrets.token_hex(3)}"
