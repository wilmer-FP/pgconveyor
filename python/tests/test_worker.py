import logging
import os
import signal
import subprocess
import sys
import threading
import time
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import psycopg
import pytest
from conftest import StartWorker, get_job, wait_until

import pgconveyor
from pgconveyor._worker import backoff

Connection = psycopg.Connection[Any]


def state_is(db: Connection, job_id: int, state: str) -> bool:
    return get_job(db, job_id).state == state


def test_every_job_runs_once(db: Connection, start_worker: StartWorker) -> None:
    runs: Counter[int] = Counter()
    lock = threading.Lock()

    def count(job: pgconveyor.Job) -> None:
        with lock:
            runs[job.args["n"]] += 1

    ids = [pgconveyor.enqueue(db, "test.count", {"n": n}) for n in range(200)]
    for _ in range(2):
        start_worker({"test.count": count}, concurrency=4)

    wait_until(lambda: all(state_is(db, job_id, "succeeded") for job_id in ids[-5:]), "the last jobs")
    wait_until(lambda: len(runs) == 200, "all jobs")
    assert set(runs.values()) == {1}


def test_the_handler_receives_the_job(db: Connection, start_worker: StartWorker) -> None:
    received: list[pgconveyor.Job] = []
    job_id = pgconveyor.enqueue(db, "test.echo", {"n": 7}, priority=3, max_attempts=1)
    start_worker({"test.echo": received.append})
    wait_until(lambda: state_is(db, job_id, "succeeded"), "the job")

    [job] = received
    assert (job.id, job.kind, job.args, job.priority, job.attempt, job.max_attempts) == (
        *(job_id, "test.echo", {"n": 7}, 3, 1, 1),
    )
    assert job.is_last_attempt
    assert not job.interrupted


def test_concurrency_is_a_limit(db: Connection, start_worker: StartWorker) -> None:
    running = 0
    peak = 0
    lock = threading.Lock()

    def track(_: pgconveyor.Job) -> None:
        nonlocal running, peak
        with lock:
            running += 1
            peak = max(peak, running)
        time.sleep(0.05)
        with lock:
            running -= 1

    ids = [pgconveyor.enqueue(db, "test.track") for _ in range(12)]
    start_worker({"test.track": track}, concurrency=3)
    wait_until(lambda: all(state_is(db, job_id, "succeeded") for job_id in ids), "all jobs")
    assert peak == 3


def test_a_busy_worker_leaves_jobs_for_others(db: Connection, start_worker: StartWorker) -> None:
    release = threading.Event()
    ids = [pgconveyor.enqueue(db, "test.wait") for _ in range(2)]
    start_worker({"test.wait": lambda _: release.wait(10)}, concurrency=1, poll_interval=0.05)
    wait_until(lambda: state_is(db, ids[0], "running"), "the first job")
    time.sleep(0.3)
    assert state_is(db, ids[1], "available")
    release.set()
    wait_until(lambda: state_is(db, ids[1], "succeeded"), "the second job")


def test_a_notification_wakes_the_worker(db: Connection, start_worker: StartWorker) -> None:
    start_worker({"test.echo": lambda _: None}, poll_interval=60)
    wait_until(lambda: is_listening(db), "the listener")
    time.sleep(0.2)
    job_id = pgconveyor.enqueue(db, "test.echo")
    wait_until(lambda: state_is(db, job_id, "succeeded"), "the job", timeout=5)


def is_listening(db: Connection) -> bool:
    query = "SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND query LIKE 'LISTEN%'"
    return db.execute(query).fetchone() is not None


def test_scheduled_jobs_are_found_by_polling(db: Connection, start_worker: StartWorker) -> None:
    start_worker({"test.echo": lambda _: None}, poll_interval=0.05)
    [run_at] = db.execute("SELECT now() + interval '300 milliseconds'").fetchone() or [None]
    job_id = pgconveyor.enqueue(db, "test.echo", run_at=run_at)
    wait_until(lambda: state_is(db, job_id, "succeeded"), "the scheduled job", timeout=5)


def test_a_failure_is_retried_with_backoff(db: Connection, start_worker: StartWorker) -> None:
    def explode(_: pgconveyor.Job) -> None:
        raise ConnectionError("upstream unavailable")

    job_id = pgconveyor.enqueue(db, "test.explode")
    start_worker({"test.explode": explode})
    wait_until(lambda: bool(get_job(db, job_id).errors), "the failure")

    job = get_job(db, job_id)
    assert (job.state, job.attempt) == ("available", 1)
    assert job.errors == ["ConnectionError: upstream unavailable"]
    assert 1.5 < job.due_in <= 5  # the first step of the backoff is in [2.5s, 5s)


def test_the_last_failure_discards_the_job(db: Connection, start_worker: StartWorker) -> None:
    job_id = pgconveyor.enqueue(db, "test.exit", max_attempts=1)
    start_worker({"test.exit": lambda _: sys.exit(3)})  # SystemExit is a failure like any other
    wait_until(lambda: state_is(db, job_id, "discarded"), "the job")
    assert get_job(db, job_id).errors == ["SystemExit: 3"]


def test_retry_in_sets_the_delay(db: Connection, start_worker: StartWorker) -> None:
    def fail_once(job: pgconveyor.Job) -> None:
        if job.attempt == 1:
            raise pgconveyor.RetryIn(0.05, "try again soon")

    job_id = pgconveyor.enqueue(db, "test.flaky")
    start_worker({"test.flaky": fail_once}, poll_interval=0.05)
    wait_until(lambda: state_is(db, job_id, "succeeded"), "the retry", timeout=5)

    job = get_job(db, job_id)
    assert (job.attempt, job.errors) == (2, ["try again soon"])


def test_cancel_discards_without_retrying(db: Connection, start_worker: StartWorker) -> None:
    def reject(_: pgconveyor.Job) -> None:
        raise pgconveyor.Cancel("the image is not a photo")

    job_id = pgconveyor.enqueue(db, "test.reject")
    start_worker({"test.reject": reject})
    wait_until(lambda: state_is(db, job_id, "discarded"), "the job")

    job = get_job(db, job_id)
    assert (job.attempt, job.errors) == (1, ["the image is not a photo"])


def test_errors_postgresql_cannot_store_are_recorded(db: Connection, start_worker: StartWorker) -> None:
    def reject(_: pgconveyor.Job) -> None:
        raise pgconveyor.Cancel("bad header \x00\udcff in image")

    job_id = pgconveyor.enqueue(db, "test.reject")
    start_worker({"test.reject": reject})
    wait_until(lambda: state_is(db, job_id, "discarded"), "the job")
    assert get_job(db, job_id).errors == ["bad header \ufffd? in image"]


def test_a_job_without_a_handler_is_retried(db: Connection, start_worker: StartWorker) -> None:
    job_id = pgconveyor.enqueue(db, "test.unknown")
    start_worker({"test.echo": lambda _: None})
    wait_until(lambda: bool(get_job(db, job_id).errors), "the failure")

    job = get_job(db, job_id)
    assert (job.state, job.errors) == ("available", ['no handler registered for kind "test.unknown"'])


def test_heartbeats_keep_a_long_job(db: Connection, start_worker: StartWorker) -> None:
    runs: list[int] = []

    def outlast_the_lease(job: pgconveyor.Job) -> None:
        runs.append(job.attempt)
        time.sleep(1.5)
        job.raise_if_interrupted()

    job_id = pgconveyor.enqueue(db, "test.long")
    for _ in range(2):
        start_worker({"test.long": outlast_the_lease}, lease=0.6, poll_interval=0.05)
    wait_until(lambda: state_is(db, job_id, "succeeded"), "the long job")
    assert runs == [1]


def test_a_cancelled_job_interrupts_its_handler(db: Connection, start_worker: StartWorker) -> None:
    causes: list[Exception] = []

    def wait_for_interruption(job: pgconveyor.Job) -> None:
        try:
            while True:
                job.raise_if_interrupted()
                time.sleep(0.01)
        except pgconveyor.JobInterrupted as cause:
            causes.append(cause)
            raise

    job_id = pgconveyor.enqueue(db, "test.wait")
    start_worker({"test.wait": wait_for_interruption}, lease=4.5)
    wait_until(lambda: state_is(db, job_id, "running"), "the job to start")
    assert pgconveyor.cancel(db, job_id)

    # The first heartbeat, at 1.5s, reports it; without it the lease would only run out at 4.5s.
    wait_until(lambda: bool(causes), "the interruption", timeout=3.5)
    assert isinstance(causes[0], pgconveyor.JobLost)
    job = get_job(db, job_id)
    assert (job.state, job.errors) == ("cancelled", [])


def test_complete_commits_with_the_handlers_writes(
    database: str, db: Connection, start_worker: StartWorker, caplog: pytest.LogCaptureFixture
) -> None:
    db.execute("CREATE TABLE results (job_id bigint, attempt int)")

    def store(job: pgconveyor.Job) -> None:
        with psycopg.connect(database) as connection:
            connection.execute("INSERT INTO results VALUES (%s, %s)", [job.id, job.attempt])
            job.complete(connection)
            if job.attempt == 1:
                raise pgconveyor.RetryIn(0, "rolls back the result and the completion")
            time.sleep(0.8)  # longer than the lease: the row lock keeps the job
        time.sleep(0.8)  # the job is finished: the worker must not take it for lost

    job_id = pgconveyor.enqueue(db, "test.store")
    running = start_worker({"test.store": store}, lease=0.6, poll_interval=0.05)
    wait_until(lambda: state_is(db, job_id, "succeeded"), "the job")
    running.stop()
    running.join()

    assert db.execute("SELECT * FROM results").fetchall() == [(job_id, 2)]
    assert get_job(db, job_id).errors == ["rolls back the result and the completion"]
    assert "lost" not in caplog.text


def test_complete_rejects_a_lost_job(database: str, db: Connection, start_worker: StartWorker) -> None:
    db.execute("CREATE TABLE results (job_id bigint)")
    outcomes: list[str] = []

    def store_too_late(job: pgconveyor.Job) -> None:
        assert pgconveyor.cancel(db, job.id)
        try:
            with psycopg.connect(database) as connection:
                connection.execute("INSERT INTO results VALUES (%s)", [job.id])
                job.complete(connection)
        except pgconveyor.JobLost:
            outcomes.append("lost")
            raise

    job_id = pgconveyor.enqueue(db, "test.store")
    start_worker({"test.store": store_too_late})
    wait_until(lambda: bool(outcomes), "the handler")
    assert db.execute("SELECT * FROM results").fetchall() == []
    assert state_is(db, job_id, "cancelled")


def test_stop_lets_running_jobs_finish(db: Connection, start_worker: StartWorker) -> None:
    release = threading.Event()
    job_id = pgconveyor.enqueue(db, "test.wait")
    running = start_worker({"test.wait": lambda _: release.wait(10)}, concurrency=2, lease=0.6)
    wait_until(lambda: state_is(db, job_id, "running"), "the job to start")

    running.stop()
    time.sleep(0.8)  # longer than the lease: heartbeats must go on while draining
    late = pgconveyor.enqueue(db, "test.wait")
    time.sleep(0.2)
    assert running.is_running()
    release.set()
    running.join()

    assert state_is(db, job_id, "succeeded")
    assert state_is(db, late, "available"), "a stopping worker claimed a job"


def test_the_shutdown_timeout_interrupts_jobs(db: Connection, start_worker: StartWorker) -> None:
    causes: list[Exception] = []

    def wait_for_interruption(job: pgconveyor.Job) -> None:
        while not job.interrupted:
            time.sleep(0.01)
        try:
            job.raise_if_interrupted()
        except pgconveyor.JobInterrupted as cause:
            causes.append(cause)
            raise

    job_id = pgconveyor.enqueue(db, "test.wait")
    running = start_worker({"test.wait": wait_for_interruption}, shutdown_timeout=0.2)
    wait_until(lambda: state_is(db, job_id, "running"), "the job to start")
    running.stop()
    running.join(5)

    assert isinstance(causes[0], pgconveyor.WorkerStopped)
    job = get_job(db, job_id)
    assert (job.state, job.errors) == ("running", []), "an interruption is not a failure"


def test_an_idle_worker_stops_at_once(start_worker: StartWorker) -> None:
    running = start_worker({"test.echo": lambda _: None}, poll_interval=60, shutdown_timeout=60)
    time.sleep(0.2)
    running.stop()
    running.join(3)


def test_broken_connections_are_replaced(db: Connection, start_worker: StartWorker) -> None:
    """The server drops every connection while a handler runs, as a restart would."""
    release = threading.Event()
    first = pgconveyor.enqueue(db, "test.wait")
    start_worker({"test.wait": lambda _: release.wait(10)}, poll_interval=60)
    wait_until(lambda: state_is(db, first, "running") and is_listening(db), "the job and the listener")

    dropped = db.execute(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
        "WHERE datname = current_database() AND application_name = 'pgconveyor'"
    ).fetchall()
    assert len(dropped) == 2
    release.set()
    wait_until(lambda: state_is(db, first, "succeeded"), "the result")

    wait_until(lambda: is_listening(db), "the listener to reconnect")
    second = pgconveyor.enqueue(db, "test.wait")
    wait_until(lambda: state_is(db, second, "succeeded"), "a job after the reconnection", timeout=5)


WORKER_PROGRAM = r"""
import signal, sys, time
import pgconveyor

def handle(job):
    sys.stdout.write("started\n")  # one write: print from several threads can interleave
    sys.stdout.flush()
    time.sleep(float(sys.argv[2]))

worker = pgconveyor.Worker(sys.argv[1], {"test.sleep": handle}, lease=1, poll_interval=0.1)
signal.signal(signal.SIGTERM, lambda *_: worker.stop())
worker.run()
print("stopped", flush=True)
"""


@contextmanager
def worker_process(database: str, seconds: float) -> Iterator[subprocess.Popen[str]]:
    """A worker in its own process, whose jobs take the given time."""
    command = [sys.executable, "-c", WORKER_PROGRAM, database, str(seconds)]
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as process:
        try:
            yield process
        finally:
            process.kill()


def test_a_killed_worker_loses_no_job(database: str, db: Connection, start_worker: StartWorker) -> None:
    ids = [pgconveyor.enqueue(db, "test.sleep") for _ in range(5)]
    with worker_process(database, 60) as process:
        assert process.stdout is not None
        for _ in ids:
            assert process.stdout.readline() == "started\n"
        process.kill()

    start_worker({"test.sleep": lambda _: None}, poll_interval=0.1)
    wait_until(lambda: all(state_is(db, job_id, "succeeded") for job_id in ids), "the reclaimed jobs")
    for job_id in ids:
        job = get_job(db, job_id)
        assert (job.attempt, job.errors) == (2, ["lease expired"])


@pytest.mark.skipif(os.name == "nt", reason="Windows cannot send SIGTERM to a handler")
def test_a_signal_handler_can_stop_the_worker(database: str, db: Connection) -> None:
    job_id = pgconveyor.enqueue(db, "test.sleep")
    with worker_process(database, 0.5) as process:
        assert process.stdout is not None
        assert process.stdout.readline() == "started\n"
        process.send_signal(signal.SIGTERM)
        assert process.stdout.readline() == "stopped\n"
        assert process.wait(5) == 0
    assert state_is(db, job_id, "succeeded")


def test_the_worker_role_is_enough(server: str, database: str, db: Connection) -> None:
    """A role with only conveyor_worker can enqueue and run jobs."""
    done = threading.Event()
    db.execute("DROP ROLE IF EXISTS conveyor_python_probe")
    db.execute("CREATE ROLE conveyor_python_probe LOGIN PASSWORD 'probe' IN ROLE conveyor_worker")
    try:
        conninfo = psycopg.conninfo.make_conninfo(database, user="conveyor_python_probe", password="probe")
        with psycopg.connect(conninfo) as connection:
            job_id = pgconveyor.enqueue(connection, "test.echo")
        worker = pgconveyor.Worker(conninfo, {"test.echo": lambda _: done.set()})
        thread = threading.Thread(target=worker.run)
        thread.start()
        assert done.wait(10)
        worker.stop()
        thread.join(10)
        assert state_is(db, job_id, "succeeded")
    finally:
        db.execute("DROP ROLE conveyor_python_probe")


async def async_handler(_: pgconveyor.Job) -> None:
    pass


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"queue": "Bad"}, "invalid queue"),
        ({"handlers": {}}, "no handlers"),
        ({"handlers": {"test.async": async_handler}}, "is async"),
        ({"concurrency": 0}, "concurrency"),
        ({"batch_size": 1001}, "batch_size"),
        ({"lease": 0.1}, "lease"),
        ({"poll_interval": 0}, "poll_interval"),
        ({"shutdown_timeout": -1}, "shutdown_timeout"),
    ],
)
def test_the_worker_validates_its_options(options: dict[str, Any], message: str) -> None:
    with pytest.raises((ValueError, TypeError), match=message):
        pgconveyor.Worker("", **{"handlers": {"test.echo": lambda _: None}, **options})


def test_the_worker_accepts_a_sqlalchemy_url(database: str, db: Connection) -> None:
    info = psycopg.conninfo.conninfo_to_dict(database)
    url = "postgresql+psycopg://{user}:{password}@{host}:{port}/{dbname}".format(**info)
    done = threading.Event()
    worker = pgconveyor.Worker(url, {"test.echo": lambda _: done.set()})
    pgconveyor.enqueue(db, "test.echo")
    thread = threading.Thread(target=worker.run)
    thread.start()
    assert done.wait(10)
    worker.stop()
    thread.join(10)


@pytest.mark.parametrize(
    ("attempt", "ceiling"), [(1, 5), (2, 10), (5, 80), (10, 2560), (11, 3600), (2**31 - 1, 3600)]
)
def test_backoff_bounds(attempt: int, ceiling: float) -> None:
    assert backoff(attempt, lambda: 0.0) == ceiling / 2
    assert backoff(attempt, lambda: 1.0) == ceiling


@pytest.fixture(autouse=True)
def _worker_logs(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="pgconveyor")


def test_a_job_is_lost_when_its_lease_was_not_renewed() -> None:
    """The handler learns it even if the database cannot be reached to say so."""
    job = pgconveyor.Job(1, "test.echo", {})
    job._lease_ends = time.monotonic() + 0.05
    job.raise_if_interrupted()
    time.sleep(0.06)
    with pytest.raises(pgconveyor.JobLost):
        job.raise_if_interrupted()
