"""What the worker reports about each attempt: on_attempt, the logs and the metrics."""

import json
import logging
import threading
import time
from pathlib import Path
from typing import Any

import psycopg
import pytest
from conftest import StartWorker, get_job, wait_until
from prometheus_client import CollectorRegistry, generate_latest
from prometheus_client.parser import text_string_to_metric_families

import pgconveyor
import pgconveyor.prometheus
from pgconveyor import Attempt, Outcome

Connection = psycopg.Connection[Any]

CONTRACT = Path(__file__).parents[2] / "contract" / "metrics"


def only(attempts: list[Attempt]) -> Attempt:
    wait_until(lambda: len(attempts) > 0, "an attempt to be reported")
    [attempt] = attempts
    return attempt


@pytest.mark.parametrize(
    ("max_attempts", "cancelled", "error", "outcome", "state"),
    [
        pytest.param(None, False, None, Outcome.SUCCEEDED, "succeeded", id="success"),
        pytest.param(None, False, ValueError("boom"), Outcome.RETRIED, "available", id="failure"),
        pytest.param(1, False, ValueError("boom"), Outcome.DISCARDED, "discarded", id="last-failure"),
        pytest.param(None, False, pgconveyor.Cancel("no"), Outcome.DISCARDED, "discarded", id="cancel"),
        pytest.param(None, True, None, Outcome.LOST, "cancelled", id="success-of-a-lost-job"),
        pytest.param(None, True, ValueError("boom"), Outcome.LOST, "cancelled", id="failure-of-a-lost-job"),
    ],
)
def test_on_attempt_reports_the_outcome(
    database: str,
    db: Connection,
    start_worker: StartWorker,
    max_attempts: int | None,
    cancelled: bool,
    error: Exception | None,
    outcome: Outcome,
    state: str,
) -> None:
    def handle(job: pgconveyor.Job) -> None:
        if cancelled:
            with psycopg.connect(database) as connection:
                pgconveyor.cancel(connection, job.id)
        time.sleep(0.02)
        if error:
            raise error

    attempts: list[Attempt] = []
    states: list[str] = []

    def report(attempt: Attempt) -> None:
        with psycopg.connect(database) as connection:
            states.append(get_job(connection, attempt.job_id).state)
        attempts.append(attempt)

    job_id = pgconveyor.enqueue(db, "k", max_attempts=max_attempts)
    start_worker({"k": handle}, on_attempt=report)

    attempt = only(attempts)
    assert (attempt.job_id, attempt.queue, attempt.kind, attempt.number) == (job_id, "default", "k", 1)
    assert (attempt.outcome, attempt.error) == (outcome, error)
    assert 0.02 <= attempt.duration < 5
    assert states == [state], "the result must be recorded before it is reported"


def test_on_attempt_reports_jobs_without_a_handler(db: Connection, start_worker: StartWorker) -> None:
    attempts: list[Attempt] = []
    pgconveyor.enqueue(db, "unknown")
    start_worker({"k": lambda _: None}, on_attempt=attempts.append)

    attempt = only(attempts)
    assert attempt.outcome is Outcome.RETRIED
    assert isinstance(attempt.error, pgconveyor.NoHandler)


def test_an_attempt_interrupted_by_the_shutdown_is_reported_before_run_returns(
    db: Connection, start_worker: StartWorker
) -> None:
    started = threading.Event()

    def wait_for_interruption(job: pgconveyor.Job) -> None:
        started.set()
        while True:
            job.raise_if_interrupted()
            time.sleep(0.01)

    attempts: list[Attempt] = []
    pgconveyor.enqueue(db, "k")
    worker = start_worker({"k": wait_for_interruption}, shutdown_timeout=0.05, on_attempt=attempts.append)
    assert started.wait(10)
    worker.stop()
    worker.join()
    assert [attempt.outcome for attempt in attempts] == [Outcome.INTERRUPTED]


def test_an_attempt_interrupted_because_the_job_was_lost_is_reported_as_lost(
    db: Connection, start_worker: StartWorker
) -> None:
    started = threading.Event()

    def wait_for_interruption(job: pgconveyor.Job) -> None:
        started.set()
        while True:
            job.raise_if_interrupted()
            time.sleep(0.01)

    attempts: list[Attempt] = []
    job_id = pgconveyor.enqueue(db, "k")
    start_worker({"k": wait_for_interruption}, lease=0.3, on_attempt=attempts.append)
    assert started.wait(10)
    pgconveyor.cancel(db, job_id)
    assert only(attempts).outcome is Outcome.LOST


def test_a_failing_on_attempt_does_not_affect_the_job(
    db: Connection, start_worker: StartWorker, caplog: pytest.LogCaptureFixture
) -> None:
    def explode(_: Attempt) -> None:
        raise RuntimeError("metrics are down")

    jobs = [pgconveyor.enqueue(db, "k") for _ in range(3)]
    start_worker({"k": lambda _: None}, concurrency=1, on_attempt=explode)
    wait_until(lambda: all(get_job(db, job).state == "succeeded" for job in jobs), "the jobs to succeed")
    assert "on_attempt failed" in caplog.text


def test_logs_about_a_job_say_which_one(
    db: Connection, start_worker: StartWorker, caplog: pytest.LogCaptureFixture
) -> None:
    def handle(job: pgconveyor.Job) -> None:
        if job.args["fail"]:
            raise ValueError("boom")

    def expect_record(message: str, *, fail: bool) -> None:
        job_id = pgconveyor.enqueue(db, "k", {"fail": fail})
        wait_until(lambda: message in caplog.text, message)
        [record] = [record for record in caplog.records if message in record.getMessage()]
        expected = {"queue": "default", "worker_id": "worker-1", "job_id": job_id, "kind": "k", "attempt": 1}
        assert expected.items() <= vars(record).items()

    caplog.set_level(logging.DEBUG, logger="pgconveyor")
    start_worker({"k": handle}, worker_id="worker-1")
    expect_record("failed on attempt 1", fail=True)
    expect_record("succeeded", fail=False)


def samples(scrape: str) -> dict[Any, Any]:
    """Every sample by name and labels, without how each client writes numbers or when it started."""

    def labels(sample: Any) -> frozenset[tuple[str, Any]]:
        return frozenset((k, float(v) if k == "le" else v) for k, v in sample.labels.items())

    return {
        (family.type, family.documentation, sample.name, labels(sample)): sample.value
        for family in text_string_to_metric_families(scrape)
        for sample in family.samples
        if not sample.name.endswith("_created")
    }


def test_the_scrape_matches_the_contract() -> None:
    """The Go tests check the same files."""
    registry = CollectorRegistry()
    observe = pgconveyor.prometheus.observer(registry)
    for number, attempt in enumerate(json.loads((CONTRACT / "attempts.json").read_text())):
        observe(
            Attempt(
                job_id=number,
                queue=attempt["queue"],
                kind=attempt["kind"],
                number=1,
                outcome=Outcome(attempt["outcome"]),
                duration=attempt["duration_seconds"],
                error=pgconveyor.NoHandler() if attempt.get("no_handler") else None,
            )
        )
    assert samples(generate_latest(registry).decode()) == samples((CONTRACT / "scrape.prom").read_text())


def test_observers_of_one_process_must_be_shared() -> None:
    registry = CollectorRegistry()
    pgconveyor.prometheus.observer(registry)
    with pytest.raises(ValueError, match="Duplicated"):
        pgconveyor.prometheus.observer(registry)
