"""Counts and times what a worker does, for Prometheus.

Needs the extra ``pgconveyor[prometheus]``::

    worker = pgconveyor.Worker(DATABASE_URL, handlers, on_attempt=pgconveyor.prometheus.observer())
    prometheus_client.start_http_server(9000)

The Go module exports the same metrics. The state of the queues, which no single worker knows, comes
from ``conveyorctl serve-metrics``.
"""

from collections.abc import Callable

from prometheus_client import REGISTRY, CollectorRegistry, Counter, Histogram

from pgconveyor._attempt import Attempt
from pgconveyor._errors import NoHandler

__all__ = ["observer"]

# Replaces the kind of jobs that have no handler. Whoever may enqueue chooses the kind, and each new
# one would add series for good.
_UNREGISTERED = "(unregistered)"

# From 10 ms to one hour: jobs take longer than the requests that the default buckets are for.
_DURATION_BUCKETS = (0.01, 0.05, 0.25, 1, 5, 15, 60, 300, 900, 3600)


def observer(registry: CollectorRegistry = REGISTRY) -> Callable[[Attempt], None]:
    """Register the metrics and return a function that updates them, for ``Worker(on_attempt=...)``.

    Workers of the same process share one observer: registering the metrics twice raises ValueError.
    """
    attempts = Counter(
        "conveyor_job_attempts",
        "Attempts at jobs that have ended, by outcome.",
        ["queue", "kind", "outcome"],
        registry=registry,
    )
    durations = Histogram(
        "conveyor_job_duration_seconds",
        "Time that handlers took, whatever the outcome.",
        ["queue", "kind"],
        buckets=_DURATION_BUCKETS,
        registry=registry,
    )

    def observe(attempt: Attempt) -> None:
        kind = _UNREGISTERED if isinstance(attempt.error, NoHandler) else attempt.kind
        attempts.labels(attempt.queue, kind, attempt.outcome.value).inc()
        durations.labels(attempt.queue, kind).observe(attempt.duration)

    return observe
