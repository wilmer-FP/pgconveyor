// Package metrics counts and times what a worker does, for Prometheus.
//
//	worker, err := pgconveyor.NewWorker(pool, handlers, pgconveyor.WorkerConfig{
//		OnAttempt: metrics.NewObserver(prometheus.DefaultRegisterer),
//	})
//	http.Handle("/metrics", promhttp.Handler())
//
// The Python package exports the same metrics. The state of the queues, which
// no single worker knows, comes from "conveyorctl serve-metrics".
package metrics

import (
	"errors"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/wilmer-FP/pgconveyor"
)

// unregistered replaces the kind of jobs that have no handler. Whoever may
// enqueue chooses the kind, and each new one would add series for good.
const unregistered = "(unregistered)"

// From 10 ms to one hour: jobs take longer than the requests that the default
// buckets are for.
var durationBuckets = []float64{0.01, 0.05, 0.25, 1, 5, 15, 60, 300, 900, 3600}

// NewObserver registers the metrics in reg and returns a function that updates
// them, to be used as WorkerConfig.OnAttempt. Workers of the same process
// share one observer: like promauto, NewObserver panics if the metrics are
// already registered.
func NewObserver(reg prometheus.Registerer) func(pgconveyor.Attempt) {
	factory := promauto.With(reg)
	attempts := factory.NewCounterVec(prometheus.CounterOpts{
		Name: "conveyor_job_attempts_total",
		Help: "Attempts at jobs that have ended, by outcome.",
	}, []string{"queue", "kind", "outcome"})
	durations := factory.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "conveyor_job_duration_seconds",
		Help:    "Time that handlers took, whatever the outcome.",
		Buckets: durationBuckets,
	}, []string{"queue", "kind"})

	return func(a pgconveyor.Attempt) {
		kind := a.Kind
		if errors.Is(a.Err, pgconveyor.ErrNoHandler) {
			kind = unregistered
		}
		attempts.WithLabelValues(a.Queue, kind, string(a.Outcome)).Inc()
		durations.WithLabelValues(a.Queue, kind).Observe(a.Duration.Seconds())
	}
}
