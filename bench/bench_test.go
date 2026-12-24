// Package bench measures pgconveyor against a real PostgreSQL server.
//
// The benchmarks use PGCONVEYOR_TEST_DATABASE_URL like the integration
// tests, and create one database per benchmark. See docs/benchmarks.md for
// how the published figures were produced.
package bench

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wilmer-FP/pgconveyor"
	"github.com/wilmer-FP/pgconveyor/internal/pgtest"
	"github.com/wilmer-FP/pgconveyor/migrate"
)

type noopArgs struct{}

func (noopArgs) Kind() string { return "bench.noop" }

var quietLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

// newPool creates a migrated database and a pool of up to maxConns
// connections to it, and logs the server version.
func newPool(b *testing.B, maxConns int32) *pgxpool.Pool {
	b.Helper()
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(pgtest.NewDatabase(b))
	if err != nil {
		b.Fatal(err)
	}
	cfg.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(pool.Close)
	if _, err := migrate.Up(ctx, pool); err != nil {
		b.Fatal(err)
	}
	var version string
	if err := pool.QueryRow(ctx, "SHOW server_version").Scan(&version); err != nil {
		b.Fatal(err)
	}
	b.Logf("PostgreSQL %s", version)
	return pool
}

// startWorker runs a worker until the benchmark ends.
func startWorker(b *testing.B, pool *pgxpool.Pool, handlers *pgconveyor.Handlers, cfg pgconveyor.WorkerConfig) {
	b.Helper()
	cfg.Logger = quietLogger
	w, err := pgconveyor.NewWorker(pool, handlers, cfg)
	if err != nil {
		b.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	b.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			b.Errorf("Run returned %v", err)
		}
	})
}

// loadBacklog adds n jobs in one statement and wakes the workers, so that
// loading the backlog costs little next to processing it.
func loadBacklog(b *testing.B, pool *pgxpool.Pool, n int) {
	b.Helper()
	if _, err := pool.Exec(context.Background(), `
		WITH added AS (
			INSERT INTO conveyor.jobs (queue, kind)
			SELECT 'default', 'bench.noop' FROM generate_series(1, $1)
		)
		SELECT pg_notify('conveyor_default', '')`, n); err != nil {
		b.Fatal(err)
	}
}

// BenchmarkEnqueue measures enqueuing one job per transaction.
func BenchmarkEnqueue(b *testing.B) {
	pool := newPool(b, 4)
	client := pgconveyor.NewClient(pool)
	ctx := context.Background()
	for b.Loop() {
		if _, err := client.Enqueue(ctx, noopArgs{}, nil); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "jobs/s")
}

// BenchmarkEnqueueTx measures enqueuing 100 jobs in one transaction.
func BenchmarkEnqueueTx(b *testing.B) {
	const perTx = 100
	pool := newPool(b, 4)
	client := pgconveyor.NewClient(pool)
	ctx := context.Background()
	for b.Loop() {
		tx, err := pool.Begin(ctx)
		if err != nil {
			b.Fatal(err)
		}
		for range perTx {
			if _, err := client.EnqueueTx(ctx, tx, noopArgs{}, nil); err != nil {
				b.Fatal(err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N*perTx)/b.Elapsed().Seconds(), "jobs/s")
	b.ReportMetric(0, "ns/op")
}

// BenchmarkThroughput measures how fast one worker drains a backlog of jobs
// whose handler does nothing: claim, run and complete. Each iteration loads
// 1000 jobs and waits until all of them have succeeded.
func BenchmarkThroughput(b *testing.B) {
	for _, concurrency := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("concurrency=%d", concurrency), func(b *testing.B) {
			const perIteration = 1000
			pool := newPool(b, int32(concurrency)+4)
			handlers := pgconveyor.NewHandlers()
			pgconveyor.AddHandler(handlers, func(context.Context, *pgconveyor.Job[noopArgs]) error { return nil })
			startWorker(b, pool, handlers, pgconveyor.WorkerConfig{Concurrency: concurrency})

			ctx := context.Background()
			for b.Loop() {
				loadBacklog(b, pool, perIteration)
				for {
					var pending bool
					if err := pool.QueryRow(ctx, `SELECT EXISTS (
						SELECT 1 FROM conveyor.jobs WHERE state IN ('available', 'running'))`).Scan(&pending); err != nil {
						b.Fatal(err)
					}
					if !pending {
						break
					}
					time.Sleep(time.Millisecond)
				}
			}
			b.ReportMetric(float64(b.N*perIteration)/b.Elapsed().Seconds(), "jobs/s")
			b.ReportMetric(0, "ns/op")
		})
	}
}

// BenchmarkPickupLatency measures the time from Enqueue to the start of the
// handler on an idle worker, which NOTIFY wakes. Without NOTIFY the latency
// is bounded by PollInterval instead.
func BenchmarkPickupLatency(b *testing.B) {
	pool := newPool(b, 8)
	started := make(chan time.Time, 1)
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(context.Context, *pgconveyor.Job[noopArgs]) error {
		started <- time.Now()
		return nil
	})
	// A long poll interval: a job picked up quickly was woken by NOTIFY.
	startWorker(b, pool, handlers, pgconveyor.WorkerConfig{Concurrency: 1, PollInterval: 10 * time.Second})
	client := pgconveyor.NewClient(pool)
	ctx := context.Background()
	time.Sleep(200 * time.Millisecond) // let the listener connect

	var latencies []time.Duration
	for b.Loop() {
		enqueued := time.Now()
		if _, err := client.Enqueue(ctx, noopArgs{}, nil); err != nil {
			b.Fatal(err)
		}
		select {
		case at := <-started:
			latencies = append(latencies, at.Sub(enqueued))
		case <-time.After(5 * time.Second):
			b.Fatal("job not picked up within 5s; is the listener connected?")
		}
		// Let the worker finish the job and go back to waiting.
		time.Sleep(5 * time.Millisecond)
	}
	slices.Sort(latencies)
	for _, p := range []int{50, 95, 99} {
		b.ReportMetric(percentile(latencies, p).Seconds()*1000, fmt.Sprintf("p%d-ms", p))
	}
	b.ReportMetric(0, "ns/op")
}

// BenchmarkClaimWithFinishedJobs measures one enqueue, claim and complete
// cycle while the table holds many finished jobs. The claim index covers
// only unfinished jobs, so the cycle should not slow down as they grow.
func BenchmarkClaimWithFinishedJobs(b *testing.B) {
	for _, finished := range []int{0, 100_000, 1_000_000} {
		b.Run(fmt.Sprintf("finished=%d", finished), func(b *testing.B) {
			pool := newPool(b, 4)
			ctx := context.Background()
			if _, err := pool.Exec(ctx, `
				INSERT INTO conveyor.jobs (queue, kind, state, attempt, finished_at)
				SELECT 'default', 'bench.noop', 'succeeded', 1, now() FROM generate_series(1, $1)`, finished); err != nil {
				b.Fatal(err)
			}
			if _, err := pool.Exec(ctx, "VACUUM ANALYZE conveyor.jobs"); err != nil {
				b.Fatal(err)
			}

			client := pgconveyor.NewClient(pool)
			for b.Loop() {
				if _, err := client.Enqueue(ctx, noopArgs{}, nil); err != nil {
					b.Fatal(err)
				}
				var (
					id      int64
					attempt int32
				)
				if err := pool.QueryRow(ctx,
					"SELECT id, attempt FROM conveyor.claim('default', 'bench', 1, interval '30 seconds')").Scan(&id, &attempt); err != nil {
					b.Fatal(err)
				}
				var ok bool
				if err := pool.QueryRow(ctx, "SELECT conveyor.complete($1, $2)", id, attempt).Scan(&ok); err != nil || !ok {
					b.Fatalf("complete: ok=%v err=%v", ok, err)
				}
			}
		})
	}
}

func percentile(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[(len(sorted)-1)*p/100]
}
