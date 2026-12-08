// Package chaos checks the queue's guarantees when worker processes crash.
//
// The tests start real worker processes (this test binary, re-executed in
// worker mode) and kill them with SIGKILL, so no deferred cleanup, lease
// release or final write can run. Set PGCONVEYOR_CHAOS_SEED to replay the
// kill schedule of a failed run.
package chaos

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wilmer-FP/pgconveyor"
	"github.com/wilmer-FP/pgconveyor/internal/pgtest"
	"github.com/wilmer-FP/pgconveyor/migrate"
)

const (
	envWorkerURL = "PGCONVEYOR_CHAOS_WORKER_URL"
	envSeed      = "PGCONVEYOR_CHAOS_SEED"

	lease = time.Second
)

type workArgs struct {
	SleepMS int `json:"sleep_ms"`
}

func (workArgs) Kind() string { return "chaos.work" }

func TestMain(m *testing.M) {
	if url := os.Getenv(envWorkerURL); url != "" {
		if err := runWorker(url); err != nil {
			fmt.Fprintln(os.Stderr, "chaos worker:", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// runWorker is the body of a worker process. It runs until it is killed.
func runWorker(url string) error {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return err
	}
	defer pool.Close()
	w, err := newWorker(pool)
	if err != nil {
		return err
	}
	return w.Run(ctx)
}

// newWorker returns a worker for chaos.work jobs. The handler records each
// execution in chaos_runs, then sleeps for the job's duration.
func newWorker(pool *pgxpool.Pool) (*pgconveyor.Worker, error) {
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(ctx context.Context, job *pgconveyor.Job[workArgs]) error {
		// The side effect: one row per execution, committed before the job
		// is completed, like an email sent or an HTTP call made.
		if _, err := pool.Exec(ctx, "INSERT INTO chaos_runs (job_id, attempt, pid) VALUES ($1, $2, $3)",
			job.ID, job.Attempt, os.Getpid()); err != nil {
			return err
		}
		select {
		case <-time.After(time.Duration(job.Args.SleepMS) * time.Millisecond):
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	})
	return pgconveyor.NewWorker(pool, handlers, pgconveyor.WorkerConfig{
		Concurrency:  4,
		Lease:        lease,
		PollInterval: 100 * time.Millisecond,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

// newDatabase creates a migrated database with the chaos_runs table and
// returns its URL and a pool for the test's own queries.
func newDatabase(t *testing.T) (string, *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	dbURL := pgtest.NewDatabase(t)
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := migrate.Up(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `CREATE TABLE chaos_runs (
		job_id  bigint      NOT NULL,
		attempt int         NOT NULL,
		pid     int         NOT NULL,
		at      timestamptz NOT NULL DEFAULT clock_timestamp())`); err != nil {
		t.Fatal(err)
	}
	return dbURL, pool
}

// enqueueWork enqueues n jobs lasting 200–600ms each.
func enqueueWork(t *testing.T, pool *pgxpool.Pool, rng *rand.Rand, n, maxAttempts int) {
	t.Helper()
	client := pgconveyor.NewClient(pool)
	for range n {
		args := workArgs{SleepMS: 200 + rng.IntN(400)}
		if _, err := client.Enqueue(context.Background(), args, &pgconveyor.EnqueueOpts{MaxAttempts: maxAttempts}); err != nil {
			t.Fatal(err)
		}
	}
}

// waitUntilFinished waits until no job is available or running. Query
// errors are retried, since the server may be restarting.
func waitUntilFinished(t *testing.T, pool *pgxpool.Pool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var unfinished int
		err := pool.QueryRow(context.Background(),
			"SELECT count(*) FROM conveyor.jobs WHERE state IN ('available', 'running')").Scan(&unfinished)
		if err == nil && unfinished == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("jobs still unfinished after %v: %d (last error: %v)", timeout, unfinished, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// expectAllSucceeded checks G1 for jobs that have attempts to spare: a
// final state other than succeeded would mean a broken guarantee.
func expectAllSucceeded(t *testing.T, pool *pgxpool.Pool, jobs int) {
	t.Helper()
	var succeeded int
	if err := pool.QueryRow(context.Background(),
		"SELECT count(*) FROM conveyor.jobs WHERE state = 'succeeded'").Scan(&succeeded); err != nil {
		t.Fatal(err)
	}
	if succeeded != jobs {
		t.Errorf("G1: %d of %d jobs succeeded", succeeded, jobs)
	}
}

// expectOneWorkerPerAttempt checks that each attempt was handed to one
// worker only.
func expectOneWorkerPerAttempt(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	expectNone(t, pool, "attempts executed by more than one worker", `
		SELECT job_id, attempt FROM chaos_runs GROUP BY job_id, attempt HAVING count(*) > 1`)
}

// workerProcs keeps a fixed number of worker processes alive and collects
// what they write to stderr, which includes race detector reports.
type workerProcs struct {
	t      *testing.T
	dbURL  string
	mu     sync.Mutex
	procs  []*exec.Cmd
	stderr lockedBuffer
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (p *workerProcs) start(i int) {
	p.t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), envWorkerURL+"="+p.dbURL)
	cmd.Stderr = &p.stderr
	if err := cmd.Start(); err != nil {
		p.t.Fatalf("start worker: %v", err)
	}
	p.mu.Lock()
	p.procs[i] = cmd
	p.mu.Unlock()
}

// kill sends SIGKILL (TerminateProcess on Windows) and reaps the process.
func (p *workerProcs) kill(i int) {
	p.mu.Lock()
	cmd := p.procs[i]
	p.procs[i] = nil
	p.mu.Unlock()
	if cmd == nil {
		return
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
}

func (p *workerProcs) killAll() {
	for i := range p.procs {
		p.kill(i)
	}
}

func seed(t *testing.T) uint64 {
	t.Helper()
	if s := os.Getenv(envSeed); s != "" {
		v, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			t.Fatalf("%s: %v", envSeed, err)
		}
		return v
	}
	return uint64(time.Now().UnixNano())
}

// TestKilledWorkersLoseNoJobs covers G1 (no unfinished job is lost) and G4
// (every job runs at least once; it runs more than once only after a crash).
func TestKilledWorkersLoseNoJobs(t *testing.T) {
	if testing.Short() {
		t.Skip("kills worker processes for several seconds")
	}
	const (
		jobs    = 150
		workers = 4
		kills   = 12
	)
	s := seed(t)
	rng := rand.New(rand.NewPCG(s, s))
	t.Logf("seed %d (set %s=%d to replay)", s, envSeed, s)

	dbURL, pool := newDatabase(t)
	// More attempts than kills: a job can only end discarded if a guarantee
	// is broken.
	enqueueWork(t, pool, rng, jobs, kills+5)

	procs := &workerProcs{t: t, dbURL: dbURL, procs: make([]*exec.Cmd, workers)}
	t.Cleanup(procs.killAll) // before the database is dropped
	for i := range workers {
		procs.start(i)
	}

	for range kills {
		time.Sleep(time.Duration(150+rng.IntN(200)) * time.Millisecond)
		i := rng.IntN(workers)
		procs.kill(i)
		procs.start(i)
	}

	waitUntilFinished(t, pool, 90*time.Second)
	procs.killAll()
	if out := procs.stderr.String(); out != "" {
		t.Errorf("worker processes wrote to stderr:\n%s", out)
	}

	expectAllSucceeded(t, pool, jobs) // G1
	expectOneWorkerPerAttempt(t, pool)

	// G4: every job ran at least once, never more often than it was claimed,
	// and every attempt but the last ended with an expired lease. So a job
	// runs again only after the worker running it disappeared.
	expectNone(t, pool, "G4: jobs whose executions do not match their attempts", `
		SELECT j.id, j.attempt, runs.n, j.errors
		FROM conveyor.jobs AS j
		CROSS JOIN LATERAL (SELECT count(*) AS n FROM chaos_runs AS r WHERE r.job_id = j.id) AS runs
		WHERE runs.n < 1
		   OR runs.n > j.attempt
		   OR jsonb_array_length(j.errors) <> j.attempt - 1
		   OR EXISTS (SELECT 1 FROM jsonb_array_elements(j.errors) AS e
		              WHERE e->>'message' <> 'lease expired')`)

	// The run proves nothing unless the kills interrupted jobs.
	var reclaimed, duplicated int
	if err := pool.QueryRow(context.Background(), `
		SELECT count(*) FILTER (WHERE attempt > 1),
		       count(*) FILTER (WHERE (SELECT count(*) FROM chaos_runs AS r WHERE r.job_id = j.id) > 1)
		FROM conveyor.jobs AS j`).Scan(&reclaimed, &duplicated); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d kills: %d jobs reclaimed after an expired lease, %d executed more than once", kills, reclaimed, duplicated)
	if reclaimed == 0 {
		t.Error("no job was interrupted by a kill; the test did not exercise recovery")
	}
}

// expectNone fails the test with the offending rows if query returns any.
func expectNone(t *testing.T, pool *pgxpool.Pool, what, query string) {
	t.Helper()
	rows, err := pool.Query(context.Background(), query)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var bad []string
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			t.Fatal(err)
		}
		bad = append(bad, fmt.Sprint(vals))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(bad) > 0 {
		t.Errorf("%s (%d):\n%v", what, len(bad), bad)
	}
}
