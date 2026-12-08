package chaos

import (
	"context"
	"math/rand/v2"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// envRestart holds a shell command that restarts the PostgreSQL server of
// PGCONVEYOR_TEST_DATABASE_URL, such as "docker restart pg". The restart
// test is skipped without it.
const envRestart = "PGCONVEYOR_TEST_PG_RESTART"

// TestWorkersSurviveDatabaseRestart covers G7: workers keep processing
// through a server restart, which drops every connection, and no job is
// lost.
func TestWorkersSurviveDatabaseRestart(t *testing.T) {
	restart := os.Getenv(envRestart)
	if restart == "" {
		t.Skipf("%s is not set", envRestart)
	}
	const (
		jobs    = 200
		workers = 2
	)
	s := seed(t)
	rng := rand.New(rand.NewPCG(s, s))

	dbURL, pool := newDatabase(t)
	enqueueWork(t, pool, rng, jobs, 20)
	startedBefore := serverStartTime(t, pool)

	for range workers {
		startInProcessWorker(t, dbURL)
	}
	waitForRuns(t, pool, 20)

	if out, err := exec.Command("sh", "-c", restart).CombinedOutput(); err != nil {
		t.Fatalf("%s: %v\n%s", restart, err, out)
	}

	waitUntilFinished(t, pool, 2*time.Minute)

	startedAfter := serverStartTime(t, pool)
	if !startedAfter.After(startedBefore) {
		t.Fatalf("server start time did not change (%v); %s did not restart it", startedAfter, restart)
	}
	var runsAfter int
	if err := pool.QueryRow(context.Background(),
		"SELECT count(*) FROM chaos_runs WHERE at > $1", startedAfter).Scan(&runsAfter); err != nil {
		t.Fatal(err)
	}
	if runsAfter == 0 {
		t.Fatal("every job ran before the restart; the test did not exercise reconnection")
	}

	expectAllSucceeded(t, pool, jobs) // G1 still holds
	expectOneWorkerPerAttempt(t, pool)
	expectNone(t, pool, "jobs that never ran", `
		SELECT id FROM conveyor.jobs AS j
		WHERE NOT EXISTS (SELECT 1 FROM chaos_runs AS r WHERE r.job_id = j.id)`)

	// Polling alone would finish the jobs; each worker must also be
	// listening for notifications again.
	waitForListeners(t, pool, workers)

	var interrupted int
	if err := pool.QueryRow(context.Background(),
		"SELECT count(*) FROM conveyor.jobs WHERE attempt > 1").Scan(&interrupted); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d executions after the restart; %d jobs needed more than one attempt", runsAfter, interrupted)
}

// startInProcessWorker runs a worker with its own pool until the test ends.
func startInProcessWorker(t *testing.T, dbURL string) {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(dbURL)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 8 // concurrency + LISTEN + claims and heartbeats
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	w, err := newWorker(pool)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run returned %v", err)
		}
		pool.Close()
	})
}

func serverStartTime(t *testing.T, pool *pgxpool.Pool) time.Time {
	t.Helper()
	var started time.Time
	if err := pool.QueryRow(context.Background(), "SELECT pg_postmaster_start_time()").Scan(&started); err != nil {
		t.Fatal(err)
	}
	return started
}

// waitForRuns waits until n executions are recorded, so that jobs are in
// flight when the server goes away.
func waitForRuns(t *testing.T, pool *pgxpool.Pool, n int) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var runs int
		if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM chaos_runs").Scan(&runs); err != nil {
			t.Fatal(err)
		}
		if runs >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d executions after 30s", runs, n)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// waitForListeners waits until n sessions on the test database are idle
// after a LISTEN, as a worker's listener connection is.
func waitForListeners(t *testing.T, pool *pgxpool.Pool, n int) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		var listeners int
		if err := pool.QueryRow(context.Background(), `
			SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND state = 'idle' AND query LIKE 'LISTEN %'`,
		).Scan(&listeners); err != nil {
			t.Fatal(err)
		}
		if listeners == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d workers listening after the restart", listeners, n)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
