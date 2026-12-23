package pgconveyor_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wilmer-FP/pgconveyor"
)

type echoArgs struct {
	N int `json:"n"`
}

func (echoArgs) Kind() string { return "test.echo" }

type blockArgs struct{}

func (blockArgs) Kind() string { return "test.block" }

var quietLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

// startWorker runs a worker until the test ends and checks that Run returns.
func startWorker(t *testing.T, pool *pgxpool.Pool, handlers *pgconveyor.Handlers, cfg pgconveyor.WorkerConfig) (stop func()) {
	t.Helper()
	if cfg.Logger == nil {
		cfg.Logger = quietLogger
	}
	w, err := pgconveyor.NewWorker(pool, handlers, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("Run returned %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Error("Run did not return within 10s of cancellation")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type jobRow struct {
	State    string
	Attempt  int
	Errors   []string
	RunInSec float64
}

func getJobRow(t *testing.T, pool *pgxpool.Pool, id int64) jobRow {
	t.Helper()
	var (
		r    jobRow
		errs []struct{ Message string }
	)
	if err := pool.QueryRow(context.Background(), `
		SELECT state::text, attempt, errors, extract(epoch FROM run_at - now())
		FROM conveyor.jobs WHERE id = $1`, id,
	).Scan(&r.State, &r.Attempt, &errs, &r.RunInSec); err != nil {
		t.Fatal(err)
	}
	for _, e := range errs {
		r.Errors = append(r.Errors, e.Message)
	}
	return r
}

func stateIs(t *testing.T, pool *pgxpool.Pool, id int64, state string) func() bool {
	return func() bool { return getJobRow(t, pool, id).State == state }
}

func mustEnqueue(t *testing.T, client *pgconveyor.Client, args pgconveyor.JobArgs, opts *pgconveyor.EnqueueOpts) int64 {
	t.Helper()
	id, err := client.Enqueue(context.Background(), args, opts)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestWorkerRunsEveryJobOnce(t *testing.T) {
	client, pool := newClient(t)
	const jobs = 60

	var (
		mu    sync.Mutex
		calls = map[int]int{}
	)
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(_ context.Context, job *pgconveyor.Job[echoArgs]) error {
		mu.Lock()
		defer mu.Unlock()
		calls[job.Args.N]++
		return nil
	})
	for i := range jobs {
		mustEnqueue(t, client, echoArgs{N: i}, nil)
	}

	startWorker(t, pool, handlers, pgconveyor.WorkerConfig{Concurrency: 4, BatchSize: 3})

	waitFor(t, 15*time.Second, "all jobs to succeed", func() bool {
		var n int
		_ = pool.QueryRow(context.Background(), "SELECT count(*) FROM conveyor.jobs WHERE state = 'succeeded'").Scan(&n)
		return n == jobs
	})
	mu.Lock()
	defer mu.Unlock()
	for i := range jobs {
		if calls[i] != 1 {
			t.Fatalf("job %d ran %d times", i, calls[i])
		}
	}
}

func TestWorkerRespectsConcurrency(t *testing.T) {
	client, pool := newClient(t)
	const concurrency = 3

	var active, peak atomic.Int32
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(_ context.Context, _ *pgconveyor.Job[echoArgs]) error {
		n := active.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
		active.Add(-1)
		return nil
	})
	var ids []int64
	for i := range 12 {
		ids = append(ids, mustEnqueue(t, client, echoArgs{N: i}, nil))
	}

	startWorker(t, pool, handlers, pgconveyor.WorkerConfig{Concurrency: concurrency})
	for _, id := range ids {
		waitFor(t, 15*time.Second, "job to succeed", stateIs(t, pool, id, "succeeded"))
	}

	if p := peak.Load(); p != concurrency {
		t.Fatalf("peak concurrency %d, want %d", p, concurrency)
	}
}

func TestWorkerWakesOnNotification(t *testing.T) {
	client, pool := newClient(t)
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(context.Context, *pgconveyor.Job[echoArgs]) error { return nil })

	// With a one-minute poll interval only LISTEN/NOTIFY can pick the job up in time.
	startWorker(t, pool, handlers, pgconveyor.WorkerConfig{PollInterval: time.Minute})
	time.Sleep(300 * time.Millisecond) // let the worker go idle and listen

	id := mustEnqueue(t, client, echoArgs{}, nil)
	waitFor(t, 3*time.Second, "notified job to succeed", stateIs(t, pool, id, "succeeded"))
}

func TestWorkerPollsForJobsWithoutNotification(t *testing.T) {
	client, pool := newClient(t)
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(context.Context, *pgconveyor.Job[echoArgs]) error { return nil })

	startWorker(t, pool, handlers, pgconveyor.WorkerConfig{PollInterval: 100 * time.Millisecond})
	// Scheduled jobs send no notification; only polling finds them when due.
	id := mustEnqueue(t, client, echoArgs{}, &pgconveyor.EnqueueOpts{RunAt: time.Now().Add(300 * time.Millisecond)})
	waitFor(t, 5*time.Second, "scheduled job to succeed", stateIs(t, pool, id, "succeeded"))
}

func TestWorkerRetriesFailuresWithBackoff(t *testing.T) {
	client, pool := newClient(t)
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(context.Context, *pgconveyor.Job[echoArgs]) error {
		return errors.New("upstream unavailable")
	})
	id := mustEnqueue(t, client, echoArgs{}, nil)

	stop := startWorker(t, pool, handlers, pgconveyor.WorkerConfig{})
	waitFor(t, 5*time.Second, "first failure", func() bool { return len(getJobRow(t, pool, id).Errors) == 1 })
	stop()

	got := getJobRow(t, pool, id)
	if got.State != "available" || got.Attempt != 1 || got.Errors[0] != "upstream unavailable" {
		t.Fatalf("job = %+v, want available after attempt 1 with the error recorded", got)
	}
	if got.RunInSec < 1.5 || got.RunInSec > 5 { // backoff for attempt 1 is in [2.5s, 5s)
		t.Fatalf("retry in %.2fs, want the first backoff step", got.RunInSec)
	}
}

func TestWorkerHonorsRetryIn(t *testing.T) {
	client, pool := newClient(t)
	var calls atomic.Int32
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(context.Context, *pgconveyor.Job[echoArgs]) error {
		if calls.Add(1) == 1 {
			return pgconveyor.RetryIn(50*time.Millisecond, errors.New("try again soon"))
		}
		return nil
	})
	id := mustEnqueue(t, client, echoArgs{}, nil)

	startWorker(t, pool, handlers, pgconveyor.WorkerConfig{PollInterval: 50 * time.Millisecond})
	waitFor(t, 5*time.Second, "retried job to succeed", stateIs(t, pool, id, "succeeded"))

	if got := getJobRow(t, pool, id); got.Attempt != 2 || len(got.Errors) != 1 || got.Errors[0] != "try again soon" {
		t.Fatalf("job = %+v, want success on attempt 2 after one recorded error", got)
	}
}

func TestWorkerDiscardsOnCancel(t *testing.T) {
	client, pool := newClient(t)
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(context.Context, *pgconveyor.Job[echoArgs]) error {
		return pgconveyor.Cancel(errors.New("image is not a photo"))
	})
	id := mustEnqueue(t, client, echoArgs{}, &pgconveyor.EnqueueOpts{MaxAttempts: 5})

	startWorker(t, pool, handlers, pgconveyor.WorkerConfig{})
	waitFor(t, 5*time.Second, "job to be discarded", stateIs(t, pool, id, "discarded"))

	if got := getJobRow(t, pool, id); got.Attempt != 1 || len(got.Errors) != 1 || got.Errors[0] != "image is not a photo" {
		t.Fatalf("job = %+v, want discarded after one attempt", got)
	}
}

// PostgreSQL text cannot hold NUL bytes or invalid UTF-8. An error carrying
// them must still be recorded, or the job would stay running until its lease
// expires and the reason would be lost.
func TestWorkerRecordsErrorsPostgreSQLCannotStore(t *testing.T) {
	client, pool := newClient(t)
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(context.Context, *pgconveyor.Job[echoArgs]) error {
		return pgconveyor.Cancel(errors.New("bad header \x00\xff in image"))
	})
	id := mustEnqueue(t, client, echoArgs{N: 1}, nil)
	startWorker(t, pool, handlers, pgconveyor.WorkerConfig{})

	waitFor(t, 10*time.Second, "job to be discarded", stateIs(t, pool, id, "discarded"))
	if got, want := getJobRow(t, pool, id).Errors, []string{"bad header \uFFFD\uFFFD in image"}; !slices.Equal(got, want) {
		t.Fatalf("errors = %q, want %q", got, want)
	}
}

func TestWorkerSurvivesAPanickingHandler(t *testing.T) {
	client, pool := newClient(t)
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(_ context.Context, job *pgconveyor.Job[echoArgs]) error {
		if job.Args.N == 0 {
			panic("handler bug")
		}
		return nil
	})
	panicking := mustEnqueue(t, client, echoArgs{N: 0}, nil)
	healthy := mustEnqueue(t, client, echoArgs{N: 1}, nil)

	startWorker(t, pool, handlers, pgconveyor.WorkerConfig{Concurrency: 1})
	waitFor(t, 5*time.Second, "healthy job to succeed", stateIs(t, pool, healthy, "succeeded"))
	waitFor(t, 5*time.Second, "panic to be recorded", func() bool { return len(getJobRow(t, pool, panicking).Errors) == 1 })

	got := getJobRow(t, pool, panicking)
	if got.State != "available" || !strings.HasPrefix(got.Errors[0], "panic: handler bug") {
		t.Fatalf("job = %+v, want a retry with the panic recorded", got)
	}
}

func TestWorkerFailsJobsWithoutHandler(t *testing.T) {
	client, pool := newClient(t)
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(context.Context, *pgconveyor.Job[echoArgs]) error { return nil })
	id := mustEnqueue(t, client, blockArgs{}, nil)

	startWorker(t, pool, handlers, pgconveyor.WorkerConfig{})
	waitFor(t, 5*time.Second, "failure to be recorded", func() bool { return len(getJobRow(t, pool, id).Errors) == 1 })

	// Retried, so that a deploy adding the handler can still run it.
	if got := getJobRow(t, pool, id); got.State != "available" || !strings.Contains(got.Errors[0], `no handler registered for kind "test.block"`) {
		t.Fatalf("job = %+v", got)
	}
}

func TestWorkerDiscardsUndecodableArgs(t *testing.T) {
	_, pool := newClient(t)
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(context.Context, *pgconveyor.Job[echoArgs]) error { return nil })
	var id int64
	if err := pool.QueryRow(context.Background(),
		`SELECT conveyor.enqueue('default', 'test.echo', '{"n": "not a number"}')`).Scan(&id); err != nil {
		t.Fatal(err)
	}

	startWorker(t, pool, handlers, pgconveyor.WorkerConfig{})
	waitFor(t, 5*time.Second, "job to be discarded", stateIs(t, pool, id, "discarded"))
	if got := getJobRow(t, pool, id); !strings.Contains(got.Errors[0], "decode args of test.echo") {
		t.Fatalf("job = %+v", got)
	}
}

func TestHeartbeatsKeepALongJobOwned(t *testing.T) {
	client, pool := newClient(t)
	const lease = 600 * time.Millisecond
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(ctx context.Context, _ *pgconveyor.Job[blockArgs]) error {
		select {
		case <-time.After(4 * lease):
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	})
	id := mustEnqueue(t, client, blockArgs{}, nil)

	startWorker(t, pool, handlers, pgconveyor.WorkerConfig{Lease: lease})
	waitFor(t, 5*time.Second, "job to start", stateIs(t, pool, id, "running"))

	// Another worker keeps trying to claim while the job runs past its lease.
	deadline := time.Now().Add(3 * lease)
	for time.Now().Before(deadline) {
		var n int
		if err := pool.QueryRow(context.Background(),
			"SELECT count(*) FROM conveyor.claim('default', 'thief', 10, interval '1 minute')").Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Fatal("another worker claimed a job whose owner was heartbeating")
		}
		time.Sleep(50 * time.Millisecond)
	}

	waitFor(t, 5*time.Second, "job to succeed", stateIs(t, pool, id, "succeeded"))
	if got := getJobRow(t, pool, id); got.Attempt != 1 || len(got.Errors) != 0 {
		t.Fatalf("job = %+v, want success on the first attempt with no errors", got)
	}
}

// A handler observes ctx.Done() within one heartbeat interval after its
// worker loses the job.
func TestHandlerContextIsCancelledWhenTheJobIsLost(t *testing.T) {
	const (
		lease    = 900 * time.Millisecond
		interval = lease / 3
	)
	takeOver := map[string]func(ctx context.Context, tx pgx.Tx, id int64) error{
		"reclaimed by another worker": func(ctx context.Context, tx pgx.Tx, id int64) error {
			if _, err := tx.Exec(ctx, "UPDATE conveyor.jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1", id); err != nil {
				return err
			}
			var n int
			if err := tx.QueryRow(ctx, "SELECT count(*) FROM conveyor.claim('default', 'other', 1, interval '1 minute')").Scan(&n); err != nil {
				return err
			}
			if n != 1 {
				return fmt.Errorf("other worker claimed %d jobs, want 1", n)
			}
			return nil
		},
		"cancelled": func(ctx context.Context, tx pgx.Tx, id int64) error {
			var ok bool
			if err := tx.QueryRow(ctx, "SELECT conveyor.cancel($1)", id).Scan(&ok); err != nil {
				return err
			}
			if !ok {
				return errors.New("cancel returned false")
			}
			return nil
		},
	}

	for name, take := range takeOver {
		t.Run(name, func(t *testing.T) {
			client, pool := newClient(t)
			started := make(chan struct{})
			observed := make(chan error, 1)
			handlers := pgconveyor.NewHandlers()
			pgconveyor.AddHandler(handlers, func(ctx context.Context, _ *pgconveyor.Job[blockArgs]) error {
				close(started)
				<-ctx.Done()
				observed <- context.Cause(ctx)
				return ctx.Err()
			})
			id := mustEnqueue(t, client, blockArgs{}, nil)

			startWorker(t, pool, handlers, pgconveyor.WorkerConfig{Lease: lease})
			<-started

			tx, err := pool.Begin(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if err := take(context.Background(), tx, id); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(context.Background()); err != nil {
				t.Fatal(err)
			}
			lostAt := time.Now()

			select {
			case cause := <-observed:
				if waited := time.Since(lostAt); waited > interval+300*time.Millisecond {
					t.Fatalf("handler noticed after %v, want within one heartbeat (%v)", waited, interval)
				}
				if !errors.Is(cause, pgconveyor.ErrJobLost) {
					t.Fatalf("cause = %v, want ErrJobLost", cause)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("handler was never told it lost the job")
			}
		})
	}
}

// runningWorker is a worker whose Run the test stops and waits for itself.
type runningWorker struct {
	cancel context.CancelFunc
	done   chan struct{} // closed when Run returns
	err    error         // Run's result, set before done is closed
}

func (r *runningWorker) wait(t *testing.T) {
	t.Helper()
	<-r.done
	if r.err != nil {
		t.Fatalf("Run returned %v", r.err)
	}
}

func runWorker(t *testing.T, pool *pgxpool.Pool, handlers *pgconveyor.Handlers, cfg pgconveyor.WorkerConfig) *runningWorker {
	t.Helper()
	cfg.Logger = quietLogger
	w, err := pgconveyor.NewWorker(pool, handlers, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &runningWorker{cancel: cancel, done: make(chan struct{})}
	go func() {
		r.err = w.Run(ctx)
		close(r.done)
	}()
	t.Cleanup(func() {
		cancel()
		<-r.done
	})
	return r
}

func TestCompleteTxCommitsWithTheHandlersWrites(t *testing.T) {
	const lease = 600 * time.Millisecond
	client, pool := newClient(t)
	if _, err := pool.Exec(context.Background(), "CREATE TABLE results (job_id bigint, attempt int)"); err != nil {
		t.Fatal(err)
	}

	var lost atomic.Bool
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(ctx context.Context, job *pgconveyor.Job[echoArgs]) error {
		tx, err := pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, "INSERT INTO results VALUES ($1, $2)", job.ID, job.Attempt); err != nil {
			return err
		}
		if err := job.CompleteTx(ctx, tx); err != nil {
			return err
		}
		if job.Attempt == 1 {
			return pgconveyor.RetryIn(0, errors.New("rolls back the result and the completion"))
		}
		time.Sleep(lease + 200*time.Millisecond) // the row lock keeps the job
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		time.Sleep(lease + 200*time.Millisecond) // the job is finished, not lost
		lost.Store(ctx.Err() != nil)
		return nil
	})
	id := mustEnqueue(t, client, echoArgs{}, nil)

	stop := startWorker(t, pool, handlers, pgconveyor.WorkerConfig{Lease: lease, PollInterval: 50 * time.Millisecond})
	waitFor(t, 10*time.Second, "job to succeed", stateIs(t, pool, id, "succeeded"))
	stop()

	if lost.Load() {
		t.Error("the handler's context was cancelled after it completed the job")
	}
	rows, err := pool.Query(context.Background(), "SELECT attempt FROM results")
	if err != nil {
		t.Fatal(err)
	}
	attempts, err := pgx.CollectRows(rows, pgx.RowTo[int])
	if err != nil || !slices.Equal(attempts, []int{2}) {
		t.Fatalf("results of attempts %v (%v), want only attempt 2", attempts, err)
	}
	if got := getJobRow(t, pool, id); got.Attempt != 2 || len(got.Errors) != 1 {
		t.Fatalf("job = %+v, want success on attempt 2 after one recorded error", got)
	}
}

func TestCompleteTxRejectsALostJob(t *testing.T) {
	client, pool := newClient(t)
	result := make(chan error, 1)
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(ctx context.Context, job *pgconveyor.Job[echoArgs]) error {
		if _, err := pool.Exec(ctx, "SELECT conveyor.cancel($1)", job.ID); err != nil {
			return err
		}
		return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			err := job.CompleteTx(ctx, tx)
			result <- err
			return err
		})
	})
	id := mustEnqueue(t, client, echoArgs{}, nil)
	startWorker(t, pool, handlers, pgconveyor.WorkerConfig{})

	select {
	case err := <-result:
		if !errors.Is(err, pgconveyor.ErrJobLost) {
			t.Fatalf("CompleteTx = %v, want ErrJobLost", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the handler did not run")
	}
	if got := getJobRow(t, pool, id); got.State != "cancelled" {
		t.Fatalf("state = %s, want cancelled", got.State)
	}
}

func TestShutdownLetsRunningJobsFinish(t *testing.T) {
	client, pool := newClient(t)
	const lease = 300 * time.Millisecond
	started, release := make(chan struct{}), make(chan struct{})
	var cause atomic.Value
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(ctx context.Context, _ *pgconveyor.Job[blockArgs]) error {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
			cause.Store(context.Cause(ctx))
		}
		return nil
	})
	id := mustEnqueue(t, client, blockArgs{}, nil)

	worker := runWorker(t, pool, handlers, pgconveyor.WorkerConfig{
		Lease: lease, ShutdownTimeout: 10 * time.Second,
	})
	<-started
	worker.cancel()

	// Past several leases the job must still be running and owned:
	// heartbeats go on while the worker drains.
	time.Sleep(3 * lease)
	var owned bool
	if err := pool.QueryRow(context.Background(),
		"SELECT state = 'running' AND lease_expires_at > now() FROM conveyor.jobs WHERE id = $1", id,
	).Scan(&owned); err != nil {
		t.Fatal(err)
	}
	if !owned {
		t.Fatalf("job is not running under a live lease while the worker drains: %+v", getJobRow(t, pool, id))
	}
	select {
	case <-worker.done:
		t.Fatal("Run returned before the running job finished")
	default:
	}

	close(release)
	worker.wait(t)
	if c := cause.Load(); c != nil {
		t.Fatalf("handler context was cancelled with %v", c)
	}
	if got := getJobRow(t, pool, id); got.State != "succeeded" || got.Attempt != 1 {
		t.Fatalf("job = %+v, want succeeded on attempt 1", got)
	}
}

func TestShutdownStopsClaiming(t *testing.T) {
	client, pool := newClient(t)
	started, release := make(chan struct{}), make(chan struct{})
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(ctx context.Context, _ *pgconveyor.Job[blockArgs]) error {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	})
	var ran atomic.Int32
	pgconveyor.AddHandler(handlers, func(context.Context, *pgconveyor.Job[echoArgs]) error {
		ran.Add(1)
		return nil
	})
	mustEnqueue(t, client, blockArgs{}, nil)

	worker := runWorker(t, pool, handlers, pgconveyor.WorkerConfig{
		Concurrency: 4, PollInterval: 20 * time.Millisecond,
	})
	<-started
	worker.cancel()
	id := mustEnqueue(t, client, echoArgs{N: 1}, nil)
	time.Sleep(200 * time.Millisecond)
	close(release)
	worker.wait(t)

	if ran.Load() != 0 {
		t.Fatal("a job enqueued after cancellation was run")
	}
	if got := getJobRow(t, pool, id); got.State != "available" {
		t.Fatalf("job enqueued after cancellation is %q, want available", got.State)
	}
}

func TestShutdownTimeoutInterruptsJobs(t *testing.T) {
	client, pool := newClient(t)
	started := make(chan struct{})
	observed := make(chan error, 1)
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(ctx context.Context, _ *pgconveyor.Job[blockArgs]) error {
		close(started)
		<-ctx.Done()
		observed <- context.Cause(ctx)
		return ctx.Err()
	})
	id := mustEnqueue(t, client, blockArgs{}, nil)

	const timeout = 200 * time.Millisecond
	worker := runWorker(t, pool, handlers, pgconveyor.WorkerConfig{ShutdownTimeout: timeout})
	<-started
	cancelledAt := time.Now()
	worker.cancel()
	worker.wait(t)

	if elapsed := time.Since(cancelledAt); elapsed < timeout {
		t.Fatalf("Run returned after %v, before the %v shutdown timeout", elapsed, timeout)
	}
	if cause := <-observed; !errors.Is(cause, pgconveyor.ErrWorkerStopped) {
		t.Fatalf("cause = %v, want ErrWorkerStopped", cause)
	}
	// The interrupted attempt is not recorded as a failure; the lease expires.
	if got := getJobRow(t, pool, id); got.State != "running" || len(got.Errors) != 0 {
		t.Fatalf("job = %+v, want still running with no errors", got)
	}
}

func TestShutdownWithoutRunningJobsIsImmediate(t *testing.T) {
	_, pool := newClient(t)
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(context.Context, *pgconveyor.Job[echoArgs]) error { return nil })

	worker := runWorker(t, pool, handlers, pgconveyor.WorkerConfig{ShutdownTimeout: time.Minute})
	time.Sleep(100 * time.Millisecond)
	cancelledAt := time.Now()
	worker.cancel()
	worker.wait(t)
	if elapsed := time.Since(cancelledAt); elapsed > 5*time.Second {
		t.Fatalf("an idle worker took %v to stop", elapsed)
	}
}

func TestNewWorkerValidatesConfig(t *testing.T) {
	_, pool := newClient(t)
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(context.Context, *pgconveyor.Job[echoArgs]) error { return nil })

	for name, cfg := range map[string]pgconveyor.WorkerConfig{
		"invalid queue":         {Queue: "Bad Queue"},
		"negative concurrency":  {Concurrency: -1},
		"negative shutdown":     {ShutdownTimeout: -time.Second},
		"batch size above 1000": {BatchSize: 1001},
		"lease below 300ms":     {Lease: 100 * time.Millisecond},
		"negative poll":         {PollInterval: -time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := pgconveyor.NewWorker(pool, handlers, cfg); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
	if _, err := pgconveyor.NewWorker(pool, pgconveyor.NewHandlers(), pgconveyor.WorkerConfig{}); err == nil {
		t.Fatal("expected an error without handlers")
	}
}

func TestAddHandlerPanicsOnDuplicateKind(t *testing.T) {
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(context.Context, *pgconveyor.Job[echoArgs]) error { return nil })
	defer func() {
		if r := recover(); r == nil || !strings.Contains(fmt.Sprint(r), "test.echo") {
			t.Fatalf("recover() = %v, want a panic naming the kind", r)
		}
	}()
	pgconveyor.AddHandler(handlers, func(context.Context, *pgconveyor.Job[echoArgs]) error { return nil })
}
