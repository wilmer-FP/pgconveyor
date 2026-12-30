package pgconveyor_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wilmer-FP/pgconveyor"
)

// attemptLog collects what a worker reports.
type attemptLog struct {
	mu       sync.Mutex
	attempts []pgconveyor.Attempt
}

func (l *attemptLog) add(a pgconveyor.Attempt) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.attempts = append(l.attempts, a)
}

func (l *attemptLog) all() []pgconveyor.Attempt {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]pgconveyor.Attempt(nil), l.attempts...)
}

func (l *attemptLog) waitForOne(t *testing.T) pgconveyor.Attempt {
	t.Helper()
	waitFor(t, 10*time.Second, "an attempt to be reported", func() bool { return len(l.all()) > 0 })
	attempts := l.all()
	if len(attempts) != 1 {
		t.Fatalf("%d attempts reported, want 1: %+v", len(attempts), attempts)
	}
	return attempts[0]
}

func TestOnAttemptReportsTheOutcome(t *testing.T) {
	boom := errors.New("boom")
	tests := []struct {
		name    string
		opts    *pgconveyor.EnqueueOpts
		cancel  bool
		result  error
		outcome pgconveyor.Outcome
		state   string
	}{
		{"success", nil, false, nil, pgconveyor.OutcomeSucceeded, "succeeded"},
		{"failure with attempts left", nil, false, boom, pgconveyor.OutcomeRetried, "available"},
		{"failure of the last attempt", &pgconveyor.EnqueueOpts{MaxAttempts: 1}, false, boom, pgconveyor.OutcomeDiscarded, "discarded"},
		{"cancel by the handler", nil, false, pgconveyor.Cancel(boom), pgconveyor.OutcomeDiscarded, "discarded"},
		{"success of a cancelled job", nil, true, nil, pgconveyor.OutcomeLost, "cancelled"},
		{"failure of a cancelled job", nil, true, boom, pgconveyor.OutcomeLost, "cancelled"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, pool := newClient(t)
			handlers := pgconveyor.NewHandlers()
			pgconveyor.AddHandler(handlers, func(ctx context.Context, job *pgconveyor.Job[echoArgs]) error {
				if tt.cancel {
					_, _ = pool.Exec(ctx, "SELECT conveyor.cancel($1)", job.ID)
				}
				time.Sleep(20 * time.Millisecond)
				return tt.result
			})
			id := mustEnqueue(t, client, echoArgs{}, tt.opts)
			var log attemptLog
			startWorker(t, pool, handlers, pgconveyor.WorkerConfig{OnAttempt: func(a pgconveyor.Attempt) {
				if state := getJobRow(t, pool, id).State; state != tt.state {
					t.Errorf("reported while the job was %s, want its result recorded: %s", state, tt.state)
				}
				log.add(a)
			}})

			got := log.waitForOne(t)
			if got.JobID != id || got.Queue != "default" || got.Kind != "test.echo" || got.Number != 1 {
				t.Errorf("attempt = %+v", got)
			}
			if got.Outcome != tt.outcome || !errors.Is(got.Err, tt.result) {
				t.Errorf("outcome = %s with error %v, want %s with %v", got.Outcome, got.Err, tt.outcome, tt.result)
			}
			if got.Duration < 20*time.Millisecond || got.Duration > 5*time.Second {
				t.Errorf("duration = %v, want at least the 20ms the handler slept", got.Duration)
			}
		})
	}
}

func TestOnAttemptReportsJobsWithoutHandler(t *testing.T) {
	client, pool := newClient(t)
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(context.Context, *pgconveyor.Job[echoArgs]) error { return nil })
	mustEnqueue(t, client, blockArgs{}, nil)
	var log attemptLog
	startWorker(t, pool, handlers, pgconveyor.WorkerConfig{OnAttempt: log.add})

	if got := log.waitForOne(t); got.Outcome != pgconveyor.OutcomeRetried || !errors.Is(got.Err, pgconveyor.ErrNoHandler) {
		t.Fatalf("attempt = %+v, want a retry with ErrNoHandler", got)
	}
}

func TestOnAttemptTellsInterruptedFromLost(t *testing.T) {
	waitForInterruption := func(started chan<- struct{}) *pgconveyor.Handlers {
		handlers := pgconveyor.NewHandlers()
		pgconveyor.AddHandler(handlers, func(ctx context.Context, _ *pgconveyor.Job[blockArgs]) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		})
		return handlers
	}

	t.Run("the worker stops", func(t *testing.T) {
		client, pool := newClient(t)
		mustEnqueue(t, client, blockArgs{}, nil)
		var log attemptLog
		started := make(chan struct{})
		worker := runWorker(t, pool, waitForInterruption(started),
			pgconveyor.WorkerConfig{ShutdownTimeout: 50 * time.Millisecond, OnAttempt: log.add})
		<-started
		worker.cancel()
		worker.wait(t)
		// Reported before Run returns, so that a last scrape can include it.
		if got := log.all(); len(got) != 1 || got[0].Outcome != pgconveyor.OutcomeInterrupted {
			t.Fatalf("attempts = %+v, want one interrupted", got)
		}
	})

	t.Run("the job is cancelled", func(t *testing.T) {
		client, pool := newClient(t)
		id := mustEnqueue(t, client, blockArgs{}, nil)
		var log attemptLog
		started := make(chan struct{})
		startWorker(t, pool, waitForInterruption(started),
			pgconveyor.WorkerConfig{Lease: 300 * time.Millisecond, OnAttempt: log.add})
		<-started
		if _, err := pool.Exec(context.Background(), "SELECT conveyor.cancel($1)", id); err != nil {
			t.Fatal(err)
		}
		if got := log.waitForOne(t); got.Outcome != pgconveyor.OutcomeLost {
			t.Fatalf("attempt = %+v, want lost", got)
		}
	})
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestLogsAboutAJobSayWhichOne(t *testing.T) {
	client, pool := newClient(t)
	handlers := pgconveyor.NewHandlers()
	pgconveyor.AddHandler(handlers, func(_ context.Context, job *pgconveyor.Job[echoArgs]) error {
		if job.Args.N == 0 {
			return errors.New("boom")
		}
		return nil
	})
	var logs syncBuffer
	startWorker(t, pool, handlers, pgconveyor.WorkerConfig{
		WorkerID: "worker-1",
		Logger:   slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	for n, message := range []string{"job failed and will be retried", "job succeeded"} {
		id := mustEnqueue(t, client, echoArgs{N: n}, nil)
		waitFor(t, 10*time.Second, message, func() bool { return strings.Contains(logs.String(), message) })

		for line := range strings.Lines(logs.String()) {
			var record map[string]any
			if err := json.Unmarshal([]byte(line), &record); err != nil {
				t.Fatalf("not JSON: %s", line)
			}
			if record["msg"] != message {
				continue
			}
			want := map[string]any{
				"queue": "default", "worker_id": "worker-1", "job_id": float64(id), "kind": "test.echo", "attempt": float64(1),
			}
			for key, value := range want {
				if record[key] != value {
					t.Errorf("%s = %v, want %v in %s", key, record[key], value, line)
				}
			}
			if seconds, ok := record["duration_seconds"].(float64); !ok || seconds > 5 {
				t.Errorf("duration_seconds = %v in %s", record["duration_seconds"], line)
			}
		}
	}
}
