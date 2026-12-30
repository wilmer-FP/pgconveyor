package pgconveyor

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Job is a claimed job passed to a handler.
type Job[T JobArgs] struct {
	ID          int64
	Kind        string
	Args        T
	Priority    int16
	Attempt     int
	MaxAttempts int

	completion *completion
}

// CompleteTx marks the job succeeded in tx, which the handler then commits:
// results written with tx and the completion take effect together, or neither
// does and the job is retried. It returns an error wrapping ErrJobLost when
// this attempt no longer owns the job; the handler must then roll tx back.
//
// Call it last, right before committing: the lease is not renewed afterwards.
func (j *Job[T]) CompleteTx(ctx context.Context, tx pgx.Tx) error {
	// A heartbeat would wait for the row lock that tx is about to take.
	j.completion.set(true)
	var owned bool
	err := tx.QueryRow(ctx, "SELECT conveyor.complete($1, $2)", j.ID, j.Attempt).Scan(&owned)
	if err == nil && !owned {
		err = ErrJobLost
	}
	if err != nil {
		j.completion.set(false)
		return fmt.Errorf("pgconveyor: complete job %d: %w", j.ID, err)
	}
	return nil
}

// completion records whether the handler completed the job itself. Its mutex
// is held during each heartbeat, so that none is in flight once set returns.
// A nil completion, as in a Job built by a handler's unit test, does nothing.
type completion struct {
	mu   sync.Mutex
	done bool
}

func (c *completion) set(done bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.done = done
}

func (c *completion) isDone() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.done
}

// Handler processes one job. Returning nil completes it; an error fails the
// attempt and schedules a retry with backoff, unless it is Cancel or RetryIn.
// ctx is cancelled when the worker loses the job or shuts down; see
// ErrJobLost and ErrWorkerStopped.
type Handler[T JobArgs] func(ctx context.Context, job *Job[T]) error

// rawJob is a claimed job before its arguments are decoded.
type rawJob struct {
	id          int64
	kind        string
	args        []byte
	priority    int16
	attempt     int32
	maxAttempts int32
	completion  *completion
}

type rawHandler func(ctx context.Context, job rawJob) error

// Handlers maps job kinds to handlers. Register them with AddHandler before
// starting a worker.
type Handlers struct {
	byKind map[string]rawHandler
}

// NewHandlers returns an empty handler registry.
func NewHandlers() *Handlers {
	return &Handlers{byKind: map[string]rawHandler{}}
}

// AddHandler registers fn for the kind of T. T must be a non-pointer type
// whose Kind method works on its zero value. Registering a kind twice
// panics, like registering a pattern twice on an http.ServeMux.
func AddHandler[T JobArgs](h *Handlers, fn Handler[T]) {
	var zero T
	kind := zero.Kind()
	if _, exists := h.byKind[kind]; exists {
		panic(fmt.Sprintf("pgconveyor: handler for kind %q registered twice", kind))
	}
	h.byKind[kind] = func(ctx context.Context, raw rawJob) error {
		job := &Job[T]{
			ID:          raw.id,
			Kind:        raw.kind,
			Priority:    raw.priority,
			Attempt:     int(raw.attempt),
			MaxAttempts: int(raw.maxAttempts),
			completion:  raw.completion,
		}
		if err := json.Unmarshal(raw.args, &job.Args); err != nil {
			return Cancel(fmt.Errorf("decode args of %s: %w", kind, err))
		}
		return fn(ctx, job)
	}
}

// WorkerConfig configures a Worker. Zero fields take the documented defaults.
//
// A worker keeps one pool connection for LISTEN and briefly uses others to
// claim, heartbeat and record results, so the pool should allow at least
// Concurrency + 2 connections.
type WorkerConfig struct {
	// Queue to work on. Default "default".
	Queue string
	// Concurrency is the maximum number of jobs run at once. Default 10.
	Concurrency int
	// BatchSize is the maximum number of jobs claimed per query.
	// Default: Concurrency, capped at 100.
	BatchSize int
	// Lease is how long a claimed job stays owned without a heartbeat.
	// Heartbeats are sent every Lease/3. Default 30s, minimum 300ms.
	Lease time.Duration
	// PollInterval bounds how long an idle worker waits before claiming
	// again when no notification arrives. Default 1s.
	PollInterval time.Duration
	// ShutdownTimeout is how long Run lets running jobs finish after its
	// context is cancelled before it interrupts them. Default 10s.
	ShutdownTimeout time.Duration
	// WorkerID identifies this worker in conveyor.jobs.worker_id.
	// Default: host name, process id and a random suffix.
	WorkerID string
	// Logger receives operational logs. Every record about a job has the
	// attributes queue, worker_id, job_id, kind and attempt.
	// Default slog.Default().
	Logger *slog.Logger
	// OnAttempt, if set, is called after each attempt, once its result has
	// been recorded. It is called by several goroutines at once, and a slow
	// call takes up one of the Concurrency slots. Package metrics provides one
	// for Prometheus.
	OnAttempt func(Attempt)
}

// Worker claims and runs the jobs of one queue.
type Worker struct {
	pool     *pgxpool.Pool
	handlers map[string]rawHandler
	cfg      WorkerConfig
	log      *slog.Logger
}

// NewWorker validates cfg and returns a worker. handlers must not be
// modified afterwards.
func NewWorker(pool *pgxpool.Pool, handlers *Handlers, cfg WorkerConfig) (*Worker, error) {
	if cfg.Queue == "" {
		cfg.Queue = DefaultQueue
	}
	if !queueName.MatchString(cfg.Queue) {
		return nil, fmt.Errorf("pgconveyor: invalid queue %q", cfg.Queue)
	}
	if cfg.Concurrency == 0 {
		cfg.Concurrency = 10
	}
	if cfg.BatchSize == 0 {
		cfg.BatchSize = min(cfg.Concurrency, 100)
	}
	if cfg.Lease == 0 {
		cfg.Lease = 30 * time.Second
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = time.Second
	}
	if cfg.ShutdownTimeout == 0 {
		cfg.ShutdownTimeout = 10 * time.Second
	}
	switch {
	case cfg.Concurrency < 1:
		return nil, fmt.Errorf("pgconveyor: concurrency must be positive, got %d", cfg.Concurrency)
	case cfg.BatchSize < 1 || cfg.BatchSize > 1000:
		return nil, fmt.Errorf("pgconveyor: batch size must be between 1 and 1000, got %d", cfg.BatchSize)
	case cfg.Lease < 300*time.Millisecond:
		return nil, fmt.Errorf("pgconveyor: lease must be at least 300ms, got %v", cfg.Lease)
	case cfg.PollInterval < 0:
		return nil, fmt.Errorf("pgconveyor: poll interval must not be negative, got %v", cfg.PollInterval)
	case cfg.ShutdownTimeout < 0:
		return nil, fmt.Errorf("pgconveyor: shutdown timeout must not be negative, got %v", cfg.ShutdownTimeout)
	case handlers == nil || len(handlers.byKind) == 0:
		return nil, errors.New("pgconveyor: no handlers registered")
	}
	if cfg.WorkerID == "" {
		cfg.WorkerID = defaultWorkerID()
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Worker{
		pool:     pool,
		handlers: handlers.byKind,
		cfg:      cfg,
		log:      cfg.Logger.With("queue", cfg.Queue, "worker_id", cfg.WorkerID),
	}, nil
}

func defaultWorkerID() string {
	host, err := os.Hostname()
	if err != nil {
		host = "unknown"
	}
	suffix := make([]byte, 3)
	_, _ = rand.Read(suffix)
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(suffix))
}

// Run claims and runs jobs until ctx is cancelled, then shuts down: it stops
// claiming and lets running jobs finish, still renewing their leases, for up
// to ShutdownTimeout. When the timeout passes it cancels the context of the
// remaining handlers with ErrWorkerStopped. Run returns nil once every
// handler has returned, so a handler that ignores its context delays it.
// Interrupted jobs stay running in the database until their leases expire
// and another worker reclaims them.
func (w *Worker) Run(ctx context.Context) error {
	jobsCtx, stopJobs := context.WithCancelCause(context.WithoutCancel(ctx))
	defer stopJobs(ErrWorkerStopped)

	wake := make(chan struct{}, 1)
	var listenerDone sync.WaitGroup
	listenerDone.Go(func() { w.listen(ctx, wake) })

	slots := make(chan struct{}, w.cfg.Concurrency)
	var running sync.WaitGroup

	for ctx.Err() == nil {
		free := cap(slots) - len(slots)
		if free == 0 {
			select {
			case slots <- struct{}{}: // wait for one slot, then give it back
				<-slots
			case <-ctx.Done():
			}
			continue
		}

		jobs, err := w.claim(ctx, min(free, w.cfg.BatchSize))
		if err != nil {
			if ctx.Err() == nil {
				w.log.Error("claim failed", "error", err)
				w.sleep(ctx, wake)
			}
			continue
		}
		for _, job := range jobs {
			slots <- struct{}{}
			running.Go(func() {
				defer func() { <-slots }()
				w.runJob(jobsCtx, job)
			})
		}
		if len(jobs) == 0 {
			w.sleep(ctx, wake)
		}
	}

	w.drain(&running, len(slots), stopJobs)
	listenerDone.Wait()
	return nil
}

// drain waits for running jobs to return, interrupting them with
// ErrWorkerStopped when ShutdownTimeout passes first.
func (w *Worker) drain(running *sync.WaitGroup, inFlight int, stopJobs context.CancelCauseFunc) {
	done := make(chan struct{})
	go func() {
		running.Wait()
		close(done)
	}()
	if inFlight > 0 {
		w.log.Info("shutting down; waiting for running jobs", "jobs", inFlight, "timeout_seconds", w.cfg.ShutdownTimeout.Seconds())
	}

	timer := time.NewTimer(w.cfg.ShutdownTimeout)
	defer timer.Stop()
	select {
	case <-done:
		return
	case <-timer.C:
	}
	w.log.Warn("shutdown timeout reached; interrupting running jobs")
	stopJobs(ErrWorkerStopped)
	<-done
}

// sleep waits for a notification, the poll interval or cancellation.
func (w *Worker) sleep(ctx context.Context, wake <-chan struct{}) {
	timer := time.NewTimer(w.cfg.PollInterval)
	defer timer.Stop()
	select {
	case <-wake:
	case <-timer.C:
	case <-ctx.Done():
	}
}

// listen holds one connection with LISTEN on the queue's channel and turns
// notifications into wake-ups. Polling covers the time it is disconnected.
func (w *Worker) listen(ctx context.Context, wake chan<- struct{}) {
	channel := pgx.Identifier{"conveyor_" + w.cfg.Queue}.Sanitize()
	for ctx.Err() == nil {
		err := func() error {
			pooled, err := w.pool.Acquire(ctx)
			if err != nil {
				return err
			}
			// A connection in LISTEN state must not go back to the pool.
			conn := pooled.Hijack()
			defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()

			if _, err := conn.Exec(ctx, "LISTEN "+channel); err != nil {
				return err
			}
			for {
				if _, err := conn.WaitForNotification(ctx); err != nil {
					return err
				}
				select {
				case wake <- struct{}{}:
				default:
				}
			}
		}()
		if ctx.Err() != nil {
			return
		}
		w.log.Warn("listener disconnected; relying on polling until it reconnects", "error", err)
		select {
		case <-time.After(w.cfg.PollInterval):
		case <-ctx.Done():
		}
	}
}

func (w *Worker) claim(ctx context.Context, n int) ([]rawJob, error) {
	rows, err := w.pool.Query(ctx,
		"SELECT id, kind, args, priority, attempt, max_attempts FROM conveyor.claim($1, $2, $3, $4)",
		w.cfg.Queue, w.cfg.WorkerID, n, w.cfg.Lease)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (rawJob, error) {
		j := rawJob{completion: &completion{}}
		err := row.Scan(&j.id, &j.kind, &j.args, &j.priority, &j.attempt, &j.maxAttempts)
		return j, err
	})
}

func (w *Worker) runJob(jobsCtx context.Context, job rawJob) {
	log := w.log.With("job_id", job.id, "kind", job.kind, "attempt", job.attempt)
	ctx, cancel := context.WithCancelCause(jobsCtx)
	defer cancel(nil)

	var heartbeats sync.WaitGroup
	stopHeartbeats := make(chan struct{})
	heartbeats.Go(func() { w.heartbeat(ctx, cancel, job, stopHeartbeats, log) })

	started := time.Now()
	err := w.handle(ctx, job)
	duration := time.Since(started)

	close(stopHeartbeats)
	heartbeats.Wait()

	outcome := w.finish(ctx, job, err, log.With("duration_seconds", duration.Seconds()))
	if w.cfg.OnAttempt != nil {
		w.cfg.OnAttempt(Attempt{
			JobID:    job.id,
			Queue:    w.cfg.Queue,
			Kind:     job.kind,
			Number:   int(job.attempt),
			Outcome:  outcome,
			Duration: duration,
			Err:      err,
		})
	}
}

// finish decides what the handler's result means and records it.
func (w *Worker) finish(ctx context.Context, job rawJob, err error, log *slog.Logger) Outcome {
	// A failure after the job was lost or the worker stopped is usually the
	// interruption itself: recording it would spend a retry, or discard a
	// job on its last attempt. The job is left to fencing or lease expiry.
	// A success is always recorded; fencing rejects it if the job was lost.
	if cause := context.Cause(ctx); err != nil && cause != nil {
		log.Info("job interrupted", "cause", cause, "handler_error", err)
		if errors.Is(cause, ErrJobLost) {
			return OutcomeLost
		}
		return OutcomeInterrupted
	}
	if err == nil && job.completion.isDone() { // recorded by the handler's transaction
		log.Debug("job succeeded")
		return OutcomeSucceeded
	}
	return w.record(job, err, log)
}

// handle runs the handler, turning a panic into an error.
func (w *Worker) handle(ctx context.Context, job rawJob) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v\n%s", r, debug.Stack())
		}
	}()
	h, ok := w.handlers[job.kind]
	if !ok {
		return fmt.Errorf("%w for kind %q", ErrNoHandler, job.kind)
	}
	return h(ctx, job)
}

// heartbeat renews the lease every Lease/3 until stop is closed. It cancels
// the job with ErrJobLost when the database says the attempt is no longer
// running, or when no heartbeat has succeeded for a whole lease.
func (w *Worker) heartbeat(ctx context.Context, cancel context.CancelCauseFunc, job rawJob, stop <-chan struct{}, log *slog.Logger) {
	interval := w.cfg.Lease / 3
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	lastRenewed := time.Now()

	for {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		owned, err := w.renewLease(ctx, job, interval)

		switch {
		case err == nil && owned:
			lastRenewed = time.Now()
		case err == nil:
			cancel(ErrJobLost)
			return
		case ctx.Err() != nil:
			return
		default:
			log.Warn("heartbeat failed", "error", err)
			if time.Since(lastRenewed) >= w.cfg.Lease {
				cancel(ErrJobLost)
				return
			}
		}
	}
}

// renewLease reports whether the attempt still owns the job. It does not ask
// the database once the handler has completed the job.
func (w *Worker) renewLease(ctx context.Context, job rawJob, timeout time.Duration) (owned bool, err error) {
	job.completion.mu.Lock()
	defer job.completion.mu.Unlock()
	if job.completion.done {
		return true, nil
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	err = w.pool.QueryRow(ctx, "SELECT conveyor.heartbeat($1, $2, $3)",
		job.id, job.attempt, w.cfg.Lease).Scan(&owned)
	return owned, err
}

// record stores the handler's result. It runs after the handler returned,
// so it uses its own context.
func (w *Worker) record(job rawJob, handlerErr error, log *slog.Logger) Outcome {
	ctx, cancel := context.WithTimeout(context.Background(), w.cfg.Lease)
	defer cancel()

	if handlerErr == nil {
		var ok bool
		if err := w.pool.QueryRow(ctx, "SELECT conveyor.complete($1, $2)", job.id, job.attempt).Scan(&ok); err != nil {
			log.Error("complete failed", "error", err)
			return OutcomeLost
		}
		if !ok {
			log.Warn("job lost before it could be completed")
			return OutcomeLost
		}
		log.Debug("job succeeded")
		return OutcomeSucceeded
	}

	var (
		retryIn = defaultBackoff(int(job.attempt))
		discard bool
		ri      *retryInError
		ce      *cancelError
	)
	switch {
	case errors.As(handlerErr, &ce):
		discard = true
	case errors.As(handlerErr, &ri):
		retryIn = ri.delay
	}

	var state *string
	err := w.pool.QueryRow(ctx, "SELECT conveyor.fail($1, $2, $3, $4, $5)::text",
		job.id, job.attempt, storableText(handlerErr.Error()), retryIn, discard).Scan(&state)
	switch {
	case err != nil:
		log.Error("fail failed", "error", err, "handler_error", handlerErr)
		return OutcomeLost
	case state == nil:
		log.Warn("job lost before its failure could be recorded", "handler_error", handlerErr)
		return OutcomeLost
	case *state == "discarded":
		log.Warn("job failed and was discarded", "error", handlerErr)
		return OutcomeDiscarded
	default:
		log.Warn("job failed and will be retried", "error", handlerErr, "retry_in_seconds", retryIn.Seconds())
		return OutcomeRetried
	}
}

// storableText replaces what a PostgreSQL text value cannot hold: NUL bytes
// and invalid UTF-8.
func storableText(s string) string {
	return strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", "\uFFFD"), "\uFFFD")
}
