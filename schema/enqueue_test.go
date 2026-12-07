package schema_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/wilmer-FP/pgconveyor/internal/pgtest"
)

type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type enqueueParams struct {
	Queue          string
	Kind           string
	Args           map[string]any
	RunAt          *time.Time
	Priority       *int16
	MaxAttempts    *int32
	IdempotencyKey *string
}

func enqueue(ctx context.Context, q querier, p enqueueParams) (int64, error) {
	var id int64
	err := q.QueryRow(ctx, `SELECT conveyor.enqueue(
		queue => $1, kind => $2, args => $3, run_at => $4,
		priority => $5, max_attempts => $6, idempotency_key => $7)`,
		p.Queue, p.Kind, p.Args, p.RunAt, p.Priority, p.MaxAttempts, p.IdempotencyKey,
	).Scan(&id)
	return id, err
}

func mustEnqueue(t *testing.T, q querier, p enqueueParams) int64 {
	t.Helper()
	id, err := enqueue(context.Background(), q, p)
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	return id
}

func ptr[T any](v T) *T { return &v }

func TestEnqueueAppliesDefaults(t *testing.T) {
	_, conn := migratedDatabase(t)

	id := mustEnqueue(t, conn, enqueueParams{Queue: "analysis", Kind: "dermai.analyze_image"})

	got := getJob(t, conn, id)
	if got.State != "available" || got.Priority != 0 || got.Attempt != 0 || got.MaxAttempts != 5 ||
		len(got.Args) != 0 || got.IdempotencyKey != nil {
		t.Fatalf("unexpected defaults: %+v", got)
	}
}

func TestEnqueueStoresGivenValues(t *testing.T) {
	_, conn := migratedDatabase(t)

	id := mustEnqueue(t, conn, enqueueParams{
		Queue:          "analysis",
		Kind:           "dermai.analyze_image",
		Args:           map[string]any{"image_id": "abc"},
		Priority:       ptr[int16](7),
		MaxAttempts:    ptr[int32](2),
		IdempotencyKey: ptr("image-abc"),
	})

	got := getJob(t, conn, id)
	if got.Args["image_id"] != "abc" || got.Priority != 7 || got.MaxAttempts != 2 ||
		got.IdempotencyKey == nil || *got.IdempotencyKey != "image-abc" {
		t.Fatalf("unexpected job: %+v", got)
	}
}

func TestEnqueueRejectsInvalidInput(t *testing.T) {
	_, conn := migratedDatabase(t)

	_, err := enqueue(context.Background(), conn, enqueueParams{Queue: "Not Valid", Kind: "k"})
	assertConstraint(t, err, "jobs_queue_format")

	_, err = enqueue(context.Background(), conn, enqueueParams{Queue: "q", Kind: "k", MaxAttempts: ptr[int32](0)})
	assertConstraint(t, err, "jobs_max_attempts_positive")
}

// G2: a job enqueued in a rolled-back transaction never runs, and no worker
// is woken for it.
func TestEnqueueInRolledBackTransactionLeavesNoJobAndNoNotification(t *testing.T) {
	ctx := context.Background()
	url, conn := migratedDatabase(t)
	listener := listen(t, url, "conveyor_analysis")

	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mustEnqueue(t, tx, enqueueParams{Queue: "analysis", Kind: "k"})
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	if n := countJobs(t, conn); n != 0 {
		t.Fatalf("%d jobs after rollback, want 0", n)
	}
	if n := notifications(t, listener, 300*time.Millisecond); n != 0 {
		t.Fatalf("%d notifications after rollback, want 0", n)
	}
}

func TestEnqueueNotifiesOncePerCommittedTransaction(t *testing.T) {
	ctx := context.Background()
	url, conn := migratedDatabase(t)
	listener := listen(t, url, "conveyor_analysis")

	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		mustEnqueue(t, tx, enqueueParams{Queue: "analysis", Kind: "k"})
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	if n := notifications(t, listener, 500*time.Millisecond); n != 1 {
		t.Fatalf("%d notifications for one transaction, want 1", n)
	}
}

func TestEnqueueDoesNotNotifyForScheduledJobs(t *testing.T) {
	url, conn := migratedDatabase(t)
	listener := listen(t, url, "conveyor_analysis")

	mustEnqueue(t, conn, enqueueParams{Queue: "analysis", Kind: "k", RunAt: ptr(time.Now().Add(time.Hour))})

	if n := notifications(t, listener, 300*time.Millisecond); n != 0 {
		t.Fatalf("%d notifications for a scheduled job, want 0", n)
	}
}

func TestEnqueueIdempotencyKey(t *testing.T) {
	ctx := context.Background()
	_, conn := migratedDatabase(t)
	params := enqueueParams{Queue: "analysis", Kind: "k", IdempotencyKey: ptr("image-1")}

	first := mustEnqueue(t, conn, params)
	if again := mustEnqueue(t, conn, params); again != first {
		t.Fatalf("same key returned %d, want %d", again, first)
	}
	if other := mustEnqueue(t, conn, enqueueParams{Queue: "other", Kind: "k", IdempotencyKey: ptr("image-1")}); other == first {
		t.Fatal("same key in another queue returned the same job")
	}

	if _, err := conn.Exec(ctx, "UPDATE conveyor.jobs SET state = 'succeeded', finished_at = now() WHERE id = $1", first); err != nil {
		t.Fatal(err)
	}
	if after := mustEnqueue(t, conn, params); after == first {
		t.Fatal("a finished job still holds its idempotency key")
	}
}

// G6: unfinished jobs with the same idempotency key are not duplicated, even
// when many producers enqueue at the same time.
func TestEnqueueConcurrentSameKeyCreatesOneJob(t *testing.T) {
	ctx := context.Background()
	url, conn := migratedDatabase(t)

	const producers = 16
	conns := make([]*pgx.Conn, producers)
	for i := range conns {
		conns[i] = pgtest.Connect(t, url)
	}

	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		ids   = map[int64]int{}
		errs  []error
		start = make(chan struct{})
	)
	for _, c := range conns {
		wg.Go(func() {
			<-start
			id, err := inTx(ctx, c, func(tx pgx.Tx) (int64, error) {
				id, err := enqueue(ctx, tx, enqueueParams{Queue: "analysis", Kind: "k", IdempotencyKey: ptr("image-1")})
				time.Sleep(20 * time.Millisecond) // keep the key held while others arrive
				return id, err
			})
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			ids[id]++
		})
	}
	close(start)
	wg.Wait()

	if len(errs) > 0 {
		t.Fatalf("errors: %v", errs)
	}
	if len(ids) != 1 {
		t.Fatalf("producers got %d distinct ids, want 1: %v", len(ids), ids)
	}
	if n := countJobs(t, conn); n != 1 {
		t.Fatalf("%d jobs, want 1", n)
	}
}

func TestEnqueueWaitsForUncommittedKeyHolder(t *testing.T) {
	for _, commit := range []bool{true, false} {
		name := map[bool]string{true: "holder commits", false: "holder rolls back"}[commit]
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			url, conn := migratedDatabase(t)
			params := enqueueParams{Queue: "analysis", Kind: "k", IdempotencyKey: ptr("image-1")}

			holder, err := conn.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			held := mustEnqueue(t, holder, params)

			other := pgtest.Connect(t, url)
			type result struct {
				id  int64
				err error
			}
			done := make(chan result, 1)
			go func() {
				id, err := enqueue(ctx, other, params)
				done <- result{id, err}
			}()

			select {
			case r := <-done:
				t.Fatalf("second enqueue returned %+v before the holder finished", r)
			case <-time.After(300 * time.Millisecond):
			}

			if commit {
				err = holder.Commit(ctx)
			} else {
				err = holder.Rollback(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}

			r := <-done
			if r.err != nil {
				t.Fatal(r.err)
			}
			if commit && r.id != held {
				t.Fatalf("got %d, want the holder's job %d", r.id, held)
			}
			if !commit && r.id == held {
				t.Fatal("got the rolled-back job's id")
			}
			if n := countJobs(t, conn); n != 1 {
				t.Fatalf("%d jobs, want 1", n)
			}
		})
	}
}

func TestEnqueueUnderRepeatableReadReportsSerializationFailure(t *testing.T) {
	ctx := context.Background()
	url, conn := migratedDatabase(t)
	params := enqueueParams{Queue: "analysis", Kind: "k", IdempotencyKey: ptr("image-1")}

	other := pgtest.Connect(t, url)
	tx, err := other.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "SELECT 1"); err != nil { // takes the snapshot
		t.Fatal(err)
	}

	mustEnqueue(t, conn, params) // committed after the snapshot

	_, err = enqueue(ctx, tx, params)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "40001" {
		t.Fatalf("err = %v, want serialization_failure (40001)", err)
	}
}

func TestWorkerRoleCanEnqueue(t *testing.T) {
	ctx := context.Background()
	_, conn := migratedDatabase(t)

	if _, err := conn.Exec(ctx, "SET ROLE "+pgtest.WorkerRole(t, conn)); err != nil {
		t.Fatal(err)
	}
	mustEnqueue(t, conn, enqueueParams{Queue: "analysis", Kind: "k"})
	if _, err := conn.Exec(ctx, "RESET ROLE"); err != nil {
		t.Fatal(err)
	}
	if n := countJobs(t, conn); n != 1 {
		t.Fatalf("%d jobs, want 1", n)
	}
}

func inTx(ctx context.Context, conn *pgx.Conn, fn func(pgx.Tx) (int64, error)) (int64, error) {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return 0, err
	}
	id, err := fn(tx)
	if err != nil {
		_ = tx.Rollback(ctx)
		return 0, err
	}
	return id, tx.Commit(ctx)
}

func listen(t *testing.T, url, channel string) *pgx.Conn {
	t.Helper()
	conn := pgtest.Connect(t, url)
	if _, err := conn.Exec(context.Background(), "LISTEN "+pgx.Identifier{channel}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	return conn
}

// notifications counts the notifications that arrive within the window.
func notifications(t *testing.T, conn *pgx.Conn, window time.Duration) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), window)
	defer cancel()
	n := 0
	for {
		if _, err := conn.WaitForNotification(ctx); err != nil {
			if ctx.Err() != nil {
				return n
			}
			t.Fatalf("wait for notification: %v", err)
		}
		n++
	}
}
