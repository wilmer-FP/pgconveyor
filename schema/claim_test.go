package schema_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/wilmer-FP/pgconveyor/internal/pgtest"
)

type claimedJob struct {
	ID             int64
	Kind           string
	Args           map[string]any
	Priority       int16
	Attempt        int32
	MaxAttempts    int32
	LeaseExpiresAt time.Time
}

type rowsQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func claim(ctx context.Context, q rowsQuerier, queue, worker string, batch int, lease time.Duration) ([]claimedJob, error) {
	rows, err := q.Query(ctx,
		"SELECT id, kind, args, priority, attempt, max_attempts, lease_expires_at FROM conveyor.claim($1, $2, $3, $4)",
		queue, worker, batch, lease)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (claimedJob, error) {
		var j claimedJob
		err := row.Scan(&j.ID, &j.Kind, &j.Args, &j.Priority, &j.Attempt, &j.MaxAttempts, &j.LeaseExpiresAt)
		return j, err
	})
}

func mustClaim(t *testing.T, q rowsQuerier, queue string, batch int) []claimedJob {
	t.Helper()
	jobs, err := claim(context.Background(), q, queue, "worker-1", batch, 30*time.Second)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	return jobs
}

func ids(jobs []claimedJob) []int64 {
	out := make([]int64, len(jobs))
	for i, j := range jobs {
		out[i] = j.ID
	}
	return out
}

// expireLease moves a running job's lease into the past, as if its worker
// had stopped heartbeating.
func expireLease(t *testing.T, conn *pgx.Conn, id int64) {
	t.Helper()
	tag, err := conn.Exec(context.Background(),
		"UPDATE conveyor.jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1 AND state = 'running'", id)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("expire lease of job %d: %v (rows %d)", id, err, tag.RowsAffected())
	}
}

func TestClaimTakesAvailableJob(t *testing.T) {
	ctx := context.Background()
	_, conn := migratedDatabase(t)
	id := mustEnqueue(t, conn, enqueueParams{Queue: "analysis", Kind: "dermai.analyze_image", Args: map[string]any{"image_id": "abc"}})

	before := time.Now()
	jobs, err := claim(ctx, conn, "analysis", "worker-7", 10, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 || jobs[0].ID != id {
		t.Fatalf("claimed %+v, want job %d", jobs, id)
	}
	got := jobs[0]
	if got.Kind != "dermai.analyze_image" || got.Args["image_id"] != "abc" || got.Attempt != 1 || got.MaxAttempts != 5 {
		t.Fatalf("unexpected claimed job: %+v", got)
	}
	if d := got.LeaseExpiresAt.Sub(before); d < 55*time.Second || d > 65*time.Second {
		t.Fatalf("lease expires %v after the claim, want about 1m", d)
	}

	var state, worker string
	if err := conn.QueryRow(ctx, "SELECT state::text, worker_id FROM conveyor.jobs WHERE id = $1", id).Scan(&state, &worker); err != nil {
		t.Fatal(err)
	}
	if state != "running" || worker != "worker-7" {
		t.Fatalf("state %q worker %q, want running worker-7", state, worker)
	}

	if again := mustClaim(t, conn, "analysis", 10); len(again) != 0 {
		t.Fatalf("claimed a running job with a live lease: %+v", again)
	}
}

func TestClaimOrdersByPriorityRunAtAndIDAndRespectsBatchSize(t *testing.T) {
	_, conn := migratedDatabase(t)
	earlier := time.Now().Add(-time.Minute)

	low := mustEnqueue(t, conn, enqueueParams{Queue: "q", Kind: "k"})
	highLater := mustEnqueue(t, conn, enqueueParams{Queue: "q", Kind: "k", Priority: ptr[int16](5)})
	highEarlier := mustEnqueue(t, conn, enqueueParams{Queue: "q", Kind: "k", Priority: ptr[int16](5), RunAt: &earlier})
	lowSecond := mustEnqueue(t, conn, enqueueParams{Queue: "q", Kind: "k"})

	first := ids(mustClaim(t, conn, "q", 3))
	if want := []int64{highEarlier, highLater, low}; !slices.Equal(first, want) {
		t.Fatalf("first batch %v, want %v", first, want)
	}
	rest := ids(mustClaim(t, conn, "q", 3))
	if want := []int64{lowSecond}; !slices.Equal(rest, want) {
		t.Fatalf("second batch %v, want %v", rest, want)
	}
}

func TestClaimIgnoresOtherQueuesAndScheduledJobs(t *testing.T) {
	ctx := context.Background()
	_, conn := migratedDatabase(t)
	mustEnqueue(t, conn, enqueueParams{Queue: "other", Kind: "k"})
	scheduled := mustEnqueue(t, conn, enqueueParams{Queue: "q", Kind: "k", RunAt: ptr(time.Now().Add(time.Hour))})

	if jobs := mustClaim(t, conn, "q", 10); len(jobs) != 0 {
		t.Fatalf("claimed %+v before run_at or from another queue", jobs)
	}

	if _, err := conn.Exec(ctx, "UPDATE conveyor.jobs SET run_at = now() - interval '1 second' WHERE id = $1", scheduled); err != nil {
		t.Fatal(err)
	}
	if got := ids(mustClaim(t, conn, "q", 10)); !slices.Equal(got, []int64{scheduled}) {
		t.Fatalf("claimed %v after run_at, want [%d]", got, scheduled)
	}
}

func TestClaimReclaimsExpiredLeaseWithNextAttempt(t *testing.T) {
	_, conn := migratedDatabase(t)
	id := mustEnqueue(t, conn, enqueueParams{Queue: "q", Kind: "k"})
	mustClaim(t, conn, "q", 1)
	expireLease(t, conn, id)

	jobs := mustClaim(t, conn, "q", 1)
	if len(jobs) != 1 || jobs[0].ID != id || jobs[0].Attempt != 2 {
		t.Fatalf("reclaimed %+v, want job %d at attempt 2", jobs, id)
	}

	errs := jobErrors(t, conn, id)
	if len(errs) != 1 || errs[0].Attempt != 1 || errs[0].Message != "lease expired" {
		t.Fatalf("errors = %+v, want one lease-expired entry for attempt 1", errs)
	}
}

func TestClaimDiscardsExpiredJobWithoutAttemptsLeft(t *testing.T) {
	ctx := context.Background()
	_, conn := migratedDatabase(t)
	id := mustEnqueue(t, conn, enqueueParams{Queue: "q", Kind: "k", MaxAttempts: ptr[int32](1)})
	mustClaim(t, conn, "q", 1)
	expireLease(t, conn, id)

	if jobs := mustClaim(t, conn, "q", 10); len(jobs) != 0 {
		t.Fatalf("claimed %+v, want nothing", jobs)
	}

	var (
		state      string
		finished   bool
		leaseIsSet bool
	)
	if err := conn.QueryRow(ctx,
		"SELECT state::text, finished_at IS NOT NULL, lease_expires_at IS NOT NULL FROM conveyor.jobs WHERE id = $1", id,
	).Scan(&state, &finished, &leaseIsSet); err != nil {
		t.Fatal(err)
	}
	if state != "discarded" || !finished || leaseIsSet {
		t.Fatalf("state %q finished %v lease %v, want discarded, finished, no lease", state, finished, leaseIsSet)
	}
	if errs := jobErrors(t, conn, id); len(errs) != 1 || errs[0].Message != "lease expired" {
		t.Fatalf("errors = %+v, want one lease-expired entry", errs)
	}
}

func TestClaimLeavesLiveLastAttemptAlone(t *testing.T) {
	_, conn := migratedDatabase(t)
	id := mustEnqueue(t, conn, enqueueParams{Queue: "q", Kind: "k", MaxAttempts: ptr[int32](1)})
	mustClaim(t, conn, "q", 1)

	mustClaim(t, conn, "q", 10)
	if got := getJob(t, conn, id); got.State != "running" {
		t.Fatalf("state %q, want running: a live lease must not be discarded", got.State)
	}
}

func TestClaimSkipsJobsLockedByAnotherClaimer(t *testing.T) {
	ctx := context.Background()
	url, conn := migratedDatabase(t)
	first := mustEnqueue(t, conn, enqueueParams{Queue: "q", Kind: "k"})
	second := mustEnqueue(t, conn, enqueueParams{Queue: "q", Kind: "k"})

	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if got := ids(mustClaim(t, tx, "q", 1)); !slices.Equal(got, []int64{first}) {
		t.Fatalf("first claimer got %v, want [%d]", got, first)
	}

	other := pgtest.Connect(t, url)
	if _, err := other.Exec(ctx, "SET statement_timeout = '2s'"); err != nil {
		t.Fatal(err)
	}
	if got := ids(mustClaim(t, other, "q", 10)); !slices.Equal(got, []int64{second}) {
		t.Fatalf("second claimer got %v, want [%d] without waiting", got, second)
	}
}

func TestConcurrentClaimersNeverShareAJob(t *testing.T) {
	ctx := context.Background()
	url, conn := migratedDatabase(t)

	const (
		jobs    = 300
		workers = 8
	)
	if _, err := conn.Exec(ctx,
		"SELECT conveyor.enqueue('q', 'k') FROM generate_series(1, $1)", jobs); err != nil {
		t.Fatal(err)
	}

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		claimed = map[int64]int{}
		errs    []error
		start   = make(chan struct{})
	)
	for w := range workers {
		c := pgtest.Connect(t, url)
		wg.Go(func() {
			<-start
			for {
				batch, err := claim(ctx, c, "q", fmt.Sprintf("worker-%d", w), 3, time.Minute)
				mu.Lock()
				if err != nil {
					errs = append(errs, err)
				}
				for _, j := range batch {
					claimed[j.ID]++
				}
				mu.Unlock()
				if err != nil || len(batch) == 0 {
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()

	if len(errs) > 0 {
		t.Fatalf("errors: %v", errs)
	}
	if len(claimed) != jobs {
		t.Fatalf("claimed %d distinct jobs, want %d", len(claimed), jobs)
	}
	for id, n := range claimed {
		if n != 1 {
			t.Fatalf("job %d was claimed %d times", id, n)
		}
	}
}

func TestClaimRejectsInvalidArguments(t *testing.T) {
	ctx := context.Background()
	_, conn := migratedDatabase(t)

	for _, tc := range []struct {
		name   string
		worker string
		batch  int
		lease  time.Duration
	}{
		{"empty worker id", "", 1, time.Minute},
		{"zero batch", "w", 0, time.Minute},
		{"batch too large", "w", 1001, time.Minute},
		{"zero lease", "w", 1, 0},
		{"negative lease", "w", 1, -time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := claim(ctx, conn, "q", tc.worker, tc.batch, tc.lease)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "22023" {
				t.Fatalf("err = %v, want invalid_parameter_value (22023)", err)
			}
		})
	}
}

func TestWorkerRoleCanClaim(t *testing.T) {
	ctx := context.Background()
	_, conn := migratedDatabase(t)
	id := mustEnqueue(t, conn, enqueueParams{Queue: "q", Kind: "k"})

	if _, err := conn.Exec(ctx, "SET ROLE "+pgtest.WorkerRole(t, conn)); err != nil {
		t.Fatal(err)
	}
	if got := ids(mustClaim(t, conn, "q", 1)); !slices.Equal(got, []int64{id}) {
		t.Fatalf("worker role claimed %v, want [%d]", got, id)
	}
}

type jobError struct {
	Attempt int       `json:"attempt"`
	At      time.Time `json:"at"`
	Message string    `json:"message"`
}

func jobErrors(t *testing.T, conn *pgx.Conn, id int64) []jobError {
	t.Helper()
	var errs []jobError
	if err := conn.QueryRow(context.Background(), "SELECT errors FROM conveyor.jobs WHERE id = $1", id).Scan(&errs); err != nil {
		t.Fatal(err)
	}
	return errs
}
