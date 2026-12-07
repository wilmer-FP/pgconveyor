package schema_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/wilmer-FP/pgconveyor/internal/pgtest"
)

func heartbeat(t *testing.T, q querier, id int64, attempt int32, lease time.Duration) bool {
	t.Helper()
	var ok bool
	if err := q.QueryRow(context.Background(), "SELECT conveyor.heartbeat($1, $2, $3)", id, attempt, lease).Scan(&ok); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	return ok
}

func complete(t *testing.T, q querier, id int64, attempt int32) bool {
	t.Helper()
	var ok bool
	if err := q.QueryRow(context.Background(), "SELECT conveyor.complete($1, $2)", id, attempt).Scan(&ok); err != nil {
		t.Fatalf("complete: %v", err)
	}
	return ok
}

// fail returns the job's new state, or "" when the call was ignored.
func fail(t *testing.T, q querier, id int64, attempt int32, message string, retryIn time.Duration) string {
	t.Helper()
	var state *string
	if err := q.QueryRow(context.Background(),
		"SELECT conveyor.fail($1, $2, $3, $4)::text", id, attempt, message, retryIn,
	).Scan(&state); err != nil {
		t.Fatalf("fail: %v", err)
	}
	if state == nil {
		return ""
	}
	return *state
}

func cancelJob(t *testing.T, q querier, id int64) bool {
	t.Helper()
	var ok bool
	if err := q.QueryRow(context.Background(), "SELECT conveyor.cancel($1)", id).Scan(&ok); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	return ok
}

type jobTimes struct {
	State          string
	RunAt          time.Time
	LeaseExpiresAt *time.Time
	FinishedAt     *time.Time
}

func getJobTimes(t *testing.T, conn *pgx.Conn, id int64) jobTimes {
	t.Helper()
	var j jobTimes
	if err := conn.QueryRow(context.Background(),
		"SELECT state::text, run_at, lease_expires_at, finished_at FROM conveyor.jobs WHERE id = $1", id,
	).Scan(&j.State, &j.RunAt, &j.LeaseExpiresAt, &j.FinishedAt); err != nil {
		t.Fatal(err)
	}
	return j
}

func enqueueAndClaim(t *testing.T, conn *pgx.Conn, params enqueueParams) claimedJob {
	t.Helper()
	id := mustEnqueue(t, conn, params)
	jobs := mustClaim(t, conn, params.Queue, 1)
	if len(jobs) != 1 || jobs[0].ID != id {
		t.Fatalf("claimed %+v, want job %d", jobs, id)
	}
	return jobs[0]
}

func TestHeartbeatExtendsLease(t *testing.T) {
	_, conn := migratedDatabase(t)
	job := enqueueAndClaim(t, conn, enqueueParams{Queue: "q", Kind: "k"})

	if !heartbeat(t, conn, job.ID, job.Attempt, time.Hour) {
		t.Fatal("heartbeat by the owner returned false")
	}
	got := getJobTimes(t, conn, job.ID)
	if got.LeaseExpiresAt == nil || time.Until(*got.LeaseExpiresAt) < 55*time.Minute {
		t.Fatalf("lease expires at %v, want about an hour from now", got.LeaseExpiresAt)
	}
}

func TestOwnerWithExpiredButUnclaimedLeaseStillOwnsTheJob(t *testing.T) {
	_, conn := migratedDatabase(t)
	job := enqueueAndClaim(t, conn, enqueueParams{Queue: "q", Kind: "k"})
	expireLease(t, conn, job.ID)

	if !heartbeat(t, conn, job.ID, job.Attempt, time.Minute) {
		t.Fatal("heartbeat returned false although nobody reclaimed the job")
	}
	if !complete(t, conn, job.ID, job.Attempt) {
		t.Fatal("complete returned false although nobody reclaimed the job")
	}
}

func TestCompleteMarksSucceeded(t *testing.T) {
	_, conn := migratedDatabase(t)
	job := enqueueAndClaim(t, conn, enqueueParams{Queue: "q", Kind: "k"})

	if !complete(t, conn, job.ID, job.Attempt) {
		t.Fatal("complete by the owner returned false")
	}
	got := getJobTimes(t, conn, job.ID)
	if got.State != "succeeded" || got.FinishedAt == nil || got.LeaseExpiresAt != nil {
		t.Fatalf("job = %+v, want succeeded with finished_at and no lease", got)
	}
	if complete(t, conn, job.ID, job.Attempt) {
		t.Fatal("a second complete returned true")
	}
	if heartbeat(t, conn, job.ID, job.Attempt, time.Minute) {
		t.Fatal("heartbeat on a finished job returned true")
	}
}

func TestCompleteIsAtomicWithTheHandlersWrites(t *testing.T) {
	ctx := context.Background()
	_, conn := migratedDatabase(t)
	if _, err := conn.Exec(ctx, "CREATE TABLE results (job_id bigint PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	job := enqueueAndClaim(t, conn, enqueueParams{Queue: "q", Kind: "k"})

	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO results VALUES ($1)", job.ID); err != nil {
		t.Fatal(err)
	}
	if !complete(t, tx, job.ID, job.Attempt) {
		t.Fatal("complete returned false")
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	if got := getJobTimes(t, conn, job.ID); got.State != "running" {
		t.Fatalf("state %q after rolling back the handler's transaction, want running", got.State)
	}
}

// G3: at most one worker can complete a given attempt. A worker that stalled
// past its lease is fenced off once another worker has claimed the job.
func TestStaleAttemptIsFencedOff(t *testing.T) {
	_, conn := migratedDatabase(t)
	stale := enqueueAndClaim(t, conn, enqueueParams{Queue: "q", Kind: "k"})
	expireLease(t, conn, stale.ID)
	current := mustClaim(t, conn, "q", 1)
	if len(current) != 1 || current[0].Attempt != stale.Attempt+1 {
		t.Fatalf("reclaim = %+v, want attempt %d", current, stale.Attempt+1)
	}

	if heartbeat(t, conn, stale.ID, stale.Attempt, time.Minute) {
		t.Error("stale heartbeat returned true")
	}
	if complete(t, conn, stale.ID, stale.Attempt) {
		t.Error("stale complete returned true")
	}
	if state := fail(t, conn, stale.ID, stale.Attempt, "late failure", 0); state != "" {
		t.Errorf("stale fail returned %q, want it ignored", state)
	}

	if !complete(t, conn, stale.ID, current[0].Attempt) {
		t.Fatal("the current owner could not complete")
	}
	if got := getJobTimes(t, conn, stale.ID); got.State != "succeeded" {
		t.Fatalf("state %q, want succeeded", got.State)
	}
	for _, e := range jobErrors(t, conn, stale.ID) {
		if e.Message == "late failure" {
			t.Fatal("the stale worker's failure was recorded")
		}
	}
}

func TestFailSchedulesRetryWithDelay(t *testing.T) {
	_, conn := migratedDatabase(t)
	job := enqueueAndClaim(t, conn, enqueueParams{Queue: "q", Kind: "k", MaxAttempts: ptr[int32](3)})

	if state := fail(t, conn, job.ID, job.Attempt, "timeout", time.Minute); state != "available" {
		t.Fatalf("state %q, want available", state)
	}
	got := getJobTimes(t, conn, job.ID)
	if got.LeaseExpiresAt != nil || got.FinishedAt != nil || time.Until(got.RunAt) < 55*time.Second {
		t.Fatalf("job = %+v, want no lease, not finished, run_at about a minute ahead", got)
	}
	if jobs := mustClaim(t, conn, "q", 1); len(jobs) != 0 {
		t.Fatalf("claimed %+v before the retry delay", jobs)
	}
	errs := jobErrors(t, conn, job.ID)
	if len(errs) != 1 || errs[0].Attempt != 1 || errs[0].Message != "timeout" {
		t.Fatalf("errors = %+v, want one entry for attempt 1", errs)
	}
}

func TestFailWithoutDelayNotifiesWorkers(t *testing.T) {
	url, conn := migratedDatabase(t)
	job := enqueueAndClaim(t, conn, enqueueParams{Queue: "analysis", Kind: "k"})
	listener := listen(t, url, "conveyor_analysis")

	if state := fail(t, conn, job.ID, job.Attempt, "boom", 0); state != "available" {
		t.Fatalf("state %q, want available", state)
	}
	if n := notifications(t, listener, 500*time.Millisecond); n != 1 {
		t.Fatalf("%d notifications, want 1", n)
	}
}

// G5: retries stop after max_attempts and the discarded job keeps every error.
func TestFailDiscardsAfterMaxAttemptsKeepingEveryError(t *testing.T) {
	_, conn := migratedDatabase(t)
	const maxAttempts = 3
	id := mustEnqueue(t, conn, enqueueParams{Queue: "q", Kind: "k", MaxAttempts: ptr[int32](maxAttempts)})

	var last string
	for attempt := int32(1); attempt <= maxAttempts; attempt++ {
		jobs := mustClaim(t, conn, "q", 1)
		if len(jobs) != 1 || jobs[0].ID != id || jobs[0].Attempt != attempt {
			t.Fatalf("attempt %d: claimed %+v", attempt, jobs)
		}
		last = fail(t, conn, id, attempt, fmt.Sprintf("error %d", attempt), 0)
	}

	if last != "discarded" {
		t.Fatalf("final state %q, want discarded", last)
	}
	got := getJobTimes(t, conn, id)
	if got.State != "discarded" || got.FinishedAt == nil {
		t.Fatalf("job = %+v, want discarded and finished", got)
	}
	errs := jobErrors(t, conn, id)
	if len(errs) != maxAttempts {
		t.Fatalf("%d errors, want %d", len(errs), maxAttempts)
	}
	for i, e := range errs {
		if e.Attempt != i+1 || e.Message != fmt.Sprintf("error %d", i+1) {
			t.Fatalf("error %d = %+v", i, e)
		}
	}
	if jobs := mustClaim(t, conn, "q", 1); len(jobs) != 0 {
		t.Fatalf("claimed a discarded job: %+v", jobs)
	}
}

func TestFailTruncatesLongMessages(t *testing.T) {
	_, conn := migratedDatabase(t)
	job := enqueueAndClaim(t, conn, enqueueParams{Queue: "q", Kind: "k"})

	fail(t, conn, job.ID, job.Attempt, strings.Repeat("x", 5000), 0)

	if errs := jobErrors(t, conn, job.ID); len(errs[0].Message) != 2000 {
		t.Fatalf("stored message has %d characters, want 2000", len(errs[0].Message))
	}
}

func TestCancel(t *testing.T) {
	_, conn := migratedDatabase(t)

	t.Run("available job", func(t *testing.T) {
		id := mustEnqueue(t, conn, enqueueParams{Queue: "available", Kind: "k"})
		if !cancelJob(t, conn, id) {
			t.Fatal("cancel returned false")
		}
		if got := getJobTimes(t, conn, id); got.State != "cancelled" || got.FinishedAt == nil {
			t.Fatalf("job = %+v, want cancelled and finished", got)
		}
		if jobs := mustClaim(t, conn, "available", 1); len(jobs) != 0 {
			t.Fatalf("claimed a cancelled job: %+v", jobs)
		}
	})

	t.Run("running job", func(t *testing.T) {
		job := enqueueAndClaim(t, conn, enqueueParams{Queue: "running", Kind: "k"})
		if !cancelJob(t, conn, job.ID) {
			t.Fatal("cancel returned false")
		}
		if got := getJobTimes(t, conn, job.ID); got.State != "cancelled" || got.LeaseExpiresAt != nil {
			t.Fatalf("job = %+v, want cancelled without a lease", got)
		}
		if heartbeat(t, conn, job.ID, job.Attempt, time.Minute) {
			t.Fatal("heartbeat after cancel returned true; the worker would not stop")
		}
		if complete(t, conn, job.ID, job.Attempt) {
			t.Fatal("complete after cancel returned true")
		}
	})

	t.Run("finished or missing job", func(t *testing.T) {
		job := enqueueAndClaim(t, conn, enqueueParams{Queue: "finished", Kind: "k"})
		complete(t, conn, job.ID, job.Attempt)
		if cancelJob(t, conn, job.ID) {
			t.Fatal("cancel of a succeeded job returned true")
		}
		if cancelJob(t, conn, 999999) {
			t.Fatal("cancel of a missing job returned true")
		}
	})
}

func TestLifecycleRejectsInvalidArguments(t *testing.T) {
	ctx := context.Background()
	_, conn := migratedDatabase(t)

	for name, sql := range map[string]string{
		"zero heartbeat lease":     "SELECT conveyor.heartbeat(1, 1, interval '0')",
		"negative retry delay":     "SELECT conveyor.fail(1, 1, 'x', interval '-1 second')",
		"null heartbeat lease":     "SELECT conveyor.heartbeat(1, 1, NULL)",
		"negative heartbeat lease": "SELECT conveyor.heartbeat(1, 1, interval '-5 minutes')",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := conn.Exec(ctx, sql)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "22023" {
				t.Fatalf("err = %v, want invalid_parameter_value (22023)", err)
			}
		})
	}
}

func TestWorkerRoleCanRunTheLifecycle(t *testing.T) {
	ctx := context.Background()
	_, conn := migratedDatabase(t)
	first := mustEnqueue(t, conn, enqueueParams{Queue: "q", Kind: "k"})
	second := mustEnqueue(t, conn, enqueueParams{Queue: "q", Kind: "k"})

	if _, err := conn.Exec(ctx, "SET ROLE "+pgtest.WorkerRole(t, conn)); err != nil {
		t.Fatal(err)
	}
	jobs := mustClaim(t, conn, "q", 2)
	if len(jobs) != 2 {
		t.Fatalf("claimed %d jobs, want 2", len(jobs))
	}
	if !heartbeat(t, conn, first, 1, time.Minute) || !complete(t, conn, first, 1) {
		t.Fatal("worker role could not heartbeat and complete")
	}
	if state := fail(t, conn, second, 1, "boom", time.Minute); state != "available" {
		t.Fatalf("worker role fail returned %q", state)
	}
	if !cancelJob(t, conn, second) {
		t.Fatal("worker role could not cancel")
	}
}
