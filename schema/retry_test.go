package schema_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/wilmer-FP/pgconveyor/internal/pgtest"
)

func discard(t *testing.T, conn *pgx.Conn, queue string) int64 {
	t.Helper()
	job := enqueueAndClaim(t, conn, enqueueParams{Queue: queue, Kind: "k"})
	var state string
	if err := conn.QueryRow(context.Background(),
		"SELECT conveyor.fail($1, $2, 'boom', discard => true)::text", job.ID, job.Attempt,
	).Scan(&state); err != nil || state != "discarded" {
		t.Fatalf("fail = %q, %v", state, err)
	}
	return job.ID
}

func retry(t *testing.T, q querier, id int64) bool {
	t.Helper()
	var ok bool
	if err := q.QueryRow(context.Background(), "SELECT conveyor.retry($1)", id).Scan(&ok); err != nil {
		t.Fatalf("retry: %v", err)
	}
	return ok
}

func TestRetryNotifiesTheQueue(t *testing.T) {
	url, conn := migratedDatabase(t)
	id := discard(t, conn, "q")
	listener := listen(t, url, "conveyor_q")

	if !retry(t, conn, id) {
		t.Fatal("retry of a discarded job returned false")
	}
	if n := notifications(t, listener, 200*time.Millisecond); n != 1 {
		t.Fatalf("%d notifications after a retry, want 1", n)
	}
	if retry(t, conn, id) {
		t.Fatal("retry of an available job returned true")
	}
	if n := notifications(t, listener, 200*time.Millisecond); n != 0 {
		t.Fatalf("%d notifications after a retry that did nothing, want 0", n)
	}
}

func TestWorkerRoleCannotRetry(t *testing.T) {
	_, conn := migratedDatabase(t)
	id := discard(t, conn, "q")
	if _, err := conn.Exec(context.Background(), "SET ROLE "+pgtest.WorkerRole(t, conn)); err != nil {
		t.Fatal(err)
	}

	_, err := conn.Exec(context.Background(), "SELECT conveyor.retry($1)", id)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
		t.Fatalf("err = %v, want insufficient_privilege", err)
	}
}
