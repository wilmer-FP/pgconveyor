package schema_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/wilmer-FP/pgconveyor/internal/pgtest"
	"github.com/wilmer-FP/pgconveyor/migrate"
)

// migratedDatabase creates a database with every migration applied and
// returns its URL and a connection to it.
func migratedDatabase(t *testing.T) (string, *pgx.Conn) {
	t.Helper()
	url := pgtest.NewDatabase(t)
	conn := pgtest.Connect(t, url)
	if _, err := migrate.Up(context.Background(), conn); err != nil {
		t.Fatal(err)
	}
	return url, conn
}

type job struct {
	ID             int64
	Queue          string
	Kind           string
	Args           map[string]any
	State          string
	Priority       int16
	Attempt        int32
	MaxAttempts    int32
	IdempotencyKey *string
}

func getJob(t *testing.T, conn *pgx.Conn, id int64) job {
	t.Helper()
	var j job
	err := conn.QueryRow(context.Background(), `
		SELECT id, queue, kind, args, state::text, priority, attempt, max_attempts, idempotency_key
		FROM conveyor.jobs WHERE id = $1`, id,
	).Scan(&j.ID, &j.Queue, &j.Kind, &j.Args, &j.State, &j.Priority, &j.Attempt, &j.MaxAttempts, &j.IdempotencyKey)
	if err != nil {
		t.Fatalf("get job %d: %v", id, err)
	}
	return j
}

func countJobs(t *testing.T, conn *pgx.Conn) int {
	t.Helper()
	var n int
	if err := conn.QueryRow(context.Background(), "SELECT count(*) FROM conveyor.jobs").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
