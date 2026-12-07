package schema_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/wilmer-FP/pgconveyor/internal/pgtest"
	"github.com/wilmer-FP/pgconveyor/migrate"
)

func TestJobsTableConstraints(t *testing.T) {
	ctx := context.Background()
	conn := pgtest.Connect(t, pgtest.NewDatabase(t))
	if _, err := migrate.Up(ctx, conn); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name       string
		sql        string
		constraint string // empty: the statement must succeed
	}{
		{"minimal job", `INSERT INTO conveyor.jobs (queue, kind) VALUES ('analysis', 'dermai.analyze_image')`, ""},
		{"uppercase queue", `INSERT INTO conveyor.jobs (queue, kind) VALUES ('Analysis', 'k')`, "jobs_queue_format"},
		{"queue with dash", `INSERT INTO conveyor.jobs (queue, kind) VALUES ('a-b', 'k')`, "jobs_queue_format"},
		{"queue of 48 chars", `INSERT INTO conveyor.jobs (queue, kind) VALUES (repeat('a', 48), 'k')`, ""},
		{"queue of 49 chars", `INSERT INTO conveyor.jobs (queue, kind) VALUES (repeat('a', 49), 'k')`, "jobs_queue_format"},
		{"empty kind", `INSERT INTO conveyor.jobs (queue, kind) VALUES ('q', '')`, "jobs_kind_length"},
		{"args array", `INSERT INTO conveyor.jobs (queue, kind, args) VALUES ('q', 'k', '[]')`, "jobs_args_is_object"},
		{"zero max_attempts", `INSERT INTO conveyor.jobs (queue, kind, max_attempts) VALUES ('q', 'k', 0)`, "jobs_max_attempts_positive"},
		{"attempt above max", `INSERT INTO conveyor.jobs (queue, kind, attempt, max_attempts) VALUES ('q', 'k', 3, 2)`, "jobs_attempt_in_range"},
		{"errors object", `INSERT INTO conveyor.jobs (queue, kind, errors) VALUES ('q', 'k', '{}')`, "jobs_errors_is_array"},
		{"running without lease", `INSERT INTO conveyor.jobs (queue, kind, state) VALUES ('q', 'k', 'running')`, "jobs_lease_iff_running"},
		{"lease while available", `INSERT INTO conveyor.jobs (queue, kind, lease_expires_at) VALUES ('q', 'k', now())`, "jobs_lease_iff_running"},
		{"succeeded without finished_at", `INSERT INTO conveyor.jobs (queue, kind, state) VALUES ('q', 'k', 'succeeded')`, "jobs_finished_iff_terminal"},
		{"finished_at while available", `INSERT INTO conveyor.jobs (queue, kind, finished_at) VALUES ('q', 'k', now())`, "jobs_finished_iff_terminal"},
		{"empty idempotency key", `INSERT INTO conveyor.jobs (queue, kind, idempotency_key) VALUES ('q', 'k', '')`, "jobs_idempotency_key_length"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := conn.Exec(ctx, tt.sql)
			assertConstraint(t, err, tt.constraint)
		})
	}
}

func TestIdempotencyKeyIsHeldOnlyByUnfinishedJobs(t *testing.T) {
	ctx := context.Background()
	conn := pgtest.Connect(t, pgtest.NewDatabase(t))
	if _, err := migrate.Up(ctx, conn); err != nil {
		t.Fatal(err)
	}

	insert := func(queue string) error {
		_, err := conn.Exec(ctx, `INSERT INTO conveyor.jobs (queue, kind, idempotency_key) VALUES ($1, 'k', 'key-1')`, queue)
		return err
	}

	assertConstraint(t, insert("q"), "")
	assertConstraint(t, insert("q"), "jobs_idempotency_key_idx")
	assertConstraint(t, insert("other"), "")

	if _, err := conn.Exec(ctx,
		`UPDATE conveyor.jobs SET state = 'succeeded', finished_at = now() WHERE queue = 'q'`,
	); err != nil {
		t.Fatal(err)
	}
	assertConstraint(t, insert("q"), "")
}

func TestClaimQueryUsesClaimIndex(t *testing.T) {
	ctx := context.Background()
	conn := pgtest.Connect(t, pgtest.NewDatabase(t))
	if _, err := migrate.Up(ctx, conn); err != nil {
		t.Fatal(err)
	}

	if _, err := conn.Exec(ctx, "SET enable_seqscan = off"); err != nil {
		t.Fatal(err)
	}
	var plan strings.Builder
	rows, err := conn.Query(ctx, `EXPLAIN (COSTS OFF)
		SELECT id FROM conveyor.jobs
		WHERE queue = 'analysis'
		  AND state IN ('available', 'running')
		  AND ((state = 'available' AND run_at <= now())
		    OR (state = 'running' AND lease_expires_at <= now() AND attempt < max_attempts))
		ORDER BY priority DESC, run_at, id
		LIMIT 10`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(line + "\n")
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan.String(), "jobs_claim_idx") || strings.Contains(plan.String(), "Sort") {
		t.Fatalf("claim query does not read jobs_claim_idx in order:\n%s", plan.String())
	}
}

func assertConstraint(t *testing.T, err error, constraint string) {
	t.Helper()
	if constraint == "" {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		return
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.ConstraintName != constraint {
		t.Fatalf("err = %v, want violation of %s", err, constraint)
	}
}
