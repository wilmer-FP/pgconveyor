package migrate

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/wilmer-FP/pgconveyor/internal/pgtest"
	"github.com/wilmer-FP/pgconveyor/schema"
)

func TestUpAppliesOnceAndIsIdempotent(t *testing.T) {
	ctx := context.Background()
	conn := pgtest.Connect(t, pgtest.NewDatabase(t))

	applied, err := Up(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(applied, []int{1}) {
		t.Fatalf("first run applied %v, want [1]", applied)
	}

	applied, err = Up(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	if len(applied) != 0 {
		t.Fatalf("second run applied %v, want nothing", applied)
	}

	var jobs *string
	if err := conn.QueryRow(ctx, "SELECT to_regclass('conveyor.jobs')::text").Scan(&jobs); err != nil {
		t.Fatal(err)
	}
	if jobs == nil {
		t.Fatal("conveyor.jobs does not exist")
	}
}

func TestUpConcurrentCallersApplyEachMigrationOnce(t *testing.T) {
	ctx := context.Background()
	dbURL := pgtest.NewDatabase(t)

	const callers = 8
	conns := make([]*pgx.Conn, callers)
	for i := range conns {
		conns[i] = pgtest.Connect(t, dbURL)
	}

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		applied []int
		errs    []error
	)
	for _, conn := range conns {
		wg.Go(func() {
			got, err := Up(ctx, conn)
			mu.Lock()
			defer mu.Unlock()
			applied = append(applied, got...)
			if err != nil {
				errs = append(errs, err)
			}
		})
	}
	wg.Wait()

	if len(errs) > 0 {
		t.Fatalf("errors: %v", errs)
	}
	if !slices.Equal(applied, []int{1}) {
		t.Fatalf("applied across callers = %v, want [1]", applied)
	}
}

func TestUpRejectsModifiedMigration(t *testing.T) {
	ctx := context.Background()
	conn := pgtest.Connect(t, pgtest.NewDatabase(t))
	mustUp(t, conn)

	if _, err := conn.Exec(ctx, "UPDATE conveyor.schema_migrations SET checksum = 'edited' WHERE version = 1"); err != nil {
		t.Fatal(err)
	}
	if _, err := Up(ctx, conn); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("err = %v, want ErrChecksumMismatch", err)
	}
}

func TestUpRejectsUnknownVersion(t *testing.T) {
	ctx := context.Background()
	conn := pgtest.Connect(t, pgtest.NewDatabase(t))
	mustUp(t, conn)

	if _, err := conn.Exec(ctx,
		"INSERT INTO conveyor.schema_migrations (version, name, checksum) VALUES (999, '0999_future', 'x')",
	); err != nil {
		t.Fatal(err)
	}
	if _, err := Up(ctx, conn); !errors.Is(err, ErrUnknownVersion) {
		t.Fatalf("err = %v, want ErrUnknownVersion", err)
	}
}

func TestFailedMigrationLeavesDatabaseUnchanged(t *testing.T) {
	ctx := context.Background()
	conn := pgtest.Connect(t, pgtest.NewDatabase(t))

	migrations, err := schema.Migrations()
	if err != nil {
		t.Fatal(err)
	}
	broken := append(slices.Clone(migrations), schema.Migration{
		Version: len(migrations) + 1, Name: "broken", SQL: "SELECT * FROM missing_table", Checksum: "x",
	})

	if _, err := up(ctx, conn, broken); err == nil {
		t.Fatal("expected an error from the broken migration")
	}

	var schemaExists bool
	if err := conn.QueryRow(ctx,
		"SELECT EXISTS (SELECT FROM pg_namespace WHERE nspname = 'conveyor')",
	).Scan(&schemaExists); err != nil {
		t.Fatal(err)
	}
	if schemaExists {
		t.Fatal("conveyor schema exists after a failed run; the transaction was not rolled back")
	}
}

func TestWorkerRoleHasNoTableAccess(t *testing.T) {
	ctx := context.Background()
	conn := pgtest.Connect(t, pgtest.NewDatabase(t))
	mustUp(t, conn)

	probe := pgx.Identifier{"conveyor_probe_" + pgtest.RandomSuffix(t)}.Sanitize()
	if _, err := conn.Exec(ctx, "CREATE ROLE "+probe+" IN ROLE conveyor_worker"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "RESET ROLE; DROP ROLE "+probe) })

	if _, err := conn.Exec(ctx, "SET ROLE "+probe); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		"SELECT id FROM conveyor.jobs",
		"INSERT INTO conveyor.jobs (queue, kind) VALUES ('q', 'k')",
		"SELECT version FROM conveyor.schema_migrations",
	} {
		_, err := conn.Exec(ctx, stmt)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
			t.Errorf("%s: err = %v, want insufficient_privilege (42501)", stmt, err)
		}
	}
}

func mustUp(t *testing.T, conn *pgx.Conn) {
	t.Helper()
	if _, err := Up(context.Background(), conn); err != nil {
		t.Fatal(err)
	}
}
