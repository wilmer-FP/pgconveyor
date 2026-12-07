// Package migrate applies the embedded conveyor schema migrations.
//
// All pending migrations run in one transaction under an advisory lock, so
// concurrent callers are serialized and a failed migration leaves the
// database unchanged.
package migrate

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/wilmer-FP/pgconveyor/schema"
)

// lockKey identifies the advisory lock held while migrating.
const lockKey int64 = 0x7067636f6e7679 // "pgconvy"

// ErrChecksumMismatch means an applied migration was edited after it ran.
var ErrChecksumMismatch = errors.New("migrate: applied migration was modified")

// ErrUnknownVersion means the database has a migration this code does not
// know, usually because a newer release already migrated it.
var ErrUnknownVersion = errors.New("migrate: database has an unknown migration")

// TxStarter is satisfied by *pgx.Conn, *pgxpool.Pool and pgx.Tx.
type TxStarter interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// Up applies every pending migration and returns the versions it applied.
func Up(ctx context.Context, db TxStarter) ([]int, error) {
	migrations, err := schema.Migrations()
	if err != nil {
		return nil, err
	}
	return up(ctx, db, migrations)
}

func up(ctx context.Context, db TxStarter, migrations []schema.Migration) (applied []int, err error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("migrate: begin: %w", err)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback(ctx)
		}
	}()

	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", lockKey); err != nil {
		return nil, fmt.Errorf("migrate: lock: %w", err)
	}
	if _, err = tx.Exec(ctx, schema.Bootstrap()); err != nil {
		return nil, fmt.Errorf("migrate: bootstrap: %w", err)
	}

	done, err := appliedChecksums(ctx, tx)
	if err != nil {
		return nil, err
	}

	known := make(map[int]bool, len(migrations))
	for _, m := range migrations {
		known[m.Version] = true
	}
	for version := range done {
		if !known[version] {
			return nil, fmt.Errorf("%w: version %d", ErrUnknownVersion, version)
		}
	}

	for _, m := range migrations {
		if checksum, ok := done[m.Version]; ok {
			if checksum != m.Checksum {
				return nil, fmt.Errorf("%w: %s", ErrChecksumMismatch, m.Name)
			}
			continue
		}
		if _, err = tx.Exec(ctx, m.SQL); err != nil {
			return nil, fmt.Errorf("migrate: apply %s: %w", m.Name, err)
		}
		if _, err = tx.Exec(ctx,
			"INSERT INTO conveyor.schema_migrations (version, name, checksum) VALUES ($1, $2, $3)",
			m.Version, m.Name, m.Checksum,
		); err != nil {
			return nil, fmt.Errorf("migrate: record %s: %w", m.Name, err)
		}
		applied = append(applied, m.Version)
	}

	if err = tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("migrate: commit: %w", err)
	}
	return applied, nil
}

func appliedChecksums(ctx context.Context, tx pgx.Tx) (map[int]string, error) {
	rows, err := tx.Query(ctx, "SELECT version, checksum FROM conveyor.schema_migrations")
	if err != nil {
		return nil, fmt.Errorf("migrate: read applied: %w", err)
	}
	done := make(map[int]string)
	var (
		version  int
		checksum string
	)
	_, err = pgx.ForEachRow(rows, []any{&version, &checksum}, func() error {
		done[version] = checksum
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("migrate: read applied: %w", err)
	}
	return done, nil
}
