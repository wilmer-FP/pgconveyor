// Package property checks the queue's SQL functions against random sequences
// of calls, in search of interleavings that no contract vector describes.
//
// The seed of each run is logged. Set PGCONVEYOR_PROPERTY_SEED to repeat it.
package property

import (
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wilmer-FP/pgconveyor/internal/pgtest"
	"github.com/wilmer-FP/pgconveyor/migrate"
)

const lease = time.Hour // leases expire only when a test makes them

// seed returns the seed in PGCONVEYOR_PROPERTY_SEED, or a random one.
func seed(t *testing.T) uint64 {
	t.Helper()
	s := rand.Uint64()
	if v := os.Getenv("PGCONVEYOR_PROPERTY_SEED"); v != "" {
		var err error
		if s, err = strconv.ParseUint(v, 10, 64); err != nil {
			t.Fatalf("PGCONVEYOR_PROPERTY_SEED: %v", err)
		}
	}
	t.Logf("seed %d", s)
	return s
}

// newPool creates a migrated database and a pool of up to maxConns
// connections to it.
func newPool(t *testing.T, maxConns int32) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(pgtest.NewDatabase(t))
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := migrate.Up(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	return pool
}

func pick[T any](rng *rand.Rand, options ...T) T {
	return options[rng.IntN(len(options))]
}
