package pgconveyor_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wilmer-FP/pgconveyor"
	"github.com/wilmer-FP/pgconveyor/internal/pgtest"
	"github.com/wilmer-FP/pgconveyor/migrate"
)

type analyzeImage struct {
	ImageID string `json:"image_id"`
	Size    int    `json:"size"`
}

func (analyzeImage) Kind() string { return "dermai.analyze_image" }

func newClient(t *testing.T) (*pgconveyor.Client, *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(pgtest.NewDatabase(t))
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 20
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := migrate.Up(ctx, pool); err != nil {
		t.Fatal(err)
	}
	return pgconveyor.NewClient(pool), pool
}

func countJobs(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM conveyor.jobs").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestEnqueueStoresTheJob(t *testing.T) {
	ctx := context.Background()
	client, pool := newClient(t)
	runAt := time.Now().Add(time.Hour).Truncate(time.Microsecond)

	id, err := client.Enqueue(ctx, analyzeImage{ImageID: "abc", Size: 2}, &pgconveyor.EnqueueOpts{
		Queue: "analysis", Priority: 3, RunAt: runAt, MaxAttempts: 7, IdempotencyKey: "image-abc",
	})
	if err != nil {
		t.Fatal(err)
	}

	var (
		queue, kind, state, key string
		args                    analyzeImage
		priority                int16
		maxAttempts             int32
		gotRunAt                time.Time
	)
	err = pool.QueryRow(ctx, `
		SELECT queue, kind, state::text, args, priority, max_attempts, run_at, idempotency_key
		FROM conveyor.jobs WHERE id = $1`, id,
	).Scan(&queue, &kind, &state, &args, &priority, &maxAttempts, &gotRunAt, &key)
	if err != nil {
		t.Fatal(err)
	}
	if queue != "analysis" || kind != "dermai.analyze_image" || state != "available" ||
		args != (analyzeImage{ImageID: "abc", Size: 2}) || priority != 3 || maxAttempts != 7 ||
		!gotRunAt.Equal(runAt) || key != "image-abc" {
		t.Fatalf("stored job: queue=%s kind=%s state=%s args=%+v priority=%d max=%d run_at=%v key=%s",
			queue, kind, state, args, priority, maxAttempts, gotRunAt, key)
	}
}

func TestEnqueueUsesDatabaseDefaults(t *testing.T) {
	ctx := context.Background()
	client, pool := newClient(t)

	id, err := client.Enqueue(ctx, analyzeImage{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var (
		queue       string
		maxAttempts int32
		due         bool
	)
	if err := pool.QueryRow(ctx,
		"SELECT queue, max_attempts, run_at <= now() FROM conveyor.jobs WHERE id = $1", id,
	).Scan(&queue, &maxAttempts, &due); err != nil {
		t.Fatal(err)
	}
	if queue != pgconveyor.DefaultQueue || maxAttempts != 5 || !due {
		t.Fatalf("queue=%s max_attempts=%d due=%v", queue, maxAttempts, due)
	}
}

// G2: a job enqueued in a transaction that rolls back does not exist.
func TestEnqueueTxFollowsTheCallersTransaction(t *testing.T) {
	ctx := context.Background()
	client, pool := newClient(t)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.EnqueueTx(ctx, tx, analyzeImage{ImageID: "rolled-back"}, nil); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if n := countJobs(t, pool); n != 0 {
		t.Fatalf("%d jobs after rollback, want 0", n)
	}

	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.EnqueueTx(ctx, tx, analyzeImage{ImageID: "committed"}, nil); err != nil {
		t.Fatal(err)
	}
	if n := countJobs(t, pool); n != 0 {
		t.Fatalf("%d jobs visible before commit, want 0", n)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if n := countJobs(t, pool); n != 1 {
		t.Fatalf("%d jobs after commit, want 1", n)
	}
}

func TestEnqueueIdempotencyKeyReturnsTheExistingJob(t *testing.T) {
	ctx := context.Background()
	client, _ := newClient(t)
	opts := &pgconveyor.EnqueueOpts{IdempotencyKey: "image-1"}

	first, err := client.Enqueue(ctx, analyzeImage{ImageID: "1"}, opts)
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.Enqueue(ctx, analyzeImage{ImageID: "1"}, opts)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("got %d and %d, want the same job", first, second)
	}
}

func TestEnqueueValidatesBeforeTheDatabase(t *testing.T) {
	ctx := context.Background()
	client, pool := newClient(t)

	_, err := client.Enqueue(ctx, analyzeImage{}, &pgconveyor.EnqueueOpts{Queue: "Not Valid"})
	if !errors.Is(err, pgconveyor.ErrInvalidJob) {
		t.Fatalf("err = %v, want ErrInvalidJob", err)
	}
	if n := countJobs(t, pool); n != 0 {
		t.Fatalf("%d jobs, want 0", n)
	}
}

type namedArgs struct{ kind string }

func (a namedArgs) Kind() string { return a.kind }

// The client's validation must accept exactly what the database accepts: it
// never rejects a valid job, and every job the database would reject fails
// with ErrInvalidJob before reaching it.
func TestValidationAgreesWithTheDatabase(t *testing.T) {
	ctx := context.Background()
	client, pool := newClient(t)

	queues := []string{"a", "analysis", "a_1", strings.Repeat("q", 48), "", "A", "1a", "_a", "a-b", "a b", "á", strings.Repeat("q", 49)}
	kinds := []string{"k", "dermai.analyze_image", strings.Repeat("é", 255), strings.Repeat("k", 256)}

	for _, queue := range queues {
		for _, kind := range kinds {
			_, clientErr := client.Enqueue(ctx, namedArgs{kind}, &pgconveyor.EnqueueOpts{Queue: queue})

			dbQueue := queue
			if dbQueue == "" {
				dbQueue = pgconveyor.DefaultQueue
			}
			var id int64
			dbErr := pool.QueryRow(ctx, "SELECT conveyor.enqueue($1, $2)", dbQueue, kind).Scan(&id)

			rejectedEarly := errors.Is(clientErr, pgconveyor.ErrInvalidJob)
			if (dbErr == nil && clientErr != nil) || (dbErr != nil && !rejectedEarly) {
				t.Errorf("queue %q kind of %d chars: client err = %v, database err = %v",
					queue, len([]rune(kind)), clientErr, dbErr)
			}
		}
	}
}
