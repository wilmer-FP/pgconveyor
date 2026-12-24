package property

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// auditSQL records every change of a job. The row lock serializes changes of
// the same job, so seq gives their order.
const auditSQL = `
CREATE TABLE audit (
	seq bigserial, job_id bigint, old_state text, new_state text,
	old_attempt int, new_attempt int, max_attempts int, new_errors int,
	had_expired boolean
);
CREATE FUNCTION audit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	INSERT INTO public.audit (job_id, old_state, new_state, old_attempt, new_attempt, max_attempts,
		new_errors, had_expired)
	VALUES (NEW.id, CASE WHEN TG_OP = 'UPDATE' THEN OLD.state END, NEW.state,
		CASE WHEN TG_OP = 'UPDATE' THEN OLD.attempt END, NEW.attempt, NEW.max_attempts,
		jsonb_array_length(NEW.errors) - CASE WHEN TG_OP = 'UPDATE' THEN jsonb_array_length(OLD.errors) ELSE 0 END,
		TG_OP = 'UPDATE' AND coalesce(OLD.lease_expires_at <= now(), false));
	RETURN NULL;
END $$;
CREATE TRIGGER audit AFTER INSERT OR UPDATE ON conveyor.jobs FOR EACH ROW EXECUTE FUNCTION audit();
CREATE FUNCTION forbid_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	RAISE EXCEPTION 'job % deleted', OLD.id;
END $$;
CREATE TRIGGER forbid_delete BEFORE DELETE ON conveyor.jobs FOR EACH ROW EXECUTE FUNCTION forbid_delete();`

type token struct {
	id      int64
	attempt int32
}

// history is what the callers were told, as opposed to the audit table, which
// says what happened.
type history struct {
	mu       sync.Mutex
	enqueued map[int64]bool
	claims   map[token]int      // how many callers were given the attempt
	endings  map[int64][]string // "state/attempt" for each call that said it ended the job
}

func (h *history) record(f func()) {
	h.mu.Lock()
	defer h.mu.Unlock()
	f()
}

// TestInvariantsHoldUnderConcurrency has several callers make random calls at
// once, including calls with attempts they have already lost, while leases
// expire under them. Then it checks the invariants of the design: no job is
// lost, each attempt has one owner, and terminal states are final.
func TestInvariantsHoldUnderConcurrency(t *testing.T) {
	const callers, calls = 8, 600
	pool := newPool(t, callers)
	if _, err := pool.Exec(t.Context(), auditSQL); err != nil {
		t.Fatal(err)
	}
	base := seed(t)
	h := &history{enqueued: map[int64]bool{}, claims: map[token]int{}, endings: map[int64][]string{}}

	var wg sync.WaitGroup
	for n := range uint64(callers) {
		wg.Go(func() {
			c := &caller{pool: pool, history: h, rng: rand.New(rand.NewPCG(base, n))}
			for range calls {
				if err := c.step(t.Context()); err != nil {
					t.Errorf("caller %d: %v", n, err)
					return
				}
			}
		})
	}
	wg.Wait()
	drain(t, pool, h)
	if t.Failed() {
		return
	}

	for tok, owners := range h.claims {
		if owners != 1 {
			t.Errorf("attempt %d of job %d was given to %d callers", tok.attempt, tok.id, owners)
		}
	}
	for id, endings := range h.endings {
		if len(endings) > 1 {
			t.Errorf("job %d ended more than once: %v", id, endings)
		}
	}
	checkTable(t, pool, h)
	checkAudit(t, pool, h)
}

type caller struct {
	pool    *pgxpool.Pool
	history *history
	rng     *rand.Rand
	held    []token // every attempt this caller was ever given
}

func (c *caller) step(ctx context.Context) error {
	n := c.rng.IntN(100)
	switch {
	case n < 25 || len(c.held) == 0 && n < 50:
		return c.enqueue(ctx)
	case n < 50 || len(c.held) == 0:
		return c.claim(ctx, pick(c.rng, "a", "b"), 1+c.rng.IntN(4))
	}

	// Mostly recent attempts; the older ones have usually been lost.
	recent := c.held[max(0, len(c.held)-6):]
	tok := pick(c.rng, recent...)
	switch {
	case n < 58:
		var owned bool
		return c.queryRow(ctx, &owned, "SELECT conveyor.heartbeat($1, $2, $3)", tok.id, tok.attempt, lease)
	case n < 70:
		return c.complete(ctx, tok)
	case n < 82:
		return c.fail(ctx, tok, c.rng.IntN(5) == 0)
	case n < 86:
		var cancelled bool
		err := c.queryRow(ctx, &cancelled, "SELECT conveyor.cancel($1)", tok.id)
		if cancelled {
			c.ended(token{tok.id, 0}, "cancelled") // a job is cancelled whatever its attempt
		}
		return err
	default:
		_, err := c.pool.Exec(ctx, expireLease, tok.id)
		return err
	}
}

const expireLease = `UPDATE conveyor.jobs SET lease_expires_at = now() - interval '1 second'
	WHERE id = $1 AND state = 'running'`

func (c *caller) enqueue(ctx context.Context) error {
	var id int64
	err := c.queryRow(ctx, &id, `SELECT conveyor.enqueue(queue => $1, kind => 'test', priority => $2,
		max_attempts => $3, idempotency_key => $4)`, pick(c.rng, "a", "b"), pick[int16](c.rng, 0, 0, 1),
		1+c.rng.IntN(3), pick(c.rng, nil, new("k1"), new("k2")))
	if err == nil {
		c.history.record(func() { c.history.enqueued[id] = true })
	}
	return err
}

func (c *caller) claim(ctx context.Context, queue string, batch int) error {
	rows, err := c.pool.Query(ctx, "SELECT id, attempt FROM conveyor.claim($1, 'worker', $2, $3)", queue, batch, lease)
	if err != nil {
		return err
	}
	claimed, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (tok token, err error) {
		return tok, row.Scan(&tok.id, &tok.attempt)
	})
	c.held = append(c.held, claimed...)
	c.history.record(func() {
		for _, tok := range claimed {
			c.history.claims[tok]++
		}
	})
	return err
}

func (c *caller) complete(ctx context.Context, tok token) error {
	var owned bool
	err := c.queryRow(ctx, &owned, "SELECT conveyor.complete($1, $2)", tok.id, tok.attempt)
	if owned {
		c.ended(tok, "succeeded")
	}
	return err
}

func (c *caller) fail(ctx context.Context, tok token, discard bool) error {
	var state *string
	err := c.queryRow(ctx, &state, "SELECT conveyor.fail($1, $2, 'boom', NULL, $3)::text", tok.id, tok.attempt, discard)
	if state != nil && *state == "discarded" {
		c.ended(tok, *state)
	}
	return err
}

func (c *caller) ended(tok token, state string) {
	ending := fmt.Sprintf("%s/%d", state, tok.attempt)
	c.history.record(func() { c.history.endings[tok.id] = append(c.history.endings[tok.id], ending) })
}

func (c *caller) queryRow(ctx context.Context, dest any, sql string, args ...any) error {
	if err := c.pool.QueryRow(ctx, sql, args...).Scan(dest); err != nil {
		return fmt.Errorf("%s %v: %w", sql, args, err)
	}
	return nil
}

// drain expires every lease and completes whatever can be claimed, as workers
// started after a crash would, until no job is left unfinished.
func drain(t *testing.T, pool *pgxpool.Pool, h *history) {
	t.Helper()
	c := &caller{pool: pool, history: h}
	deadline := time.Now().Add(30 * time.Second)
	for {
		var unfinished int
		if _, err := pool.Exec(t.Context(), "UPDATE conveyor.jobs SET lease_expires_at = now() WHERE state = 'running'"); err != nil {
			t.Fatal(err)
		}
		c.held = nil
		for _, queue := range []string{"a", "b"} {
			if err := c.claim(t.Context(), queue, 100); err != nil {
				t.Fatal(err)
			}
		}
		for _, tok := range c.held {
			if err := c.complete(t.Context(), tok); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.queryRow(t.Context(), &unfinished,
			"SELECT count(*) FROM conveyor.jobs WHERE state IN ('available', 'running')"); err != nil {
			t.Fatal(err)
		}
		if unfinished == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d jobs can be neither claimed nor finished", unfinished)
		}
	}
}

// checkTable checks that the jobs in the table are the ones the callers were
// given ids for, and that what callers were told is what the table says.
func checkTable(t *testing.T, pool *pgxpool.Pool, h *history) {
	t.Helper()
	rows, err := pool.Query(t.Context(), `SELECT id, state::text,
		state || '/' || CASE state WHEN 'cancelled' THEN 0 ELSE attempt END FROM conveyor.jobs`)
	if err != nil {
		t.Fatal(err)
	}
	var id int64
	var state, ending string
	found := map[int64]bool{}
	_, err = pgx.ForEachRow(rows, []any{&id, &state, &ending}, func() error {
		found[id] = true
		if !h.enqueued[id] {
			t.Errorf("job %d exists but no caller was given its id", id)
		}
		// A job discarded by claim, after its last lease expired, ends without telling anyone.
		if endings := h.endings[id]; !slices.Equal(endings, []string{ending}) && (len(endings) > 0 || state != "discarded") {
			t.Errorf("job %d ended as %s, but the callers were told %v", id, ending, endings)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for id := range h.enqueued {
		if !found[id] {
			t.Errorf("job %d was enqueued but does not exist", id)
		}
	}
	t.Logf("%d jobs, %d claims", len(found), len(h.claims))
}

type change struct {
	JobID                  int64
	OldState, NewState     string
	OldAttempt, NewAttempt int32
	MaxAttempts, NewErrors int32
	HadExpired             bool // the lease had run out before the change
}

// legal reports whether the state machine of the design allows the change.
func (c change) legal() bool {
	if c.NewAttempt > c.MaxAttempts {
		return false
	}
	reclaimed := c.NewAttempt == c.OldAttempt+1 && c.NewErrors == 1 && c.HadExpired
	switch c.OldState + " → " + c.NewState {
	case " → available":
		return c.NewAttempt == 0 && c.NewErrors == 0
	case "available → running":
		return c.NewAttempt == c.OldAttempt+1 && c.NewErrors == 0
	case "running → running": // a heartbeat, an expiry made by the test, or a reclaim
		return c.NewAttempt == c.OldAttempt && c.NewErrors == 0 || reclaimed
	case "running → available", "running → discarded":
		return c.NewAttempt == c.OldAttempt && c.NewErrors == 1
	case "running → succeeded", "running → cancelled", "available → cancelled":
		return c.NewAttempt == c.OldAttempt && c.NewErrors == 0
	}
	return false
}

func checkAudit(t *testing.T, pool *pgxpool.Pool, h *history) {
	t.Helper()
	rows, err := pool.Query(t.Context(), `SELECT job_id, coalesce(old_state, '') AS old_state, new_state,
		coalesce(old_attempt, 0) AS old_attempt, new_attempt, max_attempts, new_errors, had_expired
		FROM audit ORDER BY seq`)
	if err != nil {
		t.Fatal(err)
	}
	changes, err := pgx.CollectRows(rows, pgx.RowToStructByName[change])
	if err != nil {
		t.Fatal(err)
	}
	attempts := 0
	for _, c := range changes {
		if !c.legal() {
			t.Errorf("illegal change: %+v", c)
		}
		if c.NewAttempt == c.OldAttempt+1 {
			attempts++
		}
	}
	if attempts != len(h.claims) {
		t.Errorf("%d attempts started, but callers were given %d", attempts, len(h.claims))
	}
	t.Logf("%d changes", len(changes))
}
