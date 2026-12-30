package property

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// job is what the model knows about a job, and what a snapshot of the table
// says about it.
type job struct {
	ID          int64
	Queue       string
	Priority    int16
	MaxAttempts int32
	Key         *string
	State       string
	Attempt     int32
	Errors      []string
	Due         bool // run_at has passed
	Expired     bool // the lease has run out
	RunAt       time.Time
}

func (j *job) unfinished() bool { return j.State == "available" || j.State == "running" }

func (j *job) finish(state string) {
	j.State = state
	j.Expired = false
}

// model is a second, much simpler implementation of the queue: a list of jobs
// changed by one caller at a time.
type model struct {
	jobs []*job // by id
}

func (m *model) find(id int64) *job {
	for _, j := range m.jobs {
		if j.ID == id {
			return j
		}
	}
	return nil
}

// owned returns the job if attempt still owns it.
func (m *model) owned(id int64, attempt int32) *job {
	if j := m.find(id); j != nil && j.State == "running" && j.Attempt == attempt {
		return j
	}
	return nil
}

func (m *model) enqueue(id int64, j job) (wantID int64) {
	if j.Key != nil {
		for _, other := range m.jobs {
			if other.unfinished() && other.Queue == j.Queue && other.Key != nil && *other.Key == *j.Key {
				return other.ID
			}
		}
	}
	j.ID, j.State = id, "available"
	m.jobs = append(m.jobs, &j)
	return id
}

// claim returns "id/attempt" for each claimed job, in order.
func (m *model) claim(queue string, batch int) []string {
	var candidates []*job
	for _, j := range m.jobs {
		if j.Queue != queue {
			continue
		}
		switch {
		case j.State == "running" && j.Expired && j.Attempt >= j.MaxAttempts:
			j.Errors = append(j.Errors, "lease expired")
			j.finish("discarded")
		case j.State == "running" && j.Expired, j.State == "available" && j.Due:
			candidates = append(candidates, j)
		}
	}
	slices.SortFunc(candidates, func(a, b *job) int {
		return cmp.Or(cmp.Compare(b.Priority, a.Priority), a.RunAt.Compare(b.RunAt), cmp.Compare(a.ID, b.ID))
	})

	claimed := []string{}
	for _, j := range candidates[:min(batch, len(candidates))] {
		if j.State == "running" {
			j.Errors = append(j.Errors, "lease expired")
		}
		j.State, j.Expired = "running", false
		j.Attempt++
		claimed = append(claimed, fmt.Sprintf("%d/%d", j.ID, j.Attempt))
	}
	return claimed
}

func (m *model) heartbeat(id int64, attempt int32) bool {
	j := m.owned(id, attempt)
	if j == nil {
		return false
	}
	j.Expired = false
	return true
}

func (m *model) complete(id int64, attempt int32) bool {
	j := m.owned(id, attempt)
	if j == nil {
		return false
	}
	j.finish("succeeded")
	return true
}

func (m *model) fail(id int64, attempt int32, message string, delayed, discard bool) string {
	j := m.owned(id, attempt)
	if j == nil {
		return "<nil>"
	}
	j.Errors = append(j.Errors, message)
	if discard || j.Attempt >= j.MaxAttempts {
		j.finish("discarded")
	} else {
		j.State, j.Expired, j.Due = "available", false, !delayed
	}
	return j.State
}

func (m *model) cancel(id int64) bool {
	j := m.find(id)
	if j == nil || !j.unfinished() {
		return false
	}
	j.finish("cancelled")
	return true
}

func (m *model) retry(id int64, attempts int32) string {
	j := m.find(id)
	if j == nil || j.State != "discarded" {
		return "false"
	}
	for _, other := range m.jobs {
		if j.Key != nil && other.unfinished() && other.Queue == j.Queue && other.Key != nil && *other.Key == *j.Key {
			return "key taken"
		}
	}
	j.State, j.Due = "available", true
	j.MaxAttempts = max(j.MaxAttempts, j.Attempt+attempts)
	return "true"
}

// TestFunctionsMatchTheModel runs random calls against PostgreSQL and the
// model, and compares every result and, after every call, the whole table.
func TestFunctionsMatchTheModel(t *testing.T) {
	const sequences, steps = 30, 150
	pool := newPool(t, 1)
	base := seed(t)

	for n := range uint64(sequences) {
		if _, err := pool.Exec(t.Context(), "TRUNCATE conveyor.jobs RESTART IDENTITY"); err != nil {
			t.Fatal(err)
		}
		r := &modelRun{t: t, pool: pool, rng: rand.New(rand.NewPCG(base, n))}
		for range steps {
			r.step()
			r.compareTables()
			if t.Failed() {
				t.Fatalf("sequence %d of seed %d:\n%s", n, base, strings.Join(r.log, "\n"))
			}
		}
	}
}

type modelRun struct {
	t     *testing.T
	pool  *pgxpool.Pool
	rng   *rand.Rand
	model model
	log   []string
}

func (r *modelRun) step() {
	id, attempt := r.anyToken()
	switch n := r.rng.IntN(100); {
	case n < 25:
		r.enqueue()
	case n < 50:
		queue, batch := pick(r.rng, "a", "b"), 1+r.rng.IntN(3)
		r.compare(fmt.Sprintf("claim(%s, %d)", queue, batch), r.model.claim(queue, batch), r.claim(queue, batch))
	case n < 58:
		r.compare(fmt.Sprintf("heartbeat(%d, %d)", id, attempt), r.model.heartbeat(id, attempt),
			query[bool](r, "SELECT conveyor.heartbeat($1, $2, $3)", id, attempt, lease))
	case n < 68:
		r.compare(fmt.Sprintf("complete(%d, %d)", id, attempt), r.model.complete(id, attempt),
			query[bool](r, "SELECT conveyor.complete($1, $2)", id, attempt))
	case n < 82:
		message, delayed, discard := fmt.Sprintf("error %d", len(r.log)), r.rng.IntN(3) == 0, r.rng.IntN(5) == 0
		delay := time.Duration(0)
		if delayed {
			delay = time.Hour
		}
		r.compare(fmt.Sprintf("fail(%d, %d, delayed=%t, discard=%t)", id, attempt, delayed, discard),
			r.model.fail(id, attempt, message, delayed, discard),
			query[string](r, "SELECT coalesce(conveyor.fail($1, $2, $3, $4, $5)::text, '<nil>')",
				id, attempt, message, delay, discard))
	case n < 86:
		r.compare(fmt.Sprintf("cancel(%d)", id), r.model.cancel(id),
			query[bool](r, "SELECT conveyor.cancel($1)", id))
	case n < 90:
		id, attempts := r.anyDiscarded(id), 1+r.rng.Int32N(2)
		r.compare(fmt.Sprintf("retry(%d, %d)", id, attempts), r.model.retry(id, attempts), r.retry(id, attempts))
	case n < 96:
		r.log = append(r.log, fmt.Sprintf("the lease of %d expires", id))
		if j := r.model.find(id); j != nil && j.State == "running" {
			j.Expired = true
		}
		r.exec("UPDATE conveyor.jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1 AND state = 'running'", id)
	default:
		r.log = append(r.log, fmt.Sprintf("%d becomes due", id))
		if j := r.model.find(id); j != nil {
			j.Due = true
		}
		r.exec("UPDATE conveyor.jobs SET run_at = now() - $2::interval WHERE id = $1", id, r.someTime())
	}
}

// anyToken returns a job and an attempt number: usually the current one,
// sometimes one that a worker held before, or that nobody has held yet.
func (r *modelRun) anyToken() (id int64, attempt int32) {
	if len(r.model.jobs) == 0 {
		return 1, 1
	}
	j := pick(r.rng, r.model.jobs...)
	if running := r.running(); len(running) > 0 && r.rng.IntN(3) > 0 {
		j = pick(r.rng, running...)
	}
	return j.ID, j.Attempt + pick[int32](r.rng, 0, 0, 0, 0, -1, 1)
}

func (r *modelRun) running() []*job { return r.inState("running") }

// anyDiscarded returns a discarded job, or now and then the one given.
func (r *modelRun) anyDiscarded(id int64) int64 {
	if discarded := r.inState("discarded"); len(discarded) > 0 && r.rng.IntN(5) > 0 {
		return pick(r.rng, discarded...).ID
	}
	return id
}

func (r *modelRun) inState(state string) []*job {
	var jobs []*job
	for _, j := range r.model.jobs {
		if j.State == state {
			jobs = append(jobs, j)
		}
	}
	return jobs
}

func (r *modelRun) someTime() time.Duration {
	return time.Duration(1+r.rng.IntN(5)) * time.Minute
}

func (r *modelRun) enqueue() {
	j := job{
		Queue:       pick(r.rng, "a", "b"),
		Priority:    pick[int16](r.rng, 0, 0, 1, -1),
		MaxAttempts: 1 + r.rng.Int32N(3),
		Key:         pick(r.rng, nil, nil, new("k1"), new("k2")),
		Due:         true,
	}
	var runIn *time.Duration
	switch r.rng.IntN(4) {
	case 0:
		runIn, j.Due = new(time.Hour), false
	case 1:
		runIn = new(-r.someTime())
	}
	id := query[int64](r, `SELECT conveyor.enqueue(queue => $1, kind => 'test', run_at => now() + $2::interval,
		priority => $3, max_attempts => $4, idempotency_key => $5)`, j.Queue, runIn, j.Priority, j.MaxAttempts, j.Key)
	call := fmt.Sprintf("enqueue(%s, priority=%d, max=%d, due=%t)", j.Queue, j.Priority, j.MaxAttempts, j.Due)
	if j.Key != nil {
		call = strings.TrimSuffix(call, ")") + ", key=" + *j.Key + ")"
	}
	r.compare(call, r.model.enqueue(id, j), id)
}

func (r *modelRun) claim(queue string, batch int) []string {
	rows, err := r.pool.Query(context.Background(),
		"SELECT id || '/' || attempt FROM conveyor.claim($1, 'worker', $2, $3)", queue, batch, lease)
	if err != nil {
		r.t.Fatal(err)
	}
	claimed, err := pgx.AppendRows([]string{}, rows, pgx.RowTo[string])
	if err != nil {
		r.t.Fatal(err)
	}
	return claimed
}

func (r *modelRun) retry(id int64, attempts int32) string {
	var retried bool
	err := r.pool.QueryRow(context.Background(), "SELECT conveyor.retry($1, $2)", id, attempts).Scan(&retried)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return "key taken"
	}
	if err != nil {
		r.t.Fatal(err)
	}
	return fmt.Sprint(retried)
}

func (r *modelRun) compare(call string, want, got any) {
	r.log = append(r.log, fmt.Sprintf("%s = %v", call, got))
	if fmt.Sprint(want) != fmt.Sprint(got) {
		r.t.Errorf("%s = %v, but the model says %v", call, got, want)
	}
}

func (r *modelRun) compareTables() {
	rows, err := r.pool.Query(context.Background(), `
		SELECT id, queue, priority, max_attempts, idempotency_key AS key, state::text, attempt,
			ARRAY(SELECT e->>'message' FROM jsonb_array_elements(errors) WITH ORDINALITY AS a (e, n) ORDER BY n) AS errors,
			run_at <= now() AS due, coalesce(lease_expires_at <= now(), false) AS expired, run_at
		FROM conveyor.jobs ORDER BY id`)
	if err != nil {
		r.t.Fatal(err)
	}
	table, err := pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[job])
	if err != nil {
		r.t.Fatal(err)
	}
	if len(table) != len(r.model.jobs) {
		r.t.Errorf("%d jobs in the table, but the model has %d", len(table), len(r.model.jobs))
		return
	}
	for i, got := range table {
		want := r.model.jobs[i]
		want.RunAt = got.RunAt // PostgreSQL's clock sets it; the model only needs the order
		if g, w := describe(got), describe(want); g != w {
			r.t.Errorf("job is\n  %s\nbut the model says\n  %s", g, w)
		}
	}
	bad := query[int](r, `SELECT count(*) FROM conveyor.jobs
		WHERE (finished_at IS NULL) <> (state IN ('available', 'running'))
			OR (lease_expires_at IS NOT NULL) <> (state = 'running')`)
	if bad != 0 {
		r.t.Errorf("%d jobs with finished_at or lease_expires_at that do not match their state", bad)
	}
}

func describe(j *job) string {
	key := "-"
	if j.Key != nil {
		key = *j.Key
	}
	return fmt.Sprintf("id=%d queue=%s priority=%d attempt=%d/%d key=%s state=%s due=%t expired=%t errors=%q",
		j.ID, j.Queue, j.Priority, j.Attempt, j.MaxAttempts, key, j.State, j.Due, j.Expired, j.Errors)
}

func (r *modelRun) exec(sql string, args ...any) {
	if _, err := r.pool.Exec(context.Background(), sql, args...); err != nil {
		r.t.Fatal(err)
	}
}

func query[T any](r *modelRun, sql string, args ...any) T {
	r.t.Helper()
	var v T
	if err := r.pool.QueryRow(context.Background(), sql, args...).Scan(&v); err != nil {
		r.t.Fatalf("%s: %v", sql, err)
	}
	return v
}
