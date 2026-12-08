// Package pgconveyor is a PostgreSQL-native job queue. Jobs are rows in the
// conveyor.jobs table and every state change goes through the SQL functions
// installed by package migrate, so producers and workers written in other
// languages share one protocol.
package pgconveyor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DefaultQueue is used when EnqueueOpts leaves Queue empty.
const DefaultQueue = "default"

// ErrInvalidJob is wrapped by every validation error returned before a job
// reaches the database.
var ErrInvalidJob = errors.New("pgconveyor: invalid job")

// JobArgs is the payload of a job. Kind names the job type that workers
// dispatch on; the value itself is stored as a JSON object.
type JobArgs interface {
	Kind() string
}

// EnqueueOpts overrides the defaults of a single enqueue. The zero value
// means: queue "default", priority 0, run now, 5 attempts, no idempotency key.
type EnqueueOpts struct {
	// Queue must be 1 to 48 characters of lowercase letters, digits and
	// underscores, starting with a letter.
	Queue string
	// Priority orders jobs within a queue; higher runs first.
	Priority int16
	// RunAt delays the job until this time. Zero means now.
	RunAt time.Time
	// MaxAttempts is the number of attempts before the job is discarded.
	// Zero means 5.
	MaxAttempts int
	// IdempotencyKey, when set, makes enqueue return the existing job while
	// an unfinished job in the same queue holds the key.
	IdempotencyKey string
}

// Client enqueues jobs.
type Client struct {
	pool *pgxpool.Pool
}

// NewClient returns a client that runs each Enqueue in its own transaction
// on pool. EnqueueTx does not use the pool.
func NewClient(pool *pgxpool.Pool) *Client {
	return &Client{pool: pool}
}

// Enqueue inserts a job and returns its id. With an idempotency key held by
// an unfinished job, it returns that job's id instead.
func (c *Client) Enqueue(ctx context.Context, args JobArgs, opts *EnqueueOpts) (int64, error) {
	return enqueue(ctx, c.pool, args, opts)
}

// EnqueueTx inserts a job in the caller's transaction: the job exists, and
// workers are notified, only if tx commits.
func (c *Client) EnqueueTx(ctx context.Context, tx pgx.Tx, args JobArgs, opts *EnqueueOpts) (int64, error) {
	return enqueue(ctx, tx, args, opts)
}

type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type enqueueParams struct {
	queue          string
	kind           string
	args           []byte
	runAt          *time.Time
	priority       int16
	maxAttempts    *int32
	idempotencyKey *string
}

func enqueue(ctx context.Context, db queryRower, args JobArgs, opts *EnqueueOpts) (int64, error) {
	p, err := buildEnqueueParams(args, opts)
	if err != nil {
		return 0, err
	}
	var id int64
	err = db.QueryRow(ctx, `SELECT conveyor.enqueue(
		queue => $1, kind => $2, args => $3, run_at => $4,
		priority => $5, max_attempts => $6, idempotency_key => $7)`,
		p.queue, p.kind, json.RawMessage(p.args), p.runAt, p.priority, p.maxAttempts, p.idempotencyKey,
	).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("pgconveyor: enqueue %s: %w", p.kind, err)
	}
	return id, nil
}

var queueName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,47}$`)

func buildEnqueueParams(args JobArgs, opts *EnqueueOpts) (enqueueParams, error) {
	if opts == nil {
		opts = &EnqueueOpts{}
	}
	if args == nil {
		return enqueueParams{}, fmt.Errorf("%w: args are nil", ErrInvalidJob)
	}

	p := enqueueParams{queue: opts.Queue, kind: args.Kind(), priority: opts.Priority}
	if p.queue == "" {
		p.queue = DefaultQueue
	}
	if !queueName.MatchString(p.queue) {
		return p, fmt.Errorf("%w: queue %q must be 1 to 48 lowercase letters, digits or underscores, starting with a letter",
			ErrInvalidJob, p.queue)
	}
	if n := utf8.RuneCountInString(p.kind); n < 1 || n > 255 {
		return p, fmt.Errorf("%w: kind must be 1 to 255 characters, got %d", ErrInvalidJob, n)
	}

	encoded, err := json.Marshal(args)
	if err != nil {
		return p, fmt.Errorf("%w: encode args of %s: %w", ErrInvalidJob, p.kind, err)
	}
	if !bytes.HasPrefix(encoded, []byte("{")) {
		return p, fmt.Errorf("%w: args of %s must encode to a JSON object, got %s", ErrInvalidJob, p.kind, encoded)
	}
	p.args = encoded

	if !opts.RunAt.IsZero() {
		p.runAt = &opts.RunAt
	}
	switch {
	case opts.MaxAttempts < 0:
		return p, fmt.Errorf("%w: max attempts must be positive, got %d", ErrInvalidJob, opts.MaxAttempts)
	case opts.MaxAttempts > math.MaxInt32:
		return p, fmt.Errorf("%w: max attempts must fit in 32 bits, got %d", ErrInvalidJob, opts.MaxAttempts)
	case opts.MaxAttempts > 0:
		n := int32(opts.MaxAttempts)
		p.maxAttempts = &n
	}
	if opts.IdempotencyKey != "" {
		if n := utf8.RuneCountInString(opts.IdempotencyKey); n > 255 {
			return p, fmt.Errorf("%w: idempotency key must be at most 255 characters, got %d", ErrInvalidJob, n)
		}
		p.idempotencyKey = &opts.IdempotencyKey
	}
	return p, nil
}
