# pgconveyor

Background jobs in PostgreSQL with tested delivery guarantees. The queue protocol is a set of SQL functions, so Go and Python services enqueue and process jobs with the same semantics, and a job can be enqueued in the same transaction as the data it refers to.

> **Status: early development.** The schema, its migration runner and the SQL protocol (enqueue, claim, heartbeat, complete, fail, cancel) exist; so do the Go and Python clients and workers, with graceful shutdown. The CLI and metrics do not exist yet. The design is in [docs/design.md](docs/design.md); work is tracked in the issues and milestones of this repository.

## Why

[DermAI](https://github.com/wilmer-FP/dermai) analyzes images inside the HTTP request that uploads them: a slow analysis holds the request, and a crash leaves the analysis stuck. pgconveyor moves that work to background workers without adding a second stateful system next to PostgreSQL.

## Planned for v0.1

- Transactional enqueue, priorities, scheduled jobs and idempotency keys.
- At-least-once execution with leases and fencing by attempt number.
- Retries with exponential backoff and jitter; discarded jobs keep every error.
- Go worker runtime and `conveyorctl` CLI; thin Python client.
- Prometheus metrics and structured logs.
- A failure-injection suite for every documented guarantee, and reproducible benchmarks.

Details: [design](docs/design.md) · [ADR 0001: protocol in PostgreSQL](docs/adr/0001-protocol-in-postgresql-functions.md) · [ADR 0002: at-least-once with fencing](docs/adr/0002-at-least-once-with-attempt-fencing.md) · [ADR 0003: Go reference runtime](docs/adr/0003-go-as-reference-runtime.md) · [ADR 0004: threads in the Python worker](docs/adr/0004-threads-and-two-connections-in-python.md)

## Enqueuing from Go

```go
type AnalyzeImage struct {
	ImageID string `json:"image_id"`
}

func (AnalyzeImage) Kind() string { return "dermai.analyze_image" }

if _, err := migrate.Up(ctx, pool); err != nil { // once, at deploy time
	return err
}
client := pgconveyor.NewClient(pool)

// The job exists only if the transaction commits.
tx, err := pool.Begin(ctx)
if err != nil {
	return err
}
defer tx.Rollback(ctx)
// ... insert the analysis row with tx ...
if _, err := client.EnqueueTx(ctx, tx, AnalyzeImage{ImageID: id}, &pgconveyor.EnqueueOpts{
	Queue:          "analysis",
	IdempotencyKey: "analysis-" + id,
}); err != nil {
	return err
}
return tx.Commit(ctx)
```

Arguments are stored as a JSON object. Queue names, kinds and options are validated before reaching the database; invalid jobs fail with an error wrapping `pgconveyor.ErrInvalidJob`.

## Running a worker

```go
handlers := pgconveyor.NewHandlers()
pgconveyor.AddHandler(handlers, func(ctx context.Context, job *pgconveyor.Job[AnalyzeImage]) error {
	if job.Args.ImageID == "" {
		return pgconveyor.Cancel(errors.New("missing image id")) // discard, no retry
	}
	// ... analyze the image, honoring ctx ...
	return nil
})

worker, err := pgconveyor.NewWorker(pool, handlers, pgconveyor.WorkerConfig{
	Queue:           "analysis",
	Concurrency:     4,
	ShutdownTimeout: 20 * time.Second,
})
if err != nil {
	return err
}
ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
defer stop()
return worker.Run(ctx) // until a signal arrives and the worker has drained
```

- A worker claims jobs in batches up to its concurrency and wakes on `NOTIFY`, polling every second in case a notification is missed.
- Each running job heartbeats every third of its lease (default 30s). If the job is reclaimed, cancelled or its lease cannot be renewed, the handler's `ctx` is cancelled with `ErrJobLost` and its result is ignored.
- Returning `nil` completes the job. An error retries it after `min(1h, 5s·2^(attempt−1))` scaled by a random factor in [0.5, 1); `pgconveyor.RetryIn(d, err)` chooses the delay and `pgconveyor.Cancel(err)` discards the job. A panic is recovered and recorded as a failure.
- A handler whose results go to the same database can call `job.CompleteTx(ctx, tx)` right before `tx.Commit(ctx)`: the results and the completion commit together, or neither does and the job is retried.
- Jobs of a kind with no handler are retried, so a later deploy can still run them; arguments that do not decode into the handler's type discard the job.
- When `ctx` is cancelled the worker stops claiming and lets running jobs finish, still renewing their leases, for up to `ShutdownTimeout` (default 10s). Then it cancels the remaining handlers with `ErrWorkerStopped` and waits for them to return. Their attempts are not recorded as failures: the jobs are reclaimed once their leases expire. Under an orchestrator, keep `ShutdownTimeout` shorter than the time it allows before killing the process.

## Python

The [Python package](python/README.md) enqueues in a psycopg or SQLAlchemy transaction and runs handlers in threads, with the same leases, retries and shutdown as the Go worker. Its schema is the same, so either side can apply the migrations.

```python
pgconveyor.enqueue(session, "dermai.analyze_image", {"image_id": image_id}, queue="analysis")


def analyze_image(job: pgconveyor.Job) -> None:
    result = analyze(job.args["image_id"])
    with Session(engine) as session:
        save(session, result)
        job.complete(session)  # commits together with the result
        session.commit()


pgconveyor.Worker(DATABASE_URL, {"dermai.analyze_image": analyze_image}, queue="analysis").run()
```

It is not on PyPI yet. Install it from this repository:

```sh
pip install "pgconveyor @ git+https://github.com/wilmer-FP/pgconveyor#subdirectory=python"
```

## Development

Requires Go 1.26 or later and a PostgreSQL 16 or 17 server for the integration tests.

```sh
go vet ./...
golangci-lint run  # v2.15, configured in .golangci.yml
go test ./...      # integration tests are skipped without a database
```

To run the integration tests, point them at a server where the role can create databases and roles. Each test creates its own database and drops it afterwards.

```sh
export PGCONVEYOR_TEST_DATABASE_URL='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable'
export PGCONVEYOR_REQUIRE_DB=1   # fail instead of skipping when the URL is missing
go test -race ./...
```

The failure-injection tests in [`chaos/`](chaos/) kill worker processes during the normal run. The database restart test needs a server it may restart and a command that does it:

```sh
docker run -d --name pg -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:17
export PGCONVEYOR_TEST_PG_RESTART='docker restart pg'
go test -race -run TestWorkersSurviveDatabaseRestart -v ./chaos/
```

The SQL contract is pinned down by language-neutral test vectors in [`contract/`](contract/README.md), which every client must pass. The Python package has [its own checks](python/README.md#development).

Migrations live in `schema/migrations` as numbered SQL files, are embedded in the module and are applied by `migrate.Up`: in one transaction, under an advisory lock, recording a SHA-256 checksum of each file. An applied migration must never be edited; add a new one instead.

## Prior art

River (Go), Oban (Elixir), pg-boss (Node.js), Procrastinate (Python) and Conveyor (Deno/Node) solve the same problem and are mature. pgconveyor differs in defining its protocol in the database and in testing each guarantee by injecting the failure it covers; see [design § 3](docs/design.md#3-prior-art).

## License

[MIT](LICENSE)
