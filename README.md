# pgconveyor

Background jobs in PostgreSQL with tested delivery guarantees. The queue protocol is a set of SQL functions, so Go and Python services enqueue and process jobs with the same semantics, and a job can be enqueued in the same transaction as the data it refers to.

> **Status: 0.2.** The protocol, the Go and Python clients and workers, and the command line are complete and tested; [DermAI](https://github.com/wilmer-FP/dermai) runs its image analyses on them. The API may still change before 1.0.

## Why

DermAI used to analyze each image inside the HTTP request: a slow analysis held the request, and a crash left the analysis stuck. pgconveyor moves that work to background workers without adding a second stateful system next to PostgreSQL.

## Features

- Transactional enqueue, priorities, scheduled jobs and idempotency keys.
- At-least-once execution with leases, and fencing by attempt number so that a worker that comes back late cannot overwrite the result of its replacement.
- Exactly-once effects for handlers that write to the same database, by completing the job in their transaction.
- Retries with exponential backoff and jitter; discarded jobs keep every error.
- Workers for Go and Python with graceful shutdown.
- A command line to migrate, inspect, retry, cancel and prune.
- Prometheus metrics of the queues and of the workers, and structured logs.

## Guarantees

Each guarantee has a test that injects the failure it covers. They run in CI against PostgreSQL 16 and 17, except the last, which uses 17.

| Guarantee | How it is tested |
|---|---|
| No unfinished job is lost, and a job may repeat only after a crash | Workers killed with `SIGKILL` at random moments |
| A job enqueued in a rolled-back transaction never runs | Roll back after enqueuing |
| At most one worker can complete an attempt | Workers that outlive their lease; random concurrent calls |
| Retries stop at the limit, and every error is kept | Handlers that always fail |
| Unfinished jobs with the same idempotency key are not duplicated | Concurrent enqueues with one key |
| The queue survives a database restart | PostgreSQL restarted, and killed, under load |

Details in [section 7 of the design](docs/design.md#7-delivery-guarantees).

## Performance

On a desktop with a Ryzen 5 8500G and PostgreSQL 17 in Docker, one worker finishes 7,600 empty jobs per second with concurrency 64, an idle worker starts a job 2.8 ms (p50) after the enqueue call begins, and a million finished jobs in the table do not slow it down. Setup, ranges and how to repeat them: [docs/benchmarks.md](docs/benchmarks.md).

## Installation

Requires PostgreSQL 16 or 17, and Go 1.26 or Python 3.11 or later.

```sh
go get github.com/wilmer-FP/pgconveyor@v0.2.0
```

```sh
pip install https://github.com/wilmer-FP/pgconveyor/releases/download/v0.2.0/pgconveyor-0.2.0-py3-none-any.whl
```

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

## Operating the queue

[`conveyorctl`](conveyorctl/README.md) is a single executable that connects with the `DATABASE_URL` of the role that owns the schema.

```console
$ conveyorctl stats
QUEUE     AVAILABLE  RUNNING  SUCCEEDED  CANCELLED  DISCARDED  OLDEST WAITING
analysis          1        0          0          0          1  4s

$ conveyorctl list --state discarded
     ID  QUEUE     KIND                  STATE      ATTEMPT  RUN AT (UTC)         LAST ERROR
1000001  analysis  dermai.analyze_image  discarded  1/5      2026-12-30 19:32:58  CUDA out of memory

$ conveyorctl retry 1000001
retried job 1000001

$ conveyorctl prune --older-than 30d
deleted 1204 jobs
```

Finished jobs stay in the table until you prune them. The next section covers `conveyorctl serve-metrics`.

## Metrics and logs

`conveyorctl serve-metrics` exports the state of the queues to Prometheus, and each worker counts and times its own attempts:

```go
worker, err := pgconveyor.NewWorker(pool, handlers, pgconveyor.WorkerConfig{
	OnAttempt: metrics.NewObserver(prometheus.DefaultRegisterer),
	Logger:    slog.New(slog.NewJSONHandler(os.Stderr, nil)),
})
http.Handle("/metrics", promhttp.Handler())
```

```
conveyor_jobs{queue="analysis",state="available"} 3
conveyor_oldest_available_job_age_seconds{queue="analysis"} 12.5
conveyor_job_attempts_total{kind="dermai.analyze_image",outcome="succeeded",queue="analysis"} 2
conveyor_job_attempts_total{kind="dermai.analyze_image",outcome="retried",queue="analysis"} 1
conveyor_job_duration_seconds_sum{kind="dermai.analyze_image",queue="analysis"} 47.75
conveyor_job_duration_seconds_count{kind="dermai.analyze_image",queue="analysis"} 4
```

Three queries that answer the usual questions:

| Question | PromQL |
|---|---|
| Is anybody taking the jobs? | `conveyor_oldest_available_job_age_seconds > 300` |
| What share of the attempts fails? | `sum(rate(conveyor_job_attempts_total{outcome=~"retried\|discarded"}[5m])) / sum(rate(conveyor_job_attempts_total[5m]))` |
| How long do 95% of them take? | `histogram_quantile(0.95, sum by (kind, le) (rate(conveyor_job_duration_seconds_bucket[5m])))` |

[Section 12 of the design](docs/design.md#12-observability) describes each metric and why there is none for enqueued jobs. Every log record about a job says its queue, worker, id, kind and attempt.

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

The SQL contract is pinned down by language-neutral test vectors in [`contract/`](contract/README.md), which every client must pass. The Python package has [its own checks](python/README.md#development), and so does [`conveyorctl`](conveyorctl/README.md#development).

Migrations live in `schema/migrations` as numbered SQL files, are embedded in every client and are applied by `migrate.Up`, `pgconveyor.migrate` or `conveyorctl migrate`: in one transaction, under an advisory lock, recording a SHA-256 checksum of each file. An applied migration must never be edited; add a new one instead, copy it to the Python package and add its name to `conveyorctl/src/migrate.rs`. Tests fail if either is forgotten.

The design and its reasons are in [docs/design.md](docs/design.md) and five decision records: [the protocol in PostgreSQL](docs/adr/0001-protocol-in-postgresql-functions.md), [at-least-once with fencing](docs/adr/0002-at-least-once-with-attempt-fencing.md), [Go as the reference runtime](docs/adr/0003-go-as-reference-runtime.md), [threads in the Python worker](docs/adr/0004-threads-and-two-connections-in-python.md) and [Rust for the command line](docs/adr/0005-conveyorctl-in-rust.md). Changes are listed in the [changelog](CHANGELOG.md).

To release a version, set it in `python/pyproject.toml` and `conveyorctl/Cargo.toml`, add its section to the changelog and push the tag `vX.Y.Z`; a workflow checks that they agree and publishes the release.

## Prior art

River (Go), Oban (Elixir), pg-boss (Node.js), Procrastinate (Python) and Conveyor (Deno/Node) solve the same problem and are mature. pgconveyor differs in defining its protocol in the database and in testing each guarantee by injecting the failure it covers; see [design § 3](docs/design.md#3-prior-art).

## License

[MIT](LICENSE)
