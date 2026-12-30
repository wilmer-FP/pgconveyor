# pgconveyor — design

Status: **implemented** · Last updated: 2026-12-30

pgconveyor is a background job queue that lives in PostgreSQL. Its protocol is a set of SQL functions, so a Go service and a Python service enqueue and process jobs with the same semantics. Go is the reference implementation; a small Python client lets [DermAI](https://github.com/wilmer-FP/dermai) move image analysis out of the HTTP request.

## 1. Problem

When this design was written, DermAI analyzed an image inside the request that asked for it. The analysis takes from under a second (OpenCV heuristic) to several seconds (U-Net on CPU), so:

- the request holds a server thread for the whole analysis, and slow analyses risk client timeouts;
- if the process dies mid-analysis, the analysis stays `processing` forever: nothing retries it;
- there is no way to retry a failed analysis with backoff or to cap concurrent analyses.

DermAI already runs PostgreSQL and already models analyses as `pending → processing → completed | failed`. Adding Redis or a message broker only for this would add a second stateful system to operate and back up.

## 2. Goals and non-goals

**Goals for v0.1**

1. **Transactional enqueue.** A job can be inserted in the same transaction as the data it refers to: either both exist or neither does.
2. **At-least-once execution.** A job that was enqueued is eventually run to completion, cancelled or discarded after its last attempt, even if workers crash.
3. **No duplicate concurrent owners.** At any moment at most one worker holds a valid lease on a job; a worker whose lease expired cannot complete the job.
4. **Retries** with exponential backoff and jitter, and a per-job maximum number of attempts.
5. **Scheduling and priority:** run no earlier than `run_at`; higher priority first within a queue.
6. **Idempotency keys:** enqueueing the same key twice while the first job is unfinished returns the existing job.
7. **Cancellation** of jobs that have not finished.
8. **Observability:** logs. Prometheus metrics moved to v0.2.
9. **Language-agnostic protocol:** any client that can call SQL functions gets the same behavior.
10. **Documented, tested guarantees:** each guarantee above has an automated test that injects the failure it protects against.

**Non-goals for v0.1**

- *Exactly-once execution.* Not achievable in general; section 7 documents how handlers get exactly-once *effects* on the same database.
- Recurring (cron) jobs, workflows or job dependencies.
- A web dashboard. The CLI moved to v0.2.
- Throughput beyond what a single PostgreSQL primary sustains; the benchmark documents where that limit is on a stated machine.

## 3. Prior art

PostgreSQL-backed queues are a solved problem in several ecosystems: River (Go), Oban (Elixir), pg-boss (Node.js), Procrastinate (Python), Conveyor (Deno/Node). They share the core technique used here: `SELECT … FOR UPDATE SKIP LOCKED` to claim rows without blocking other workers.

pgconveyor does not aim to replace them. What it does differently:

- the protocol is defined **in the database**, as SQL functions with a written contract, and the same contract tests run against the Go and the Python clients;
- every delivery guarantee is backed by a **failure-injection test** (killed workers, restarted database, broken connections), and the guarantees are written down as falsifiable statements;
- it is built together with a real consumer (DermAI), so the API is shaped by an actual integration.

## 4. Architecture

```
 DermAI API (Python)                  PostgreSQL                       Workers
┌──────────────────────┐   enqueue()  ┌───────────────────────────┐ claim()     ┌───────────────────────┐
│ INSERT analysis      │ ───────────▶ │ schema conveyor           │ ◀────────── │ DermAI worker (Python)│
│ + enqueue, same tx   │              │  · jobs table             │ heartbeat() │  runs the analysis     │
└──────────────────────┘              │  · enqueue / claim /      │ complete()  └───────────────────────┘
                                      │    heartbeat / complete / │ fail()      ┌───────────────────────┐
 conveyorctl (Rust CLI)               │    fail / cancel / retry  │ ◀────────── │ Go worker (SDK)       │
  migrate · stats · list · show ────▶ │  · NOTIFY on enqueue      │             │  reference runtime    │
  retry · cancel · prune              └───────────────────────────┘             └───────────────────────┘
                                                   ▲  metrics (queue depth, ages)
                                       conveyorctl serve-metrics ── Prometheus
```

| Component | Language | Responsibility |
|---|---|---|
| `schema/` | SQL | Table, indexes, functions, versioned migrations |
| `pgconveyor` (module root) | Go | Client (enqueue, enqueue in a transaction) and worker runtime |
| `conveyorctl/` (v0.2) | Rust | Migrations, inspection, manual retry/cancel, pruning, metrics endpoint ([ADR 0005](adr/0005-conveyorctl-in-rust.md)) |
| `python/` | Python | Thin client: enqueue in a SQLAlchemy session; worker loop |

There is no required background daemon: an expired lease is reclaimed by the next `claim()` (section 6), so correctness does not depend on a separate process being alive. Pruning old jobs and exporting metrics are operational tasks for `conveyorctl`.

## 5. Data model

One table, `conveyor.jobs`:

| Column | Type | Notes |
|---|---|---|
| `id` | `bigint` identity | |
| `queue` | `text` | e.g. `analysis` |
| `kind` | `text` | handler name, e.g. `dermai.analyze_image` |
| `args` | `jsonb` | handler input; treated as untrusted data |
| `state` | enum | `available`, `running`, `succeeded`, `cancelled`, `discarded` |
| `priority` | `smallint` | higher runs first |
| `run_at` | `timestamptz` | not before this time |
| `attempt` | `integer` | incremented on every claim; also the fencing token |
| `max_attempts` | `integer` | default 5 |
| `lease_expires_at` | `timestamptz` | set while `running` |
| `worker_id` | `text` | current owner, for inspection |
| `idempotency_key` | `text` | optional |
| `errors` | `jsonb` | array of `{attempt, at, message}` |
| `created_at`, `finished_at` | `timestamptz` | |

Indexes:

- claim path: `(queue, priority DESC, run_at, id) WHERE state IN ('available', 'running')` — finished jobs never slow down claiming;
- idempotency: unique `(queue, idempotency_key) WHERE idempotency_key IS NOT NULL AND state IN ('available', 'running')`.

State machine:

```
            enqueue
               │
               ▼
          available ──── cancel ────▶ cancelled
            ▲    │
 fail, more │    │ claim (attempt += 1, lease)
 attempts   │    ▼
 left       └─ running ── complete ──▶ succeeded
                 │  ▲
                 │  └── lease expired → reclaimed by the next claim (attempt += 1),
                 │      or discarded by it if no attempts are left
                 │
                 └── fail, no attempts left ──▶ discarded ── retry ──▶ available (max_attempts raised)
```

## 6. Protocol

All functions live in the `conveyor` schema. Workers are granted `EXECUTE` on them and no direct write access to the table.

| Function | Behavior |
|---|---|
| `enqueue(queue, kind, args, run_at, priority, max_attempts, idempotency_key) → id` | Inserts an `available` job and sends `NOTIFY conveyor_<queue>`. With an idempotency key already held by an unfinished job, returns that job's id and inserts nothing; a concurrent enqueue with the same key waits for the holder's transaction (under `REPEATABLE READ` it fails with `serialization_failure` instead, and the caller retries). Runs in the caller's transaction. NULL arguments take their defaults. No notification is sent for jobs scheduled in the future. |
| `claim(queue, worker_id, batch_size, lease) → setof job` | Picks up to `batch_size` jobs that are `available` with `run_at <= now()`, **or** `running` with an expired lease and attempts left, ordered by priority, run_at, id, using `FOR UPDATE SKIP LOCKED`. Sets `state = running`, `attempt = attempt + 1`, `lease_expires_at = now() + lease`, `worker_id`. A running job whose lease expired on its last attempt is `discarded` instead. Every expired lease is recorded in `errors` as `lease expired`. |
| `heartbeat(id, attempt, lease) → bool` | Extends the lease only if the job is still `running` with this `attempt`. `false` means the worker lost the job and must stop. |
| `complete(id, attempt) → bool` | Marks `succeeded` only if still `running` with this `attempt`. Can run inside the handler's own transaction (section 7). |
| `fail(id, attempt, message, retry_in, discard) → state` | Appends the error, truncated to 2000 characters. If attempts remain and `discard` is false: `available` with `run_at = now() + retry_in`, notifying the queue when the retry is immediate. Otherwise `discarded`. Returns the new state, or NULL when the attempt is stale. |
| `cancel(id) → bool` | Moves `available` or `running` jobs to `cancelled`; a running worker sees it at its next heartbeat. |
| `retry(id, attempts) → bool` | For operators, so workers are not granted it. Moves a `discarded` job back to `available`, due at once, and notifies the queue. `attempt` keeps counting and `max_attempts` is raised to allow at least `attempts` more (1 by default). Fails with `unique_violation` if an unfinished job has taken the idempotency key. |

**Fencing.** `attempt` is the fencing token. A worker that paused (GC, network partition) longer than its lease still holds the old attempt number; by then another worker has claimed the job with `attempt + 1`, so the first worker's `heartbeat`, `complete` and `fail` calls are no-ops that return `false`. For the same reason `retry` never sets `attempt` back: a worker that stalled during attempt 1 would own the job again when somebody else ran the new attempt 1.

**Waking workers.** Workers `LISTEN` for their queue and also poll at a fixed interval, because notifications are lost across reconnects and are unavailable behind PgBouncer in transaction mode. Polling is the correctness path; `NOTIFY` only reduces latency.

**Backoff.** `retry_in` is computed by the client: `min(1 h, 5 s · 2^(attempt − 1))`, multiplied by a uniform random factor in [0.5, 1] ("equal jitter") so that jobs failing together do not retry together.

## 7. Delivery guarantees

Stated so that each one can be tested:

| # | Guarantee | Failure it covers | Test |
|---|---|---|---|
| G1 | An enqueued job is not lost while it is unfinished. | Worker killed (`SIGKILL`) mid-job | Kill workers at random points; every job ends `succeeded`, `cancelled` or `discarded` |
| G2 | A job enqueued in a rolled-back transaction never runs. | Producer transaction aborts | Enqueue then roll back; job never claimed |
| G3 | At most one worker can complete a given attempt. | Worker paused past its lease | Pause a worker past its lease; its `complete` returns `false` and the job succeeds once |
| G4 | A job is executed at least once, and may be executed more than once. | Crash after the side effect, before `complete` | Count handler invocations ≥ 1; duplicates only in injected-crash runs |
| G5 | Retries stop after `max_attempts`; the job is `discarded` with every error recorded. | Handler always fails | Error history length equals `max_attempts` |
| G6 | Unfinished jobs with the same idempotency key are not duplicated. | Producer retries a request | Concurrent enqueues with one key create one job |
| G7 | The queue keeps working through a PostgreSQL restart. | Database restart, dropped connections | Restart the container mid-run; workers reconnect and G1 still holds |

G1 and G4 are tested in [`chaos/`](../chaos/chaos_test.go): four worker processes run 150 jobs while twelve of them are killed with `SIGKILL` at random moments. Every job must succeed; every attempt must run on one worker at most; and a job may run more than once only when each earlier attempt ended with an expired lease. The test takes a few seconds and runs in CI on every push, and its seed is logged so a failure can be replayed.

G7 is tested in [`chaos/restart_test.go`](../chaos/restart_test.go): two workers run 200 jobs while the server is restarted, once with `docker restart` and once by killing the container and starting it again, in a separate CI job. Every job must succeed, jobs must run after the restart, and each worker must be listening for notifications again, since polling alone would hide a listener that never reconnected.

**Exactly-once effects.** When a handler's side effects are writes to the same PostgreSQL database, it can call `complete` in the same transaction as those writes (`Job.CompleteTx` in Go). Either the writes and the completion commit together, or neither does and the job is retried. DermAI uses this: storing the analysis result and completing the job are one transaction. Effects outside the database (emails, HTTP calls) must be made idempotent by the handler, for example with the job id as an idempotency key.

## 8. Go worker runtime

- One worker per queue with a configurable concurrency (goroutines) and batch size.
- A handler is a function `func(ctx context.Context, job *Job) error`. The `ctx` is cancelled when the lease is lost, the job is cancelled or the worker shuts down.
- Heartbeat every `lease / 3`.
- A panic in a handler is recovered and recorded as a failure.
- Graceful shutdown: stop claiming, wait for in-flight jobs up to a timeout, then exit; unfinished jobs are reclaimed when their leases expire.
- Handlers may return `pgconveyor.Cancel(err)` to discard without retrying and `pgconveyor.RetryIn(d, err)` to override the backoff.

### Python worker

The [Python package](../python/README.md) follows the same rules: the same defaults, backoff, heartbeat interval and treatment of failures. It differs where Python does ([ADR 0004](adr/0004-threads-and-two-connections-in-python.md)):

- Handlers run in threads, which cannot be cancelled. A handler asks `job.interrupted` or calls `job.raise_if_interrupted()`.
- Leases are renewed until the handler returns, even after the shutdown timeout, because a handler that ignores the interruption is still running.
- `job.complete(db)` completes the job in the handler's transaction (section 7).

## 9. DermAI integration

1. The endpoint that requests an analysis (`POST /api/v1/images/{id}/analyses`) inserts it as `pending` and enqueues `dermai.analyze_image` in the same transaction; it returns `202 Accepted` with the analysis id.
2. A new `python -m app.worker` process claims jobs, sets the analysis to `processing`, runs the existing pipeline, then stores the result and completes the job in one transaction.
3. An unexpected error retries the job. After three runs the analysis becomes `failed`; the job has a fourth attempt that only records the failure, for the case in which the worker died in all three. An image that cannot be analyzed fails at once.
4. The frontend polls the analysis until its status is final.
5. Browser-only mode is unchanged: it has no server. The SQLite demo image has no queue: the API runs the analysis after responding.

## 10. Testing strategy

| Level | Tooling | What it proves |
|---|---|---|
| Unit | `go test`, pytest | Backoff, argument encoding, option validation |
| SQL contract | Same test vectors run from Go and from Python | Both clients get identical behavior from the functions |
| Integration | PostgreSQL 16 and 17 from `PGCONVEYOR_TEST_DATABASE_URL` (service containers in CI); one throwaway database per test | Functions, migrations, `LISTEN/NOTIFY`, idempotency under concurrency |
| Property | Random interleavings of enqueue, claim, heartbeat, complete, fail, cancel, retry and lease expiry | Invariants: no lost job, one owner per attempt, terminal states are final except for `retry` |
| Command line | `cargo test`: the `conveyorctl` binary run against PostgreSQL | What an operator sees, including errors and exit codes |
| Failure injection | Worker processes killed with `SIGKILL`; the PostgreSQL container restarted or killed with the Docker CLI | G1, G4, G7 |
| Race | `go test -race` | No data races in the runtime |

The property tests in [`property/`](../property/) come in two forms. One makes random calls against PostgreSQL and against a small in-memory model of the queue, and compares every result and the whole table after each call. The other has eight callers make random calls at once, some with attempts they have already lost, while a trigger records every change; then it checks that the changes follow the state machine of section 5 and agree with what each caller was told. The seed is logged, and `PGCONVEYOR_PROPERTY_SEED` repeats it. The sequence of the first form is then the same; the interleaving of the second is not.

CI runs the existing tests on each push. The restart test runs in its own job because it needs a PostgreSQL container it can restart; without `PGCONVEYOR_TEST_PG_RESTART` it is skipped. Network latency and partial connection failures are not tested yet.

## 11. Benchmarks

No figure is published without the script, the commit and the machine that produced it. The benchmarks in [`bench/`](../bench/) measure throughput with concurrency 1, 8 and 64, enqueuing, the latency from enqueue to start, and the effect of finished jobs. Results: [benchmarks.md](benchmarks.md).

## 12. Observability

Metrics come from two places, because neither knows everything.

**What the database knows**, exported by `conveyorctl serve-metrics`. One per database is enough:

| Metric | Type | Meaning |
|---|---|---|
| `conveyor_jobs{queue, state}` | gauge | Jobs in the table |
| `conveyor_oldest_available_job_age_seconds{queue}` | gauge | How long the job that has waited the most has been ready to run; 0 when none is |

An alert on the second says that workers are not keeping up, or not running. Each scrape counts the whole table: 0.14 s with a million finished jobs, on two cores of a cloud machine, so prune old jobs and do not scrape every second.

**What only a worker knows**, exported by each worker process, with the same names in Go (package `metrics`) and Python (`pgconveyor.prometheus`):

| Metric | Type | Meaning |
|---|---|---|
| `conveyor_job_attempts_total{queue, kind, outcome}` | counter | Attempts that ended |
| `conveyor_job_duration_seconds{queue, kind}` | histogram | Time that handlers took, whatever the outcome |

| `outcome` | The attempt |
|---|---|
| `succeeded` | finished the job |
| `retried` | failed, and the job will run again |
| `discarded` | failed, and was the last one |
| `lost` | could not record its result: the job was cancelled, another worker had taken it, or the database did not answer |
| `interrupted` | was cut short by the worker's shutdown |

An example scrape is in [`contract/metrics/scrape.prom`](../contract/metrics/scrape.prom). The tests of both clients feed the attempts in the file next to it to their metrics, and compare the result with it.

Both clients keep Prometheus out of the core: the worker calls a function after each attempt (`OnAttempt`, `on_attempt`) and the metrics are one such function, so that another system can be plugged in the same way.

Decisions that differ from the first version of this document:

- **There is no `conveyor_jobs_enqueued_total`.** Enqueuing belongs to the caller's transaction, and the client does not know whether that transaction commits, or whether an idempotency key made it return an existing job. The number would be wrong exactly when something fails.
- **Attempts are counted instead of finished jobs and lost leases.** One counter with the outcome says both, and also how many attempts fail and are retried, which is the first sign of a broken dependency.
- **Jobs without a handler count under the kind `(unregistered)`.** Whoever may enqueue chooses the kind. As a label it would create new series for each invented kind, for as long as the process lives.

**Logs.** Every record about a job has `queue`, `worker_id`, `job_id`, `kind` and `attempt`: as `log/slog` attributes in Go, and as `extra` fields of the logger `pgconveyor` in Python. Failures are warnings, and successes are only logged at debug level, because the counters already say how many there are.

## 13. Security

- Functions in a dedicated schema; a `conveyor_worker` role with `EXECUTE` only, and not on `retry`.
- `conveyorctl` needs the role that owns the schema. It escapes control characters in whatever comes from a job, because the producer of a job chooses them and the operator's terminal would act on them.
- The metrics endpoint has no authentication, so it listens on `127.0.0.1` by default, and its errors do not mention the database.
- `args` is untrusted input: handlers validate it; nothing in it is interpolated into SQL.
- No secrets in `args`; errors are truncated before storage to avoid leaking large payloads.

## 14. Milestones

| Milestone | Content | Done when |
|---|---|---|
| M1 · Protocol | Schema, functions, migrations, contract tests | G2, G3, G6 pass against PostgreSQL 16 and 17 |
| M2 · Go runtime | Client, worker, heartbeats, shutdown, backoff | Integration and race tests pass |
| M4 · Guarantees | Failure-injection suite, property tests, benchmarks | G1–G7 pass; benchmark report committed |
| M5 · Python and DermAI | Python client; DermAI enqueues and processes in the background | DermAI CI green with a worker process; release `v0.1.0` |
| M3 · Operations (v0.2) | `conveyorctl` (migrate, inspect, retry, cancel, prune), metrics | Usable without writing SQL |

M3 moved after the first release: DermAI, the first user, needs neither the CLI nor the metrics.

## 15. Open questions

- Partition or archive finished jobs once the table is large, or is pruning enough?
- Should `claim` support several queues in one call?

Resolved: the name stays `pgconveyor`. "Conveyor" is also a job queue for Deno and Node, but the prefix tells them apart, and the name was free on PyPI when v0.1.0 was released.
