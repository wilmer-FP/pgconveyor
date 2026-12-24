# Benchmarks

What the queue costs on one desktop machine. The figures show how it behaves as concurrency and history grow; they are not a comparison with other queues, and a server with other disks will give other numbers.

## Setup

| | |
|---|---|
| Date | 2026-12-23 |
| Code | The Go client and SQL functions of commit `6169d90`, the same as in v0.1.0 |
| Machine | AMD Ryzen 5 8500G desktop, 12 threads visible to the containers |
| System | Docker Desktop on Windows; the PostgreSQL and Go containers share a network namespace |
| PostgreSQL | 17.12, official image, default configuration (`synchronous_commit` on) |
| Go | 1.27.5 |

Each benchmark ran three times for at least three seconds. The tables give the median run, and the range of the three.

## Throughput

One worker drains 1000 jobs whose handler does nothing: claim, run, complete. The time includes loading the 1000 jobs, so the real rate is a little higher.

| Concurrency | Jobs per second | Range |
|---:|---:|---:|
| 1 | 456 | 422–459 |
| 8 | 1,671 | 1,645–1,729 |
| 64 | 7,619 | 7,477–7,623 |

With concurrency 1 every job waits for two commits of its own. More concurrency claims jobs in batches and lets PostgreSQL flush several commits at once.

## Enqueuing

| | Jobs per second | Range |
|---|---:|---:|
| One job per transaction | 944 | 871–985 |
| 100 jobs per transaction | 4,316 | 4,273–4,319 |

One caller, one connection. A single enqueue takes about 1 ms, most of which is the commit that makes it durable.

## Latency from enqueue to start

An idle worker woken by `NOTIFY`, with about 400 jobs per run enqueued one at a time. The time runs from before the enqueue call until the handler starts, so it includes the enqueue's own commit.

| | Median | Range |
|---|---:|---:|
| p50 | 2.8 ms | 2.4–2.9 ms |
| p95 | 3.5 ms | 3.0–3.5 ms |
| p99 | 4.1 ms | 3.5–5.8 ms |

Without `NOTIFY`, for example behind PgBouncer in transaction mode, a job waits for the next poll instead: up to `PollInterval`, one second by default. That case is not measured, because the setting decides the result.

## Effect of finished jobs

One cycle of enqueue, claim and complete, which is three commits, while the table holds finished jobs.

| Finished jobs in the table | Cycle | Range |
|---:|---:|---:|
| 0 | 3.12 ms | 3.08–3.22 ms |
| 100,000 | 3.03 ms | 2.90–3.05 ms |
| 1,000,000 | 3.11 ms | 3.08–3.32 ms |

There is no measurable difference: the index that `claim` uses covers only unfinished jobs. The table was vacuumed after loading the finished jobs. A table that grows without autovacuum keeping up is not covered here.

## Reproducing

```sh
docker run -d --name pgbench -e POSTGRES_PASSWORD=postgres postgres:17
docker run --rm --network container:pgbench \
  -e PGCONVEYOR_TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable' \
  -e PGCONVEYOR_REQUIRE_DB=1 golang:1.27 sh -c '
    git clone -q https://github.com/wilmer-FP/pgconveyor /src && cd /src &&
    go test -run NONE -bench . -benchtime 3s -count 3 -timeout 60m ./bench'
docker rm -f pgbench
```
