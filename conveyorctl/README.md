# conveyorctl

Operates a [pgconveyor](../README.md) job queue from the command line. One executable, for Linux, macOS and Windows.

## Installing

Download the executable for your platform from the [releases](https://github.com/wilmer-FP/pgconveyor/releases), check it against `SHA256SUMS`, rename it to `conveyorctl` and put it in your `PATH`. There is nothing else to install. The executables are not signed, so macOS and Windows ask for confirmation the first time. You can also [build it](#building).

## Connecting

It reads the connection URL from `DATABASE_URL`, or from `--database-url`, which other processes on the machine can see. It needs the role that owns the `conveyor` schema: members of `conveyor_worker` cannot read the table.

```sh
export DATABASE_URL='postgres://app:secret@db.example.com/app?sslmode=verify-full'
```

`sslmode` means the same as for the other clients: `prefer` (the default) and `require` encrypt without checking who the server is, and `verify-full` also checks its certificate, against the system's roots or the file in `sslrootcert`. A SQLAlchemy URL (`postgresql+psycopg://…`) works too.

## Commands

| Command | What it does |
|---|---|
| `migrate [--dry-run]` | Creates the schema or applies the missing migrations, in one transaction |
| `stats` | Counts the jobs of each queue by state, and says how long the oldest one ready to run has waited |
| `list [--queue] [--kind] [--state]… [--limit] [--before ID]` | Lists jobs, newest first |
| `show ID` | Shows a job with its arguments and every error |
| `retry ID… [--attempts N]` | Makes discarded jobs available again, with at least N more attempts (1 by default) |
| `retry --all --queue Q [--kind K]` | The same for every discarded job of a queue |
| `cancel ID…` | Cancels unfinished jobs; a running handler is told at its next heartbeat |
| `prune --older-than 30d [--queue] [--state]… [--dry-run]` | Deletes finished jobs, a thousand per transaction |
| `serve-metrics [--listen 127.0.0.1:9490]` | Serves queue metrics to Prometheus at `/metrics` |

`--json` prints JSON instead of text. The exit code is 0 when everything asked for was done, 1 when something failed, including any job that could not be retried or cancelled, and 2 when the arguments are wrong.

```sh
# Retry what failed because a service was down, once it is back
conveyorctl retry --all --queue mail --kind send_invoice --attempts 3

# The errors of the last discarded jobs
conveyorctl list --state discarded --json | jq '.[] | {id, error: .errors[-1].message}'
```

## Metrics

```yaml
# prometheus.yml
scrape_configs:
  - job_name: conveyor
    static_configs: [{ targets: ["127.0.0.1:9490"] }]
```

```yaml
# Jobs are ready but nobody takes them
- alert: ConveyorQueueStalled
  expr: conveyor_oldest_available_job_age_seconds > 300
  for: 5m
```

The endpoint has no authentication. If it must listen on another address, restrict who can reach it. How long jobs take and how many fail is exported by the workers ([design, section 12](../docs/design.md#12-observability)).

## Building

With [rustup](https://rustup.rs) and a C compiler, because the TLS library contains C code. The right version of Rust is installed by itself.

```sh
cd conveyorctl
cargo build --release   # target/release/conveyorctl
```

## Development

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
export PGCONVEYOR_TEST_DATABASE_URL='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable'
export PGCONVEYOR_REQUIRE_DB=1   # fail instead of doing nothing when the URL is missing
cargo test
```

| File | Contents |
|---|---|
| `src/cli.rs` | The commands and their arguments |
| `src/main.rs` | Runs a command, prints its result and chooses the exit code |
| `src/db.rs` | Connection URL and TLS |
| `src/migrate.rs` | Migration runner, with the SQL files of [`schema/`](../schema/) embedded |
| `src/jobs.rs` | The queries |
| `src/duration.rs` | Durations such as `30d` |
| `src/output.rs` | Text for people |
| `src/metrics.rs` | The Prometheus endpoint |
| `tests/cli.rs` | Runs the binary against PostgreSQL |

Why it is written in Rust: [ADR 0005](../docs/adr/0005-conveyorctl-in-rust.md).
