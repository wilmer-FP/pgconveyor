# Changelog

Notable changes to pgconveyor. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and versions follow [Semantic Versioning](https://semver.org/). Before 1.0, a minor version may change the API; database migrations are never edited, only added.

The Go module, the Python package and `conveyorctl` share one version.

## [Unreleased]

### Added

- **`conveyorctl`**, a command line written in Rust: `migrate`, `stats`, `list`, `show`, `retry`, `cancel` and `prune`, with `--json` for scripts. Releases include it for Linux, macOS and Windows.
- **Queue metrics** for Prometheus, with `conveyorctl serve-metrics`: jobs by queue and state, and how long the oldest one has waited.
- `conveyor.retry`, a function that makes a discarded job available again. It comes in migration 6: clients of version 0.1.0 keep working with a database that has it, but their `migrate` refuses it as unknown.

## [0.1.0] - 2026-12-23

First release.

### Added

- **Protocol** as SQL functions in the `conveyor` schema: `enqueue`, `claim`, `heartbeat`, `complete`, `fail` and `cancel`. Priorities, scheduled jobs, idempotency keys, leases, and fencing by attempt number.
- **Go client and worker:** transactional enqueue, retries with exponential backoff and jitter, `NOTIFY` with polling as a fallback, graceful shutdown, and `Job.CompleteTx` to finish a job in the transaction that stores its result.
- **Python client and worker**, for psycopg 3 and SQLAlchemy, with the same behavior.
- **Migrations** embedded in both packages and compatible with each other.
- **Tests** for each documented guarantee: contract vectors shared by both clients, workers killed at random moments, PostgreSQL restarted and killed under load, and random sequences of calls checked against a model.
- **Benchmarks** with a report.

### Not included yet

- The `conveyorctl` command line and Prometheus metrics, planned for 0.2.
- Recurring jobs, workflows and a web dashboard, which are not planned.

[0.1.0]: https://github.com/wilmer-FP/pgconveyor/releases/tag/v0.1.0
