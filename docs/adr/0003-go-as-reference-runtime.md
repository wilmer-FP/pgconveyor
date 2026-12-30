# ADR 0003 — Go for the reference runtime and the CLI

Status: accepted · 2026-12-07 · `conveyorctl` is written in Rust instead, see [ADR 0005](0005-conveyorctl-in-rust.md)

## Context

The worker runtime is concurrent by nature: many handlers in flight, a heartbeat per job, cancellation on lease loss and graceful shutdown. The CLI should be a single file that is easy to install on any server.

## Decision

The reference runtime (`conveyor` module) and `conveyorctl` are written in Go (minimum Go 1.26, tested on 1.26 and 1.27), with `pgx` v5 as the PostgreSQL driver. The Python client stays thin: it calls the same functions and runs handlers in a loop.

## Consequences

- Goroutines and `context` map directly onto jobs, heartbeats and cancellation; `go test -race` checks the runtime for data races.
- `conveyorctl` ships as one static binary per platform.
- Two languages in one repository: separate CI jobs and toolchains.

## Alternatives considered

- **Python only.** One language with DermAI, but a weaker fit for a concurrent runtime and no single-binary CLI.
- **Rust.** Comparable runtime properties, but a much longer path to a first working version.
