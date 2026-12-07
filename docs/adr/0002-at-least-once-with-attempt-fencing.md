# ADR 0002 — At-least-once delivery, fenced by the attempt number

Status: accepted · 2026-12-07

## Context

A worker can stop responding at any point: killed, paused by the garbage collector, cut off by the network. The queue must not lose the job, and it must not let a worker that came back too late overwrite the work of the worker that took over.

## Decision

- Claiming a job grants a **lease** (`lease_expires_at`) and increments `attempt`.
- Workers renew the lease with `heartbeat` every lease/3.
- `claim` also picks `running` jobs whose lease expired; no separate reaper process is needed for correctness.
- `attempt` is a **fencing token**: `heartbeat`, `complete` and `fail` succeed only when the caller's attempt equals the job's current attempt.
- The documented guarantee is **at-least-once execution**. Handlers that write only to the same database can call `complete` in their own transaction to make the effect happen exactly once.

## Consequences

- A job may run more than once (for example after a crash between the side effect and `complete`); handlers must be idempotent or transactional.
- A stale worker cannot mark a job succeeded or failed after losing it.
- Correctness does not depend on clocks across machines: lease expiry is evaluated by PostgreSQL's `now()` only.

## Alternatives considered

- **Delete-on-claim (at-most-once).** No duplicates, but a crash loses the job; unacceptable for DermAI analyses.
- **Advisory locks held for the whole job.** Ties a database connection to every running job and fails when connections drop.
