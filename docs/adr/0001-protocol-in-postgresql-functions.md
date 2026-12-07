# ADR 0001 — The queue protocol is a set of PostgreSQL functions

Status: accepted · 2026-12-07

## Context

pgconveyor needs clients in two languages from the start: Go, the reference runtime, and Python, for DermAI. If each client implemented claiming, leasing and retry rules in its own code, the two would drift, and every fix would have to be made twice.

## Decision

The state transitions (`enqueue`, `claim`, `heartbeat`, `complete`, `fail`, `cancel`) are PL/pgSQL functions in a `conveyor` schema. Clients only call them, compute backoff and run handlers. Workers get `EXECUTE` on the functions and no direct write access to the jobs table.

## Consequences

- One implementation of the rules; the same contract tests run from Go and from Python.
- Any language with a PostgreSQL driver can become a client.
- Schema changes need versioned migrations that keep old clients working during a rolling deploy.
- Logic in PL/pgSQL is less familiar to most developers than Go, and harder to debug; the contract tests are the main safety net.

## Alternatives considered

- **Logic in each client.** Simpler functions, but two implementations of the same rules.
- **A Go server with an HTTP/gRPC API for other languages.** Adds a network hop and a process to keep alive, and loses transactional enqueue from Python.
