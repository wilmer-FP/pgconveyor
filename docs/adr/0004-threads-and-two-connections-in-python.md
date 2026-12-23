# ADR 0004 — Threads and two connections in the Python worker

Status: accepted · 2026-12-23

## Context

The Python worker must run several handlers at once, renew their leases while they run and keep the protocol identical to the Go worker's. The first user is DermAI: synchronous SQLAlchemy sessions and image analysis in OpenCV and PyTorch, which release the GIL while they compute.

## Decision

- Handlers are plain functions that run in a **thread pool**. A single extra thread renews the leases of every running job.
- The worker opens **two connections** whatever its concurrency: one in autocommit shared by claims, heartbeats and results, and one that only listens. Handlers open their own.
- Interruption is **cooperative**: `job.interrupted` becomes true when the job is lost or the shutdown timeout passes.
- `enqueue`, `cancel` and `job.complete` accept a psycopg connection or a SQLAlchemy session and run in the caller's transaction. SQLAlchemy is recognized by its methods, not imported, so it stays optional.

## Consequences

- DermAI's analysis code runs unchanged inside a handler.
- One statement at a time goes through the shared connection. Heartbeats and results each update one row by primary key, and `lock_timeout` is a third of the lease, so that a locked row cannot hold back the other heartbeats for longer.
- `job.complete` turns off the job's heartbeats before it runs. A heartbeat would otherwise wait for the row lock of the handler's open transaction and block the shared connection. The same row lock keeps other workers away until the transaction ends.
- A C extension that holds the GIL for longer than the lease stops the heartbeats, and the job may run twice. The remedy is a longer lease.
- A handler that never checks for interruption delays the worker's exit until it returns.

## Alternatives considered

- **asyncio.** One thread could heartbeat for thousands of jobs, but every handler would have to be asynchronous, and the CPU work this worker exists for would block the event loop.
- **One process per job.** Real cancellation and no GIL, at the cost of starting an interpreter and loading the model for each job, and of moving arguments and results between processes. Running several workers gives most of the benefit.
- **A connection per job for heartbeats**, as the Go worker does through its pool. It would need a pool dependency, and more connections the more jobs run at once.
