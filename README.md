# pgconveyor

Background jobs in PostgreSQL with tested delivery guarantees. The queue protocol is a set of SQL functions, so Go and Python services enqueue and process jobs with the same semantics, and a job can be enqueued in the same transaction as the data it refers to.

> **Status: design phase.** Nothing is implemented yet. The design is open for review in [docs/design.md](docs/design.md); work is tracked in the issues and milestones of this repository.

## Why

[DermAI](https://github.com/wilmer-FP/dermai) analyzes images inside the HTTP request that uploads them: a slow analysis holds the request, and a crash leaves the analysis stuck. pgconveyor moves that work to background workers without adding a second stateful system next to PostgreSQL.

## Planned for v0.1

- Transactional enqueue, priorities, scheduled jobs and idempotency keys.
- At-least-once execution with leases and fencing by attempt number.
- Retries with exponential backoff and jitter; discarded jobs keep every error.
- Go worker runtime and `conveyorctl` CLI; thin Python client.
- Prometheus metrics and structured logs.
- A failure-injection suite for every documented guarantee, and reproducible benchmarks.

Details: [design](docs/design.md) · [ADR 0001: protocol in PostgreSQL](docs/adr/0001-protocol-in-postgresql-functions.md) · [ADR 0002: at-least-once with fencing](docs/adr/0002-at-least-once-with-attempt-fencing.md) · [ADR 0003: Go reference runtime](docs/adr/0003-go-as-reference-runtime.md)

## Prior art

River (Go), Oban (Elixir), pg-boss (Node.js), Procrastinate (Python) and Conveyor (Deno/Node) solve the same problem and are mature. pgconveyor differs in defining its protocol in the database and in testing each guarantee by injecting the failure it covers; see [design § 3](docs/design.md#3-prior-art).

## License

[MIT](LICENSE)
