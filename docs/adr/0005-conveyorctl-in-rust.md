# ADR 0005 — Rust for `conveyorctl`

Status: accepted · 2026-12-30 · replaces the part of [ADR 0003](0003-go-as-reference-runtime.md) about the CLI

## Context

ADR 0003 planned `conveyorctl` in Go and set Rust aside because it would take longer to reach a first working version. That version exists now, and the CLI is a separate program: it uses the SQL functions and the `jobs` table, and nothing of the Go worker.

The project claims that any language that can call SQL functions can be a client. So far both clients are libraries whose authors could read each other's code. A tool in a third language, which shares only the files in `schema/`, puts the claim to the test.

## Decision

- `conveyorctl` is a Rust program in `conveyorctl/`, built with the toolchain pinned in `rust-toolchain.toml`. It uses `tokio-postgres`, with `rustls` for TLS and `axum` for the metrics endpoint.
- It embeds the same SQL files as the other clients, with the same advisory lock and checksums, so any of the three can migrate a database that another has used.
- `sslmode` means what it means for the other clients, because they usually share the URL: only `verify-full` checks the server's certificate.
- Operations that change a job are SQL functions. `retry` did not exist, so it was added to the protocol with its contract vectors, instead of an `UPDATE` in the CLI.

## Consequences

- One executable per platform, with nothing to install next to it. On Linux it is static.
- The migration rules are now written three times. Each copy has tests, and they are short, but a change to them must be made in all three.
- A third toolchain in the repository and in CI, and a longer build than Go's.
- It is the base for a Rust client and worker, which would reuse the connection and migration code and run the contract vectors.

## Alternatives considered

- **Go, as planned.** Less work: it would have reused `migrate` and `pgx`. It would not have shown anything new about the protocol.
- **A subcommand of the Python package.** Operators would need Python and the package's dependencies on the machine.
- **A Rust binary around a C client library (`libpq`).** Smaller, but no longer a single file.
