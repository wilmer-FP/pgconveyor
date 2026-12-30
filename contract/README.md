# SQL contract vectors

The protocol is defined by the SQL functions in `schema/migrations`. The files in `vectors/` describe how those functions must behave, as sequences of calls and expected results, in a format that does not depend on any client language. The Go tests in this directory and the [Python tests](../python/tests/test_contract.py) run the same files, so both clients are held to one definition.

## Running

```sh
export PGCONVEYOR_TEST_DATABASE_URL='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable'
go test ./contract
cd python && pytest tests/test_contract.py
```

Each vector runs in a new database with every migration applied, connected as a role that can also read and write `conveyor.jobs` (needed by the harness steps below).

## Format

A file holds `{"vectors": [...]}`. A vector has a `description` and a list of `steps`, executed in order. A runner must reject unknown keys, so that a typo cannot silently skip a check.

| Step | Meaning |
|---|---|
| `{"call": f, "args": {...}}` | Call `conveyor.f` with named arguments. |
| `"bind": "a"` | With `enqueue`: remember the returned job id as `$a`. |
| `"expect": value` | The call's result must match `value`. |
| `"expect_error": "22023"` | The call must fail with this SQLSTATE. |
| `{"expire_lease": "$a"}` | Move the running job's lease one second into the past, as if its worker had stopped heartbeating. |
| `{"make_due": "$a"}` | Move the job's `run_at` one second into the past. |
| `{"assert_job": {"job": "$a", ...}}` | Check columns of the job: `state`, `attempt`, `max_attempts`, `priority`, `args`, and `errors` as the list of messages. A `state` check also checks that `finished_at` is set exactly in terminal states and the lease exactly while running. |

Arguments use the SQL parameter names, except that intervals are given in seconds: `lease_seconds`, `retry_in_seconds`, and `run_in_seconds` for `enqueue`, which becomes `run_at = now() + run_in_seconds`. `null` passes SQL NULL. A string `"$a"` passed as an argument is replaced by the bound job id.

Results to match:

| Function | Result |
|---|---|
| `enqueue` | Job id, matched against a `"$a"` reference. |
| `claim` | List of jobs in the returned order; each expected object matches only the keys it lists (`id`, `kind`, `args`, `priority`, `attempt`, `max_attempts`). |
| `heartbeat`, `complete`, `cancel`, `retry` | `true` or `false`. |
| `fail` | New state as a string, or `null` when the call was ignored. |

## Coverage

Every function in the `conveyor` schema must be called by at least one vector; a test in each runner fails otherwise. The state transitions of design section 5 are covered by:

| Transition | Vector file |
|---|---|
| enqueue → `available` | `enqueue.json` |
| `available` → `running` | `claim.json` |
| `running` → `succeeded` | `complete.json` |
| `running` → `available` (failure, attempts left) | `fail.json` |
| `running` → `discarded` (failure on the last attempt, or `discard`) | `fail.json` |
| `running` → `running` (expired lease, next attempt) | `lease_expiry.json` |
| `running` → `discarded` (expired lease on the last attempt) | `lease_expiry.json` |
| `available` → `cancelled`, `running` → `cancelled` | `cancel.json` |
| `discarded` → `available` (retried by an operator) | `retry.json` |
| Terminal states are otherwise final | `cancel.json`, `complete.json`, `retry.json` |

## Metrics

`metrics/` does the same for the Prometheus metrics of the workers: `attempts.json` is a list of attempts, and `scrape.prom` is what a worker that made them must export.
