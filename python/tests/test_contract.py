"""Runs the language-neutral vectors of the repository's contract/ directory.

The Go tests run the same files. Here every call goes through ``pgconveyor._protocol``, the only
module of this package that calls the SQL functions, except ``retry``, which is for operators and
has no Python API.
"""

import json
from collections.abc import Callable
from dataclasses import asdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest
from conftest import get_job

from pgconveyor import _protocol

VECTORS = Path(__file__).parents[2] / "contract" / "vectors"
TERMINAL_STATES = {"succeeded", "cancelled", "discarded"}

Connection = psycopg.Connection[Any]


def seconds(value: float | None) -> timedelta | None:
    return None if value is None else timedelta(seconds=value)


def enqueue(
    db: Connection, *, args: Any = None, run_in_seconds: float | None = None, queue: Any = None, **rest: Any
) -> int:
    run_at: datetime | None = None
    if run_in_seconds is not None:
        [run_at] = db.execute("SELECT now() + %s", [seconds(run_in_seconds)]).fetchone() or [None]
    encoded = None if args is None else json.dumps(args)
    return _protocol.enqueue(db, queue=queue, args=encoded, run_at=run_at, **rest)


def claim(db: Connection, *, lease_seconds: float | None, **rest: Any) -> list[dict[str, Any]]:
    return [asdict(job) for job in _protocol.claim(db, lease=seconds(lease_seconds), **rest)]


def heartbeat(db: Connection, *, lease_seconds: float | None, **rest: Any) -> bool:
    return _protocol.heartbeat(db, lease=seconds(lease_seconds), **rest)


def fail(db: Connection, *, retry_in_seconds: float | None = None, **rest: Any) -> str | None:
    return _protocol.fail(db, retry_in=seconds(retry_in_seconds), **rest)


def retry(db: Connection, *, job_id: int, attempts: int | None = None) -> bool:
    [retried] = db.execute("SELECT conveyor.retry(%s, %s)", [job_id, attempts]).fetchone() or [None]
    return bool(retried)


FUNCTIONS: dict[str, Callable[..., Any]] = {
    "enqueue": enqueue,
    "claim": claim,
    "heartbeat": heartbeat,
    "complete": _protocol.complete,
    "fail": fail,
    "cancel": _protocol.cancel,
    "retry": retry,
}


def load_vectors() -> list[Any]:
    cases = []
    for path in sorted(VECTORS.glob("*.json")):
        content = json.loads(path.read_text(encoding="utf-8"))
        assert content.keys() == {"vectors"}, path
        for number, vector in enumerate(content["vectors"], 1):
            assert vector.keys() == {"description", "steps"}, path
            name = f"{path.stem}/{number:02} {vector['description']}"
            cases.append(pytest.param(vector["steps"], id=name))
    assert cases, f"no vectors in {VECTORS}"
    return cases


@pytest.mark.parametrize("steps", load_vectors())
def test_vector(db: Connection, steps: list[dict[str, Any]]) -> None:
    runner = VectorRunner(db)
    for step in steps:
        runner.run(dict(step))


def test_vectors_call_every_protocol_function(db: Connection) -> None:
    rows = db.execute(
        "SELECT DISTINCT p.proname FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid = p.pronamespace "
        "WHERE n.nspname = 'conveyor'"
    ).fetchall()
    in_schema = {name for (name,) in rows}
    called = {step.get("call") for case in load_vectors() for step in case.values[0]} - {None}
    assert in_schema == called == FUNCTIONS.keys()


class VectorRunner:
    def __init__(self, db: Connection) -> None:
        self.db = db
        self.bound: dict[str, int] = {}

    def run(self, step: dict[str, Any]) -> None:
        if "call" in step:
            self.call(**step)
        elif step.keys() == {"expire_lease"}:
            self.update(
                "UPDATE conveyor.jobs SET lease_expires_at = now() - interval '1 second' "
                "WHERE id = %s AND state = 'running'",
                step["expire_lease"],
            )
        elif step.keys() == {"make_due"}:
            self.update(
                "UPDATE conveyor.jobs SET run_at = now() - interval '1 second' WHERE id = %s",
                step["make_due"],
            )
        elif step.keys() == {"assert_job"}:
            self.assert_job(**step["assert_job"])
        else:
            pytest.fail(f"unknown step {step}")

    # Python rejects unknown keyword arguments, so a misspelled key in a vector is an error.
    def call(
        self,
        call: str,
        args: dict[str, Any],
        bind: str | None = None,
        expect_error: str | None = None,
        **rest: Any,
    ) -> None:
        assert rest.keys() <= {"expect"}, f"unknown keys in {call}: {rest.keys()}"
        arguments = {name: self.resolve(value) for name, value in args.items()}
        if expect_error is not None:
            with pytest.raises(psycopg.Error) as raised:
                FUNCTIONS[call](self.db, **arguments)
            assert raised.value.sqlstate == expect_error
            return
        result = FUNCTIONS[call](self.db, **arguments)
        if "expect" in rest:
            self.assert_matches(result, rest["expect"])
        if bind is not None:
            assert call == "enqueue"
            self.bound[bind] = result

    def resolve(self, value: Any) -> Any:
        if isinstance(value, str) and value.startswith("$"):
            return self.bound[value[1:]]
        return value

    def update(self, statement: str, reference: str) -> None:
        assert self.db.execute(statement.encode(), [self.resolve(reference)]).rowcount == 1

    def assert_matches(self, actual: Any, expected: Any) -> None:
        if isinstance(expected, list):
            assert len(actual) == len(expected), actual
            for item, wanted in zip(actual, expected, strict=True):
                assert {key: item[key] for key in wanted} == {
                    key: value if key == "args" else self.resolve(value) for key, value in wanted.items()
                }
        else:
            assert actual == self.resolve(expected)

    def assert_job(self, job: str, **expected: Any) -> None:
        fields = {"state", "attempt", "max_attempts", "priority", "args", "errors"}
        assert expected.keys() <= fields, expected.keys() - fields
        job_id = self.resolve(job)
        row = get_job(self.db, job_id)
        assert {name: getattr(row, name) for name in expected} == expected
        if "state" in expected:
            timestamps = self.db.execute(
                "SELECT finished_at IS NOT NULL, lease_expires_at IS NOT NULL "
                "FROM conveyor.jobs WHERE id = %s",
                [job_id],
            ).fetchone()
            assert timestamps == (row.state in TERMINAL_STATES, row.state == "running")
