from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg.rows import dict_row

import pgconveyor
from pgconveyor import _migrate

REPOSITORY_SCHEMA = Path(__file__).parents[2] / "schema"
PACKAGED_SCHEMA = Path(_migrate.__file__).parent / "_schema"


def sql_files(root: Path) -> dict[str, bytes]:
    return {path.relative_to(root).as_posix(): path.read_bytes() for path in root.rglob("*.sql")}


def test_the_packaged_schema_is_the_repositorys() -> None:
    assert sql_files(PACKAGED_SCHEMA) == sql_files(REPOSITORY_SCHEMA)


def test_migrate_applies_each_migration_once(empty_database: str) -> None:
    versions = [migration.version for migration in _migrate.packaged_migrations()]
    assert versions == list(range(1, len(versions) + 1))
    with psycopg.connect(empty_database, row_factory=dict_row) as connection:
        assert pgconveyor.migrate(connection) == versions
        assert pgconveyor.migrate(connection) == []


def test_concurrent_callers_are_serialized(empty_database: str) -> None:
    def migrate(_: int) -> list[int]:
        with psycopg.connect(empty_database) as connection:
            return pgconveyor.migrate(connection)

    with ThreadPoolExecutor(4) as executor:
        applied = [versions for versions in executor.map(migrate, range(4)) if versions]
    assert len(applied) == 1


def test_a_failed_migration_leaves_the_database_unchanged(empty_database: str) -> None:
    broken = _migrate.Migration(2, "0002_broken", b"SELECT 1/0")
    with psycopg.connect(empty_database, autocommit=True) as connection:
        with pytest.raises(psycopg.errors.DivisionByZero):
            _migrate.apply(connection, [*_migrate.packaged_migrations()[:1], broken])
        assert schema_exists(connection) is False


def schema_exists(connection: psycopg.Connection[Any]) -> bool:
    [exists] = connection.execute("SELECT to_regnamespace('conveyor') IS NOT NULL").fetchone() or [None]
    return bool(exists)


def test_an_edited_migration_is_rejected(database: str) -> None:
    first, *rest = _migrate.packaged_migrations()
    edited = replace(first, sql=first.sql + b"\n-- edited")
    with (
        psycopg.connect(database) as connection,
        pytest.raises(pgconveyor.MigrationError, match="0001_create_jobs"),
    ):
        _migrate.apply(connection, [edited, *rest])


def test_a_database_from_a_newer_release_is_rejected(database: str) -> None:
    with (
        psycopg.connect(database) as connection,
        pytest.raises(pgconveyor.MigrationError, match="version 5"),
    ):
        _migrate.apply(connection, _migrate.packaged_migrations()[:4])
