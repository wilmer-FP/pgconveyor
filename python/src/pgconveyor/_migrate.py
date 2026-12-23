"""Applies the packaged SQL migrations.

Compatible with the Go runner: same advisory lock, same bookkeeping table and same checksums, so
either one can migrate a database that the other has used.
"""

import hashlib
import re
from dataclasses import dataclass
from importlib import resources
from typing import Any

import psycopg
from psycopg.rows import tuple_row

from pgconveyor._errors import MigrationError

_LOCK_KEY = 0x7067636F6E7679  # "pgconvy", as in the Go runner
_MIGRATION_NAME = re.compile(r"((\d{4})_[a-z0-9_]+)\.sql")


@dataclass(frozen=True, slots=True)
class Migration:
    version: int
    name: str
    sql: bytes

    @property
    def checksum(self) -> str:
        return hashlib.sha256(self.sql).hexdigest()


def migrate(connection: psycopg.Connection[Any]) -> list[int]:
    """Apply every pending migration in one transaction and return the versions applied.

    Concurrent callers are serialized, and a failed migration leaves the database unchanged. Raises
    MigrationError if an applied migration was edited, or if the database was migrated by a newer
    release.
    """
    return apply(connection, packaged_migrations())


def apply(connection: psycopg.Connection[Any], migrations: list[Migration]) -> list[int]:
    applied = []
    with connection.transaction(), connection.cursor(row_factory=tuple_row) as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(%s)", [_LOCK_KEY])
        cursor.execute(_schema_file("bootstrap.sql"))
        checksums: dict[int, str] = dict(
            cursor.execute("SELECT version, checksum FROM conveyor.schema_migrations").fetchall()
        )
        if unknown := checksums.keys() - {migration.version for migration in migrations}:
            raise MigrationError(f"database has an unknown migration: version {min(unknown)}")

        for migration in migrations:
            if migration.version in checksums:
                if checksums[migration.version] != migration.checksum:
                    raise MigrationError(f"applied migration was modified: {migration.name}")
                continue
            cursor.execute(migration.sql)
            cursor.execute(
                "INSERT INTO conveyor.schema_migrations (version, name, checksum) VALUES (%s, %s, %s)",
                [migration.version, migration.name, migration.checksum],
            )
            applied.append(migration.version)
    return applied


def packaged_migrations() -> list[Migration]:
    migrations = []
    for entry in resources.files(__package__).joinpath("_schema", "migrations").iterdir():
        if match := _MIGRATION_NAME.fullmatch(entry.name):
            migrations.append(Migration(int(match[2]), match[1], entry.read_bytes()))
    return sorted(migrations, key=lambda migration: migration.version)


def _schema_file(name: str) -> bytes:
    return resources.files(__package__).joinpath("_schema", name).read_bytes()
