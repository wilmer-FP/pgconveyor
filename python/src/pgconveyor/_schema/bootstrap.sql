-- Applied by the migration runner before any migration. Must stay idempotent.
CREATE SCHEMA IF NOT EXISTS conveyor;

CREATE TABLE IF NOT EXISTS conveyor.schema_migrations (
    version    integer PRIMARY KEY,
    name       text NOT NULL,
    checksum   text NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now()
);
