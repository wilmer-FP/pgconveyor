//! Applies the SQL migrations in `../schema`, embedded in the binary.
//!
//! Compatible with the Go and Python runners: same advisory lock, bookkeeping table and checksums, so any of
//! them can migrate a database that another has used.

use std::collections::BTreeMap;

use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};
use tokio_postgres::{Client, GenericClient};

const LOCK_KEY: i64 = 0x70_6763_6f6e_7679; // "pgconvy", as in the other runners
const BOOTSTRAP: &str = include_str!("../../schema/bootstrap.sql");

macro_rules! migrations {
    ($($name:literal),+ $(,)?) => {
        &[$(Migration { name: $name, sql: include_str!(concat!("../../schema/migrations/", $name, ".sql")) }),+]
    };
}

/// In order: the version of a migration is its position, starting at 1.
const MIGRATIONS: &[Migration] = migrations![
    "0001_create_jobs",
    "0002_enqueue",
    "0003_claim",
    "0004_heartbeat_complete_fail_cancel",
    "0005_fail_discard",
    "0006_retry",
];

pub struct Migration {
    pub name: &'static str,
    sql: &'static str,
}

impl Migration {
    fn checksum(&self) -> String {
        Sha256::digest(self.sql)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }
}

/// Checksums of the applied migrations, by version.
type Applied = BTreeMap<i32, String>;

/// Applies every pending migration in one transaction and returns the names of the ones applied. Concurrent
/// callers wait for each other, and a failed migration leaves the database unchanged.
pub async fn up(client: &mut Client) -> Result<Vec<&'static str>> {
    let tx = client.transaction().await?;
    tx.execute("SELECT pg_advisory_xact_lock($1)", &[&LOCK_KEY])
        .await?;
    tx.batch_execute(BOOTSTRAP)
        .await
        .context("cannot create the conveyor schema")?;

    let pending = pending(MIGRATIONS, &applied(&tx).await?)?;
    for (version, migration) in &pending {
        tx.batch_execute(migration.sql)
            .await
            .with_context(|| format!("migration {} failed", migration.name))?;
        tx.execute(
            "INSERT INTO conveyor.schema_migrations (version, name, checksum) VALUES ($1, $2, $3)",
            &[version, &migration.name, &migration.checksum()],
        )
        .await?;
    }
    tx.commit().await?;
    Ok(pending.into_iter().map(|(_, migration)| migration.name).collect())
}

/// The names of the migrations that `up` would apply. Changes nothing.
pub async fn dry_run(client: &Client) -> Result<Vec<&'static str>> {
    let exists: bool = client
        .query_one(
            "SELECT to_regclass('conveyor.schema_migrations') IS NOT NULL",
            &[],
        )
        .await?
        .get(0);
    let applied = if exists {
        applied(client).await?
    } else {
        Applied::new()
    };
    Ok(pending(MIGRATIONS, &applied)?
        .into_iter()
        .map(|(_, migration)| migration.name)
        .collect())
}

async fn applied(client: &impl GenericClient) -> Result<Applied> {
    let rows = client
        .query("SELECT version, checksum FROM conveyor.schema_migrations", &[])
        .await?;
    Ok(rows.iter().map(|row| (row.get(0), row.get(1))).collect())
}

fn pending<'a>(known: &'a [Migration], applied: &Applied) -> Result<Vec<(i32, &'a Migration)>> {
    let mut unknown = applied.clone();
    let mut pending = Vec::new();
    for (version, migration) in (1..).zip(known) {
        match unknown.remove(&version) {
            None => pending.push((version, migration)),
            Some(checksum) if checksum == migration.checksum() => {}
            Some(_) => bail!("migration {} was edited after it was applied", migration.name),
        }
    }
    if let Some(version) = unknown.keys().next() {
        bail!("the database has migration {version}, which this conveyorctl does not know: use a newer one");
    }
    Ok(pending)
}

#[cfg(test)]
mod tests {
    use super::*;

    const KNOWN: &[Migration] = &[
        Migration {
            name: "0001_a",
            sql: "SELECT 1",
        },
        Migration {
            name: "0002_b",
            sql: "SELECT 2",
        },
    ];

    fn applied(versions: &[(i32, &Migration)]) -> Applied {
        versions
            .iter()
            .map(|(version, migration)| (*version, migration.checksum()))
            .collect()
    }

    #[test]
    fn every_file_in_the_schema_directory_is_embedded_in_order() {
        let directory = concat!(env!("CARGO_MANIFEST_DIR"), "/../schema/migrations");
        let mut files: Vec<String> = std::fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        files.sort();
        let embedded: Vec<String> = MIGRATIONS.iter().map(|m| format!("{}.sql", m.name)).collect();
        assert_eq!(embedded, files);
    }

    #[test]
    fn checksums_do_not_depend_on_the_platform_that_checked_out_the_files() {
        assert!(MIGRATIONS.iter().all(|migration| !migration.sql.contains('\r')));
    }

    #[test]
    fn only_missing_migrations_are_pending() {
        fn names(versions: &[(i32, &Migration)]) -> Vec<&'static str> {
            pending(KNOWN, &applied(versions))
                .unwrap()
                .iter()
                .map(|(_, m)| m.name)
                .collect()
        }
        assert_eq!(names(&[]), ["0001_a", "0002_b"]);
        assert_eq!(names(&[(1, &KNOWN[0])]), ["0002_b"]);
        assert!(names(&[(1, &KNOWN[0]), (2, &KNOWN[1])]).is_empty());
    }

    #[test]
    fn an_edited_or_unknown_migration_is_an_error() {
        assert!(pending(KNOWN, &applied(&[(1, &KNOWN[1])])).is_err());
        assert!(pending(KNOWN, &applied(&[(1, &KNOWN[0]), (2, &KNOWN[1]), (3, &KNOWN[1])])).is_err());
    }
}
