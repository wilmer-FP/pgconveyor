//! Reading and changing the jobs of a queue.
//!
//! `retry` and `cancel` go through the functions of the protocol. The rest reads `conveyor.jobs`, or deletes
//! finished jobs from it, which needs the role that owns the schema.

use std::time::{Duration, SystemTime};

use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use tokio_postgres::Client;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::Json;

use crate::cli::{ListArgs, PruneArgs};

const PRUNE_BATCH: i64 = 1000;

/// A row of `conveyor.jobs`. Timestamps stay as PostgreSQL writes them, in UTC.
#[derive(Deserialize, Serialize)]
pub struct Job {
    pub id: i64,
    pub queue: String,
    pub kind: String,
    pub state: String,
    pub priority: i16,
    pub attempt: i32,
    pub max_attempts: i32,
    pub run_at: String,
    pub created_at: String,
    pub finished_at: Option<String>,
    pub lease_expires_at: Option<String>,
    pub worker_id: Option<String>,
    pub idempotency_key: Option<String>,
    pub args: Box<RawValue>,
    pub errors: Vec<JobError>,
}

#[derive(Deserialize, Serialize)]
pub struct JobError {
    pub attempt: i32,
    pub at: String,
    pub message: String,
}

#[derive(Serialize)]
pub struct QueueStats {
    pub queue: String,
    pub available: i64,
    pub running: i64,
    pub succeeded: i64,
    pub cancelled: i64,
    pub discarded: i64,
    /// How long the job that has waited the most has been ready to run. None when no job is ready.
    pub oldest_available_age_seconds: Option<f64>,
}

pub async fn stats(client: &Client) -> Result<Vec<QueueStats>> {
    // A job enqueued with a run_at in the past has only waited since it was created.
    let rows = client
        .query(
            "SELECT queue,
                count(*) FILTER (WHERE state = 'available'),
                count(*) FILTER (WHERE state = 'running'),
                count(*) FILTER (WHERE state = 'succeeded'),
                count(*) FILTER (WHERE state = 'cancelled'),
                count(*) FILTER (WHERE state = 'discarded'),
                extract(epoch FROM now() - min(greatest(run_at, created_at))
                    FILTER (WHERE state = 'available' AND run_at <= now()))::float8
            FROM conveyor.jobs GROUP BY queue ORDER BY queue",
            &[],
        )
        .await?;
    Ok(rows
        .iter()
        .map(|row| QueueStats {
            queue: row.get(0),
            available: row.get(1),
            running: row.get(2),
            succeeded: row.get(3),
            cancelled: row.get(4),
            discarded: row.get(5),
            oldest_available_age_seconds: row.get(6),
        })
        .collect())
}

pub async fn list(client: &Client, filter: &ListArgs) -> Result<Vec<Job>> {
    let states: Vec<&str> = filter.state.iter().map(|state| state.name()).collect();
    let rows = client
        .query(
            "SELECT to_jsonb(j) FROM conveyor.jobs AS j
            WHERE ($1::text IS NULL OR j.queue = $1)
              AND ($2::text IS NULL OR j.kind = $2)
              AND (cardinality($3::text[]) = 0 OR j.state::text = ANY ($3))
              AND ($4::bigint IS NULL OR j.id < $4)
            ORDER BY j.id DESC LIMIT $5",
            &[
                &filter.queue,
                &filter.kind,
                &states,
                &filter.before,
                &filter.limit,
            ],
        )
        .await?;
    rows.iter()
        .map(|row| Ok(row.try_get::<_, Json<Job>>(0)?.0))
        .collect()
}

pub async fn find(client: &Client, id: i64) -> Result<Option<Job>> {
    let row = client
        .query_opt(
            "SELECT to_jsonb(j) FROM conveyor.jobs AS j WHERE j.id = $1",
            &[&id],
        )
        .await?;
    row.map(|row| Ok(row.try_get::<_, Json<Job>>(0)?.0)).transpose()
}

/// What happened to one of the jobs that a command was asked to change.
#[derive(Serialize)]
pub struct Outcome {
    pub id: i64,
    pub changed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl Outcome {
    fn changed(id: i64) -> Self {
        Self {
            id,
            changed: true,
            reason: None,
        }
    }

    fn unchanged(id: i64, reason: String) -> Self {
        Self {
            id,
            changed: false,
            reason: Some(reason),
        }
    }
}

/// Each job is retried in its own transaction, so one that cannot be does not hold back the others.
pub async fn retry(client: &Client, ids: &[i64], attempts: i32) -> Result<Vec<Outcome>> {
    let mut outcomes = Vec::with_capacity(ids.len());
    for &id in ids {
        outcomes.push(
            match client
                .query_one("SELECT conveyor.retry($1, $2)", &[&id, &attempts])
                .await
            {
                Ok(row) if row.get(0) => Outcome::changed(id),
                Ok(_) => Outcome::unchanged(
                    id,
                    not_in_state(client, id, "only discarded jobs can be retried").await?,
                ),
                Err(error) if error.code() == Some(&SqlState::UNIQUE_VIOLATION) => {
                    Outcome::unchanged(id, "another unfinished job has its idempotency key".to_owned())
                }
                Err(error) => return Err(error.into()),
            },
        );
    }
    Ok(outcomes)
}

pub async fn cancel(client: &Client, ids: &[i64]) -> Result<Vec<Outcome>> {
    let mut outcomes = Vec::with_capacity(ids.len());
    for &id in ids {
        let cancelled: bool = client
            .query_one("SELECT conveyor.cancel($1)", &[&id])
            .await?
            .get(0);
        outcomes.push(if cancelled {
            Outcome::changed(id)
        } else {
            Outcome::unchanged(id, not_in_state(client, id, "it has already finished").await?)
        });
    }
    Ok(outcomes)
}

async fn not_in_state(client: &Client, id: i64, rule: &str) -> Result<String> {
    let row = client
        .query_opt("SELECT state::text FROM conveyor.jobs WHERE id = $1", &[&id])
        .await?;
    Ok(match row {
        Some(row) => format!("it is {}: {rule}", row.get::<_, &str>(0)),
        None => "it does not exist".to_owned(),
    })
}

pub async fn discarded(client: &Client, queue: &str, kind: Option<&str>) -> Result<Vec<i64>> {
    let rows = client
        .query(
            "SELECT id FROM conveyor.jobs
            WHERE state = 'discarded' AND queue = $1 AND ($2::text IS NULL OR kind = $2) ORDER BY id",
            &[&queue, &kind],
        )
        .await?;
    Ok(rows.iter().map(|row| row.get(0)).collect())
}

/// Deletes the finished jobs that match and returns how many, or only counts them in a dry run.
///
/// It goes through the table by id in batches of one short transaction each, so that it never holds many row
/// locks and an interrupted run keeps what it has done.
pub async fn prune(client: &Client, args: &PruneArgs) -> Result<u64> {
    let cutoff = cutoff(client, args.older_than).await?;
    if args.dry_run {
        let row = client
            .query_one(
                "SELECT count(*) FROM conveyor.jobs
                WHERE finished_at < $1
                  AND ($2::text IS NULL OR queue = $2)
                  AND (cardinality($3::text[]) = 0 OR state::text = ANY ($3))",
                &[&cutoff, &args.queue, &args.state],
            )
            .await?;
        return Ok(row.get::<_, i64>(0).unsigned_abs());
    }

    let statement = client
        .prepare(
            "WITH batch AS (
                SELECT id FROM conveyor.jobs
                WHERE id > $4
                  AND finished_at < $1
                  AND ($2::text IS NULL OR queue = $2)
                  AND (cardinality($3::text[]) = 0 OR state::text = ANY ($3))
                ORDER BY id LIMIT $5
                FOR UPDATE SKIP LOCKED
            ), deleted AS (
                DELETE FROM conveyor.jobs AS j USING batch WHERE j.id = batch.id RETURNING j.id
            )
            SELECT count(*), max(id) FROM deleted",
        )
        .await?;
    let (mut total, mut last) = (0, 0_i64);
    loop {
        let row = client
            .query_one(
                &statement,
                &[&cutoff, &args.queue, &args.state, &last, &PRUNE_BATCH],
            )
            .await?;
        let Some(id) = row.get::<_, Option<i64>>(1) else {
            return Ok(total);
        };
        total += row.get::<_, i64>(0).unsigned_abs();
        last = id;
    }
}

/// The database's clock decides, because it also set `finished_at`.
async fn cutoff(client: &Client, age: Duration) -> Result<SystemTime> {
    let row = client
        .query_one("SELECT now() - make_interval(secs => $1)", &[&age.as_secs_f64()])
        .await?;
    Ok(row.try_get(0)?)
}
