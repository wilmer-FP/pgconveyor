//! `conveyorctl`: operates a pgconveyor job queue from the command line.

mod cli;
mod db;
mod duration;
mod jobs;
mod metrics;
mod migrate;
mod output;

use std::io::{self, Write};
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use clap::Parser;
use serde::Serialize;
use serde_json::json;
use tokio_postgres::error::SqlState;

use cli::{Cli, Command};
use db::Database;
use jobs::Outcome;

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("error: {error:#}");
            if needs_migration(&error) {
                eprintln!("the conveyor schema is missing or out of date: run `conveyorctl migrate`");
            }
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<ExitCode> {
    let url = cli
        .database_url
        .context("set DATABASE_URL or pass --database-url")?;
    let database = Database::new(&url)?;
    let printer = Printer { json: cli.json };

    if let Command::ServeMetrics { listen } = cli.command {
        metrics::serve(database, listen).await?;
        return Ok(ExitCode::SUCCESS);
    }

    let mut client = database.connect().await?;
    match cli.command {
        Command::Migrate { dry_run: true } => {
            let pending = migrate::dry_run(&client).await?;
            printer.print(&json!({ "pending": pending }), || lines("pending", &pending))?;
        }
        Command::Migrate { dry_run: false } => {
            let applied = migrate::up(&mut client).await?;
            printer.print(&json!({ "applied": applied }), || lines("applied", &applied))?;
        }
        Command::Stats => {
            let queues = jobs::stats(&client).await?;
            printer.print(&queues, || output::stats(&queues))?;
        }
        Command::List(filter) => {
            let found = jobs::list(&client, &filter).await?;
            printer.print(&found, || output::jobs(&found))?;
            if let (false, Some(last)) = (cli.json, found.last())
                && i64::try_from(found.len()) == Ok(filter.limit)
            {
                eprintln!("there may be more: add --before {}", last.id);
            }
        }
        Command::Show { id } => {
            let Some(job) = jobs::find(&client, id).await? else {
                bail!("job {id} does not exist")
            };
            printer.print(&job, || output::job(&job))?;
        }
        Command::Retry(args) => {
            let ids = match &args.queue {
                Some(queue) if args.all => jobs::discarded(&client, queue, args.kind.as_deref()).await?,
                _ => args.ids,
            };
            let outcomes = jobs::retry(&client, &ids, args.attempts).await?;
            return printer.print_outcomes("retried", &outcomes);
        }
        Command::Cancel { ids } => {
            let outcomes = jobs::cancel(&client, &ids).await?;
            return printer.print_outcomes("cancelled", &outcomes);
        }
        Command::Prune(args) => {
            let count = jobs::prune(&client, &args).await?;
            let verb = if args.dry_run { "would delete" } else { "deleted" };
            let jobs = if count == 1 { "job" } else { "jobs" };
            printer.print(&json!({ "jobs": count, "deleted": !args.dry_run }), || {
                format!("{verb} {count} {jobs}\n")
            })?;
        }
        Command::ServeMetrics { .. } => unreachable!("handled above"),
    }
    Ok(ExitCode::SUCCESS)
}

struct Printer {
    json: bool,
}

impl Printer {
    fn print(&self, value: &impl Serialize, text: impl FnOnce() -> String) -> Result<()> {
        let output = if self.json {
            serde_json::to_string_pretty(value)? + "\n"
        } else {
            text()
        };
        match io::stdout().write_all(output.as_bytes()) {
            Err(error) if error.kind() == io::ErrorKind::BrokenPipe => Ok(()), // as in `list | head -1`
            result => Ok(result?),
        }
    }

    /// Fails when any of the jobs could not be changed, after reporting all of them.
    fn print_outcomes(&self, verb: &str, outcomes: &[Outcome]) -> Result<ExitCode> {
        self.print(&outcomes, || {
            if outcomes.is_empty() {
                "no jobs\n".to_owned()
            } else {
                output::outcomes(verb, outcomes)
            }
        })?;
        for outcome in outcomes {
            if let (false, Some(reason)) = (self.json, &outcome.reason) {
                eprintln!("job {} was not {verb}: {reason}", outcome.id);
            }
        }
        Ok(if outcomes.iter().all(|outcome| outcome.changed) {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        })
    }
}

fn lines(verb: &str, migrations: &[&str]) -> String {
    if migrations.is_empty() {
        return "the schema is up to date\n".to_owned();
    }
    migrations.iter().map(|name| format!("{verb} {name}\n")).collect()
}

fn needs_migration(error: &anyhow::Error) -> bool {
    let code = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<tokio_postgres::Error>()?.code());
    code.is_some_and(|code| {
        [
            SqlState::UNDEFINED_TABLE,
            SqlState::UNDEFINED_FUNCTION,
            SqlState::INVALID_SCHEMA_NAME,
        ]
        .contains(code)
    })
}
