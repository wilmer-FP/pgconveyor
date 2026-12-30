//! The command line, as clap definitions.

use std::net::SocketAddr;
use std::time::Duration;

use clap::{Args, Parser, Subcommand, ValueEnum};

use crate::duration;

/// Operate a pgconveyor job queue.
#[derive(Parser)]
#[command(version)]
pub struct Cli {
    /// Connection URL. Prefer the variable: other processes can see the arguments
    #[arg(
        long,
        env = "DATABASE_URL",
        hide_env_values = true,
        global = true,
        value_name = "URL"
    )]
    pub database_url: Option<String>,

    /// Print JSON instead of text
    #[arg(long, global = true)]
    pub json: bool,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub enum Command {
    /// Create the conveyor schema, or bring it up to date
    Migrate {
        /// Print the pending migrations without applying them
        #[arg(long)]
        dry_run: bool,
    },
    /// Count the jobs of each queue by state
    Stats,
    /// List jobs, newest first
    List(ListArgs),
    /// Show a job with its arguments and errors
    Show { id: i64 },
    /// Make discarded jobs available again
    Retry(RetryArgs),
    /// Cancel unfinished jobs. A running handler is told at its next heartbeat
    Cancel {
        /// The jobs to cancel
        #[arg(required = true)]
        ids: Vec<i64>,
    },
    /// Delete finished jobs
    Prune(PruneArgs),
    /// Serve queue depth and waiting time to Prometheus, at /metrics
    ServeMetrics {
        #[arg(long, default_value = "127.0.0.1:9490", value_name = "ADDRESS")]
        listen: SocketAddr,
    },
}

#[derive(Args)]
pub struct ListArgs {
    #[arg(long)]
    pub queue: Option<String>,
    #[arg(long)]
    pub kind: Option<String>,
    /// Can be repeated
    #[arg(long)]
    pub state: Vec<State>,
    /// Only jobs with a lower id, to see the next page
    #[arg(long, value_name = "ID")]
    pub before: Option<i64>,
    #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(i64).range(1..=1000))]
    pub limit: i64,
}

#[derive(Args)]
pub struct RetryArgs {
    /// The jobs to retry
    #[arg(required_unless_present = "all")]
    pub ids: Vec<i64>,
    /// Retry every discarded job of a queue
    #[arg(long, conflicts_with = "ids", requires = "queue")]
    pub all: bool,
    /// With --all, the queue
    // clap does not enforce `requires` when the argument it names conflicts with one that is present.
    #[arg(long, requires = "all", conflicts_with = "ids")]
    pub queue: Option<String>,
    /// With --all, only the jobs of this kind
    #[arg(long, requires = "all", conflicts_with = "ids")]
    pub kind: Option<String>,
    /// How many more attempts to allow, at least
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(i32).range(1..=1000))]
    pub attempts: i32,
}

#[derive(Args)]
pub struct PruneArgs {
    /// Minimum time since the job finished, such as 30d or 12h
    #[arg(long, value_parser = duration::parse, value_name = "DURATION")]
    pub older_than: Duration,
    #[arg(long)]
    pub queue: Option<String>,
    /// Can be repeated; every finished state by default
    #[arg(long, value_parser = ["succeeded", "cancelled", "discarded"])]
    pub state: Vec<String>,
    /// Count the jobs without deleting them
    #[arg(long)]
    pub dry_run: bool,
}

#[derive(Clone, Copy, ValueEnum)]
pub enum State {
    Available,
    Running,
    Succeeded,
    Cancelled,
    Discarded,
}

impl State {
    pub fn name(self) -> &'static str {
        match self {
            Self::Available => "available",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Cancelled => "cancelled",
            Self::Discarded => "discarded",
        }
    }
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    fn parses(line: &str) -> bool {
        Cli::try_parse_from(line.split(' ')).is_ok()
    }

    #[test]
    fn definitions_are_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn retry_takes_ids_or_a_whole_queue() {
        assert!(parses("conveyorctl retry 1 2"));
        assert!(parses("conveyorctl retry --all --queue mail --kind welcome"));
        assert!(!parses("conveyorctl retry"));
        assert!(!parses("conveyorctl retry --all"));
        assert!(!parses("conveyorctl retry 1 --all --queue mail"));
        assert!(!parses("conveyorctl retry 1 --queue mail"));
        assert!(!parses("conveyorctl retry 1 --kind welcome"));
        assert!(!parses("conveyorctl retry --queue mail"));
        assert!(!parses("conveyorctl retry 1 --attempts 0"));
    }

    #[test]
    fn prune_needs_an_age_and_only_takes_finished_states() {
        assert!(parses(
            "conveyorctl prune --older-than 30d --state discarded --state succeeded"
        ));
        assert!(!parses("conveyorctl prune"));
        assert!(!parses("conveyorctl prune --older-than 30"));
        assert!(!parses("conveyorctl prune --older-than 30d --state running"));
    }
}
