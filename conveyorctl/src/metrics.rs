//! Serves the state of the queues to Prometheus.
//!
//! Each scrape opens a connection and closes it, so there is no connection to lose when the database restarts.
//! What happens inside the workers, such as how long jobs take, is not visible from here.

use std::fmt::Write;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use axum::Router;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use crate::db::Database;
use crate::jobs::{self, QueueStats};

/// Less than the 10 seconds that Prometheus waits by default.
const SCRAPE_TIMEOUT: Duration = Duration::from_secs(9);

pub async fn serve(database: Database, listen: SocketAddr) -> Result<()> {
    let listener = TcpListener::bind(listen)
        .await
        .with_context(|| format!("cannot listen on {listen}"))?;
    eprintln!("serving http://{}/metrics", listener.local_addr()?);
    // The lock lets one scrape at a time reach the database, however many clients ask.
    let app = Router::new()
        .route("/metrics", get(scrape))
        .with_state(Arc::new(Mutex::new(database)));
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn scrape(State(database): State<Arc<Mutex<Database>>>) -> Response {
    let result = tokio::time::timeout(SCRAPE_TIMEOUT, async {
        let database = database.lock().await;
        let client = database.connect().await?;
        // Stops the query in the server too, which would go on after the timeout here.
        client
            .batch_execute(&format!("SET statement_timeout = {}", SCRAPE_TIMEOUT.as_millis()))
            .await?;
        jobs::stats(&client).await
    })
    .await
    .unwrap_or_else(|_| {
        Err(anyhow::anyhow!(
            "no answer from the database in {SCRAPE_TIMEOUT:?}"
        ))
    });

    match result {
        Ok(queues) => (
            [(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
            render(&queues),
        )
            .into_response(),
        Err(error) => {
            // The details go to the log only: whoever can scrape need not know about the database.
            eprintln!("scrape failed: {error:#}");
            (StatusCode::SERVICE_UNAVAILABLE, "cannot read the queue\n").into_response()
        }
    }
}

/// Queue names need no escaping: the table only accepts `[a-z][a-z0-9_]*`.
fn render(queues: &[QueueStats]) -> String {
    let mut text = String::from(
        "# HELP conveyor_jobs Jobs in the table, by queue and state.\n# TYPE conveyor_jobs gauge\n",
    );
    for q in queues {
        let states = [
            ("available", q.available),
            ("running", q.running),
            ("succeeded", q.succeeded),
            ("cancelled", q.cancelled),
            ("discarded", q.discarded),
        ];
        for (state, count) in states {
            let _ = writeln!(
                text,
                "conveyor_jobs{{queue=\"{}\",state=\"{state}\"}} {count}",
                q.queue
            );
        }
    }
    text.push_str(
        "# HELP conveyor_oldest_available_job_age_seconds How long the oldest job ready to run has waited, or 0.\n\
         # TYPE conveyor_oldest_available_job_age_seconds gauge\n",
    );
    for q in queues {
        let age = q.oldest_available_age_seconds.unwrap_or(0.0).max(0.0);
        let _ = writeln!(
            text,
            "conveyor_oldest_available_job_age_seconds{{queue=\"{}\"}} {age}",
            q.queue
        );
    }
    text
}

async fn shutdown_signal() {
    let interrupt = async {
        // Without a handler the signal ends the process, which is what it is for.
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                () = interrupt => {}
                _ = terminate.recv() => {}
            }
            return;
        }
    }
    interrupt.await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_the_prometheus_text_format() {
        let queue = QueueStats {
            queue: "mail".to_owned(),
            available: 3,
            running: 1,
            succeeded: 10,
            cancelled: 0,
            discarded: 2,
            oldest_available_age_seconds: Some(12.5),
        };
        assert_eq!(
            render(&[queue]),
            "# HELP conveyor_jobs Jobs in the table, by queue and state.\n\
             # TYPE conveyor_jobs gauge\n\
             conveyor_jobs{queue=\"mail\",state=\"available\"} 3\n\
             conveyor_jobs{queue=\"mail\",state=\"running\"} 1\n\
             conveyor_jobs{queue=\"mail\",state=\"succeeded\"} 10\n\
             conveyor_jobs{queue=\"mail\",state=\"cancelled\"} 0\n\
             conveyor_jobs{queue=\"mail\",state=\"discarded\"} 2\n\
             # HELP conveyor_oldest_available_job_age_seconds How long the oldest job ready to run has waited, or 0.\n\
             # TYPE conveyor_oldest_available_job_age_seconds gauge\n\
             conveyor_oldest_available_job_age_seconds{queue=\"mail\"} 12.5\n"
        );
    }
}
