//! Runs the binary against PostgreSQL, as an operator would.
//!
//! The server comes from `PGCONVEYOR_TEST_DATABASE_URL`, and each test creates its own database in it. Without the
//! variable the tests do nothing, unless `PGCONVEYOR_REQUIRE_DB=1`, which makes them fail instead.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};

use serde_json::{Value, json};
use tokio_postgres::{Client, NoTls};

/// A database that is dropped at the end of the test, and a connection to it.
struct TestDatabase {
    name: String,
    url: String,
    admin: Client,
    client: Client,
}

impl TestDatabase {
    async fn new() -> Option<Self> {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let Ok(admin_url) = std::env::var("PGCONVEYOR_TEST_DATABASE_URL") else {
            assert!(
                std::env::var("PGCONVEYOR_REQUIRE_DB").as_deref() != Ok("1"),
                "PGCONVEYOR_TEST_DATABASE_URL is not set"
            );
            eprintln!("skipped: PGCONVEYOR_TEST_DATABASE_URL is not set");
            return None;
        };
        let number = COUNTER.fetch_add(1, Ordering::Relaxed);
        let name = format!("conveyorctl_test_{}_{number}", std::process::id());
        let admin = connect(&admin_url).await;
        admin
            .batch_execute(&format!("CREATE DATABASE {name}"))
            .await
            .unwrap();

        let (address, query) = admin_url.split_once('?').unwrap_or((&admin_url, ""));
        let server = address.rsplit_once('/').unwrap().0;
        let url = format!("{server}/{name}?{query}");
        let client = connect(&url).await;
        Some(Self {
            name,
            url,
            admin,
            client,
        })
    }

    async fn migrated() -> Option<Self> {
        let db = Self::new().await?;
        db.ok(&["migrate"]);
        Some(db)
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_conveyorctl"));
        command.args(args).env("DATABASE_URL", &self.url);
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }

    /// Runs a command that must succeed and returns what it printed.
    fn ok(&self, args: &[&str]) -> String {
        let output = self.run(args);
        assert!(output.status.success(), "{args:?}: {}", text(&output.stderr));
        text(&output.stdout)
    }

    /// Runs a command that must fail and returns its error message.
    fn fails(&self, args: &[&str]) -> String {
        let output = self.run(args);
        assert_eq!(
            output.status.code(),
            Some(1),
            "{args:?}: {}",
            text(&output.stdout)
        );
        text(&output.stderr)
    }

    fn json(&self, args: &[&str]) -> Value {
        serde_json::from_str(&self.ok(&[args, &["--json"]].concat())).unwrap()
    }

    /// The ids that `list` prints with these filters.
    fn ids(&self, filters: &[&str]) -> Vec<i64> {
        let jobs = self.json(&[&["list"], filters].concat());
        jobs.as_array()
            .unwrap()
            .iter()
            .map(|job| job["id"].as_i64().unwrap())
            .collect()
    }

    async fn enqueue(&self, queue: &str, kind: &str) -> i64 {
        self.client
            .query_one("SELECT conveyor.enqueue($1, $2)", &[&queue, &kind])
            .await
            .unwrap()
            .get(0)
    }

    /// Enqueues a job and discards it in its first attempt.
    async fn discarded(&self, queue: &str, kind: &str) -> i64 {
        let id = self.enqueue(queue, kind).await;
        self.execute(&format!(
            "SELECT conveyor.claim('{queue}', 'worker-1', 1000, '1 hour');
             SELECT conveyor.fail({id}, 1, 'boom', discard => true)"
        ))
        .await;
        id
    }

    async fn execute(&self, sql: &str) {
        self.client.batch_execute(sql).await.unwrap();
    }

    async fn state(&self, id: i64) -> String {
        self.client
            .query_one("SELECT state::text FROM conveyor.jobs WHERE id = $1", &[&id])
            .await
            .unwrap()
            .get(0)
    }

    async fn drop(self) {
        self.admin
            .batch_execute(&format!("DROP DATABASE {} WITH (FORCE)", self.name))
            .await
            .unwrap();
    }
}

async fn connect(url: &str) -> Client {
    let (client, connection) = tokio_postgres::connect(url, NoTls).await.unwrap();
    tokio::spawn(connection);
    client
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).unwrap()
}

macro_rules! database {
    ($constructor:ident) => {
        match TestDatabase::$constructor().await {
            Some(database) => database,
            None => return,
        }
    };
}

#[tokio::test]
async fn migrate_applies_what_is_missing_once() {
    let db = database!(new);
    let pending = db.json(&["migrate", "--dry-run"])["pending"].clone();
    assert_eq!(pending[0], "0001_create_jobs");
    assert!(
        db.fails(&["stats"]).contains("run `conveyorctl migrate`"),
        "the dry run must change nothing"
    );

    assert_eq!(db.json(&["migrate"])["applied"], pending);
    assert_eq!(db.json(&["migrate"])["applied"], json!([]));
    assert_eq!(db.ok(&["migrate"]), "the schema is up to date\n");
    assert_eq!(db.ok(&["migrate", "--dry-run"]), "the schema is up to date\n");
    db.drop().await;
}

#[tokio::test]
async fn concurrent_migrations_wait_for_each_other() {
    let db = database!(new);
    let children: Vec<Child> = (0..4)
        .map(|_| {
            db.command(&["migrate", "--json"])
                .stdout(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    let mut applied = 0;
    for child in children {
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        let result: Value = serde_json::from_slice(&output.stdout).unwrap();
        applied += usize::from(result["applied"] != json!([]));
    }
    assert_eq!(applied, 1);
    db.drop().await;
}

#[tokio::test]
async fn a_failed_migration_leaves_the_database_unchanged() {
    let db = database!(new);
    // The first migration creates this type too.
    db.execute("CREATE SCHEMA conveyor; CREATE TYPE conveyor.job_state AS ENUM ('mine')")
        .await;

    let error = db.fails(&["migrate"]);
    assert!(
        error.contains("0001_create_jobs") && error.contains("already exists"),
        "{error}"
    );
    let tables: i64 = db
        .client
        .query_one(
            "SELECT count(*) FROM pg_tables WHERE schemaname = 'conveyor'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(tables, 0);
    db.drop().await;
}

#[tokio::test]
async fn migrate_refuses_a_database_it_does_not_understand() {
    let db = database!(migrated);
    db.execute("INSERT INTO conveyor.schema_migrations VALUES (999, '0999_future', 'x')")
        .await;
    assert!(db.fails(&["migrate"]).contains("migration 999"));

    db.execute(
        "DELETE FROM conveyor.schema_migrations WHERE version = 999;
         UPDATE conveyor.schema_migrations SET checksum = 'x' WHERE version = 2",
    )
    .await;
    assert!(db.fails(&["migrate"]).contains("0002_enqueue was edited"));
    db.drop().await;
}

#[tokio::test]
async fn stats_count_jobs_and_measure_the_wait() {
    let db = database!(migrated);
    assert_eq!(db.ok(&["stats"]), "no jobs\n");

    db.discarded("mail", "welcome").await;
    let old = db.enqueue("mail", "welcome").await;
    db.execute(&format!(
        "UPDATE conveyor.jobs SET created_at = now() - interval '1 hour', run_at = now() - interval '10 minutes'
         WHERE id = {old};
         SELECT conveyor.enqueue('mail', 'welcome', run_at => now() + interval '1 day');
         SELECT conveyor.enqueue('reports', 'weekly', run_at => now() + interval '1 day')"
    ))
    .await;

    let stats = db.json(&["stats"]);
    let [mail, reports] = stats.as_array().unwrap().as_slice() else {
        panic!("{stats}")
    };
    assert_eq!(
        (&mail["queue"], &mail["available"], &mail["discarded"]),
        (&json!("mail"), &json!(2), &json!(1))
    );
    let wait = mail["oldest_available_age_seconds"].as_f64().unwrap();
    assert!((600.0..660.0).contains(&wait), "waited {wait} s");
    assert_eq!(
        reports["oldest_available_age_seconds"],
        Value::Null,
        "a job for tomorrow is not waiting"
    );
    assert!(db.ok(&["stats"]).contains("10m"));
    db.drop().await;
}

#[tokio::test]
async fn list_filters_and_pages() {
    let db = database!(migrated);
    let first = db.enqueue("mail", "welcome").await;
    let second = db.discarded("reports", "weekly").await;
    let third = db.enqueue("mail", "goodbye").await;

    assert_eq!(db.ids(&[]), [third, second, first]);
    assert_eq!(db.ids(&["--queue", "mail"]), [third, first]);
    assert_eq!(db.ids(&["--kind", "weekly"]), [second]);
    assert_eq!(db.ids(&["--state", "discarded", "--state", "running"]), [second]);
    assert_eq!(db.ids(&["--limit", "2"]), [third, second]);
    assert_eq!(db.ids(&["--before", &second.to_string()]), [first]);
    assert_eq!(db.ok(&["list", "--queue", "none"]), "no jobs\n");

    let page = db.run(&["list", "--limit", "2"]);
    assert!(text(&page.stderr).contains(&format!("--before {second}")));
    db.drop().await;
}

#[tokio::test]
async fn show_prints_arguments_and_errors_without_control_characters() {
    let db = database!(migrated);
    let id: i64 = db
        .client
        .query_one(
            r#"SELECT conveyor.enqueue('mail', E'wel\x1bcome', '{"amount": 12345678901234567890.10}')"#,
            &[],
        )
        .await
        .unwrap()
        .get(0);
    db.execute("SELECT conveyor.claim('mail', 'worker-1', 1, '1 hour')")
        .await;
    db.execute(&format!(
        r"SELECT conveyor.fail({id}, 1, E'line one\n\x1b[2Jline two')"
    ))
    .await;

    let id = id.to_string();
    let shown = db.ok(&["show", &id]);
    assert!(shown.contains(r"wel\u{1b}come"), "{shown}");
    assert!(
        shown.contains(r#"{"amount": 12345678901234567890.10}"#),
        "the number must not be rounded: {shown}"
    );
    assert!(
        shown.contains("line one\n") && shown.contains(r"\u{1b}[2Jline two"),
        "{shown}"
    );
    assert!(!shown.contains('\u{1b}') && !db.ok(&["list"]).contains('\u{1b}'));

    let job = db.json(&["show", &id]);
    assert_eq!(
        (&job["state"], &job["errors"][0]["attempt"]),
        (&json!("available"), &json!(1))
    );
    assert!(db.fails(&["show", "999"]).contains("does not exist"));
    db.drop().await;
}

#[tokio::test]
async fn retry_reports_every_job_and_fails_if_one_could_not_be_retried() {
    let db = database!(migrated);
    let discarded = db.discarded("mail", "welcome").await;
    let available = db.enqueue("mail", "welcome").await;

    let output = db.run(&[
        "retry",
        &available.to_string(),
        "999",
        &discarded.to_string(),
        "--attempts",
        "9",
    ]);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(text(&output.stdout), format!("retried job {discarded}\n"));
    let errors = text(&output.stderr);
    assert!(
        errors.contains(&format!("job {available} was not retried: it is available")),
        "{errors}"
    );
    assert!(
        errors.contains("job 999 was not retried: it does not exist"),
        "{errors}"
    );

    let job = db.json(&["show", &discarded.to_string()]);
    assert_eq!((&job["state"], &job["attempt"]), (&json!("available"), &json!(1)));
    assert_eq!(job["max_attempts"], json!(10), "nine more after the first");
    db.drop().await;
}

#[tokio::test]
async fn retry_all_takes_the_discarded_jobs_of_one_queue() {
    let db = database!(migrated);
    let welcome = db.discarded("mail", "welcome").await;
    let goodbye = db.discarded("mail", "goodbye").await;
    let report = db.discarded("reports", "weekly").await;

    db.ok(&["retry", "--all", "--queue", "mail", "--kind", "welcome"]);
    assert_eq!(
        (db.state(welcome).await, db.state(goodbye).await),
        ("available".into(), "discarded".into())
    );
    db.ok(&["retry", "--all", "--queue", "mail"]);
    assert_eq!(
        (db.state(goodbye).await, db.state(report).await),
        ("available".into(), "discarded".into())
    );
    assert_eq!(db.ok(&["retry", "--all", "--queue", "mail"]), "no jobs\n");
    db.drop().await;
}

#[tokio::test]
async fn retry_says_when_another_job_has_the_idempotency_key() {
    let db = database!(migrated);
    let old = db.discarded("mail", "welcome").await;
    db.execute(&format!(
        "UPDATE conveyor.jobs SET idempotency_key = 'once' WHERE id = {old};
         SELECT conveyor.enqueue('mail', 'welcome', idempotency_key => 'once')"
    ))
    .await;
    let other = db.discarded("mail", "goodbye").await;

    let error = db.fails(&["retry", &old.to_string(), &other.to_string()]);
    assert!(error.contains("idempotency key"), "{error}");
    assert_eq!(
        (db.state(old).await, db.state(other).await),
        ("discarded".into(), "available".into())
    );
    db.drop().await;
}

#[tokio::test]
async fn cancel_stops_unfinished_jobs_only() {
    let db = database!(migrated);
    let finished = db.discarded("mail", "welcome").await;
    let waiting = db.enqueue("mail", "welcome").await;

    let error = db.fails(&["cancel", &waiting.to_string(), &finished.to_string()]);
    assert!(
        error.contains(&format!("job {finished} was not cancelled: it is discarded")),
        "{error}"
    );
    assert_eq!(
        (db.state(waiting).await, db.state(finished).await),
        ("cancelled".into(), "discarded".into())
    );
    db.drop().await;
}

#[tokio::test]
async fn prune_deletes_old_finished_jobs_and_nothing_else() {
    let db = database!(migrated);
    // More than two batches of old jobs, mixed with recent and unfinished ones.
    db.execute(
        "INSERT INTO conveyor.jobs (queue, kind, state, created_at, finished_at)
         SELECT CASE WHEN n % 2 = 0 THEN 'mail' ELSE 'reports' END, 'k',
             (CASE WHEN n % 3 = 0 THEN 'discarded' ELSE 'succeeded' END)::conveyor.job_state,
             now() - interval '40 days', now() - CASE WHEN n % 5 = 0 THEN interval '1 day' ELSE interval '31 days' END
         FROM generate_series(1, 3000) AS n;
         INSERT INTO conveyor.jobs (queue, kind, created_at) VALUES ('mail', 'k', now() - interval '1 year')",
    )
    .await;
    let count = |args: &[&str]| db.json(&[&["prune", "--older-than", "30d"], args].concat())["jobs"].clone();

    assert_eq!(count(&["--dry-run"]), json!(2400));
    assert_eq!(count(&["--queue", "mail", "--state", "discarded"]), json!(400));
    assert_eq!(count(&["--dry-run"]), json!(2000));
    assert_eq!(db.ok(&["prune", "--older-than", "30d"]), "deleted 2000 jobs\n");
    assert_eq!(count(&[]), json!(0));
    let stats = db.json(&["stats"]);
    let left = |state: &str| {
        stats
            .as_array()
            .unwrap()
            .iter()
            .map(|q| q[state].as_i64().unwrap())
            .sum::<i64>()
    };
    assert_eq!(
        (left("available"), left("succeeded") + left("discarded")),
        (1, 600)
    );
    db.drop().await;
}

#[tokio::test]
async fn metrics_are_served_until_the_process_is_stopped() {
    let db = database!(new);
    let mut server = db
        .command(&["serve-metrics", "--listen", "127.0.0.1:0"])
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut log = BufReader::new(server.stderr.take().unwrap());
    let mut line = String::new();
    log.read_line(&mut line).unwrap();
    let address = line
        .trim()
        .strip_prefix("serving http://")
        .unwrap()
        .strip_suffix("/metrics")
        .unwrap();

    // The schema does not exist yet: the scrape fails without details, and the server goes on.
    let response = get(address, "/metrics");
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert!(response.ends_with("cannot read the queue\n"), "{response}");

    db.ok(&["migrate"]);
    db.enqueue("mail", "welcome").await;
    let response = get(address, "/metrics");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(
        response.contains("content-type: text/plain; version=0.0.4"),
        "{response}"
    );
    assert!(
        response.contains("conveyor_jobs{queue=\"mail\",state=\"available\"} 1\n"),
        "{response}"
    );
    assert!(
        response.contains("conveyor_oldest_available_job_age_seconds{queue=\"mail\"} "),
        "{response}"
    );
    assert!(get(address, "/").starts_with("HTTP/1.1 404"));

    server.kill().unwrap();
    server.wait().unwrap();
    db.drop().await;
}

fn get(address: &str, path: &str) -> String {
    let mut stream = TcpStream::connect(address).unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

#[tokio::test]
async fn output_can_be_cut_short() {
    let db = database!(migrated);
    db.execute("SELECT conveyor.enqueue('mail', 'k') FROM generate_series(1, 1000)")
        .await;
    let mut child = db
        .command(&["list", "--limit", "1000", "--json"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    drop(child.stdout.take()); // as `list | head -1` does
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{}", text(&output.stderr));
    db.drop().await;
}

#[test]
fn a_missing_or_wrong_database_is_explained() {
    let run = |url: Option<&str>| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_conveyorctl"));
        command.arg("stats").env_remove("DATABASE_URL");
        if let Some(url) = url {
            command.env("DATABASE_URL", url);
        }
        let output = command.output().unwrap();
        assert_eq!(output.status.code(), Some(1));
        text(&output.stderr)
    };
    assert!(run(None).contains("set DATABASE_URL"));
    let error = run(Some("postgres://user:hunter2@127.0.0.1:1/db"));
    assert!(
        error.contains("cannot connect") && !error.contains("hunter2"),
        "{error}"
    );
}
