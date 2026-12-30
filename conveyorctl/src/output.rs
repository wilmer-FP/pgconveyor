//! Text for people. Everything that comes from a job goes through [`clean`]: whoever enqueues a job chooses its
//! kind and arguments, and could otherwise send escape sequences to the operator's terminal.

use std::fmt::Write;
use std::time::Duration;

use crate::duration;
use crate::jobs::{Job, Outcome, QueueStats};

const ERROR_WIDTH: usize = 60;

pub fn stats(queues: &[QueueStats]) -> String {
    if queues.is_empty() {
        return "no jobs\n".to_owned();
    }
    let rows = queues.iter().map(|q| {
        vec![
            clean(&q.queue),
            q.available.to_string(),
            q.running.to_string(),
            q.succeeded.to_string(),
            q.cancelled.to_string(),
            q.discarded.to_string(),
            q.oldest_available_age_seconds.map_or("-".to_owned(), age),
        ]
    });
    table(
        &[
            "QUEUE",
            "AVAILABLE",
            "RUNNING",
            "SUCCEEDED",
            "CANCELLED",
            "DISCARDED",
            "OLDEST WAITING",
        ],
        rows.collect(),
    )
}

pub fn jobs(jobs: &[Job]) -> String {
    if jobs.is_empty() {
        return "no jobs\n".to_owned();
    }
    let rows = jobs.iter().map(|job| {
        vec![
            job.id.to_string(),
            clean(&job.queue),
            clean(&job.kind),
            job.state.clone(),
            format!("{}/{}", job.attempt, job.max_attempts),
            timestamp(&job.run_at),
            job.errors
                .last()
                .map_or("-".to_owned(), |error| shorten(&error.message)),
        ]
    });
    table(
        &[
            "ID",
            "QUEUE",
            "KIND",
            "STATE",
            "ATTEMPT",
            "RUN AT (UTC)",
            "LAST ERROR",
        ],
        rows.collect(),
    )
}

pub fn job(job: &Job) -> String {
    let mut fields = vec![
        ("id", job.id.to_string()),
        ("queue", clean(&job.queue)),
        ("kind", clean(&job.kind)),
        ("state", job.state.clone()),
        ("attempt", format!("{} of {}", job.attempt, job.max_attempts)),
        ("priority", job.priority.to_string()),
        ("created at", timestamp(&job.created_at)),
        ("run at", timestamp(&job.run_at)),
    ];
    let optional = [
        ("lease expires at", job.lease_expires_at.as_deref().map(timestamp)),
        ("finished at", job.finished_at.as_deref().map(timestamp)),
        ("worker", job.worker_id.as_deref().map(clean)),
        ("idempotency key", job.idempotency_key.as_deref().map(clean)),
    ];
    fields.extend(
        optional
            .into_iter()
            .filter_map(|(name, value)| Some((name, value?))),
    );
    fields.push(("args", clean(job.args.get())));

    let mut text = String::new();
    for (name, value) in fields {
        let _ = writeln!(text, "{name:<17} {value}");
    }
    for error in &job.errors {
        let _ = writeln!(
            text,
            "\nattempt {} failed at {}",
            error.attempt,
            timestamp(&error.at)
        );
        for line in error.message.lines() {
            let _ = writeln!(text, "    {}", clean(line));
        }
    }
    text
}

/// One line for each job that changed. The others are reported as errors.
pub fn outcomes(verb: &str, outcomes: &[Outcome]) -> String {
    outcomes
        .iter()
        .filter(|outcome| outcome.changed)
        .fold(String::new(), |mut text, outcome| {
            let _ = writeln!(text, "{verb} job {}", outcome.id);
            text
        })
}

fn table(headers: &[&str], rows: Vec<Vec<String>>) -> String {
    let headers = headers.iter().map(|&header| header.to_owned()).collect();
    let rows: Vec<Vec<String>> = std::iter::once(headers).chain(rows).collect();
    let widths: Vec<usize> = (0..rows[0].len())
        .map(|column| {
            rows.iter()
                .map(|row| row[column].chars().count())
                .max()
                .unwrap_or(0)
        })
        .collect();
    // The first row is the header, so a column is numeric when all the others are.
    let numeric: Vec<bool> = (0..widths.len())
        .map(|column| rows[1..].iter().all(|row| row[column].parse::<i64>().is_ok()))
        .collect();

    let mut text = String::new();
    for row in &rows {
        let mut line = String::new();
        for (column, cell) in row.iter().enumerate() {
            let width = widths[column];
            let _ = if numeric[column] {
                write!(line, "{cell:>width$}  ")
            } else {
                write!(line, "{cell:<width$}  ")
            };
        }
        text.push_str(line.trim_end());
        text.push('\n');
    }
    text
}

/// Escapes what a terminal would act on: control characters, and the invisible ones that reorder text.
fn clean(text: &str) -> String {
    let mut cleaned = String::with_capacity(text.len());
    for c in text.chars() {
        if c.is_control()
            || matches!(c, '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        {
            cleaned.extend(c.escape_default());
        } else {
            cleaned.push(c);
        }
    }
    cleaned
}

fn shorten(message: &str) -> String {
    let line = clean(message.lines().next().unwrap_or_default());
    if line.chars().count() <= ERROR_WIDTH && message.lines().count() <= 1 {
        return line;
    }
    let mut short: String = line.chars().take(ERROR_WIDTH - 1).collect();
    short.push('…');
    short
}

/// "2026-12-30T19:00:00.123456+00:00" to "2026-12-30 19:00:00". Anything else, such as "infinity", stays.
fn timestamp(text: &str) -> String {
    match text.split_once('T') {
        Some((date, time)) if time.len() >= 8 && time.is_ascii() => format!("{date} {}", &time[..8]),
        _ => text.to_owned(),
    }
}

fn age(seconds: f64) -> String {
    Duration::try_from_secs_f64(seconds.max(0.0).trunc()).map_or("-".to_owned(), duration::format)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_are_aligned_to_the_right_and_text_to_the_left() {
        let rows = vec![
            vec!["mail".to_owned(), "5".to_owned()],
            vec!["analysis".to_owned(), "120".to_owned()],
        ];
        assert_eq!(
            table(&["QUEUE", "JOBS"], rows),
            "QUEUE     JOBS\nmail         5\nanalysis   120\n"
        );
    }

    #[test]
    fn text_from_a_job_cannot_control_the_terminal() {
        assert_eq!(
            clean("a\u{1b}[2Jb\nc\u{9b}d\u{202e}e"),
            "a\\u{1b}[2Jb\\nc\\u{9b}d\\u{202e}e"
        );
        assert_eq!(clean("análisis ✓"), "análisis ✓");
    }

    #[test]
    fn long_errors_are_shortened_to_their_first_line() {
        assert_eq!(shorten("boom"), "boom");
        assert_eq!(shorten(""), "");
        assert_eq!(shorten("first\nsecond"), "first…");
        assert_eq!(shorten(&"é".repeat(200)).chars().count(), ERROR_WIDTH);
    }

    #[test]
    fn timestamps_lose_their_fraction_and_infinity_is_kept() {
        assert_eq!(
            timestamp("2026-12-30T19:00:00.123456+00:00"),
            "2026-12-30 19:00:00"
        );
        assert_eq!(timestamp("2026-12-30T19:00:00+00:00"), "2026-12-30 19:00:00");
        assert_eq!(timestamp("infinity"), "infinity");
    }

    #[test]
    fn ages_are_readable() {
        assert_eq!(age(3725.9), "1h 2m");
        assert_eq!(age(-0.5), "0s");
        assert_eq!(age(f64::INFINITY), "-");
    }
}
