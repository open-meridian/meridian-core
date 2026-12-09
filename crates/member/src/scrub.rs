//! The scrub, run by a store's writer (step 3b; spec/a-deployment-scales-
//! out-and-fails-over-by-configuration section 9; plan 5j): its record
//! re-read every `<store>.scrub.intervalDays`, at low priority and under its
//! lease, each finding an `IntegrityFinding` kept beside its control
//! partition and said loudly in its log, each run kept for `status`.
//! `meridian-<store> scrub` runs one at once, from inside its pod, and
//! prints what it found as one JSON object.

use std::sync::Arc;
use std::time::Duration;

use meridian_changes::integrity::Scrubbed;
use serde_json::{json, Value};

/// A scrub's run as `status` and the CLI read it.
pub fn report(component: &str, scrubbed: &Scrubbed, finished_at_ns: i64) -> Value {
    json!({
        "component": component,
        "finished_at_ns": finished_at_ns,
        "checked": scrubbed.checked,
        "filled": scrubbed.filled,
        "findings": scrubbed.findings.iter().map(|finding| json!({
            "partition": finding.partition,
            "sequence": finding.sequence,
            "committed_at_ns": finding.committed_at_ns,
            "what": finding.what,
        })).collect::<Vec<_>>(),
    })
}

/// One scrub: the record re-read, its findings and its run kept.
pub fn run_once<S, R>(component: &str, scrub: S, record: R) -> Result<Value, String>
where
    S: FnOnce() -> Result<Scrubbed, String>,
    R: FnOnce(&Scrubbed, &str, i64, i64) -> Result<(), String>,
{
    let clock = crate::clock();
    let started_at_ns = clock.now_ns();
    let scrubbed = scrub()?;
    let finished_at_ns = clock.now_ns().max(started_at_ns + 1);
    record(
        &scrubbed,
        &crate::member::member_name(),
        started_at_ns,
        finished_at_ns,
    )?;
    for finding in &scrubbed.findings {
        tracing::error!(
            component,
            partition = finding.partition,
            sequence = finding.sequence,
            committed_at_ns = finding.committed_at_ns,
            "integrity finding: {}",
            finding.what
        );
    }
    Ok(report(component, &scrubbed, finished_at_ns))
}

/// How long after a run the next one starts: the interval after one that
/// completed; after the `failed`th failed run in a row, ten minutes doubled
/// each time, at most six hours and never past the interval. A failed run
/// waited the whole interval before (seven days by default), so a scrub
/// that could not finish was not run again for a week (batch k2, item 10).
pub fn next_run_after(every: Duration, failed: u32) -> Duration {
    const FIRST: Duration = Duration::from_secs(600);
    const AT_MOST: Duration = Duration::from_secs(6 * 3600);
    match failed {
        0 => every,
        failed => FIRST
            .saturating_mul(1u32 << (failed - 1).min(16))
            .min(AT_MOST)
            .min(every),
    }
}

/// Scrub every interval while this process writes: the first within ten
/// minutes of taking the lease, then every `scrub_every()`, a failed run
/// made again on its back-off ([`next_run_after`]); none where it is 0. Off
/// the runtime's workers: it reads the whole record.
pub fn forever<F>(component: &'static str, once: F)
where
    F: Fn() -> Result<Value, String> + Send + Sync + 'static,
{
    let Some(every) = meridian_changes::integrity::scrub_every() else {
        tracing::info!(component, "the scrub is off (scrub.intervalDays 0)");
        return;
    };
    let once = Arc::new(once);
    tokio::spawn(async move {
        let mut wait = every.min(Duration::from_secs(600));
        let mut failed_in_a_row = 0u32;
        loop {
            tokio::time::sleep(wait).await;
            let run = Arc::clone(&once);
            let failed = match tokio::task::spawn_blocking(move || run()).await {
                Ok(Ok(said)) => {
                    tracing::info!(component, %said, "scrubbed the record");
                    None
                }
                Ok(Err(failed)) => Some(failed),
                Err(failed) => Some(failed.to_string()),
            };
            failed_in_a_row = match failed {
                None => 0,
                Some(_) => failed_in_a_row.saturating_add(1),
            };
            wait = next_run_after(every, failed_in_a_row);
            if let Some(failed) = failed {
                tracing::warn!(
                    component,
                    %failed,
                    failed_in_a_row,
                    again_in_s = wait.as_secs(),
                    "the scrub did not finish; it runs again on its back-off, and status says \
                     since when it has not completed"
                );
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::next_run_after;
    use std::time::Duration;

    /// Batch k2, item 10: a failed run is made again on a short back-off,
    /// not after the whole interval.
    #[test]
    fn a_failed_scrub_runs_again_on_a_short_back_off_not_after_its_interval() {
        let week = Duration::from_secs(7 * 86_400);
        let minutes = |m: u64| Duration::from_secs(m * 60);
        assert_eq!(
            next_run_after(week, 0),
            week,
            "a completed run waits its interval"
        );
        assert_eq!(next_run_after(week, 1), minutes(10));
        assert_eq!(next_run_after(week, 2), minutes(20));
        assert_eq!(next_run_after(week, 3), minutes(40));
        assert_eq!(next_run_after(week, 7), minutes(360), "at most six hours");
        assert_eq!(next_run_after(week, u32::MAX), minutes(360));
        let hour = Duration::from_secs(3600);
        assert_eq!(next_run_after(hour, 4), hour, "never past the interval");
    }
}
