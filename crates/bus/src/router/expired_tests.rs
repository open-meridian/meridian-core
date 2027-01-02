use std::sync::Arc;

use super::*;
use crate::time_left::at_receipt;
use crate::MessageMeta;

const TOPIC: &str = "platform.lake.command.record-prices";
const SECOND: i64 = 1_000_000_000;
/// When the requests below were sent, by their sender's clock.
const SENT: i64 = 1_900_000_000 * SECOND;

/// The wait of a request given `budget_ms`, `received` on a member whose
/// clock says `late_ms` past its sending.
fn wait(received: Instant, budget_ms: i64, late_ms: i64) -> Wait {
    let meta = MessageMeta {
        published_at_ns: SENT,
        deadline_ns: SENT + budget_ms * 1_000_000,
        ..Default::default()
    };
    let now = SENT + late_ms * 1_000_000;
    at_receipt(received, Some(&meta), None, Some(now))
}

/// The refusal speaks of the attempt alone, never of the act, which an
/// earlier attempt may have recorded (the CTO's ruling of 2026-12-28).
#[test]
fn a_late_requests_refusal_says_which_case_it_was_and_speaks_of_its_attempt_alone() {
    let now = Instant::now();
    let late = words(TOPIC, &wait(now, 5_000, 6_500));
    let waited = words(TOPIC, &wait(now, 5_000, 2_000));
    let short = words(TOPIC, &wait(now, 200, 0));
    for said in [&late, &waited, &short] {
        assert!(
            said.starts_with(TOPIC)
                && said.ends_with("this attempt was not run and recorded nothing"),
            "{said}"
        );
        assert!(!said.contains("nothing was recorded"), "{said}");
    }
    let clocks = "the two hosts' clocks differ";
    assert!(
        late.contains("by this member's clock it was sent 6.5 s ago with a wait of 5.0 s")
            && late.contains(clocks),
        "{late}"
    );
    assert!(
        waited.contains("while it waited for its turn") && !waited.contains(clocks),
        "{waited}"
    );
    assert!(
        short.contains("its wait of 200 ms") && !short.contains(clocks),
        "{short}"
    );
}

/// What is logged while it is held.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(line);
        Ok(line.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// What a process that has logged none yet says of what `refuses` logs.
fn said_as(refuses: impl FnOnce(&Logged)) -> String {
    let log = Log::default();
    let writer = log.clone();
    let logging = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let _logging = tracing::subscriber::set_default(logging);
    refuses(&Logged(Mutex::new([None; 3])));
    let said = log.0.lock().unwrap().clone();
    String::from_utf8(said).unwrap()
}

/// A member whose clock is ahead refuses every request sent to it: one line
/// a minute says so, with how many were refused, and not one a request. The
/// other cases are not hidden behind it, and are no warning.
#[test]
fn a_late_requests_line_says_its_case_its_age_and_its_budget_once_a_minute() {
    let began = Instant::now();
    let said = said_as(|logged| {
        for n in 0..61 {
            let now = began + Duration::from_secs(n);
            let late = wait(now, 5_000, 6_500);
            logged.log(TOPIC, "dashboard-1", &late, n + 1, now);
        }
        logged.log(TOPIC, "dashboard-1", &wait(began, 5_000, 2_000), 62, began);
        logged.log(TOPIC, "dashboard-1", &wait(began, 200, 0), 63, began);
    });
    let lines: Vec<&str> = said.lines().collect();
    let expected = [
        ("WARN", "past at receipt", 6_500, 5_000, 1),
        ("WARN", "past at receipt", 6_500, 5_000, 61),
        ("INFO", "past while waiting for its turn", 2_000, 5_000, 62),
        ("INFO", "too short for an answer", 0, 200, 63),
    ];
    assert_eq!(lines.len(), expected.len(), "{said}");
    for (line, (level, case, age, budget, refused)) in lines.iter().zip(expected) {
        for part in [
            format!(" {level} "),
            format!("case=\"{case}\""),
            format!("age_ms={age} "),
            format!("budget_ms={budget} "),
            format!("refused={refused}"),
            format!("topic=\"{TOPIC}\""),
            "caller=\"dashboard-1\"".to_string(),
        ] {
            assert!(line.contains(&part), "{part} in {line}");
        }
    }
}

/// The minute is between the lines, not between the requests' own ends: two
/// whose waits end over a minute apart, both found over within a second,
/// are one line.
#[test]
fn two_requests_refused_within_a_second_are_one_line_however_far_apart_they_ended() {
    let refused = Instant::now() + Duration::from_secs(120);
    let ended = |ago: u64| wait(refused - Duration::from_secs(ago), 5_000, 2_000);
    let (older, newer) = (ended(90), ended(4));
    assert!(newer.ends() - older.ends() > LOGGED_EVERY && newer.ends() < refused);
    let said = said_as(|logged| {
        logged.log(TOPIC, "dashboard-1", &older, 1, refused);
        let soon = refused + Duration::from_millis(900);
        logged.log(TOPIC, "dashboard-1", &newer, 2, soon);
    });
    assert_eq!(said.lines().count(), 1, "{said}");
}
