//! The lake's processes refuse a start whose counts cannot be served (DL
//! 2026-12-24 00:14, D; Batch n, point 2): more databases than writer
//! groups, and several databases with no ownership record. By their own
//! configured counts, before any database is asked.

use std::io::Read;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// How long a refused start may take: nothing is waited for.
const REFUSED_WITHIN: Duration = Duration::from_secs(10);

/// What `meridian-lake <args>` with `env` alone says, and whether it ended
/// refused within [`REFUSED_WITHIN`]; ended here where it did not.
fn started(args: &[&str], env: &[(&str, &str)]) -> (bool, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_meridian-lake"))
        .args(args)
        .env_clear()
        // Nothing listens there: a start not refused waits for it.
        .env("MERIDIAN_LAKE_DATABASE_URL", "postgres://l@127.0.0.1:1/l")
        .env(
            "MERIDIAN_LAKE_DATABASE_URL_1",
            "postgres://l@127.0.0.1:1/l1",
        )
        .env("MERIDIAN_LAKE_DATABASES", "2")
        .envs(env.iter().copied())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let began = Instant::now();
    let ended = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break Some(status);
        }
        if began.elapsed() > REFUSED_WITHIN {
            child.kill().unwrap();
            child.wait().unwrap();
            break None;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let mut said = String::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut said)
        .unwrap();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut said)
        .unwrap();
    (ended.is_some_and(|status| !status.success()), said)
}

/// The writer, a reader, and the migrate Job's container, which seeds.
const PROCESSES: [(&[&str], &str); 3] =
    [(&[], "writer"), (&[], "reader"), (&["migrate"], "writer")];

#[test]
fn a_start_with_more_databases_than_writer_groups_is_refused_naming_both_counts() {
    for (args, mode) in PROCESSES {
        let (refused, said) = started(
            args,
            &[
                ("MERIDIAN_MEMBER_MODE", mode),
                (
                    "MERIDIAN_CONTROL_DATABASE_URL",
                    "postgres://c@127.0.0.1:1/c",
                ),
            ],
        );
        assert!(
            refused
                && said.contains("MERIDIAN_LAKE_DATABASES is 2")
                && said.contains("MERIDIAN_WRITER_GROUPS is 1"),
            "{args:?} as {mode}: refused {refused}: {said}"
        );
    }
}

#[test]
fn a_start_with_several_databases_and_no_ownership_record_is_refused_naming_both() {
    for (args, mode) in PROCESSES {
        let (refused, said) = started(
            args,
            &[
                ("MERIDIAN_MEMBER_MODE", mode),
                ("MERIDIAN_WRITER_GROUPS", "2"),
            ],
        );
        assert!(
            refused
                && said.contains("MERIDIAN_LAKE_DATABASES is 2")
                && said.contains("MERIDIAN_CONTROL_DATABASE_URL"),
            "{args:?} as {mode}: refused {refused}: {said}"
        );
    }
}
