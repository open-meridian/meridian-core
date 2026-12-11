//! A browser session's own record in the dashboard's table (decisions/031):
//! written in the statement that removes the row, so an end is recorded
//! once whichever replica made it; and an extension written through, so no
//! other replica's older copy ends it.

use std::sync::Arc;

use meridian_dashboard_bin::session::{
    self, Ended, Ending, SessionBounds, Sessions, ABSOLUTE_NS, IDLE_NS, RECORDS_KEPT_NS,
};

use super::{count, migrated, MINUTE_NS, T0};

fn rows(url: &str) -> Vec<(String, String, String, i64)> {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query(
            "SELECT subject, kind, reason, at_ns FROM dashboard_session_record ORDER BY at_ns",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect()
}

#[test]
fn a_lapse_swept_by_two_replicas_is_recorded_once_dated_at_its_bound() {
    let (url, database) = migrated("session_lapse_once");
    let replica = || {
        Sessions::keeping(Arc::new(session::InPostgres::on(database.clone())), T0)
            .expect("the sessions' latest use is read")
    };
    let (a, b) = (replica(), replica());
    let key = a.start("ada", "Ada", vec![], T0);
    assert!(b.find(&key, T0).is_some());
    let past = T0 + IDLE_NS + MINUTE_NS;
    a.sweep(past);
    b.sweep(past);
    assert!(b.find(&key, past).is_none());
    assert_eq!(
        rows(&url),
        vec![("ada".into(), "ended".into(), "idle".into(), T0 + IDLE_NS)]
    );
}

/// Sessions until sign-out turned off (decisions/015, amended 2026-12-10):
/// the next start ends in one statement the sessions past the ruled bounds,
/// each recorded when found, never at a bound that was not in force then;
/// one within them stays.
#[test]
fn turned_off_sessions_past_the_ruled_bounds_end_at_the_next_start_dated_when_found() {
    let (url, database) = migrated("session_until_sign_out_off");
    let store = || Arc::new(session::InPostgres::on(database.clone()));
    let long = Sessions::keeping_by(store(), T0, SessionBounds::UNTIL_SIGN_OUT)
        .expect("the sessions' latest use is read");
    let old = long.start("ada", "Ada", vec![], T0);
    let now = T0 + 3 * 24 * 60 * MINUTE_NS;
    assert!(long.touch_through(&old, now).unwrap().is_some());
    let recent = long.start("ben", "Ben", vec![], now - 20 * MINUTE_NS);
    let restarted = now + MINUTE_NS;
    let ruled = Sessions::keeping(store(), restarted).expect("the sessions' latest use is read");
    ruled.sweep(restarted);
    assert!(ruled.find(&old, restarted).is_none());
    assert!(ruled.find(&recent, restarted).is_some());
    assert_eq!(
        rows(&url),
        vec![("ada".into(), "ended".into(), "absolute".into(), restarted)]
    );
}

const HOUR_NS: i64 = 60 * MINUTE_NS;

/// Kept in use every 20 minutes from `from` to `until`.
fn used_until(sessions: &Sessions, key: &str, from: i64, until: i64) {
    let mut now = from;
    while now < until {
        now = (now + 20 * MINUTE_NS).min(until);
        assert!(sessions.touch_through(key, now).unwrap().is_some());
    }
}

/// Turned off after a bound of the ruled ones fell, while the 400 days were
/// in force: the end is dated when found, at the restart.
#[test]
fn turned_off_a_bound_between_the_last_use_and_the_restart_is_dated_when_found() {
    let (url, database) = migrated("session_counted_off");
    let store = || Arc::new(session::InPostgres::on(database.clone()));
    let long = Sessions::keeping_by(store(), T0, SessionBounds::UNTIL_SIGN_OUT)
        .expect("the sessions' latest use is read");
    let ada = long.start("ada", "Ada", vec![], T0);
    let used = T0 + 8 * HOUR_NS;
    assert!(long.touch_through(&ada, used).unwrap().is_some());
    long.sweep(used);
    let restarted = T0 + 13 * HOUR_NS;
    Sessions::keeping(store(), restarted)
        .expect("the sessions' latest use is read")
        .sweep(restarted);
    assert_eq!(
        rows(&url),
        vec![("ada".into(), "ended".into(), "absolute".into(), restarted)]
    );
}

/// Kept under the ruled bounds, turned on, then off: the sweep under the
/// 400 days marked the row, so its 12 hours fell under other bounds.
#[test]
fn turned_on_and_off_again_a_row_kept_under_the_ruled_bounds_is_dated_when_found() {
    let (url, database) = migrated("session_counted_on_off");
    let store = || Arc::new(session::InPostgres::on(database.clone()));
    let ada = Sessions::keeping(store(), T0)
        .expect("the sessions' latest use is read")
        .start("ada", "Ada", vec![], T0);
    let on = T0 + HOUR_NS;
    Sessions::keeping_by(store(), on, SessionBounds::UNTIL_SIGN_OUT)
        .expect("the sessions' latest use is read")
        .sweep(on);
    let off = T0 + 48 * HOUR_NS;
    let ruled = Sessions::keeping(store(), off).expect("the sessions' latest use is read");
    ruled.sweep(off);
    assert!(ruled.find(&ada, off).is_none());
    assert_eq!(
        rows(&url),
        vec![("ada".into(), "ended".into(), "absolute".into(), off)]
    );
}

/// The bounds unchanged: an end found after another session's use is still
/// dated at its bound (Q48).
#[test]
fn with_the_bounds_unchanged_a_bound_before_another_sessions_use_is_dated_at_the_bound() {
    let (url, database) = migrated("session_counted_unchanged");
    let store = || Arc::new(session::InPostgres::on(database.clone()));
    let a = Sessions::keeping(store(), T0).expect("the sessions' latest use is read");
    let ada = a.start("ada", "Ada", vec![], T0);
    used_until(&a, &ada, T0, T0 + ABSOLUTE_NS - MINUTE_NS);
    let ben = a.start("ben", "Ben", vec![], T0 + ABSOLUTE_NS);
    assert!(a
        .touch_through(&ben, T0 + ABSOLUTE_NS + 29 * MINUTE_NS)
        .unwrap()
        .is_some());
    let later = T0 + ABSOLUTE_NS + 31 * MINUTE_NS;
    Sessions::keeping(store(), later)
        .expect("the sessions' latest use is read")
        .sweep(later);
    assert_eq!(
        rows(&url),
        vec![(
            "ada".into(),
            "ended".into(),
            "absolute".into(),
            T0 + ABSOLUTE_NS
        )]
    );
}

/// A row a release before kept, without the bounds or a sign-in's begin:
/// read as counted by the ruled bounds, which is all it counted by, and as
/// begun at its start, the stricter check.
#[test]
fn a_row_kept_before_migration_20_reads_as_counted_by_the_ruled_bounds_and_begun_at_its_start() {
    use session::SessionStore;
    let (url, database) = migrated("session_counted_default");
    postgres::Client::connect(&url, postgres::NoTls)
        .unwrap()
        .execute(
            "INSERT INTO dashboard_browser_session
                 (session_hash, subject, display_name, directory_groups,
                  signed_in_at_ns, last_seen_at_ns)
             VALUES ('h', 'ada', 'Ada', '{}', $1, $1)",
            &[&T0],
        )
        .unwrap();
    let kept = session::InPostgres::on(database.clone())
        .kept("h")
        .unwrap()
        .expect("kept");
    assert_eq!(
        kept.counted,
        session::Counted::by(&SessionBounds::DEFAULT, 0)
    );
    assert_eq!(
        (kept.sign_in_began_at_ns, kept.sign_in_began_ns()),
        (0, T0),
        "and its sign-in as begun at its start"
    );

    // One through a provider keeps when its sign-in began.
    let sessions = Sessions::keeping(Arc::new(session::InPostgres::on(database.clone())), T0)
        .expect("the sessions' latest use is read");
    let key = sessions.start_begun_at("ada", "Ada", vec![], T0, T0 - 3 * MINUTE_NS / 2);
    let kept = session::InPostgres::on(database.clone())
        .kept(&meridian_dashboard_bin::terminal::hashed(&key))
        .unwrap()
        .expect("kept");
    assert_eq!(kept.sign_in_began_ns(), T0 - 3 * MINUTE_NS / 2);
}

#[test]
fn an_extension_on_one_replica_stands_on_another_past_the_old_end() {
    let (url, database) = migrated("session_extension");
    let replica = || {
        Sessions::keeping(Arc::new(session::InPostgres::on(database.clone())), T0)
            .expect("the sessions' latest use is read")
    };
    let (a, b) = (replica(), replica());
    let key = a.start("ada", "Ada", vec!["traders".into()], T0);
    let near = T0 + ABSOLUTE_NS - 5 * MINUTE_NS;
    // Both kept in use; the other replica holds a copy from just before.
    let mut now = T0;
    while now < near - MINUTE_NS {
        now = (now + 20 * MINUTE_NS).min(near - MINUTE_NS);
        assert!(a.touch_through(&key, now).unwrap().is_some());
    }
    assert!(b.find(&key, near).is_some());
    assert!(a
        .extend(&key, vec!["desk".into()], near, &extension(&key, near))
        .unwrap());
    let past = T0 + ABSOLUTE_NS + MINUTE_NS;
    let found = b.find(&key, past).expect("the extension stands");
    assert_eq!(
        SessionBounds::DEFAULT.absolute_end(&found),
        near + ABSOLUTE_NS
    );
    assert_eq!(found.directory_groups, vec!["desk".to_string()]);
    b.sweep(past);
    assert_eq!(
        rows(&url),
        vec![("ada".into(), "extended".into(), "local".into(), near)],
        "the extension recorded, and nothing ended"
    );
    assert_eq!(count(&url, "dashboard_browser_session"), 1);
}

/// The record an extension at `at_ns` is kept with.
fn extension(key: &str, at_ns: i64) -> session::Record {
    session::Record {
        session_hash: meridian_dashboard_bin::terminal::hashed(key),
        subject: "ada".into(),
        started_at_ns: T0,
        last_seen_at_ns: at_ns,
        at_ns,
        recorded_at_ns: at_ns,
        kind: "extended".into(),
        reason: "local".into(),
        outcome: "extended".into(),
        by: "ada".into(),
    }
}

#[test]
fn an_extension_whose_row_is_gone_writes_no_record() {
    let (url, database) = migrated("session_extension_gone");
    let sessions = Sessions::keeping(Arc::new(session::InPostgres::on(database.clone())), T0)
        .expect("the sessions' latest use is read");
    let key = sessions.start("ada", "Ada", vec![], T0);
    sessions
        .end(&key, Ending::sign_out("ada", T0))
        .expect("the end is made");
    let ended = rows(&url).len();
    assert!(!sessions
        .extend(
            &key,
            vec![],
            T0 + MINUTE_NS,
            &extension(&key, T0 + MINUTE_NS)
        )
        .unwrap());
    assert_eq!(rows(&url).len(), ended, "no extension recorded");
}

#[test]
fn a_reset_records_each_session_it_ends_and_the_records_hold_no_token_or_name() {
    let (url, database) = migrated("session_records_kept");
    let sessions = Sessions::keeping(Arc::new(session::InPostgres::on(database.clone())), T0)
        .expect("the sessions' latest use is read");
    let keys: Vec<String> = (0..3)
        .map(|_| sessions.start("ada", "Ada Park", vec!["traders".into()], T0))
        .collect();
    assert_eq!(
        sessions.end_person("ada", Ending::new(Ended::PasswordReset, "ada", T0)),
        Ok(3)
    );
    let reasons: Vec<String> = rows(&url).into_iter().map(|row| row.2).collect();
    assert_eq!(reasons, vec!["password_reset"; 3]);

    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let columns: Vec<String> = client
        .query(
            "SELECT column_name FROM information_schema.columns
              WHERE table_schema = current_schema() AND table_name = 'dashboard_session_record'",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    for absent in ["display_name", "directory_groups", "address", "user_agent"] {
        assert!(!columns.iter().any(|c| c == absent), "{columns:?}");
    }
    let written: Vec<String> = client
        .query(
            "SELECT concat_ws('|', session_hash, subject, kind, reason, outcome, by_subject)
               FROM dashboard_session_record",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    for row in &written {
        assert!(keys.iter().all(|key| !row.contains(key.as_str())), "{row}");
        assert!(
            !row.contains("Ada Park") && !row.contains("traders"),
            "{row}"
        );
    }

    // Kept 90 days, then removed by the sweep.
    sessions.sweep(T0 + RECORDS_KEPT_NS);
    assert_eq!(count(&url, "dashboard_session_record"), 3);
    sessions.sweep(T0 + RECORDS_KEPT_NS + MINUTE_NS);
    assert_eq!(count(&url, "dashboard_session_record"), 0);
}

/// "Stay signed in" through a provider holds its state, nonce and verifier
/// in flight under a kind of its own, which the table takes, and which one
/// copy puts and another spends once, as a sign-in's.
#[test]
fn an_extension_in_flight_is_held_and_spent_once_across_copies() {
    use meridian_dashboard_bin::in_flight::{InFlightStore, InPostgres};
    use serde_json::json;
    const EXTENSION: &str = "extension";
    let (_url, database) = migrated("extension_in_flight");
    let (one, other) = (
        InPostgres::on(database.clone()),
        InPostgres::on(database.clone()),
    );
    let held = json!({"verifier": "v", "nonce": "n", "session": "hash"});
    one.put(EXTENSION, "the-state", &held, T0 + MINUTE_NS, 10)
        .expect("the table takes an extension's kind");
    assert_eq!(other.take(EXTENSION, "the-state", T0).unwrap(), Some(held));
    assert_eq!(
        one.take(EXTENSION, "the-state", T0).unwrap(),
        None,
        "spent once"
    );
}
