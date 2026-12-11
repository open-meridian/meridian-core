//! The sessions' own tests: [`Sessions`] over each store, and the replicas'
//! races.

use super::*;

const T0: i64 = 1_790_380_800_000_000_000;

#[test]
fn a_session_ends_after_30_minutes_idle() {
    let sessions = Sessions::default();
    let key = sessions.start("ada", "Ada", vec![], T0);
    assert!(
        sessions.find(&key, T0 + IDLE_NS).is_some(),
        "exactly the bound is still in"
    );
    assert!(sessions.find(&key, T0 + 2 * IDLE_NS + 1).is_none());
    assert!(
        sessions.find(&key, T0 + 2 * IDLE_NS).is_none(),
        "and once gone it stays gone"
    );
}

#[test]
fn use_keeps_a_session_alive_but_never_past_12_hours() {
    let sessions = Sessions::default();
    let key = sessions.start("ada", "Ada", vec![], T0);
    let mut now = T0;
    while now + 20 * MINUTE_NS <= T0 + ABSOLUTE_NS {
        now += 20 * MINUTE_NS;
        assert!(sessions.find(&key, now).is_some());
    }
    assert!(sessions.find(&key, T0 + ABSOLUTE_NS + 1).is_none());
}

#[test]
fn tokens_are_unguessable_and_distinct() {
    let sessions = Sessions::default();
    let a = sessions.start("ada", "Ada", vec![], T0);
    let b = sessions.start("ada", "Ada", vec![], T0);
    assert_ne!(a, b);
    assert_eq!(a.len(), 43, "32 random bytes");
    assert_ne!(
        sessions.find(&a, T0).unwrap().form_token,
        a,
        "the form token is not the session token"
    );
}

#[test]
fn a_peek_neither_touches_nor_ends_a_session() {
    let store = Arc::new(InMemory::default());
    let sessions = kept_in(&store);
    let key = sessions.start("ada", "Ada", vec![], T0);
    let later = T0 + 20 * MINUTE_NS;
    let peeked = sessions.peek(&key, later).unwrap().expect("live");
    assert_eq!(peeked.last_seen_at_ns, T0, "its last use is not moved");
    // Read again past the recheck, from the table: still not moved.
    assert_eq!(
        sessions
            .peek(&key, T0 + 29 * MINUTE_NS)
            .unwrap()
            .unwrap()
            .last_seen_at_ns,
        T0
    );
    sessions.sweep(later);
    assert_eq!(
        store.kept.lock().unwrap()[&crate::terminal::hashed(&key)].last_seen_at_ns,
        T0
    );
    // Past the idle bound it says nothing, and leaves the row for the sweep.
    assert!(sessions.peek(&key, T0 + IDLE_NS + 1).unwrap().is_none());
    assert_eq!(store.kept.lock().unwrap().len(), 1);
    // And a use is counted as before.
    assert!(sessions.find(&key, later).is_some());
    assert_eq!(
        sessions.peek(&key, later).unwrap().unwrap().last_seen_at_ns,
        later
    );
    // A session ended on another replica is gone once the table is read.
    let other = kept_in(&store);
    other
        .end(&key, Ending::new(Ended::SignOut, "ada", T0))
        .expect("the end is made");
    assert!(sessions.peek(&key, later + RECHECK_NS).unwrap().is_none());
}

#[test]
fn a_marker_is_one_persons_in_one_deployment() {
    let ada = "https://directory.example.org|8812";
    let a = marker("DEP-1", ada);
    assert_eq!(a.len(), MARKER_CHARS);
    assert_eq!(a, marker("DEP-1", ada), "computed the same each time");
    assert_ne!(a, marker("DEP-1", "https://directory.example.org|8813"));
    assert_ne!(a, marker("DEP-2", ada), "another deployment");
    assert_ne!(
        a,
        marker("DEP-1", "https://other.example.org|8812"),
        "another issuer"
    );
    assert!(!a.contains("8812"));
}

#[test]
fn a_sweep_forgets_only_the_expired() {
    let sessions = Sessions::default();
    let stale = sessions.start("old", "Old", vec![], T0);
    let fresh = sessions.start("new", "New", vec![], T0 + IDLE_NS);
    sessions.sweep(T0 + IDLE_NS + MINUTE_NS);
    assert!(sessions.find(&stale, T0 + IDLE_NS + MINUTE_NS).is_none());
    assert!(sessions.find(&fresh, T0 + IDLE_NS + MINUTE_NS).is_some());
}

fn kept_in(store: &Arc<InMemory>) -> Sessions {
    kept_at(store, T0)
}

fn kept_at(store: &Arc<InMemory>, now_ns: i64) -> Sessions {
    Sessions::keeping(Arc::clone(store) as Arc<dyn SessionStore>, now_ns)
        .expect("the sessions' latest use is read")
}

#[test]
fn a_session_survives_a_restart_with_its_form_token_and_its_bounds() {
    let store = Arc::new(InMemory::default());
    let before = kept_in(&store);
    let key = before.start("ada", "Ada", vec!["traders".into()], T0);
    let form = before.find(&key, T0).unwrap().form_token;
    // The process goes; a new one over the same table.
    drop(before);
    let after = kept_in(&store);
    let found = after.find(&key, T0 + MINUTE_NS).expect("still signed in");
    assert_eq!(found.subject, "ada");
    assert_eq!(found.directory_groups, vec!["traders".to_string()]);
    assert_eq!(found.form_token, form, "the same form token, kept nowhere");
    // The bounds count from the sign-in and the last use, as before.
    assert!(after.find(&key, T0 + MINUTE_NS + IDLE_NS + 1).is_none());
    assert!(
        kept_in(&store).find(&key, T0 + 2 * MINUTE_NS).is_none(),
        "a lapsed session is gone from the table too"
    );
}

#[test]
fn the_table_holds_no_token_and_a_forged_one_finds_nothing() {
    let store = Arc::new(InMemory::default());
    let sessions = kept_in(&store);
    let key = sessions.start("ada", "Ada", vec![], T0);
    let kept = store.kept.lock().unwrap();
    assert!(!kept.contains_key(&key), "kept by hash, never the token");
    assert!(kept.values().all(|s| s.form_token.is_empty()));
    drop(kept);
    assert!(kept_in(&store)
        .find(&crate::terminal::hashed(&key), T0)
        .is_none());
}

#[test]
fn a_sign_out_or_a_reset_on_one_replica_ends_the_session_on_another() {
    let store = Arc::new(InMemory::default());
    let a = kept_in(&store);
    let b = kept_in(&store);
    let key = a.start("ada", "Ada", vec![], T0);
    let other = a.start("ada", "Ada", vec![], T0);
    assert!(b.find(&key, T0).is_some());
    assert!(b.find(&other, T0).is_some());
    a.end(&key, Ending::new(Ended::SignOut, "ada", T0))
        .expect("the end is made");
    // Within the recheck, b may still serve what it holds; past it, no.
    assert!(b.find(&key, T0 + RECHECK_NS).is_none());
    assert_eq!(
        a.end_person("ada", Ending::new(Ended::PasswordReset, "ada", T0)),
        Ok(1)
    );
    assert!(b.find(&other, T0 + 2 * RECHECK_NS).is_none());
}

#[test]
fn the_dashboards_time_away_is_not_counted_as_idle() {
    // Ruling 854: two people, one using the dashboard up to the moment
    // it stops, one idle 20 minutes by then; it is away 45 minutes.
    let store = Arc::new(InMemory::default());
    let before = kept_in(&store);
    let idle = before.start("bo", "Bo", vec![], T0 - 20 * MINUTE_NS);
    let busy = before.start("ada", "Ada", vec![], T0 - 20 * MINUTE_NS);
    assert!(before.find(&busy, T0).is_some());
    before.sweep(T0);
    drop(before);
    let back = T0 + 45 * MINUTE_NS;
    let after = kept_at(&store, back);
    // Its first sweep keeps both: their idle clocks moved on by the gap.
    after.sweep(back);
    assert_eq!(store.kept.lock().unwrap().len(), 2);
    assert!(
        after.find(&busy, back + MINUTE_NS).is_some(),
        "a restart 45 minutes after the last use keeps the person signed in"
    );
    // Bo was idle 20 minutes when it stopped: 10 more after it is back.
    assert!(after.is_live(&idle, back + 9 * MINUTE_NS).unwrap());
    assert!(!after.is_live(&idle, back + 11 * MINUTE_NS).unwrap());
    assert!(after.find(&idle, back + 11 * MINUTE_NS).is_none());
    // Idle still counts after the restart, from the last use since.
    assert!(after.find(&busy, back + MINUTE_NS + IDLE_NS + 1).is_none());
}

#[test]
fn the_absolute_bound_counts_from_the_sign_in_whatever_the_time_away() {
    let store = Arc::new(InMemory::default());
    let before = kept_in(&store);
    let key = before.start("ada", "Ada", vec![], T0);
    let late = T0 + ABSOLUTE_NS - 5 * MINUTE_NS;
    let mut now = T0;
    while now + 20 * MINUTE_NS < late {
        now += 20 * MINUTE_NS;
        assert!(before.find(&key, now).is_some());
    }
    assert!(before.find(&key, late).is_some());
    before.sweep(late);
    drop(before);
    let after = kept_at(&store, late + HOUR_NS);
    assert!(after.find(&key, late + HOUR_NS).is_none());
}

#[test]
fn a_second_replica_starting_beside_a_serving_one_moves_no_idle_clock() {
    let store = Arc::new(InMemory::default());
    let serving = kept_in(&store);
    let idle = serving.start("bo", "Bo", vec![], T0);
    let busy = serving.start("ada", "Ada", vec![], T0);
    let now = T0 + 25 * MINUTE_NS;
    assert!(serving.find(&busy, now).is_some());
    let beside = kept_at(&store, now);
    assert!(!beside.is_live(&idle, T0 + IDLE_NS + MINUTE_NS).unwrap());
}

/// The sessions' table, briefly away while `away` is set.
#[derive(Default)]
struct Away {
    inner: InMemory,
    away: std::sync::atomic::AtomicBool,
}

impl Away {
    fn answers(&self) -> Result<(), String> {
        if self.away.load(std::sync::atomic::Ordering::SeqCst) {
            Err("the sessions' table is away".into())
        } else {
            Ok(())
        }
    }

    /// Another replica extends the session at `at_ns`, and uses it then.
    fn extended_elsewhere(&self, hash: &str, at_ns: i64) {
        let mut kept = self.inner.kept.lock().unwrap();
        let session = kept.get_mut(hash).expect("kept");
        session.extended_at_ns = at_ns;
        session.last_seen_at_ns = at_ns;
    }
}

impl SessionStore for Away {
    fn keep(&self, hash: &str, session: &Session) -> Result<(), String> {
        self.answers()?;
        self.inner.keep(hash, session)
    }
    fn kept(&self, hash: &str) -> Result<Option<Session>, String> {
        self.answers()?;
        self.inner.kept(hash)
    }
    fn touch(&self, hash: &str, last_seen_at_ns: i64) -> Result<(), String> {
        self.answers()?;
        self.inner.touch(hash, last_seen_at_ns)
    }
    fn end(&self, hash: &str, ending: &Ending) -> Result<(), String> {
        self.answers()?;
        self.inner.end(hash, ending)
    }
    fn end_person(&self, subject: &str, ending: &Ending) -> Result<usize, String> {
        self.answers()?;
        self.inner.end_person(subject, ending)
    }
    fn sweep(&self, now_ns: i64, resumed: Resumed) -> Result<(), String> {
        self.answers()?;
        self.inner.sweep(now_ns, resumed)
    }
    fn latest_use(&self) -> Result<Option<i64>, String> {
        self.answers()?;
        self.inner.latest_use()
    }
}

fn over(store: &Arc<Away>) -> Sessions {
    Sessions::keeping(Arc::clone(store) as Arc<dyn SessionStore>, T0)
        .expect("the sessions' latest use is read")
}

#[test]
fn a_start_that_cannot_read_the_latest_use_counts_no_time_away_as_idle() {
    // Bo last used it 20 minutes before it stopped; it is away 45 minutes,
    // and its table is away at the moment it starts again.
    let store = Arc::new(Away::default());
    let before = over(&store);
    before.start("bo", "Bo", vec![], T0 - 20 * MINUTE_NS);
    drop(before);
    let back = T0 + 45 * MINUTE_NS;
    store.away.store(true, std::sync::atomic::Ordering::SeqCst);
    // Unavailable, never a start that counts no time away: nothing serves
    // or sweeps until it is read.
    assert!(Sessions::keeping(Arc::clone(&store) as Arc<dyn SessionStore>, back).is_err());
    store.away.store(false, std::sync::atomic::Ordering::SeqCst);
    let started = Sessions::keeping(Arc::clone(&store) as Arc<dyn SessionStore>, back)
        .expect("read once the table answers");
    started.sweep(back);
    assert_eq!(
        store.inner.kept.lock().unwrap().len(),
        1,
        "the time away was counted as Bo's idleness"
    );
}

#[test]
fn an_end_the_table_did_not_make_is_unavailable_and_another_replica_serves_on() {
    let store = Arc::new(Away::default());
    let (a, b) = (over(&store), over(&store));
    let key = a.start("ada", "Ada", vec![], T0);
    assert!(b.find(&key, T0).is_some());
    store.away.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(a.end(&key, Ending::new(Ended::SignOut, "ada", T0)).is_err());
    store.away.store(false, std::sync::atomic::Ordering::SeqCst);
    assert!(
        store.inner.records().is_empty(),
        "no record of an end not made"
    );
    assert!(b.find(&key, T0 + RECHECK_NS).is_some());
    assert!(a.find(&key, T0 + RECHECK_NS).is_some());
}

#[test]
fn an_end_the_table_did_not_make_leaves_this_replicas_copy_serving() {
    // Access spec, "a copy this replica holds within both bounds stands"
    // while the table is away: an end that was not made takes nothing from
    // this replica either, so it does not answer the person as signed out
    // while the others serve on.
    let store = Arc::new(Away::default());
    let a = over(&store);
    let key = a.start("ada", "Ada", vec![], T0);
    store.away.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(a.end(&key, Ending::new(Ended::SignOut, "ada", T0)).is_err());
    assert!(
        a.find(&key, T0 + crate::clock::SECOND_NS).is_some(),
        "the copy held here stands while the table is away"
    );
}

#[test]
fn with_the_table_away_a_copy_held_past_its_12_hours_is_unavailable_not_ended() {
    let store = Arc::new(Away::default());
    let (a, b) = (over(&store), over(&store));
    let key = a.start("ada", "Ada", vec![], T0);
    let hash = crate::terminal::hashed(&key);
    // B holds a copy read five minutes before the 12 hours; A then
    // extends it, and the table goes away.
    let near = T0 + ABSOLUTE_NS - 5 * MINUTE_NS;
    store.inner.touch(&hash, near).unwrap();
    assert!(b.find(&key, near).is_some());
    store.extended_elsewhere(&hash, near + MINUTE_NS);
    store.away.store(true, std::sync::atomic::Ordering::SeqCst);
    let later = T0 + ABSOLUTE_NS + 6 * MINUTE_NS;
    assert!(b.peek_hashed(&hash, later).is_err(), "peek");
    assert!(b.find_hashed(&hash, later).is_err(), "find");
    // Past the cap no extension can have moved it.
    let capped = T0 + EXTENSION_CAP_NS + 1;
    assert!(
        matches!(b.peek_hashed(&hash, capped), Ok(None)),
        "peek at the cap"
    );
    assert!(
        matches!(b.find_hashed(&hash, capped), Ok(None)),
        "find at the cap"
    );
}

#[test]
fn a_copy_held_past_its_12_hours_is_read_again_before_it_is_called_ended() {
    let store = Arc::new(InMemory::default());
    let (a, b) = (kept_in(&store), kept_in(&store));
    let key = a.start("ada", "Ada", vec![], T0);
    let hash = crate::terminal::hashed(&key);
    let near = T0 + ABSOLUTE_NS - 5 * MINUTE_NS;
    store.touch(&hash, near).unwrap();
    assert!(b.find(&key, near).is_some());
    {
        let mut kept = store.kept.lock().unwrap();
        let session = kept.get_mut(&hash).unwrap();
        session.extended_at_ns = near + MINUTE_NS;
        session.last_seen_at_ns = near + MINUTE_NS;
    }
    assert!(b
        .is_live_hashed(&hash, T0 + ABSOLUTE_NS + MINUTE_NS)
        .unwrap());
}

#[test]
fn use_is_written_so_a_restart_counts_idle_from_the_last_use() {
    let store = Arc::new(InMemory::default());
    let sessions = kept_in(&store);
    let key = sessions.start("ada", "Ada", vec![], T0);
    // Used for an hour, every ten minutes, answered from memory and the
    // table between.
    let mut now = T0;
    for _ in 0..6 {
        now += 10 * MINUTE_NS;
        assert!(sessions.find(&key, now).is_some());
    }
    sessions.sweep(now);
    let restarted = kept_in(&store);
    assert!(
        restarted.find(&key, now + IDLE_NS - MINUTE_NS).is_some(),
        "idle is counted from the last use, not the sign-in"
    );
}

// ── Sessions until sign-out, in a development deployment ─────────────────────
// Decisions/015, amended 2026-12-10: long bounds, not absent ones.

const DAY_NS: i64 = 24 * HOUR_NS;

fn until_sign_out(store: &Arc<InMemory>, now_ns: i64) -> Sessions {
    Sessions::keeping_by(
        Arc::clone(store) as Arc<dyn SessionStore>,
        now_ns,
        SessionBounds::UNTIL_SIGN_OUT,
    )
    .expect("the sessions' latest use is read")
}

#[test]
fn until_sign_out_a_session_outlives_30_minutes_idle_and_12_hours_and_ends_at_400_days() {
    let store = Arc::new(InMemory::default());
    let sessions = until_sign_out(&store, T0);
    let key = sessions.start("ada", "Ada", vec![], T0);
    // Unused for 13 hours: past both ruled bounds.
    assert!(sessions.find(&key, T0 + 13 * HOUR_NS).is_some());
    sessions.sweep(T0 + 2 * DAY_NS);
    assert!(
        sessions.find(&key, T0 + 2 * DAY_NS).is_some(),
        "a sweep leaves it"
    );
    // 400 days after the sign-in it ends, as the absolute end.
    let past = T0 + UNTIL_SIGN_OUT_NS + MINUTE_NS;
    sessions.sweep(past);
    assert!(sessions.find(&key, past).is_none());
    let records = store.records();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(
        (records[0].reason.as_str(), records[0].at_ns),
        ("absolute", T0 + UNTIL_SIGN_OUT_NS)
    );
}

#[test]
fn turning_it_off_ends_at_the_next_start_the_sessions_past_the_ruled_bounds_dated_when_found() {
    let store = Arc::new(InMemory::default());
    let long = until_sign_out(&store, T0);
    // Ada signed in 3 days ago and used it just now; Ben 20 minutes ago.
    let old = long.start("ada", "Ada", vec![], T0);
    let now = T0 + 3 * DAY_NS;
    assert!(long.touch_through(&old, now).unwrap().is_some());
    let recent = long.start("ben", "Ben", vec![], now - 20 * MINUTE_NS);
    long.sweep(now);
    // Turned off: the next start counts by the ruled bounds.
    let restarted = now + MINUTE_NS;
    let ruled = kept_at(&store, restarted);
    ruled.sweep(restarted);
    assert!(ruled.find(&old, restarted).is_none(), "past its 12 hours");
    assert!(
        ruled.find(&recent, restarted).is_some(),
        "within the ruled bounds, so it stays"
    );
    let records = store.records();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0].subject, "ada");
    assert_eq!(records[0].reason, "absolute");
    assert_eq!(
        records[0].at_ns, restarted,
        "recorded when found, never at a bound that was not in force then"
    );
    assert_eq!(records[0].recorded_at_ns, restarted);
}

#[test]
fn two_replicas_on_different_bounds_over_one_table_end_a_session_once_and_the_ruled_one_first() {
    let store = Arc::new(InMemory::default());
    let (long, ruled) = (until_sign_out(&store, T0), kept_in(&store));
    let key = long.start("ada", "Ada", vec![], T0);
    let later = T0 + 13 * HOUR_NS;
    assert!(long.find(&key, later).is_some(), "live on the long bounds");
    // A replica still on the ruled bounds, while the value is turned on,
    // ends it earlier: harmless, and recorded once.
    assert!(ruled.find(&key, later).is_none());
    assert!(
        long.find(&key, later + RECHECK_NS + 1).is_none(),
        "the long replica reads the table again and finds it gone"
    );
    // Its row is counted by the 400 days, which no sweep of the ruled
    // replica has yet re-marked: dated when found, late and never early.
    let records = store.records();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(
        (records[0].reason.as_str(), records[0].at_ns),
        ("absolute", later)
    );
}

// ── The bounds a row is counted by, and since when ───────────────────────────
// Decisions/015, amended 2026-12-10: a clock's end is recorded at the time it
// was found, never back-dated to a bound that was not in force then. With the
// bounds unchanged, it is dated at its bound (Q48), whoever finds it.

/// A session kept in use every 20 minutes from `from` to `until`.
fn used_until(sessions: &Sessions, key: &str, from: i64, until: i64) {
    let mut now = from;
    while now < until {
        now = (now + 20 * MINUTE_NS).min(until);
        assert!(sessions.touch_through(key, now).unwrap().is_some());
    }
}

fn ended_at(store: &InMemory) -> Vec<(String, String, i64)> {
    store
        .records()
        .into_iter()
        .filter(|record| record.kind == "ended")
        .map(|record| (record.subject, record.reason, record.at_ns))
        .collect()
}

#[test]
fn turned_off_a_bound_between_the_last_use_and_the_restart_is_dated_when_found() {
    let store = Arc::new(InMemory::default());
    let long = until_sign_out(&store, T0);
    let ada = long.start("ada", "Ada", vec![], T0);
    let used = T0 + 8 * HOUR_NS;
    assert!(long.touch_through(&ada, used).unwrap().is_some());
    long.sweep(used);
    // Turned off five hours later: her 12 hours fell at T0 + 12h, when the
    // 400 days were in force.
    let restarted = T0 + 13 * HOUR_NS;
    kept_at(&store, restarted).sweep(restarted);
    assert_eq!(
        ended_at(&store),
        [("ada".into(), "absolute".into(), restarted)]
    );
}

#[test]
fn turned_on_and_off_again_a_row_kept_under_the_ruled_bounds_is_dated_when_found() {
    let store = Arc::new(InMemory::default());
    let ada = kept_in(&store).start("ada", "Ada", vec![], T0);
    // On an hour later: the row is counted by the 400 days from then.
    let on = T0 + HOUR_NS;
    until_sign_out(&store, on).sweep(on);
    // Off two days later: her 12 hours fell while the 400 days were in force.
    let off = T0 + 2 * DAY_NS;
    let ruled = kept_at(&store, off);
    ruled.sweep(off);
    assert!(ruled.find(&ada, off).is_none());
    assert_eq!(ended_at(&store), [("ada".into(), "absolute".into(), off)]);
}

#[test]
fn with_the_bounds_unchanged_a_bound_before_another_sessions_use_is_dated_at_the_bound() {
    let store = Arc::new(InMemory::default());
    let a = kept_in(&store);
    let ada = a.start("ada", "Ada", vec![], T0);
    used_until(&a, &ada, T0, T0 + ABSOLUTE_NS - MINUTE_NS);
    let ben = a.start("ben", "Ben", vec![], T0 + ABSOLUTE_NS);
    assert!(a
        .touch_through(&ben, T0 + ABSOLUTE_NS + 29 * MINUTE_NS)
        .unwrap()
        .is_some());
    // No sweep removed Ada at her 12 hours; another replica, starting after
    // Ben's use, finds her past them.
    let later = T0 + ABSOLUTE_NS + 31 * MINUTE_NS;
    kept_at(&store, later).sweep(later);
    assert_eq!(
        ended_at(&store),
        [("ada".into(), "absolute".into(), T0 + ABSOLUTE_NS)]
    );
}

#[test]
fn turned_off_replicas_starting_apart_date_an_idle_end_before_the_turn_off_when_found() {
    let store = Arc::new(InMemory::default());
    let long = until_sign_out(&store, T0);
    let ada = long.start("ada", "Ada", vec![], T0);
    let ben = long.start("ben", "Ben", vec![], T0);
    assert!(long
        .touch_through(&ada, T0 + 4 * HOUR_NS + 40 * MINUTE_NS)
        .unwrap()
        .is_some());
    assert!(long
        .touch_through(&ben, T0 + 5 * HOUR_NS)
        .unwrap()
        .is_some());
    long.sweep(T0 + 5 * HOUR_NS);
    // Turned off: the first replica starts five hours on, keeps Ada (its
    // time away moves her idle clock on), and Ben uses it.
    let first = T0 + 10 * HOUR_NS;
    let n1 = kept_at(&store, first);
    n1.sweep(first);
    assert!(ended_at(&store).is_empty(), "both kept by the first");
    assert!(n1.touch_through(&ben, first + MINUTE_NS).unwrap().is_some());
    // The second starts a minute after Ben's use, so it counts Ada idle
    // since 4h41m: past it, at a time the 400 days were in force.
    let second = first + 2 * MINUTE_NS;
    kept_at(&store, second).sweep(second);
    assert_eq!(ended_at(&store), [("ada".into(), "idle".into(), second)]);
}

#[test]
fn with_the_bounds_unchanged_a_restart_after_time_away_dates_the_12_hours_at_their_bound() {
    let store = Arc::new(InMemory::default());
    let before = kept_in(&store);
    let ada = before.start("ada", "Ada", vec![], T0);
    let last = T0 + ABSOLUTE_NS - 10 * MINUTE_NS;
    used_until(&before, &ada, T0, last);
    before.sweep(last);
    drop(before);
    let back = last + 70 * MINUTE_NS;
    kept_at(&store, back).sweep(back);
    assert_eq!(
        ended_at(&store),
        [("ada".into(), "absolute".into(), T0 + ABSOLUTE_NS)]
    );
}

#[test]
fn a_row_kept_before_the_bounds_were_stored_is_counted_by_the_ruled_bounds() {
    let sql = meridian_dashboard_migrations::MIGRATIONS
        .iter()
        .find(|m| m.name == "the_bounds_a_session_is_counted_by")
        .expect("the migration")
        .sql;
    let default = |column: &str| -> i64 {
        let line = sql
            .lines()
            .find(|line| line.contains(&format!("EXISTS {column} ")))
            .unwrap_or_else(|| panic!("{column} is added"));
        let (_, number) = line.split_once("DEFAULT ").expect("a default");
        number
            .trim_end_matches(',')
            .trim_end_matches(';')
            .parse()
            .unwrap()
    };
    let ruled = Counted::by(&SessionBounds::DEFAULT, 0);
    assert_eq!(
        Counted {
            idle_ns: default("counted_idle_ns"),
            absolute_ns: default("counted_absolute_ns"),
            cap_ns: default("counted_cap_ns"),
            since_ns: default("counted_since_ns"),
        },
        ruled
    );
    assert_eq!(Counted::default(), ruled, "and so is one kept in memory");
}
