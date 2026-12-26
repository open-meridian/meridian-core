//! A captured store's token is good only on the identity it was made good on
//! (M2 3.3, 4.6): the shared writer's rule (`captured::Writer`), whole, in
//! the configuration store, and the capture trigger's three cases of what a
//! transaction names. The street and instrument stores show theirs is the
//! same rule in an `identity` module of their own.

use super::ownership::{client, head_epochs};
use super::seats::handed;
use super::*;
use meridian_changes::seat::Retake;
use meridian_changes::timeline::{database_identity, Timeline, NOT_GOOD_HERE};
use meridian_changes::token::Token;
use meridian_config::store::StoreError;

const ANOTHER: &str = "another/00000001";
/// What the trigger refuses another identity with: never the fence's.
const NOT_GOOD: &str = "MF002";

/// A re-take as the conductor's that answers `epoch`, each one counted.
fn retakes(epoch: u64) -> Arc<AtomicU64> {
    let counted = Arc::new(AtomicU64::new(0));
    let counting = Arc::clone(&counted);
    let retake: Arc<Retake> = Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
        counting.fetch_add(1, Ordering::SeqCst);
        Ok(Token {
            generation: 1,
            epoch,
        }
        .into())
    });
    meridian_changes::seat::retake_through("conductor", retake);
    counted
}

fn write(store: &PostgresStore, id: &str) -> Result<(), StoreError> {
    store
        .put_account(&AccountRecord {
            account_id: id.into(),
            name: id.into(),
            state: AccountState::Open as i32,
            created_at_ns: 7,
            ..AccountRecord::default()
        })
        .map(|_| ())
}

fn written(admin: &mut postgres::Client, id: &str) -> i64 {
    admin
        .query_one(
            "SELECT count(*) FROM config_account WHERE account_id = $1",
            &[&id],
        )
        .unwrap()
        .get(0)
}

/// A store whose writer took its seat at (1, 41), wrote under it, and
/// settled its look.
///
/// A pool of one: one that may grow opens a connection of its own as the
/// first is taken, and one opened after a test's failover sights the new
/// identity, so the store looks before the commit the test means to refuse.
fn seated(tag: &str) -> (Scratch, PostgresStore, postgres::Client) {
    let (url, migrated) = store_at(tag);
    drop(migrated);
    let store = PostgresStore::connect(&url, 1).unwrap();
    assert_eq!(store.take_over(&handed("writer", (1, 41))).unwrap(), 41);
    write(&store, "ACC-BEFORE").unwrap();
    store.follow_timeline().unwrap();
    let admin = client(&url);
    (url, store, admin)
}

fn row_keeps(admin: &mut postgres::Client, identity: &str) {
    admin
        .execute(
            "UPDATE config_change_head SET database_identity = $1 WHERE partition = 'control'",
            &[&identity],
        )
        .unwrap();
}

/// The database failed over: this writer knew it by [`ANOTHER`], as does
/// the row that keeps the identity.
fn failed_over(store: &PostgresStore, admin: &mut postgres::Client) {
    store.known_by(ANOTHER);
    row_keeps(admin, ANOTHER);
}

fn refused_here(refused: Result<(), StoreError>) {
    let refused = refused.expect_err("committed under a token not made good there");
    assert!(matches!(refused, StoreError::Unavailable(_)), "{refused:?}");
    assert!(refused.to_string().contains(NOT_GOOD_HERE), "{refused}");
    assert!(
        !refused.to_string().contains(meridian_changes::FENCED),
        "never read as another's writer: {refused}"
    );
}

/// A commit on a new identity before any look is refused to be asked again,
/// nothing written, and brings the look forward: the seat re-taken once, and
/// the next commit under its token.
#[test]
fn a_commit_on_a_new_identity_before_any_look_is_refused() {
    let (url, store, mut admin) = seated("id_commit");
    let retaken = retakes(60);
    failed_over(&store, &mut admin);
    assert!(!store.timeline_watch().moved(), "the mark is clear");
    refused_here(write(&store, "ACC-AFTER"));
    assert_eq!(written(&mut admin, "ACC-AFTER"), 0, "nothing written");
    assert_eq!(retaken.load(Ordering::SeqCst), 0, "no look has run");
    write(&store, "ACC-AFTER").expect("the next commit, the seat taken again");
    assert_eq!(retaken.load(Ordering::SeqCst), 1, "taken again once");
    assert_eq!(head_epochs(&url), vec![60, 60]);
}

/// Between a take and its raise here the writer presents nothing: refused,
/// and the look raises under the token held, nothing taken again.
#[test]
fn a_commit_between_a_take_and_its_raise_is_refused() {
    let (url, store, mut admin) = seated("id_between");
    let retaken = retakes(60);
    store.hold_taken(&handed("writer", (1, 50)));
    refused_here(write(&store, "ACC-BETWEEN"));
    assert_eq!(written(&mut admin, "ACC-BETWEEN"), 0, "nothing written");
    assert_eq!(head_epochs(&url), vec![41, 41], "nothing raised");
    write(&store, "ACC-BETWEEN").expect("the look raised it");
    assert_eq!(head_epochs(&url), vec![50, 50]);
    assert_eq!(retaken.load(Ordering::SeqCst), 0, "nothing taken again");
}

/// A control row below the token held is a raise the failover lost, never
/// another writer's.
#[test]
fn a_row_below_the_token_held_is_a_lost_raise() {
    let (url, store, admin) = seated("id_lower");
    drop(admin);
    let retaken = retakes(60);
    client(&url)
        .batch_execute("UPDATE config_change_head SET epoch = 7")
        .unwrap();
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(60));
    assert_eq!(head_epochs(&url), vec![60, 60]);
    assert_eq!(retaken.load(Ordering::SeqCst), 1);
}

/// The whole token is compared: a row at a later generation is another
/// writer's, whatever its epoch.
#[test]
fn a_row_at_a_later_generation_is_another_writers_whatever_its_epoch() {
    let (_url, store, mut admin) = seated("id_generation");
    let retaken = retakes(60);
    admin
        .batch_execute("UPDATE config_change_head SET generation = 2")
        .unwrap();
    assert_eq!(store.follow_timeline().unwrap(), Timeline::NotMine(41));
    assert_eq!(retaken.load(Ordering::SeqCst), 0);
}

/// A start adopts a token only where its row's identity is the server's;
/// on another, or where none was kept, the seat is taken again.
#[test]
fn a_start_on_another_identity_takes_the_seat_again() {
    for (tag, kept) in [("id_start_other", ANOTHER), ("id_start_none", "")] {
        let (url, store, mut admin) = seated(tag);
        drop(store);
        let retaken = retakes(60);
        row_keeps(&mut admin, kept);
        let started = || PostgresStore::connect(&url, 1).unwrap().adopt().unwrap();
        assert_eq!(started(), 60, "the row kept {kept:?}");
        assert_eq!(head_epochs(&url), vec![60, 60]);
        assert_eq!(started(), 60, "and then adopted");
        assert_eq!(retaken.load(Ordering::SeqCst), 1, "once");
    }
}

/// A re-take whose raise fails is raised by the next look under the token
/// it holds, the seat not taken a second time.
#[test]
fn a_re_take_whose_raise_fails_is_raised_by_the_next_look() {
    let (url, store, mut admin) = seated("id_raise_fails");
    let retaken = retakes(60);
    failed_over(&store, &mut admin);
    admin
        .batch_execute(
            "CREATE FUNCTION raise_fails() RETURNS trigger LANGUAGE plpgsql AS
                $$ BEGIN RAISE EXCEPTION 'the raise fails'; END $$;
             CREATE TRIGGER raise_fails BEFORE INSERT ON config_writer_took_over
                FOR EACH ROW EXECUTE FUNCTION raise_fails();",
        )
        .unwrap();
    assert!(store.follow_timeline().is_err(), "the raise failed");
    assert_eq!(head_epochs(&url), vec![41, 41], "nothing raised");
    admin
        .batch_execute("DROP TRIGGER raise_fails ON config_writer_took_over")
        .unwrap();
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(60));
    assert_eq!(retaken.load(Ordering::SeqCst), 1, "taken again once");
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Same);
}

/// A connection on a lower timeline than the one held is an old primary's:
/// its commit is refused, the connection ended, and no look brought forward.
#[test]
fn a_commit_on_an_older_timeline_is_refused_and_brings_nothing_forward() {
    let (_url, store, mut admin) = seated("id_older");
    let retaken = retakes(60);
    let here = database_identity(&mut admin).unwrap();
    let (system, _) = here.rsplit_once('/').unwrap();
    store.known_by(&format!("{system}/FFFFFFFF"));
    refused_here(write(&store, "ACC-OLDER"));
    assert_eq!(written(&mut admin, "ACC-OLDER"), 0, "nothing written");
    assert!(!store.timeline_watch().moved(), "nothing brought forward");
    assert_eq!(retaken.load(Ordering::SeqCst), 0);
    store.known_by(&here);
    write(&store, "ACC-OLDER").expect("on the one it was made good on");
}

/// A newer writer holding an empty identity -- a server in recovery's, or a
/// row that kept none -- holds none: refused, never taken for an older
/// binary that names nothing.
#[test]
fn a_writer_holding_an_empty_identity_is_refused() {
    let (_url, store, mut admin) = seated("id_empty");
    store.known_by("");
    refused_here(write(&store, "ACC-EMPTY"));
    assert_eq!(written(&mut admin, "ACC-EMPTY"), 0, "nothing written");
}

/// One transaction as a writer at (1, 41) sends it, naming `identity`, or
/// naming none as an older binary does; the SQLSTATE it was refused with.
fn as_a_writer(
    session: &mut postgres::Client,
    identity: Option<&str>,
    id: &str,
) -> Result<(), String> {
    let named = identity.map_or_else(String::new, |identity| {
        format!("SELECT set_config('meridian.config_identity', '{identity}', true);")
    });
    session
        .batch_execute(&format!(
            "BEGIN;
             SELECT set_config('meridian.config_epoch', '41', true),
                    set_config('meridian.config_generation', '1', true);
             {named}
             INSERT INTO config_account_group (account_group_id, name, account_ids)
                  VALUES ('{id}', '{id}', '{{}}');
             COMMIT;"
        ))
        .map_err(|refused| {
            let _ = session.batch_execute("ROLLBACK");
            refused
                .code()
                .map_or("none", |code| code.code())
                .to_string()
        })
}

/// A writer that holds no identity says so, and is refused; so is one that
/// names another. Neither as fenced: nothing newer took its seat.
#[test]
fn a_writer_naming_no_identity_held_or_another_is_refused_and_not_as_fenced() {
    let (url, _store, mut admin) = seated("id_named");
    let mut session = client(&url);
    let here = database_identity(&mut admin).unwrap();
    assert_eq!(as_a_writer(&mut session, Some(&here), "AG-HERE"), Ok(()));
    for (named, id) in [("none", "AG-NONE"), (ANOTHER, "AG-ANOTHER")] {
        assert_eq!(
            as_a_writer(&mut session, Some(named), id),
            Err(NOT_GOOD.to_string()),
            "naming {named}"
        );
    }
}

/// An older binary in a rolling upgrade names no identity: its token alone
/// is compared, as before.
#[test]
fn an_older_binary_naming_no_identity_is_admitted_by_its_token() {
    let (url, _store, _admin) = seated("id_absent");
    let mut session = client(&url);
    assert_eq!(as_a_writer(&mut session, None, "AG-OLDER"), Ok(()));
}

/// So is one whose transaction a pooler hands a session a newer binary used
/// before: the setting then reads empty there and never NULL again.
#[test]
fn an_older_binary_on_a_session_a_newer_one_used_is_admitted() {
    let (url, _store, mut admin) = seated("id_pooled");
    let mut session = client(&url);
    let here = database_identity(&mut admin).unwrap();
    assert_eq!(as_a_writer(&mut session, Some(&here), "AG-NEWER"), Ok(()));
    let left: Option<String> = session
        .query_one(
            "SELECT current_setting('meridian.config_identity', true)",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(left.as_deref(), Some(""), "named once on this session");
    assert_eq!(as_a_writer(&mut session, None, "AG-OLDER"), Ok(()));
}

/// M2 4.6: a take raised here by a look before its own takeover, and the
/// database then on another identity: the seat is taken again, and the same
/// take is never raised on both. Before, the takeover raised it again.
#[test]
fn a_take_a_look_raised_is_not_raised_again_by_its_takeover() {
    let (url, store, mut admin) = seated("id_looked");
    let retaken = retakes(60);
    let by = handed("writer", (1, 50));
    store.hold_taken(&by);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::First);
    failed_over(&store, &mut admin);
    assert_eq!(store.take_over(&by).unwrap(), 60);
    assert_eq!(retaken.load(Ordering::SeqCst), 1, "taken again once");
    assert_eq!(head_epochs(&url), vec![60, 60]);
    write(&store, "ACC-AFTER").expect("under the seat taken again");
    // Its takeover asked for once more finds it raised.
    assert_eq!(store.take_over(&by).unwrap(), 60);
    assert_eq!(retaken.load(Ordering::SeqCst), 1);
}

/// The same with another writer's take raised over it since: refused as
/// fenced, not answered with the take a look raised.
#[test]
fn a_take_a_look_raised_is_refused_once_another_writers_is_raised() {
    let (url, store, _admin) = seated("id_looked_other");
    let by = handed("writer", (1, 50));
    store.hold_taken(&by);
    store.follow_timeline().unwrap();
    let other = PostgresStore::connect(&url, 1).unwrap();
    assert_eq!(other.take_over(&handed("other", (1, 70))).unwrap(), 70);
    let refused = store.take_over(&by).expect_err("passed").to_string();
    assert!(refused.contains(meridian_changes::FENCED), "{refused}");
    assert_eq!(head_epochs(&url), vec![70, 70]);
}

/// M2 4.6: a takeover that meets a look taking the seat again waits for it,
/// and what the look raised stands. Before, the takeover raised its own take
/// beside the look, between the record's answer and the look's raise.
#[test]
fn a_takeover_waits_for_the_look_at_its_database() {
    let (url, store, mut admin) = seated("id_beside");
    let store = Arc::new(store);
    let said = Arc::new(std::sync::Mutex::new(None));
    let retake: Arc<Retake> = Arc::new({
        let (weak, said) = (Arc::downgrade(&store), Arc::clone(&said));
        move |_: &meridian_changes::TookOver, _: u64| {
            let store = weak.upgrade().expect("the store");
            let (tell, told) = std::sync::mpsc::channel();
            let taking = std::thread::spawn(move || {
                let took = store.take_over(&handed("writer", (1, 50)));
                let _ = tell.send(());
                took.map_err(|failed| failed.to_string())
            });
            let beside = told.recv_timeout(std::time::Duration::from_secs(2)).is_ok();
            *said.lock().unwrap() = Some((beside, taking));
            Ok(Token {
                generation: 1,
                epoch: 60,
            }
            .into())
        }
    });
    meridian_changes::seat::retake_through("conductor", retake);
    failed_over(&store, &mut admin);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(60));
    let (beside, taking) = said.lock().unwrap().take().expect("asked again");
    assert_eq!(taking.join().unwrap(), Ok(60), "the look's");
    assert!(!beside, "raised beside the look");
    assert_eq!(head_epochs(&url), vec![60, 60]);
}

/// A writer told to stop commits nothing more (M5 5.5): neither a write
/// begun after, nor one begun before that had yet to commit.
#[test]
fn a_captured_writer_told_to_stop_commits_nothing_more() {
    let (url, store, mut admin) = seated("stopped");
    let store = Arc::new(store);
    let mut holding = client(&url);
    let mut held = holding.transaction().unwrap();
    held.execute("SELECT 1 FROM config_change_head FOR UPDATE", &[])
        .unwrap();
    let writing = Arc::clone(&store);
    let begun = std::thread::spawn(move || write(&writing, "ACC-BEGUN"));
    let waiting = "SELECT count(*) FROM pg_locks WHERE NOT granted
                    AND pid IN (SELECT pid FROM pg_stat_activity
                                 WHERE datname = current_database())";
    while admin.query_one(waiting, &[]).unwrap().get::<_, i64>(0) == 0 {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    store.stop_committing();
    held.rollback().unwrap();
    for (id, refused) in [
        ("ACC-BEGUN", begun.join().unwrap()),
        ("ACC-AFTER", write(&store, "ACC-AFTER")),
    ] {
        let refused = refused.expect_err(id).to_string();
        assert!(refused.contains(meridian_changes::STOPPED), "{refused}");
        assert_eq!(written(&mut admin, id), 0, "{id}");
    }
}
