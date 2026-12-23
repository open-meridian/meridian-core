//! The instrument store's token is good only on the identity it was made good
//! on (M2 3.3, 4.6): the captured stores' one rule (`captured::Writer`),
//! shown whole in the configuration store's `identity` tests.

use super::*;
use meridian_changes::seat::Retake;
use meridian_changes::timeline::{Timeline, NOT_GOOD_HERE};
use meridian_changes::token::Token;
use meridian_instrument::store::StoreError;

const ANOTHER: &str = "another/00000001";

fn at_epoch(epoch: u64) -> Token {
    Token {
        generation: 1,
        epoch,
    }
}

fn handed(epoch: u64) -> meridian_changes::TookOver {
    meridian_changes::TookOver {
        member: "writer".into(),
        token: Some(at_epoch(epoch)),
        ..meridian_changes::TookOver::unnamed("the writer's lease lapsed")
    }
}

/// A re-take as this store's that answers `epoch`, each one counted.
fn retakes(epoch: u64) -> std::sync::Arc<AtomicU64> {
    let counted = std::sync::Arc::new(AtomicU64::new(0));
    let counting = std::sync::Arc::clone(&counted);
    let retake: std::sync::Arc<Retake> =
        std::sync::Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            counting.fetch_add(1, Ordering::SeqCst);
            Ok(at_epoch(epoch).into())
        });
    meridian_changes::seat::retake_through("instrument", retake);
    counted
}

fn write(store: &PostgresStore) -> Result<(), StoreError> {
    let id = unique("LCL");
    let symbol = unique("IDENT");
    let key = IdentifierSet::new([asked("symbol", &symbol, "snaptrade")]).key();
    store
        .mint(
            record(&id, vec![identifier("symbol", &symbol, "snaptrade", 0)]),
            &key,
            entry(&id, 1, "mint"),
        )
        .map(|_| ())
}

/// A store whose writer took its seat at (1, 41), wrote under it, and
/// settled its look.
fn seated() -> (Scratch, PostgresStore, postgres::Client) {
    let (url, store) = super::change_log::isolated();
    assert_eq!(store.take_over(&handed(41)).unwrap(), 41);
    write(&store).unwrap();
    store.follow_timeline().unwrap();
    let admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    (url, store, admin)
}

fn row_keeps_another(admin: &mut postgres::Client) {
    admin
        .execute(
            "UPDATE instrument_change_head SET database_identity = $1 WHERE partition = 'control'",
            &[&ANOTHER],
        )
        .unwrap();
}

fn sequence(admin: &mut postgres::Client) -> i64 {
    admin
        .query_one(
            "SELECT sequence FROM instrument_change_head WHERE partition <> 'control'",
            &[],
        )
        .unwrap()
        .get(0)
}

fn refused_here(refused: Result<(), StoreError>) {
    let refused = refused.expect_err("committed under a token not made good there");
    assert!(matches!(refused, StoreError::Unavailable(_)), "{refused:?}");
    assert!(refused.to_string().contains(NOT_GOOD_HERE), "{refused}");
}

/// A commit on a new identity before any look is refused to be asked again,
/// nothing written; the next one's look takes the seat again.
#[test]
fn a_commit_on_a_new_identity_before_any_look_is_refused() {
    let (_url, store, mut admin) = seated();
    let retaken = retakes(60);
    store.known_by(ANOTHER);
    row_keeps_another(&mut admin);
    let before = sequence(&mut admin);
    refused_here(write(&store));
    assert_eq!(sequence(&mut admin), before, "nothing written");
    write(&store).expect("the next commit, the seat taken again");
    assert_eq!(store.epoch(), 60);
    assert_eq!(retaken.load(Ordering::SeqCst), 1, "taken again once");
}

/// Between a take and its raise the writer presents nothing: refused, and
/// raised by the look under the token held.
#[test]
fn a_commit_between_a_take_and_its_raise_is_refused() {
    let (_url, store, mut admin) = seated();
    let retaken = retakes(60);
    store.hold_taken(&handed(50));
    let before = sequence(&mut admin);
    refused_here(write(&store));
    assert_eq!(sequence(&mut admin), before, "nothing written");
    write(&store).expect("the look raised it");
    assert_eq!(store.head_epoch().unwrap(), 50);
    assert_eq!(retaken.load(Ordering::SeqCst), 0, "nothing taken again");
}

/// A start whose row keeps another identity takes the seat again, once.
#[test]
fn a_start_on_another_identity_takes_the_seat_again() {
    let (url, store, mut admin) = seated();
    drop(store);
    let retaken = retakes(60);
    row_keeps_another(&mut admin);
    let started = || PostgresStore::connect(&url, 1).unwrap();
    assert_eq!(started().adopt().unwrap(), 60);
    let again = started();
    assert_eq!(again.adopt().unwrap(), 60, "and then adopted");
    assert_eq!(retaken.load(Ordering::SeqCst), 1, "once");
    assert_eq!(again.follow_timeline().unwrap(), Timeline::Same);
}

/// Every raise's commit in `url` lost with its answer from here on, until
/// `answered`: the session ended as it commits.
fn answers_lost(url: &str) -> postgres::Client {
    let mut admin = postgres::Client::connect(url, postgres::NoTls).unwrap();
    admin
        .batch_execute(
            "CREATE FUNCTION lose_the_answer() RETURNS trigger LANGUAGE plpgsql AS
               $$ BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NULL; END $$;
             CREATE CONSTRAINT TRIGGER lose_the_answer AFTER INSERT ON instrument_writer_took_over
               DEFERRABLE INITIALLY DEFERRED
               FOR EACH ROW EXECUTE FUNCTION lose_the_answer()",
        )
        .unwrap();
    admin
}

fn answered(admin: &mut postgres::Client) {
    admin
        .batch_execute("DROP TRIGGER lose_the_answer ON instrument_writer_took_over")
        .unwrap();
}

/// M2 4.6: a raise sent and its answer lost, and the database then on
/// another identity: whether it was raised on the one before isn't known, so
/// the seat is taken again and the same take is never raised on both. By a
/// takeover, and by a look. Before, the next look raised the same take.
#[test]
fn a_raise_whose_answer_was_lost_is_not_raised_on_another_identity() {
    let (url, store, _admin) = seated();
    let taken = retakes(60);
    let mut admin = answers_lost(&url);
    store.take_over(&handed(50)).expect_err("its answer lost");
    store.known_by(ANOTHER);
    store
        .follow_timeline()
        .expect_err("the look's raise is lost too");
    assert_eq!(taken.load(Ordering::SeqCst), 1, "not the same take raised");
    let taken = retakes(70);
    store.known_by("yet another/00000001");
    answered(&mut admin);
    store.follow_timeline().expect("looked at");
    write(&store).expect("taken again, raised, and written");
    assert_eq!(taken.load(Ordering::SeqCst), 1, "nor the look's");
    assert_eq!(store.head_epoch().unwrap(), 70);
}

/// The same with the identity unchanged: the take is raised, or found
/// raised already, and nothing is taken again.
#[test]
fn a_raise_whose_answer_was_lost_is_made_again_on_the_same_identity() {
    let (url, store, _admin) = seated();
    let taken = retakes(60);
    let mut admin = answers_lost(&url);
    store.take_over(&handed(50)).expect_err("its answer lost");
    answered(&mut admin);
    store.follow_timeline().expect("looked at");
    write(&store).expect("raised, and written");
    assert_eq!(taken.load(Ordering::SeqCst), 0, "nothing taken again");
    assert_eq!(store.head_epoch().unwrap(), 50);
}
