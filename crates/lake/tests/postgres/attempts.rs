//! What an attempt at the lake's seat that did not come through leaves in
//! its member's stores (the take-over's rule A, CTO 2026-12-24): no store
//! holding a token or an identity, whichever database's raise committed.

use super::seats::{two_lake_databases_as, with_items_in};
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

/// The databases, held so they stay while the test runs; each one's store;
/// the member's spread; the datasets.
type Left = (
    Vec<Scratch>,
    Vec<Arc<PostgresStore>>,
    meridian_lake::spread::Spread,
    [String; 2],
);

/// Two lake databases whose member's raise at seat epoch 45 failed at home
/// (silent past its sessions' bound) and committed in database 1, which is
/// then on a new timeline, its control head still at 45; home answers again. Each store re-takes as
/// `component`. With them, the dataset the record names in each database.
fn left_by_a_raise_that_failed_at_home(component: &'static str) -> Left {
    let (urls, stores, spread) = two_lake_databases_as(component, Some((0, 1000)));
    let (here, there) = (unique("coinbase-1:daily"), unique("coinbase-2:daily"));
    let mut home = postgres::Client::connect(&urls[0], postgres::NoTls).unwrap();
    home.batch_execute("BEGIN; LOCK TABLE lake_change_head IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let by = with_items_in(45, &[(&here, 0, 45), (&there, 1, 45)]);
    let failed = meridian_lake::Store::take_over(&spread, &by).expect_err("home is silent");
    assert!(
        matches!(failed, meridian_lake::store::StoreError::Unavailable(_)),
        "{failed:?}"
    );
    // The attempt given up: a failed raise keeps its take in the store, and
    // the attempt has the store forget it (`seated_and_raised`,
    // crates/member/src/member/taking.rs).
    meridian_lake::Store::forget_taken(&spread);
    home.batch_execute("ROLLBACK").unwrap();
    let mut away = postgres::Client::connect(&urls[1], postgres::NoTls).unwrap();
    let raised: i64 = away
        .query_one(
            "SELECT epoch FROM lake_change_head WHERE partition = 'control'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(raised, 45, "database 1's raise committed");
    away.execute(
        "UPDATE lake_change_head SET database_identity = 'another/00000001'",
        &[],
    )
    .unwrap();
    stores[1].timeline_watch().opened("another/00000002");
    (urls, stores, spread, [here, there])
}

/// What the next attempt does before its seat take, on every database: the
/// reach, and the calls its naming makes on a store's connection.
fn reach_and_name(
    stores: &[Arc<PostgresStore>],
    spread: &meridian_lake::spread::Spread,
) -> Result<(), String> {
    meridian_lake::Store::head_epoch(spread).map_err(|failed| failed.to_string())?;
    for store in stores {
        store.pin_owners().map_err(|failed| failed.to_string())?;
    }
    meridian_lake::Store::read_owners_again(spread).map_err(|failed| failed.to_string())
}

/// Rule A, the ruling's first test (review 2's finding 1): home's raise
/// failed once and database 1's committed; database 1 is then on a new
/// timeline. The next attempt's reach and naming, made with the Lease
/// perhaps let go, send the record no re-take, and no store holds a token.
/// Before, database 1's store kept the token its raise adopted, and its
/// next connection re-took the seat through the record, no Lease read.
#[test]
fn a_raise_that_failed_at_home_leaves_no_lake_store_re_taking_the_seat_from_a_reach() {
    let component = "lake-attempt-no-re-take";
    let (_urls, stores, spread, _) = left_by_a_raise_that_failed_at_home(component);
    let re_takes = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&re_takes);
    meridian_changes::seat::retake_through(
        component,
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            counted.fetch_add(1, Ordering::SeqCst);
            Ok(meridian_changes::token::Token {
                generation: 1,
                epoch: 47,
            }
            .into())
        }),
    );
    reach_and_name(&stores, &spread).expect("every database answers");
    assert_eq!(
        re_takes.load(Ordering::SeqCst),
        0,
        "a re-take under the reach or the naming"
    );
    for (d, store) in stores.iter().enumerate() {
        assert_eq!(
            meridian_lake::Store::token(store.as_ref()).epoch,
            0,
            "database {d}'s store holds no token"
        );
    }
}

/// Rule A, the ruling's second test (review 2's finding 2): the same
/// leftover; another member was seated at the next epoch and stopped, so
/// the record refuses a re-take held at 45. The member, on a new grant, is
/// seated within one attempt: its reach and naming answer and its raise
/// commits. Before, database 1's store, holding 45 on a new timeline,
/// handed out no connection ("not taken again") at every attempt, so the
/// member never asked for the seat.
#[test]
fn a_raise_that_failed_at_home_holds_up_no_later_lake_attempt_on_a_new_timeline() {
    let component = "lake-attempt-seated-again";
    let (_urls, stores, spread, [here, there]) = left_by_a_raise_that_failed_at_home(component);
    meridian_changes::seat::retake_through(
        component,
        Arc::new(|_: &meridian_changes::TookOver, _: u64| {
            Err("seat take refused: another took it".to_string())
        }),
    );
    reach_and_name(&stores, &spread).expect("the attempt's reach and naming answer");
    let by = with_items_in(47, &[(&here, 0, 47), (&there, 1, 47)]);
    assert_eq!(
        meridian_lake::Store::take_over(&spread, &by).expect("seated within one attempt"),
        47
    );
    for (d, store) in stores.iter().enumerate() {
        assert_eq!(
            meridian_lake::Store::token(store.as_ref()).epoch,
            47,
            "database {d}'s store holds the new seat's token"
        );
    }
}
