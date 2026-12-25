//! What an attempt at the book's seat that did not come through leaves in
//! its member's stores (the take-over's rule A, CTO 2026-12-24): no store
//! holding a token or an identity, whichever database's raise committed.

use super::seats::{epoch_in, two_book_databases_as, with_items_in};
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

fn seat() -> meridian_changes::seat::Seat {
    meridian_changes::seat::Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 1,
    }
}

/// Two book databases whose member's raise at seat epoch 45 failed at home
/// (silent past its sessions' bound) and committed in database 1, which is
/// then on a new timeline, its head still at 45; home answers again. Each
/// store re-takes as `component`.
fn left_by_a_raise_that_failed_at_home(
    component: &'static str,
) -> (Vec<Scratch>, meridian_bor::spread::Spread, Scratch) {
    let (urls, spread, record) = two_book_databases_as(2, Some((0, 1000)), Some(component));
    let mut home = postgres::Client::connect(&urls[0], postgres::NoTls).unwrap();
    home.batch_execute("BEGIN; LOCK TABLE book_partition_head IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let by = with_items_in(45, &[("P0", 0, 45), ("P1", 1, 45)]);
    let failed = Store::take_over(&spread, &by).expect_err("home is silent");
    assert!(
        matches!(failed, meridian_bor::store::StoreError::Unavailable(_)),
        "{failed:?}"
    );
    home.batch_execute("ROLLBACK").unwrap();
    assert_eq!(epoch_in(&urls[1], "P1"), 45, "database 1's raise committed");
    postgres::Client::connect(&urls[1], postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE book_partition_head SET database_identity = 'another/00000001'",
            &[],
        )
        .unwrap();
    spread
        .database(1)
        .timeline_watch()
        .opened("another/00000002");
    (urls, spread, record)
}

/// What the next attempt does before its seat take, on every database: the
/// reach, and the calls its naming makes on a store's connection.
fn reach_and_name(spread: &meridian_bor::spread::Spread) -> Result<(), String> {
    Store::head_epoch(spread).map_err(|failed| failed.to_string())?;
    for d in 0..2 {
        spread
            .database(d)
            .pin_owners()
            .map_err(|failed| failed.to_string())?;
    }
    Ok(())
}

/// Rule A, the ruling's first test (review 2's finding 1): home's raise
/// failed once and database 1's committed; database 1 is then on a new
/// timeline and a standby holds the seat at the next epoch. The next
/// attempt's reach and naming, made with the Lease perhaps let go, send the
/// record no re-take: it still names the standby. Before, database 1's
/// store kept the token its raise adopted, and its next connection re-took
/// the seat through the record, no Lease read, deposing the standby.
#[test]
fn a_raise_that_failed_at_home_leaves_no_store_re_taking_the_seat_from_a_reach() {
    let component = "bor-attempt-no-re-take";
    let (urls, spread, record) = left_by_a_raise_that_failed_at_home(component);
    let open = super::placing::opener(&record);
    let standby = meridian_changes::seat::take_items(&*open, &seat(), "bor-standby", "a standby")
        .expect("the standby is seated");
    let re_takes = Arc::new(AtomicUsize::new(0));
    let (counted, again) = (Arc::clone(&re_takes), Arc::clone(&open));
    meridian_changes::seat::retake_through(
        component,
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            counted.fetch_add(1, Ordering::SeqCst);
            // What a re-take with no Lease read does to the record.
            meridian_changes::seat::take_items(&*again, &seat(), "bor-0", "a re-take")
                .map(|taken| taken.token)
                .map_err(|refused| format!("{refused:?}"))
        }),
    );
    reach_and_name(&spread).expect("every database answers");
    assert_eq!(
        re_takes.load(Ordering::SeqCst),
        0,
        "a re-take under the reach or the naming"
    );
    let now = meridian_changes::seat::now(&mut open().unwrap(), &seat()).unwrap();
    assert_eq!(
        (now.holder.as_deref(), now.epoch),
        (Some("bor-standby"), standby.token.epoch),
        "the record names the standby still"
    );
    assert_eq!(epoch_in(&urls[1], "P1"), 45, "nothing raised with no seat");
    for d in 0..2 {
        assert_eq!(
            Store::token(spread.database(d).as_ref()).epoch,
            0,
            "database {d}'s store holds no token"
        );
    }
}

/// Rule A, the ruling's second test (review 2's finding 2): the same
/// leftover; another member was seated at the next epoch and stopped, so
/// the record refuses a re-take held at 45. The member, on a new grant, is
/// seated within one attempt: its reach and naming answer and its raise
/// commits in both databases. Before, database 1's store, holding 45 on a
/// new timeline, handed out no connection ("not taken again") at every
/// attempt, so the member never asked for the seat.
#[test]
fn a_raise_that_failed_at_home_holds_up_no_later_attempt_on_a_new_timeline() {
    let component = "bor-attempt-seated-again";
    let (urls, spread, _record) = left_by_a_raise_that_failed_at_home(component);
    meridian_changes::seat::retake_through(
        component,
        Arc::new(|_: &meridian_changes::TookOver, _: u64| {
            Err("seat take refused: another took it".to_string())
        }),
    );
    reach_and_name(&spread).expect("the attempt's reach and naming answer");
    let by = with_items_in(47, &[("P0", 0, 47), ("P1", 1, 47)]);
    assert_eq!(
        Store::take_over(&spread, &by).expect("seated within one attempt"),
        47
    );
    assert_eq!(epoch_in(&urls[0], "P0"), 47);
    assert_eq!(epoch_in(&urls[1], "P1"), 47);
}
