//! M2 4.2 step 5: a partition whose last move closed, and whose head is
//! gone, says neither by an entry nor by its mark that this database holds
//! what the move copied: held and named, never made empty and written.

use super::*;

/// Moved into database 1 at a close of 0 and open there, the head's row
/// then gone: no other database's head is further on to say so. Before, a
/// head was made at 0 and written.
#[test]
fn a_moved_partition_whose_head_is_gone_is_held_and_not_made_empty() {
    let moved = super::unheld::moved_at_zero("bor_absent_closed");
    let (store, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    losing(&moved.urls[1])
        .execute(
            "DELETE FROM book_partition_head WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap();
    let act = || super::super::super::seats::act_once(store.as_ref(), &moved.account);
    for _ in 0..2 {
        let wrote = act();
        let tip = store.tip(&moved.partition).unwrap();
        assert!(tip.is_none(), "made empty: {wrote:?}, {tip:?}");
        let words = wrote.expect_err("refused").to_string();
        assert!(words.contains(&moved.partition), "{words}");
        let held = store
            .serves(&moved.partition)
            .expect_err("held unserved and named");
        assert!(held.contains("until it is copied again"), "{held}");
    }
}

/// Held as above, and copied again by the sweep from the one database that
/// holds it whole: that ends the hold, its accounts with it.
#[test]
fn a_moved_partition_whose_head_is_gone_is_served_once_copied_again() {
    let moved = super::unheld::moved_at_zero("bor_absent_again");
    let mut client = losing(&moved.urls[1]);
    for gone in [
        "DELETE FROM book_partition_head WHERE partition = $1",
        "DELETE FROM book_account WHERE partition = $1",
    ] {
        client.execute(gone, &[&moved.partition]).unwrap();
    }
    moved.sweep("bor-0-next");
    let (store, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    assert!(moved.accounts(1).contains(&moved.account), "its accounts");
    super::super::super::seats::act_once(store.as_ref(), &moved.account).expect("written");
}

/// No close recorded, no head here, and the record moving the partition:
/// a mover may have passed the empty source by already, so no head is made
/// for a write to land under.
#[test]
fn a_partition_with_no_head_is_not_made_one_while_it_moves() {
    let (url, stores, record) = seated_book("bor_absent_moving");
    let store = Arc::clone(&stores[0]);
    let partition = group_zeros(&record, 0);
    let account = placed_in(store.as_ref(), &partition, 8);
    store.places_through_record(
        super::super::super::placing::opener(&record),
        super::super::super::placing::held_now(&record, 0, 2),
    );
    losing(&url)
        .execute(
            "DELETE FROM book_partition_head WHERE partition = $1",
            &[&partition],
        )
        .unwrap();
    let state = |state: &str, target: Option<i32>| {
        postgres::Client::connect(&record, postgres::NoTls)
            .unwrap()
            .execute(
                "UPDATE ownership_assignment SET state = $2, target_group = $3,
                        target_database = $4
                  WHERE store = 'bor' AND item = $1",
                &[&partition, &state, &target, &target.map(|_| 0)],
            )
            .unwrap();
    };
    state("moving", Some(1));
    let act = || super::super::super::seats::act_once(store.as_ref(), &account);
    let wrote = act();
    let tip = store.tip(&partition).unwrap();
    assert!(tip.is_none(), "made while it moves: {wrote:?}, {tip:?}");
    state("open", None);
    act().expect("made and written once the move is undone");
}
