//! The record's items (M2 2.2, 2.3, 2.5; v32 item 1): an item's row seeded
//! from its store's heads, checked across databases, and its token computed
//! by the record in one call (configuration migration 0041).

use super::ownership::{client, seed};
use super::*;
use meridian_changes::assignment::{self, Assigned, Item, SEED_REFUSED};
use meridian_changes::token::Token;

pub(super) fn item(store: &str, name: &str) -> Item {
    Item {
        store: store.into(),
        item: name.into(),
    }
}

/// The record's change rows after `after`: what, was, became, cause.
pub(super) fn changed_after(
    client: &mut postgres::Client,
    after: i64,
) -> Vec<(String, Option<String>, String, String)> {
    client
        .query(
            "SELECT what, was, became, cause FROM ownership_change WHERE sequence > $1
              ORDER BY sequence",
            &[&after],
        )
        .unwrap()
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect()
}

pub(super) fn last_change(client: &mut postgres::Client) -> i64 {
    client
        .query_one("SELECT last_sequence FROM ownership_change_head", &[])
        .unwrap()
        .get(0)
}

fn minted_last(client: &mut postgres::Client) -> i64 {
    client
        .query_one("SELECT last_value FROM ownership_epoch", &[])
        .unwrap()
        .get(0)
}

/// M2 2.3 (item 4), 2.5: an item's seed names its group and database from
/// its open head; its token is the record's, the greater of the item's
/// epoch and its group's seat epoch, under the record's generation; a seed
/// again at a greater epoch raises the item's, never lowers it.
#[test]
fn an_items_token_is_the_greater_of_its_epoch_and_its_seats_under_the_generation() {
    let (url, _store) = store_at("own_item_token");
    let mut record = client(&url);
    seed(&mut record, "bor", 2, 0, 4).unwrap();
    seed(&mut record, "bor", 2, 1, 9).unwrap();
    let p1 = item("bor", "P1");
    assert_eq!(
        assignment::now(&mut record, &p1).unwrap(),
        None,
        "no row yet"
    );

    assert_eq!(assignment::seed(&mut record, &p1, 1, 0, 5).unwrap(), 5);
    let token = |epoch| Token {
        generation: 1,
        epoch,
    };
    assert_eq!(
        assignment::now(&mut record, &p1).unwrap(),
        Some(Assigned {
            writer_group: 1,
            database: Some(0),
            moving_to: None,
            token: token(9),
        }),
        "the seat's epoch is the greater"
    );
    assert_eq!(assignment::seed(&mut record, &p1, 1, 0, 12).unwrap(), 12);
    assert_eq!(
        assignment::now(&mut record, &p1).unwrap().unwrap().token,
        token(12),
        "the item's epoch is the greater now"
    );
    assert_eq!(
        assignment::seed(&mut record, &p1, 1, 0, 7).unwrap(),
        12,
        "a seed never lowers"
    );
    assert_eq!(
        assignment::now(&mut record, &p1).unwrap().unwrap().token,
        token(12)
    );
}

/// M2 2.5: each epoch seeded at the greatest of the item's head epochs
/// across databases, and the record's sequence started past it, so the
/// next epoch minted is above every head; a pointer head reported by
/// another database raises nothing.
#[test]
fn a_seed_keeps_the_greatest_epoch_across_databases_and_moves_the_sequence_past_it() {
    let (url, _store) = store_at("own_item_sequence");
    let mut record = client(&url);
    seed(&mut record, "lake", 1, 0, 2).unwrap();
    let range = item("lake", "prices/0-32767");
    assignment::seed(&mut record, &range, 0, 1, 41).unwrap();
    assert_eq!(
        assignment::seed(&mut record, &range, 0, 0, -1).unwrap(),
        41,
        "a pointer head in database 0 raises nothing"
    );
    assert!(minted_last(&mut record) >= 41, "the sequence is past 41");
    let next: i64 = record
        .query_one("SELECT nextval('ownership_epoch')", &[])
        .unwrap()
        .get(0);
    assert!(
        next > 41,
        "the next epoch minted ({next}) is above the head"
    );
    let assigned = assignment::now(&mut record, &range).unwrap().unwrap();
    assert_eq!((assigned.writer_group, assigned.database), (0, Some(1)));
}

/// M2 2.5: a pointer head (epoch -1) with no open head anywhere stops the
/// migration with a named refusal, decided by the store's last container
/// once every database has seeded; an open head found by a later
/// database's seed names the item's database, and the check passes.
#[test]
fn a_pointer_head_with_no_open_head_anywhere_stops_the_seed_by_name() {
    let (url, _store) = store_at("own_item_pointer");
    let mut record = client(&url);
    seed(&mut record, "bor", 2, 0, 3).unwrap();
    seed(&mut record, "bor", 2, 1, 3).unwrap();
    let p2 = item("bor", "P2");
    assert_eq!(assignment::seed(&mut record, &p2, 1, 0, -1).unwrap(), 0);
    let refused = meridian_changes::seat::check_seed(&mut record, "bor")
        .expect_err("a pointer head and no open head anywhere");
    assert!(
        refused.starts_with(SEED_REFUSED) && refused.contains("P2"),
        "{refused}"
    );

    assignment::seed(&mut record, &p2, 1, 1, 6).unwrap();
    meridian_changes::seat::check_seed(&mut record, "bor").expect("its open head was seeded");
    let assigned = assignment::now(&mut record, &p2).unwrap().unwrap();
    assert_eq!((assigned.writer_group, assigned.database), (1, Some(1)));
    assert_eq!(assigned.token.epoch, 6);
}

/// M2 2.5 on every run (T23), review-b1-rows-1-2 F4: once the record names
/// an item's database, a pointer head found there later -- its open head
/// moved or lost -- clears the row's database, its group and epoch kept: an
/// open head another database seeds names it again, and with none anywhere
/// the check refuses the item by name.
#[test]
fn a_pointer_head_where_the_record_names_the_item_stops_the_seed_run_again() {
    let (url, _store) = store_at("own_item_pointer_again");
    let mut record = client(&url);
    seed(&mut record, "bor", 2, 0, 3).unwrap();
    seed(&mut record, "bor", 2, 1, 3).unwrap();
    let p5 = item("bor", "P5");
    assignment::seed(&mut record, &p5, 0, 0, 4).unwrap();
    meridian_changes::seat::check_seed(&mut record, "bor").unwrap();
    // Run again: database 0's head of P5 is a pointer now.
    assert_eq!(assignment::seed(&mut record, &p5, 0, 0, -1).unwrap(), 4);
    let refused = meridian_changes::seat::check_seed(&mut record, "bor")
        .expect_err("a pointer head where the record names P5, and no open head anywhere");
    assert!(
        refused.starts_with(SEED_REFUSED) && refused.contains("P5"),
        "{refused}"
    );
    // Its open head in database 1 names it again.
    assignment::seed(&mut record, &p5, 0, 1, 6).unwrap();
    meridian_changes::seat::check_seed(&mut record, "bor").expect("its open head was seeded");
    let assigned = assignment::now(&mut record, &p5).unwrap().unwrap();
    assert_eq!(
        (
            assigned.writer_group,
            assigned.database,
            assigned.token.epoch
        ),
        (0, Some(1), 6)
    );
}

/// M2 2.5, 4.7 step 5's rule at the seed: exactly one open head, where the
/// record names it. An open head in another database than the record's is
/// refused by name and changes nothing: a seed never guesses which owns it.
/// The refusal says what the operator does next (rule 1051; the 2026-12-14
/// consensus on the rows plan).
#[test]
fn an_open_head_in_another_database_than_the_records_is_refused_by_name() {
    let (url, _store) = store_at("own_item_two_open");
    let mut record = client(&url);
    seed(&mut record, "bor", 1, 0, 2).unwrap();
    let p0 = item("bor", "P0");
    assignment::seed(&mut record, &p0, 0, 0, 3).unwrap();
    let before = last_change(&mut record);
    let refused = assignment::seed(&mut record, &p0, 0, 1, 4).expect_err("two open heads");
    assert!(
        refused.starts_with(SEED_REFUSED)
            && refused.contains("database 1")
            && refused.contains("database 0")
            && refused.contains("Next: read the item's head row in both databases")
            && refused.contains("`meridian restore`"),
        "{refused}"
    );
    assert_eq!(last_change(&mut record), before, "nothing recorded");
    let assigned = assignment::now(&mut record, &p0).unwrap().unwrap();
    assert_eq!((assigned.database, assigned.token.epoch), (Some(0), 3));
}

/// M2 2.5 ("re-runnable") and 4.3 step 4 ("a shape change moves nothing by
/// itself"): a seed run again after the store's count was raised -- its
/// heads naming no group now fall to another group by rendezvous at the
/// new count -- keeps the group and database the record names, and takes
/// the greater epoch again.
#[test]
fn a_seed_run_again_at_a_new_count_keeps_the_records_group() {
    let (url, _store) = store_at("own_item_rerun");
    let mut record = client(&url);
    seed(&mut record, "bor", 1, 0, 2).unwrap();
    let p3 = item("bor", "P3");
    assignment::seed(&mut record, &p3, 0, 0, 5).unwrap();
    seed(&mut record, "bor", 2, 0, 2).unwrap();
    seed(&mut record, "bor", 2, 1, 2).unwrap();
    assert_eq!(assignment::seed(&mut record, &p3, 1, 0, 8).unwrap(), 8);
    let assigned = assignment::now(&mut record, &p3).unwrap().unwrap();
    assert_eq!(
        (
            assigned.writer_group,
            assigned.database,
            assigned.token.epoch
        ),
        (0, Some(0), 8),
        "the record's group kept, the greater epoch taken"
    );
}

/// M2 4.5 (the record's row wins), 4.3 step 4, review-b1-rows-1-2 F7: a
/// seed run again whose head, in the database the record names, names its
/// own writer group -- one a move re-pinned, not the rendezvous at a new
/// count -- keeps the record's group, raises the epoch as ever, and
/// reports the difference; a head naming no group defers to the record
/// silently.
#[test]
fn a_head_naming_another_group_than_the_records_is_kept_and_reported() {
    use meridian_changes::assignment::{seed_head, Head, Seeded};
    let (url, _store) = store_at("own_item_named");
    let mut record = client(&url);
    seed(&mut record, "bor", 2, 0, 2).unwrap();
    seed(&mut record, "bor", 2, 1, 2).unwrap();
    let head = |writer_group, epoch, named| Head {
        item: "P4".into(),
        writer_group,
        epoch,
        valid_from_ns: None,
        written: true,
        named,
    };
    seed_head(&mut record, "bor", 0, &head(0, 3, false)).unwrap();
    assert_eq!(
        seed_head(&mut record, "bor", 0, &head(1, 3, false)).unwrap(),
        Seeded {
            epoch: 3,
            difference: None
        },
        "the rendezvous at another count: the record's group, silently"
    );
    assert_eq!(
        seed_head(&mut record, "bor", 0, &head(1, 5, true)).unwrap(),
        Seeded {
            epoch: 5,
            difference: Some(
                "bor's item P4: its head in database 0 names writer group 1, and the record \
                 holds it at group 0: the record's group is kept (M2 4.5)"
                    .to_string()
            ),
        }
    );
    let assigned = assignment::now(&mut record, &item("bor", "P4"))
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            assigned.writer_group,
            assigned.database,
            assigned.token.epoch
        ),
        (0, Some(0), 5)
    );
}

/// M2 2.4, 2.5: each row an item's seed makes or raises leaves one change
/// row, cause `seed`; a seed that changes nothing leaves none.
#[test]
fn each_item_the_seed_makes_or_raises_leaves_one_change_row() {
    let (url, _store) = store_at("own_item_changes");
    let mut record = client(&url);
    seed(&mut record, "lake", 1, 0, 1).unwrap();
    let control = item("lake", "control");
    let before = last_change(&mut record);
    assignment::seed(&mut record, &control, 0, 0, 3).unwrap();
    assignment::seed(&mut record, &control, 0, 0, 3).unwrap();
    assignment::seed(&mut record, &control, 0, 0, 5).unwrap();
    let dataset = item("lake", "quotes");
    assignment::seed(&mut record, &dataset, 0, 1, -1).unwrap();
    assignment::seed(&mut record, &dataset, 0, 0, 2).unwrap();
    assert_eq!(
        changed_after(&mut record, before),
        vec![
            (
                "assignment:lake/control".to_string(),
                None,
                "0/0@3".to_string(),
                "seed".to_string()
            ),
            (
                "assignment:lake/control".to_string(),
                Some("0/0@3".to_string()),
                "0/0@5".to_string(),
                "seed".to_string()
            ),
            (
                "assignment:lake/quotes".to_string(),
                Some("0/none@0".to_string()),
                "0/0@2".to_string(),
                "seed".to_string()
            ),
        ]
    );
}

/// A seed refused writes nothing: no shape for the store yet (its seats
/// are seeded first), a group past the count, no epoch, an epoch at the
/// ceiling (M2 3.1).
#[test]
fn an_items_seed_refused_writes_nothing() {
    let (url, _store) = store_at("own_item_refused");
    let mut record = client(&url);
    let p0 = item("bor", "P0");
    let refused = assignment::seed(&mut record, &p0, 0, 0, 1).expect_err("no shape");
    assert!(
        refused.starts_with(SEED_REFUSED) && refused.contains("no shape"),
        "{refused}"
    );
    seed(&mut record, "bor", 2, 0, 1).unwrap();
    let before = last_change(&mut record);
    for (group, epoch, said) in [
        (2, 1, "writer group 2"),
        (0, -2, "no epoch"),
        (0, i64::MAX, "ceiling"),
    ] {
        let refused = assignment::seed(&mut record, &p0, group, 0, epoch).expect_err(said);
        assert!(
            refused.starts_with(SEED_REFUSED) && refused.contains(said),
            "{said}: {refused}"
        );
    }
    assert_eq!(last_change(&mut record), before, "nothing recorded");
    assert_eq!(assignment::now(&mut record, &p0).unwrap(), None);
}

/// M2 2.4 (T14): an item seed's change rows are marked backfilled, with the
/// valid time of the takeover that raised the head, as its store keeps it.
#[test]
fn an_item_seeds_rows_are_marked_backfilled_with_the_takeovers_time() {
    let (url, _store) = store_at("own_item_backfill");
    let mut record = client(&url);
    seed(&mut record, "lake", 1, 0, 3).unwrap();
    let before = last_change(&mut record);
    let dataset = item("lake", "prices");
    assignment::seed_valid_from(&mut record, &dataset, 0, 0, 3, Some(42)).unwrap();
    assignment::seed_valid_from(&mut record, &dataset, 0, 0, 7, None).unwrap();
    let rows: Vec<(bool, Option<i64>)> = record
        .query(
            "SELECT backfilled, valid_from_ns FROM ownership_change WHERE sequence > $1
              ORDER BY sequence",
            &[&before],
        )
        .unwrap()
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(rows, vec![(true, Some(42)), (true, None)]);
}

/// Rule 1051, review-b1-rows-1-2 F5 (the CTO's note on the rows plan: "The
/// refusal should say what the operator does next"): every refusal of the
/// seed and its check names the item and says what the operator does next,
/// and claims only what is true: a refused call writes nothing of its own,
/// while the seed's calls before it stay written.
#[test]
fn every_seed_refusal_says_what_the_operator_does_next() {
    use meridian_changes::account;
    use meridian_changes::seat::check_seed;
    // Each store kept to the end: its scratch schema goes with it.
    let mut kept = Vec::new();
    let mut fresh = |tag: &str| {
        let (url, store) = store_at(tag);
        let made = client(&url);
        kept.push((url, store));
        made
    };
    let placed = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(account, partition)| (account.to_string(), partition.to_string()))
            .collect()
    };
    let mut said = Vec::new();
    // A writer group with a pointer head alone.
    let mut record = fresh("own_next_seat");
    seed(&mut record, "bor", 1, 0, -1).unwrap();
    said.push(check_seed(&mut record, "bor").unwrap_err());
    // An item with a pointer head alone.
    let mut record = fresh("own_next_item");
    seed(&mut record, "bor", 1, 0, 2).unwrap();
    assignment::seed(&mut record, &item("bor", "P0"), 0, 0, -1).unwrap();
    said.push(check_seed(&mut record, "bor").unwrap_err());
    // An account in a partition no database seeded; one open in two.
    let mut record = fresh("own_next_account");
    seed(&mut record, "bor", 1, 0, 2).unwrap();
    assignment::seed(&mut record, &item("bor", "P0"), 0, 0, 2).unwrap();
    account::seed(&mut record, &placed(&[("ACC-N", "P9")])).unwrap();
    said.push(check_seed(&mut record, "bor").unwrap_err());
    said.push(
        account::seed(&mut record, &placed(&[("ACC-T", "P0"), ("ACC-T", "P1")])).unwrap_err(),
    );
    // An item seeded before its store's shape, at a group past the count,
    // at the ceiling, and open in two databases.
    let mut record = fresh("own_next_items");
    said.push(assignment::seed(&mut record, &item("bor", "P0"), 0, 0, 1).unwrap_err());
    seed(&mut record, "bor", 1, 0, 2).unwrap();
    said.push(assignment::seed(&mut record, &item("bor", "P0"), 1, 0, 1).unwrap_err());
    said.push(assignment::seed(&mut record, &item("bor", "P0"), 0, 0, i64::MAX).unwrap_err());
    assignment::seed(&mut record, &item("bor", "P0"), 0, 0, 3).unwrap();
    let two_open = assignment::seed(&mut record, &item("bor", "P0"), 0, 1, 4).unwrap_err();
    said.push(two_open.clone());
    for refused in &said {
        assert!(
            refused.contains("Next:") && (refused.contains("P0") || !refused.contains("item")),
            "{refused}"
        );
    }
    assert!(
        !two_open.contains("before the store serves")
            && !two_open.contains("Nothing is written")
            && two_open.contains("Nothing for this item is written"),
        "{two_open}"
    );
}
