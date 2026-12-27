//! The record's items (M2 2.2, 2.3, 2.5; v32 item 1): an item's row seeded
//! from its store's heads, checked across databases, and its token computed
//! by the record in one call (configuration migration 0041). A move's
//! compare-and-sets, the mover's alone, and a new item's assignment, the
//! holder's of the seat its row names (M2 4.2 steps 1 and 4, Abort; 10.7;
//! DL 2026-12-19, "CONSENSUS: M2 batch 1219b", items 1 and 4; DL
//! 2026-12-20, "CONSENSUS: rows 4d L9"; configuration migration 0043).

use super::ownership::{client, raise, seed, take};
use super::*;
use meridian_changes::assignment::{
    self, Assigned, Change, Item, Moved, Mover, NotSet, ASSIGN_REFUSED, MOVE_REFUSED, SEED_REFUSED,
};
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
            closed_sequence: None,
            item_epoch: Some(5),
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

/// M2 2.5, 4.2 (DL 2026-12-23, F3): while the store's pass stands, the row
/// is the record's. A head not open in the database the row names is an
/// open the record owes: the row is kept, the difference answered and the
/// check passes. An open head in another database is refused by name, with
/// both epochs. Before, the row's database was cleared and the check
/// refused every upgrade until another database's head was seeded.
#[test]
fn a_pointer_head_leaves_the_records_row_while_the_pass_stands() {
    let (url, _store) = store_at("own_item_pointer_kept");
    let mut record = client(&url);
    seed(&mut record, "bor", 2, 0, 3).unwrap();
    seed(&mut record, "bor", 2, 1, 3).unwrap();
    let p5 = item("bor", "P5");
    assignment::seed(&mut record, &p5, 0, 0, 4).unwrap();
    meridian_changes::seat::check_seed(&mut record, "bor").unwrap();
    let was = assignment::now(&mut record, &p5).unwrap();
    let before = last_change(&mut record);
    let pointer = assignment::Head {
        item: "P5".into(),
        writer_group: 0,
        epoch: -1,
        valid_from_ns: None,
        written: true,
        named: true,
    };
    let seeded = assignment::seed_head(&mut record, "bor", 0, &pointer).unwrap();
    let said = seeded.difference.expect("the difference is answered");
    assert!(
        said.contains("P5") && said.contains("in database 0 is not open"),
        "{said}"
    );
    meridian_changes::seat::check_seed(&mut record, "bor").expect("the check passes");
    let refused = assignment::seed(&mut record, &p5, 0, 1, 6).expect_err("open elsewhere");
    assert!(
        refused.starts_with(SEED_REFUSED)
            && refused.contains("the record holds it in database 0 at epoch 4")
            && refused.contains("database 1's head of it is open at epoch 6")
            && refused.contains("Next: read the item's head row in both databases"),
        "{refused}"
    );
    assert_eq!(assignment::now(&mut record, &p5).unwrap(), was);
    assert_eq!(last_change(&mut record), before, "nothing recorded");
}

/// M2 2.5 rule 2, 4.2 step 4: an item whose head no one had written when it
/// was seeded, moved since by the record. While the store's pass stands, a
/// written head open in another database than the row's outranks nothing,
/// in either container's order, the row open or moving: refused by name.
/// Before, the row went back to the database the move had left, or a move
/// in flight lost its source.
#[test]
fn a_written_head_elsewhere_outranks_no_row_while_the_pass_stands() {
    let (url, _store, mover) = movable("own_item_outranks_none", "bor");
    let open = opener(&url);
    let mut record = client(&url);
    let head = |item: &str, writer_group: u32, epoch: i64, written: bool| assignment::Head {
        item: item.into(),
        writer_group,
        epoch,
        valid_from_ns: None,
        written,
        named: true,
    };
    let refused_elsewhere = |record: &mut postgres::Client, item_: &Item, elsewhere: u32| {
        let was = assignment::now(record, item_).unwrap();
        let before = last_change(record);
        let found = head(&item_.item, 0, 3, true);
        let refused = assignment::seed_head(record, "bor", elsewhere, &found)
            .expect_err("a written head outranks nothing the record placed");
        assert!(
            refused.starts_with(SEED_REFUSED)
                && refused.contains(&format!("database {elsewhere}'s head of it is open")),
            "{refused}"
        );
        assert_eq!(assignment::now(record, item_).unwrap(), was);
        assert_eq!(last_change(record), before, "nothing recorded");
    };
    for (name, target_first) in [("P8", false), ("P9", true)] {
        let moved = item("bor", name);
        assignment::seed_head(&mut record, "bor", 0, &head(name, 0, 2, false)).unwrap();
        meridian_changes::seat::check_seed(&mut record, "bor").expect("the pass stands");
        let read = assignment::now(&mut record, &moved).unwrap().unwrap();
        assignment::set(
            &Default::default(),
            &open,
            &moved,
            &intent(&read, (1, 1), "moved"),
            &mover,
        )
        .unwrap();
        // Moving: the target's copy is no place of its own yet.
        refused_elsewhere(&mut record, &moved, 1);
        let read = assignment::now(&mut record, &moved).unwrap().unwrap();
        let kind = Moved::Partition;
        let switch = Change::Switch {
            read,
            kind,
            closed_sequence: 7,
        };
        let token = assignment::set(&Default::default(), &open, &moved, &switch, &mover).unwrap();
        if target_first {
            let opened = head(name, 1, token.epoch as i64, true);
            assignment::seed_head(&mut record, "bor", 1, &opened).unwrap();
        }
        // Switched: the source's head, back open after a failover.
        refused_elsewhere(&mut record, &moved, 0);
        let row = assignment::now(&mut record, &moved).unwrap().unwrap();
        assert_eq!((row.writer_group, row.database), (1, Some(1)));
    }
}

/// Before the store's seed has passed every row is a seed's, and a head not
/// open where the row names the item clears its database (review-b1-rows-1-2
/// F4, unchanged).
#[test]
fn a_pointer_head_clears_a_seeds_row_before_the_pass() {
    let (url, _store) = store_at("own_item_pointer_unpassed");
    let mut record = client(&url);
    let seat = meridian_changes::seat::Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 1,
    };
    meridian_changes::seat::seed(&mut record, &seat, 3).unwrap();
    let p5 = item("bor", "P5");
    assignment::seed(&mut record, &p5, 0, 0, 4).unwrap();
    assert_eq!(assignment::seed(&mut record, &p5, 0, 0, -1).unwrap(), 4);
    let cleared = assignment::now(&mut record, &p5).unwrap().unwrap();
    assert_eq!((cleared.database, cleared.token.epoch), (None, 4));
    meridian_changes::seat::check_seed(&mut record, "bor").expect_err("open nowhere");
}

/// M2 2.5 (T23), review-b1-rows-1-2 F4: on a run where the store's pass is
/// not standing, a pointer head found in the database the record names --
/// its open head moved or lost -- clears the row's database, its group and
/// epoch kept: an open head another database seeds names it again, and with
/// none anywhere the check refuses the item by name. The pass is withdrawn
/// by hand here, as a rollback to a release that keeps no record is to
/// withdraw it (B-prime, DL 2026-12-21 and 2026-12-23): the hand's line
/// ends with it.
#[test]
fn a_pointer_head_where_the_record_names_the_item_stops_the_seed_once_the_pass_is_withdrawn() {
    let (url, _store) = store_at("own_item_pointer_again");
    let mut record = client(&url);
    seed(&mut record, "bor", 2, 0, 3).unwrap();
    seed(&mut record, "bor", 2, 1, 3).unwrap();
    let p5 = item("bor", "P5");
    assignment::seed(&mut record, &p5, 0, 0, 4).unwrap();
    meridian_changes::seat::check_seed(&mut record, "bor").unwrap();
    record
        .execute(
            "UPDATE ownership_shape SET seed_passed = NULL WHERE store = 'bor'",
            &[],
        )
        .unwrap();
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

/// A record of `store` at two writer groups, seat 0 seeded at epoch 4 and
/// seat 1 at 9, seat 0 taken by `<store>-0`: the mover. The book's P1 in
/// group 0, database 0, at epoch 3, and P2 there at 5.
pub(super) fn movable(tag: &str, store: &str) -> (Scratch, PostgresStore, Mover) {
    let (url, kept) = store_at(tag);
    let mut record = client(&url);
    seed(&mut record, store, 2, 0, 4).unwrap();
    seed(&mut record, store, 2, 1, 9).unwrap();
    let holder = format!("{store}-0");
    let (generation, epoch) = take(&mut record, store, 0, 2, (None, 4), &holder).unwrap();
    assignment::seed(&mut record, &item(store, "P1"), 0, 0, 3).unwrap();
    assignment::seed(&mut record, &item(store, "P2"), 0, 0, 5).unwrap();
    let mover = Mover {
        holder,
        seat: Token {
            generation: generation as u32,
            epoch: epoch as u64,
        },
    };
    (url, kept, mover)
}

/// `writer_group`'s seat of `store` (two groups) taken by `holder`, as
/// the record holds it now: the holder and its token.
pub(super) fn holder_of_seat(
    record: &mut postgres::Client,
    store: &str,
    writer_group: i32,
    holder: &str,
) -> Mover {
    let now = meridian_changes::seat::now(
        record,
        &meridian_changes::seat::Seat {
            store: store.into(),
            writer_group: writer_group as u32,
            writer_groups: 2,
        },
    )
    .unwrap();
    let (generation, epoch) = take(
        record,
        store,
        writer_group,
        2,
        (now.holder.as_deref(), now.epoch as i64),
        holder,
    )
    .unwrap();
    Mover {
        holder: holder.into(),
        seat: Token {
            generation: generation as u32,
            epoch: epoch as u64,
        },
    }
}

pub(super) fn opener(url: &Scratch) -> Arc<meridian_changes::as_read::OpenRecord> {
    let url = url.to_string();
    Arc::new(move || {
        postgres::Client::connect(&url, postgres::NoTls).map_err(|failed| failed.to_string())
    })
}

pub(super) fn intent(read: &Assigned, to: (u32, u32), why: &str) -> Change {
    Change::Intent {
        read: read.clone(),
        to,
        why: why.into(),
    }
}

fn refused(answer: Result<Token, NotSet>) -> String {
    match answer {
        Err(NotSet::Refused(words)) => words,
        other => panic!("not refused: {other:?}"),
    }
}

/// M2 4.2 steps 1 and 4, and Abort: the intent marks the row `moving`,
/// naming the target, and mints nothing; the switch opens it under the
/// target with a new epoch, `PartitionMoved`; an abort opens it under its
/// group with its token unchanged, `PartitionMoveAborted`. One change row
/// each.
#[test]
fn a_move_is_intended_switched_or_aborted_by_the_movers_compare_and_sets() {
    let (url, _store, mover) = movable("own_move_sets", "bor");
    let open = opener(&url);
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    let before = last_change(&mut record);
    let minted = minted_last(&mut record);
    let intended = assignment::set(
        &Default::default(),
        &open,
        &p1,
        &intent(&read, (1, 1), "moved by the operator"),
        &mover,
    );
    assert_eq!(intended, Ok(read.token), "no epoch is minted");
    assert_eq!(minted_last(&mut record), minted);
    let moving = assignment::now(&mut record, &p1).unwrap().unwrap();
    assert_eq!(
        moving,
        Assigned {
            moving_to: Some((1, 1)),
            ..read.clone()
        }
    );
    let switched = assignment::set(
        &Default::default(),
        &open,
        &p1,
        &Change::Switch {
            read: moving,
            kind: Moved::Partition,
            closed_sequence: 7,
        },
        &mover,
    )
    .unwrap();
    assert!(
        switched.epoch > 9 && switched.epoch > read.token.epoch,
        "{switched:?}"
    );
    assert_eq!(
        assignment::now(&mut record, &p1).unwrap(),
        Some(Assigned {
            writer_group: 1,
            database: Some(1),
            moving_to: None,
            token: switched,
            closed_sequence: Some(7),
            item_epoch: Some(switched.epoch),
        })
    );

    let p2 = item("bor", "P2");
    let read2 = assignment::now(&mut record, &p2).unwrap().unwrap();
    assignment::set(
        &Default::default(),
        &open,
        &p2,
        &intent(&read2, (1, 0), "moved by the operator"),
        &mover,
    )
    .unwrap();
    let moving2 = assignment::now(&mut record, &p2).unwrap().unwrap();
    let aborted = assignment::set(
        &Default::default(),
        &open,
        &p2,
        &Change::Abort { read: moving2 },
        &mover,
    );
    assert_eq!(aborted, Ok(read2.token), "its token unchanged");
    assert_eq!(assignment::now(&mut record, &p2).unwrap(), Some(read2));

    let row = |what: &str, was: &str, became: &str, cause: &str| {
        (
            format!("assignment:bor/{what}"),
            Some(was.to_string()),
            became.to_string(),
            cause.to_string(),
        )
    };
    assert_eq!(
        changed_after(&mut record, before),
        vec![
            row(
                "P1",
                "0/0@3",
                "0/0@3 moving to 1/1",
                "moved by the operator"
            ),
            row(
                "P1",
                "0/0@3 moving to 1/1",
                &format!("1/1@{} closed at 7", switched.epoch),
                "PartitionMoved"
            ),
            row(
                "P2",
                "0/0@5",
                "0/0@5 moving to 1/0",
                "moved by the operator"
            ),
            row("P2", "0/0@5 moving to 1/0", "0/0@5", "PartitionMoveAborted"),
        ]
    );
}

/// M2 4.2: a switch or an abort finishes only a move the record holds; an
/// intent starts one only on an open row. Each refused by name, nothing
/// written.
#[test]
fn a_switch_from_open_and_an_intent_on_a_moving_row_are_refused_by_name() {
    let (url, _store, mover) = movable("own_move_states", "bor");
    let open = opener(&url);
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    let before = last_change(&mut record);
    for change in [
        Change::Switch {
            read: read.clone(),
            kind: Moved::Partition,
            closed_sequence: 7,
        },
        Change::Abort { read: read.clone() },
    ] {
        let words = refused(assignment::set(
            &Default::default(),
            &open,
            &p1,
            &change,
            &mover,
        ));
        assert!(
            words.starts_with(MOVE_REFUSED)
                && words.contains("bor's item P1 is open in group 0 database 0, not moving"),
            "{words}"
        );
    }
    assert_eq!(last_change(&mut record), before, "nothing written");

    assignment::set(
        &Default::default(),
        &open,
        &p1,
        &intent(&read, (1, 1), "moved"),
        &mover,
    )
    .unwrap();
    let moving = assignment::now(&mut record, &p1).unwrap().unwrap();
    let after_intent = last_change(&mut record);
    for again in [
        intent(&moving, (1, 0), "again"),
        intent(&read, (1, 0), "again"),
    ] {
        let words = refused(assignment::set(
            &Default::default(),
            &open,
            &p1,
            &again,
            &mover,
        ));
        assert!(
            words.starts_with(MOVE_REFUSED)
                && words.contains("bor's item P1 is moving to group 1 database 1 already"),
            "{words}"
        );
    }
    let p2 = item("bor", "P2");
    let read2 = assignment::now(&mut record, &p2).unwrap().unwrap();
    let words = refused(assignment::set(
        &Default::default(),
        &open,
        &p2,
        &intent(&read2, (0, 0), "nowhere"),
        &mover,
    ));
    assert!(
        words.starts_with(MOVE_REFUSED)
            && words.contains("bor's item P2 is in group 0 database 0 already"),
        "{words}"
    );
    assert_eq!(last_change(&mut record), after_intent, "nothing written");
}

/// M2 2.3: a compare-and-set against a row that has changed since the
/// mover read it is refused naming what the row is now; nothing written.
#[test]
fn a_stale_expectation_of_the_row_is_refused_by_name() {
    let (url, _store, mover) = movable("own_move_stale", "bor");
    let open = opener(&url);
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    // Raised past the seat since the read (as a switch's mint would).
    record
        .execute(
            "UPDATE ownership_assignment SET epoch = nextval('ownership_epoch')
              WHERE store = 'bor' AND item = 'P1'",
            &[],
        )
        .unwrap();
    let before = last_change(&mut record);
    let words = refused(assignment::set(
        &Default::default(),
        &open,
        &p1,
        &intent(&read, (1, 1), "moved"),
        &mover,
    ));
    assert!(
        words.starts_with(MOVE_REFUSED)
            && words.contains("not open in group 0 database 0 at epoch")
            && words.contains("as this move read it"),
        "{words}"
    );
    let fresh = assignment::now(&mut record, &p1).unwrap().unwrap();
    assignment::set(
        &Default::default(),
        &open,
        &p1,
        &intent(&fresh, (1, 1), "moved"),
        &mover,
    )
    .unwrap();
    let moving = assignment::now(&mut record, &p1).unwrap().unwrap();
    let elsewhere = Assigned {
        moving_to: Some((1, 0)),
        ..moving.clone()
    };
    let words = refused(assignment::set(
        &Default::default(),
        &open,
        &p1,
        &Change::Switch {
            read: elsewhere,
            kind: Moved::Partition,
            closed_sequence: 7,
        },
        &mover,
    ));
    assert!(
        words.starts_with(MOVE_REFUSED) && words.contains("as this move read it"),
        "{words}"
    );
    assert_eq!(last_change(&mut record), before + 1, "the intent alone");
    assert_eq!(assignment::now(&mut record, &p1).unwrap(), Some(moving));
}

/// DL 2026-12-19, "CONSENSUS: M2 batch 1219b", item 1: each compare-and-set
/// and the insert are won only by the record's current holder of the
/// mover's seat at the token it holds it under. Another member, the same
/// member at its seat's earlier epoch, and one holding it under an older
/// generation are each refused naming the seat; nothing written.
#[test]
fn a_change_by_a_member_not_holding_the_movers_seat_is_refused_naming_the_seat() {
    let (url, _store, mover) = movable("own_move_seat", "bor");
    let open = opener(&url);
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    let names_the_seat =
        |words: &str| words.contains("seat bor/0 is") && words.contains("only its holder");
    let another = Mover {
        holder: "bor-x".into(),
        ..mover.clone()
    };
    let assign = Change::Assign {
        writer_group: 0,
        database: 0,
    };
    let before = last_change(&mut record);
    for (change, by) in [
        (intent(&read, (1, 1), "moved"), &another),
        (assign.clone(), &another),
    ] {
        let words = refused(assignment::set(
            &Default::default(),
            &open,
            &item("bor", "P1"),
            &change,
            by,
        ));
        assert!(names_the_seat(&words), "{words}");
    }
    let words = refused(assignment::set(
        &Default::default(),
        &open,
        &item("bor", "P9"),
        &assign,
        &another,
    ));
    assert!(
        names_the_seat(&words) && words.starts_with(ASSIGN_REFUSED),
        "{words}"
    );
    assert_eq!(last_change(&mut record), before, "nothing written");

    // The same member, its seat taken again since: its earlier token moves nothing.
    let (_, retaken) = take(
        &mut record,
        "bor",
        0,
        2,
        (Some(mover.holder.as_str()), mover.seat.epoch as i64),
        &mover.holder,
    )
    .unwrap();
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    let words = refused(assignment::set(
        &Default::default(),
        &open,
        &p1,
        &intent(&read, (1, 1), "moved"),
        &mover,
    ));
    assert!(names_the_seat(&words), "{words}");

    // Under an older generation: the record raised it, and the member took
    // the seat again under the new one.
    assert_eq!(raise(&mut record, "restore", Some("RST-1"), 2), Ok(2));
    let (generation, epoch) =
        take(&mut record, "bor", 0, 2, (None, retaken), &mover.holder).unwrap();
    let older = Mover {
        holder: mover.holder.clone(),
        seat: Token {
            generation: 1,
            epoch: epoch as u64,
        },
    };
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    let at = last_change(&mut record);
    let words = refused(assignment::set(
        &Default::default(),
        &open,
        &p1,
        &intent(&read, (1, 1), "moved"),
        &older,
    ));
    assert!(
        names_the_seat(&words) && words.contains("generation 2"),
        "{words}"
    );
    assert_eq!(last_change(&mut record), at, "nothing written");
    let current = Mover {
        seat: Token {
            generation: generation as u32,
            epoch: epoch as u64,
        },
        ..older
    };
    assert_eq!(
        assignment::set(
            &Default::default(),
            &open,
            &p1,
            &intent(&read, (1, 1), "moved"),
            &current
        ),
        Ok(read.token)
    );
}

/// The interleaving item 1 closes: a take of the mover's seat in flight is
/// waited for (the seat's row is locked), and once it commits the mover it
/// deposed wins nothing.
#[test]
fn a_take_of_the_movers_seat_in_flight_is_waited_for_and_the_deposed_mover_wins_nothing() {
    let (url, _store, mover) = movable("own_move_deposed", "bor");
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    let mut taker = client(&url);
    taker
        .batch_execute(&format!(
            "BEGIN; SELECT * FROM ownership_take_seat('bor', 0, 2, 'bor-0', {}, 'bor-y', 'lapsed')",
            mover.seat.epoch
        ))
        .unwrap();
    let answer = std::thread::scope(|scope| {
        let moving = scope.spawn(|| {
            assignment::set(
                &Default::default(),
                &opener(&url),
                &p1,
                &intent(&read, (1, 1), "moved"),
                &mover,
            )
        });
        std::thread::sleep(std::time::Duration::from_millis(500));
        assert!(!moving.is_finished(), "the move waits on the take");
        taker.batch_execute("COMMIT").unwrap();
        moving.join().unwrap()
    });
    let words = refused(answer);
    assert!(
        words.contains("the mover's seat bor/0 is bor-y@"),
        "{words}"
    );
    // Not moving; its token now the new holder's seat epoch, raised by the take.
    let after = assignment::now(&mut record, &p1).unwrap().unwrap();
    assert_eq!(
        after,
        Assigned {
            token: after.token,
            ..read.clone()
        }
    );
    assert!(after.token.epoch > read.token.epoch, "{after:?}");
}

/// M2 10.7, the 1219b name: a new item is assigned once, by the holder
/// of the seat its row names, its token that seat's; a second assignment
/// is refused naming the row, and a group past the count by name. One
/// change row, `ItemAssigned`.
#[test]
fn an_item_is_assigned_once_and_a_second_assignment_is_refused() {
    let (url, _store, mover) = movable("own_assign", "lake");
    let open = opener(&url);
    let mut record = client(&url);
    let one = holder_of_seat(&mut record, "lake", 1, "lake-1");
    let range = item("lake", "quotes/0-32767");
    let before = last_change(&mut record);
    let token = assignment::set(
        &Default::default(),
        &open,
        &range,
        &Change::Assign {
            writer_group: 1,
            database: 1,
        },
        &one,
    )
    .unwrap();
    assert_eq!(token, one.seat, "its group's seat's");
    assert_eq!(
        assignment::now(&mut record, &range).unwrap(),
        Some(Assigned {
            writer_group: 1,
            database: Some(1),
            moving_to: None,
            token,
            closed_sequence: None,
            // Its first assignment mints none: the token is the seat's.
            item_epoch: Some(0),
        })
    );
    for (writer_group, database, by) in [(1, 1, &one), (0, 0, &mover)] {
        let words = refused(assignment::set(
            &Default::default(),
            &open,
            &range,
            &Change::Assign {
                writer_group,
                database,
            },
            by,
        ));
        assert!(
            words.starts_with(ASSIGN_REFUSED)
                && words.contains(
                    "lake's item quotes/0-32767 is assigned already, to group 1 database 1"
                ),
            "{words}"
        );
    }
    let words = refused(assignment::set(
        &Default::default(),
        &open,
        &item("lake", "trades"),
        &Change::Assign {
            writer_group: 2,
            database: 0,
        },
        &mover,
    ));
    assert!(
        words.starts_with(ASSIGN_REFUSED) && words.contains("2 writer groups"),
        "{words}"
    );
    assert_eq!(
        changed_after(&mut record, before),
        vec![(
            "assignment:lake/quotes/0-32767".to_string(),
            None,
            "1/1@0".to_string(),
            "ItemAssigned".to_string()
        )]
    );
}

/// M2 2.3: a compare-and-set whose answer was lost is read back. Its
/// session ended first, one sent and not committed rolls back and is
/// answered not landed; one that committed is answered with the item's
/// token.
#[test]
fn a_move_whose_answer_was_lost_is_read_back() {
    use meridian_changes::generation::session;
    let (url, _store, mover) = movable("own_move_lost", "bor");
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    let change = intent(&read, (1, 1), "lost");
    let mut lost = client(&url);
    let sent_on = session(&mut lost).unwrap();
    lost.batch_execute(&format!(
        "BEGIN; SELECT * FROM ownership_move_intent('bor', 'P1', 0, 0, {}, 1, 1, 'bor-0', 1, {}, 'lost')",
        read.token.epoch, mover.seat.epoch
    ))
    .unwrap();
    assert_eq!(
        assignment::landed(&mut client(&url), &p1, &change, Some(&sent_on)),
        Ok(None),
        "its session ended, the intent rolled back"
    );
    assert!(lost.is_closed() || lost.batch_execute("COMMIT").is_err());
    assert_eq!(
        assignment::now(&mut record, &p1).unwrap(),
        Some(read.clone())
    );

    let assignment::Set::Won(token) = assignment::call(&mut client(&url), &p1, &change, &mover)
    else {
        panic!("the intent was refused");
    };
    assert_eq!(
        assignment::landed(&mut client(&url), &p1, &change, None),
        Ok(Some(token)),
        "an intent that landed is read back with the item's token"
    );
    let moving = assignment::now(&mut record, &p1).unwrap().unwrap();
    let switch = Change::Switch {
        read: moving,
        kind: Moved::Partition,
        closed_sequence: 7,
    };
    assert_eq!(
        assignment::landed(&mut client(&url), &p1, &switch, None),
        Ok(None),
        "a switch not made has not landed"
    );
    let assignment::Set::Won(switched) = assignment::call(&mut client(&url), &p1, &switch, &mover)
    else {
        panic!("the switch was refused");
    };
    assert_eq!(
        assignment::landed(&mut client(&url), &p1, &switch, None),
        Ok(Some(switched))
    );
    assert_eq!(
        assignment::landed(&mut client(&url), &p1, &change, None),
        Ok(None),
        "the intent's row is not as it left it now"
    );
}

/// A record without 0043's functions: each call is answered as not made,
/// by name, and never read back as an answer not known (M2 2.3: nothing
/// ran).
#[test]
fn a_record_without_the_moves_answers_each_call_not_made_by_name() {
    let (url, _store, mover) = movable("own_move_absent", "bor");
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    record
        .batch_execute(
            "DROP FUNCTION ownership_move_intent; DROP FUNCTION ownership_move_switch;
             DROP FUNCTION ownership_move_abort; DROP FUNCTION ownership_assign_item;",
        )
        .unwrap();
    for (change, function) in [
        (intent(&read, (1, 1), "moved"), "ownership_move_intent"),
        (
            Change::Switch {
                read: read.clone(),
                kind: Moved::Partition,
                closed_sequence: 7,
            },
            "ownership_move_switch",
        ),
        (Change::Abort { read: read.clone() }, "ownership_move_abort"),
        (
            Change::Assign {
                writer_group: 0,
                database: 0,
            },
            "ownership_assign_item",
        ),
    ] {
        match assignment::set(&Default::default(), &opener(&url), &p1, &change, &mover) {
            Err(NotSet::Failed(words)) => assert!(
                words.contains(&format!(
                    "the record has no {function} (configuration migration 0043)"
                )) && !words.contains("lost"),
                "{words}"
            ),
            other => panic!("{function}: {other:?}"),
        }
    }
}

/// M2 10.7, amended (DL 2026-12-20, "CONSENSUS: rows 4d L9"): a new
/// item's row is inserted only by the record's current holder of the seat
/// of the group the row names, at its token, compared in the insert's own
/// statement. The mover's seat naming group 1 is refused; group 1's
/// holder naming group 0 is refused; group 1's holder naming group 1 wins,
/// its token group 1's seat's; a holder group 1's seat was taken from
/// since wins nothing. Each refusal names the seat and writes nothing.
/// Before, only the holder of the store's group-0 seat inserted, for any
/// group.
#[test]
fn a_new_item_is_assigned_only_by_the_holder_of_the_seat_its_row_names() {
    let (url, _store, mover) = movable("own_assign_seat", "lake");
    let open = opener(&url);
    let mut record = client(&url);
    let one = holder_of_seat(&mut record, "lake", 1, "lake-1");
    let new = item("lake", "bars");
    let assign = |writer_group| Change::Assign {
        writer_group,
        database: writer_group,
    };
    let before = last_change(&mut record);
    let words = refused(assignment::set(
        &Default::default(),
        &open,
        &new,
        &assign(1),
        &mover,
    ));
    assert!(
        words.starts_with(ASSIGN_REFUSED)
            && words.contains("the seat lake/1 is lake-1@")
            && words.contains("only its holder assigns lake's item bars to writer group 1"),
        "{words}"
    );
    let words = refused(assignment::set(
        &Default::default(),
        &open,
        &new,
        &assign(0),
        &one,
    ));
    assert!(
        words.starts_with(ASSIGN_REFUSED) && words.contains("the seat lake/0 is lake-0@"),
        "{words}"
    );
    assert_eq!(last_change(&mut record), before, "nothing written");
    assert_eq!(assignment::now(&mut record, &new).unwrap(), None);

    assert_eq!(
        assignment::set(&Default::default(), &open, &new, &assign(1), &one),
        Ok(one.seat),
        "group 1's holder places group 1's item, its token group 1's seat's"
    );
    assert_eq!(
        changed_after(&mut record, before),
        vec![(
            "assignment:lake/bars".to_string(),
            None,
            "1/1@0".to_string(),
            "ItemAssigned".to_string()
        )]
    );

    // Deposed: group 1's seat taken by another since.
    holder_of_seat(&mut record, "lake", 1, "lake-1b");
    let at = last_change(&mut record);
    let words = refused(assignment::set(
        &Default::default(),
        &open,
        &item("lake", "quotes"),
        &assign(1),
        &one,
    ));
    assert!(
        words.starts_with(ASSIGN_REFUSED) && words.contains("the seat lake/1 is lake-1b@"),
        "{words}"
    );
    assert_eq!(last_change(&mut record), at, "nothing written");
    assert_eq!(
        assignment::now(&mut record, &item("lake", "quotes")).unwrap(),
        None
    );
}

/// M2 10.7, a lost race (DL 2026-12-20, L9 condition 4): two groups'
/// holders insert the same new item at once, the first's insert not yet
/// committed when the second is sent. One row is left, and the loser is
/// refused naming the winner's group and database. Before, group 1's
/// holder won nothing.
#[test]
fn two_groups_assigning_one_new_item_leave_one_row_and_the_loser_is_refused_naming_the_winner() {
    let (url, _store, zero) = movable("own_assign_race", "lake");
    let mut record = client(&url);
    let one = holder_of_seat(&mut record, "lake", 1, "lake-1");
    let new = item("lake", "trades");
    let mut first = client(&url);
    first
        .batch_execute(&format!(
            "BEGIN; SELECT * FROM ownership_assign_item('lake', 'trades', 1, 1, 'lake-1', {}, {})",
            one.seat.generation, one.seat.epoch
        ))
        .unwrap();
    let answer = std::thread::scope(|scope| {
        let second = scope.spawn(|| {
            assignment::set(
                &Default::default(),
                &opener(&url),
                &new,
                &Change::Assign {
                    writer_group: 0,
                    database: 0,
                },
                &zero,
            )
        });
        // Whether it reaches its insert before or after this commit, its
        // insert waits on the first's or finds its row.
        first.batch_execute("COMMIT").unwrap();
        second.join().unwrap()
    });
    let words = refused(answer);
    assert!(
        words.starts_with(ASSIGN_REFUSED)
            && words.contains("lake's item trades is assigned already, to group 1 database 1"),
        "{words}"
    );
    let rows: i64 = record
        .query_one(
            "SELECT count(*) FROM ownership_assignment WHERE store = 'lake' AND item = 'trades'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(rows, 1, "one row");
    let held = assignment::now(&mut record, &new).unwrap().unwrap();
    assert_eq!((held.writer_group, held.database), (1, Some(1)));
}

/// M2 2.5 rule 2 (DL 2026-12-20, L9): nothing is assigned before the
/// store's seed. With no count recorded, any assignment is refused naming
/// the count; with the seats seeded and none taken yet, refused naming the
/// seat's holder as none. Nothing written either time.
#[test]
fn no_item_is_assigned_before_its_stores_seed_has_seeded_and_a_seat_is_taken() {
    let (url, _store) = store_at("own_assign_unseeded");
    let open = opener(&url);
    let mut record = client(&url);
    let new = item("lake", "bars");
    let by = Mover {
        holder: "lake-0".into(),
        seat: Token {
            generation: 1,
            epoch: 4,
        },
    };
    let assign = Change::Assign {
        writer_group: 0,
        database: 0,
    };
    let before = last_change(&mut record);
    let words = refused(assignment::set(
        &Default::default(),
        &open,
        &new,
        &assign,
        &by,
    ));
    assert!(
        words.starts_with(ASSIGN_REFUSED) && words.contains("lake has 0 writer groups"),
        "{words}"
    );
    assert_eq!(last_change(&mut record), before, "nothing written");
    seed(&mut record, "lake", 2, 0, 4).unwrap();
    seed(&mut record, "lake", 2, 1, 9).unwrap();
    let seeded = last_change(&mut record);
    let words = refused(assignment::set(
        &Default::default(),
        &open,
        &new,
        &assign,
        &by,
    ));
    assert!(
        words.starts_with(ASSIGN_REFUSED) && words.contains("the seat lake/0 is none@4"),
        "{words}"
    );
    assert_eq!(last_change(&mut record), seeded, "nothing written");
    assert_eq!(assignment::now(&mut record, &new).unwrap(), None);
}
