//! v32 item 1's stage, part 3a, the record's side (M2 2.3, 2.4, 2.5, 4.1
//! steps 1-2; configuration migration 0042): the seed's fixes ruled from
//! part 2 -- each shard fence seeded and the sequence moved past it, a
//! seat seed's rows marked backfilled, the generation's rows found by
//! their own index -- and a take answering its group's items, each with
//! its token and database.

use super::assignment::{item, last_change};
use super::ownership::{client, seed, take};
use super::*;
use meridian_changes::assignment;
use meridian_changes::seat::{self, Seat, SHARD_SEED_REFUSED};
use meridian_changes::token::Token;

fn shard_row(client: &mut postgres::Client, instance: &str, shard: i32) -> (Option<String>, i64) {
    let row = client
        .query_one(
            "SELECT holder, epoch FROM ownership_shard WHERE instance = $1 AND shard = $2",
            &[&instance, &shard],
        )
        .unwrap();
    (row.get(0), row.get(1))
}

fn minted_last(client: &mut postgres::Client) -> i64 {
    client
        .query_one("SELECT last_value FROM ownership_epoch", &[])
        .unwrap()
        .get(0)
}

/// The change rows after `after`: what, was, became, cause, backfilled.
fn rows_after(
    client: &mut postgres::Client,
    after: i64,
) -> Vec<(String, Option<String>, String, String, bool)> {
    // A store's seed passing, which `seed` records once beside the seat's
    // own rows, is left out (M2 2.5 rule 2).
    client
        .query(
            "SELECT what, was, became, cause, backfilled FROM ownership_change
              WHERE sequence > $1 AND what NOT LIKE 'seed:%' ORDER BY sequence",
            &[&after],
        )
        .unwrap()
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4)))
        .collect()
}

/// M2 2.4, 2.5 (ruled 2026-12-14, part 2's Q3): a shard fence a store's
/// database holds is seeded in the record's `shard` row at the greatest
/// epoch any database holds, its holder none, one backfilled change row
/// each time it raises, and the record's sequence moved past it, so a
/// take through the record (part 7) never mints at or below a fence a
/// store keeps. Re-runnable: a lower fence raises nothing. One at the
/// ceiling is refused by name, nothing written.
#[test]
fn a_shard_fence_is_seeded_at_its_greatest_and_the_sequence_moved_past_it() {
    let (url, _store) = store_at("own_shard_seed");
    let mut record = client(&url);
    let before = last_change(&mut record);
    assert_eq!(
        seat::seed_shard(&mut record, "plugin-x", 3, 40, Some(7)).unwrap(),
        40
    );
    assert_eq!(
        seat::seed_shard(&mut record, "plugin-x", 3, 25, None).unwrap(),
        40
    );
    assert_eq!(
        seat::seed_shard(&mut record, "plugin-x", 3, 50, None).unwrap(),
        50
    );
    assert_eq!(shard_row(&mut record, "plugin-x", 3), (None, 50));
    assert!(
        minted_last(&mut record) >= 50,
        "the sequence passes the fence"
    );
    assert_eq!(
        rows_after(&mut record, before),
        vec![
            (
                "shard:plugin-x/3".to_string(),
                None,
                "none@40".to_string(),
                "seed".to_string(),
                true
            ),
            (
                "shard:plugin-x/3".to_string(),
                Some("none@40".to_string()),
                "none@50".to_string(),
                "seed".to_string(),
                true
            ),
        ]
    );
    let valid: Option<i64> = record
        .query_one(
            "SELECT valid_from_ns FROM ownership_change WHERE sequence = $1",
            &[&(before + 1)],
        )
        .unwrap()
        .get(0);
    assert_eq!(valid, Some(7));

    let at = last_change(&mut record);
    let refused = seat::seed_shard(&mut record, "plugin-x", 3, i64::MAX, None).unwrap_err();
    assert!(refused.starts_with(SHARD_SEED_REFUSED), "{refused}");
    assert!(refused.contains("ceiling"), "{refused}");
    let refused = seat::seed_shard(&mut record, "", 3, 4, None).unwrap_err();
    assert!(refused.starts_with(SHARD_SEED_REFUSED), "{refused}");
    assert_eq!(last_change(&mut record), at, "nothing written");
    assert_eq!(shard_row(&mut record, "plugin-x", 3), (None, 50));
}

/// M2 2.4 (ruled 2026-12-14, part 2's Q4): every row a seat's seed writes
/// -- the store's shape and the seat's epoch -- is marked backfilled, as
/// the items' and accounts' are; a take's is not.
#[test]
fn a_seat_seeds_rows_are_marked_backfilled_and_a_takes_are_not() {
    let (url, _store) = store_at("own_seat_backfill");
    let mut record = client(&url);
    let before = last_change(&mut record);
    seed(&mut record, "bor", 1, 0, 4).unwrap();
    seed(&mut record, "bor", 2, 1, 6).unwrap();
    let seeded = rows_after(&mut record, before);
    assert_eq!(seeded.len(), 4, "{seeded:?}");
    assert!(seeded.iter().all(|row| row.4), "{seeded:?}");
    let at = last_change(&mut record);
    take(&mut record, "bor", 0, 2, (None, 4), "bor-0").unwrap();
    let taken = rows_after(&mut record, at);
    assert_eq!(taken.len(), 1);
    assert!(!taken[0].4, "a take is no backfill: {taken:?}");
}

/// Ruled 2026-12-14 (part 2's Q6): the feed's generation rows are found
/// by their value through a partial index of their own, never by paging
/// the feed (100k seeded accounts' rows at v32).
#[test]
fn the_generations_rows_are_found_by_a_partial_index() {
    let (url, _store) = store_at("own_generation_index");
    let mut record = client(&url);
    let defined: Vec<String> = record
        .query(
            "SELECT indexdef FROM pg_indexes
              WHERE schemaname = current_schema() AND tablename = 'ownership_change'",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert!(
        defined.iter().any(
            |def| def.contains("(became)") && def.contains("WHERE (what = 'generation'::text)")
        ),
        "{defined:?}"
    );
}

/// M2 4.1 step 1, 2.3: a take answers, in its own transaction, its group's
/// items, each with its database and its token -- `(generation,
/// greatest(item epoch, the seat's))`, the seat's just after a take, whose
/// epoch is the greatest minted -- and no other group's. A list afterwards
/// gives an item a move raised past the seat its own token, at the feed's
/// watermark, with the seat's epoch of the same snapshot.
#[test]
fn a_take_answers_its_groups_items_each_with_its_token_and_database() {
    let (url, _store) = store_at("own_take_items");
    let mut record = client(&url);
    seed(&mut record, "bor", 2, 0, 4).unwrap();
    seed(&mut record, "bor", 2, 1, 9).unwrap();
    assignment::seed(&mut record, &item("bor", "P0"), 0, 0, 3).unwrap();
    assignment::seed(&mut record, &item("bor", "P1"), 0, 1, 4).unwrap();
    assignment::seed(&mut record, &item("bor", "P2"), 1, 1, 9).unwrap();
    let seat = Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 2,
    };
    let open =
        || postgres::Client::connect(&url, postgres::NoTls).map_err(|failed| failed.to_string());
    let taken = seat::take_items(&open, &seat, "bor-0", "the writer's lease lapsed").unwrap();
    assert!(taken.token.epoch > 9, "{taken:?}");
    let answered: Vec<(String, Option<u32>, Token)> = taken
        .items
        .iter()
        .map(|held| {
            (
                held.item.clone(),
                held.assigned.database,
                held.assigned.token,
            )
        })
        .collect();
    assert_eq!(
        answered,
        vec![
            ("P0".to_string(), Some(0), taken.token),
            ("P1".to_string(), Some(1), taken.token),
        ]
    );

    // A move raises P1 past the seat (as part 4's will, minted).
    let moved: i64 = record
        .query_one(
            "UPDATE ownership_assignment SET epoch = nextval('ownership_epoch')
              WHERE store = 'bor' AND item = 'P1' RETURNING epoch",
            &[],
        )
        .unwrap()
        .get(0);
    let listed = assignment::list(&mut record, "bor", Some(0)).unwrap();
    assert_eq!(listed.seat_epoch, Some(taken.token.epoch));
    assert_eq!(listed.watermark as i64, last_change(&mut record));
    let tokens: Vec<(String, u64)> = listed
        .items
        .iter()
        .map(|held| (held.item.clone(), held.assigned.token.epoch))
        .collect();
    assert_eq!(
        tokens,
        vec![
            ("P0".to_string(), taken.token.epoch),
            ("P1".to_string(), moved as u64),
        ]
    );
    // Every group's, where none is named; a seat with no items, none.
    assert_eq!(
        assignment::list(&mut record, "bor", None)
            .unwrap()
            .items
            .len(),
        3
    );
    seed(&mut record, "conductor", 1, 0, 2).unwrap();
    let conductor = Seat {
        store: "conductor".into(),
        writer_group: 0,
        writer_groups: 1,
    };
    let lone =
        seat::take_items(&open, &conductor, "conductor-0", "no member held the lease").unwrap();
    assert!(lone.items.is_empty(), "{lone:?}");
}

/// M2 2.3, "the feed": a follower lists a store's items at the feed's
/// watermark, then follows the changes after it -- list-then-watch, the
/// one follower part 5's views and B2's map read reuse. Another store's
/// change or an account's moves its watermark and leaves its map; a
/// change of its own store's items, seats or shape lists the map again in
/// one snapshot. Nothing is missed, and nothing is read twice.
#[test]
fn a_follower_lists_at_a_watermark_and_follows_the_changes_after_it() {
    use meridian_changes::feed::Follower;
    let (url, _store) = store_at("own_feed_follow");
    let mut record = client(&url);
    seed(&mut record, "bor", 1, 0, 4).unwrap();
    seed(&mut record, "lake", 1, 0, 4).unwrap();
    assignment::seed(&mut record, &item("bor", "P0"), 0, 0, 3).unwrap();
    let mut follower = Follower::list(&mut record, "bor", None).unwrap();
    assert_eq!(follower.watermark() as i64, last_change(&mut record));
    assert_eq!(follower.items().len(), 1);
    assert_eq!(
        follower.follow(&mut record).unwrap(),
        meridian_changes::feed::Followed {
            read: 0,
            relisted: false
        }
    );

    // Another store's change: followed past, the map kept.
    assignment::seed(&mut record, &item("lake", "coinbase-1:daily"), 0, 0, 3).unwrap();
    let followed = follower.follow(&mut record).unwrap();
    assert_eq!((followed.read, followed.relisted), (1, false));
    assert_eq!(follower.watermark() as i64, last_change(&mut record));
    assert_eq!(follower.items().len(), 1);

    // Its own store's: listed again, the new item's token with it.
    assignment::seed(&mut record, &item("bor", "P1"), 0, 0, 9).unwrap();
    let followed = follower.follow(&mut record).unwrap();
    assert_eq!((followed.read, followed.relisted), (1, true));
    assert_eq!(follower.watermark() as i64, last_change(&mut record));
    let held: Vec<(String, u64)> = follower
        .items()
        .iter()
        .map(|held| (held.item.clone(), held.assigned.token.epoch))
        .collect();
    assert_eq!(held, vec![("P0".to_string(), 4), ("P1".to_string(), 9)]);

    // The changes themselves, after a watermark, in order and bounded.
    let after = meridian_changes::feed::changes_after(&mut record, 0, 2).unwrap();
    assert_eq!(after.len(), 2);
    assert!(after[0].sequence < after[1].sequence, "{after:?}");
    assert_eq!(after[0].sequence, 1);
}
