//! A going writer after the count of writer groups is lowered: known gaps
//! until the record refuses a lowering while a going group holds an item
//! (M2 4.3 step 8). Neither needs a split.

use super::held_split::{all, migrated, owned, recorded};
use super::*;
use meridian_lake::spread::Spread;

/// Two lake databases, the groups lowered `was` to `is`: the writer of the
/// last group, kept alive, writes an item before and after its new owner,
/// group `to`, does. Every writing of the new owner's is taken, and none of
/// the going writer's once the new owner has written.
fn going(tag: &str, (was, is): (u32, u32), to: u32) {
    clocked();
    let urls = databases(2);
    let record = recorded(tag, &urls, was);
    let first = all(&urls, was, &record);
    let old = &first[was as usize - 1].lake;
    let row = |dataset: &str, key: &str| vec![trade(dataset, key, "BTC-USD", 10)];
    // The new owner holds an item of its own, as any group does.
    let mine = owned("goingmine", &[(was, to), (is, to)]);
    first[to as usize]
        .lake
        .record(&mine, row(&mine, "o0"), 900)
        .unwrap();
    let item = owned("going", &[(was, was - 1), (is, to)]);
    old.record(&item, row(&item, "t0"), 1_000).unwrap();
    migrated(&record, &urls, is);
    let left = all(&urls, is, &record);
    let new = &left[to as usize].lake;
    let wrote = |by: &Spread, key: &str, at| {
        by.record(&item, row(&item, key), at)
            .map(|done| done.recorded)
    };
    let owns = wrote(new, "new-1", 3_000);
    let late = wrote(old, "late", 4_000);
    let goes_on = wrote(new, "new-2", 5_000);
    let read = latest_keys(new, &item, "BTC-USD");
    assert!(
        owns.is_ok() && late.is_err() && goes_on.is_ok(),
        "the new owner's {owns:?} and {goes_on:?}, the going writer's {late:?} between them, \
         read as {read:?}"
    );
}

#[test]
#[ignore = "a known gap until rows part 6: with several databases a going writer commits beside its item's new owner"]
fn a_going_writer_commits_nothing_after_its_items_new_owner_has() {
    going("lake-going21", (2, 1), 0);
}

#[test]
#[ignore = "a known gap until rows part 6: with several databases an item's new owner is refused while a going writer goes on"]
fn an_items_new_owner_of_another_database_writes_it_in_place_of_a_going_writer() {
    going("lake-going32", (3, 2), 1);
}
