//! The owner map read from the record and its tail (M5 5.1; M2 2.3; v32
//! item 3): every item with the record's token, a page cut between two
//! changes or, by a cursor, inside one, an account looked up and never listed, and a change published
//! once it commits.

use super::assignment::item;
use super::ownership::{client, raise, seed, take};
use super::*;
use meridian_bus::sender::{Class, Sender, Verified};
use meridian_changes::assignment::{self, Change, Moved, Mover};
use meridian_changes::owner_map::{
    read, read_as, After, Alone, Asked, NotRead, Page, Position, ENTRIES_MOST, HEADROOM,
};
use meridian_changes::scratch::answered_here;
use meridian_changes::token::Token;
use meridian_config::owner_map::{answered, changed_subject, spawn_tail, Whose};
use meridian_config::shared::Shared;
use meridian_domain::v1::{
    DatasetEntitlement, OwnerMapChangedEvent, OwnerMapEntry, OwnerMapEntryState, ReadOwnerMapReply,
    ReadOwnerMapRequest, StoreShape,
};
use meridian_pb::v1::{Catalogue, DatasetDeclaration};
use prost::Message;
use std::time::{Duration, Instant};

#[path = "owner_map_reader.rs"]
mod reader;

/// The book at two writer groups, P0 and P1 in group 0 and P2 in group 1,
/// and the lake at one, with its control partition and two datasets, one
/// split in two; every seed passed, on the control database the record's
/// generation was raised for.
pub(super) fn mapped(tag: &str) -> (Scratch, PostgresStore, postgres::Client) {
    let (url, store) = store_at(tag);
    let mut record = client(&url);
    seed(&mut record, "bor", 2, 0, 4).unwrap();
    seed(&mut record, "bor", 2, 1, 9).unwrap();
    seed(&mut record, "lake", 1, 0, 2).unwrap();
    for (name, group, epoch) in [("P0", 0, 3), ("P1", 0, 6), ("P2", 1, 5)] {
        assignment::seed(&mut record, &item("bor", name), group, group, epoch).unwrap();
    }
    for name in [
        "control",
        "feed-1:daily/0000-7fff",
        "feed-1:daily/8000-ffff",
        "feed-1:minute",
    ] {
        assignment::seed(&mut record, &item("lake", name), 0, 0, 1).unwrap();
    }
    for store in ["bor", "lake"] {
        meridian_changes::seat::pass_seed(&mut record, store).unwrap();
    }
    answered_here(&mut record);
    (url, store, record)
}

fn all() -> Asked {
    Asked {
        stores: vec!["bor".into(), "lake".into()],
        ..Default::default()
    }
}

/// The items `reply` tells, in its order.
fn named(reply: &ReadOwnerMapReply) -> Vec<String> {
    reply.entries.iter().map(|e| e.item.clone()).collect()
}

fn items(page: &Page) -> Vec<&str> {
    let mut names: Vec<&str> = page.entries.iter().map(|e| e.item.as_str()).collect();
    names.sort();
    names
}

/// A read as one of the deployment's own components asks it.
fn asks(store: &PostgresStore, request: ReadOwnerMapRequest) -> Result<Vec<OwnerMapEntry>, String> {
    answered(store, &Verified::Here, &request, 1024 * 1024).map(|reply| reply.entries)
}

fn intent(record: &mut postgres::Client, name: &str, to: (u32, u32)) -> Change {
    Change::Intent {
        read: assignment::now(record, &item("bor", name))
            .unwrap()
            .unwrap(),
        to,
        why: "moved by the operator".into(),
    }
}

/// Group 0's seat of the book taken by `holder` from the epoch it read.
fn mover(record: &mut postgres::Client, holder: &str, held: (Option<&str>, i64)) -> Mover {
    let (generation, epoch) = take(record, "bor", 0, 2, held, holder).unwrap();
    Mover {
        holder: holder.into(),
        seat: Token {
            generation: generation as u32,
            epoch: epoch as u64,
        },
    }
}

/// M5 5.1, M2 2.3: every item, its owner and its readers' segment, its state
/// and the token the record computes, the greater of the item's epoch and
/// its group's seat's; with each store's shape.
#[test]
fn the_map_lists_every_item_with_the_records_token_and_its_shape() {
    let (_url, store, mut record) = mapped("map_lists");
    let page = read(&mut record, None, &all()).unwrap();
    assert_eq!(page.entries.len(), 7);
    assert_eq!(
        page.shapes,
        vec![
            StoreShape {
                store: "bor".into(),
                shape_number: 1
            },
            StoreShape {
                store: "lake".into(),
                shape_number: 1
            },
        ]
    );
    for entry in &page.entries {
        let held = assignment::now(&mut record, &item(&entry.store, &entry.item))
            .unwrap()
            .unwrap();
        assert_eq!(
            (entry.generation, entry.epoch),
            (held.token.generation, held.token.epoch),
            "{entry:?}"
        );
        assert_eq!(entry.owner_segment, format!("g{}", held.writer_group));
        assert_eq!(entry.read_segment, format!("r{}", held.writer_group));
        assert_eq!(entry.state, OwnerMapEntryState::Open as i32);
        assert!(entry.target_owner_segment.is_empty());
    }
    let epoch = |name: &str| page.entries.iter().find(|e| e.item == name).unwrap().epoch;
    assert_eq!((epoch("P0"), epoch("P1"), epoch("P2")), (4, 6, 9));
    // One item alone, whenever it last changed.
    let alone = asks(
        &store,
        ReadOwnerMapRequest {
            after_map_position: page.position.sequence,
            store: "bor".into(),
            item: "P2".into(),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(alone.len(), 1);
    assert_eq!((alone[0].item.as_str(), alone[0].epoch), ("P2", 9));
}

/// The lake's items narrowed to the datasets asked, their ranges with them,
/// before the page is counted.
#[test]
fn a_listing_holds_only_the_stores_and_datasets_asked() {
    let (_url, _store, mut record) = mapped("map_narrowed");
    let narrowed = Asked {
        stores: vec!["lake".into()],
        datasets: Some(vec!["control".into(), "feed-1:daily".into()]),
        ..Default::default()
    };
    let page = read(&mut record, None, &narrowed).unwrap();
    assert_eq!(
        items(&page),
        [
            "control",
            "feed-1:daily/0000-7fff",
            "feed-1:daily/8000-ffff"
        ]
    );
    assert_eq!(page.shapes.len(), 1);
}

/// Read after a position, the map answers what a take, a move and a raise
/// touched since, and nothing else; with nothing new, no entry.
#[test]
fn changes_after_a_position_are_the_items_a_take_a_move_and_a_raise_touched() {
    let (url, _store, mut record) = mapped("map_after");
    let from = read(&mut record, None, &all()).unwrap().position;
    let none = read(&mut record, Some(from), &all()).unwrap();
    assert_eq!((none.entries.len(), none.position), (0, from));

    let mover = mover(&mut record, "bor-0", (None, 4));
    let taken = read(&mut record, Some(from), &all()).unwrap();
    assert_eq!(
        items(&taken),
        ["P0", "P1"],
        "a take moves its group's tokens"
    );
    assert!(taken.entries.iter().all(|e| e.epoch == mover.seat.epoch));

    let open = || postgres::Client::connect(&url, postgres::NoTls).map_err(|e| e.to_string());
    let p1 = item("bor", "P1");
    let intended = intent(&mut record, "P1", (1, 1));
    assignment::set(&open, &p1, &intended, &mover).unwrap();
    let moving = read(&mut record, Some(taken.position), &all()).unwrap();
    assert_eq!(items(&moving), ["P1"]);
    assert_eq!(moving.entries[0].state, OwnerMapEntryState::Moving as i32);
    assert_eq!(moving.entries[0].owner_segment, "g0");
    assert_eq!(moving.entries[0].target_owner_segment, "g1");

    let switch = Change::Switch {
        read: assignment::now(&mut record, &p1).unwrap().unwrap(),
        kind: Moved::Partition,
    };
    assignment::set(&open, &p1, &switch, &mover).unwrap();
    let moved = read(&mut record, Some(moving.position), &all()).unwrap();
    assert_eq!(items(&moved), ["P1"]);
    assert_eq!(moved.entries[0].owner_segment, "g1");
    assert_eq!(moved.entries[0].state, OwnerMapEntryState::Open as i32);
    assert!(moved.entries[0].target_owner_segment.is_empty());

    let generation = raise(&mut record, "restore", Some("r-1"), 100).unwrap();
    let raised = read(&mut record, Some(moved.position), &all()).unwrap();
    assert_eq!(raised.entries.len(), 7, "a raise moves every token");
    assert!(raised
        .entries
        .iter()
        .all(|e| e.generation == generation as u32));
}

/// A page is cut between two changes and never inside one, and the next
/// read goes on after it: read to the end, every item once.
#[test]
fn a_page_is_cut_between_two_changes_and_the_next_read_goes_on() {
    let (_url, _store, mut record) = mapped("map_paged");
    let mut page = |after: i64, most: i32| -> Vec<(String, i64, i64)> {
        record
            .query(
                "SELECT item, changed_at, items
                   FROM ownership_generation g,
                        ownership_map_items($1, g.generation, ARRAY['bor'], NULL, NULL, NULL,
                                            $2, 100)",
                &[&after, &most],
            )
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2)))
            .collect()
    };
    let first = page(0, 1);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].2, 3, "how many there are, beside the page");
    let mut seen = Vec::new();
    let mut after = 0;
    loop {
        let held = page(after, 2);
        let Some(last) = held.last() else { break };
        after = last.1;
        seen.extend(held.into_iter().map(|(name, _, _)| name));
    }
    seen.sort();
    assert_eq!(seen, ["P0", "P1", "P2"]);
}

/// The fact the CTO's ruling of 2026-12-23 inferred: a take of a group is
/// one change of the record for all its items, so they share one position
/// and are answered together, whatever the page.
#[test]
fn a_take_of_a_group_is_one_change_for_all_its_items() {
    let (_url, _store, mut record) = mapped("map_together");
    let held = read(&mut record, None, &all()).unwrap().position;
    let from = super::assignment::last_change(&mut record);
    take(&mut record, "bor", 0, 2, (None, 4), "bor-0").unwrap();
    let changes = super::assignment::changed_after(&mut record, from);
    assert_eq!(changes.len(), 1, "{changes:?}");
    assert_eq!(changes[0].0, "seat:bor/0");
    let page = read(&mut record, Some(held), &all()).unwrap();
    assert_eq!(items(&page), ["P0", "P1"]);
    for entry in &page.entries {
        assert_eq!(entry.map_position, from as u64 + 1);
    }
    let together = record
        .query(
            "SELECT item FROM ownership_generation g,
                    ownership_map_items($1, g.generation, ARRAY['bor'], NULL, NULL, NULL, 1, 100)",
            &[&from],
        )
        .unwrap();
    assert_eq!(together.len(), 2, "past a page of one, and never cut");
}

/// The bytes one entry of the book takes in an answer, and some: not two.
const ONE_ENTRY: usize = 45;

/// The request that reads on after `reply`: its position, its generation and
/// its cursor, each named back.
fn on_after(reply: &ReadOwnerMapReply) -> ReadOwnerMapRequest {
    ReadOwnerMapRequest {
        after_map_position: reply.map_position,
        after_generation: reply.generation,
        cursor: reply.next_cursor.clone(),
        ..Default::default()
    }
}

/// A listing past one answer is read on by the position and the generation
/// each answer gives: every item once, to an answer that holds none, which
/// says its generation as every other does.
#[test]
fn a_listing_past_one_answer_is_read_on_by_its_position_and_generation() {
    let (_url, store, _record) = mapped("map_read_on");
    let listing = |request: &ReadOwnerMapRequest| {
        answered(&store, &Verified::Here, request, HEADROOM + 2 * ONE_ENTRY).unwrap()
    };
    let (mut request, mut seen, mut answers) = (ReadOwnerMapRequest::default(), Vec::new(), 0);
    let last = loop {
        let reply = listing(&request);
        assert!(reply.generation > 0, "{reply:?}");
        answers += 1;
        if reply.entries.is_empty() || answers > 9 {
            break reply;
        }
        assert!(reply.entries.len() < 7, "cut to what one answer holds");
        request = on_after(&reply);
        seen.extend(reply.entries.into_iter().map(|entry| entry.item));
    };
    assert!(answers > 2, "two answers of entries or more");
    seen.sort();
    assert_eq!(
        seen,
        [
            "P0",
            "P1",
            "P2",
            "control",
            "feed-1:daily/0000-7fff",
            "feed-1:daily/8000-ffff",
            "feed-1:minute"
        ]
    );
    // Told nothing new by its position and generation, both as named.
    assert_eq!(on_after(&last), request);
    assert!(last.shapes.is_empty());
}

/// A generation only rises, so one named above the record's own shows a
/// record left behind: unavailable, naming both, and never its older map.
#[test]
fn a_generation_named_above_the_records_is_unavailable() {
    let (_url, store, _record) = mapped("map_left_behind");
    let ask =
        |request: &ReadOwnerMapRequest| answered(&store, &Verified::Here, request, 1024 * 1024);
    let held = ask(&ReadOwnerMapRequest::default()).unwrap();
    let above = ReadOwnerMapRequest {
        after_generation: held.generation + 1,
        ..on_after(&held)
    };
    let refused = ask(&above).map(|reply| reply.entries.len()).unwrap_err();
    assert!(refused.contains("unavailable"), "{refused}");
    for named in [
        format!("generation {}", held.generation + 1),
        format!("own, {}", held.generation),
    ] {
        assert!(refused.contains(&named), "{named}: {refused}");
    }
}

/// A sequence of 0 names no position, whatever generation is beside it: a
/// record that has shown no change yet is not at the asker's position, and
/// a store whose seed has not passed is refused, never "nothing new".
#[test]
fn a_named_sequence_of_0_is_none_named() {
    let (url, store) = store_at("map_from_0");
    let mut record = client(&url);
    answered_here(&mut record);
    let row = record
        .query_one(
            "SELECT sequence, generation FROM ownership_map_position()",
            &[],
        )
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 0, "nothing shown yet");
    let request = ReadOwnerMapRequest {
        after_generation: row.get::<_, i32>(1) as u32,
        ..Default::default()
    };
    let refused = answered(&store, &Verified::Here, &request, 1024 * 1024)
        .map(|reply| reply.entries.len())
        .unwrap_err();
    assert!(refused.contains("seed"), "{refused}");
}

/// A take that touched more than an answer carries, read across answers by
/// the contract's cursor: each item once, complete no further than it was
/// read on from until the last of them, and every one with the shapes.
#[test]
fn a_take_past_the_payload_is_read_across_answers() {
    let (_url, store, mut record) = mapped("map_across");
    let ask = |request: &ReadOwnerMapRequest, most| {
        answered(&store, &Verified::Here, request, HEADROOM + most).unwrap()
    };
    let held = ask(&ReadOwnerMapRequest::default(), 1024);
    take(&mut record, "bor", 0, 2, (None, 4), "bor-0").unwrap();
    let first = ask(&on_after(&held), ONE_ENTRY);
    assert_eq!(named(&first), ["P0"]);
    assert_eq!(first.map_position, held.map_position, "no position whole");
    assert!(!first.next_cursor.is_empty());
    let last = ask(&on_after(&first), ONE_ENTRY);
    assert_eq!(named(&last), ["P1"]);
    assert_eq!(last.map_position, held.map_position + 1);
    assert_eq!(last.next_cursor, "", "it stops at the end of a position");
    assert_eq!((first.shapes.len(), last.shapes.len()), (2, 2));
    let nothing = ask(&on_after(&last), ONE_ENTRY);
    assert!(nothing.entries.is_empty() && nothing.next_cursor.is_empty());
}

/// A listing from the first entry whose first change is past one answer
/// names position 0 back with its cursor, and is read on to its end.
#[test]
fn a_first_change_past_the_payload_is_read_on_from_position_0() {
    let (_url, store, mut record) = mapped("map_across_0");
    raise(&mut record, "restore", Some("r-1"), 200).unwrap();
    let (mut request, mut seen) = (ReadOwnerMapRequest::default(), Vec::new());
    for answer in 0..9 {
        let reply = answered(&store, &Verified::Here, &request, HEADROOM + 100).unwrap();
        if reply.entries.is_empty() {
            break;
        }
        assert_eq!(reply.map_position == 0, !reply.next_cursor.is_empty());
        assert!(
            answer > 0 || reply.map_position == 0,
            "cut inside the raise"
        );
        seen.extend(named(&reply));
        request = on_after(&reply);
    }
    // In the order of their bytes, whatever the database's collation.
    assert_eq!(
        seen,
        [
            "P0",
            "P1",
            "P2",
            "control",
            "feed-1:daily/0000-7fff",
            "feed-1:daily/8000-ffff",
            "feed-1:minute"
        ]
    );
}

/// One change's entries are told in the order of their bytes, which is the
/// cursor's, whatever the database's collation: none is told twice, and none
/// skipped.
#[test]
fn a_change_is_read_across_answers_in_the_order_of_its_items_bytes() {
    let (_url, store, mut record) = mapped("map_across_bytes");
    let mut names = ["b:x", "B:x", "a-b:x", "ab:x", "a:x", "A:x", "a_b:x"];
    for name in names {
        assignment::seed(&mut record, &item("lake", name), 0, 0, 1).unwrap();
    }
    let ask = |request: &ReadOwnerMapRequest, most| {
        answered(&store, &Verified::Here, request, HEADROOM + most).unwrap()
    };
    let mut request = on_after(&ask(&ReadOwnerMapRequest::default(), 4096));
    take(&mut record, "lake", 0, 1, (None, 2), "lake-0").unwrap();
    let mut seen = Vec::new();
    for _ in 0..20 {
        let reply = ask(&request, 70);
        if reply.entries.is_empty() {
            break;
        }
        seen.extend(named(&reply));
        request = on_after(&reply);
    }
    seen.retain(|item| item.ends_with(":x"));
    names.sort();
    assert_eq!(seen, names);
}

/// The map as `asked`, read on `after`.
fn on(record: &mut postgres::Client, after: After, asked: Asked) -> Page {
    let by = Default::default();
    read_as(
        record,
        by,
        Some(after),
        |unread: NotRead| unread,
        |_| Ok(asked),
    )
    .unwrap()
}

/// What changes between two answers inside one change is told at its new
/// position, and hides nothing: neither the last entry told, gone from the
/// change, nor a page of [`ENTRIES_MOST`] entries told already, with none of
/// the change's left.
#[test]
fn a_change_between_two_answers_inside_one_is_read_and_skips_nothing() {
    let (_url, _store, mut record) = mapped("map_across_changed");
    let names: Vec<String> = (0..ENTRIES_MOST + 20)
        .map(|at| format!("f:{at:05}"))
        .collect();
    for name in &names {
        assignment::seed(&mut record, &item("lake", name), 0, 0, 1).unwrap();
    }
    let lake = |bytes_most| Asked {
        stores: vec!["lake".into()],
        datasets: Some(names.clone()),
        bytes_most,
        ..Default::default()
    };
    let held = read(&mut record, None, &lake(1024 * 1024)).unwrap();
    take(&mut record, "lake", 0, 1, (None, 2), "lake-0").unwrap();
    let whole = on(&mut record, held.position.into(), lake(usize::MAX));
    assert_eq!(whole.entries.len(), names.len());
    let bytes = |entries: &[OwnerMapEntry]| {
        ReadOwnerMapReply {
            entries: entries.to_vec(),
            ..Default::default()
        }
        .encoded_len()
    };
    let but_one = names.len() - 1;
    let first = on(
        &mut record,
        held.position.into(),
        lake(bytes(&whole.entries[..but_one])),
    );
    assert_eq!(first.entries.len(), but_one);
    let inside = first.inside.clone().unwrap();
    assert_eq!(inside.item, names[but_one - 1]);

    // The last told and the one not told, each changed since.
    for name in &names[but_one - 1..] {
        record
            .batch_execute(&format!(
                "BEGIN;
                 UPDATE ownership_change_head SET last_sequence = last_sequence + 1;
                 INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
                 SELECT h.last_sequence, clock_timestamp(), 'assignment:lake/{name}', NULL,
                        'changed', session_user, 'changed'
                   FROM ownership_change_head h;
                 COMMIT;"
            ))
            .unwrap();
    }
    // Another store's, past them all: the last answer is complete to it.
    take(&mut record, "bor", 0, 2, (None, 4), "bor-0").unwrap();
    let book = Asked {
        stores: vec!["bor".into()],
        ..Default::default()
    };
    let newest = read(&mut record, None, &book).unwrap().position;
    let after = After {
        position: first.position,
        inside: Some(inside),
    };
    let rest = on(&mut record, after, lake(1024 * 1024));
    assert_eq!(items(&rest), names[but_one - 1..]);
    assert_eq!(rest.inside, None);
    assert_eq!(rest.position, newest, "nothing told already counts as left");
}

/// A cursor is good with the position and the generation of its answer
/// alone: with another position, or not one at all, it is refused by its
/// field; of another generation, the map is answered whole; and past the
/// record's newest change, the record was left behind, unavailable.
#[test]
fn a_cursor_that_is_not_the_answers_own_is_refused_or_answered_whole() {
    let (_url, store, mut record) = mapped("map_cursor");
    let ask = |request: &ReadOwnerMapRequest, most| {
        answered(&store, &Verified::Here, request, HEADROOM + most)
    };
    let held = ask(&ReadOwnerMapRequest::default(), 1024).unwrap();
    take(&mut record, "bor", 0, 2, (None, 4), "bor-0").unwrap();
    let first = ask(&on_after(&held), ONE_ENTRY).unwrap();
    let cut = on_after(&first);
    let refused = |request: ReadOwnerMapRequest, status: &str| {
        let refused = ask(&request, 1024)
            .map(|reply| named(&reply))
            .expect_err(status);
        assert!(refused.contains(status), "{refused}");
        refused
    };
    let (sequence, generation) = (cut.after_map_position, cut.after_generation);
    for cursor in [
        "nothing".to_string(),
        format!("{sequence}:{generation}:x:bor:P0"),
        format!("{sequence}:{generation}:{sequence}:bor:P0"),
        format!("{}\0", cut.cursor),
    ] {
        let not_one = ReadOwnerMapRequest {
            cursor,
            ..cut.clone()
        };
        assert!(refused(not_one, "invalid-argument").contains("not a cursor"));
    }
    let moved = ReadOwnerMapRequest {
        after_map_position: sequence - 1,
        ..cut.clone()
    };
    assert!(refused(moved, "invalid-argument").contains("another position"));
    let past = ReadOwnerMapRequest {
        cursor: format!("{sequence}:{generation}:{}:bor:P0", sequence + 9),
        ..cut.clone()
    };
    let past = refused(past, "unavailable");
    assert!(
        past.contains(&format!("position {}", sequence + 9)),
        "{past}"
    );

    // Of another generation than the one named beside it, and than the
    // record's own.
    let other = ReadOwnerMapRequest {
        after_generation: generation - 1,
        ..cut.clone()
    };
    assert_eq!(ask(&other, 1024).unwrap().entries.len(), 7);
    raise(&mut record, "restore", Some("r-1"), 200).unwrap();
    let whole = ask(&cut, 1024).unwrap();
    assert_eq!(whole.entries.len(), 7);
    assert!(whole.generation > generation);
    // Whole, and cut inside its first change: from 0, not the position named.
    assert_eq!(ask(&cut, 100).unwrap().map_position, 0);
}

/// M5 5.1 (2026-12-21): an account's row is looked up only when it is asked
/// for, answered as its partition's entry; no listing names an account, and
/// one never placed has no entry.
#[test]
fn an_account_is_looked_up_and_never_listed() {
    let (_url, store, mut record) = mapped("map_account");
    let from = read(&mut record, None, &all()).unwrap().position;
    meridian_changes::account::place(&mut record, "ACC-1", "P2").unwrap();
    let of = |account: &str| {
        asks(
            &store,
            ReadOwnerMapRequest {
                store: "bor".into(),
                account_id: account.into(),
                ..Default::default()
            },
        )
        .unwrap()
    };
    let held = of("ACC-1");
    assert_eq!(held.len(), 1);
    assert_eq!(
        (held[0].item.as_str(), held[0].owner_segment.as_str()),
        ("P2", "g1")
    );
    assert!(
        !format!("{held:?}").contains("ACC-1"),
        "the partition alone"
    );
    assert!(of("ACC-2").is_empty());
    let after = read(&mut record, Some(from), &all()).unwrap();
    assert!(after.entries.is_empty(), "a placement is on no listing");
}

/// A store whose seed has not passed has not every item in the record: it
/// is unavailable, never listed short.
#[test]
fn a_store_whose_seed_has_not_passed_is_unavailable() {
    let (url, store) = store_at("map_unseeded");
    let mut record = client(&url);
    answered_here(&mut record);
    let nothing = read(&mut record, None, &all()).unwrap_err();
    assert_eq!(nothing, NotRead::NotSeeded("bor".into()));
    // Seeded, and its seed not passed: `seed` passes it, so its own call.
    record
        .execute("SELECT ownership_seed_seat('lake', 1, 0, 2::bigint)", &[])
        .unwrap();
    assignment::seed(&mut record, &item("lake", "control"), 0, 0, 2).unwrap();
    let refused = asks(
        &store,
        ReadOwnerMapRequest {
            store: "lake".into(),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(refused.contains("unavailable"), "{refused}");
    assert!(
        refused.contains("seed for lake has not passed"),
        "{refused}"
    );
}

/// A member that stands by answers from the record each time: once its
/// connections are lost it is UNAVAILABLE inside its asker's deadline,
/// though it answered a moment before, and answers again when they are back.
#[test]
fn a_standby_whose_database_is_lost_answers_unavailable_and_never_what_it_remembers() {
    let (url, _writer, mut record) = mapped("map_standby");
    let role = super::ownership::ExecuteOnly::on(&url, &schema_of(&mut record));
    let login = role.name.clone();
    record
        .batch_execute(&format!("ALTER ROLE {login} PASSWORD 'standby-test'"))
        .unwrap();
    let (scheme, rest) = url.split_once("://").unwrap();
    let (_, place) = rest.split_once('@').unwrap();
    let standby =
        PostgresStore::connect(&format!("{scheme}://{login}:standby-test@{place}"), 2).unwrap();
    let listing = ReadOwnerMapRequest::default;
    assert_eq!(asks(&standby, listing()).unwrap().len(), 7);

    record
        .batch_execute(&format!("ALTER ROLE {login} NOLOGIN"))
        .unwrap();
    record
        .query(
            "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE usename = $1",
            &[&login],
        )
        .unwrap();
    let asked_at = Instant::now();
    let refused = asks(&standby, listing()).unwrap_err();
    assert!(asked_at.elapsed() < Duration::from_secs(5), "{refused}");
    assert!(refused.contains("unavailable"), "{refused}");
    assert!(
        refused.contains(meridian_changes::seat::CONTROL_SILENT),
        "{refused}"
    );

    record
        .batch_execute(&format!("ALTER ROLE {login} LOGIN"))
        .unwrap();
    let started = Instant::now();
    while asks(&standby, listing()).is_err() {
        assert!(started.elapsed() < Duration::from_secs(20), "never back");
    }
}

fn schema_of(record: &mut postgres::Client) -> String {
    record
        .query_one("SELECT current_schema()::text", &[])
        .unwrap()
        .get(0)
}

fn bus() -> Arc<meridian_bus::Bus> {
    Arc::new(meridian_bus::Bus::single(
        "conductor-1",
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ))
}

fn told(subscription: &mut meridian_bus::Subscription, bound: Duration) -> Option<OwnerMapEntry> {
    let deadline = Instant::now() + bound;
    loop {
        if let Some(delivery) = subscription.try_recv() {
            return OwnerMapChangedEvent::decode(delivery.envelope.payload.as_slice())
                .expect("an OwnerMapChangedEvent")
                .entry;
        }
        if Instant::now() >= deadline {
            return None;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The tail of `url`'s map on `bus`, once it is known to follow: raises are
/// made until one is heard.
fn following(
    url: &Scratch,
    bus: &Arc<meridian_bus::Bus>,
    record: &mut postgres::Client,
) -> meridian_bus::Subscription {
    let subject = changed_subject(&OwnerMapEntry {
        store: "bor".into(),
        item: "P0".into(),
        ..Default::default()
    })
    .unwrap();
    let mut heard = bus.subscribe_every(&subject);
    spawn_tail(url.to_string(), Arc::clone(bus));
    let started = Instant::now();
    for restore in 100.. {
        raise(
            record,
            "restore",
            Some(&format!("start-{restore}")),
            restore,
        )
        .unwrap();
        if told(&mut heard, Duration::from_millis(500)).is_some() {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "nothing was told"
        );
    }
    while told(&mut heard, Duration::from_millis(500)).is_some() {}
    heard
}

/// M5 5.1: an entry is published after its change commits, never before,
/// and once.
#[test]
fn a_change_is_published_after_its_commit_and_never_before() {
    let (url, _store, mut record) = mapped("map_tail");
    let bus = bus();
    let mut heard = following(&url, &bus, &mut record);
    let mut tx = record.transaction().unwrap();
    let taken: i64 = tx
        .query_one(
            "SELECT epoch FROM ownership_take_seat('bor', 0, 2, NULL, 4, 'bor-0', 'a lapse')",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(
        told(&mut heard, Duration::from_millis(1500)),
        None,
        "told before it committed"
    );
    tx.commit().unwrap();
    let mut entries: Vec<OwnerMapEntry> = (0..2)
        .map(|_| told(&mut heard, Duration::from_secs(10)).expect("told once it committed"))
        .collect();
    entries.sort_by(|a, b| a.item.cmp(&b.item));
    assert_eq!(
        (entries[0].item.as_str(), entries[1].item.as_str()),
        ("P0", "P1")
    );
    assert!(entries.iter().all(|e| e.epoch == taken as u64));
    assert_eq!(told(&mut heard, Duration::from_millis(500)), None, "once");
}

/// A gap in the tail: an asker that missed an event reads after the position
/// its last read was complete to, and is given what it missed. What it heard
/// since does not move that position: it says nothing of what came between.
#[test]
fn a_gap_in_the_tail_is_caught_up_by_the_read() {
    let (url, _store, mut record) = mapped("map_gap");
    let bus = bus();
    let mut heard = following(&url, &bus, &mut record);
    let complete_to = read(&mut record, None, &all()).unwrap().position;
    take(&mut record, "bor", 0, 2, (None, 4), "bor-0").unwrap();
    // Missed: heard by nobody.
    while told(&mut heard, Duration::from_millis(1000)).is_some() {}
    take(&mut record, "bor", 1, 2, (None, 9), "bor-1").unwrap();
    let next = told(&mut heard, Duration::from_secs(10)).unwrap();
    assert_eq!(next.item, "P2");
    let past_it = Position {
        sequence: next.map_position,
        ..complete_to
    };
    let after_it = read(&mut record, Some(past_it), &all()).unwrap();
    assert!(
        after_it.entries.is_empty(),
        "past the gap, nothing shows it"
    );
    let caught_up = read(&mut record, Some(complete_to), &all()).unwrap();
    assert_eq!(items(&caught_up), ["P0", "P1", "P2"]);
}

/// A publisher that dies between a change's commit and its event: the next
/// one starts at the record's newest change and never tells it, and the
/// read holds it.
#[test]
fn a_change_whose_publisher_died_is_never_told_and_is_read() {
    let (url, _store, mut record) = mapped("map_died");
    let complete_to = read(&mut record, None, &all()).unwrap().position;
    // Committed with no publisher left to tell it.
    take(&mut record, "bor", 1, 2, (None, 9), "bor-1").unwrap();
    let bus = bus();
    let mut heard = bus.subscribe_every("platform.config.bor.event.owner-map-changed");
    spawn_tail(url.to_string(), Arc::clone(&bus));
    assert_eq!(told(&mut heard, Duration::from_secs(3)), None);
    let page = read(&mut record, Some(complete_to), &all()).unwrap();
    assert_eq!(items(&page), ["P2"]);
}

/// One listing at the size v32's target names, 1,608 ranges: one page, and
/// its bytes and time printed for the record. The bound asserted is the
/// default request deadline, never the figure.
#[test]
fn one_listing_of_1608_ranges_is_one_answer_inside_the_deadline() {
    let (_url, store, mut record) = mapped("map_size");
    for at in 0..1601 {
        let name = format!("vendor-feed-{:02}:minute-bars-{:03}", at % 16, at);
        assignment::seed(&mut record, &item("lake", &name), 0, 0, 1).unwrap();
    }
    let timed = |after: Option<Position>| {
        let mut took: Vec<Duration> = Vec::new();
        let mut reply = None;
        for _ in 0..20 {
            let started = Instant::now();
            let asked = Asked {
                stores: vec!["bor".into(), "lake".into()],
                ..Default::default()
            };
            let page = store.owner_map(Default::default(), after.map(After::from), BOUND, &|_| {
                Ok(asked.clone())
            });
            reply = Some(page.unwrap());
            took.push(started.elapsed());
        }
        took.sort();
        (reply.unwrap(), took[10], took[19])
    };
    let (page, median, most) = timed(None);
    let reply = ReadOwnerMapReply {
        entries: page.entries,
        map_position: page.position.sequence,
        generation: page.position.generation,
        shapes: page.shapes,
        ..Default::default()
    };
    assert_eq!(reply.entries.len(), 1608);
    eprintln!(
        "owner map: {} entries, {} bytes, median {median:?}, most {most:?}",
        reply.entries.len(),
        reply.encoded_len()
    );
    assert!(most < meridian_bus::constants::REQUEST_DEADLINE_DEFAULT_SECONDS);
    let (nothing, median, most) = timed(Some(page.position));
    assert!(nothing.entries.is_empty());
    eprintln!("owner map, nothing new: median {median:?}, most {most:?}");
}

pub(super) fn plugin(name: &str) -> Verified {
    Verified::Sender(Sender {
        name: name.into(),
        class: Class::Plugin,
    })
}

/// `feed-1`, which declares the two datasets the record of [`mapped`] holds,
/// and `signal-1`, entitled to neither.
fn feed_and_signal(store: &dyn Store) {
    for (instance, role) in [("feed-1", "data"), ("signal-1", "signal")] {
        store
            .record_plugin(&KnownPlugin {
                plugin_instance_id: instance.into(),
                roles: vec![role.into()],
                last_reported_at_ns: 0,
            })
            .unwrap();
    }
    let declared = |key: &str| DatasetDeclaration {
        key: key.into(),
        ..Default::default()
    };
    let catalogue = Catalogue {
        datasets: vec![declared("daily"), declared("minute")],
    };
    store.record_catalogue("feed-1", &catalogue, 0).unwrap();
}

fn entitled(store: &dyn Store, allowed: bool) {
    store
        .set_dataset_entitlement(&DatasetEntitlement {
            dataset: "feed-1:minute".into(),
            instance_id: "signal-1".into(),
            allowed,
            ..Default::default()
        })
        .unwrap();
}

/// Five changes more in the record, for [`gone_back_and_raised`] to lose
/// some of.
fn changed_five_times(record: &mut postgres::Client) {
    for floor in 201..206 {
        raise(record, "restore", Some(&format!("r-{floor}")), floor).unwrap();
    }
}

/// The record gone back: its newest changes lost with a tail a failover did
/// not keep, or restored from before them, and its generation raised for
/// it, all in one commit, so that no reader sees the one without the other.
fn gone_back_and_raised(record: &mut postgres::Client, lost: i64) {
    let mut tx = record.transaction().unwrap();
    tx.batch_execute(&format!(
        "SET LOCAL session_replication_role = replica;
         UPDATE ownership_change_head SET last_sequence = last_sequence - {lost};
         DELETE FROM ownership_change c USING ownership_change_head h
          WHERE c.sequence > h.last_sequence;
         SET LOCAL session_replication_role = origin;
         SELECT ownership_raise_generation('restore', 'gone-back', g.generation, g.generation + 1000)
           FROM ownership_generation g;"
    ))
    .unwrap();
    tx.commit().unwrap();
}

/// A position past the record's newest change was answered by a record that
/// has since gone back: what it says of this one is nothing, so the map is
/// answered whole, never "nothing new" over a raise.
#[test]
fn a_position_past_the_records_newest_change_is_answered_the_whole_map() {
    let (_url, _store, mut record) = mapped("map_back");
    changed_five_times(&mut record);
    let held = read(&mut record, None, &all()).unwrap().position;
    gone_back_and_raised(&mut record, 4);
    let page = read(&mut record, Some(held), &all()).unwrap();
    assert!(
        page.position.sequence < held.sequence,
        "the record went back"
    );
    assert_eq!(page.entries.len(), 7, "every entry, the raise with it");
    assert!(page.entries.iter().all(|e| e.generation > 1000));
    let whole = read(&mut record, None, &all()).unwrap();
    assert_eq!(page, whole);
    let next = read(&mut record, Some(page.position), &all()).unwrap();
    assert!(next.entries.is_empty(), "read on as from any listing");
    // The raise itself lost and its number given out again: the sequence is
    // all that shows it.
    let ahead = Position {
        sequence: page.position.sequence + 1,
        ..page.position
    };
    assert_eq!(read(&mut record, Some(ahead), &all()).unwrap(), whole);
}

/// A record that went back and has caught up to the position asked after,
/// by its raise alone or by what followed it: the generation the position
/// was answered in says so, and the map is answered whole.
#[test]
fn a_position_of_another_generation_is_answered_the_whole_map() {
    for lost in [1, 2] {
        let (_url, _store, mut record) = mapped(&format!("map_caught_up_{lost}"));
        changed_five_times(&mut record);
        let held = read(&mut record, None, &all()).unwrap();
        gone_back_and_raised(&mut record, lost);
        if lost > 1 {
            take(&mut record, "bor", 0, 2, (None, 4), "bor-0").unwrap();
        }
        let page = read(&mut record, Some(held.position), &all()).unwrap();
        assert_eq!(page.position.sequence, held.position.sequence, "caught up");
        assert_eq!(
            page,
            read(&mut record, None, &all()).unwrap(),
            "{lost} lost"
        );
        let generation = page.position.generation;
        assert!(generation > held.position.generation);
        assert!(page.entries.iter().all(|e| e.generation == generation));
        let next = read(&mut record, Some(page.position), &all()).unwrap();
        assert!(next.entries.is_empty(), "read on as from any listing");
    }
}

/// A position named with no generation is no ground for "nothing new": the
/// map is answered whole, over a raise that took the number of the one
/// change lost too.
#[test]
fn a_request_that_names_no_generation_is_answered_the_whole_map() {
    let (_url, store, mut record) = mapped("map_unnamed_generation");
    changed_five_times(&mut record);
    let listing = |after: u64| {
        let request = ReadOwnerMapRequest {
            after_map_position: after,
            ..Default::default()
        };
        answered(&store, &Verified::Here, &request, 1024 * 1024).unwrap()
    };
    let held = listing(0).map_position;
    gone_back_and_raised(&mut record, 1);
    let unnamed: i64 = record
        .query_one(
            "SELECT count(*) FROM ownership_map_items($1, NULL, ARRAY['bor', 'lake'], NULL, NULL,
                                                      NULL, 100, 100)",
            &[&(held as i64)],
        )
        .unwrap()
        .get(0);
    assert_eq!(
        unnamed, 7,
        "the record itself holds an absent one to nothing"
    );
    let page = listing(held);
    assert_eq!(page.map_position, held, "caught up by the raise alone");
    assert_eq!(page.entries.len(), 7);
    assert!(page.entries.iter().all(|e| e.generation > 1000));
}

/// A position counts what an answer of the map can show: an account placed
/// or a shard's change leaves it where it was, so no asker reads for one.
#[test]
fn an_account_placed_or_a_shards_change_leaves_the_position() {
    let (_url, _store, mut record) = mapped("map_position_kinds");
    let held = read(&mut record, None, &all()).unwrap().position;
    let head = super::assignment::last_change(&mut record);
    meridian_changes::account::place(&mut record, "ACC-1", "P2").unwrap();
    record
        .query(
            "SELECT ownership_seed_shard('fix-1', 0, 3::bigint, NULL)",
            &[],
        )
        .unwrap();
    assert!(super::assignment::last_change(&mut record) >= head + 2);
    assert_eq!(read(&mut record, None, &all()).unwrap().position, held);
    take(&mut record, "bor", 0, 2, (None, 4), "bor-0").unwrap();
    let taken = read(&mut record, None, &all()).unwrap().position;
    assert!(taken.sequence > held.sequence, "a take is shown");
}

/// Where nothing changed since the position asked after, what the asker may
/// see is not read, and no shape is answered; a shape's change moves the
/// position, so the next answer carries it.
#[test]
fn nothing_new_is_answered_before_the_scope_and_a_shapes_change_is_new() {
    let (_url, store, mut record) = mapped("map_nothing_new");
    let held = read(&mut record, None, &all()).unwrap();
    let whose = Whose {
        plugin: Some("signal-1"),
        ..Default::default()
    };
    let nothing = store
        .owner_map(whose, Some(held.position.into()), BOUND, &|_| {
            panic!("the scope is not read")
        })
        .unwrap();
    assert_eq!(nothing.position, held.position);
    assert!(nothing.entries.is_empty() && nothing.shapes.is_empty());

    seed(&mut record, "lake", 2, 0, 2).unwrap();
    let after = store
        .owner_map(whose, Some(held.position.into()), BOUND, &|_| Ok(all()))
        .unwrap();
    assert!(after.position.sequence > held.position.sequence);
    let number = |page: &Page| {
        page.shapes
            .iter()
            .find(|held| held.store == "lake")
            .unwrap()
            .shape_number
    };
    assert_eq!(number(&after), number(&held) + 1);

    // A change the asker is shown no entry of moved the position: nothing
    // to show is not nothing new, and the shapes are answered.
    take(&mut record, "bor", 0, 2, (None, 4), "bor-0").unwrap();
    let lake = Asked {
        stores: vec!["lake".into()],
        ..all()
    };
    let unseen = store
        .owner_map(whose, Some(after.position.into()), BOUND, &|_| {
            Ok(lake.clone())
        })
        .unwrap();
    assert!(unseen.position.sequence > after.position.sequence);
    assert!(unseen.entries.is_empty());
    assert_eq!(number(&unseen), number(&after));
}

/// Every answer but "nothing new" carries the shapes, a cut one too: a
/// shape changed between two answers of one run is in the rest of that run,
/// so the asker holds it when it is told that nothing changed.
#[test]
fn a_shape_changed_between_two_answers_is_in_the_rest_of_the_run() {
    let (_url, store, mut record) = mapped("map_shape_between");
    let two = Asked {
        bytes_most: 2 * ONE_ENTRY,
        ..all()
    };
    let next = |after: Option<Position>| {
        store
            .owner_map(Default::default(), after.map(After::from), BOUND, &|_| {
                Ok(two.clone())
            })
            .unwrap()
    };
    let lake = |page: &Page| {
        assert_eq!(page.shapes.len(), 2, "{page:?}");
        page.shapes[1].shape_number
    };
    let first = next(None);
    let was = lake(&first);
    seed(&mut record, "lake", 2, 0, 2).unwrap();
    let newest = read(&mut record, None, &all()).unwrap().position;
    assert_ne!(first.position, newest, "the first answer is cut");
    let (mut at, mut cut) = (first.position, 0);
    while at != newest {
        let page = next(Some(at));
        assert_eq!(lake(&page), was + 1);
        assert_ne!(page.position, at, "the run goes on");
        at = page.position;
        cut += usize::from(at != newest);
    }
    assert!(cut > 0, "another cut answer after the change");
    let nothing = next(Some(at));
    assert!(nothing.entries.is_empty() && nothing.shapes.is_empty());
}

/// An entry looked up alone is answered whenever it last changed, whatever
/// position is named beside it: the record's own, which a listing is told
/// "nothing new" at, or one before it.
#[test]
fn a_lookup_at_the_records_own_position_is_answered_its_entry() {
    let (_url, store, mut record) = mapped("map_lookup_at");
    meridian_changes::account::place(&mut record, "ACC-1", "P2").unwrap();
    let first = read(&mut record, None, &all()).unwrap().position;
    take(&mut record, "bor", 0, 2, (None, 4), "bor-0").unwrap();
    let newest = read(&mut record, None, &all()).unwrap().position;
    let item = Whose {
        item: "P2",
        ..Default::default()
    };
    let account = Whose {
        account: "ACC-1",
        ..Default::default()
    };
    for (whose, alone) in [
        (item, Alone::Item("P2".into())),
        (account, Alone::Account("ACC-1".into())),
    ] {
        for at in [newest, first] {
            let page = store
                .owner_map(whose, Some(at.into()), BOUND, &|_| {
                    Ok(Asked {
                        stores: vec!["bor".into()],
                        alone: Some(alone.clone()),
                        ..Default::default()
                    })
                })
                .unwrap();
            assert_eq!(items(&page), ["P2"], "{whose:?} at {at:?}");
            assert_eq!(page.shapes.len(), 1);
            // The record's own read holds a lookup to the same.
            let asked = Asked {
                stores: vec!["bor".into()],
                alone: Some(alone.clone()),
                ..Default::default()
            };
            let read = read(&mut record, Some(at), &asked).unwrap();
            assert_eq!(items(&read), ["P2"], "{alone:?} at {at:?}");
        }
    }
}

/// The record's newest change shown is read from its end, however many
/// accounts were placed since: by the index whose predicate is the
/// position's own.
#[test]
fn the_position_is_read_by_its_index_past_the_accounts_placed_since() {
    let (_url, _store, mut record) = mapped("map_position_index");
    record
        .batch_execute(
            "INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
             SELECT 1000 + n, clock_timestamp(), 'account:ACC-' || n, NULL, 'P0', 'test', 'test'
               FROM generate_series(1, 20000) n;
             ANALYZE ownership_change;",
        )
        .unwrap();
    let plan: Vec<String> = record
        .query(
            "EXPLAIN SELECT max(c.sequence) FROM ownership_change c
              WHERE ownership_change_shown(c.what)",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    let plan = plan.join("\n");
    assert!(plan.contains("ownership_change_by_shown"), "{plan}");
}

/// The tail of a record that lost its newest `lost` changes and was raised
/// for it tells the raise, every entry of it.
fn a_tail_tells_the_raise_over(lost: i64) {
    let (url, _store, mut record) = mapped(&format!("map_tail_back_{lost}"));
    let bus = bus();
    let mut heard = following(&url, &bus, &mut record);
    changed_five_times(&mut record);
    while told(&mut heard, Duration::from_millis(1000)).is_some() {}
    let head = super::assignment::last_change(&mut record);
    gone_back_and_raised(&mut record, lost);
    assert_eq!(super::assignment::last_change(&mut record), head - lost + 1);
    let mut items: Vec<String> = (0..3)
        .map(|_| {
            let entry = told(&mut heard, Duration::from_secs(10)).expect("the raise is told");
            assert!(entry.generation > 1000, "{entry:?}");
            entry.item
        })
        .collect();
    items.sort();
    assert_eq!(items, ["P0", "P1", "P2"]);
}

/// The tail likewise: past the record's newest change once it went back.
#[test]
fn a_tail_past_the_records_newest_change_tells_the_raise() {
    a_tail_tells_the_raise_over(4);
}

/// And at it: the raise took the number of the one change lost.
#[test]
fn a_tail_whose_record_went_back_tells_the_raise() {
    a_tail_tells_the_raise_over(1);
}

/// M2 6.4: a control database on a timeline the record's generation was not
/// raised for may lack its last mints, so no token is read off it: the map
/// is unavailable until the raise, to a listing, a lookup and the tail.
#[test]
fn a_timeline_the_generation_was_not_raised_for_is_answered_no_token() {
    let (url, store, mut record) = mapped("map_unraised");
    let bus = bus();
    let mut heard = following(&url, &bus, &mut record);
    record
        .execute(
            "UPDATE ownership_generation SET last_answered_identity = 'another/00000001'",
            &[],
        )
        .unwrap();
    let lookup = ReadOwnerMapRequest {
        store: "bor".into(),
        item: "P2".into(),
        ..Default::default()
    };
    for request in [ReadOwnerMapRequest::default(), lookup] {
        let refused = asks(&store, request).unwrap_err();
        assert!(refused.contains("unavailable"), "{refused}");
        assert!(refused.contains("not been raised"), "{refused}");
    }
    // A change such a record still takes, unlike a seat's take: its token is
    // the lost timeline's all the same.
    assignment::seed(&mut record, &item("bor", "P3"), 1, 1, 1).unwrap();
    assert_eq!(
        told(&mut heard, Duration::from_millis(1500)),
        None,
        "told a token of a timeline not raised for"
    );
    raise(&mut record, "control-timeline", None, 5000).unwrap();
    assert_eq!(asks(&store, Default::default()).unwrap().len(), 8);
    let first = told(&mut heard, Duration::from_secs(10)).expect("told once it was raised");
    assert_eq!(first.generation, 5000);
}

/// A server in recovery has no identity a raise could have answered: its
/// tokens are answered to nobody. Planted by the record's own identity read
/// answering as a server in recovery does, as the takes' test plants it.
#[test]
fn a_server_in_recovery_is_answered_no_token() {
    let (_url, store, mut record) = mapped("map_recovery");
    assert_eq!(asks(&store, Default::default()).unwrap().len(), 7);
    record
        .batch_execute(
            "CREATE OR REPLACE FUNCTION ownership_database_identity() RETURNS text
             LANGUAGE sql STABLE AS $$ SELECT ''::text $$",
        )
        .unwrap();
    let refused = asks(&store, Default::default()).unwrap_err();
    assert!(refused.contains("unavailable"), "{refused}");
    assert!(refused.contains("not been raised"), "{refused}");
}

/// What a plugin may see is read with the map, in its snapshot: an
/// entitlement another member committed a moment before is in the next
/// answer, though this member's shared configuration was read before it.
#[test]
fn a_plugins_scope_is_read_with_the_map_and_never_from_a_shared_snapshot() {
    let (url, store, _record) = mapped("map_scope");
    feed_and_signal(&store);
    let member =
        |size| Shared::new(Arc::new(PostgresStore::connect(&url, size).unwrap()) as Arc<dyn Store>);
    let (standby, active) = (member(2), member(2));
    let seen = |request: ReadOwnerMapRequest| {
        standby.snapshot_shared().unwrap();
        move |standby: &Shared| {
            answered(standby, &plugin("signal-1"), &request, 1024 * 1024)
                .map(|reply| reply.entries.len())
        }
    };
    let listing = seen(Default::default());
    assert_eq!(listing(&standby), Ok(1), "the control partition alone");
    entitled(&active, true);
    assert_eq!(listing(&standby), Ok(2), "entitled, and listed at once");
    let alone = seen(ReadOwnerMapRequest {
        store: "lake".into(),
        item: "feed-1:minute".into(),
        ..Default::default()
    });
    assert_eq!(alone(&standby), Ok(1));
    entitled(&active, false);
    let refused = alone(&standby).unwrap_err();
    assert!(refused.contains("permission-denied"), "{refused}");
}

/// Nothing in an answer waits past its bound: not the configuration a
/// plugin's scope is read from, and not the record. Each held locked, an
/// asker is told the record is silent inside its own deadline.
#[test]
fn a_locked_table_is_unavailable_inside_the_askers_deadline() {
    let (url, store, _record) = mapped("map_locked");
    feed_and_signal(&store);
    let store: Arc<dyn Store> = Arc::new(Shared::new(Arc::new(store)));
    for table in [
        "config_known_plugin",
        "ownership_shape",
        "ownership_assignment",
    ] {
        let mut holder = client(&url);
        let mut held = holder.transaction().unwrap();
        held.batch_execute(&format!("LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))
            .unwrap();
        let (tell, answer) = std::sync::mpsc::channel();
        let asker = Arc::clone(&store);
        std::thread::spawn(move || {
            let asked_at = Instant::now();
            let said = answered(
                asker.as_ref(),
                &plugin("signal-1"),
                &ReadOwnerMapRequest::default(),
                1024 * 1024,
            );
            let _ = tell.send((said, asked_at.elapsed()));
        });
        let said = answer.recv_timeout(meridian_bus::constants::REQUEST_DEADLINE_DEFAULT_SECONDS);
        drop(held);
        let (said, took) = said.unwrap_or_else(|_| panic!("{table} locked: no answer"));
        let refused = said.unwrap_err();
        assert!(refused.contains("unavailable"), "{table}: {refused}");
        // The mark the bus answers a component's own load by, in its place.
        assert!(
            !refused.contains(meridian_bus::CANCELLED_QUERY),
            "{table}: {refused}"
        );
        assert!(took < Duration::from_secs(3), "{table}: {took:?}");
    }
    let reply = answered(
        store.as_ref(),
        &plugin("signal-1"),
        &ReadOwnerMapRequest::default(),
        1024 * 1024,
    );
    assert_eq!(reply.unwrap().entries.len(), 1, "and answers after");
}

/// The bound an answer is held to, and the slack a loaded machine is given
/// around it: under an asker's deadline of 5 seconds.
const BOUND: Duration = Duration::from_secs(2);
const SLACK: Duration = Duration::from_millis(1500);

/// `signal-1`'s listing asked of `store`: refused UNAVAILABLE, at the bound
/// and not before or long after.
fn unavailable_at_the_bound(store: &dyn Store) {
    let asked_at = Instant::now();
    let refused = answered(
        store,
        &plugin("signal-1"),
        &ReadOwnerMapRequest::default(),
        1024 * 1024,
    )
    .unwrap_err();
    let took = asked_at.elapsed();
    assert!(refused.contains("unavailable"), "{refused}");
    assert!(
        refused.contains(meridian_changes::seat::CONTROL_SILENT),
        "{refused}"
    );
    assert!(
        !refused.contains(meridian_bus::CANCELLED_QUERY),
        "{refused}"
    );
    assert!(took >= BOUND - Duration::from_millis(100), "{took:?}");
    assert!(took < BOUND + SLACK, "{took:?}");
}

/// Every connection of the pool's held by other answers: the wait for one
/// is the answer's own bound, never the pool's, which is longer than any
/// asker waits.
#[test]
fn an_exhausted_pool_is_unavailable_at_the_bound() {
    let (url, _store, _record) = mapped("map_pool");
    let store = PostgresStore::connect(&url, 1).unwrap();
    feed_and_signal(&store);
    std::thread::scope(|scope| {
        let (taken, is_taken) = std::sync::mpsc::channel();
        // Dropped where this fails, which frees the holder too.
        let (free, freed) = std::sync::mpsc::channel::<()>();
        let store = &store;
        let holder = scope.spawn(move || {
            // Held inside an answer, which has the pool's one connection.
            store.owner_map(Default::default(), None, Duration::from_secs(60), &|_| {
                taken.send(()).unwrap();
                let _ = freed.recv();
                Err("held".into())
            })
        });
        is_taken.recv().unwrap();
        unavailable_at_the_bound(store);
        free.send(()).unwrap();
        assert_eq!(holder.join().unwrap().unwrap_err(), "held");
    });
    assert_eq!(
        answered(
            &store,
            &plugin("signal-1"),
            &Default::default(),
            1024 * 1024
        )
        .unwrap()
        .entries
        .len(),
        1,
        "and answers once one is free"
    );
}

/// The bound is one for the whole answer: two locks waited for in turn, each
/// let go inside it, the second past it, and the answer is not given a new
/// bound for each.
#[test]
fn two_waits_in_turn_share_the_one_bound() {
    let (url, store, _record) = mapped("map_shared_bound");
    feed_and_signal(&store);
    let mut holders = [client(&url), client(&url)];
    let [first, second] = &mut holders;
    let mut first = first.transaction().unwrap();
    let mut second = second.transaction().unwrap();
    first
        .batch_execute("LOCK TABLE config_known_plugin IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    second
        .batch_execute("LOCK TABLE ownership_shape IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    std::thread::scope(|scope| {
        let asker = scope.spawn(|| unavailable_at_the_bound(&store));
        std::thread::sleep(Duration::from_millis(1200));
        drop(first);
        // 1.8 s after the first: inside a bound of its own, past the one.
        std::thread::sleep(Duration::from_millis(1800));
        drop(second);
        asker.join().unwrap();
    });
    let reply = answered(
        &store,
        &plugin("signal-1"),
        &Default::default(),
        1024 * 1024,
    );
    assert_eq!(reply.unwrap().entries.len(), 1, "and answers after");
}
