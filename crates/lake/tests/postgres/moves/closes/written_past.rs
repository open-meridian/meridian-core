//! A range open under a group past a lowered count: the group the count
//! places it in raises and writes it, above the record's token for a row
//! that goes on naming the group past the count, and no move takes it from
//! there until the count is raised again (M2 4.2 step 2; 4.3 step 8).

use super::changed_counts::{placed, Lake};
use super::*;
use meridian_lake::postgres::NO_STREAM;
use meridian_lake::spread::Spread;

#[path = "written_past/seeded.rs"]
mod seeded;

/// The record's count of the lake's writer groups made `groups`, as an
/// upgrade's seed makes it.
fn counted(record: &str, groups: i32) {
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    for group in 0..groups {
        client
            .execute(
                "SELECT ownership_seed_seat('lake', $1, $2, 1)",
                &[&groups, &group],
            )
            .unwrap();
    }
    meridian_changes::seat::pass_seed(&mut client, "lake").unwrap();
}

/// Group `group`'s writer of `groups`, over every database.
fn member(made: &Lake, group: u32, groups: u32) -> Spread {
    let stores = made.stores(group, groups);
    let its = stores[0].groups();
    Spread::new(stores, its)
}

/// A range of group 2's three, open in its home among `databases` after one
/// write, the count then lowered to two and group 1, which that places it
/// in, taken over; and the mover at two.
fn three_to_two(tag: &str, count: usize) -> (Lake, Mover) {
    let made = lowered_to_two(tag, count);
    let mover = made.mover("lake-0", 2);
    let by = take_items_among(&made.record, 1, "lake-1", 2);
    member(&made, 1, 2).take_over(&by).unwrap();
    let (row, held) = (now(&made.record, &made.range), held(&made));
    assert!(held > row.token, "{held:?} {row:?}");
    (made, mover)
}

/// [`three_to_two`] before its mover, and before group 1, which the count of
/// two places the range in, is taken over.
fn lowered_to_two(tag: &str, count: usize) -> Lake {
    let range = (0..)
        .map(|n| unique(&format!("coinbase-1:{tag}{n}")))
        .find(|range| [3, 2].map(|groups| placed(range, groups)) == [2, 1])
        .unwrap();
    let home = 2 % count;
    let record = record_of(&tag.replace('-', "_"), &range, 3, (2, home as u32));
    let made = Lake {
        urls: databases(count),
        range,
        record,
        stream: NO_STREAM,
    };
    let first: Vec<_> = (0..3).map(|group| member(&made, group, 3)).collect();
    for member in &first {
        member.adopt().unwrap();
    }
    let rows = vec![trade(&made.range, "t0", "BTC-USD", 10)];
    first[2].record(&made.range, rows, 1_000).unwrap();
    made.stores(2, 3)[home].pin_owners().unwrap();
    let by = take_items_among(&made.record, 2, "lake-2", 3);
    first[2].take_over(&by).unwrap();
    made
}

/// The token its open row is held at.
fn held(made: &Lake) -> meridian_changes::token::Token {
    let open = open_in(&made.urls, &made.range);
    assert_eq!(open.len(), 1, "{open:?}");
    let (_, epoch, generation, _) = range_row(&made.urls[open[0]], &made.range);
    meridian_changes::token::Token {
        generation: generation as u32,
        epoch: epoch as u64,
    }
}

/// One write of `one`'s, its key `key`.
fn write(one: &Spread, made: &Lake, key: &str) -> Result<u64, meridian_lake::StoreError> {
    let rows = vec![trade(&made.range, key, "BTC-USD", 11)];
    one.record(&made.range, rows, 2_000).map(|done| done.head)
}

/// Neither the count's sweep nor a move by hand intends one: the record's
/// row and the range's stay as they are, the placed group writes on, the
/// sweep says how many stand so once, and the hand is told the count to go
/// back to.
#[test]
fn a_range_open_past_a_lowered_count_is_moved_by_nothing() {
    for count in [3, 1] {
        let (made, mover) = three_to_two("lake-past-stays", count);
        let one = member(&made, 1, 2);
        let (row, rows) = (now(&made.record, &made.range), made.rows());
        let said = super::looks::Said::default();
        tracing::subscriber::with_default(said.clone(), || {
            for _ in 0..2 {
                assert!(mover.sweep().is_empty());
            }
        });
        let said = said.0.lock().unwrap().join("\n");
        assert_eq!(
            said.matches("past the count are written").count(),
            1,
            "{said}"
        );
        for target in [0, 1] {
            assert!(mover.begin(&made.range));
            let refused = mover.run(&made.range, target, &Asked::default());
            let words = format!("{:?}", refused.expect_err("refused"));
            assert!(words.contains("writer groups to 3 again"), "{words}");
        }
        let after = now(&made.record, &made.range);
        assert_eq!((after, made.rows()), (row, rows));
        assert_eq!(write(&one, &made, "t1").expect("written on"), 2);
    }
}

/// Not raised by the group the count places it in: held by name, with the
/// count to go back to, and not said to be written there. Once that group's
/// take is raised it is written, and the next sweep ends the hold.
#[test]
fn a_range_past_a_lowered_count_not_raised_yet_is_held_by_name() {
    for count in [3, 1] {
        let made = lowered_to_two("lake-past-unraised", count);
        let zero = made.stores(0, 2);
        let mover = made.mover_over(zero.clone(), "lake-0", 2);
        let (row, rows) = (now(&made.record, &made.range), made.rows());
        assert!(held(&made) <= row.token);
        let home = &zero[2 % count];
        let said = super::looks::Said::default();
        tracing::subscriber::with_default(said.clone(), || {
            for _ in 0..2 {
                assert!(mover.sweep().is_empty());
            }
        });
        let said = said.0.lock().unwrap().join("\n");
        assert!(!said.contains("past the count are written"), "{said}");
        let words = home.item_served(&made.range).expect_err("held");
        assert!(words.contains("not raised by writer group 1"), "{words}");
        assert!(words.contains("writer groups to 3 again"), "{words}");
        let after = now(&made.record, &made.range);
        assert_eq!((after, made.rows()), (row, rows));
        let one = member(&made, 1, 2);
        let its = zero[0].groups();
        let here = write(&Spread::new(zero.clone(), its), &made, "here");
        let words = format!("{:?}", here.expect_err("another group's"));
        assert!(words.contains("group: 1"), "{words}");
        let by = take_items_among(&made.record, 1, "lake-1", 2);
        one.take_over(&by).unwrap();
        write(&one, &made, "t1").expect("written");
        assert!(mover.sweep().is_empty());
        assert_eq!(home.item_served(&made.range), Ok(()), "raised");
    }
}

/// Raised between the sweep's read and its look under the row's lock: not
/// held.
#[test]
fn a_range_raised_as_the_sweep_looks_is_not_held_as_not_raised() {
    let made = lowered_to_two("lake-past-raising", 1);
    let zero = made.stores(0, 2);
    let mover = made.mover_over(zero.clone(), "lake-0", 2);
    let (one, record) = (member(&made, 1, 2), made.record.to_string());
    points::arm(
        "lake.look.owed",
        &made.range,
        Arc::new(move |_: &str| {
            let by = take_items_among(&record, 1, "lake-1", 2);
            one.take_over(&by).expect("its take raised");
            Ok(())
        }),
    );
    mover.sweep();
    points::disarm("lake.look.owed", &made.range);
    assert!(held(&made) > now(&made.record, &made.range).token);
    assert_eq!(zero[0].item_served(&made.range), Ok(()));
}

/// Three writer groups to one and back to three, written at each count: the
/// range's own group, taken again, writes it on after every write of the
/// one between, whose writer is fenced.
#[test]
fn a_count_lowered_to_one_and_raised_back_gives_a_range_back_to_its_group() {
    let (made, _) = three_to_two("lake-past-back", 1);
    made.mover("lake-0-one", 1);
    let only = member(&made, 0, 1);
    let by = take_items_among(&made.record, 0, "lake-0-only", 1);
    only.take_over(&by).unwrap();
    assert_eq!(write(&only, &made, "t1").expect("written at one"), 2);
    counted(&made.record, 3);
    let two = member(&made, 2, 3);
    let by = take_items_among(&made.record, 2, "lake-2-back", 3);
    two.take_over(&by).unwrap();
    let fenced = write(&only, &made, "late");
    assert!(fenced.is_err(), "{fenced:?}");
    assert_eq!(write(&two, &made, "t2").expect("written by its own"), 3);
    made.served(0, 2, 3);
}

/// Short of its last move's close, no take raises it past the count: not
/// written, at a count of one too, its stores given the record as the
/// lake's binary gives it.
#[test]
fn a_range_short_of_its_close_past_a_lowered_count_is_not_served() {
    for groups in [2, 1] {
        let (made, _) = three_to_two("lake-past-short", 1);
        made.mover("lake-0-next", groups);
        session(&made.record)
            .execute(
                "UPDATE ownership_assignment SET closed_sequence = 5 WHERE item = $1",
                &[&made.range],
            )
            .unwrap();
        let before = made.rows();
        let group = groups - 1;
        let seated: Arc<assignment::Seated> = Arc::new(|| None);
        let stores = made.stores(group, groups);
        PostgresStore::all_through_record(&stores, Some((opener(&made.record), seated)));
        for store in stores {
            let by = take_items_among(&made.record, group, "lake-next", groups);
            meridian_lake::Store::take_over(store.as_ref(), &by).unwrap();
            let words = store.item_served(&made.range).expect_err("held");
            assert!(words.contains('5'), "{words}");
            let rows = vec![trade(&made.range, "t1", "BTC-USD", 11)];
            assert!(store.record(&made.range, rows, 2_000).is_err());
        }
        assert_eq!(made.rows(), before, "raised at {groups}");
    }
}

/// Written past its last move's close under the name of the group that move
/// took it from: held by the sweep for a person, and moved by nothing.
#[test]
fn a_range_written_past_its_close_by_the_group_it_left_is_named_for_a_person() {
    let (url, zero, range, record) = let_go_lost("lake-past-left");
    session(&url)
        .execute(
            "UPDATE lake_partition SET head = head + 1 WHERE dataset = $1",
            &[&range],
        )
        .unwrap();
    let mover = mover(&zero, Settings::default())
        .through_record(opener(&record), taken_by(&record, "lake-0-next"));
    let (row, held) = (now(&record, &range), range_row(&url, &range));
    assert!(mover.sweep().is_empty());
    assert_eq!((now(&record, &range), range_row(&url, &range)), (row, held));
    let words = zero.item_served(&range).expect_err("held");
    assert!(words.contains("reconciled"), "{words}");
}

/// A write to one is refused as held for a reason read, which only a person
/// ends, and not past the next sweep once they have: told from one to a database that did not answer, so the stream
/// does not wait behind it (M2 6.2; the ruling of 2026-12-24).
#[test]
fn a_write_to_a_range_named_for_a_person_is_refused_for_a_reason_read() {
    let (url, zero, range, record) = let_go_lost("lake-past-stated");
    session(&url)
        .execute(
            "UPDATE lake_partition SET head = head + 1 WHERE dataset = $1",
            &[&range],
        )
        .unwrap();
    let mover = mover(&zero, Settings::default())
        .through_record(opener(&record), taken_by(&record, "lake-0-next"));
    mover.sweep();
    let write = || {
        let rows = vec![trade(&range, "held", "BTC-USD", 11)];
        zero.record(&range, rows, 2_000)
    };
    let refused = write().expect_err("held");
    assert!(
        matches!(&refused, meridian_lake::StoreError::Unserved(words)
            if words.contains("reconciled")),
        "{refused:?}"
    );
    // Reconciled by a person: the sweep's own hold of it ends, and a write
    // is told whose it is.
    let group = now(&record, &range).writer_group as i32;
    session(&url)
        .execute(
            "UPDATE lake_partition SET head = head - 1, writer_group = $2 WHERE dataset = $1",
            &[&range, &group],
        )
        .unwrap();
    mover.sweep();
    assert_eq!(zero.item_served(&range), Ok(()));
    let refused = write().expect_err("another group's");
    assert!(
        matches!(
            &refused,
            meridian_lake::StoreError::NotOwned { group: 1, .. }
        ),
        "{refused:?}"
    );
}
