//! A range let go within one database whose move is undone once the count
//! was lowered past the group the record names: never opened for that group,
//! whose place in the write-ahead stream no writer goes on from, and never
//! made to forget the group it was let go under, whose place is where the
//! range's writes wait (M2 4.2, Abort; spec 6.1).

use super::changed_counts::{placed, taken, Lake};
use super::taken_back::{
    at_place, moved, place, point, state_of, stopped_between, streamed, IDENTITY,
};
use super::*;

/// The group that takes the range over once the count is two.
const LAST: u32 = 1;

/// Four writer groups in one database and its stream, and a range the count
/// places in group 3, in 2 of three and in [`LAST`] of two; open in 3.
fn of_four(tag: &str) -> Lake {
    let range = (0..)
        .map(|n| unique(&format!("coinbase-1:{tag}{n}")))
        .find(|range| [4, 3, 2].map(|groups| placed(range, groups)) == [3, 2, LAST])
        .unwrap();
    let record = record_of(&tag.replace('-', "_"), &range, 4, (3, 0));
    let made = Lake {
        urls: databases(1),
        range,
        record,
        stream: IDENTITY,
    };
    for group in 0..4 {
        made.stores(group, 4)[0].adopt().unwrap();
    }
    made.stores(3, 4)[0]
        .record(
            &made.range,
            vec![trade(&made.range, "t0", "BTC-USD", 10)],
            1_000,
        )
        .unwrap();
    made.stores(3, 4)[0].pin_owners().unwrap();
    made
}

/// `act`, its mover stopped at `point`.
fn stopped_at(made: &Lake, point: &'static str, act: impl FnOnce()) {
    points::arm(
        point,
        &made.range,
        Arc::new(|_: &str| Err("stopped here".into())),
    );
    act();
    points::disarm(point, &made.range);
}

fn row(made: &Lake) -> (i32, String) {
    let row = made.rows()[0].clone().expect("its row");
    (row.0, row.2)
}

/// Let go naming `named`, whose place is at 4 with the range's writes 5 to 9
/// after it, the others' past them at 20; the move the record holds undone by
/// `undoing`. The range stays let go as it was, and the next sweep moves it on
/// to the group left, which takes each of those writes once.
fn undone_then_moved_on(made: &Lake, named: u32, undoing: &Mover) {
    for group in 0..4 {
        at_place(&made.urls[0], group, if group == named { 4 } else { 20 });
    }
    let before = now(&made.record, &made.range);
    assert_eq!((before.writer_group, before.moving_to), (3, Some((2, 0))));
    assert_eq!(row(made), (named as i32, "let-go".into()));
    let closed = head_of(&made.urls[0], &made.range);
    undoing.finish_or_undo();
    let undone = now(&made.record, &made.range);
    assert_eq!((undone.writer_group, undone.moving_to), (3, None));
    assert_eq!(
        row(made),
        (named as i32, "let-go".into()),
        "as it was let go"
    );
    made.mover("lake-0-next", 2).sweep();
    made.served(0, LAST, closed);
    assert_eq!(
        place(&made.urls[0], LAST),
        Some(4),
        "from the range's writes"
    );
    let last = &made.stores(LAST, 2)[0];
    let by = take_items_among(&made.record, LAST, "lake-1", 2);
    let seated = assignment::Mover {
        holder: by.member.clone(),
        seat: by.token.expect("a token"),
    };
    last.places_through_record(opener(&made.record), Arc::new(move || Some(seated.clone())));
    last.take_over(&by).expect("its take raised");
    for sequence in 5..=9 {
        taken(last, &made.range, (sequence - 1, sequence)).expect("taken");
    }
    made.each_once(closed, 5..=9);
}

/// Let go naming group 0, its open owed to group 3; the count lowered to
/// three, and the move on from there stopped at its intent.
fn stopped_moving_on(tag: &str) -> Lake {
    stopped_from(of_four(tag))
}

fn stopped_from(made: Lake) -> Lake {
    let first = made.mover("lake-0", 4);
    let ran = first.run(&made.range, 0, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    stopped_at(&made, "lake.look.open", || {
        first.run(&made.range, 3, &Asked::default()).ok();
    });
    let owed = now(&made.record, &made.range);
    assert_eq!((owed.writer_group, owed.moving_to), (3, None));
    stopped_at(&made, "lake.move.intended", || {
        made.mover("lake-0-lowered", 3).sweep();
    });
    made
}

/// The count lowered again, past the group it was being moved on to.
#[test]
fn a_move_on_undone_by_a_count_lowered_again_forgets_no_place() {
    let made = stopped_moving_on("lake-onward-count");
    undone_then_moved_on(&made, 0, &made.mover("lake-0-again", 2));
}

/// The same with every row of the range removed before it moved: its row
/// says so, and it is moved on as one whose rows are there. Before, it was
/// held as not let go at its last move's close.
#[test]
fn a_range_with_every_row_removed_is_moved_on_past_a_lowered_count() {
    let made = of_four("lake-onward-removed");
    super::no_rows::emptied(&made.urls[0], &made.range, true);
    let made = stopped_from(made);
    undone_then_moved_on(&made, 0, &made.mover("lake-0-again", 2));
}

/// The move on run again, and not switched: its target's writer gone.
#[test]
fn a_move_on_that_did_not_switch_forgets_no_place() {
    let made = stopped_moving_on("lake-onward-lag");
    session(&made.urls[0])
        .execute("DELETE FROM lake_writer_group WHERE writer_group = 2", &[])
        .unwrap();
    undone_then_moved_on(&made, 0, &made.mover("lake-0-again", 3));
}

/// An ordinary move of group 3's, let go, and the count lowered past its
/// target and past group 3 itself: held by name and neither undone nor
/// switched, until the count is raised again and the sweep ends it.
#[test]
fn a_move_let_go_before_a_lowered_count_is_held_until_it_is_raised() {
    let made = of_four("lake-onward-own");
    stopped_at(&made, "lake.switch.let-go", || {
        made.mover("lake-0", 4)
            .run(&made.range, 2, &Asked::default())
            .ok();
    });
    let (before, held) = (now(&made.record, &made.range), row(&made));
    assert_eq!((before.writer_group, before.moving_to), (3, Some((2, 0))));
    let store = made.stores(0, 2);
    let lowered = made.mover_over(store.clone(), "lake-0-again", 2);
    for _ in 0..2 {
        assert!(lowered.sweep().is_empty());
        assert_eq!(now(&made.record, &made.range), before);
        assert_eq!(row(&made), held);
    }
    let words = store[0].item_served(&made.range).expect_err("held");
    assert!(words.contains("writer groups to 4 again"), "{words}");
    made.mover("lake-0-back", 4).finish_or_undo();
    let after = now(&made.record, &made.range);
    assert_eq!((after.writer_group, after.moving_to), (2, None));
    made.served(0, 2, 1);
}

/// A range open in group 2 of four, in database 0 of two, whose move by hand
/// to group 3 in database 1 stopped after its let-go; the count lowered to
/// two and that move undone in the record alone. Its row names group 3, whose
/// place is 900, and its writes wait at group 2's, 500.
fn undone_across(tag: &str) -> (Lake, Vec<Arc<PostgresStore>>, Mover) {
    let range = (0..)
        .map(|n| unique(&format!("coinbase-1:{tag}{n}")))
        .find(|range| [4, 2].map(|groups| placed(range, groups)) == [2, 0])
        .unwrap();
    let record = record_of(&tag.replace('-', "_"), &range, 4, (2, 0));
    let made = Lake {
        urls: databases(2),
        range,
        record,
        stream: IDENTITY,
    };
    for group in 0..4 {
        for store in made.stores(group, 4) {
            store.adopt().unwrap();
        }
    }
    let first = made.stores(2, 4);
    let rows = vec![trade(&made.range, "t0", "BTC-USD", 10)];
    first[0].record(&made.range, rows, 1_000).unwrap();
    first[0].pin_owners().unwrap();
    session(&made.record)
        .execute(
            "UPDATE ownership_assignment SET closed_sequence = 1 WHERE item = $1",
            &[&made.range],
        )
        .unwrap();
    for url in &made.urls {
        for group in 0..4 {
            at_place(url, group, if group == 2 { 500 } else { 900 });
        }
    }
    let by_hand = made.mover("lake-0", 4);
    let deposing = made.record.clone();
    points::arm(
        "lake.switch.committed",
        &made.range,
        Arc::new(move |_: &str| {
            super::raised::seat_of(&deposing, "lake-0-between", 4);
            Ok(())
        }),
    );
    by_hand.run(&made.range, 3, &Asked::default()).ok();
    points::disarm("lake.switch.committed", &made.range);
    let stopped = now(&made.record, &made.range);
    assert_eq!((stopped.writer_group, stopped.moving_to), (2, Some((3, 1))));
    assert_eq!(row(&made), (3, "let-go".into()));
    let stores = made.stores(0, 2);
    let lowered = made.mover_over(stores.clone(), "lake-0-lowered", 2);
    lowered.finish_or_undo();
    let undone = now(&made.record, &made.range);
    assert_eq!((undone.writer_group, undone.moving_to), (2, None));
    (made, stores, lowered)
}

/// Not moved on to group 0 by the sweep or by hand, which would go on from
/// 900 and leave 501 taken by nobody: held, naming the count to go back to.
/// Back there, a move by hand first opens it for the group the record names
/// and says so; asked again, it switches from that group's place, and each
/// write is taken once.
#[test]
fn a_range_naming_an_undone_moves_target_is_held_past_a_lowered_count() {
    let (made, stores, lowered) = undone_across("lake-onward-undone");
    for by_hand in [false, false, true] {
        match by_hand {
            false => assert!(lowered.sweep().is_empty()),
            true => {
                let ran = lowered.run(&made.range, 0, &Asked::default());
                let words = format!("{:?}", ran.expect_err("not moved"));
                assert!(words.contains("writer groups to 3 again"), "{words}");
            }
        }
        let named = now(&made.record, &made.range);
        assert_eq!((named.writer_group, named.moving_to), (2, None));
        assert_eq!(row(&made), (3, "let-go".into()), "as it was let go");
    }
    let words = stores[0].item_served(&made.range).expect_err("held");
    assert!(words.contains("writer groups to 3 again"), "{words}");
    let back = made.mover("lake-0-back", 4);
    let first = back.run(&made.range, 0, &Asked::default());
    let words = format!("{:?}", first.expect_err("opened first"));
    assert!(words.contains("sk again"), "{words}");
    made.served(0, 2, 1);
    let ran = back.run(&made.range, 0, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    made.served(0, 0, 1);
    taken_by_its_group(&made);
}

/// Writes 501 to 503 delivered to the group the record names, from its place.
fn taken_by_its_group(made: &Lake) {
    let group = now(&made.record, &made.range).writer_group;
    let at = place(&made.urls[0], group);
    assert_eq!(at, Some(500), "write 501 is taken by nobody");
    let store = &made.stores(group, 4)[0];
    let by = take_items_among(&made.record, group, "lake-next", 4);
    store.take_over(&by).expect("its take raised");
    for sequence in 501..=503 {
        taken(store, &made.range, (sequence - 1, sequence)).expect("taken");
    }
    made.each_once(1, 501..=503);
}

/// The same range after the lowered count's sweeps alone: the group the
/// record then names goes on from the place the range's writes wait at.
#[test]
fn no_write_of_a_range_undone_past_a_lowered_count_is_passed_by() {
    let (made, _, lowered) = undone_across("lake-onward-passed");
    for _ in 0..3 {
        lowered.sweep();
    }
    let group = now(&made.record, &made.range).writer_group;
    let at = place(&made.urls[0], group);
    assert_eq!(at, Some(500), "501 is taken by nobody: group {group}");
}

/// A move onward stopped once it had raised the let-go row, and undone by a
/// count lowered again: the row stands at the epoch the record's last switch
/// minted or above, so group 0, which it names, is not shown to be what that
/// switch moved from. Held until the count is raised again.
#[test]
fn a_move_onward_undone_after_its_raise_is_held_until_the_count_is_raised() {
    let made = of_four("lake-onward-raised");
    let first = made.mover("lake-0", 4);
    let ran = first.run(&made.range, 0, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    stopped_at(&made, "lake.look.open", || {
        first.run(&made.range, 3, &Asked::default()).ok();
    });
    stopped_at(&made, "lake.switch.let-go", || {
        made.mover("lake-0-lowered", 3).sweep();
    });
    let moving = now(&made.record, &made.range);
    assert_eq!((moving.writer_group, moving.moving_to), (3, Some((2, 0))));
    let store = made.stores(0, 2);
    let lowered = made.mover_over(store.clone(), "lake-0-again", 2);
    for _ in 0..3 {
        assert!(lowered.sweep().is_empty());
        let named = now(&made.record, &made.range);
        assert_eq!((named.writer_group, named.moving_to), (3, None));
        assert_eq!(row(&made), (0, "let-go".into()));
    }
    let words = store[0].item_served(&made.range).expect_err("held");
    assert!(words.contains("writer groups to 4 again"), "{words}");
    made.mover("lake-0-back", 4).finish_or_undo();
    made.served(0, 3, head_of(&made.urls[0], &made.range));
}

/// The lowest place as group 0 of two reads it, its own next write 21.
fn lowest(made: &Lake) -> u64 {
    let groups = Groups::new(0, 2).unwrap();
    let spread = meridian_lake::spread::Spread::new(made.stores(0, 2), groups);
    let lake = ha_lake_over(Arc::new(spread), groups, "lake-0", &made.range);
    let base = meridian_lake::write_ahead::stream_key(meridian_bus::write_ahead::STREAM, IDENTITY);
    meridian_lake::write_ahead::lowest_place(&lake, &base, 21).unwrap()
}

/// The stream's age bound counts the place of a group past the count while a
/// range's row let go names it, and not one open, whose writes the group the
/// count places it in takes from its own place; none at all, let go, is the
/// stream's first write.
#[tokio::test(flavor = "multi_thread")]
async fn the_lowest_place_counts_a_group_past_the_count_a_range_still_names() {
    tokio::task::block_in_place(|| {
        let made = of_four("lake-onward-age");
        for group in 0..4 {
            at_place(&made.urls[0], group, if group == 3 { 4 } else { 20 });
        }
        assert_eq!(lowest(&made), 21, "open");
        stopped_at(&made, "lake.look.open", || {
            made.mover("lake-0", 4)
                .run(&made.range, 2, &Asked::default())
                .ok();
        });
        assert_eq!(row(&made), (3, "let-go".into()));
        assert_eq!(lowest(&made), 5, "let go");
        session(&made.urls[0])
            .execute(
                "DELETE FROM lake_write_ahead WHERE stream LIKE '%group-3'",
                &[],
            )
            .unwrap();
        assert_eq!(lowest(&made), 1, "no place");
        made.mover("lake-0-next", 2).sweep();
        made.served(0, LAST, head_of(&made.urls[0], &made.range));
        at_place(&made.urls[0], LAST, 20);
        assert_eq!(lowest(&made), 21, "moved on and taken again");
    });
}

/// Group 1's writer takes from the stream, from its place on, every write of
/// `of`'s to 9 that is there for it, until one is refused.
fn delivered(store: &PostgresStore, url: &str, of: impl Fn(u64) -> Option<String>) {
    loop {
        let after = place(url, 1).unwrap() as u64;
        let Some(next) = (after + 1..=9).find(|at| of(*at).is_some()) else {
            return;
        };
        // A place stepped back keeps its time, which `taken` does not read.
        at_place(url, 1, after as i64);
        if taken(store, &of(next).unwrap(), (after, next)).is_err() {
            return;
        }
    }
}

/// Two ranges let go toward one group, the open of each lost, and opened in
/// either order with the group's writer taking from the stream between: the
/// place goes back to each one's own point, and each write is taken once,
/// those that come a second time too.
#[tokio::test(flavor = "multi_thread")]
async fn two_ranges_opened_in_either_order_have_each_write_once() {
    tokio::task::block_in_place(|| {
        for first_opened in [0, 1] {
            let (a, record, even) = streamed(&format!("lake-two-points{first_opened}"));
            let odd = (0..)
                .map(|n| format!("{even}-{n}"))
                .find(|range| placed(range, 2) == 0)
                .unwrap();
            let row = trade(&odd, "second", "BTC-USD", 22);
            a.zeros[0].record(&odd, vec![row], 3_100).unwrap();
            assignment::seed(&mut session(&record), &item(&odd), 0, 0, 1).unwrap();
            stopped_between(&even, || moved(&a, &record, &even));
            // Group 0 passes the first range's, no longer its own.
            let by = take_items_of(&record, 0, "lake-0-writer");
            a.zeros[0].take_over(&by).expect("its take raised");
            taken(&a.zeros[0], &odd, (1, 3)).unwrap();
            taken(&a.zeros[0], &odd, (3, 5)).unwrap();
            stopped_between(&odd, || moved(&a, &record, &odd));
            assert_eq!(point(&a.urls[0], 1, &even), Some(1));
            assert_eq!(point(&a.urls[0], 1, &odd), Some(5));
            at_place(&a.urls[1], 1, 9);
            let ranges = [even.clone(), odd.clone()];
            let of = |at: u64| (at > 1).then(|| ranges[(at % 2) as usize].clone());
            let later = &ranges[1 - first_opened];
            stopped_between(later, || sweep(&a, &record));
            assert_eq!(state_of(&a.urls[1], &ranges[first_opened]), "open");
            assert_eq!(place(&a.urls[1], 1), Some([1, 5][first_opened]));
            let by = take_items_of(&record, 1, "lake-1");
            a.ones[1].take_over(&by).expect("its take raised");
            delivered(&a.ones[1], &a.urls[1], of);
            sweep(&a, &record);
            assert_eq!(state_of(&a.urls[1], later), "open");
            assert!(place(&a.urls[1], 1) <= Some([5, 1][first_opened]));
            delivered(&a.ones[1], &a.urls[1], of);
            assert_eq!(place(&a.urls[1], 1), Some(9), "taken to the last");
            for (range, writes) in [(&even, [2, 4, 6, 8]), (&odd, [3, 5, 7, 9])] {
                let keys: Vec<String> = session(&a.urls[1])
                    .query(
                        "SELECT row_key FROM lake_row WHERE partition = $1 ORDER BY sequence",
                        &[range],
                    )
                    .unwrap()
                    .iter()
                    .map(|row| row.get(0))
                    .collect();
                for write in writes {
                    let name = format!("w{write}");
                    let held = keys.iter().filter(|key| key.contains(&name)).count();
                    assert_eq!(held, 1, "{name} of {range}: {keys:?}");
                }
            }
        }
    });
}
