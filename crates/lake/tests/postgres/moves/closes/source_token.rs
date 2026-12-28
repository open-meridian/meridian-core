//! A source is let go for a move only at its row's token in the ownership
//! record (M2 4.2 step 2): a take of its writer group's seat not raised at
//! it yet, or raised and lost with a failover, would leave writes past the
//! move's close. An undo is never held to it, and a take ends the move it
//! comes in the middle of in the same run (4.2, Crashes).

use super::raised::seat_of;
use super::*;

/// The store of one writer group, over `url` alone.
pub(super) fn of_one(url: &Scratch) -> Arc<PostgresStore> {
    let store = PostgresStore::connect(url, 4)
        .unwrap()
        .with_groups(Groups::new(0, 1).unwrap());
    store.read_owners().unwrap();
    Arc::new(store)
}

/// The record's count of writer groups brought to one, as an upgrade's seed
/// does.
fn lowered(record: &Scratch) {
    let mut client = session(record);
    client
        .execute("SELECT ownership_seed_seat('lake', 1, 0, 1)", &[])
        .unwrap();
    meridian_changes::seat::pass_seed(&mut client, "lake").unwrap();
}

/// A range moved from group 0 to group 1 within its one database, let go
/// there and its open owed, for a count of one: its database, itself and the
/// record.
pub(super) fn past_the_count(tag: &str) -> (Vec<Scratch>, String, Scratch) {
    let (url, zero, range, record) = seated_lake(tag);
    let first =
        mover(&zero, Settings::default()).through_record(opener(&record), mover_of(&record));
    points::arm(
        "lake.look.open",
        &range,
        Arc::new(|_: &str| Err("the mover stopped here".into())),
    );
    first.run(&range, 1, &Asked::default()).ok();
    points::disarm("lake.look.open", &range);
    assert_eq!(now(&record, &range).writer_group, 1);
    assert_eq!(range_row(&url, &range).3, "let-go");
    lowered(&record);
    (vec![url], range, record)
}

/// Group 1's range in database 1, and the record: a move of it is to group
/// 0 in database 0, by the holder of group 0's seat.
fn of_group_1(tag: &str) -> (Across, Scratch, String) {
    let a = across_owned(tag, false, 1);
    let range = a.dataset.clone();
    let record = record_of(
        &format!("{tag}_record").replace('-', "_"),
        &range,
        2,
        (1, 1),
    );
    (a, record, range)
}

/// Where the record has it: its group, and what it moves to.
fn recorded(record: &Scratch, range: &str) -> (u32, Option<(u32, u32)>) {
    let row = now(record, range);
    (row.writer_group, row.moving_to)
}

/// `range` in database 1 alone, open for group 1, whose writer writes it at
/// the sequence after `closed`; database 0 holds nothing past it.
fn one_history(a: &Across, record: &Scratch, range: &str, closed: i64) {
    assert_eq!(recorded(record, range), (1, None));
    assert_eq!(open_in(&a.urls, range), [1]);
    assert_eq!(head_of(&a.urls[1], range), closed + 1);
    let there = a.zeros[0].range_tip(range).unwrap();
    let held = there.map_or(0, |tip| tip.held.max(tip.head));
    assert!(held <= closed as u64, "{held} past {closed}");
}

/// A lake whose writers have taken no seat in the record yet: a move waits
/// for the source's group's first take, undone and the range served.
#[test]
fn a_range_of_a_group_that_has_not_taken_its_seat_is_not_moved() {
    let (url, zero, range, record) = seated_lake("lake-not-taken");
    let before = range_row(&url, &range);
    let seat = Seat {
        store: "lake".into(),
        writer_group: 0,
        writer_groups: 2,
    };
    let token =
        meridian_changes::seat::take(&*opener(&record), &seat, "lake-0", "a mover").unwrap();
    let seated = move || {
        Some(assignment::Mover {
            holder: "lake-0".into(),
            seat: token,
        })
    };
    let mover = mover(&zero, Settings::default()).through_record(opener(&record), Arc::new(seated));
    let refused = format!("{:?}", mover.run(&range, 1, &Asked::default()));
    assert!(
        refused.contains("Unavailable") && refused.contains("not raised here yet. Ask again"),
        "{refused}"
    );
    assert_eq!(recorded(&record, &range), (0, None), "undone");
    assert_eq!(range_row(&url, &range), before, "let go");
    zero.record(&range, vec![trade(&range, "r1", "BTC-USD", 11)], 2_000)
        .expect("served as before");
}

/// The source's group taken before the move's intent, its raise landing
/// after the let-go, which a failover lost: nothing written past the close
/// where the record says the range moved.
#[test]
fn a_source_whose_take_lands_after_its_let_go_is_not_switched() {
    let (a, record, range) = of_group_1("lake-late-raise");
    let mover = a.mover().through_record(opener(&record), mover_of(&record));
    let by = take_items_of(&record, 1, "lake-1-next");
    let closed = head_of(&a.urls[1], &range);
    let (url, of, one) = (a.urls[1].to_string(), range.clone(), Arc::clone(&a.ones[1]));
    let failed_over = Arc::new(move || {
        session(&url)
            .execute(
                "UPDATE lake_partition SET state = 'open', writer_group = 1 WHERE dataset = $1",
                &[&of],
            )
            .unwrap();
        one.take_over(&by).expect("its take raised");
        one.record(&of, vec![trade(&of, "late", "BTC-USD", 12)], 2_000)
            .expect("written");
    });
    let at = Arc::clone(&failed_over);
    points::arm(
        "lake.switch.committed",
        &range,
        Arc::new(move |_: &str| {
            at();
            Ok(())
        }),
    );
    let ran = mover.run(&range, 0, &Asked::default());
    points::disarm("lake.switch.committed", &range);
    // Refused before its let-go, and undone in this run.
    let words = format!("{:?}", ran.expect_err("not switched"));
    assert!(words.contains("not raised here yet"), "{words}");
    assert_eq!(recorded(&record, &range), (1, None), "undone");
    assert_eq!(head_of(&a.urls[1], &range), closed, "let go");
    failed_over();
    one_history(&a, &record, &range, closed);
}

/// Its group's seat taken between a move's let-go and its switch, which the
/// record then refuses: undone in the run it was asked in, between databases
/// and within one, and served there once the take is raised.
#[test]
fn a_take_between_the_let_go_and_the_switch_undoes_the_move_in_the_same_run() {
    for (point, across) in [
        ("lake.switch.committed", true),
        ("lake.switch.let-go", false),
    ] {
        let (mover, one, url, record, range, _kept) = if across {
            let (a, record, range) = of_group_1("lake-take-between");
            let mover = a.mover().through_record(opener(&record), mover_of(&record));
            let (one, url) = (Arc::clone(&a.ones[1]), a.urls[1].clone());
            (mover, one, url, record, range, Some(a))
        } else {
            let (url, zero, range, record) = seated_lake("lake-take-within");
            let mover = mover(&zero, Settings::default())
                .through_record(opener(&record), mover_of(&record));
            let there = mover.run(&range, 1, &Asked::default());
            assert!(matches!(there, Ok(Ended::Moved(_))), "{there:?}");
            let one = PostgresStore::connect(&url, 4)
                .unwrap()
                .with_groups(Groups::new(1, 2).unwrap());
            one.read_owners().unwrap();
            one.take_over(&take_items_of(&record, 1, "lake-1")).unwrap();
            (mover, Arc::new(one), url, record, range, None)
        };
        let closed = head_of(&url, &range);
        let took = Arc::new(std::sync::Mutex::new(None));
        let (taken, of) = (Arc::clone(&took), record.to_string());
        points::arm(
            point,
            &range,
            Arc::new(move |_: &str| {
                *taken.lock().unwrap() = Some(take_items_of(&of, 1, "lake-1-next"));
                Ok(())
            }),
        );
        let ran = mover.run(&range, 0, &Asked::default());
        points::disarm(point, &range);
        assert_eq!(recorded(&record, &range), (1, None), "{point}: {ran:?}");
        let by = took
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| panic!("{point}: {ran:?}"));
        ran.expect_err("not switched");
        assert_eq!(range_row(&url, &range).3, "open", "{point}");
        one.take_over(&by).expect("its take raised");
        one.record(&range, vec![trade(&range, "after", "BTC-USD", 12)], 2_000)
            .expect("served");
        assert_eq!(head_of(&url, &range), closed + 1, "{point}");
    }
}

/// `range` let go in database 1 toward group 0, its mover deposed before the
/// record's switch, and group 1's seat taken since, not raised.
fn let_go_then_taken(a: &Across, record: &Scratch, range: &str) -> meridian_changes::TookOver {
    let first = a.mover().through_record(opener(record), mover_of(record));
    let deposing = record.clone();
    points::arm(
        "lake.switch.committed",
        range,
        Arc::new(move |_: &str| {
            seat_of(&deposing, "lake-0-between", 2);
            Ok(())
        }),
    );
    let ran = first.run(range, 0, &Asked::default());
    points::disarm("lake.switch.committed", range);
    assert!(ran.is_err(), "{ran:?}");
    assert_eq!(recorded(record, range), (1, Some((0, 0))));
    assert_eq!(range_row(&a.urls[1], range).3, "let-go");
    take_items_of(record, 1, "lake-1-next")
}

/// A source found let go below its row's token is not switched by the sweep
/// until the take is raised there.
#[test]
fn a_source_found_let_go_is_switched_once_its_groups_take_is_raised() {
    let (a, record, range) = of_group_1("lake-found-let-go");
    let by = let_go_then_taken(&a, &record, &range);
    let next = a
        .mover()
        .through_record(opener(&record), taken_by(&record, "lake-0-next"));
    let ended = next.finish_or_undo();
    assert!(ended.is_empty(), "{ended:?}");
    assert_eq!(recorded(&record, &range), (1, Some((0, 0))), "waits");
    a.ones[1].take_over(&by).expect("its take raised");
    let ended = next.finish_or_undo();
    assert!(matches!(&ended[..], [Ended::Moved(_)]), "{ended:?}");
    assert_eq!(recorded(&record, &range), (0, None));
    assert_eq!(open_in(&a.urls, &range), [0]);
}

/// A sweep says how many moves it left standing: one whose source is let go,
/// its group's seat taken in the record and the raise held back. With the
/// raise released, the next finishes it and leaves none. A mover whose seat
/// another has taken counts none: they are that one's.
#[test]
fn a_sweep_says_how_many_moves_it_left_standing() {
    let (a, record, range) = of_group_1("lake-left-standing");
    let by = let_go_then_taken(&a, &record, &range);
    let mover = |holder: &str| {
        a.mover()
            .through_record(opener(&record), taken_by(&record, holder))
    };
    let deposed = mover("lake-0-next");
    let swept = deposed.look();
    assert!(swept.ended.is_empty(), "{swept:?}");
    assert_eq!(swept.standing, Some(1));
    assert_eq!(recorded(&record, &range), (1, Some((0, 0))), "left moving");
    let next = mover("lake-0-later");
    assert_eq!(deposed.look().standing, Some(0), "another's to finish");
    assert_eq!(recorded(&record, &range), (1, Some((0, 0))), "left moving");
    a.ones[1].take_over(&by).expect("its take raised");
    let swept = next.look();
    assert!(
        matches!(&swept.ended[..], [Ended::Moved(_), ..]),
        "{swept:?}"
    );
    assert_eq!(swept.standing, Some(0), "{swept:?}");
    assert_eq!(recorded(&record, &range).1, None);
}

/// Its group's seat taken and raised while the range is copied: the move is
/// undone in the run it was asked in, and the range written.
#[test]
fn a_take_while_a_range_is_copied_ends_its_move_in_the_same_run() {
    let (a, record, range) = of_group_1("lake-take-copying");
    let mover = a.mover().through_record(opener(&record), mover_of(&record));
    let closed = head_of(&a.urls[1], &range);
    let (taken, one) = (record.to_string(), Arc::clone(&a.ones[1]));
    let once = std::sync::Once::new();
    points::arm(
        "lake.copy.read",
        &range,
        Arc::new(move |_: &str| {
            once.call_once(|| {
                let by = take_items_of(&taken, 1, "lake-1-next");
                one.take_over(&by).expect("its take raised");
            });
            Ok(())
        }),
    );
    let ran = mover.run(&range, 0, &Asked::default());
    points::disarm("lake.copy.read", &range);
    assert!(ran.is_err(), "{ran:?}");
    assert_eq!(recorded(&record, &range), (1, None), "undone");
    a.ones[1]
        .record(&range, vec![trade(&range, "after", "BTC-USD", 12)], 2_000)
        .expect("served");
    one_history(&a, &record, &range, closed);
}

/// The same while the move waits for its target's lag to end: it waits no longer.
#[test]
fn a_take_while_a_move_waits_for_its_target_ends_it_in_the_same_run() {
    let (a, record, range) = of_group_1("lake-take-waiting");
    let lag = std::env::temp_dir().join(unique("lake-taken-lag"));
    std::fs::write(&lag, "600000").unwrap();
    let settings = Settings {
        switch: std::time::Duration::from_secs(5),
        lag_file: Some(lag.clone()),
        ..Default::default()
    };
    let mover = Mover::new(
        a.zeros.clone(),
        a.zeros[0].groups(),
        settings,
        Arc::new(SystemClock),
    )
    .through_record(opener(&record), mover_of(&record));
    let taken = record.to_string();
    let took = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(700));
        take_items_of(&taken, 1, "lake-1-next")
    });
    let asked = std::time::Instant::now();
    let ran = mover.run(&range, 0, &Asked::default());
    let waited = asked.elapsed();
    took.join().unwrap();
    std::fs::remove_file(&lag).unwrap();
    assert_eq!(recorded(&record, &range), (1, None), "undone: {ran:?}");
    assert!(waited < std::time::Duration::from_secs(4), "{waited:?}");
}

/// An undo waits for no raise: its source, let go or still open below its
/// row's token, is served again though its group's take is not raised.
#[test]
fn an_undo_does_not_wait_for_the_sources_take() {
    for point in ["lake.move.intended", "lake.switch.let-go"] {
        let (url, zero, range, record) = seated_lake("lake-undo-unraised");
        let first =
            mover(&zero, Settings::default()).through_record(opener(&record), mover_of(&record));
        stopped_at(&first, point, &range, 1);
        assert_eq!(recorded(&record, &range), (0, Some((1, 0))), "{point}");
        lowered(&record);
        let one = of_one(&url);
        let next = mover(&one, Settings::default())
            .through_record(opener(&record), seat_of(&record, "lake-0-next", 1));
        let (_, epoch, generation, _) = range_row(&url, &range);
        let token = now(&record, &range).token;
        assert!((generation as u32, epoch as u64) < (token.generation, token.epoch));
        next.finish_or_undo();
        assert_eq!(recorded(&record, &range), (0, None), "{point}: undone");
        assert_eq!(range_row(&url, &range).3, "open", "{point}");
        assert_eq!(one.item_served(&range), Ok(()), "{point}");
    }
}

/// Past a lowered count the mover raises the head it moves on from only
/// where that is let go exactly at the row's close: any other is held, the
/// record not written, until the count is raised again.
#[test]
fn a_range_let_go_under_an_older_token_off_its_close_is_held_past_a_lowered_count() {
    let (urls, range, record) = past_the_count("lake-off-close");
    let was = "UPDATE lake_partition SET writer_group = 1 WHERE dataset = $1";
    session(&urls[0]).execute(was, &[&range]).unwrap();
    session(&record)
        .execute(
            "UPDATE ownership_assignment SET closed_sequence = NULL WHERE item = $1",
            &[&range],
        )
        .unwrap();
    let one = of_one(&urls[0]);
    let next = mover(&one, Settings::default())
        .through_record(opener(&record), seat_of(&record, "lake-0-next", 1));
    let (row, held) = (now(&record, &range), range_row(&urls[0], &range));
    for _ in 0..2 {
        next.finish_or_undo();
        assert_eq!(now(&record, &range), row, "the record written");
        assert_eq!(range_row(&urls[0], &range), held, "its row changed");
    }
    let words = one.item_served(&range).expect_err("held");
    assert!(words.contains("to 2 again"), "{words}");
}

/// `act` on the range's row between the mover's intent of a move onward and
/// its raise: that raise then leaves the row as it is. Whether the token
/// was the older one still at the intent.
fn not_raised(what: &str, act: &'static str) {
    let (urls, range, record) = past_the_count("lake-onward-raise");
    session(&urls[0])
        .execute(
            "UPDATE lake_partition SET epoch = epoch - 1 WHERE dataset = $1",
            &[&range],
        )
        .unwrap();
    let one = of_one(&urls[0]);
    let next = mover(&one, Settings::default())
        .through_record(opener(&record), seat_of(&record, "lake-0-next", 1));
    let left = Arc::new(std::sync::Mutex::new(None));
    let (at, url, of, in_record) = (
        Arc::clone(&left),
        urls[0].to_string(),
        range.clone(),
        record.clone(),
    );
    points::arm(
        "lake.move.intended",
        &range,
        Arc::new(move |_: &str| {
            let row = |url: &str| {
                let read = "SELECT generation, epoch FROM lake_partition WHERE dataset = $1";
                let row = session(url).query_one(read, &[&of]).unwrap();
                (row.get::<_, i32>(0), row.get::<_, i64>(1))
            };
            let (held, token) = (row(&url), now(&in_record, &of).token);
            assert!(
                held < (token.generation as i32, token.epoch as i64),
                "raised before its intent"
            );
            session(&url).execute(act, &[&of]).unwrap();
            *at.lock().unwrap() = Some(row(&url));
            Ok(())
        }),
    );
    next.finish_or_undo();
    points::disarm("lake.move.intended", &range);
    let left = left.lock().unwrap().take().expect("intended");
    let (_, epoch, generation, _) = range_row(&urls[0], &range);
    assert_eq!((generation, epoch), left, "{what}");
    assert_eq!(recorded(&record, &range).0, 1, "{what}: not switched");
}

/// The mover raises the row it moves onward after its own intent, and only
/// one let go, exactly at the close and below the record's token.
#[test]
fn a_move_onward_raises_only_a_row_let_go_at_its_close_below_its_token() {
    not_raised(
        "open",
        "UPDATE lake_partition SET state = 'open' WHERE dataset = $1",
    );
    not_raised(
        "past its close",
        "UPDATE lake_partition SET head = head + 1 WHERE dataset = $1",
    );
    not_raised(
        "above",
        "UPDATE lake_partition SET epoch = epoch + 100 WHERE dataset = $1",
    );
}

/// `act` on the range's row between a move onward's last let-go and its
/// switch: looked at again, it is not switched.
fn not_switched(what: &str, act: &'static str) {
    let (urls, range, record) = past_the_count("lake-onward-look");
    let one = of_one(&urls[0]);
    let next = mover(&one, Settings::default())
        .through_record(opener(&record), seat_of(&record, "lake-0-next", 1));
    let (url, of) = (urls[0].to_string(), range.clone());
    let acted = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done = Arc::clone(&acted);
    points::arm(
        "lake.switch.let-go",
        &range,
        Arc::new(move |_: &str| {
            session(&url)
                .batch_execute(&act.replace("$1", &format!("'{of}'")))
                .unwrap();
            done.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }),
    );
    next.finish_or_undo();
    points::disarm("lake.switch.let-go", &range);
    assert!(acted.load(std::sync::atomic::Ordering::SeqCst), "{what}");
    assert_eq!(recorded(&record, &range).0, 1, "{what}: switched");
}

/// Opened again, as a failover that lost the let-go leaves it.
#[test]
fn a_move_onward_opened_again_before_its_switch_is_not_switched() {
    not_switched(
        "open",
        "UPDATE lake_partition SET state = 'open' WHERE dataset = $1",
    );
}

/// Let go and whole still, one row past the close it is switched at.
#[test]
fn a_move_onward_past_its_close_before_its_switch_is_not_switched() {
    not_switched(
        "past its close",
        "CREATE TEMP TABLE more AS SELECT * FROM lake_row WHERE partition = $1
          ORDER BY sequence DESC LIMIT 1;
         UPDATE more SET sequence = sequence + 1, row_key = row_key || '-more';
         INSERT INTO lake_row SELECT * FROM more;
         UPDATE lake_partition SET head = head + 1 WHERE dataset = $1",
    );
}

/// Let go at its close still, its rows gone.
#[test]
fn a_move_onward_short_of_its_rows_before_its_switch_is_not_switched() {
    not_switched("not whole", "DELETE FROM lake_row WHERE partition = $1");
}

/// Let go at its close still, under another token than the record's row's.
#[test]
fn a_move_onward_under_another_token_before_its_switch_is_not_switched() {
    not_switched(
        "another token",
        "UPDATE lake_partition SET epoch = epoch + 1 WHERE dataset = $1",
    );
}
