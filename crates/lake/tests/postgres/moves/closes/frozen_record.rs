//! M2 2.3, 4.2, 6.1: the record silent on a change's session, as a control
//! database that took the call and answers nothing. The change is given up
//! on in time as not known, whether it landed or not, and the next move is
//! not held.

use super::not_known::{intent, not_known, said_by};
use super::*;
use meridian_changes::scratch::unanswered::Frozen;
use meridian_changes::seat::CONTROL_SILENT;

/// A change's time and its read-back's, 5.75 s, with room for a few reads
/// of the record after it, 750 ms each.
const IN_TIME: std::time::Duration = std::time::Duration::from_secs(12);

/// What `act` says, in time.
fn in_time(act: impl FnOnce() -> String + Send + 'static) -> String {
    let (say, said) = std::sync::mpsc::channel();
    std::thread::spawn(move || say.send(said_by(act)));
    said.recv_timeout(IN_TIME).expect("held by a silent record")
}

/// `partition` moved by `mover`, `frozen` from the change of it on: refused
/// in time as not known, and the next move in time as the record is silent.
fn frozen_under(mover: Mover, partition: &str, frozen: &Frozen) {
    let mover = Arc::new(mover);
    let run = || {
        let (mover, partition) = (Arc::clone(&mover), partition.to_string());
        in_time(move || format!("{:?}", mover.run(&partition, 1, &Asked::default())))
    };
    not_known(&run());
    // The lock every move takes is let go of.
    assert!(run().contains(CONTROL_SILENT));
    frozen.answers();
}

#[test]
fn a_moves_intent_on_a_frozen_record_is_not_known_and_holds_no_move() {
    let (a, record, partition) = across_recorded("lake_frozen_intent");
    let frozen = Frozen::at(&record, "ownership_move_intent");
    let mover = a.mover().through_record(frozen.open(), mover_of(&record));
    frozen_under(mover, &partition, &frozen);
    sweep(&a, &record);
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (0, None));
    assert_eq!(range_row(&a.urls[0], &partition).3, "open");
}

#[test]
fn a_moves_switch_on_a_frozen_record_is_not_known_and_holds_no_move() {
    let (a, record, partition) = across_recorded("lake_frozen_switch");
    let frozen = Frozen::at(&record, "ownership_move_switch");
    let mover = a.mover().through_record(frozen.open(), mover_of(&record));
    frozen_under(mover, &partition, &frozen);
    assert_eq!(range_row(&a.urls[0], &partition).3, "let-go");
    sweep(&a, &record);
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (1, None));
}

#[test]
fn a_moves_abort_on_a_frozen_record_is_not_known_and_holds_no_move() {
    let (url, zero, partition, record) = seated_lake("lake_frozen_abort");
    let frozen = Frozen::at(&record, "ownership_move_abort");
    let differ = std::env::temp_dir().join(unique("lake-frozen-digest"));
    std::fs::write(&differ, "differ").unwrap();
    let settings = Settings {
        digest_file: Some(differ.clone()),
        ..Default::default()
    };
    let moves = mover(&zero, settings).through_record(frozen.open(), mover_of(&record));
    frozen_under(moves, &partition, &frozen);
    let _ = std::fs::remove_file(&differ);
    mover(&zero, Settings::default())
        .through_record(opener(&record), taken_by(&record, "lake-0-last"))
        .finish_or_undo();
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (0, None));
    assert_eq!(range_row(&url, &partition).3, "open");
}

/// The sweep's own abort holds the lock every move takes, no longer.
#[test]
fn a_sweeps_abort_on_a_frozen_record_is_not_known_and_holds_no_move() {
    let (a, record, partition) = across_recorded("lake_frozen_undo");
    let seat = mover_of(&record);
    intent(&record, &partition, (1, 1), &seat().expect("seated"));
    let frozen = Frozen::at(&record, "ownership_move_abort");
    let mover = a.mover().through_record(frozen.open(), seat);
    not_known(&in_time(move || format!("{:?}", mover.finish_or_undo())));
    frozen.answers();
    sweep(&a, &record);
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (0, None));
}

/// A move asked by hand in the minute's wait, the record silent from its
/// switch on, its source let go: the thread that ran it wakes the sweep,
/// and the product's loop ends the move within the hold of the record's
/// answering.
#[test]
fn a_move_by_hand_left_by_a_silent_record_is_ended_as_it_answers() {
    use meridian_lake::partition_moves::{serve, MOVE_PARTITION};
    use std::time::{Duration, Instant};
    let (a, record, partition) = across_recorded("lake_frozen_by_hand");
    let frozen = Frozen::at(&record, "ownership_move_switch");
    let mover = Arc::new(a.mover().through_record(frozen.open(), mover_of(&record)));
    let bus = Arc::new(meridian_bus::Bus::single(
        "lake-by-hand",
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    serve(&bus, &mover);
    let (say, said) = std::sync::mpsc::channel();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let hold = Duration::from_secs(meridian_changes::moves::HOLD_SECONDS);
    let wake = mover.wake();
    let looks = meridian_changes::moves::looks::sweep_forever(hold, wake, move || {
        let swept = mover.look();
        let _ = say.send((swept.standing, format!("{swept:?}")));
        swept.standing
    });
    runtime.spawn(looks);
    let swept = || said.recv_timeout(Duration::from_secs(120)).expect("swept");
    let first = swept();
    assert_eq!(first.0, Some(0), "{first:?}");
    let request = meridian_domain::v1::MoveLakePartitionRequest {
        partition: partition.clone(),
        target_group: 1,
        reason: "group 0 is being serviced".into(),
    };
    let person = meridian_bus::Stamp {
        acting_for_subject: "a deployment admin".into(),
        ..Default::default()
    };
    let asked = bus.call_stamped(
        MOVE_PARTITION,
        "meridian.v1.MoveLakePartitionRequest",
        prost::Message::encode_to_vec(&request),
        None,
        Some(Duration::from_secs(20)),
        &person,
    );
    runtime.block_on(asked).expect("the move is begun");
    // Woken as the move ended, the record silent still.
    let woken = swept();
    assert_eq!(woken.0, None, "{woken:?}");
    assert!(now(&record, &partition).moving_to.is_some());
    assert_eq!(range_row(&a.urls[0], &partition).3, "let-go");
    frozen.answers();
    let answered = Instant::now();
    let next = loop {
        let (standing, next) = swept();
        if standing == Some(0) {
            break next;
        }
    };
    let took = answered.elapsed();
    assert_eq!(now(&record, &partition).moving_to, None, "{next}");
    assert!(took < hold, "{took:?} {next}");
}

/// Two of group 0's ranges, in the record's order, each row open and its
/// range let go: each owed its open.
fn two_owed_opens(tag: &str) -> (Across, Scratch, [String; 2]) {
    let (a, record, first) = across_recorded(tag);
    let second = (0..)
        .map(|n| format!("{first}-{n}"))
        .find(|range| meridian_changes::groups::owner(range, 2) == 0)
        .unwrap();
    a.zero
        .record(&second, vec![trade(&second, "s", "BTC-USD", 31)], 4_000)
        .unwrap();
    a.zeros[0].pin_owners().unwrap();
    assignment::seed(&mut session(&record), &item(&second), 0, 0, 1).unwrap();
    let owed = [first, second];
    for range in &owed {
        set_state(&a, range, "let-go");
    }
    (a, record, owed)
}

fn set_state(a: &Across, range: &str, state: &str) {
    let set = "UPDATE lake_partition SET state = $2 WHERE dataset = $1";
    let changed = session(&a.urls[0]).execute(set, &[&range, &state]).unwrap();
    assert_eq!(changed, 1, "{range}");
}

/// The record silent from the first of two owed opens on, none seen moving:
/// how many moves stand is not known, never none.
#[test]
fn a_sweep_cut_short_by_a_silent_record_does_not_say_none_stands() {
    let (a, record, owed) = two_owed_opens("lake_silent_owed");
    let frozen = Frozen::at(&record, "ownership_item_now");
    let mover = a.mover().through_record(frozen.open(), mover_of(&record));
    let swept = mover.look();
    frozen.answers();
    assert_eq!(swept.standing, None, "{swept:?}");
    for range in &owed {
        assert_eq!(range_row(&a.urls[0], range).3, "let-go");
    }
}

/// Another's lock on the record's row of one range: what asks for that row
/// is not answered in time, and the record is not silent, so the other
/// range's owed open is made in the same sweep.
#[test]
fn a_locked_row_of_one_range_hides_no_other() {
    let (a, record, [locked, other]) = two_owed_opens("lake_locked_row");
    let mut holding = session(&record);
    let mut held = holding.transaction().unwrap();
    held.query_one(
        "SELECT 1 FROM ownership_assignment WHERE store = 'lake' AND item = $1 FOR UPDATE",
        &[&locked],
    )
    .unwrap();
    let swept = (a.mover().through_record(opener(&record), mover_of(&record))).look();
    assert_eq!(range_row(&a.urls[0], &locked).3, "let-go", "{swept:?}");
    assert_eq!(range_row(&a.urls[0], &other).3, "open", "{swept:?}");
}

/// Two of group 0's ranges, the first moving `to` with its row here as
/// `state` and its row of the record locked by another, the other owed its
/// open: the sweep leaves the first as it is and makes the other's open,
/// having waited as a read does, not as a change.
fn a_locked_row_of_a_move_hides_no_other(tag: &str, to: (u32, u32), state: &str) {
    use meridian_changes::as_read::{LISTS_WITHIN, ROW_LOCKED};
    let (a, record, [locked, other]) = two_owed_opens(tag);
    set_state(&a, &locked, state);
    let seat = mover_of(&record);
    intent(&record, &locked, to, &seat().expect("seated"));
    if state == "let-go" {
        // Short of its last move's close: never finished there, undone.
        let closed = "UPDATE ownership_assignment SET closed_sequence = 9999
                       WHERE store = 'lake' AND item = $1";
        session(&record).execute(closed, &[&locked]).unwrap();
    }
    let mut holding = session(&record);
    let mut held = holding.transaction().unwrap();
    held.query_one(
        "SELECT 1 FROM ownership_assignment WHERE store = 'lake' AND item = $1 FOR UPDATE",
        &[&locked],
    )
    .unwrap();
    let mover = a.mover().through_record(opener(&record), seat);
    let began = std::time::Instant::now();
    let said = said_by(|| format!("{:?}", mover.look()));
    let took = began.elapsed();
    drop(held);
    assert_eq!(range_row(&a.urls[0], &locked).3, state, "{said}");
    assert!(now(&record, &locked).moving_to.is_some(), "{said}");
    assert_eq!(range_row(&a.urls[0], &other).3, "open", "{took:?} {said}");
    assert!(
        said.contains(ROW_LOCKED) && !said.contains(CONTROL_SILENT),
        "{said}"
    );
    assert!(said.contains("standing: Some(1)"), "{said}");
    assert!(took < LISTS_WITHIN, "{took:?} {said}");
}

/// The move's source not let go: undone by the record's abort alone.
#[test]
fn a_locked_row_of_a_move_not_let_go_hides_no_other() {
    a_locked_row_of_a_move_hides_no_other("lake_locked_moving", (1, 1), "open");
}

/// The move let go within its database, and short of its last one's close:
/// undone with no act under its row's lock before the abort.
#[test]
fn a_locked_row_of_a_move_let_go_within_its_database_hides_no_other() {
    a_locked_row_of_a_move_hides_no_other("lake_locked_let_go", (1, 0), "let-go");
}

/// A row locked as the sweep's change of it is under way, and locked still
/// at its read-back: whether the change landed is not known, and the record
/// is not silent, so the other range's owed open is made.
#[test]
fn a_row_locked_at_a_changes_read_back_hides_no_other() {
    use meridian_changes::as_read::ROW_LOCKED;
    let (a, record, [undone, other]) = two_owed_opens("lake_locked_read_back");
    set_state(&a, &undone, "open");
    let seat = mover_of(&record);
    intent(&record, &undone, (1, 1), &seat().expect("seated"));
    let locks = format!(
        "BEGIN; SELECT 1 FROM ownership_assignment WHERE store = 'lake' AND item = '{undone}' \
         FOR UPDATE"
    );
    let (swept, over) = std::sync::mpsc::channel::<()>();
    let lost = meridian_changes::scratch::unanswered::once(
        &record,
        "ownership_move_abort",
        move |client| {
            client.batch_execute(&locks).expect("locked");
            let _ = over.recv_timeout(IN_TIME * 2);
            client.batch_execute("ROLLBACK").expect("let go of");
        },
    );
    let mover = a.mover().through_record(lost.open(), seat);
    let said = said_by(|| format!("{:?}", mover.look()));
    drop(swept);
    assert!(
        said.contains("not known whether it landed") && said.contains(ROW_LOCKED),
        "{said}"
    );
    assert_eq!(range_row(&a.urls[0], &other).3, "open", "{said}");
}

/// A change whose answer is lost and whose read-back answers, its row changed
/// meanwhile: its words name the record's silence, and it is not silent. The range after it
/// has its owed open made in the same sweep.
#[test]
fn a_change_read_back_is_no_silent_record() {
    let (a, record, [undone, other]) = two_owed_opens("lake_read_back");
    set_state(&a, &undone, "open");
    let seat = mover_of(&record);
    intent(&record, &undone, (1, 1), &seat().expect("seated"));
    let a_second = std::time::Duration::from_secs(1);
    let raised = format!(
        "UPDATE ownership_assignment SET epoch = epoch + 1 WHERE store = 'lake' AND item = '{undone}'"
    );
    let lost = meridian_changes::scratch::unanswered::once(
        &record,
        "ownership_move_abort",
        move |client| {
            client.batch_execute(&raised).expect("changed");
            // Past the time a change has: given up on, its session open.
            std::thread::sleep(meridian_changes::as_read::LISTS_WITHIN + a_second);
        },
    );
    let swept = a.mover().through_record(lost.open(), seat).look();
    assert!(now(&record, &undone).moving_to.is_some(), "{swept:?}");
    assert_eq!(range_row(&a.urls[0], &other).3, "open", "{swept:?}");
}

/// Another's lock on writer group 1's seat, which the token of each of its
/// ranges reads: three of them are left as they are, and waited for once in
/// all. The range of group 0 after them in the record's order has its owed
/// open made in the same sweep, which ends within one ask's time and a margin.
#[test]
fn a_locked_seat_of_one_group_is_waited_for_once_in_a_sweep() {
    use meridian_changes::as_read::ANSWERS_WITHIN;
    let (a, record, zeros) = across_recorded("lake_locked_seat");
    let ones: Vec<String> = (0..)
        .map(|n| format!("a{n}-{zeros}"))
        .filter(|range| meridian_changes::groups::owner(range, 2) == 1)
        .take(3)
        .collect();
    let mut client = session(&record);
    for one in &ones {
        a.one
            .record(one, vec![trade(one, "s", "BTC-USD", 31)], 4_000)
            .unwrap();
        assignment::seed(&mut client, &item(one), 1, 1, 1).unwrap();
    }
    a.zeros[1].pin_owners().unwrap();
    let set = |d: usize, range: &str| {
        let let_go = "UPDATE lake_partition SET state = 'let-go' WHERE dataset = $1";
        let changed = session(&a.urls[d]).execute(let_go, &[&range]).unwrap();
        assert_eq!(changed, 1, "{range}");
    };
    ones.iter().for_each(|one| set(1, one));
    set(0, &zeros);
    let mover = a.mover().through_record(opener(&record), mover_of(&record));
    let mut held = client.transaction().unwrap();
    held.query_one(
        "SELECT 1 FROM ownership_seat WHERE store = 'lake' AND writer_group = 1 FOR UPDATE",
        &[],
    )
    .unwrap();
    let began = std::time::Instant::now();
    let swept = mover.look();
    let took = began.elapsed();
    assert_eq!(range_row(&a.urls[0], &zeros).3, "open", "{swept:?}");
    for one in &ones {
        assert_eq!(range_row(&a.urls[1], one).3, "let-go", "{swept:?}");
    }
    assert_eq!(swept.standing, Some(0), "{swept:?}");
    assert!(took < ANSWERS_WITHIN * 2, "{took:?} {swept:?}");
}
