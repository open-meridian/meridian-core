//! M2 2.3, 4.2, 6.1: the record silent on a change's session, as a control
//! database that took the call and answers nothing. The change is given up
//! on in time as not known, whether it landed or not, and the next move is
//! not held.

use super::not_known::{intent, mover_opened_by, mover_set, not_known};
use super::*;
use meridian_changes::scratch::unanswered::Frozen;
use meridian_changes::seat::CONTROL_SILENT;

/// A change's time and its read-back's, 5.75 s, with room for a few reads
/// of the record after it, 750 ms each.
const IN_TIME: std::time::Duration = std::time::Duration::from_secs(12);

/// What `act` says, in time.
fn in_time(act: impl FnOnce() -> String + Send + 'static) -> String {
    let (say, said) = std::sync::mpsc::channel();
    std::thread::spawn(move || say.send(super::looks::said_by(act)));
    said.recv_timeout(IN_TIME).expect("held by a silent record")
}

/// `partition` moved, the record silent from `function` on; then, the
/// record answering again, undone or finished by the next sweep.
fn frozen(tag: &str, function: &str, settings: Settings, landed: bool) {
    let m = written_in_the_first(tag, 2);
    let (record, partition) = (m.record.clone(), m.partition.clone());
    let by = mover_of(&record);
    super::super::movers::take_raised(&m.stores, &record, &by);
    let frozen = Frozen::at(&record, function);
    let mover = Arc::new(mover_set(&m, frozen.open(), by.clone(), settings));
    let run = |mover: &Arc<Mover>| {
        let (mover, partition) = (Arc::clone(mover), partition.clone());
        in_time(move || format!("{:?}", mover.run(&partition, 1, &Asked::default())))
    };
    not_known(&run(&mover));
    // The lock every move takes is let go of: refused as the record is
    // silent, and in time.
    assert!(run(&mover).contains(CONTROL_SILENT));
    frozen.answers();
    m.sweep("bor-0-last");
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (u32::from(landed), None));
}

#[test]
fn a_moves_intent_on_a_frozen_record_is_not_known_and_holds_no_move() {
    frozen(
        "bor_frozen_intent",
        "ownership_move_intent",
        Settings::default(),
        false,
    );
}

#[test]
fn a_moves_switch_on_a_frozen_record_is_not_known_and_holds_no_move() {
    frozen(
        "bor_frozen_switch",
        "ownership_move_switch",
        Settings::default(),
        true,
    );
}

#[test]
fn a_moves_abort_on_a_frozen_record_is_not_known_and_holds_no_move() {
    let differ = std::env::temp_dir().join(unique("bor-frozen-digest"));
    std::fs::write(&differ, "differ").unwrap();
    let settings = Settings {
        digest_file: Some(differ.clone()),
        ..Default::default()
    };
    frozen("bor_frozen_abort", "ownership_move_abort", settings, false);
    let _ = std::fs::remove_file(&differ);
}

/// The sweep's own abort holds the lock every move takes, no longer.
#[test]
fn a_sweeps_abort_on_a_frozen_record_is_not_known_and_holds_no_move() {
    let m = written_in_the_first("bor_frozen_undo", 2);
    let (record, partition) = (m.record.clone(), m.partition.clone());
    let by = mover_of(&record);
    super::super::movers::take_raised(&m.stores, &record, &by);
    intent(&record, &partition, (1, 1), &by);
    let frozen = Frozen::at(&record, "ownership_move_abort");
    let mover = mover_opened_by(&m, frozen.open(), by.clone());
    not_known(&in_time(move || format!("{:?}", mover.finish_or_undo())));
    frozen.answers();
    m.sweep("bor-0-last");
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (0, None));
}
