//! M2 4.2, 6.1; CTO 1228e, 4: a mover's login that lacks its right on the
//! record, for a moment or for good. To its asker that is an answer; to a
//! move under way it says nothing of its row, as a silent record does.

use super::*;
use meridian_changes::scratch::refusing::{Refusing, WORDS};

/// Refused as the move, its target's lag too great yet, asks whether its row
/// changed: it goes on, and its let-go asks again. Taken for the record's
/// answer, it would end the move there, aborted in the record.
#[test]
fn a_move_goes_on_past_a_session_refused_for_a_right() {
    let (_url, zero, partition, record) = seated_lake("lake_right_gate");
    let lags = std::env::temp_dir().join(unique("lake-right-lag"));
    std::fs::write(&lags, "60000").unwrap();
    let settings = Settings {
        lag_file: Some(lags.clone()),
        ..Default::default()
    };
    let refusing = Refusing::at(&record);
    let moves = mover(&zero, settings).through_record(refusing.open(), mover_of(&record));
    let (at, intended) = (Arc::clone(&refusing), std::sync::mpsc::channel());
    super::deposed::once_at("lake.move.intended", &partition, move || {
        let _ = intended.0.send(());
    });
    let ran = std::thread::scope(|on| {
        let moving = on.spawn(|| moves.run(&partition, 1, &Asked::default()));
        intended.1.recv().unwrap();
        // Waiting by now, and asking at each turn.
        std::thread::sleep(std::time::Duration::from_millis(500));
        at.refuses(1);
        let met = (0..100).any(|_| {
            std::thread::sleep(std::time::Duration::from_millis(50));
            at.met()
        });
        let _ = std::fs::remove_file(&lags);
        assert!(met, "no session asked for");
        moving.join().unwrap()
    });
    points::disarm("lake.move.intended", &partition);
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (1, None));
}

/// Refused from its source's let-go on: the move is left `moving` and its
/// source let go, nothing undone, and the next sweep that has the right
/// finishes it.
#[test]
fn a_move_let_go_and_refused_for_a_right_is_left_to_be_finished() {
    let (a, record, partition) = &across_recorded("lake_right_switch");
    let refusing = Refusing::at(record);
    let mover = a.mover().through_record(refusing.open(), mover_of(record));
    super::deposed::once_at("lake.switch.committed", partition, move || {
        refusing.refuses(usize::MAX)
    });
    let ran = format!("{:?}", mover.run(partition, 1, &Asked::default()));
    points::disarm("lake.switch.committed", partition);
    assert!(ran.starts_with("Err") && ran.contains(WORDS), "{ran}");
    assert!(now(record, partition).moving_to.is_some(), "{ran}");
    assert_eq!(range_row(&a.urls[0], partition).3, "let-go", "{ran}");
    sweep(a, record);
    let row = now(record, partition);
    assert_eq!((row.writer_group, row.moving_to), (1, None));
}
