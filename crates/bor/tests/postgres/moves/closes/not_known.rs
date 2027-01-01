//! M2 2.3: what each asker of a change does where its answer was lost and
//! it is not known whether it landed. The record holds it, and no database
//! is let go of or opened again on a guess.

use super::*;
use meridian_bor::StoreError;
use meridian_changes::assignment::{Change, Moved, Mover as Holder, Set};
use meridian_changes::scratch::unanswered;

pub(super) fn made(record: &Scratch, partition: &str, change: &Change, by: &Holder) {
    let mut client = opener(record)().unwrap();
    let made = assignment::call(&mut client, &item(partition), change, by);
    assert!(matches!(made, Set::Won(_)), "{made:?}");
}

pub(super) fn intent(record: &Scratch, partition: &str, to: (u32, u32), by: &Holder) {
    let change = Change::Intent {
        read: now(record, partition),
        to,
        why: "a test's move".into(),
    };
    made(record, partition, &change, by);
}

pub(super) fn undone(record: &Scratch, partition: &str, by: &Holder) {
    let read = now(record, partition);
    made(record, partition, &Change::Abort { read }, by);
}

pub(super) fn next_holder(record: &Scratch) -> Holder {
    taken_by(record, "bor-0-next")
}

pub(super) fn not_known(said: &str) {
    assert!(said.contains("not known whether it landed"), "{said}");
}

/// A mover over the databases of `m`, its seat `by`'s, the record opened by
/// `open`.
pub(super) fn mover_opened_by(m: &MovedAcross, open: Arc<unanswered::Open>, by: Holder) -> Mover {
    mover_set(m, open, by, Settings::default())
}

/// The same, moving by `settings`.
pub(super) fn mover_set(
    m: &MovedAcross,
    open: Arc<unanswered::Open>,
    by: Holder,
    settings: Settings,
) -> Mover {
    Mover::new(
        m.stores.clone(),
        m.stores[0].groups(),
        settings,
        Arc::new(meridian_clock::SystemClock),
    )
    .through_record(open, Arc::new(move || Some(by.clone())))
}

/// An intent that landed and was undone by the seat's next holder: the move
/// is refused to be asked again, and its source is let go of nowhere.
#[test]
fn a_move_whose_intent_is_not_known_is_asked_again_and_lets_go_of_nothing() {
    let m = written_in_the_first("bor_unknown_intent", 2);
    let (record, partition) = (m.record.clone(), m.partition.clone());
    let by = mover_of(&record);
    super::super::movers::take_raised(&m.stores, &record, &by);
    let lost = unanswered::once(&record, "ownership_move_intent", {
        let (record, partition, by) = (record.clone(), partition.clone(), by.clone());
        move |_| {
            intent(&record, &partition, (1, 1), &by);
            undone(&record, &partition, &next_holder(&record));
        }
    });
    let mover = mover_opened_by(&m, lost.open(), by.clone());
    match mover.run(&partition, 1, &Asked::default()) {
        Err(StoreError::Unavailable(words)) => not_known(&words),
        other => panic!("not asked again: {other:?}"),
    }
    assert_eq!(head(&m.urls[0], &partition).3, "open");
    m.sweep("bor-0-last");
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (0, None));
    assert_eq!(head(&m.urls[0], &partition).3, "open");
}

/// A move that let go of nothing, its abort landed and the partition
/// then intended again by the seat's next holder: said not known, never that
/// it was not aborted, and the next sweep undoes what the record holds.
#[test]
fn a_moves_abort_that_is_not_known_leaves_the_record_to_the_next_sweep() {
    let m = written_in_the_first("bor_unknown_abort", 2);
    let (record, partition) = (m.record.clone(), m.partition.clone());
    let by = mover_of(&record);
    super::super::movers::take_raised(&m.stores, &record, &by);
    let lost = unanswered::once(&record, "ownership_move_abort", {
        let (record, partition, by) = (record.clone(), partition.clone(), by.clone());
        move |_| {
            undone(&record, &partition, &by);
            intent(&record, &partition, (1, 1), &next_holder(&record));
        }
    });
    let differ = std::env::temp_dir().join(unique("bor-abort-digest"));
    std::fs::write(&differ, "differ").unwrap();
    let settings = Settings {
        digest_file: Some(differ.clone()),
        ..Default::default()
    };
    let mover = mover_set(&m, lost.open(), by.clone(), settings);
    let said =
        super::looks::said_by(|| format!("{:?}", mover.run(&partition, 1, &Asked::default())));
    let _ = std::fs::remove_file(&differ);
    assert!(said.contains("not known aborted in the record"), "{said}");
    assert_eq!(head(&m.urls[0], &partition).3, "open");
    assert!(now(&record, &partition).moving_to.is_some());
    m.sweep("bor-0-last");
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (0, None));
    assert_eq!(head(&m.urls[0], &partition).3, "open");
}

/// The sweep's own abort, the same: it goes no further on that partition,
/// and the next one undoes it.
#[test]
fn a_sweeps_abort_that_is_not_known_is_left_to_the_next_sweep() {
    let m = written_in_the_first("bor_unknown_undo", 2);
    let (record, partition) = (m.record.clone(), m.partition.clone());
    let by = mover_of(&record);
    super::super::movers::take_raised(&m.stores, &record, &by);
    intent(&record, &partition, (1, 1), &by);
    let lost = unanswered::once(&record, "ownership_move_abort", {
        let (record, partition, by) = (record.clone(), partition.clone(), by.clone());
        move |_| {
            undone(&record, &partition, &by);
            intent(&record, &partition, (1, 1), &next_holder(&record));
        }
    });
    let mover = mover_opened_by(&m, lost.open(), by.clone());
    let said = super::looks::said_by(|| format!("{:?}", mover.finish_or_undo()));
    not_known(&said);
    assert_eq!(head(&m.urls[0], &partition).3, "open");
    assert!(now(&record, &partition).moving_to.is_some());
    m.sweep("bor-0-last");
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (0, None));
    assert_eq!(head(&m.urls[0], &partition).3, "open");
}

/// A switch that landed and whose partition the record then moved on: not
/// known, and its source, let go, is not opened again beside the target the
/// record names.
#[test]
fn a_move_whose_switch_is_not_known_leaves_its_source_let_go() {
    let m = written_in_the_first("bor_unknown_switch", 2);
    let (record, partition) = (m.record.clone(), m.partition.clone());
    let by = mover_of(&record);
    super::super::movers::take_raised(&m.stores, &record, &by);
    let source = Arc::clone(&m.stores[0]);
    let lost = unanswered::once(&record, "ownership_move_switch", {
        let (record, partition, by) = (record.clone(), partition.clone(), by.clone());
        move |_: &mut postgres::Client| {
            let switch = Change::Switch {
                read: now(&record, &partition),
                kind: Moved::Partition,
                closed_sequence: source.tip(&partition).unwrap().expect("a head").head,
            };
            made(&record, &partition, &switch, &by);
            let back = Change::Intent {
                read: now(&record, &partition),
                to: (0, 0),
                why: "a test's move back".into(),
            };
            made(&record, &partition, &back, &by);
        }
    });
    let mover = mover_opened_by(&m, lost.open(), by.clone());
    let said =
        super::looks::said_by(|| format!("{:?}", mover.run(&partition, 1, &Asked::default())));
    not_known(&said);
    assert_eq!(head(&m.urls[0], &partition).3, "let-go", "{said}");
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (1, Some((0, 0))));
}

/// A switch known not to have been made leaves the source let go for the
/// sweep, whose own, landed and moved on, is not known: opened nowhere.
#[test]
fn a_sweeps_switch_that_is_not_known_leaves_its_source_let_go() {
    let m = written_in_the_first("bor_unknown_finish", 2);
    let (record, partition) = (m.record.clone(), m.partition.clone());
    let by = mover_of(&record);
    super::super::movers::take_raised(&m.stores, &record, &by);
    let source = Arc::clone(&m.stores[0]);
    let lost = unanswered::once(&record, "ownership_move_switch", |_| {});
    let mover = mover_opened_by(&m, lost.open(), by.clone());
    let said =
        super::looks::said_by(|| format!("{:?}", mover.run(&partition, 1, &Asked::default())));
    assert!(said.contains("not made: its answer was lost"), "{said}");
    assert_eq!(head(&m.urls[0], &partition).3, "let-go", "{said}");
    assert!(now(&record, &partition).moving_to.is_some());
    drop(lost);
    let lost = unanswered::once(&record, "ownership_move_switch", {
        let (record, partition, by) = (record.clone(), partition.clone(), by.clone());
        move |_: &mut postgres::Client| {
            let switch = Change::Switch {
                read: now(&record, &partition),
                kind: Moved::Partition,
                closed_sequence: source.tip(&partition).unwrap().expect("a head").head,
            };
            made(&record, &partition, &switch, &by);
            let back = Change::Intent {
                read: now(&record, &partition),
                to: (0, 0),
                why: "a test's move back".into(),
            };
            made(&record, &partition, &back, &by);
        }
    });
    let mover = mover_opened_by(&m, lost.open(), by.clone());
    let said = super::looks::said_by(|| format!("{:?}", mover.finish_or_undo()));
    not_known(&said);
    assert_eq!(head(&m.urls[0], &partition).3, "let-go", "{said}");
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (1, Some((0, 0))));
}
