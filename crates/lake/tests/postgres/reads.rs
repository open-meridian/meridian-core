//! B1 rows part 5, track R: the lake's reads by the ownership record (M2
//! section 5 rules 2 to 4 and 8; 4.2; 6.1; T7, T12): a read is routed by the
//! record's map, a cache of its feed, and never by asking a database where a
//! range is; a read a move went by is read again once with a fresh map, or
//! refused, never answered without a range's rows; a record that does not
//! answer refuses where the map must be read, naming the control database.

use super::moves::{mover_of, now, opener, record_of};
use super::*;
use std::sync::atomic::AtomicBool;

use meridian_changes::assignment::Seated;
use meridian_changes::groups::Groups;
use meridian_changes::moves::points;
use meridian_changes::seat::CONTROL_SILENT;
use meridian_lake::partition_moves::{Asked, Ended, Mover, OpenRecord};
use meridian_lake::spread::Spread;
use meridian_lake::store::StoreError;

/// [`across`]'s dataset, the record holding it at group 0 in database 0,
/// moved through the record to group 1 in database 1: the lake, the
/// record, its mover and the mover's seat.
fn moved_away(tag: &str) -> (Across, Scratch, Arc<Mover>, Arc<Seated>) {
    let a = across(tag, false);
    let record = record_of(&format!("{tag}_record"), &a.dataset, 2, (0, 0));
    let seated = mover_of(&record);
    let mover = Arc::new(
        a.mover()
            .through_record(opener(&record), Arc::clone(&seated)),
    );
    let away = mover.run(&a.dataset, 1, &Asked::default());
    assert!(matches!(away, Ok(Ended::Moved(_))), "moved away: {away:?}");
    let row = now(&record, &a.dataset);
    assert_eq!((row.writer_group, row.database), (1, Some(1)));
    (a, record, mover, seated)
}

/// A reader of group 0 over both databases, its own view, the record
/// `open` reads wired into its stores.
fn reader(a: &Across, open: Arc<OpenRecord>, seated: &Arc<Seated>) -> Spread {
    let groups = Groups::new(0, 2).unwrap();
    let stores = stores_of(&a.urls, groups, 4);
    for store in &stores {
        store.places_through_record(Arc::clone(&open), Arc::clone(seated));
    }
    Spread::new(stores, groups)
}

/// The record at `record`, silent once the flag is set: every session on
/// it refused, as a control database that does not answer.
fn silenceable(record: &Scratch) -> (Arc<OpenRecord>, Arc<AtomicBool>) {
    let silent = Arc::new(AtomicBool::new(false));
    let (record, quiet) = (record.clone(), Arc::clone(&silent));
    let open: Arc<OpenRecord> = Arc::new(move || {
        if quiet.load(Ordering::SeqCst) {
            return Err("a test's control database does not answer".into());
        }
        postgres::Client::connect(&record, postgres::NoTls).map_err(|failed| failed.to_string())
    });
    (open, silent)
}

/// `dataset` moved by `mover` to writer group `to` at `lake.read.routed`,
/// the first `times` times a read of it is routed: answers how many moves
/// were made.
fn moved_under_reads(
    mover: &Arc<Mover>,
    dataset: &str,
    to: &'static [u32],
) -> Arc<std::sync::atomic::AtomicUsize> {
    let made = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (mover, moving, counted) = (Arc::clone(mover), dataset.to_string(), Arc::clone(&made));
    points::arm(
        "lake.read.routed",
        dataset,
        Arc::new(move |_: &str| -> Result<(), String> {
            let n = counted.load(Ordering::SeqCst);
            if let Some(group) = to.get(n) {
                let ran = mover.run(&moving, *group, &Asked::default());
                assert!(matches!(ran, Ok(Ended::Moved(_))), "moved: {ran:?}");
                counted.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }),
    );
    made
}

/// T7 (M2 section 8; section 5 rule 4; the review of 2026-11-23, finding
/// 1): a range moved between databases between a read's routing and its
/// rows, the read routed by the record's map. The database the map named
/// answers nothing of it, let go there; the read is discarded and made
/// again once with the map followed to the record's last change, and
/// answers the range's rows from where it went. Before, a read was routed
/// by every database's rows and refused: never read again.
#[test]
fn a_read_a_move_went_by_is_read_again_by_the_records_map_and_answered_whole() {
    let (a, record, mover, seated) = moved_away("lake-t7-again");
    let reader = reader(&a, opener(&record), &seated);
    reader.read_owners_again().unwrap();
    assert_eq!(
        latest_keys(&reader, &a.dataset, &a.low).unwrap(),
        ["l0"],
        "read where it went"
    );
    let made = moved_under_reads(&mover, &a.dataset, &[0]);
    let read = latest_keys(&reader, &a.dataset, &a.low);
    points::disarm("lake.read.routed", &a.dataset);
    assert_eq!(made.load(Ordering::SeqCst), 1, "moved home under the read");
    assert_eq!(
        read.map_err(|failed| format!("{failed:?}")),
        Ok(vec!["l0".to_string()]),
        "read again by the record's map and answered whole"
    );
    let row = now(&record, &a.dataset);
    assert_eq!((row.writer_group, row.database), (0, Some(0)));
}

/// T7, a move under each try (section 5 rule 4: "read again once ..., then
/// refused retryably"): the read is refused UNAVAILABLE, never answered
/// without the range's rows, and asked again answers whole.
#[test]
fn a_read_each_of_whose_tries_a_move_went_by_is_refused_and_asked_again_answers_whole() {
    let (a, record, mover, seated) = moved_away("lake-t7-twice");
    let reader = reader(&a, opener(&record), &seated);
    reader.read_owners_again().unwrap();
    assert_eq!(latest_keys(&reader, &a.dataset, &a.low).unwrap(), ["l0"]);
    let made = moved_under_reads(&mover, &a.dataset, &[0, 1]);
    let read = latest_keys(&reader, &a.dataset, &a.low);
    points::disarm("lake.read.routed", &a.dataset);
    assert_eq!(made.load(Ordering::SeqCst), 2, "moved under both tries");
    match read {
        Err(StoreError::Unavailable(words)) => {
            assert!(words.contains("ask again"), "refused retryably: {words}")
        }
        other => panic!("a read both of whose tries a move went by: {other:?}"),
    }
    assert_eq!(
        latest_keys(&reader, &a.dataset, &a.low).unwrap(),
        ["l0"],
        "asked again, answered whole"
    );
}

/// T12 (M2 6.1; section 5 rule 8), a read's half: a member wired to a
/// record that does not answer, holding no map of the lake's items yet,
/// refuses a read retryably, naming the control database: never routed by
/// asking the databases, never answered as no row. Before, it was routed by
/// every database's rows and answered.
#[test]
fn a_read_with_no_map_and_the_record_silent_is_refused_naming_the_control_database() {
    let (a, record, _mover, seated) = moved_away("lake-t12-cold");
    let (open, silent) = silenceable(&record);
    let reader = reader(&a, open, &seated);
    silent.store(true, Ordering::SeqCst);
    match latest_keys(&reader, &a.dataset, &a.low) {
        Err(StoreError::Unavailable(words)) => assert!(
            words.contains(CONTROL_SILENT),
            "refused, naming the control database: {words}"
        ),
        other => panic!("read with no map and the record silent: {other:?}"),
    }
    silent.store(false, Ordering::SeqCst);
    assert_eq!(latest_keys(&reader, &a.dataset, &a.low).unwrap(), ["l0"]);
}

/// T12, a read's half (M2 6.1: "commits and reads go on under the tokens
/// members hold"): with the record silent, a member holding the map reads
/// on under it; a read a move went by, which needs the map read again, is
/// refused retryably naming the control database. Before, the second was
/// refused without naming it.
#[test]
fn with_the_record_silent_reads_go_on_under_the_map_held_and_one_a_move_went_by_names_it() {
    let (a, record, mover, seated) = moved_away("lake-t12-warm");
    let (open, silent) = silenceable(&record);
    let reader = reader(&a, open, &seated);
    reader.read_owners_again().unwrap();
    assert_eq!(latest_keys(&reader, &a.dataset, &a.low).unwrap(), ["l0"]);
    silent.store(true, Ordering::SeqCst);
    assert_eq!(
        latest_keys(&reader, &a.dataset, &a.low).unwrap(),
        ["l0"],
        "read on under the map held"
    );
    let made = moved_under_reads(&mover, &a.dataset, &[0]);
    let read = latest_keys(&reader, &a.dataset, &a.low);
    points::disarm("lake.read.routed", &a.dataset);
    assert_eq!(made.load(Ordering::SeqCst), 1);
    match read {
        Err(StoreError::Unavailable(words)) => assert!(
            words.contains(CONTROL_SILENT),
            "refused, naming the control database: {words}"
        ),
        other => panic!("a read a move went by, the record silent: {other:?}"),
    }
    silent.store(false, Ordering::SeqCst);
    assert_eq!(latest_keys(&reader, &a.dataset, &a.low).unwrap(), ["l0"]);
}

/// M2 section 9 (`standing_of`, `follow_owners`; 4.5's "never probe" for
/// a range): with the record wired, a read of a range the record names in
/// database 1 asks database 1 alone, whatever the member's view says --
/// database 0, which held it before its move, does not answer, and the
/// read is answered at once. Before, a member whose view predated the move
/// asked database 0 first, and waited on it.
#[test]
fn with_the_record_wired_a_read_asks_no_database_the_record_does_not_name() {
    let (a, record, _mover, seated) = moved_away("lake-no-probe");
    let reader = Arc::new(reader(&a, opener(&record), &seated));
    let (release, locker) = super::moves::silenced(&a.urls[0]);
    let (said, answered) = std::sync::mpsc::channel();
    let (asking, dataset, low) = (Arc::clone(&reader), a.dataset.clone(), a.low.clone());
    let read = std::thread::spawn(move || {
        let _ = said.send(latest_keys(&asking, &dataset, &low).map_err(|f| format!("{f:?}")));
    });
    let got = answered.recv_timeout(std::time::Duration::from_secs(10));
    drop(release);
    locker.join().unwrap();
    read.join().unwrap();
    assert_eq!(
        got.map_err(|_| "not answered within 10 s: database 0 was asked".to_string()),
        Ok(Ok(vec!["l0".to_string()])),
        "read in database 1 alone"
    );
}
