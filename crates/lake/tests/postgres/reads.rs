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
pub(super) fn moved_away(tag: &str) -> (Across, Scratch, Arc<Mover>, Arc<Seated>) {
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
pub(super) fn reader(a: &Across, open: Arc<OpenRecord>, seated: &Arc<Seated>) -> Spread {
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

/// The seat of `store`'s group taken in the record by `holder` -- a failover
/// -- and the heads in its database raised to its items' tokens by it, as
/// its writer's take does (M2 4.1 steps 1 and 2).
pub(super) fn failed_over(record: &Scratch, store: &PostgresStore, holder: &str) {
    let seat = meridian_changes::seat::Seat {
        store: "lake".into(),
        writer_group: store.groups().mine(),
        writer_groups: 2,
    };
    let taken =
        meridian_changes::seat::take_items(&*opener(record), &seat, holder, "a test's failover")
            .unwrap();
    Store::take_over(
        store,
        &meridian_changes::TookOver {
            member: holder.into(),
            previous: String::new(),
            why: "a test's failover".into(),
            at_ns: 1,
            token: Some(taken.token),
            items: taken.items,
        },
    )
    .unwrap();
}

/// Group 1 failed over at `lake.read.routed`, the first `times` times a
/// read of `dataset` is routed (a new holder each time): answers how many.
fn failed_over_under_reads(
    a: &Across,
    record: &Scratch,
    times: usize,
) -> Arc<std::sync::atomic::AtomicUsize> {
    let made = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (record, store, counted) = (record.clone(), Arc::clone(&a.ones[1]), Arc::clone(&made));
    points::arm(
        "lake.read.routed",
        &a.dataset,
        Arc::new(move |_: &str| -> Result<(), String> {
            let n = counted.load(Ordering::SeqCst);
            if n < times {
                failed_over(&record, &store, &format!("lake-1-{n}"));
                counted.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }),
    );
    made
}

/// The head of `dataset` in database 1: its (generation, epoch).
fn head_token(a: &Across) -> (i32, i64) {
    let (_, epoch, generation, state) = super::moves::range_row(&a.urls[1], &a.dataset);
    assert_eq!(state, "open");
    (generation, epoch)
}

/// M2 section 5 rules 3 and 4, store side: a range's owner failed over
/// between a read's routing and its rows -- its head raised to the new
/// holder's token in the database the read goes to. The head read in the
/// answer's own snapshot is at a token the read was not routed by: the
/// answer is discarded and the read made again once with the map
/// followed, and answered under the token it was routed by. Green before
/// and after: no row was lost, and the answer was given either way.
#[test]
fn a_read_whose_ranges_owner_failed_over_under_it_is_answered_under_the_token_it_was_routed_by() {
    let (a, record, _mover, seated) = moved_away("lake-rule4-once");
    let reader = reader(&a, opener(&record), &seated);
    reader.read_owners_again().unwrap();
    assert_eq!(latest_keys(&reader, &a.dataset, &a.low).unwrap(), ["l0"]);
    let before = head_token(&a);
    let made = failed_over_under_reads(&a, &record, 1);
    let read = latest_keys(&reader, &a.dataset, &a.low);
    points::disarm("lake.read.routed", &a.dataset);
    assert_eq!(made.load(Ordering::SeqCst), 1, "failed over under the read");
    assert!(head_token(&a) > before, "the head raised: {before:?}");
    assert_eq!(
        read.map_err(|failed| format!("{failed:?}")),
        Ok(vec!["l0".to_string()])
    );
}

/// M2 section 5 rule 4 ("read again once with a fresh map, then refused
/// retryably"): a range's owner failed over under both tries of a read, its
/// head each time at a token the read was not routed by. The read is
/// refused UNAVAILABLE, never answered under a token it was not routed by,
/// and asked again answers. Before, the head's token was not read with the
/// rows and the read was answered.
#[test]
fn a_read_under_both_of_whose_tries_its_ranges_owner_failed_over_is_refused_retryably() {
    let (a, record, _mover, seated) = moved_away("lake-rule4-twice");
    let reader = reader(&a, opener(&record), &seated);
    reader.read_owners_again().unwrap();
    assert_eq!(latest_keys(&reader, &a.dataset, &a.low).unwrap(), ["l0"]);
    let made = failed_over_under_reads(&a, &record, 2);
    let read = latest_keys(&reader, &a.dataset, &a.low);
    points::disarm("lake.read.routed", &a.dataset);
    assert_eq!(
        made.load(Ordering::SeqCst),
        2,
        "failed over under both tries"
    );
    match read {
        Err(StoreError::Unavailable(words)) => assert!(
            words.contains("not the") && words.contains("ask again"),
            "refused retryably, naming the token: {words}"
        ),
        other => panic!("a read under both of whose tries its owner changed: {other:?}"),
    }
    assert_eq!(latest_keys(&reader, &a.dataset, &a.low).unwrap(), ["l0"]);
}

/// The lake's timer view a cache of the record's feed (M2 2.3; section 9,
/// the view "read on a timer"): where the record is wired, a member's look
/// at the writer groups follows the record's map and names each item's
/// group as the record does, asking no lake database -- database 0, which
/// held the range before its move, does not answer, and the look is made
/// at once. Before, every database's rows were read, and the look waited
/// on database 0.
#[test]
fn with_the_record_wired_the_timers_look_at_the_owners_follows_the_record_asking_no_lake_database()
{
    let (a, record, _mover, seated) = moved_away("lake-timer-feed");
    let reader = Arc::new(reader(&a, opener(&record), &seated));
    let groups = reader.own().groups();
    assert_eq!(groups.assigned(&a.dataset), None, "a view never read");
    let (release, locker) = super::moves::silenced(&a.urls[0]);
    let (said, answered) = std::sync::mpsc::channel();
    let looking = Arc::clone(&reader);
    let look = std::thread::spawn(move || {
        let _ = said.send(looking.read_owners_again().map_err(|f| format!("{f:?}")));
    });
    let got = answered.recv_timeout(std::time::Duration::from_secs(10));
    drop(release);
    locker.join().unwrap();
    look.join().unwrap();
    assert_eq!(
        got.map_err(|_| "not made within 10 s: a lake database was asked".to_string()),
        Ok(Ok(())),
        "the look made from the record alone"
    );
    assert_eq!(
        groups.assigned(&a.dataset),
        Some(1),
        "the record's group for it"
    );
}

/// The record at `record`, silent once told: each session asked for is
/// counted, waits while it is held and then fails, as one does at the
/// connect's bound.
#[derive(Default)]
struct HeldBack {
    silent: AtomicBool,
    held: AtomicBool,
    asked: std::sync::atomic::AtomicUsize,
}

fn held_back(record: &Scratch) -> (Arc<OpenRecord>, Arc<HeldBack>) {
    let back = Arc::new(HeldBack::default());
    let (record, told) = (record.clone(), Arc::clone(&back));
    let open: Arc<OpenRecord> = Arc::new(move || {
        if told.silent.load(Ordering::SeqCst) {
            told.asked.fetch_add(1, Ordering::SeqCst);
            while told.held.load(Ordering::SeqCst) {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            return Err("a test's control database does not answer".into());
        }
        postgres::Client::connect(&record, postgres::NoTls).map_err(|failed| failed.to_string())
    });
    (open, back)
}

impl HeldBack {
    /// The record silent, each session asked for held, and `look` made on
    /// a thread of its own: once it has asked for one.
    fn held_under<T: Send + 'static>(
        &self,
        look: impl FnOnce() -> T + Send + 'static,
    ) -> std::thread::JoinHandle<T> {
        self.held.store(true, Ordering::SeqCst);
        self.silent.store(true, Ordering::SeqCst);
        let look = std::thread::spawn(look);
        let by = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while self.asked.load(Ordering::SeqCst) == 0 {
            assert!(std::time::Instant::now() < by, "no session asked for");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        look
    }
}

/// M2 6.1 (DL 2026-12-25 02:12, the reads' 3): the member's timer follows
/// the record, which does not answer; a read of an item the map holds, and
/// a sum, are answered meanwhile. Before, both waited behind the timer's
/// look, and behind every read's that missed.
#[test]
fn a_read_of_an_item_the_map_holds_waits_for_no_look_at_a_silent_record() {
    let (a, record, _mover, seated) = moved_away("lake-map-lock");
    let (open, back) = held_back(&record);
    let reader = Arc::new(reader(&a, open, &seated));
    reader.read_owners_again().unwrap();
    // As at a member's start: what is out of its reach was read once.
    for d in 0..reader.count() {
        reader.database(d).look_out_of_reach().unwrap();
    }
    let timer = Arc::clone(&reader);
    let look = back.held_under(move || timer.read_owners_again());
    let (said, answered) = std::sync::mpsc::channel();
    let (asking, dataset, low) = (Arc::clone(&reader), a.dataset.clone(), a.low.clone());
    let read = std::thread::spawn(move || {
        let rows = latest_keys(&asking, &dataset, &low).map_err(|f| format!("{f:?}"));
        let counted = asking.counts().map(|by| by.get(&dataset).copied());
        let _ = said.send((rows, counted.map_err(|f| format!("{f:?}"))));
    });
    let got = answered.recv_timeout(std::time::Duration::from_secs(10));
    back.held.store(false, Ordering::SeqCst);
    let looked = look.join().unwrap();
    read.join().unwrap();
    assert_eq!(
        got.map_err(|_| "not answered within 10 s: behind the look".to_string()),
        Ok((Ok(vec!["l0".to_string()]), Ok(Some((2, 0))))),
    );
    assert!(looked.is_err(), "the look itself failed: {looked:?}");
}

/// Reads that miss the map while a look at a silent record is under way
/// share the next one, refused together: never a look each, in turn, every
/// one as long as the record's silence.
#[test]
fn reads_that_miss_the_map_at_once_share_one_look_at_the_record() {
    let (a, record, _mover, seated) = moved_away("lake-map-shared");
    let (open, back) = held_back(&record);
    let reader = Arc::new(reader(&a, open, &seated));
    reader.read_owners_again().unwrap();
    // As at a member's start: what is out of its reach was read once.
    for d in 0..reader.count() {
        reader.database(d).look_out_of_reach().unwrap();
    }
    let timer = Arc::clone(&reader);
    let look = back.held_under(move || timer.read_owners_again());
    let missing: Vec<_> = (0..8)
        .map(|n| {
            let (asking, low) = (Arc::clone(&reader), a.low.clone());
            let dataset = unique(&format!("coinbase-1:never-placed{n}"));
            std::thread::spawn(move || latest_keys(&asking, &dataset, &low))
        })
        .collect();
    // Each is waiting by then; one that is not looks once more.
    std::thread::sleep(std::time::Duration::from_secs(2));
    back.held.store(false, Ordering::SeqCst);
    look.join().unwrap().unwrap_err();
    for read in missing {
        match read.join().unwrap() {
            Err(StoreError::Unavailable(words)) => assert!(
                words.contains(CONTROL_SILENT),
                "refused, naming the control database: {words}"
            ),
            other => panic!("a read that missed, the record silent: {other:?}"),
        }
    }
    let asked = back.asked.load(Ordering::SeqCst);
    assert!(asked <= 4, "{asked} looks at a silent record for 8 reads");
}

/// A dataset split, its ranges all in one database, which went back to
/// before the split -- restored, its open parent holding none of the rows
/// written since (DL 2026-12-25 02:12, the reads' 6): the parent read by
/// its name is refused, as its ranges are and as where they are in several
/// databases. Before, the one database was taken as whole without a look.
#[test]
fn a_split_parent_is_not_read_as_whole_where_its_one_database_lost_the_split() {
    let a = across("lake-split-lost", true);
    let halves = ["0000-7fff", "8000-ffff"].map(|half| format!("{}/{half}", a.dataset));
    let items = halves.each_ref().map(String::as_str);
    let record = super::split::seeded("lake-split-lost-record", 2, &items);
    for store in &a.zeros {
        store.places_through_record(opener(&record), Arc::new(|| None));
    }
    let read = || {
        let changes = a.zero.read_changes(&a.dataset, 0, 1 << 20);
        [
            (
                "lowest kept",
                a.zero
                    .lowest_kept(&a.dataset)
                    .map(|_| ())
                    .map_err(|f| f.to_string()),
            ),
            ("changes", changes.map(|_| ()).map_err(|f| format!("{f:?}"))),
        ]
    };
    for (kind, answered) in read() {
        assert_eq!(answered, Ok(()), "{kind}, the split held");
    }
    let mut lost = postgres::Client::connect(&a.urls[0], postgres::NoTls).unwrap();
    for half in &halves {
        for sql in [
            "DELETE FROM lake_row WHERE partition = $1",
            "DELETE FROM lake_partition WHERE dataset = $1",
        ] {
            lost.execute(sql, &[half]).unwrap();
        }
    }
    lost.execute(
        "UPDATE lake_partition SET closed_at = NULL WHERE dataset = $1",
        &[&a.dataset],
    )
    .unwrap();
    for (kind, answered) in read() {
        let refused = answered.expect_err(kind);
        for words in [a.dataset.as_str(), "was split", "ask again"] {
            assert!(refused.contains(words), "{kind} says {words}: {refused}");
        }
    }
}
