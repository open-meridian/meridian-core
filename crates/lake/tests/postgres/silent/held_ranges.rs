//! A member cut off from the ownership record answers a dataset's held rows
//! only while each of its open ranges' own heads was confirmed within one
//! lease duration (M2 section 5 rule 5; DL 2026-12-27, "CONSENSUS
//! 1227y.1"): a range is let go by the mover's own connection, which
//! neither the seat's head nor a commit in another range shows.

use super::super::moved_reads::split_on;
use super::super::moves::closes::take_items_of;
use super::super::moves::{now, opener, record_of};
use super::super::split::seeded;
use super::record::Record;
use super::*;
use meridian_changes::held::Bound;
use meridian_changes::TookOver;
use meridian_clock::ManualClock;
use meridian_lake::hot::{Bounds, HotStore};
use meridian_lake::partition_moves::{Asked, Ended};

const SECOND: i64 = 1_000_000_000;
/// One lease duration, as the member's bounds are given it.
const LEASE: i64 = 6 * SECOND;

/// Another member of writer group 0 over `a`'s databases, told of no move
/// since it started, its hot layer held to its databases' bounds as
/// lake-bin holds one, on `clock`; its places through `open`.
struct Deaf {
    hot: Arc<HotStore>,
    clock: Arc<ManualClock>,
}

impl Deaf {
    fn of(a: &Across, open: &Record, by: &TookOver, seated: &Arc<assignment::Seated>) -> Deaf {
        let [(stores, member), _] = members_over(&a.urls);
        for store in &stores {
            store.places_through_record(Arc::clone(&open.open), Arc::clone(seated));
        }
        member.take_over(by).unwrap();
        let clock = Arc::new(ManualClock::at(1_757_462_400 * SECOND));
        let bound = |store: &Arc<PostgresStore>| {
            let (held, head) = (Arc::clone(store), Arc::clone(store));
            Bound::new(
                clock.clone() as Arc<dyn meridian_clock::Clock>,
                Duration::from_nanos(LEASE as u64),
                move || Store::token(held.as_ref()),
                move |token| Store::head_shows(head.as_ref(), token).map_err(|f| f.to_string()),
            )
        };
        let bounds = stores.iter().map(bound).collect();
        let seat = Arc::new(meridian_changes::held::Seat::new(0, bounds));
        let hot = HotStore::new(member.clone() as Arc<dyn Store>, Bounds::DEFAULT);
        hot.for_group(stores[0].groups());
        member.held_to(Arc::clone(&seat));
        hot.held_to(seat);
        Deaf { hot, clock }
    }

    /// The keys of the latest rows it answers, and whether from memory.
    fn latest(&self, dataset: &str, subject: &str) -> Result<(Vec<String>, bool), StoreError> {
        meridian_lake::hot::noted::begin();
        let rows = self.hot.read(&latest_query(dataset, subject, true))?;
        Ok((keys_of(&rows), meridian_lake::hot::noted::take().0))
    }

    /// The same, its rows loaded into memory where they are not.
    fn held(&self, dataset: &str, subject: &str) -> Vec<String> {
        self.latest(dataset, subject).unwrap();
        self.hot.load_wanted();
        let (keys, memory) = self.latest(dataset, subject).unwrap();
        assert!(memory, "its latest rows are held");
        keys
    }
}

/// Group 0's seat taken in `record` and raised by `a`'s own stores of it:
/// the take, and the seat as a mover and a member are given it.
fn seat_of_zero(a: &Across, record: &Scratch) -> (TookOver, Arc<assignment::Seated>) {
    let by = take_items_of(record, 0, "lake-0");
    a.zero.take_over(&by).unwrap();
    let seat = by.token.unwrap();
    let seated = move || {
        Some(assignment::Mover {
            holder: "lake-0".into(),
            seat,
        })
    };
    (by, Arc::new(seated))
}

/// `range` of `a` moved to group 1 by a mover on connections of its own, and
/// group 1's member started since.
fn moved_to_one(a: &Across, record: &Scratch, seated: &Arc<assignment::Seated>, range: &str) {
    let mover = a.mover().through_record(opener(record), Arc::clone(seated));
    let ended = mover.run(range, 1, &Asked::default());
    assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
    a.one
        .take_over(&take_items_of(record, 1, "lake-1"))
        .unwrap();
}

/// A dataset of group 0's beside `a`'s own.
fn another_of_zero(tag: &str) -> String {
    let mut named = (0..).map(|n| unique(&format!("coinbase-1:{tag}{n}")));
    named.find(|dataset| owner(dataset, 2) == 0).unwrap()
}

/// A dataset moved to group 1, which wrote a later row of it, with a member
/// of group 0 told nothing and the record silent to it. One lease duration
/// after it read the dataset's rows, they are not what it answers.
#[test]
fn a_dataset_moved_away_unheard_is_not_answered_from_memory_past_a_lease_duration() {
    let (deaf, a, open, _record) = moved_unheard("lake-held-cut-off");
    open.hangs_after(0);
    deaf.clock.advance(LEASE);
    if let Ok((keys, _)) = deaf.latest(&a.dataset, &a.low) {
        assert!(
            keys.contains(&"later".to_string()),
            "the rows held from before the move were answered: {keys:?}"
        );
    }
}

/// The same member, committing in another dataset, which confirms its seat:
/// the moved one's rows are the record's, which answers.
#[test]
fn a_commit_in_another_dataset_keeps_no_moved_ones_rows_answered_from_memory() {
    let (deaf, a, _open, _record) = moved_unheard("lake-held-busy");
    deaf.clock.advance(4 * SECOND);
    let other = another_of_zero("held-other");
    let row = trade(&other, "o1", &a.low, 10);
    deaf.hot.record(&other, vec![row], 9_500).unwrap();
    deaf.clock.advance(2 * SECOND);
    let (keys, _) = deaf.latest(&a.dataset, &a.low).unwrap();
    assert!(
        keys.contains(&"later".to_string()),
        "the rows held from before the move were answered: {keys:?}"
    );
}

/// A member of group 0 holding a dataset's rows, and the dataset moved to
/// group 1, which wrote a later one.
fn moved_unheard(tag: &str) -> (Deaf, Across, Record, Scratch) {
    let a = across(tag, false);
    let record = record_of(tag, &a.dataset, 2, (0, 0));
    let open = Record::behind(&record);
    let (by, seated) = seat_of_zero(&a, &record);
    let deaf = Deaf::of(&a, &open, &by, &seated);
    deaf.held(&a.dataset, &a.low);
    moved_to_one(&a, &record, &seated, &a.dataset);
    let later = trade(&a.dataset, "later", &a.low, 9_000);
    a.one.record(&a.dataset, vec![later], 9_000).unwrap();
    (deaf, a, open, record)
}

/// The record silent and nothing moved: every dataset's held rows go on
/// answering from memory, for one read of each range's head a lease
/// duration, however many keys it has and however often they are asked for.
#[test]
fn held_rows_answer_beside_a_silent_record_for_one_head_read_a_range_a_lease_duration() {
    let a = split_on("lake-held-quiet");
    let (lower, upper) = (a.lower(), format!("{}/8000-ffff", a.dataset));
    let record = seeded("lake_held_quiet", 2, &[&a.dataset, &lower, &upper]);
    let open = Record::behind(&record);
    let (by, seated) = seat_of_zero(&a, &record);
    let deaf = Deaf::of(&a, &open, &by, &seated);
    let absent = unique("LCL-ABSENT");
    for subject in [&a.low, &absent] {
        deaf.held(&a.dataset, subject);
    }
    open.hangs_after(0);
    let first = deaf.hot.range_head_reads();
    assert_eq!(first, 2, "each of its two ranges' heads, once");
    for lease in 1..=3 {
        deaf.clock.advance(LEASE);
        for subject in [&a.low, &absent, &a.low, &absent] {
            let (_, memory) = deaf.latest(&a.dataset, subject).unwrap();
            assert!(memory, "lease duration {lease}: answered from memory");
        }
        assert_eq!(deaf.hot.range_head_reads(), first + 2 * lease);
    }
}

/// One range of a split let go: a commit in the other confirms that one
/// alone, and nothing of the dataset is answered from memory past the lease
/// duration.
#[test]
fn a_commit_in_one_range_keeps_no_other_ranges_rows_answered_from_memory() {
    let a = split_on("lake-held-split");
    let (lower, upper) = (a.lower(), format!("{}/8000-ffff", a.dataset));
    let record = seeded("lake_held_split", 2, &[&a.dataset, &lower, &upper]);
    let open = Record::behind(&record);
    let (by, seated) = seat_of_zero(&a, &record);
    let deaf = Deaf::of(&a, &open, &by, &seated);
    deaf.held(&a.dataset, &a.low);
    let let_go = |state: &str| {
        let changed = postgres::Client::connect(&a.urls[0], postgres::NoTls)
            .unwrap()
            .execute(
                "UPDATE lake_partition SET state = $2 WHERE dataset = $1",
                &[&upper, &state],
            );
        assert_eq!(changed.unwrap(), 1);
    };
    deaf.clock.advance(4 * SECOND);
    let row = trade(&a.dataset, "in-lower", &a.low, 9_000);
    deaf.hot.record(&a.dataset, vec![row], 9_000).unwrap();
    let_go("let-go");
    deaf.clock.advance(2 * SECOND);
    let answered = deaf.latest(&a.dataset, &a.low);
    assert!(
        !matches!(answered, Ok((_, true))),
        "answered from memory, a range of it let go: {answered:?}"
    );
    let_go("open");
    deaf.clock.advance(SECOND);
    let (keys, memory) = deaf.latest(&a.dataset, &a.low).unwrap();
    assert!(memory, "its head open again under the token held");
    assert!(keys.contains(&"in-lower".to_string()), "{keys:?}");
}

/// A dataset never written has no head to confirm, and is the store's to
/// answer; its first commit here is answered from memory once loaded.
#[test]
fn a_dataset_first_written_after_it_was_asked_for_is_held_with_its_range() {
    let a = across("lake-held-first", false);
    let record = record_of("lake_held_first", &a.dataset, 2, (0, 0));
    let open = Record::behind(&record);
    let (by, seated) = seat_of_zero(&a, &record);
    let deaf = Deaf::of(&a, &open, &by, &seated);
    let begun = another_of_zero("held-begun");
    for _ in 0..2 {
        let answered = deaf.latest(&begun, &a.low).unwrap();
        assert_eq!(answered, (vec![], false));
        deaf.hot.load_wanted();
    }
    let row = trade(&begun, "first", &a.low, 10);
    deaf.hot.record(&begun, vec![row], 9_000).unwrap();
    assert_eq!(deaf.held(&begun, &a.low), vec!["first"]);
}

/// A dataset of group 0's in database 1, whose `control` head is another
/// group's: held there by group 0's own row. Moved home to database 0 by
/// another process, which wrote a later row in it, none of the rows held
/// from before the move are answered past a lease duration by the member
/// whose map of the owners is from before it.
#[test]
fn a_dataset_moved_home_unheard_is_not_answered_from_memory_past_a_lease_duration() {
    let a = across("lake-held-home", false);
    let homing = another_of_zero("held-home");
    let row = trade(&homing, "first", &a.low, 10);
    a.zeros[1].record(&homing, vec![row], 1_000).unwrap();
    for store in &a.zeros {
        store.pin_owners().unwrap();
        store.read_owners().unwrap();
    }
    let record = record_of("lake_held_home", &homing, 2, (0, 1));
    let open = Record::behind(&record);
    let (by, seated) = seat_of_zero(&a, &record);
    for store in &a.zeros {
        store.places_through_record(opener(&record), Arc::clone(&seated));
    }
    let deaf = Deaf::of(&a, &open, &by, &seated);
    assert_eq!(deaf.held(&homing, &a.low), vec!["first"]);
    let mover = a.mover().through_record(opener(&record), seated);
    drop(mover.sweep());
    assert_eq!(now(&record, &homing).database, Some(0), "moved home");
    let later = trade(&homing, "later", &a.low, 9_000);
    a.zero.record(&homing, vec![later], 9_000).unwrap();

    deaf.clock.advance(LEASE);
    for asked in 0..3 {
        let (keys, _) = deaf.latest(&homing, &a.low).unwrap();
        assert!(
            keys.contains(&"later".to_string()),
            "asked {asked}: the rows held from before the move were answered: {keys:?}"
        );
        deaf.hot.load_wanted();
    }
}
