//! A split's children beside a take of their group's seat, the ownership
//! record silent once it has answered it (M2 4.6; 6.2, E3): a child the
//! take did not name is held, and asked again of the record at its next
//! write; what the take named is raised and served.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use super::closes::{back_at, head_of, session, take_items_of};
use super::*;
use meridian_changes::timeline::Timeline;

struct Split {
    a: Across,
    record: Scratch,
    /// A dataset of the same group's, not split.
    whole: String,
    high: String,
    silent: Arc<AtomicBool>,
    /// Held by a test: a session accepted and never answered, until let go.
    hung: Arc<std::sync::Mutex<()>>,
    /// How many sessions were asked for with the record silent.
    asked: Arc<AtomicUsize>,
}

/// Group 0's dataset split in two in database 0 and one beside it whole,
/// the record holding rows for the whole one and for each of `children`.
fn split(tag: &str, seeded: impl Fn(&Across) -> Vec<String>) -> Split {
    let a = across(tag, true);
    let whole = (0..)
        .map(|n| unique(&format!("coinbase-1:whole{n}")))
        .find(|dataset| meridian_changes::groups::owner(dataset, 2) == 0)
        .unwrap();
    a.zeros[0]
        .record(&whole, vec![trade(&whole, "first", "BTC-USD", 9)], 1_300)
        .unwrap();
    let record = Scratch::ownership_record(
        &test_database(),
        &unique(&format!("{tag}_record")).replace(['-', ':'], "_"),
    );
    let mut client = session(&record);
    for group in 0..2 {
        client
            .execute("SELECT ownership_seed_seat('lake', 2, $1, 1)", &[&group])
            .unwrap();
    }
    meridian_changes::seat::pass_seed(&mut client, "lake").unwrap();
    for range in seeded(&a).iter().chain([&whole]) {
        assignment::seed(&mut client, &item(range), 0, 0, 1).unwrap();
    }
    Split {
        a,
        record,
        whole,
        high: halves_of(tag).1,
        silent: Arc::default(),
        hung: Arc::default(),
        asked: Arc::default(),
    }
}

impl Split {
    /// Group 0's next member in database 0, its take raised while the record
    /// answers; each take of its seat after that answered, and the record
    /// silent from then on.
    fn member(&self, component: &'static str) -> PostgresStore {
        let store = PostgresStore::connect(&self.a.urls[0], 4)
            .unwrap()
            .with_groups(Groups::new(0, 2).unwrap())
            .with_databases(2)
            .in_database(0)
            .retaking_as(component);
        let by = take_items_of(&self.record, 0, "lake-0-again");
        let seated = Arc::new(std::sync::Mutex::new(assignment::Mover {
            holder: by.member.clone(),
            seat: by.token.expect("a token"),
        }));
        let (open, silent, held) = (
            opener(&self.record),
            Arc::clone(&self.silent),
            Arc::clone(&seated),
        );
        let (hung, asked) = (Arc::clone(&self.hung), Arc::clone(&self.asked));
        store.places_through_record(
            Arc::new(move || match silent.load(Ordering::SeqCst) {
                true => {
                    asked.fetch_add(1, Ordering::SeqCst);
                    drop(hung.lock().unwrap());
                    Err("connection refused".to_string())
                }
                false => open(),
            }),
            Arc::new(move || Some(held.lock().unwrap().clone())),
        );
        store.read_owners().unwrap();
        store.take_over(&by).expect("the record answers");
        meridian_changes::seat::retake_through(component, {
            let (record, silent) = (self.record.to_string(), Arc::clone(&self.silent));
            Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
                let by = take_items_of(&record, 0, "lake-0-again");
                seated.lock().unwrap().seat = by.token.expect("a token");
                silent.store(true, Ordering::SeqCst);
                Ok(meridian_changes::seat::Taken {
                    token: by.token.expect("a token"),
                    items: by.items,
                })
            })
        });
        store
    }

    fn written(
        &self,
        store: &PostgresStore,
        dataset: &str,
        subject: &str,
        n: i64,
    ) -> Result<(), String> {
        let row = trade(dataset, &format!("{subject}-{n}"), subject, n);
        store
            .record(dataset, vec![row], 2_000 + n)
            .map(|_| ())
            .map_err(|failed| failed.to_string())
    }
}

/// A split made after the seed: the record holds no row of its children, and
/// no take names them. Before, the look asked the record of them, and with it
/// silent raised nothing in the database: every write there was refused.
#[test]
fn a_record_silent_after_a_re_take_holds_only_the_children_it_did_not_name() {
    let s = split("lake-child-unnamed", |a| vec![a.dataset.clone()]);
    let store = s.member("lake-child-test-unnamed");
    let (lower, low) = (s.a.lower(), s.a.low.clone());
    s.written(&store, &s.whole, "BTC-USD", 31).expect("served");
    s.written(&store, &s.a.dataset, &low, 32)
        .expect("raised, no row of it in the record");
    let was = range_row(&s.a.urls[0], &lower);
    // Its split puts its children's rows there: taken out, so no take names them.
    let gone = session(&s.record)
        .execute(
            "DELETE FROM ownership_assignment WHERE store = 'lake' AND item LIKE $1",
            &[&format!("{}/%", s.a.dataset)],
        )
        .unwrap();
    assert_eq!(gone, 2, "its children's rows, gone from the record");
    store.known_by("another/00000001");
    let looked = store.follow_timeline().unwrap();
    assert!(matches!(looked, Timeline::Moved(_)), "{looked:?}");
    s.written(&store, &s.whole, "BTC-USD", 33)
        .expect("named by the take: served");
    let refused = s
        .written(&store, &s.a.dataset, &low, 34)
        .expect_err("not named, and the record silent");
    assert!(
        refused.contains(meridian_changes::seat::CONTROL_SILENT) && refused.contains(&lower),
        "{refused}"
    );
    assert!(!refused.contains("places it"), "{refused}");
    assert_eq!(range_row(&s.a.urls[0], &lower), was, "not raised");
    s.silent.store(false, Ordering::SeqCst);
    s.written(&store, &s.a.dataset, &low, 35)
        .expect("the record answers: served");
    assert_eq!(
        range_row(&s.a.urls[0], &lower).1 as u64,
        store.epoch(),
        "raised by its write"
    );
}

/// A child the seed gave a row, moved to another group and database, and its
/// old row brought back open by a failover: never raised nor written where
/// it was, whether the record answers or not.
#[test]
fn a_child_moved_away_is_never_raised_where_it_was_with_the_record_silent() {
    let s = split("lake-child-moved", |a| {
        let upper = format!("{}/8000-ffff", a.dataset);
        vec![a.lower(), upper]
    });
    let (lower, low) = (s.a.lower(), s.a.low.clone());
    let closed = head_of(&s.a.urls[0], &lower);
    let mover =
        s.a.mover()
            .through_record(opener(&s.record), mover_of(&s.record));
    assert!(mover.begin(&lower));
    let ran = mover.run(&lower, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    back_at(&s.a.urls[0], &lower, closed, "open");
    session(&s.a.urls[0])
        .execute(
            "UPDATE lake_partition SET epoch = 1, writer_group = 0 WHERE dataset = $1",
            &[&lower],
        )
        .unwrap();
    let was = range_row(&s.a.urls[0], &lower);
    let unwritten = |store: &PostgresStore, n: i64, words: &str| {
        let refused = s
            .written(store, &s.a.dataset, &low, n)
            .expect_err("the record places it elsewhere");
        assert!(refused.contains(words), "{refused}");
        assert_eq!(range_row(&s.a.urls[0], &lower), was, "raised where it was");
        assert_eq!(
            head_of(&s.a.urls[0], &lower),
            closed,
            "written where it was"
        );
    };
    let store = s.member("lake-child-test-moved");
    unwritten(&store, 41, "places it in writer group 1");
    store.known_by("another/00000001");
    let looked = store.follow_timeline().unwrap();
    assert!(matches!(looked, Timeline::Moved(_)), "{looked:?}");
    unwritten(&store, 42, meridian_changes::seat::CONTROL_SILENT);
    s.written(&store, &s.a.dataset, &s.high, 43)
        .expect("its sibling, named by the take");
    s.silent.store(false, Ordering::SeqCst);
    unwritten(&store, 44, "places it in writer group 1");
}

/// How long an act beside a write that waits on the record may take here.
const BESIDE: std::time::Duration = std::time::Duration::from_secs(20);

/// `act` on a thread of its own: its answer within [`BESIDE`], or none.
fn within<T: Send + 'static>(act: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    let (said, answer) = std::sync::mpsc::channel();
    std::thread::spawn(move || said.send(act()));
    answer.recv_timeout(BESIDE).ok()
}

/// How many attempts [`waits_alone`] makes for one that measured something.
const ATTEMPTS: usize = 3;

/// A child held as the record had it, and the record accepting each session
/// and never answering: `ask` waits on it alone. A sibling's write and
/// another group's take in the same database are answered meanwhile, and
/// `ask` is refused once the record's silence is known.
///
/// The ask gives up on the record after a time of its own, which the test
/// does not set, so only an attempt whose sibling's write and take were both
/// done by then measured anything ([`waited_alone`]). One that was not is
/// made again on a split of its own, [`ATTEMPTS`] in all, and the test fails
/// where none measured. A slow server voids an attempt now and then. A lock
/// the ask holds while it asks blocks the sibling until the ask has ended,
/// so that fault voids every attempt and stays red.
fn waits_alone(
    tag: &str,
    component: &'static str,
    ask: impl Fn(&PostgresStore, &str, &str) -> Result<(), String> + Clone + Send + 'static,
) {
    let mut void = Vec::new();
    for _ in 0..ATTEMPTS {
        match waited_alone(tag, component, ask.clone()) {
            Ok(()) => return,
            Err(took) => {
                eprintln!("void attempt: {took}");
                void.push(took);
            }
        }
    }
    panic!(
        "none of {ATTEMPTS} attempts measured anything: in each the ask had ended before the \
         sibling's write and the take beside it were done: {void:?}"
    );
}

/// One attempt of [`waits_alone`], judged where the ask still waited once
/// the sibling's write and the take were done. Where it did not, how long
/// each took from the moment the record was asked.
fn waited_alone(
    tag: &str,
    component: &'static str,
    ask: impl FnOnce(&PostgresStore, &str, &str) -> Result<(), String> + Send + 'static,
) -> Result<(), String> {
    let s = split(tag, |a| vec![format!("{}/8000-ffff", a.dataset)]);
    let store = Arc::new(s.member(component));
    store.known_by("another/00000001");
    let looked = store.follow_timeline().unwrap();
    assert!(matches!(looked, Timeline::Moved(_)), "{looked:?}");
    let lower = s.a.lower();
    let was = (
        range_row(&s.a.urls[0], &lower),
        head_of(&s.a.urls[0], &lower),
    );
    let answer = s.hung.lock().unwrap();
    let before = s.asked.load(Ordering::SeqCst);
    let asking = std::thread::spawn({
        let (store, dataset, low) = (Arc::clone(&store), s.a.dataset.clone(), s.a.low.clone());
        move || ask(&store, &dataset, &low)
    });
    let by = std::time::Instant::now() + BESIDE;
    while s.asked.load(Ordering::SeqCst) == before {
        assert!(!asking.is_finished(), "answered with the record not asked");
        assert!(std::time::Instant::now() < by, "the record is not asked");
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let asked = std::time::Instant::now();
    let sibling = within({
        let (store, dataset, high) = (Arc::clone(&store), s.a.dataset.clone(), s.high.clone());
        move || {
            let row = trade(&dataset, "beside", &high, 51);
            store
                .record(&dataset, vec![row], 2_051)
                .map(|recorded| recorded.recorded)
                .map_err(|failed| failed.to_string())
        }
    });
    let written = asked.elapsed();
    let taken = within({
        let (url, record) = (s.a.urls[0].to_string(), s.record.to_string());
        move || {
            let other = PostgresStore::connect(&url, 4)
                .unwrap()
                .with_groups(Groups::new(1, 2).unwrap())
                .with_databases(2)
                .in_database(0);
            other
                .take_over(&take_items_of(&record, 1, "lake-1"))
                .map_err(|failed| failed.to_string())
        }
    });
    let waiting = !asking.is_finished();
    let done = asked.elapsed();
    drop(answer);
    let answered = asking.join().unwrap();
    if !waiting {
        return Err(format!(
            "the sibling's write {sibling:?} {written:?} after the record was asked, the take \
             beside it {:?} after {done:?}, the ask {answered:?} by then",
            taken.as_ref().map(|taken| taken.is_ok())
        ));
    }
    let refused = answered.expect_err("held, and the record silent");
    assert!(waiting, "it waited for the record all along: {refused}");
    assert_eq!(
        (sibling, taken.is_some()),
        (Some(Ok(1)), true),
        "a sibling's write, and another group's take, waited for the record"
    );
    taken.unwrap().expect("taken");
    assert!(
        refused.contains(meridian_changes::seat::CONTROL_SILENT) && refused.contains(&lower),
        "{refused}"
    );
    let is = (
        range_row(&s.a.urls[0], &lower),
        head_of(&s.a.urls[0], &lower),
    );
    assert_eq!(is, was, "neither raised nor written");
    Ok(())
}

/// M2 3.3: a write to a held range asks the record before its transaction.
/// Before, it asked with its dataset's lock and its head's held, for as long
/// as the record took.
#[test]
fn a_write_to_a_held_range_waits_for_the_record_with_nothing_held() {
    waits_alone(
        "lake-child-hung",
        "lake-child-test-hung",
        |store, dataset, low| {
            let row = trade(dataset, "held", low, 50);
            let written = store.record(dataset, vec![row], 2_050);
            written.map(|_| ()).map_err(|failed| failed.to_string())
        },
    );
}

/// The same of rows served and not kept.
#[test]
fn rows_not_kept_to_a_held_range_wait_for_the_record_with_nothing_held() {
    waits_alone(
        "lake-child-hung-unkept",
        "lake-child-test-hung-unkept",
        |store, dataset, low| {
            let row = trade(dataset, "held", low, 50);
            let readers = ["reporting-1".to_string()];
            let served = store.serve_unkept(dataset, vec![row], &readers, None, 2_050);
            served.map(|_| ()).map_err(|failed| failed.to_string())
        },
    );
}

/// The same of a held range's split.
#[test]
fn a_held_ranges_split_waits_for_the_record_with_nothing_held() {
    waits_alone(
        "lake-child-hung-split",
        "lake-child-test-hung-split",
        |store, dataset, _| {
            let lower = format!("{dataset}/0000-7fff");
            let split = store.split_partition(&lower, "an admin", "a test", 2_050);
            split.map(|_| ()).map_err(|failed| failed.to_string())
        },
    );
}

/// The same of a removal of its dataset's rows.
#[test]
fn a_removal_over_a_held_range_waits_for_the_record_with_nothing_held() {
    waits_alone(
        "lake-child-hung-removal",
        "lake-child-test-hung-removal",
        |store, dataset, _| {
            let removed = store.remove_before(dataset, 1_000, "a test", 2_050);
            removed.map(|_| ()).map_err(|failed| failed.to_string())
        },
    );
}

/// The same of writes taken from the write-ahead stream.
#[test]
fn a_stream_batch_to_a_held_range_waits_for_the_record_with_nothing_held() {
    waits_alone(
        "lake-child-hung-stream",
        "lake-child-test-hung-stream",
        |store, dataset, low| {
            let batch = meridian_lake::store::WriteAheadBatch {
                stream: unique("stream"),
                parts: vec![(dataset.to_string(), vec![trade(dataset, "held", low, 50)])],
                ..Default::default()
            };
            let written = store.record_write_ahead(batch, 2_050);
            written.map(|_| ()).map_err(|failed| failed.to_string())
        },
    );
}
