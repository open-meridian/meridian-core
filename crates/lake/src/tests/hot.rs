//! The lake's hot layer (step 3a): the same answers as the record, from
//! memory once a key is loaded, under any bound, and after a restart.

use std::sync::Arc;

use meridian_domain::v1::QualityState;

use super::*;
use crate::hot::{noted, Bounds, HotStore};

const SUBJECTS: [&str; 3] = [BTC, USDC, AAPL];

fn quote_of(subject: &str, row_key: &str, at: i64, bid: &str) -> Observation {
    let mut quote = quote(row_key, at, money(bid, "USD", ""), money("200", "USD", ""));
    quote.meta.as_mut().unwrap().subjects[0].entity_id = subject.into();
    Observation::Quote(Box::new(quote))
}

fn latest(lake: &Lake, subjects: &[&str]) -> (String, bool) {
    tokio::task::block_in_place(|| {
        noted::begin();
        let answer = lake
            .read(
                ReadRequest {
                    data_type: DataType::Quote,
                    subjects: subjects
                        .iter()
                        .map(|s| SubjectRef {
                            entity_id: (*s).into(),
                            ..Default::default()
                        })
                        .collect(),
                    kinds: vec![],
                    interval_ns: 0,
                    sources: None,
                    at_ns: 0,
                    business_date: String::new(),
                    valid_from_ns: 0,
                    valid_until_ns: 0,
                    as_of_ns: 0,
                    page_size: 0,
                    cursor: String::new(),
                    after: None,
                    tenors: Vec::new(),
                    published_as_of_ns: 0,
                    series_keys: Vec::new(),
                    all_series: false,
                    dates: None,
                    window: Default::default(),
                    fields: Vec::new(),
                },
                &envelope("signal-1", true, ""),
            )
            .unwrap();
        let (from_memory, _) = noted::take();
        (
            format!(
                "{:?}",
                (
                    &answer.rows,
                    &answer.unanswered,
                    &answer.watermark,
                    &answer.next_cursor
                )
            ),
            from_memory,
        )
    })
}

/// A ticking stream, with what changes a key's latest otherwise: a quote
/// out of order, an invalid one, a restatement.
fn tick(hot: &Lake, round: i64) {
    let mut rows = Vec::new();
    for (i, subject) in SUBJECTS.iter().enumerate() {
        let at = NOW + round * 1_000 + i as i64;
        rows.push(quote_of(
            subject,
            &format!("{subject}-{round}"),
            at,
            &format!("{}.{}", 100 + round, i),
        ));
        if round % 3 == 0 {
            // Late: older than what the key holds.
            rows.push(quote_of(
                subject,
                &format!("{subject}-late-{round}"),
                at - 500,
                "99",
            ));
        }
        if round % 4 == 1 {
            let mut bad = quote_of(subject, &format!("{subject}-bad-{round}"), at + 1, "1");
            bad.meta_mut().quality = QualityState::Invalid as i32;
            rows.push(bad);
        }
        if round % 5 == 2 && round > 0 {
            // A restatement of an earlier tick: its value, never its valid
            // time (the lake's rule 5).
            rows.push(quote_of(
                subject,
                &format!("{subject}-{}", round - 1),
                at - 1_000,
                "123",
            ));
        }
    }
    tokio::task::block_in_place(|| {
        hot.record("quotes", rows, "", &envelope("coinbase-1", true, ""))
    })
    .unwrap();
}

fn hot_lake(h: &Harness, inner: Arc<dyn Store>, bounds: Bounds) -> (Arc<Lake>, Arc<HotStore>) {
    let hot = HotStore::new(inner, bounds);
    let lake = tokio::task::block_in_place(|| {
        Lake::new(
            h.bus.clone(),
            hot.clone() as Arc<dyn Store>,
            h.clock.clone(),
        )
    });
    lake.configured(&live_configuration());
    (lake, hot)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_hot_layer_answers_the_same_as_the_record_from_memory_once_loaded() {
    let h = harness();
    h.lake.configured(&live_configuration());
    let (hot_lake, hot) = hot_lake(&h, h.store.clone(), Bounds::DEFAULT);
    let asked: [&[&str]; 4] = [&[BTC], &[USDC, AAPL], &SUBJECTS, &[AAPL, BTC]];
    let mut from_memory = 0;
    for round in 0..24 {
        tick(&hot_lake, round);
        for subjects in asked {
            let (record, _) = latest(&h.lake, subjects);
            let (answered, memory) = latest(&hot_lake, subjects);
            assert_eq!(answered, record, "round {round}, {subjects:?}");
            from_memory += usize::from(memory);
        }
        hot.load_wanted();
    }
    assert!(
        from_memory > 40,
        "memory answered {from_memory} of 96 reads"
    );
    let ((keys, bytes), _) = hot.held();
    assert_eq!(keys, 3);
    assert!(bytes > 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn evicted_under_a_small_bound_it_still_answers_the_same() {
    let h = harness();
    h.lake.configured(&live_configuration());
    let tiny = Bounds {
        latest_bytes: 3_000,
        listings_bytes: 1_000,
    };
    let (hot_lake, hot) = hot_lake(&h, h.store.clone(), tiny);
    for round in 0..16 {
        tick(&hot_lake, round);
        hot.load_wanted();
        for subjects in [&[BTC][..], &[USDC], &SUBJECTS] {
            assert_eq!(latest(&hot_lake, subjects).0, latest(&h.lake, subjects).0);
        }
        let ((_, bytes), _) = hot.held();
        assert!(
            bytes <= tiny.latest_bytes,
            "{bytes} bytes held past the bound"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_lake_answers_from_the_record_until_loaded_then_from_memory_equally() {
    let h = harness();
    h.lake.configured(&live_configuration());
    let (before, _) = hot_lake(&h, h.store.clone(), Bounds::DEFAULT);
    for round in 0..10 {
        tick(&before, round);
    }
    // The restart: a new layer over the same record, holding nothing.
    let (after, hot) = hot_lake(&h, h.store.clone(), Bounds::DEFAULT);
    let record = latest(&h.lake, &SUBJECTS).0;
    let (cold, memory) = latest(&after, &SUBJECTS);
    assert!(!memory, "nothing loaded yet: the record answers");
    assert_eq!(cold, record);
    // Under load: batches committed while the keys load are applied above
    // the watermark each key was loaded at.
    tick(&after, 10);
    hot.load_wanted();
    tick(&after, 11);
    let record = latest(&h.lake, &SUBJECTS).0;
    let (warm, memory) = latest(&after, &SUBJECTS);
    assert!(memory, "loaded: memory answers");
    assert_eq!(warm, record);
}

/// How many of the listing's counts' reads the record has begun, each
/// taking `long` and then failing where `fails`.
fn counted_reads(
    record: &MemoryStore,
    long: std::time::Duration,
    fails: bool,
) -> Arc<std::sync::atomic::AtomicUsize> {
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let begun = reads.clone();
    record.on_counts_read(move |_| {
        begun.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        std::thread::sleep(long);
        if fails {
            return Err(crate::store::StoreError::Unavailable(
                "the count was not read".into(),
            ));
        }
        Ok(())
    });
    reads
}

/// `askers` asking `ask` of the hot layer at once, each one's answer.
fn asked_at_once<T: Send + 'static>(
    hot: &Arc<HotStore>,
    askers: usize,
    ask: fn(&HotStore) -> crate::store::Result<T>,
) -> Vec<crate::store::Result<T>> {
    let together = Arc::new(std::sync::Barrier::new(askers));
    let threads: Vec<_> = (0..askers)
        .map(|_| {
            let (hot, together) = (hot.clone(), together.clone());
            std::thread::spawn(move || {
                together.wait();
                ask(&hot)
            })
        })
        .collect();
    threads
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect()
}

/// The rows in force the quality counts count, every dataset's.
fn in_force(counts: &std::collections::BTreeMap<String, (u64, u64, u64)>) -> u64 {
    counts
        .values()
        .map(|count| count.0 + count.1 + count.2)
        .sum()
}

/// The datasets' listing's counts, one read at a time each (dev,
/// 2026-11-28: each read of one names no month and opens every month table,
/// about 750 MB of the database's memory a copy, and 2 to 8 ran at once):
/// askers that find none held while one is read wait for its answer, never
/// reading it again. Each read it itself before.
#[test]
fn askers_of_a_count_not_held_wait_for_the_one_read_of_it() {
    const ASKERS: usize = 8;
    let record = Arc::new(MemoryStore::new());
    let reads = counted_reads(&record, std::time::Duration::from_millis(200), false);
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    hot.record("quotes", vec![quote_of(BTC, "a", NOW, "100")], NOW)
        .unwrap();

    let read = |so_far: usize| reads.load(std::sync::atomic::Ordering::SeqCst) - so_far;
    for answer in asked_at_once(&hot, ASKERS, |hot| hot.unconverted_counts()) {
        answer.expect("each is answered");
    }
    assert_eq!(read(0), 1, "the unconverted counts, read once for all");
    for answer in asked_at_once(&hot, ASKERS, |hot| hot.closed_day_counts()) {
        answer.expect("each is answered");
    }
    assert_eq!(read(1), 1, "the closed-day counts, read once for all");
    for answer in asked_at_once(&hot, ASKERS, |hot| hot.quality_counts()) {
        assert_eq!(in_force(&answer.expect("each is answered")), 1);
    }
    assert_eq!(read(2), 1, "the quality counts, read once for all");
}

/// One read at a time of any of the listing's counts (dev, 2026-11-28:
/// about 750 MB of the database's memory a copy, against its 3 GiB): askers
/// of two different counts, neither held, are each answered, the second
/// read begun once the first has ended. Each count had its own one read
/// before, so the two ran at once.
#[test]
fn askers_of_different_counts_not_held_read_them_one_at_a_time() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    hot.record("quotes", vec![quote_of(BTC, "a", NOW, "100")], NOW)
        .unwrap();
    let (reads, reading, most) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
    );
    let (begun, under_way, most_at_once) = (reads.clone(), reading.clone(), most.clone());
    record.on_counts_read(move |_| {
        begun.fetch_add(1, Ordering::SeqCst);
        most_at_once.fetch_max(
            under_way.fetch_add(1, Ordering::SeqCst) + 1,
            Ordering::SeqCst,
        );
        std::thread::sleep(std::time::Duration::from_millis(200));
        under_way.fetch_sub(1, Ordering::SeqCst);
        Ok(())
    });

    let together = Arc::new(std::sync::Barrier::new(2));
    let closed_day = {
        let (hot, together) = (hot.clone(), together.clone());
        std::thread::spawn(move || {
            together.wait();
            hot.closed_day_counts().map(|_| ())
        })
    };
    together.wait();
    let quality = hot.quality_counts();
    closed_day
        .join()
        .unwrap()
        .expect("the closed-day counts are answered");
    assert_eq!(
        in_force(&quality.expect("the quality counts are answered")),
        1
    );
    assert_eq!(reads.load(Ordering::SeqCst), 2, "each read once");
    assert_eq!(
        most.load(Ordering::SeqCst),
        1,
        "one read of the listing's counts at a time"
    );
}

/// The one read of a count waits its turn behind a read of another; its
/// asker waits no longer than its request's wait (section 10a, overload
/// answered): then it is refused for load with a retry-after, having read
/// nothing, and the read its asking began answers the next to ask.
#[test]
fn a_count_whose_turn_does_not_come_within_its_askers_wait_is_asked_again() {
    use std::sync::atomic::Ordering;
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let (reads, has_begun, go_on) = gated_reads(&record);
    let reader = {
        let hot = hot.clone();
        std::thread::spawn(move || hot.unconverted_counts())
    };
    has_begun
        .recv_timeout(std::time::Duration::from_secs(20))
        .expect("the read of the unconverted counts begins");

    let began = std::time::Instant::now();
    let wait = std::time::Duration::from_millis(60);
    let refused = hot
        .quality_counts_within(Some(began + wait), crate::hot::COUNTS_BEHIND_AT_MOST)
        .expect_err("its turn did not come by the end of its wait")
        .on_the_bus();
    assert!(began.elapsed() >= wait);
    assert!(
        meridian_bus::refusal_retry_after(&refused).is_some_and(|seconds| seconds >= 1),
        "{refused}"
    );
    assert_eq!(reads.load(Ordering::SeqCst), 1, "it read nothing");

    go_on.send(()).unwrap();
    reader.join().unwrap().expect("the one read answers");
    go_on.send(()).unwrap();
    hot.quality_counts().expect("read by the next to ask");
    assert_eq!(reads.load(Ordering::SeqCst), 2);
}

/// A count held and behind, asked while another count is read, is answered
/// what is held, while that is no further behind than it may be: its asker
/// neither reads it beside the other nor waits its turn, to be refused
/// where that outlasts its request's wait (a page then said the lake did
/// not answer, over counts seconds old).
#[test]
fn a_count_held_and_behind_is_answered_while_another_count_is_read() {
    use std::sync::atomic::Ordering;
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    hot.record("quotes", vec![quote_of(BTC, "a", NOW, "100")], NOW)
        .unwrap();
    hot.unconverted_counts().expect("held now");
    assert_eq!(in_force(&hot.quality_counts().unwrap()), 1, "held now");
    hot.record("quotes", vec![quote_of(BTC, "b", NOW + 1, "101")], NOW)
        .unwrap();

    let (reads, has_begun, go_on) = gated_reads(&record);
    let reader = {
        let hot = hot.clone();
        std::thread::spawn(move || hot.unconverted_counts())
    };
    has_begun
        .recv_timeout(std::time::Duration::from_secs(20))
        .expect("the read of the unconverted counts begins");

    // The quality counts are behind, and no one reads them: answered as
    // held, from memory, within a wait far shorter than the other's read.
    let wait = std::time::Duration::from_millis(200);
    noted::begin();
    let answer = hot
        .quality_counts_within(
            Some(std::time::Instant::now() + wait),
            crate::hot::COUNTS_BEHIND_AT_MOST,
        )
        .expect("answered what is held");
    assert_eq!(in_force(&answer), 1, "the count as it was last read");
    assert_eq!(noted::take(), (true, "catalogue"));
    assert_eq!(reads.load(Ordering::SeqCst), 1, "it read nothing");

    // Held further behind than it may be answered, it waits for the read
    // its asking began, which waits its turn.
    let refused = hot
        .quality_counts_within(
            Some(std::time::Instant::now() + wait),
            std::time::Duration::ZERO,
        )
        .expect_err("not answered what is too far behind")
        .on_the_bus();
    assert!(
        meridian_bus::refusal_retry_after(&refused).is_some_and(|seconds| seconds >= 1),
        "{refused}"
    );
    assert_eq!(reads.load(Ordering::SeqCst), 1, "nor read anything");

    go_on.send(()).unwrap();
    reader.join().unwrap().expect("the one read answers");
    // Its turn free, the read the first asking began reads them.
    go_on.send(()).unwrap();
    let landed = hot
        .quality_counts_within(None, std::time::Duration::ZERO)
        .expect("read up to date");
    assert_eq!(in_force(&landed), 2);
    assert_eq!(reads.load(Ordering::SeqCst), 2);
}

/// A read of a count that fails is not read again by each asker that
/// waited for it: they are refused for load with a retry-after, saying why
/// it failed. Each read it, and failed, before.
#[test]
fn askers_waiting_for_a_count_whose_read_fails_are_told_to_ask_again() {
    const ASKERS: usize = 8;
    let record = Arc::new(MemoryStore::new());
    let reads = counted_reads(&record, std::time::Duration::from_millis(200), true);
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);

    let answers = asked_at_once(&hot, ASKERS, |hot| hot.quality_counts());
    assert_eq!(
        reads.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "read once, by one of them"
    );
    for answer in answers {
        let refused = answer.expect_err("none is answered").on_the_bus();
        assert!(
            meridian_bus::refusal_retry_after(&refused).is_some_and(|seconds| seconds >= 1),
            "{refused}"
        );
        assert!(refused.contains("the count was not read"), "{refused}");
    }

    // The next to ask, within the pause after the failure, is refused
    // saying why, and reads nothing (review finding F10).
    let refused = hot
        .quality_counts()
        .expect_err("it fails still")
        .on_the_bus();
    assert!(refused.contains("the count was not read"), "{refused}");
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// A batch committed leaves the counts held, behind: while one read brings
/// them up to date, every asker is answered what is held, and a batch
/// committed meanwhile starts no second read -- the answer that read brings
/// is held behind in its turn, and the next asking begins one more. A
/// commit let them go before, and every asker until one landed read them
/// itself.
#[test]
fn a_count_held_and_behind_is_answered_while_one_read_brings_it_up_to_date() {
    use std::sync::atomic::Ordering;
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    hot.record("quotes", vec![quote_of(BTC, "a", NOW, "100")], NOW)
        .unwrap();
    assert_eq!(in_force(&hot.quality_counts().unwrap()), 1, "held now");
    hot.record("quotes", vec![quote_of(BTC, "b", NOW + 1, "101")], NOW)
        .unwrap();

    // The record's count waits, once begun, to be let go on.
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (begun, has_begun) = std::sync::mpsc::channel::<()>();
    let (go_on, may_go_on) = std::sync::mpsc::channel::<()>();
    let (begun, may_go_on) = (
        std::sync::Mutex::new(begun),
        std::sync::Mutex::new(may_go_on),
    );
    let counted = reads.clone();
    record.on_counts_read(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        begun.lock().unwrap().send(()).unwrap();
        may_go_on
            .lock()
            .unwrap()
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("let go on");
        Ok(())
    });
    assert_eq!(
        in_force(&hot.quality_counts().unwrap()),
        1,
        "the first asker, answered what is held"
    );
    has_begun
        .recv_timeout(std::time::Duration::from_secs(20))
        .expect("the one read its asking began");

    // A batch commits while it reads, and three ask: each is answered what
    // is held, from memory, and none reads.
    hot.record("quotes", vec![quote_of(BTC, "c", NOW + 2, "102")], NOW)
        .unwrap();
    for _ in 0..3 {
        noted::begin();
        let answer = hot.quality_counts().expect("answered what is held");
        assert_eq!(in_force(&answer), 1, "the count as it was last read");
        assert_eq!(noted::take(), (true, "catalogue"));
    }
    assert_eq!(
        reads.load(Ordering::SeqCst),
        1,
        "one read, the first asking's"
    );

    // What it brings is behind the batch committed while it read: the first
    // asking to be answered it begins one more read.
    go_on.send(()).unwrap();
    let landed = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while in_force(&hot.quality_counts().unwrap()) != 3 {
        assert!(std::time::Instant::now() < landed, "the read never landed");
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    has_begun
        .recv_timeout(std::time::Duration::from_secs(20))
        .expect("one more read");
    go_on.send(()).unwrap();
    let landed = hot
        .quality_counts_within(None, std::time::Duration::ZERO)
        .expect("the read lands");
    assert_eq!(in_force(&landed), 3);
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    assert_eq!(in_force(&hot.quality_counts().unwrap()), 3);
    assert_eq!(reads.load(Ordering::SeqCst), 2, "held: no third read");
}

/// The first to ask after a commit is not the one to read the count again
/// (dev, 2026-12-09: of the askers after a commit, the one that read the
/// count waited 5 s on average, 9 s at most, and some were refused): what is
/// held, no further behind than it may be, is answered from memory at once,
/// and one read off the asker's path, begun by that asking, brings it up to
/// date. A commit alone begins no read.
#[test]
fn a_count_held_and_behind_within_its_bound_is_answered_from_memory_with_no_read_under_way() {
    use std::sync::atomic::Ordering;
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    hot.record("quotes", vec![quote_of(BTC, "a", NOW, "100")], NOW)
        .unwrap();
    assert_eq!(in_force(&hot.quality_counts().unwrap()), 1, "held now");
    let (reads, has_begun, go_on) = gated_reads(&record);
    hot.record("quotes", vec![quote_of(BTC, "b", NOW + 1, "101")], NOW)
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    assert_eq!(reads.load(Ordering::SeqCst), 0, "a commit reads nothing");

    let (answered, answer) = std::sync::mpsc::channel();
    let asker = {
        let hot = hot.clone();
        std::thread::spawn(move || {
            noted::begin();
            let counts = hot.quality_counts().map(|counts| in_force(&counts));
            answered.send((counts, noted::take())).unwrap();
        })
    };
    let Ok((counts, layer)) = answer.recv_timeout(std::time::Duration::from_secs(5)) else {
        go_on.send(()).unwrap();
        asker.join().unwrap();
        panic!("the asker waited on the record: it read the count itself");
    };
    assert_eq!(counts.expect("answered what is held"), 1);
    assert_eq!(layer, (true, "catalogue"), "from memory");
    has_begun
        .recv_timeout(std::time::Duration::from_secs(20))
        .expect("one read, begun by the asking, off the asker's path");
    assert_eq!(in_force(&hot.quality_counts().unwrap()), 1, "held, again");
    assert_eq!(reads.load(Ordering::SeqCst), 1, "never a second read");

    go_on.send(()).unwrap();
    let landed = hot
        .quality_counts_within(None, std::time::Duration::ZERO)
        .expect("the read brings it up to date");
    assert_eq!(in_force(&landed), 2);
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    asker.join().unwrap();
}

/// Review finding F10 (batch n): a count whose read failed is not read
/// again at every ask: each asker within a pause after the failure is
/// refused at once for load, saying why it failed, and reads nothing. A
/// count that could not be read within the serving session's bound was
/// read again by each ask, back to back, at the record.
#[test]
fn a_count_whose_read_failed_is_read_again_only_after_a_pause() {
    use std::sync::atomic::Ordering;
    let record = Arc::new(MemoryStore::new());
    let reads = counted_reads(&record, std::time::Duration::ZERO, true);
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let pause = std::time::Duration::from_millis(300);
    hot.pausing_counts_first(pause);
    for _ in 0..20 {
        let refused = hot
            .quality_counts()
            .expect_err("it cannot be read")
            .on_the_bus();
        assert!(refused.contains("the count was not read"), "{refused}");
        assert!(
            meridian_bus::refusal_retry_after(&refused).is_some_and(|seconds| seconds >= 1),
            "{refused}"
        );
    }
    assert_eq!(
        reads.load(Ordering::SeqCst),
        1,
        "read once, and not again within its pause"
    );

    // Past its pause, the next to ask begins one more read; failed again,
    // the pause after it is twice as long.
    std::thread::sleep(pause + std::time::Duration::from_millis(50));
    hot.quality_counts().expect_err("it cannot be read");
    assert_eq!(reads.load(Ordering::SeqCst), 2, "read again past its pause");
    std::thread::sleep(pause + std::time::Duration::from_millis(50));
    hot.quality_counts().expect_err("it cannot be read");
    assert_eq!(
        reads.load(Ordering::SeqCst),
        2,
        "the second pause is longer"
    );
}

/// The pause after a count's failed reads in a row: the scrub's back-off's
/// shape, at a count's scale -- ten seconds, doubled each time, at most
/// [`crate::hot::COUNTS_BEHIND_AT_MOST`].
#[test]
fn a_counts_pause_after_failed_reads_doubles_to_its_bound() {
    use crate::hot::{pause_after, COUNT_PAUSE_FIRST};
    let seconds = |failed| pause_after(COUNT_PAUSE_FIRST, failed).as_secs();
    assert_eq!([1, 2, 3, 4, 5, 40].map(seconds), [10, 20, 40, 60, 60, 60]);
}

/// Review finding F6 (batch n): where no thread can be made for a count's
/// read, its asker is refused at once, saying so, with a retry-after. It
/// took its turn's mark after the failed beginning had already ended it, so
/// it waited for another read that never came: to its request's end, then
/// refused for having waited, or with no end to its wait, for ever.
#[test]
fn a_count_with_no_thread_to_read_it_on_is_refused_at_once_saying_so() {
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let asked = |until: Option<std::time::Duration>| {
        let hot = hot.clone();
        let (answered, answer) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            crate::hot::NO_THREAD_FOR_A_COUNT.set(true);
            let began = std::time::Instant::now();
            let asked = hot.quality_counts_within(
                until.map(|until| began + until),
                crate::hot::COUNTS_BEHIND_AT_MOST,
            );
            answered.send((asked.map(|_| ()), began.elapsed())).unwrap();
        });
        answer.recv_timeout(std::time::Duration::from_secs(5))
    };
    for until in [Some(std::time::Duration::from_secs(2)), None] {
        let Ok((asked, waited)) = asked(until) else {
            panic!("{until:?}: the asker waits for ever on a read never begun");
        };
        let refused = asked.expect_err("nothing to answer").on_the_bus();
        assert!(
            refused.contains("no thread to read it on"),
            "{until:?}: {refused}"
        );
        assert!(
            meridian_bus::refusal_retry_after(&refused).is_some_and(|seconds| seconds >= 1),
            "{refused}"
        );
        assert!(
            waited < std::time::Duration::from_millis(500),
            "{until:?}: it waited {waited:?}"
        );
    }
}

/// The record's reads of the listing's counts, each waiting once begun to
/// be let go on: how many began, each one's beginning, and the letting go.
fn gated_reads(
    record: &MemoryStore,
) -> (
    Arc<std::sync::atomic::AtomicUsize>,
    std::sync::mpsc::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (begun, has_begun) = std::sync::mpsc::channel::<()>();
    let (go_on, may_go_on) = std::sync::mpsc::channel::<()>();
    let (begun, may_go_on) = (
        std::sync::Mutex::new(begun),
        std::sync::Mutex::new(may_go_on),
    );
    let counted = reads.clone();
    record.on_counts_read(move |_| {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        begun.lock().unwrap().send(()).unwrap();
        may_go_on
            .lock()
            .unwrap()
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("let go on");
        Ok(())
    });
    (reads, has_begun, go_on)
}

/// What is held further behind a commit than it may be answered
/// ([`crate::hot::COUNTS_BEHIND_AT_MOST`]) is not answered while it is read
/// again: its asker waits for that read's answer, and reads nothing itself.
#[test]
fn a_count_held_further_behind_than_it_may_be_waits_for_the_read_of_it() {
    let behind_at_all = std::time::Duration::ZERO;
    use std::sync::atomic::Ordering;
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    hot.record("quotes", vec![quote_of(BTC, "a", NOW, "100")], NOW)
        .unwrap();
    assert_eq!(in_force(&hot.quality_counts().unwrap()), 1, "held now");
    hot.record("quotes", vec![quote_of(BTC, "b", NOW + 1, "101")], NOW)
        .unwrap();

    let (reads, has_begun, go_on) = gated_reads(&record);
    // Behind at all is too far behind, for these askers.
    let reader = {
        let hot = hot.clone();
        std::thread::spawn(move || hot.quality_counts_within(None, behind_at_all))
    };
    has_begun
        .recv_timeout(std::time::Duration::from_secs(20))
        .expect("the one read begins");
    let asker = {
        let hot = hot.clone();
        std::thread::spawn(move || hot.quality_counts_within(None, behind_at_all))
    };
    std::thread::sleep(std::time::Duration::from_millis(100));
    assert!(!asker.is_finished(), "it waits, answered nothing held");

    go_on.send(()).unwrap();
    assert_eq!(in_force(&reader.join().unwrap().unwrap()), 2);
    assert_eq!(in_force(&asker.join().unwrap().unwrap()), 2);
    assert_eq!(reads.load(Ordering::SeqCst), 1, "one read for both");
}

/// A request that waits for another's read of a count waits no longer than
/// its own wait (section 10a, overload answered): then it is refused for
/// load with a retry-after, and reads nothing itself.
#[test]
fn an_asker_whose_wait_ends_before_the_read_of_a_count_is_told_to_ask_again() {
    use std::sync::atomic::Ordering;
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let (reads, has_begun, go_on) = gated_reads(&record);
    let reader = {
        let hot = hot.clone();
        std::thread::spawn(move || hot.quality_counts())
    };
    has_begun
        .recv_timeout(std::time::Duration::from_secs(20))
        .expect("the one read begins");

    let began = std::time::Instant::now();
    let wait = std::time::Duration::from_millis(60);
    let refused = hot
        .quality_counts_within(Some(began + wait), crate::hot::COUNTS_BEHIND_AT_MOST)
        .expect_err("no answer came by the end of its wait")
        .on_the_bus();
    assert!(began.elapsed() >= wait);
    assert!(
        meridian_bus::refusal_retry_after(&refused).is_some_and(|seconds| seconds >= 1),
        "{refused}"
    );
    assert_eq!(reads.load(Ordering::SeqCst), 1, "it read nothing itself");

    go_on.send(()).unwrap();
    reader.join().unwrap().expect("the one read answers");
    hot.quality_counts().expect("held now");
    assert_eq!(reads.load(Ordering::SeqCst), 1);
}

/// The dataset the quotes of [`quote_of`] name as theirs.
const LIVE: &str = "coinbase-1:live";

/// A read of the latest quote of `subject` in it, as a page asks it.
fn latest_quote(subject: &str) -> crate::store::Query {
    crate::store::Query {
        datasets: vec![LIVE.into()],
        subjects: vec![subject.into()],
        data_type: DataType::Quote,
        kinds: Vec::new(),
        interval_ns: 0,
        when: crate::store::When::Latest { at_ns: 0 },
        as_of_ns: 0,
        published_as_of_ns: 0,
        latest_only: true,
    }
}

/// The versions a read of the latest answers, and whether memory answered.
fn versions(hot: &HotStore, query: &crate::store::Query) -> (Vec<u64>, (bool, &'static str)) {
    noted::begin();
    let rows = hot.read(query).unwrap();
    (
        rows.iter().map(|row| row.meta().version).collect(),
        noted::take(),
    )
}

/// A restatement of a key held that memory cannot apply removes it, as only
/// the record can say what the key answers then; the key is queued for the loader, so the next read
/// is answered from memory, with the restated row (dev, 2026-12-08: three
/// datasets restated the day's close about once a minute each, and the
/// first read after each went to the record, which did not answer it within
/// its caller's wait). It was removed and not queued before: the next read
/// was the record's.
#[test]
fn a_held_key_a_restatement_removes_is_loaded_again_off_the_reads_path() {
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let query = latest_quote(BTC);
    hot.record(LIVE, vec![quote_of(BTC, "a", NOW, "100")], NOW)
        .unwrap();
    assert_eq!(versions(&hot, &query), (vec![1], (false, "record")));
    hot.load_wanted();
    assert_eq!(versions(&hot, &query), (vec![1], (true, "latest")), "held");

    // Restated invalid: only the record says which version is the latest
    // not invalid (a restatement it can say is applied in place).
    let mut invalid = quote_of(BTC, "a", NOW, "101");
    invalid.meta_mut().quality = QualityState::Invalid as i32;
    let restated = hot.record(LIVE, vec![invalid], NOW + 1).unwrap();
    assert_eq!(restated.rows[0].meta().version, 2);
    hot.load_wanted();
    assert_eq!(
        versions(&hot, &query),
        (vec![2], (true, "latest")),
        "loaded again by the loader, not by this read"
    );
    assert_eq!(
        format!("{:?}", hot.read(&query).unwrap()),
        format!("{:?}", record.read(&query).unwrap()),
        "the record's answer"
    );
}

/// A load a restatement spoils is not installed, and is queued again: the
/// key is loaded with what spoiled it, off the read's path. It was dropped
/// before, and the next read was the record's.
#[test]
fn a_load_a_restatement_spoils_is_queued_again() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let query = latest_quote(BTC);
    hot.record(LIVE, vec![quote_of(BTC, "a", NOW, "100")], NOW)
        .unwrap();
    assert_eq!(versions(&hot, &query), (vec![1], (false, "record")));
    hot.load_wanted();
    assert_eq!(versions(&hot, &query), (vec![1], (true, "latest")), "held");

    // The next read of the record, the loader's, has a second restatement
    // commit while it reads.
    let armed = Arc::new(AtomicBool::new(true));
    let (once, writer) = (armed.clone(), Arc::downgrade(&hot));
    record.on_rows_read(move || {
        if once.swap(false, Ordering::SeqCst) {
            let hot = writer.upgrade().expect("the hot layer");
            hot.record(LIVE, vec![quote_of(BTC, "a", NOW, "102")], NOW + 2)
                .unwrap();
        }
    });
    // An invalid version: evicted, as only the record says which version is
    // the latest not invalid.
    let mut invalid = quote_of(BTC, "a", NOW, "101");
    invalid.meta_mut().quality = QualityState::Invalid as i32;
    hot.record(LIVE, vec![invalid], NOW + 1).unwrap();
    hot.load_wanted();
    assert!(!armed.load(Ordering::SeqCst), "the loader read the record");
    assert_eq!(
        versions(&hot, &query),
        (vec![3], (true, "latest")),
        "loaded again with what spoiled its load"
    );
}

/// A quote of `row_key` naming each of `subjects`.
fn quote_on(subjects: &[&str], row_key: &str, at: i64, bid: &str) -> Observation {
    let mut row = quote_of(subjects[0], row_key, at, bid);
    for subject in &subjects[1..] {
        row.meta_mut().subjects.push(SubjectRef {
            entity_id: (*subject).into(),
            ..Default::default()
        });
    }
    row
}

/// A row restated, already held as its conflation key's latest -- the same
/// row key and subjects, the same valid time, the new version not invalid,
/// no closed day -- is applied to what each of its keys holds as it
/// commits, as a new row is: a bar still forming is restated as it fills
/// (the-lake), and each restatement evicted its keys, so a key restated
/// about once a minute was read from the record again each time (dev,
/// 2026-12-09). Any other restatement evicts as before. After every batch
/// memory's answer is the record's, and every load the batch caused is
/// counted: one applied in place causes none.
#[tokio::test(flavor = "multi_thread")]
async fn a_restated_row_held_as_its_keys_latest_is_applied_in_place_answering_as_the_record() {
    use meridian_domain::v1::DateCheck;
    use std::sync::atomic::{AtomicUsize, Ordering};
    thread_local! {
        static COMPARING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }
    let h = harness();
    h.lake.configured(&live_configuration());
    let (hot_lake, hot) = hot_lake(&h, h.store.clone(), Bounds::DEFAULT);
    let record = h.store.clone();
    let loads = Arc::new(AtomicUsize::new(0));
    let racing: Arc<std::sync::Mutex<Option<Observation>>> = Default::default();
    {
        let (loaded, racing, writer) = (loads.clone(), racing.clone(), Arc::downgrade(&hot));
        let clock = h.clock.clone();
        record.on_rows_read(move || {
            if COMPARING.with(|comparing| comparing.get()) {
                return;
            }
            loaded.fetch_add(1, Ordering::SeqCst);
            // A commit while the loader reads.
            if let Some(row) = racing.lock().unwrap().take() {
                let hot = writer.upgrade().expect("the hot layer");
                hot.record(LIVE, vec![row], clock.now_ns()).unwrap();
            }
        });
    }
    // A subject's latest as a read answers it: memory's answer the
    // record's, and whether memory gave it.
    let answered = |subject: &str| {
        COMPARING.with(|comparing| comparing.set(true));
        let (memory, from_memory) = latest(&hot_lake, &[subject]);
        let (record, _) = latest(&h.lake, &[subject]);
        let (all, _) = latest(&hot_lake, &SUBJECTS);
        assert_eq!(all, latest(&h.lake, &SUBJECTS).0, "every subject");
        COMPARING.with(|comparing| comparing.set(false));
        assert_eq!(memory, record, "{subject}");
        from_memory
    };
    // The loads the last batch caused, once each is done, and every key held
    // again.
    let since = std::cell::Cell::new(0);
    let loaded = || {
        hot.load_wanted();
        for subject in SUBJECTS {
            if !answered(subject) {
                hot.load_wanted();
                assert!(answered(subject), "{subject} held once loaded");
            }
        }
        loads.load(Ordering::SeqCst) - since.get()
    };
    // Each batch committed at the lake's clock, which reads cut off at.
    let commit = |rows: Vec<Observation>| {
        h.clock.advance(1);
        since.set(loads.load(Ordering::SeqCst));
        hot.record(LIVE, rows, h.clock.now_ns()).unwrap();
    };
    commit(vec![
        quote_of(BTC, "a", NOW, "100"),
        quote_of(USDC, "u", NOW, "1"),
        quote_on(&[AAPL, USDC], "pair", NOW, "5"),
    ]);
    loaded();

    // The forming row restated as it fills: kept in place, every time.
    for bid in ["101", "102", "103"] {
        commit(vec![quote_of(BTC, "a", NOW, bid)]);
        assert!(answered(BTC), "restated in place, at {bid}");
        assert_eq!(loaded(), 0, "nothing loaded again, at {bid}");
    }
    // A row naming two subjects, restated naming both: in place in each.
    commit(vec![quote_on(&[AAPL, USDC], "pair", NOW, "6")]);
    assert!(answered(AAPL) && answered(USDC), "in place under both");
    assert_eq!(loaded(), 0, "nothing loaded again");

    // Restated invalid: "latest not invalid" is the record's to say.
    let mut bad = quote_of(BTC, "a", NOW, "1");
    bad.meta_mut().quality = QualityState::Invalid as i32;
    commit(vec![bad]);
    answered(BTC);
    assert!(loaded() > 0, "an invalid version evicts");
    // Restated valid over that invalid latest: in place.
    commit(vec![quote_of(BTC, "a", NOW, "104")]);
    assert!(answered(BTC));
    assert_eq!(loaded(), 0, "valid over invalid, in place");

    // Restated on a closed day: evicted.
    let mut closed = quote_of(BTC, "a", NOW, "105");
    closed.meta_mut().closed_day = Some(DateCheck {
        reason: meridian_domain::v1::DateCheckReason::Holiday as i32,
        ..Default::default()
    });
    commit(vec![closed]);
    answered(BTC);
    assert!(loaded() > 0, "a closed day evicts");

    // A row that is not its key's latest, restated: evicted.
    commit(vec![quote_of(BTC, "b", NOW + 10, "200")]);
    assert!(answered(BTC));
    assert_eq!(loaded(), 0, "a new row, appended");
    commit(vec![quote_of(BTC, "a", NOW, "106")]);
    answered(BTC);
    assert!(loaded() > 0, "not the latest: evicted");

    // Restated naming fewer subjects: evicted under each it names.
    commit(vec![quote_on(&[AAPL], "pair", NOW, "7")]);
    for subject in SUBJECTS {
        answered(subject);
    }
    assert!(loaded() > 0, "fewer subjects: evicted");

    // A load raced by a restatement that is applied in place. The race is
    // armed before the commit that evicts the key: the loader's own thread
    // is woken by that commit and may read the record at once, and nothing
    // reads the record's rows between the arming and the commit.
    let mut bad = quote_of(USDC, "u", NOW, "0");
    bad.meta_mut().quality = QualityState::Invalid as i32;
    *racing.lock().unwrap() = Some(quote_of(USDC, "u", NOW, "2"));
    commit(vec![bad]);
    assert!(loaded() > 0, "loaded, raced");
    assert!(racing.lock().unwrap().is_none(), "the race ran");
    for subject in SUBJECTS {
        assert!(answered(subject), "{subject} held after the race");
    }
}

/// A rate of `row_key` on `subject`, published at `published`: in force by
/// its published time, not its version.
fn rate_of(subject: &str, row_key: &str, published: i64) -> Observation {
    use meridian_domain::v1::{RateKind, SourceTime, SourceTimeKind};
    Observation::Rate(Box::new(meridian_domain::v1::Rate {
        meta: Some(ObservationMeta {
            row_key: row_key.into(),
            subjects: vec![SubjectRef {
                entity_id: subject.into(),
                ..Default::default()
            }],
            source: Some(Source {
                instance_id: "coinbase-1".into(),
                dataset: LIVE.into(),
                ..Default::default()
            }),
            valid_from_ns: NOW,
            source_times: vec![SourceTime {
                kind: SourceTimeKind::Published as i32,
                at_ns: published,
            }],
            ..Default::default()
        }),
        kind: RateKind::Fixing as i32,
        ..Default::default()
    }))
}

/// What a read answers, as text: memory's and the record's compared.
fn answer(store: &dyn Store, query: &crate::store::Query) -> String {
    format!("{:?}", store.read(query).unwrap())
}

/// The in-place update's own tests (review, batch n): a rate is in force by
/// its published time, so a rate held and restated is never applied in
/// place -- restated as published before the version held, the record
/// keeps the held one in force -- and memory answers as the record does.
#[test]
fn a_rate_restated_is_never_applied_in_place_and_answers_as_the_record() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let query = crate::store::Query {
        data_type: DataType::Rate,
        ..latest_quote(BTC)
    };
    hot.record(LIVE, vec![rate_of(BTC, "fix", NOW)], NOW)
        .unwrap();
    versions(&hot, &query);
    hot.load_wanted();
    assert_eq!(versions(&hot, &query), (vec![1], (true, "latest")), "held");
    // The loads of the key from the record: each read of the record's rows
    // that is not this test's own comparing. A restatement that evicts
    // causes one, on the loader's thread or this one, whichever is first;
    // one applied in place causes none. (Whether the first read after it
    // is the record's depends on which thread is first, so says neither.)
    thread_local! {
        static COMPARING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }
    let loads = Arc::new(AtomicUsize::new(0));
    let loaded = loads.clone();
    record.on_rows_read(move || {
        if !COMPARING.with(|comparing| comparing.get()) {
            loaded.fetch_add(1, Ordering::SeqCst);
        }
    });
    let same = |said: &str| {
        COMPARING.with(|comparing| comparing.set(true));
        assert_eq!(answer(&*hot, &query), answer(&*record, &query), "{said}");
        COMPARING.with(|comparing| comparing.set(false));
    };
    for (published, at) in [(NOW - 10, NOW + 1), (NOW + 10, NOW + 2)] {
        let before = loads.load(Ordering::SeqCst);
        hot.record(LIVE, vec![rate_of(BTC, "fix", published)], at)
            .unwrap();
        same("as it commits");
        hot.load_wanted();
        assert!(
            loads.load(Ordering::SeqCst) > before,
            "evicted and loaded again, not applied in place"
        );
        assert_eq!(versions(&hot, &query).1, (true, "latest"), "held again");
        same("loaded again");
    }
}

/// The in-place update's own tests: a read cut off before a restatement
/// applied in place is the record's, and answers the version then in
/// force; one cut off after it is memory's, with the restated version.
#[test]
fn a_read_as_of_before_a_restatement_applied_in_place_answers_as_the_record() {
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let latest = latest_quote(BTC);
    hot.record(LIVE, vec![quote_of(BTC, "a", NOW, "100")], NOW)
        .unwrap();
    versions(&hot, &latest);
    hot.load_wanted();
    hot.record(LIVE, vec![quote_of(BTC, "a", NOW, "101")], NOW + 10)
        .unwrap();
    assert_eq!(
        versions(&hot, &latest),
        (vec![2], (true, "latest")),
        "applied in place"
    );
    let before = crate::store::Query {
        as_of_ns: NOW + 5,
        ..latest_quote(BTC)
    };
    assert_eq!(versions(&hot, &before), (vec![1], (false, "record")));
    assert_eq!(answer(&*hot, &before), answer(&*record, &before));
    let after = crate::store::Query {
        as_of_ns: NOW + 20,
        ..latest_quote(BTC)
    };
    // A time its caller names is the record's, whichever it is; the lake's
    // own cut-off is memory's.
    assert_eq!(versions(&hot, &after), (vec![2], (false, "record")));
    crate::reader::cut_off_its_own(NOW + 20);
    assert_eq!(versions(&hot, &after), (vec![2], (true, "latest")));
    assert_eq!(answer(&*hot, &after), answer(&*record, &after));
    crate::reader::begin();
}

/// The in-place update's own tests: a restatement applied in place that
/// makes what memory holds larger keeps it within its bound, the least
/// used key let go, and every read answers as the record does.
#[test]
fn a_restatement_applied_in_place_past_the_bound_trims_and_answers_as_the_record() {
    use meridian_domain::v1::{SourceTime, SourceTimeKind};
    let record = Arc::new(MemoryStore::new());
    record
        .record(
            LIVE,
            vec![
                quote_of(BTC, "a", NOW, "100"),
                quote_of(USDC, "u", NOW, "1"),
            ],
            NOW,
        )
        .unwrap();
    // The bound: both keys as first held, and a little.
    let measured = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    for subject in [BTC, USDC] {
        versions(&measured, &latest_quote(subject));
    }
    measured.load_wanted();
    let ((keys, bytes), _) = measured.held();
    assert_eq!(keys, 2);
    let bound = Bounds {
        latest_bytes: bytes + 200,
        listings_bytes: Bounds::DEFAULT.listings_bytes,
    };
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, bound);
    for subject in [BTC, USDC] {
        versions(&hot, &latest_quote(subject));
    }
    hot.load_wanted();
    assert_eq!(hot.held().0 .0, 2, "both held");

    // Restated in place, larger by far more than the slack.
    let mut larger = quote_of(BTC, "a", NOW, "101");
    larger.meta_mut().source_times = (0..60)
        .map(|at| SourceTime {
            kind: SourceTimeKind::VendorReceived as i32,
            at_ns: NOW - at,
        })
        .collect();
    hot.record(LIVE, vec![larger], NOW + 1).unwrap();
    let ((keys, bytes), _) = hot.held();
    assert!(bytes <= bound.latest_bytes, "{bytes} held past the bound");
    assert!(keys < 2, "a key let go");
    for subject in [BTC, USDC] {
        let query = latest_quote(subject);
        assert_eq!(answer(&*hot, &query), answer(&*record, &query), "{subject}");
        hot.load_wanted();
        assert_eq!(answer(&*hot, &query), answer(&*record, &query), "{subject}");
        assert!(hot.held().0 .1 <= bound.latest_bytes);
    }
}

/// The in-place update's own tests: after restatements applied in place, a
/// restarted layer over the same record -- holding nothing -- answers as
/// the layer before it and as the record, before and once loaded.
#[test]
fn a_layer_restarted_after_restatements_applied_in_place_answers_the_same() {
    let record = Arc::new(MemoryStore::new());
    let before = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let query = latest_quote(BTC);
    before
        .record(LIVE, vec![quote_of(BTC, "a", NOW, "100")], NOW)
        .unwrap();
    versions(&before, &query);
    before.load_wanted();
    for (bid, at) in [("101", NOW + 1), ("102", NOW + 2)] {
        before
            .record(LIVE, vec![quote_of(BTC, "a", NOW, bid)], at)
            .unwrap();
    }
    assert_eq!(versions(&before, &query), (vec![3], (true, "latest")));

    let after = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    assert_eq!(versions(&after, &query), (vec![3], (false, "record")));
    assert_eq!(answer(&*after, &query), answer(&*before, &query));
    after.load_wanted();
    assert_eq!(versions(&after, &query), (vec![3], (true, "latest")));
    assert_eq!(answer(&*after, &query), answer(&*record, &query));
}

/// The bound of a writer's held copy: one lease duration (6 s) on a manual
/// clock, the member holding [`HELD`] and its database's head read from
/// `head`.
fn held_to_a_bound(
    hot: &HotStore,
    head: Arc<std::sync::Mutex<meridian_changes::token::Token>>,
) -> Arc<ManualClock> {
    let clock = Arc::new(ManualClock::at(NOW));
    hot.held_to(Arc::new(meridian_changes::held::Seat::one(
        meridian_changes::held::Bound::new(
            clock.clone() as Arc<dyn Clock>,
            std::time::Duration::from_secs(6),
            || HELD,
            move |held| {
                Ok(meridian_changes::held::Shown::of(
                    *head.lock().unwrap(),
                    held,
                ))
            },
        ),
    )));
    clock
}

const HELD: meridian_changes::token::Token = meridian_changes::token::Token {
    generation: 1,
    epoch: 5,
};

/// M2 section 5 rule 5's bound (P-7 (b)): a writer's held latest rows answer
/// from memory only within one lease duration of its database's last
/// confirmation, a commit of its seat, counted from when it was sent. A raise
/// elsewhere, then the bound passing: the read goes to the record, which
/// answers the new owner's row, where the held copy answered the deposed
/// writer's without limit.
#[test]
fn a_deposed_writers_held_rows_answer_from_memory_only_within_a_lease_duration_of_its_last_commit()
{
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let head = Arc::new(std::sync::Mutex::new(HELD));
    let clock = held_to_a_bound(&hot, head.clone());
    let query = latest_quote(BTC);
    hot.record(LIVE, vec![quote_of(BTC, "a", NOW, "100")], NOW)
        .unwrap();
    assert_eq!(versions(&hot, &query), (vec![1], (false, "record")));
    hot.load_wanted();
    assert_eq!(versions(&hot, &query), (vec![1], (true, "latest")), "held");

    // Another takes the seat and raises the head; the deposed writer, cut
    // off, has heard of none of it. The new owner writes.
    *head.lock().unwrap() = meridian_changes::token::Token {
        generation: 1,
        epoch: 9,
    };
    record
        .record(LIVE, vec![quote_of(BTC, "b", NOW + 1, "101")], NOW + 1)
        .unwrap();
    clock.advance(6_000_000_000 - 1);
    assert_eq!(
        versions(&hot, &query),
        (vec![1], (true, "latest")),
        "within one lease duration of its commit's send: the old token's answer, M2 6.3's limit"
    );
    clock.advance(1);
    assert_eq!(
        versions(&hot, &query).1,
        (false, "record"),
        "past it, its head raised: the record's answer"
    );
    assert_eq!(
        answer(&*hot, &query),
        answer(&*record, &query),
        "the new owner's row in it"
    );
}

/// An idle owner that nobody deposed: past the bound, one read of its head
/// showing the token it holds confirms it, and memory answers again, with
/// at most one head read per lease duration.
#[test]
fn an_idle_writer_past_the_bound_reads_its_head_once_and_answers_from_memory_again() {
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let head = Arc::new(std::sync::Mutex::new(HELD));
    let clock = held_to_a_bound(&hot, head);
    let query = latest_quote(BTC);
    hot.record(LIVE, vec![quote_of(BTC, "a", NOW, "100")], NOW)
        .unwrap();
    assert_eq!(versions(&hot, &query), (vec![1], (false, "record")));
    hot.load_wanted();
    clock.advance(60_000_000_000);
    for _ in 0..3 {
        assert_eq!(versions(&hot, &query), (vec![1], (true, "latest")));
    }
    assert_eq!(hot.head_reads(), 1, "one head read confirmed it");
}

/// review-b2-part1 F3 (the CTO's condition 4): past the bound, a head
/// showing a higher token drops every latest row and listing the seat held
/// there, and the seat reads its head no more under the token it holds.
#[test]
fn a_head_raised_past_the_bound_drops_what_the_seat_held() {
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let head = Arc::new(std::sync::Mutex::new(HELD));
    let clock = held_to_a_bound(&hot, head.clone());
    let query = latest_quote(BTC);
    hot.record(LIVE, vec![quote_of(BTC, "a", NOW, "100")], NOW)
        .unwrap();
    assert_eq!(versions(&hot, &query), (vec![1], (false, "record")));
    hot.load_wanted();
    assert_ne!(hot.held().0 .0, 0, "held");
    *head.lock().unwrap() = meridian_changes::token::Token {
        generation: 1,
        epoch: 9,
    };
    clock.advance(6_000_000_000);
    assert_eq!(versions(&hot, &query).1, (false, "record"));
    assert_eq!(hot.held(), ((0, 0), (0, 0)), "dropped");
    for _ in 0..3 {
        assert_eq!(versions(&hot, &query).1, (false, "record"));
    }
    assert_eq!(hot.head_reads(), 1, "no head read past the drop");
}

/// review-b2-part1 F11: a commit confirms. With its database's head silent,
/// a held row read within one lease duration of the commit's send is
/// answered from memory, and no head is read.
#[test]
fn a_commit_confirms_the_held_copy_with_its_database_silent() {
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let clock = Arc::new(ManualClock::at(NOW));
    hot.held_to(Arc::new(meridian_changes::held::Seat::one(
        meridian_changes::held::Bound::new(
            clock.clone() as Arc<dyn Clock>,
            std::time::Duration::from_secs(6),
            || HELD,
            |_| Err("the database does not answer".to_string()),
        ),
    )));
    let query = latest_quote(BTC);
    hot.record(LIVE, vec![quote_of(BTC, "a", NOW, "100")], NOW)
        .unwrap();
    assert_eq!(versions(&hot, &query).1, (false, "record"), "not held yet");
    hot.load_wanted();
    hot.record(LIVE, vec![quote_of(BTC, "b", NOW + 1, "101")], NOW + 1)
        .unwrap();
    clock.advance(6_000_000_000 - 1);
    assert_eq!(versions(&hot, &query).1, (true, "latest"));
    assert_eq!(hot.head_reads(), 0, "the commit confirmed it");
}

/// review-b2-part1 F11: the window is counted from the batch's send, taken
/// before it goes. Here the commit takes four seconds (the layer under this
/// one stamps its own send four seconds on); two seconds after it, six from
/// the send, the held copy is the record's, after a head read.
#[test]
fn the_window_runs_from_the_batchs_send_not_its_commit() {
    let clock = Arc::new(ManualClock::at(NOW));
    let under = HotStore::new(Arc::new(MemoryStore::new()), Bounds::DEFAULT);
    let slow = Arc::new(std::sync::atomic::AtomicBool::new(false));
    under.held_to(Arc::new(meridian_changes::held::Seat::one(
        meridian_changes::held::Bound::new(
            clock.clone() as Arc<dyn Clock>,
            std::time::Duration::from_secs(6),
            {
                let (clock, slow) = (clock.clone(), slow.clone());
                move || {
                    if slow.swap(false, std::sync::atomic::Ordering::SeqCst) {
                        clock.advance(4_000_000_000);
                    }
                    HELD
                }
            },
            |held| Ok(meridian_changes::held::Shown::of(HELD, held)),
        ),
    )));
    let hot = HotStore::new(under as Arc<dyn Store>, Bounds::DEFAULT);
    hot.held_to(Arc::new(meridian_changes::held::Seat::one(
        meridian_changes::held::Bound::new(
            clock.clone() as Arc<dyn Clock>,
            std::time::Duration::from_secs(6),
            || HELD,
            |_| Err("the database does not answer".to_string()),
        ),
    )));
    let query = latest_quote(BTC);
    hot.record(LIVE, vec![quote_of(BTC, "a", NOW, "100")], NOW)
        .unwrap();
    assert_eq!(versions(&hot, &query).1, (false, "record"), "not held yet");
    hot.load_wanted();
    clock.advance(3_000_000_000);
    slow.store(true, std::sync::atomic::Ordering::SeqCst);
    hot.record(LIVE, vec![quote_of(BTC, "b", NOW + 1, "101")], NOW + 1)
        .unwrap();
    assert!(
        !slow.load(std::sync::atomic::Ordering::SeqCst),
        "the commit took its time"
    );
    clock.advance(2_000_000_000);
    assert_eq!(versions(&hot, &query).1, (false, "record"));
    assert_eq!(
        hot.head_reads(),
        1,
        "six seconds from the send: the head read, then the record"
    );
}

/// A read cut off before a row was assessed invalid, asked of a key loaded
/// since, answers as the record does: with the row.
#[test]
fn a_read_as_of_before_an_assessment_answers_as_the_record() {
    let record = Arc::new(MemoryStore::new());
    let hot = HotStore::new(record.clone() as Arc<dyn Store>, Bounds::DEFAULT);
    let rows = vec![
        quote_of(BTC, "a", NOW - 9, "100"),
        quote_of(BTC, "b", NOW, "900"),
    ];
    let made = hot.record(LIVE, rows, NOW).unwrap();
    hot.assess(&[crate::store::Assessment {
        dataset: LIVE.into(),
        sequence: 2,
        row_key: "b".into(),
        version: 1,
        state: meridian_domain::v1::QualityState::Invalid as i32,
        reasons: vec![],
        by_instance: String::new(),
        at_ns: NOW + 10,
    }])
    .unwrap();
    drop(made);
    let latest = latest_quote(BTC);
    versions(&hot, &latest);
    hot.load_wanted();
    let before = crate::store::Query {
        as_of_ns: NOW + 5,
        ..latest
    };
    assert_eq!(answer(&*hot, &before), answer(&*record, &before));
}
