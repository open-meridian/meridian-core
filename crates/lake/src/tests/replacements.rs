//! A replacement is announced once and nothing sends it again: one the lake
//! missed is asked of the instrument store, at a writer's start, at a
//! take-over and by the sweep that runs already.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use meridian_domain::v1::{ListReplacementsReply, ListReplacementsRequest};

use super::cut_offs::over_memory;
use super::*;

fn event(replaced: &str, by: &str, sequence: i64) -> InstrumentReplacedEvent {
    InstrumentReplacedEvent {
        replaced_instrument_id: replaced.into(),
        instrument: Some(InstrumentRecord {
            instrument_id: by.into(),
            ..Default::default()
        }),
        replaced_at_ns: NOW - 1_000,
        sequence,
        ..Default::default()
    }
}

fn announced(event: InstrumentReplacedEvent) -> Envelope {
    Envelope {
        meta: None,
        payload_type: "meridian.v1.InstrumentReplacedEvent".into(),
        payload: event.encode_to_vec(),
    }
}

/// The instrument store's list, three a page, with every sequence it was
/// asked after.
#[derive(Default)]
struct Listing {
    all: Mutex<Vec<InstrumentReplacedEvent>>,
    asked: Mutex<Vec<i64>>,
    silent: AtomicBool,
}

impl Listing {
    fn of(all: Vec<InstrumentReplacedEvent>) -> Arc<Listing> {
        let listing = Listing::default();
        *listing.all.lock().unwrap() = all;
        Arc::new(listing)
    }

    fn page(&self, after: i64) -> Result<ListReplacementsReply, String> {
        self.asked.lock().unwrap().push(after);
        if self.silent.load(Ordering::SeqCst) {
            return Err("the instrument store does not answer".into());
        }
        let all = self.all.lock().unwrap();
        let since = all.iter().filter(|event| event.sequence > after);
        let replacements: Vec<_> = since.take(3).cloned().collect();
        let sequence = replacements.last().map_or(after, |last| last.sequence);
        Ok(ListReplacementsReply {
            replacements,
            sequence,
        })
    }

    /// What it was asked after since last looked.
    fn asked(&self) -> Vec<i64> {
        std::mem::take(&mut self.asked.lock().unwrap())
    }
}

/// A writer begun over `store`, its first sweep's asks answered.
fn begun(store: &Arc<MemoryStore>, listing: &Arc<Listing>) -> Harness {
    let clock = Arc::new(ManualClock::at(NOW));
    let backend = Arc::new(MemoryBackend::new());
    let bus = Arc::new(Bus::single("lake-1", backend, clock.clone()));
    stand_ins(&bus);
    let answering = Arc::clone(listing);
    bus.serve(service::LIST_REPLACEMENTS, move |envelope| {
        let asked = ListReplacementsRequest::decode(&envelope.payload[..]).unwrap();
        let page = answering.page(asked.after_sequence)?;
        Ok((
            "meridian.v1.ListReplacementsReply".into(),
            page.encode_to_vec(),
        ))
    });
    // As the member does before it serves: its commits have an epoch.
    store.adopt().unwrap();
    let lake = service::serve(bus.clone(), store.clone(), clock.clone());
    lake.configured(&configuration(true, &[]));
    let last = listing.all.lock().unwrap().last().map_or(0, |e| e.sequence);
    let silent = listing.silent.load(Ordering::SeqCst);
    until(|| {
        let asked = listing.asked.lock().unwrap();
        asked.last().is_some_and(|after| silent || *after == last)
    });
    Harness {
        bus,
        store: Arc::clone(store),
        clock,
        lake,
    }
}

fn until(met: impl Fn() -> bool) {
    let begun = Instant::now();
    while !met() {
        assert!(begun.elapsed() < Duration::from_secs(10), "not met in time");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// The sweep's round, off the runtime's thread as the sweep runs it.
fn swept(h: &Harness) {
    tokio::task::block_in_place(|| h.lake.keep_listed());
}

/// The closes a read by `subject` answers, each by the record it names.
fn answered(h: &Harness, subject: &str) -> Vec<String> {
    let choice = SourceChoice::default();
    let answer = read(h, "reporting-1", &[subject], "2026-10-07", choice, 0);
    let rows = answer.rows.iter();
    rows.map(|row| row.subject().to_string()).collect()
}

fn recorded_under(h: &Harness, subject: &str) {
    let row = close("coinbase-1", "k", subject, "2026-10-07", "3");
    record(h, "coinbase-1", vec![row], "").unwrap();
}

/// Each alias's control change, as logged.
fn logged(store: &MemoryStore) -> Vec<Vec<u8>> {
    let page = store.read_changes(meridian_changes::CONTROL, 0, 100);
    let changes = page.unwrap().changes.into_iter();
    let aliases = changes.filter(|change| change.kind == crate::store::CONTROL_ALIAS);
    aliases.map(|change| change.body).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn one_announced_while_no_writer_runs_is_kept_at_the_start() {
    let store = Arc::new(MemoryStore::new());
    let before = begun(&store, &Listing::of(Vec::new()));
    recorded_under(&before, LOCAL);
    assert_eq!(answered(&before, AAPL), Vec::<String>::new());
    drop(before);

    let listing = Listing::of(vec![event(LOCAL, AAPL, 7)]);
    let after = begun(&store, &listing);
    assert_eq!(listing.asked(), [0, 7]);
    assert_eq!(answered(&after, AAPL), [LOCAL], "the row as recorded");
    // Dated when the lake took it, as one heard is.
    assert_eq!(logged(&store), [crate::store::alias_body(LOCAL, AAPL, NOW)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_a_running_writer_missed_is_kept_by_the_sweep_and_a_reader_answers_by_it() {
    let store = Arc::new(MemoryStore::new());
    let listing = Listing::of(Vec::new());
    let h = begun(&store, &listing);
    recorded_under(&h, LOCAL);
    // A reader member that holds the row, read before under its own record.
    let (reader, hot) = over_memory(&store, true);
    assert_eq!(answered(&reader, LOCAL), [LOCAL]);
    hot.load_wanted();
    assert_eq!(answered(&reader, LOCAL), [LOCAL]);

    listing.all.lock().unwrap().push(event(LOCAL, AAPL, 1));
    swept(&h);
    assert_eq!(answered(&h, AAPL), [LOCAL]);
    assert_eq!(answered(&reader, AAPL), [LOCAL], "from what it holds");
    // Asked after it from then on, and kept once.
    listing.asked();
    swept(&h);
    assert_eq!(listing.asked(), [1]);
    assert_eq!(logged(&store).len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_refused_in_mid_page_is_gone_on_from_and_none_is_passed_over() {
    let store = Arc::new(MemoryStore::new());
    let listing = Listing::of(Vec::new());
    let h = begun(&store, &listing);
    let old = |n: i64| format!("LCL-{n}");
    *listing.all.lock().unwrap() = (1..=7).map(|n| event(&old(n), BTC, n)).collect();
    listing.asked();
    store.refuse_alias(Some("LCL-5"));
    swept(&h);
    assert_eq!(listing.asked(), [0, 3], "ended by the one refused");
    let kept = || store.aliases().unwrap().into_keys().collect::<Vec<_>>();
    assert_eq!(kept(), (1..=4).map(old).collect::<Vec<_>>());

    store.refuse_alias(None);
    swept(&h);
    assert_eq!(listing.asked(), [4, 7]);
    assert_eq!(kept(), (1..=7).map(old).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread")]
async fn one_heard_and_refused_is_kept_by_the_sweep_once_the_store_answers() {
    let store = Arc::new(MemoryStore::new());
    let listing = Listing::of(Vec::new());
    let h = begun(&store, &listing);
    let kept = || store.aliases().unwrap().get(LOCAL).cloned();
    listing.all.lock().unwrap().push(event(LOCAL, AAPL, 1));
    store.refuse_alias(Some(LOCAL));
    h.lake.hear(announced(event(LOCAL, AAPL, 1)));
    swept(&h);
    assert_eq!(kept(), None, "the store still refuses");
    store.refuse_alias(None);
    swept(&h);
    assert_eq!(kept().as_deref(), Some(AAPL));
    // Heard again by another: the first kept stands, logged once.
    h.lake.hear(announced(event(LOCAL, BTC, 1)));
    assert_eq!(kept().as_deref(), Some(AAPL));
    assert_eq!(logged(&store).len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_take_over_reads_the_list_from_the_first() {
    let store = Arc::new(MemoryStore::new());
    let listing = Listing::of(vec![event("LCL-9", BTC, 9)]);
    let h = begun(&store, &listing);
    listing.asked();
    swept(&h);
    assert_eq!(listing.asked(), [9]);

    // Under a new epoch: one the lake's own record no longer holds, below
    // the sequence held, is kept.
    let first = event(LOCAL, AAPL, 2);
    listing.all.lock().unwrap().insert(0, first);
    store.take_over(&Default::default()).unwrap();
    swept(&h);
    assert_eq!(listing.asked(), [0, 9]);
    assert_eq!(store.aliases().unwrap()[LOCAL], AAPL);

    // And by the member that takes over.
    let _next = begun(&store, &listing);
    assert_eq!(listing.asked(), [0, 9]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_serves_while_the_instrument_store_does_not_list() {
    let store = Arc::new(MemoryStore::new());
    let listing = Listing::of(vec![event(LOCAL, AAPL, 1)]);
    listing.silent.store(true, Ordering::SeqCst);
    let h = begun(&store, &listing);
    recorded_under(&h, LOCAL);
    assert_eq!(answered(&h, LOCAL), [LOCAL]);
    listing.silent.store(false, Ordering::SeqCst);
    swept(&h);
    assert_eq!(answered(&h, AAPL), [LOCAL]);
}
