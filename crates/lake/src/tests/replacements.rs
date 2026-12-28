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

// In the place of a_replacement_heard_in_silence_is_kept_by_the_sweep_once_the_store_answers:
// what is heard while the store refuses is kept by the sweep once it answers,
// read from the instrument store's list now, and logged once.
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

/// Each record's replacement by the next of `chain`, heard in that order: the
/// record it became is itself replaced later.
fn became(h: &Harness, chain: &[&str]) {
    for (i, step) in chain.windows(2).enumerate() {
        h.lake
            .hear(announced(event(step[0], step[1], i as i64 + 1)));
    }
}

/// A close kept under each of `records`, each its own key.
fn a_close_of_each(h: &Harness, records: &[&str]) {
    for subject in records {
        let row = close("coinbase-1", subject, subject, "2026-10-07", "3");
        let row = Observation::Price(Box::new(row));
        let dataset = row.dataset().to_string();
        h.store.record(&dataset, vec![row], NOW - 1_000).unwrap();
    }
}

/// [`answered`], in the order of their names.
fn sorted(h: &Harness, subject: &str) -> Vec<String> {
    let mut rows = answered(h, subject);
    rows.sort();
    rows
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chain_of_replacements_is_read_whole() {
    let store = Arc::new(MemoryStore::new());
    let h = begun(&store, &Listing::of(Vec::new()));
    let chain = ["LCL-1", "LCL-2", "LCL-3", "LCL-4"];
    a_close_of_each(&h, &chain);
    became(&h, &chain[..3]);
    assert_eq!(sorted(&h, "LCL-3"), chain[..3], "two steps");
    became(&h, &chain[2..]);
    assert_eq!(sorted(&h, "LCL-4"), chain, "three steps");
    // One replaced since answers what was recorded up to it, no more.
    assert_eq!(sorted(&h, "LCL-2"), chain[..2]);
    let kept = store.aliases().unwrap();
    assert_eq!(kept["LCL-1"], "LCL-2", "each alias as it was kept");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_is_answered_once_under_the_farthest_record_asked() {
    let store = Arc::new(MemoryStore::new());
    let h = begun(&store, &Listing::of(Vec::new()));
    a_close_of_each(&h, &["LCL-1"]);
    became(&h, &["LCL-1", "LCL-2", "LCL-3"]);
    for asked in [["LCL-2", "LCL-3"], ["LCL-3", "LCL-2"], ["LCL-1", "LCL-3"]] {
        let choice = SourceChoice::default();
        let answer = read(&h, "reporting-1", &asked, "2026-10-07", choice, 0);
        assert_eq!(answer.rows.len(), 1, "once, asked {asked:?}");
        let without = answer.unanswered.iter().flat_map(|said| &said.subject);
        let mut without: Vec<&str> = without.map(|s| s.entity_id.as_str()).collect();
        without.dedup();
        let other = asked.iter().find(|s| **s != "LCL-3").unwrap();
        assert_eq!(without, [*other], "under LCL-3, asked {asked:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_ring_of_replacements_is_read_once_round() {
    let store = Arc::new(MemoryStore::new());
    let h = begun(&store, &Listing::of(Vec::new()));
    let ring = ["LCL-1", "LCL-2", "LCL-3"];
    a_close_of_each(&h, &ring);
    became(&h, &["LCL-1", "LCL-2", "LCL-3", "LCL-1"]);
    for asked in ring {
        assert_eq!(sorted(&h, asked), ring, "asked {asked}");
    }
}

/// W10.2 over a chain: the first dataset in order that holds a row of the
/// record answers it, and one recorded under a replaced record is its row.
#[tokio::test(flavor = "multi_thread")]
async fn a_range_read_is_answered_by_the_first_dataset_holding_a_replaced_records_row() {
    let store = Arc::new(MemoryStore::new());
    let h = begun(&store, &Listing::of(Vec::new()));
    let row = |instance, subject| vec![close(instance, "k", subject, "2026-10-07", "3")];
    record(&h, "coinbase-1", row("coinbase-1", LOCAL), "").unwrap();
    record(&h, "kraken-1", row("kraken-1", AAPL), "").unwrap();
    let range = |side_by_side| {
        let asked = service::ReadRequest {
            data_type: DataType::Price,
            subjects: vec![SubjectRef {
                entity_id: AAPL.into(),
                ..Default::default()
            }],
            sources: Some(SourceChoice {
                side_by_side,
                ..Default::default()
            }),
            valid_from_ns: NOW - 30 * DAY,
            valid_until_ns: NOW + DAY,
            kinds: vec![],
            interval_ns: 0,
            at_ns: 0,
            business_date: String::new(),
            as_of_ns: 0,
            page_size: 0,
            cursor: String::new(),
            after: None,
            tenors: vec![],
            published_as_of_ns: 0,
            series_keys: vec![],
            all_series: false,
            dates: None,
            window: Default::default(),
            fields: vec![],
        };
        let by = envelope("reporting-1", true, "");
        let answer = tokio::task::block_in_place(|| h.lake.read(asked, &by)).unwrap();
        let rows = answer.rows.iter();
        let rows = rows.map(|row| (row.dataset().to_string(), row.subject().to_string()));
        rows.collect::<Vec<_>>()
    };
    let first = ("coinbase-1:daily".to_string(), LOCAL.to_string());
    let second = ("kraken-1:daily".to_string(), AAPL.to_string());
    let one = std::slice::from_ref;
    became(&h, &["LCL-2", AAPL]);
    assert_eq!(range(false), one(&second), "the first holds no row of it");
    became(&h, &[LOCAL, "LCL-2"]);
    assert_eq!(range(false), one(&first), "it does, two replacements away");
    assert_eq!(range(true), [first, second], "side by side, both");
}

/// What `run` warns of on this thread, each its message and its fields.
pub(super) fn warned(run: impl FnOnce()) -> Vec<String> {
    #[derive(Clone, Default)]
    struct Said(Arc<Mutex<Vec<String>>>);
    struct Line(String);
    impl tracing::field::Visit for Line {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0 += &format!("{field}={value:?} ");
        }
    }
    impl tracing::Subscriber for Said {
        fn enabled(&self, at: &tracing::Metadata<'_>) -> bool {
            *at.level() <= tracing::Level::WARN
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let mut line = Line(String::new());
            event.record(&mut line);
            self.0.lock().unwrap().push(line.0);
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }
    let said = Said::default();
    tracing::subscriber::with_default(said.clone(), run);
    let lines = std::mem::take(&mut *said.0.lock().unwrap());
    lines
}

/// The replaced record of each warning a sweep makes of one listed.
fn warned_of(h: &Harness) -> Vec<String> {
    let lines = warned(|| swept(h));
    let named = lines.iter().filter_map(|line| {
        let (_, rest) = line.split_once("replaced=")?;
        rest.split(' ').next().map(str::to_string)
    });
    named.collect()
}

/// The instrument store restored to before a replacement, and the record then
/// replaced by another: the first alias stands, and it is said.
#[tokio::test(flavor = "multi_thread")]
async fn one_listed_that_the_aliases_kept_do_not_reach_is_warned_of_once() {
    let store = Arc::new(MemoryStore::new());
    let listing = Listing::of(Vec::new());
    let h = begun(&store, &listing);
    became(&h, &[LOCAL, BTC]);
    let another = event(LOCAL, AAPL, 1);
    *listing.all.lock().unwrap() = vec![another, event("LCL-2", "LCL-2", 2)];
    assert_eq!(warned_of(&h), ["LCL-2", LOCAL]);
    assert_eq!(
        warned_of(&h),
        Vec::<String>::new(),
        "once, not once a sweep"
    );
    let kept = store.aliases().unwrap();
    assert_eq!(kept.len(), 1, "no alias is changed, nor one of itself kept");
    assert_eq!(kept[LOCAL], BTC);
}

/// The list names the record that stays now: one that a later page, or a
/// later round, completes the way to is no fault.
#[tokio::test(flavor = "multi_thread")]
async fn one_listed_is_judged_by_the_aliases_kept_as_the_list_ends() {
    let store = Arc::new(MemoryStore::new());
    let listing = Listing::of(Vec::new());
    let h = begun(&store, &listing);
    became(&h, &["LCL-1", "LCL-2"]);
    became(&h, &[LOCAL, BTC]);
    *listing.all.lock().unwrap() = vec![
        event("LCL-1", "LCL-3", 1),
        event(LOCAL, AAPL, 2),
        event("LCL-5", BTC, 3),
        event("LCL-2", "LCL-3", 4),
    ];
    store.refuse_alias(Some("LCL-2"));
    assert_eq!(warned_of(&h), Vec::<String>::new(), "a round cut short");
    store.refuse_alias(None);
    listing.asked();
    assert_eq!(warned_of(&h), [LOCAL], "carried from the round before");
    assert_eq!(listing.asked(), [3, 4]);
    assert_eq!(warned_of(&h), Vec::<String>::new());
}

/// The option chain of an underlying replaced twice: its expirations, its
/// series, and a quote read by the window its series expire in.
#[tokio::test(flavor = "multi_thread")]
async fn an_option_chain_is_read_through_every_replacement_of_its_underlying() {
    use crate::chain_tests::{self as chain, CHAIN};

    let store = Arc::new(MemoryStore::new());
    let h = begun(&store, &Listing::of(Vec::new()));
    h.lake.configured(&chain::configuration());
    let of = |mut row: Observation| {
        let meta = match &mut row {
            Observation::Series(series) => series.meta.as_mut(),
            Observation::Quote(quote) => quote.meta.as_mut(),
            _ => None,
        };
        meta.unwrap().subjects[0].entity_id = "LCL-1".into();
        row
    };
    let osi = "AAPL  261120C00230000";
    let series = chain::series(osi, "call", "230", "2026-11-20");
    let quote = chain::quote(osi, "1.10", "1.20", NOW);
    let rows = vec![
        of(Observation::Series(series)),
        of(Observation::Quote(Box::new(quote))),
    ];
    store.record(CHAIN, rows, NOW).unwrap();
    became(&h, &["LCL-1", "LCL-2", chain::AAPL]);

    let by = envelope("signal-1", true, "");
    let subjects = vec![SubjectRef {
        entity_id: chain::AAPL.into(),
        ..Default::default()
    }];
    let (expirations, listed, quotes) = tokio::task::block_in_place(|| {
        let asked = meridian_domain::v1::ListExpirationsRequest {
            underlying_id: chain::AAPL.into(),
            ..Default::default()
        };
        let expirations = h.lake.list_expirations(asked, &by).unwrap().expirations;
        let asked = meridian_domain::v1::ListSeriesRequest {
            subjects: subjects.clone(),
            ..Default::default()
        };
        let listed = h.lake.list_series(asked, &by).unwrap().series;
        let mut asked = chain::quotes_request(0, "");
        asked.window.from = meridian_domain::date::Date::parse("2026-11-01").ok();
        (expirations, listed, h.lake.read(asked, &by).unwrap().rows)
    });
    let dates = expirations.iter().map(|e| e.expiration_date.as_str());
    assert_eq!(dates.collect::<Vec<_>>(), ["2026-11-20"], "its expirations");
    assert_eq!(listed.len(), 1, "its series");
    assert_eq!(quotes.len(), 1, "its quotes in the window");
}
