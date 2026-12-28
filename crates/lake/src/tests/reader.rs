//! A reader member's store (contract v30, stage B): latest reads from a hot
//! layer the change log keeps current, the record's past from a read replica
//! that has reached the read's `read_after`, everything from the primary
//! past the read's wait, nothing written, and each reply's watermark the
//! position it was answered at.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_bus::read_after::{AllHeads, Position, Reads};
use meridian_pb::v1::{PartitionSequence, Watermark};

use super::*;
use crate::hot::{Bounds, HotStore};
use crate::reader::ReaderStore;
use crate::store::{Query, When};

const LIVE: &str = "coinbase-1:live";

fn quote_at(row_key: &str, at: i64, bid: &str) -> Observation {
    Observation::Quote(Box::new(quote(
        row_key,
        at,
        money(bid, "USD", ""),
        money("200", "USD", ""),
    )))
}

fn latest_query(as_of_ns: i64) -> Query {
    Query {
        datasets: vec![LIVE.into()],
        subjects: vec![BTC.into()],
        data_type: DataType::Quote,
        kinds: Vec::new(),
        interval_ns: 0,
        when: When::Latest { at_ns: 0 },
        as_of_ns,
        published_as_of_ns: 0,
        latest_only: true,
    }
}

fn bids(rows: &[Observation]) -> Vec<Option<Decimal>> {
    rows.iter()
        .map(|row| match row {
            Observation::Quote(quote) => quote.bid.clone().and_then(|bid| bid.amount),
            _ => None,
        })
        .collect()
}

fn bid(text: &str) -> Vec<Option<Decimal>> {
    text.split(',').map(decimal).collect()
}

fn mark(sequence: u64) -> Watermark {
    Watermark {
        partitions: vec![PartitionSequence {
            partition: LIVE.into(),
            sequence,
            epoch: 0,
            generation: 0,
        }],
    }
}

/// A reader whose replies' watermarks these tests do not read.
fn nothing_applied() -> crate::reader::Applied {
    Arc::new(std::collections::BTreeMap::new)
}

/// A member at a fixed position.
struct At(u64);

impl Position for At {
    fn heads(&self, _: &[String]) -> std::result::Result<HashMap<String, u64>, String> {
        Ok([(LIVE.to_string(), self.0)].into())
    }
}

#[test]
fn a_readers_hot_layer_is_kept_current_by_the_writers_change_log() {
    let primary: Arc<dyn Store> = Arc::new(MemoryStore::new());
    primary
        .record(LIVE, vec![quote_at("q1", NOW, "100")], NOW)
        .unwrap();
    let hot = HotStore::new(Arc::clone(&primary), Bounds::DEFAULT);
    let reader = ReaderStore::new(
        Arc::clone(&hot),
        Arc::clone(&primary),
        None,
        nothing_applied(),
    );
    assert_eq!(bids(&reader.read(&latest_query(0)).unwrap()), bid("100"));
    hot.load_wanted();
    let head = primary.heads().unwrap()[LIVE];
    // The writer commits; the reader holds what it held until it follows.
    primary
        .record(LIVE, vec![quote_at("q2", NOW + 1_000, "101")], NOW)
        .unwrap();
    assert_eq!(bids(&reader.read(&latest_query(0)).unwrap()), bid("100"));
    let changes = primary
        .read_changes(LIVE, head, meridian_changes::PAGE_MOST)
        .unwrap()
        .changes;
    assert!(!changes.is_empty());
    hot.follow(LIVE, &changes);
    let after = bids(&reader.read(&latest_query(0)).unwrap());
    assert!(after.contains(&decimal("101")), "{after:?}");
    // A partition it did not follow: dropped, and loaded again.
    hot.forget_dataset(LIVE);
    let again = bids(&reader.read(&latest_query(0)).unwrap());
    assert!(again.contains(&decimal("101")), "{again:?}");
}

/// A closed day's amendment and an assessment are `control`'s, and change any
/// dataset's rows: a reader that did not follow `control` holds none.
#[test]
fn a_reader_whose_control_was_not_followed_holds_no_datasets_rows() {
    let primary: Arc<dyn Store> = Arc::new(MemoryStore::new());
    primary
        .record(LIVE, vec![quote_at("q1", NOW, "100")], NOW)
        .unwrap();
    let hot = HotStore::new(Arc::clone(&primary), Bounds::DEFAULT);
    hot.read(&latest_query(0)).unwrap();
    hot.load_wanted();
    assert_eq!(hot.held().0 .0, 1, "the quote's latest is held");
    hot.forget_dataset(meridian_changes::CONTROL);
    assert_eq!(hot.held().0 .0, 0);
}

/// A page of a range whose database has not answered this reader yet drops
/// what is held of its dataset, for another range of it, and of no other;
/// one of `control` drops everything where it can change any dataset's rows.
#[test]
fn a_page_let_go_drops_what_it_changes_of_what_is_held() {
    const OTHER: &str = "kraken-1:live";
    let primary: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let hot = HotStore::new(Arc::clone(&primary), Bounds::DEFAULT);
    let mut query = latest_query(0);
    query.datasets.push(OTHER.into());
    for dataset in [LIVE, OTHER] {
        let quote = quote_at("q1", NOW, "100");
        primary.record(dataset, vec![quote], NOW).unwrap();
    }
    let held = || {
        hot.read(&query).unwrap();
        hot.load_wanted();
        hot.held().0 .0
    };
    let mut changes = primary
        .read_changes(LIVE, 0, meridian_changes::PAGE_MOST)
        .unwrap()
        .changes;
    assert_eq!(held(), 2);
    let range = crate::range::id(LIVE, 0, 0x7fff);
    hot.let_go(&range, &changes);
    assert_eq!(hot.held().0 .0, 1, "its dataset's dropped, not the other's");

    assert_eq!(held(), 2);
    hot.let_go(meridian_changes::CONTROL, &changes);
    assert_eq!(
        hot.held().0 .0,
        2,
        "a change of control that changes no rows"
    );
    changes[0].kind = crate::store::CONTROL_ASSESSMENT.into();
    hot.let_go(meridian_changes::CONTROL, &changes);
    assert_eq!(hot.held().0 .0, 0);
}

#[test]
fn a_reader_writes_nothing() {
    let primary: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let hot = HotStore::new(Arc::clone(&primary), Bounds::DEFAULT);
    let reader = ReaderStore::new(hot, Arc::clone(&primary), None, nothing_applied());
    assert!(reader
        .record(LIVE, vec![quote_at("q1", NOW, "100")], NOW)
        .is_err());
    assert!(reader.keep_alias("a", "b", NOW).is_err());
    assert!(reader.count_miss("x", NOW).is_err());
    assert!(primary.heads().unwrap().get(LIVE).is_none_or(|h| *h == 0));
}

#[test]
fn the_records_past_is_the_replicas_once_it_has_reached_the_read_else_the_primarys() {
    let primary: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let replica: Arc<dyn Store> = Arc::new(MemoryStore::new());
    for store in [&primary, &replica] {
        store
            .record(LIVE, vec![quote_at("q1", NOW, "100")], NOW)
            .unwrap();
    }
    // The primary is one row ahead of its replica.
    primary
        .record(LIVE, vec![quote_at("q2", NOW + 1_000, "101")], NOW)
        .unwrap();
    let ahead = primary.heads().unwrap()[LIVE];
    let behind = replica.heads().unwrap()[LIVE];
    assert!(ahead > behind);
    let hot = HotStore::new(Arc::clone(&primary), Bounds::DEFAULT);
    let reader = ReaderStore::new(
        hot,
        Arc::clone(&primary),
        Some(Arc::clone(&replica)),
        nothing_applied(),
    );
    let past = latest_query(NOW + 10_000_000_000);
    let reads = Reads::default();
    reads.keep("lake", Arc::new(At(ahead)));
    // Naming nothing: the replica answers the record's past.
    assert_eq!(bids(&reader.read(&past).unwrap()), bid("100"));
    // Naming what the replica has reached: the replica.
    let answered = reads
        .answer("platform.lake.query.list-quotes", &mark(behind), || {
            reader.read(&past).map_err(|failed| failed.to_string())
        })
        .unwrap();
    assert_eq!(bids(&answered), bid("100"));
    // Naming past it: the primary, never the replica behind it.
    let answered = reads
        .answer("platform.lake.query.list-quotes", &mark(ahead), || {
            reader.read(&past).map_err(|failed| failed.to_string())
        })
        .unwrap();
    assert_eq!(bids(&answered), bid("100,101"));
}

#[test]
fn past_its_wait_a_readers_read_is_the_primarys_every_part() {
    let primary: Arc<dyn Store> = Arc::new(MemoryStore::new());
    primary
        .record(LIVE, vec![quote_at("q1", NOW, "100")], NOW)
        .unwrap();
    let hot = HotStore::new(Arc::clone(&primary), Bounds::DEFAULT);
    let reader = ReaderStore::new(
        Arc::clone(&hot),
        Arc::clone(&primary),
        None,
        nothing_applied(),
    );
    reader.read(&latest_query(0)).unwrap();
    hot.load_wanted();
    assert_eq!(bids(&reader.read(&latest_query(0)).unwrap()), bid("100"));
    let head = primary.heads().unwrap()[LIVE];
    primary
        .record(LIVE, vec![quote_at("q2", NOW + 1_000, "101")], NOW)
        .unwrap();
    let ahead = primary.heads().unwrap()[LIVE];
    // The reader has applied to `head`; its primary is at `ahead`.
    let reads = Reads::default();
    reads.keep("lake", Arc::new(At(head)));
    reads.keep_primary("lake", Arc::new(At(ahead)));
    reads.set_bound(Duration::from_millis(50));
    let answered = reads
        .answer("platform.lake.query.list-quotes", &mark(ahead), || {
            reader
                .read(&latest_query(0))
                .map_err(|failed| failed.to_string())
        })
        .unwrap();
    assert_eq!(
        bids(&answered),
        bid("100,101"),
        "never the hot layer behind it"
    );
    // And a read it has reached is its hot layer's, as held.
    let answered = reads
        .answer("platform.lake.query.list-quotes", &mark(head), || {
            reader
                .read(&latest_query(0))
                .map_err(|failed| failed.to_string())
        })
        .unwrap();
    assert_eq!(bids(&answered), bid("100"));
}

/// A member at a fixed position of one partition.
struct AtHead(&'static str, u64);

impl Position for AtHead {
    fn heads(&self, _: &[String]) -> std::result::Result<HashMap<String, u64>, String> {
        Ok([(self.0.to_string(), self.1)].into())
    }
}

const DAILY: &str = "coinbase-1:daily";

fn daily_at(sequence: u64) -> Watermark {
    Watermark {
        partitions: vec![PartitionSequence {
            partition: DAILY.into(),
            sequence,
            epoch: 0,
            generation: 0,
        }],
    }
}

fn kept_close(store: &dyn Store, row_key: &str, date: &str, amount: &str) {
    store
        .record(
            DAILY,
            vec![Observation::Price(Box::new(close(
                "coinbase-1",
                row_key,
                BTC,
                date,
                amount,
            )))],
            NOW,
        )
        .unwrap();
}

fn answered_at(answer: &service::ReadAnswer) -> u64 {
    answer
        .watermark
        .partitions
        .iter()
        .find(|p| p.partition == DAILY)
        .map(|p| p.sequence)
        .unwrap()
}

/// A reader's reply carries a position its answer is at or past, taken
/// before its rows: what the reader has applied, for an answer from its hot
/// layer or, a key that did not hold, from the primary it loads from, whose
/// heads read after the rows would name a row the answer lacks; the
/// primary's past its wait; and no further than a read replica that answered
/// it had reached.
#[tokio::test(flavor = "multi_thread")]
async fn a_readers_reply_says_the_position_it_was_answered_at() {
    let clock = Arc::new(ManualClock::at(NOW));
    let bus = Arc::new(Bus::single(
        "lake-1",
        Arc::new(MemoryBackend::new()),
        clock.clone(),
    ));
    stand_ins(&bus);
    bus.serve_only(meridian_bus::read_after::is_read);
    let primary: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let replica: Arc<dyn Store> = Arc::new(MemoryStore::new());
    kept_close(primary.as_ref(), "k1", "2026-10-07", "5");
    kept_close(replica.as_ref(), "k1", "2026-10-07", "5");
    kept_close(primary.as_ref(), "k2", "2026-10-06", "6");
    let (behind, ahead) = (
        replica.heads().unwrap()[DAILY],
        primary.heads().unwrap()[DAILY],
    );
    assert!(behind < ahead);
    // The member has applied the writer's change log to `behind`.
    let applied = Arc::new(Mutex::new(BTreeMap::from([(DAILY.to_string(), behind)])));
    let hot = HotStore::new(Arc::clone(&primary), Bounds::DEFAULT);
    let reading = {
        let applied = Arc::clone(&applied);
        ReaderStore::new(
            Arc::clone(&hot),
            Arc::clone(&primary),
            Some(Arc::clone(&replica)),
            Arc::new(move || applied.lock().unwrap().clone()),
        )
    };
    let store = Arc::new(MemoryStore::new());
    let lake = service::serve(bus.clone(), reading, clock.clone());
    lake.configured(&configuration(true, &[]));
    let h = Harness {
        bus: bus.clone(),
        store,
        clock,
        lake,
    };
    let latest = || {
        crate::reader::begin();
        read(&h, "reporting-1", &[BTC], "", SourceChoice::default(), 0)
    };
    // A key its hot layer does not yet hold: read from the primary, which is
    // past what the reader has applied.
    let answer = latest();
    assert!(!answer.rows.is_empty());
    assert_eq!(answered_at(&answer), behind, "applied before the rows");
    // Held: its own position, though the primary is ahead.
    hot.load_wanted();
    let answer = latest();
    assert!(!answer.rows.is_empty());
    assert_eq!(answered_at(&answer), behind, "its own applied position");

    // Past its wait, from the primary: the primary's.
    let reads = bus.reads_after();
    reads.keep_primary(
        "lake",
        Arc::new(AllHeads({
            let primary = Arc::clone(&primary);
            move || primary.heads().map_err(|failed| failed.to_string())
        })),
    );
    reads.keep("lake", Arc::new(AtHead(DAILY, behind)));
    reads.set_bound(Duration::from_millis(50));
    let answer = reads
        .answer(service::LIST_PRICES, &daily_at(ahead), || Ok(latest()))
        .unwrap();
    assert_eq!(answered_at(&answer), ahead, "the primary's");

    // Applied to the head, a past read the replica answers says no more than
    // the replica had reached.
    *applied.lock().unwrap() = BTreeMap::from([(DAILY.to_string(), ahead)]);
    crate::reader::begin();
    let past = read(
        &h,
        "reporting-1",
        &[BTC],
        "2026-10-07",
        SourceChoice::default(),
        0,
    );
    assert_eq!(past.rows.len(), 1);
    assert_eq!(
        answered_at(&past),
        behind,
        "the replica's, behind what it applied"
    );
}

/// A plain latest read -- cut off at the lake's own now, its caller naming no
/// `as_of_ns` -- is a reader's hot layer's, answered at its own applied
/// position; a read as of a time its caller named is the record's past,
/// still the read replica's (contract v30, stage B; spec section 5,
/// "latest and by-ID reads from its hot layer; record reads from the read
/// secret").
#[tokio::test(flavor = "multi_thread")]
async fn a_readers_plain_latest_read_is_its_hot_layers_and_a_callers_as_of_the_replicas() {
    let clock = Arc::new(ManualClock::at(NOW));
    let bus = Arc::new(Bus::single(
        "lake-1",
        Arc::new(MemoryBackend::new()),
        clock.clone(),
    ));
    stand_ins(&bus);
    bus.serve_only(meridian_bus::read_after::is_read);
    let primary: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let replica: Arc<dyn Store> = Arc::new(MemoryStore::new());
    kept_close(primary.as_ref(), "k1", "2026-10-07", "5");
    kept_close(replica.as_ref(), "k1", "2026-10-07", "5");
    // Restated on the primary; the replica has not reached it.
    kept_close(primary.as_ref(), "k1", "2026-10-07", "7");
    let (behind, ahead) = (
        replica.heads().unwrap()[DAILY],
        primary.heads().unwrap()[DAILY],
    );
    assert!(behind < ahead);
    let hot = HotStore::new(Arc::clone(&primary), Bounds::DEFAULT);
    // The member has applied the writer's change log to the head.
    let reading = ReaderStore::new(
        Arc::clone(&hot),
        Arc::clone(&primary),
        Some(Arc::clone(&replica)),
        Arc::new(move || BTreeMap::from([(DAILY.to_string(), ahead)])),
    );
    let store = Arc::new(MemoryStore::new());
    let lake = service::serve(bus.clone(), reading, clock.clone());
    lake.configured(&configuration(true, &[]));
    let h = Harness {
        bus: bus.clone(),
        store,
        clock,
        lake,
    };
    let reading_at = |as_of_ns: i64| {
        crate::reader::begin();
        let answer = read(
            &h,
            "reporting-1",
            &[BTC],
            "",
            SourceChoice::default(),
            as_of_ns,
        );
        let (from_memory, _) = crate::hot::noted::peek();
        let prices: Vec<String> = answer
            .rows
            .iter()
            .map(|row| match row {
                Observation::Price(price) => amount(price),
                other => panic!("a price, not {other:?}"),
            })
            .collect();
        (prices, answered_at(&answer), from_memory)
    };
    // Its first read loads the key; held, the hot layer answers.
    reading_at(0);
    hot.load_wanted();
    assert_eq!(
        reading_at(0),
        (vec!["7".to_string()], ahead, true),
        "the hot layer's, at its own applied position"
    );
    // As of a time its caller named, after both versions were recorded: the
    // record's past, the replica's -- its row, and its position.
    assert_eq!(
        reading_at(NOW + 1_000_000_000),
        (vec!["5".to_string()], behind, false),
        "the replica's"
    );
}

/// A reader that answers from the primary without waiting -- the record's
/// past with no read replica set -- says the primary's position, never its
/// own applied one behind it (contract v30, stage B; spec section 5, "the
/// primary's for an answer from the primary"): a session's next read must
/// not be answered behind what it was told.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_answering_from_the_primary_unwaited_says_the_primarys_position() {
    let clock = Arc::new(ManualClock::at(NOW));
    let bus = Arc::new(Bus::single(
        "lake-1",
        Arc::new(MemoryBackend::new()),
        clock.clone(),
    ));
    stand_ins(&bus);
    bus.serve_only(meridian_bus::read_after::is_read);
    let primary: Arc<dyn Store> = Arc::new(MemoryStore::new());
    kept_close(primary.as_ref(), "k1", "2026-10-07", "5");
    let applied_to = primary.heads().unwrap()[DAILY];
    kept_close(primary.as_ref(), "k2", "2026-10-06", "6");
    let ahead = primary.heads().unwrap()[DAILY];
    assert!(applied_to < ahead);
    let reading = ReaderStore::new(
        HotStore::new(Arc::clone(&primary), Bounds::DEFAULT),
        Arc::clone(&primary),
        None,
        Arc::new(move || BTreeMap::from([(DAILY.to_string(), applied_to)])),
    );
    let store = Arc::new(MemoryStore::new());
    let lake = service::serve(bus.clone(), reading, clock.clone());
    lake.configured(&configuration(true, &[]));
    let h = Harness {
        bus: bus.clone(),
        store,
        clock,
        lake,
    };
    crate::reader::begin();
    let past = read(
        &h,
        "reporting-1",
        &[BTC],
        "2026-10-06",
        SourceChoice::default(),
        0,
    );
    assert_eq!(past.rows.len(), 1);
    assert_eq!(answered_at(&past), ahead, "the primary's, which answered");
}

/// `then` run once, on this thread, as an answer of `dataset` made on it has
/// its rows and is not given yet; and `read` meanwhile.
pub(super) fn as_its_rows_are_chosen<T>(
    dataset: &str,
    then: impl Fn() + Send + Sync + 'static,
    read: impl FnOnce() -> T,
) -> T {
    use meridian_changes::moves::points;
    let (mine, once) = (std::thread::current().id(), std::sync::Once::new());
    let arrived = move |_: &str| {
        if std::thread::current().id() == mine {
            once.call_once(&then);
        }
        Ok(())
    };
    points::arm("lake.read.chosen", dataset, Arc::new(arrived));
    let answer = read();
    points::disarm("lake.read.chosen", dataset);
    answer
}

/// An outcome recorded between a list's heads and its answer is past the
/// mark the list is answered at: the next catch-up is given it.
#[tokio::test(flavor = "multi_thread")]
async fn an_outcome_recorded_as_outcomes_are_listed_is_given_by_the_next_catch_up() {
    use meridian_domain::v1::{OutcomeDetermination as D, OutcomeStage as S};
    let h = Arc::new(harness());
    h.lake.configured(&outcomes_configuration());
    record_outcomes(&h, vec![outcome(NOW, S::Determined, D::Pays, "1.00")]).unwrap();
    h.clock.advance(1_000);
    let writer = h.clone();
    let recorded = move || {
        record_outcomes(&writer, vec![outcome(NOW, S::Final, D::Pays, "1.00")]).unwrap();
    };
    let first = as_its_rows_are_chosen("kalshi-1:outcomes", recorded, || {
        read_outcomes(&h, "reporting-1", 0, None).unwrap()
    });
    assert_eq!(stages(&first), [(S::Determined as i32, 1)]);
    h.clock.advance(1_000);
    let next = read_outcomes(&h, "reporting-1", 0, first.watermark).unwrap();
    assert_eq!(stages(&next), [(S::Final as i32, 2)], "never given");
}

/// The same of a data plugin's own last trades.
#[tokio::test(flavor = "multi_thread")]
async fn a_trade_recorded_as_a_plugin_reads_its_last_is_given_by_the_next_catch_up() {
    let h = Arc::new(harness());
    h.lake.configured(&live_configuration());
    let sold = |key: &str, at| Observation::Trade(Box::new(trade(key, NOW + at, "62000")));
    record_rows(&h, "trades", vec![sold("t1", 1_000)]).unwrap();
    h.clock.advance(3_000);
    let (writer, later) = (h.clone(), sold("t2", 2_000));
    let recorded = move || {
        record_rows(&writer, "trades", vec![later.clone()]).unwrap();
    };
    let asked = meridian_domain::v1::ListTradesRequest {
        subjects: vec![SubjectRef {
            entity_id: BTC.into(),
            ..Default::default()
        }],
        latest_recorded: true,
        ..Default::default()
    };
    let own = as_its_rows_are_chosen("coinbase-1:live", recorded, || {
        let plugin = envelope("coinbase-1", true, "");
        tokio::task::block_in_place(|| h.lake.latest_recorded(&asked, &plugin)).unwrap()
    });
    let key = |trade: &meridian_domain::v1::Trade| trade.meta.as_ref().unwrap().row_key.clone();
    assert_eq!(own.trades.iter().map(key).collect::<Vec<_>>(), ["t1"]);
    h.clock.advance(1_000);
    let next = live_read(&h, DataType::Trade, (0, 0), 0, own.watermark).unwrap();
    let given: Vec<String> = next
        .rows
        .iter()
        .map(|row| row.meta().row_key.clone())
        .collect();
    assert_eq!(given, ["t2"], "never given");
}

/// A row key so long that an answer of two holds its rows by their places
/// and reads each again at its page ([`crate::read::HELD_INLINE_MOST`]).
fn long(key: &str) -> String {
    format!("{key}{}", "x".repeat(crate::read::HELD_INLINE_MOST))
}

/// `keys`' trades recorded in `store` at `now_ns`.
fn sold(store: &dyn Store, keys: &[&str], now_ns: i64) {
    let rows = keys
        .iter()
        .map(|key| Observation::Trade(Box::new(trade(key, NOW, "62000"))));
    store.record(LIVE, rows.collect(), now_ns).unwrap();
}

/// A lake reading trades through a reader of `primary` and `replica` that
/// has applied the writer's change log to `applied`.
fn reading(primary: &Arc<MemoryStore>, replica: Option<Arc<dyn Store>>, applied: u64) -> Harness {
    reading_of(LIVE, primary, replica, applied)
}

/// The same, what it has applied being of `partition`.
pub(super) fn reading_of(
    partition: &'static str,
    primary: &Arc<MemoryStore>,
    replica: Option<Arc<dyn Store>>,
    applied: u64,
) -> Harness {
    let clock = Arc::new(ManualClock::at(NOW));
    let bus = Arc::new(Bus::single(
        "lake-1",
        Arc::new(MemoryBackend::new()),
        clock.clone(),
    ));
    stand_ins(&bus);
    bus.serve_only(meridian_bus::read_after::is_read);
    let store: Arc<dyn Store> = primary.clone();
    let reading = ReaderStore::new(
        HotStore::new(Arc::clone(&store), Bounds::DEFAULT),
        store,
        replica,
        Arc::new(move || BTreeMap::from([(partition.to_string(), applied)])),
    );
    let lake = service::serve(bus.clone(), reading, clock.clone());
    lake.configured(&live_configuration());
    Harness {
        bus,
        store: Arc::clone(primary),
        clock,
        lake,
    }
}

/// The trades recorded after `after`, a page of `page_size` at `cursor`:
/// their keys' first two letters, the place they are answered at, and the next page's cursor.
fn caught_up(h: &Harness, after: u64, page: (i64, u32, &str)) -> (Vec<String>, u64, String) {
    page_at(h, after, page).unwrap()
}

/// The same, or why it is refused.
fn page_at(
    h: &Harness,
    after: u64,
    (as_of_ns, page_size, cursor): (i64, u32, &str),
) -> Result<(Vec<String>, u64, String), String> {
    crate::reader::begin();
    let request = ReadRequest {
        data_type: DataType::Trade,
        subjects: vec![SubjectRef {
            entity_id: BTC.into(),
            ..Default::default()
        }],
        kinds: vec![],
        interval_ns: 0,
        sources: None,
        at_ns: 0,
        business_date: String::new(),
        valid_from_ns: 0,
        valid_until_ns: 0,
        as_of_ns,
        page_size,
        cursor: cursor.into(),
        after: Some(mark(after)),
        tenors: Vec::new(),
        published_as_of_ns: 0,
        series_keys: Vec::new(),
        all_series: false,
        dates: None,
        window: Default::default(),
        fields: Vec::new(),
    };
    let signal = envelope("signal-1", true, "");
    let answer = tokio::task::block_in_place(|| h.lake.read(request, &signal))?;
    let keys = answer.rows.iter();
    let keys = keys.map(|row| row.meta().row_key[..2].to_string());
    let at = answer.watermark.partitions.iter();
    let at = at.filter(|at| at.partition == LIVE).map(|at| at.sequence);
    Ok((keys.collect(), at.sum(), answer.next_cursor))
}

/// A trade recorded as a reader asks its primary's heads is given by that
/// catch-up or by the next. The heads were asked after the read's cut-off:
/// they counted the trade, the cut-off left it out, and no catch-up from
/// there ever gave it.
#[tokio::test(flavor = "multi_thread")]
async fn a_trade_recorded_as_a_readers_primary_says_its_place_is_never_missed() {
    let primary = Arc::new(MemoryStore::new());
    sold(primary.as_ref(), &["t1"], NOW);
    let h = reading(&primary, None, 1);
    let (once, clock) = (std::sync::Once::new(), h.clock.clone());
    let writer = Arc::downgrade(&primary);
    primary.on_heads_read(move || {
        once.call_once(|| {
            clock.advance(1_000);
            sold(writer.upgrade().unwrap().as_ref(), &["t2"], NOW + 1_000);
        })
    });
    let (first, at, _) = caught_up(&h, 0, (0, 0, ""));
    h.clock.advance(1_000);
    let (next, _, _) = caught_up(&h, at, (0, 0, ""));
    let given = [first, next].concat();
    assert_eq!(given, ["t1", "t2"], "after {at}: never given");
}

/// A later page of a held answer says where its first page stood, a read as
/// of a time its caller named too: read from the primary at that page, it
/// said the primary's place by then, past rows its answer never held.
#[tokio::test(flavor = "multi_thread")]
async fn a_later_page_as_of_a_named_time_keeps_its_first_pages_place() {
    let primary = Arc::new(MemoryStore::new());
    sold(primary.as_ref(), &[&long("t1"), &long("t2")], NOW);
    let h = reading(&primary, None, 1);
    let (first, at, cursor) = caught_up(&h, 0, (NOW + 1, 1, ""));
    assert_eq!((first, at), (vec!["t1".to_string()], 2), "the primary's");
    sold(primary.as_ref(), &["t3"], NOW + 2);
    let (second, at, _) = caught_up(&h, 0, (NOW + 1, 1, &cursor));
    assert_eq!((second, at), (vec!["t2".to_string()], 2), "its first's");
}

/// A later page of an answer a read replica chose says no more than the
/// replica had reached then, though the page's own rows are the primary's:
/// held with the answer was what the reader had applied, and a catch-up
/// from the later page's place missed what the replica had not replayed.
#[tokio::test(flavor = "multi_thread")]
async fn a_later_page_of_a_replicas_answer_says_no_more_than_the_replica_had() {
    let (primary, replica) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    for store in [&primary, &replica] {
        sold(store.as_ref(), &[&long("t1"), &long("t2")], NOW);
    }
    sold(primary.as_ref(), &["t3"], NOW);
    let h = reading(&primary, Some(replica.clone()), 3);
    let (first, at, cursor) = caught_up(&h, 0, (0, 1, ""));
    assert_eq!((first, at), (vec!["t1".to_string()], 2), "the replica's");
    let (second, at, _) = caught_up(&h, 0, (0, 1, &cursor));
    assert_eq!((second, at), (vec!["t2".to_string()], 2), "its first's");
    sold(replica.as_ref(), &["t3"], NOW);
    assert_eq!(caught_up(&h, at, (0, 0, "")).0, ["t3"], "never given");
}

/// Another member's row, recorded once, as `h`'s store next says its heads.
fn as_its_heads_are_asked(h: &Harness, dataset: &'static str, row: Observation) {
    let (once, clock) = (std::sync::Once::new(), h.clock.clone());
    let writer = Arc::downgrade(&h.store);
    h.store.on_heads_read(move || {
        once.call_once(|| {
            clock.advance(1_000);
            let store = writer.upgrade().unwrap();
            let at = meridian_clock::Clock::now_ns(clock.as_ref());
            store.record(dataset, vec![row.clone()], at).unwrap();
        })
    });
}

/// How far `mark` stands on `partition`.
fn stands(mark: Option<&Watermark>, partition: &str) -> u64 {
    let of = mark.unwrap().partitions.iter();
    of.filter(|at| at.partition == partition)
        .map(|at| at.sequence)
        .sum()
}

/// A row recorded as QueryLake asks the heads it is marked at is in its
/// answer: the cut-off was fixed first, left the row out, and the mark
/// counted it, so no catch-up from there ever gave it.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_a_querys_mark_counts_is_in_its_answer() {
    let h = harness();
    let day = |key: &str, date: &str| close("coinbase-1", key, BTC, date, "1");
    record(&h, "coinbase-1", vec![day("d5", "2026-10-05")], "").unwrap();
    let late = Observation::Price(Box::new(day("d6", "2026-10-06")));
    as_its_heads_are_asked(&h, DAILY, late);
    let request = meridian_domain::v1::QueryLakeRequest {
        instance_id: "reporting-1".into(),
        kind: "prices".into(),
        subjects: vec![SubjectRef {
            entity_id: BTC.into(),
            ..Default::default()
        }],
        from_date: "2026-10-05".into(),
        to_date: "2026-10-06".into(),
        ..Default::default()
    };
    let by = envelope("reporting-1", true, "");
    let reply = tokio::task::block_in_place(|| h.lake.query_lake(request, &by)).unwrap();
    assert_eq!(stands(reply.watermark.as_ref(), DAILY), 2);
    assert_eq!(reply.prices.len(), 2, "counted by its mark, and left out");
}

/// A later page made by a member behind the first page: refused past its
/// wait. It was answered from what that member had, short of rows the first
/// page had counted, and nothing said so.
#[tokio::test(flavor = "multi_thread")]
async fn a_later_page_is_never_made_behind_the_first() {
    let (primary, late) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    sold(primary.as_ref(), &["t1", "t2", "t3"], NOW);
    sold(late.as_ref(), &["t1"], NOW);
    let (_, _, cursor) = caught_up(&reading(&primary, None, 3), 0, (0, 1, ""));
    let behind = reading(&primary, Some(late), 1);
    behind
        .bus
        .reads_after()
        .set_bound(Duration::from_millis(20));
    let refused = page_at(&behind, 0, (0, 1, &cursor)).expect_err("answered from behind it");
    assert!(refused.contains("behind read_after"), "{refused}");
}

/// A held answer one of whose rows is no longer read at its page is made
/// again at or past its first page's marks, as one not held is. It was made
/// again by a read replica behind them: the page said the answer ended
/// where that replica did, short of rows its first page had counted. The
/// next page's cursor keeps them, whatever replica read this one's rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_answer_is_made_again_no_further_back_than_its_marks() {
    let keys = [long("t1"), long("t2"), long("t3")];
    let keys = keys.each_ref().map(String::as_str);
    for reached in [1, 2] {
        let (primary, late) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
        sold(primary.as_ref(), &keys, NOW);
        sold(late.as_ref(), &keys[..reached], NOW);
        let h = reading(&primary, Some(late), 3);
        let page = |cursor: &str| page_at(&h, 0, (NOW + 1, 1, cursor));
        // The replica is behind the first page's `read_after`: the primary's.
        let after = h.bus.reads_after();
        let first = after.answer(crate::service::LIST_TRADES, &mark(3), || page(""));
        let (first, at, cursor) = first.unwrap();
        assert_eq!((first, at), (vec!["t1".to_string()], 3), "the primary's");
        let (second, _, cursor) = page(&cursor).unwrap();
        assert_eq!(second, ["t2"], "made again behind its marks");
        let (third, _, cursor) = page(&cursor).unwrap();
        assert_eq!((third, cursor), (vec!["t3".to_string()], String::new()));
    }
}

/// A later page of an answer this member does not hold is marked where its
/// first page was, whatever was recorded since.
#[tokio::test(flavor = "multi_thread")]
async fn a_later_page_another_member_makes_is_marked_as_the_first() {
    let primary = Arc::new(MemoryStore::new());
    sold(primary.as_ref(), &["t1", "t2"], NOW);
    let (_, first, cursor) = caught_up(&reading(&primary, None, 2), 0, (0, 1, ""));
    sold(primary.as_ref(), &["t3"], NOW + 1_000);
    let (keys, at, next) = caught_up(&reading(&primary, None, 3), 0, (0, 1, &cursor));
    assert_eq!((keys, next), (vec!["t2".to_string()], String::new()));
    assert_eq!((first, at), (2, 2), "past the first page's cut-off");
}

/// A cursor that carries no marks, as the release before gave, is refused
/// as any this lake did not give.
#[tokio::test(flavor = "multi_thread")]
async fn a_cursor_without_marks_is_refused() {
    use base64::Engine as _;
    let primary = Arc::new(MemoryStore::new());
    sold(primary.as_ref(), &["t1", "t2"], NOW);
    let old = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(format!("lake:{NOW}:1"));
    let refused = page_at(&reading(&primary, None, 2), 0, (0, 1, &old)).unwrap_err();
    assert_eq!(refused, "cursor: not a cursor this lake gave");
}

/// A plugin's last trades in a dataset never written read no rows: its heads
/// say it has none. Each read of it, one a subject and window, looked at the
/// ownership record again for where it is.
#[tokio::test(flavor = "multi_thread")]
async fn the_last_trades_of_a_dataset_never_written_are_read_nowhere() {
    let h = harness();
    h.lake.configured(&live_configuration());
    let read = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&read);
    h.store.on_rows_read(move || {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });
    let asked = meridian_domain::v1::ListTradesRequest {
        subjects: vec![SubjectRef {
            entity_id: BTC.into(),
            ..Default::default()
        }],
        latest_recorded: true,
        ..Default::default()
    };
    let plugin = envelope("coinbase-1", true, "");
    let own = tokio::task::block_in_place(|| h.lake.latest_recorded(&asked, &plugin)).unwrap();
    assert_eq!((own.trades.len(), own.datasets.len()), (0, 1));
    assert_eq!(read.load(std::sync::atomic::Ordering::SeqCst), 0, "reads");
}
