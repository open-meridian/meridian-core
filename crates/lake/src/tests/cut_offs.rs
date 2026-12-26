//! A past time is the record's, never memory's: a read's later page is cut
//! off where its first was, and what a row is known to be since -- an
//! assessment, no row itself -- is not in its answer.

use super::switches::closes_now;
use super::*;
use crate::hot::{Bounds, HotStore};
use crate::reader::ReaderStore;
use crate::store::{Assessment, Query, When};
use meridian_domain::v1::{QualityState, SourceChoice};
use std::collections::BTreeMap;

const COINBASE: &str = "coinbase-1:daily";

/// A lake over a hot layer over `record`: the writer's, or a reader's.
fn over_memory(record: &Arc<MemoryStore>, reads_only: bool) -> (Harness, Arc<HotStore>) {
    let clock = Arc::new(ManualClock::at(NOW));
    let backend = Arc::new(MemoryBackend::new());
    let bus = Arc::new(Bus::single("lake-1", backend, clock.clone()));
    stand_ins(&bus);
    let primary: Arc<dyn Store> = record.clone();
    let hot = HotStore::new(Arc::clone(&primary), Bounds::DEFAULT);
    let store: Arc<dyn Store> = if reads_only {
        bus.serve_only(meridian_bus::read_after::is_read);
        let applied = Arc::new(|| BTreeMap::from([(COINBASE.to_string(), 100)]));
        ReaderStore::new(Arc::clone(&hot), primary, None, applied)
    } else {
        hot.clone()
    };
    let lake = service::serve(bus.clone(), store, clock.clone());
    lake.configured(&configuration(true, &[]));
    let store = Arc::clone(record);
    let h = Harness {
        bus,
        store,
        clock,
        lake,
    };
    (h, hot)
}

/// Each row's key and quality, whether memory answered, and the next page's
/// cursor.
type Page = (Vec<(String, i32)>, bool, String);

/// A page of coinbase's latest closes of BTC.
fn page(h: &Harness, cursor: &str) -> Result<Page, String> {
    crate::reader::begin();
    let asked = ReadRequest {
        data_type: DataType::Price,
        subjects: vec![SubjectRef {
            entity_id: BTC.into(),
            ..Default::default()
        }],
        kinds: vec![PriceKind::Close as i32],
        interval_ns: 0,
        sources: Some(SourceChoice {
            named_datasets: vec![COINBASE.into()],
            ..Default::default()
        }),
        at_ns: 0,
        business_date: String::new(),
        valid_from_ns: 0,
        valid_until_ns: 0,
        as_of_ns: 0,
        page_size: 2,
        cursor: cursor.into(),
        after: None,
        tenors: Vec::new(),
        published_as_of_ns: 0,
        series_keys: Vec::new(),
        all_series: false,
        dates: None,
        window: Default::default(),
        fields: Vec::new(),
    };
    crate::hot::noted::begin();
    let answer =
        tokio::task::block_in_place(|| h.lake.read(asked, &envelope("reporting-1", false, "")))?;
    let rows = answer.rows.iter().map(|row| {
        let meta = row.meta();
        (meta.row_key.clone(), meta.quality)
    });
    let memory = crate::hot::noted::peek().0;
    Ok((rows.collect(), memory, answer.next_cursor))
}

/// The last row assessed invalid between a latest read's two pages: the
/// second, made again, says it as it was known at the first.
fn assessed_between_two_pages(reads_only: bool) {
    let writer = harness();
    closes_now(&writer, "coinbase-1", "c", 3);
    let record = &writer.store;
    let (h, hot) = over_memory(record, reads_only);
    page(&h, "").unwrap();
    hot.load_wanted();
    // Not the answer just held, which was the record's at this same time.
    h.clock.advance(1);
    let (first, memory, cursor) = page(&h, "").unwrap();
    assert!(memory, "the first page is memory's");
    assert_eq!(first.len(), 2);

    let latest = Query {
        datasets: vec![COINBASE.into()],
        subjects: vec![BTC.into()],
        data_type: DataType::Price,
        kinds: vec![],
        interval_ns: 0,
        when: When::Latest { at_ns: 0 },
        as_of_ns: 0,
        published_as_of_ns: 0,
        latest_only: true,
    };
    let rows = record.read(&latest).unwrap();
    let last = rows
        .iter()
        .find(|row| first.iter().all(|(key, _)| *key != row.meta().row_key))
        .unwrap()
        .meta()
        .clone();
    h.clock.advance(10);
    record
        .assess(&[Assessment {
            dataset: COINBASE.into(),
            sequence: last.sequence,
            row_key: last.row_key.clone(),
            version: last.version,
            state: QualityState::Invalid as i32,
            reasons: vec![],
            by_instance: String::new(),
            at_ns: h.clock.now_ns(),
        }])
        .unwrap();
    // Loaded since, so memory holds the row as it is known now.
    hot.forget_dataset(COINBASE);
    page(&h, "").unwrap();
    hot.load_wanted();
    let (second, memory, cursor) = page(&h, &cursor).unwrap();
    assert_eq!(second, vec![(last.row_key, last.quality)]);
    assert!(!memory && cursor.is_empty());
    assert!(page(&h, "").unwrap().1, "a latest read is still memory's");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writers_later_page_says_no_assessment_made_since_its_first() {
    assessed_between_two_pages(false);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_readers_later_page_says_no_assessment_made_since_its_first() {
    assessed_between_two_pages(true);
}
