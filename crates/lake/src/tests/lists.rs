//! What a list answered from memory, or over several pages, is marked at and
//! held by (the change-record spec's section 5, rules 3 and 5).

use super::cut_offs::over_memory;
use super::reader::reading_of;
use super::*;
use crate::chain_tests::{self, CHAIN};
use crate::hot::HotStore;

const OUTCOMES: &str = "kalshi-1:outcomes";

/// A lake over a hot layer over a record of its own, configured as `c`.
fn writer_of(c: &EntitlementsChangedEvent) -> (Harness, Arc<HotStore>) {
    let (h, hot) = over_memory(&Arc::new(MemoryStore::new()), false);
    h.lake.configured(c);
    (h, hot)
}

/// `rows` committed to `dataset`'s record, no layer's memory told.
fn committed(h: &Harness, dataset: &str, rows: Vec<Observation>) {
    let at = meridian_clock::Clock::now_ns(h.clock.as_ref());
    h.store.record(dataset, rows, at).unwrap();
    h.clock.advance(1_000);
}

fn stands(mark: &Option<meridian_domain::v1::Watermark>, partition: &str) -> u64 {
    let of = mark.as_ref().unwrap().partitions.iter();
    of.filter(|at| at.partition == partition)
        .map(|at| at.sequence)
        .sum()
}

/// A list of outcomes made between a row's commit and memory's taking it is
/// marked short of the row it lacks: the next catch-up is given it.
#[tokio::test(flavor = "multi_thread")]
async fn outcomes_listed_before_memory_takes_a_row_are_marked_below_it() {
    use meridian_domain::v1::{OutcomeDetermination as D, OutcomeStage as S};
    let (h, hot) = writer_of(&outcomes_configuration());
    let of = |stage| Observation::Outcome(Box::new(outcome(NOW, stage, D::Pays, "1.00")));
    let list = |after| {
        crate::reader::begin();
        read_outcomes(&h, "reporting-1", 0, after).unwrap()
    };
    committed(&h, OUTCOMES, vec![of(S::Determined)]);
    list(None);
    hot.load_wanted();
    committed(&h, OUTCOMES, vec![of(S::Final)]);

    let first = list(None);
    assert!(crate::hot::noted::peek().0, "memory's");
    assert_eq!(stages(&first), [(S::Determined as i32, 1)]);
    assert_eq!(stands(&first.watermark, OUTCOMES), 1, "past what it lacks");
    let next = list(first.watermark);
    assert_eq!(stages(&next), [(S::Final as i32, 2)], "never given");
}

/// The same of a list of expirations, answered from the listing in memory.
#[tokio::test(flavor = "multi_thread")]
async fn expirations_listed_before_memory_takes_a_series_are_marked_below_it() {
    let (h, hot) = writer_of(&chain_tests::configuration());
    let of =
        |key: &str, date: &str| Observation::Series(chain_tests::series(key, "call", "230", date));
    let list = || {
        crate::reader::begin();
        let asked = meridian_domain::v1::ListExpirationsRequest {
            underlying_id: chain_tests::AAPL.into(),
            ..Default::default()
        };
        let by = envelope("signal-1", true, "");
        tokio::task::block_in_place(|| h.lake.list_expirations(asked, &by)).unwrap()
    };
    committed(&h, CHAIN, vec![of("AAPL  261120C00230000", "2026-11-20")]);
    list();
    hot.load_wanted();
    committed(&h, CHAIN, vec![of("AAPL  261218C00230000", "2026-12-18")]);

    let first = list();
    assert!(crate::hot::noted::peek().0, "memory's");
    let dates = first.expirations.iter().map(|e| e.expiration_date.as_str());
    assert_eq!(dates.collect::<Vec<_>>(), ["2026-11-20"]);
    assert_eq!(stands(&first.watermark, CHAIN), 1, "past what it lacks");
}

/// Kraken's latest close of BTC and, where a page asks its source, a close of
/// USDC that coinbase, which is not kept, serves: a page of one at `cursor`.
fn one_of_two(h: &Harness, cursor: &str) -> Result<(Vec<String>, String), String> {
    crate::reader::begin();
    let subject = |id: &str| SubjectRef {
        entity_id: id.into(),
        ..Default::default()
    };
    let asked = ReadRequest {
        data_type: DataType::Price,
        subjects: vec![subject(BTC), subject(USDC)],
        kinds: Vec::new(),
        interval_ns: 0,
        sources: None,
        at_ns: 0,
        business_date: String::new(),
        valid_from_ns: 0,
        valid_until_ns: 0,
        as_of_ns: 0,
        page_size: 1,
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
    let by = envelope("reporting-1", false, "");
    let answer = tokio::task::block_in_place(|| h.lake.read(asked, &by))?;
    let of = answer.rows.iter().map(|row| row.dataset().to_string());
    Ok((of.collect(), answer.next_cursor))
}

/// An answer with a row served and not kept is held for its later pages,
/// where memory answered the rest too: made again, a later page asks no
/// source, is short of that row, and was refused at every asking.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_with_a_row_not_kept_is_read_to_its_last_page() {
    const COINBASE: &str = "coinbase-1:daily";
    const KRAKEN: &str = "kraken-1:daily";
    let mut c = configuration(true, &[]);
    c.licences.push(DatasetLicence {
        dataset: COINBASE.into(),
        kept: false,
        ..Default::default()
    });
    let (h, hot) = writer_of(&c);
    let kept = close("kraken-1", "BTC:2026-10-07", BTC, "2026-10-07", "62000");
    committed(&h, KRAKEN, vec![Observation::Price(Box::new(kept))]);
    let latest = crate::store::Query {
        datasets: vec![COINBASE.into(), KRAKEN.into()],
        subjects: vec![BTC.into(), USDC.into()],
        data_type: DataType::Price,
        kinds: Vec::new(),
        interval_ns: 0,
        when: crate::store::When::Latest { at_ns: 0 },
        as_of_ns: 0,
        published_as_of_ns: 0,
        latest_only: true,
    };
    hot.read(&latest).unwrap();
    hot.load_wanted();

    let mut wanted = h.bus.subscribe_every(service::OBSERVATIONS_WANTED);
    let lake = h.lake.clone();
    let plugin = tokio::spawn(async move {
        loop {
            let delivery = wanted.recv().await.unwrap();
            let want = ObservationsWantedEvent::decode(&delivery.envelope.payload[..]).unwrap();
            if want.dataset != COINBASE {
                continue;
            }
            let served = close("coinbase-1", "USDC:2026-10-07", USDC, "2026-10-07", "1");
            let rows = vec![Observation::Price(Box::new(served))];
            let by = envelope("coinbase-1", true, "");
            tokio::task::block_in_place(|| lake.record("prices", rows, &want.want_id, &by))
                .unwrap();
            return wanted;
        }
    });
    let (mut given, mut cursor) = one_of_two(&h, "").unwrap();
    assert!(crate::hot::noted::peek().0, "memory answered the rest");
    let _wanted = plugin.await.unwrap();
    while !cursor.is_empty() {
        let (more, next) = one_of_two(&h, &cursor).unwrap();
        given.extend(more);
        cursor = next;
    }
    given.sort();
    assert_eq!(given, [COINBASE, KRAKEN]);
}

/// A list of series cut by its bytes goes on from the marks its answer was
/// chosen at, not from where the replica that read its rows stood: a member
/// behind those marks answers no later page of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_series_page_cut_by_its_bytes_goes_on_at_its_answers_marks() {
    let (primary, late) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let of = |key: &str, date: &str| {
        let mut series = chain_tests::series(key, "call", "230", date);
        // One is a page's bytes, and three past what an answer holds of its
        // rows themselves: each is read again at its page.
        series.fields[7].value = "x".repeat(crate::read::HELD_INLINE_MOST / 2);
        Observation::Series(series)
    };
    for store in [&primary, &late] {
        let three = vec![
            of("AAPL  261120C00230000", "2026-11-20"),
            of("AAPL  261218C00230000", "2026-12-18"),
            of("AAPL  270115C00230000", "2027-01-15"),
        ];
        store.record(CHAIN, three, NOW).unwrap();
    }
    // Of another underlying, and in none of the pages.
    let mut other = chain_tests::series("ES", "call", "230", "2026-12-18");
    other.meta.as_mut().unwrap().subjects[0].entity_id = "INS-ES".into();
    let other = vec![Observation::Series(other)];
    primary.record(CHAIN, other, NOW).unwrap();

    let page = |h: &Harness, cursor: &str| {
        crate::reader::begin();
        let asked = meridian_domain::v1::ListSeriesRequest {
            subjects: vec![SubjectRef {
                entity_id: chain_tests::AAPL.into(),
                ..Default::default()
            }],
            // Fewer than the answer's, which is held for its later pages.
            page_size: 2,
            cursor: cursor.into(),
            ..Default::default()
        };
        let by = envelope("signal-1", true, "");
        tokio::task::block_in_place(|| h.lake.list_series(asked, &by))
    };
    let member = |applied| {
        let h = reading_of(CHAIN, &primary, Some(late.clone()), applied);
        h.lake.configured(&chain_tests::configuration());
        h.bus
            .reads_after()
            .set_bound(std::time::Duration::from_millis(20));
        h
    };
    let ahead = member(4);
    let first = page(&ahead, "").unwrap();
    assert_eq!(stands(&first.watermark, CHAIN), 4, "the primary's");
    let second = page(&ahead, &first.next_cursor).unwrap();
    assert_eq!(stands(&second.watermark, CHAIN), 3, "the late replica's");
    assert_eq!((first.series.len(), second.series.len()), (1, 1));
    let refused = page(&member(3), &second.next_cursor).map(|page| page.series.len());
    let refused = refused.expect_err("made behind the first");
    assert!(refused.contains("behind read_after"), "{refused}");
    let last = page(&ahead, &second.next_cursor).unwrap();
    assert_eq!((last.series.len(), last.next_cursor.as_str()), (1, ""));
}

/// A query of outcomes is answered from the datasets it names, and marked at
/// theirs alone. It was refused for good: its rows were chosen from every
/// dataset the reader may read, and only those named had been marked.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_of_outcomes_is_answered_from_the_datasets_it_names() {
    use meridian_domain::v1::{OutcomeDetermination as D, OutcomeStage as S};
    const OTHER: &str = "polymarket-1:outcomes";
    const BARRED: &str = "forecastex-1:outcomes";
    let mut c = outcomes_configuration();
    for named in [OTHER, BARRED] {
        let mut dataset = c.datasets.last().unwrap().clone();
        dataset.dataset = named.into();
        dataset.instance_id = named.split(':').next().unwrap().into();
        c.datasets.push(dataset);
    }
    c.entitlements.push(DatasetEntitlement {
        dataset: OTHER.into(),
        instance_id: "reporting-1".into(),
        allowed: true,
        ..Default::default()
    });
    let (h, _) = writer_of(&c);
    for dataset in [OUTCOMES, OTHER, BARRED] {
        let mut row = outcome(NOW, S::Determined, D::Pays, "1.00");
        row.meta.as_mut().unwrap().source.as_mut().unwrap().dataset = dataset.into();
        committed(&h, dataset, vec![Observation::Outcome(Box::new(row))]);
    }
    let query = |sources: SourceChoice| {
        crate::reader::begin();
        let request = meridian_domain::v1::QueryLakeRequest {
            instance_id: "reporting-1".into(),
            kind: "outcomes".into(),
            subjects: vec![SubjectRef {
                entity_id: AAPL.into(),
                ..Default::default()
            }],
            sources: Some(sources),
            ..Default::default()
        };
        let by = envelope("reporting-1", true, "");
        let reply = tokio::task::block_in_place(|| h.lake.query_lake(request, &by))?;
        let of = |row: &meridian_domain::v1::Outcome| {
            let source = row.meta.as_ref().unwrap().source.as_ref().unwrap();
            source.dataset.clone()
        };
        let unanswered = reply.unanswered.iter();
        Ok::<_, String>((
            reply.outcomes.iter().map(of).collect::<Vec<_>>(),
            [OUTCOMES, OTHER].map(|dataset| stands(&reply.watermark, dataset)),
            unanswered
                .map(|said| (said.dataset.clone(), said.reason))
                .collect::<Vec<_>>(),
        ))
    };
    let naming = |named: &[&str]| SourceChoice {
        named_datasets: named.iter().map(|named| named.to_string()).collect(),
        ..Default::default()
    };
    let one = query(naming(&[OTHER])).unwrap();
    assert_eq!(one, (vec![OTHER.to_string()], [0, 1], vec![]));
    // No outcome takes a default among its sources: each named answers.
    let both = (vec![OUTCOMES.to_string(), OTHER.to_string()], [1, 1]);
    let beside = SourceChoice {
        side_by_side: true,
        ..Default::default()
    };
    let unset = SourceChoice::default();
    for sources in [naming(&[OTHER, OUTCOMES]), beside, unset] {
        let (rows, marks, unanswered) = query(sources).unwrap();
        assert_eq!(((rows, marks), unanswered), (both.clone(), vec![]));
    }
    // One the reader may not read is said, as a query of any kind says it.
    let barred = (BARRED.to_string(), UnansweredReason::NotEntitled as i32);
    let (rows, _, unanswered) = query(naming(&[BARRED])).unwrap();
    assert_eq!((rows, unanswered), (vec![], vec![barred]));
}
