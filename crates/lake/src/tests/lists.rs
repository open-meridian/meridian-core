//! What a list answered from memory, or over several pages, is marked at and
//! held by (the change-record spec's section 5, rules 3 and 5).

use super::cut_offs::over_memory;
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
