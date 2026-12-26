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
