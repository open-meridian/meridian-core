//! A database of the lake's found failed over as a read is answered: the
//! heads it was marked at may count what the record lost, and its rows are of
//! the record since. A row recorded after it under a lost number is then at
//! or below the mark, and no catch-up from it gives that row.

use super::cut_offs::page;
use super::reader::as_its_rows_are_chosen;
use super::switches::closes_now;
use super::*;
use crate::chain_tests;
use meridian_changes::timeline::count_raised;

/// `read`, an answer of `dataset`, refused where a raise is counted once its
/// rows are chosen, to be asked again in a second; and then answered.
fn asked_again(dataset: &str, read: impl Fn() -> Result<(), String>) {
    let under = as_its_rows_are_chosen(dataset, count_raised, &read);
    let refused = under.expect_err("marked at heads read before the raise");
    assert!(refused.contains("ask again"), "{refused}");
    assert_eq!(meridian_bus::refusal_retry_after(&refused), Some(1));
    read().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_list_of_prices_a_raise_comes_under_is_asked_again() {
    let h = harness();
    closes_now(&h, "coinbase-1", "c", 3);
    asked_again("coinbase-1:daily", || page(&h, "").map(drop));
}

/// Its later page is not refused for as long as the first's answer is held:
/// that answer is made again.
#[tokio::test(flavor = "multi_thread")]
async fn a_later_page_past_a_raise_is_made_again() {
    let h = harness();
    closes_now(&h, "coinbase-1", "c", 3);
    let (first, _, cursor) = page(&h, "").unwrap();
    assert_eq!(first.len(), 2);
    count_raised();
    let (second, _, next) = page(&h, &cursor).unwrap();
    assert_eq!((second.len(), next.as_str()), (1, ""));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_list_of_outcomes_a_raise_comes_under_is_asked_again() {
    use meridian_domain::v1::{OutcomeDetermination as D, OutcomeStage as S};
    let h = harness();
    h.lake.configured(&outcomes_configuration());
    record_outcomes(&h, vec![outcome(NOW, S::Determined, D::Pays, "1.00")]).unwrap();
    h.clock.advance(1_000);
    asked_again("kalshi-1:outcomes", || {
        read_outcomes(&h, "reporting-1", 0, None).map(drop)
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plugins_own_last_trades_a_raise_comes_under_are_asked_again() {
    let h = harness();
    h.lake.configured(&live_configuration());
    let sold = Observation::Trade(Box::new(trade("t1", NOW + 1_000, "62000")));
    record_rows(&h, "trades", vec![sold]).unwrap();
    h.clock.advance(3_000);
    let asked = meridian_domain::v1::ListTradesRequest {
        subjects: vec![SubjectRef {
            entity_id: BTC.into(),
            ..Default::default()
        }],
        latest_recorded: true,
        ..Default::default()
    };
    asked_again("coinbase-1:live", || {
        let plugin = envelope("coinbase-1", true, "");
        tokio::task::block_in_place(|| h.lake.latest_recorded(&asked, &plugin)).map(drop)
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn a_list_of_expirations_a_raise_comes_under_is_asked_again() {
    let h = harness();
    h.lake.configured(&chain_tests::configuration());
    let series = chain_tests::series("AAPL  261120C00230000", "call", "230", "2026-11-20");
    h.store
        .record(chain_tests::CHAIN, vec![Observation::Series(series)], NOW)
        .unwrap();
    asked_again(chain_tests::CHAIN, || {
        let asked = meridian_domain::v1::ListExpirationsRequest {
            underlying_id: chain_tests::AAPL.into(),
            ..Default::default()
        };
        let by = envelope("signal-1", true, "");
        tokio::task::block_in_place(|| h.lake.list_expirations(asked, &by)).map(drop)
    });
}
