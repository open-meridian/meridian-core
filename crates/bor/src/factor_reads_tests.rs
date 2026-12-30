//! What the book asks the lake for its fills' factors where the lake does
//! not answer: how far a pass goes, and an accept (W11.11).

use std::sync::Mutex;

use super::*;
use meridian_bus::routing;

/// Fills of `count` pools on no order, each at a factor still awaited, so
/// each pool is asked for by every pass; what they are asked for is `asked`
/// from here on, answered by `answer` given how many went before.
async fn pools_awaiting(
    w: &Wired,
    count: usize,
    answer: impl Fn(usize) -> Result<(), String> + Send + Sync + 'static,
) -> (Vec<Execution>, Arc<Mutex<Vec<String>>>) {
    waits(w, ACC, false).await;
    let rows = lake_holding(w);
    rows.lock().unwrap().push(factor_row("202508", "0.505", 1));
    let mut fills = Vec::new();
    for n in 0..count {
        let mut done = pool_on_no_order(&format!("POOL-ASKED-{n}"));
        done.instrument_id = format!("{POOL}-{n}");
        fills.push(execute(w, &done).await.unwrap().execution.unwrap());
    }
    (fills, asked_of(w, answer))
}

/// Which instruments the lake is asked for from here on, each answered no
/// row, or as `answer` refuses it.
fn asked_of(
    w: &Wired,
    answer: impl Fn(usize) -> Result<(), String> + Send + Sync + 'static,
) -> Arc<Mutex<Vec<String>>> {
    let asked: Arc<Mutex<Vec<String>>> = Arc::default();
    let heard = asked.clone();
    w.bus.serve(crate::service::LIST_FACTORS, move |envelope| {
        let request = ListFactorsRequest::decode(&envelope.payload[..]).unwrap();
        let before = {
            let mut heard = heard.lock().unwrap();
            heard.push(request.subjects[0].entity_id.clone());
            heard.len() - 1
        };
        answer(before)?;
        let reply = ListFactorsReply::default().encode_to_vec();
        Ok(("meridian.v1.ListFactorsReply".into(), reply))
    });
    asked
}

fn unavailable(words: &str) -> String {
    meridian_bus::refusal_status_retrying(meridian_bus::RefusalStatus::Unavailable, 1, words)
}

/// Longer than the book waits for one read.
fn too_long() {
    std::thread::sleep(crate::service::VERSION_WAIT + std::time::Duration::from_millis(200));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_ends_where_nobody_serves_the_lakes_factors_and_the_next_starts_again() {
    let w = wired();
    let held_out = |_| Err(routing::held_out(crate::service::LIST_FACTORS, "r0"));
    let (_, asked) = pools_awaiting(&w, 3, held_out).await;
    assert_eq!(swept(&w), 0);
    assert_eq!(*asked.lock().unwrap(), [format!("{POOL}-0")]);
    assert_eq!(swept(&w), 0);
    assert_eq!(asked.lock().unwrap().len(), 2, "one ask a pass");
}

#[tokio::test(flavor = "multi_thread")]
async fn why_the_factors_were_not_read_is_answered_in_the_buss_own_words() {
    use crate::factor_reads::{factor_rows, NotRead};
    let w = wired();
    let read = || tokio::task::block_in_place(|| factor_rows(&w.bus, POOL));
    let nobody = format!("no handler is serving `{}`", crate::service::LIST_FACTORS);
    assert_eq!(read(), Err(NotRead::NobodyServes(nobody)));
    let wrong = |_| Ok(("meridian.v1.Another".to_string(), Vec::new()));
    w.bus.serve(crate::service::LIST_FACTORS, wrong);
    let words = "the lake answered a meridian.v1.Another".to_string();
    assert_eq!(read(), Err(NotRead::Refused(words)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_goes_on_past_a_refusal_of_one_instrument_the_lakes_own_unavailable_too() {
    let w = wired();
    let refusing = |before| match before {
        0 => Err(unavailable("its database did not answer")),
        _ => Err("not understood".to_string()),
    };
    let (_, asked) = pools_awaiting(&w, 3, refusing).await;
    assert_eq!(swept(&w), 0);
    assert_eq!(asked.lock().unwrap().len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_ends_at_the_second_ask_in_a_row_that_times_out() {
    let w = wired();
    // The first alone is slow, and then the third and every one after it.
    let slow = |before| {
        if before != 1 {
            too_long();
        }
        Ok(())
    };
    let (_, asked) = pools_awaiting(&w, 6, slow).await;
    assert_eq!(swept(&w), 0);
    assert_eq!(asked.lock().unwrap().len(), 4);
}

/// Two pools next to each other always slow, in an account between two of no
/// fill: the next pass starts past them and comes round to them last.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_after_one_that_ended_early_starts_past_where_it_ended() {
    let w = wired();
    let (_, asked) = pools_awaiting(&w, 4, |before| {
        if matches!(before, 0 | 1 | 4 | 5) {
            too_long();
        }
        Ok(())
    })
    .await;
    let mut ended = None;
    let mut passed = || {
        let accounts = ["ACC-0", ACC, "ACC-Z"].map(String::from).to_vec();
        let store = w.store.as_ref();
        let pass = || crate::factors::sweep_over(&w.bus, store, accounts, &mut ended);
        assert_eq!(tokio::task::block_in_place(pass), Ok(0));
        asked.lock().unwrap().clone()
    };
    let pools =
        |of: &[usize]| -> Vec<String> { of.iter().map(|n| format!("{POOL}-{n}")).collect() };
    assert_eq!(passed(), pools(&[0, 1]));
    assert_eq!(passed(), pools(&[0, 1, 2, 3, 0, 1]));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_accept_asks_no_further_once_one_of_its_fills_has_no_factor_for_want_of_an_answer() {
    // Two fills of one pool, reported while the lake was away. The first's
    // factor is not answered: the accept is refused for it, whatever the
    // second's read would say, which is not asked.
    for second in [Ok(()), Err("not understood".to_string())] {
        let w = wired();
        waits(&w, ACC, false).await;
        let mut fills = Vec::new();
        for n in 0..2 {
            let done = pool_on_no_order(&format!("POOL-UNANSWERED-{n}"));
            fills.push(execute(&w, &done).await.unwrap().execution.unwrap());
        }
        let asked = asked_of(&w, move |before| match before {
            0 => Err(unavailable("its database did not answer")),
            _ => second.clone(),
        });
        let ids: Vec<&str> = fills.iter().map(|f| f.execution_id.as_str()).collect();
        let accepted = accept(&w, &ids, to_new_order("core"), &person(TRADER)).await;
        let refused = accepted.unwrap_err();
        assert!(
            refused.contains("the lake did not answer for the pool's latest factor in time"),
            "{refused}"
        );
        assert_eq!(cash_of(&w), "0", "nothing recorded");
        assert_eq!(asked.lock().unwrap().len(), 1);
    }
}
