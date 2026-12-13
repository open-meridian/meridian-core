//! Fill keys, core (v32.10 conditions 1 and 2; M8 section 9 items 3 and 6,
//! 24.1 item 3), held over the bus with the in-memory store: a finality move
//! books once, the book naming what it supersedes from the fill it holds
//! (ruling (a), coordinator 2026-12-12); a move to failed leaves none; an
//! unplaced fact's move is recorded; a pre-cut-over fill or bust re-read
//! under the new key form posts nothing.

use std::str::FromStr;

use super::*;

fn at(level: FinalityLevel) -> Option<Finality> {
    Some(Finality {
        level: level as i32,
        at_ns: NOW,
    })
}

fn position_of(w: &Wired, instrument_id: &str) -> Option<meridian_domain::v1::BookPosition> {
    w.store
        .positions(&crate::store::PositionsRead {
            scope: Scope::Everything,
            account_id: ACC.into(),
            since: None,
            business_date: String::new(),
            at: None,
            limit: 100,
            cursor: String::new(),
        })
        .unwrap()
        .records
        .into_iter()
        .find(|position| position.instrument_id == instrument_id)
}

/// The trade-date quantity and the lots' open quantities, summed.
fn held(w: &Wired, instrument_id: &str) -> (String, Exact) {
    let Some(position) = position_of(w, instrument_id) else {
        return ("0".into(), Exact::ZERO);
    };
    let open = position.lots.iter().fold(Exact::ZERO, |sum, lot| {
        let quantity = lot
            .open_quantity
            .as_ref()
            .map(|quantity| Exact::from_wire(quantity).unwrap())
            .unwrap_or(Exact::ZERO);
        crate::numbers::add("lots", sum, quantity).unwrap()
    });
    (read(&position.trade_date_quantity), open)
}

async fn placed(w: &Wired) -> Placement {
    let order = released(w, "10").await;
    place(w, &order.order_id, "10", &person(TRADER))
        .await
        .unwrap()
        .placement
        .unwrap()
}

/// v32.10 condition 1: a fill reported matched, then final, under one
/// (sender, venue execution ID) leaves reported filled, final filled and
/// the lots equal to one fill. The book names the matched fill as what the
/// final one supersedes; the final one sent again is a repeat.
#[tokio::test(flavor = "multi_thread")]
async fn a_fill_moved_from_matched_to_final_books_once() {
    let w = wired();
    let placement = placed(&w).await;
    let mut matched = fill(&placement.placement_id, "4", "MV:1");
    matched.finality = at(FinalityLevel::Matched);
    let first = execute(&w, &matched).await.unwrap().execution.unwrap();
    let mut final_ = matched.clone();
    final_.finality = at(FinalityLevel::Final);
    let moved = execute(&w, &final_).await.unwrap();
    let q = quantities(moved.order.as_ref().unwrap());
    assert_eq!(
        (read(&q.reported_filled), read(&q.final_filled)),
        ("4".to_string(), "4".to_string())
    );
    assert_eq!(
        moved.execution.as_ref().unwrap().supersedes,
        first.execution_id
    );
    assert_eq!(held(&w, AAPL), ("4".into(), Exact::from_str("4").unwrap()));
    let entries = w.store.journal(ACC).unwrap().len();
    let again = execute(&w, &final_).await.unwrap();
    assert_eq!(
        again.execution.unwrap().execution_id,
        moved.execution.unwrap().execution_id
    );
    assert_eq!(w.store.journal(ACC).unwrap().len(), entries);
    // The matched level sent again is the matched fill as it stands.
    let earlier = execute(&w, &matched).await.unwrap();
    assert_eq!(earlier.execution.unwrap().execution_id, first.execution_id);
    assert_eq!(w.store.journal(ACC).unwrap().len(), entries);
    assert_eq!(held(&w, AAPL), ("4".into(), Exact::from_str("4").unwrap()));
}

/// v32.10 condition 1: a move to failed leaves none -- reported filled,
/// final filled and the position back to nothing -- after a move between
/// two levels that both count. Failed is the last step (review F5): a final
/// fact after it is the failed fill, and posts nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_fill_moved_to_failed_leaves_none() {
    let w = wired();
    let placement = placed(&w).await;
    let mut fact = fill(&placement.placement_id, "4", "MV:2");
    for level in [
        FinalityLevel::Matched,
        FinalityLevel::Included,
        FinalityLevel::Failed,
    ] {
        fact.finality = at(level);
        execute(&w, &fact).await.unwrap();
    }
    let order = order_now(&w, &placement.order_id);
    let q = quantities(&order);
    assert_eq!(
        (read(&q.reported_filled), read(&q.final_filled)),
        ("0".to_string(), "0".to_string())
    );
    assert_eq!(held(&w, AAPL), ("0".into(), Exact::ZERO));
    // Final after failed: the failed fill, as it stands.
    fact.finality = at(FinalityLevel::Final);
    execute(&w, &fact).await.unwrap();
    assert_eq!(held(&w, AAPL), ("0".into(), Exact::ZERO));
}

/// v32.10 condition 1, for each leg of a package: the package fill and its
/// leg reported matched, then final, leave the position and the order's
/// quantities as the matched ones left them.
#[tokio::test(flavor = "multi_thread")]
async fn each_leg_of_a_package_moved_to_final_books_once() {
    let w = wired();
    let placement = option_placement(&w).await;
    let mut package = one_call(&placement, "PKG-MV-1", MultiLegReportingType::Package);
    let mut leg = one_call(&placement, "LEG-MV-1", MultiLegReportingType::Leg);
    leg.package_venue_execution_id = "PKG-MV-1".into();
    package.finality = at(FinalityLevel::Matched);
    leg.finality = at(FinalityLevel::Matched);
    execute(&w, &package).await.unwrap();
    execute(&w, &leg).await.unwrap();
    let before = (
        held(&w, CALL_230),
        quantities(&order_now(&w, &placement.order_id)),
    );
    package.finality = at(FinalityLevel::Final);
    leg.finality = at(FinalityLevel::Final);
    execute(&w, &package).await.unwrap();
    execute(&w, &leg).await.unwrap();
    let after = quantities(&order_now(&w, &placement.order_id));
    assert_eq!(held(&w, CALL_230), before.0);
    assert_eq!(
        read(&after.reported_filled),
        read(&before.1.reported_filled)
    );
    assert_eq!(read(&after.final_filled), read(&before.1.reported_filled));
}

/// v32.10 condition 1: an unplaced fact's finality move is kept as a fact
/// of its own, not answered as the earlier level's repeat; the same level
/// again is.
#[tokio::test(flavor = "multi_thread")]
async fn an_unplaced_facts_move_is_recorded_not_answered_as_a_repeat() {
    let w = wired();
    let mut astray = fill("PLC-01JAF0R5N8M0000000000ZZZZ", "4", "U:MV");
    astray.finality = at(FinalityLevel::Matched);
    let first = execute(&w, &astray).await.unwrap().unplaced.unwrap();
    astray.finality = at(FinalityLevel::Final);
    let moved = execute(&w, &astray).await.unwrap().unplaced.unwrap();
    assert_ne!(moved.unplaced_id, first.unplaced_id);
    let again = execute(&w, &astray).await.unwrap().unplaced.unwrap();
    assert_eq!(again.unplaced_id, moved.unplaced_id);
}

/// A bust of a fill moved between two levels that both move the position
/// reverses the lines the position stands on, once: the move posted none.
#[tokio::test(flavor = "multi_thread")]
async fn a_bust_of_a_moved_fill_leaves_none() {
    let w = wired();
    let placement = placed(&w).await;
    let mut fact = fill(&placement.placement_id, "4", "MV:3");
    fact.finality = at(FinalityLevel::Matched);
    execute(&w, &fact).await.unwrap();
    fact.finality = at(FinalityLevel::Final);
    let moved = execute(&w, &fact).await.unwrap().execution.unwrap();
    let mut bust = fill(&placement.placement_id, "0", "MV:3:busted");
    bust.supersedes = moved.execution_id;
    execute(&w, &bust).await.unwrap();
    assert_eq!(held(&w, AAPL), ("0".into(), Exact::ZERO));
}

/// v32.10 condition 2 (M8 24.1 item 3): a fill kept before the cut-over
/// under its old key `fill:<ID>`, read again after it under the new form
/// `fill:<level>:<ID>`, posts nothing: the old form's act is the new
/// form's, whatever level the old one carried.
#[tokio::test(flavor = "multi_thread")]
async fn a_pre_cut_over_fill_re_read_under_the_new_key_posts_nothing() {
    let w = wired();
    let placement = placed(&w).await;
    let mut old = fill(&placement.placement_id, "4", "O:1");
    old.finality = None;
    old.idempotency_key = "fill:O:1".into();
    let first = execute(&w, &old).await.unwrap().execution.unwrap();
    let entries = w.store.journal(ACC).unwrap().len();
    let mut new = old.clone();
    new.finality = at(FinalityLevel::Final);
    new.idempotency_key = "fill:4:O:1".into();
    let again = execute(&w, &new).await.unwrap().execution.unwrap();
    assert_eq!(again.execution_id, first.execution_id);
    assert_eq!(w.store.journal(ACC).unwrap().len(), entries);
    assert_eq!(held(&w, AAPL), ("4".into(), Exact::from_str("4").unwrap()));
}

/// v32.10 condition 2: a bust kept before the cut-over under `bust:<fill>`,
/// read again under the fact-key form `fill:<level>:<fill>:busted`, posts
/// nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_pre_cut_over_bust_re_read_under_the_new_key_posts_nothing() {
    let w = wired();
    let placement = placed(&w).await;
    let mut filled = fill(&placement.placement_id, "4", "B:1");
    filled.idempotency_key = "fill:B:1".into();
    let execution = execute(&w, &filled).await.unwrap().execution.unwrap();
    let mut old = fill(&placement.placement_id, "0", "B:1:busted");
    old.supersedes = execution.execution_id.clone();
    old.finality = None;
    old.idempotency_key = "bust:B:1".into();
    let busted = execute(&w, &old).await.unwrap().execution.unwrap();
    let entries = w.store.journal(ACC).unwrap().len();
    let mut new = old.clone();
    new.finality = at(FinalityLevel::Final);
    new.idempotency_key = "fill:4:B:1:busted".into();
    let again = execute(&w, &new).await.unwrap().execution.unwrap();
    assert_eq!(again.execution_id, busted.execution_id);
    assert_eq!(w.store.journal(ACC).unwrap().len(), entries);
    assert_eq!(held(&w, AAPL), ("0".into(), Exact::ZERO));
}

/// The old form names the same fill only: an ID that itself reads as a
/// level and an ID is never matched by it (`fill:<ID>` would be a new-form
/// key), nor a level other than the unstated or final one pre-cut-over
/// senders reported, nor another sender's act.
#[test]
fn the_old_forms_of_a_fact_key() {
    use crate::execution_id::old_forms;
    assert_eq!(old_forms("fill:4:O:1", "O:1"), vec!["fill:O:1".to_string()]);
    assert_eq!(old_forms("fill:0:O:1", "O:1"), vec!["fill:O:1".to_string()]);
    assert_eq!(
        old_forms("fill:4:B:1:busted", "B:1:busted"),
        vec!["fill:B:1:busted".to_string(), "bust:B:1".to_string()]
    );
    assert!(
        old_forms("fill:5:O:1", "O:1").is_empty(),
        "a move to failed"
    );
    assert!(old_forms("fill:2:O:1", "O:1").is_empty(), "a matched level");
    assert!(
        old_forms("fill:4:7:100", "7:100").is_empty(),
        "reads as a key"
    );
    assert!(old_forms("fill:4:O:1", "O:2").is_empty(), "another fill");
    assert!(
        old_forms("fill:O:1", "O:1").is_empty(),
        "an old form itself"
    );
    assert!(old_forms("", "").is_empty());
}

/// Review F1 (v32.10 condition 1): a venue fill on no placement, accepted
/// onto an order, then reported final with no placement still, is a move
/// of the accepted fill -- never a second unmatched fill to accept: one
/// fill, reported and final.
#[tokio::test(flavor = "multi_thread")]
async fn an_accepted_fills_move_to_final_moves_the_accepted_fill() {
    let w = wired();
    let mut fact = unmatched("4", "UA:1", Side::Buy);
    fact.finality = at(FinalityLevel::Matched);
    let first = execute(&w, &fact).await.unwrap().execution.unwrap();
    let done = accept(
        &w,
        &[&first.execution_id],
        to_new_order(""),
        &person(TRADER),
    )
    .await
    .unwrap();
    let order_id = done.order.unwrap().order_id;
    fact.finality = at(FinalityLevel::Final);
    let moved = execute(&w, &fact).await.unwrap();
    assert_eq!(
        listed_ids(&w, ExecutionState::Unmatched),
        Vec::<String>::new(),
        "no second fill waits to be accepted"
    );
    assert_eq!(
        moved.execution.as_ref().unwrap().supersedes,
        first.execution_id
    );
    let q = quantities(&order_now(&w, &order_id));
    assert_eq!(
        (read(&q.reported_filled), read(&q.final_filled)),
        ("4".to_string(), "4".to_string())
    );
    assert_eq!(held(&w, AAPL), ("4".into(), Exact::from_str("4").unwrap()));
}

/// Review F1: the accepted fill's move to failed reverses what the accept
/// posted, and leaves nothing to accept.
#[tokio::test(flavor = "multi_thread")]
async fn an_accepted_fills_move_to_failed_reverses_the_accept() {
    let w = wired();
    let mut fact = unmatched("4", "UA:2", Side::Buy);
    fact.finality = at(FinalityLevel::Matched);
    let first = execute(&w, &fact).await.unwrap().execution.unwrap();
    let done = accept(
        &w,
        &[&first.execution_id],
        to_new_order(""),
        &person(TRADER),
    )
    .await
    .unwrap();
    let order_id = done.order.unwrap().order_id;
    assert_eq!(held(&w, AAPL).0, "4");
    fact.finality = at(FinalityLevel::Failed);
    execute(&w, &fact).await.unwrap();
    assert_eq!(
        listed_ids(&w, ExecutionState::Unmatched),
        Vec::<String>::new()
    );
    assert_eq!(held(&w, AAPL), ("0".into(), Exact::ZERO));
    let q = quantities(&order_now(&w, &order_id));
    assert_eq!(read(&q.reported_filled), "0");
}

/// Review F5 (ruling, coordinator 2026-12-12): a finality move goes
/// forward only. A matched fact arriving after the final one -- its first
/// send lost, sent again -- is answered as the final fill and posts
/// nothing: final filled stays one fill.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_lower_level_after_final_is_the_final_fill() {
    let w = wired();
    let placement = placed(&w).await;
    let mut fact = fill(&placement.placement_id, "4", "LT:1");
    let final_ = execute(&w, &fact).await.unwrap().execution.unwrap();
    let entries = w.store.journal(ACC).unwrap().len();
    fact.finality = at(FinalityLevel::Matched);
    let late = execute(&w, &fact).await.unwrap();
    assert_eq!(late.execution.unwrap().execution_id, final_.execution_id);
    assert_eq!(w.store.journal(ACC).unwrap().len(), entries);
    let q = quantities(&order_now(&w, &placement.order_id));
    assert_eq!(
        (read(&q.reported_filled), read(&q.final_filled)),
        ("4".to_string(), "4".to_string())
    );
    // Awaiting acceptance after final: nothing reversed.
    fact.finality = at(FinalityLevel::AwaitingAcceptance);
    execute(&w, &fact).await.unwrap();
    assert_eq!(held(&w, AAPL), ("4".into(), Exact::from_str("4").unwrap()));
    assert_eq!(w.store.journal(ACC).unwrap().len(), entries);
}

/// Review F6: a bust naming the matched fill the book superseded by its
/// move to final busts the live fill it stands on: nothing stays filled.
#[tokio::test(flavor = "multi_thread")]
async fn a_bust_naming_a_moved_fills_earlier_level_busts_the_live_fill() {
    let w = wired();
    let placement = placed(&w).await;
    let mut fact = fill(&placement.placement_id, "4", "MV:6");
    fact.finality = at(FinalityLevel::Matched);
    let matched = execute(&w, &fact).await.unwrap().execution.unwrap();
    fact.finality = at(FinalityLevel::Final);
    execute(&w, &fact).await.unwrap();
    let mut bust = fill(&placement.placement_id, "0", "MV:6:busted");
    bust.supersedes = matched.execution_id;
    execute(&w, &bust).await.unwrap();
    assert_eq!(held(&w, AAPL), ("0".into(), Exact::ZERO));
    let q = quantities(&order_now(&w, &placement.order_id));
    assert_eq!(
        (read(&q.reported_filled), read(&q.final_filled)),
        ("0".to_string(), "0".to_string())
    );
}

/// Re-read of review C2a: a bust of a correction under its own venue
/// execution ID reverses the fill it corrected too, as for a move -- the
/// correction's entry reversed that fill's lines and posted its own --
/// so nothing stays held or filled.
#[tokio::test(flavor = "multi_thread")]
async fn a_bust_of_a_correction_leaves_none() {
    let w = wired();
    let placement = placed(&w).await;
    let filled = fill(&placement.placement_id, "4", "BC:1");
    let first = execute(&w, &filled).await.unwrap().execution.unwrap();
    let mut correction = fill(&placement.placement_id, "5", "BC:2");
    correction.supersedes = first.execution_id;
    let corrected = execute(&w, &correction).await.unwrap().execution.unwrap();
    assert_eq!(held(&w, AAPL), ("5".into(), Exact::from_str("5").unwrap()));
    let mut bust = fill(&placement.placement_id, "0", "BC:2:busted");
    bust.supersedes = corrected.execution_id;
    execute(&w, &bust).await.unwrap();
    assert_eq!(held(&w, AAPL), ("0".into(), Exact::ZERO));
    let q = quantities(&order_now(&w, &placement.order_id));
    assert_eq!(
        (read(&q.reported_filled), read(&q.final_filled)),
        ("0".to_string(), "0".to_string())
    );
}

/// Review F7: a move whose quantity or price differs from the fill held is
/// a correction of it -- the held lines reversed, the new ones posted -- so
/// the position, the lots and filled agree; its move to failed after leaves
/// none.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_with_other_economics_corrects_the_held_fill() {
    let w = wired();
    let placement = placed(&w).await;
    let mut fact = fill(&placement.placement_id, "4", "MV:7");
    fact.finality = at(FinalityLevel::Matched);
    execute(&w, &fact).await.unwrap();
    fact.finality = at(FinalityLevel::Final);
    fact.quantity = d("5");
    fact.price = usd("228.00");
    let moved = execute(&w, &fact).await.unwrap();
    let q = quantities(moved.order.as_ref().unwrap());
    assert_eq!(
        (read(&q.reported_filled), read(&q.final_filled)),
        ("5".to_string(), "5".to_string())
    );
    assert_eq!(held(&w, AAPL), ("5".into(), Exact::from_str("5").unwrap()));
    fact.finality = at(FinalityLevel::Failed);
    let failed = execute(&w, &fact).await.unwrap();
    let q = quantities(failed.order.as_ref().unwrap());
    assert_eq!(
        (read(&q.reported_filled), read(&q.final_filled)),
        ("0".to_string(), "0".to_string())
    );
    assert_eq!(held(&w, AAPL), ("0".into(), Exact::ZERO));
}

/// Review F9: a fill kept before the cut-over under `fill:<ID>` at the
/// matched level, then reported final under `fill:4:<ID>`, is that fill's
/// move -- recorded -- not the matched act answered again.
#[tokio::test(flavor = "multi_thread")]
async fn an_old_form_at_another_level_is_moved_not_answered() {
    let w = wired();
    let placement = placed(&w).await;
    let mut old = fill(&placement.placement_id, "4", "O:9");
    old.finality = at(FinalityLevel::Matched);
    old.idempotency_key = "fill:O:9".into();
    let first = execute(&w, &old).await.unwrap().execution.unwrap();
    let mut new = old.clone();
    new.finality = at(FinalityLevel::Final);
    new.idempotency_key = "fill:4:O:9".into();
    let moved = execute(&w, &new).await.unwrap();
    assert_eq!(
        moved.execution.as_ref().unwrap().supersedes,
        first.execution_id
    );
    let q = quantities(&order_now(&w, &placement.order_id));
    assert_eq!(
        (read(&q.reported_filled), read(&q.final_filled)),
        ("4".to_string(), "4".to_string())
    );
}

/// A reported execution acted on the store directly as `ME` sends it under
/// `message_id`, its old key forms with it: what it answered, and whether
/// it was decided (not answered as a repeat).
fn report_as(
    w: &Wired,
    request: &ReportExecutionRequest,
    message_id: &str,
) -> (Result<Vec<u8>, String>, bool) {
    let ctx = crate::decide::Context {
        instance_id: ME.into(),
        message_id: message_id.into(),
        received_at_ns: NOW,
        old_key_forms: crate::execution_id::old_forms(
            &request.idempotency_key,
            &request.venue_execution_id,
        ),
        ..Default::default()
    };
    let mut decided = false;
    let acted = w.store.act_stamped(
        ACC,
        message_id,
        &request.idempotency_key,
        &request.encode_to_vec(),
        &crate::store::Caller::of(&ctx),
        None,
        &mut |book, head| {
            decided = true;
            let made = crate::order_decide::report_execution(book, head, &ctx, request)?;
            Ok(crate::service::decided(made, b"reported".to_vec()))
        },
    );
    let answered = match acted {
        Ok(crate::store::Acted::Duplicate(reply)) => Ok(reply),
        Ok(crate::store::Acted::Committed(made)) => Ok(made.reply.clone()),
        Err(refused) => Err(refused.on_the_bus()),
    };
    (answered, decided)
}

/// Review F15 (M8 3.9 with 24.1 item 3): the key -- its old forms with it
/// -- is checked first, then `message_id`. A fill re-read under the new
/// form, under the message ID its old form's act was sent with, is that act
/// answered as it was, in the memory store as in Postgres.
#[test]
fn an_old_form_is_checked_before_the_message() {
    let w = wired();
    let mut old = unmatched("4", "F15:1", Side::Buy);
    old.finality = None;
    old.idempotency_key = "fill:F15:1".into();
    let (first, decided) = report_as(&w, &old, "MSG-F15");
    assert!(decided && first.is_ok(), "{first:?}");
    let mut new = old.clone();
    new.finality = at(FinalityLevel::Final);
    new.idempotency_key = "fill:4:F15:1".into();
    assert_eq!(report_as(&w, &new, "MSG-F15"), (first, false));
}
