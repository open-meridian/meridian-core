//! The conservation check at decide (M8 4.3 rule 1; T11): an entry whose
//! legs and clearing lines do not sum to zero is refused ENTRY_UNBALANCED,
//! coded and not to be sent again, nothing recorded, and an
//! `IntegrityFinding` reaches `~control`. A child of the booking tests, for
//! their helpers.

use super::*;
use crate::conservation;

/// A booking of ten shares filled in `block`, six to `block` and four to
/// `fund`, as T10's.
async fn booked_across(w: &Wired, block: &str, fund: &str) -> Result<Booking, String> {
    booked_across_as(
        w,
        allocation(block, "6", "1364.46"),
        allocation(fund, "4", "909.64"),
    )
    .await
}

/// [`booked_across`] with its two allocations as given: the block's own
/// share first, then the other account's.
async fn booked_across_as(
    w: &Wired,
    own: Allocation,
    other: Allocation,
) -> Result<Booking, String> {
    let (order, executions) = instructed(w, &own.account_id, &other.account_id).await;
    book(w, &order.order_id, &executions, vec![own, other], false).await
}

/// Ten shares filled in `block`, its client's split six to `block` and four
/// to `fund` instructed: the order and its executions, to be booked.
async fn instructed(w: &Wired, block: &str, fund: &str) -> (Order, Vec<String>) {
    account(w, block).await;
    account(w, fund).await;
    let (order, executions) = filled_in(w, block, "10", &["10"]).await;
    let mut instruction = AllocationInstruction::default();
    for (held, quantity) in [(block, "6"), (fund, "4")] {
        instruction.lines.push(AllocationLine {
            account_id: held.into(),
            quantity: d(quantity),
            ..Default::default()
        });
    }
    order_command(
        w,
        SET_ALLOCATION_INSTRUCTION,
        "meridian.v1.SetAllocationInstructionRequest",
        &SetAllocationInstructionRequest {
            order_id: order.order_id.clone(),
            allocation_instruction: Some(instruction),
            reason: "the client's split".into(),
            idempotency_key: String::new(),
        },
        &anywhere(PM),
    )
    .await
    .unwrap();
    (order, executions)
}

/// Rule 3 over everything `w`'s store holds, past the pending bound of its
/// latest entry: what it finds.
fn found_past_the_bound(w: &Wired) -> Vec<meridian_changes::integrity::Finding> {
    let reads = conservation::read_of(w.store.as_ref()).unwrap();
    let latest = reads.iter().map(|read| read.committed_at_ns).max().unwrap();
    conservation::check(&reads, latest + crate::booking::PENDING_BOUND_NS + 1).unwrap()
}

/// The integrity findings `~control` journals, once owed: each one's check
/// and its words.
fn findings_journalled(w: &Wired) -> Vec<(i32, String)> {
    crate::control::journal_owed(&w.bus, w.store.as_ref()).unwrap();
    w.store
        .journal(crate::store::CONTROL_ACCOUNT)
        .unwrap()
        .into_iter()
        .filter_map(|entry| entry.body.record)
        .filter(|(kind, _)| kind == meridian_changes::records::FINDING)
        .map(|(_, body)| {
            let finding = IntegrityFinding::decode(body.as_slice()).unwrap();
            (finding.check, finding.detail)
        })
        .collect()
}

fn line(instrument: &str, quantity: &str) -> MovementLine {
    MovementLine {
        instrument_id: instrument.into(),
        bucket: SettlementBucket::Settled as i32,
        value_date: "2026-12-14".into(),
        quantity: d(quantity),
        ..Default::default()
    }
}

/// Rule 1's sum, alone: an entry's lines with their clearing lines, per
/// (instrument, bucket, value date); one carrying none is not checked.
#[test]
fn an_entrys_lines_and_clearing_lines_sum_to_zero_per_instrument_bucket_and_date() {
    let lines = vec![line(AAPL, "-4"), line("CASH-CHF", "909.64")];
    let mut body = crate::journal::Body {
        lines: lines.clone(),
        clearing: crate::booking::clearing_of(&lines),
        ..Default::default()
    };
    assert_eq!(
        conservation::unbalanced("booking-booked", &body, &[]).unwrap(),
        None
    );
    body.clearing.pop();
    let ((instrument, _, _), sum) = conservation::unbalanced("booking-booked", &body, &[])
        .unwrap()
        .expect("one-sided");
    assert_eq!(
        (instrument.as_str(), sum.to_string().as_str()),
        ("CASH-CHF", "909.64")
    );
    // Another value date is another leg.
    let mut dated = line(AAPL, "4");
    dated.value_date = "2026-12-15".into();
    let body = crate::journal::Body {
        lines: vec![line(AAPL, "-4")],
        clearing: vec![dated],
        ..Default::default()
    };
    assert!(conservation::unbalanced("booking-booked", &body, &[])
        .unwrap()
        .is_some());
    // An entry with no clearing lines (a fill, a source of value from
    // outside) is exempt in v32.
    let fill = crate::journal::Body {
        lines: vec![line(AAPL, "10")],
        ..Default::default()
    };
    assert_eq!(
        conservation::unbalanced("execution", &fill, &[]).unwrap(),
        None
    );
}

/// T11: a booking whose entry is planted with a one-sided clearing line is
/// refused ENTRY_UNBALANCED (FAILED_PRECONDITION: the SDK does not send it
/// again), nothing is recorded, and an `IntegrityFinding` of the
/// conservation check is journalled in `~control`.
#[tokio::test(flavor = "multi_thread")]
async fn a_planted_unbalanced_booking_is_refused_coded_with_an_integrity_finding() {
    const BLOCK: &str = "ACC-T11-BLOCK";
    const FUND: &str = "ACC-T11-FUND";
    let w = wired();
    conservation::plant_one_sided(BLOCK);
    let refused = booked_across(&w, BLOCK, FUND).await.unwrap_err();
    // Coded: the sidecar answers it FAILED_PRECONDITION, which the SDK does
    // not send again (crates/sidecar/src/refusals.rs, the reason's rows).
    assert_eq!(
        code(&refused),
        Some(RefusalReason::EntryUnbalanced),
        "{refused}"
    );
    assert!(
        w.store
            .journal(BLOCK)
            .unwrap()
            .iter()
            .all(|entry| entry.meta.kind != crate::booking::BOOKED),
        "nothing recorded"
    );
    assert!(aapl_in(&w, FUND).is_none());
    let found = findings_journalled(&w);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].0, IntegrityCheck::Conservation as i32);
    assert!(found[0].1.contains(BLOCK), "{found:?}");
}

/// T11, the child's half: a booking's child planted one-sided is refused
/// in its account, the booking stays pending (not posted), and the finding
/// is journalled.
#[tokio::test(flavor = "multi_thread")]
async fn a_planted_unbalanced_child_is_refused_and_the_booking_is_not_posted() {
    const BLOCK: &str = "ACC-T11C-BLOCK";
    const FUND: &str = "ACC-T11C-FUND";
    let w = wired();
    conservation::plant_one_sided(FUND);
    booked_across(&w, BLOCK, FUND).await.unwrap();
    assert!(
        w.store
            .journal(FUND)
            .unwrap()
            .iter()
            .all(|entry| entry.meta.kind != crate::booking::ALLOCATION_MOVED),
        "no child recorded"
    );
    assert!(
        w.store
            .journal(BLOCK)
            .unwrap()
            .iter()
            .all(|entry| entry.meta.kind != crate::booking::POSTED),
        "the booking is not posted"
    );
    let found = findings_journalled(&w);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].0, IntegrityCheck::Conservation as i32);
    assert!(found[0].1.contains(FUND), "{found:?}");
}

/// Rule 3's fold (M8 4.3; T12's memory half): on a clean run every
/// booking's clearing lines net to zero across partitions and nothing is
/// found; a booking whose child was lost is found once its balance has been
/// open past the pending bound, never before, and named.
#[tokio::test(flavor = "multi_thread")]
async fn the_scheduled_check_finds_a_lost_child_past_the_bound_and_nothing_on_a_clean_run() {
    const BLOCK: &str = "ACC-T12-BLOCK";
    const FUND: &str = "ACC-T12-FUND";
    const LOST: &str = "ACC-T12-LOST";
    let w = wired_with(MemoryStore::new().with_partitions(3));
    booked_across(&w, BLOCK, FUND).await.unwrap();
    let reads = conservation::read_of(w.store.as_ref()).unwrap();
    let latest = reads.iter().map(|read| read.committed_at_ns).max().unwrap();
    let later = latest + crate::booking::PENDING_BOUND_NS + 1;
    assert_eq!(conservation::check(&reads, later).unwrap(), Vec::new());

    // A child that never lands: its booking's clearing balance stays open.
    conservation::plant_one_sided(LOST);
    let lost = booked_across(&w, BLOCK, LOST).await.unwrap();
    let reads = conservation::read_of(w.store.as_ref()).unwrap();
    let latest = reads.iter().map(|read| read.committed_at_ns).max().unwrap();
    assert_eq!(
        conservation::check(&reads, latest + 1).unwrap(),
        Vec::new(),
        "inside the bound, nothing"
    );
    let found = conservation::check(&reads, latest + crate::booking::PENDING_BOUND_NS + 1).unwrap();
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].what.starts_with(conservation::FOUND), "{found:?}");
    assert!(found[0].what.contains(&lost.booking_id), "{found:?}");
    assert_eq!(
        conservation::check_of(&found[0].what),
        IntegrityCheck::Conservation
    );
}

/// Review F4: an allocation settling on another date than the fills' moves
/// out of the block on its own date, as its child moves in, so the booking's
/// clearing lines net to zero per value date and rule 3 finds nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_allocation_settling_on_its_own_date_clears_on_that_date() {
    const BLOCK: &str = "ACC-F4-BLOCK";
    const FUND: &str = "ACC-F4-FUND";
    let w = wired();
    let later = Allocation {
        intended_settlement_date: "2026-10-15".into(),
        ..allocation(FUND, "4", "909.64")
    };
    booked_across_as(&w, allocation(BLOCK, "6", "1364.46"), later)
        .await
        .unwrap();
    let found = found_past_the_bound(&w);
    assert_eq!(found, Vec::new());
}

/// An allocation of `quantity` carrying `accrued` francs of accrued
/// interest, paid to the street on the purchase.
fn accrued(account: &str, quantity: &str, gross: &str, accrued: &str) -> Allocation {
    Allocation {
        accrued_interest: chf(accrued),
        ..allocation(account, quantity, gross)
    }
}

/// Review F1: the accrued interest on the block's own allocation is paid to
/// the street, a source of value from outside (M8 4.3 rule 1's exemption):
/// rule 1 leaves its line out of the sum, so the booking is recorded,
/// posted, and nothing is found.
#[tokio::test(flavor = "multi_thread")]
async fn accrued_interest_on_the_blocks_own_allocation_is_booked() {
    const BLOCK: &str = "ACC-F1-BLOCK";
    const FUND: &str = "ACC-F1-FUND";
    let w = wired();
    let booked = booked_across_as(
        &w,
        accrued(BLOCK, "6", "1364.46", "30.00"),
        allocation(FUND, "4", "909.64"),
    )
    .await;
    assert!(booked.is_ok(), "{booked:?}");
    assert!(
        w.store
            .journal(BLOCK)
            .unwrap()
            .iter()
            .any(|entry| entry.meta.kind == crate::booking::POSTED),
        "posted"
    );
    assert_eq!(findings_journalled(&w), Vec::new());
    assert_eq!(found_past_the_bound(&w), Vec::new());
}

/// Review F3: the accrued interest on another account's allocation is that
/// account's, paid to the street: its line is a source from outside and
/// carries no clearing line, so the booking's clearing lines net to zero
/// and rule 3 finds nothing past the bound.
#[tokio::test(flavor = "multi_thread")]
async fn accrued_interest_on_another_accounts_allocation_nets_the_clearing_lines() {
    const BLOCK: &str = "ACC-F3-BLOCK";
    const FUND: &str = "ACC-F3-FUND";
    let w = wired();
    booked_across_as(
        &w,
        allocation(BLOCK, "6", "1364.46"),
        accrued(FUND, "4", "909.64", "20.00"),
    )
    .await
    .unwrap();
    assert_eq!(findings_journalled(&w), Vec::new());
    assert_eq!(found_past_the_bound(&w), Vec::new());
}

/// Review F2 (M8 4.2, "where the rule starts"): a booking made before
/// clearing lines carries none and cannot gain them; corrected with the
/// same split it is replaced without reversing any, and rule 1 checks the
/// new version's part, which balances: recorded.
#[tokio::test(flavor = "multi_thread")]
async fn a_booking_made_before_clearing_lines_is_corrected_with_the_same_split() {
    const BLOCK: &str = "ACC-F2-BLOCK";
    const FUND: &str = "ACC-F2-FUND";
    let w = wired();
    conservation::plant_before_clearing(BLOCK);
    let booking = booked_across(&w, BLOCK, FUND).await.unwrap();
    let booked = w
        .store
        .journal(BLOCK)
        .unwrap()
        .into_iter()
        .find(|entry| entry.meta.kind == crate::booking::BOOKED)
        .unwrap();
    assert!(
        booked.body.clearing.is_empty(),
        "made before clearing lines"
    );
    hand_off(&w, &booking.booking_id, false).await.unwrap();
    let replaced = correct(
        &w,
        &CorrectBookingRequest {
            booking_id: booking.booking_id.clone(),
            kind: BookingCorrectionKind::Replace as i32,
            allocations: vec![
                allocation(BLOCK, "6", "1364.46"),
                allocation(FUND, "4", "909.64"),
            ],
            reason: "the same split, restated".into(),
            ..Default::default()
        },
    )
    .await;
    assert!(replaced.is_ok(), "{replaced:?}");
    assert_eq!(findings_journalled(&w), Vec::new());
    assert_eq!(found_past_the_bound(&w), Vec::new());
}

/// One leg entry as rule 3 reads it: `act` in `account`, carrying one
/// clearing line of `quantity` of `instrument`.
fn leg(
    sequence: u64,
    account: &str,
    act: crate::orders::Act,
    instrument: &str,
    quantity: &str,
) -> conservation::Read {
    conservation::Read {
        entry: crate::journal::Entry {
            entry_id: format!("ENT-{account}-{sequence}"),
            account_id: account.into(),
            partition: "P0".into(),
            first_sequence: sequence,
            last_sequence: sequence,
            message_id: String::new(),
            idempotency_key: String::new(),
            meta: EntryMeta {
                kind: crate::booking::BOOKED.into(),
                ..Default::default()
            },
            cause: Default::default(),
            body: crate::journal::Body {
                acts: vec![act],
                clearing: vec![line(instrument, quantity)],
                ..Default::default()
            },
            previous_digest: Vec::new(),
            digest: Vec::new(),
        },
        committed_at_ns: 1,
    }
}

/// Review F10: a block still holding an instrument since replaced clears
/// on the old ID, and a child in an account holding none lands on the
/// record it became; rule 3 folds both by the record each became, so the
/// booking nets to zero.
#[test]
fn the_check_folds_a_replaced_instrument_by_the_record_it_became() {
    const X: &str = "INS-F10-REPLACED";
    const Y: &str = "INS-F10-BECAME";
    crate::became::record(X, Y);
    let opened = crate::orders::Act::BookingOpened {
        booking: Booking {
            booking_id: "BKG-F10".into(),
            ..Default::default()
        },
        lines: (0, 0),
    };
    let received = crate::orders::Act::AllocationReceived {
        booking_id: "BKG-F10".into(),
        from_account: "ACC-F10-BLOCK".into(),
        allocation: Allocation::default(),
        member_order_id: String::new(),
        lines: (0, 0),
        factor: String::new(),
        factor_month_awaited: String::new(),
    };
    let reads = vec![
        leg(1, "ACC-F10-BLOCK", opened, X, "4"),
        leg(2, "ACC-F10-FUND", received, Y, "-4"),
    ];
    let found = conservation::check(&reads, crate::booking::PENDING_BOUND_NS + 2).unwrap();
    assert_eq!(found, Vec::new());
}

/// Review F6: a refused child stays owed and the sweep tries it again,
/// each time after the partition's head has moved; its finding is keyed by
/// the act, not by the sequence it would have taken, so one refused act is
/// one finding however often it is tried.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_act_tried_again_is_one_finding() {
    const BLOCK: &str = "ACC-F6-BLOCK";
    const FUND: &str = "ACC-F6-FUND";
    let w = wired();
    conservation::plant_one_sided(FUND);
    booked_across(&w, BLOCK, FUND).await.unwrap();
    for other in ["ACC-F6-OTHER1", "ACC-F6-OTHER2"] {
        // Another act in the partition: its head moves.
        account(&w, other).await;
        crate::booking_service::sweep_children(&w.bus, w.store.as_ref()).unwrap();
    }
    let found = findings_journalled(&w);
    assert_eq!(found.len(), 1, "{found:?}");
}

/// Review F7: a rule-1 finding that cannot be kept is never only logged:
/// the act is answered to be sent again (DATABASE_UNAVAILABLE, UNAVAILABLE),
/// nothing recorded, and sent again it is refused and its finding kept.
#[tokio::test(flavor = "multi_thread")]
async fn a_finding_not_kept_answers_the_act_to_be_sent_again() {
    const BLOCK: &str = "ACC-F7-BLOCK";
    const FUND: &str = "ACC-F7-FUND";
    let w = wired();
    conservation::plant_one_sided(BLOCK);
    conservation::plant_keep_fails(BLOCK);
    let (order, executions) = instructed(&w, BLOCK, FUND).await;
    let split = || {
        vec![
            allocation(BLOCK, "6", "1364.46"),
            allocation(FUND, "4", "909.64"),
        ]
    };
    let first = book(&w, &order.order_id, &executions, split(), false)
        .await
        .unwrap_err();
    assert_eq!(
        code(&first),
        Some(RefusalReason::DatabaseUnavailable),
        "{first}"
    );
    assert_eq!(findings_journalled(&w), Vec::new());
    let again = book(&w, &order.order_id, &executions, split(), false)
        .await
        .unwrap_err();
    assert_eq!(
        code(&again),
        Some(RefusalReason::EntryUnbalanced),
        "{again}"
    );
    let found = findings_journalled(&w);
    assert_eq!(found.len(), 1, "{found:?}");
}
