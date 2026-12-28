//! The kill gate (M8 section 7; T18, T20, T21), held over the bus with the
//! in-memory store: a pause or a stop refuses a release, a placement, a
//! pick and a raise it covers, and records every fact, cancel and
//! reduction; its control read fails closed; a refusal leaves no entry and
//! is counted.

use super::*;

fn level_for(target: &TradingInstructionTarget) -> SetterLevel {
    // As the dashboard stamps it: a plugin admin's names their plugin.
    if target.instance_id.is_empty() {
        SetterLevel::DeploymentAdmin
    } else {
        SetterLevel::PluginAdmin
    }
}

async fn instruct(w: &Wired, target: &TradingInstructionTarget, value: TradingInstructionValue) {
    send_from(
        &w.bus,
        SET_TRADING_INSTRUCTION,
        "meridian.v1.SetTradingInstructionRequest",
        &SetTradingInstructionRequest {
            target: Some(target.clone()),
            value: value as i32,
            reason: "the desk's kill".into(),
            setter_level: level_for(target) as i32,
            idempotency_key: String::new(),
        },
        &As {
            person: Some(ADMIN),
            ..Default::default()
        },
    )
    .await
    .unwrap();
}

/// The facts of a refusal by the gate: REFUSAL_REASON_TRADING_INSTRUCTION.
fn instructed(refused: &str) -> meridian_pb::v1::TradingInstructionFacts {
    assert_eq!(
        code(refused),
        Some(RefusalReason::TradingInstruction),
        "{refused}"
    );
    match meridian_bus::refusal_facts(refused).and_then(|facts| facts.kind) {
        Some(meridian_pb::v1::refusal_facts::Kind::TradingInstruction(facts)) => facts,
        other => panic!("no trading instruction's facts ({other:?}): {refused}"),
    }
}

async fn change_order(w: &Wired, order_id: &str, quantity: &str) -> Result<OrderReply, String> {
    order_command(
        w,
        REQUEST_ORDER_CHANGE,
        "meridian.v1.RequestOrderChangeRequest",
        &RequestOrderChangeRequest {
            order_id: order_id.into(),
            change: Some(OrderChange {
                kind: OrderChangeKind::Quantity as i32,
                quantity: d(quantity),
                ..Default::default()
            }),
            reason: "resized".into(),
            ..Default::default()
        },
        &person(TRADER),
    )
    .await
}

async fn change_placement(
    w: &Wired,
    placement_id: &str,
    kind: PlacementChangeKind,
    quantity: Option<&str>,
) -> Result<Vec<u8>, String> {
    send_from(
        &w.bus,
        REQUEST_PLACEMENT_CHANGE,
        "meridian.v1.RequestPlacementChangeRequest",
        &RequestPlacementChangeRequest {
            placement_id: placement_id.into(),
            change: Some(PlacementChange {
                kind: kind as i32,
                quantity: quantity.and_then(d),
                ..Default::default()
            }),
            reason: "the trader's".into(),
            ..Default::default()
        },
        &person(TRADER),
    )
    .await
}

/// What each round works on: an order to release, and a released one with a
/// placement at this connectivity plugin (filled here), a placement routed
/// to another (changed by the trader), an RFQ placement holding an open
/// quote.
struct Desk {
    proposed: String,
    working: String,
    placement: String,
    routed: String,
    rfq: String,
    quote: String,
}

async fn desk(w: &Wired) -> Desk {
    let trader = person(TRADER);
    let proposed = propose(w, &buy("10")).await.unwrap().order_id;
    let working = released(w, "20").await.order_id;
    let dma = create(w, &placement(&working, PlacementType::Dma), &trader)
        .await
        .unwrap()
        .placement_id;
    report(w, &dma, PlacementEvent::Acknowledged).await.unwrap();
    let routed = create(
        w,
        &CreatePlacementRequest {
            connectivity_instance_id: "snaptrade-1".into(),
            ..placement(&working, PlacementType::Dma)
        },
        &trader,
    )
    .await
    .unwrap()
    .placement_id;
    let rfq = create(w, &placement(&working, PlacementType::Rfq), &trader)
        .await
        .unwrap()
        .placement_id;
    let quoted = report_quote(w, &quote(&rfq, "VEN-A", "227.40"))
        .await
        .unwrap();
    Desk {
        proposed,
        working,
        placement: dma,
        routed,
        rfq,
        quote: quoted.quotes[0].quote_id.clone(),
    }
}

/// T18: under a pause and under a stop on an account, on its plugin, on its
/// person and on All accounts, a release, a placement, a pick and a raise
/// are refused with the reason and its facts; a fill, a cancel and a
/// reduction are recorded; lifted at its level, the act goes through.
#[tokio::test(flavor = "multi_thread")]
async fn a_pause_or_a_stop_refuses_release_place_pick_and_raise_and_records_the_rest() {
    let w = wired();
    let targets = [
        TradingInstructionTarget {
            account_id: ACC.into(),
            ..Default::default()
        },
        TradingInstructionTarget {
            instance_id: ME.into(),
            ..Default::default()
        },
        TradingInstructionTarget {
            subject: TRADER.into(),
            ..Default::default()
        },
        TradingInstructionTarget {
            all_accounts: true,
            ..Default::default()
        },
    ];
    let mut round = 0;
    for target in &targets {
        for value in [
            TradingInstructionValue::Pause,
            TradingInstructionValue::Stop,
        ] {
            round += 1;
            let on = format!("{target:?} {value:?}");
            let d = desk(&w).await;
            instruct(&w, target, value).await;
            let facts_hold = |refused: &str| {
                let facts = instructed(refused);
                assert_eq!(facts.value, value as i32, "{on}");
                assert_eq!(facts.target.as_ref(), Some(target), "{on}");
                assert_eq!(facts.setter_level, level_for(target) as i32, "{on}");
                assert!(facts.entry.is_some_and(|entry| entry.sequence > 0), "{on}");
            };

            facts_hold(&release(&w, &d.proposed).await.unwrap_err());
            facts_hold(
                &create(
                    &w,
                    &placement(&d.working, PlacementType::Dma),
                    &person(TRADER),
                )
                .await
                .unwrap_err(),
            );
            facts_hold(
                &pick(&w, &d.rfq, &d.quote, &person(TRADER))
                    .await
                    .unwrap_err(),
            );
            facts_hold(&change_order(&w, &d.working, "24").await.unwrap_err());
            facts_hold(
                &change_placement(&w, &d.routed, PlacementChangeKind::Replace, Some("6"))
                    .await
                    .unwrap_err(),
            );

            // Every fact, and every act reducing or ending exposure, recorded.
            execute(&w, &fill(&d.placement, "1", &format!("EX-{round}")))
                .await
                .unwrap_or_else(|refused| panic!("{on}: a fill: {refused}"));
            change_order(&w, &d.working, "16")
                .await
                .unwrap_or_else(|refused| panic!("{on}: a reduction: {refused}"));
            change_placement(&w, &d.routed, PlacementChangeKind::Replace, Some("3"))
                .await
                .unwrap_or_else(|refused| panic!("{on}: a smaller replace: {refused}"));
            change_placement(&w, &d.routed, PlacementChangeKind::Cancel, None)
                .await
                .unwrap_or_else(|refused| panic!("{on}: a cancel: {refused}"));

            // Lifted at the level that set it: the release goes through.
            instruct(&w, target, TradingInstructionValue::Active).await;
            release(&w, &d.proposed)
                .await
                .unwrap_or_else(|refused| panic!("{on}, lifted: {refused}"));
        }
    }

    // Another plugin's, person's or account's instruction covers nothing here.
    let d = desk(&w).await;
    for target in [
        TradingInstructionTarget {
            instance_id: "snaptrade-1".into(),
            ..Default::default()
        },
        TradingInstructionTarget {
            subject: PM.into(),
            ..Default::default()
        },
        TradingInstructionTarget {
            account_id: "ACC-elsewhere".into(),
            ..Default::default()
        },
    ] {
        instruct(&w, &target, TradingInstructionValue::Stop).await;
    }
    let released = release(&w, &d.proposed).await.unwrap();
    // Its entry records the control sequence its gate read (K9).
    let control = w.store.heads().unwrap()["control"].sequence;
    let entry = w
        .store
        .journal(ACC)
        .unwrap()
        .into_iter()
        .find(|entry| Some(&entry.entry_id) == released.entry.as_ref().map(|e| &e.entry_id))
        .unwrap();
    assert_eq!(entry.meta.control_sequence, control);
    assert!(control > 0);
}

/// T20: with `~control` unreadable, and with its head missing, a covered act
/// is refused retryably (DATABASE_UNAVAILABLE), never read as no
/// instruction; what the gate does not cover is recorded as before.
#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_control_partition_refuses_covered_acts_retryably() {
    let w = wired();
    let d = desk(&w).await;
    let retryable = |refused: &str| {
        assert_eq!(
            code(refused),
            Some(RefusalReason::DatabaseUnavailable),
            "{refused}"
        );
    };

    w.store.unreadable(Some(crate::store::CONTROL_ACCOUNT));
    retryable(&release(&w, &d.proposed).await.unwrap_err());
    retryable(
        &create(
            &w,
            &placement(&d.working, PlacementType::Dma),
            &person(TRADER),
        )
        .await
        .unwrap_err(),
    );
    retryable(
        &pick(&w, &d.rfq, &d.quote, &person(TRADER))
            .await
            .unwrap_err(),
    );
    retryable(&change_order(&w, &d.working, "24").await.unwrap_err());
    retryable(
        &change_placement(&w, &d.routed, PlacementChangeKind::Replace, Some("6"))
            .await
            .unwrap_err(),
    );
    execute(&w, &fill(&d.placement, "1", "EX-unread"))
        .await
        .unwrap();
    change_order(&w, &d.working, "16").await.unwrap();
    w.store.unreadable(None);

    w.store.forget_head(crate::store::CONTROL_PARTITION);
    retryable(&release(&w, &d.proposed).await.unwrap_err());
    retryable(&change_order(&w, &d.working, "24").await.unwrap_err());
    change_placement(&w, &d.routed, PlacementChangeKind::Cancel, None)
        .await
        .unwrap();
}

/// T21: a refused covered act leaves no entry; each refusal is counted
/// against its sender and the instruction that refused it, the pair said
/// once.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_act_leaves_no_entry_and_is_counted_once_per_sender_and_instruction() {
    const LOOPER: &str = "U-looping-desk";
    let w = wired();
    let d = desk(&w).await;
    let target = TradingInstructionTarget {
        subject: LOOPER.into(),
        ..Default::default()
    };
    instruct(&w, &target, TradingInstructionValue::Stop).await;
    let before = w.store.journal(ACC).unwrap().len();
    let counted = crate::kill_gate::refusals(ME, &target, SetterLevel::DeploymentAdmin);
    for _ in 0..5 {
        let refused = order_command(
            &w,
            RELEASE_ORDER,
            "meridian.v1.ReleaseOrderRequest",
            &ReleaseOrderRequest {
                order_id: d.proposed.clone(),
                idempotency_key: String::new(),
            },
            &person(LOOPER),
        )
        .await
        .unwrap_err();
        instructed(&refused);
    }
    assert_eq!(w.store.journal(ACC).unwrap().len(), before, "no entry");
    assert_eq!(
        crate::kill_gate::refusals(ME, &target, SetterLevel::DeploymentAdmin),
        counted + 5
    );
    // Another sender's refusals are its own pair.
    assert_eq!(
        crate::kill_gate::refusals("another-ems", &target, SetterLevel::DeploymentAdmin),
        0
    );
}

/// Review F3 (M8 7.2): the member that writes `~control` puts its held copy
/// after the commit, so a read between the two sees the head of a pause its
/// copy does not hold yet. The sequence the gate records is the one its
/// read held, never a head past it: a covered act decided on that read
/// records a control sequence below the pause's.
#[tokio::test(flavor = "multi_thread")]
async fn the_control_sequence_recorded_is_the_one_the_gates_read_held() {
    let w = wired();
    let writer = crate::writer::Writer::new(
        Arc::clone(&w.store) as Arc<dyn crate::store::Store>,
        Arc::clone(&w.bus),
    );
    // The writer holds `~control` as it stands.
    tokio::task::block_in_place(|| writer.book(crate::store::CONTROL_ACCOUNT)).unwrap();
    // The pause commits in the record; the writer's put is not yet made.
    let all = TradingInstructionTarget {
        all_accounts: true,
        ..Default::default()
    };
    instruct(&w, &all, TradingInstructionValue::Pause).await;
    let paused = w.store.heads().unwrap()[crate::store::CONTROL_PARTITION].sequence;
    match tokio::task::block_in_place(|| crate::kill_gate::read_control(&writer)) {
        crate::kill_gate::ControlRead::Read {
            sequence,
            instructions,
        } => {
            assert!(instructions.is_empty(), "the held copy is before the pause");
            assert!(
                sequence < paused,
                "the read held no pause, yet records {sequence}, at or past the pause's {paused}"
            );
        }
        other => panic!("{other:?}"),
    }
}

/// Review F13 (M8 7.1): a release asked before a pause and waiting for its
/// compliance check is not carried out by a check recorded under the pause.
/// The check is kept and the order stays proposed with its release asked;
/// once the pause is lifted, the release goes through.
#[tokio::test(flavor = "multi_thread")]
async fn a_check_recorded_under_a_pause_carries_out_no_release() {
    let w = wired();
    let order = propose(&w, &buy("10")).await.unwrap();
    let held = release(&w, &order.order_id).await.unwrap().order.unwrap();
    assert!(holds(&held, OrderCondition::AwaitingCheck));
    let all = TradingInstructionTarget {
        all_accounts: true,
        ..Default::default()
    };
    instruct(&w, &all, TradingInstructionValue::Pause).await;
    let checked = order_command(
        &w,
        RECORD_CHECK,
        "meridian.v1.RecordCheckRequest",
        &RecordCheckRequest {
            order_id: order.order_id.clone(),
            verdict: CheckVerdict::Pass as i32,
            rule: "restricted-list".into(),
            ..Default::default()
        },
        &person(PM),
    )
    .await
    .unwrap()
    .order
    .unwrap();
    assert_eq!(
        state(&checked),
        OrderState::Proposed,
        "released under a pause"
    );
    assert_eq!(checked.checks.len(), 1, "the check is kept");
    assert!(!holds(&checked, OrderCondition::AwaitingCheck));
    instruct(&w, &all, TradingInstructionValue::Active).await;
    let released = release(&w, &order.order_id).await.unwrap().order.unwrap();
    assert_eq!(state(&released), OrderState::Released);
}
