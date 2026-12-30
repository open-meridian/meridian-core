//! The other commands whose request names no item to route by, a line each:
//! delivered first to the member that does not own what it names, each
//! reaches its owner in one re-route and is recorded once, by its owner
//! alone (M5 5.4).

use std::collections::BTreeSet;

use super::*;
use meridian_bor::booking_service::*;
use meridian_bor::order_service::*;
use meridian_bor::service::*;

/// The members, and what the lines so far found.
struct Table<'a> {
    h: &'a TwoDatabases,
    members: &'a [Member; 2],
    account: &'a str,
    lines: BTreeSet<&'static str>,
    wrong: Vec<String>,
}

impl Table<'_> {
    /// `request`, sent on `any` to g0's member, naming what g1 holds of the
    /// account: `R`, its owner's answer.
    fn line<M: Message, R: Message + Default>(
        &mut self,
        topic: &'static str,
        request: M,
        person: &str,
    ) -> R {
        let account = self.account;
        self.at((account, 1), topic, request, person)
    }

    /// The same, by an order plugin's person and not the placement's plugin.
    fn desks<M: Message, R: Message + Default>(
        &mut self,
        topic: &'static str,
        request: M,
        person: &str,
    ) -> R {
        let (account, desk) = (self.account, "oms-test-1");
        self.from(desk, (account, 1), topic, request, person)
    }

    /// The same, of an act recorded in `at` by group `owner`'s writer.
    fn at<M: Message, R: Message + Default>(
        &mut self,
        at: (&str, usize),
        topic: &'static str,
        request: M,
        person: &str,
    ) -> R {
        let sender = self.members[1].sender.clone();
        self.from(&sender, at, topic, request, person)
    }

    fn from<M: Message, R: Message + Default>(
        &mut self,
        sender: &str,
        (at, owner): (&str, usize),
        topic: &'static str,
        request: M,
        person: &str,
    ) -> R {
        let from = meridian_bus::MessageMeta {
            publisher_instance_id: sender.into(),
            acting_for_subject: person.into(),
            ..Default::default()
        };
        let before = kinds(self.h, at);
        let first = ["g1", "g0"][owner];
        let (asked, answered) = sent_as(from, self.members, topic, &request, first);
        let after = kinds(self.h, at);
        let added = |d: usize| after[d][before[d].len()..].to_vec();
        let once = added(owner).len() == 1 && added(1 - owner).is_empty();
        self.lines.insert(topic);
        if asked != [first, ["g0", "g1"][owner]] || !once || answered.is_err() {
            let kept = [added(0), added(1)];
            let refused = answered.as_ref().err();
            self.wrong
                .push(format!("{topic}: {asked:?} {kept:?} {refused:?}"));
        }
        R::decode(&answered.unwrap_or_default()[..]).unwrap_or_default()
    }

    /// An order proposed in the account, and released where `released`.
    fn order(&mut self, released: bool) -> String {
        let request = ProposeOrderRequest {
            account_id: self.account.into(),
            instrument_id: crate::silent::CALL.into(),
            sleeve: "core".into(),
            side: Side::Buy as i32,
            quantity: d("4"),
            order_type: OrderType::Limit as i32,
            limit_price: usd("2.50"),
            time_in_force: TimeInForce::Day as i32,
            position_effect: PositionEffect::Open as i32,
            idempotency_key: unique("propose"),
            ..Default::default()
        };
        let made: OrderReply = self.asked_of_its_owner(PROPOSE_ORDER, request, PERSON);
        let order_id = made.order.unwrap_or_default().order_id;
        if released {
            let _: () = self.line(
                RELEASE_ORDER,
                ReleaseOrderRequest {
                    order_id: order_id.clone(),
                    ..Default::default()
                },
                PERSON,
            );
        }
        order_id
    }

    fn placed(&mut self, order_id: &str, kind: PlacementType) -> String {
        let request = CreatePlacementRequest {
            ems_instance_id: self.members[1].sender.clone(),
            order_id: order_id.into(),
            connectivity_instance_id: self.members[1].sender.clone(),
            quantity: d("1"),
            limit_price: usd("2.50"),
            placement_type: kind as i32,
            ..Default::default()
        };
        let made: PlacementReply = self.line(CREATE_PLACEMENT, request, PERSON);
        made.placement.unwrap_or_default().placement_id
    }

    /// A step of the setup: asked of g1's own member.
    fn asked_of_its_owner<M: Message, R: Message + Default>(
        &mut self,
        topic: &'static str,
        request: M,
        person: &str,
    ) -> R {
        let (_, answered) = sent(self.members, topic, &request, person, "g1");
        if let Err(refused) = &answered {
            self.wrong.push(format!("setup {topic}: {refused}"));
        }
        R::decode(&answered.unwrap_or_default()[..]).unwrap_or_default()
    }

    fn filled(&mut self, fill: ReportExecutionRequest) -> String {
        let made: FactReply = self.asked_of_its_owner(REPORT_EXECUTION, fill, "");
        made.execution.unwrap_or_default().execution_id
    }
}

/// Each keyless command but the five the module's other test asks.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_other_command_that_names_no_item_reaches_its_owner_in_one_re_route() {
    let h = blocking(two_databases);
    resolving_the_call(&h.one.0);
    meridian_domain::money::learn("USD", "INS-CASH-USD");
    let members = blocking(|| [Member::new(&h.zero), Member::new(&h.one)]);
    let home = partition_of(1, 0);
    let account = accounts_in("ACC-ANY-EVERY", &home, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    let within = std::time::Duration::from_secs(20);
    write_within(&h.one.0, &account, "no compliance here", within)
        .await
        .unwrap();
    let (lines, wrong) = blocking(|| {
        let mut table = Table {
            h: &h,
            members: &members,
            account: &account,
            lines: BTreeSet::new(),
            wrong: Vec::new(),
        };
        orders(&mut table);
        placements(&mut table);
        bookings(&mut table);
        lifecycle_and_rolls(&mut table);
        control(&mut table);
        (table.lines, table.wrong)
    });
    assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
    // Every such row of the table, so a new one is asked here too.
    let elsewhere = [
        ACCEPT_EXECUTION,
        BOOK_ORDER,
        REPORT_CHARGE,
        REPORT_EXECUTION,
        SET_AGENT_ORDERS_DEMO_ONLY,
    ];
    let keyless: BTreeSet<&str> = meridian_bus::bus_tables::REQUESTS
        .iter()
        .filter(|row| row.routing_key == "none")
        .map(|row| row.topic)
        .filter(|topic| topic.starts_with("platform.book.command.") && !elsewhere.contains(topic))
        .collect();
    assert_eq!(lines, keyless);
    blocking(move || drop((members, h)));
}

fn orders(table: &mut Table) {
    let order_id = table.order(false);
    let _: () = table.line(
        RECORD_CHECK,
        RecordCheckRequest {
            order_id: order_id.clone(),
            verdict: CheckVerdict::Block as i32,
            ..Default::default()
        },
        PERSON,
    );
    let _: () = table.line(
        DECIDE_APPROVAL,
        DecideApprovalRequest {
            order_id: order_id.clone(),
            decision: ApprovalDecision::Override as i32,
            reason: "within the desk's limit".into(),
            ..Default::default()
        },
        PERSON,
    );
    let _: () = table.line(
        SET_WORKING_CONDITION,
        SetWorkingConditionRequest {
            order_id: order_id.clone(),
            condition: OrderCondition::Claimed as i32,
            set: true,
            ..Default::default()
        },
        PERSON,
    );
    let account_id = table.account.to_string();
    let _: () = table.line(
        SET_ALLOCATION_INSTRUCTION,
        SetAllocationInstructionRequest {
            order_id: order_id.clone(),
            allocation_instruction: Some(AllocationInstruction {
                lines: vec![AllocationLine {
                    account_id,
                    quantity: d("4"),
                    ..Default::default()
                }],
            }),
            reason: "the client's split".into(),
            ..Default::default()
        },
        PERSON,
    );
}

fn placements(table: &mut Table) {
    let order_id = table.order(true);
    let rfq = table.placed(&order_id, PlacementType::Rfq);
    let quoted: PlacementReply = table.line(
        REPORT_PLACEMENT_QUOTE,
        ReportPlacementQuoteRequest {
            placement_id: rfq.clone(),
            dealer_id: "DEALER-1".into(),
            side: Side::Buy as i32,
            price: usd("2.50"),
            quantity: d("1"),
            outcome: PlacementQuoteOutcome::Open as i32,
            ..Default::default()
        },
        "",
    );
    let _: () = table.line(
        PICK_PLACEMENT_QUOTE,
        PickPlacementQuoteRequest {
            placement_id: rfq,
            quote_id: quoted.placement.unwrap_or_default().quotes[0]
                .quote_id
                .clone(),
            reason: "the best quote".into(),
            ..Default::default()
        },
        PERSON,
    );
    let placed = table.placed(&order_id, PlacementType::Dma);
    let _: () = table.line(
        REPORT_PLACEMENT,
        ReportPlacementRequest {
            placement_id: placed.clone(),
            event: PlacementEvent::Acknowledged as i32,
            venue_order_id: unique("venue-order"),
            ..Default::default()
        },
        "",
    );
    let _: () = table.desks(
        REQUEST_PLACEMENT_CHANGE,
        RequestPlacementChangeRequest {
            placement_id: placed.clone(),
            change: Some(PlacementChange {
                kind: PlacementChangeKind::Cancel as i32,
                ..Default::default()
            }),
            reason: "the trader's".into(),
            ..Default::default()
        },
        PERSON,
    );
    // An order cancelled with nothing at a venue, then filled: a late fact.
    let late = table.order(true);
    let at_venue = table.placed(&late, PlacementType::Dma);
    let _: () = table.asked_of_its_owner(
        REPORT_PLACEMENT,
        ReportPlacementRequest {
            placement_id: at_venue.clone(),
            event: PlacementEvent::Cancelled as i32,
            ..Default::default()
        },
        "",
    );
    let _: () = table.line(
        REQUEST_ORDER_CHANGE,
        RequestOrderChangeRequest {
            order_id: late.clone(),
            change: Some(OrderChange {
                kind: OrderChangeKind::Cancel as i32,
                ..Default::default()
            }),
            ..Default::default()
        },
        PERSON,
    );
    table.filled(ReportExecutionRequest {
        placement_id: at_venue,
        account_id: table.account.into(),
        ..venue_fill()
    });
    let _: () = table.line(
        ACKNOWLEDGE_FLAG,
        AcknowledgeOrderConditionRequest {
            order_id: late,
            condition: OrderCondition::LateFact as i32,
            reason: "confirmed with the broker".into(),
            ..Default::default()
        },
        PERSON,
    );
    let unmatched = table.filled(unmatched_in(table.account));
    let _: () = table.line(
        DONT_KNOW_EXECUTION,
        DontKnowExecutionRequest {
            execution_ids: vec![unmatched],
            reason: DkReason::NoMatchingOrder as i32,
            ..Default::default()
        },
        PERSON,
    );
}

/// A fill of the account, booked: the execution, and the booking.
fn booked(table: &mut Table) -> (String, String) {
    let account_id = table.account.to_string();
    let order_id = table.order(true);
    let filled = ReportExecutionRequest {
        placement_id: table.placed(&order_id, PlacementType::Dma),
        account_id: account_id.clone(),
        ..venue_fill()
    };
    let execution_id = table.filled(filled);
    let booked: BookingReply = table.asked_of_its_owner(
        BOOK_ORDER,
        BookOrderRequest {
            order_id,
            execution_ids: vec![execution_id.clone()],
            allocations: vec![Allocation {
                account_id: account_id.clone(),
                quantity: d("1"),
                average_price: usd("2.50"),
                gross_amount: usd("250"),
                net_amount: usd("250"),
                ..Default::default()
            }],
            ..Default::default()
        },
        PERSON,
    );
    (execution_id, booked.booking.unwrap_or_default().booking_id)
}

fn bookings(table: &mut Table) {
    let account_id = table.account.to_string();
    let (execution_id, booking_id) = booked(table);
    let _: () = table.line(
        HAND_OFF_BOOKING,
        HandOffBookingRequest {
            booking_id,
            ..Default::default()
        },
        PERSON,
    );
    let _: () = table.line(
        REPORT_GIVE_UP,
        ReportGiveUpRequest {
            execution_id,
            answer: GiveUpAnswer::Rejected as i32,
            prime_reference: "PB-1".into(),
            reason: "not ours".into(),
            ..Default::default()
        },
        "",
    );
    // One not handed off: only such a booking is cancelled.
    let (_, booking_id) = booked(table);
    let _: () = table.line(
        CORRECT_BOOKING,
        CorrectBookingRequest {
            booking_id,
            kind: BookingCorrectionKind::Cancel as i32,
            reason: "booked in error".into(),
            ..Default::default()
        },
        PERSON,
    );
    let _: () = table.asked_of_its_owner(
        RAISE_ALERT,
        RaiseAlertRequest {
            account_id: account_id.clone(),
            kind: AlertKind::Compliance as i32,
            reason: "to be looked at".into(),
            idempotency_key: unique("alert"),
            ..Default::default()
        },
        PERSON,
    );
    let raised: ListAlertsReply =
        table.asked_of_its_owner(LIST_ALERTS, ListAlertsRequest::default(), PERSON);
    let alert = raised.alerts.first().cloned().unwrap_or_default();
    let _: () = table.line(
        ACKNOWLEDGE_ALERT,
        AcknowledgeAlertRequest {
            alert_id: alert.alert_id,
            reason: "reviewed".into(),
            ..Default::default()
        },
        PERSON,
    );
    let _: () = table.line(
        RECORD_SLEEVE_CROSS,
        RecordSleeveCrossRequest {
            sleeve_cross: Some(SleeveCross {
                account_id,
                instrument_id: crate::silent::CALL.into(),
                giving_sleeve: "core".into(),
                receiving_sleeve: "growth".into(),
                quantity: d("1"),
                cross_price: usd("2.50"),
                price_source: "mid at 15:59".into(),
                reason: "opposite orders crossed".into(),
                ..Default::default()
            }),
            ..Default::default()
        },
        PERSON,
    );
}

fn lifecycle_and_rolls(table: &mut Table) {
    // A contract for each of the two expiries.
    booked(table);
    let account_id = table.account.to_string();
    let event = |named: &str| LifecycleEvent {
        account_id: account_id.clone(),
        instrument_id: crate::silent::CALL.into(),
        kind: LifecycleEventKind::Expiry as i32,
        quantity: d("1"),
        event_date: "2026-11-20".into(),
        external_event_id: unique(named),
        ..Default::default()
    };
    let _: () = table.line(
        RECORD_LIFECYCLE_EVENT,
        RecordLifecycleEventRequest {
            event: Some(event("recorded")),
            idempotency_key: unique("recorded"),
        },
        PERSON,
    );
    let proposed: ProposeLifecycleEventsReply = table.line(
        PROPOSE_LIFECYCLE_EVENTS,
        ProposeLifecycleEventsRequest {
            events: vec![LifecycleEvent {
                external_event_id: String::new(),
                ..event("proposed")
            }],
            idempotency_key: unique("proposed"),
        },
        PERSON,
    );
    let event_id = proposed
        .events
        .first()
        .cloned()
        .unwrap_or_default()
        .event_id;
    let _: () = table.line(
        RELEASE_LIFECYCLE_EVENT,
        ReleaseLifecycleEventRequest {
            event_id,
            note: "as proposed".into(),
            ..Default::default()
        },
        PERSON,
    );
    let _: () = table.line(
        REPORT_VALUE_DATE_ROLL,
        ReportValueDateRollRequest {
            account_id: account_id.clone(),
            venue_account_code: "VENUE-1".into(),
            pair_instrument_ids: vec!["INS-CASH-EUR".into(), "INS-CASH-USD".into()],
            from_value_date: "2026-11-20".into(),
            to_value_date: "2026-11-23".into(),
            value_date_basis: Some(meridian_pb::v1::DateBasis {
                rule: Some(meridian_pb::v1::DateRuleRef {
                    kind: meridian_pb::v1::DateRuleKind::Spot as i32,
                    subject: "EUR/USD".into(),
                    version: 1,
                }),
                ..Default::default()
            }),
            rolled_at_ns: 1,
            raw_record: Some(meridian_pb::v1::RawRecordRef {
                instance_id: table.members[1].sender.clone(),
                key: "transactions/roll".into(),
            }),
            idempotency_key: unique("roll"),
            ..Default::default()
        },
        "",
    );
    let located: LocateReply = table.asked_of_its_owner(
        RECORD_LOCATE,
        RecordLocateRequest {
            account_id,
            instrument_id: crate::silent::CALL.into(),
            quantity_requested: d("5"),
            answer: Some(LocateAnswer {
                quantity_approved: d("5"),
                expires_at_ns: i64::MAX,
                locate_id: unique("locate"),
                ..Default::default()
            }),
            ..Default::default()
        },
        "",
    );
    let _: () = table.line(
        RECORD_LOCATE_USE,
        RecordLocateUseRequest {
            locate_record_id: located.locate.unwrap_or_default().locate_record_id,
            r#use: Some(LocateUse {
                kind: LocateUseKind::Reserve as i32,
                quantity: d("3"),
                order_id: String::new(),
            }),
            ..Default::default()
        },
        PERSON,
    );
}

/// The dashboard's settings: the control partition's, which g0 writes.
fn control(table: &mut Table) {
    let control = (meridian_bor::store::CONTROL_ACCOUNT, 0);
    let _: () = table.at(
        control,
        SET_LOCAL_RECORD_ORDERS,
        SetLocalRecordOrdersRequest {
            allows_local_record_orders: false,
            reason: "orders on the platform's records alone".into(),
            idempotency_key: unique("local-records"),
        },
        PERSON,
    );
    let _: () = table.at(
        control,
        SET_TRADING_INSTRUCTION,
        SetTradingInstructionRequest {
            target: Some(TradingInstructionTarget {
                instance_id: "oms-test-9".into(),
                ..Default::default()
            }),
            value: TradingInstructionValue::Pause as i32,
            reason: "a day's pause".into(),
            setter_level: SetterLevel::DeploymentAdmin as i32,
            idempotency_key: unique("pause"),
        },
        PERSON,
    );
}

/// A request naming what two groups hold, on `any`: a proposal of an account
/// of each, and an answer to a fill of each. Whichever member has it first,
/// it is refused whole, saying that it names several, and neither group's
/// part is recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_request_naming_accounts_of_two_groups_is_refused_whole_and_records_nothing() {
    let h = blocking(two_databases);
    resolving_the_call(&h.zero.0);
    resolving_the_call(&h.one.0);
    let members = blocking(|| [Member::new(&h.zero), Member::new(&h.one)]);
    let (mut accounts, mut fills) = (Vec::new(), Vec::new());
    for (group, (bus, book)) in [(0, &h.zero), (1, &h.one)] {
        let home = partition_of(group, 0);
        let account = accounts_in("ACC-ANY-TWO", &home, 1, bus, book.as_ref())
            .await
            .remove(0);
        fills.push(call_filled(bus, unmatched_in(&account)).await.unwrap());
        accounts.push(account);
    }
    let event = |account: &String| LifecycleEvent {
        account_id: account.clone(),
        instrument_id: crate::silent::CALL.into(),
        kind: LifecycleEventKind::Expiry as i32,
        quantity: d("1"),
        event_date: "2026-11-20".into(),
        ..Default::default()
    };
    let proposed = ProposeLifecycleEventsRequest {
        events: accounts.iter().map(event).collect(),
        idempotency_key: unique("proposed"),
    };
    let unknown = DontKnowExecutionRequest {
        execution_ids: fills,
        reason: DkReason::NoMatchingOrder as i32,
        ..Default::default()
    };
    let seen = blocking(|| {
        let held = || -> Vec<Vec<usize>> {
            let of = |account: &String| kinds(&h, account).iter().map(Vec::len).collect();
            accounts.iter().map(of).collect()
        };
        let before = held();
        let mut seen = Vec::new();
        for first in ["g0", "g1", "g0"] {
            let (asked, answered) =
                sent(&members, PROPOSE_LIFECYCLE_EVENTS, &proposed, PERSON, first);
            seen.push((asked, answered.map(|_| ()), held()));
            let (asked, answered) = sent(&members, DONT_KNOW_EXECUTION, &unknown, PERSON, first);
            seen.push((asked, answered.map(|_| ()), held()));
        }
        (before, seen)
    });
    let (before, seen) = seen;
    for (asked, answered, after) in seen {
        // A final answer, from the first member or after the one re-route to
        // the owner of the first fill named: never sent round.
        let refused = answered.unwrap_err();
        assert!(
            refused.contains("a request names one account")
                || refused.contains("one command answers the executions of one account"),
            "{asked:?}: {refused}"
        );
        assert!(asked.len() <= 2, "{asked:?}");
        assert_eq!(after, before, "{asked:?}: nothing recorded");
    }
    blocking(move || drop((members, h)));
}
