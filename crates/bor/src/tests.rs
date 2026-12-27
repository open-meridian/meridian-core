//! The book's rules, held over the bus with the in-memory store: each command
//! as an `operations` plugin's sidecar would send it, and what it journals,
//! answers and publishes (fixtures/book/ in meridian-design).

use std::sync::Arc;
use std::time::Duration;

use meridian_bus::{Bus, MemoryBackend, Stamp, Subscription};
use meridian_domain::exact::Exact;
use meridian_domain::v1::*;
use meridian_pb::v1::RefusalReason;
use prost::Message;

use crate::service::*;
use crate::store::{PositionsRead, Scope, Store};
use crate::MemoryStore;

mod not_served;

const PERSON: &str = "https://directory.example.org|8812";
const ACC: &str = "ACC-1";
const AAPL: &str = "INS-01J8XQ4M7K0000000000AAPL";
const USD: &str = "INS-01J8XQ4M7K00000000CASHUSD";

/// The book alone, with no instrument store beside it: every command naming
/// an instrument is refused to be tried again (contract v10).
fn wired_alone() -> (Arc<Bus>, Arc<MemoryStore>) {
    let bus = Arc::new(Bus::single(
        "operations-sample-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000)),
    ));
    let store = Arc::new(MemoryStore::new());
    serve(bus.clone(), store.clone(), bus.clock());
    (bus, store)
}

fn d(text: &str) -> Option<meridian_pb::v1::Decimal> {
    Some(text.parse::<Exact>().unwrap().to_wire())
}

fn read(value: &Option<meridian_pb::v1::Decimal>) -> String {
    Exact::from_wire(value.as_ref().unwrap())
        .unwrap()
        .to_string()
}

fn usd(text: &str) -> Option<Money> {
    Some(Money {
        amount: d(text),
        currency_code: "USD".into(),
        instrument_id: String::new(),
    })
}

/// A command as a sidecar sends it: for a person, or as the plugin itself.
async fn send<M: Message>(
    bus: &Bus,
    topic: &str,
    payload_type: &str,
    message: &M,
    person: Option<&str>,
) -> Result<Vec<u8>, String> {
    let stamp = Stamp {
        acting_for_subject: person.unwrap_or_default().to_string(),
        prepared_call_id: String::new(),
        account_scope: None,
        ..Default::default()
    };
    bus.call_stamped(
        topic,
        payload_type,
        message.encode_to_vec(),
        None,
        None,
        &stamp,
    )
    .await
    .map(|(_, payload)| payload)
    .map_err(|failed| match failed {
        meridian_bus::BusError::HandlerFailed { detail, .. } => detail,
        other => other.to_string(),
    })
}

/// The code a refusal carries on the bus.
fn code(detail: &str) -> Option<RefusalReason> {
    meridian_bus::read_refusal(detail).and_then(|(reason, _)| RefusalReason::try_from(reason).ok())
}

fn source() -> OpeningSource {
    OpeningSource {
        kind: OpeningSourceKind::Custodian as i32,
        name: "Interactive Brokers".into(),
        as_of_date: "2026-09-08".into(),
        basis: PositionBasis::TradeDate as i32,
        street_records: vec![StreetRecordRef {
            statement_id: "STMT-1".into(),
            ..Default::default()
        }],
    }
}

fn opening() -> RecordOpeningBalanceRequest {
    RecordOpeningBalanceRequest {
        account_id: ACC.into(),
        as_of_date: "2026-09-08".into(),
        sources: vec![source()],
        positions: vec![
            OpeningPosition {
                instrument_id: AAPL.into(),
                side: HoldingSide::Long as i32,
                trade_date_quantity: d("12.5"),
                settled_quantity: d("12.5"),
                pending: vec![],
                lots: vec![OpeningLot {
                    quantity: d("12.5"),
                    terms: Some(LotTerms {
                        cost: usd("2250.00"),
                        acquired_date: "2025-03-14".into(),
                        source: LotSource::OpeningBalance as i32,
                        ..Default::default()
                    }),
                }],
            },
            // From contract v24 a currency carries lots unless it is the
            // account's base (W9.1, option (c)); this account has none set,
            // so its dollars carry theirs.
            OpeningPosition {
                instrument_id: USD.into(),
                side: HoldingSide::Long as i32,
                trade_date_quantity: d("1000.00"),
                settled_quantity: d("1000.00"),
                lots: vec![OpeningLot {
                    quantity: d("1000.00"),
                    terms: Some(LotTerms {
                        cost: usd("1000.00"),
                        acquired_date: "2026-09-01".into(),
                        source: LotSource::OpeningBalance as i32,
                        ..Default::default()
                    }),
                }],
                ..Default::default()
            },
        ],
        reason: "Opening balance from the statement of 2026-09-08".into(),
        replaces_entry_id: String::new(),
        idempotency_key: "opening-balance:ACC-1:STMT-1".into(),
    }
}

/// The account's base currency, USD, set first: from contract v24 the base
/// currency alone carries no lots (W9.1, option (c)), and an account with
/// none set has every currency carry them.
async fn base_usd(bus: &Bus) {
    send(
        bus,
        SET_ACCOUNT_ATTRIBUTE,
        "meridian.v1.SetAccountAttributeRequest",
        &SetAccountAttributeRequest {
            account_id: ACC.into(),
            attribute: Some(set_account_attribute_request::Attribute::BaseCurrencyCode(
                "USD".into(),
            )),
            reason: "the account's functional currency".into(),
            idempotency_key: String::new(),
        },
        Some(PERSON),
    )
    .await
    .unwrap();
}

async fn open(bus: &Bus) -> BookEntryReply {
    let reply = send(
        bus,
        RECORD_OPENING_BALANCE,
        "meridian.v1.RecordOpeningBalanceRequest",
        &opening(),
        Some(PERSON),
    )
    .await
    .unwrap();
    BookEntryReply::decode(&reply[..]).unwrap()
}

fn aapl_break() -> RecordBreakRequest {
    RecordBreakRequest {
        account_id: ACC.into(),
        subject: Some(record_break_request::Subject::Position(PositionKey {
            instrument_id: AAPL.into(),
            side: HoldingSide::Long as i32,
        })),
        category: BreakCategory::TradeDateQuantity as i32,
        differences: vec![BreakDifference {
            field: "trade_date_quantity".into(),
            book: Some(BreakValue {
                value: Some(break_value::Value::Quantity(d("12.5").unwrap())),
            }),
            street: Some(BreakValue {
                value: Some(break_value::Value::Quantity(d("15").unwrap())),
            }),
        }],
        business_date: "2026-09-09".into(),
        candidate_causes: vec![BreakCause {
            category: BreakCauseCategory::UnbookedTrade as i32,
            item: Some(break_cause::Item::NoneFound(true)),
            note: String::new(),
        }],
        ..Default::default()
    }
}

async fn record_break(bus: &Bus, request: &RecordBreakRequest) -> Result<BookEntryReply, String> {
    send(
        bus,
        RECORD_BREAK,
        "meridian.v1.RecordBreakRequest",
        request,
        None,
    )
    .await
    .map(|reply| BookEntryReply::decode(&reply[..]).unwrap())
}

fn adjustment(effective_date: &str, opens_lot: bool) -> ResolveBreakRequest {
    ResolveBreakRequest {
        account_id: ACC.into(),
        break_ids: vec![],
        reason: "Books the buy placed at the broker".into(),
        resolution: Some(resolve_break_request::Resolution::Adjustment(Adjustment {
            effective_date: effective_date.into(),
            lines: vec![MovementLine {
                instrument_id: AAPL.into(),
                side: HoldingSide::Long as i32,
                bucket: SettlementBucket::Settled as i32,
                quantity: d("2.5"),
                opens_lot: opens_lot.then(|| LotTerms {
                    cost: usd("567.50"),
                    acquired_date: "2026-09-09".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        })),
        idempotency_key: String::new(),
    }
}

async fn resolve(
    bus: &Bus,
    request: &ResolveBreakRequest,
    person: Option<&str>,
) -> Result<BookEntryReply, String> {
    send(
        bus,
        RESOLVE_BREAK,
        "meridian.v1.ResolveBreakRequest",
        request,
        person,
    )
    .await
    .map(|reply| BookEntryReply::decode(&reply[..]).unwrap())
}

async fn next(subscription: &mut Subscription) -> meridian_bus::Delivery {
    tokio::time::timeout(Duration::from_secs(5), subscription.recv())
        .await
        .expect("nothing was published within five seconds")
        .expect("the bus shut down")
}

async fn quiet(subscription: &mut Subscription) -> bool {
    tokio::time::timeout(Duration::from_millis(100), subscription.recv())
        .await
        .is_err()
}

fn position<'a>(reply: &'a BookEntryReply, instrument: &str) -> &'a BookPosition {
    reply
        .positions
        .iter()
        .find(|held| held.instrument_id == instrument)
        .unwrap_or_else(|| panic!("no {instrument} in {:?}", reply.positions))
}

fn journal(partition: &str, sequence: u64, previous: u64) -> Option<JournalRef> {
    Some(JournalRef {
        partition: partition.into(),
        sequence,
        previous_sequence: previous,
    })
}

// ── W9.1, W9.2 ──────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn an_opening_balance_opens_every_position_and_lot_from_zero() {
    let (bus, _) = wired();
    let mut positions = bus.subscribe_every(POSITION_CHANGED);
    let mut attributes = bus.subscribe_every(ACCOUNT_ATTRIBUTE_CHANGED);

    let reply = open(&bus).await;

    let entry = reply.entry.as_ref().unwrap();
    assert_eq!(entry.kind, "opening-balance");
    assert_eq!(entry.effective_date, "2026-09-08");
    assert!(matches!(
        entry.actor.as_ref().unwrap().kind,
        Some(actor::Kind::Person(ref person)) if person.subject == PERSON
    ));
    assert_eq!(reply.journal, journal("P0", 1, 0));

    // Each record its own number, chained per row and account.
    let aapl = position(&reply, AAPL);
    assert_eq!(aapl.last_change, journal("P0", 1, 0));
    assert_eq!(read(&aapl.trade_date_quantity), "12.5");
    assert_eq!(read(&aapl.settled_quantity), "12.5");
    assert_eq!(read(&aapl.not_stated_quantity), "0");
    let [lot] = aapl.lots.as_slice() else {
        panic!("one lot: {:?}", aapl.lots)
    };
    assert!(lot.lot_id.starts_with("LOT-"));
    assert_eq!(read(&lot.open_quantity), "12.5");
    assert_eq!(read(&lot.original_quantity), "12.5");
    assert_eq!(lot.opened_by, journal("P0", 1, 0));
    assert_eq!(aapl.opened_from, vec![source()]);

    let usd = position(&reply, USD);
    assert_eq!(usd.last_change, journal("P0", 2, 1));
    // From contract v24 a currency other than the account's base carries its
    // lots (W9.1, option (c)); with no base set, every currency does.
    assert_eq!(
        usd.lots.len(),
        1,
        "a currency not the base carries its lots"
    );

    let held = reply.attributes.as_ref().unwrap();
    let standing = held.opening_balance.as_ref().unwrap();
    assert_eq!(standing.entry_id, entry.entry_id);
    assert_eq!(standing.as_of_date, "2026-09-08");
    assert_eq!(standing.journal, journal("P0", 1, 0));
    assert_eq!(held.last_change, journal("P0", 3, 0));

    // Published after the commit, whole: two positions and the attributes.
    for _ in 0..2 {
        let event =
            PositionChangedEvent::decode(&next(&mut positions).await.envelope.payload[..]).unwrap();
        assert_eq!(read(&event.previous_trade_date_quantity), "0");
        assert_eq!(event.journal, event.position.as_ref().unwrap().last_change);
        assert_eq!(event.cause.unwrap().acting_for_subject, PERSON);
    }
    let event =
        AccountAttributeChangedEvent::decode(&next(&mut attributes).await.envelope.payload[..])
            .unwrap();
    assert!(event.attributes.unwrap().opening_balance.is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_same_command_again_is_applied_once_and_answered_as_the_first() {
    let (bus, store) = wired();
    let first = open(&bus).await;
    let mut positions = bus.subscribe_every(POSITION_CHANGED);

    // A retry the sidecar gave a new message identifier, by its key (Q12).
    let again = open(&bus).await;
    assert_eq!(again, first);
    assert!(quiet(&mut positions).await, "a duplicate published again");
    assert_eq!(store.journal(ACC).unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_opening_balance_is_refused_with_its_code() {
    let (bus, _) = wired();
    open(&bus).await;
    let mut second = opening();
    second.idempotency_key = "another".into();
    let refused = send(
        &bus,
        RECORD_OPENING_BALANCE,
        "meridian.v1.RecordOpeningBalanceRequest",
        &second,
        Some(PERSON),
    )
    .await
    .unwrap_err();
    assert_eq!(
        code(&refused),
        Some(RefusalReason::OpeningBalanceRecorded),
        "{refused}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_opening_balance_needs_a_person_and_a_reason() {
    let (bus, _) = wired();
    let topic = "meridian.v1.RecordOpeningBalanceRequest";
    let refused = send(&bus, RECORD_OPENING_BALANCE, topic, &opening(), None)
        .await
        .unwrap_err();
    assert_eq!(code(&refused), Some(RefusalReason::ActorRequired));

    let mut no_reason = opening();
    no_reason.reason = " ".into();
    let refused = send(
        &bus,
        RECORD_OPENING_BALANCE,
        topic,
        &no_reason,
        Some(PERSON),
    )
    .await
    .unwrap_err();
    assert_eq!(code(&refused), Some(RefusalReason::ReasonRequired));
}

#[tokio::test(flavor = "multi_thread")]
async fn lots_that_do_not_sum_are_refused() {
    let (bus, _) = wired();
    let mut short = opening();
    short.positions[0].lots[0].quantity = d("10");
    let refused = send(
        &bus,
        RECORD_OPENING_BALANCE,
        "meridian.v1.RecordOpeningBalanceRequest",
        &short,
        Some(PERSON),
    )
    .await
    .unwrap_err();
    assert_eq!(
        code(&refused),
        Some(RefusalReason::LotsUnbalanced),
        "{refused}"
    );
}

/// The record ID SnapTrade reported without an asset class: held, and
/// lacking its class and currency until the deployment admin completes it.
const SNAP: &str = "LCL-01J8XQ4M7K00000000000001";
const ZZTP_LOCAL: &str = "LCL-01J8XQ4M7K0000000000ZZTP";
const ZZTP_KEPT: &str = "LCL-01J8XQ4M7K0000000000ZZT2";

/// The book as an operations plugin's sidecar reaches it, beside an
/// instrument store whose records say AAPL is an equity in USD, USD is cash
/// in USD, the two ZZTOP records equities in USD, and SNAP1 nothing yet; and
/// which holds no record of anything else.
fn wired() -> (Arc<Bus>, Arc<MemoryStore>) {
    let (bus, store) = wired_alone();
    resolving(&bus);
    (bus, store)
}

/// The instrument store, stood in.
fn resolving(bus: &Bus) {
    bus.serve(RESOLVE_INSTRUMENT, |envelope| {
        let asked = ResolveInstrumentRequest::decode(&envelope.payload[..]).unwrap();
        let record = |asset_class: AssetClass, currency: &str| InstrumentRecord {
            instrument_id: asked.instrument_id.clone(),
            asset_class: asset_class as i32,
            currency: currency.into(),
            version: 1,
            ..Default::default()
        };
        let instrument = match asked.instrument_id.as_str() {
            AAPL | ZZTP_LOCAL | ZZTP_KEPT => Some(record(AssetClass::Equity, "USD")),
            USD => Some(record(AssetClass::Cash, "USD")),
            SNAP => Some(record(AssetClass::Unspecified, "")),
            SOFR => Some(record(AssetClass::Referential, "USD")),
            _ => None,
        };
        Ok((
            "meridian.v1.ResolveInstrumentReply".into(),
            ResolveInstrumentReply {
                found: instrument.is_some(),
                instrument,
            }
            .encode_to_vec(),
        ))
    });
}

fn wired_with_records() -> (Arc<Bus>, Arc<MemoryStore>) {
    wired()
}

/// The fields a refusal names as left out.
fn fields(detail: &str) -> Vec<String> {
    meridian_bus::refusal_fields(detail)
}

async fn opening_refused(bus: &Bus, request: &RecordOpeningBalanceRequest) -> String {
    send(
        bus,
        RECORD_OPENING_BALANCE,
        "meridian.v1.RecordOpeningBalanceRequest",
        request,
        Some(PERSON),
    )
    .await
    .unwrap_err()
}

#[tokio::test(flavor = "multi_thread")]
async fn what_the_source_did_not_state_is_refused_naming_each_field() {
    // Contract v9 (sdk-contract/the-book-refuses-what-downstream-cannot-use):
    // the not-stated bucket, pending with no date and a lot of unknown cost
    // are no longer admitted; every missing field is named at once.
    let (bus, store) = wired_with_records();
    let mut request = opening();
    // Trade date only, and no lots: settled and lots missing.
    request.positions[0].settled_quantity = None;
    request.positions[0].lots = vec![];
    // Settled 600 of 1000, nothing pending stated: the rest is pending with
    // no quantity or date given. Cash, so no lots asked.
    request.positions[1].settled_quantity = d("600");
    let refused = opening_refused(&bus, &request).await;
    assert_eq!(code(&refused), Some(RefusalReason::Incomplete), "{refused}");
    assert_eq!(
        fields(&refused),
        [
            "positions[0].settled_quantity",
            "positions[0].lots",
            "positions[1].pending",
        ]
    );
    assert!(refused.contains("positions[0].lots"), "{refused}");
    // Nothing applied.
    assert!(store.journal(ACC).unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lot_without_its_cost_or_date_and_a_pending_without_its_date_are_refused() {
    let (bus, _) = wired_with_records();
    let mut request = opening();
    request.positions[0].settled_quantity = d("10");
    request.positions[0].pending = vec![PendingSettlement {
        value_date: String::new(),
        quantity: d("2.5"),
        state: None,
    }];
    request.positions[0].lots[0].terms = Some(LotTerms {
        source: LotSource::OpeningBalance as i32,
        ..Default::default()
    });
    request.sources[0].name = String::new();
    let refused = opening_refused(&bus, &request).await;
    assert_eq!(code(&refused), Some(RefusalReason::Incomplete), "{refused}");
    assert_eq!(
        fields(&refused),
        [
            "sources[0].name",
            "positions[0].pending[0].value_date",
            "positions[0].lots[0].terms.cost",
            "positions[0].lots[0].terms.acquired_date",
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_complete_opening_balance_is_recorded_and_the_base_currency_needs_no_lots() {
    // Contract v24 (W9.1, option (c); question 38): the account's base
    // currency alone is a balance with no lots.
    let (bus, _) = wired_with_records();
    base_usd(&bus).await;
    let mut request = opening();
    request.positions[1].lots.clear();
    let reply = BookEntryReply::decode(
        &send(
            &bus,
            RECORD_OPENING_BALANCE,
            "meridian.v1.RecordOpeningBalanceRequest",
            &request,
            Some(PERSON),
        )
        .await
        .unwrap()[..],
    )
    .unwrap();
    let usd = position(&reply, USD);
    assert!(usd.lots.is_empty());
    assert_eq!(read(&usd.settled_quantity), "1000.00");
    assert_eq!(read(&usd.not_stated_quantity), "0");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_currency_not_the_base_is_refused_without_its_lots() {
    // Contract v24 (W9.1, option (c)): with no base set, or another, a
    // currency's position is named missing its lots.
    let (bus, _) = wired_with_records();
    let mut request = opening();
    request.positions[1].lots.clear();
    let refused = opening_refused(&bus, &request).await;
    assert_eq!(code(&refused), Some(RefusalReason::Incomplete), "{refused}");
    assert_eq!(fields(&refused), vec!["positions[1].lots".to_string()]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_instrument_whose_record_lacks_its_class_or_currency_is_refused_naming_both() {
    // Contract v10 (the completion spec's requirement 15 and Q7): "flagged,
    // not blocking" ends. A record SnapTrade reported without an asset class,
    // and one the store does not hold, each lack both.
    let (bus, store) = wired();
    let mut request = opening();
    request.positions.push(OpeningPosition {
        instrument_id: SNAP.into(),
        side: HoldingSide::Long as i32,
        trade_date_quantity: d("40"),
        settled_quantity: d("40"),
        ..Default::default()
    });
    request.positions.push(OpeningPosition {
        instrument_id: "LCL-01J8XQ4M7K0000000000NONE".into(),
        side: HoldingSide::Long as i32,
        trade_date_quantity: d("1"),
        settled_quantity: d("1"),
        ..Default::default()
    });
    let refused = opening_refused(&bus, &request).await;
    assert_eq!(code(&refused), Some(RefusalReason::Incomplete), "{refused}");
    assert_eq!(
        fields(&refused),
        [
            "positions[2].instrument.asset_class",
            "positions[2].instrument.currency",
            "positions[3].instrument.asset_class",
            "positions[3].instrument.currency",
        ]
    );
    assert!(store.journal(ACC).unwrap().is_empty(), "nothing applied");
}

/// A referential record (contract v27, the rates slice): SOFR.
const SOFR: &str = "INS-01J8XQ4M7K000000000SOFR";

#[tokio::test(flavor = "multi_thread")]
async fn a_position_in_a_referential_record_is_refused_naming_its_instrument() {
    // Contract v27 (W9.10): an interest rate, a rate curve or an index names
    // what the lake observes and is never held, its record complete or not.
    let (bus, store) = wired();
    let mut request = opening();
    request.positions.push(OpeningPosition {
        instrument_id: SOFR.into(),
        side: HoldingSide::Long as i32,
        trade_date_quantity: d("1"),
        settled_quantity: d("1"),
        ..Default::default()
    });
    let refused = opening_refused(&bus, &request).await;
    assert_eq!(code(&refused), None, "{refused}");
    assert_eq!(
        meridian_bus::read_refusal_status(&refused).map(|(_, fields, _)| fields),
        Some(vec!["positions[2].instrument_id".to_string()])
    );
    assert!(store.journal(ACC).unwrap().is_empty(), "nothing applied");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_the_instrument_store_cannot_answer_for_is_refused_to_be_tried_again() {
    // Never admitted unchecked, and nothing recorded (contract v10).
    let (bus, store) = wired_alone();
    let refused = opening_refused(&bus, &opening()).await;
    assert_eq!(
        code(&refused),
        Some(RefusalReason::ReferenceUnavailable),
        "{refused}"
    );
    assert!(store.journal(ACC).unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_person_acting_through_a_client_is_recorded_with_the_delegation_and_the_client() {
    // sdk-contract/the-book-records-the-delegation: the entry's actor names
    // the person, the delegation and the client, from the envelope's stamp.
    let (bus, _) = wired();
    let stamp = Stamp {
        acting_for_subject: PERSON.into(),
        acting_through_delegation: "DLG-1".into(),
        acting_through_client: "meridian on ada-laptop".into(),
        prepared_call_id: String::new(),
        account_scope: None,
        ..Default::default()
    };
    let (_, payload) = bus
        .call_stamped(
            RECORD_OPENING_BALANCE,
            "meridian.v1.RecordOpeningBalanceRequest",
            opening().encode_to_vec(),
            None,
            None,
            &stamp,
        )
        .await
        .unwrap();
    let reply = BookEntryReply::decode(&payload[..]).unwrap();
    let actor = reply.entry.unwrap().actor.unwrap();
    assert_eq!(
        actor.kind,
        Some(actor::Kind::Person(PersonActor {
            subject: PERSON.into(),
            delegation_id: "DLG-1".into(),
            client_name: "meridian on ada-laptop".into(),
            prepared_call_id: String::new(),
        }))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_service_account_answers_for_a_justified_act_its_actor_its_own_arm() {
    // Contract v21 (the plan's Q12, W9.1, W9.8): a service account whose
    // call the dashboard admitted answers for an opening balance, the reason
    // still required, its actor the service-account arm -- its subject and
    // its owner when it acted, from the envelope's stamp -- never a person.
    let (bus, _) = wired();
    let stamp = Stamp {
        acting_for_subject: "SA-01JAD000000000000000000001".into(),
        acting_for_kind: meridian_pb::v1::SubjectKind::ServiceAccount as i32,
        owner_subject: PERSON.into(),
        ..Default::default()
    };
    let mut reasonless = opening();
    reasonless.reason.clear();
    let refused = bus
        .call_stamped(
            RECORD_OPENING_BALANCE,
            "meridian.v1.RecordOpeningBalanceRequest",
            reasonless.encode_to_vec(),
            None,
            None,
            &stamp,
        )
        .await
        .unwrap_err();
    let meridian_bus::BusError::HandlerFailed { detail, .. } = refused else {
        panic!("refused by the book: {refused:?}");
    };
    assert_eq!(code(&detail), Some(RefusalReason::ReasonRequired));
    let (_, payload) = bus
        .call_stamped(
            RECORD_OPENING_BALANCE,
            "meridian.v1.RecordOpeningBalanceRequest",
            opening().encode_to_vec(),
            None,
            None,
            &stamp,
        )
        .await
        .unwrap();
    let reply = BookEntryReply::decode(&payload[..]).unwrap();
    let actor = reply.entry.unwrap().actor.unwrap();
    assert_eq!(
        actor.kind,
        Some(actor::Kind::ServiceAccount(
            meridian_domain::v1::ServiceAccountActor {
                algorithm_id: Default::default(),
                subject: "SA-01JAD000000000000000000001".into(),
                owner_subject: PERSON.into(),
            }
        ))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn lots_across_buckets_sum_to_both() {
    // Settled 10 and a failing pending 2.5, two lots of 5 and 7.5.
    let (bus, _) = wired();
    let mut request = opening();
    request.positions[0].settled_quantity = d("10");
    request.positions[0].pending = vec![PendingSettlement {
        value_date: "2026-09-09".into(),
        quantity: d("2.5"),
        state: Some(PendingState {
            failing: true,
            fail_reason: "counterparty short".into(),
            expected_date: "2026-09-11".into(),
        }),
    }];
    let terms = || {
        Some(LotTerms {
            cost: usd("900.00"),
            acquired_date: "2025-03-14".into(),
            source: LotSource::OpeningBalance as i32,
            ..Default::default()
        })
    };
    request.positions[0].lots = vec![
        OpeningLot {
            quantity: d("5"),
            terms: terms(),
        },
        OpeningLot {
            quantity: d("7.5"),
            terms: terms(),
        },
    ];
    let reply = BookEntryReply::decode(
        &send(
            &bus,
            RECORD_OPENING_BALANCE,
            "meridian.v1.RecordOpeningBalanceRequest",
            &request,
            Some(PERSON),
        )
        .await
        .unwrap()[..],
    )
    .unwrap();
    let aapl = position(&reply, AAPL);
    let opens: Vec<String> = aapl
        .lots
        .iter()
        .map(|lot| read(&lot.open_quantity))
        .collect();
    assert_eq!(opens, ["5", "7.5"]);
    let originals: Vec<String> = aapl
        .lots
        .iter()
        .map(|lot| read(&lot.original_quantity))
        .collect();
    assert_eq!(originals, ["5", "7.5"]);
    assert_eq!(
        aapl.pending[0].state.as_ref().unwrap().fail_reason,
        "counterparty short"
    );
    assert_eq!(read(&aapl.settled_quantity), "10");
}

// ── W9.4 to W9.7 ────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn a_break_is_a_finding_that_moves_nothing() {
    let (bus, store) = wired();
    open(&bus).await;
    let mut breaks = bus.subscribe_every(BREAK_CHANGED);
    let mut positions = bus.subscribe_every(POSITION_CHANGED);

    let reply = record_break(&bus, &aapl_break()).await.unwrap();
    let [record] = reply.breaks.as_slice() else {
        panic!("one break")
    };
    assert_eq!(record.state, BreakState::Open as i32);
    assert_eq!(record.first_seen_date, "2026-09-09");
    assert!(matches!(
        record.recorded_by.as_ref().unwrap().kind,
        Some(actor::Kind::System(ref system)) if system.instance_id == "operations-sample-1"
    ));
    assert_eq!(record.last_change, journal("P0", 4, 0));
    next(&mut breaks).await;
    assert!(quiet(&mut positions).await, "a break moved a position");

    // Brought up to date the next day: the same break.
    let mut again = aapl_break();
    again.break_id = record.break_id.clone();
    again.business_date = "2026-09-10".into();
    let updated = record_break(&bus, &again).await.unwrap();
    assert_eq!(updated.breaks[0].break_id, record.break_id);
    assert_eq!(updated.breaks[0].first_seen_date, "2026-09-09");
    assert_eq!(updated.breaks[0].last_seen_date, "2026-09-10");
    assert_eq!(updated.breaks[0].last_change, journal("P0", 5, 4));

    let positions = store
        .positions(&PositionsRead {
            scope: Scope::Everything,
            account_id: ACC.into(),
            since: None,
            business_date: String::new(),
            at: None,
            limit: 100,
            cursor: String::new(),
        })
        .unwrap();
    assert_eq!(read(&positions.records[0].trade_date_quantity), "12.5");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cause_linking_the_custodians_activity_is_recorded_as_given() {
    // Contract v14 (the plan's Q3): income the custodian reinvested, linked to
    // the activity that explains it, and a split under corporate action,
    // recorded as given; the book reads no other store, so an activity it has
    // never heard of is recorded too, and nothing moves.
    let (bus, _) = wired();
    open(&bus).await;
    let mut positions = bus.subscribe_every(POSITION_CHANGED);
    let reinvested = BreakCause {
        category: BreakCauseCategory::IncomeReinvested as i32,
        item: Some(break_cause::Item::Activity(ActivityRef {
            activity_id: "ACT-01J8XQ5N2P0000000000001".into(),
            change: journal("street", 71, 0),
            trade_date: "2026-09-30".into(),
        })),
        note: "SPAXX's September dividend, reinvested".into(),
    };
    let split = BreakCause {
        category: BreakCauseCategory::CorporateAction as i32,
        item: Some(break_cause::Item::Activity(ActivityRef {
            activity_id: "ACT-NEVER-HEARD-OF".into(),
            change: None,
            trade_date: String::new(),
        })),
        note: String::new(),
    };
    let mut request = aapl_break();
    request.candidate_causes = vec![reinvested.clone(), split.clone()];

    let reply = record_break(&bus, &request).await.unwrap();
    assert_eq!(
        reply.breaks[0].candidate_causes,
        vec![reinvested.clone(), split]
    );
    assert!(quiet(&mut positions).await, "a break moved a position");

    // Confirmed by a person under the new category, it is kept as given too.
    let handled = send(
        &bus,
        HANDLE_BREAK,
        "meridian.v1.HandleBreakRequest",
        &HandleBreakRequest {
            account_id: ACC.into(),
            break_id: reply.breaks[0].break_id.clone(),
            confirmed_cause: Some(reinvested.clone()),
            handling: None,
            reason: "Fidelity reinvested the dividend".into(),
            idempotency_key: String::new(),
        },
        Some(PERSON),
    )
    .await
    .unwrap();
    let handled = BookEntryReply::decode(&handled[..]).unwrap();
    assert_eq!(handled.breaks[0].confirmed_cause, Some(reinvested));
    assert!(
        quiet(&mut positions).await,
        "confirming a cause moved a position"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_break_needs_an_opening_balance() {
    let (bus, _) = wired();
    let refused = record_break(&bus, &aapl_break()).await.unwrap_err();
    assert_eq!(code(&refused), Some(RefusalReason::NoOpeningBalance));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_figures_are_kept_per_agreement() {
    let (bus, _) = wired();
    open(&bus).await;
    let agreement = |segment: &str| MarginAgreementRef {
        agreement: Some(margin_agreement_ref::Agreement::StatementSegment(
            StatementSegmentRef {
                external_account_id: "SNAP-ACC-1".into(),
                segment: segment.into(),
                counterparty: "Interactive Brokers".into(),
            },
        )),
    };
    let request = RecordAccountFiguresRequest {
        account_id: ACC.into(),
        business_date: "2026-09-09".into(),
        source: None,
        agreements: vec![
            AgreementFigures {
                agreement: Some(agreement("")),
                figures: Some(StatementFigures {
                    segment: String::new(),
                    net_liquidation: usd("2400000.00"),
                    ..Default::default()
                }),
                position_values: vec![ReportedPositionValue {
                    instrument_id: AAPL.into(),
                    side: HoldingSide::Long as i32,
                    market_value: usd("3412.50"),
                    margin_requirement: None,
                }],
            },
            AgreementFigures {
                agreement: Some(agreement("futures")),
                figures: Some(StatementFigures {
                    segment: "futures".into(),
                    initial_margin: usd("48000.00"),
                    ..Default::default()
                }),
                position_values: vec![],
            },
        ],
        idempotency_key: "figures:ACC-1:STMT-2".into(),
    };
    let reply = BookEntryReply::decode(
        &send(
            &bus,
            RECORD_ACCOUNT_FIGURES,
            "meridian.v1.RecordAccountFiguresRequest",
            &request,
            None,
        )
        .await
        .unwrap()[..],
    )
    .unwrap();
    assert_eq!(reply.figures.len(), 2);
    assert_eq!(reply.figures[0].last_change, journal("P0", 4, 0));
    assert_eq!(reply.figures[1].last_change, journal("P0", 5, 4));

    let mut unequal = request.clone();
    unequal.idempotency_key.clear();
    unequal.agreements[1].figures.as_mut().unwrap().segment = "securities".into();
    let refused = send(
        &bus,
        RECORD_ACCOUNT_FIGURES,
        "meridian.v1.RecordAccountFiguresRequest",
        &unequal,
        None,
    )
    .await
    .unwrap_err();
    assert!(refused.contains("securities"), "{refused}");
    assert_eq!(code(&refused), None, "no code: the words say what to fix");
}

#[tokio::test(flavor = "multi_thread")]
async fn encumbrances_are_an_attribute_and_free_is_derived_from_them() {
    let (bus, store) = wired();
    open(&bus).await;
    let mut positions = bus.subscribe_every(POSITION_CHANGED);
    let source = StreetRecordRef {
        statement_id: "STMT-2".into(),
        as_of_date: "2026-09-09".into(),
        ..Default::default()
    };
    let pledged = |quantity: &str| Encumbrance {
        kind: EncumbranceKind::Pledged as i32,
        quantity: d(quantity),
        pledgee: "Interactive Brokers".into(),
        held_at: "DTC".into(),
        source_code: "PLED".into(),
        ..Default::default()
    };
    let request = |date: &str, set: Vec<Encumbrance>| RecordEncumbrancesRequest {
        account_id: ACC.into(),
        business_date: date.into(),
        source: Some(source.clone()),
        positions: vec![PositionEncumbrances {
            instrument_id: AAPL.into(),
            side: HoldingSide::Long as i32,
            encumbrances: set,
        }],
        idempotency_key: String::new(),
    };
    let record = |message: RecordEncumbrancesRequest| {
        let bus = bus.clone();
        async move {
            send(
                &bus,
                RECORD_ENCUMBRANCES,
                "meridian.v1.RecordEncumbrancesRequest",
                &message,
                None,
            )
            .await
            .map(|bytes| BookEntryReply::decode(&bytes[..]).unwrap())
        }
    };

    // Before any is recorded, free is the settled quantity.
    let before = store.positions(&everything()).unwrap();
    let aapl = before
        .records
        .iter()
        .find(|held| held.instrument_id == AAPL)
        .unwrap();
    assert_eq!(read(&aapl.free_quantity), "12.5");
    assert_eq!(aapl.free_basis, FreeBasis::Settled as i32);

    let reply = record(request("2026-09-09", vec![pledged("4")]))
        .await
        .unwrap();
    let [held] = reply.positions.as_slice() else {
        panic!("one position changed: {:?}", reply.positions)
    };
    assert_eq!(reply.entry.as_ref().unwrap().kind, "encumbrances-recorded");
    assert_eq!(read(&held.trade_date_quantity), "12.5", "nothing moved");
    assert_eq!(
        read(&held.free_quantity),
        "8.5",
        "settled less what is pledged"
    );
    let [encumbrance] = held.encumbrances.as_slice() else {
        panic!("one encumbrance: {:?}", held.encumbrances)
    };
    assert_eq!(encumbrance.since_date, "2026-09-09");
    assert_eq!(encumbrance.source.as_ref(), Some(&source));
    // Numbered as any change, chained to the account's last position change.
    assert_eq!(held.last_change, journal("P0", 4, 2));
    assert_eq!(encumbrance.set_by, held.last_change);
    let delivered = next(&mut positions).await;
    let event = PositionChangedEvent::decode(&delivered.envelope.payload[..]).unwrap();
    assert_eq!(read(&event.previous_trade_date_quantity), "12.5");

    // Restated the next day: its first date kept; then released.
    let again = record(request("2026-09-10", vec![pledged("4")]))
        .await
        .unwrap();
    assert_eq!(again.positions[0].encumbrances[0].since_date, "2026-09-09");
    let released = record(request("2026-09-11", vec![])).await.unwrap();
    assert!(released.positions[0].encumbrances.is_empty());
    assert_eq!(read(&released.positions[0].free_quantity), "12.5");

    // The street's own kinds, OTHER with no code, and a position the book
    // does not hold are refused naming the field.
    let mut lent = pledged("1");
    lent.kind = EncumbranceKind::Rehypothecated as i32;
    let refused = record(request("2026-09-11", vec![lent])).await.unwrap_err();
    assert!(refused.contains("the street's alone"), "{refused}");
    let mut other = pledged("1");
    other.kind = EncumbranceKind::Other as i32;
    other.source_code.clear();
    let refused = record(request("2026-09-11", vec![other]))
        .await
        .unwrap_err();
    assert!(refused.contains("source_code"), "{refused}");
    let mut elsewhere = request("2026-09-11", vec![pledged("1")]);
    elsewhere.positions[0].instrument_id = "INS-01J8XQ4M7K0000000000MSFT".into();
    let refused = record(elsewhere).await.unwrap_err();
    assert!(refused.contains("break of its own"), "{refused}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_adjustment_resolves_the_break_in_the_same_act() {
    let (bus, _) = wired();
    open(&bus).await;
    let recorded = record_break(&bus, &aapl_break()).await.unwrap();
    let break_id = recorded.breaks[0].break_id.clone();

    let handled = send(
        &bus,
        HANDLE_BREAK,
        "meridian.v1.HandleBreakRequest",
        &HandleBreakRequest {
            account_id: ACC.into(),
            break_id: break_id.clone(),
            confirmed_cause: Some(BreakCause {
                category: BreakCauseCategory::UnbookedTrade as i32,
                item: Some(break_cause::Item::NoneFound(true)),
                note: "a buy placed at the broker".into(),
            }),
            handling: Some(BreakHandling {
                owner_subject: PERSON.into(),
                escalation_level: 2,
                due_date: "2026-09-14".into(),
            }),
            reason: "Confirmed with the desk".into(),
            idempotency_key: String::new(),
        },
        Some(PERSON),
    )
    .await
    .unwrap();
    let handled = BookEntryReply::decode(&handled[..]).unwrap();
    assert_eq!(handled.breaks[0].state, BreakState::Open as i32);
    assert_eq!(
        handled.breaks[0]
            .handling
            .as_ref()
            .unwrap()
            .escalation_level,
        2
    );

    // Before the opening balance's date: refused.
    let mut early = adjustment("2026-09-08", true);
    early.break_ids = vec![break_id.clone()];
    let refused = resolve(&bus, &early, Some(PERSON)).await.unwrap_err();
    assert_eq!(code(&refused), Some(RefusalReason::BeforeOpeningBalance));

    // A line moving a position with lots and no lot: refused.
    let mut unbalanced = adjustment("2026-09-09", false);
    unbalanced.break_ids = vec![break_id.clone()];
    let refused = resolve(&bus, &unbalanced, Some(PERSON)).await.unwrap_err();
    assert_eq!(
        code(&refused),
        Some(RefusalReason::LotsUnbalanced),
        "{refused}"
    );

    // No person: refused.
    let mut request = adjustment("2026-09-09", true);
    request.break_ids = vec![break_id.clone()];
    let refused = resolve(&bus, &request, None).await.unwrap_err();
    assert_eq!(code(&refused), Some(RefusalReason::ActorRequired));

    let reply = resolve(&bus, &request, Some(PERSON)).await.unwrap();
    assert_eq!(reply.entry.as_ref().unwrap().kind, "adjustment");
    let aapl = position(&reply, AAPL);
    assert_eq!(read(&aapl.trade_date_quantity), "15.0");
    assert_eq!(aapl.lots.len(), 2);
    assert_eq!(aapl.last_change, journal("P0", 6, 2));
    let resolved = &reply.breaks[0];
    assert_eq!(resolved.state, BreakState::Resolved as i32);
    assert_eq!(
        resolved.resolution.as_ref().unwrap().entries,
        vec![journal("P0", 6, 2).unwrap()]
    );
    assert_eq!(resolved.last_change, journal("P0", 7, 5));

    // Resolved: no longer handled, updated or resolved.
    let refused = resolve(&bus, &request, Some(PERSON)).await.unwrap_err();
    assert_eq!(code(&refused), Some(RefusalReason::BreakState));
    let mut update = aapl_break();
    update.break_id = break_id;
    let refused = record_break(&bus, &update).await.unwrap_err();
    assert_eq!(code(&refused), Some(RefusalReason::BreakState));
}

/// Contract 31's re-cut (DL 2026-12-06, P31b-5b's stopped items, A): a
/// resolution is its account's writer's, read from its first field. Naming
/// an account that is not the breaks', it reads that account's book, which
/// holds none of them: refused, and the breaks stay open. Naming none, it
/// is refused before any book is read. Either way, nothing is journalled.
#[tokio::test(flavor = "multi_thread")]
async fn a_resolution_naming_another_account_or_none_is_refused_and_its_breaks_stay_open() {
    let (bus, _) = wired();
    open(&bus).await;
    let break_id = record_break(&bus, &aapl_break()).await.unwrap().breaks[0]
        .break_id
        .clone();
    let closing = |account: &str| ResolveBreakRequest {
        account_id: account.into(),
        break_ids: vec![break_id.clone()],
        reason: "custodian error".into(),
        resolution: Some(resolve_break_request::Resolution::Explanation(
            "the custodian reported it on the wrong account".into(),
        )),
        idempotency_key: String::new(),
    };

    let elsewhere = resolve(&bus, &closing("ACC-2"), Some(PERSON))
        .await
        .unwrap_err();
    assert!(
        elsewhere.contains(&format!("account ACC-2 holds no break {break_id}")),
        "{elsewhere}"
    );
    let unnamed = resolve(&bus, &closing(""), Some(PERSON)).await.unwrap_err();
    assert!(
        unnamed.contains("the command names no account"),
        "{unnamed}"
    );

    // Still open: its own account closes it.
    let closed = resolve(&bus, &closing(ACC), Some(PERSON)).await.unwrap();
    assert_eq!(closed.breaks[0].state, BreakState::Closed as i32);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_break_is_closed_with_an_explanation_or_as_cleared_and_nothing_moves() {
    let (bus, _) = wired();
    open(&bus).await;
    let first = record_break(&bus, &aapl_break()).await.unwrap().breaks[0]
        .break_id
        .clone();
    let mut other = aapl_break();
    other.category = BreakCategory::SettledQuantity as i32;
    let second = record_break(&bus, &other).await.unwrap().breaks[0]
        .break_id
        .clone();
    let mut positions = bus.subscribe_every(POSITION_CHANGED);

    let closed = resolve(
        &bus,
        &ResolveBreakRequest {
            account_id: ACC.into(),
            break_ids: vec![first],
            reason: "custodian error".into(),
            resolution: Some(resolve_break_request::Resolution::Explanation(
                "the custodian reported it on the wrong account".into(),
            )),
            idempotency_key: String::new(),
        },
        Some(PERSON),
    )
    .await
    .unwrap();
    assert_eq!(closed.entry.as_ref().unwrap().kind, "break-closed");
    assert_eq!(closed.breaks[0].state, BreakState::Closed as i32);

    let clearing = CloseBreaksAsClearedRequest {
        account_id: ACC.into(),
        break_ids: vec![second],
        cleared_at: Some(StreetRecordRef {
            statement_id: "STMT-3".into(),
            as_of_date: "2026-09-10".into(),
            ..Default::default()
        }),
        reason: "the difference was gone at the next statement".into(),
        idempotency_key: String::new(),
    };
    let topic = "meridian.v1.CloseBreaksAsClearedRequest";
    let refused = send(&bus, CLOSE_BREAKS_AS_CLEARED, topic, &clearing, None)
        .await
        .unwrap_err();
    assert_eq!(code(&refused), Some(RefusalReason::ActorRequired));
    let cleared = BookEntryReply::decode(
        &send(
            &bus,
            CLOSE_BREAKS_AS_CLEARED,
            topic,
            &clearing,
            Some(PERSON),
        )
        .await
        .unwrap()[..],
    )
    .unwrap();
    assert_eq!(cleared.entry.as_ref().unwrap().kind, "break-closed");
    assert_eq!(cleared.entry.as_ref().unwrap().effective_date, "2026-09-10");
    let resolution = cleared.breaks[0].resolution.as_ref().unwrap();
    assert_eq!(
        resolution.cleared_at.as_ref().unwrap().statement_id,
        "STMT-3"
    );
    assert!(quiet(&mut positions).await, "closing moved a position");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reversal_negates_and_the_opening_balance_is_reversed_only_alone() {
    let (bus, store) = wired();
    let opened = open(&bus).await;
    let opening_id = opened.entry.unwrap().entry_id;
    let b1 = record_break(&bus, &aapl_break()).await.unwrap().breaks[0]
        .break_id
        .clone();
    let mut request = adjustment("2026-09-09", true);
    request.break_ids = vec![b1];
    let adjusted = resolve(&bus, &request, Some(PERSON)).await.unwrap();
    let adjustment_id = adjusted.entry.unwrap().entry_id;

    // The opening balance, while the adjustment stands: refused.
    let mut b2 = aapl_break();
    b2.category = BreakCategory::CostOrLots as i32;
    let b2 = record_break(&bus, &b2).await.unwrap().breaks[0]
        .break_id
        .clone();
    let reverse = |entry_id: &str, breaks: Vec<String>| ResolveBreakRequest {
        account_id: ACC.into(),
        break_ids: breaks,
        reason: "reversed".into(),
        resolution: Some(resolve_break_request::Resolution::Reversal(Reversal {
            entry_id: entry_id.into(),
        })),
        idempotency_key: String::new(),
    };
    let refused = resolve(&bus, &reverse(&opening_id, vec![b2.clone()]), Some(PERSON))
        .await
        .unwrap_err();
    assert_eq!(
        code(&refused),
        Some(RefusalReason::LaterEntriesStand),
        "{refused}"
    );

    // The adjustment's reversal relieves the lot it opened.
    let reversed = resolve(&bus, &reverse(&adjustment_id, vec![b2]), Some(PERSON))
        .await
        .unwrap();
    assert_eq!(reversed.entry.as_ref().unwrap().kind, "reversal");
    let aapl = position(&reversed, AAPL);
    assert_eq!(read(&aapl.trade_date_quantity), "12.5");
    assert_eq!(
        aapl.lots.len(),
        1,
        "the reversed lot is closed: {:?}",
        aapl.lots
    );

    // Now the opening balance alone: reversed, the standing one cleared.
    let mut b3 = aapl_break();
    b3.category = BreakCategory::BookOnly as i32;
    let b3 = record_break(&bus, &b3).await.unwrap().breaks[0]
        .break_id
        .clone();
    let cleared = resolve(&bus, &reverse(&opening_id, vec![b3]), Some(PERSON))
        .await
        .unwrap();
    assert!(cleared.attributes.unwrap().opening_balance.is_none());

    // And a new one, naming the reversed.
    let mut again = opening();
    again.idempotency_key = "opening-balance:ACC-1:STMT-1:again".into();
    let refused = send(
        &bus,
        RECORD_OPENING_BALANCE,
        "meridian.v1.RecordOpeningBalanceRequest",
        &again,
        Some(PERSON),
    )
    .await
    .unwrap_err();
    assert!(refused.contains("names it"), "{refused}");
    again.replaces_entry_id = opening_id;
    let replaced = BookEntryReply::decode(
        &send(
            &bus,
            RECORD_OPENING_BALANCE,
            "meridian.v1.RecordOpeningBalanceRequest",
            &again,
            Some(PERSON),
        )
        .await
        .unwrap()[..],
    )
    .unwrap();
    assert_eq!(read(&position(&replaced, AAPL).trade_date_quantity), "12.5");

    // Rebuilt from the journal alone, the same book.
    let before = store.positions(&everything()).unwrap().records;
    store.rebuild().unwrap();
    assert_eq!(store.positions(&everything()).unwrap().records, before);
}

fn everything() -> PositionsRead {
    PositionsRead {
        scope: Scope::Everything,
        account_id: String::new(),
        since: None,
        business_date: String::new(),
        at: None,
        limit: 100,
        cursor: String::new(),
    }
}

// ── W9.10 to W9.14 ──────────────────────────────────────────────────────────

/// A plugin's read, its scope stamped and marked.
async fn read_as_a_plugin<M: Message>(
    bus: &Bus,
    topic: &str,
    payload_type: &str,
    message: &M,
    scope: &[&str],
) -> Result<Vec<u8>, String> {
    let stamp = Stamp {
        acting_for_subject: String::new(),
        account_scope: Some(scope.iter().map(|account| account.to_string()).collect()),
        ..Default::default()
    };
    bus.call_stamped(
        topic,
        payload_type,
        message.encode_to_vec(),
        None,
        None,
        &stamp,
    )
    .await
    .map(|(_, payload)| payload)
    .map_err(|failed| failed.to_string())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_answers_within_the_scope_since_a_watermark_and_by_date() {
    let (bus, _) = wired();
    open(&bus).await;
    let b = record_break(&bus, &aapl_break()).await.unwrap().breaks[0]
        .break_id
        .clone();
    let mut request = adjustment("2026-09-09", true);
    request.break_ids = vec![b];
    resolve(&bus, &request, Some(PERSON)).await.unwrap();
    let topic = "meridian.v1.ListPositionsRequest";
    let list = |request: ListPositionsRequest, scope: &'static [&'static str]| {
        let bus = bus.clone();
        async move {
            read_as_a_plugin(&bus, LIST_POSITIONS, topic, &request, scope)
                .await
                .map(|reply| ListPositionsReply::decode(&reply[..]).unwrap())
        }
    };

    let within = list(ListPositionsRequest::default(), &[ACC]).await.unwrap();
    assert_eq!(within.positions.len(), 2);
    assert_eq!(
        within.watermark.unwrap().partitions[0],
        PartitionSequence {
            partition: "P0".into(),
            sequence: 6,
            epoch: 0,
            generation: 0,
        }
    );
    let none = list(ListPositionsRequest::default(), &[]).await.unwrap();
    assert!(none.positions.is_empty(), "an empty scope reads nothing");
    let outside = list(
        ListPositionsRequest {
            account_id: ACC.into(),
            ..Default::default()
        },
        &["ACC-2"],
    )
    .await
    .unwrap_err();
    assert!(
        outside.contains("not in this plugin's read scope"),
        "{outside}"
    );

    let since = |sequence| Watermark {
        partitions: vec![PartitionSequence {
            partition: "P0".into(),
            sequence,
            epoch: 0,
            generation: 0,
        }],
    };
    let changed = list(
        ListPositionsRequest {
            since: Some(since(3)),
            ..Default::default()
        },
        &[ACC],
    )
    .await
    .unwrap();
    assert_eq!(changed.positions.len(), 1);
    assert_eq!(changed.positions[0].instrument_id, AAPL);

    // As of the opening balance's date, as known at the opening balance.
    let dated = list(
        ListPositionsRequest {
            business_date: "2026-09-08".into(),
            at: Some(since(1)),
            ..Default::default()
        },
        &[ACC],
    )
    .await
    .unwrap();
    let aapl = dated
        .positions
        .iter()
        .find(|held| held.instrument_id == AAPL)
        .unwrap();
    assert_eq!(read(&aapl.trade_date_quantity), "12.5");
    // Known now, still the end of D0: the adjustment is effective after it.
    let dated_now = list(
        ListPositionsRequest {
            business_date: "2026-09-08".into(),
            ..Default::default()
        },
        &[ACC],
    )
    .await
    .unwrap();
    let aapl = dated_now
        .positions
        .iter()
        .find(|held| held.instrument_id == AAPL)
        .unwrap();
    assert_eq!(read(&aapl.trade_date_quantity), "12.5");

    let both = list(
        ListPositionsRequest {
            since: Some(since(3)),
            business_date: "2026-09-08".into(),
            ..Default::default()
        },
        &[ACC],
    )
    .await
    .unwrap_err();
    assert!(both.contains("takes no `since`"), "{both}");
}

#[tokio::test(flavor = "multi_thread")]
async fn attributes_are_set_for_a_person_before_or_after_an_opening_balance() {
    let (bus, _) = wired();
    let set = |code: &str| SetAccountAttributeRequest {
        account_id: "ACC-2".into(),
        attribute: Some(set_account_attribute_request::Attribute::BaseCurrencyCode(
            code.into(),
        )),
        reason: "the fund reports in it".into(),
        idempotency_key: String::new(),
    };
    let reply = send(
        &bus,
        SET_ACCOUNT_ATTRIBUTE,
        "meridian.v1.SetAccountAttributeRequest",
        &set("EUR"),
        Some("local|harness"),
    )
    .await
    .unwrap();
    let reply = AccountAttributeReply::decode(&reply[..]).unwrap();
    assert_eq!(reply.attributes.as_ref().unwrap().base_currency_code, "EUR");
    assert!(reply.attributes.unwrap().opening_balance.is_none());
    assert_eq!(reply.entry.unwrap().kind, "attribute-set");

    let refused = send(
        &bus,
        SET_ACCOUNT_ATTRIBUTE,
        "meridian.v1.SetAccountAttributeRequest",
        &set("eur"),
        Some("local|harness"),
    )
    .await
    .unwrap_err();
    assert!(refused.contains("three capital letters"), "{refused}");
    let refused = send(
        &bus,
        SET_ACCOUNT_ATTRIBUTE,
        "meridian.v1.SetAccountAttributeRequest",
        &set("EUR"),
        None,
    )
    .await
    .unwrap_err();
    assert_eq!(code(&refused), Some(RefusalReason::ActorRequired));

    let listed = read_as_a_plugin(
        &bus,
        LIST_ACCOUNT_ATTRIBUTES,
        "meridian.v1.ListAccountAttributesRequest",
        &ListAccountAttributesRequest::default(),
        &["ACC-2"],
    )
    .await
    .unwrap();
    let listed = ListAccountAttributesReply::decode(&listed[..]).unwrap();
    assert_eq!(listed.attributes.len(), 1);
}

/// Contract v26 (W9.13; ruling 316): a base currency set names its cash
/// instrument, the code resolved before the change is decided and kept on
/// its record; the read answers it.
#[tokio::test(flavor = "multi_thread")]
async fn a_base_currency_set_names_its_cash_instrument() {
    let (bus, _) = wired();
    bus.serve(crate::cash::RESOLVE_IDENTIFIER, |envelope| {
        let asked =
            meridian_domain::v1::ResolveIdentifierRequest::decode(&envelope.payload[..]).unwrap();
        let known = asked.identifiers[0].value == "CHF";
        Ok((
            "meridian.v1.ResolveIdentifierReply".into(),
            meridian_domain::v1::ResolveIdentifierReply {
                found: known,
                instrument_id: if known {
                    "INS-CASHCHF-V26".into()
                } else {
                    String::new()
                },
                ..Default::default()
            }
            .encode_to_vec(),
        ))
    });
    let reply = send(
        &bus,
        SET_ACCOUNT_ATTRIBUTE,
        "meridian.v1.SetAccountAttributeRequest",
        &SetAccountAttributeRequest {
            account_id: "ACC-3".into(),
            attribute: Some(set_account_attribute_request::Attribute::BaseCurrencyCode(
                "CHF".into(),
            )),
            reason: "the fund reports in it".into(),
            idempotency_key: String::new(),
        },
        Some("local|harness"),
    )
    .await
    .unwrap();
    let reply = AccountAttributeReply::decode(&reply[..]).unwrap();
    // The process may already know CHF's instrument; either way the record
    // names the one the book resolved.
    let named = meridian_domain::money::known("CHF").expect("CHF resolved");
    assert_eq!(reply.attributes.unwrap().base_cash_instrument_id, named);
    let listed = read_as_a_plugin(
        &bus,
        LIST_ACCOUNT_ATTRIBUTES,
        "meridian.v1.ListAccountAttributesRequest",
        &ListAccountAttributesRequest::default(),
        &["ACC-3"],
    )
    .await
    .unwrap();
    let listed = ListAccountAttributesReply::decode(&listed[..]).unwrap();
    assert_eq!(listed.attributes[0].base_cash_instrument_id, named);
}

// ── W9.9 ────────────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn a_merged_record_is_followed_its_lots_keeping_their_identifiers() {
    let (bus, store) = wired();
    let store: Arc<dyn Store> = store;
    tokio::spawn(follow_replacements(bus.clone(), store.clone()));
    let placeholder = ZZTP_LOCAL;
    let instrument = ZZTP_KEPT;
    let mut request = opening();
    request.positions[0].instrument_id = placeholder.into();
    let opened = BookEntryReply::decode(
        &send(
            &bus,
            RECORD_OPENING_BALANCE,
            "meridian.v1.RecordOpeningBalanceRequest",
            &request,
            Some(PERSON),
        )
        .await
        .unwrap()[..],
    )
    .unwrap();
    // A record the deployment minted is a record like any other
    // (decisions/030): it enters the opening balance once it is complete.
    let lot_id = position(&opened, placeholder).lots[0].lot_id.clone();
    let mut on_it = aapl_break();
    on_it.subject = Some(record_break_request::Subject::Position(PositionKey {
        instrument_id: placeholder.into(),
        side: HoldingSide::Long as i32,
    }));
    record_break(&bus, &on_it).await.unwrap();
    assert!(store
        .instruments_held()
        .unwrap()
        .contains(&placeholder.to_string()));
    let mut positions = bus.subscribe_every(POSITION_CHANGED);

    bus.publish(
        INSTRUMENT_REPLACED,
        "meridian.v1.InstrumentReplacedEvent",
        InstrumentReplacedEvent {
            replaced_instrument_id: placeholder.into(),
            instrument: Some(InstrumentRecord {
                instrument_id: instrument.into(),
                ..Default::default()
            }),
            replaced_at_ns: 1,
            ..Default::default()
        }
        .encode_to_vec(),
        Some("CORR-REPLACED"),
        None,
    )
    .unwrap();

    let mut seen = Vec::new();
    for _ in 0..2 {
        let delivered = next(&mut positions).await;
        assert_eq!(
            delivered.envelope.meta.as_ref().unwrap().correlation_id,
            "CORR-REPLACED"
        );
        let event = PositionChangedEvent::decode(&delivered.envelope.payload[..]).unwrap();
        assert_eq!(event.entry.as_ref().unwrap().kind, "instrument-merged");
        seen.push(event.position.unwrap());
    }
    let moved = seen
        .iter()
        .find(|held| held.instrument_id == instrument)
        .unwrap();
    assert_eq!(read(&moved.trade_date_quantity), "12.5");
    assert_eq!(moved.lots[0].lot_id, lot_id, "the lot keeps its identifier");
    assert_eq!(read(&moved.lots[0].original_quantity), "12.5");
    let tombstone = seen
        .iter()
        .find(|held| held.instrument_id == placeholder)
        .unwrap();
    assert!(tombstone.removed);

    assert!(!store
        .instruments_held()
        .unwrap()
        .contains(&placeholder.to_string()));
    let read = store.positions(&everything()).unwrap();
    assert!(read
        .records
        .iter()
        .all(|held| held.instrument_id != placeholder));
    let breaks = store
        .breaks(&crate::store::BreaksRead {
            scope: Scope::Everything,
            account_id: String::new(),
            states: vec![],
            since: None,
            limit: 10,
            cursor: String::new(),
        })
        .unwrap();
    assert!(matches!(
        breaks.records[0].subject,
        Some(r#break::Subject::Position(ref key)) if key.instrument_id == instrument
    ));
}

/// The bus drops a replacement a full queue cannot take (at most once); the
/// sweep asks the instrument store what each record held became, and moves
/// what the event would have. A second sweep finds nothing left to move.
#[tokio::test(flavor = "multi_thread")]
async fn a_replacement_the_event_never_brought_is_followed_by_the_sweep() {
    let (bus, store) = wired_alone();
    let store: Arc<dyn Store> = store;
    let merged = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let answering = Arc::clone(&merged);
    bus.serve(RESOLVE_INSTRUMENT, move |envelope| {
        let asked = ResolveInstrumentRequest::decode(&envelope.payload[..]).unwrap();
        let became = match asked.instrument_id.as_str() {
            ZZTP_LOCAL if answering.load(std::sync::atomic::Ordering::SeqCst) => Some(ZZTP_KEPT),
            ZZTP_LOCAL | ZZTP_KEPT | AAPL | USD => Some(asked.instrument_id.as_str()),
            _ => None,
        };
        let instrument = became.map(|id| InstrumentRecord {
            instrument_id: id.into(),
            asset_class: if id == USD {
                AssetClass::Cash as i32
            } else {
                AssetClass::Equity as i32
            },
            currency: "USD".into(),
            version: 1,
            ..Default::default()
        });
        Ok((
            "meridian.v1.ResolveInstrumentReply".into(),
            ResolveInstrumentReply {
                found: instrument.is_some(),
                instrument,
            }
            .encode_to_vec(),
        ))
    });
    let mut request = opening();
    request.positions[0].instrument_id = ZZTP_LOCAL.into();
    send(
        &bus,
        RECORD_OPENING_BALANCE,
        "meridian.v1.RecordOpeningBalanceRequest",
        &request,
        Some(PERSON),
    )
    .await
    .unwrap();
    assert!(store
        .instruments_held()
        .unwrap()
        .contains(&ZZTP_LOCAL.to_string()));

    // Merged at the instrument store; the event announcing it never arrives.
    merged.store(true, std::sync::atomic::Ordering::SeqCst);
    let moved = sweep_replacements(&bus, &store).await.unwrap();

    assert!(
        moved > 0,
        "the sweep moved the account holding the placeholder"
    );
    let held = store.instruments_held().unwrap();
    assert!(!held.contains(&ZZTP_LOCAL.to_string()), "{held:?}");
    assert!(held.contains(&ZZTP_KEPT.to_string()), "{held:?}");
    let positions = store.positions(&everything()).unwrap();
    let kept = positions
        .records
        .iter()
        .find(|position| position.instrument_id == ZZTP_KEPT)
        .expect("the position stands under the record it became");
    assert_eq!(read(&kept.trade_date_quantity), "12.5");
    assert_eq!(sweep_replacements(&bus, &store).await.unwrap(), 0);
}

// ── The sample operations plugin's build: Q12's conflicts, a stated cost, an
// undated pending line ───────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn a_key_names_one_command_and_another_under_it_is_refused() {
    let (bus, store) = wired();
    open(&bus).await;
    let mut other = opening();
    other.reason = "the same key, another command".into();
    let refused = send(
        &bus,
        RECORD_OPENING_BALANCE,
        "meridian.v1.RecordOpeningBalanceRequest",
        &other,
        Some(PERSON),
    )
    .await
    .unwrap_err();
    assert_eq!(
        code(&refused),
        Some(RefusalReason::IdempotencyConflict),
        "{refused}"
    );
    assert_eq!(store.journal(ACC).unwrap().len(), 1);
    // A key is the account's: another account may use the same.
    let mut elsewhere = opening();
    elsewhere.account_id = "ACC-2".into();
    send(
        &bus,
        RECORD_OPENING_BALANCE,
        "meridian.v1.RecordOpeningBalanceRequest",
        &elsewhere,
        Some(PERSON),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_known_cost_moves_by_an_amount_and_is_never_stated_again() {
    // From v9 the book opens no lot of unknown cost (W9.1, W9.7), so every
    // lot a v9 command opens has a cost to change: stated_cost remains for a
    // lot a v8 book recorded without one.
    let (bus, _) = wired();
    let opened = open(&bus).await;
    let lot_id = position(&opened, AAPL).lots[0].lot_id.clone();
    let mut costing = aapl_break();
    costing.category = BreakCategory::CostOrLots as i32;
    let break_id = record_break(&bus, &costing).await.unwrap().breaks[0]
        .break_id
        .clone();
    let state = |lot: &str, cost: basis_adjustment::Cost| ResolveBreakRequest {
        account_id: ACC.into(),
        break_ids: vec![break_id.clone()],
        reason: "the custodian's cost, now reported".into(),
        resolution: Some(resolve_break_request::Resolution::Adjustment(Adjustment {
            effective_date: "2026-09-09".into(),
            basis_adjustments: vec![BasisAdjustment {
                lot_id: lot.into(),
                cost: Some(cost),
                holding_period_start: String::new(),
            }],
            ..Default::default()
        })),
        idempotency_key: String::new(),
    };
    let refused = resolve(
        &bus,
        &state(
            &lot_id,
            basis_adjustment::Cost::StatedCost(usd("2250.00").unwrap()),
        ),
        Some(PERSON),
    )
    .await
    .unwrap_err();
    assert!(refused.contains("is known"), "{refused}");
    let changed = resolve(
        &bus,
        &state(
            &lot_id,
            basis_adjustment::Cost::CostChange(usd("-112.50").unwrap()),
        ),
        Some(PERSON),
    )
    .await
    .unwrap();
    let lot = &position(&changed, AAPL).lots[0];
    assert_eq!(
        read(&lot.terms.as_ref().unwrap().cost.as_ref().unwrap().amount),
        "2137.50"
    );
    assert_eq!(lot.adjusted_by.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_adjustment_opening_a_lot_without_its_cost_or_date_is_refused() {
    let (bus, _) = wired();
    open(&bus).await;
    let break_id = record_break(&bus, &aapl_break()).await.unwrap().breaks[0]
        .break_id
        .clone();
    let mut request = adjustment("2026-09-09", true);
    request.break_ids = vec![break_id];
    if let Some(resolve_break_request::Resolution::Adjustment(adjustment)) =
        request.resolution.as_mut()
    {
        adjustment.lines[0].opens_lot = Some(LotTerms {
            source: LotSource::Adjustment as i32,
            ..Default::default()
        });
    }
    let refused = resolve(&bus, &request, Some(PERSON)).await.unwrap_err();
    assert_eq!(code(&refused), Some(RefusalReason::Incomplete), "{refused}");
    assert_eq!(
        fields(&refused),
        [
            "adjustment.lines[0].opens_lot.cost",
            "adjustment.lines[0].opens_lot.acquired_date",
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pending_line_may_name_no_value_date() {
    let (bus, _) = wired();
    open(&bus).await;
    let break_id = record_break(&bus, &aapl_break()).await.unwrap().breaks[0]
        .break_id
        .clone();
    let mut request = adjustment("2026-09-09", true);
    request.break_ids = vec![break_id];
    if let Some(resolve_break_request::Resolution::Adjustment(adjustment)) =
        request.resolution.as_mut()
    {
        adjustment.lines[0].bucket = SettlementBucket::Pending as i32;
    }
    let reply = resolve(&bus, &request, Some(PERSON)).await.unwrap();
    let aapl = position(&reply, AAPL);
    let [pending] = aapl.pending.as_slice() else {
        panic!("one pending: {:?}", aapl.pending)
    };
    assert_eq!(pending.value_date, "", "date not stated");
    assert_eq!(read(&pending.quantity), "2.5");
    assert_eq!(read(&aapl.settled_quantity), "12.5");
}

/// Contract v18 (decisions/023 as amended): a lot's cost named by its code
/// is resolved to the currency's cash instrument before it is journalled,
/// kept as its own record, and answered naming it; the entry stays as sent.
#[tokio::test(flavor = "multi_thread")]
async fn a_lots_cost_is_answered_naming_its_cash_instrument() {
    let (bus, store) = wired();
    bus.serve(crate::cash::RESOLVE_IDENTIFIER, |envelope| {
        let asked =
            meridian_domain::v1::ResolveIdentifierRequest::decode(&envelope.payload[..]).unwrap();
        let usd = asked.identifiers[0].value == "USD";
        Ok((
            "meridian.v1.ResolveIdentifierReply".into(),
            meridian_domain::v1::ResolveIdentifierReply {
                found: usd,
                instrument_id: if usd { USD.into() } else { String::new() },
                ..Default::default()
            }
            .encode_to_vec(),
        ))
    });
    let reply = open(&bus).await;
    let cost = position(&reply, AAPL).lots[0]
        .terms
        .as_ref()
        .unwrap()
        .cost
        .clone()
        .unwrap();
    assert_eq!(
        (cost.currency_code.as_str(), cost.instrument_id.as_str()),
        ("USD", USD)
    );
    let kept = store.cash_instruments().unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].instrument_id, USD);
}

/// A street-only difference stating one of the custodian's identifiers, by
/// the street row's field (`unresolved_identifiers[n].scheme` / `.value`).
fn stated(position: usize, part: &str, text: &str) -> BreakDifference {
    BreakDifference {
        field: format!("unresolved_identifiers[{position}].{part}"),
        book: None,
        street: Some(BreakValue {
            value: Some(break_value::Value::Text(text.into())),
        }),
    }
}

/// An unrecognized security's break as a reconciliation sends it: no
/// subject, the statement it was seen in, and the identifiers stated.
fn unrecognized_break(
    statement: &str,
    date: &str,
    identifiers: &[(&str, &str)],
) -> RecordBreakRequest {
    RecordBreakRequest {
        account_id: ACC.into(),
        subject: None,
        category: BreakCategory::UnrecognizedSecurity as i32,
        differences: identifiers
            .iter()
            .enumerate()
            .flat_map(|(n, (scheme, value))| {
                [stated(n, "scheme", scheme), stated(n, "value", value)]
            })
            .collect(),
        street: Some(StreetRecordRef {
            statement_id: statement.into(),
            as_of_date: date.into(),
            ..Default::default()
        }),
        business_date: date.into(),
        ..Default::default()
    }
}

/// Contract v24 (W9.3, W9.4): an unrecognized security's break names no
/// position and no figure, only the street record by value with the
/// identifiers it carries; every other category still names its subject.
#[tokio::test(flavor = "multi_thread")]
async fn an_unrecognized_security_is_a_break_naming_only_the_street_record() {
    let (bus, _store) = wired();
    open(&bus).await;
    let thin = unrecognized_break("ST-THIN-1", "2026-09-09", &[("custodian", "ZZQ9")]);
    let first = record_break(&bus, &thin).await.unwrap();
    let [record] = first.breaks.as_slice() else {
        panic!("one break")
    };
    assert!(
        record.subject.is_none(),
        "names no instrument and no figure"
    );
    assert_eq!(record.category, BreakCategory::UnrecognizedSecurity as i32);
    // Without the street record: refused naming it.
    let mut blind = thin.clone();
    blind.street = None;
    let refused = record_break(&bus, &blind).await.unwrap_err();
    assert!(refused.contains("street"), "{refused}");
    // With no identifier stated, only its description, or half of one:
    // refused.
    let mut bare = thin.clone();
    bare.differences = vec![BreakDifference {
        field: "description".into(),
        book: None,
        street: Some(BreakValue {
            value: Some(break_value::Value::Text("ZZQ9 HOLDINGS".into())),
        }),
    }];
    let refused = record_break(&bus, &bare).await.unwrap_err();
    assert!(refused.contains("differences"), "{refused}");
    let mut half = thin.clone();
    half.differences.truncate(1);
    let refused = record_break(&bus, &half).await.unwrap_err();
    assert!(refused.contains("unresolved_identifiers[0]"), "{refused}");
    // With a position named: refused naming `subject`.
    let mut named = thin.clone();
    named.subject = aapl_break().subject;
    let refused = record_break(&bus, &named).await.unwrap_err();
    assert!(refused.contains("subject"), "{refused}");
    // Any other category still names its position or figure.
    let mut other = aapl_break();
    other.subject = None;
    let refused = record_break(&bus, &other).await.unwrap_err();
    assert!(
        refused.contains("a break names a position or a figure"),
        "{refused}"
    );
}

/// The product owner, 2026-10-15: one unknown security keeps one break that
/// ages across statements until resolved, matched on category, account and
/// the identifiers the custodian states (scheme and value, in any order),
/// never the statement; updating by break_id stays.
#[tokio::test(flavor = "multi_thread")]
async fn the_same_unknown_security_on_a_later_statement_updates_the_same_break() {
    let (bus, _store) = wired();
    open(&bus).await;
    let first = unrecognized_break(
        "ST-THIN-1",
        "2026-09-09",
        &[("custodian", "ZZQ9"), ("cusip-like", "99999Z999")],
    );
    let id = record_break(&bus, &first).await.unwrap().breaks[0]
        .break_id
        .clone();
    // A later statement, its identifiers stated in the other order.
    let later = unrecognized_break(
        "ST-THIN-2",
        "2026-09-10",
        &[("cusip-like", "99999Z999"), ("custodian", "ZZQ9")],
    );
    let updated = record_break(&bus, &later).await.unwrap();
    assert_eq!(updated.breaks[0].break_id, id, "the same break, aged");
    assert_eq!(updated.breaks[0].last_seen_date, "2026-09-10");
    assert_eq!(updated.breaks[0].first_seen_date, "2026-09-09");
    // By its break_id as well.
    let mut by_id = unrecognized_break(
        "ST-THIN-3",
        "2026-09-11",
        &[("custodian", "ZZQ9"), ("cusip-like", "99999Z999")],
    );
    by_id.break_id = id.clone();
    let updated = record_break(&bus, &by_id).await.unwrap();
    assert_eq!(updated.breaks[0].break_id, id);
    assert_eq!(updated.breaks[0].last_seen_date, "2026-09-11");
}

/// Contract v25 (W9.3): the identifiers ride in their own field, kept on the
/// break; a v24 plugin's street-only differences still match the same
/// break; and no other category carries them.
#[tokio::test(flavor = "multi_thread")]
async fn an_unrecognized_securitys_identifiers_ride_in_their_own_field() {
    let (bus, _store) = wired();
    open(&bus).await;
    let identifier = |scheme: &str, value: &str| meridian_domain::v1::Identifier {
        scheme: scheme.into(),
        value: value.into(),
        ..Default::default()
    };
    let mut v25 = unrecognized_break("ST-THIN-1", "2026-09-09", &[]);
    v25.differences = vec![BreakDifference {
        field: "description".into(),
        book: None,
        street: Some(BreakValue {
            value: Some(break_value::Value::Text("ZZQ9 HOLDINGS".into())),
        }),
    }];
    v25.unresolved_identifiers = vec![identifier("custodian", "ZZQ9")];
    let first = record_break(&bus, &v25).await.unwrap();
    let record = &first.breaks[0];
    assert_eq!(
        record.unresolved_identifiers,
        vec![identifier("custodian", "ZZQ9")]
    );
    // The same security from a plugin built before v25, by its differences:
    // the same break, its identifiers kept.
    let v24 = unrecognized_break("ST-THIN-2", "2026-09-10", &[("custodian", "ZZQ9")]);
    let later = record_break(&bus, &v24).await.unwrap();
    assert_eq!(later.breaks[0].break_id, record.break_id);
    assert_eq!(later.breaks[0].unresolved_identifiers.len(), 1);
    // Half an identifier is refused by its path; another category carries
    // none.
    let mut half = v25.clone();
    half.unresolved_identifiers = vec![identifier("custodian", "")];
    let refused = record_break(&bus, &half).await.unwrap_err();
    assert!(refused.contains("unresolved_identifiers[0]"), "{refused}");
    let mut other = aapl_break();
    other.unresolved_identifiers = vec![identifier("custodian", "ZZQ9")];
    let refused = record_break(&bus, &other).await.unwrap_err();
    assert!(refused.contains("unresolved_identifiers"), "{refused}");
}

#[tokio::test(flavor = "multi_thread")]
async fn different_identifiers_open_a_new_unrecognized_security_break() {
    let (bus, _store) = wired();
    open(&bus).await;
    let first = unrecognized_break("ST-THIN-1", "2026-09-09", &[("custodian", "ZZQ9")]);
    let id = record_break(&bus, &first).await.unwrap().breaks[0]
        .break_id
        .clone();
    // Another value under the same scheme, on the same statement.
    let other = unrecognized_break("ST-THIN-1", "2026-09-09", &[("custodian", "ZZQ8")]);
    let second = record_break(&bus, &other).await.unwrap().breaks[0]
        .break_id
        .clone();
    assert_ne!(second, id);
    // One more identifier stated is another set, so another break.
    let wider = unrecognized_break(
        "ST-THIN-2",
        "2026-09-10",
        &[("custodian", "ZZQ9"), ("isin-like", "XX0000000000")],
    );
    let third = record_break(&bus, &wider).await.unwrap().breaks[0]
        .break_id
        .clone();
    assert_ne!(third, id);
    assert_ne!(third, second);
}

/// Core's replay benchmark (contract v25, W9.10; item 122: the snapshot
/// interval's default comes from it). Run by hand, never by the gate:
///
///     cargo test -p meridian-bor --lib replay_benchmark -- --ignored --nocapture
///
/// An operations plugin's day as the development deployment's journal held
/// it (2026-10-15: figures and breaks re-recorded every few minutes), entry
/// after entry on one account, and for each length: a full replay from the
/// journal's rows (each entry's body decoded, as the Postgres store reads
/// them), a snapshot's size and the time to write and to read it back, and
/// one entry of tail applied -- with the most memory each held above where
/// it began; and what the book itself holds once the journal's rows are let
/// go, holding every entry's body as v25's did and holding none as v26's
/// store does (W9.10, ruling 165).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "the replay benchmark, never the gate's: make bench runs it"]
async fn replay_benchmark() {
    use crate::book::Book;
    use crate::journal::Entry;
    use crate::snapshot::tests::{Counting, CHECK_EVERY_ACT};
    use std::time::Instant;
    CHECK_EVERY_ACT.store(false, std::sync::atomic::Ordering::Relaxed);
    let (bus, store) = wired();
    open(&bus).await;
    let lengths = [250usize, 500, 1_000, 2_000, 4_000];
    let mut made = 1;
    let figures = |n: usize| RecordAccountFiguresRequest {
        account_id: ACC.into(),
        business_date: format!("2026-09-{:02}", 9 + (n % 20)),
        source: None,
        agreements: vec![AgreementFigures {
            agreement: Some(MarginAgreementRef {
                agreement: Some(margin_agreement_ref::Agreement::StatementSegment(
                    StatementSegmentRef {
                        external_account_id: "SNAP-ACC-1".into(),
                        segment: String::new(),
                        counterparty: "Interactive Brokers".into(),
                    },
                )),
            }),
            figures: Some(StatementFigures {
                net_liquidation: usd(&format!("{}.00", 2_400_000 + n)),
                ..Default::default()
            }),
            position_values: vec![ReportedPositionValue {
                instrument_id: AAPL.into(),
                side: HoldingSide::Long as i32,
                market_value: usd(&format!("{}.50", 3_412 + n)),
                margin_requirement: None,
            }],
        }],
        idempotency_key: format!("figures:{n}"),
    };
    println!(
        "entries | replay ms | replay peak MB | book MB with bodies | book MB without | snapshot KB | encode ms | decode ms | decode peak MB | tail us/entry"
    );
    for length in lengths {
        while made < length {
            if made % 2 == 0 {
                let mut update = aapl_break();
                update.business_date = format!("2026-09-{:02}", 9 + (made % 20));
                record_break(&bus, &update).await.unwrap();
            } else {
                send(
                    &bus,
                    RECORD_ACCOUNT_FIGURES,
                    "meridian.v1.RecordAccountFiguresRequest",
                    &figures(made),
                    None,
                )
                .await
                .unwrap();
            }
            made += 1;
        }
        let journal = store.journal(ACC).unwrap();
        let rows: Vec<(Entry, Vec<u8>)> = journal
            .iter()
            .map(|entry| (entry.clone(), entry.body.to_bytes()))
            .collect();
        drop(journal);
        // A full replay from the rows, as every command did until v25.
        let base = Counting::reset_peak();
        let started = Instant::now();
        let entries: Vec<Entry> = rows
            .iter()
            .map(|(entry, body)| Entry {
                previous_digest: Vec::new(),
                digest: Vec::new(),
                body: crate::journal::Body::from_bytes(body).unwrap(),
                ..entry.clone()
            })
            .collect();
        let book = Book::replay_lean(ACC, "P0", &entries).unwrap();
        let replay = started.elapsed();
        let replay_peak = Counting::peak() - base;
        // What the book holds, every body in it (v25) and none (v26).
        let mut held = book.clone();
        let before_bodies = Counting::held();
        held.hold_bodies(
            entries
                .iter()
                .map(|entry| (entry.entry_id.clone(), entry.body.clone())),
        );
        let bodies_bytes = Counting::held().saturating_sub(before_bodies);
        drop(held);
        drop(entries);
        let lean_base = Counting::held();
        let lean = book.clone();
        let lean_bytes = Counting::held().saturating_sub(lean_base);
        drop(lean);
        // A snapshot written, and read back.
        let started = Instant::now();
        let bytes = crate::snapshot::encode(&book);
        let encode = started.elapsed();
        let base = Counting::reset_peak();
        let started = Instant::now();
        let kept = crate::snapshot::decode(&bytes).unwrap();
        let decode = started.elapsed();
        let decode_peak = Counting::peak() - base;
        assert_eq!(kept, book);
        // One entry of tail.
        let (last, body) = rows.last().unwrap();
        let tail = Entry {
            previous_digest: Vec::new(),
            digest: Vec::new(),
            body: crate::journal::Body::from_bytes(body).unwrap(),
            ..last.clone()
        };
        let before = Book::replay(
            ACC,
            "P0",
            &rows[..rows.len() - 1]
                .iter()
                .map(|(e, _)| e.clone())
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let started = Instant::now();
        let mut resumed = before;
        resumed.apply(&tail, false).unwrap();
        let tail_us = started.elapsed().as_micros();
        println!(
            "{length} | {:.1} | {:.1} | {:.2} | {:.2} | {} | {:.1} | {:.1} | {:.1} | {tail_us}",
            replay.as_secs_f64() * 1e3,
            replay_peak as f64 / 1e6,
            (lean_bytes + bodies_bytes) as f64 / 1e6,
            lean_bytes as f64 / 1e6,
            bytes.len() / 1024,
            encode.as_secs_f64() * 1e3,
            decode.as_secs_f64() * 1e3,
            decode_peak as f64 / 1e6,
        );
    }
    CHECK_EVERY_ACT.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// Step 3a: every entry, whichever path commits it, is told on its
/// partition's tail by the writer, and read back a page at a time.
#[tokio::test(flavor = "multi_thread")]
async fn each_entry_is_told_on_its_partitions_tail_and_read_back() {
    let bus = Arc::new(Bus::single(
        "operations-sample-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000)),
    ));
    let store = Arc::new(MemoryStore::new());
    let writer: Arc<dyn Store> = Arc::new(crate::writer::Writer::new(store.clone(), bus.clone()));
    serve(bus.clone(), writer, bus.clock());
    resolving(&bus);
    let mut tail = bus.subscribe_every("platform.book.internal.changes.*");
    // A follower asking is the interest that has the tail published (step
    // 3b, ruling 1062).
    let interest = meridian_changes::ReadChangesRequest {
        partition: "control".into(),
        after_sequence: i64::MAX as u64,
        page_size: 1,
    };
    bus.call(
        "platform.book.internal.read-changes",
        "meridian.v1.ReadChangesRequest",
        interest.encode_to_vec(),
        None,
        None,
    )
    .await
    .unwrap();
    let reply = open(&bus).await;
    let heard = tail.recv().await.unwrap();
    let page =
        meridian_changes::read_tail(&heard.envelope.payload_type, &heard.envelope.payload).unwrap();
    assert_eq!(page.changes.len(), 1, "one page an entry");
    let change = page.changes[0].clone();
    assert_eq!((change.partition.as_str(), change.epoch), ("P0", 1));
    let entry = crate::journal::Entry::from_change(&change).unwrap();
    assert_eq!(page.after_sequence, entry.first_sequence - 1);
    assert_eq!(entry.entry_id, reply.entry.unwrap().entry_id);
    assert_eq!(change.sequence, entry.last_sequence);
    let asked = meridian_changes::ReadChangesRequest {
        partition: "P0".into(),
        after_sequence: 0,
        page_size: 0,
    };
    let (_, body) = bus
        .call(
            "platform.book.internal.read-changes",
            "meridian.v1.ReadChangesRequest",
            asked.encode_to_vec(),
            None,
            None,
        )
        .await
        .unwrap();
    let page = meridian_changes::ReadChangesReply::decode(body.as_slice()).unwrap();
    assert_eq!(page.changes, vec![change]);
    assert_eq!(page.head, entry.last_sequence);
}

/// Contract v30, stage B: a reader member's books, held over the primary,
/// are each forgotten as the writer's change log names a new entry of the
/// account, so none held is older than what it has applied; and it acts on
/// nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_readers_books_follow_the_change_log_and_it_acts_on_nothing() {
    let bus = Arc::new(Bus::single(
        "operations-sample-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000)),
    ));
    let store = Arc::new(MemoryStore::new());
    let writer: Arc<dyn Store> = Arc::new(crate::writer::Writer::new(store.clone(), bus.clone()));
    serve(bus.clone(), writer, bus.clock());
    resolving(&bus);
    open(&bus).await;
    let reader =
        crate::reader::ReaderStore::new(store.clone(), None, 1 << 20, Arc::new(Default::default));
    let before = reader.book(ACC).unwrap();
    assert_eq!(reader.held().0, 1, "held once read");
    let head = Store::heads(store.as_ref()).unwrap()["P0"].sequence;
    send(
        &bus,
        RECORD_BREAK,
        "meridian.v1.RecordBreakRequest",
        &aapl_break(),
        Some(PERSON),
    )
    .await
    .unwrap();
    // Not yet followed: the book held, as it was.
    assert_eq!(
        reader.book(ACC).unwrap().entries.len(),
        before.entries.len()
    );
    let changes = Store::read_changes(store.as_ref(), "P0", head, meridian_changes::PAGE_MOST)
        .unwrap()
        .changes;
    assert!(!changes.is_empty());
    reader.follow(&changes);
    assert_eq!(reader.held().0, 0, "the account's book forgotten");
    let after = reader.book(ACC).unwrap();
    // One let go forgets it too, though it is not followed.
    assert_eq!(reader.held().0, 1);
    reader.let_go(&changes);
    assert_eq!(reader.held().0, 0, "the account's book forgotten");
    assert!(after.entries.len() > before.entries.len());
    assert_eq!(after.breaks.len(), before.breaks.len() + 1);
    // Every act the writer's.
    assert!(reader.rebuild().is_err());
    assert!(reader.adopt().is_err());
}

/// A partition's books forgotten: those read under it, and one that says
/// none; another partition's stay held.
#[test]
fn a_partitions_books_are_forgotten_with_those_that_say_none() {
    let mut books = crate::writer::Books::default();
    for (account, partition) in [("ACC-A", "P0"), ("ACC-B", "P1"), ("ACC-C", "")] {
        books.put(crate::book::Book::new(account, partition), 1 << 20);
    }
    books.forget_partition("P0");
    assert_eq!(books.held().0, 1);
    assert!(books.get("ACC-B").is_some(), "another partition's, held");
    books.forget_partition("P1");
    assert_eq!(books.held(), (0, 0));
}

/// A book reader's reply carries the position it was answered at (contract
/// v30, stage B; the resilience spec's section 5, approved 2026-11-10): for
/// a read from the books it holds, what it has applied of the writer's
/// change log, never the primary's heads beyond it; for a read the primary
/// answered -- a book not held, or past its wait -- the primary's.
#[tokio::test(flavor = "multi_thread")]
async fn a_book_readers_reply_says_the_position_it_was_answered_at() {
    use meridian_domain::v1::{ListLifecycleEventsReply, ListLifecycleEventsRequest};

    let bus = Arc::new(Bus::single(
        "operations-sample-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000)),
    ));
    let store = Arc::new(MemoryStore::new());
    let writer: Arc<dyn Store> = Arc::new(crate::writer::Writer::new(store.clone(), bus.clone()));
    serve(bus.clone(), writer, bus.clock());
    resolving(&bus);
    open(&bus).await;
    let applied_to = Store::heads(store.as_ref()).unwrap();
    let partition = applied_to
        .keys()
        .find(|p| p.as_str() != crate::store::CONTROL_PARTITION)
        .unwrap()
        .clone();
    send(
        &bus,
        RECORD_BREAK,
        "meridian.v1.RecordBreakRequest",
        &aapl_break(),
        Some(PERSON),
    )
    .await
    .unwrap();
    let ahead = Store::heads(store.as_ref()).unwrap()[&partition].sequence;
    assert!(
        ahead > applied_to[&partition].sequence,
        "the writer committed past what the reader applied"
    );

    // The reader: the book's reads alone, on its own bus, applied to before
    // the break.
    let reading_bus = Arc::new(Bus::single(
        "operations-sample-1",
        Arc::new(MemoryBackend::new()),
        bus.clock(),
    ));
    reading_bus.serve_only(meridian_bus::read_after::is_read);
    let applied = applied_to.clone();
    let reader: Arc<dyn Store> = Arc::new(crate::reader::ReaderStore::new(
        store.clone(),
        None,
        1 << 20,
        Arc::new(move || applied.clone()),
    ));
    serve(reading_bus.clone(), reader, bus.clock());
    let primary = store.clone();
    reading_bus
        .reads_after()
        .keep_primary(crate::writer::DOMAIN, crate::writer::position(primary));
    reading_bus
        .reads_after()
        .set_bound(std::time::Duration::from_millis(50));
    let events = |read_after: Option<u64>| {
        let reading_bus = reading_bus.clone();
        let partition = partition.clone();
        async move {
            let stamp = Stamp {
                read_after: read_after.map(|sequence| meridian_pb::v1::Watermark {
                    partitions: vec![meridian_pb::v1::PartitionSequence {
                        partition: partition.clone(),
                        sequence,
                        epoch: 0,
                        generation: 0,
                    }],
                }),
                ..Default::default()
            };
            let (_, reply) = reading_bus
                .call_stamped(
                    LIST_LIFECYCLE_EVENTS,
                    "meridian.v1.ListLifecycleEventsRequest",
                    ListLifecycleEventsRequest {
                        account_id: ACC.into(),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                    None,
                    None,
                    &stamp,
                )
                .await
                .unwrap();
            let reply = ListLifecycleEventsReply::decode(&reply[..]).unwrap();
            reply
                .watermark
                .unwrap()
                .partitions
                .iter()
                .find(|p| p.partition == partition)
                .map(|p| p.sequence)
                .unwrap()
        }
    };
    // A book it does not hold yet: loaded from the primary, so the primary's,
    // though it did not wait (a session's next read never behind it).
    assert_eq!(events(None).await, ahead);
    // From the books it holds: its own applied position.
    assert_eq!(events(None).await, applied_to[&partition].sequence);
    // Naming the writer's head, past its wait: from the primary, the
    // primary's.
    assert_eq!(events(Some(ahead)).await, ahead);
}

/// A plugin shard's epoch fence on the in-memory book (step 3d, checkpoint
/// 5, item 32): a command stamped lower than the shard's held is refused
/// FAILED_PRECONDITION's REFUSAL_REASON_SHARD_FENCED and journals nothing;
/// equal passes; higher raises; a raise the lake's control writer asks is
/// seen by the next command.
/// Review c5a3 M2 (ruled 2026-11-16): a book writer serves at once as it
/// starts; while its start-up raise of its shard fences runs, it holds back
/// only commands stamped with a shard's epoch, UNAVAILABLE, "ask again",
/// and serves them once the raise has ended.
#[tokio::test(flavor = "multi_thread")]
async fn a_starting_book_holds_back_only_shard_stamped_commands() {
    let store = Arc::new(MemoryStore::new());
    let writer = crate::writer::Writer::new(
        store.clone(),
        Arc::new(Bus::single(
            "operations-sample-1",
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000)),
        )),
    );
    let held = writer.stamped_held();
    held.hold();
    let writer: Arc<dyn Store> = Arc::new(writer);
    let pod = |epoch: u64| {
        let bus = Arc::new(Bus::single(
            "operations-sample-1",
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000)),
        ));
        serve(bus.clone(), writer.clone(), bus.clock());
        resolving(&bus);
        if epoch > 0 {
            bus.stamp_shard(0, epoch).unwrap();
        }
        bus
    };
    let (stamped, plain) = (pod(1), pod(0));
    let send_opening = |bus: Arc<Bus>, account: &'static str| {
        let request = RecordOpeningBalanceRequest {
            account_id: account.into(),
            idempotency_key: format!("open-{account}"),
            ..opening()
        };
        async move {
            send(
                &bus,
                RECORD_OPENING_BALANCE,
                "meridian.v1.RecordOpeningBalanceRequest",
                &request,
                Some(PERSON),
            )
            .await
        }
    };
    let refused = send_opening(Arc::clone(&stamped), "ACC-H1")
        .await
        .unwrap_err();
    assert!(refused.contains("ask again"), "{refused}");
    send_opening(Arc::clone(&plain), "ACC-H2").await.unwrap();
    held.serve();
    send_opening(Arc::clone(&stamped), "ACC-H1").await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_under_a_lower_shard_epoch_is_refused_on_the_memory_book() {
    let store = Arc::new(MemoryStore::new());
    let pod = |epoch: u64| {
        let bus = Arc::new(Bus::single(
            "operations-sample-1",
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000)),
        ));
        serve(bus.clone(), store.clone(), bus.clock());
        resolving(&bus);
        bus.stamp_shard(0, epoch).unwrap();
        bus
    };
    let (one, two, three) = (pod(1), pod(2), pod(3));
    let opening_of = |account: &str| RecordOpeningBalanceRequest {
        account_id: account.into(),
        idempotency_key: format!("open-{account}"),
        ..opening()
    };
    let send_opening = |bus: Arc<Bus>, account: &'static str| {
        let request = opening_of(account);
        async move {
            send(
                &bus,
                RECORD_OPENING_BALANCE,
                "meridian.v1.RecordOpeningBalanceRequest",
                &request,
                Some(PERSON),
            )
            .await
        }
    };
    send_opening(Arc::clone(&one), "ACC-S1").await.unwrap();
    send_opening(Arc::clone(&three), "ACC-S3").await.unwrap();
    let refused = send_opening(Arc::clone(&two), "ACC-S2").await.unwrap_err();
    assert_eq!(
        code(&refused),
        Some(RefusalReason::ShardFenced),
        "{refused}"
    );
    assert!(refused.contains(meridian_changes::shard_fence::WORDS));
    assert!(store.journal("ACC-S2").unwrap().is_empty());
    assert_eq!(store.raise_shard("operations-sample-1", 0, 4).unwrap(), 4);
    let refused = send_opening(Arc::clone(&three), "ACC-S4")
        .await
        .unwrap_err();
    assert_eq!(
        code(&refused),
        Some(RefusalReason::ShardFenced),
        "{refused}"
    );
}

// ── M8 3.2: a key's scope is (account, sender, key), the actor compared ─────

const PERSON_2: &str = "https://directory.example.org|9931";

/// A command for a person through a client of theirs.
async fn send_through<M: Message>(
    bus: &Bus,
    topic: &str,
    payload_type: &str,
    message: &M,
    person: &str,
    client: &str,
) -> Result<Vec<u8>, String> {
    let stamp = Stamp {
        acting_for_subject: person.to_string(),
        acting_through_delegation: format!("DLG-{client}"),
        acting_through_client: client.to_string(),
        ..Default::default()
    };
    bus.call_stamped(
        topic,
        payload_type,
        message.encode_to_vec(),
        None,
        None,
        &stamp,
    )
    .await
    .map(|(_, payload)| payload)
    .map_err(|failed| match failed {
        meridian_bus::BusError::HandlerFailed { detail, .. } => detail,
        other => other.to_string(),
    })
}

/// The opening balance acted on the store directly as `sender` sends it
/// under `message_id`, for `PERSON`: what it answered, and whether it was
/// decided (not answered as a repeat).
fn open_as(store: &MemoryStore, sender: &str, message_id: &str) -> (Result<Vec<u8>, String>, bool) {
    let request = opening();
    let ctx = crate::decide::Context {
        instance_id: sender.into(),
        acting_for: PERSON.into(),
        message_id: message_id.into(),
        received_at_ns: 1_757_462_400_000_000_000,
        records: [(AAPL, false, "USD"), (USD, true, "USD")]
            .into_iter()
            .map(|(id, cash, code)| {
                let says = crate::decide::RecordSays {
                    asset_class: true,
                    currency: true,
                    cash,
                    code: code.into(),
                    ..Default::default()
                };
                (id.to_string(), says)
            })
            .collect(),
        ..Default::default()
    };
    let mut decided = false;
    let acted = store.act_stamped(
        ACC,
        message_id,
        &request.idempotency_key,
        &request.encode_to_vec(),
        &crate::store::Caller::of(&ctx),
        None,
        &mut |book, head| {
            decided = true;
            let made = crate::decide::opening_balance(book, head, &ctx, &request)?;
            Ok(crate::service::decided(made, sender.as_bytes().to_vec()))
        },
    );
    let answered = match acted {
        Ok(crate::store::Acted::Duplicate(reply)) => Ok(reply),
        Ok(crate::store::Acted::Committed(made)) => Ok(made.reply.clone()),
        Err(refused) => Err(refused.on_the_bus()),
    };
    (answered, decided)
}

/// T3, T4: another sender's act under the same key, or the same message
/// identifier, on the same account is its own act, decided as if the
/// first's were not there: it never sees the first's reply. The same sender
/// again is answered as the first was.
#[test]
fn the_same_key_or_message_from_another_sender_is_its_own_act() {
    let store = MemoryStore::new();
    let (first, _) = open_as(&store, "operations-sample-1", "MSG-1");
    assert_eq!(first, Ok(b"operations-sample-1".to_vec()));
    let (again, decided) = open_as(&store, "operations-sample-1", "MSG-2");
    assert_eq!(
        (again, decided),
        (first.clone(), false),
        "the same sender: a repeat"
    );
    for message_id in ["MSG-3", "MSG-1"] {
        let (other, decided) = open_as(&store, "operations-sample-2", message_id);
        assert!(
            decided,
            "{message_id}: decided as the second sender's own act"
        );
        let refused = other.expect_err("the account's opening balance is recorded");
        assert_eq!(
            code(&refused),
            Some(RefusalReason::OpeningBalanceRecorded),
            "{refused}"
        );
    }
    assert_eq!(store.journal(ACC).unwrap().len(), 1);
}

/// T5: the same key and request from another actor under one sender is
/// refused, saying the actor differed, with no reply and no actor shown;
/// the same actor through another client is answered as the first was.
#[tokio::test(flavor = "multi_thread")]
async fn the_same_key_from_another_actor_is_refused_and_from_another_client_answered() {
    let (bus, store) = wired();
    let first = send_through(
        &bus,
        RECORD_OPENING_BALANCE,
        "meridian.v1.RecordOpeningBalanceRequest",
        &opening(),
        PERSON,
        "desk-app",
    )
    .await
    .unwrap();
    let again = send_through(
        &bus,
        RECORD_OPENING_BALANCE,
        "meridian.v1.RecordOpeningBalanceRequest",
        &opening(),
        PERSON,
        "another-app",
    )
    .await
    .unwrap();
    assert_eq!(
        again, first,
        "the same actor, another client: already recorded"
    );
    let refused = send(
        &bus,
        RECORD_OPENING_BALANCE,
        "meridian.v1.RecordOpeningBalanceRequest",
        &opening(),
        Some(PERSON_2),
    )
    .await
    .unwrap_err();
    assert_eq!(
        code(&refused),
        Some(RefusalReason::IdempotencyConflict),
        "{refused}"
    );
    let facts = meridian_bus::refusal_facts(&refused).expect("the conflict's facts");
    assert_eq!(
        facts.kind,
        Some(meridian_pb::v1::refusal_facts::Kind::IdempotencyConflict(
            meridian_pb::v1::IdempotencyConflictFacts {
                request_differs: false,
                actor_differs: true,
            }
        )),
        "{refused}"
    );
    assert!(!refused.contains(PERSON), "no actor shown: {refused}");
    assert_eq!(store.journal(ACC).unwrap().len(), 1);
}

/// T3, T27 (M8 3.6): a key of the book's own shapes is refused from a
/// caller, `control-record:` included.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_of_the_books_own_shape_is_refused_from_a_caller() {
    let (bus, store) = wired();
    for key in [
        "control-record:owner:p0",
        "booking-post:BKG-1",
        "account-move:ACC-1:x",
        "backfill:waits-for-compliance:ACC-1",
    ] {
        let mut keyed = opening();
        keyed.idempotency_key = key.into();
        let refused = send(
            &bus,
            RECORD_OPENING_BALANCE,
            "meridian.v1.RecordOpeningBalanceRequest",
            &keyed,
            Some(PERSON),
        )
        .await
        .expect_err(key);
        assert!(refused.contains("idempotency_key"), "{key}: {refused}");
    }
    assert!(store.journal(ACC).unwrap().is_empty());
}

/// M8 3.6 (part 1's reading, accepted): the book's own acts are kept under
/// the sender `book`, so no caller sends as it: a command whose verified
/// sender is `book` is refused before anything is decided, and nothing is
/// kept under the book's sender for it.
#[tokio::test(flavor = "multi_thread")]
async fn no_caller_sends_as_the_books_own_sender() {
    let bus = Arc::new(Bus::single(
        crate::store::BOOK_SENDER,
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000)),
    ));
    let store = Arc::new(MemoryStore::new());
    serve(bus.clone(), store.clone(), bus.clock());
    resolving(&bus);
    let refused = send(
        &bus,
        RECORD_OPENING_BALANCE,
        "meridian.v1.RecordOpeningBalanceRequest",
        &opening(),
        Some(PERSON),
    )
    .await
    .expect_err("a caller sending as the book");
    assert!(refused.contains("publisher_instance_id"), "{refused}");
    assert!(refused.contains("`book`"), "{refused}");
    assert!(store.journal(ACC).unwrap().is_empty());
}

/// M2 section 5 rule 5's bound (P-7 (b)): the writer's book held at its
/// head answers from memory only within one lease duration of its
/// database's last confirmation, a commit of its seat counted from its send.
/// A raise elsewhere and the new owner's act, then the bound passing: the
/// book is the record's, where the held one answered without limit.
#[tokio::test(flavor = "multi_thread")]
async fn a_deposed_writers_held_book_answers_only_within_a_lease_duration_of_its_last_commit() {
    let clocked = || {
        Arc::new(Bus::single(
            "operations-sample-1",
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000)),
        ))
    };
    let store = Arc::new(MemoryStore::new());
    let bus = clocked();
    let writer = Arc::new(crate::writer::Writer::new(store.clone(), bus.clone()));
    let held = meridian_changes::token::Token {
        generation: 1,
        epoch: 5,
    };
    let head = Arc::new(std::sync::Mutex::new(held));
    let clock = Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000));
    writer.held_to(Arc::new(meridian_changes::held::Seat::one(
        meridian_changes::held::Bound::new(
            clock.clone() as Arc<dyn meridian_clock::Clock>,
            std::time::Duration::from_secs(6),
            move || held,
            {
                let head = head.clone();
                move |held| {
                    Ok(meridian_changes::held::Shown::of(
                        *head.lock().unwrap(),
                        held,
                    ))
                }
            },
        ),
    )));
    serve(bus.clone(), writer.clone() as Arc<dyn Store>, bus.clock());
    resolving(&bus);
    open(&bus).await;
    let before = Store::book(writer.as_ref(), ACC).unwrap();

    // Another takes the seat, raises the head and acts; this writer heard
    // of none of it.
    *head.lock().unwrap() = meridian_changes::token::Token {
        generation: 1,
        epoch: 9,
    };
    let other = clocked();
    serve(other.clone(), store.clone(), other.clock());
    resolving(&other);
    send(
        &other,
        RECORD_BREAK,
        "meridian.v1.RecordBreakRequest",
        &aapl_break(),
        Some(PERSON),
    )
    .await
    .unwrap();
    clock.advance(6_000_000_000 - 1);
    assert_eq!(
        Store::book(writer.as_ref(), ACC).unwrap().entries.len(),
        before.entries.len(),
        "within one lease duration of its commit's send: held, M2 6.3's limit"
    );
    clock.advance(1);
    let after = Store::book(writer.as_ref(), ACC).unwrap();
    assert_eq!(
        after.breaks.len(),
        before.breaks.len() + 1,
        "past it, its head raised: the record's book, with the new owner's act"
    );
}

/// review-b2-part1 F2: a book read past the bound makes its head read with
/// the books' lock released, so another book read meanwhile goes on -- to
/// the record, as one head read is already under way -- and never waits
/// behind it.
#[tokio::test(flavor = "multi_thread")]
async fn a_head_read_past_the_bound_never_holds_another_book_read_back() {
    let bus = Arc::new(Bus::single(
        "operations-sample-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000)),
    ));
    let store = Arc::new(MemoryStore::new());
    let writer = Arc::new(crate::writer::Writer::new(store, bus.clone()));
    let held = meridian_changes::token::Token {
        generation: 1,
        epoch: 5,
    };
    // The head read past the bound says it is under way, then waits to be
    // let go.
    let (under_way, reading) = std::sync::mpsc::channel::<()>();
    let (let_go, waiting) = std::sync::mpsc::channel::<()>();
    let waiting = std::sync::Mutex::new(waiting);
    let clock = Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000));
    writer.held_to(Arc::new(meridian_changes::held::Seat::one(
        meridian_changes::held::Bound::new(
            clock.clone() as Arc<dyn meridian_clock::Clock>,
            std::time::Duration::from_secs(6),
            move || held,
            move |_| {
                let _ = under_way.send(());
                let _ = waiting.lock().unwrap().recv();
                Ok(meridian_changes::held::Shown::Held)
            },
        ),
    )));
    serve(bus.clone(), writer.clone() as Arc<dyn Store>, bus.clock());
    resolving(&bus);
    open(&bus).await;
    clock.advance(6_000_000_000);
    let first = {
        let writer = writer.clone();
        std::thread::spawn(move || Store::book(writer.as_ref(), ACC).map(|_| ()))
    };
    reading
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("the first read's head read is under way");
    let (answered, answer) = std::sync::mpsc::channel();
    {
        let writer = writer.clone();
        std::thread::spawn(move || {
            let _ = answered.send(Store::book(writer.as_ref(), ACC).map(|_| ()));
        });
    }
    let second = answer.recv_timeout(std::time::Duration::from_secs(2));
    let_go.send(()).unwrap();
    first.join().unwrap().unwrap();
    assert!(
        matches!(second, Ok(Ok(()))),
        "the second read answered from the record while the head read was under way: {second:?}"
    );
}

/// A book writer held to a seat over one database on `clock`: the token
/// held, and every head read counted and silent.
fn held_silently(
    writer: &crate::writer::Writer,
    clock: Arc<meridian_clock::ManualClock>,
    held: impl Fn() -> meridian_changes::token::Token + Send + Sync + 'static,
) -> Arc<std::sync::atomic::AtomicU64> {
    let reads = Arc::new(std::sync::atomic::AtomicU64::new(0));
    writer.held_to(Arc::new(meridian_changes::held::Seat::one(
        meridian_changes::held::Bound::new(
            clock as Arc<dyn meridian_clock::Clock>,
            std::time::Duration::from_secs(6),
            held,
            {
                let reads = reads.clone();
                move |_| {
                    reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Err("the database does not answer".to_string())
                }
            },
        ),
    )));
    reads
}

const HELD_TOKEN: meridian_changes::token::Token = meridian_changes::token::Token {
    generation: 1,
    epoch: 5,
};

/// review-b2-part1 F11: an act committed confirms. With the database's head
/// silent, the book held after it is answered from memory within one lease
/// duration of the act's send, with no head read.
#[tokio::test(flavor = "multi_thread")]
async fn an_act_committed_confirms_the_held_book_with_the_database_silent() {
    let bus = Arc::new(Bus::single(
        "operations-sample-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000)),
    ));
    let writer = Arc::new(crate::writer::Writer::new(
        Arc::new(MemoryStore::new()),
        bus.clone(),
    ));
    let clock = Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000));
    let reads = held_silently(&writer, clock.clone(), || HELD_TOKEN);
    serve(bus.clone(), writer.clone() as Arc<dyn Store>, bus.clock());
    resolving(&bus);
    open(&bus).await;
    assert_eq!(writer.held().0, 1, "held");
    clock.advance(6_000_000_000 - 1);
    Store::book(writer.as_ref(), ACC).unwrap();
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
}

/// review-b2-part1 F11: the window is counted from the act's send, taken
/// before it goes. Here the commit takes four seconds (the store under the
/// writer stamps its own send four seconds on); two seconds after it, six
/// from the send, the held book is the record's, after a head read.
#[tokio::test(flavor = "multi_thread")]
async fn the_window_runs_from_the_acts_send_not_its_commit() {
    let bus = Arc::new(Bus::single(
        "operations-sample-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000)),
    ));
    let clock = Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000));
    // The store under it: a writer whose own send moves the clock on four
    // seconds, once -- the commit's time, after the outer send.
    let under = Arc::new(crate::writer::Writer::new(
        Arc::new(MemoryStore::new()),
        bus.clone(),
    ));
    let slow = Arc::new(std::sync::atomic::AtomicBool::new(false));
    held_silently(&under, clock.clone(), {
        let (clock, slow) = (clock.clone(), slow.clone());
        move || {
            if slow.swap(false, std::sync::atomic::Ordering::SeqCst) {
                clock.advance(4_000_000_000);
            }
            HELD_TOKEN
        }
    });
    let writer = Arc::new(crate::writer::Writer::new(under, bus.clone()));
    let reads = held_silently(&writer, clock.clone(), || HELD_TOKEN);
    serve(bus.clone(), writer.clone() as Arc<dyn Store>, bus.clock());
    resolving(&bus);
    slow.store(true, std::sync::atomic::Ordering::SeqCst);
    open(&bus).await;
    assert!(
        !slow.load(std::sync::atomic::Ordering::SeqCst),
        "the commit took its time"
    );
    clock.advance(2_000_000_000);
    Store::book(writer.as_ref(), ACC).unwrap();
    assert_eq!(
        reads.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "six seconds from the send: the head read, then the record"
    );
}

/// review-b2-part1 F3: a head showing a higher token past the bound drops
/// every book the writer holds, not only the one read: another holds the
/// seat. The book read is held again from the record.
#[tokio::test(flavor = "multi_thread")]
async fn a_head_raised_past_the_bound_drops_every_book_held() {
    let bus = Arc::new(Bus::single(
        "operations-sample-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000)),
    ));
    let writer = Arc::new(crate::writer::Writer::new(
        Arc::new(MemoryStore::new()),
        bus.clone(),
    ));
    let clock = Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000));
    writer.held_to(Arc::new(meridian_changes::held::Seat::one(
        meridian_changes::held::Bound::new(
            clock.clone() as Arc<dyn meridian_clock::Clock>,
            std::time::Duration::from_secs(6),
            || HELD_TOKEN,
            |_| Ok(meridian_changes::held::Shown::Higher),
        ),
    )));
    serve(bus.clone(), writer.clone() as Arc<dyn Store>, bus.clock());
    resolving(&bus);
    open(&bus).await;
    Store::book(writer.as_ref(), "ACC-2").unwrap();
    assert_eq!(writer.held().0, 2, "both held");
    clock.advance(6_000_000_000);
    Store::book(writer.as_ref(), ACC).unwrap();
    assert_eq!(writer.held().0, 1, "ACC-2 dropped with it; ACC held again");
}
