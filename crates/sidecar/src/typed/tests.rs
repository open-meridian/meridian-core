//! The typed operations through the sidecar, against an in-memory bus with a
//! stand-in for each component that answers: the street store records, the
//! conductor holds the plugin's links.

use std::sync::{Arc, Mutex};

use ed25519_dalek::{Signer as _, SigningKey};
use meridian_bus::{Bus, MemoryBackend};
use meridian_domain::exact::Exact;
use meridian_domain::v1::{
    AccountRecord, AccountState, Accounts, ExternalAccountLink, ExternalAccountsEvent,
    LinkExternalAccountRequest, MissingInstrumentDetectedEvent, PluginConfiguration,
    PluginConfigurationChangedEvent, RecordHoldingReply, RecordHoldingRequest, SyncState,
    SyncStatusEvent,
};
use meridian_pb::plugin::v1::plugin_operations_server::PluginOperations;
use meridian_pb::plugin::v1::{
    AssetClass, Decimal, ExternalAccount, HoldingSide, Identifier, LinkExternalAccountParams,
    ListAccountsParams, Money, RecordHoldingParams, RecordHoldingsStatementParams,
    ReportExternalAccountsParams, ReportMissingInstrumentParams, ReportSyncStatusParams,
};
use meridian_pb::v1::sidecar_service_server::SidecarService;
use meridian_pb::v1::{
    AccessLevel, CallerAssertion, CallerClaims, InterfaceDeclaration, PageDeclaration, Refusal,
    RefusalReason, RegisterRequest,
};
use prost::Message;
use tonic::{Code, Request};

use crate::front_door::Verifier;
use crate::grants::Contract;
use crate::service::{Identity, Sidecar};

const RECORD_HOLDING: &str = "platform.street.command.record-holding";
const INSTRUMENT_MISSING: &str = "platform.reference.event.missing-instrument-detected";

fn contract() -> Contract {
    Contract::parse(
        "topic\tkind\tpublisher\tsubscriber\n\
         platform.street.command.record-holding\tcommand\tcustody\tstreet\n\
         platform.reference.event.missing-instrument-detected\tevent\tcustody\tinstrument\n\
         platform.custody.*.event.sync-status-reported\tevent\tcustody\tdashboard\n\
         platform.custody.*.event.external-accounts-reported\tevent\tcustody\tdashboard\n\
         platform.config.query.read-plugin-configuration\tquery\tsidecar\tconductor\n\
         platform.street.command.record-holdings-statement\tcommand\tcustody\tstreet\n\
         platform.config.command.link-external-account\tcommand\tcustody\tconductor\n\
         platform.config.query.list-accounts\tquery\tcustody\tconductor\n\
         platform.reference.query.resolve-identifier\tquery\tcustody\tinstrument\n\
         platform.street.query.list-custodial-positions\tquery\toperations\tstreet\n\
         platform.street.query.list-statements\tquery\toperations\tstreet\n\
         platform.lake.query.query-lake\tquery\toperations\tlake\n",
        "name\tkind\ncustody\trole\noperations\trole\nstreet\tcomponent\nsidecar\tcomponent\n\
         conductor\tcomponent\ninstrument\tcomponent\nlake\tcomponent\n",
    )
    .unwrap()
}

/// A registered sidecar for `snaptrade-1` on its own bus, a conductor that
/// links `ext-1` to `ACC-1` and `ext-out` to `ACC-OUT`, with ACC-1 and ACC-3
/// in the plugin's write scope, and a street store that keeps what it records.
async fn registered(roles: &[&str]) -> (Sidecar, Arc<Bus>, Arc<Mutex<Vec<RecordHoldingRequest>>>) {
    registered_with(roles, None).await
}

async fn registered_with(
    roles: &[&str],
    verifier: Option<Arc<Verifier>>,
) -> (Sidecar, Arc<Bus>, Arc<Mutex<Vec<RecordHoldingRequest>>>) {
    registered_at(roles, verifier, "v31").await
}

/// As `registered_with`, by a plugin built against `version`.
async fn registered_at(
    roles: &[&str],
    verifier: Option<Arc<Verifier>>,
    version: &str,
) -> (Sidecar, Arc<Bus>, Arc<Mutex<Vec<RecordHoldingRequest>>>) {
    let bus = Arc::new(Bus::single(
        "snaptrade-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let keeping = Arc::clone(&recorded);
    bus.serve(RECORD_HOLDING, move |envelope| {
        let row = RecordHoldingRequest::decode(&envelope.payload[..]).map_err(|e| e.to_string())?;
        keeping.lock().unwrap().push(row);
        Ok((
            "meridian.v1.RecordHoldingReply".into(),
            RecordHoldingReply {
                holding_id: "H-1".into(),
                resolved: true,
            }
            .encode_to_vec(),
        ))
    });
    bus.serve(crate::configuration::PLUGIN_CONFIGURATION, |_| {
        Ok((
            "meridian.v1.PluginConfiguration".into(),
            PluginConfiguration {
                plugin_instance_id: "snaptrade-1".into(),
                links: vec![
                    ExternalAccountLink {
                        plugin_instance_id: "snaptrade-1".into(),
                        external_account_id: "ext-1".into(),
                        account_id: "ACC-1".into(),
                    },
                    // Linked, and nobody may write it through this plugin.
                    ExternalAccountLink {
                        plugin_instance_id: "snaptrade-1".into(),
                        external_account_id: "ext-out".into(),
                        account_id: "ACC-OUT".into(),
                    },
                    // Another plugin's link to the same external name, which
                    // must not be this one's.
                    ExternalAccountLink {
                        plugin_instance_id: "other-1".into(),
                        external_account_id: "ext-2".into(),
                        account_id: "ACC-9".into(),
                    },
                ],
                read_account_ids: vec!["ACC-1".into(), "ACC-3".into(), "ACC-R".into()],
                write_account_ids: vec!["ACC-1".into(), "ACC-3".into()],
                ..Default::default()
            }
            .encode_to_vec(),
        ))
    });
    let roles = roles.iter().map(|r| r.to_string()).collect();
    let mut sidecar = Sidecar::under(
        &contract(),
        Arc::clone(&bus),
        "DEP-test",
        Identity::new("snaptrade-1", roles),
    );
    if let Some(verifier) = verifier {
        sidecar = sidecar.with_verifier(verifier);
    }
    let reply = sidecar
        .register(Request::new(RegisterRequest {
            schema_version: version.into(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(reply.admitted, "{}", reply.refusal_reason);
    (sidecar, bus, recorded)
}

/// The next delivery, or a failure rather than a wait that never ends: a
/// message that was not sent is the thing these tests exist to notice.
async fn delivered(listening: &mut meridian_bus::Subscription) -> meridian_bus::Delivery {
    tokio::time::timeout(std::time::Duration::from_secs(2), listening.recv())
        .await
        .expect("nothing was delivered within two seconds")
        .expect("the subscription closed")
}

/// A number as a plugin puts it on the wire, from the decimal a person reads.
fn wire(text: &str) -> Decimal {
    let exact: Exact = text.parse().unwrap();
    let domain = exact.to_wire();
    Decimal {
        high: domain.high,
        low: domain.low,
        scale: domain.scale,
    }
}

fn holding(external: &str) -> RecordHoldingParams {
    RecordHoldingParams {
        statement_id: "S-1".into(),
        instrument_id: String::new(),
        unresolved_identifiers: vec![Identifier {
            scheme: "symbol".into(),
            value: "AAPL".into(),
            source: "snaptrade".into(),
            ..Default::default()
        }],
        quantity: Some(wire("12.5")),
        market_value: Some(Money {
            amount: Some(wire("20000.00")),
            currency_code: "USD".into(),
            instrument_id: String::new(),
        }),
        external_account_id: external.into(),
        side: HoldingSide::Long as i32,
        settle_date_quantity: None,
        acting_for: None,
        ..Default::default()
    }
}

#[tokio::test]
async fn a_holding_is_recorded_against_the_account_its_external_account_is_linked_to() {
    let (sidecar, _, recorded) = registered(&["custody"]).await;
    let result = sidecar
        .record_holding(Request::new(holding("ext-1")))
        .await
        .expect("recorded")
        .into_inner();
    assert_eq!(result.holding_id, "H-1");
    assert!(result.resolved);

    let rows = recorded.lock().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].account_id, "ACC-1", "stamped from the link");
    let quantity = Exact::from_wire(rows[0].quantity.as_ref().unwrap()).unwrap();
    assert_eq!(quantity.to_string(), "12.5");
    let value = rows[0].market_value.as_ref().unwrap();
    assert_eq!(
        Exact::from_wire(value.amount.as_ref().unwrap())
            .unwrap()
            .to_string(),
        "20000.00"
    );
    assert_eq!(value.currency_code, "USD");
    assert_eq!(rows[0].unresolved_identifiers[0].value, "AAPL");
}

#[tokio::test]
async fn the_smallest_and_largest_holdings_reach_the_street_store_as_they_were_sent() {
    // spec/quantities-carry-their-own-scale, requirement 7: Alpaca's ninth
    // decimal, a hundred billion units, and those at eighteen decimals.
    let (sidecar, _, recorded) = registered(&["custody"]).await;
    let sent = [
        "0.000000001",
        "100000000000",
        "100000000000.000000000000000001",
    ];
    for quantity in sent {
        let mut row = holding("ext-1");
        row.quantity = Some(wire(quantity));
        sidecar
            .record_holding(Request::new(row))
            .await
            .expect("recorded");
    }
    let rows = recorded.lock().unwrap();
    let arrived: Vec<String> = rows
        .iter()
        .map(|row| {
            Exact::from_wire(row.quantity.as_ref().unwrap())
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(arrived, sent);
}

#[tokio::test]
async fn a_number_the_wire_does_not_carry_is_refused_naming_its_field() {
    // Sent raw, past the SDK that would have refused it first. Refused before
    // the link is asked about, so nothing reaches the street store.
    let (sidecar, _, recorded) = registered(&["custody"]).await;

    let mut nineteenth = holding("ext-1");
    nineteenth.quantity = Some(Decimal {
        high: 0,
        low: 1,
        scale: 19,
    });
    let refused = sidecar
        .record_holding(Request::new(nineteenth))
        .await
        .expect_err("a nineteenth decimal place");
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert!(
        refused
            .message()
            .starts_with("quantity has 19 decimal places"),
        "{}",
        refused.message()
    );

    // 10^38: a thirty-ninth digit, in an amount.
    let mut too_wide = holding("ext-1");
    too_wide.market_value = Some(Money {
        amount: Some(Decimal {
            high: 5_421_010_862_427_522_170,
            low: 687_399_551_400_673_280,
            scale: 0,
        }),
        currency_code: "USD".into(),
        instrument_id: String::new(),
    });
    let refused = sidecar
        .record_holding(Request::new(too_wide))
        .await
        .expect_err("a thirty-ninth digit");
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert!(
        refused
            .message()
            .starts_with("market_value has more than 38 digits"),
        "{}",
        refused.message()
    );

    assert!(recorded.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_unlinked_external_account_is_refused_and_nothing_recorded() {
    let (sidecar, _, recorded) = registered(&["custody"]).await;
    // ext-2 is linked, but for another plugin.
    for external in ["ext-2", "never-linked"] {
        let refused = sidecar
            .record_holding(Request::new(holding(external)))
            .await
            .expect_err("refused");
        assert_eq!(refused.code(), Code::FailedPrecondition, "{external}");
        assert!(
            refused.message().contains("not linked"),
            "{}",
            refused.message()
        );
        assert_eq!(
            reason(&refused),
            Some(RefusalReason::ExternalAccountNotLinked),
            "{external}: the code a plugin matches, beside the status"
        );
    }
    assert!(recorded.lock().unwrap().is_empty());
}

/// The reason code a refusal carries beside its status, if any
/// (spec/typed-sidecar-operations, section 7).
fn reason(refused: &tonic::Status) -> Option<RefusalReason> {
    let carried = refused.metadata().get_bin(crate::REFUSAL_METADATA)?;
    let bytes = carried.to_bytes().expect("the code is base64 on the wire");
    let refusal = Refusal::decode(bytes.as_ref()).expect("a Refusal");
    RefusalReason::try_from(refusal.reason).ok()
}

#[tokio::test]
async fn a_plugin_cannot_set_what_the_sidecar_stamps() {
    // Bytes for publisher_instance_id (field 5) appended to the params: the
    // plugin-facing message has no such field, so they are not carried, and
    // the sidecar's own value is what reaches the bus.
    let (sidecar, bus, _) = registered(&["custody"]).await;
    let mut listening = bus.subscribe_every(INSTRUMENT_MISSING);

    let mut bytes = ReportMissingInstrumentParams {
        source: "snaptrade".into(),
        asset_class: AssetClass::Equity as i32,
        ..Default::default()
    }
    .encode_to_vec();
    bytes.extend(
        MissingInstrumentDetectedEvent {
            publisher_instance_id: "somebody-else".into(),
            ..Default::default()
        }
        .encode_to_vec(),
    );
    let params = ReportMissingInstrumentParams::decode(bytes.as_slice()).unwrap();

    let published = sidecar
        .report_missing_instrument(Request::new(params))
        .await
        .expect("published")
        .into_inner();
    assert!(!published.message_id.is_empty());

    let delivery = delivered(&mut listening).await;
    let event = MissingInstrumentDetectedEvent::decode(&delivery.envelope.payload[..]).unwrap();
    assert_eq!(event.publisher_instance_id, "snaptrade-1");
    assert_eq!(event.source, "snaptrade");
    assert_eq!(event.asset_class, AssetClass::Equity as i32);
}

#[tokio::test]
async fn an_asset_class_the_contract_does_not_define_is_refused_naming_the_field() {
    // sdk-contract/asset-class-is-an-enum. Proto3 carries any number, so a
    // plugin that built its params by hand could otherwise put a class nobody
    // ruled on the bus. The SDK refuses it before sending; this is the door.
    let (sidecar, bus, _) = registered(&["custody"]).await;
    let mut listening = bus.subscribe_every(INSTRUMENT_MISSING);

    let refused = sidecar
        .report_missing_instrument(Request::new(ReportMissingInstrumentParams {
            source: "snaptrade".into(),
            asset_class: 99,
            ..Default::default()
        }))
        .await
        .expect_err("refused");
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(
        refused.message(),
        "asset_class is 99, which the contract does not define"
    );

    // No class at all is not refused here: a publisher may not know it.
    sidecar
        .report_missing_instrument(Request::new(ReportMissingInstrumentParams {
            source: "snaptrade".into(),
            ..Default::default()
        }))
        .await
        .expect("published without a class");
    let delivery = delivered(&mut listening).await;
    let event = MissingInstrumentDetectedEvent::decode(&delivery.envelope.payload[..]).unwrap();
    assert_eq!(event.asset_class, AssetClass::Unspecified as i32);
}

#[tokio::test]
async fn a_sync_status_is_published_as_this_instance_and_its_account() {
    let (sidecar, bus, _) = registered(&["custody"]).await;
    let mut listening =
        bus.subscribe_every("platform.custody.snaptrade-1.event.sync-status-reported");
    sidecar
        .report_sync_status(Request::new(ReportSyncStatusParams {
            source: "snaptrade".into(),
            connection_healthy: true,
            external_account_id: "ext-1".into(),
            ..Default::default()
        }))
        .await
        .expect("published");
    let delivery = delivered(&mut listening).await;
    let event = SyncStatusEvent::decode(&delivery.envelope.payload[..]).unwrap();
    assert_eq!(event.account_id, "ACC-1");
}

#[tokio::test]
async fn an_unlinked_accounts_sync_status_is_published_and_its_holdings_are_still_refused() {
    // Ruled 2026-09-28: a sync status describes the connection, not data
    // recorded against the account, so it reaches the dashboard before a
    // link, with no account. Nothing is recorded against the account, and a
    // holding from it is refused exactly as before.
    let (sidecar, bus, recorded) = registered(&["custody"]).await;
    let mut listening =
        bus.subscribe_every("platform.custody.snaptrade-1.event.sync-status-reported");
    sidecar
        .report_sync_status(Request::new(ReportSyncStatusParams {
            source: "snaptrade".into(),
            external_account_id: "ext-nobody-linked".into(),
            state: SyncState::HoldingsUnavailable as i32,
            ..Default::default()
        }))
        .await
        .expect("published though nobody linked it");
    let event =
        SyncStatusEvent::decode(&delivered(&mut listening).await.envelope.payload[..]).unwrap();
    assert_eq!(event.account_id, "", "attributed to no account");
    assert_eq!(event.external_account_id, "ext-nobody-linked");
    assert_eq!(event.state, SyncState::HoldingsUnavailable as i32);
    assert!(
        sidecar.unlinked_now().is_none(),
        "a sync status refused nothing, so nothing is counted"
    );

    let refused = sidecar
        .record_holding(Request::new(holding("ext-nobody-linked")))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(recorded.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_sync_status_carries_why_and_how_fresh_as_the_plugin_said() {
    let (sidecar, bus, _) = registered(&["custody"]).await;
    let mut listening =
        bus.subscribe_every("platform.custody.snaptrade-1.event.sync-status-reported");
    sidecar
        .report_sync_status(Request::new(ReportSyncStatusParams {
            source: "snaptrade".into(),
            external_account_id: "ext-1".into(),
            state: SyncState::NeedsSignIn as i32,
            holdings_as_of_ns: 1_757_289_600_000_000_000,
            history_as_of_ns: 1_757_203_200_000_000_000,
            ..Default::default()
        }))
        .await
        .expect("published");
    let event =
        SyncStatusEvent::decode(&delivered(&mut listening).await.envelope.payload[..]).unwrap();
    assert_eq!(event.state, SyncState::NeedsSignIn as i32);
    assert_eq!(event.holdings_as_of_ns, 1_757_289_600_000_000_000);
    assert_eq!(event.history_as_of_ns, 1_757_203_200_000_000_000);
}

#[tokio::test]
async fn the_accounts_a_connection_reaches_are_published_as_this_instance_unlinked_or_not() {
    // W2.8: before anything is recorded, so nothing is refused for want of a
    // link. The instance is the topic's, which is the one a link names.
    let (sidecar, bus, _) = registered(&["custody"]).await;
    let mut listening =
        bus.subscribe_every("platform.custody.snaptrade-1.event.external-accounts-reported");
    sidecar
        .report_external_accounts(Request::new(ReportExternalAccountsParams {
            accounts: vec![
                ExternalAccount {
                    external_account_id: "ext-1".into(),
                    name: "Individual Brokerage 1234".into(),
                    ..Default::default()
                },
                ExternalAccount {
                    external_account_id: "ext-nobody-linked".into(),
                    name: "Roth IRA 5678".into(),
                    ..Default::default()
                },
            ],
        }))
        .await
        .expect("published, though one of them has no link");
    let event =
        ExternalAccountsEvent::decode(&delivered(&mut listening).await.envelope.payload[..])
            .unwrap();
    let reported: Vec<&str> = event
        .accounts
        .iter()
        .map(|account| account.external_account_id.as_str())
        .collect();
    assert_eq!(reported, ["ext-1", "ext-nobody-linked"]);
    assert_eq!(event.accounts[1].name, "Roth IRA 5678");
    assert!(
        sidecar.unlinked_now().is_none(),
        "reporting an account is not bringing data for it"
    );
}

#[tokio::test]
async fn a_settle_date_quantity_past_the_wire_is_refused_naming_it() {
    let (sidecar, _, recorded) = registered(&["custody"]).await;
    let mut too_fine = holding("ext-1");
    too_fine.settle_date_quantity = Some(Decimal {
        high: 0,
        low: 1,
        scale: 19,
    });
    let refused = sidecar
        .record_holding(Request::new(too_fine))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert!(
        refused
            .message()
            .starts_with("settle_date_quantity has 19 decimal places"),
        "{}",
        refused.message()
    );
    assert!(recorded.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_holding_with_no_market_value_reaches_the_street_store_without_one() {
    // SnapTrade and Kalshi report none; unset is carried as unset, never as
    // a zero in some currency.
    let (sidecar, _, recorded) = registered(&["custody"]).await;
    let mut unvalued = holding("ext-1");
    unvalued.market_value = None;
    unvalued.side = HoldingSide::Short as i32;
    unvalued.quantity = Some(wire("-15.25"));
    sidecar
        .record_holding(Request::new(unvalued))
        .await
        .expect("recorded");
    let rows = recorded.lock().unwrap();
    assert!(rows[0].market_value.is_none());
    assert_eq!(rows[0].side, HoldingSide::Short as i32);
}

#[tokio::test]
async fn an_operation_no_role_grants_is_refused_naming_the_grant() {
    let (sidecar, _, recorded) = registered(&[]).await;
    let refused = sidecar
        .record_holding(Request::new(holding("ext-1")))
        .await
        .expect_err("no grant");
    assert_eq!(refused.code(), Code::PermissionDenied);
    assert!(
        refused.message().contains(RECORD_HOLDING),
        "{}",
        refused.message()
    );
    assert!(
        refused.message().contains("no role"),
        "{}",
        refused.message()
    );
    assert!(recorded.lock().unwrap().is_empty());
}

#[tokio::test]
async fn nothing_is_served_before_registration() {
    let bus = Arc::new(Bus::single(
        "snaptrade-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    crate::configuration::answer_unlaunched(&bus);
    let sidecar = Sidecar::under(
        &contract(),
        bus,
        "DEP-test",
        Identity::new("snaptrade-1", vec!["custody".into()]),
    );
    let refused = sidecar
        .record_holding(Request::new(holding("ext-1")))
        .await
        .expect_err("not registered");
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(
        refused.message().contains("not registered"),
        "{}",
        refused.message()
    );
    assert_eq!(
        reason(&refused),
        None,
        "the same status as an unlinked account, told apart by carrying no code"
    );
}

#[tokio::test]
async fn a_link_made_later_is_used_once_the_conductor_says_so() {
    let (sidecar, bus, recorded) = registered(&["custody"]).await;
    // Read once, with ext-3 unlinked.
    assert!(sidecar
        .record_holding(Request::new(holding("ext-3")))
        .await
        .is_err());

    // The conductor now links it, and announces the change.
    bus.serve(crate::configuration::PLUGIN_CONFIGURATION, |_| {
        Ok((
            "meridian.v1.PluginConfiguration".into(),
            PluginConfiguration {
                plugin_instance_id: "snaptrade-1".into(),
                links: vec![ExternalAccountLink {
                    plugin_instance_id: "snaptrade-1".into(),
                    external_account_id: "ext-3".into(),
                    account_id: "ACC-3".into(),
                }],
                write_account_ids: vec!["ACC-3".into()],
                ..Default::default()
            }
            .encode_to_vec(),
        ))
    });
    bus.publish(
        crate::configuration::PLUGIN_CONFIGURATION_CHANGED,
        "meridian.v1.PluginConfigurationChangedEvent",
        PluginConfigurationChangedEvent {
            plugin_instance_id: "snaptrade-1".into(),
            changed_at_ns: 1,
        }
        .encode_to_vec(),
        None,
        None,
    )
    .unwrap();

    for _ in 0..50 {
        if sidecar
            .record_holding(Request::new(holding("ext-3")))
            .await
            .is_ok()
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let rows = recorded.lock().unwrap();
    assert_eq!(rows.last().map(|r| r.account_id.as_str()), Some("ACC-3"));
}

// ── Write scope, and a person (W4.9) ────────────────────────────────────────

#[tokio::test]
async fn a_linked_account_nobody_may_write_through_the_plugin_is_refused() {
    // The plugin acting as itself: a link says whose row it is, not that
    // anybody may write it through this plugin (requirement 20).
    let (sidecar, _, recorded) = registered(&["custody"]).await;
    let refused = sidecar
        .record_holding(Request::new(holding("ext-out")))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
    assert!(
        refused
            .message()
            .contains("outside this plugin's write scope"),
        "{}",
        refused.message()
    );
    assert_eq!(reason(&refused), None, "linked, so not this code");
    assert!(recorded.lock().unwrap().is_empty());
    assert_eq!(
        sidecar.report(0).refused_grants,
        1,
        "and the plugin report counts it"
    );
}

#[tokio::test]
async fn the_configuration_is_read_again_after_30_seconds_and_trusted_for_10_minutes() {
    let (sidecar, bus, _) = registered(&["custody"]).await;
    // Registering read it by the wall clock; forgotten, so it is read at T0.
    let mut changes = sidecar.configuration.changes();
    bus.publish(
        crate::configuration::PLUGIN_CONFIGURATION_CHANGED,
        "meridian.v1.PluginConfigurationChangedEvent",
        PluginConfigurationChangedEvent {
            plugin_instance_id: "snaptrade-1".into(),
            changed_at_ns: 1,
        }
        .encode_to_vec(),
        None,
        None,
    )
    .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), changes.changed())
        .await
        .expect("the change heard")
        .unwrap();
    const T0: i64 = 1_790_000_000_000_000_000;
    const SECOND: i64 = 1_000_000_000;
    let scope = |c: meridian_domain::v1::PluginConfiguration| c.write_account_ids;
    assert!(scope(sidecar.configuration(T0).await.unwrap()).contains(&"ACC-1".to_string()));

    // The conductor now says ACC-1 is out, and then stops answering.
    let answers = Arc::new(Mutex::new(0));
    let counting = Arc::clone(&answers);
    bus.serve(crate::configuration::PLUGIN_CONFIGURATION, move |_| {
        let mut answered = counting.lock().unwrap();
        *answered += 1;
        if *answered > 1 {
            return Err("the conductor is down".into());
        }
        Ok((
            "meridian.v1.PluginConfiguration".into(),
            PluginConfiguration::default().encode_to_vec(),
        ))
    });
    assert!(
        scope(sidecar.configuration(T0 + 29 * SECOND).await.unwrap())
            .contains(&"ACC-1".to_string()),
        "inside 30 seconds, as last read"
    );
    assert_eq!(*answers.lock().unwrap(), 0);
    assert!(
        scope(sidecar.configuration(T0 + 31 * SECOND).await.unwrap()).is_empty(),
        "past it, read again"
    );
    let read_at = T0 + 31 * SECOND;
    assert!(
        sidecar
            .configuration(read_at + 9 * 60 * SECOND)
            .await
            .is_ok(),
        "the conductor down: as last read, within 10 minutes"
    );
    let refused = sidecar
        .configuration(read_at + 11 * 60 * SECOND)
        .await
        .unwrap_err();
    assert_eq!(
        refused.code(),
        Code::Aborted,
        "and refused past them, with the conductor's reason"
    );
}

const KEY_ID: &str = "dashboard-2026-09-0a1b2c3d";

fn now() -> i64 {
    use meridian_clock::Clock as _;
    meridian_clock::SystemClock.now_ns()
}

/// What a person holds on the plugin: the accounts they may read and the
/// accounts they may write through it (decisions/026).
#[derive(Default)]
struct Held {
    read: Vec<String>,
    write: Vec<String>,
}

/// What the dashboard would have signed for a person holding `access`, in a
/// session opened by Open.
fn assertion(key: &SigningKey, access: Held) -> CallerAssertion {
    signed(key, access, false)
}

/// The same, or when `admin`, a deployment admin's session opened by Manage,
/// which carries no account.
fn signed(key: &SigningKey, access: Held, admin: bool) -> CallerAssertion {
    match admin {
        true => claimed(key, Held::default(), AccessLevel::Admin, true),
        false => claimed(key, access, AccessLevel::Write, false),
    }
}

/// What the dashboard would have signed for a session at `level`.
fn claimed(
    key: &SigningKey,
    access: Held,
    level: AccessLevel,
    deployment_admin: bool,
) -> CallerAssertion {
    let issued = now();
    let claims = CallerClaims {
        subject: "local|ada".into(),
        display_name: "Ada".into(),
        audience_instance_id: "snaptrade-1".into(),
        read_account_ids: access.read,
        write_account_ids: access.write,
        issued_at_ns: issued,
        expires_at_ns: issued + 60_000_000_000,
        assertion_id: "a-1".into(),
        deployment_admin,
        level: level as i32,
        ..CallerClaims::default()
    }
    .encode_to_vec();
    CallerAssertion {
        signature: key.sign(&claims).to_bytes().to_vec(),
        claims,
        key_id: KEY_ID.into(),
    }
}

fn writing(accounts: &[&str]) -> Held {
    Held {
        read: accounts.iter().map(|a| a.to_string()).collect(),
        write: accounts.iter().map(|a| a.to_string()).collect(),
    }
}

fn reading(accounts: &[&str]) -> Held {
    Held {
        read: accounts.iter().map(|a| a.to_string()).collect(),
        write: vec![],
    }
}

/// A sidecar holding the dashboard's key, and a street store that keeps whom
/// each row was recorded for.
async fn for_people() -> (Sidecar, SigningKey, Arc<Mutex<Vec<String>>>) {
    let key = SigningKey::from_bytes(&rand::random());
    let verifier = Arc::new(Verifier::holding(
        "snaptrade-1",
        KEY_ID,
        key.verifying_key(),
    ));
    let (sidecar, bus, _) = registered_with(&["custody"], Some(verifier)).await;
    let subjects = Arc::new(Mutex::new(Vec::new()));
    let keeping = Arc::clone(&subjects);
    bus.serve(RECORD_HOLDING, move |envelope| {
        let meta = envelope.meta.clone().unwrap_or_default();
        keeping.lock().unwrap().push(meta.acting_for_subject);
        Ok((
            "meridian.v1.RecordHoldingReply".into(),
            RecordHoldingReply {
                holding_id: "H-1".into(),
                resolved: true,
            }
            .encode_to_vec(),
        ))
    });
    (sidecar, key, subjects)
}

fn for_person(external: &str, assertion: CallerAssertion) -> RecordHoldingParams {
    RecordHoldingParams {
        acting_for: Some(assertion),
        ..holding(external)
    }
}

#[tokio::test]
async fn a_command_sent_for_a_person_who_may_write_the_account_is_stamped_with_them() {
    let (sidecar, key, subjects) = for_people().await;
    sidecar
        .record_holding(Request::new(for_person(
            "ext-1",
            assertion(&key, writing(&["ACC-1"])),
        )))
        .await
        .expect("admitted");
    sidecar
        .record_holding(Request::new(holding("ext-1")))
        .await
        .expect("and the plugin as itself");
    assert_eq!(
        *subjects.lock().unwrap(),
        vec!["local|ada".to_string(), String::new()]
    );
}

/// W4.9 (contract v9): a person through a client -- the CLI, their agent --
/// is stamped with the delegation the assertion names, beside them, and from
/// v10 the client's name beside the delegation; a
/// browser's assertion names none, and the plugin as itself is stamped with
/// nobody.
#[tokio::test]
async fn a_person_through_a_client_is_stamped_with_their_delegation() {
    let key = SigningKey::from_bytes(&rand::random());
    let verifier = Arc::new(Verifier::holding(
        "snaptrade-1",
        KEY_ID,
        key.verifying_key(),
    ));
    let (sidecar, bus, _) = registered_with(&["custody"], Some(verifier)).await;
    let stamped = Arc::new(Mutex::new(Vec::new()));
    let keeping = Arc::clone(&stamped);
    bus.serve(RECORD_HOLDING, move |envelope| {
        let meta = envelope.meta.clone().unwrap_or_default();
        keeping.lock().unwrap().push((
            meta.acting_for_subject,
            meta.acting_through_delegation,
            meta.acting_through_client,
        ));
        Ok((
            "meridian.v1.RecordHoldingReply".into(),
            RecordHoldingReply {
                holding_id: "H-1".into(),
                resolved: true,
            }
            .encode_to_vec(),
        ))
    });
    let through = |delegation: &str, client: &str| {
        let issued = now();
        let claims = CallerClaims {
            subject: "local|ada".into(),
            display_name: "Ada".into(),
            audience_instance_id: "snaptrade-1".into(),
            read_account_ids: vec!["ACC-1".into()],
            write_account_ids: vec!["ACC-1".into()],
            issued_at_ns: issued,
            expires_at_ns: issued + 60_000_000_000,
            assertion_id: format!("a-{delegation}"),
            level: AccessLevel::Write as i32,
            delegation_id: delegation.into(),
            client_name: client.into(),
            ..CallerClaims::default()
        }
        .encode_to_vec();
        CallerAssertion {
            signature: key.sign(&claims).to_bytes().to_vec(),
            claims,
            key_id: KEY_ID.into(),
        }
    };
    for assertion in [through("DLG-1", "meridian on ada-laptop"), through("", "")] {
        sidecar
            .record_holding(Request::new(for_person("ext-1", assertion)))
            .await
            .expect("admitted");
    }
    sidecar
        .record_holding(Request::new(holding("ext-1")))
        .await
        .expect("and the plugin as itself");
    assert_eq!(
        *stamped.lock().unwrap(),
        vec![
            (
                "local|ada".to_string(),
                "DLG-1".to_string(),
                "meridian on ada-laptop".to_string()
            ),
            ("local|ada".to_string(), String::new(), String::new()),
            (String::new(), String::new(), String::new()),
        ]
    );
}

#[tokio::test]
async fn a_person_is_refused_an_account_they_may_only_read_or_not_reach_at_all() {
    let (sidecar, key, subjects) = for_people().await;
    for access in [reading(&["ACC-1"]), writing(&["ACC-3"])] {
        let refused = sidecar
            .record_holding(Request::new(for_person("ext-1", assertion(&key, access))))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::PermissionDenied);
        assert!(
            refused.message().contains("may not write account ACC-1"),
            "{}",
            refused.message()
        );
    }
    // Nor does a person widen the plugin: ACC-OUT is outside its scope,
    // whatever they were vouched to write.
    let refused = sidecar
        .record_holding(Request::new(for_person(
            "ext-out",
            assertion(&key, writing(&["ACC-OUT"])),
        )))
        .await
        .unwrap_err();
    assert!(
        refused.message().contains("write scope"),
        "{}",
        refused.message()
    );
    assert!(subjects.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_assertion_the_dashboard_did_not_sign_vouches_for_nobody() {
    let (sidecar, _, subjects) = for_people().await;
    let stranger = SigningKey::from_bytes(&rand::random());
    let refused = sidecar
        .record_holding(Request::new(for_person(
            "ext-1",
            assertion(&stranger, writing(&["ACC-1"])),
        )))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::Unauthenticated);
    // Contract 31 (P31b-0, item 4): REFUSAL_REASON_ASSERTION_REFUSED.
    assert_eq!(reason(&refused), Some(RefusalReason::AssertionRefused));

    // Nor does a sidecar given no keys vouch for anybody.
    let (keyless, _, _) = registered(&["custody"]).await;
    let key = SigningKey::from_bytes(&rand::random());
    let refused = keyless
        .record_holding(Request::new(for_person(
            "ext-1",
            assertion(&key, writing(&["ACC-1"])),
        )))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::Unauthenticated);
    assert!(subjects.lock().unwrap().is_empty());
}

#[tokio::test]
async fn the_assertion_the_page_was_opened_with_vouches_for_its_commands_too() {
    // Its id was recorded at the front door; a command carrying it is the
    // plugin acting on that request, not a replay.
    let (sidecar, key, subjects) = for_people().await;
    let once = assertion(&key, writing(&["ACC-1"]));
    for _ in 0..2 {
        sidecar
            .record_holding(Request::new(for_person("ext-1", once.clone())))
            .await
            .expect("admitted");
    }
    assert_eq!(subjects.lock().unwrap().len(), 2);
}

/// Contract 31, row 74 (review-p31b-2 F6): the sidecar's own stamp names a
/// person as one, before the bus fills an unset kind; a service account's
/// claims stay a service account's, and the plugin as itself names nobody.
#[test]
fn the_sidecars_stamp_names_a_person_as_one_by_itself() {
    let person = CallerClaims {
        subject: "local|ada".into(),
        ..CallerClaims::default()
    };
    assert_eq!(
        crate::typed::stamp_of(&person, false).acting_for_kind,
        meridian_pb::v1::SubjectKind::Person as i32
    );
    let service_account = CallerClaims {
        subject: "SA-7".into(),
        subject_kind: meridian_pb::v1::SubjectKind::ServiceAccount as i32,
        owner_subject: "local|ada".into(),
        ..CallerClaims::default()
    };
    assert_eq!(
        crate::typed::stamp_of(&service_account, false).acting_for_kind,
        meridian_pb::v1::SubjectKind::ServiceAccount as i32
    );
    assert_eq!(
        crate::typed::stamp_of(&CallerClaims::default(), false).acting_for_kind,
        meridian_pb::v1::SubjectKind::Unspecified as i32
    );
}

#[tokio::test]
async fn a_command_naming_no_account_is_sent_for_somebody_who_may_write_something() {
    let (sidecar, key, _) = for_people().await;
    sidecar.bus.serve(
        "platform.street.command.record-holdings-statement",
        |envelope| {
            let meta = envelope.meta.clone().unwrap_or_default();
            assert_eq!(meta.acting_for_subject, "local|ada");
            // Contract 31, row 74: the person it acts for, stamped as one.
            assert_eq!(
                meta.acting_for_kind,
                meridian_pb::v1::SubjectKind::Person as i32
            );
            Ok((
                "meridian.v1.RecordHoldingsStatementReply".into(),
                meridian_domain::v1::RecordHoldingsStatementReply {
                    statement_id: "S-1".into(),
                    already_recorded: false,
                }
                .encode_to_vec(),
            ))
        },
    );
    // Since contract 31 every statement names its external account, so a
    // command naming no account is sent by the generic path directly.
    let send = |access| {
        sidecar.command_typed::<_, meridian_domain::v1::RecordHoldingsStatementReply>(
            "platform.street.command.record-holdings-statement",
            "meridian.v1.RecordHoldingsStatementRequest",
            meridian_domain::v1::RecordHoldingsStatementRequest {
                source: "snaptrade".into(),
                expected_rows: 1,
                ..Default::default()
            },
            None,
            Some(assertion(&key, access)),
        )
    };
    let refused = send(reading(&["ACC-1"])).await.unwrap_err();
    assert!(
        refused.message().contains("may write nothing"),
        "{}",
        refused.message()
    );
    send(writing(&["ACC-1"])).await.expect("admitted");
}

// ── The deployment's configuration, for a deployment admin (W6.4) ───────────

const LINK: &str = "platform.config.command.link-external-account";
const ACCOUNTS: &str = "platform.config.query.list-accounts";

/// What the conductor heard: each link, and whom it was for.
type Heard = Arc<Mutex<Vec<(LinkExternalAccountRequest, String)>>>;

/// A sidecar holding the dashboard's key, whose plugin reported `reported`,
/// and a conductor that links as asked -- making ACC-NEW for a new account's
/// name -- and answers the accounts it holds, keeping whom each was for.
async fn linking(reported: &[&str]) -> (Sidecar, SigningKey, Heard, Arc<Mutex<Vec<String>>>) {
    let key = SigningKey::from_bytes(&rand::random());
    let verifier = Arc::new(Verifier::holding(
        "snaptrade-1",
        KEY_ID,
        key.verifying_key(),
    ));
    let (sidecar, bus, _) = registered_with(&["custody"], Some(verifier)).await;
    let heard: Heard = Arc::default();
    let keeping = Arc::clone(&heard);
    bus.serve(LINK, move |envelope| {
        let request = LinkExternalAccountRequest::decode(&envelope.payload[..]).unwrap();
        let by = envelope.meta.clone().unwrap_or_default().acting_for_subject;
        keeping.lock().unwrap().push((request.clone(), by));
        let account = if request.new_account_name.is_empty() {
            request.account_id
        } else {
            "ACC-NEW".into()
        };
        Ok((
            "meridian.v1.ExternalAccountLink".into(),
            ExternalAccountLink {
                plugin_instance_id: request.plugin_instance_id,
                external_account_id: request.external_account_id,
                account_id: account,
            }
            .encode_to_vec(),
        ))
    });
    let readers = Arc::new(Mutex::new(Vec::new()));
    let keeping = Arc::clone(&readers);
    bus.serve(ACCOUNTS, move |envelope| {
        keeping
            .lock()
            .unwrap()
            .push(envelope.meta.clone().unwrap_or_default().acting_for_subject);
        Ok((
            "meridian.v1.Accounts".into(),
            Accounts {
                accounts: vec![AccountRecord {
                    account_id: "ACC-1".into(),
                    name: "Growth".into(),
                    state: AccountState::Open as i32,
                    created_at_ns: 1,
                    custodian: "Fidelity".into(),
                    account_type: "Roth IRA".into(),
                    owner: "Fund I".into(),
                    note: "Rollover, 2026.".into(),
                }],
            }
            .encode_to_vec(),
        ))
    });
    if !reported.is_empty() {
        sidecar
            .report_external_accounts(Request::new(ReportExternalAccountsParams {
                accounts: reported
                    .iter()
                    .map(|id| ExternalAccount {
                        external_account_id: id.to_string(),
                        ..Default::default()
                    })
                    .collect(),
            }))
            .await
            .expect("reported");
    }
    (sidecar, key, heard, readers)
}

fn link(
    external: &str,
    account: &str,
    new_name: &str,
    by: Option<CallerAssertion>,
) -> LinkExternalAccountParams {
    LinkExternalAccountParams {
        external_account_id: external.into(),
        account_id: account.into(),
        new_account_name: new_name.into(),
        acting_for: by,
        ..Default::default()
    }
}

#[tokio::test]
async fn a_link_for_a_deployment_admin_is_stamped_with_them_and_this_plugin() {
    // Linking ext-new to ACC-9, an account nothing may write through this
    // plugin yet: the link is what grants it (W4.11), so the write scope is
    // not what admits it.
    let (sidecar, key, heard, _) = linking(&["ext-new", "st-2"]).await;
    let admin = || Some(signed(&key, Held::default(), true));
    let linked = sidecar
        .link_external_account(Request::new(link("ext-new", "ACC-9", "", admin())))
        .await
        .expect("admitted")
        .into_inner();
    assert_eq!(linked.account_id, "ACC-9");
    let created = sidecar
        .link_external_account(Request::new(LinkExternalAccountParams {
            new_account_custodian: "Fidelity".into(),
            new_account_type: "Roth IRA".into(),
            new_account_owner: "Fund I".into(),
            new_account_note: "Linked from SnapTrade.".into(),
            ..link("st-2", "", "Fidelity Brokerage", admin())
        }))
        .await
        .expect("admitted")
        .into_inner();
    assert_eq!(
        created.account_id, "ACC-NEW",
        "the account the conductor made"
    );
    sidecar
        .link_external_account(Request::new(link("ext-new", "", "", admin())))
        .await
        .expect("an unlink, admitted");

    let heard = heard.lock().unwrap();
    assert_eq!(heard.len(), 3);
    for (request, by) in heard.iter() {
        assert_eq!(
            request.plugin_instance_id, "snaptrade-1",
            "stamped by the sidecar"
        );
        assert_eq!(by, "local|ada", "recorded as hers");
    }
    assert_eq!(heard[1].0.new_account_name, "Fidelity Brokerage");
    assert_eq!(
        (
            heard[1].0.new_account_custodian.as_str(),
            heard[1].0.new_account_type.as_str(),
            heard[1].0.new_account_owner.as_str(),
            heard[1].0.new_account_note.as_str(),
        ),
        ("Fidelity", "Roth IRA", "Fund I", "Linked from SnapTrade."),
        "the new account's description reaches the conductor as sent (W6.4)"
    );
    assert_eq!(
        (
            heard[2].0.account_id.as_str(),
            heard[2].0.new_account_name.as_str()
        ),
        ("", "")
    );
}

#[tokio::test]
async fn a_link_is_refused_without_a_deployment_admins_assertion() {
    let (sidecar, key, heard, _) = linking(&["ext-new"]).await;
    for (by, said) in [
        (None, "carries no assertion"),
        // A person who writes the account, in a session opened by Open.
        (
            Some(signed(&key, writing(&["ACC-1"]), false)),
            "Open (write)",
        ),
        // A deployment admin, in a session opened by View.
        (
            Some(claimed(&key, reading(&["ACC-1"]), AccessLevel::Read, true)),
            "View (read)",
        ),
        // One naming no level holds nothing.
        (
            Some(claimed(
                &key,
                Held::default(),
                AccessLevel::Unspecified,
                true,
            )),
            "level-less",
        ),
    ] {
        let refused = sidecar
            .link_external_account(Request::new(link("ext-new", "ACC-1", "", by)))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::PermissionDenied);
        assert!(refused.message().contains(said), "{}", refused.message());
        assert!(refused.message().contains("admin of the plugin"));
    }
    // One the dashboard did not sign is not an admin's however it reads.
    let forged = signed(
        &SigningKey::from_bytes(&rand::random()),
        Held::default(),
        true,
    );
    let refused = sidecar
        .link_external_account(Request::new(link("ext-new", "ACC-1", "", Some(forged))))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::Unauthenticated);
    assert_eq!(reason(&refused), Some(RefusalReason::AssertionRefused));
    assert!(
        heard.lock().unwrap().is_empty(),
        "nothing reaches the conductor"
    );
    assert_eq!(
        sidecar.report(0).refused_grants,
        4,
        "the report counts each"
    );
}

#[tokio::test]
async fn a_link_is_refused_for_an_external_account_this_plugin_did_not_report() {
    // W2.8: ext-new is reported; ext-2 is another plugin's name, and
    // never-reported nobody's. ext-1 is linked and unreported: it may be
    // unlinked, and linked to nothing else.
    let (sidecar, key, heard, _) = linking(&["ext-new"]).await;
    let admin = || Some(signed(&key, Held::default(), true));
    for (external, account, new_name) in [
        ("ext-2", "ACC-1", ""),
        ("never-reported", "", "A new one"),
        ("never-reported", "", ""),
        ("ext-1", "ACC-3", ""),
    ] {
        let refused = sidecar
            .link_external_account(Request::new(link(external, account, new_name, admin())))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::PermissionDenied, "{external}");
        assert!(
            refused.message().contains("not one this plugin reported"),
            "{}",
            refused.message()
        );
    }
    assert!(heard.lock().unwrap().is_empty());
    sidecar
        .link_external_account(Request::new(link("ext-1", "", "", admin())))
        .await
        .expect("its own link, removed");

    // Reported again without it, ext-new is no longer one to link.
    sidecar
        .report_external_accounts(Request::new(ReportExternalAccountsParams {
            accounts: vec![ExternalAccount {
                external_account_id: "st-9".into(),
                ..Default::default()
            }],
        }))
        .await
        .unwrap();
    let refused = sidecar
        .link_external_account(Request::new(link("ext-new", "ACC-1", "", admin())))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
}

#[tokio::test]
async fn the_deployments_accounts_are_read_only_for_a_deployment_admin() {
    let (sidecar, key, _, readers) = linking(&[]).await;
    let read = sidecar
        .list_accounts(Request::new(ListAccountsParams {
            acting_for: Some(signed(&key, Held::default(), true)),
        }))
        .await
        .expect("read for her")
        .into_inner();
    assert_eq!(read.accounts.len(), 1);
    assert_eq!(
        (
            read.accounts[0].account_id.as_str(),
            read.accounts[0].name.as_str()
        ),
        ("ACC-1", "Growth")
    );
    assert_eq!(
        (
            read.accounts[0].custodian.as_str(),
            read.accounts[0].account_type.as_str(),
            read.accounts[0].owner.as_str(),
            read.accounts[0].note.as_str(),
        ),
        ("Fidelity", "Roth IRA", "Fund I", "Rollover, 2026."),
        "each account's custodian, type, owner and note reach the plugin (W6.4)"
    );
    for by in [None, Some(signed(&key, reading(&["ACC-1"]), false))] {
        let refused = sidecar
            .list_accounts(Request::new(ListAccountsParams { acting_for: by }))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::PermissionDenied);
    }
    assert_eq!(
        *readers.lock().unwrap(),
        vec!["local|ada".to_string()],
        "asked once, for her"
    );
}

#[tokio::test]
async fn the_report_carries_the_interface_the_plugin_declared() {
    // W4.8: its pages, each with the levels it serves, in its order, for the
    // plugin area's tab rows (W6.9).
    let bus = Arc::new(Bus::single(
        "snaptrade-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    crate::configuration::answer_unlaunched(&bus);
    let sidecar = Sidecar::under(
        &contract(),
        bus,
        "DEP-test",
        Identity::new("snaptrade-1", vec!["custody".into()]),
    );
    assert!(
        sidecar.report(0).declared_interface.is_none(),
        "not registered, none"
    );
    let declared = InterfaceDeclaration {
        loopback_port: 8000,
        title: "SnapTrade".into(),
        pages: vec![
            PageDeclaration {
                path: "/admin/connections".into(),
                title: "Connections".into(),
                levels: vec![AccessLevel::Admin as i32],
                roles: vec![],
            },
            PageDeclaration {
                path: "/statements".into(),
                title: "Statements".into(),
                levels: vec![AccessLevel::Write as i32, AccessLevel::Read as i32],
                roles: vec![],
            },
        ],
        ..Default::default()
    };
    sidecar
        .register(Request::new(RegisterRequest {
            schema_version: "v31".into(),
            interface: Some(declared.clone()),
            ..Default::default()
        }))
        .await
        .unwrap();
    // Each page with the role it serves filled, on a plugin holding one.
    let mut served = declared.clone();
    for page in &mut served.pages {
        page.roles = vec!["custody".into()];
    }
    assert_eq!(sidecar.report(0).declared_interface, Some(served));
    sidecar
        .leave(Request::new(meridian_pb::v1::LeaveRequest::default()))
        .await
        .unwrap();
    assert!(
        sidecar.report(0).declared_interface.is_none(),
        "gone when it leaves"
    );
}

// ── A session's level (W4.9, W6.9; 2026-09-30) ────────────────────────────

#[tokio::test]
async fn a_plugin_admin_links_to_an_existing_account_and_never_names_a_new_one() {
    let (sidecar, key, heard, _) = linking(&["ext-new", "st-2"]).await;
    let manage = || Some(claimed(&key, Held::default(), AccessLevel::Admin, false));
    sidecar
        .link_external_account(Request::new(link("ext-new", "ACC-9", "", manage())))
        .await
        .expect("any existing account, whatever they may read");
    let refused = sidecar
        .link_external_account(Request::new(link(
            "st-2",
            "",
            "Fidelity Brokerage",
            manage(),
        )))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
    assert!(
        refused
            .message()
            .contains("only a deployment admin names a new one"),
        "{}",
        refused.message()
    );
    assert_eq!(heard.lock().unwrap().len(), 1, "the refusal reached nobody");
    sidecar
        .list_accounts(Request::new(ListAccountsParams {
            acting_for: manage(),
        }))
        .await
        .expect("and reads every account's identity to offer");
}

#[tokio::test]
async fn a_command_is_sent_for_a_person_only_in_a_session_opened_by_open() {
    let (sidecar, key, subjects) = for_people().await;
    for (level, said) in [
        (AccessLevel::Admin, "Manage (admin)"),
        (AccessLevel::Read, "View (read)"),
        (AccessLevel::Unspecified, "level-less"),
    ] {
        // Carrying a write set does not make it Open: the level does.
        let refused = sidecar
            .record_holding(Request::new(for_person(
                "ext-1",
                claimed(&key, writing(&["ACC-1"]), level, false),
            )))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::PermissionDenied);
        assert!(refused.message().contains(said), "{}", refused.message());
    }
    assert!(subjects.lock().unwrap().is_empty());
    sidecar
        .record_holding(Request::new(for_person(
            "ext-1",
            claimed(&key, writing(&["ACC-1"]), AccessLevel::Write, false),
        )))
        .await
        .expect("admitted under Open");
}

#[tokio::test]
async fn a_page_serving_no_level_is_refused_at_registration_naming_it() {
    let bus = Arc::new(Bus::single(
        "snaptrade-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    crate::configuration::answer_unlaunched(&bus);
    let sidecar = Sidecar::under(
        &contract(),
        bus,
        "DEP-test",
        Identity::new("snaptrade-1", vec!["custody".into()]),
    );
    for levels in [vec![], vec![AccessLevel::Unspecified as i32], vec![9]] {
        let reply = sidecar
            .register(Request::new(RegisterRequest {
                schema_version: "v31".into(),
                interface: Some(InterfaceDeclaration {
                    loopback_port: 8000,
                    title: "SnapTrade".into(),
                    pages: vec![PageDeclaration {
                        path: "/statements".into(),
                        title: "Statements".into(),
                        levels,
                        roles: vec![],
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(!reply.admitted);
        assert!(
            reply.refusal_reason.contains("/statements (Statements)"),
            "{}",
            reply.refusal_reason
        );
    }
}

// ── Contract v7: a statement's account and figures, reads within a scope ────

const RECORD_STATEMENT: &str = "platform.street.command.record-holdings-statement";

/// A street store that keeps each statement it is asked to open.
fn opening(bus: &Bus) -> Arc<Mutex<Vec<meridian_domain::v1::RecordHoldingsStatementRequest>>> {
    let opened = Arc::new(Mutex::new(Vec::new()));
    let keeping = Arc::clone(&opened);
    bus.serve(RECORD_STATEMENT, move |envelope| {
        keeping.lock().unwrap().push(
            meridian_domain::v1::RecordHoldingsStatementRequest::decode(&envelope.payload[..])
                .unwrap(),
        );
        Ok((
            "meridian.v1.RecordHoldingsStatementReply".into(),
            meridian_domain::v1::RecordHoldingsStatementReply {
                statement_id: "S-1".into(),
                already_recorded: false,
            }
            .encode_to_vec(),
        ))
    });
    opened
}

fn statement(external: &str) -> RecordHoldingsStatementParams {
    RecordHoldingsStatementParams {
        source: "snaptrade".into(),
        external_account_id: external.into(),
        institution: "Interactive Brokers".into(),
        expected_rows: 1,
        figures: vec![meridian_pb::plugin::v1::StatementFigures {
            segment: String::new(),
            buying_power: Some(Money {
                amount: Some(wire("25000.00")),
                currency_code: "USD".into(),
                instrument_id: String::new(),
            }),
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[tokio::test]
async fn a_statement_is_recorded_against_its_external_accounts_link() {
    let (sidecar, bus, _) = registered_at(&["custody"], None, "v31").await;
    let opened = opening(&bus);
    sidecar
        .record_holdings_statement(Request::new(statement("ext-1")))
        .await
        .expect("recorded");
    {
        let opened = opened.lock().unwrap();
        assert_eq!(opened[0].account_id, "ACC-1", "stamped from the link");
        assert_eq!(opened[0].institution, "Interactive Brokers");
    }

    let unlinked = sidecar
        .record_holdings_statement(Request::new(statement("ext-9")))
        .await
        .unwrap_err();
    assert_eq!(unlinked.code(), Code::FailedPrecondition);
    assert_eq!(
        reason(&unlinked),
        Some(RefusalReason::ExternalAccountNotLinked)
    );

    let none = sidecar
        .record_holdings_statement(Request::new(statement("")))
        .await
        .unwrap_err();
    assert_eq!(none.code(), Code::InvalidArgument);
    assert!(none.message().contains("external_account_id is required"));
}

#[tokio::test]
async fn a_statements_figures_that_cannot_stand_are_refused_naming_the_field() {
    let (sidecar, bus, _) = registered_at(&["custody"], None, "v31").await;
    let opened = opening(&bus);
    let mut far = statement("ext-1");
    far.figures[0].collateral = vec![meridian_pb::plugin::v1::ReportedCollateral {
        direction: meridian_pb::plugin::v1::CollateralDirection::Posted as i32,
        instrument_id: "INS-1".into(),
        quantity: Some(wire("1")),
        haircut: Some(Decimal {
            high: 0,
            low: 1,
            scale: 19,
        }),
        ..Default::default()
    }];
    let refused = sidecar
        .record_holdings_statement(Request::new(far))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert!(
        refused
            .message()
            .starts_with("figures[0].collateral[0].haircut"),
        "{}",
        refused.message()
    );
    assert!(
        opened.lock().unwrap().is_empty(),
        "nothing reached the street store"
    );
}

#[tokio::test]
async fn a_number_inside_a_lot_is_refused_naming_its_path() {
    let (sidecar, _, recorded) = registered(&["custody"]).await;
    let mut row = holding("ext-1");
    row.lots = vec![meridian_pb::plugin::v1::ReportedLot {
        quantity: Some(Decimal {
            high: 0,
            low: 1,
            scale: 19,
        }),
        ..Default::default()
    }];
    let refused = sidecar.record_holding(Request::new(row)).await.unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert!(
        refused.message().starts_with("lots[0].quantity"),
        "{}",
        refused.message()
    );
    assert!(recorded.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_read_is_stamped_with_the_scope_marked_and_one_outside_it_refused_first() {
    let (sidecar, bus, _) = registered(&["operations"]).await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let keeping = Arc::clone(&seen);
    bus.serve(
        "platform.street.query.list-custodial-positions",
        move |envelope| {
            let meta = envelope.meta.clone().unwrap_or_default();
            keeping
                .lock()
                .unwrap()
                .push((meta.account_scope_applies, meta.account_scope));
            Ok((
                "meridian.v1.ListCustodialPositionsReply".into(),
                meridian_domain::v1::ListCustodialPositionsReply::default().encode_to_vec(),
            ))
        },
    );

    sidecar
        .list_custodial_positions(Request::new(
            meridian_pb::plugin::v1::ListCustodialPositionsParams::default(),
        ))
        .await
        .expect("the whole scope");
    let refused = sidecar
        .list_custodial_positions(Request::new(
            meridian_pb::plugin::v1::ListCustodialPositionsParams {
                account_id: "ACC-9".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
    assert_eq!(
        refused.message(),
        "ACC-9 is not in this plugin's read scope"
    );

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1, "the refused read never left");
    assert!(seen[0].0, "marked as applying");
    assert_eq!(seen[0].1, ["ACC-1", "ACC-3", "ACC-R"]);
}

#[tokio::test]
async fn an_unscoped_read_is_stamped_too_and_answered_whatever_the_scope() {
    let (sidecar, bus, _) = registered(&["custody"]).await;
    let marked = Arc::new(Mutex::new(None));
    let keeping = Arc::clone(&marked);
    bus.serve(
        "platform.reference.query.resolve-identifier",
        move |envelope| {
            *keeping.lock().unwrap() = Some(
                envelope
                    .meta
                    .clone()
                    .unwrap_or_default()
                    .account_scope_applies,
            );
            Ok((
                "meridian.v1.ResolveIdentifierReply".into(),
                meridian_domain::v1::ResolveIdentifierReply::default().encode_to_vec(),
            ))
        },
    );
    sidecar
        .resolve_identifier(Request::new(
            meridian_pb::plugin::v1::ResolveIdentifierParams::default(),
        ))
        .await
        .expect("answered");
    assert_eq!(*marked.lock().unwrap(), Some(true));
}

// ── Contract v8: a component's refusal carries its code ─────────────────────

/// An `operations` plugin's sidecar, its contract the book's command, and a
/// book that refuses every break for want of an opening balance, with its
/// code (W9.4).
async fn before_the_book_holds_the_account() -> Sidecar {
    let contract = Contract::parse(
        "topic\tkind\tpublisher\tsubscriber\n\
         platform.book.command.record-break\tcommand\toperations\tbor\n\
         platform.config.query.read-plugin-configuration\tquery\tsidecar\tconductor\n",
        "name\tkind\noperations\trole\nbor\tcomponent\nsidecar\tcomponent\n\
         conductor\tcomponent\n",
    )
    .unwrap();
    let bus = Arc::new(Bus::single(
        "operations-sample-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    bus.serve("platform.book.command.record-break", |_| {
        Err(meridian_bus::refusal(
            RefusalReason::NoOpeningBalance as i32,
            "account ACC-1 has no opening balance; it enters the book once, with one (W9.1)",
        ))
    });
    bus.serve(crate::configuration::PLUGIN_CONFIGURATION, |_| {
        Ok((
            "meridian.v1.PluginConfiguration".into(),
            PluginConfiguration {
                plugin_instance_id: "operations-sample-1".into(),
                read_account_ids: vec!["ACC-1".into()],
                write_account_ids: vec!["ACC-1".into()],
                ..Default::default()
            }
            .encode_to_vec(),
        ))
    });
    let sidecar = Sidecar::under(
        &contract,
        bus,
        "DEP-test",
        Identity::new("operations-sample-1", vec!["operations".into()]),
    );
    let reply = sidecar
        .register(Request::new(RegisterRequest {
            schema_version: "v31".into(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(reply.admitted, "{}", reply.refusal_reason);
    sidecar
}

#[tokio::test]
async fn a_components_refusal_reaches_the_plugin_with_its_code_beside_aborted() {
    let sidecar = before_the_book_holds_the_account().await;
    let refused = sidecar
        .record_break(Request::new(meridian_pb::plugin::v1::RecordBreakParams {
            account_id: "ACC-1".into(),
            business_date: "2026-09-09".into(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::Aborted);
    assert_eq!(reason(&refused), Some(RefusalReason::NoOpeningBalance));
    // The words alone: the code rides beside them, not in them.
    assert_eq!(
        refused.message(),
        "account ACC-1 has no opening balance; it enters the book once, with one (W9.1)"
    );
}

/// Contract v9: a refusal naming what the command left out carries each
/// field beside its code, so a plugin shows a person what to complete.
#[tokio::test]
async fn an_incomplete_command_reaches_the_plugin_with_each_missing_field() {
    let contract = Contract::parse(
        "topic\tkind\tpublisher\tsubscriber\n\
         platform.book.command.record-break\tcommand\toperations\tbor\n\
         platform.config.query.read-plugin-configuration\tquery\tsidecar\tconductor\n",
        "name\tkind\noperations\trole\nbor\tcomponent\nsidecar\tcomponent\n\
         conductor\tcomponent\n",
    )
    .unwrap();
    let bus = Arc::new(Bus::single(
        "operations-sample-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    bus.serve("platform.book.command.record-break", |_| {
        Err(meridian_bus::refusal_naming(
            RefusalReason::Incomplete as i32,
            &[
                "positions[0].settled_quantity".into(),
                "positions[0].lots".into(),
            ],
            "the opening balance is incomplete",
        ))
    });
    bus.serve(crate::configuration::PLUGIN_CONFIGURATION, |_| {
        Ok((
            "meridian.v1.PluginConfiguration".into(),
            PluginConfiguration {
                plugin_instance_id: "operations-sample-1".into(),
                read_account_ids: vec!["ACC-1".into()],
                write_account_ids: vec!["ACC-1".into()],
                ..Default::default()
            }
            .encode_to_vec(),
        ))
    });
    let sidecar = Sidecar::under(
        &contract,
        bus,
        "DEP-test",
        Identity::new("operations-sample-1", vec!["operations".into()]),
    );
    sidecar
        .register(Request::new(RegisterRequest {
            schema_version: "v31".into(),
            ..Default::default()
        }))
        .await
        .unwrap();
    let refused = sidecar
        .record_break(Request::new(meridian_pb::plugin::v1::RecordBreakParams {
            account_id: "ACC-1".into(),
            business_date: "2026-09-09".into(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::Aborted);
    let carried = refused
        .metadata()
        .get_bin(crate::REFUSAL_METADATA)
        .expect("a refusal");
    let refusal = Refusal::decode(carried.to_bytes().unwrap().as_ref()).unwrap();
    assert_eq!(refusal.reason, RefusalReason::Incomplete as i32);
    assert_eq!(
        refusal.fields,
        vec!["positions[0].settled_quantity", "positions[0].lots"]
    );
    assert_eq!(refused.message(), "the opening balance is incomplete");
}

/// Contract v10: the book could not check a command because the instrument
/// store did not answer, so the refusal is `unavailable`, the status a caller
/// tries again, with its code beside it.
#[tokio::test]
async fn a_command_the_book_could_not_check_is_unavailable_to_try_again() {
    let contract = Contract::parse(
        "topic\tkind\tpublisher\tsubscriber\n\
         platform.book.command.record-break\tcommand\toperations\tbor\n\
         platform.config.query.read-plugin-configuration\tquery\tsidecar\tconductor\n",
        "name\tkind\noperations\trole\nbor\tcomponent\nsidecar\tcomponent\n\
         conductor\tcomponent\n",
    )
    .unwrap();
    let bus = Arc::new(Bus::single(
        "operations-sample-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    bus.serve("platform.book.command.record-break", |_| {
        Err(meridian_bus::refusal(
            RefusalReason::ReferenceUnavailable as i32,
            "the instrument store did not answer; try again",
        ))
    });
    bus.serve(crate::configuration::PLUGIN_CONFIGURATION, |_| {
        Ok((
            "meridian.v1.PluginConfiguration".into(),
            PluginConfiguration {
                plugin_instance_id: "operations-sample-1".into(),
                read_account_ids: vec!["ACC-1".into()],
                write_account_ids: vec!["ACC-1".into()],
                ..Default::default()
            }
            .encode_to_vec(),
        ))
    });
    let sidecar = Sidecar::under(
        &contract,
        bus,
        "DEP-test",
        Identity::new("operations-sample-1", vec!["operations".into()]),
    );
    sidecar
        .register(Request::new(RegisterRequest {
            schema_version: "v31".into(),
            ..Default::default()
        }))
        .await
        .unwrap();
    let refused = sidecar
        .record_break(Request::new(meridian_pb::plugin::v1::RecordBreakParams {
            account_id: "ACC-1".into(),
            business_date: "2026-09-09".into(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::Unavailable);
    let carried = refused
        .metadata()
        .get_bin(crate::REFUSAL_METADATA)
        .expect("a refusal");
    let refusal = Refusal::decode(carried.to_bytes().unwrap().as_ref()).unwrap();
    assert_eq!(refusal.reason, RefusalReason::ReferenceUnavailable as i32);
    assert!(refusal.fields.is_empty());
    assert_eq!(
        refused.message(),
        "the instrument store did not answer; try again"
    );
}

// ── By the role holding the act (contract v15, decisions/033; W4.9) ───────

/// A sidecar for a plugin holding `roles`, the dashboard's key in hand, its
/// street store keeping what it records, and its conductor taking a link.
async fn holding_roles(
    roles: &[&str],
    version: &str,
) -> (
    Sidecar,
    SigningKey,
    Arc<Mutex<Vec<RecordHoldingRequest>>>,
    Heard,
) {
    let key = SigningKey::from_bytes(&rand::random());
    let verifier = Arc::new(Verifier::holding(
        "snaptrade-1",
        KEY_ID,
        key.verifying_key(),
    ));
    let (sidecar, bus, recorded) = registered_at(roles, Some(verifier), version).await;
    let heard: Heard = Arc::default();
    let keeping = Arc::clone(&heard);
    bus.serve(LINK, move |envelope| {
        let request = LinkExternalAccountRequest::decode(&envelope.payload[..]).unwrap();
        let by = envelope.meta.clone().unwrap_or_default().acting_for_subject;
        keeping.lock().unwrap().push((request.clone(), by));
        Ok((
            "meridian.v1.ExternalAccountLink".into(),
            ExternalAccountLink {
                plugin_instance_id: request.plugin_instance_id,
                external_account_id: request.external_account_id,
                account_id: request.account_id,
            }
            .encode_to_vec(),
        ))
    });
    sidecar
        .report_external_accounts(Request::new(ReportExternalAccountsParams {
            accounts: vec![ExternalAccount {
                external_account_id: "ext-new".into(),
                ..Default::default()
            }],
        }))
        .await
        .expect("reported");
    (sidecar, key, recorded, heard)
}

/// What the dashboard signs from v15: the session's level and account sets,
/// the union, and each role's level and accounts as positions in the read
/// set.
fn by_role(
    key: &SigningKey,
    level: AccessLevel,
    read: &[&str],
    write: &[&str],
    roles: Vec<meridian_pb::v1::RoleAccess>,
) -> CallerAssertion {
    let issued = now();
    let claims = CallerClaims {
        subject: "local|ada".into(),
        display_name: "Ada".into(),
        audience_instance_id: "snaptrade-1".into(),
        read_account_ids: read.iter().map(|a| a.to_string()).collect(),
        write_account_ids: write.iter().map(|a| a.to_string()).collect(),
        issued_at_ns: issued,
        expires_at_ns: issued + 60_000_000_000,
        assertion_id: "a-roles".into(),
        level: level as i32,
        roles,
        ..CallerClaims::default()
    }
    .encode_to_vec();
    CallerAssertion {
        signature: key.sign(&claims).to_bytes().to_vec(),
        claims,
        key_id: KEY_ID.into(),
    }
}

fn role(
    name: &str,
    level: AccessLevel,
    read: &[u32],
    write: &[u32],
) -> meridian_pb::v1::RoleAccess {
    meridian_pb::v1::RoleAccess {
        role: name.into(),
        level: level as i32,
        read_positions: read.to_vec(),
        write_positions: write.to_vec(),
    }
}

#[tokio::test]
async fn a_command_is_admitted_by_write_on_the_role_whose_grants_hold_it() {
    let (sidecar, key, recorded, _) = holding_roles(&["custody", "operations"], "v31").await;
    // Write on operations, read on custody: the holding is custody's.
    let operations_writer = by_role(
        &key,
        AccessLevel::Write,
        &["ACC-1"],
        &["ACC-1"],
        vec![
            role("custody", AccessLevel::Read, &[0], &[]),
            role("operations", AccessLevel::Write, &[0], &[0]),
        ],
    );
    let refused = sidecar
        .record_holding(Request::new(for_person("ext-1", operations_writer)))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
    assert_eq!(
        refused.message(),
        "RecordHolding is custody's, and Ada holds read on custody"
    );
    assert!(
        recorded.lock().unwrap().is_empty(),
        "nothing reached the street"
    );

    // Write on custody: admitted.
    let custody_writer = by_role(
        &key,
        AccessLevel::Write,
        &["ACC-1"],
        &["ACC-1"],
        vec![
            role("custody", AccessLevel::Write, &[0], &[0]),
            role("operations", AccessLevel::Read, &[0], &[]),
        ],
    );
    sidecar
        .record_holding(Request::new(for_person("ext-1", custody_writer)))
        .await
        .expect("admitted on custody");
    assert_eq!(recorded.lock().unwrap().len(), 1);

    // Write on custody, but not on the account the row is for.
    let elsewhere = by_role(
        &key,
        AccessLevel::Write,
        &["ACC-1", "ACC-3"],
        &["ACC-1", "ACC-3"],
        vec![role("custody", AccessLevel::Write, &[1], &[1])],
    );
    let refused = sidecar
        .record_holding(Request::new(for_person("ext-1", elsewhere)))
        .await
        .unwrap_err();
    assert!(
        refused
            .message()
            .contains("write on custody without account ACC-1"),
        "{}",
        refused.message()
    );

    // Nothing on custody at all.
    let none = by_role(
        &key,
        AccessLevel::Write,
        &["ACC-1"],
        &["ACC-1"],
        vec![role("operations", AccessLevel::Write, &[0], &[0])],
    );
    let refused = sidecar
        .record_holding(Request::new(for_person("ext-1", none)))
        .await
        .unwrap_err();
    assert_eq!(
        refused.message(),
        "RecordHolding is custody's, and Ada holds nothing on custody"
    );
}

#[tokio::test]
async fn claims_with_no_per_role_entry_are_today_s_on_one_role_and_refused_on_two() {
    // A dashboard older than the sidecar signs no roles.
    let (one, key, recorded, _) = holding_roles(&["custody"], "v31").await;
    one.record_holding(Request::new(for_person(
        "ext-1",
        assertion(&key, writing(&["ACC-1"])),
    )))
    .await
    .expect("one role: the claims' sets are that role's");
    assert_eq!(recorded.lock().unwrap().len(), 1);

    let (two, key, recorded, _) = holding_roles(&["custody", "operations"], "v31").await;
    let refused = two
        .record_holding(Request::new(for_person(
            "ext-1",
            assertion(&key, writing(&["ACC-1"])),
        )))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
    assert!(
        refused.message().contains("carry no level per role"),
        "{}",
        refused.message()
    );
    assert!(recorded.lock().unwrap().is_empty());
}

#[tokio::test]
async fn the_link_is_admitted_by_admin_on_the_role_holding_it_and_refused_naming_it() {
    let (sidecar, key, _, heard) = holding_roles(&["custody", "operations"], "v31").await;
    let operations_admin = by_role(
        &key,
        AccessLevel::Admin,
        &[],
        &[],
        vec![role("operations", AccessLevel::Admin, &[], &[])],
    );
    let refused = sidecar
        .link_external_account(Request::new(link(
            "ext-new",
            "ACC-1",
            "",
            Some(operations_admin),
        )))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
    assert_eq!(
        refused.message(),
        "LinkExternalAccount is custody's, and Ada holds nothing on custody"
    );
    assert!(heard.lock().unwrap().is_empty());

    let custody_admin = by_role(
        &key,
        AccessLevel::Admin,
        &[],
        &[],
        vec![role("custody", AccessLevel::Admin, &[], &[])],
    );
    sidecar
        .link_external_account(Request::new(link(
            "ext-new",
            "ACC-1",
            "",
            Some(custody_admin),
        )))
        .await
        .expect("an admin of custody links");
    assert_eq!(heard.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_role_less_page_on_two_roles_or_one_naming_a_stranger_is_refused() {
    let page = |roles: Vec<String>| InterfaceDeclaration {
        loopback_port: 8000,
        title: "Ops".into(),
        pages: vec![PageDeclaration {
            path: "/balances".into(),
            title: "Balances".into(),
            levels: vec![AccessLevel::Write as i32],
            roles,
        }],
        ..Default::default()
    };
    let sidecar = || {
        let bus = Arc::new(Bus::single(
            "ops-1",
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::SystemClock),
        ));
        crate::configuration::answer_unlaunched(&bus);
        Sidecar::under(
            &contract(),
            bus,
            "DEP-test",
            Identity::new("ops-1", vec!["custody".into(), "operations".into()]),
        )
    };
    async fn register(
        sc: &Sidecar,
        interface: InterfaceDeclaration,
    ) -> Result<tonic::Response<meridian_pb::v1::RegisterReply>, tonic::Status> {
        sc.register(Request::new(RegisterRequest {
            schema_version: "v31".into(),
            interface: Some(interface),
            ..Default::default()
        }))
        .await
    }
    let reply = register(&sidecar(), page(vec![]))
        .await
        .unwrap()
        .into_inner();
    assert!(!reply.admitted);
    assert!(
        reply.refusal_reason.contains("/balances")
            && reply.refusal_reason.contains("names no role"),
        "{}",
        reply.refusal_reason
    );
    let reply = register(&sidecar(), page(vec!["oms".into()]))
        .await
        .unwrap()
        .into_inner();
    assert!(!reply.admitted);
    assert!(
        reply.refusal_reason.contains("oms"),
        "{}",
        reply.refusal_reason
    );
}

/// Contract v18 (decisions/023 as amended): a plugin names a Money's asset
/// -- a fiat currency by its code, or its cash instrument -- and a token's
/// code in currency_code, or neither, is refused naming the field.
#[tokio::test]
async fn a_plugins_money_names_its_asset_and_a_tokens_code_is_refused() {
    use meridian_pb::plugin::v1::Money;
    let money = |code: &str, instrument: &str| {
        Some(Money {
            amount: Some(wire("10")),
            currency_code: code.into(),
            instrument_id: instrument.into(),
        })
    };
    let (sidecar, _, recorded) = registered_at(&["custody"], None, "v31").await;
    for (said, field) in [
        (money("USDC", ""), "currency_code"),
        (money("", ""), "names no asset"),
    ] {
        let refused = sidecar
            .record_holding(Request::new(RecordHoldingParams {
                market_value: said,
                ..holding("ext-1")
            }))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument);
        assert!(refused.message().contains(field), "{}", refused.message());
    }
    sidecar
        .record_holding(Request::new(RecordHoldingParams {
            market_value: money("", "LCL-USDC"),
            ..holding("ext-1")
        }))
        .await
        .unwrap();
    assert_eq!(recorded.lock().unwrap().len(), 1);
}

// ── Contract v18: a data plugin reads an instrument's record (W3.6) ─────────────────

/// Ruled 2026-10-10: a data plugin reads the record of an instrument another
/// source resolved -- the book's, from a custodian's CUSIP and symbol -- to
/// find among its identifiers one its vendor takes. Against the contract
/// this runtime was built with, so a revision taking the row from `data`
/// fails here; a role the row does not name is still refused, before
/// anything leaves.
#[tokio::test]
async fn a_data_plugin_resolves_an_instrument_and_a_role_without_the_row_is_still_refused() {
    use meridian_domain::v1::{
        Identifier as Named, InstrumentRecord, ResolveInstrumentReply, ResolveInstrumentRequest,
    };
    use meridian_pb::plugin::v1::ResolveInstrumentParams;

    const RESOLVE_INSTRUMENT: &str = "platform.reference.query.resolve-instrument";
    for (held, granted) in [("data", true), ("custody", false), ("signal", false)] {
        let bus = Arc::new(Bus::single(
            "alpaca-1",
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::SystemClock),
        ));
        bus.serve(crate::configuration::PLUGIN_CONFIGURATION, |_| {
            Ok((
                "meridian.v1.PluginConfiguration".into(),
                PluginConfiguration {
                    plugin_instance_id: "alpaca-1".into(),
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
        });
        let asked = Arc::new(Mutex::new(Vec::new()));
        let keeping = Arc::clone(&asked);
        bus.serve(RESOLVE_INSTRUMENT, move |envelope| {
            let request = ResolveInstrumentRequest::decode(&envelope.payload[..])
                .map_err(|e| e.to_string())?;
            keeping.lock().unwrap().push(request.instrument_id.clone());
            Ok((
                "meridian.v1.ResolveInstrumentReply".into(),
                ResolveInstrumentReply {
                    found: true,
                    instrument: Some(InstrumentRecord {
                        instrument_id: request.instrument_id,
                        identifiers: vec![
                            Named {
                                scheme: "cusip".into(),
                                value: "74347X831".into(),
                                source: String::new(),
                                ..Default::default()
                            },
                            Named {
                                scheme: "symbol".into(),
                                value: "TQQQ".into(),
                                source: "snaptrade".into(),
                                ..Default::default()
                            },
                        ],
                        ..Default::default()
                    }),
                }
                .encode_to_vec(),
            ))
        });
        let sidecar = Sidecar::under(
            Contract::embedded(),
            Arc::clone(&bus),
            "DEP-test",
            Identity::new("alpaca-1", vec![held.to_string()]),
        );
        let reply = sidecar
            .register(Request::new(RegisterRequest {
                schema_version: "v31".into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(reply.admitted, "{held}: {}", reply.refusal_reason);
        assert_eq!(
            reply.publish_grants.iter().any(|t| t == RESOLVE_INSTRUMENT),
            granted,
            "{held}'s grants: {:?}",
            reply.publish_grants
        );

        let answer = sidecar
            .resolve_instrument(Request::new(ResolveInstrumentParams {
                instrument_id: "LCL-TQQQ".into(),
                as_of_ns: 1_760_000_000_000_000_000,
            }))
            .await;
        if granted {
            let record = answer.expect("a data plugin reads the record").into_inner();
            assert!(record.found);
            let symbols: Vec<_> = record
                .instrument
                .unwrap()
                .identifiers
                .into_iter()
                .filter(|i| i.scheme == "symbol")
                .map(|i| (i.source, i.value))
                .collect();
            assert_eq!(symbols, [("snaptrade".to_string(), "TQQQ".to_string())]);
            assert_eq!(*asked.lock().unwrap(), ["LCL-TQQQ"]);
        } else {
            let refused = answer.unwrap_err();
            assert_eq!(refused.code(), Code::PermissionDenied, "{held}");
            assert!(
                asked.lock().unwrap().is_empty(),
                "{held}'s ask left the sidecar"
            );
        }
    }
}

/// What the dashboard signs for a call it admitted for a service account
/// (W4.15, contract v21): its SA- subject, marked a service account, naming
/// its owner, at write, no delegation; at admin only where a test asks, to
/// show that whatever it holds it administers nothing.
fn service_account(key: &SigningKey, access: Held, level: AccessLevel) -> CallerAssertion {
    let issued = now();
    let claims = CallerClaims {
        subject: "SA-01JAD000000000000000000001".into(),
        display_name: "The sweep".into(),
        audience_instance_id: "snaptrade-1".into(),
        read_account_ids: access.read,
        write_account_ids: access.write,
        issued_at_ns: issued,
        expires_at_ns: issued + 60_000_000_000,
        assertion_id: "a-sa".into(),
        level: level as i32,
        deployment_admin: level == AccessLevel::Admin,
        tool_name: "close_cleared_breaks".into(),
        subject_kind: meridian_pb::v1::SubjectKind::ServiceAccount as i32,
        owner_subject: "local|cat".into(),
        ..CallerClaims::default()
    }
    .encode_to_vec();
    CallerAssertion {
        signature: key.sign(&claims).to_bytes().to_vec(),
        claims,
        key_id: KEY_ID.into(),
    }
}

#[tokio::test]
async fn a_service_accounts_command_is_admitted_as_a_persons_and_stamped_with_its_kind_and_owner() {
    let key = SigningKey::from_bytes(&rand::random());
    let verifier = Arc::new(Verifier::holding(
        "snaptrade-1",
        KEY_ID,
        key.verifying_key(),
    ));
    let (sidecar, bus, _) = registered_with(&["custody"], Some(verifier)).await;
    let stamped = Arc::new(Mutex::new(Vec::new()));
    let keeping = Arc::clone(&stamped);
    bus.serve(RECORD_HOLDING, move |envelope| {
        let meta = envelope.meta.clone().unwrap_or_default();
        keeping.lock().unwrap().push((
            meta.acting_for_subject,
            meta.acting_for_kind,
            meta.owner_subject,
            meta.acting_through_delegation,
        ));
        Ok((
            "meridian.v1.RecordHoldingReply".into(),
            RecordHoldingReply {
                holding_id: "H-1".into(),
                resolved: true,
            }
            .encode_to_vec(),
        ))
    });
    sidecar
        .record_holding(Request::new(for_person(
            "ext-1",
            service_account(&key, writing(&["ACC-1"]), AccessLevel::Write),
        )))
        .await
        .expect("admitted as a person's under Open");
    // An account outside its write set is refused as a person's would be.
    let refused = sidecar
        .record_holding(Request::new(for_person(
            "ext-1",
            service_account(&key, writing(&["ACC-3"]), AccessLevel::Write),
        )))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
    assert_eq!(
        *stamped.lock().unwrap(),
        vec![(
            "SA-01JAD000000000000000000001".to_string(),
            meridian_pb::v1::SubjectKind::ServiceAccount as i32,
            "local|cat".to_string(),
            String::new(),
        )]
    );
}

#[tokio::test]
async fn a_service_account_administers_nothing_whatever_it_holds() {
    let (sidecar, key, heard, readers) = linking(&["ext-new"]).await;
    // Even claims at admin with the deployment admin's capabilities: refused
    // the link and the accounts read, both the deployment's configuration.
    for level in [AccessLevel::Admin, AccessLevel::Write] {
        let refused = sidecar
            .link_external_account(Request::new(link(
                "ext-new",
                "ACC-9",
                "",
                Some(service_account(&key, Held::default(), level)),
            )))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::PermissionDenied);
        assert!(
            refused.message().contains("administers nothing"),
            "{}",
            refused.message()
        );
        let refused = sidecar
            .list_accounts(Request::new(ListAccountsParams {
                acting_for: Some(service_account(&key, Held::default(), level)),
            }))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::PermissionDenied);
    }
    assert!(heard.lock().unwrap().is_empty());
    assert!(readers.lock().unwrap().is_empty());
}

/// Contract v22's admission (W4.9, W4.11, W11.20 to W11.22).
mod each_account;
mod order_path;

/// W10.10 (contract v26): a QueryLake for a kind none of the plugin's roles
/// reads is refused at the sidecar naming `kind` -- `operations` reads
/// outcomes alone, `reporting` no trades or quotes -- and one it reads is
/// asked of the lake as the plugin.
#[tokio::test]
async fn a_query_of_a_kind_the_roles_do_not_read_is_refused_naming_kind() {
    let (sidecar, bus, _) = registered(&["operations"]).await;
    let asked = Arc::new(Mutex::new(
        Vec::<meridian_domain::v1::QueryLakeRequest>::new(),
    ));
    let heard = asked.clone();
    bus.serve("platform.lake.query.query-lake", move |envelope| {
        heard
            .lock()
            .unwrap()
            .push(meridian_domain::v1::QueryLakeRequest::decode(&envelope.payload[..]).unwrap());
        Ok((
            "meridian.v1.QueryLakeReply".into(),
            meridian_domain::v1::QueryLakeReply::default().encode_to_vec(),
        ))
    });
    let query = |kind: &str| meridian_pb::plugin::v1::QueryLakeParams {
        kind: kind.into(),
        ..Default::default()
    };
    let refused = sidecar
        .query_lake(Request::new(query("trades")))
        .await
        .expect_err("operations reads no trades");
    assert_eq!(refused.code(), Code::PermissionDenied);
    assert!(
        refused.message().starts_with("kind:"),
        "{}",
        refused.message()
    );
    assert!(
        asked.lock().unwrap().is_empty(),
        "nothing asked of the lake"
    );
    sidecar
        .query_lake(Request::new(query("outcomes")))
        .await
        .expect("operations reads outcomes");
    let sent = asked.lock().unwrap()[0].clone();
    assert_eq!(sent.kind, "outcomes");
    assert_eq!(
        sent.instance_id, "snaptrade-1",
        "asked as the plugin itself"
    );
}

/// Contract 28, amended 2026-10-31 (W10.4; ruling 955): a derived series
/// from a plugin the row grants through `data` alone names whose figure each
/// value is; a `signal` plugin's own measure may leave it empty; whose is at
/// most 64 characters either way.
#[tokio::test]
async fn a_data_plugins_derived_series_says_whose_figure_it_is() {
    let topic = "platform.lake.command.record-derived-series";
    let contract = Contract::parse(
        "topic\tkind\tpublisher\tsubscriber\n\
         platform.lake.command.record-derived-series\tcommand\tsignal, data\tlake\n",
        "name\tkind\nsignal\trole\ndata\trole\nlake\tcomponent\n",
    )
    .unwrap();
    let as_role = |role: &str| {
        Sidecar::under(
            &contract,
            Arc::new(Bus::single(
                "lake-1",
                Arc::new(MemoryBackend::new()),
                Arc::new(meridian_clock::SystemClock),
            )),
            "dep-local-1",
            Identity::new("plugin-1", vec![role.to_string()]),
        )
    };
    let batch = |published_by: &str| {
        meridian_domain::v1::RecordDerivedSeriesRequest {
            values: vec![meridian_domain::v1::DerivedSeries {
                series: "level".into(),
                published_by: published_by.into(),
                ..Default::default()
            }],
        }
        .encode_to_vec()
    };
    let payload = "meridian.v1.RecordDerivedSeriesRequest";
    let data = as_role("data");
    let refused = data
        .publishers_figures_stand(topic, payload, &batch(""))
        .unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert!(refused.message().contains("values[0].published_by"));
    assert!(data
        .publishers_figures_stand(topic, payload, &batch("Cboe"))
        .is_ok());
    let signal = as_role("signal");
    assert!(signal
        .publishers_figures_stand(topic, payload, &batch(""))
        .is_ok());
    assert!(signal
        .publishers_figures_stand(topic, payload, &batch(&"x".repeat(65)))
        .unwrap_err()
        .message()
        .contains("at most 64"));
    // Another row is not this check's.
    assert!(data
        .publishers_figures_stand(topic, "meridian.v1.RecordPricesRequest", &batch(""))
        .is_ok());
}

/// Contract v30 (W4.4; the resilience spec's section 10a): a component whose
/// budget was full refuses for load, and the plugin hears RESOURCE_EXHAUSTED
/// with REFUSAL_REASON_OVERLOADED and how long to wait before asking again.
#[tokio::test]
async fn a_component_refusing_for_load_is_resource_exhausted_with_its_retry_after() {
    let contract = Contract::parse(
        "topic\tkind\tpublisher\tsubscriber\n\
         platform.book.command.record-break\tcommand\toperations\tbor\n\
         platform.config.query.read-plugin-configuration\tquery\tsidecar\tconductor\n",
        "name\tkind\noperations\trole\nbor\tcomponent\nsidecar\tcomponent\n\
         conductor\tcomponent\n",
    )
    .unwrap();
    let bus = Arc::new(Bus::single(
        "operations-sample-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    bus.serve("platform.book.command.record-break", |_| {
        Err(meridian_bus::overloaded(&meridian_budget::Overloaded {
            retry_after_seconds: 4,
            words: "overloaded: the book's budget is full".into(),
        }))
    });
    bus.serve(crate::configuration::PLUGIN_CONFIGURATION, |_| {
        Ok((
            "meridian.v1.PluginConfiguration".into(),
            PluginConfiguration {
                plugin_instance_id: "operations-sample-1".into(),
                read_account_ids: vec!["ACC-1".into()],
                write_account_ids: vec!["ACC-1".into()],
                ..Default::default()
            }
            .encode_to_vec(),
        ))
    });
    let sidecar = Sidecar::under(
        &contract,
        bus,
        "DEP-test",
        Identity::new("operations-sample-1", vec!["operations".into()]),
    );
    sidecar
        .register(Request::new(RegisterRequest {
            schema_version: "v31".into(),
            ..Default::default()
        }))
        .await
        .unwrap();
    let refused = sidecar
        .record_break(Request::new(meridian_pb::plugin::v1::RecordBreakParams {
            account_id: "ACC-1".into(),
            business_date: "2026-09-09".into(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted);
    let carried = refused
        .metadata()
        .get_bin(crate::REFUSAL_METADATA)
        .expect("a refusal");
    let refusal = Refusal::decode(carried.to_bytes().unwrap().as_ref()).unwrap();
    assert_eq!(refusal.reason, RefusalReason::Overloaded as i32);
    assert_eq!(refusal.retry_after_seconds, 4);
    assert_eq!(refused.message(), "overloaded: the book's budget is full");
}

/// Step 3d (the resilience spec's section 6.9): a data plugin's lake write
/// share. A write within it is answered as it comes; one past it is sent,
/// in its order, and its acknowledgement held until the share covers it;
/// one whose hold would outlast its caller's deadline is refused
/// RATE_LIMITED with a retry-after and never sent. A call that is no lake
/// row's write is never counted.
#[tokio::test(start_paused = true)]
async fn a_write_past_the_plugin_s_share_is_held_and_one_past_its_deadline_is_refused_unsent() {
    let contract = Contract::parse(
        "topic\tkind\tpublisher\tsubscriber\n\
         platform.lake.command.record-prices\tcommand\tdata\tlake\n\
         platform.lake.command.decline-want\tcommand\tdata\tlake\n\
         platform.config.query.read-plugin-configuration\tquery\tsidecar\tconductor\n",
        "name\tkind\ndata\trole\nlake\tcomponent\nsidecar\tcomponent\nconductor\tcomponent\n",
    )
    .unwrap();
    let bus = Arc::new(Bus::single(
        "feed-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    let recorded = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counting = Arc::clone(&recorded);
    bus.serve("platform.lake.command.record-prices", move |_| {
        counting.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok((
            "meridian.v1.RecordObservationsReply".into(),
            meridian_domain::v1::RecordObservationsReply::default().encode_to_vec(),
        ))
    });
    bus.serve("platform.lake.command.decline-want", |_| {
        Ok((
            "meridian.v1.DeclineWantReply".into(),
            meridian_domain::v1::DeclineWantReply::default().encode_to_vec(),
        ))
    });
    bus.serve(crate::configuration::PLUGIN_CONFIGURATION, |_| {
        Ok((
            "meridian.v1.PluginConfiguration".into(),
            PluginConfiguration::default().encode_to_vec(),
        ))
    });
    // One KiB a second, a KiB's burst: a MiB a second among 1,024 shards.
    let share = crate::share::WriteShare::new(1, 1024);
    let sidecar = Sidecar::under(
        &contract,
        bus,
        "DEP-test",
        Identity::new("feed-1", vec!["data".into()]),
    )
    .with_write_share(Arc::clone(&share));
    sidecar
        .register(Request::new(RegisterRequest {
            schema_version: "v31".into(),
            ..Default::default()
        }))
        .await
        .unwrap();
    let batch = |bytes: usize| meridian_domain::v1::RecordPricesRequest {
        want_id: "w".repeat(bytes),
        ..Default::default()
    };
    let record = |bytes: usize| {
        sidecar.command_typed::<_, meridian_pb::plugin::v1::RecordPricesResult>(
            "platform.lake.command.record-prices",
            "meridian.v1.RecordPricesRequest",
            batch(bytes),
            None,
            None,
        )
    };
    let sent = || recorded.load(std::sync::atomic::Ordering::SeqCst);

    // Within its share: answered as it comes.
    let began = tokio::time::Instant::now();
    record(300).await.unwrap();
    assert!(began.elapsed() < std::time::Duration::from_millis(50));
    assert_eq!(sent(), 1);

    // Past it: sent, and its answer held until the share covers it.
    let began = tokio::time::Instant::now();
    record(1_500).await.unwrap();
    let held = began.elapsed();
    assert_eq!(sent(), 2, "a write held is a write sent");
    assert!(
        held >= std::time::Duration::from_millis(700) && held < std::time::Duration::from_secs(2),
        "held {held:?} for about three quarters of a KiB past a KiB a second"
    );

    // A write whose hold would outlast its caller's wait: refused, unsent.
    let refused = record(16_000).await.unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted);
    let carried = refused
        .metadata()
        .get_bin(crate::REFUSAL_METADATA)
        .expect("a refusal");
    let refusal = Refusal::decode(carried.to_bytes().unwrap().as_ref()).unwrap();
    assert_eq!(refusal.reason, RefusalReason::RateLimited as i32);
    assert!(refusal.retry_after_seconds >= 1, "{refusal:?}");
    assert!(refused
        .message()
        .contains("sidecar.limits.writeMiBPerSecond"));
    assert_eq!(sent(), 2, "a refused write is never sent");
    assert_eq!(share.refused(), 1);

    // No lake row's write: a decline is not counted against the share.
    let began = tokio::time::Instant::now();
    sidecar
        .command_typed::<_, meridian_pb::plugin::v1::DeclineWantResult>(
            "platform.lake.command.decline-want",
            "meridian.v1.DeclineWantRequest",
            meridian_domain::v1::DeclineWantRequest {
                want_id: "w".repeat(16_000),
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    assert!(began.elapsed() < std::time::Duration::from_millis(50));

    // Review finding 5: a write past the share is held before it is sent,
    // so a caller that stops waiting mid-hold -- an RPC reset -- has sent
    // nothing past the share; and what it asked still counts, so the write
    // after it waits behind it.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    let before = sent();
    let dropped = tokio::time::timeout(std::time::Duration::from_millis(100), record(1_500)).await;
    assert!(
        dropped.is_err(),
        "the write was held past the caller's stop"
    );
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(sent(), before, "a write dropped while held was never sent");
    let began = tokio::time::Instant::now();
    record(100).await.unwrap();
    assert!(
        began.elapsed() >= std::time::Duration::from_millis(300),
        "the next write waited {:?} behind the dropped one",
        began.elapsed()
    );
    assert_eq!(sent(), before + 1);
}

/// Item 32 (step 3d, checkpoint 5): a store's refusal of a write under an
/// epoch no longer its shard's reaches the plugin FAILED_PRECONDITION with
/// REFUSAL_REASON_SHARD_FENCED and the words, and says to the process that
/// this shard is fenced -- what its sidecar ends its serving on, as on a
/// lost Lease, and stands by again (item 49).
#[tokio::test]
async fn a_write_refused_as_fenced_is_failed_precondition_and_the_sidecar_is_told_it_is_fenced() {
    let words = "fenced: this shard's epoch is no longer the instance's";
    let status = super::refused(meridian_bus::BusError::HandlerFailed {
        topic: "platform.lake.command.record-prices".into(),
        detail: meridian_bus::refusal(RefusalReason::ShardFenced as i32, words),
    });
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(
        crate::refusals::status_of(RefusalReason::ShardFenced),
        Some(status.code()),
        "the contract's refusals table gives the same"
    );
    assert_eq!(status.message(), words);
    assert_eq!(reason(&status), Some(RefusalReason::ShardFenced));
    assert!(crate::shards::was_fenced());
    tokio::time::timeout(std::time::Duration::from_secs(1), crate::shards::fenced())
        .await
        .expect("the process is told");
}

/// A component's refusal reaches the plugin with the status the contract's
/// refusals table gives its reason (`refusals.json`, generated into
/// `refusals.rs`), every reason but the unspecified one having one; a
/// refusal with reason 0, read as no code, or with none at all, is ABORTED,
/// as the table's UNSPECIFIED row lists. The shard-fenced reason, whose
/// refusal also tells the process it is fenced, is held to the table in its
/// own test above.
#[test]
fn every_refusal_reason_answers_the_status_the_contracts_table_gives_it() {
    let answered = |detail: String| {
        super::refused(meridian_bus::BusError::HandlerFailed {
            topic: "platform.street.command.record-holding".into(),
            detail,
        })
        .code()
    };
    let mut reasons = 0;
    for number in 0..=i32::from(u8::MAX) {
        let Ok(refusal) = RefusalReason::try_from(number) else {
            continue;
        };
        reasons += 1;
        if refusal == RefusalReason::Unspecified {
            assert_eq!(crate::refusals::status_of(refusal), None);
            continue;
        }
        let status = crate::refusals::status_of(refusal)
            .unwrap_or_else(|| panic!("{} has no status", refusal.as_str_name()));
        if refusal == RefusalReason::ShardFenced {
            continue;
        }
        assert_eq!(
            answered(meridian_bus::refusal(number, "refused")),
            status,
            "{}",
            refusal.as_str_name()
        );
    }
    assert!(reasons > 30, "the enum read: {reasons}");
    assert_eq!(answered(meridian_bus::refusal(0, "refused")), Code::Aborted);
    assert_eq!(answered("refused, with no code".to_string()), Code::Aborted);
}

/// "Not known" is the one reason that is not a refusal (the contract's
/// refusals table, [`crate::refusals::is_refusal`]); a component answering
/// it reaches the plugin as the table gives it, UNKNOWN with its reason
/// beside it, for the SDK to raise as not known.
#[test]
fn not_known_alone_is_no_refusal_and_reaches_the_plugin_as_unknown_with_its_reason() {
    let none_refusals: Vec<RefusalReason> = (0..=i32::from(u8::MAX))
        .filter_map(|number| RefusalReason::try_from(number).ok())
        .filter(|reason| !crate::refusals::is_refusal(*reason))
        .collect();
    assert_eq!(none_refusals, vec![RefusalReason::OutcomeNotKnown]);
    let words = "the commit's outcome is not known";
    let status = super::refused(meridian_bus::BusError::HandlerFailed {
        topic: "platform.book.command.record-entry".into(),
        detail: meridian_bus::refusal(RefusalReason::OutcomeNotKnown as i32, words),
    });
    assert_eq!(status.code(), Code::Unknown);
    assert_eq!(status.message(), words);
    assert_eq!(reason(&status), Some(RefusalReason::OutcomeNotKnown));
}

/// A component's refusal reaches the plugin with the retry-after the
/// contract's refusals table fixes for its reason
/// ([`crate::refusals::retry_after_seconds`]), beside the status the table
/// gives it; never a figure the component's refusal carried. A reason the
/// table fixes none for carries none, and one whose every refusal carries
/// its own is held in the load test above.
#[test]
fn every_refusal_reason_with_a_fixed_retry_after_carries_the_tables_figure() {
    let carried = |detail: String| {
        let status = super::refused(meridian_bus::BusError::HandlerFailed {
            topic: "platform.street.command.record-holding".into(),
            detail,
        });
        let bytes = status
            .metadata()
            .get_bin(crate::REFUSAL_METADATA)
            .expect("a refusal")
            .to_bytes()
            .expect("base64 on the wire");
        let refusal = Refusal::decode(bytes.as_ref()).expect("a Refusal");
        (status.code(), refusal.retry_after_seconds)
    };
    let mut fixed = 0;
    for number in 1..=i32::from(u8::MAX) {
        let Ok(refusal) = RefusalReason::try_from(number) else {
            continue;
        };
        if crate::refusals::retry_after_per_refusal(refusal)
            || refusal == RefusalReason::ShardFenced
        {
            continue;
        }
        let name = refusal.as_str_name();
        let status = crate::refusals::status_of(refusal).expect("a reason has a status");
        match crate::refusals::retry_after_seconds(refusal) {
            Some(seconds) => {
                fixed += 1;
                assert_eq!(
                    carried(meridian_bus::refusal(number, "refused")),
                    (status, seconds),
                    "{name}"
                );
                assert_eq!(
                    carried(meridian_bus::refusal_retrying(
                        number,
                        seconds + 7,
                        "refused"
                    )),
                    (status, seconds),
                    "{name}: the table's figure, not the component's"
                );
            }
            None => assert_eq!(
                carried(meridian_bus::refusal(number, "refused")),
                (status, 0),
                "{name}"
            ),
        }
    }
    assert!(fixed > 0, "the table fixes a retry-after for some reason");
}

/// A component's refusal with a status and a retry-after
/// (`meridian_bus::refusal_status_retrying`) reaches the plugin with that
/// retry-after only where the contract's row gives it one (review G3, ruled
/// 2026-12-12): a commit refused by a fenced writer (refusals.tsv's
/// UNSPECIFIED note) and the agent token's catalogue unread (the agent-token
/// spec's 1.4). bor's placement not yet made and a member that no longer
/// writes keep theirs on the bus and carry 0, as sidecar.proto says; so does
/// a status refusal with none.
#[test]
fn only_the_fenced_commit_and_the_catalogue_unread_carry_their_retry_after_to_the_plugin() {
    const RECORD_ENTRY: &str = "platform.book.command.record-entry";
    let carried = |topic: &str, detail: String| {
        let status = super::refused(meridian_bus::BusError::HandlerFailed {
            topic: topic.into(),
            detail,
        });
        let bytes = status
            .metadata()
            .get_bin(crate::REFUSAL_METADATA)
            .expect("a refusal")
            .to_bytes()
            .expect("base64 on the wire");
        let refusal = Refusal::decode(bytes.as_ref()).expect("a Refusal");
        (status.code(), refusal.reason, refusal.retry_after_seconds)
    };
    let retrying = |seconds: u32, words: &str| {
        meridian_bus::refusal_status_retrying(
            meridian_bus::RefusalStatus::Unavailable,
            seconds,
            words,
        )
    };
    // A commit refused by a fenced writer, and by one told to stop, as
    // meridian-changes' `Fenced::on_the_bus` writes them: its retry-after.
    assert_eq!(
        carried(
            RECORD_ENTRY,
            retrying(
                1,
                "fenced: this writer's epoch is no longer the partition's (this writer's 3, the \
                 partition's 4); another writer took it over, and this one steps down"
            )
        ),
        (Code::Unavailable, 0, 1)
    );
    assert_eq!(
        carried(
            RECORD_ENTRY,
            retrying(
                1,
                "this writer was told to stop and commits nothing more; its group's writer \
                 that replaces it commits it: ask again"
            )
        ),
        (Code::Unavailable, 0, 1)
    );
    // The agent token's catalogue unread: its retry-after.
    assert_eq!(
        carried(
            crate::agent_token::ISSUE_AGENT_TOKEN,
            retrying(
                1,
                "the deployment's catalogue could not be read just now; ask again"
            )
        ),
        (Code::Unavailable, 0, 1)
    );
    // bor's placement not yet made, and a member that no longer writes: 0.
    assert_eq!(
        carried(
            RECORD_ENTRY,
            retrying(
                5,
                "account ACC-1 is not placed in a partition yet: its owner label was not read"
            )
        ),
        (Code::Unavailable, 0, 0)
    );
    assert_eq!(
        carried(
            RECORD_ENTRY,
            retrying(
                1,
                "platform.book.command.record-entry was asked of a writer that no longer \
                 writes, another taking its place; ask again"
            )
        ),
        (Code::Unavailable, 0, 0)
    );
    // A status refusal with none carries none.
    assert_eq!(
        carried(
            crate::agent_token::ISSUE_AGENT_TOKEN,
            meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::Unavailable,
                &[],
                "the deployment keeps no more clients"
            )
        ),
        (Code::Unavailable, 0, 0)
    );
    assert_eq!(
        carried(
            RECORD_ENTRY,
            meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::InvalidArgument,
                &["quantity".into()],
                "an order states exactly one"
            )
        ),
        (Code::InvalidArgument, 0, 0)
    );
}

/// The two reasons whose status the contract's refusals table changed from
/// the hand-kept match it replaced (ABORTED there), held by value rather
/// than against the table. No component's refusal reaches a plugin with
/// either through this path today: the sidecar answers WITHIN_HOLD's before
/// it (moves.rs), and EXTERNAL_ACCOUNT_NOT_LINKED is the sidecar's own
/// (configuration.rs). A component that begins to send either is answered
/// FAILED_PRECONDITION, and this test names the change.
#[test]
fn within_hold_and_external_account_not_linked_answer_failed_precondition() {
    for reason in [
        RefusalReason::WithinHold,
        RefusalReason::ExternalAccountNotLinked,
    ] {
        let status = super::refused(meridian_bus::BusError::HandlerFailed {
            topic: "platform.config.command.record-move".into(),
            detail: meridian_bus::refusal(reason as i32, "refused"),
        });
        assert_eq!(
            status.code(),
            Code::FailedPrecondition,
            "{}",
            reason.as_str_name()
        );
    }
}
