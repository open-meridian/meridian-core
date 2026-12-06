//! The configuration store's service, over the bus, on the memory store.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_bus::{Bus, MemoryBackend};
use meridian_domain::v1::{
    AccessEntry, AccessGroup, AccessRecords, AccountGroup, AccountRecord, AccountState, Accounts,
    ClaimCodePurpose, CloseAccountRequest, DefineAccessGroupRequest, DefineAccountGroupRequest,
    DefineAccountRequest, DefineUserGroupRequest, DiagnosticBundle, DiagnosticBundleReceipt,
    ExternalAccountLink, GrantPermissionRequest, LinkExternalAccountRequest, ListAccountsRequest,
    Permission, PluginConfiguration, PluginConfigurationChangedEvent, PluginReport,
    PluginSettingValue, PluginSettingsRecord, ReadAccessRecordsRequest,
    ReadPluginConfigurationRequest, RedeemClaimCodeReply, RedeemClaimCodeRequest,
    RevokePermissionReply, RevokePermissionRequest, SetPluginSettingsRequest, SignInRecord,
    UserGroup,
};
use meridian_pb::v1::{AccessLevel, SettingChoice, SettingDeclaration, SettingType};
use prost::Message;

use crate::service::*;
use crate::store::{Held, KnownPlugin, Store};
use crate::{MemoryStore, SettingsKey, DEPLOYMENT_ADMIN};

const ADA: &str = "https://directory.example.org|8812";

struct FixedClock;
impl Clock for FixedClock {
    fn now_ns(&self) -> i64 {
        1_790_380_800_000_000_000
    }
}

/// A platform that answers as told, and remembers what it was asked.
#[derive(Default)]
struct FakePlatform {
    redeem: Mutex<bool>,
    codes: Mutex<Vec<String>>,
    bundles: Mutex<Vec<DiagnosticBundle>>,
}

impl Upstream for FakePlatform {
    fn honour_claim_code(&self, code: &str, _purpose: i32) -> Result<RedeemClaimCodeReply, String> {
        self.codes.lock().unwrap().push(code.to_string());
        let redeemed = *self.redeem.lock().unwrap();
        Ok(RedeemClaimCodeReply {
            redeemed,
            refusal_reason: if redeemed {
                String::new()
            } else {
                "expired".into()
            },
            ..Default::default()
        })
    }

    fn submit_diagnostic_bundle(
        &self,
        bundle: &DiagnosticBundle,
    ) -> Result<DiagnosticBundleReceipt, String> {
        self.bundles.lock().unwrap().push(bundle.clone());
        Ok(DiagnosticBundleReceipt {
            bundle_id: bundle.bundle_id.clone(),
            received_at_ns: 1,
            retain_until_ns: 2,
        })
    }

    fn licence_schemes(&self) -> Option<Vec<String>> {
        Some(vec![
            "figi".into(),
            "isin".into(),
            "cusip".into(),
            "sedol".into(),
        ])
    }
}

struct Harness {
    bus: Arc<Bus>,
    backend: Arc<MemoryBackend>,
    platform: Arc<FakePlatform>,
    store: Arc<MemoryStore>,
}

/// A bus whose instance is `instance`, so a query "from" a plugin can be made
/// by naming the bus after it.
fn harness(instance: &str) -> Harness {
    harness_keyed(instance, SettingsKey::holding(&[7u8; 32]))
}

fn harness_keyed(instance: &str, key: SettingsKey) -> Harness {
    let backend = Arc::new(MemoryBackend::new());
    let bus = Arc::new(Bus::single(
        instance,
        backend.clone(),
        Arc::new(meridian_clock::SystemClock),
    ));
    let store = Arc::new(MemoryStore::new());
    let platform = Arc::new(FakePlatform::default());
    serve(
        Arc::clone(&bus),
        store.clone() as Arc<dyn Store>,
        Arc::new(FixedClock),
        platform.clone() as Arc<dyn Upstream>,
        Arc::new(key),
    );
    store
        .record_plugin(&KnownPlugin {
            plugin_instance_id: "oms-1".into(),
            roles: vec!["oms".into()],
            last_reported_at_ns: 0,
        })
        .unwrap();
    // The instrument store, as far as a table's instrument cell needs it:
    // a record for every ID beginning INS-.
    bus.serve(RESOLVE_INSTRUMENT, |envelope| {
        let asked =
            meridian_domain::v1::ResolveInstrumentRequest::decode(&envelope.payload[..]).unwrap();
        // A local record resolved (contract v24): LCL-RSLV-n became INS-n.
        let resolved = asked.instrument_id.strip_prefix("LCL-RSLV-");
        let found = asked.instrument_id.starts_with("INS-") || resolved.is_some();
        let reply = meridian_domain::v1::ResolveInstrumentReply {
            found,
            instrument: found.then(|| {
                // A fiat currency's cash instrument (contract v27): one
                // named INS-CASH and its ISO 4217 code; a token's, INS-CASH
                // and a longer name, carries no code.
                let code = asked
                    .instrument_id
                    .strip_prefix("INS-CASH")
                    .unwrap_or_default();
                meridian_domain::v1::InstrumentRecord {
                    instrument_id: resolved
                        .map(|n| format!("INS-{n}"))
                        .unwrap_or_else(|| asked.instrument_id.clone()),
                    asset_class: if code.is_empty() {
                        0
                    } else {
                        meridian_domain::v1::AssetClass::Cash as i32
                    },
                    identifiers: if code.len() == 3 {
                        vec![meridian_domain::v1::Identifier {
                            scheme: "iso4217".into(),
                            value: code.into(),
                            ..Default::default()
                        }]
                    } else {
                        Vec::new()
                    },
                    ..Default::default()
                }
            }),
        };
        Ok((
            "meridian.v1.ResolveInstrumentReply".to_string(),
            reply.encode_to_vec(),
        ))
    });
    Harness {
        bus,
        backend,
        platform,
        store,
    }
}

async fn ask<Req: Message, Rep: Message + Default>(
    h: &Harness,
    topic: &str,
    request_type: &str,
    request: Req,
) -> Result<Rep, String> {
    let (_, bytes) = h
        .bus
        .call_for(
            topic,
            request_type,
            request.encode_to_vec(),
            None,
            None,
            ADA,
        )
        .await
        .map_err(|failed| failed.to_string())?;
    Ok(Rep::decode(&bytes[..]).expect("decodes"))
}

async fn account(h: &Harness, name: &str) -> AccountRecord {
    let account: AccountRecord = ask(
        h,
        DEFINE_ACCOUNT,
        "meridian.v1.DefineAccountRequest",
        DefineAccountRequest {
            name: name.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    // Granted the instance the harness speaks as, so its links stand (W6.30,
    // contract v20); what a grant refuses is tested on its own.
    h.store
        .set_linkable_accounts(
            h.bus.instance_id(),
            std::slice::from_ref(&account.account_id),
            &[],
            &crate::store::Author::default(),
            1,
        )
        .unwrap();
    account
}

/// The harness's grant of an account withdrawn, so it may close (approved
/// 2026-10-14: an account still granted is refused).
fn ungranted(h: &Harness, account_id: &str) {
    h.store
        .set_linkable_accounts(
            h.bus.instance_id(),
            &[],
            &[account_id.to_string()],
            &crate::store::Author::default(),
            2,
        )
        .unwrap();
}

#[tokio::test]
async fn a_link_names_only_an_account_granted_its_instance_and_the_accounts_read_are_those() {
    // W6.30, contract v20 (the product owner, 2026-10-10): nothing by default.
    let h = harness("oms-1");
    reported(&h, true, declared(), 1).await;
    let granted = account(&h, "Growth").await;
    let other: AccountRecord = ask(
        &h,
        DEFINE_ACCOUNT,
        "meridian.v1.DefineAccountRequest",
        DefineAccountRequest {
            name: "Not granted".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let refused = link_for(&h, link_request("oms-1", &other.account_id, ""), ADA)
        .await
        .unwrap_err();
    assert!(
        refused.contains("not one a deployment admin granted"),
        "{refused}"
    );
    assert!(
        refused.contains(&format!(
            "[refusal-reason {}]",
            meridian_pb::v1::RefusalReason::AccountNotLinkable as i32
        )),
        "{refused}"
    );
    link_for(&h, link_request("oms-1", &granted.account_id, ""), ADA)
        .await
        .expect("a granted account links");
    let read: Accounts = ask(
        &h,
        ACCOUNTS,
        "meridian.v1.ListAccountsRequest",
        ListAccountsRequest {},
    )
    .await
    .unwrap();
    assert_eq!(
        read.accounts
            .iter()
            .map(|a| a.account_id.as_str())
            .collect::<Vec<_>>(),
        [granted.account_id.as_str()]
    );

    // The deployment admin grants the other through the dashboard's row; a
    // withdrawal removes no link; each its own record.
    let after: meridian_domain::v1::LinkableAccounts = ask(
        &h,
        SET_LINKABLE_ACCOUNTS,
        "meridian.v1.SetLinkableAccountsRequest",
        meridian_domain::v1::SetLinkableAccountsRequest {
            plugin_instance_id: "oms-1".into(),
            grant_account_ids: vec![other.account_id.clone()],
            withdraw_account_ids: vec![granted.account_id.clone()],
            note: "the income account moves here".into(),
        },
    )
    .await
    .unwrap();
    assert_eq!(after.account_ids, std::slice::from_ref(&other.account_id));
    assert_eq!(after.updated_by, ADA);
    assert!(records(&h)
        .await
        .links
        .iter()
        .any(|l| l.account_id == granted.account_id));
    let changes = h.store.linkable_accounts_changes("oms-1").unwrap();
    assert_eq!(
        changes.last().unwrap().granted,
        std::slice::from_ref(&other.account_id)
    );
    assert_eq!(
        changes.last().unwrap().withdrawn,
        std::slice::from_ref(&granted.account_id)
    );
    assert_eq!(
        changes.last().unwrap().note,
        "the income account moves here"
    );
    let missing = ask::<_, meridian_domain::v1::LinkableAccounts>(
        &h,
        SET_LINKABLE_ACCOUNTS,
        "meridian.v1.SetLinkableAccountsRequest",
        meridian_domain::v1::SetLinkableAccountsRequest {
            plugin_instance_id: "oms-1".into(),
            grant_account_ids: vec!["ACC-NOPE".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(missing.contains("grant_account_ids[0]"), "{missing}");
}

#[tokio::test]
async fn an_account_granted_and_withdrawn_in_one_change_is_refused_and_records_nothing() {
    // review-f6-writes 6: the store inserted it, deleted it and recorded
    // the change, and every repeat recorded it again.
    let h = harness("oms-1");
    reported(&h, true, declared(), 1).await;
    let account = account(&h, "Both ways").await;
    let before = h.store.linkable_accounts_changes("oms-1").unwrap().len();
    for _ in 0..2 {
        let refused = ask::<_, meridian_domain::v1::LinkableAccounts>(
            &h,
            SET_LINKABLE_ACCOUNTS,
            "meridian.v1.SetLinkableAccountsRequest",
            meridian_domain::v1::SetLinkableAccountsRequest {
                plugin_instance_id: "oms-1".into(),
                grant_account_ids: vec![account.account_id.clone()],
                withdraw_account_ids: vec![account.account_id.clone()],
                note: "both ways".into(),
            },
        )
        .await
        .unwrap_err();
        let at = refused.find("[refusal-status").expect("a refusal's status");
        assert_eq!(
            meridian_bus::read_refusal_status(&refused[at..]).map(|(s, f, _)| (s, f)),
            Some((
                meridian_bus::RefusalStatus::InvalidArgument,
                vec!["withdraw_account_ids[0]".to_string()]
            )),
            "{refused}"
        );
    }
    assert_eq!(
        h.store.linkable_accounts_changes("oms-1").unwrap().len(),
        before,
        "no change recorded"
    );
}

async fn user_group(h: &Harness) -> UserGroup {
    ask(
        h,
        DEFINE_USER_GROUP,
        "meridian.v1.DefineUserGroupRequest",
        DefineUserGroupRequest {
            user_group: Some(UserGroup {
                name: "Traders".into(),
                directory_groups: vec!["trading-desk".into()],
                ..Default::default()
            }),
        },
    )
    .await
    .unwrap()
}

async fn account_group(h: &Harness, accounts: &[&AccountRecord]) -> AccountGroup {
    ask(
        h,
        DEFINE_ACCOUNT_GROUP,
        "meridian.v1.DefineAccountGroupRequest",
        DefineAccountGroupRequest {
            account_group: Some(AccountGroup {
                name: "Growth".into(),
                account_ids: accounts.iter().map(|a| a.account_id.clone()).collect(),
                ..Default::default()
            }),
        },
    )
    .await
    .unwrap()
}

fn entry(level: AccessLevel) -> AccessEntry {
    AccessEntry {
        plugin_instance_id: "oms-1".into(),
        level: level as i32,
        role: "oms".into(),
    }
}

/// A length-delimited field, written by hand: what a sender built before a
/// field was reserved still writes.
fn length_delimited(number: u32, bytes: &[u8], into: &mut Vec<u8>) {
    prost::encoding::encode_key(number, prost::encoding::WireType::LengthDelimited, into);
    prost::encoding::encode_varint(bytes.len() as u64, into);
    into.extend_from_slice(bytes);
}

async fn access_group(h: &Harness, entries: Vec<AccessEntry>) -> Result<AccessGroup, String> {
    ask(
        h,
        DEFINE_ACCESS_GROUP,
        "meridian.v1.DefineAccessGroupRequest",
        DefineAccessGroupRequest {
            access_group: Some(AccessGroup {
                name: "Trading".into(),
                entries,
                ..Default::default()
            }),
        },
    )
    .await
}

async fn grant(
    h: &Harness,
    user: &str,
    accounts: &str,
    access: &str,
) -> Result<Permission, String> {
    ask(
        h,
        GRANT_PERMISSION,
        "meridian.v1.GrantPermissionRequest",
        GrantPermissionRequest {
            user_group_id: user.into(),
            account_group_id: accounts.into(),
            access_group_id: access.into(),
        },
    )
    .await
}

async fn records(h: &Harness) -> AccessRecords {
    ask(
        h,
        ACCESS_RECORDS,
        "meridian.v1.ReadAccessRecordsRequest",
        ReadAccessRecordsRequest {},
    )
    .await
    .unwrap()
}

async fn redeem(h: &Harness, as_whom: &str) -> RedeemClaimCodeReply {
    let (_, bytes) = h
        .bus
        .call_for(
            REDEEM_CLAIM_CODE,
            "meridian.v1.RedeemClaimCodeRequest",
            RedeemClaimCodeRequest {
                code: "7KQ2-MX4P-9RTD".into(),
                ..Default::default()
            }
            .encode_to_vec(),
            None,
            None,
            as_whom,
        )
        .await
        .unwrap();
    RedeemClaimCodeReply::decode(&bytes[..]).unwrap()
}

#[tokio::test]
async fn an_account_is_defined_renamed_and_closed_and_never_deleted() {
    let h = harness("dashboard-1");
    let created = account(&h, "Growth Fund").await;
    assert!(created.account_id.starts_with("ACC-"));
    assert_eq!(created.state, AccountState::Open as i32);

    let renamed: AccountRecord = ask(
        &h,
        DEFINE_ACCOUNT,
        "meridian.v1.DefineAccountRequest",
        DefineAccountRequest {
            account_id: created.account_id.clone(),
            name: "Growth".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(renamed.account_id, created.account_id);
    assert_eq!(renamed.created_at_ns, created.created_at_ns);

    ungranted(&h, &created.account_id);
    let closed: AccountRecord = ask(
        &h,
        CLOSE_ACCOUNT,
        "meridian.v1.CloseAccountRequest",
        CloseAccountRequest {
            account_id: created.account_id.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(closed.state, AccountState::Closed as i32);
    assert_eq!(records(&h).await.accounts.len(), 1);
}

async fn define(h: &Harness, request: DefineAccountRequest) -> Result<AccountRecord, String> {
    ask(
        h,
        DEFINE_ACCOUNT,
        "meridian.v1.DefineAccountRequest",
        request,
    )
    .await
}

#[tokio::test]
async fn an_account_carries_a_custodian_type_owner_and_note_each_edit_sets_whole() {
    // W6.3: free text and optional; an edit sets all four as given, so an
    // empty one clears it.
    let h = harness("dashboard-1");
    let created = define(
        &h,
        DefineAccountRequest {
            name: "Growth Fund".into(),
            custodian: " Fidelity ".into(),
            account_type: "Roth IRA".into(),
            owner: "Fund I".into(),
            note: "Opened for the 2026 rollover.".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(created.custodian, "Fidelity", "trimmed");
    assert_eq!(created.account_type, "Roth IRA");
    assert_eq!(created.owner, "Fund I");
    assert_eq!(created.note, "Opened for the 2026 rollover.");
    assert_eq!(records(&h).await.accounts, std::slice::from_ref(&created));

    let edited = define(
        &h,
        DefineAccountRequest {
            account_id: created.account_id.clone(),
            name: "Growth Fund".into(),
            custodian: "Fidelity".into(),
            account_type: "Roth IRA".into(),
            owner: "Fund II".into(),
            note: String::new(),
        },
    )
    .await
    .unwrap();
    assert_eq!(edited.owner, "Fund II");
    assert_eq!(edited.note, "", "left empty, cleared");
    assert_eq!(edited.created_at_ns, created.created_at_ns);
    assert_eq!(edited.state, AccountState::Open as i32);

    let cleared = define(
        &h,
        DefineAccountRequest {
            account_id: created.account_id.clone(),
            name: "Growth Fund".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        (
            cleared.custodian.as_str(),
            cleared.account_type.as_str(),
            cleared.owner.as_str(),
            cleared.note.as_str()
        ),
        ("", "", "", "")
    );
    assert_eq!(records(&h).await.accounts, [cleared]);
}

#[tokio::test]
async fn an_account_field_past_its_bound_is_refused_naming_it_and_nothing_changes() {
    // 200 characters each, the note 2,000; characters, not bytes.
    let h = harness("dashboard-1");
    let long_note = define(
        &h,
        DefineAccountRequest {
            name: "Growth".into(),
            custodian: "é".repeat(200),
            note: "n".repeat(2_000),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(long_note.note.chars().count(), 2_000, "kept whole");

    for (request, field) in [
        (
            DefineAccountRequest {
                custodian: "c".repeat(201),
                ..Default::default()
            },
            "an account's custodian is 201 characters",
        ),
        (
            DefineAccountRequest {
                account_type: "t".repeat(201),
                ..Default::default()
            },
            "an account's type is 201 characters",
        ),
        (
            DefineAccountRequest {
                owner: "o".repeat(201),
                ..Default::default()
            },
            "an account's owner is 201 characters",
        ),
        (
            DefineAccountRequest {
                note: "n".repeat(2_001),
                ..Default::default()
            },
            "an account's note is 2001 characters, and at most 2000 are kept",
        ),
    ] {
        let refused = define(
            &h,
            DefineAccountRequest {
                account_id: long_note.account_id.clone(),
                name: "Renamed".into(),
                ..request
            },
        )
        .await
        .unwrap_err();
        assert!(refused.contains(field), "{refused}");
    }
    assert_eq!(
        records(&h).await.accounts,
        [long_note],
        "no refused edit changed it"
    );
}

#[tokio::test]
async fn deployment_admin_is_built_in_and_cannot_be_edited() {
    let h = harness("dashboard-1");
    let refused: Result<AccessGroup, String> = ask(
        &h,
        DEFINE_ACCESS_GROUP,
        "meridian.v1.DefineAccessGroupRequest",
        DefineAccessGroupRequest {
            access_group: Some(AccessGroup {
                access_group_id: DEPLOYMENT_ADMIN.into(),
                name: "Everything".into(),
                ..Default::default()
            }),
        },
    )
    .await;
    assert!(refused.unwrap_err().contains("built in"));
    assert!(records(&h)
        .await
        .access_groups
        .iter()
        .any(|g| g.access_group_id == DEPLOYMENT_ADMIN && g.built_in));
}

#[tokio::test]
async fn an_access_entry_names_a_plugin_that_has_reported_and_a_level() {
    let h = harness("dashboard-1");
    assert!(access_group(&h, vec![entry(AccessLevel::Write)])
        .await
        .is_ok());
    assert!(access_group(&h, vec![entry(AccessLevel::Read)])
        .await
        .is_ok());

    let no_level = access_group(&h, vec![entry(AccessLevel::Unspecified)])
        .await
        .unwrap_err();
    assert!(no_level.contains("read, write or admin"), "{no_level}");

    let mut unknown = entry(AccessLevel::Read);
    unknown.plugin_instance_id = "never-reported".into();
    assert!(access_group(&h, vec![unknown])
        .await
        .unwrap_err()
        .contains("has reported"));
}

#[tokio::test]
async fn an_access_entry_naming_a_tag_is_refused_not_widened() {
    // decisions/026: a plugin declares no tags. A sender built before it
    // still writes one, in the field now reserved; decoding would drop it and
    // grant the whole plugin, so the conductor looks for it and refuses.
    let h = harness("dashboard-1");
    let mut tagged = entry(AccessLevel::Read).encode_to_vec();
    length_delimited(2, b"reporting", &mut tagged);
    let mut group = AccessGroup {
        name: "Tagged".into(),
        ..Default::default()
    }
    .encode_to_vec();
    length_delimited(3, &tagged, &mut group);
    let mut request = Vec::new();
    length_delimited(1, &group, &mut request);
    assert_eq!(
        DefineAccessGroupRequest::decode(&request[..])
            .unwrap()
            .access_group
            .unwrap()
            .entries,
        [entry(AccessLevel::Read)],
        "decoded, the tag is gone without a word"
    );

    let refused = h
        .bus
        .call_for(
            DEFINE_ACCESS_GROUP,
            "meridian.v1.DefineAccessGroupRequest",
            request,
            None,
            None,
            ADA,
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(
        refused.contains("no tag") && refused.contains("decisions/026"),
        "{refused}"
    );
    assert!(!records(&h)
        .await
        .access_groups
        .iter()
        .any(|g| g.name == "Tagged"));

    // The same entry without it is an ordinary one.
    let untagged = DefineAccessGroupRequest {
        access_group: Some(AccessGroup {
            name: "Plain".into(),
            entries: vec![entry(AccessLevel::Read)],
            ..Default::default()
        }),
    };
    assert_eq!(
        crate::rules::names_no_tag(&untagged.encode_to_vec()),
        Ok(())
    );
    assert!(
        crate::rules::names_no_tag(&[0x0a, 0x05]).is_err(),
        "truncated"
    );
}

#[tokio::test]
async fn a_permission_names_an_account_group_unless_it_is_to_deployment_admin() {
    let h = harness("dashboard-1");
    let traders = user_group(&h).await;
    let growth = account_group(&h, &[&account(&h, "Growth").await]).await;
    let trading = access_group(&h, vec![entry(AccessLevel::Write)])
        .await
        .unwrap();

    assert!(
        grant(&h, &traders.user_group_id, "", &trading.access_group_id)
            .await
            .is_err()
    );
    assert!(grant(
        &h,
        &traders.user_group_id,
        &growth.account_group_id,
        DEPLOYMENT_ADMIN
    )
    .await
    .is_err());
    assert!(grant(
        &h,
        &traders.user_group_id,
        &growth.account_group_id,
        &trading.access_group_id
    )
    .await
    .is_ok());
    assert!(grant(
        &h,
        &traders.user_group_id,
        &growth.account_group_id,
        &trading.access_group_id
    )
    .await
    .unwrap_err()
    .contains("already granted"));
}

#[tokio::test]
async fn the_last_permission_to_deployment_admin_cannot_be_withdrawn() {
    let h = harness("dashboard-1");
    *h.platform.redeem.lock().unwrap() = true;
    assert!(redeem(&h, ADA).await.redeemed);
    let first = records(&h).await.permissions[0].permission_id.clone();

    let withdraw = |id: String| {
        let h = &h;
        async move {
            ask::<_, RevokePermissionReply>(
                h,
                WITHDRAW_PERMISSION,
                "meridian.v1.RevokePermissionRequest",
                RevokePermissionRequest {
                    permission_id: id,
                    note: "no longer needed".into(),
                },
            )
            .await
            .unwrap()
        }
    };
    let refused = withdraw(first.clone()).await;
    assert!(!refused.withdrawn);
    assert_eq!(
        refused.refusal_reason,
        "the last permission to deployment admin"
    );

    let admins = records(&h).await.user_groups[0].user_group_id.clone();
    let second = grant(&h, &admins, "", DEPLOYMENT_ADMIN).await;
    assert!(second.is_err(), "the same triple twice is refused");
    let others = user_group(&h).await;
    grant(&h, &others.user_group_id, "", DEPLOYMENT_ADMIN)
        .await
        .unwrap();
    assert!(withdraw(first).await.withdrawn, "not the last one any more");
}

#[tokio::test]
async fn a_claim_code_makes_the_redeemer_the_first_deployment_admin_once() {
    let h = harness("dashboard-1");
    *h.platform.redeem.lock().unwrap() = true;

    let redeemed = redeem(&h, ADA).await;
    assert!(redeemed.redeemed);
    let after = records(&h).await;
    assert_eq!(after.user_groups[0].logins, [ADA]);
    assert_eq!(after.permissions[0].access_group_id, DEPLOYMENT_ADMIN);
    assert!(after.permissions[0].account_group_id.is_empty());

    let again = redeem(&h, "someone-else").await;
    assert!(!again.redeemed);
    assert_eq!(
        again.refusal_reason,
        "this deployment already has a deployment admin"
    );
    assert_eq!(
        h.platform.codes.lock().unwrap().len(),
        1,
        "refused before the platform was asked"
    );
}

#[tokio::test]
async fn a_claim_is_honoured_while_only_a_misspelt_group_holds_deployment_admin() {
    // design/a-misspelt-administrators-group (ruled 2026-10-10; H1, 586):
    // the wizard's directory group misspelt still writes the permission;
    // while no person signed in with it, a first-admin claim is honoured,
    // and the misspelt group is left for the new admin to correct.
    let h = harness("dashboard-1");
    let misspelt = UserGroup {
        user_group_id: "ug-wizard".into(),
        name: "Deployment admins".into(),
        directory_groups: vec!["meridain-admins".into()],
        logins: Vec::new(),
    };
    let permission = Permission {
        permission_id: "perm-wizard".into(),
        user_group_id: misspelt.user_group_id.clone(),
        account_group_id: String::new(),
        access_group_id: DEPLOYMENT_ADMIN.into(),
    };
    assert!(h
        .store
        .install_first_admin(&misspelt, &[permission], &crate::Author::default(), 0)
        .unwrap());
    *h.platform.redeem.lock().unwrap() = true;

    let redeemed = redeem(&h, ADA).await;
    assert!(redeemed.redeemed, "{}", redeemed.refusal_reason);
    let after = records(&h).await;
    assert_eq!(after.user_groups.len(), 2, "the misspelt group stays");
    assert!(after.user_groups.iter().any(|group| group.logins == [ADA]));

    let again = redeem(&h, "someone-else").await;
    assert!(!again.redeemed);
    assert_eq!(
        again.refusal_reason,
        "this deployment already has a deployment admin"
    );
}

#[test]
fn a_claim_is_refused_once_a_person_signed_in_with_the_admins_group() {
    let store = MemoryStore::new();
    assert!(install_named_administrator(&store, &FixedClock, "meridian-admins", "").unwrap());
    store
        .record_sign_in(&SignInRecord {
            subject: ADA.into(),
            display_name: "Ada".into(),
            directory_groups: vec!["meridian-admins".into()],
            signed_in_at_ns: 1,
        })
        .unwrap();
    let group = UserGroup {
        user_group_id: "ug-claimed".into(),
        name: "Deployment admins".into(),
        directory_groups: Vec::new(),
        logins: vec!["someone-else".into()],
    };
    let permission = Permission {
        permission_id: "perm-claimed".into(),
        user_group_id: group.user_group_id.clone(),
        account_group_id: String::new(),
        access_group_id: DEPLOYMENT_ADMIN.into(),
    };
    assert!(!store
        .install_claimed_admin(&group, &[permission], &crate::Author::default(), 2)
        .unwrap());
    assert_eq!(store.snapshot().unwrap().records.user_groups.len(), 1);
}

#[tokio::test]
async fn a_refused_or_anonymous_claim_installs_nobody() {
    let h = harness("dashboard-1");
    let refused = redeem(&h, ADA).await;
    assert!(!refused.redeemed);
    assert_eq!(refused.refusal_reason, "expired");

    *h.platform.redeem.lock().unwrap() = true;
    let anonymous = redeem(&h, "").await;
    assert!(!anonymous.redeemed);
    assert!(records(&h).await.permissions.is_empty());
}

#[tokio::test]
async fn a_reset_code_is_honoured_with_nobody_signed_in_and_makes_nobody_anything() {
    // W6.16: whoever holds one cannot sign in. The platform's answer goes
    // back; what it resets is the dashboard's to do.
    let h = harness("dashboard-1");
    *h.platform.redeem.lock().unwrap() = true;
    let (_, bytes) = h
        .bus
        .call_for(
            REDEEM_CLAIM_CODE,
            "meridian.v1.RedeemClaimCodeRequest",
            RedeemClaimCodeRequest {
                code: "7KQ2-MX4P-9RTD".into(),
                purpose: ClaimCodePurpose::ResetLocalAdmin as i32,
            }
            .encode_to_vec(),
            None,
            None,
            "",
        )
        .await
        .unwrap();
    assert!(RedeemClaimCodeReply::decode(&bytes[..]).unwrap().redeemed);
    assert!(
        records(&h).await.permissions.is_empty(),
        "nobody was made anything"
    );
}

#[tokio::test]
async fn a_change_is_announced_to_the_plugins_it_moved_and_carries_no_setting() {
    let h = harness("dashboard-1");
    let mut changes = h.bus.subscribe_every(PLUGIN_CONFIGURATION_CHANGED);
    let traders = user_group(&h).await;
    let growth = account_group(&h, &[&account(&h, "Growth").await]).await;
    let trading = access_group(&h, vec![entry(AccessLevel::Write)])
        .await
        .unwrap();
    grant(
        &h,
        &traders.user_group_id,
        &growth.account_group_id,
        &trading.access_group_id,
    )
    .await
    .unwrap();

    let delivery = tokio::time::timeout(Duration::from_secs(2), changes.recv())
        .await
        .expect("announced")
        .expect("open");
    let event = PluginConfigurationChangedEvent::decode(&delivery.envelope.payload[..]).unwrap();
    assert_eq!(event.plugin_instance_id, "oms-1");
    assert_eq!(
        delivery.envelope.payload_type,
        "meridian.v1.PluginConfigurationChangedEvent"
    );

    // Defining a user group moves no plugin's configuration, so says nothing.
    user_group(&h).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(200), changes.recv())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_sidecar_is_told_its_own_plugins_configuration_and_no_other() {
    let h = harness("oms-1");
    let traders = user_group(&h).await;
    let growth_account = account(&h, "Growth").await;
    let growth = account_group(&h, &[&growth_account]).await;
    let trading = access_group(&h, vec![entry(AccessLevel::Read)])
        .await
        .unwrap();
    grant(
        &h,
        &traders.user_group_id,
        &growth.account_group_id,
        &trading.access_group_id,
    )
    .await
    .unwrap();
    let _: ExternalAccountLink = ask(
        &h,
        LINK_EXTERNAL_ACCOUNT,
        "meridian.v1.LinkExternalAccountRequest",
        LinkExternalAccountRequest {
            plugin_instance_id: "oms-1".into(),
            external_account_id: "st-4471".into(),
            account_id: growth_account.account_id.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let configured: PluginConfiguration = ask(
        &h,
        PLUGIN_CONFIGURATION,
        "meridian.v1.ReadPluginConfigurationRequest",
        ReadPluginConfigurationRequest {},
    )
    .await
    .unwrap();
    assert_eq!(
        configured.plugin_instance_id, "oms-1",
        "answered for the instance that asked"
    );
    assert_eq!(
        configured.read_account_ids,
        std::slice::from_ref(&growth_account.account_id)
    );
    // Read through the permission; written through the link, which is the
    // plugin's right to the one account it names (W4.11, W6.4).
    assert_eq!(
        configured.write_account_ids,
        std::slice::from_ref(&growth_account.account_id)
    );
    assert_eq!(configured.links.len(), 1);

    // And with the records the dashboard reads, so it can tell which of the
    // accounts a connector reports have no link (W2.8, W6.4).
    let read = records(&h).await;
    assert_eq!(read.links.len(), 1);
    assert_eq!(read.links[0].external_account_id, "st-4471");
    assert_eq!(read.links[0].account_id, growth_account.account_id);
}

/// v31a, item 3 (the access audit's mismatch 1): a sidecar's configuration,
/// secret settings opened, is answered for the instance whose credential
/// asked -- the owner of the request's reply inbox -- and a request naming
/// another instance as its sender is refused, nothing told.
/// INTERIM(v32): deleted with the reply-inbox check.
#[test]
fn a_configuration_asked_as_another_instance_is_refused() {
    use meridian_bus::inbox::within_asker;
    let asked = |claimed: &str| meridian_bus::Envelope {
        meta: Some(meridian_bus::MessageMeta {
            publisher_instance_id: claimed.into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let forged = within_asker(Some("custody-test-1".into()), || {
        crate::service::asking_plugin(&asked("oms-1"))
    });
    let refused = forged.expect_err("a forged sender is refused");
    assert!(
        refused.contains("publisher_instance_id"),
        "the refusal names the field: {refused}"
    );
    // Contract 31 (P31b-0, item 4): REFUSAL_REASON_SENDER_MISMATCH.
    assert_eq!(
        meridian_bus::read_refusal(&refused).map(|(reason, _)| reason),
        Some(meridian_pb::v1::RefusalReason::SenderMismatch as i32),
        "{refused}"
    );
    assert_eq!(
        meridian_bus::refusal_fields(&refused),
        vec!["publisher_instance_id".to_string()]
    );
    assert_eq!(
        within_asker(Some("oms-1".into()), || crate::service::asking_plugin(
            &asked("oms-1")
        )),
        Ok("oms-1".to_string())
    );
    assert!(within_asker(Some(String::new()), || {
        crate::service::asking_plugin(&asked("oms-1"))
    })
    .is_err());
    // In this process, not by the broker: as before.
    assert_eq!(
        within_asker(None, || crate::service::asking_plugin(&asked("oms-1"))),
        Ok("oms-1".to_string())
    );
}

#[tokio::test]
async fn a_sidecar_is_told_the_accounts_its_links_name_and_when_one_is_renamed() {
    // W4.11: the plugin's links reach it with each account's name, so a
    // rename is a change to its configuration, announced like any other.
    let h = harness("oms-1");
    let linked_account = account(&h, "Growth").await;
    let other = account(&h, "Income").await;
    link_for(
        &h,
        link_request("oms-1", &linked_account.account_id, ""),
        ADA,
    )
    .await
    .unwrap();

    async fn told(h: &Harness) -> PluginConfiguration {
        ask(
            h,
            PLUGIN_CONFIGURATION,
            "meridian.v1.ReadPluginConfigurationRequest",
            ReadPluginConfigurationRequest {},
        )
        .await
        .unwrap()
    }
    let configured = told(&h).await;
    assert_eq!(
        configured.linked_accounts,
        std::slice::from_ref(&linked_account),
        "the account its link names, and no other"
    );

    let mut announced = h.bus.subscribe_every(PLUGIN_CONFIGURATION_CHANGED);
    let rename = |account_id: &str, name: &str| DefineAccountRequest {
        account_id: account_id.into(),
        name: name.into(),
        ..Default::default()
    };
    let _: AccountRecord = ask(
        &h,
        DEFINE_ACCOUNT,
        "meridian.v1.DefineAccountRequest",
        rename(&other.account_id, "Income Fund"),
    )
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(200), announced.recv())
            .await
            .is_err(),
        "an account no link names moves no plugin"
    );

    let _: AccountRecord = ask(
        &h,
        DEFINE_ACCOUNT,
        "meridian.v1.DefineAccountRequest",
        rename(&linked_account.account_id, "Growth (joint)"),
    )
    .await
    .unwrap();
    let event = tokio::time::timeout(Duration::from_secs(2), announced.recv())
        .await
        .expect("announced")
        .unwrap();
    let event = PluginConfigurationChangedEvent::decode(&event.envelope.payload[..]).unwrap();
    assert_eq!(event.plugin_instance_id, "oms-1");
    assert_eq!(told(&h).await.linked_accounts[0].name, "Growth (joint)");
}

fn link_request(plugin: &str, account: &str, new_name: &str) -> LinkExternalAccountRequest {
    LinkExternalAccountRequest {
        plugin_instance_id: plugin.into(),
        external_account_id: "st-1".into(),
        account_id: account.into(),
        new_account_name: new_name.into(),
        ..Default::default()
    }
}

/// The review of v31a-core-2, F3: a link naming a new account is a deployment
/// admin's, so ADA is made one -- by her login, and anybody who signed in in
/// `meridian-admins` by that group -- as a claim code or the first run makes
/// the first admin.
fn ada_is_a_deployment_admin(h: &Harness) {
    let group = UserGroup {
        user_group_id: "ug-admins".into(),
        name: "Deployment admins".into(),
        directory_groups: vec!["meridian-admins".into()],
        logins: vec![ADA.into()],
    };
    let permission = Permission {
        permission_id: "perm-admins".into(),
        user_group_id: group.user_group_id.clone(),
        account_group_id: String::new(),
        access_group_id: DEPLOYMENT_ADMIN.into(),
    };
    assert!(h
        .store
        .install_first_admin(&group, &[permission], &crate::Author::default(), 0)
        .unwrap());
}

/// A link as a plugin's sidecar sends it: from the plugin, for `by`.
async fn link_for(
    h: &Harness,
    request: LinkExternalAccountRequest,
    by: &str,
) -> Result<ExternalAccountLink, String> {
    let (_, bytes) = h
        .bus
        .call_for(
            LINK_EXTERNAL_ACCOUNT,
            "meridian.v1.LinkExternalAccountRequest",
            request.encode_to_vec(),
            None,
            None,
            by,
        )
        .await
        .map_err(|failed| failed.to_string())?;
    Ok(ExternalAccountLink::decode(&bytes[..]).expect("decodes"))
}

#[tokio::test]
async fn a_link_needs_a_plugin_that_has_reported_and_an_open_account() {
    let ghost = harness("ghost-1");
    ada_is_a_deployment_admin(&ghost);
    let unknown = link_for(&ghost, link_request("ghost-1", "", "A new one"), ADA).await;
    assert!(unknown.unwrap_err().contains("plugin that has reported"));

    let h = harness("oms-1");
    let open = account(&h, "Growth").await;
    ungranted(&h, &open.account_id);
    let _: AccountRecord = ask(
        &h,
        CLOSE_ACCOUNT,
        "meridian.v1.CloseAccountRequest",
        CloseAccountRequest {
            account_id: open.account_id.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let closed = link_for(&h, link_request("oms-1", &open.account_id, ""), ADA).await;
    assert!(closed.unwrap_err().contains("closed"));
    let missing = link_for(&h, link_request("oms-1", "ACC-NONE", ""), ADA).await;
    assert!(missing
        .unwrap_err()
        .contains("there is no account ACC-NONE"));
}

#[tokio::test]
async fn an_expected_link_refusal_carries_its_category_and_the_field() {
    // Contract v25 (the v24 tutorial walk): never a handler's failure with
    // no category, so the plugin reads a refusal naming the field.
    let h = harness("oms-1");
    ada_is_a_deployment_admin(&h);
    let detail = |failed: String| {
        let at = failed.find("[refusal-status").expect("a refusal's status");
        failed[at..].to_string()
    };
    for (request, by, status, field) in [
        (
            link_request("oms-1", "ACC-NONE", ""),
            ADA,
            meridian_bus::RefusalStatus::InvalidArgument,
            &["account_id"][..],
        ),
        (
            link_request("oms-1", "ACC-1", "Both"),
            ADA,
            meridian_bus::RefusalStatus::InvalidArgument,
            &["account_id", "new_account_name"][..],
        ),
    ] {
        let failed = detail(link_for(&h, request, by).await.unwrap_err());
        let (said, fields, _) = meridian_bus::read_refusal_status(&failed).expect("readable");
        assert_eq!(said, status, "{failed}");
        assert_eq!(fields, field, "{failed}");
    }
    // Contract 31 (P31b-0, item 4): a link naming another plugin is
    // REFUSAL_REASON_SENDER_MISMATCH, naming the field.
    let failed = link_for(&h, link_request("other-1", "", "A new one"), ADA)
        .await
        .unwrap_err();
    let at = failed.find("[refusal-reason").expect("a refusal's reason");
    assert_eq!(
        meridian_bus::read_refusal(&failed[at..]).map(|(reason, _)| reason),
        Some(meridian_pb::v1::RefusalReason::SenderMismatch as i32),
        "{failed}"
    );
    assert_eq!(
        meridian_bus::refusal_fields(&failed[at..]),
        vec!["plugin_instance_id".to_string()]
    );
}

#[tokio::test]
async fn a_link_naming_a_new_account_creates_and_links_it_in_one_step() {
    // W6.4: from the plugin's own admin page, for the deployment admin.
    let h = harness("oms-1");
    ada_is_a_deployment_admin(&h);
    let mut announced = h.bus.subscribe_every(PLUGIN_CONFIGURATION_CHANGED);
    let linked = link_for(&h, link_request("oms-1", "", "  Fidelity Brokerage "), ADA)
        .await
        .unwrap();
    assert!(
        !linked.account_id.is_empty(),
        "the reply names the new account"
    );
    let read = records(&h).await;
    let made = read
        .accounts
        .iter()
        .find(|a| a.account_id == linked.account_id)
        .expect("the account exists");
    assert_eq!(made.name, "Fidelity Brokerage");
    assert_eq!(made.state, AccountState::Open as i32);
    assert_eq!(read.links, std::slice::from_ref(&linked));
    assert_eq!(linked.plugin_instance_id, "oms-1");
    assert_eq!(linked.external_account_id, "st-1");
    let event = tokio::time::timeout(Duration::from_secs(2), announced.recv())
        .await
        .expect("announced")
        .unwrap();
    let event = PluginConfigurationChangedEvent::decode(&event.envelope.payload[..]).unwrap();
    assert_eq!(event.plugin_instance_id, "oms-1", "its sidecar is told");

    // The link is the plugin's right to the account (W4.11).
    let configured: PluginConfiguration = ask(
        &h,
        PLUGIN_CONFIGURATION,
        "meridian.v1.ReadPluginConfigurationRequest",
        ReadPluginConfigurationRequest {},
    )
    .await
    .unwrap();
    assert_eq!(
        configured.write_account_ids,
        std::slice::from_ref(&linked.account_id)
    );

    // Neither name removes it, and the account stays: records outlive links.
    let unlinked = link_for(&h, link_request("oms-1", "", ""), ADA)
        .await
        .unwrap();
    assert_eq!(unlinked.account_id, "");
    let read = records(&h).await;
    assert!(read.links.is_empty());
    assert!(read
        .accounts
        .iter()
        .any(|a| a.account_id == linked.account_id));
}

#[tokio::test]
async fn a_new_account_made_by_a_link_carries_what_the_plugin_sent_of_it() {
    // W6.4: the plugin pre-fills the custodian and type from the venue, and
    // the admin may change them; held to W6.3's bounds.
    let h = harness("oms-1");
    ada_is_a_deployment_admin(&h);
    let linked = link_for(
        &h,
        LinkExternalAccountRequest {
            new_account_custodian: "Fidelity".into(),
            new_account_type: " Roth IRA ".into(),
            new_account_owner: "Fund I".into(),
            new_account_note: "Linked from SnapTrade.".into(),
            ..link_request("oms-1", "", "Fidelity Brokerage")
        },
        ADA,
    )
    .await
    .unwrap();
    let read = records(&h).await;
    let made = read
        .accounts
        .iter()
        .find(|a| a.account_id == linked.account_id)
        .expect("the account exists");
    assert_eq!(made.custodian, "Fidelity");
    assert_eq!(made.account_type, "Roth IRA");
    assert_eq!(made.owner, "Fund I");
    assert_eq!(made.note, "Linked from SnapTrade.");

    let too_long = link_for(
        &h,
        LinkExternalAccountRequest {
            new_account_note: "n".repeat(2_001),
            ..link_request("oms-1", "", "Another")
        },
        ADA,
    )
    .await;
    assert!(too_long
        .unwrap_err()
        .contains("a new account's note is 2001 characters"));
    assert_eq!(
        records(&h).await.accounts.len(),
        1,
        "refused, so nothing was made or linked"
    );
}

#[tokio::test]
async fn a_new_accounts_fields_are_ignored_when_the_link_names_an_existing_one() {
    // They describe a new account; an existing one is edited only by W6.3.
    let h = harness("oms-1");
    let growth = account(&h, "Growth").await;
    let linked = link_for(
        &h,
        LinkExternalAccountRequest {
            new_account_custodian: "Fidelity".into(),
            new_account_note: "n".repeat(2_001),
            ..link_request("oms-1", &growth.account_id, "")
        },
        ADA,
    )
    .await
    .unwrap();
    assert_eq!(linked.account_id, growth.account_id);
    assert_eq!(records(&h).await.accounts, [growth], "unchanged");
}

#[tokio::test]
async fn a_link_naming_both_an_account_and_a_new_one_is_refused_and_changes_nothing() {
    let h = harness("oms-1");
    ada_is_a_deployment_admin(&h);
    let growth = account(&h, "Growth").await;
    let both = link_for(
        &h,
        link_request("oms-1", &growth.account_id, "Another"),
        ADA,
    )
    .await;
    assert!(both.unwrap_err().contains("not both"));
    let blank = link_for(&h, link_request("oms-1", "", "   "), ADA).await;
    assert!(blank
        .unwrap_err()
        .contains("a new account's name is required"));
    let read = records(&h).await;
    assert_eq!(read.accounts.len(), 1, "no account was made");
    assert!(read.links.is_empty());
}

#[tokio::test]
async fn a_link_naming_a_new_account_is_refused_for_anybody_but_a_deployment_admin() {
    // The review of v31a-core-2, F3 (decision 47): a link naming a new account
    // creates it and grants it to the plugin, an access change. Sent by a
    // plugin's credential for a person who is not a deployment admin -- past
    // the sidecar's own check, as a raw client may -- the conductor refuses
    // it, and nothing is made, linked or granted.
    let h = harness("oms-1");
    ada_is_a_deployment_admin(&h);
    let failed = link_for(&h, link_request("oms-1", "", "Mine now"), "someone")
        .await
        .unwrap_err();
    let at = failed.find("[refusal-status").expect("a refusal's status");
    let (said, fields, words) = meridian_bus::read_refusal_status(&failed[at..]).expect("readable");
    assert_eq!(
        said,
        meridian_bus::RefusalStatus::PermissionDenied,
        "{failed}"
    );
    assert_eq!(fields, ["new_account_name"], "{failed}");
    // The second review of v31a-core-2, finding 4: the conductor reads the
    // directory groups of the person's latest stored sign-in, so a lost or
    // late one refuses an admin by group, who is told to sign in again.
    assert!(words.contains("sign in again"), "{words}");
    let read = records(&h).await;
    assert!(read.accounts.is_empty(), "no account was made");
    assert!(read.links.is_empty(), "nothing was linked");
    assert!(
        h.store
            .snapshot()
            .unwrap()
            .linkable
            .get("oms-1")
            .is_none_or(|granted| granted.account_ids.is_empty()),
        "nothing was granted"
    );

    // A link naming an account that exists stays the plugin admin's (W4.9),
    // which the sidecar checks.
    let growth = account(&h, "Growth").await;
    let linked = link_for(&h, link_request("oms-1", &growth.account_id, ""), "someone")
        .await
        .unwrap();
    assert_eq!(linked.account_id, growth.account_id);
}

#[tokio::test]
async fn a_new_account_link_passes_for_a_deployment_admin_by_login_or_directory_group_alone() {
    // The review of v31a-core-2, F3: the conductor's check, for a call made
    // by no delegation, passes a deployment admin by login and one by the
    // directory groups their latest sign-in stored, and nobody else. Whether
    // it holds them as the dashboard does is the runtime's
    // `wiring::the_conductor_holds_a_deployment_admin_as_the_dashboard_does`
    // (the second review, finding 5), where both crates are seen.
    let h = harness("oms-1");
    ada_is_a_deployment_admin(&h);
    for (subject, groups) in [
        ("grace", vec!["meridian-admins".to_string()]),
        ("someone", vec!["trading-desk".to_string()]),
    ] {
        h.store
            .record_sign_in(&SignInRecord {
                subject: subject.into(),
                display_name: subject.into(),
                directory_groups: groups,
                signed_in_at_ns: 1,
            })
            .unwrap();
    }
    for (subject, admin) in [(ADA, true), ("grace", true), ("someone", false)] {
        let linked = link_for(&h, link_request("oms-1", "", subject), subject).await;
        assert_eq!(linked.is_ok(), admin, "{subject}: {linked:?}");
    }
}

#[tokio::test]
async fn a_link_is_a_deployment_admins_act_on_the_plugins_own_accounts() {
    // Sent for nobody, it is refused: there is nobody to record it as.
    let h = harness("oms-1");
    let growth = account(&h, "Growth").await;
    let nobody = link_for(&h, link_request("oms-1", &growth.account_id, ""), "").await;
    assert!(nobody.unwrap_err().contains("sent for nobody"));
    // A plugin names only its own external accounts, whatever it sends.
    let other = link_for(&h, link_request("snaptrade-1", &growth.account_id, ""), ADA).await;
    assert!(other
        .unwrap_err()
        .contains("only its own external accounts"));
    assert!(records(&h).await.links.is_empty());
}

#[tokio::test]
async fn the_deployments_accounts_are_read_for_a_deployment_admin_with_what_describes_them() {
    let h = harness("oms-1");
    let growth = define(
        &h,
        DefineAccountRequest {
            name: "Growth".into(),
            custodian: "Fidelity".into(),
            account_type: "Roth IRA".into(),
            owner: "Fund I".into(),
            note: "Rollover, 2026.".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    h.store
        .set_linkable_accounts(
            h.bus.instance_id(),
            std::slice::from_ref(&growth.account_id),
            &[],
            &crate::store::Author::default(),
            1,
        )
        .unwrap();
    // Closed before contract v24, its grant left standing (a closure since
    // is refused while granted): still read, closed.
    let old = account(&h, "Old income").await;
    h.store
        .put_account(&AccountRecord {
            state: AccountState::Closed as i32,
            ..old.clone()
        })
        .unwrap();
    let read: Accounts = ask(
        &h,
        ACCOUNTS,
        "meridian.v1.ListAccountsRequest",
        ListAccountsRequest {},
    )
    .await
    .unwrap();
    let said: Vec<(&str, &str, i32)> = read
        .accounts
        .iter()
        .map(|a| (a.account_id.as_str(), a.name.as_str(), a.state))
        .collect();
    assert_eq!(
        said,
        [
            (
                growth.account_id.as_str(),
                "Growth",
                AccountState::Open as i32
            ),
            (
                old.account_id.as_str(),
                "Old income",
                AccountState::Closed as i32
            ),
        ]
    );
    assert_eq!(
        read.accounts[0], growth,
        "its custodian, type, owner and note with it, so a plugin can tell accounts apart"
    );
    let for_nobody = h
        .bus
        .call(
            ACCOUNTS,
            "meridian.v1.ListAccountsRequest",
            ListAccountsRequest {}.encode_to_vec(),
            None,
            None,
        )
        .await;
    let refused = for_nobody
        .expect_err("for nobody, nothing is answered")
        .to_string();
    assert!(refused.contains("permission-denied"), "{refused}");
}

/// The book reads every account's record as itself, to place a new one by
/// its owner label (step 3d; ListAccounts, ruled 2026-11-13):
/// told by the bus identity it arrived on. The same unscoped read from any
/// other instance is refused PERMISSION_DENIED.
#[tokio::test]
async fn the_book_reads_every_account_as_itself_and_no_one_else_reads_them_for_nobody() {
    assert_eq!(
        crate::service::book_beside("meridian-runtime-conductor").as_deref(),
        Some("meridian-runtime-bor")
    );
    assert_eq!(
        crate::service::book_beside("conductor-1").as_deref(),
        Some("bor-1")
    );
    assert_eq!(crate::service::book_beside("dashboard-1"), None);
    for (instance, answered) in [
        (crate::service::BOOK, true),
        ("oms-1", false),
        ("snaptrade-1", false),
    ] {
        let h = harness(instance);
        let fund = define(
            &h,
            DefineAccountRequest {
                name: "Growth".into(),
                owner: "Fund I".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let plain = account(&h, "Income").await;
        let asked = h
            .bus
            .call(
                ACCOUNTS,
                "meridian.v1.ListAccountsRequest",
                ListAccountsRequest {}.encode_to_vec(),
                None,
                None,
            )
            .await;
        if answered {
            let (_, bytes) = asked.expect("the book reads as itself");
            let read = Accounts::decode(&bytes[..]).unwrap();
            assert_eq!(
                read.accounts,
                [fund.clone(), plain.clone()],
                "every account, owner included"
            );
        } else {
            let refused = asked
                .expect_err("an unscoped read from another instance")
                .to_string();
            assert!(
                refused.contains("permission-denied"),
                "{instance}: {refused}"
            );
        }
    }
}

#[tokio::test]
async fn a_sign_in_is_kept_and_the_latest_one_stands() {
    let h = harness("dashboard-1");
    for (groups, at) in [(vec!["ops"], 5_i64), (vec!["trading-desk"], 9)] {
        h.bus
            .publish(
                PERSON_SIGNED_IN,
                "meridian.v1.SignInRecord",
                SignInRecord {
                    subject: ADA.into(),
                    display_name: "Ada".into(),
                    directory_groups: groups.into_iter().map(String::from).collect(),
                    signed_in_at_ns: at,
                }
                .encode_to_vec(),
                None,
                None,
            )
            .unwrap();
    }
    let seen = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let people = records(&h).await.people;
            if people.first().is_some_and(|p| p.signed_in_at_ns == 9) {
                return people;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("recorded");
    assert_eq!(seen.len(), 1);
    assert_eq!(
        seen[0].directory_groups,
        ["trading-desk"],
        "never merged across sign-ins"
    );
}

#[tokio::test]
async fn a_bundle_is_forwarded_exactly_as_approved() {
    let h = harness("dashboard-1");
    let bundle = DiagnosticBundle {
        bundle_id: "DB-1".into(),
        assembled_at_ns: 3,
        items: vec![],
        deployment_id: String::new(),
    };
    let receipt: DiagnosticBundleReceipt = ask(
        &h,
        SEND_DIAGNOSTIC_BUNDLE,
        "meridian.v1.DiagnosticBundle",
        bundle.clone(),
    )
    .await
    .unwrap();
    assert_eq!(receipt.bundle_id, "DB-1");
    assert_eq!(
        h.platform.bundles.lock().unwrap().as_slice(),
        std::slice::from_ref(&bundle)
    );
}

// ── W7.6: the administrator the wizard named ────────────────────────────────

#[test]
fn the_administrator_the_wizard_named_gets_the_permission() {
    let store = MemoryStore::new();

    let written = install_named_administrator(&store, &FixedClock, "meridian-admins", "").unwrap();

    assert!(written);
    let records = store.snapshot().unwrap().records;
    let group = records
        .user_groups
        .iter()
        .find(|g| g.directory_groups == vec!["meridian-admins".to_string()])
        .expect("a user group naming the directory group");
    assert!(
        records.permissions.iter().any(|p| {
            p.user_group_id == group.user_group_id && p.access_group_id == DEPLOYMENT_ADMIN
        }),
        "an ordinary permission, audited by reading the same table as every other grant"
    );
}

#[test]
fn a_local_account_is_named_by_its_login_instead() {
    let store = MemoryStore::new();

    assert!(install_named_administrator(&store, &FixedClock, "", "ada").unwrap());

    let records = store.snapshot().unwrap().records;
    assert_eq!(
        records
            .user_groups
            .iter()
            .find(|g| !g.logins.is_empty())
            .map(|g| g.logins.clone()),
        Some(vec!["ada".to_string()])
    );
}

#[test]
fn it_is_written_once_however_often_the_conductor_restarts() {
    // The conductor calls this every start, because it cannot know which one
    // is the first after the wizard. Writing twice would leave a deployment
    // with two groups arguing about who administers it.
    let store = MemoryStore::new();

    assert!(install_named_administrator(&store, &FixedClock, "meridian-admins", "").unwrap());
    assert!(!install_named_administrator(&store, &FixedClock, "meridian-admins", "").unwrap());

    let records = store.snapshot().unwrap().records;
    assert_eq!(
        records.permissions.len(),
        2,
        "deployment admin and All plugins (admin), once"
    );
}

#[test]
fn an_administrator_who_arrived_another_way_is_left_alone() {
    // A claim code redeemed before the conductor restarted, say. The store
    // refuses the write when a deployment admin exists, which is what makes
    // this safe to call unconditionally.
    let store = MemoryStore::new();
    let group = UserGroup {
        user_group_id: "ug-existing".into(),
        name: "Deployment admins".into(),
        directory_groups: Vec::new(),
        logins: vec![ADA.into()],
    };
    let permission = Permission {
        permission_id: "perm-existing".into(),
        user_group_id: group.user_group_id.clone(),
        account_group_id: String::new(),
        access_group_id: DEPLOYMENT_ADMIN.into(),
    };
    store
        .install_first_admin(
            &group,
            std::slice::from_ref(&permission),
            &crate::Author::default(),
            0,
        )
        .unwrap();

    assert!(!install_named_administrator(&store, &FixedClock, "meridian-admins", "").unwrap());
    assert_eq!(store.snapshot().unwrap().records.permissions.len(), 1);
}

#[test]
fn naming_nobody_writes_nothing() {
    let store = MemoryStore::new();

    assert!(!install_named_administrator(&store, &FixedClock, "  ", "").unwrap());

    assert!(store.snapshot().unwrap().records.permissions.is_empty());
}

// ── Plugin settings (W4.8, W6.11) ───────────────────────────────────────────

/// Obviously not a real credential, and long enough to find in bytes.
const SECRET: &str = "sk-test-not-a-real-key-7f3a";

fn contains(haystack: &[u8], needle: &str) -> bool {
    haystack
        .windows(needle.len())
        .any(|w| w == needle.as_bytes())
}

fn declaration(name: &str, kind: SettingType, required: bool, secret: bool) -> SettingDeclaration {
    SettingDeclaration {
        name: name.into(),
        r#type: kind as i32,
        required,
        secret,
        description: format!("what {name} is"),
        ..Default::default()
    }
}

/// What oms-1 declares: a choice of key, a required secret, a number and a
/// switch.
fn declared() -> Vec<SettingDeclaration> {
    let choice = |value: &str| SettingChoice {
        value: value.into(),
        label: format!("{value} key"),
        ..Default::default()
    };
    vec![
        SettingDeclaration {
            choices: vec![choice("personal"), choice("commercial")],
            ..declaration("key_type", SettingType::Choice, true, false)
        },
        declaration("api_key", SettingType::String, true, true),
        declaration("poll_minutes", SettingType::Integer, false, false),
        declaration("synthetic", SettingType::Boolean, false, false),
    ]
}

/// oms-1's sidecar reports it, and the conductor has kept the report.
async fn reported(h: &Harness, registered: bool, declared: Vec<SettingDeclaration>, at: i64) {
    reported_by(h, "oms-1", registered, declared, at).await
}

/// A report about oms-1, published on the bus as `publisher`.
async fn reported_by(
    h: &Harness,
    publisher: &str,
    registered: bool,
    declared: Vec<SettingDeclaration>,
    at: i64,
) {
    let sidecar = Bus::single(
        publisher,
        h.backend.clone(),
        Arc::new(meridian_clock::SystemClock),
    );
    let report = PluginReport {
        plugin_instance_id: "oms-1".into(),
        roles: vec!["oms".into()],
        registered,
        declared_settings: declared.clone(),
        reported_at_ns: at,
        ..Default::default()
    };
    sidecar
        .publish(
            PLUGIN_REPORT,
            "meridian.v1.PluginReport",
            report.encode_to_vec(),
            None,
            None,
        )
        .unwrap();
    let own = publisher == "oms-1";
    for _ in 0..200 {
        let snapshot = h.store.snapshot().unwrap();
        let heard = snapshot
            .plugins
            .iter()
            .any(|p| p.plugin_instance_id == "oms-1" && p.last_reported_at_ns == at);
        let kept =
            !registered || !own || snapshot.declared_settings.get("oms-1") == Some(&declared);
        if heard && kept {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("the report was not kept");
}

/// Review c5c L8: the conductor's trigger of the copy's record. oms-1's
/// launch copied its own claim, the launcher answering at 50: a report from
/// another publisher about it records nothing, nor one not registered; its
/// own sidecar's registered report records it once, on the launch that
/// copied (item 30).
#[tokio::test]
async fn a_registered_report_from_its_own_sidecar_records_the_copy() {
    let h = harness("conductor-1");
    let launch = meridian_domain::v1::PluginLaunch {
        instance_id: "oms-1".into(),
        name: "oms".into(),
        version: "0.1.0".into(),
        launched_by: "local|ada".into(),
        launched_at_ns: 10,
        state: meridian_domain::v1::PluginLaunchState::Launched as i32,
        ..Default::default()
    };
    assert!(h.store.begin_launch(&launch, "").unwrap());
    h.store
        .pend_storage_copy("oms-1", "check-meridian-runtime-storage-oms-1", 50)
        .unwrap();
    let copied = || {
        h.store
            .launches()
            .unwrap()
            .into_iter()
            .find(|held| held.instance_id == "oms-1")
            .unwrap()
            .storage_copied
    };
    reported_by(&h, "street", true, declared(), 60).await;
    reported(&h, false, declared(), 70).await;
    assert_eq!(copied(), None, "not its own sidecar's, or not registered");
    reported(&h, true, declared(), 80).await;
    // Written just after the report is kept.
    for _ in 0..200 {
        if copied().is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let held = copied().expect("recorded once its own sidecar is heard registered");
    assert_eq!(
        (
            held.from_claim.as_str(),
            held.to_claim.as_str(),
            held.launched_by.as_str()
        ),
        (
            "check-meridian-runtime-storage-oms-1",
            "check-meridian-runtime-shared-storage-oms-1",
            "local|ada"
        )
    );
    reported(&h, true, declared(), 90).await;
    assert_eq!(copied(), Some(held), "once");
}

/// Set as the dashboard's form does: against the record as it was read
/// (contract v18, W6.11).
async fn set(
    h: &Harness,
    plugin: &str,
    values: &[(&str, &str)],
    cleared: &[&str],
) -> Result<PluginSettingsRecord, String> {
    let against = records(h)
        .await
        .plugin_settings
        .iter()
        .find(|record| record.plugin_instance_id == plugin)
        .map_or(0, |record| record.updated_at_ns);
    ask(
        h,
        SET_PLUGIN_SETTINGS,
        "meridian.v1.SetPluginSettingsRequest",
        SetPluginSettingsRequest {
            plugin_instance_id: plugin.into(),
            values: values
                .iter()
                .map(|(name, value)| PluginSettingValue {
                    name: (*name).into(),
                    value: (*value).into(),
                })
                .collect(),
            cleared: cleared.iter().map(|name| (*name).into()).collect(),
            against_updated_at_ns: against,
            ..Default::default()
        },
    )
    .await
}

async fn told(h: &Harness) -> PluginConfiguration {
    ask(
        h,
        PLUGIN_CONFIGURATION,
        "meridian.v1.ReadPluginConfigurationRequest",
        ReadPluginConfigurationRequest {},
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn what_a_plugin_declares_is_kept_from_its_report_and_between_registrations() {
    let h = harness("dashboard-1");
    reported(&h, true, declared(), 1).await;
    let form = records(&h).await.plugin_settings;
    assert_eq!(form.len(), 1);
    assert_eq!(form[0].plugin_instance_id, "oms-1");
    assert_eq!(form[0].declared_settings, declared());

    // Between registrations its report declares nothing, and its form stays.
    reported(&h, false, Vec::new(), 2).await;
    assert_eq!(
        records(&h).await.plugin_settings[0].declared_settings,
        declared()
    );

    // Registered again with less, the form is what it now declares.
    reported(&h, true, declared()[1..].to_vec(), 3).await;
    assert_eq!(
        records(&h).await.plugin_settings[0].declared_settings,
        declared()[1..]
    );

    // Said by anything but its own sidecar, it changes nothing: which
    // settings are secret is not another component's to say.
    let mut nothing_secret = declared();
    nothing_secret[0].secret = false;
    reported_by(&h, "oms-2", true, nothing_secret, 4).await;
    assert_eq!(
        records(&h).await.plugin_settings[0].declared_settings,
        declared()[1..]
    );
}

#[tokio::test]
async fn a_setting_is_one_the_plugin_declared_in_a_form_its_type_reads() {
    let h = harness("dashboard-1");
    let unknown = set(&h, "ghost-1", &[("api_key", SECRET)], &[]).await;
    assert!(unknown.unwrap_err().contains("has reported"));

    reported(&h, true, declared(), 1).await;
    let refusals = [
        (
            vec![("api_token", "x")],
            vec![],
            "declares no setting named api_token",
        ),
        (vec![("poll_minutes", "soon-ish")], vec![], "whole number"),
        (vec![("synthetic", "maybe-so")], vec![], "true or false"),
        // The fixture's case: a choice not among the declared choices,
        // refused naming the setting and the choices.
        (
            vec![("key_type", "trial")],
            vec![],
            "setting key_type is one of personal, commercial",
        ),
        (vec![("poll_minutes", "")], vec![], "clear it instead"),
        (
            vec![("poll_minutes", "5"), ("poll_minutes", "6")],
            vec![],
            "twice",
        ),
        (vec![("poll_minutes", "5")], vec!["poll_minutes"], "cleared"),
        (
            vec![],
            vec!["api_token"],
            "declares no setting named api_token",
        ),
    ];
    for (values, cleared, said) in refusals {
        // Beside a secret that would have been stored, to show a refusal
        // stores nothing at all.
        let mut values = values;
        values.insert(0, ("api_key", SECRET));
        let refused = set(&h, "oms-1", &values, &cleared).await.unwrap_err();
        assert!(refused.contains(said), "{said}: {refused}");
        for value in [SECRET, "soon-ish", "maybe-so", "trial"] {
            assert!(
                !refused.contains(value),
                "a refusal never repeats a value: {refused}"
            );
        }
    }
    assert!(
        h.store.snapshot().unwrap().settings.is_empty(),
        "nothing was stored"
    );

    // Written as the SDK reads it back.
    let record = set(
        &h,
        "oms-1",
        &[
            ("key_type", "commercial "),
            ("poll_minutes", " 15"),
            ("synthetic", "Yes"),
        ],
        &[],
    )
    .await
    .unwrap();
    let mut values: Vec<(String, String)> = record
        .values
        .into_iter()
        .map(|v| (v.name, v.value))
        .collect();
    values.sort();
    assert_eq!(
        values,
        [
            ("key_type".to_string(), "commercial".to_string()),
            ("poll_minutes".to_string(), "15".to_string()),
            ("synthetic".to_string(), "true".to_string())
        ]
    );
}

#[tokio::test]
async fn a_secret_is_stored_sealed_and_only_ever_named() {
    let h = harness("dashboard-1");
    reported(&h, true, declared(), 1).await;
    let record = set(
        &h,
        "oms-1",
        &[("api_key", SECRET), ("poll_minutes", "15")],
        &[],
    )
    .await
    .unwrap();
    assert_eq!(record.secrets_set, ["api_key"]);
    assert_eq!(record.values.len(), 1);
    assert_eq!(record.values[0].name, "poll_minutes");
    assert_eq!(record.updated_at_ns, FixedClock.now_ns());
    assert!(
        !contains(&record.encode_to_vec(), SECRET),
        "not in the reply"
    );
    assert!(
        !contains(&records(&h).await.encode_to_vec(), SECRET),
        "not in what the dashboard reads"
    );

    // At rest: sealed, and not its own bytes. Who set it, and when, is kept.
    let snapshot = h.store.snapshot().unwrap();
    let held = snapshot
        .settings
        .iter()
        .find(|s| s.name == "api_key")
        .unwrap();
    let Held::Sealed(sealed) = &held.held else {
        panic!("a secret is held sealed: {:?}", held.held)
    };
    assert!(!contains(sealed, SECRET));
    assert_eq!(held.set_by, ADA);
    assert!(!format!("{snapshot:?}").contains(SECRET), "nor in a Debug");

    // Declared plain later, it is cleared, never shown: a value sealed under
    // one declaration is not another's (W6.11).
    let mut plainer = declared();
    plainer[1].secret = false;
    reported(&h, true, plainer, 2).await;
    let form = records(&h).await.plugin_settings;
    assert!(form[0].secrets_set.is_empty());
    assert!(form[0].values.iter().all(|v| v.name != "api_key"));
    assert!(!contains(&form[0].encode_to_vec(), SECRET));
}

#[tokio::test]
async fn the_plugins_own_sidecar_is_told_its_secret_opened() {
    // The bus named for the plugin, so the configuration query is its
    // sidecar's; the settings held as the dashboard's form stores them (the
    // memory bus serves only its own instance's calls, and a plugin sets
    // none of its settings).
    let h = harness("oms-1");
    reported(&h, true, declared(), 1).await;
    let key = SettingsKey::holding(&[7u8; 32]);
    let form = crate::store::SettingsAuthor {
        by: ADA.into(),
        delegation: String::new(),
        ..Default::default()
    };
    let put = |name: &str, held: Option<Held>, at: i64| {
        h.store
            .put_plugin_settings(
                "oms-1",
                &[crate::store::SettingChange {
                    hint: Default::default(),
                    name: name.into(),
                    held,
                }],
                &form,
                at,
            )
            .unwrap()
    };
    put(
        "api_key",
        Some(Held::Sealed(key.seal("oms-1", "api_key", SECRET).unwrap())),
        1,
    );
    put("poll_minutes", Some(Held::Plain("30".into())), 2);
    let mut configured = told(&h).await.settings;
    configured.sort_by(|a, b| a.name.cmp(&b.name));
    assert_eq!(
        configured,
        [
            PluginSettingValue {
                name: "api_key".into(),
                value: SECRET.into()
            },
            PluginSettingValue {
                name: "poll_minutes".into(),
                value: "30".into()
            }
        ]
    );
    // Cleared, it is gone.
    put("api_key", None, 3);
    assert_eq!(told(&h).await.settings.len(), 1);
}

#[tokio::test]
async fn a_plugin_sets_none_of_its_settings() {
    // Option A (W6.11, 2026-10-05): published by the plugin's own instance,
    // the update is refused, and nothing is stored.
    let h = harness("oms-1");
    reported(&h, true, declared(), 1).await;
    let refused = set(&h, "oms-1", &[("poll_minutes", "30")], &[])
        .await
        .unwrap_err();
    assert!(refused.contains("sets none of its settings"), "{refused}");
    assert!(h.store.snapshot().unwrap().settings.is_empty());
    assert!(h.store.plugin_setting_changes("oms-1").unwrap().is_empty());
}

#[tokio::test]
async fn with_no_settings_key_a_secret_is_refused_and_nothing_else_in_the_request_is_stored() {
    let h = harness_keyed("dashboard-1", SettingsKey::none());
    reported(&h, true, declared(), 1).await;
    let refused = set(
        &h,
        "oms-1",
        &[("poll_minutes", "15"), ("api_key", SECRET)],
        &[],
    )
    .await
    .unwrap_err();
    assert!(refused.contains("api_key"), "{refused}");
    assert!(!refused.contains(SECRET));
    assert!(h.store.snapshot().unwrap().settings.is_empty());

    // What is not secret needs no key.
    set(&h, "oms-1", &[("poll_minutes", "15")], &[])
        .await
        .unwrap();
}

#[tokio::test]
async fn a_secret_that_no_longer_opens_is_withheld_rather_than_sent_sealed() {
    let h = harness("oms-1");
    reported(&h, true, declared(), 1).await;
    // Sealed under another key, as after a key was lost and made again.
    let other = SettingsKey::holding(&[9u8; 32]);
    h.store
        .put_plugin_settings(
            "oms-1",
            &[crate::store::SettingChange {
                hint: Default::default(),
                name: "api_key".into(),
                held: Some(Held::Sealed(
                    other.seal("oms-1", "api_key", SECRET).unwrap(),
                )),
            }],
            &crate::store::SettingsAuthor {
                by: ADA.into(),
                delegation: String::new(),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    assert!(told(&h).await.settings.is_empty());
    assert_eq!(
        records(&h).await.plugin_settings[0].secrets_set,
        ["api_key"]
    );
}

// ── Each change its own record; a table setting (W6.11, contract v14) ───────

#[tokio::test]
async fn the_form_records_each_change_a_secret_only_as_set() {
    let h = harness("dashboard-1");
    reported(&h, true, declared(), 1).await;
    let record = set(
        &h,
        "oms-1",
        &[("api_key", SECRET), ("poll_minutes", "15")],
        &[],
    )
    .await
    .unwrap();
    assert_eq!(record.updated_by, ADA);
    assert_eq!(records(&h).await.plugin_settings[0].updated_by, ADA);
    set(&h, "oms-1", &[], &["poll_minutes"]).await.unwrap();

    let changes = h.store.plugin_setting_changes("oms-1").unwrap();
    let seen: Vec<_> = changes
        .iter()
        .map(|c| {
            (
                c.name.as_str(),
                c.kind,
                c.value.as_deref(),
                c.secret,
                c.by.as_str(),
            )
        })
        .collect();
    assert_eq!(
        seen,
        [
            ("api_key", crate::ChangeKind::Set, None, true, ADA),
            (
                "poll_minutes",
                crate::ChangeKind::Set,
                Some("15"),
                false,
                ADA
            ),
            ("poll_minutes", crate::ChangeKind::Cleared, None, false, ADA),
        ]
    );
    assert!(
        !format!("{changes:?}").contains(SECRET),
        "never a secret's value"
    );
}

fn plan_codes() -> SettingDeclaration {
    let column =
        |name: &str, kind: meridian_pb::v1::SettingColumnType| meridian_pb::v1::SettingColumn {
            name: name.into(),
            r#type: kind as i32,
            required: true,
            ..Default::default()
        };
    SettingDeclaration {
        name: "plan_code_links".into(),
        r#type: SettingType::Table as i32,
        columns: vec![
            column(
                "account",
                meridian_pb::v1::SettingColumnType::ExternalAccount,
            ),
            column("code", meridian_pb::v1::SettingColumnType::Text),
            column("instrument", meridian_pb::v1::SettingColumnType::Instrument),
        ],
        ..Default::default()
    }
}

fn rows_of(record: &PluginSettingsRecord) -> Vec<meridian_domain::setting_table::Row> {
    let value = &record
        .values
        .iter()
        .find(|v| v.name == "plan_code_links")
        .expect("held")
        .value;
    meridian_domain::setting_table::parse(value).unwrap()
}

/// oms-1 links these external accounts, as a table's account cell needs.
fn linked(h: &Harness, accounts: &[&str]) {
    for account in accounts {
        h.store
            .put_link(&ExternalAccountLink {
                plugin_instance_id: "oms-1".into(),
                external_account_id: (*account).into(),
                account_id: format!("ACC-{account}"),
            })
            .unwrap();
    }
}

#[tokio::test]
async fn a_table_cell_names_an_account_the_plugin_reported_or_links_and_an_instrument_held() {
    let h = harness("dashboard-1");
    let mut declared = declared();
    declared.push(plan_codes());
    reported(&h, true, declared, 1).await;
    linked(&h, &["st-1"]);

    // Neither reported nor linked, and no record: each cell named, nothing
    // stored, the value never repeated.
    let unheld = r#"[{"account":"st-1","code":"OQKR","instrument":"INS-7"},{"account":"st-9","code":"ABCD","instrument":"NOPE-1"}]"#;
    let refused = set(&h, "oms-1", &[("plan_code_links", unheld)], &[])
        .await
        .unwrap_err();
    assert!(
        refused.contains("plan_code_links[1].account: names no external account"),
        "{refused}"
    );
    assert!(
        refused.contains("plan_code_links[1].instrument: names no instrument record"),
        "{refused}"
    );
    assert!(!refused.contains("plan_code_links[0]"), "{refused}");
    assert!(h.store.snapshot().unwrap().settings.is_empty());

    // Reported by the plugin's custody connection, st-9 reads; its topic
    // names the instance, which only that instance may publish on.
    let custody = Bus::single(
        "oms-1",
        h.backend.clone(),
        Arc::new(meridian_clock::SystemClock),
    );
    custody
        .publish(
            "platform.custody.oms-1.event.external-accounts-reported",
            "meridian.v1.ExternalAccountsEvent",
            meridian_domain::v1::ExternalAccountsEvent {
                accounts: vec![meridian_domain::v1::ExternalAccount {
                    external_account_id: "st-9".into(),
                    ..Default::default()
                }],
            }
            .encode_to_vec(),
            None,
            None,
        )
        .unwrap();
    let held = r#"[{"account":"st-1","code":"OQKR","instrument":"INS-7"},{"account":"st-9","code":"ABCD","instrument":"INS-8"}]"#;
    let mut outcome = Err(String::new());
    for _ in 0..200 {
        outcome = set(&h, "oms-1", &[("plan_code_links", held)], &[]).await;
        if outcome.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(rows_of(&outcome.unwrap()).len(), 2);

    // Another instance's report is not this plugin's.
    let other = r#"[{"account":"st-9","code":"ABCD","instrument":"INS-8"},{"account":"st-5","code":"X","instrument":"INS-8"}]"#;
    let elsewhere = Bus::single(
        "oms-2",
        h.backend.clone(),
        Arc::new(meridian_clock::SystemClock),
    );
    elsewhere
        .publish(
            "platform.custody.oms-2.event.external-accounts-reported",
            "meridian.v1.ExternalAccountsEvent",
            meridian_domain::v1::ExternalAccountsEvent {
                accounts: vec![meridian_domain::v1::ExternalAccount {
                    external_account_id: "st-5".into(),
                    ..Default::default()
                }],
            }
            .encode_to_vec(),
            None,
            None,
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let refused = set(&h, "oms-1", &[("plan_code_links", other)], &[])
        .await
        .unwrap_err();
    assert!(refused.contains("plan_code_links[1].account"), "{refused}");
}

/// Contract v24 (the one-ID spec's requirement 10, W3.26): an instrument
/// cell naming a replaced record is re-pointed by core, a recorded settings
/// change whose "who" is the resolution rule naming the replacement.
#[tokio::test(flavor = "multi_thread")]
async fn an_instrument_cell_naming_a_replaced_record_is_re_pointed_as_a_recorded_change() {
    let h = harness("dashboard-1");
    let mut declared = declared();
    declared.push(plan_codes());
    reported(&h, true, declared, 1).await;
    linked(&h, &["st-1", "st-2"]);
    let table = r#"[{"account":"st-1","code":"OQKR","instrument":"LCL-RSLV-7"},{"account":"st-2","code":"ABCD","instrument":"INS-8"}]"#;
    set(&h, "oms-1", &[("plan_code_links", table)], &[])
        .await
        .unwrap();

    let (bus, store) = (Arc::clone(&h.bus), h.store.clone() as Arc<dyn Store>);
    let upstream = h.platform.clone() as Arc<dyn Upstream>;
    let moved = tokio::task::spawn_blocking(move || {
        crate::service::repoint_now(
            bus,
            store,
            Arc::new(FixedClock),
            upstream,
            Arc::new(SettingsKey::holding(&[7u8; 32])),
        )
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(moved, 1);
    let record = records(&h)
        .await
        .plugin_settings
        .into_iter()
        .find(|record| record.plugin_instance_id == "oms-1")
        .unwrap();
    let rows = rows_of(&record);
    assert_eq!(rows[0].cells["instrument"], "INS-7");
    assert!(
        rows[0].changed_by.contains("the resolution rule"),
        "{:?}",
        rows[0]
    );
    assert_eq!(
        rows[1].cells["instrument"], "INS-8",
        "an unreplaced cell stays"
    );
    assert!(!rows[1].changed_by.contains("resolution rule"));
}

#[tokio::test]
async fn a_table_settings_rows_are_checked_and_each_row_changed_is_stamped() {
    let h = harness("dashboard-1");
    let mut declared = declared();
    declared.push(plan_codes());
    reported(&h, true, declared, 1).await;
    linked(&h, &["st-1", "st-2"]);

    let one = r#"[{"account":"st-1","code":"OQKR","instrument":"INS-7"}]"#;
    let record = set(&h, "oms-1", &[("plan_code_links", one)], &[])
        .await
        .unwrap();
    let rows = rows_of(&record);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].changed_by, ADA);
    assert_eq!(rows[0].changed_at, "2026-09-26T00:00:00.000000Z");

    // A row added beside it: the one standing keeps its stamps. (Here both
    // are stamped at the harness's one moment; the standing row is the
    // same object, so its stamps are its own.)
    let two = r#"[{"account":"st-1","code":"OQKR","instrument":"INS-7"},{"account":"st-2","code":"ABCD","instrument":"INS-8"}]"#;
    let rows = rows_of(
        &set(&h, "oms-1", &[("plan_code_links", two)], &[])
            .await
            .unwrap(),
    );
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].cells["code"], "OQKR");

    // A cell that does not read is named by its path; nothing is stored.
    let bad = r#"[{"account":"st-1","code":"","instrument":"has space"}]"#;
    let refused = set(&h, "oms-1", &[("plan_code_links", bad)], &[])
        .await
        .unwrap_err();
    assert!(refused.contains("plan_code_links[0].code"), "{refused}");
    assert!(
        refused.contains("plan_code_links[0].instrument"),
        "{refused}"
    );
    // Stamps are the conductor's to add.
    let stamped = r#"[{"account":"st-1","code":"X","instrument":"I","changed_by":"me"}]"#;
    let refused = set(&h, "oms-1", &[("plan_code_links", stamped)], &[])
        .await
        .unwrap_err();
    assert!(refused.contains("which the conductor stamps"), "{refused}");
    assert_eq!(
        rows_of(&records(&h).await.plugin_settings[0]).len(),
        2,
        "the refusals stored nothing"
    );
}

#[tokio::test]
async fn an_unchanged_row_keeps_who_changed_it_and_when() {
    let h = harness("dashboard-1");
    let mut declared = declared();
    declared.push(plan_codes());
    reported(&h, true, declared, 1).await;
    linked(&h, &["st-1", "st-2"]);
    // A row Ben stamped earlier, as held.
    let ben = meridian_domain::setting_table::Row {
        cells: [
            ("account", "st-1"),
            ("code", "OQKR"),
            ("instrument", "INS-7"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect(),
        changed_by: "local|ben".into(),
        changed_at: "2026-09-01T00:00:00.000000Z".into(),
    };
    h.store
        .put_plugin_settings(
            "oms-1",
            &[crate::store::SettingChange {
                hint: Default::default(),
                name: "plan_code_links".into(),
                held: Some(Held::Plain(meridian_domain::setting_table::written(
                    std::slice::from_ref(&ben),
                ))),
            }],
            &crate::store::SettingsAuthor {
                by: "local|ben".into(),
                delegation: String::new(),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    let two = r#"[{"account":"st-2","code":"ABCD","instrument":"INS-8"},{"account":"st-1","code":"OQKR","instrument":"INS-7"}]"#;
    let rows = rows_of(
        &set(&h, "oms-1", &[("plan_code_links", two)], &[])
            .await
            .unwrap(),
    );
    assert_eq!(rows[1], ben, "unchanged, it keeps Ben and his time");
    assert_eq!(rows[0].changed_by, ADA, "the row added is Ada's");
}

// ── A setting re-declared; who last changed them; redaction (W6.11) ─────────

/// Set as `by`, as the dashboard's form does for whoever is signed in.
async fn set_as(
    h: &Harness,
    by: &str,
    values: &[(&str, &str)],
    cleared: &[&str],
) -> Result<PluginSettingsRecord, String> {
    // Against the record as read, as the form sends it (contract v18).
    let against = records(h)
        .await
        .plugin_settings
        .iter()
        .find(|record| record.plugin_instance_id == "oms-1")
        .map_or(0, |record| record.updated_at_ns);
    let request = SetPluginSettingsRequest {
        plugin_instance_id: "oms-1".into(),
        values: values
            .iter()
            .map(|(name, value)| PluginSettingValue {
                name: (*name).into(),
                value: (*value).into(),
            })
            .collect(),
        cleared: cleared.iter().map(|name| (*name).into()).collect(),
        against_updated_at_ns: against,
        ..Default::default()
    };
    let (_, bytes) = h
        .bus
        .call_for(
            SET_PLUGIN_SETTINGS,
            "meridian.v1.SetPluginSettingsRequest",
            request.encode_to_vec(),
            None,
            None,
            by,
        )
        .await
        .map_err(|failed| failed.to_string())?;
    Ok(PluginSettingsRecord::decode(&bytes[..]).unwrap())
}

/// What oms-1's sidecar would be told now.
fn delivered(h: &Harness) -> Vec<PluginSettingValue> {
    configuration(
        &h.store.snapshot().unwrap(),
        "oms-1",
        &SettingsKey::holding(&[7u8; 32]),
    )
    .settings
}

/// A text value forged to read as a table's rows, stamps and all.
const FORGED: &str = r#"[{"account":"st-1","code":"OQKR","instrument":"INS-7","changed_by":"local|mallory","changed_at":"2020-01-01T00:00:00.000000Z"}]"#;

/// What oms-1 declares, plan_code_links being text.
fn plan_codes_as_text() -> Vec<SettingDeclaration> {
    let mut declared = declared();
    declared.push(declaration(
        "plan_code_links",
        SettingType::String,
        false,
        false,
    ));
    declared
}

#[tokio::test]
async fn a_value_held_is_cleared_when_its_setting_is_redeclared_with_another_type() {
    let h = harness("dashboard-1");
    linked(&h, &["st-1"]);
    reported(&h, true, plan_codes_as_text(), 1).await;
    // Text reads anything, the forgery included.
    set_as(&h, "local|mallory", &[("plan_code_links", FORGED)], &[])
        .await
        .unwrap();
    let mut changes = h.bus.subscribe_every(PLUGIN_CONFIGURATION_CHANGED);

    // A later version declares the name a table.
    let mut declared = declared();
    declared.push(plan_codes());
    reported(&h, true, declared.clone(), 2).await;

    let form = &records(&h).await.plugin_settings[0];
    assert!(form.values.iter().all(|v| v.name != "plan_code_links"));
    assert!(delivered(&h).iter().all(|v| v.name != "plan_code_links"));
    let last = h.store.plugin_setting_changes("oms-1").unwrap();
    let clear = last.last().unwrap();
    assert_eq!(
        (clear.name.as_str(), clear.kind, clear.by.as_str()),
        ("plan_code_links", crate::ChangeKind::Cleared, ""),
        "the clear is its own record, naming no person"
    );
    assert!(clear.note.contains("re-declaration"), "{}", clear.note);
    let event = tokio::time::timeout(Duration::from_secs(2), changes.recv())
        .await
        .expect("announced")
        .expect("open");
    assert_eq!(
        PluginConfigurationChangedEvent::decode(&event.envelope.payload[..])
            .unwrap()
            .plugin_instance_id,
        "oms-1"
    );

    // Declared the same again, nothing more is cleared.
    let count = last.len();
    reported(&h, true, declared, 3).await;
    assert_eq!(
        h.store.plugin_setting_changes("oms-1").unwrap().len(),
        count
    );

    // The next save carries no forged stamp: every row is Ada's.
    let rows = rows_of(
        &set(
            &h,
            "oms-1",
            &[(
                "plan_code_links",
                r#"[{"account":"st-1","code":"OQKR","instrument":"INS-7"}]"#,
            )],
            &[],
        )
        .await
        .unwrap(),
    );
    assert_eq!(rows[0].changed_by, ADA);
}

#[tokio::test]
async fn a_value_held_from_an_earlier_declaration_that_does_not_read_is_withheld() {
    let h = harness("dashboard-1");
    linked(&h, &["st-1"]);
    let mut declared = declared();
    declared.push(plan_codes());
    reported(&h, true, declared, 1).await;
    // Held under the table's declaration, though nothing here wrote it so:
    // as a store from before re-declarations cleared would hold it.
    let author = crate::store::SettingsAuthor {
        by: "local|mallory".into(),
        delegation: String::new(),
        ..Default::default()
    };
    for unread in [
        // Rows without the conductor's stamps.
        r#"[{"account":"st-1","code":"OQKR","instrument":"INS-7"}]"#,
        // A cell the declaration has no column for.
        r#"[{"account":"st-1","code":"OQKR","instrument":"INS-7","secret":"x","changed_by":"a","changed_at":"b"}]"#,
        // Not rows at all.
        "OQKR",
    ] {
        h.store
            .put_plugin_settings(
                "oms-1",
                &[crate::store::SettingChange {
                    hint: Default::default(),
                    name: "plan_code_links".into(),
                    held: Some(Held::Plain(unread.into())),
                }],
                &author,
                1,
            )
            .unwrap();
        assert!(delivered(&h).iter().all(|v| v.name != "plan_code_links"));
        let form = &records(&h).await.plugin_settings[0];
        assert!(form.values.iter().all(|v| v.name != "plan_code_links"));
        assert!(form.secrets_set.is_empty());
    }
    // A save over it stamps every row afresh, lending none the held stamps.
    let rows = rows_of(
        &set(
            &h,
            "oms-1",
            &[(
                "plan_code_links",
                r#"[{"account":"st-1","code":"OQKR","instrument":"INS-7"}]"#,
            )],
            &[],
        )
        .await
        .unwrap(),
    );
    assert_eq!(rows[0].changed_by, ADA);
}

#[tokio::test]
async fn a_sealed_value_redeclared_as_a_table_is_cleared_and_no_table_is_stored_over_one() {
    let h = harness("dashboard-1");
    linked(&h, &["st-1"]);
    let mut secret = declared();
    secret.push(declaration(
        "plan_code_links",
        SettingType::String,
        false,
        true,
    ));
    reported(&h, true, secret, 1).await;
    set(&h, "oms-1", &[("plan_code_links", SECRET)], &[])
        .await
        .unwrap();

    let mut table = declared();
    table.push(plan_codes());
    reported(&h, true, table, 2).await;
    let form = &records(&h).await.plugin_settings[0];
    assert!(form.secrets_set.is_empty(), "not shown as a secret's field");
    assert!(h
        .store
        .snapshot()
        .unwrap()
        .settings
        .iter()
        .all(|s| s.name != "plan_code_links"));

    // Defensively: a sealed value held under the table, as a store from
    // before would hold it, is never delivered as rows, and no table is
    // stored over it until it is cleared.
    let key = SettingsKey::holding(&[7u8; 32]);
    h.store
        .put_plugin_settings(
            "oms-1",
            &[crate::store::SettingChange {
                hint: Default::default(),
                name: "plan_code_links".into(),
                held: Some(Held::Sealed(
                    key.seal("oms-1", "plan_code_links", SECRET).unwrap(),
                )),
            }],
            &crate::store::SettingsAuthor {
                by: ADA.into(),
                delegation: String::new(),
                ..Default::default()
            },
            3,
        )
        .unwrap();
    assert!(delivered(&h).iter().all(|v| v.name != "plan_code_links"));
    let one = r#"[{"account":"st-1","code":"OQKR","instrument":"INS-7"}]"#;
    let refused = set(&h, "oms-1", &[("plan_code_links", one)], &[])
        .await
        .unwrap_err();
    assert!(refused.contains("holds a sealed value"), "{refused}");
    set(&h, "oms-1", &[], &["plan_code_links"]).await.unwrap();
    assert_eq!(
        rows_of(
            &set(&h, "oms-1", &[("plan_code_links", one)], &[])
                .await
                .unwrap()
        )
        .len(),
        1
    );
    let changes = h.store.plugin_setting_changes("oms-1").unwrap();
    assert!(!format!("{changes:?}").contains(SECRET));
}

#[tokio::test]
async fn who_last_changed_the_settings_is_the_latest_change_a_clear_included() {
    let h = harness("dashboard-1");
    reported(&h, true, declared(), 1).await;
    set(
        &h,
        "oms-1",
        &[("poll_minutes", "15"), ("synthetic", "true")],
        &[],
    )
    .await
    .unwrap();
    let record = set_as(&h, "local|ben", &[], &["poll_minutes"])
        .await
        .unwrap();
    assert_eq!(record.updated_by, "local|ben");
    assert_eq!(records(&h).await.plugin_settings[0].updated_by, "local|ben");
    // Everything cleared, it still says who cleared it, and when.
    let record = set_as(&h, "local|grace", &[], &["synthetic"])
        .await
        .unwrap();
    assert_eq!(record.updated_by, "local|grace");
    assert_eq!(record.updated_at_ns, FixedClock.now_ns());
    assert!(record.values.is_empty());
}

#[tokio::test]
async fn a_setting_redeclared_secret_has_its_earlier_values_redacted() {
    let h = harness("dashboard-1");
    reported(&h, true, declared(), 1).await;
    set(&h, "oms-1", &[("poll_minutes", "15")], &[])
        .await
        .unwrap();
    set_as(&h, "local|ben", &[("poll_minutes", "20")], &[])
        .await
        .unwrap();
    let before = h.store.plugin_setting_changes("oms-1").unwrap();

    let mut secret = declared();
    secret[2].secret = true;
    reported(&h, true, secret.clone(), 2).await;
    let after = h.store.plugin_setting_changes("oms-1").unwrap();
    // Nothing deleted, who and when kept, only the value blanked.
    assert_eq!(
        after.len(),
        before.len() + 2,
        "the clear, then the redaction"
    );
    for (was, is) in before.iter().zip(&after) {
        assert_eq!(
            (&was.name, was.kind, &was.by, was.at_ns),
            (&is.name, is.kind, &is.by, is.at_ns)
        );
        assert_eq!(is.value, None);
    }
    let redaction = after.last().unwrap();
    assert_eq!(redaction.kind, crate::ChangeKind::Redacted);
    assert_eq!(redaction.by, "");
    assert!(
        redaction.note.contains("records 1, 2"),
        "{}",
        redaction.note
    );
    assert!(
        redaction.note.contains("became secret"),
        "{}",
        redaction.note
    );
    // Reported again, nothing more is redacted.
    reported(&h, true, secret, 3).await;
    assert_eq!(
        h.store.plugin_setting_changes("oms-1").unwrap().len(),
        after.len()
    );

    // A value stored sealed redacts what earlier records of it hold, as a
    // store from before would keep a secret's plain value.
    h.store
        .put_plugin_settings(
            "oms-1",
            &[crate::store::SettingChange {
                hint: Default::default(),
                name: "api_key".into(),
                held: Some(Held::Plain("plain-before".into())),
            }],
            &crate::store::SettingsAuthor {
                by: ADA.into(),
                delegation: String::new(),
                ..Default::default()
            },
            4,
        )
        .unwrap();
    set(&h, "oms-1", &[("api_key", SECRET)], &[]).await.unwrap();
    let changes = h.store.plugin_setting_changes("oms-1").unwrap();
    let last = changes.last().unwrap();
    assert_eq!(last.kind, crate::ChangeKind::Redacted);
    assert!(last.note.contains("sealed"), "{}", last.note);
    assert!(!format!("{changes:?}").contains("plain-before"));
}

// ── A plugin has admins; the built-in groups (2026-09-30) ─────────────────

#[tokio::test]
async fn an_access_group_names_a_plugin_at_admin_and_one_data_level_at_most() {
    let h = harness("dashboard-1");
    assert!(access_group(&h, vec![entry(AccessLevel::Admin)])
        .await
        .is_ok());
    assert!(
        access_group(
            &h,
            vec![entry(AccessLevel::Write), entry(AccessLevel::Admin)]
        )
        .await
        .is_ok(),
        "admin beside a data level"
    );
    let both = access_group(
        &h,
        vec![entry(AccessLevel::Read), entry(AccessLevel::Write)],
    )
    .await
    .unwrap_err();
    assert!(both.contains("both read and write"), "{both}");
    let twice = access_group(
        &h,
        vec![entry(AccessLevel::Admin), entry(AccessLevel::Admin)],
    )
    .await
    .unwrap_err();
    assert!(twice.contains("twice"), "{twice}");
    let none = access_group(&h, vec![entry(AccessLevel::Unspecified)])
        .await
        .unwrap_err();
    assert!(none.contains("read, write or admin"), "{none}");
}

#[tokio::test]
async fn a_permission_granting_only_admin_names_no_account_group() {
    let h = harness("dashboard-1");
    let people = user_group(&h).await;
    let growth = account_group(&h, &[&account(&h, "Growth").await]).await;
    let admins = access_group(&h, vec![entry(AccessLevel::Admin)])
        .await
        .unwrap();
    let refused = grant(
        &h,
        &people.user_group_id,
        &growth.account_group_id,
        &admins.access_group_id,
    )
    .await
    .unwrap_err();
    assert!(refused.contains("names no account group"), "{refused}");
    assert!(
        grant(&h, &people.user_group_id, "", &admins.access_group_id)
            .await
            .is_ok()
    );

    // And the group, granted so, cannot gain a data entry, which would need
    // an account group it has none of.
    let mut widened = admins.clone();
    widened.entries.push(entry(AccessLevel::Read));
    let refused: Result<AccessGroup, String> = ask(
        &h,
        DEFINE_ACCESS_GROUP,
        "meridian.v1.DefineAccessGroupRequest",
        DefineAccessGroupRequest {
            access_group: Some(widened),
        },
    )
    .await;
    assert!(refused.unwrap_err().contains("needs one"));

    // A group with a data entry beside admin still names one.
    let operators = access_group(
        &h,
        vec![entry(AccessLevel::Write), entry(AccessLevel::Admin)],
    )
    .await
    .unwrap();
    assert!(
        grant(&h, &people.user_group_id, "", &operators.access_group_id)
            .await
            .is_err()
    );
    assert!(grant(
        &h,
        &people.user_group_id,
        &growth.account_group_id,
        &operators.access_group_id
    )
    .await
    .is_ok());
}

#[tokio::test]
async fn all_plugins_admin_and_all_accounts_are_built_in() {
    let h = harness("dashboard-1");
    let people = user_group(&h).await;
    let growth = account_group(&h, &[&account(&h, "Growth").await]).await;
    let before = records(&h).await;
    assert!(before
        .access_groups
        .iter()
        .any(|g| g.access_group_id == meridian_access::ALL_PLUGINS_ADMIN && g.built_in));
    assert!(before
        .account_groups
        .iter()
        .any(|g| g.account_group_id == meridian_access::ALL_ACCOUNTS && g.built_in));

    // Neither is edited.
    let edited: Result<AccessGroup, String> = ask(
        &h,
        DEFINE_ACCESS_GROUP,
        "meridian.v1.DefineAccessGroupRequest",
        DefineAccessGroupRequest {
            access_group: Some(AccessGroup {
                access_group_id: meridian_access::ALL_PLUGINS_ADMIN.into(),
                name: "Everything".into(),
                ..Default::default()
            }),
        },
    )
    .await;
    assert!(edited.unwrap_err().contains("built in"));
    let edited: Result<AccountGroup, String> = ask(
        &h,
        DEFINE_ACCOUNT_GROUP,
        "meridian.v1.DefineAccountGroupRequest",
        DefineAccountGroupRequest {
            account_group: Some(AccountGroup {
                account_group_id: meridian_access::ALL_ACCOUNTS.into(),
                name: "Some accounts".into(),
                ..Default::default()
            }),
        },
    )
    .await;
    assert!(edited.unwrap_err().contains("built in"));

    // All plugins (admin) names no account group, and may be withdrawn.
    assert!(grant(
        &h,
        &people.user_group_id,
        &growth.account_group_id,
        meridian_access::ALL_PLUGINS_ADMIN
    )
    .await
    .is_err());
    let linked = grant(
        &h,
        &people.user_group_id,
        "",
        meridian_access::ALL_PLUGINS_ADMIN,
    )
    .await
    .unwrap();
    let withdrawn: RevokePermissionReply = ask(
        &h,
        WITHDRAW_PERMISSION,
        "meridian.v1.RevokePermissionRequest",
        RevokePermissionRequest {
            permission_id: linked.permission_id,
            note: "no longer needed".into(),
        },
    )
    .await
    .unwrap();
    assert!(withdrawn.withdrawn);

    // All accounts is named like any other.
    let readers = access_group(&h, vec![entry(AccessLevel::Read)])
        .await
        .unwrap();
    assert!(grant(
        &h,
        &people.user_group_id,
        meridian_access::ALL_ACCOUNTS,
        &readers.access_group_id
    )
    .await
    .is_ok());
}

#[tokio::test]
async fn a_claim_code_links_the_first_deployment_admin_to_all_plugins_admin() {
    let h = harness("dashboard-1");
    *h.platform.redeem.lock().unwrap() = true;
    assert!(redeem(&h, ADA).await.redeemed);
    let after = records(&h).await;
    let granted: Vec<&str> = after
        .permissions
        .iter()
        .map(|p| p.access_group_id.as_str())
        .collect();
    assert_eq!(
        granted,
        [DEPLOYMENT_ADMIN, meridian_access::ALL_PLUGINS_ADMIN]
    );
    let ada = meridian_access::person_access(&after, ADA, &[]);
    assert!(ada.deployment_admin && ada.administers("oms-1"));
}

#[tokio::test]
async fn an_account_has_one_external_account_and_two_of_one_connection_are_two_accounts() {
    // W6.4; the product owner, 2026-10-01: "Two custodians are considered two
    // accounts", and "nothing preclude a fund to have two accounts at the
    // same custodian for different purpose".
    let h = harness("oms-1");
    let growth = account(&h, "Growth").await;
    let income = account(&h, "Income").await;
    link_for(&h, link_request("oms-1", &growth.account_id, ""), ADA)
        .await
        .expect("the first");
    link_for(&h, link_request("oms-1", &growth.account_id, ""), ADA)
        .await
        .expect("the same link again");

    let second = LinkExternalAccountRequest {
        external_account_id: "st-2".into(),
        ..link_request("oms-1", &growth.account_id, "")
    };
    let refused = link_for(&h, second.clone(), ADA).await.unwrap_err();
    assert!(
        refused.contains(&format!(
            "{} already has external account st-1 linked (oms-1); an account has one external \
             account: link st-2 to another account, or a new one",
            growth.account_id
        )),
        "{refused}"
    );
    // A component's plain refusal, which the sidecar sends ABORTED, as the
    // link-external-account fixture gives this case.
    assert!(!refused.contains("[refusal-status"), "{refused}");
    assert_eq!(records(&h).await.links.len(), 1, "nothing was linked");

    // Another external account of the same connection, to another account.
    let admitted = link_for(
        &h,
        LinkExternalAccountRequest {
            account_id: income.account_id.clone(),
            ..second
        },
        ADA,
    )
    .await
    .expect("admitted");
    assert_eq!(admitted.account_id, income.account_id);
    assert_eq!(records(&h).await.links.len(), 2);
}

#[test]
fn accounts_linked_twice_before_the_rule_are_reported_and_kept() {
    let snapshot = crate::store::Snapshot {
        links: vec![
            ExternalAccountLink {
                plugin_instance_id: "snaptrade-1".into(),
                external_account_id: "st-1".into(),
                account_id: "ACC-1".into(),
            },
            ExternalAccountLink {
                plugin_instance_id: "snaptrade-1".into(),
                external_account_id: "st-2".into(),
                account_id: "ACC-1".into(),
            },
            ExternalAccountLink {
                plugin_instance_id: "snaptrade-1".into(),
                external_account_id: "st-3".into(),
                account_id: "ACC-2".into(),
            },
        ],
        ..Default::default()
    };
    assert_eq!(
        crate::rules::accounts_linked_twice(&snapshot),
        vec![(
            "ACC-1".to_string(),
            vec![
                "st-1 (snaptrade-1)".to_string(),
                "st-2 (snaptrade-1)".to_string()
            ]
        )]
    );
}

// ── Access per role (contract v15, decisions/033) ─────────────────────────

fn on_role(plugin: &str, role: &str, level: AccessLevel) -> AccessEntry {
    AccessEntry {
        plugin_instance_id: plugin.into(),
        level: level as i32,
        role: role.into(),
    }
}

/// A plugin holding custody and operations, and one holding none.
fn two_roles_and_none(h: &Harness) {
    h.store
        .record_plugin(&KnownPlugin {
            plugin_instance_id: "ops-1".into(),
            roles: vec!["custody".into(), "operations".into()],
            last_reported_at_ns: 0,
        })
        .unwrap();
    h.store
        .record_plugin(&KnownPlugin {
            plugin_instance_id: "tool-1".into(),
            roles: vec![],
            last_reported_at_ns: 0,
        })
        .unwrap();
}

#[tokio::test]
async fn an_access_entry_names_one_role_its_plugin_holds() {
    let h = harness("dashboard-1");
    two_roles_and_none(&h);
    let per_role = access_group(
        &h,
        vec![
            on_role("ops-1", "operations", AccessLevel::Write),
            on_role("ops-1", "custody", AccessLevel::Read),
            on_role("ops-1", "custody", AccessLevel::Admin),
        ],
    )
    .await
    .unwrap();
    assert_eq!(per_role.entries[0].role, "operations");

    let stranger = access_group(&h, vec![on_role("ops-1", "oms", AccessLevel::Write)])
        .await
        .unwrap_err();
    assert!(
        stranger.contains("not launched with") && stranger.contains("custody, operations"),
        "{stranger}"
    );
    let component = access_group(&h, vec![on_role("ops-1", "street", AccessLevel::Read)])
        .await
        .unwrap_err();
    assert!(component.contains("custody, operations"), "{component}");
    let role_less = access_group(&h, vec![on_role("ops-1", "", AccessLevel::Read)])
        .await
        .unwrap_err();
    assert!(role_less.contains("names no role"), "{role_less}");
    let on_none = access_group(&h, vec![on_role("tool-1", "custody", AccessLevel::Read)])
        .await
        .unwrap_err();
    assert!(on_none.contains("granted as a whole"), "{on_none}");
    assert!(
        access_group(&h, vec![on_role("tool-1", "", AccessLevel::Read)])
            .await
            .is_ok()
    );
    let both = access_group(
        &h,
        vec![
            on_role("ops-1", "custody", AccessLevel::Read),
            on_role("ops-1", "custody", AccessLevel::Write),
        ],
    )
    .await
    .unwrap_err();
    assert!(both.contains("custody on ops-1 is named at both"), "{both}");
    // Read on one role and write on another is not both.
    assert!(access_group(
        &h,
        vec![
            on_role("ops-1", "custody", AccessLevel::Read),
            on_role("ops-1", "operations", AccessLevel::Write),
        ],
    )
    .await
    .is_ok());
}

#[tokio::test]
async fn an_entry_that_no_longer_matches_is_kept_as_written_never_refused_for_being_there() {
    let h = harness("dashboard-1");
    two_roles_and_none(&h);
    let group = access_group(&h, vec![on_role("ops-1", "custody", AccessLevel::Read)])
        .await
        .unwrap();
    // Relaunched without custody.
    h.store
        .record_plugin(&KnownPlugin {
            plugin_instance_id: "ops-1".into(),
            roles: vec!["operations".into()],
            last_reported_at_ns: 1,
        })
        .unwrap();
    let mut edited = group.clone();
    edited.name = "Trading desk".into();
    edited
        .entries
        .push(on_role("ops-1", "operations", AccessLevel::Write));
    let saved: AccessGroup = ask(
        &h,
        DEFINE_ACCESS_GROUP,
        "meridian.v1.DefineAccessGroupRequest",
        DefineAccessGroupRequest {
            access_group: Some(edited),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        saved.entries[0].role, "custody",
        "kept as the admin wrote it"
    );
    // A new entry naming the dropped role is refused.
    let mut again = saved.clone();
    again
        .entries
        .push(on_role("ops-1", "custody", AccessLevel::Admin));
    let refused: Result<AccessGroup, String> = ask(
        &h,
        DEFINE_ACCESS_GROUP,
        "meridian.v1.DefineAccessGroupRequest",
        DefineAccessGroupRequest {
            access_group: Some(again),
        },
    )
    .await;
    assert!(refused.unwrap_err().contains("not launched with"));
}

#[tokio::test]
async fn the_records_carry_each_known_plugins_roles() {
    let h = harness("dashboard-1");
    two_roles_and_none(&h);
    let known = records(&h).await.known_plugins;
    let named: Vec<(String, Vec<String>)> = known
        .into_iter()
        .map(|plugin| (plugin.plugin_instance_id, plugin.roles))
        .collect();
    assert!(named.contains(&("ops-1".into(), vec!["custody".into(), "operations".into()])));
    assert!(named.contains(&("tool-1".into(), vec![])));
    assert!(named.contains(&("oms-1".into(), vec!["oms".into()])));
}

#[tokio::test]
async fn every_grant_change_is_its_own_record_naming_who_and_when() {
    let h = harness("dashboard-1");
    two_roles_and_none(&h);
    let group = access_group(&h, vec![on_role("ops-1", "custody", AccessLevel::Read)])
        .await
        .unwrap();
    let mut changed = group.clone();
    changed.entries[0].level = AccessLevel::Write as i32;
    let _: AccessGroup = ask(
        &h,
        DEFINE_ACCESS_GROUP,
        "meridian.v1.DefineAccessGroupRequest",
        DefineAccessGroupRequest {
            access_group: Some(changed.clone()),
        },
    )
    .await
    .unwrap();
    // Saved again unchanged: nothing to record.
    let _: AccessGroup = ask(
        &h,
        DEFINE_ACCESS_GROUP,
        "meridian.v1.DefineAccessGroupRequest",
        DefineAccessGroupRequest {
            access_group: Some(changed),
        },
    )
    .await
    .unwrap();
    let people = user_group(&h).await;
    let growth = account_group(&h, &[&account(&h, "Growth").await]).await;
    let permission = grant(
        &h,
        &people.user_group_id,
        &growth.account_group_id,
        &group.access_group_id,
    )
    .await
    .unwrap();
    let withdrawn: RevokePermissionReply = ask(
        &h,
        WITHDRAW_PERMISSION,
        "meridian.v1.RevokePermissionRequest",
        RevokePermissionRequest {
            permission_id: permission.permission_id.clone(),
            note: "no longer needed".into(),
        },
    )
    .await
    .unwrap();
    assert!(withdrawn.withdrawn);

    let records = h.store.access_changes(&group.access_group_id).unwrap();
    let kinds: Vec<_> = records.iter().map(|record| record.kind).collect();
    use crate::AccessChangeKind::*;
    assert_eq!(kinds, [Defined, Changed, Granted, Withdrawn]);
    assert!(records.iter().all(|record| record.by == ADA));
    assert!(records
        .iter()
        .all(|record| record.at_ns == 1_790_380_800_000_000_000));
    assert_eq!(records[0].was, "");
    assert_eq!(records[0].became, "\"Trading\": ops-1 custody read");
    assert_eq!(records[1].was, "\"Trading\": ops-1 custody read");
    assert_eq!(records[1].became, "\"Trading\": ops-1 custody write");
    assert_eq!(records[2].permission_id, permission.permission_id);
    assert!(records[2].became.contains(&growth.account_group_id));
    assert!(records[3].was.contains(&people.user_group_id) && records[3].became.is_empty());
}

/// Decision 47 (roadmap v31a item 13, decisions/031): each user-group and
/// account-group change is its own record -- defined or changed, what it was
/// and what it became, who, through which delegation, and when -- and saving
/// one unchanged records nothing.
#[tokio::test]
async fn every_user_group_and_account_group_change_is_its_own_record() {
    use crate::groups::{GroupChangeKind::*, GroupKind};
    let h = harness("dashboard-1");
    let traders = user_group(&h).await;
    let mut renamed = traders.clone();
    renamed.name = "Desk".into();
    renamed.logins = vec!["local|grace".into()];
    // Through a delegation: the record names it.
    let stamp = meridian_bus::Stamp {
        acting_for_subject: ADA.into(),
        acting_through_delegation: "DLG-7".into(),
        acting_through_client: "Claude".into(),
        ..meridian_bus::Stamp::default()
    };
    for _ in 0..2 {
        // The second time, saved unchanged: nothing more to record.
        h.bus
            .call_stamped(
                DEFINE_USER_GROUP,
                "meridian.v1.DefineUserGroupRequest",
                DefineUserGroupRequest {
                    user_group: Some(renamed.clone()),
                }
                .encode_to_vec(),
                None,
                None,
                &stamp,
            )
            .await
            .unwrap();
    }
    let records = h
        .store
        .group_changes(GroupKind::User, &traders.user_group_id)
        .unwrap();
    let kinds: Vec<_> = records.iter().map(|record| record.kind).collect();
    assert_eq!(kinds, [Defined, Changed]);
    assert!(records.iter().all(|record| record.by == ADA));
    assert!(records
        .iter()
        .all(|record| record.at_ns == 1_790_380_800_000_000_000 && !record.backfilled));
    assert_eq!(records[0].delegation, "");
    assert_eq!(records[1].delegation, "DLG-7");
    assert_eq!(records[0].was, "");
    assert_eq!(
        records[0].became,
        "\"Traders\": directory groups trading-desk; logins none"
    );
    assert_eq!(records[1].was, records[0].became);
    assert_eq!(
        records[1].became,
        "\"Desk\": directory groups trading-desk; logins local|grace"
    );

    let growth = account(&h, "Growth").await;
    let value = account(&h, "Value").await;
    let group = account_group(&h, &[&growth]).await;
    let mut widened = group.clone();
    widened.account_ids.push(value.account_id.clone());
    let _: AccountGroup = ask(
        &h,
        DEFINE_ACCOUNT_GROUP,
        "meridian.v1.DefineAccountGroupRequest",
        DefineAccountGroupRequest {
            account_group: Some(widened),
        },
    )
    .await
    .unwrap();
    let records = h
        .store
        .group_changes(GroupKind::Account, &group.account_group_id)
        .unwrap();
    let kinds: Vec<_> = records.iter().map(|record| record.kind).collect();
    assert_eq!(kinds, [Defined, Changed]);
    assert!(records.iter().all(|record| record.by == ADA));
    assert_eq!(
        records[0].became,
        format!("\"Growth\": accounts {}", growth.account_id)
    );
    assert_eq!(
        records[1].became,
        format!(
            "\"Growth\": accounts {}, {}",
            growth.account_id, value.account_id
        )
    );
    assert!(
        h.store
            .group_changes(GroupKind::User, &group.account_group_id)
            .unwrap()
            .is_empty(),
        "an account group's records are not a user group's"
    );
}

/// Contract v16 (W6.25, W4.7, W6.11): a hold a deployment admin sets reaches
/// the sidecar of each instance it covers on its configuration, the records
/// carry it, and a window setting below it is refused naming the setting.
#[tokio::test]
async fn a_hold_reaches_the_sidecars_it_covers_and_holds_a_window_back() {
    let h = harness("dashboard-1");
    h.store
        .record_plugin(&KnownPlugin {
            plugin_instance_id: "custody-1".into(),
            roles: vec!["custody".into()],
            last_reported_at_ns: 0,
        })
        .unwrap();
    h.store
        .record_declared_settings(
            "custody-1",
            &[
                SettingDeclaration {
                    name: "activity_window_days".into(),
                    r#type: SettingType::Integer as i32,
                    ..Default::default()
                },
                SettingDeclaration {
                    name: "activity_past_window".into(),
                    r#type: SettingType::Choice as i32,
                    choices: ["archived", "kept", "deleted"]
                        .iter()
                        .map(|value| SettingChoice {
                            value: value.to_string(),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                },
            ],
            0,
        )
        .unwrap();
    let mut changed = h.bus.subscribe_every(PLUGIN_CONFIGURATION_CHANGED);
    let set: meridian_domain::v1::Hold = ask(
        &h,
        crate::archive::SET_HOLD,
        "meridian.v1.SetHoldRequest",
        meridian_domain::v1::SetHoldRequest {
            role: "custody".into(),
            days: 2190,
            write_once: false,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(set.updated_by, ADA);
    let told = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let delivery = changed.recv().await.expect("announced");
            let event =
                PluginConfigurationChangedEvent::decode(&delivery.envelope.payload[..]).unwrap();
            if event.plugin_instance_id == "custody-1" {
                return event;
            }
        }
    })
    .await
    .expect("the custody instance was told its configuration changed");
    assert_eq!(told.plugin_instance_id, "custody-1");
    // What its sidecar is told on its configuration.
    let configured = configuration(
        &h.store.snapshot().unwrap(),
        "custody-1",
        &SettingsKey::holding(&[7u8; 32]),
    );
    assert_eq!(configured.hold_days, 2190);
    assert_eq!(records(&h).await.holds, vec![set]);

    let refused = ask::<_, PluginSettingsRecord>(
        &h,
        SET_PLUGIN_SETTINGS,
        "meridian.v1.SetPluginSettingsRequest",
        SetPluginSettingsRequest {
            plugin_instance_id: "custody-1".into(),
            values: vec![PluginSettingValue {
                name: "activity_window_days".into(),
                value: "30".into(),
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(
        refused.contains("activity_window_days: 30 is below the hold of 2,190 days"),
        "{refused}"
    );
    // A role that is no edge role is refused, naming it.
    let oms = ask::<_, meridian_domain::v1::Hold>(
        &h,
        crate::archive::SET_HOLD,
        "meridian.v1.SetHoldRequest",
        meridian_domain::v1::SetHoldRequest {
            role: "oms".into(),
            days: 30,
            write_once: false,
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(oms.contains("oms is not an edge role"), "{oms}");
}

/// Set as Ada through a delegation and its client, with a note and the
/// record's `updated_at_ns` as read, as core's settings tool sends it
/// (W6.20, contract v17).
async fn set_through(
    h: &Harness,
    values: &[(&str, &str)],
    cleared: &[&str],
    note: &str,
    against_updated_at_ns: i64,
) -> Result<PluginSettingsRecord, String> {
    let request = SetPluginSettingsRequest {
        plugin_instance_id: "oms-1".into(),
        values: values
            .iter()
            .map(|(name, value)| PluginSettingValue {
                name: (*name).into(),
                value: (*value).into(),
            })
            .collect(),
        cleared: cleared.iter().map(|name| (*name).into()).collect(),
        note: note.into(),
        against_updated_at_ns,
    };
    let stamp = meridian_bus::Stamp {
        prepared_call_id: Default::default(),
        acting_for_subject: ADA.into(),
        acting_through_delegation: "DLG-7".into(),
        acting_through_client: "Claude".into(),
        account_scope: None,
        ..meridian_bus::Stamp::default()
    };
    let (_, bytes) = h
        .bus
        .call_stamped(
            SET_PLUGIN_SETTINGS,
            "meridian.v1.SetPluginSettingsRequest",
            request.encode_to_vec(),
            None,
            None,
            &stamp,
        )
        .await
        .map_err(|failed| failed.to_string())?;
    Ok(PluginSettingsRecord::decode(&bytes[..]).unwrap())
}

#[tokio::test]
async fn each_settings_last_change_names_the_delegation_and_client_and_a_secret_is_only_dated() {
    let h = harness("dashboard-1");
    reported(&h, true, declared(), 1).await;
    // A person at the page first: no delegation, no client.
    let first = set(&h, "oms-1", &[("poll_minutes", "15")], &[])
        .await
        .unwrap();
    let record = set_through(
        &h,
        &[("api_key", SECRET)],
        &[],
        "Rotated the key the vendor reissued.",
        first.updated_at_ns,
    )
    .await
    .unwrap();
    let change = |name: &str| {
        record
            .changes
            .iter()
            .find(|c| c.name == name)
            .cloned()
            .unwrap()
    };
    assert_eq!(record.changes.len(), 2, "one per setting ever changed");
    let key = change("api_key");
    assert_eq!(key.changed_by, ADA);
    assert_eq!(key.changed_at_ns, FixedClock.now_ns());
    assert_eq!(key.acting_through_delegation, "DLG-7");
    assert_eq!(key.client_name, "Claude");
    // Its note is read beside who made it (contract v17).
    assert_eq!(key.note, "Rotated the key the vendor reissued.");
    let poll = change("poll_minutes");
    assert!(poll.acting_through_delegation.is_empty() && poll.client_name.is_empty());
    assert!(poll.note.is_empty(), "none given at the page");
    assert!(
        !contains(&record.encode_to_vec(), SECRET),
        "never its value"
    );
    // The change's own record keeps the client and the note.
    let kept = h.store.plugin_setting_changes("oms-1").unwrap();
    let last = kept.last().unwrap();
    assert_eq!(
        (
            last.name.as_str(),
            last.delegation.as_str(),
            last.client.as_str()
        ),
        ("api_key", "DLG-7", "Claude")
    );
    assert_eq!(last.note, "Rotated the key the vendor reissued.");
    // And the dashboard reads the same.
    assert_eq!(records(&h).await.plugin_settings[0].changes, record.changes);
}

#[tokio::test]
async fn a_change_against_a_record_changed_since_it_was_read_is_refused_naming_the_field() {
    let h = harness("dashboard-1");
    reported(&h, true, declared(), 1).await;
    let read = records(&h).await.plugin_settings[0].updated_at_ns;
    assert_eq!(read, 0, "nothing ever changed");
    set(&h, "oms-1", &[("poll_minutes", "15")], &[])
        .await
        .unwrap();
    let refused = set_through(&h, &[("poll_minutes", "30")], &[], "Slower.", 7)
        .await
        .unwrap_err();
    assert!(refused.contains("against_updated_at_ns"), "{refused}");
    let detail = refused
        .split_once("failed: ")
        .map_or(refused.as_str(), |(_, d)| d);
    assert_eq!(
        meridian_bus::read_refusal(detail).map(|(reason, _)| reason),
        Some(meridian_pb::v1::RefusalReason::RecordChanged as i32),
        "{refused}"
    );
    let snapshot = h.store.snapshot().unwrap();
    let held = snapshot
        .settings
        .iter()
        .find(|s| s.name == "poll_minutes")
        .unwrap();
    assert_eq!(held.held, Held::Plain("15".into()), "nothing changed");
    // Against the record as it stands, it is made; 0 once anything is
    // saved is "against a record never saved", refused naming the field
    // (contract v18; v17's security review, I1).
    let now = records(&h).await.plugin_settings[0].updated_at_ns;
    set_through(&h, &[("poll_minutes", "30")], &[], "Slower.", now)
        .await
        .unwrap();
    let never = set_through(&h, &[("poll_minutes", "45")], &[], "Slower still.", 0)
        .await
        .unwrap_err();
    assert!(never.contains("against_updated_at_ns"), "{never}");
    assert!(never.contains("never saved"), "{never}");
    // A note past its bound is refused, naming it.
    let now = records(&h).await.plugin_settings[0].updated_at_ns;
    let long = "n".repeat(crate::MOST_NOTE + 1);
    let refused = set_through(&h, &[("poll_minutes", "60")], &[], &long, now)
        .await
        .unwrap_err();
    assert!(refused.contains("note"), "{refused}");
}

#[tokio::test]
async fn a_change_against_a_never_saved_read_is_made_only_while_nothing_is_saved() {
    // v17's security review, I1: an agent reads a record never saved (0); a
    // person then saves at the page; the agent's change against 0 is
    // refused, never replacing what the person saved.
    let h = harness("dashboard-1");
    reported(&h, true, declared(), 1).await;
    assert_eq!(records(&h).await.plugin_settings[0].updated_at_ns, 0);
    set(&h, "oms-1", &[("poll_minutes", "15")], &[])
        .await
        .unwrap();
    let refused = set_through(&h, &[("poll_minutes", "30")], &[], "Agent's read.", 0)
        .await
        .unwrap_err();
    assert!(refused.contains("against_updated_at_ns"), "{refused}");
    let held = h.store.snapshot().unwrap();
    let held = held
        .settings
        .iter()
        .find(|s| s.name == "poll_minutes")
        .unwrap();
    assert_eq!(held.held, Held::Plain("15".into()), "the person's stands");
    // On a record still never saved, a change against 0 is made.
    let fresh = harness("dashboard-1");
    reported(&fresh, true, declared(), 1).await;
    set_through(&fresh, &[("poll_minutes", "30")], &[], "First.", 0)
        .await
        .unwrap();
}

/// Approved 2026-10-14: closing an account still linked, granted or mapped
/// is refused, naming each; never left dangling.
#[tokio::test]
async fn an_account_still_linked_granted_or_mapped_is_not_closed_and_each_is_named() {
    let h = harness("dashboard-1");
    let open = account(&h, "Primary").await;
    h.store
        .put_link(&ExternalAccountLink {
            plugin_instance_id: "oms-1".into(),
            external_account_id: "101-001-1".into(),
            account_id: open.account_id.clone(),
        })
        .unwrap();
    let close = || async {
        ask::<_, AccountRecord>(
            &h,
            CLOSE_ACCOUNT,
            "meridian.v1.CloseAccountRequest",
            CloseAccountRequest {
                account_id: open.account_id.clone(),
                ..Default::default()
            },
        )
        .await
    };
    let refused = close().await.unwrap_err();
    assert!(
        refused.contains("unlink 101-001-1 from oms-1 first"),
        "{refused}"
    );
    assert!(
        refused.contains("withdraw dashboard-1's grant of it first"),
        "{refused}"
    );
    assert!(refused.contains("fields=account_id"), "{refused}");
    assert_eq!(
        records(&h).await.accounts[0].state,
        AccountState::Open as i32
    );

    // Each undone, its own record; then it closes.
    h.store
        .put_link(&ExternalAccountLink {
            plugin_instance_id: "oms-1".into(),
            external_account_id: "101-001-1".into(),
            account_id: String::new(),
        })
        .unwrap();
    ungranted(&h, &open.account_id);
    assert_eq!(close().await.unwrap().state, AccountState::Closed as i32);
}

/// W6.35, W7.5 (contract v26): the deployment's time zone, America/New_York
/// until set; a change names an IANA zone and says why, each its own record;
/// the first run's zone recorded once where nothing set one before.
#[tokio::test]
async fn the_deployments_time_zone_is_new_york_until_set_each_change_its_own_record() {
    let h = harness("dashboard-1");
    let read = || {
        ask::<_, meridian_domain::v1::DeploymentTimeZoneSetting>(
            &h,
            crate::service::READ_DEPLOYMENT_TIME_ZONE,
            "meridian.v1.ReadDeploymentTimeZoneRequest",
            meridian_domain::v1::ReadDeploymentTimeZoneRequest {},
        )
    };
    let set = |zone: &str, reason: &str| {
        ask::<_, meridian_domain::v1::DeploymentTimeZoneSetting>(
            &h,
            crate::service::SET_DEPLOYMENT_TIME_ZONE,
            "meridian.v1.SetDeploymentTimeZoneRequest",
            meridian_domain::v1::SetDeploymentTimeZoneRequest {
                deployment_time_zone: zone.into(),
                reason: reason.into(),
            },
        )
    };
    let default = read().await.unwrap();
    assert_eq!(default.deployment_time_zone, "America/New_York");
    assert_eq!(default.changed_at_ns, 0);
    assert_eq!(
        default.affirmation_deadline, 0,
        "no operations instance launched"
    );
    let refused = set("Mars/Olympus_Mons", "moving").await.unwrap_err();
    assert!(refused.contains("deployment_time_zone"), "{refused}");
    let refused = set("Europe/London", " ").await.unwrap_err();
    assert!(refused.contains("fields=reason"), "{refused}");
    let changed = set("Europe/London", "the firm's office moved")
        .await
        .unwrap();
    assert_eq!(changed.deployment_time_zone, "Europe/London");
    assert!(changed.changed_at_ns > 0);
    assert!(!changed.changed_by.is_empty());
    assert_eq!(read().await.unwrap().deployment_time_zone, "Europe/London");
    // The first run's zone is recorded only where nothing was set.
    assert!(
        !crate::service::record_first_run_time_zone(h.store.as_ref(), "Asia/Tokyo", "", 9).unwrap()
    );
    let fresh = crate::memory::MemoryStore::default();
    assert!(
        crate::service::record_first_run_time_zone(&fresh, "Asia/Tokyo", "local|ada", 9).unwrap()
    );
    assert_eq!(
        fresh.deployment_time_zone().unwrap().unwrap().changed_by,
        "local|ada",
        "names the administrator the wizard was told"
    );
    assert!(crate::service::record_first_run_time_zone(&fresh, "Nowhere/Here", "", 10).is_ok());
    let unnamed = crate::memory::MemoryStore::default();
    assert!(crate::service::record_first_run_time_zone(&unnamed, "Nowhere/Here", "", 10).is_err());
    assert!(crate::service::record_first_run_time_zone(&unnamed, "Asia/Tokyo", "", 11).unwrap());
    assert_eq!(
        unnamed.deployment_time_zone().unwrap().unwrap().changed_by,
        "first-run"
    );
}

/// W6.36 (contract v27; rulings 462 and 483): the FX pivot currencies, none
/// set until a deployment admin orders them -- read as USD's and then EUR's
/// -- one to four fiat cash instruments, none twice, never a token, each change
/// saying why and its own record.
#[tokio::test]
async fn the_stale_reference_actions_permitted_are_refuse_only_until_a_deployment_admin_permits_warn(
) {
    // Contract v28 (W6.38; rulings 517, 600).
    let h = harness("dashboard-1");
    let read = || {
        ask::<_, meridian_domain::v1::StaleReferenceActionsPermittedSetting>(
            &h,
            crate::service::READ_STALE_REFERENCE_ACTIONS_PERMITTED,
            "meridian.v1.ReadStaleReferenceActionsPermittedRequest",
            meridian_domain::v1::ReadStaleReferenceActionsPermittedRequest {},
        )
    };
    let set = |warn: bool, reason: &str| {
        ask::<_, meridian_domain::v1::StaleReferenceActionsPermittedSetting>(
            &h,
            crate::service::SET_STALE_REFERENCE_ACTIONS_PERMITTED,
            "meridian.v1.SetStaleReferenceActionsPermittedRequest",
            meridian_domain::v1::SetStaleReferenceActionsPermittedRequest {
                warn_permitted: warn,
                reason: reason.into(),
            },
        )
    };
    let default = read().await.unwrap();
    assert!(!default.warn_permitted && default.changed_at_ns == 0);
    assert!(set(true, " ").await.unwrap_err().contains("fields=reason"));
    let changed = set(true, "the desk works delayed reference prices")
        .await
        .unwrap();
    assert!(changed.warn_permitted && changed.changed_at_ns > 0);
    assert!(read().await.unwrap().warn_permitted);
}

#[tokio::test]
async fn a_permission_withdrawn_says_why_or_is_refused() {
    // Contract v28 (W6.7, ruling 549): the note is required.
    let h = harness("dashboard-1");
    let refused = ask::<_, RevokePermissionReply>(
        &h,
        WITHDRAW_PERMISSION,
        "meridian.v1.RevokePermissionRequest",
        RevokePermissionRequest {
            permission_id: "PRM-1".into(),
            note: "  ".into(),
        },
    )
    .await
    .unwrap_err();
    assert!(refused.contains("fields=note"), "{refused}");
}

#[tokio::test]
async fn the_series_request_rule_is_a_deployment_admins_each_change_recorded() {
    // Contract v28 (W6.37; rulings 561, 589): orders on, standing wants off
    // and 500 a day by default; a limit of 0 or past 5,000 refused naming
    // it; no reason refused; each change its own record.
    let h = harness("dashboard-1");
    let read = || {
        ask::<_, meridian_domain::v1::SeriesRequestRule>(
            &h,
            crate::service::READ_SERIES_REQUEST_RULE,
            "meridian.v1.ReadSeriesRequestRuleRequest",
            meridian_domain::v1::ReadSeriesRequestRuleRequest {},
        )
    };
    let set = |orders: bool, standing: bool, limit: u32, reason: &str| {
        ask::<_, meridian_domain::v1::SeriesRequestRule>(
            &h,
            crate::service::SET_SERIES_REQUEST_RULE,
            "meridian.v1.SetSeriesRequestRuleRequest",
            meridian_domain::v1::SetSeriesRequestRuleRequest {
                rule: Some(meridian_domain::v1::SeriesRequestRule {
                    orders,
                    standing_wants: standing,
                    daily_limit: limit,
                    ..Default::default()
                }),
                reason: reason.into(),
            },
        )
    };
    let default = read().await.unwrap();
    assert!(default.orders && !default.standing_wants);
    assert_eq!((default.daily_limit, default.changed_at_ns), (500, 0));
    for limit in [0, 5_001] {
        let refused = set(true, true, limit, "chains").await.unwrap_err();
        assert!(refused.contains("fields=rule.daily_limit"), "{refused}");
    }
    let refused = set(true, true, 100, " ").await.unwrap_err();
    assert!(refused.contains("fields=reason"), "{refused}");
    let changed = set(true, true, 100, "the options views watch SPX's chain")
        .await
        .unwrap();
    assert!(changed.standing_wants && changed.daily_limit == 100);
    assert!(changed.changed_at_ns > 0 && !changed.changed_by.is_empty());
    assert_eq!(read().await.unwrap().daily_limit, 100);
}

#[tokio::test]
async fn the_fx_pivot_currencies_are_fiat_ordered_by_a_deployment_admin_each_change_recorded() {
    let h = harness("dashboard-1");
    let read = || {
        ask::<_, meridian_domain::v1::FxPivotCurrenciesSetting>(
            &h,
            crate::service::READ_FX_PIVOT_CURRENCIES,
            "meridian.v1.ReadFxPivotCurrenciesRequest",
            meridian_domain::v1::ReadFxPivotCurrenciesRequest {},
        )
    };
    let set = |pivots: &[&str], reason: &str| {
        ask::<_, meridian_domain::v1::FxPivotCurrenciesSetting>(
            &h,
            crate::service::SET_FX_PIVOT_CURRENCIES,
            "meridian.v1.SetFxPivotCurrenciesRequest",
            meridian_domain::v1::SetFxPivotCurrenciesRequest {
                fx_pivot_currencies: pivots.iter().map(|p| p.to_string()).collect(),
                reason: reason.into(),
            },
        )
    };
    let default = read().await.unwrap();
    assert!(default.fx_pivot_currencies.is_empty());
    assert_eq!(default.changed_at_ns, 0);
    for (pivots, field) in [
        (vec![], "fields=fx_pivot_currencies"),
        (
            vec!["INS-CASHUSD", "INS-CASHUSD"],
            "fields=fx_pivot_currencies[1]",
        ),
        (
            vec!["INS-CASHUSD", "INS-CASHUSDC"],
            "fields=fx_pivot_currencies[1]",
        ),
        (vec!["INS-AAPL"], "fields=fx_pivot_currencies[0]"),
        (
            vec![
                "INS-CASHUSD",
                "INS-CASHEUR",
                "INS-CASHCHF",
                "INS-CASHGBP",
                "INS-CASHJPY",
            ],
            "fields=fx_pivot_currencies",
        ),
    ] {
        let refused = set(&pivots, "ordered").await.unwrap_err();
        assert!(refused.contains(field), "{pivots:?}: {refused}");
    }
    let refused = set(&["INS-CASHEUR"], " ").await.unwrap_err();
    assert!(refused.contains("fields=reason"), "{refused}");
    let changed = set(&["INS-CASHEUR", "INS-CASHUSD"], "the fund reports in euros")
        .await
        .unwrap();
    assert_eq!(
        changed.fx_pivot_currencies,
        vec!["INS-CASHEUR", "INS-CASHUSD"]
    );
    assert!(changed.changed_at_ns > 0 && !changed.changed_by.is_empty());
    assert_eq!(
        read().await.unwrap().fx_pivot_currencies,
        vec!["INS-CASHEUR", "INS-CASHUSD"]
    );
}

/// W3.28 (contract v24): the usage report is on by default; turning it off
/// says why and is its own record; the reports sent are listed.
#[tokio::test]
async fn the_usage_report_is_on_until_a_deployment_admin_turns_it_off_saying_why() {
    let h = harness("dashboard-1");
    let set = |on: bool, reason: &str| {
        ask::<_, meridian_domain::v1::ReportsUsageSetting>(
            &h,
            crate::service::SET_REPORTS_USAGE,
            "meridian.v1.SetReportsInstrumentUsageRequest",
            meridian_domain::v1::SetReportsInstrumentUsageRequest {
                reports_usage: on,
                reason: reason.into(),
            },
        )
    };
    assert!(h.store.reports_usage().unwrap());
    let refused = set(false, "").await.unwrap_err();
    assert!(refused.contains("fields=reason"), "{refused}");
    assert!(
        !set(false, "the firm reports nothing outward")
            .await
            .unwrap()
            .reports_usage
    );
    assert!(!h.store.reports_usage().unwrap());
    let listed: meridian_domain::v1::ListInstrumentUsageReportsReply = ask(
        &h,
        crate::service::LIST_USAGE_REPORTS,
        "meridian.v1.ListInstrumentUsageReportsRequest",
        meridian_domain::v1::ListInstrumentUsageReportsRequest {},
    )
    .await
    .unwrap();
    assert!(listed.reports.is_empty());
}

/// W3.28 (contract v25): the deployment admin declares the licensed schemes,
/// the whole list each time, each one the licence list names, saying why;
/// each change its own record; the setting and the reports read answer them.
#[tokio::test]
async fn the_licensed_schemes_are_declared_from_the_licence_list_saying_why() {
    let h = harness("dashboard-1");
    let set = |schemes: &[&str], reason: &str| {
        ask::<_, meridian_domain::v1::ReportsUsageSetting>(
            &h,
            crate::service::SET_LICENSED_SCHEMES,
            "meridian.v1.SetLicensedSchemesRequest",
            meridian_domain::v1::SetLicensedSchemesRequest {
                licensed_schemes: schemes.iter().map(|s| s.to_string()).collect(),
                reason: reason.into(),
            },
        )
    };
    assert!(h.store.licensed_schemes().unwrap().is_empty());
    let refused = set(&["cusip"], "").await.unwrap_err();
    assert!(refused.contains("fields=reason"), "{refused}");
    let refused = set(&["cusip", "ric"], "licensed").await.unwrap_err();
    assert!(refused.contains("fields=licensed_schemes[1]"), "{refused}");
    let refused = set(&["cusip", "CUSIP"], "licensed").await.unwrap_err();
    assert!(refused.contains("named twice"), "{refused}");
    let setting = set(&[" CUSIP ", "sedol"], "the firm's licences")
        .await
        .unwrap();
    assert_eq!(setting.licensed_schemes, vec!["cusip", "sedol"]);
    assert!(setting.reports_usage);
    assert_eq!(h.store.licensed_schemes().unwrap(), vec!["cusip", "sedol"]);
    let listed: meridian_domain::v1::ListInstrumentUsageReportsReply = ask(
        &h,
        crate::service::LIST_USAGE_REPORTS,
        "meridian.v1.ListInstrumentUsageReportsRequest",
        meridian_domain::v1::ListInstrumentUsageReportsRequest {},
    )
    .await
    .unwrap();
    assert_eq!(listed.licensed_schemes, vec!["cusip", "sedol"]);
    // None declared again is a change too.
    assert!(set(&[], "the licence lapsed")
        .await
        .unwrap()
        .licensed_schemes
        .is_empty());
}

/// Contract v24 (W6.3, CloseAccountRequest.unlink_attached): "Unlink all
/// and close" withdraws every grant, each instance's its own record with
/// the note, and closes in the same step; a link still standing refuses the
/// whole, naming it, and nothing is withdrawn or closed.
#[tokio::test]
async fn unlink_all_and_close_withdraws_each_grant_and_closes_or_changes_nothing() {
    let h = harness("dashboard-1");
    let open = account(&h, "Primary").await;
    h.store
        .set_linkable_accounts(
            "oms-2",
            std::slice::from_ref(&open.account_id),
            &[],
            &crate::store::Author::default(),
            1,
        )
        .unwrap();
    h.store
        .put_link(&ExternalAccountLink {
            plugin_instance_id: "oms-1".into(),
            external_account_id: "101-001-1".into(),
            account_id: open.account_id.clone(),
        })
        .unwrap();
    let (hh, id) = (&h, open.account_id.clone());
    let close = |unlink: bool| {
        let id = id.clone();
        async move {
            ask::<_, AccountRecord>(
                hh,
                CLOSE_ACCOUNT,
                "meridian.v1.CloseAccountRequest",
                CloseAccountRequest {
                    account_id: id,
                    unlink_attached: unlink,
                    note: "the custodian closed it".into(),
                },
            )
            .await
        }
    };
    // A link stands: refused naming it, the grants untouched.
    let refused = close(true).await.unwrap_err();
    assert!(
        refused.contains("unlink 101-001-1 from oms-1 first"),
        "{refused}"
    );
    assert!(!refused.contains("grant"), "{refused}");
    assert!(
        refused.contains("nothing was withdrawn or closed"),
        "{refused}"
    );
    assert!(h
        .store
        .linkable_accounts_changes("oms-2")
        .unwrap()
        .iter()
        .all(|change| change.withdrawn.is_empty()));
    assert_eq!(
        records(&h).await.accounts[0].state,
        AccountState::Open as i32
    );

    h.store
        .put_link(&ExternalAccountLink {
            plugin_instance_id: "oms-1".into(),
            external_account_id: "101-001-1".into(),
            account_id: String::new(),
        })
        .unwrap();
    // Without unlink_attached the grants still refuse it.
    let refused = close(false).await.unwrap_err();
    assert!(
        refused.contains("withdraw oms-2's grant of it first"),
        "{refused}"
    );
    // With it: each grant withdrawn, its own record, and closed.
    assert_eq!(
        close(true).await.unwrap().state,
        AccountState::Closed as i32
    );
    for instance in ["dashboard-1", "oms-2"] {
        let changes = h.store.linkable_accounts_changes(instance).unwrap();
        let last = changes.last().expect("a withdrawal recorded");
        assert_eq!(last.withdrawn, vec![open.account_id.clone()], "{instance}");
        assert!(
            last.note.contains("the custodian closed it"),
            "{}",
            last.note
        );
    }
    assert_eq!(
        records(&h).await.accounts[0].state,
        AccountState::Closed as i32
    );
}

/// W3.28 (contract v24): the reports read says whether the report is on.
#[tokio::test]
async fn the_reports_read_answers_the_setting_in_force() {
    let h = harness("dashboard-1");
    let read = || async {
        ask::<_, meridian_domain::v1::ListInstrumentUsageReportsReply>(
            &h,
            crate::service::LIST_USAGE_REPORTS,
            "meridian.v1.ListInstrumentUsageReportsRequest",
            meridian_domain::v1::ListInstrumentUsageReportsRequest {},
        )
        .await
        .unwrap()
    };
    assert!(read().await.reports_usage, "on by default");
    h.store
        .set_reports_usage(false, &crate::store::Author::default(), 1)
        .unwrap();
    assert!(!read().await.reports_usage);
}

/// The path the dev deployment took on 2026-10-17, end to end in one
/// conductor: a version uploaded as the CLI sends it (the dashboard's
/// /terminal/plugins turns the printed declaration into its proto with
/// `declaration::from_json`), launched from the catalogue on an instance
/// launched before from an older version uploaded with none, and the
/// configuration its sidecar asks for. Registration is held to the
/// declaration the version now running was uploaded with -- not the one the
/// instance was first launched from -- and a registration differing from it
/// is refused naming the difference.
#[tokio::test(flavor = "multi_thread")]
async fn a_relaunched_instance_is_held_to_its_running_version_s_uploaded_declaration() {
    use meridian_domain::v1::{
        CreatePluginReply, LaunchPluginRequest, PluginLaunch, PluginMetadata, PluginVersion,
        RecordPluginUploadRequest, RemovePluginReply, StopPluginRequest,
    };
    use meridian_pb::v1::RegisterRequest;

    let h = harness("oms-1");
    crate::serve_plugins_with(
        Arc::clone(&h.bus),
        h.store.clone() as Arc<dyn Store>,
        Arc::new(FixedClock),
        "localhost:5000".into(),
        crate::ArchiveGrant::default(),
    );
    // The launcher, as told: every create and remove answered.
    h.bus.serve(crate::plugins::CREATE_PLUGIN, |_| {
        Ok((
            "meridian.v1.CreatePluginReply".into(),
            CreatePluginReply {
                workload: "plugin-oms-1".into(),
                ..Default::default()
            }
            .encode_to_vec(),
        ))
    });
    h.bus.serve(crate::plugins::REMOVE_PLUGIN, |_| {
        Ok((
            "meridian.v1.RemovePluginReply".into(),
            RemovePluginReply { removed: true }.encode_to_vec(),
        ))
    });
    let digest = format!("sha256:{}", "3f".repeat(32));
    let upload = |version: &str, declaration| RecordPluginUploadRequest {
        metadata: Some(PluginMetadata {
            name: "rebalancer".into(),
            version: version.into(),
            roles: vec!["oms".into()],
            interface: false,
            sdk_version: "0.29.0".into(),
            declaration,
        }),
        image_digest: digest.clone(),
        ..Default::default()
    };
    let launch = |version: &str| LaunchPluginRequest {
        name: "rebalancer".into(),
        version: version.into(),
        instance_id: "oms-1".into(),
        approved_roles: vec!["oms".into()],
        note: "Run it.".into(),
        ..Default::default()
    };

    // 0.1.0, uploaded before v11 with no declaration, launched and stopped.
    let _: PluginVersion = ask(
        &h,
        crate::plugins::RECORD_PLUGIN_UPLOAD,
        "meridian.v1.RecordPluginUploadRequest",
        upload("0.1.0", None),
    )
    .await
    .unwrap();
    let _: PluginLaunch = ask(
        &h,
        crate::plugins::LAUNCH_PLUGIN,
        "meridian.v1.LaunchPluginRequest",
        launch("0.1.0"),
    )
    .await
    .unwrap();
    let _: PluginLaunch = ask(
        &h,
        crate::plugins::STOP_PLUGIN,
        "meridian.v1.StopPluginRequest",
        StopPluginRequest {
            instance_id: "oms-1".into(),
            note: "For 0.2.0.".into(),
        },
    )
    .await
    .unwrap();

    // 0.2.0, uploaded as the CLI sends it: `meridian-declaration`'s JSON.
    let printed: meridian_domain::declaration::Declared =
        serde_json::from_value(serde_json::json!({
            "secret_settings": [],
            "settings": [{"name": "drift_bps", "label": "Drift", "type": "SETTING_TYPE_STRING"}],
            "reads_external_accounts": false,
        }))
        .unwrap();
    let declared = meridian_domain::declaration::from_json(&printed).unwrap();
    let _: PluginVersion = ask(
        &h,
        crate::plugins::RECORD_PLUGIN_UPLOAD,
        "meridian.v1.RecordPluginUploadRequest",
        upload("0.2.0", Some(declared.clone())),
    )
    .await
    .unwrap();
    let _: PluginLaunch = ask(
        &h,
        crate::plugins::LAUNCH_PLUGIN,
        "meridian.v1.LaunchPluginRequest",
        launch("0.2.0"),
    )
    .await
    .unwrap();

    // What its sidecar asks for: the running version's declaration.
    let configured: PluginConfiguration = ask(
        &h,
        PLUGIN_CONFIGURATION,
        "meridian.v1.ReadPluginConfigurationRequest",
        ReadPluginConfigurationRequest {},
    )
    .await
    .unwrap();
    assert!(configured.launched, "launched from the catalogue");
    let uploaded = configured
        .declaration
        .expect("the declaration 0.2.0 was uploaded with, not 0.1.0's none");
    assert_eq!(uploaded, declared);

    // The sidecar's check against it: the same registration admitted, one
    // registering another setting refused naming it.
    let registering = |declaration: &meridian_pb::v1::PluginDeclaration| RegisterRequest {
        schema_version: "v31".into(),
        settings: declaration.settings.clone(),
        interface: declaration.interface.clone(),
        tools: declaration.tools.clone(),
        reads_external_accounts: declaration.reads_external_accounts,
        declaration: Some(declaration.clone()),
    };
    assert_eq!(
        meridian_sidecar::held::difference(&registering(&declared), &uploaded),
        None
    );
    let mut wider = declared.clone();
    wider.settings.push(meridian_pb::v1::SettingDeclaration {
        name: "venue".into(),
        ..Default::default()
    });
    assert!(
        meridian_sidecar::held::difference(&registering(&wider), &uploaded)
            .is_some_and(|first| first.contains("venue")),
    );
}

/// W12.6 (contract v26; ruling 285): every model id built in until routed;
/// a route names a pricing instance the deployment runs and says why, each
/// change its own record, the table's version one more than its changes.
#[tokio::test]
async fn a_model_id_is_built_in_until_routed_to_a_running_pricing_instance() {
    let h = harness("dashboard-1");
    h.store
        .record_plugin(&KnownPlugin {
            plugin_instance_id: "sample-pricing-1".into(),
            roles: vec!["pricing".into()],
            last_reported_at_ns: 0,
        })
        .unwrap();
    let read = || {
        ask::<_, meridian_domain::v1::ListModelRoutingReply>(
            &h,
            crate::service::LIST_MODEL_ROUTING,
            "meridian.v1.ListModelRoutingRequest",
            meridian_domain::v1::ListModelRoutingRequest {},
        )
    };
    let set = |model: &str, implementation: &str, reason: &str| {
        ask::<_, meridian_domain::v1::ListModelRoutingReply>(
            &h,
            crate::service::SET_MODEL_ROUTING,
            "meridian.v1.SetModelRoutingRequest",
            meridian_domain::v1::SetModelRoutingRequest {
                model_id: model.into(),
                implementation: implementation.into(),
                reason: reason.into(),
            },
        )
    };
    let table = read().await.unwrap();
    assert_eq!(table.version, 1);
    let named: Vec<(&str, &str)> = table
        .routes
        .iter()
        .map(|r| (r.model_id.as_str(), r.implementation.as_str()))
        .collect();
    // Every model id the engine serves, v28's and v29's among them (stage
    // D's routing table), built-in until routed.
    assert_eq!(
        named,
        crate::service::MODEL_IDS
            .iter()
            .map(|model| (*model, "built-in"))
            .collect::<Vec<_>>()
    );
    let refused = set("quoted_price", "oms-1", "prove the seam")
        .await
        .unwrap_err();
    assert!(refused.contains("fields=implementation"), "{refused}");
    let refused = set("quoted_price", "sample-pricing-1", " ")
        .await
        .unwrap_err();
    assert!(refused.contains("fields=reason"), "{refused}");
    let refused = set("heston", "built-in", "later").await.unwrap_err();
    assert!(refused.contains("fields=model_id"), "{refused}");
    // A v29 model routes as any other.
    assert_eq!(
        set("bond_cash_flows", "built-in", "the engine's own")
            .await
            .unwrap()
            .version,
        1,
        "already built-in: nothing changes"
    );
    let routed = set("quoted_price", "sample-pricing-1", "Prove the pricing seam")
        .await
        .unwrap();
    assert_eq!(routed.version, 2);
    let quoted = &routed.routes[1];
    assert_eq!(quoted.implementation, "sample-pricing-1");
    assert_eq!(quoted.reason, "Prove the pricing seam");
    assert!(!quoted.changed_by.is_empty() && quoted.changed_at_ns > 0);
    // The same route again changes nothing; routed back is its own record.
    assert_eq!(
        set("quoted_price", "sample-pricing-1", "again")
            .await
            .unwrap()
            .version,
        2
    );
    let back = set("quoted_price", "built-in", "the plugin is retired")
        .await
        .unwrap();
    assert_eq!(back.version, 3);
    assert_eq!(back.routes[1].implementation, "built-in");
    assert_eq!(h.store.model_routing_changes().unwrap().len(), 2);
}

/// Item 30: the storage copy's record, on the memory store (the Postgres
/// store's in tests/postgres.rs).
mod not_served;

mod storage_copied {
    use crate::store::{Ending, Store};
    use meridian_domain::v1::{PluginLaunch, PluginLaunchState};

    fn launch(instance: &str) -> PluginLaunch {
        PluginLaunch {
            instance_id: instance.into(),
            name: "snaptrade".into(),
            version: "0.1.0".into(),
            state: PluginLaunchState::Launched as i32,
            ..Default::default()
        }
    }

    /// Item 30 (approved 2026-11-17, item 68): the launcher's copy of an
    /// instance's own claim into its shared storage is recorded once a pod of
    /// it is heard registered after the launcher answered -- its pods start
    /// only once the copy is whole -- as `PluginStorageCopied`, on the launch
    /// that copied, once per launch that copied: an earlier pod's report
    /// records nothing, a later report nothing again, nor a later launch the
    /// launcher said copied none, having found it copied. A second copy, into a
    /// shared claim made again, is recorded on its own launch; and a copy whose
    /// launch stopped before a pod was heard is recorded on that launch, by
    /// its launcher, once a later launch's pod is heard (review c5c L6).
    fn a_copy_is_recorded_once_a_pod_is_heard_registered_after_the_launcher_answered(
        store: &dyn Store,
    ) {
        use meridian_domain::v1::PluginStorageCopied;
        let mut launch = launch("feed-1");
        launch.launched_by = "local|ada".into();
        launch.launched_at_ns = 10;
        assert!(store.begin_launch(&launch, "").unwrap());
        assert_eq!(
            store.record_storage_copied("feed-1", 100, 100).unwrap(),
            None
        );
        store
            .pend_storage_copy("feed-1", "check-meridian-runtime-storage-feed-1", 50)
            .unwrap();
        assert_eq!(
            store.record_storage_copied("feed-1", 50, 60).unwrap(),
            None,
            "a report from before the launcher answered is an earlier pod's"
        );
        let copied = PluginStorageCopied {
            instance_id: "feed-1".into(),
            from_claim: "check-meridian-runtime-storage-feed-1".into(),
            to_claim: "check-meridian-runtime-shared-storage-feed-1".into(),
            at_ns: 70,
            launched_by: "local|ada".into(),
        };
        assert_eq!(
            store.record_storage_copied("feed-1", 51, 70).unwrap(),
            Some(copied.clone())
        );
        assert_eq!(
            store.record_storage_copied("feed-1", 80, 90).unwrap(),
            None,
            "once"
        );
        let on = |store: &dyn Store, at: i64| {
            store
                .launches()
                .unwrap()
                .into_iter()
                .find(|held| held.instance_id == "feed-1" && held.launched_at_ns == at)
                .unwrap()
                .storage_copied
        };
        assert_eq!(on(store, 10), Some(copied.clone()));
        // Stopped and launched again, the copy pod found done: the launcher
        // says none, and nothing more is recorded.
        let stop = Ending {
            prepared_call_id: Default::default(),
            state: PluginLaunchState::Stopped,
            by: "local|ada".into(),
            delegation: String::new(),
            client: String::new(),
            note: String::new(),
            at_ns: 150,
            failure: String::new(),
        };
        store.end_launch("feed-1", &stop).unwrap().unwrap();
        launch.launched_at_ns = 200;
        assert!(store.begin_launch(&launch, "").unwrap());
        assert_eq!(
            store.record_storage_copied("feed-1", 220, 230).unwrap(),
            None
        );
        assert_eq!(on(store, 200), None);
        assert_eq!(on(store, 10), Some(copied.clone()));
        // Its shared claim made again, the copy made again: recorded on its
        // own launch.
        let stopped_at = |at_ns: i64| Ending {
            at_ns,
            ..stop.clone()
        };
        store
            .end_launch("feed-1", &stopped_at(250))
            .unwrap()
            .unwrap();
        launch.launched_at_ns = 300;
        launch.launched_by = "local|bo".into();
        assert!(store.begin_launch(&launch, "").unwrap());
        store
            .pend_storage_copy("feed-1", "check-meridian-runtime-storage-feed-1", 310)
            .unwrap();
        let again = PluginStorageCopied {
            at_ns: 330,
            launched_by: "local|bo".into(),
            ..copied.clone()
        };
        assert_eq!(
            store.record_storage_copied("feed-1", 320, 330).unwrap(),
            Some(again.clone())
        );
        assert_eq!(on(store, 300), Some(again));
        assert_eq!(on(store, 10), Some(copied));
        // A launch that copied, stopped before a pod of it was heard; the next
        // finds it copied: recorded on the launch that copied, by its launcher,
        // once the next one's pod is heard.
        launch.instance_id = "feed-2".into();
        launch.launched_at_ns = 10;
        launch.launched_by = "local|ada".into();
        assert!(store.begin_launch(&launch, "").unwrap());
        store
            .pend_storage_copy("feed-2", "check-meridian-runtime-storage-feed-2", 50)
            .unwrap();
        store
            .end_launch("feed-2", &stopped_at(60))
            .unwrap()
            .unwrap();
        launch.launched_at_ns = 100;
        launch.launched_by = "local|bo".into();
        // As several pods: on the shared storage, so its pod is heard only once
        // the marker is there.
        launch.shards = 2;
        assert!(store.begin_launch(&launch, "").unwrap());
        let theirs = store.record_storage_copied("feed-2", 120, 130).unwrap();
        assert_eq!(
            theirs.as_ref().map(|c| (c.launched_by.as_str(), c.at_ns)),
            Some(("local|ada", 130))
        );
        let on_2 = |at: i64| {
            store
                .launches()
                .unwrap()
                .into_iter()
                .find(|held| held.instance_id == "feed-2" && held.launched_at_ns == at)
                .unwrap()
                .storage_copied
        };
        assert_eq!(on_2(10), theirs);
        assert_eq!(on_2(100), None);
        // A launch that copied, whose copy never wrote the marker, stopped; the
        // next as one pod, on its own claim: its pod heard says nothing of the
        // copy, so none is recorded (item 89, review c5c86 L3).
        launch.instance_id = "feed-3".into();
        launch.launched_at_ns = 10;
        assert!(store.begin_launch(&launch, "").unwrap());
        store
            .pend_storage_copy("feed-3", "check-meridian-runtime-storage-feed-3", 50)
            .unwrap();
        store
            .end_launch("feed-3", &stopped_at(60))
            .unwrap()
            .unwrap();
        launch.launched_at_ns = 100;
        launch.shards = 0;
        assert!(store.begin_launch(&launch, "").unwrap());
        assert_eq!(
            store.record_storage_copied("feed-3", 120, 130).unwrap(),
            None,
            "a later launch of one pod"
        );
    }

    /// Review c5c89 M4 and PO item 91 (2026-11-17): only a later launch that
    /// ran on the instance's own claim keeps an earlier launch's copy
    /// unrecorded. One that failed ran nothing, and one that ran as one shard on
    /// the shared storage (`ran_shared`) waited for the copy: the copy is
    /// recorded once a pod is heard, and once only.
    fn only_a_later_launch_on_its_own_claim_keeps_a_copy_unrecorded(store: &dyn Store) {
        let ended = |at_ns: i64, state: PluginLaunchState| Ending {
            prepared_call_id: Default::default(),
            state,
            by: "local|ada".into(),
            delegation: String::new(),
            client: String::new(),
            note: String::new(),
            at_ns,
            failure: if state == PluginLaunchState::Failed {
                "refused".into()
            } else {
                String::new()
            },
        };
        let copied_by = |instance: &str, later: &dyn Fn(&dyn Store)| {
            let mut first = launch(instance);
            first.launched_by = "local|ada".into();
            first.launched_at_ns = 10;
            first.shards = 2;
            assert!(store.begin_launch(&first, "").unwrap());
            store
                .pend_storage_copy(
                    instance,
                    &format!("check-meridian-runtime-storage-{instance}"),
                    50,
                )
                .unwrap();
            store
                .end_launch(instance, &ended(60, PluginLaunchState::Stopped))
                .unwrap()
                .unwrap();
            let mut next = launch(instance);
            next.launched_by = "local|bo".into();
            next.launched_at_ns = 100;
            next.shards = 0;
            assert!(store.begin_launch(&next, "").unwrap());
            later(store);
            store
                .record_storage_copied(instance, 120, 130)
                .unwrap()
                .map(|copied| (copied.launched_by, copied.at_ns))
        };
        // A later launch of one pod that failed.
        assert_eq!(
            copied_by("feed-4", &|store| {
                store
                    .end_launch("feed-4", &ended(110, PluginLaunchState::Failed))
                    .unwrap()
                    .unwrap();
            }),
            Some(("local|ada".to_string(), 130)),
            "a failed later launch ran nothing"
        );
        // A later launch of one pod, run as one shard on the shared storage.
        assert_eq!(
            copied_by("feed-5", &|store| store.keep_ran_shared("feed-5").unwrap()),
            Some(("local|ada".to_string(), 130)),
            "a later launch on the shared storage"
        );
        assert_eq!(
            store.record_storage_copied("feed-5", 140, 150).unwrap(),
            None,
            "once"
        );
        // A later launch of one pod on its own claim: nothing.
        assert_eq!(copied_by("feed-6", &|_| {}), None, "on its own claim");
    }

    #[test]
    fn only_a_later_launch_on_its_own_claim_keeps_a_copy_unrecorded_in_memory() {
        only_a_later_launch_on_its_own_claim_keeps_a_copy_unrecorded(&crate::MemoryStore::new());
    }

    #[test]
    fn the_storage_copy_is_recorded_once_in_memory() {
        a_copy_is_recorded_once_a_pod_is_heard_registered_after_the_launcher_answered(
            &crate::MemoryStore::new(),
        );
    }
}
