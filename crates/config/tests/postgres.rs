//! The configuration store, against Postgres.
//!
//! What only the database can show: the migration seeding deployment admin,
//! the check that a permission to it names no account group, the two atomic
//! operations holding under concurrency, and a snapshot reading back exactly
//! what was written. Run by `make test-store`; fails loudly without a database.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use meridian_changes::scratch::Scratch;
use meridian_config::store::{
    Author, ChangeKind, Ending, Held, KnownPlugin, SettingChange, SettingsAuthor, Store, Withdrawal,
};
use meridian_config::{PostgresStore, SettingsKey, DEPLOYMENT_ADMIN};
use meridian_domain::v1::{
    AccessEntry, AccessGroup, AccountGroup, AccountRecord, AccountState, ExternalAccountLink,
    Permission, PluginLaunch, PluginLaunchState, PluginMetadata, PluginVersion, SignInRecord,
    UserGroup,
};
use meridian_pb::v1::{
    AccessLevel, SettingChoice, SettingCondition, SettingDeclaration, SettingType,
};

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// A suffix no earlier run used: a process's id repeats in a fresh
/// container, and the test database keeps every schema a run made.
/// The clock and the process both: two processes read one nanosecond.
fn unique() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{nanos}_{}", std::process::id())
}

fn base_url() -> String {
    std::env::var("MERIDIAN_TEST_DATABASE_URL").expect(
        "MERIDIAN_TEST_DATABASE_URL is not set. These tests need a real Postgres; \
         run them with `make test-store`.",
    )
}

/// The change log's clock, handed over once a process as each process's main
/// hands it over, so every change a test commits is dated (decisions/031).
fn clocked() {
    meridian_changes::set_clock(std::sync::Arc::new(meridian_clock::SystemClock));
}

/// The URL that reaches a schema of this test's own, to read its tables as a
/// database dump would, and a migrated store in it. The schema is dropped
/// with the URL's last clone (PO 65), and answered first so a test's binding
/// drops it after the store (review c5p L3).
fn store_at(tag: &str) -> (Scratch, PostgresStore) {
    clocked();
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let name = format!("config_{tag}_{}_{seq}", unique());
    let url = Scratch::schema(&base_url(), &name);
    let store = PostgresStore::connect(&url, 4).expect("connects");
    assert!(
        store.verify().is_err(),
        "an empty schema is refused before migrating"
    );
    store
        .migrate(&meridian_clock::SystemClock)
        .expect("migrates");
    store
        .migrate(&meridian_clock::SystemClock)
        .expect("migrating twice is a no-op");
    store.verify().expect("recognised after migrating");
    // As a deployment's first raise leaves the record: every seat take
    // compares with the identity it names (DL 2026-12-21).
    meridian_changes::scratch::answered_here(
        &mut postgres::Client::connect(&url, postgres::NoTls).unwrap(),
    );
    (url, store)
}

fn user_group(id: &str, login: &str) -> UserGroup {
    UserGroup {
        user_group_id: id.into(),
        name: id.into(),
        directory_groups: vec!["desk".into()],
        logins: vec![login.into()],
    }
}

fn admin_permission(id: &str, group: &str) -> Permission {
    Permission {
        permission_id: id.into(),
        user_group_id: group.into(),
        account_group_id: String::new(),
        access_group_id: DEPLOYMENT_ADMIN.into(),
    }
}

#[test]
fn a_fresh_store_has_deployment_admin_and_nobody_holding_it() {
    let (_schema, store) = store_at("fresh");
    let snapshot = store.snapshot().unwrap();
    let built_in = |id: &str| {
        snapshot
            .records
            .access_groups
            .iter()
            .find(|g| g.access_group_id == id)
            .is_some_and(|g| g.built_in)
    };
    assert!(built_in(DEPLOYMENT_ADMIN));
    assert!(built_in(meridian_access::ALL_PLUGINS_ADMIN));
    assert!(
        snapshot
            .records
            .account_groups
            .iter()
            .any(|g| g.account_group_id == meridian_access::ALL_ACCOUNTS
                && g.built_in
                && g.account_ids.is_empty()),
        "All accounts, listing none of its own"
    );
    assert!(snapshot.records.permissions.is_empty());
}

#[test]
fn what_is_written_is_what_a_snapshot_reads_back() {
    let (_schema, store) = store_at("roundtrip");
    let account = AccountRecord {
        account_id: "ACC-1".into(),
        name: "Growth".into(),
        state: AccountState::Open as i32,
        created_at_ns: 7,
        ..AccountRecord::default()
    };
    store.put_account(&account).unwrap();
    store
        .put_account(&AccountRecord {
            name: "Growth Fund".into(),
            ..account.clone()
        })
        .unwrap();
    let group = user_group("UG-1", "ada");
    store.put_user_group(&group, &Author::default(), 1).unwrap();
    let accounts = AccountGroup {
        account_group_id: "AG-1".into(),
        name: "Growth".into(),
        account_ids: vec!["ACC-1".into()],
        built_in: false,
    };
    store
        .put_account_group(&accounts, &Author::default(), 1)
        .unwrap();
    let access = AccessGroup {
        access_group_id: "AX-1".into(),
        name: "Trading".into(),
        entries: vec![
            AccessEntry {
                plugin_instance_id: "oms-1".into(),
                level: AccessLevel::Write as i32,
                role: String::new(),
            },
            AccessEntry {
                plugin_instance_id: "reporting-1".into(),
                level: AccessLevel::Read as i32,
                role: String::new(),
            },
        ],
        built_in: false,
    };
    store
        .put_access_group(&access, &meridian_config::Author::default(), 0)
        .unwrap();
    let permission = Permission {
        permission_id: "PRM-1".into(),
        user_group_id: "UG-1".into(),
        account_group_id: "AG-1".into(),
        access_group_id: "AX-1".into(),
    };
    store
        .add_permission(&permission, &meridian_config::Author::default(), 0)
        .unwrap();
    let link = ExternalAccountLink {
        plugin_instance_id: "oms-1".into(),
        external_account_id: "st-1".into(),
        account_id: "ACC-1".into(),
    };
    store.put_link(&link).unwrap();
    let plugin = KnownPlugin {
        plugin_instance_id: "oms-1".into(),
        roles: vec!["oms".into()],
        last_reported_at_ns: 3,
    };
    store.record_plugin(&plugin).unwrap();

    let snapshot = store.snapshot().unwrap();
    assert_eq!(snapshot.records.accounts[0].name, "Growth Fund");
    assert_eq!(snapshot.records.accounts[0].created_at_ns, 7);
    assert_eq!(
        snapshot.records.accounts[0].custodian, "",
        "none of the four given, none held"
    );
    assert_eq!(snapshot.records.user_groups, [group]);
    assert_eq!(
        snapshot.records.account_groups,
        [accounts, meridian_config::all_accounts()],
        "beside All accounts, built in"
    );
    assert!(
        snapshot.records.access_groups.contains(&access),
        "entries in order"
    );
    assert_eq!(snapshot.records.permissions, [permission]);
    assert_eq!(snapshot.links, std::slice::from_ref(&link));
    assert_eq!(snapshot.plugins, [plugin]);

    store
        .put_link(&ExternalAccountLink {
            account_id: String::new(),
            ..link
        })
        .unwrap();
    assert!(
        store.snapshot().unwrap().links.is_empty(),
        "an empty account unlinks"
    );
}

#[test]
fn a_new_account_and_its_link_are_written_together_or_not_at_all() {
    // W6.4: a link naming a new account creates it and links it in one step.
    let (_schema, store) = store_at("account_and_link");
    let account = AccountRecord {
        account_id: "ACC-NEW".into(),
        name: "Fidelity Brokerage".into(),
        state: AccountState::Open as i32,
        created_at_ns: 9,
        custodian: "Fidelity".into(),
        account_type: "Roth IRA".into(),
        ..AccountRecord::default()
    };
    let link = ExternalAccountLink {
        plugin_instance_id: "snaptrade-1".into(),
        external_account_id: "st-acct-4471".into(),
        account_id: "ACC-NEW".into(),
    };
    store.put_account_and_link(&account, &link).unwrap();
    let snapshot = store.snapshot().unwrap();
    assert_eq!(snapshot.records.accounts, std::slice::from_ref(&account));
    assert_eq!(snapshot.links, std::slice::from_ref(&link));

    // The same account again fails on the account, and the link it would
    // have moved is left as it was: neither is written.
    let other = ExternalAccountLink {
        external_account_id: "st-acct-9".into(),
        ..link.clone()
    };
    assert!(store.put_account_and_link(&account, &other).is_err());
    let snapshot = store.snapshot().unwrap();
    assert_eq!(snapshot.records.accounts.len(), 1);
    assert_eq!(snapshot.links, [link]);
}

#[test]
fn the_table_refuses_a_permission_shaped_wrong_whoever_writes_it() {
    let (_schema, store) = store_at("shape");
    store
        .put_user_group(&user_group("UG-1", "ada"), &Author::default(), 1)
        .unwrap();
    store
        .put_account_group(
            &AccountGroup {
                account_group_id: "AG-1".into(),
                name: "g".into(),
                account_ids: vec![],
                built_in: false,
            },
            &Author::default(),
            1,
        )
        .unwrap();
    let with_accounts = Permission {
        account_group_id: "AG-1".into(),
        ..admin_permission("PRM-1", "UG-1")
    };
    assert!(
        store
            .add_permission(&with_accounts, &meridian_config::Author::default(), 0)
            .is_err(),
        "deployment admin names no account group"
    );
}

#[test]
fn the_latest_sign_in_stands_even_if_an_older_one_arrives_later() {
    let (_schema, store) = store_at("signin");
    let at = |when: i64, group: &str| SignInRecord {
        subject: "ada".into(),
        display_name: "Ada".into(),
        directory_groups: vec![group.into()],
        signed_in_at_ns: when,
    };
    store.record_sign_in(&at(9, "trading-desk")).unwrap();
    store.record_sign_in(&at(5, "ops")).unwrap();
    let people = store.snapshot().unwrap().records.people;
    assert_eq!(people.len(), 1);
    assert_eq!(people[0].directory_groups, ["trading-desk"]);
}

#[test]
fn a_claim_installs_an_admin_while_only_a_misspelt_group_holds_it() {
    // design/a-misspelt-administrators-group (ruled 2026-10-10; H1, 586).
    let (_schema, store) = store_at("misspelt");
    let mut wizard = user_group("UG-wizard", "");
    wizard.logins.clear();
    wizard.directory_groups = vec!["meridain-admins".into()];
    let author = meridian_config::Author::default();
    assert!(store
        .install_first_admin(
            &wizard,
            &[admin_permission("PRM-wizard", "UG-wizard")],
            &author,
            0
        )
        .unwrap());

    let claimed = user_group("UG-claimed", "ada");
    assert!(store
        .install_claimed_admin(
            &claimed,
            &[admin_permission("PRM-claimed", "UG-claimed")],
            &author,
            1
        )
        .unwrap());
    let again = user_group("UG-again", "ben");
    assert!(
        !store
            .install_claimed_admin(
                &again,
                &[admin_permission("PRM-again", "UG-again")],
                &author,
                2
            )
            .unwrap(),
        "a named login holds it now"
    );

    let (_fresh_schema, fresh) = store_at("presented");
    assert!(fresh
        .install_first_admin(
            &wizard,
            &[admin_permission("PRM-wizard", "UG-wizard")],
            &author,
            0
        )
        .unwrap());
    fresh
        .record_sign_in(&SignInRecord {
            subject: "ada".into(),
            display_name: "Ada".into(),
            directory_groups: vec!["meridain-admins".into()],
            signed_in_at_ns: 1,
        })
        .unwrap();
    assert!(
        !fresh
            .install_claimed_admin(
                &claimed,
                &[admin_permission("PRM-claimed", "UG-claimed")],
                &author,
                2
            )
            .unwrap(),
        "a person presented the group"
    );
}

#[test]
fn only_one_of_two_concurrent_redemptions_installs_an_admin() {
    let (_schema, store) = store_at("race");
    let store = Arc::new(store);
    let threads: Vec<_> = (0..2)
        .map(|n| {
            let store = Arc::clone(&store);
            std::thread::spawn(move || {
                let group = user_group(&format!("UG-{n}"), &format!("person-{n}"));
                store
                    .install_first_admin(
                        &group,
                        &[admin_permission(&format!("PRM-{n}"), &group.user_group_id)],
                        &meridian_config::Author::default(),
                        0,
                    )
                    .unwrap()
            })
        })
        .collect();
    let installed: Vec<bool> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert_eq!(
        installed.iter().filter(|won| **won).count(),
        1,
        "{installed:?}"
    );
    assert_eq!(store.snapshot().unwrap().records.permissions.len(), 1);
}

#[test]
fn two_concurrent_withdrawals_cannot_leave_no_admin() {
    let (_schema, store) = store_at("lastadmin");
    let store = Arc::new(store);
    for n in 0..2 {
        let group = user_group(&format!("UG-{n}"), &format!("person-{n}"));
        store.put_user_group(&group, &Author::default(), 1).unwrap();
        store
            .add_permission(
                &admin_permission(&format!("PRM-{n}"), &group.user_group_id),
                &meridian_config::Author::default(),
                0,
            )
            .unwrap();
    }
    let threads: Vec<_> = (0..2)
        .map(|n| {
            let store = Arc::clone(&store);
            std::thread::spawn(move || {
                store
                    .withdraw_permission(
                        &format!("PRM-{n}"),
                        &meridian_config::Author::default(),
                        0,
                    )
                    .unwrap()
            })
        })
        .collect();
    let outcomes: Vec<Withdrawal> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert!(outcomes.contains(&Withdrawal::Withdrawn), "{outcomes:?}");
    assert!(outcomes.contains(&Withdrawal::LastAdmin), "{outcomes:?}");
    assert_eq!(store.snapshot().unwrap().records.permissions.len(), 1);
    assert_eq!(
        store
            .withdraw_permission("PRM-missing", &meridian_config::Author::default(), 0)
            .unwrap(),
        Withdrawal::Unknown
    );
}

// ── The plugin catalogue (W8) ───────────────────────────────────────────────

fn version(name: &str, version: &str) -> PluginVersion {
    PluginVersion {
        metadata: Some(PluginMetadata {
            name: name.into(),
            version: version.into(),
            roles: vec!["custody".into()],
            interface: true,
            sdk_version: "0.2.0".into(),
            // Kept with the version and read back whole (contract v11).
            declaration: Some(meridian_pb::v1::PluginDeclaration {
                algorithms: Default::default(),
                secret_settings: vec!["consumer_key".into()],
                not_carried: vec![],
                storage: Some(meridian_pb::v1::StorageDeclaration {
                    retention_days: 2555,
                    ..Default::default()
                }),
                catalogue: None,
                ..Default::default()
            }),
        }),
        image_digest: format!("sha256:{}", "a".repeat(64)),
        uploaded_by: "local|ada".into(),
        uploaded_at_ns: 1,
        source_registry: "local".into(),
        ..Default::default()
    }
}

fn launch(instance: &str) -> PluginLaunch {
    PluginLaunch {
        instance_id: instance.into(),
        name: "snaptrade".into(),
        version: "0.1.0".into(),
        image_digest: format!("sha256:{}", "a".repeat(64)),
        roles: vec!["custody".into()],
        launched_by: "local|ada".into(),
        launched_at_ns: 2,
        state: PluginLaunchState::Launched as i32,
        ..Default::default()
    }
}

#[test]
fn a_version_is_recorded_once_and_read_back_whole() {
    let (_schema, store) = store_at("versions");
    assert!(store
        .record_plugin_version(&version("snaptrade", "0.1.0"))
        .unwrap());
    let mut changed = version("snaptrade", "0.1.0");
    changed.image_digest = format!("sha256:{}", "b".repeat(64));
    assert!(
        !store.record_plugin_version(&changed).unwrap(),
        "the same name and version again is refused, not an update"
    );
    let catalogue = store.snapshot().unwrap().catalogue;
    assert_eq!(catalogue.versions, vec![version("snaptrade", "0.1.0")]);
}

#[test]
fn a_versions_documentation_is_written_with_it_in_order_and_never_replaced() {
    // Contract v25 (W8.1): the texts in the same transaction as the version.
    use meridian_domain::v1::DocumentationText;
    let (_schema, store) = store_at("documentation");
    let text = |section: &str, markdown: &str| DocumentationText {
        section: section.into(),
        markdown: markdown.into(),
    };
    let texts = vec![
        text("overview", "# SnapTrade\n\nReads brokerage accounts."),
        text("setup", "Enter the client id."),
        text("terms", "SnapTrade's terms apply."),
    ];
    assert!(store
        .record_plugin_version_documented(&version("snaptrade", "0.1.0"), &texts)
        .unwrap());
    assert_eq!(
        store.plugin_documentation("snaptrade", "0.1.0").unwrap(),
        texts
    );
    assert!(!store
        .record_plugin_version_documented(
            &version("snaptrade", "0.1.0"),
            &[text("overview", "Other words.")]
        )
        .unwrap());
    assert_eq!(
        store.plugin_documentation("snaptrade", "0.1.0").unwrap(),
        texts,
        "a version's texts are never replaced"
    );
    // A version with none, and one never recorded, read none.
    assert!(store
        .record_plugin_version(&version("snaptrade", "0.2.0"))
        .unwrap());
    assert!(store
        .plugin_documentation("snaptrade", "0.2.0")
        .unwrap()
        .is_empty());
    assert!(store
        .plugin_documentation("snaptrade", "9.9.9")
        .unwrap()
        .is_empty());
}

#[test]
fn a_version_is_retired_once_its_row_kept_and_who_did_it_recorded() {
    // Contract v25 (W8.15): the retirement written once beside the version.
    let (_schema, store) = store_at("retire");
    store
        .record_plugin_version(&version("snaptrade", "0.1.0"))
        .unwrap();
    let author = meridian_config::Author {
        by: "local|ada".into(),
        delegation: "DLG-1".into(),
        client: "Claude".into(),
        note: "never launched".into(),
        prepared_call_id: String::new(),
    };
    let retired = store
        .retire_plugin_version("snaptrade", "0.1.0", &author, 7)
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            retired.retired_by.as_str(),
            retired.retired_at_ns,
            retired.retired_note.as_str()
        ),
        ("local|ada", 7, "never launched")
    );
    assert_eq!(retired.source_registry, "local");
    assert_eq!(
        store.retirement("snaptrade", "0.1.0").unwrap(),
        Some(author.clone())
    );
    assert!(
        store
            .retire_plugin_version("snaptrade", "0.1.0", &author, 8)
            .unwrap()
            .is_none(),
        "written once"
    );
    assert!(store
        .retire_plugin_version("snaptrade", "9.9.9", &author, 8)
        .unwrap()
        .is_none());
    assert!(store.retirement("snaptrade", "9.9.9").unwrap().is_none());
    // The row is kept: the name and version stay taken.
    assert_eq!(store.snapshot().unwrap().catalogue.versions.len(), 1);
    assert!(!store
        .record_plugin_version(&version("snaptrade", "0.1.0"))
        .unwrap());
}

#[test]
fn the_licensed_schemes_are_the_latest_declaration_each_its_own_row() {
    // Contract v25 (W3.28).
    let (_schema, store) = store_at("licensed");
    assert!(store.licensed_schemes().unwrap().is_empty());
    let author = meridian_config::Author {
        by: "local|ada".into(),
        note: "the firm's licences".into(),
        ..Default::default()
    };
    store
        .set_licensed_schemes(&["cusip".into(), "sedol".into()], &author, 1)
        .unwrap();
    store
        .set_licensed_schemes(&["cusip".into()], &author, 2)
        .unwrap();
    assert_eq!(store.licensed_schemes().unwrap(), vec!["cusip".to_string()]);
}

#[test]
fn each_routing_change_is_its_own_row_read_back_in_order() {
    // Contract v26 (W12.6, migration 0023).
    let (_schema, store) = store_at("routing");
    assert!(store.model_routing_changes().unwrap().is_empty());
    let author = meridian_config::Author {
        by: "local|ada".into(),
        note: "prove the seam".into(),
        ..Default::default()
    };
    store
        .set_model_routing("quoted_price", "sample-pricing-1", &author, 1)
        .unwrap();
    store
        .set_model_routing("quoted_price", "built-in", &author, 2)
        .unwrap();
    let changes = store.model_routing_changes().unwrap();
    assert_eq!(changes.len(), 2);
    assert_eq!(changes[0].implementation, "sample-pricing-1");
    assert_eq!(changes[1].implementation, "built-in");
    assert_eq!(changes[1].changed_by, "local|ada");
    assert_eq!(changes[1].note, "prove the seam");
}

#[test]
fn one_live_launch_per_instance_and_it_ends_once() {
    let (_schema, store) = store_at("launches");
    store
        .record_plugin_version(&version("snaptrade", "0.1.0"))
        .unwrap();
    assert!(store.begin_launch(&launch("snaptrade-1"), "").unwrap());
    assert!(
        !store.begin_launch(&launch("snaptrade-1"), "").unwrap(),
        "live already"
    );
    assert!(
        store.begin_launch(&launch("snaptrade-2"), "").unwrap(),
        "another instance"
    );

    let stop = Ending {
        prepared_call_id: Default::default(),
        state: PluginLaunchState::Stopped,
        by: "local|ada".into(),
        delegation: "DLG-9".into(),
        client: "meridian on ada-laptop".into(),
        note: "Retiring this connection.".into(),
        at_ns: 3,
        failure: String::new(),
    };
    let stopped = store
        .end_launch("snaptrade-1", &stop)
        .unwrap()
        .expect("was live");
    assert_eq!(stopped.state, PluginLaunchState::Stopped as i32);
    assert_eq!(stopped.stopped_at_ns, 3);
    // The stop's note is kept and read with the launch (contract v17).
    assert_eq!(stopped.stopped_note, "Retiring this connection.");
    let read = store.snapshot().unwrap().catalogue.launches;
    let ended = read
        .iter()
        .find(|l| l.instance_id == "snaptrade-1")
        .expect("recorded");
    assert_eq!(ended.stopped_note, "Retiring this connection.");
    assert!(
        store.end_launch("snaptrade-1", &stop).unwrap().is_none(),
        "none live now"
    );
    assert!(
        store.begin_launch(&launch("snaptrade-1"), "").unwrap(),
        "free again"
    );

    // Every launch, read on its own (stage M; audit item 8); a snapshot
    // holds each instance's latest.
    let launches = store.launches().unwrap();
    assert_eq!(launches.len(), 3);
    assert_eq!(launches[0], stop.applied_to(&launch("snaptrade-1")));
    let latest = store.snapshot().unwrap().catalogue.launches;
    assert_eq!(
        latest
            .iter()
            .filter(|l| l.instance_id == "snaptrade-1")
            .count(),
        1,
        "the snapshot holds each instance's latest launch"
    );
    // The stop names its delegation and client, and keeps its note
    // (contract v17).
    assert_eq!(launches[0].stopped_through_delegation, "DLG-9");
    assert_eq!(launches[0].stopped_client_name, "meridian on ada-laptop");
    let notes = store.launch_notes("snaptrade-1").unwrap();
    assert!(notes
        .iter()
        .any(|n| n.act == meridian_config::LaunchAct::Stopped
            && n.note == "Retiring this connection."
            && !n.gap));
    // A handler ends only the launch it began, matched on when it began
    // (G8 item 41): another's is left live.
    let at = launch("snaptrade-1").launched_at_ns;
    let other = store.end_launch_begun_at("snaptrade-1", at + 1, &stop);
    assert!(other.unwrap().is_none(), "another launch's is not ended");
    let own = store.end_launch_begun_at("snaptrade-1", at, &stop).unwrap();
    assert_eq!(own.expect("its own").launched_at_ns, at);
}

/// Contract v17 (W8.3, W8.4): a launch names the delegation and client it
/// was made through and keeps its note; and every launch and stop recorded
/// before migration 15 gets one gap record each, at the moment it ran,
/// never an invented delegation.
#[test]
fn a_launch_keeps_its_stamp_and_note_and_those_before_v17_a_gap_record() {
    let (url, store) = store_at("launch_gaps");
    store
        .record_plugin_version(&version("snaptrade", "0.1.0"))
        .unwrap();
    let through = PluginLaunch {
        acting_through_delegation: "DLG-1".into(),
        client_name: "Claude".into(),
        ..launch("snaptrade-1")
    };
    assert!(store
        .begin_launch(&through, "Bringing SnapTrade in.")
        .unwrap());
    let read = store.snapshot().unwrap().catalogue.launches;
    assert_eq!(read[0].acting_through_delegation, "DLG-1");
    assert_eq!(read[0].client_name, "Claude");
    // The launch's note is read with it (contract v17).
    assert_eq!(read[0].note, "Bringing SnapTrade in.");
    let notes = store.launch_notes("snaptrade-1").unwrap();
    assert_eq!(notes.len(), 1);
    assert_eq!(notes[0].note, "Bringing SnapTrade in.");
    assert_eq!(notes[0].act, meridian_config::LaunchAct::Launched);

    // As a launch and a stop made before v17 stand: re-run migration 15's
    // gap records over a launch row naming no delegation, and see one gap
    // per act, at the migration's moment, and once only.
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    client
        .execute(
            "INSERT INTO config_plugin_launch (instance_id, name, version, image_digest, roles,
                     launched_by, launched_at_ns, state, stopped_by, stopped_at_ns)
             VALUES ('old-1', 'snaptrade', '0.1.0', $1, '{custody}', 'local|ada', 5, 2,
                     'local|ada', 6)",
            &[&format!("sha256:{}", "a".repeat(64))],
        )
        .unwrap();
    let gaps = |client: &mut postgres::Client| -> i64 {
        client
            .query_one(
                "SELECT count(*) FROM config_plugin_launch_gap WHERE instance_id = 'old-1'",
                &[],
            )
            .unwrap()
            .get(0)
    };
    assert_eq!(gaps(&mut client), 0);
    for at in [77, 78] {
        let mut tx = client.transaction().unwrap();
        meridian_config::migrations::launches_not_known(&mut tx, at).unwrap();
        tx.commit().unwrap();
    }
    assert_eq!(
        gaps(&mut client),
        2,
        "once per launch and act, however often run"
    );
    let notes = store.launch_notes("old-1").unwrap();
    let gapped: Vec<_> = notes.iter().filter(|n| n.gap).collect();
    assert_eq!(gapped.len(), 2);
    assert!(gapped
        .iter()
        .all(|n| n.at_ns == 77 && n.note == meridian_config::LAUNCH_THROUGH_NOT_KNOWN));
    let old = store
        .snapshot()
        .unwrap()
        .catalogue
        .launches
        .into_iter()
        .find(|l| l.instance_id == "old-1")
        .unwrap();
    assert!(old.acting_through_delegation.is_empty() && old.stopped_client_name.is_empty());
}

#[test]
fn two_launches_of_one_instance_at_once_admit_one() {
    let (_schema, store) = store_at("race");
    let store = Arc::new(store);
    store
        .record_plugin_version(&version("snaptrade", "0.1.0"))
        .unwrap();
    let racing: Vec<_> = (0..8)
        .map(|_| {
            let store = Arc::clone(&store);
            std::thread::spawn(move || store.begin_launch(&launch("snaptrade-1"), "").unwrap())
        })
        .collect();
    let admitted = racing
        .into_iter()
        .map(|t| t.join().unwrap())
        .filter(|won| *won)
        .count();
    assert_eq!(admitted, 1);
}

#[test]
fn a_live_launch_is_read_back_as_live() {
    let (_schema, store) = store_at("live");
    assert!(store
        .record_plugin_version(&version("snaptrade", "0.1.0"))
        .unwrap());
    let live = PluginLaunch {
        live: true,
        ..launch("snaptrade-1")
    };
    assert!(store.begin_launch(&live, "").unwrap());
    assert!(store.begin_launch(&launch("snaptrade-2"), "").unwrap());
    let launches = store.snapshot().unwrap().catalogue.launches;
    let read = |instance: &str| {
        launches
            .iter()
            .find(|l| l.instance_id == instance)
            .unwrap()
            .live
    };
    assert!(read("snaptrade-1"));
    assert!(!read("snaptrade-2"));
}

/// Obviously not a real credential, and long enough to find in bytes.
const SECRET: &str = "sk-test-not-a-real-key-7f3a";

fn declaration(name: &str, kind: SettingType, secret: bool) -> SettingDeclaration {
    SettingDeclaration {
        name: name.into(),
        r#type: kind as i32,
        required: secret,
        secret,
        description: format!("what {name} is"),
        ..Default::default()
    }
}

#[test]
fn what_a_plugin_declared_is_replaced_whole_and_read_back_in_order() {
    let (_schema, store) = store_at("declared");
    store
        .record_plugin(&KnownPlugin {
            plugin_instance_id: "snaptrade-1".into(),
            roles: vec!["custody".into()],
            last_reported_at_ns: 1,
        })
        .unwrap();
    // Every part the form is built from survives the store: the label, the
    // choices, the condition, the default and unit, and the developer's mark.
    let declared = vec![
        SettingDeclaration {
            label: "Key".into(),
            choices: vec![
                SettingChoice {
                    value: "personal".into(),
                    label: "Personal key".into(),
                    description: "Belongs to one user.".into(),
                },
                SettingChoice {
                    value: "commercial".into(),
                    label: "Commercial key".into(),
                    ..Default::default()
                },
            ],
            ..declaration("key_type", SettingType::Choice, true)
        },
        SettingDeclaration {
            applies_when: Some(SettingCondition {
                setting: "key_type".into(),
                one_of: vec!["commercial".into()],
            }),
            ..declaration("api_key", SettingType::String, true)
        },
        SettingDeclaration {
            default_value: "15".into(),
            unit: "minutes".into(),
            ..declaration("poll_minutes", SettingType::Integer, false)
        },
        SettingDeclaration {
            developer: true,
            ..declaration("synthetic", SettingType::Boolean, false)
        },
    ];
    store
        .record_declared_settings("snaptrade-1", &declared, 1)
        .unwrap();
    assert_eq!(
        store.snapshot().unwrap().declared_settings["snaptrade-1"],
        declared
    );
    store
        .record_declared_settings("snaptrade-1", &declared[1..], 2)
        .unwrap();
    assert_eq!(
        store.snapshot().unwrap().declared_settings["snaptrade-1"],
        declared[1..]
    );
}

/// How many change records of one kind the store's log holds.
fn change_records(client: &mut postgres::Client, kind: &str) -> i64 {
    client
        .query_one(
            "SELECT count(*) FROM config_change WHERE kind = $1",
            &[&kind],
        )
        .unwrap()
        .get(0)
}

/// Item 210: a plugin reports every 30 s, and a report saying the roles kept
/// already was written all the same, each a change record. Its first report
/// and a change of its roles are records; the reports between are none.
#[test]
fn a_plugin_reporting_the_roles_kept_already_leaves_no_change_record() {
    let (url, store) = store_at("known_unchanged");
    let mut log = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let report = |roles: &[&str], at: i64| {
        store
            .record_plugin(&KnownPlugin {
                plugin_instance_id: "snaptrade-1".into(),
                roles: roles.iter().map(|role| role.to_string()).collect(),
                last_reported_at_ns: at,
            })
            .unwrap()
    };
    report(&["custody"], 1);
    assert_eq!(change_records(&mut log, "config_known_plugin.insert"), 1);
    for at in 2..=20 {
        report(&["custody"], at);
    }
    assert_eq!(
        change_records(&mut log, "config_known_plugin.update"),
        0,
        "nineteen reports of the same roles are no change"
    );
    assert_eq!(store.snapshot().unwrap().plugins[0].last_reported_at_ns, 1);

    // A real change still leaves its own record (decisions/031).
    report(&["custody", "data"], 21);
    assert_eq!(change_records(&mut log, "config_known_plugin.update"), 1);
    let kept = &store.snapshot().unwrap().plugins[0];
    assert_eq!(kept.roles, ["custody", "data"]);
    assert_eq!(kept.last_reported_at_ns, 21);
}

/// Item 210: what a plugin declared was deleted and inserted again at every
/// report, a delete and an insert in the change log for each setting, nothing
/// having changed. Declared the same again, nothing is written; a setting
/// that changed, came or went leaves its own record and no other's.
#[test]
fn a_plugin_declaring_the_same_settings_again_leaves_no_change_record() {
    let (url, store) = store_at("declared_unchanged");
    let mut log = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    store
        .record_plugin(&KnownPlugin {
            plugin_instance_id: "snaptrade-1".into(),
            roles: vec!["custody".into()],
            last_reported_at_ns: 1,
        })
        .unwrap();
    let mut declared = vec![
        declaration("key_type", SettingType::Choice, false),
        declaration("api_key", SettingType::String, true),
        declaration("poll_minutes", SettingType::Integer, false),
    ];
    let records = |log: &mut postgres::Client| -> (i64, i64, i64) {
        (
            change_records(log, "config_plugin_setting_declaration.insert"),
            change_records(log, "config_plugin_setting_declaration.update"),
            change_records(log, "config_plugin_setting_declaration.delete"),
        )
    };
    store
        .record_declared_settings("snaptrade-1", &declared, 1)
        .unwrap();
    assert_eq!(records(&mut log), (3, 0, 0));
    for at in 2..=20 {
        store
            .record_declared_settings("snaptrade-1", &declared, at)
            .unwrap();
    }
    assert_eq!(
        records(&mut log),
        (3, 0, 0),
        "nineteen reports declaring the same are no change"
    );

    // One setting described anew: its row's record, alone.
    declared[2].description = "how often it asks, in minutes".into();
    store
        .record_declared_settings("snaptrade-1", &declared, 21)
        .unwrap();
    assert_eq!(records(&mut log), (3, 1, 0));
    // One more declared: its insert, alone.
    declared.push(declaration("synthetic", SettingType::Boolean, false));
    store
        .record_declared_settings("snaptrade-1", &declared, 22)
        .unwrap();
    assert_eq!(records(&mut log), (4, 1, 0));
    assert_eq!(
        store.snapshot().unwrap().declared_settings["snaptrade-1"],
        declared
    );
    // The first no longer declared: one delete, naming it. The settings
    // after it stand where they are, and no record names them (review
    // finding 1: matched by position, the delete named the last setting and
    // nothing named the one that went).
    declared.remove(0);
    store
        .record_declared_settings("snaptrade-1", &declared, 23)
        .unwrap();
    assert_eq!(records(&mut log), (4, 1, 1));
    assert_eq!(
        named(&mut log, "config_plugin_setting_declaration.delete"),
        ["key_type"]
    );
    assert_eq!(
        store.snapshot().unwrap().declared_settings["snaptrade-1"],
        declared
    );
    // One declared between two: an insert naming it; the first, which
    // stands, is named by no record, and each setting that makes room is
    // deleted where it was and inserted where it goes, under its own name.
    declared.insert(1, declaration("account", SettingType::String, false));
    store
        .record_declared_settings("snaptrade-1", &declared, 24)
        .unwrap();
    let inserted = named(&mut log, "config_plugin_setting_declaration.insert");
    assert_eq!(inserted.iter().filter(|name| *name == "account").count(), 1);
    assert_eq!(
        inserted.iter().filter(|name| *name == "api_key").count(),
        1,
        "api_key stands: its first insert is its only record"
    );
    let deleted = named(&mut log, "config_plugin_setting_declaration.delete");
    assert!(!deleted
        .iter()
        .any(|name| name == "api_key" || name == "account"));
    assert_eq!(
        store.snapshot().unwrap().declared_settings["snaptrade-1"],
        declared
    );
    // Every record of the table names the setting its row holds: an update
    // never turns one setting's row into another's.
    let renamed: i64 = log
        .query_one(
            "SELECT count(*) FROM config_change u
              WHERE u.kind = 'config_plugin_setting_declaration.update'
                AND NOT EXISTS (
                    SELECT 1 FROM config_change i
                     WHERE i.kind = 'config_plugin_setting_declaration.insert'
                       AND i.body->>'position' = u.body->>'position'
                       AND i.body->>'name' = u.body->>'name'
                       AND i.sequence < u.sequence)",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(renamed, 0);
    // None declared: every row goes, each delete naming its own.
    let kept_before = declared.len() as i64;
    let (_, _, deletes_before) = records(&mut log);
    store
        .record_declared_settings("snaptrade-1", &[], 25)
        .unwrap();
    assert_eq!(records(&mut log).2, deletes_before + kept_before);
    assert!(!store
        .snapshot()
        .unwrap()
        .declared_settings
        .contains_key("snaptrade-1"));
}

/// The setting each change record of one kind names, in the order recorded.
fn named(client: &mut postgres::Client, kind: &str) -> Vec<String> {
    client
        .query(
            "SELECT body->>'name' FROM config_change WHERE kind = $1
              ORDER BY sequence, ordinal",
            &[&kind],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}

#[test]
fn a_secret_is_at_rest_only_sealed_and_a_change_is_recorded_without_a_secrets_value() {
    let (url, store) = store_at("settings");
    let key = SettingsKey::holding(&[7u8; 32]);
    let sealed = key.seal("snaptrade-1", "api_key", SECRET).unwrap();
    store
        .put_plugin_settings(
            "snaptrade-1",
            &[
                SettingChange {
                    hint: Default::default(),
                    name: "api_key".into(),
                    held: Some(Held::Sealed(sealed.clone())),
                },
                SettingChange {
                    hint: Default::default(),
                    name: "poll_minutes".into(),
                    held: Some(Held::Plain("15".into())),
                },
            ],
            &author("local|ada"),
            5,
        )
        .unwrap();

    let snapshot = store.snapshot().unwrap();
    let held: Vec<(&str, &Held, &str, i64)> = snapshot
        .settings
        .iter()
        .map(|s| (s.name.as_str(), &s.held, s.set_by.as_str(), s.set_at_ns))
        .collect();
    assert_eq!(
        held,
        [
            ("api_key", &Held::Sealed(sealed.clone()), "local|ada", 5),
            ("poll_minutes", &Held::Plain("15".into()), "local|ada", 5),
        ]
    );
    assert_eq!(
        key.open("snaptrade-1", "api_key", &sealed).unwrap(),
        SECRET,
        "and opens with the key"
    );

    // What a dump of the database holds: every row of both tables as text.
    let mut dump = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let text: String = dump
        .query_one(
            "SELECT coalesce(string_agg(s::text, '|'), '')
               FROM (SELECT * FROM config_plugin_setting) s",
            &[],
        )
        .unwrap()
        .get(0);
    assert!(
        text.contains("poll_minutes"),
        "the dump read the table: {text}"
    );
    assert!(!text.contains(SECRET), "no secret at rest");
    let hex: String = SECRET.bytes().map(|b| format!("{b:02x}")).collect();
    assert!(!text.contains(&hex), "not even as bytea");
    let value: Option<String> = dump
        .query_one(
            "SELECT value FROM config_plugin_setting WHERE name = 'api_key'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(value, None, "a secret is never written to the value column");

    store
        .put_plugin_settings(
            "snaptrade-1",
            &[SettingChange {
                hint: Default::default(),
                name: "api_key".into(),
                held: None,
            }],
            &SettingsAuthor {
                prepared_call_id: Default::default(),
                by: "local|grace".into(),
                delegation: "DLG-7".into(),
                client: "Claude".into(),
                note: "The key leaked; cleared it.".into(),
            },
            9,
        )
        .unwrap();
    let names: Vec<String> = store
        .snapshot()
        .unwrap()
        .settings
        .into_iter()
        .map(|s| s.name)
        .collect();
    assert_eq!(names, ["poll_minutes"], "cleared");

    // Each change its own record: what, to what (never a secret's value),
    // who, through which delegation, and when.
    let changes: Vec<_> = store
        .plugin_setting_changes("snaptrade-1")
        .unwrap()
        .into_iter()
        .map(|c| {
            (
                c.name,
                c.kind,
                c.value,
                c.secret,
                c.by,
                c.delegation,
                c.at_ns,
            )
        })
        .collect();
    let expected = |name: &str,
                    kind: ChangeKind,
                    value: Option<&str>,
                    secret: bool,
                    by: &str,
                    delegation: &str,
                    at: i64| {
        (
            name.to_string(),
            kind,
            value.map(str::to_string),
            secret,
            by.to_string(),
            delegation.to_string(),
            at,
        )
    };
    assert_eq!(
        changes,
        [
            expected("api_key", ChangeKind::Set, None, true, "local|ada", "", 5),
            expected(
                "poll_minutes",
                ChangeKind::Set,
                Some("15"),
                false,
                "local|ada",
                "",
                5
            ),
            expected(
                "api_key",
                ChangeKind::Cleared,
                None,
                false,
                "local|grace",
                "DLG-7",
                9
            ),
        ]
    );
    let text: String = dump
        .query_one(
            "SELECT coalesce(string_agg(c::text, '|'), '')
               FROM (SELECT * FROM config_plugin_setting_change) c",
            &[],
        )
        .unwrap()
        .get(0);
    assert!(!text.contains(SECRET), "no secret in the change records");
    // The table refuses a secret's value, whoever writes it.
    let secret_value = dump.execute(
        "INSERT INTO config_plugin_setting_change
                (plugin_instance_id, name, action, changed_by, changed_at_ns, value, secret)
         VALUES ('snaptrade-1', 'api_key', 1, 'someone', 1, 'x', true)",
        &[],
    );
    assert!(secret_value.is_err());

    // And the table itself refuses a row that is neither, or both.
    let both = dump.execute(
        "INSERT INTO config_plugin_setting (plugin_instance_id, name, value, sealed, set_by, set_at_ns)
         VALUES ('snaptrade-1', 'x', 'a', '\\x00', 'someone', 1)",
        &[],
    );
    assert!(both.is_err());
    let neither = dump.execute(
        "INSERT INTO config_plugin_setting (plugin_instance_id, name, set_by, set_at_ns)
         VALUES ('snaptrade-1', 'y', 'someone', 1)",
        &[],
    );
    assert!(neither.is_err());
}

#[test]
fn a_database_behind_this_binary_is_waited_for_and_one_ahead_is_refused() {
    // A starting conductor waits out a schema the migration Job has not
    // reached, and refuses one a newer release migrated: waiting never fixes
    // that, and this binary's queries may already be wrong against it. The
    // two have to be told apart by what the store returns, not by its words.
    let (url, store) = store_at("ahead");
    let mut client = postgres::Client::connect(&url, postgres::NoTls).expect("connects");

    client
        .execute(
            "DELETE FROM config_schema_migration WHERE version = $1",
            &[&meridian_config::migrations::latest()],
        )
        .expect("could not pretend to be behind");
    let behind = store.verify().expect_err("a schema behind must not verify");
    assert!(
        matches!(behind, meridian_config::store::StoreError::Unavailable(_)),
        "a schema behind this binary is one the migration reaches: {behind:?}"
    );

    client
        .execute(
            "INSERT INTO config_schema_migration (version, name, applied_at_ns)
             VALUES (999, 'later', 1), ($1, 'restored', 1)",
            &[&meridian_config::migrations::latest()],
        )
        .expect("could not pretend to be ahead");
    let ahead = store.verify().expect_err("a newer schema must not verify");
    let said = ahead.to_string();
    assert!(
        said.contains("999") && said.contains(&meridian_config::migrations::latest().to_string()),
        "the refusal has to name both versions: {said}"
    );
    assert!(
        matches!(ahead, meridian_config::store::StoreError::SchemaAhead(_)),
        "a schema ahead of this binary is not one waiting fixes: {ahead:?}"
    );
}

/// Re-review R2 (decisions/031 rule 3): on a store whose change log the
/// release before installed, a migration that writes captured rows dates
/// each change it leaves by the deployment's clock, never 0. Migration 35
/// gives a group standing before it its backfilled record.
#[test]
fn a_migrations_writes_of_captured_rows_are_dated() {
    clocked();
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let name = format!("config_dated_{}_{seq}", unique());
    let url = Scratch::schema(&base_url(), &name);
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    // The release before: every migration up to the one that gives each
    // group its records, a user group, and the log installed.
    client
        .batch_execute(meridian_config::migrations::HISTORY)
        .unwrap();
    for migration in meridian_config::migrations::MIGRATIONS
        .iter()
        .take_while(|m| m.name != "each_group_change_its_own_record")
    {
        let mut tx = client.transaction().unwrap();
        tx.batch_execute(migration.sql).unwrap();
        meridian_config::migrations::record(&mut tx, migration, 1).unwrap();
        tx.commit().unwrap();
    }
    client
        .batch_execute(
            "INSERT INTO config_user_group (user_group_id, name, logins) VALUES ('UG-1', 'Admins', '{ada}')",
        )
        .unwrap();
    meridian_config::postgres::CHANGES
        .install(&mut client)
        .unwrap();

    let store = PostgresStore::connect(&url, 2).unwrap();
    store
        .migrate(&meridian_clock::SystemClock)
        .expect("migrates to this release");
    let made: Vec<(i64, String)> = client
        .query(
            "SELECT committed_at_ns, kind FROM config_change
              WHERE partition = 'config' ORDER BY sequence, ordinal",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert!(
        made.iter()
            .any(|(_, kind)| kind == "config_group_change.insert"),
        "the migration backfilled the group's record: {made:?}"
    );
    let undated: Vec<_> = made.iter().filter(|(at, _)| *at == 0).collect();
    assert!(
        undated.is_empty(),
        "the migration's changes are dated 0: {undated:?}"
    );
}

#[test]
fn access_entries_naming_tags_become_one_per_plugin_at_the_highest_level() {
    // decisions/026: access to a plugin is read or write, and a plugin
    // declares no tags. A deployment migrated before it holds entries naming
    // one plugin through several tags; the migration leaves one entry per
    // plugin, at the highest level any of its tags had, in the order each
    // plugin first appeared. `read` on one tag and `write` on another is
    // `write`.
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let name = format!("config_tagged_{}_{seq}", unique());
    let url = Scratch::schema(&base_url(), &name);
    let mut client = postgres::Client::connect(&url, postgres::NoTls).expect("connects");

    // The store as the release before this one left it: every migration up
    // to the one that retires tags, recorded as that release recorded them.
    let before: Vec<_> = meridian_config::migrations::MIGRATIONS
        .iter()
        .take_while(|m| m.name != "access_is_read_or_write")
        .collect();
    assert!(
        before.len() < meridian_config::migrations::MIGRATIONS.len(),
        "the migration that retires tags"
    );
    client
        .batch_execute(meridian_config::migrations::HISTORY)
        .unwrap();
    for migration in before {
        let mut tx = client.transaction().unwrap();
        tx.batch_execute(migration.sql).unwrap();
        meridian_config::migrations::record(&mut tx, migration, 1).unwrap();
        tx.commit().unwrap();
    }
    client
        .batch_execute(
            "INSERT INTO config_access_group (access_group_id, name) VALUES
                 ('AX-TRADING', 'Trading'), ('AX-VIEWING', 'Viewing');
             INSERT INTO config_access_entry
                    (access_group_id, position, plugin_instance_id, tag, level) VALUES
                 ('AX-TRADING', 0, 'snaptrade-1', 'holdings',  1),
                 ('AX-TRADING', 1, 'oms-1',       'oms',       1),
                 ('AX-TRADING', 2, 'snaptrade-1', 'custody',   2),
                 ('AX-TRADING', 3, 'oms-1',       'reporting', 1),
                 ('AX-VIEWING', 0, 'snaptrade-1', 'custody',   1),
                 ('AX-VIEWING', 1, 'snaptrade-1', 'holdings',  1);
             INSERT INTO config_known_plugin (plugin_instance_id, roles, tags, last_reported_at_ns)
                 VALUES ('snaptrade-1', '{custody}', '{holdings}', 1);",
        )
        .unwrap();

    let store = PostgresStore::connect(&url, 2).expect("connects");
    assert!(store.verify().is_err(), "migrations behind");
    store
        .migrate(&meridian_clock::SystemClock)
        .expect("migrates");
    store.verify().expect("recognised after migrating");

    let snapshot = store.snapshot().unwrap();
    let entries = |id: &str| {
        snapshot
            .records
            .access_groups
            .iter()
            .find(|g| g.access_group_id == id)
            .unwrap()
            .entries
            .clone()
    };
    // And, migrated on to contract v15, each entry names its plugin's one
    // role where the deployment knows it: SnapTrade reported custody, and
    // nothing is known of oms-1, which is left naming none.
    let entry = |plugin: &str, role: &str, level: AccessLevel| AccessEntry {
        plugin_instance_id: plugin.into(),
        level: level as i32,
        role: role.into(),
    };
    assert_eq!(
        entries("AX-TRADING"),
        [
            entry("snaptrade-1", "custody", AccessLevel::Write),
            entry("oms-1", "", AccessLevel::Read)
        ],
        "read on holdings and write on custody is write on the plugin"
    );
    assert_eq!(
        entries("AX-VIEWING"),
        [entry("snaptrade-1", "custody", AccessLevel::Read)],
        "read on both tags stays read"
    );
    assert_eq!(snapshot.plugins[0].roles, ["custody"]);

    let tag_columns: i64 = client
        .query_one(
            "SELECT count(*) FROM information_schema.columns
              WHERE table_schema = current_schema() AND column_name IN ('tag', 'tags')",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(tag_columns, 0, "no table keeps a tag");
}

#[test]
fn an_accounts_custodian_type_owner_and_note_are_written_edited_and_cleared() {
    // W6.3: free text, optional, and set whole by each edit, so an empty one
    // clears it; an empty one is held as NULL, as every account's was before
    // the four existed.
    let (url, store) = store_at("attributes");
    let described = AccountRecord {
        account_id: "ACC-1".into(),
        name: "Growth".into(),
        state: AccountState::Open as i32,
        created_at_ns: 7,
        custodian: "Fidelity".into(),
        account_type: "Roth IRA".into(),
        owner: "Fund I".into(),
        note: "n".repeat(2_000),
    };
    store.put_account(&described).unwrap();
    assert_eq!(
        store.snapshot().unwrap().records.accounts,
        std::slice::from_ref(&described),
        "all four, and a note of 2,000 characters, kept whole"
    );

    let edited = AccountRecord {
        owner: "Fund II".into(),
        note: "Moved to Fund II.".into(),
        ..described.clone()
    };
    store.put_account(&edited).unwrap();
    assert_eq!(
        store.snapshot().unwrap().records.accounts,
        std::slice::from_ref(&edited)
    );

    let cleared = AccountRecord {
        custodian: String::new(),
        account_type: String::new(),
        owner: String::new(),
        note: String::new(),
        ..edited
    };
    store.put_account(&cleared).unwrap();
    assert_eq!(
        store.snapshot().unwrap().records.accounts,
        std::slice::from_ref(&cleared)
    );
    let mut dump = postgres::Client::connect(&url, postgres::NoTls).expect("connects");
    let nulls: i64 = dump
        .query_one(
            "SELECT count(*) FROM config_account
              WHERE custodian IS NULL AND account_type IS NULL AND owner IS NULL AND note IS NULL",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(nulls, 1, "a cleared one is NULL, not ''");

    // The column's own bound, for whatever writes past the conductor's rules.
    let too_long = dump.execute(
        "UPDATE config_account SET note = repeat('n', 2001) WHERE account_id = 'ACC-1'",
        &[],
    );
    assert!(too_long.is_err(), "a note past 2,000 characters is refused");
}

#[test]
fn an_account_from_before_its_attributes_reads_back_with_none() {
    // Migration 8 adds the columns nullable and with no default, so an
    // account written by the release before reads as it did.
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let name = format!("config_before_attributes_{}_{seq}", unique());
    let url = Scratch::schema(&base_url(), &name);
    let mut client = postgres::Client::connect(&url, postgres::NoTls).expect("connects");

    let before: Vec<_> = meridian_config::migrations::MIGRATIONS
        .iter()
        .take_while(|m| m.name != "account_attributes")
        .collect();
    assert!(
        before.len() < meridian_config::migrations::MIGRATIONS.len(),
        "the migration that adds them"
    );
    client
        .batch_execute(meridian_config::migrations::HISTORY)
        .unwrap();
    for migration in before {
        let mut tx = client.transaction().unwrap();
        tx.batch_execute(migration.sql).unwrap();
        meridian_config::migrations::record(&mut tx, migration, 1).unwrap();
        tx.commit().unwrap();
    }
    client
        .batch_execute(
            "INSERT INTO config_account (account_id, name, state, created_at_ns)
                 VALUES ('ACC-OLD', 'Old income', 1, 5);",
        )
        .unwrap();

    let store = PostgresStore::connect(&url, 2).expect("connects");
    assert!(store.verify().is_err(), "one migration behind");
    store
        .migrate(&meridian_clock::SystemClock)
        .expect("migrates");
    store.verify().expect("recognised after migrating");

    assert_eq!(
        store.snapshot().unwrap().records.accounts,
        [AccountRecord {
            account_id: "ACC-OLD".into(),
            name: "Old income".into(),
            state: AccountState::Open as i32,
            created_at_ns: 5,
            ..AccountRecord::default()
        }]
    );
}

/// sdk-contract/a-plugin-has-admins: a deployment set up before admin was a
/// level had its deployment admins administer every plugin by being one.
/// Upgrading links their user groups to All plugins (admin), as first run
/// and a claim code now do, so nothing is taken away; and a permission to
/// either built-in access group still names no account group.
#[test]
fn upgrading_links_the_deployment_admins_to_all_plugins_admin() {
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let name = format!("config_upgrade_{}_{seq}", unique());
    let url = Scratch::schema(&base_url(), &name);

    // The release before: migrations 1 to 8, and a deployment admin.
    let mut before = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    before
        .batch_execute(meridian_config::migrations::HISTORY)
        .unwrap();
    for migration in meridian_config::migrations::MIGRATIONS
        .iter()
        .filter(|m| m.version <= 8)
    {
        let mut tx = before.transaction().unwrap();
        tx.batch_execute(migration.sql).unwrap();
        meridian_config::migrations::record(&mut tx, migration, 1).unwrap();
        tx.commit().unwrap();
    }
    before
        .batch_execute(
            "INSERT INTO config_user_group (user_group_id, name, logins) VALUES ('UG-1', 'Admins', '{ada}');
             INSERT INTO config_permission (permission_id, user_group_id, account_group_id, access_group_id)
             VALUES ('PRM-1', 'UG-1', NULL, 'deployment-admin');",
        )
        .unwrap();

    let store = PostgresStore::connect(&url, 2).unwrap();
    store
        .migrate(&meridian_clock::SystemClock)
        .expect("migrates to this release");
    let records = store.snapshot().unwrap().records;
    let linked: Vec<(&str, &str)> = records
        .permissions
        .iter()
        .map(|p| (p.user_group_id.as_str(), p.access_group_id.as_str()))
        .collect();
    assert!(
        linked.contains(&("UG-1", meridian_access::ALL_PLUGINS_ADMIN)),
        "{linked:?}"
    );
    let ada = meridian_access::person_access(&records, "ada", &[]);
    assert!(ada.deployment_admin && ada.administers("any-plugin"));

    // Its level column takes admin now, and either built-in access group
    // still names no account group, whoever writes it.
    store
        .put_account_group(
            &AccountGroup {
                account_group_id: "AG-1".into(),
                name: "g".into(),
                account_ids: vec![],
                built_in: false,
            },
            &Author::default(),
            1,
        )
        .unwrap();
    let naming = Permission {
        permission_id: "PRM-2".into(),
        user_group_id: "UG-1".into(),
        account_group_id: "AG-1".into(),
        access_group_id: meridian_access::ALL_PLUGINS_ADMIN.into(),
    };
    assert!(store
        .add_permission(&naming, &meridian_config::Author::default(), 0)
        .is_err());
    store
        .put_access_group(
            &AccessGroup {
                access_group_id: "AX-ADMIN".into(),
                name: "Admins of oms".into(),
                entries: vec![AccessEntry {
                    plugin_instance_id: "oms-1".into(),
                    level: AccessLevel::Admin as i32,
                    role: String::new(),
                }],
                built_in: false,
            },
            &meridian_config::Author::default(),
            0,
        )
        .expect("an admin entry is kept");
    let held = store.snapshot().unwrap().records.access_groups;
    assert!(held.iter().any(
        |g| g.access_group_id == "AX-ADMIN" && g.entries[0].level == AccessLevel::Admin as i32
    ));
}

fn author(by: &str) -> SettingsAuthor {
    SettingsAuthor {
        by: by.into(),
        ..Default::default()
    }
}

struct At(i64);
impl meridian_clock::Clock for At {
    fn now_ns(&self) -> i64 {
        self.0
    }
}

#[test]
fn changes_from_before_each_was_its_own_record_are_backfilled_where_known_and_a_gap_said() {
    // A store at migration 10, as a deployment before contract v14 has it:
    // two changes to poll_minutes and a secret set, recorded without values.
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let name = format!("config_backfill_{seq}_{}", unique());
    let url = Scratch::schema(&base_url(), &name);
    let mut db = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    db.batch_execute(meridian_config::migrations::HISTORY)
        .unwrap();
    for migration in meridian_config::migrations::MIGRATIONS
        .iter()
        .filter(|m| m.version <= 10)
    {
        db.batch_execute(migration.sql).unwrap();
        db.execute(
            "INSERT INTO config_schema_migration (version, name, applied_at_ns) VALUES ($1, $2, 1)",
            &[&migration.version, &migration.name],
        )
        .unwrap();
    }
    db.batch_execute(
        "INSERT INTO config_plugin_setting (plugin_instance_id, name, value, sealed, set_by, set_at_ns)
         VALUES ('snaptrade-1', 'poll_minutes', '30', NULL, 'local|grace', 20),
                ('snaptrade-1', 'api_key', NULL, '\\x0102', 'local|ada', 10);
         INSERT INTO config_plugin_setting_change (plugin_instance_id, name, action, changed_by, changed_at_ns)
         VALUES ('snaptrade-1', 'api_key', 1, 'local|ada', 10),
                ('snaptrade-1', 'poll_minutes', 1, 'local|ada', 10),
                ('snaptrade-1', 'poll_minutes', 1, 'local|grace', 20);",
    )
    .unwrap();

    let store = PostgresStore::connect(&url, 2).unwrap();
    store.migrate(&At(1_000)).unwrap();
    store
        .migrate(&At(2_000))
        .expect("migrating twice is a no-op");

    let changes = store.plugin_setting_changes("snaptrade-1").unwrap();
    let seen: Vec<_> = changes
        .iter()
        .map(|c| {
            (
                c.name.as_str(),
                c.kind,
                c.value.as_deref(),
                c.secret,
                c.by.as_str(),
                c.at_ns,
                c.backfilled,
            )
        })
        .collect();
    assert_eq!(
        seen,
        [
            // The secret's latest: known secret, its value never.
            (
                "api_key",
                ChangeKind::Set,
                None,
                true,
                "local|ada",
                10,
                true
            ),
            // An earlier change: its value is not known, so it stays unknown.
            (
                "poll_minutes",
                ChangeKind::Set,
                None,
                false,
                "local|ada",
                10,
                false
            ),
            // The latest, the one the setting says: its value as held.
            (
                "poll_minutes",
                ChangeKind::Set,
                Some("30"),
                false,
                "local|grace",
                20,
                true
            ),
            // One gap per setting, at the migration's own time, once.
            (
                "api_key",
                ChangeKind::NotKnownBefore,
                None,
                false,
                "",
                1_000,
                false
            ),
            (
                "poll_minutes",
                ChangeKind::NotKnownBefore,
                None,
                false,
                "",
                1_000,
                false
            ),
        ]
    );
    assert!(
        changes[2].note.contains("backfilled by migration 11"),
        "{}",
        changes[2].note
    );
    assert!(
        changes[3].note.starts_with("not known before"),
        "{}",
        changes[3].note
    );

    // A change since records it whole, and the gap is not said again.
    store
        .put_plugin_settings(
            "snaptrade-1",
            &[SettingChange {
                hint: Default::default(),
                name: "poll_minutes".into(),
                held: Some(Held::Plain("45".into())),
            }],
            &author("local|ada"),
            3_000,
        )
        .unwrap();
    let after = store.plugin_setting_changes("snaptrade-1").unwrap();
    assert_eq!(after.len(), 6);
    assert_eq!(after[5].value.as_deref(), Some("45"));
}

#[test]
fn a_redeclared_settings_value_is_cleared_and_a_secrets_earlier_values_redacted() {
    let (url, store) = store_at("redeclared");
    store
        .record_plugin(&KnownPlugin {
            plugin_instance_id: "snaptrade-1".into(),
            roles: vec!["custody".into()],
            last_reported_at_ns: 1,
        })
        .unwrap();
    let declared = vec![
        declaration("note", SettingType::String, false),
        declaration("poll_minutes", SettingType::Integer, false),
        declaration("synthetic", SettingType::Boolean, false),
    ];
    assert!(store
        .record_declared_settings("snaptrade-1", &declared, 1)
        .unwrap()
        .is_empty());
    let plain = |name: &str, value: &str| SettingChange {
        hint: Default::default(),
        name: name.into(),
        held: Some(Held::Plain(value.into())),
    };
    store
        .put_plugin_settings(
            "snaptrade-1",
            &[
                plain("note", "[]"),
                plain("poll_minutes", "15"),
                plain("synthetic", "true"),
            ],
            &author("local|ada"),
            5,
        )
        .unwrap();
    store
        .put_plugin_settings(
            "snaptrade-1",
            &[plain("poll_minutes", "20")],
            &author("local|ben"),
            6,
        )
        .unwrap();

    // Declared the same again: nothing is cleared or redacted.
    assert!(store
        .record_declared_settings("snaptrade-1", &declared, 7)
        .unwrap()
        .is_empty());

    // note becomes a table, poll_minutes a secret; synthetic stays.
    let mut table = declaration("note", SettingType::Table, false);
    table.columns = vec![meridian_pb::v1::SettingColumn {
        name: "code".into(),
        r#type: meridian_pb::v1::SettingColumnType::Text as i32,
        ..Default::default()
    }];
    let again = vec![
        table,
        declaration("poll_minutes", SettingType::Integer, true),
        declaration("synthetic", SettingType::Boolean, false),
    ];
    let cleared = store
        .record_declared_settings("snaptrade-1", &again, 8)
        .unwrap();
    assert_eq!(cleared, ["note", "poll_minutes"]);
    let snapshot = store.snapshot().unwrap();
    let held: Vec<&str> = snapshot.settings.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(held, ["synthetic"]);
    // The latest change is the re-declaration's clear: no person, at 8.
    assert_eq!(
        snapshot.settings_changed["snaptrade-1"],
        meridian_config::LastChange {
            by: String::new(),
            at_ns: 8
        }
    );

    let changes = store.plugin_setting_changes("snaptrade-1").unwrap();
    let seen: Vec<_> = changes
        .iter()
        .map(|c| {
            (
                c.name.as_str(),
                c.kind,
                c.value.as_deref(),
                c.by.as_str(),
                c.at_ns,
            )
        })
        .collect();
    assert_eq!(
        seen,
        [
            ("note", ChangeKind::Set, Some("[]"), "local|ada", 5),
            // Redacted: the value blanked, who and when kept.
            ("poll_minutes", ChangeKind::Set, None, "local|ada", 5),
            ("synthetic", ChangeKind::Set, Some("true"), "local|ada", 5),
            ("poll_minutes", ChangeKind::Set, None, "local|ben", 6),
            ("note", ChangeKind::Cleared, None, "", 8),
            ("poll_minutes", ChangeKind::Cleared, None, "", 8),
            ("poll_minutes", ChangeKind::Redacted, None, "", 8),
        ]
    );
    assert!(
        changes[4].note.contains("re-declaration"),
        "{}",
        changes[4].note
    );
    assert!(changes[4].note.contains("table"), "{}", changes[4].note);
    assert!(changes[6].secret);
    assert!(
        changes[6].note.contains("became secret"),
        "{}",
        changes[6].note
    );
    // The records it redacted, by id: the two that held a value.
    let mut dump = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let ids: Vec<i64> = dump
        .query(
            "SELECT change_id FROM config_plugin_setting_change
              WHERE name = 'poll_minutes' AND action = 1 ORDER BY change_id",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert!(
        changes[6]
            .note
            .contains(&format!("records {}, {}", ids[0], ids[1])),
        "{}",
        changes[6].note
    );

    // A secret set later redacts nothing more, and is recorded as set.
    let key = SettingsKey::holding(&[7u8; 32]);
    store
        .put_plugin_settings(
            "snaptrade-1",
            &[SettingChange {
                hint: Default::default(),
                name: "poll_minutes".into(),
                held: Some(Held::Sealed(
                    key.seal("snaptrade-1", "poll_minutes", "25").unwrap(),
                )),
            }],
            &author("local|ada"),
            9,
        )
        .unwrap();
    assert_eq!(
        store.plugin_setting_changes("snaptrade-1").unwrap().len(),
        8
    );
}

#[test]
fn migration_12_redacts_what_a_secret_settings_records_hold() {
    // A store at migration 11 whose api_key became secret before redaction
    // was ruled: its records, a backfilled one among them, hold its values.
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let name = format!("config_redact_{seq}_{}", unique());
    let url = Scratch::schema(&base_url(), &name);
    let mut db = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    db.batch_execute(meridian_config::migrations::HISTORY)
        .unwrap();
    for migration in meridian_config::migrations::MIGRATIONS
        .iter()
        .filter(|m| m.version <= 11)
    {
        db.batch_execute(migration.sql).unwrap();
        db.execute(
            "INSERT INTO config_schema_migration (version, name, applied_at_ns) VALUES ($1, $2, 1)",
            &[&migration.version, &migration.name],
        )
        .unwrap();
    }
    db.batch_execute(
        "INSERT INTO config_known_plugin (plugin_instance_id, roles, last_reported_at_ns)
         VALUES ('snaptrade-1', '{custody}', 1);
         INSERT INTO config_plugin_setting_declaration
                (plugin_instance_id, position, name, type, required, secret)
         VALUES ('snaptrade-1', 0, 'api_key', 1, true, true),
                ('snaptrade-1', 1, 'poll_minutes', 2, false, false);
         INSERT INTO config_plugin_setting (plugin_instance_id, name, value, sealed, set_by, set_at_ns)
         VALUES ('snaptrade-1', 'api_key', 'plain-before', NULL, 'local|ada', 10),
                ('snaptrade-1', 'poll_minutes', '30', NULL, 'local|grace', 20);
         INSERT INTO config_plugin_setting_change
                (plugin_instance_id, name, action, changed_by, changed_at_ns, value, backfilled)
         VALUES ('snaptrade-1', 'api_key', 1, 'local|ada', 10, 'plain-before', true),
                ('snaptrade-1', 'poll_minutes', 1, 'local|grace', 20, '30', true);",
    )
    .unwrap();

    let store = PostgresStore::connect(&url, 2).unwrap();
    store.migrate(&At(1_000)).unwrap();
    store
        .migrate(&At(2_000))
        .expect("migrating twice is a no-op");

    let changes = store.plugin_setting_changes("snaptrade-1").unwrap();
    let seen: Vec<_> = changes
        .iter()
        .map(|c| {
            (
                c.name.as_str(),
                c.kind,
                c.value.as_deref(),
                c.by.as_str(),
                c.at_ns,
                c.backfilled,
            )
        })
        .collect();
    assert_eq!(
        seen,
        [
            ("api_key", ChangeKind::Set, None, "local|ada", 10, true),
            (
                "poll_minutes",
                ChangeKind::Set,
                Some("30"),
                "local|grace",
                20,
                true
            ),
            ("api_key", ChangeKind::Redacted, None, "", 1_000, false),
        ]
    );
    assert!(
        changes[2].note.contains("migration 12"),
        "{}",
        changes[2].note
    );
    let text: String = db
        .query_one(
            "SELECT coalesce(string_agg(c::text, '|'), '')
               FROM (SELECT * FROM config_plugin_setting_change) c",
            &[],
        )
        .unwrap()
        .get(0);
    assert!(!text.contains("plain-before"), "redacted: {text}");
}

#[test]
fn upgrading_to_v15_rewrites_each_entry_to_name_its_plugins_one_role_and_records_it() {
    // A store at migration 12, as a deployment at contract v14 has it: entries
    // naming plugins and levels alone, on a custody plugin, an operations
    // plugin, a plugin holding no role, a plugin holding two, and one no
    // sidecar has reported but a launch names.
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let name = format!("config_per_role_{seq}_{}", unique());
    let url = Scratch::schema(&base_url(), &name);
    let mut db = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    db.batch_execute(meridian_config::migrations::HISTORY)
        .unwrap();
    for migration in meridian_config::migrations::MIGRATIONS
        .iter()
        .filter(|m| m.version <= 12)
    {
        db.batch_execute(migration.sql).unwrap();
        db.execute(
            "INSERT INTO config_schema_migration (version, name, applied_at_ns) VALUES ($1, $2, 1)",
            &[&migration.version, &migration.name],
        )
        .unwrap();
    }
    db.batch_execute(
        "INSERT INTO config_known_plugin (plugin_instance_id, roles, last_reported_at_ns)
         VALUES ('snaptrade-1', '{custody}', 1), ('ops-1', '{operations}', 1),
                ('tool-1', '{}', 1), ('multi-1', '{custody,operations}', 1);
         INSERT INTO config_plugin_version (name, version, roles, interface, sdk_version,
                image_digest, uploaded_by, uploaded_at_ns)
         VALUES ('later', '1.0.0', '{oms}', false, '0.19.0', 'sha256:00', 'local|ada', 1);
         INSERT INTO config_plugin_launch (instance_id, name, version, image_digest, roles,
                launched_by, launched_at_ns, state)
         VALUES ('later-1', 'later', '1.0.0', 'sha256:00', '{oms}', 'local|ada', 1, 1);
         INSERT INTO config_account (account_id, name, state, created_at_ns)
         VALUES ('ACC-1', 'Growth', 1, 1), ('ACC-2', 'Income', 1, 1);
         INSERT INTO config_user_group (user_group_id, name, logins)
         VALUES ('UG-1', 'Traders', '{local|tam}');
         INSERT INTO config_account_group (account_group_id, name, account_ids)
         VALUES ('AG-1', 'Growth', '{ACC-1}');
         INSERT INTO config_access_group (access_group_id, name) VALUES ('AX-1', 'Trading'),
                ('AX-2', 'Nothing to rewrite');
         INSERT INTO config_access_entry (access_group_id, position, plugin_instance_id, level)
         VALUES ('AX-1', 0, 'snaptrade-1', 1), ('AX-1', 1, 'snaptrade-1', 3),
                ('AX-1', 2, 'ops-1', 2), ('AX-1', 3, 'tool-1', 2),
                ('AX-1', 4, 'multi-1', 1), ('AX-1', 5, 'later-1', 2),
                ('AX-2', 0, 'tool-1', 1);
         INSERT INTO config_permission (permission_id, user_group_id, account_group_id, access_group_id)
         VALUES ('P-1', 'UG-1', 'AG-1', 'AX-1');
         INSERT INTO config_sign_in (subject, display_name, signed_in_at_ns)
         VALUES ('local|tam', 'Tam', 1);",
    )
    .unwrap();

    let store = PostgresStore::connect(&url, 2).unwrap();
    store.migrate(&At(5_000)).unwrap();
    store
        .migrate(&At(6_000))
        .expect("migrating twice is a no-op");

    let snapshot = store.snapshot().unwrap();
    let trading = snapshot
        .records
        .access_groups
        .iter()
        .find(|group| group.access_group_id == "AX-1")
        .unwrap();
    let named: Vec<(&str, &str)> = trading
        .entries
        .iter()
        .map(|entry| (entry.plugin_instance_id.as_str(), entry.role.as_str()))
        .collect();
    assert_eq!(
        named,
        [
            ("snaptrade-1", "custody"),
            ("snaptrade-1", "custody"),
            ("ops-1", "operations"),
            ("tool-1", ""),
            ("multi-1", ""),
            ("later-1", "oms"),
        ],
        "each plugin's one role; none for a role-less plugin; a two-role plugin's left"
    );

    // Each group has its gap; the one rewritten its record, by no person.
    let trading_changes = store.access_changes("AX-1").unwrap();
    let kinds: Vec<_> = trading_changes.iter().map(|change| change.kind).collect();
    use meridian_config::AccessChangeKind::{NotKnownBefore, Rewritten};
    assert_eq!(kinds, [NotKnownBefore, Rewritten]);
    assert!(trading_changes
        .iter()
        .all(|change| change.at_ns == 5_000 && change.by.is_empty()));
    assert!(trading_changes[1].was.contains("snaptrade-1 read"));
    assert!(trading_changes[1]
        .became
        .contains("snaptrade-1 custody read"));
    assert!(trading_changes[1].note.contains("contract v15"));
    assert_eq!(
        store
            .access_changes("AX-2")
            .unwrap()
            .iter()
            .map(|change| change.kind)
            .collect::<Vec<_>>(),
        [NotKnownBefore],
        "nothing to rewrite, so only its gap"
    );
    for built_in in [DEPLOYMENT_ADMIN, meridian_access::ALL_PLUGINS_ADMIN] {
        assert_eq!(store.access_changes(built_in).unwrap().len(), 1);
    }

    // Run again, it changes nothing.
    let mut tx = db.transaction().unwrap();
    let again =
        meridian_config::migrations::rewrite_entries_to_name_their_role(&mut tx, 7_000).unwrap();
    tx.commit().unwrap();
    assert!(again.is_empty(), "idempotent: {again:?}");
    assert_eq!(store.access_changes("AX-1").unwrap().len(), 2);

    // Nobody's access moved: the access table and every person's level and
    // accounts are what reading the entries per plugin, as v14 did, gives.
    let mut as_v14 = snapshot.records.clone();
    as_v14.known_plugins.clear();
    for group in &mut as_v14.access_groups {
        for entry in &mut group.entries {
            entry.role.clear();
        }
    }
    for plugin in ["snaptrade-1", "ops-1", "tool-1", "later-1"] {
        assert_eq!(
            meridian_access::plugin_access_table(&snapshot.records, plugin)
                .people
                .iter()
                .map(|person| (
                    person.read_account_ids.clone(),
                    person.write_account_ids.clone()
                ))
                .collect::<Vec<_>>(),
            meridian_access::plugin_access_table(&as_v14, plugin)
                .people
                .iter()
                .map(|person| (
                    person.read_account_ids.clone(),
                    person.write_account_ids.clone()
                ))
                .collect::<Vec<_>>(),
            "{plugin}'s table"
        );
        let now = meridian_access::person_access(&snapshot.records, "local|tam", &[]).held(plugin);
        let then = meridian_access::person_access(&as_v14, "local|tam", &[]).held(plugin);
        assert_eq!(now, then, "Tam on {plugin}");
    }
    // Only the two-role plugin's entry, which the rewrite could not name,
    // holds nothing now, and is flagged.
    assert!(!meridian_access::entry_holds(
        &snapshot.records,
        "multi-1",
        ""
    ));
}

/// Contract v16 (W6.25, W8.7, W4.13): each hold, archive and move its own
/// record, what stands each one's latest, a retry recorded once, and the
/// archive's spans each unit's latest move, as the in-memory store has them.
#[test]
fn holds_archives_and_moves_are_each_their_own_record_and_read_back() {
    use meridian_domain::v1::{Hold, MoveRecord, PluginArchive};
    use meridian_pb::v1::{MoveOutcome, RecordMoveRequest};

    let (url, store) = store_at("archive");
    let hold = |role: &str, days: u32, at: i64| Hold {
        prepared_call_id: Default::default(),
        role: role.into(),
        days,
        write_once: false,
        updated_by: "ada@example.com".into(),
        updated_at_ns: at,
        acting_through_delegation: String::new(),
        client_name: String::new(),
        note: String::new(),
    };
    store.set_hold(&hold("custody", 2190, 1), "").unwrap();
    let through = Hold {
        acting_through_delegation: "DLG-1".into(),
        client_name: "Claude".into(),
        note: "The records rule.".into(),
        ..hold("", 400, 2)
    };
    store.set_hold(&through, "The records rule.").unwrap();
    store.set_hold(&hold("custody", 3650, 3), "").unwrap();
    store.set_hold(&hold("", 0, 4), "").unwrap();
    let snapshot = store.snapshot().unwrap();
    assert_eq!(snapshot.holds, vec![hold("custody", 3650, 3)]);
    // Each change its own record, with its delegation, client and note
    // (contract v17).
    let changes = store.hold_changes().unwrap();
    assert_eq!(changes.len(), 4);
    assert_eq!(
        changes[1],
        (through.clone(), "The records rule.".to_string())
    );
    // The latest change's note is read with the hold (contract v17).
    store
        .set_hold(
            &Hold {
                note: "Six years.".into(),
                ..hold("custody", 2190, 5)
            },
            "Six years.",
        )
        .unwrap();
    assert_eq!(store.snapshot().unwrap().holds[0].note, "Six years.");

    let archive = PluginArchive {
        prepared_call_id: Default::default(),
        instance_id: "snaptrade-1".into(),
        allowed: true,
        most_bytes: 53_687_091_200,
        updated_by: "ada@example.com".into(),
        updated_at_ns: 5,
        acting_through_delegation: "DLG-1".into(),
        client_name: "Claude".into(),
        note: "Archive past seven years.".into(),
    };
    store
        .put_archive(&archive, "Archive past seven years.")
        .unwrap();
    assert_eq!(
        store.archive_changes("snaptrade-1").unwrap(),
        vec![(archive.clone(), "Archive past seven years.".to_string())]
    );
    let withdrawn = PluginArchive {
        allowed: false,
        updated_at_ns: 6,
        acting_through_delegation: String::new(),
        client_name: String::new(),
        note: String::new(),
        ..archive.clone()
    };
    store.put_archive(&withdrawn, "").unwrap();
    assert_eq!(store.snapshot().unwrap().archives, vec![withdrawn]);

    let moved = |unit: &str, outcome: MoveOutcome, person: &str, at: i64| MoveRecord {
        r#move: Some(RecordMoveRequest {
            record_kind: "activity".into(),
            unit: unit.into(),
            record_count: 214,
            first_received_ns: 1_551_398_400_000_000_000,
            last_received_ns: 1_554_076_799_000_000_000,
            outcome: outcome as i32,
            rule: if person.is_empty() {
                "activity_window_days 2555".into()
            } else {
                String::new()
            },
        }),
        person: person.into(),
        at_ns: at,
        acting_through_delegation: if person == "ben@example.com" {
            "DLG-2".into()
        } else {
            String::new()
        },
        client_name: if person == "ben@example.com" {
            "Claude".into()
        } else {
            String::new()
        },
    };
    assert!(store
        .record_move("snaptrade-1", &moved("u1", MoveOutcome::Archived, "", 10))
        .unwrap());
    assert!(
        !store
            .record_move("snaptrade-1", &moved("u1", MoveOutcome::Archived, "", 11))
            .unwrap(),
        "a retry is recorded once"
    );
    assert!(store
        .record_move(
            "snaptrade-1",
            &moved("u1", MoveOutcome::Restored, "ben@example.com", 12)
        )
        .unwrap());
    assert!(store
        .record_move("snaptrade-1", &moved("u2", MoveOutcome::Archived, "", 13))
        .unwrap());
    assert!(store
        .record_move(
            "snaptrade-1",
            &moved("u2", MoveOutcome::Deleted, "ada@example.com", 14)
        )
        .unwrap());
    assert!(store
        .record_move("other-1", &moved("u9", MoveOutcome::Archived, "", 15))
        .unwrap());

    let latest = store
        .latest_move("snaptrade-1", "activity", "u1")
        .unwrap()
        .unwrap();
    assert_eq!(
        latest,
        moved("u1", MoveOutcome::Restored, "ben@example.com", 12)
    );
    let page = store.moves("snaptrade-1", 0, 2).unwrap();
    assert_eq!(page.len(), 2);
    assert_eq!(page[0].record.at_ns, 14);
    assert_eq!(page[1].record.at_ns, 13);
    let older = store.moves("snaptrade-1", page[1].move_id, 10).unwrap();
    assert_eq!(
        older.iter().map(|m| m.record.at_ns).collect::<Vec<_>>(),
        [12, 10]
    );
    assert_eq!(older[0].record.acting_through_delegation, "DLG-2");
    assert_eq!(older[0].record.client_name, "Claude");
    let archived = store.archived("snaptrade-1").unwrap();
    assert_eq!(archived.len(), 1);
    assert_eq!(
        archived[0].record_count, 214,
        "u2 was deleted; u1 is in the archive"
    );

    // Nothing is ever updated: five hold records, two archive records.
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let mut count = |table: &str| -> i64 {
        client
            .query_one(&format!("SELECT count(*) FROM {table}"), &[])
            .unwrap()
            .get(0)
    };
    assert_eq!(count("config_hold_change"), 5);
    assert_eq!(count("config_archive_change"), 2);
    assert_eq!(count("config_record_move"), 5);
}

#[test]
fn a_catalogue_licences_and_entitlements_are_kept_each_change_its_own_record() {
    use meridian_domain::v1::DatasetEntitlement;
    use meridian_pb::v1::{Catalogue, DatasetDeclaration, DatasetLicence};

    let (_schema, store) = store_at("data");
    let catalogue = Catalogue {
        datasets: vec![DatasetDeclaration {
            key: "daily".into(),
            vendor: "Coinbase".into(),
            data_types: vec!["meridian.v1.Price".into()],
            modes: vec![1],
            ..Default::default()
        }],
    };
    assert!(store.record_catalogue("coinbase-1", &catalogue, 1).unwrap());
    assert!(
        !store.record_catalogue("coinbase-1", &catalogue, 2).unwrap(),
        "unchanged"
    );
    let licence = |days: u32, at: i64| DatasetLicence {
        dataset: "coinbase-1:daily".into(),
        kept: true,
        retention_days: days,
        updated_by: "local|ada".into(),
        updated_at_ns: at,
        note: "terms".into(),
        ..Default::default()
    };
    store.set_dataset_licence(&licence(30, 3)).unwrap();
    store.set_dataset_licence(&licence(60, 4)).unwrap();
    let entitlement = |allowed: bool, at: i64| DatasetEntitlement {
        dataset: "coinbase-1:daily".into(),
        instance_id: "reporting-1".into(),
        allowed,
        updated_by: "local|ada".into(),
        updated_at_ns: at,
        ..Default::default()
    };
    store
        .set_dataset_entitlement(&entitlement(true, 5))
        .unwrap();
    store
        .set_dataset_entitlement(&entitlement(false, 6))
        .unwrap();
    let snapshot = store.snapshot().unwrap();
    assert_eq!(snapshot.catalogues.get("coinbase-1"), Some(&catalogue));
    assert_eq!(snapshot.licences, vec![licence(60, 4)]);
    assert_eq!(snapshot.entitlements, vec![entitlement(false, 6)]);
    let (licences, entitlements) = store.dataset_changes("coinbase-1:daily").unwrap();
    assert_eq!((licences.len(), entitlements.len()), (2, 2));
}

#[test]
fn a_link_change_is_made_of_the_link_standing_where_it_is_written() {
    // review-f6-writes: the change is applied to the link read under the
    // write's lock; a refused change writes and records nothing.
    use meridian_pb::v1::ConnectivityLink;
    let (_schema, store) = store_at("connectivity_change");
    let by = |note: &str| meridian_config::Author {
        by: "local|ada".into(),
        note: note.into(),
        ..Default::default()
    };
    store
        .set_connectivity_link(
            &ConnectivityLink {
                connectivity_instance_id: "fix-1".into(),
                available: true,
                ..Default::default()
            },
            &by("made available"),
            10,
        )
        .unwrap();
    let link_to = |ems: &'static str| {
        move |standing: ConnectivityLink| {
            if !standing.available {
                return Err("not available".to_string());
            }
            Ok(ConnectivityLink {
                ems_instance_id: ems.into(),
                ..standing
            })
        }
    };
    let (was, linked) = store
        .change_connectivity_link("fix-1", &link_to("ems-1"), &by("linked"), 11)
        .unwrap()
        .unwrap();
    assert!(was.available && was.ems_instance_id.is_empty());
    assert!(linked.available && linked.ems_instance_id == "ems-1");
    store
        .change_connectivity_link(
            "fix-1",
            &|standing| {
                Ok(ConnectivityLink {
                    available: false,
                    ..standing
                })
            },
            &by("withdrawn"),
            12,
        )
        .unwrap()
        .unwrap();
    let refused = store
        .change_connectivity_link("fix-1", &link_to("ems-2"), &by("relinked"), 13)
        .unwrap()
        .unwrap_err();
    assert_eq!(refused, "not available");
    let standing = store.snapshot().unwrap().connectivity["fix-1"].clone();
    assert_eq!(
        (standing.available, standing.ems_instance_id.as_str()),
        (false, "ems-1")
    );
    assert_eq!(store.connectivity_link_changes("fix-1").unwrap().len(), 3);
}

#[test]
fn a_link_a_mapping_and_a_catalogue_are_kept_each_change_its_own_record() {
    // Contract v22 (W11.20 to W11.22): the conductor's records.
    use meridian_pb::v1::{ConnectivityLink, VenueAccountMapping};
    let (_schema, store) = store_at("connectivity");
    store
        .put_account(&AccountRecord {
            account_id: "ACC-1".into(),
            name: "Desk one".into(),
            state: 1,
            ..Default::default()
        })
        .unwrap();
    let by = |note: &str| meridian_config::Author {
        by: "local|ada".into(),
        note: note.into(),
        ..Default::default()
    };
    let available = ConnectivityLink {
        connectivity_instance_id: "fix-1".into(),
        available: true,
        ..Default::default()
    };
    store
        .set_connectivity_link(&available, &by("made available"), 10)
        .unwrap();
    // Setting what stands records nothing.
    store
        .set_connectivity_link(&available, &by("again"), 11)
        .unwrap();
    let linked = ConnectivityLink {
        ems_instance_id: "ems-1".into(),
        ..available.clone()
    };
    store
        .set_connectivity_link(&linked, &by("linked"), 12)
        .unwrap();
    let changes = store.connectivity_link_changes("fix-1").unwrap();
    assert_eq!(changes.len(), 2);
    assert!(changes[0].from_link.is_none());
    assert_eq!(changes[1].from_link.as_ref(), Some(&available));
    assert_eq!(changes[1].to_link, linked);
    assert_eq!(changes[1].note, "linked");
    assert_eq!(store.snapshot().unwrap().connectivity["fix-1"], linked);

    let mapping = VenueAccountMapping {
        connectivity_instance_id: "fix-1".into(),
        venue_account_code: "ACCT-7".into(),
        account_id: "ACC-1".into(),
    };
    store
        .map_venue_account("ems-1", None, Some(&mapping), &by(""), 13)
        .unwrap();
    store
        .map_venue_account("ems-1", None, Some(&mapping), &by(""), 14)
        .unwrap();
    let held = store.snapshot().unwrap().venue_mappings;
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].ems_instance_id, "ems-1");
    store
        .map_venue_account("ems-1", Some(&mapping), None, &by(""), 15)
        .unwrap();
    assert!(store.snapshot().unwrap().venue_mappings.is_empty());
    let changes = store.venue_account_map_changes("ems-1").unwrap();
    assert_eq!(changes.len(), 2, "the repeat recorded nothing");
    assert_eq!(changes[0].to_mapping.as_ref(), Some(&mapping));
    assert_eq!(changes[1].from_mapping.as_ref(), Some(&mapping));
    assert!(changes[1].to_mapping.is_none());

    let catalogue = meridian_domain::v1::VenueCatalogue {
        connectivity_instance_id: "fix-1".into(),
        venue_account_code: "ACCT-7".into(),
        ..Default::default()
    };
    assert!(store.keep_venue_catalogue(&catalogue, 16).unwrap());
    assert!(!store.keep_venue_catalogue(&catalogue, 17).unwrap());
    assert_eq!(
        store.venue_catalogue("fix-1", "ACCT-7").unwrap(),
        Some(catalogue)
    );
    assert_eq!(store.venue_catalogue("fix-1", "ACCT-9").unwrap(), None);
}

#[test]
fn the_registries_state_is_kept_whole() {
    // Contract v25 (W8.10 to W8.12, W5.19).
    use meridian_config::store::HeldCatalogue;
    use meridian_domain::v1::{
        PluginListing, PluginPull, PluginUsageReport, PullAcknowledgement, SentPluginUsageReport,
    };
    let (_schema, store) = store_at("registries");
    assert_eq!(store.registry_catalogue().unwrap(), None);
    let held = HeldCatalogue {
        listings: vec![PluginListing {
            listing: "open-meridian/snaptrade".into(),
            stars: 3,
            ..Default::default()
        }],
        sequence: 42,
        key_status: r#"{"issued_at_ns":1,"keys":[],"signature":"x"}"#.into(),
        pulled_at_ns: 7,
        // Contract v26 (migration 0022): a bundle's pull status kept.
        pull_status: r#"{"issued_at_ns":2,"pulls":[],"signature":"y"}"#.into(),
        // Contract v27 (W8.17; built v28): the packs kept beside them.
        packs: vec![meridian_domain::v1::PluginPack {
            pack: "open-meridian/fx".into(),
            curator: "Open Meridian".into(),
            sequence: 41,
            ..Default::default()
        }],
    };
    store.put_registry_catalogue(&held).unwrap();
    let mut later = held.clone();
    later.sequence = 43;
    store.put_registry_catalogue(&later).unwrap();
    assert_eq!(store.registry_catalogue().unwrap(), Some(later));

    let mut listed = version("open-meridian/snaptrade", "1.4.0");
    listed.source_registry = "community".into();
    listed.listing = "open-meridian/snaptrade".into();
    listed.uploaded_note = "FX rates for the treasury desk.".into();
    let by = meridian_config::Author {
        by: "local|ada".into(),
        delegation: "DLG-1".into(),
        client: "Ada's agent".into(),
        note: "FX rates for the treasury desk.".into(),
        prepared_call_id: "PC-7".into(),
    };
    assert!(store
        .record_listed_version(
            &listed,
            &[],
            "{\"payloadType\":\"x\"}",
            &by,
            "open-meridian/fx"
        )
        .unwrap());
    assert!(
        !store
            .record_listed_version(&listed, &[], "{}", &meridian_config::Author::default(), "")
            .unwrap(),
        "never replaced"
    );
    // The install is its own record (decisions/031): who, through what, and
    // why, read back whole; its note with the version in the catalogue.
    let installed = store
        .installation("open-meridian/snaptrade", "1.4.0")
        .unwrap()
        .expect("the install's record");
    assert_eq!(installed.by, "local|ada");
    assert_eq!(installed.delegation, "DLG-1");
    assert_eq!(installed.client, "Ada's agent");
    assert_eq!(installed.note, "FX rates for the treasury desk.");
    assert_eq!(installed.prepared_call_id, "PC-7");
    assert!(store.installation("snaptrade", "9").unwrap().is_none());
    // From v28 (W8.18): the install record names the pack that made it.
    assert_eq!(
        store
            .install_pack("open-meridian/snaptrade", "1.4.0")
            .unwrap(),
        "open-meridian/fx"
    );
    assert_eq!(store.install_pack("snaptrade", "9").unwrap(), "");
    // Each change to a pack's record its own record (decisions/031).
    let change = |kind, note: &str| meridian_config::PackChange {
        kind,
        pack: "open-meridian/fx".into(),
        revision: 2,
        held: meridian_domain::v1::PluginPack {
            pack: "open-meridian/fx".into(),
            ..Default::default()
        },
        members: vec![meridian_domain::v1::PackMemberStatus {
            listing: "open-meridian/snaptrade".into(),
            state: meridian_domain::v1::PackMemberState::Installed as i32,
            ..Default::default()
        }],
        by: meridian_config::Author {
            note: note.into(),
            ..by.clone()
        },
        at_ns: 9,
    };
    let installed_pack = change(meridian_config::PackChangeKind::Installed, "FX desk.");
    let removed_pack = change(meridian_config::PackChangeKind::Removed, "A custom set.");
    store.record_pack_change(&installed_pack).unwrap();
    store.record_pack_change(&removed_pack).unwrap();
    assert_eq!(
        store.pack_changes("open-meridian/fx").unwrap(),
        vec![installed_pack, removed_pack]
    );
    assert!(store
        .pack_changes("open-meridian/crypto")
        .unwrap()
        .is_empty());
    let held = store.snapshot().unwrap();
    let noted = held
        .catalogue
        .versions
        .iter()
        .find(|v| v.listing == "open-meridian/snaptrade")
        .unwrap();
    assert_eq!(noted.uploaded_note, "FX rates for the treasury desk.");
    assert_eq!(
        store
            .listing_statement("open-meridian/snaptrade", "1.4.0")
            .unwrap(),
        "{\"payloadType\":\"x\"}"
    );
    assert_eq!(store.listing_statement("snaptrade", "9").unwrap(), "");

    let mut running = launch("snaptrade-1");
    running.name = "open-meridian/snaptrade".into();
    running.version = "1.4.0".into();
    assert!(store.begin_launch(&running, "").unwrap());
    let acknowledgement = PullAcknowledgement {
        pull: Some(PluginPull {
            listing: "open-meridian/snaptrade".into(),
            version: "1.4.0".into(),
            pulled_at_ns: 9,
            ..Default::default()
        }),
        acknowledged_by: "local|ada".into(),
        acknowledged_at_ns: 10,
        note: "Kept.".into(),
        ..Default::default()
    };
    let kept = store
        .acknowledge_pull("snaptrade-1", &acknowledgement)
        .unwrap()
        .unwrap();
    assert_eq!(kept.pull_acknowledgement, Some(acknowledgement.clone()));
    let read = store.snapshot().unwrap().catalogue.launches;
    assert_eq!(read[0].pull_acknowledgement, Some(acknowledgement));
    assert!(store
        .acknowledge_pull("nothing-1", &PullAcknowledgement::default())
        .unwrap()
        .is_none());

    assert!(store.reports_plugin_usage().unwrap(), "on by default");
    store
        .set_reports_plugin_usage(false, &meridian_config::store::Author::default(), 11)
        .unwrap();
    assert!(!store.reports_plugin_usage().unwrap());
    for at in [12, 13] {
        store
            .record_plugin_usage_report(&SentPluginUsageReport {
                sent_at_ns: at,
                received: true,
                report: Some(PluginUsageReport::default()),
            })
            .unwrap();
    }
    let sent = store.plugin_usage_reports(5).unwrap();
    assert_eq!(
        sent.iter().map(|r| r.sent_at_ns).collect::<Vec<_>>(),
        [13, 12]
    );
}

/// What the store holds at 2,000 versions and 2,000 launches (H1, ruling
/// 586): how fast it records them, and how long a snapshot -- what every
/// read of the catalogue starts from -- takes.
fn catalogue_in_the_store(tag: &str) -> (f64, f64, std::time::Duration) {
    use meridian_domain::v1::{PluginLaunch, PluginLaunchState, PluginMetadata, PluginVersion};
    let (_schema, store) = store_at(tag);
    let started = std::time::Instant::now();
    for n in 0..100 {
        for v in 0..20 {
            let version = PluginVersion {
                metadata: Some(PluginMetadata {
                    name: format!("plugin-{n:03}"),
                    version: format!("0.{v}.0"),
                    declaration: Some(meridian_pb::v1::PluginDeclaration {
                        tools: vec![meridian_pb::v1::ToolDeclaration {
                            name: "read_figures".into(),
                            description: "what it reads, as the vendor documents it. ".repeat(30),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                image_digest: format!("sha256:{n:03}-{v}"),
                ..Default::default()
            };
            store.record_plugin_version(&version).unwrap();
        }
    }
    let versions_per_s = 2_000.0 / started.elapsed().as_secs_f64();
    let started = std::time::Instant::now();
    for at in 0..2_000 {
        let n = at % 100;
        let launch = PluginLaunch {
            instance_id: format!("plugin-{n:03}-{at}"),
            name: format!("plugin-{n:03}"),
            version: "0.19.0".into(),
            launched_at_ns: at as i64,
            state: PluginLaunchState::Launched as i32,
            ..Default::default()
        };
        store.begin_launch(&launch, "").unwrap();
    }
    let launches_per_s = 2_000.0 / started.elapsed().as_secs_f64();
    let started = std::time::Instant::now();
    let snapshot = store.snapshot().unwrap();
    let took = started.elapsed();
    assert_eq!(snapshot.catalogue.versions.len(), 2_000);
    assert_eq!(snapshot.catalogue.launches.len(), 2_000);
    (versions_per_s, launches_per_s, took)
}

/// The gate's guard: the store keeps 2,000 versions and launches and
/// snapshots them within generous bounds (a quarter of what the gate's
/// container measured; INSTALL.md, "Capacity").
#[test]
fn the_store_keeps_two_thousand_versions_and_launches() {
    let (versions_per_s, launches_per_s, took) = catalogue_in_the_store("bench_guard");
    eprintln!(
        "bench: {versions_per_s:.0} versions/s, {launches_per_s:.0} launches/s, snapshot {took:?}"
    );
    // Stated: 623 versions and 1,650 launches a second, the snapshot in
    // 61 ms.
    assert!(
        versions_per_s >= 150.0,
        "{versions_per_s:.0} versions a second"
    );
    assert!(
        launches_per_s >= 400.0,
        "{launches_per_s:.0} launches a second"
    );
    assert!(took <= std::time::Duration::from_millis(500), "{took:?}");
}

#[test]
#[ignore = "the capacity bench: make bench"]
fn capacity_store_at_two_thousand_versions() {
    let (versions_per_s, launches_per_s, took) = catalogue_in_the_store("bench");
    println!(
        "CAPACITY store versions=2000 launches=2000 record_versions_per_s={versions_per_s:.0} \
         record_launches_per_s={launches_per_s:.0} snapshot_ms={:.1}",
        took.as_secs_f64() * 1e3
    );
}

// ── The change log (step 3a) ──

#[test]
fn a_follower_that_reloaded_and_is_given_the_log_in_any_page_split_builds_the_stores_tables() {
    let (url, store) = store_at("log");
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let reloaded = meridian_config::postgres::CHANGES
        .snapshot(&mut client)
        .unwrap();
    for n in 0..5 {
        let account = AccountRecord {
            account_id: format!("ACC-{n}"),
            name: format!("Growth {n}"),
            state: AccountState::Open as i32,
            created_at_ns: 7,
            ..AccountRecord::default()
        };
        store.put_account(&account).unwrap();
        store
            .put_account(&AccountRecord {
                name: format!("Growth Fund {n}"),
                ..account
            })
            .unwrap();
        store
            .put_user_group(
                &user_group(&format!("UG-{n}"), "ada"),
                &Author::default(),
                1,
            )
            .unwrap();
    }
    let followed = meridian_config::postgres::CHANGES
        .check_follows(&mut client, &reloaded)
        .unwrap();
    assert!(followed >= 10, "{followed} changes");
    meridian_config::postgres::CHANGES
        .check_tables(&mut client, &[])
        .unwrap();
    // The built-in groups the migrations wrote were held before the log
    // began: a follower with nothing is sent to reload.
    let refused = meridian_changes::ChangeLog::read_changes(&store, "config", 0, 4096).unwrap_err();
    assert!(
        meridian_changes::is_behind(&refused.to_string()),
        "{refused}"
    );
}

#[test]
fn a_deposed_conductors_commit_is_refused_after_a_takeover_and_takes_no_sequence() {
    let (url, writer) = store_at("fence");
    assert_eq!(writer.adopt().unwrap(), 1);
    let account = |id: &str| AccountRecord {
        account_id: id.into(),
        name: id.into(),
        state: AccountState::Open as i32,
        created_at_ns: 7,
        ..AccountRecord::default()
    };
    writer.put_account(&account("ACC-A")).unwrap();
    let standby = PostgresStore::connect(&url, 1).unwrap();
    assert_eq!(
        standby
            .take_over(&meridian_changes::TookOver::unnamed("a test"))
            .unwrap(),
        2
    );
    // The takeover is its own record, in its own transaction with the
    // epoch it raised (step 3b, `WriterTookOver`).
    let took = {
        let url = url.clone();
        let read = move || {
            let mut held = postgres::Client::connect(&url, postgres::NoTls).unwrap();
            let row = held.query_one("SELECT why, coalesce(array_length(partitions, 1), 0) FROM config_writer_took_over WHERE epoch = 2", &[]).unwrap();
            (row.get::<_, String>(0), row.get::<_, i32>(1))
        };
        read()
    };
    assert_eq!(took.0, "a test");
    assert!(
        took.1 >= 2,
        "the partitions it took, control among them: {took:?}"
    );
    let refused = writer.put_account(&account("ACC-B")).unwrap_err();
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
    standby.put_account(&account("ACC-C")).unwrap();
    let page = meridian_changes::ChangeLog::read_changes(
        &standby,
        "config",
        1,
        meridian_changes::PAGE_MOST,
    )
    .unwrap();
    let numbered: Vec<(u64, u64)> = page.changes.iter().map(|c| (c.sequence, c.epoch)).collect();
    assert_eq!(numbered, vec![(2, 1), (3, 2)]);
}

/// The `config` partition's changes after `after`: (epoch, time), and its
/// last sequence.
fn config_changes_after(url: &str, after: i64) -> (Vec<(i64, i64)>, i64) {
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    let rows = client
        .query(
            "SELECT epoch, committed_at_ns FROM config_change
              WHERE partition = 'config' AND sequence > $1 ORDER BY sequence",
            &[&after],
        )
        .unwrap();
    let last: i64 = client
        .query_one(
            "SELECT coalesce(max(sequence), 0) FROM config_change WHERE partition = 'config'",
            &[],
        )
        .unwrap()
        .get(0);
    (
        rows.iter().map(|row| (row.get(0), row.get(1))).collect(),
        last,
    )
}

/// Review A1 F1: a launch begun, ended and acknowledged, a version
/// retired and a catalogue recorded are writes to captured tables like any
/// other: each names its writer's epoch and the deployment's time in its
/// own transaction, so a deposed conductor's is refused (FENCED) and the
/// current one's changes carry its epoch and a time, never 0.
#[test]
fn every_launch_and_catalogue_write_names_its_writer_and_is_fenced_after_a_takeover() {
    use meridian_domain::v1::{PluginPull, PullAcknowledgement};
    use meridian_pb::v1::{Catalogue, DatasetDeclaration};
    let (url, writer) = store_at("fence_named");
    assert_eq!(writer.adopt().unwrap(), 1);
    assert!(writer
        .record_plugin_version(&version("snaptrade", "0.1.0"))
        .unwrap());
    assert!(writer
        .record_plugin_version(&version("snaptrade", "0.2.0"))
        .unwrap());
    let author = Author {
        by: "local|ada".into(),
        delegation: String::new(),
        client: String::new(),
        note: "a test".into(),
        prepared_call_id: String::new(),
    };
    let ending = Ending {
        prepared_call_id: Default::default(),
        state: PluginLaunchState::Stopped,
        by: "local|ada".into(),
        delegation: String::new(),
        client: String::new(),
        note: "a test".into(),
        at_ns: 3,
        failure: String::new(),
    };
    let catalogue = |key: &str| Catalogue {
        datasets: vec![DatasetDeclaration {
            key: key.into(),
            vendor: "Coinbase".into(),
            data_types: vec!["meridian.v1.Price".into()],
            modes: vec![1],
            ..Default::default()
        }],
    };
    let acknowledgement = PullAcknowledgement {
        pull: Some(PluginPull {
            listing: "open-meridian/snaptrade".into(),
            version: "0.1.0".into(),
            pulled_at_ns: 9,
            ..Default::default()
        }),
        acknowledged_by: "local|ada".into(),
        acknowledged_at_ns: 10,
        note: "Kept.".into(),
        ..Default::default()
    };
    let (_, before) = config_changes_after(&url, 0);
    assert!(writer.begin_launch(&launch("snaptrade-1"), "").unwrap());
    assert!(writer.begin_launch(&launch("snaptrade-2"), "").unwrap());
    assert!(writer.end_launch("snaptrade-2", &ending).unwrap().is_some());
    assert!(writer
        .acknowledge_pull("snaptrade-1", &acknowledgement)
        .unwrap()
        .is_some());
    assert!(writer
        .retire_plugin_version("snaptrade", "0.2.0", &author, 4)
        .unwrap()
        .is_some());
    assert!(writer
        .record_catalogue("snaptrade-1", &catalogue("daily"), 5)
        .unwrap());
    let (stamped, _) = config_changes_after(&url, before);
    assert_eq!(stamped.len(), 6, "one change each: {stamped:?}");
    // Each wrong thing said at once, red first: the time and the fence.
    let mut wrong = Vec::new();
    if !stamped.iter().all(|&(epoch, at)| epoch == 1 && at != 0) {
        wrong.push(format!(
            "every change the writer's epoch and a time: {stamped:?}"
        ));
    }

    let standby = PostgresStore::connect(&url, 1).unwrap();
    assert_eq!(
        standby
            .take_over(&meridian_changes::TookOver::unnamed("a test"))
            .unwrap(),
        2
    );
    let (_, held) = config_changes_after(&url, 0);
    let mut fenced = |what: &str, refused: Option<meridian_config::store::StoreError>| match refused
    {
        None => wrong.push(format!("{what}: a deposed writer's write was kept")),
        Some(refused) if !refused.to_string().contains(meridian_changes::FENCED) => {
            wrong.push(format!("{what}: {refused}"))
        }
        Some(_) => {}
    };
    fenced(
        "begin_launch",
        writer.begin_launch(&launch("snaptrade-3"), "").err(),
    );
    // A change: the same acknowledgement again changes no row, and the
    // trigger (WHEN OLD IS DISTINCT FROM NEW) neither fences nor logs it.
    let again = PullAcknowledgement {
        note: "Kept again.".into(),
        ..acknowledgement.clone()
    };
    fenced(
        "acknowledge_pull",
        writer.acknowledge_pull("snaptrade-1", &again).err(),
    );
    fenced("end_live", writer.end_launch("snaptrade-1", &ending).err());
    fenced(
        "retire_plugin_version",
        writer
            .retire_plugin_version("snaptrade", "0.1.0", &author, 6)
            .err(),
    );
    fenced(
        "record_catalogue",
        writer
            .record_catalogue("snaptrade-1", &catalogue("hourly"), 7)
            .err(),
    );
    let now = config_changes_after(&url, 0).1;
    if now != held {
        wrong.push(format!("nothing of them committed: {held} became {now}"));
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn an_administrative_acts_record_is_kept_as_written() {
    // Audit logging (ruling 1084; step 3b part 4): every change table, the
    // moves, and the storage copies (item 30, migration 33) refuse a change
    // or a removal of a row, whoever asks; the store only ever adds to them.
    let (url, _store) = store_at("append_only");
    let mut client = postgres::Client::connect(&url, postgres::NoTls).expect("connects");
    // The tables kept as written, and the tables guarded, are the same
    // tables: none listed is unguarded, and none guarded is unlisted
    // (review-c5c-ci1 L3: two counts matched where one table of each would
    // have).
    let mut tables = |sql: &str| -> Vec<String> {
        client
            .query(sql, &[])
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect()
    };
    let kept_as_written = tables(
        "SELECT tablename::text FROM pg_tables WHERE schemaname = current_schema()
            AND (tablename LIKE 'config\\_%\\_change'
                 OR tablename IN ('config_record_move', 'config_plugin_storage_copied',
                                  'ownership_change'))
          ORDER BY 1",
    );
    let guarded = tables(
        "SELECT c.relname::text FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid
          WHERE t.tgname = 'config_append_only'
            AND c.relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = current_schema())
          ORDER BY 1",
    );
    assert!(
        kept_as_written.len() >= 15,
        "the change tables are there: {kept_as_written:?}"
    );
    assert_eq!(
        guarded, kept_as_written,
        "every change table, the moves, the storage copies and the ownership record's changes are append-only"
    );

    client
        .execute(
            "INSERT INTO config_hold_change (role, days, write_once, changed_by, changed_at_ns)
             VALUES ('custody', 30, false, 'local|alice', 1)",
            &[],
        )
        .expect("a record is added");
    client
        .execute(
            "INSERT INTO config_plugin_storage_copied
                    (instance_id, launched_at_ns, from_claim, to_claim, at_ns, launched_by)
             VALUES ('PLG-1', 1, 'claim-a', 'claim-b', 2, 'local|alice')",
            &[],
        )
        .expect("a storage copy is recorded");
    for refused in [
        "UPDATE config_hold_change SET days = 1",
        "DELETE FROM config_hold_change",
        "UPDATE config_plugin_storage_copied SET to_claim = 'claim-c'",
        "DELETE FROM config_plugin_storage_copied",
    ] {
        let failed = client.execute(refused, &[]).expect_err(refused);
        assert_eq!(
            failed.code(),
            Some(&postgres::error::SqlState::INSUFFICIENT_PRIVILEGE),
            "{refused}: {failed:?}"
        );
    }
    let kept: i32 = client
        .query_one("SELECT days FROM config_hold_change", &[])
        .unwrap()
        .get(0);
    assert_eq!(kept, 30, "the record is as it was written");
}

/// Stage M (the store memory audit of 2026-11-09, item 8): a snapshot holds
/// each instance's latest launch, so it does not grow with every launch and
/// stop; every launch is read on its own. One instance launched and stopped
/// 300 times: one launch in the snapshot, all 300 in its history.
#[test]
fn a_snapshot_holds_each_instances_latest_launch_and_the_history_is_read_on_its_own() {
    let (_schema, store) = store_at("latest_launch");
    store
        .record_plugin_version(&version("snaptrade", "0.1.0"))
        .unwrap();
    let instance = "cycled-1".to_string();
    let stop = Ending {
        prepared_call_id: Default::default(),
        state: PluginLaunchState::Stopped,
        by: "local|ada".into(),
        delegation: String::new(),
        client: String::new(),
        note: "Relaunched.".into(),
        at_ns: 3,
        failure: String::new(),
    };
    for _ in 0..300 {
        assert!(store.begin_launch(&launch(&instance), "").unwrap());
        store
            .end_launch(&instance, &stop)
            .unwrap()
            .expect("was live");
    }
    let latest = store.snapshot().unwrap().catalogue.launches;
    assert_eq!(
        latest.iter().filter(|l| l.instance_id == instance).count(),
        1
    );
    let history = store.launches().unwrap();
    assert_eq!(
        history.iter().filter(|l| l.instance_id == instance).count(),
        300
    );
}

/// Contract v30 (W8.3; ruled 2026-11-11; migration 31): a launch's own
/// share at its sidecar is kept on its record and read back with it; one
/// that asked none reads none.
#[test]
fn a_launchs_own_limits_are_kept_on_its_record() {
    let (_schema, store) = store_at("launch_limits");
    store
        .record_plugin_version(&version("snaptrade", "0.1.0"))
        .unwrap();
    let limits = meridian_domain::v1::SidecarLimits {
        in_flight: 4,
        requests_per_second: 50,
        answer_mib: 0,
        // The lake write share (approved 2026-11-12): kept on the launch
        // from 3c, held to from 3d.
        write_mib_per_second: 8,
    };
    let mut asked = launch("snaptrade-1");
    asked.limits = Some(limits);
    // Its shards and standby pod (contract v30, W8.3; migration 32): kept.
    asked.shards = 2;
    asked.standby = true;
    assert!(store.begin_launch(&asked, "").unwrap());
    assert!(store.begin_launch(&launch("snaptrade-2"), "").unwrap());
    let launches = store.snapshot().unwrap().catalogue.launches;
    let of = |instance: &str| {
        launches
            .iter()
            .find(|l| l.instance_id == instance)
            .unwrap()
            .limits
    };
    assert_eq!(of("snaptrade-1"), Some(limits));
    assert_eq!(of("snaptrade-2"), None);
    let pods = |instance: &str| {
        launches
            .iter()
            .find(|l| l.instance_id == instance)
            .map(|l| (l.shards, l.standby))
            .unwrap()
    };
    assert_eq!(pods("snaptrade-1"), (2, true));
    assert_eq!(pods("snaptrade-2"), (0, false));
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

/// A store whose launches' version is there: Postgres holds every launch to
/// a version recorded first. Its schema answered first, dropped after the
/// store (PO 65).
fn store_with_version(tag: &str) -> (Scratch, PostgresStore) {
    let (schema, store) = store_at(tag);
    store
        .record_plugin_version(&version("snaptrade", "0.1.0"))
        .unwrap();
    (schema, store)
}

#[test]
fn only_a_later_launch_on_its_own_claim_keeps_a_copy_unrecorded_in_postgres() {
    let (_schema, store) = store_with_version("storage_copied_91");
    only_a_later_launch_on_its_own_claim_keeps_a_copy_unrecorded(&store);
}

#[test]
fn the_storage_copy_is_recorded_once_in_postgres() {
    let (_schema, store) = store_with_version("storage_copied");
    a_copy_is_recorded_once_a_pod_is_heard_registered_after_the_launcher_answered(&store);
}

/// Decision 47 (roadmap v31a item 13, decisions/031): each user-group and
/// account-group change is its own record in the store, written with the
/// change, and kept when the group changes again.
#[test]
fn each_user_group_and_account_group_change_is_its_own_record() {
    use meridian_config::groups::{GroupChangeKind, GroupKind};
    let (_schema, store) = store_at("group_changes");
    let ada = Author {
        by: "local|ada".into(),
        delegation: "DLG-7".into(),
        ..Author::default()
    };
    let mut group = user_group("UG-1", "ada");
    store.put_user_group(&group, &ada, 10).unwrap();
    group.logins.push("grace".into());
    store.put_user_group(&group, &ada, 20).unwrap();
    store
        .put_user_group(&group, &ada, 30)
        .expect("saved unchanged");
    let records = store.group_changes(GroupKind::User, "UG-1").unwrap();
    let seen: Vec<_> = records
        .iter()
        .map(|r| {
            (
                r.kind,
                r.by.as_str(),
                r.delegation.as_str(),
                r.at_ns,
                r.backfilled,
            )
        })
        .collect();
    assert_eq!(
        seen,
        [
            (GroupChangeKind::Defined, "local|ada", "DLG-7", 10, false),
            (GroupChangeKind::Changed, "local|ada", "DLG-7", 20, false),
        ]
    );
    assert_eq!(records[0].was, "");
    assert_eq!(
        records.iter().map(|r| r.valid_at_ns).collect::<Vec<_>>(),
        [Some(10), Some(20)],
        "valid when made, as recorded"
    );
    assert_eq!(
        records[0].became,
        "\"UG-1\": directory groups desk; logins ada"
    );
    assert_eq!(records[1].was, records[0].became);
    assert_eq!(
        records[1].became,
        "\"UG-1\": directory groups desk; logins ada, grace"
    );

    let mut accounts = AccountGroup {
        account_group_id: "AG-1".into(),
        name: "Growth".into(),
        account_ids: vec!["ACC-1".into()],
        built_in: false,
    };
    store.put_account_group(&accounts, &ada, 40).unwrap();
    accounts.account_ids.clear();
    store.put_account_group(&accounts, &ada, 50).unwrap();
    let records = store.group_changes(GroupKind::Account, "AG-1").unwrap();
    let said: Vec<_> = records
        .iter()
        .map(|r| (r.kind, r.was.as_str(), r.became.as_str(), r.at_ns))
        .collect();
    assert_eq!(
        said,
        [
            (
                GroupChangeKind::Defined,
                "",
                "\"Growth\": accounts ACC-1",
                40
            ),
            (
                GroupChangeKind::Changed,
                "\"Growth\": accounts ACC-1",
                "\"Growth\": accounts none",
                50
            ),
        ]
    );
    assert!(store
        .group_changes(GroupKind::User, "AG-1")
        .unwrap()
        .is_empty());
}

/// Migration 35 (decision 47, decisions/031): each user group and account
/// group standing before it gets one backfilled record, at the moment the
/// migration ran, saying it as it stood and that who made it is not known;
/// run again, nothing more; a change since is recorded from what it held.
#[test]
fn groups_standing_before_their_records_began_are_backfilled_once() {
    use meridian_config::groups::{GroupChangeKind, GroupKind, HELD_WHEN_RECORDS_BEGAN};
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let name = format!("config_group_backfill_{seq}_{}", unique());
    let url = Scratch::schema(&base_url(), &name);
    let mut db = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    db.batch_execute(meridian_config::migrations::HISTORY)
        .unwrap();
    for migration in meridian_config::migrations::MIGRATIONS
        .iter()
        .filter(|m| m.version <= 34)
    {
        db.batch_execute(migration.sql).unwrap();
        db.execute(
            "INSERT INTO config_schema_migration (version, name, applied_at_ns) VALUES ($1, $2, 1)",
            &[&migration.version, &migration.name],
        )
        .unwrap();
    }
    db.batch_execute(
        "INSERT INTO config_user_group (user_group_id, name, directory_groups, logins)
         VALUES ('UG-1', 'Admins', '{admins}', '{ada}');
         INSERT INTO config_account_group (account_group_id, name, account_ids)
         VALUES ('AG-1', 'Growth', '{ACC-1,ACC-2}');",
    )
    .unwrap();

    let store = PostgresStore::connect(&url, 2).unwrap();
    store.migrate(&At(1_000)).unwrap();
    // The migration's backfill run again, directly (migrating again would
    // not run it): a group with a record is left as it is (review-core-3b F).
    let mut tx = db.transaction().unwrap();
    meridian_config::migrations::groups_held_when_records_began(&mut tx, 2_000).unwrap();
    tx.commit().unwrap();

    for (group, id, became) in [
        (
            GroupKind::User,
            "UG-1",
            "\"Admins\": directory groups admins; logins ada",
        ),
        (
            GroupKind::Account,
            "AG-1",
            "\"Growth\": accounts ACC-1, ACC-2",
        ),
        (
            GroupKind::Account,
            "all-accounts",
            "\"All accounts\": every account (built in)",
        ),
    ] {
        let records = store.group_changes(group, id).unwrap();
        assert_eq!(records.len(), 1, "{id}: {records:?}");
        let held = &records[0];
        assert_eq!(held.kind, GroupChangeKind::HeldWhenRecordsBegan, "{id}");
        assert_eq!(held.became, became);
        assert_eq!(held.was, "");
        assert_eq!(held.by, "", "{id}: who made it is not known");
        assert!(held.backfilled, "{id}");
        assert_eq!(held.at_ns, 1_000, "{id}: the migration's own time");
        assert_eq!(held.valid_at_ns, None, "{id}: a group's row holds no date");
        assert_eq!(held.note, HELD_WHEN_RECORDS_BEGAN);
    }

    // A change since: recorded whole, from what the group held.
    let ada = Author {
        by: "local|ada".into(),
        ..Author::default()
    };
    store
        .put_user_group(
            &UserGroup {
                user_group_id: "UG-1".into(),
                name: "Admins".into(),
                directory_groups: vec!["admins".into()],
                logins: vec![],
            },
            &ada,
            3_000,
        )
        .unwrap();
    let records = store.group_changes(GroupKind::User, "UG-1").unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[1].kind, GroupChangeKind::Changed);
    assert_eq!(records[1].was, records[0].became);
    assert_eq!(
        records[1].became,
        "\"Admins\": directory groups admins; logins none"
    );
    assert!(!records[1].backfilled);
}

/// Review-core-3 1 (decisions/031): the release before keeps serving while
/// migration 35 runs, and its changes write no record. A group it changed is
/// given a record saying so before the next change is recorded, and one it
/// defined is given one saying it was defined by an earlier release, at
/// start or at its next change; each record's `was` is the one before's
/// `became`.
#[test]
fn a_change_the_release_before_made_while_upgrading_keeps_the_chain_whole() {
    use meridian_config::groups::{
        GroupChangeKind, GroupKind, CHANGED_BY_AN_EARLIER_RELEASE, DEFINED_BY_AN_EARLIER_RELEASE,
    };
    let (schema, store) = store_at("earlier_release");
    let ada = Author {
        by: "local|ada".into(),
        ..Author::default()
    };
    let mut group = user_group("UG-1", "ada");
    store.put_user_group(&group, &ada, 10).unwrap();
    // The release before, as v15 writes: the row replaced, no record.
    let mut raw = postgres::Client::connect(&schema, postgres::NoTls).unwrap();
    raw.batch_execute(
        "UPDATE config_user_group SET logins = '{ada,bea}' WHERE user_group_id = 'UG-1';
         INSERT INTO config_user_group (user_group_id, name, directory_groups, logins)
         VALUES ('UG-2', 'Ops', '{ops}', '{cy}'), ('UG-3', 'Risk', '{risk}', '{dee}');
         INSERT INTO config_account_group (account_group_id, name, account_ids)
         VALUES ('AG-9', 'Old', '{ACC-9}');",
    )
    .unwrap();

    group.logins = vec!["grace".into()];
    store.put_user_group(&group, &ada, 20).unwrap();
    let records = store.group_changes(GroupKind::User, "UG-1").unwrap();
    let seen: Vec<_> = records
        .iter()
        .map(|r| (r.kind, r.by.as_str(), r.backfilled, r.valid_at_ns))
        .collect();
    assert_eq!(
        seen,
        [
            (GroupChangeKind::Defined, "local|ada", false, Some(10)),
            (GroupChangeKind::ChangedByAnEarlierRelease, "", true, None),
            (GroupChangeKind::Changed, "local|ada", false, Some(20)),
        ]
    );
    assert_eq!(records[1].note, CHANGED_BY_AN_EARLIER_RELEASE);
    assert_eq!(
        records[1].at_ns, 20,
        "recorded when found, never back-dated"
    );
    assert_eq!(
        records[1].became,
        "\"UG-1\": directory groups desk; logins ada, bea"
    );
    for pair in records.windows(2) {
        assert_eq!(pair[1].was, pair[0].became, "the chain holds");
    }

    // One the release before defined: its gap record first, defined by an
    // earlier release (kind 4, its `was` empty; review-core-3b D). Kind 3 is
    // the migration's own run only.
    let mut ops = UserGroup {
        user_group_id: "UG-2".into(),
        name: "Ops".into(),
        directory_groups: vec!["ops".into()],
        logins: vec![],
    };
    store.put_user_group(&ops, &ada, 30).unwrap();
    ops.logins.push("eve".into());
    store.put_user_group(&ops, &ada, 40).unwrap();
    let records = store.group_changes(GroupKind::User, "UG-2").unwrap();
    assert_eq!(
        records.iter().map(|r| r.kind).collect::<Vec<_>>(),
        [
            GroupChangeKind::ChangedByAnEarlierRelease,
            GroupChangeKind::Changed,
            GroupChangeKind::Changed
        ]
    );
    assert_eq!(records[0].note, DEFINED_BY_AN_EARLIER_RELEASE);
    assert_eq!(records[0].was, "");
    assert_eq!(
        records[0].became,
        "\"Ops\": directory groups ops; logins cy"
    );
    for pair in records.windows(2) {
        assert_eq!(pair[1].was, pair[0].became, "the chain holds");
    }

    // At start, each one with no record at all, once: run twice, directly.
    store.backfill_group_records(50).unwrap();
    store.backfill_group_records(60).unwrap();
    for (kind, id) in [(GroupKind::User, "UG-3"), (GroupKind::Account, "AG-9")] {
        let records = store.group_changes(kind, id).unwrap();
        assert_eq!(records.len(), 1, "{id}: {records:?}");
        assert_eq!(records[0].kind, GroupChangeKind::ChangedByAnEarlierRelease);
        assert_eq!(records[0].was, "", "{id}");
        assert_eq!(records[0].note, DEFINED_BY_AN_EARLIER_RELEASE);
        assert_eq!(records[0].at_ns, 50);
    }
    assert_eq!(
        store.group_changes(GroupKind::User, "UG-1").unwrap().len(),
        3,
        "a group with records is left as it is"
    );
}

/// Review-core-3 6: two puts of one new group ID at once record it defined
/// once and changed once, never defined twice. Deterministic
/// (review-core-3b F): the first put is held open after it inserted the
/// group, until the second waits on it.
#[test]
fn two_puts_of_one_new_group_at_once_record_it_defined_once() {
    use meridian_config::groups::{GroupChangeKind, GroupKind};
    let (schema, store) = store_at("new_group_race");
    let store = Arc::new(store);
    let mut raw = postgres::Client::connect(&schema, postgres::NoTls).unwrap();
    let mut watch = postgres::Client::connect(&schema, postgres::NoTls).unwrap();
    // The pid each waiter waits on: `waits_on(pid)` is the one blocked by it.
    let mut waits_on = |blocker: i32| -> i32 {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            if let Some(row) = watch
                .query_opt(
                    "SELECT pid FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))",
                    &[&blocker],
                )
                .unwrap()
            {
                return row.get(0);
            }
            assert!(
                std::time::Instant::now() < deadline,
                "nothing waited on {blocker}"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    };
    let put = |login: &'static str| {
        let store = Arc::clone(&store);
        std::thread::spawn(move || {
            store
                .put_user_group(&user_group("UG-1", login), &Author::default(), 1)
                .unwrap();
        })
    };
    // The first put inserts the group, then waits to write its record:
    // held open, its insert not yet committed.
    let mut gate = raw.transaction().unwrap();
    gate.batch_execute("LOCK TABLE config_group_change IN SHARE MODE")
        .unwrap();
    let gate_pid: i32 = gate
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0);
    let first = put("ada");
    let first_pid = waits_on(gate_pid);
    // The second meets the first's insert, and waits on it.
    let second = put("bea");
    waits_on(first_pid);
    gate.rollback().unwrap();
    first.join().unwrap();
    second.join().unwrap();
    let kinds: Vec<_> = store
        .group_changes(GroupKind::User, "UG-1")
        .unwrap()
        .iter()
        .map(|r| r.kind)
        .collect();
    assert_eq!(kinds, [GroupChangeKind::Defined, GroupChangeKind::Changed]);
}

/// Review-core-3b B (decisions/031): a group the release before changed as
/// the upgrade ran, and nobody changed again, is found at start: compared
/// with its latest record, it is given one saying it was changed by an
/// earlier release, once.
#[test]
fn a_group_the_release_before_changed_and_nobody_changed_again_is_found_at_start() {
    use meridian_config::groups::{GroupChangeKind, GroupKind, CHANGED_BY_AN_EARLIER_RELEASE};
    let (schema, store) = store_at("found_at_start");
    let ada = Author {
        by: "local|ada".into(),
        ..Author::default()
    };
    store
        .put_user_group(&user_group("UG-1", "ada"), &ada, 10)
        .unwrap();
    store
        .put_account_group(
            &AccountGroup {
                account_group_id: "AG-1".into(),
                name: "Growth".into(),
                account_ids: vec!["ACC-1".into()],
                built_in: false,
            },
            &ada,
            10,
        )
        .unwrap();
    postgres::Client::connect(&schema, postgres::NoTls)
        .unwrap()
        .batch_execute(
            "UPDATE config_user_group SET logins = '{ada,bea}' WHERE user_group_id = 'UG-1';
             UPDATE config_account_group SET account_ids = '{ACC-1,ACC-2}'
              WHERE account_group_id = 'AG-1';",
        )
        .unwrap();
    store.backfill_group_records(50).unwrap();
    store.backfill_group_records(60).unwrap();
    for (kind, id, became) in [
        (
            GroupKind::User,
            "UG-1",
            "\"UG-1\": directory groups desk; logins ada, bea",
        ),
        (
            GroupKind::Account,
            "AG-1",
            "\"Growth\": accounts ACC-1, ACC-2",
        ),
    ] {
        let records = store.group_changes(kind, id).unwrap();
        let seen: Vec<_> = records
            .iter()
            .map(|r| (r.kind, r.by.as_str(), r.backfilled, r.at_ns, r.valid_at_ns))
            .collect();
        assert_eq!(
            seen,
            [
                (GroupChangeKind::Defined, "local|ada", false, 10, Some(10)),
                (
                    GroupChangeKind::ChangedByAnEarlierRelease,
                    "",
                    true,
                    50,
                    None
                ),
            ],
            "{id}"
        );
        assert_eq!(records[1].note, CHANGED_BY_AN_EARLIER_RELEASE);
        assert_eq!(records[1].was, records[0].became, "{id}: the chain holds");
        assert_eq!(records[1].became, became);
    }
    assert_eq!(
        store
            .group_changes(GroupKind::Account, "all-accounts")
            .unwrap()
            .len(),
        1,
        "a group as its records say is left as it is"
    );
}

/// Review-core-3 8: on a store whose change log was installed by the release
/// before, migration 35's backfilled records are written as it runs, before
/// the log is installed again over the new table. Each is in the log, so a
/// follower reading on from its place has them.
#[test]
fn a_migrations_backfilled_records_are_in_the_change_log() {
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let name = format!("config_backfill_logged_{seq}_{}", unique());
    let url = Scratch::schema(&base_url(), &name);
    let mut db = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    db.batch_execute(meridian_config::migrations::HISTORY)
        .unwrap();
    for migration in meridian_config::migrations::MIGRATIONS
        .iter()
        .filter(|m| m.version <= 34)
    {
        db.batch_execute(migration.sql).unwrap();
        db.execute(
            "INSERT INTO config_schema_migration (version, name, applied_at_ns) VALUES ($1, $2, 1)",
            &[&migration.version, &migration.name],
        )
        .unwrap();
    }
    // The release before installed its log, then kept a group in it.
    meridian_config::postgres::CHANGES.install(&mut db).unwrap();
    db.batch_execute(
        "INSERT INTO config_user_group (user_group_id, name, directory_groups, logins)
         VALUES ('UG-1', 'Admins', '{admins}', '{ada}')",
    )
    .unwrap();
    let before = meridian_config::postgres::CHANGES
        .snapshot(&mut db)
        .unwrap();

    let store = PostgresStore::connect(&url, 2).unwrap();
    store.migrate(&At(1_000)).unwrap();
    // A replay of the log from where the release before stood equals the
    // tables after migrating (review-core-3b E).
    meridian_config::postgres::CHANGES
        .check_follows(&mut db, &before)
        .unwrap();
    let recorded: i64 = db
        .query_one("SELECT count(*) FROM config_group_change", &[])
        .unwrap()
        .get(0);
    assert!(recorded >= 2, "UG-1 and All accounts: {recorded}");
    let logged: i64 = db
        .query_one(
            "SELECT count(*) FROM config_change WHERE kind = 'config_group_change.insert'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(logged, recorded, "every backfilled record is in the log");
}

#[path = "postgres/access_changed.rs"]
mod access_changed;
#[path = "postgres/account.rs"]
mod account;
#[path = "postgres/answered.rs"]
mod answered;
#[path = "postgres/assignment.rs"]
mod assignment;
#[path = "postgres/conformance.rs"]
mod conformance;
#[path = "postgres/lost_account_move.rs"]
mod lost_account_move;
#[path = "postgres/lost_change.rs"]
mod lost_change;
#[path = "postgres/read_only.rs"]
mod read_only;
#[path = "postgres/timed_change.rs"]
mod timed_change;

#[path = "postgres/install_jobs.rs"]
mod install_jobs;

#[path = "postgres/identity.rs"]
mod identity;

#[path = "postgres/closed_sequence.rs"]
mod closed_sequence;
#[path = "postgres/item_tokens.rs"]
mod item_tokens;
#[path = "postgres/last_switch.rs"]
mod last_switch;
#[path = "postgres/owner_map.rs"]
mod owner_map;
#[path = "postgres/owner_map_scope.rs"]
mod owner_map_scope;
#[path = "postgres/ownership.rs"]
mod ownership;
#[path = "postgres/raise.rs"]
mod raise;
#[path = "postgres/seats.rs"]
mod seats;
#[path = "postgres/split.rs"]
mod split;
