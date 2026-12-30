//! What a plugin may see of the owner map, read by the map's own queries of
//! the configuration, against the same rules over the whole configuration.

use super::owner_map::{mapped, plugin};
use super::*;
use meridian_config::owner_map::answered;
use meridian_config::shared::Shared;
use meridian_domain::v1::{DatasetEntitlement, ReadOwnerMapRequest};
use meridian_pb::v1::{Catalogue, ConnectivityLink, DatasetDeclaration, VenueAccountMapping};
use std::collections::BTreeSet;

fn catalogue(keys: &[&str]) -> Catalogue {
    Catalogue {
        datasets: keys
            .iter()
            .map(|key| DatasetDeclaration {
                key: (*key).into(),
                ..Default::default()
            })
            .collect(),
    }
}

fn author() -> Author {
    Author {
        by: "local|ada".into(),
        ..Default::default()
    }
}

/// A deployment with each way a dataset is a plugin's and each way an
/// account is.
fn deployment(store: &PostgresStore) {
    for (instance, roles) in [
        ("reported-1", vec!["data"]),
        ("stopped-1", vec!["data"]),
        ("signal-1", vec!["signal"]),
        ("oms-1", vec!["oms", "signal"]),
        ("portfolio-1", vec!["portfolio"]),
        ("custody-1", vec!["custody"]),
        ("fix-1", vec!["connectivity"]),
        ("unlinked-1", vec!["connectivity"]),
        ("withdrawn-1", vec!["connectivity"]),
        ("moved-1", vec!["connectivity"]),
    ] {
        store
            .record_plugin(&KnownPlugin {
                plugin_instance_id: instance.into(),
                roles: roles.into_iter().map(String::from).collect(),
                last_reported_at_ns: 0,
            })
            .unwrap();
    }
    // Datasets: a reported catalogue, a launched version's, whose sidecar
    // has not reported, and a stopped launch's.
    for instance in ["reported-1", "stopped-1"] {
        store
            .record_catalogue(instance, &catalogue(&["daily", "minute"]), 0)
            .unwrap();
    }
    let mut feed = version("feed", "1.0.0");
    feed.metadata
        .as_mut()
        .and_then(|held| held.declaration.as_mut())
        .unwrap()
        .catalogue = Some(catalogue(&["daily", "a:b"]));
    assert!(store.record_plugin_version(&feed).unwrap());
    for instance in ["launched-1", "stopped-1", "relaunched-1"] {
        let feeding = PluginLaunch {
            name: "feed".into(),
            version: "1.0.0".into(),
            roles: vec!["data".into(), "oms".into()],
            ..launch(instance)
        };
        assert!(store.begin_launch(&feeding, "").unwrap());
    }
    let stopped = |instance: &str| {
        let ending = Ending {
            prepared_call_id: Default::default(),
            state: PluginLaunchState::Stopped,
            by: "local|ada".into(),
            delegation: String::new(),
            client: String::new(),
            note: String::new(),
            at_ns: 3,
            failure: String::new(),
        };
        store.end_launch(instance, &ending).unwrap().unwrap();
    };
    stopped("stopped-1");
    // Launched again, at a version of another catalogue and with fewer
    // roles: the first launch says nothing of it any more.
    stopped("relaunched-1");
    let mut next = version("feed", "2.0.0");
    next.metadata
        .as_mut()
        .and_then(|held| held.declaration.as_mut())
        .unwrap()
        .catalogue = Some(catalogue(&["hourly"]));
    assert!(store.record_plugin_version(&next).unwrap());
    let again = PluginLaunch {
        name: "feed".into(),
        version: "2.0.0".into(),
        roles: vec!["data".into()],
        ..launch("relaunched-1")
    };
    assert!(store.begin_launch(&again, "").unwrap());
    for (dataset, instance, allowed) in [
        ("reported-1:daily", "signal-1", true),
        ("reported-1:minute", "signal-1", true),
        ("reported-1:minute", "signal-1", false),
        ("launched-1:daily", "signal-1", false),
        ("launched-1:daily", "signal-1", true),
        ("launched-1:a:b", "oms-1", true),
        ("launched-1:none", "oms-1", true),
        ("stopped-1:daily", "oms-1", true),
        ("relaunched-1:daily", "oms-1", true),
        ("relaunched-1:hourly", "oms-1", true),
    ] {
        store
            .set_dataset_entitlement(&DatasetEntitlement {
                dataset: dataset.into(),
                instance_id: instance.into(),
                allowed,
                ..Default::default()
            })
            .unwrap();
    }
    // Accounts: by a listed group, by All accounts, by a link, and by the
    // `ems`'s mapping on a connectivity plugin.
    for (account, state) in [
        ("ACC-1", AccountState::Open),
        ("ACC-2", AccountState::Closed),
        ("ACC-3", AccountState::Open),
        ("ACC-4", AccountState::Open),
    ] {
        store
            .put_account(&AccountRecord {
                account_id: account.into(),
                name: account.into(),
                state: state as i32,
                ..Default::default()
            })
            .unwrap();
    }
    store
        .put_user_group(&user_group("UG-1", "ada"), &author(), 1)
        .unwrap();
    let listed = AccountGroup {
        account_group_id: "AG-1".into(),
        name: "Two of them, and one no account".into(),
        account_ids: vec!["ACC-1".into(), "ACC-2".into(), "ACC-ABSENT".into()],
        built_in: false,
    };
    store.put_account_group(&listed, &author(), 1).unwrap();
    let entry = |instance: &str, level: AccessLevel, role: &str| AccessEntry {
        plugin_instance_id: instance.into(),
        level: level as i32,
        role: role.into(),
    };
    for (id, account_group, entries) in [
        (
            "1",
            "AG-1",
            vec![
                entry("oms-1", AccessLevel::Read, "oms"),
                entry("signal-1", AccessLevel::Read, "signal"),
                // An administrator's entry, one of a role not held, and a
                // connectivity role's: no account by any of them.
                entry("custody-1", AccessLevel::Admin, "custody"),
                entry("portfolio-1", AccessLevel::Write, "oms"),
                entry("fix-1", AccessLevel::Write, "connectivity"),
                // Launched, and no sidecar of it has reported its roles: an
                // entry on it is read as written.
                entry("launched-1", AccessLevel::Write, "oms"),
            ],
        ),
        (
            "2",
            meridian_access::ALL_ACCOUNTS,
            vec![entry("portfolio-1", AccessLevel::Write, "portfolio")],
        ),
    ] {
        let access = AccessGroup {
            access_group_id: format!("AX-{id}"),
            name: format!("Access {id}"),
            entries,
            built_in: false,
        };
        store.put_access_group(&access, &author(), 1).unwrap();
        let permission = Permission {
            permission_id: format!("PRM-{id}"),
            user_group_id: "UG-1".into(),
            account_group_id: account_group.into(),
            access_group_id: access.access_group_id,
        };
        store.add_permission(&permission, &author(), 1).unwrap();
    }
    store
        .put_link(&ExternalAccountLink {
            plugin_instance_id: "oms-1".into(),
            external_account_id: "st-1".into(),
            account_id: "ACC-3".into(),
        })
        .unwrap();
    // A plugin's link, whether it stands, and the mappings on it: its
    // `ems`'s, one where no `ems` is linked, one on a link withdrawn that
    // still names its `ems`, and one a previous `ems` left beside the
    // present one's.
    for (connectivity, available, ems, mappings) in [
        ("fix-1", true, "ems-1", vec![("ems-1", "ACC-2")]),
        ("unlinked-1", true, "", vec![("ems-1", "ACC-1")]),
        ("withdrawn-1", false, "ems-1", vec![("ems-1", "ACC-1")]),
        (
            "moved-1",
            true,
            "ems-2",
            vec![("ems-1", "ACC-1"), ("ems-2", "ACC-4")],
        ),
    ] {
        store
            .set_connectivity_link(
                &ConnectivityLink {
                    connectivity_instance_id: connectivity.into(),
                    available,
                    ems_instance_id: ems.into(),
                    ..Default::default()
                },
                &author(),
                1,
            )
            .unwrap();
        for (mapped_by, account) in mappings {
            let mapping = VenueAccountMapping {
                connectivity_instance_id: connectivity.into(),
                venue_account_code: format!("CODE-{account}"),
                account_id: account.into(),
            };
            store
                .map_venue_account(mapped_by, None, Some(&mapping), &author(), 1)
                .unwrap();
        }
    }
}

/// Every dataset and account of a deployment asked by every plugin of it:
/// each is answered where the rules over the whole configuration say it is
/// the plugin's, and refused everywhere else.
#[test]
fn a_scope_read_with_the_map_is_the_one_the_whole_configuration_says() {
    let (url, store, _record) = mapped("map_parity");
    deployment(&store);
    let whole = store.snapshot().unwrap();
    // As the conductor serves it.
    let store = Shared::new(Arc::new(PostgresStore::connect(&url, 2).unwrap()));
    let declared = meridian_config::data::datasets(&whole);
    let mut asked: BTreeSet<String> = declared.iter().map(|held| held.dataset.clone()).collect();
    asked.extend(whole.entitlements.iter().map(|held| held.dataset.clone()));
    let mut seen = (Vec::new(), Vec::new());
    for instance in [
        "reported-1",
        "stopped-1",
        "launched-1",
        "signal-1",
        "oms-1",
        "portfolio-1",
        "custody-1",
        "fix-1",
        "unlinked-1",
        "relaunched-1",
        "withdrawn-1",
        "moved-1",
    ] {
        let answers = |request: ReadOwnerMapRequest| {
            let said = answered(&store, &plugin(instance), &request, 1024 * 1024);
            if let Err(refused) = &said {
                assert!(refused.contains("permission-denied"), "{refused}");
            }
            said.is_ok()
        };
        for dataset in &asked {
            let its = declared.iter().any(|held| {
                &held.dataset == dataset
                    && (held.instance_id == instance
                        || whole.entitlements.iter().any(|entitled| {
                            entitled.allowed
                                && entitled.instance_id == instance
                                && &entitled.dataset == dataset
                        }))
            });
            let request = ReadOwnerMapRequest {
                store: "lake".into(),
                item: dataset.clone(),
                ..Default::default()
            };
            assert_eq!(answers(request), its, "{instance} {dataset}");
            if its {
                seen.0.push(format!("{instance} {dataset}"));
            }
        }
        let mut read = meridian_access::plugin_scope(&whole.records, &whole.links, instance).read;
        read.extend(meridian_config::connectivity::told(&whole, instance).mapped_accounts);
        let asks_the_book = answers(ReadOwnerMapRequest {
            store: "bor".into(),
            ..Default::default()
        });
        for account in ["ACC-1", "ACC-2", "ACC-3", "ACC-4", "ACC-ABSENT"] {
            let its = asks_the_book && read.contains(account);
            let request = ReadOwnerMapRequest {
                store: "bor".into(),
                account_id: account.into(),
                ..Default::default()
            };
            assert_eq!(answers(request), its, "{instance} {account}");
            if its {
                seen.1.push(format!("{instance} {account}"));
            }
        }
    }
    // Each way reached, so that two empty scopes do not agree for nothing.
    seen.0.sort();
    seen.1.sort();
    assert_eq!(
        seen.0,
        [
            "launched-1 launched-1:a:b",
            "launched-1 launched-1:daily",
            "oms-1 launched-1:a:b",
            "oms-1 relaunched-1:hourly",
            "relaunched-1 relaunched-1:hourly",
            "reported-1 reported-1:daily",
            "reported-1 reported-1:minute",
            "signal-1 launched-1:daily",
            "signal-1 reported-1:daily",
        ]
    );
    assert_eq!(
        seen.1,
        [
            "fix-1 ACC-2",
            "launched-1 ACC-1",
            "launched-1 ACC-2",
            "moved-1 ACC-4",
            "oms-1 ACC-1",
            "oms-1 ACC-2",
            "oms-1 ACC-3",
            "portfolio-1 ACC-1",
            "portfolio-1 ACC-2",
            "portfolio-1 ACC-3",
            "portfolio-1 ACC-4",
        ]
    );
}
