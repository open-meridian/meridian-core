use super::*;
use crate::store::KnownPlugin;
use crate::MemoryStore;
use meridian_bus::sender::Sender;
use meridian_domain::v1::DatasetEntitlement;
use meridian_pb::v1::{Catalogue, DatasetDeclaration};

/// The broker's largest message by default.
const MIB: usize = 1024 * 1024;

fn component(name: &str) -> Verified {
    Verified::Sender(Sender {
        name: name.into(),
        class: Class::Component,
    })
}

fn plugin(name: &str) -> Verified {
    Verified::Sender(Sender {
        name: name.into(),
        class: Class::Plugin,
    })
}

/// A deployment of three plugins: `feed-1` declares two datasets, `signal-1`
/// is entitled to one of them, and `oms-1` holds a role that asks the book.
fn deployment() -> MemoryStore {
    let store = MemoryStore::new();
    for (instance, role) in [("feed-1", "data"), ("signal-1", "signal"), ("oms-1", "oms")] {
        store
            .record_plugin(&KnownPlugin {
                plugin_instance_id: instance.into(),
                roles: vec![role.into()],
                last_reported_at_ns: 0,
            })
            .unwrap();
    }
    let declared = |key: &str| DatasetDeclaration {
        key: key.into(),
        ..Default::default()
    };
    store
        .record_catalogue(
            "feed-1",
            &Catalogue {
                datasets: vec![declared("daily"), declared("minute")],
            },
            0,
        )
        .unwrap();
    for (dataset, allowed) in [("feed-1:daily", true), ("feed-1:minute", false)] {
        store
            .set_dataset_entitlement(&DatasetEntitlement {
                dataset: dataset.into(),
                instance_id: "signal-1".into(),
                allowed,
                ..Default::default()
            })
            .unwrap();
    }
    store
}

fn one(store: &str, item: &str, account: &str) -> ReadOwnerMapRequest {
    ReadOwnerMapRequest {
        store: store.into(),
        item: item.into(),
        account_id: account.into(),
        ..Default::default()
    }
}

/// What the record would be asked for `request`, or the refusal.
fn put(store: &MemoryStore, who: &str, request: &ReadOwnerMapRequest) -> Result<Asked, String> {
    asked(
        request,
        scope(&store.snapshot().unwrap(), &plugin(who))?,
        MIB,
    )
}

/// M5 5.1: "the read is limited to what the sender may see". A dataset a
/// plugin is not entitled to is refused, a range of it too, and refused
/// alike where there is no such dataset.
#[test]
fn a_sidecar_is_refused_a_dataset_it_is_not_entitled_to() {
    let store = deployment();
    for item in ["feed-1:minute", "feed-1:minute/0000-7fff", "feed-1:absent"] {
        let refused = put(&store, "signal-1", &one("lake", item, "")).unwrap_err();
        assert_eq!(refused, denied("that dataset is not this sender's to read"));
    }
    for item in ["feed-1:daily", "feed-1:daily/0000-7fff", "control"] {
        let asked = put(&store, "signal-1", &one("lake", item, "")).unwrap();
        assert_eq!(asked.alone, Some(Alone::Item(item.into())));
    }
}

/// A listing asks the record for the stores the sender's roles name and the
/// datasets it reads or declares, and nothing else.
#[test]
fn a_listing_is_asked_for_its_senders_stores_and_datasets_alone() {
    let store = deployment();
    let listing = ReadOwnerMapRequest {
        after_map_position: 7,
        ..Default::default()
    };
    let held = |who| {
        let asked = put(&store, who, &listing).unwrap();
        assert_eq!(asked.after, 7);
        (asked.stores, asked.datasets.unwrap())
    };
    let named = |names: &[&str]| {
        names
            .iter()
            .map(|name| name.to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        held("signal-1"),
        (
            named(&["lake"]),
            named(&["control", "feed-1:daily", "kept-state"])
        )
    );
    assert_eq!(
        held("feed-1"),
        (
            named(&["lake"]),
            named(&["control", "feed-1:daily", "feed-1:minute", "kept-state"])
        )
    );
    assert_eq!(
        held("oms-1"),
        (named(&["bor", "lake"]), named(&["control", "kept-state"]))
    );
}

/// The CTO's ruling of 2026-12-23: a component sees the stores its request
/// rows name it a sender to, every dataset of the lake, and an account by
/// lookup alone; a store none of its rows names is refused. The conductor's
/// own tail sees the whole.
#[test]
fn a_component_sees_the_stores_its_request_rows_name() {
    let store = deployment();
    let listing = one("", "", "");
    let held = |sender: &Verified| {
        let whole = asked(
            &listing,
            scope(&store.snapshot().unwrap(), sender).unwrap(),
            MIB,
        )
        .unwrap();
        assert_eq!((whole.datasets, whole.alone), (None, None));
        whole.stores
    };
    assert_eq!(held(&component("analytics")), ["lake"]);
    assert_eq!(held(&component("dashboard")), ["bor", "lake"]);
    assert_eq!(held(&component("dashboard-1")), ["bor", "lake"]);
    assert_eq!(held(&Verified::Here), ["bor", "lake"]);

    let ask = |who: &str, request| {
        asked(
            &request,
            scope(&store.snapshot().unwrap(), &component(who))?,
            MIB,
        )
    };
    let refused = ask("analytics", one("bor", "P0", "")).unwrap_err();
    assert!(refused.contains("permission-denied"), "{refused}");
    let refused = ask("analytics", one("bor", "", "ACC-1")).unwrap_err();
    assert!(refused.contains("permission-denied"), "{refused}");
    ask("analytics", one("lake", "feed-1:minute", "")).unwrap();
    let looked_up = ask("dashboard", one("bor", "", "ACC-1")).unwrap();
    assert_eq!(looked_up.alone, Some(Alone::Account("ACC-1".into())));
}

/// A store the sender's roles name no request of, a sender this deployment
/// does not know, and one the broker does not name, are refused.
#[test]
fn what_no_role_of_the_sender_names_is_refused() {
    let store = deployment();
    for refused in [
        put(&store, "signal-1", &one("bor", "P0", "")),
        put(&store, "signal-1", &one("bor", "", "")),
        put(&store, "oms-1", &one("street", "", "")),
        put(&store, "stranger-1", &one("", "", "")),
    ] {
        let refused = refused.unwrap_err();
        assert!(refused.contains("permission-denied"), "{refused}");
    }
    let unnamed = scope(&store.snapshot().unwrap(), &Verified::Unnamed).unwrap_err();
    assert!(unnamed.contains("permission-denied"), "{unnamed}");
}

/// A sender that asks no routed request may see no store: refused, never an
/// empty map, which reads as "nothing is owned".
#[test]
fn a_sender_of_no_routed_store_is_refused_and_never_answered_an_empty_map() {
    let store = deployment();
    let refused = answered(&store, &component("lake"), &one("", "", ""), MIB).unwrap_err();
    assert!(refused.contains("permission-denied"), "{refused}");
}

/// M5 5.1 (2026-12-21): an account is looked up inside the sender's scope.
/// One outside it is refused as one that does not exist is, before the
/// record is read.
#[test]
fn an_account_outside_the_scope_is_refused_before_the_record_is_read() {
    let store = deployment();
    for account in ["ACC-1", "ACC-ABSENT"] {
        let refused =
            answered(&store, &plugin("oms-1"), &one("bor", "", account), MIB).unwrap_err();
        assert_eq!(refused, denied("that account is not this sender's to read"));
    }
    let within = Scope {
        stores: BTreeSet::from([BOOK]),
        datasets: Some(BTreeSet::new()),
        accounts: Some(BTreeSet::from(["ACC-1".to_string()])),
    };
    let asked = asked(&one("bor", "", "ACC-1"), within, MIB).unwrap();
    assert_eq!(asked.alone, Some(Alone::Account("ACC-1".into())));
}

/// A lookup that does not say what it looks up is refused by its field.
#[test]
fn a_lookup_that_names_too_little_or_too_much_is_refused_by_its_field() {
    for (request, field) in [
        (one("", "P0", ""), "store"),
        (one("", "", "ACC-1"), "store"),
        (one("lake", "", "ACC-1"), "store"),
        (one("bor", "P0", "ACC-1"), "account_id"),
    ] {
        let store = deployment();
        let refused = answered(&store, &Verified::Here, &request, MIB).unwrap_err();
        assert_eq!(
            refused,
            invalid(field, refused.rsplit("] ").next().unwrap()),
            "{request:?}"
        );
    }
}

/// The record silent: UNAVAILABLE, to be asked again, with the reason, and
/// never an empty map. Asked over the bus, as its handler answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_record_is_unavailable_and_never_an_empty_map() {
    let bus = Arc::new(Bus::single(
        "conductor-1",
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    serve(&bus, Arc::new(deployment()));
    let answer = bus
        .call(
            READ_OWNER_MAP,
            "meridian.v1.ReadOwnerMapRequest",
            ReadOwnerMapRequest::default().encode_to_vec(),
            None,
            None,
        )
        .await;
    match answer {
        Err(meridian_bus::BusError::HandlerFailed { detail, .. }) => assert_eq!(
            detail,
            silent("the owner map was not read: this store keeps no ownership record")
        ),
        other => panic!("a silent record is never answered: {other:?}"),
    }
}

/// The subject names an entry's dataset, or its store where it is of no
/// dataset: a subscriber granted one hears of no other. A dataset whose ID
/// can't stand in a subject is told on none.
#[test]
fn a_change_is_told_on_a_subject_of_its_own_dataset_or_store() {
    let told = |store: &str, item: &str| {
        changed_subject(&OwnerMapEntry {
            store: store.into(),
            item: item.into(),
            ..Default::default()
        })
    };
    let on = |scope: &str| Some(format!("platform.config.{scope}.event.owner-map-changed"));
    assert_eq!(told("lake", "feed-1:daily/0000-7fff"), on("feed-1:daily"));
    assert_eq!(told("lake", "control"), on("lake"));
    assert_eq!(told("lake", "kept-state/0000-7fff"), on("lake"));
    assert_eq!(told("bor", "P0"), on("bor"));
    assert_eq!(told("lake", "feed-1:a.b"), None);
    assert_eq!(told("lake", "feed-1:*"), None);
}
