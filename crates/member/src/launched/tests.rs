use std::collections::BTreeMap;

use super::*;

fn deployment(instance: Option<&str>, roles: Option<&str>) -> serde_json::Value {
    let mut metadata = serde_json::json!({"labels": {}, "annotations": {}});
    if let Some(instance) = instance {
        metadata["labels"][INSTANCE_LABEL] = instance.into();
    }
    if let Some(roles) = roles {
        metadata["annotations"][ROLES_ANNOTATION] = roles.into();
    }
    serde_json::json!({ "metadata": metadata })
}

#[test]
fn a_launched_plugin_is_its_instance_and_the_roles_it_was_approved_with() {
    let list = serde_json::json!({"items": [
        deployment(Some("snaptrade-2"), Some("custody, reporting")),
        deployment(Some("reference-1"), None),
        deployment(None, Some("custody")),
        deployment(Some("Not.A.Name"), Some("custody")),
        deployment(Some("snaptrade-2"), Some("custody")),
    ]});
    assert_eq!(
        from_deployments(&list),
        vec![
            Launched {
                instance_id: "reference-1".into(),
                roles: vec![],
                datasets: vec![],
                declared: vec![],
            },
            Launched {
                instance_id: "snaptrade-2".into(),
                roles: vec!["custody".into(), "reporting".into()],
                datasets: vec![],
                declared: vec![],
            },
        ],
        "sorted, one per instance, and nothing that does not name one"
    );
}

fn plugin(instance: &str) -> Launched {
    Launched {
        instance_id: instance.into(),
        roles: vec![],
        datasets: vec![],
        declared: vec![],
    }
}

/// The names reserved where the process is told no release.
fn no_release(chart: &[Instance]) -> Reserved<'static> {
    Reserved::of(meridian_grants::Contract::embedded(), chart, None)
}

#[test]
fn a_plugin_that_appears_is_given_a_credential_and_one_that_is_held_is_kept() {
    let held = BTreeMap::from([
        (password_key("kept-1"), "Held".to_string()),
        (
            url_key("kept-1"),
            "nats://kept-1:Held@broker:4222".to_string(),
        ),
    ]);
    let minted = reconcile(
        &[plugin("kept-1"), plugin("new-1")],
        &no_release(&[]),
        &held,
        "broker:4222",
        || "Minted".into(),
    );
    assert_eq!(
        minted.passwords["kept-1"], "Held",
        "reused, not minted again"
    );
    assert_eq!(minted.passwords["new-1"], "Minted");
    assert_eq!(
        minted.changes,
        BTreeMap::from([
            (password_key("new-1"), Some("Minted".into())),
            (
                url_key("new-1"),
                Some("nats://new-1:Minted@broker:4222".into())
            ),
        ]),
        "nothing for the plugin that already had one"
    );
}

#[test]
fn a_plugin_that_has_gone_is_taken_out_whole() {
    let held = BTreeMap::from([
        (password_key("gone-1"), "P".to_string()),
        (url_key("gone-1"), "nats://gone-1:P@broker:4222".to_string()),
        (password_key("stays-1"), "Q".to_string()),
        (
            url_key("stays-1"),
            "nats://stays-1:Q@broker:4222".to_string(),
        ),
    ]);
    let reconciled = reconcile(
        &[plugin("stays-1")],
        &no_release(&[]),
        &held,
        "broker:4222",
        || unreachable!(),
    );
    assert_eq!(
        reconciled.changes,
        BTreeMap::from([(password_key("gone-1"), None), (url_key("gone-1"), None)])
    );
}

#[test]
fn a_connection_string_that_does_not_match_its_password_is_written_again() {
    // The broker's address moved, or the string was lost: the password stays.
    let held = BTreeMap::from([(password_key("p-1"), "P".to_string())]);
    let reconciled = reconcile(
        &[plugin("p-1")],
        &no_release(&[]),
        &held,
        "broker:4222",
        || unreachable!(),
    );
    assert_eq!(
        reconciled.changes,
        BTreeMap::from([(url_key("p-1"), Some("nats://p-1:P@broker:4222".into()))])
    );
}

#[test]
fn a_minted_password_starts_with_a_letter_and_is_never_the_same_twice() {
    for _ in 0..200 {
        let password = mint();
        assert_eq!(password.len(), 32);
        assert!(password.as_bytes()[0].is_ascii_alphabetic(), "{password}");
        assert!(password.bytes().all(|b| b.is_ascii_alphanumeric()));
    }
    assert_ne!(mint(), mint());
}

#[test]
fn a_launched_plugin_is_admitted_by_a_hash_and_its_roles_topics() {
    let contract = meridian_grants::Contract::embedded();
    let launched = [
        Launched {
            instance_id: "snaptrade-2".into(),
            roles: vec!["custody".into()],
            datasets: vec![],
            declared: vec![],
        },
        Launched {
            instance_id: "odd-1".into(),
            roles: vec!["not-a-role".into()],
            datasets: vec![],
            declared: vec![],
        },
        Launched {
            instance_id: "custody-test-1".into(),
            roles: vec![],
            datasets: vec![],
            declared: vec![],
        },
        Launched {
            instance_id: "waiting-1".into(),
            roles: vec![],
            datasets: vec![],
            declared: vec![],
        },
    ];
    let hashes = BTreeMap::from([
        ("snaptrade-2".to_string(), "$2b$12$abc".to_string()),
        ("odd-1".to_string(), "$2b$12$def".to_string()),
        ("custody-test-1".to_string(), "$2b$12$ghi".to_string()),
    ]);
    let chart = [Instance::plugin("custody-test-1", &["custody"])];
    let (written, left_out) = configuration(
        "",
        contract,
        &chart,
        &no_release(&chart),
        &launched,
        &hashes,
    )
    .unwrap();

    let line = written
        .lines()
        .find(|line| line.contains("user: snaptrade-2,"))
        .expect("admitted");
    assert!(line.contains("password: \"$2b$12$abc\""), "{line}");
    assert!(
        line.contains("platform.custody.snaptrade-2.event.sync-status-reported"),
        "speaking only as itself: {line}"
    );
    assert!(
        !written.contains("$2b$12$abc\n"),
        "the hash is quoted, not read as a variable"
    );
    assert_eq!(left_out.len(), 3, "{left_out:?}");
    assert!(left_out.iter().any(|why| why.contains("odd-1")));
    assert!(left_out
        .iter()
        .any(|why| why.contains("custody-test-1 is already")));
    assert!(left_out
        .iter()
        .any(|why| why.contains("waiting-1 has no credential")));
    assert_eq!(
        written.matches("user: custody-test-1,").count(),
        1,
        "the chart's instance keeps its own credential"
    );
}

/// A plugin launched after install is answered on its inboxes as a chart's
/// is: the login 32.0's stores share publishes on a data plugin's, whose
/// writes an old lake takes from the stream, on no other's, and hears none.
#[test]
fn the_kept_login_answers_a_launched_data_plugin_alone_on_its_inboxes() {
    let contract = meridian_grants::Contract::embedded();
    let launched = [
        Launched {
            instance_id: "kraken-2".into(),
            roles: vec!["data".into()],
            datasets: vec![],
            declared: vec![],
        },
        Launched {
            instance_id: "snaptrade-2".into(),
            roles: vec!["custody".into()],
            datasets: vec![],
            declared: vec![],
        },
    ];
    let hashes = BTreeMap::from([
        ("kraken-2".to_string(), "$2b$12$abc".to_string()),
        ("snaptrade-2".to_string(), "$2b$12$def".to_string()),
    ]);
    let (written, _) =
        configuration("", contract, &[], &no_release(&[]), &launched, &hashes).unwrap();
    let runtime = written
        .lines()
        .find(|line| line.contains("user: runtime,"))
        .expect("admitted");
    let list = |side: &str| {
        runtime
            .split(&format!("{side}: {{ allow: "))
            .nth(1)
            .and_then(|rest| rest.split(" }").next())
            .expect("a list")
            .to_string()
    };
    let (publish, subscribe) = (list("publish"), list("subscribe"));
    for (theirs, answered) in [
        ("\"_INBOX.kraken-2.>\"", true),
        ("\"_INBOX.snaptrade-2.>\"", false),
    ] {
        assert_eq!(publish.contains(theirs), answered, "{theirs}: {publish}");
        assert!(!subscribe.contains(theirs), "{subscribe}");
    }
    assert!(!written.contains("\"_INBOX.>\""), "{written}");
}

/// Every plugin role launched after install, entitled to no dataset, and a
/// plugin of no role: none is rendered with an empty side, which the server
/// would read as every subject.
#[test]
fn no_launched_plugin_is_rendered_with_a_side_granted_nothing() {
    let contract = meridian_grants::Contract::embedded();
    let launched: Vec<Launched> = contract
        .roles()
        .map(|role| Launched {
            instance_id: format!("{role}-2"),
            roles: vec![role.to_string()],
            datasets: vec![],
            declared: vec![],
        })
        .chain([Launched {
            instance_id: "no-role-2".into(),
            roles: vec![],
            datasets: vec![],
            declared: vec![],
        }])
        .collect();
    let hashes = launched
        .iter()
        .map(|plugin| (plugin.instance_id.clone(), "$2b$12$abc".to_string()))
        .collect::<BTreeMap<_, _>>();
    let (written, left_out) =
        configuration("", contract, &[], &no_release(&[]), &launched, &hashes).unwrap();
    assert_eq!(left_out, Vec::<String>::new());
    for plugin in &launched {
        let line = written
            .lines()
            .find(|line| line.contains(&format!("user: {},", plugin.instance_id)))
            .unwrap_or_else(|| panic!("{} is admitted", plugin.instance_id));
        assert!(!line.contains("allow: []"), "{line}");
        assert!(!line.contains("deny: [\">\"]"), "{line}");
    }
}

/// A plugin launched after install is answered as a chart's is by each core
/// credential serving a request it may send (v31a, item 2, as restated
/// 2026-11-20): the dashboard's, which every sidecar files a ticket with,
/// and the instrument store's, which custody asks to resolve an identifier
/// -- so their answers need no reply right a reload would forget. A data
/// plugin, which asks the dashboard but not first run, is not answered by
/// first run.
#[test]
fn a_launched_plugin_is_answered_on_its_inboxes_by_the_core_credentials_it_may_ask() {
    let contract = meridian_grants::Contract::embedded();
    let launched = [Launched {
        instance_id: "snaptrade-2".into(),
        roles: vec!["custody".into()],
        datasets: vec![],
        declared: vec![],
    }];
    let hashes = BTreeMap::from([("snaptrade-2".to_string(), "$2b$12$def".to_string())]);
    let chart = [crate::broker::Instance::component(
        "dashboard-1",
        "dashboard",
    )];
    let (written, _) = configuration(
        "",
        contract,
        &chart,
        &no_release(&chart),
        &launched,
        &hashes,
    )
    .unwrap();
    let publish = |user: &str| {
        written
            .lines()
            .find(|line| line.contains(&format!("user: {user},")))
            .and_then(|line| line.split("publish: { allow: ").nth(1))
            .and_then(|rest| rest.split(" }").next())
            .unwrap_or_else(|| panic!("{user} is admitted"))
            .to_string()
    };
    for answering in ["dashboard-1", "instrument", "conductor", "lake"] {
        assert!(
            publish(answering).contains("\"_INBOX.snaptrade-2.>\""),
            "{answering}: {}",
            publish(answering)
        );
    }
    assert!(
        !publish("first-run").contains("\"_INBOX.snaptrade-2.>\""),
        "{}",
        publish("first-run")
    );
}

#[test]
fn a_launched_plugins_entitled_datasets_are_read_from_its_annotation() {
    let mut entitled = deployment(Some("reporting-1"), Some("reporting"));
    entitled["metadata"]["annotations"][DATASETS_ANNOTATION] =
        "coinbase-1:daily, kraken-1:daily".into();
    let launched = from_deployments(&serde_json::json!({"items": [entitled]}));
    assert_eq!(
        launched[0].datasets,
        vec!["coinbase-1:daily", "kraken-1:daily"]
    );
    match launched[0].instance() {
        Instance::Plugin { datasets, .. } => assert_eq!(datasets.len(), 2),
        other => panic!("{other:?}"),
    }
}

/// The cost field of a launched credential's hash, as the broker reads it:
/// `$2b$<cost>$<salt and hash>`.
fn cost_of(hash: &str) -> u32 {
    let fields: Vec<&str> = hash.split('$').collect();
    assert_eq!(fields.len(), 4, "not a bcrypt hash: {hash}");
    fields[2].parse().expect("a cost")
}

/// A launched credential is hashed at bcrypt's minimum cost: a minted
/// password is too long to guess at any cost, and the broker hashes each one
/// before it starts.
#[test]
fn a_launched_credential_is_hashed_at_bcrypts_minimum_cost() {
    let password = mint();
    let hashed = hash(&password).unwrap();
    assert_eq!(cost_of(&hashed), LAUNCHED_HASH_COST, "{hashed}");
    assert!(bcrypt::verify(&password, &hashed).unwrap());
    assert!(
        bcrypt::hash(&password, LAUNCHED_HASH_COST - 1).is_err(),
        "{LAUNCHED_HASH_COST} is not bcrypt's minimum"
    );
}

/// Review b2-part2a F6 (M5 3.2, T22: "the broker's configuration process
/// mints nothing for one"): a launched plugin named as one of the
/// deployment's own senders -- a runtime component, the runtime, the book,
/// `<component>-<n>` or `<release>-<component>` -- is left out and named,
/// whatever the launcher let through, so no credential sends under a
/// component's sender segment.
#[test]
fn a_launched_plugin_named_as_a_component_is_never_admitted() {
    let contract = meridian_grants::Contract::embedded();
    let reserved = [
        "lake",
        "bor",
        "street",
        "conductor",
        "runtime",
        "book",
        "lake-2",
        "acme-street",
    ];
    let launched: Vec<Launched> = reserved
        .iter()
        .chain(&["snaptrade-2"])
        .map(|id| Launched {
            instance_id: id.to_string(),
            roles: vec!["custody".into()],
            datasets: vec![],
            declared: vec![],
        })
        .collect();
    let hashes: BTreeMap<String, String> = launched
        .iter()
        .map(|plugin| (plugin.instance_id.clone(), "$2b$12$abc".to_string()))
        .collect();
    // The chart names the release's dashboard `acme-dashboard`.
    let chart = [Instance::component("acme-dashboard", "dashboard")];
    let (written, left_out) = configuration(
        "",
        contract,
        &chart,
        &no_release(&chart),
        &launched,
        &hashes,
    )
    .unwrap();
    for id in reserved {
        // A store's own user is there, and the runtime's, once: never a
        // second.
        let users = written.matches(&format!("user: {id},")).count();
        let own = ["lake", "bor", "street", "conductor", "runtime"].contains(&id);
        assert_eq!(users, usize::from(own), "{id} was admitted");
        assert!(
            left_out
                .iter()
                .any(|why| why.starts_with(&format!("{id} "))),
            "{id} was not named: {left_out:?}"
        );
    }
    assert!(written.contains("user: snaptrade-2,"), "{written}");
}

/// By the chart's defaults no instance carries the release's name
/// (`dashboard-1`, `launcher-1`), so the process is told it: a Deployment
/// named `<release>-<component>` is left out by name, nothing is minted for
/// it, and a credential already held for one is taken out.
#[test]
fn a_launched_name_reserved_by_the_release_told_is_left_out_and_nothing_minted() {
    let contract = meridian_grants::Contract::embedded();
    let chart = [
        Instance::component("dashboard-1", "dashboard"),
        Instance::component("launcher-1", "launcher"),
    ];
    let reserved = Reserved::of(contract, &chart, Some("meridian-runtime"));
    let launched = [
        plugin("meridian-runtime-bor"),
        plugin("meridian-runtime-lake"),
        plugin("sample-fx"),
    ];
    let held = BTreeMap::from([
        (password_key("meridian-runtime-lake"), "Held".to_string()),
        (url_key("meridian-runtime-lake"), "nats://held".to_string()),
    ]);
    let minted = reconcile(&launched, &reserved, &held, "broker:4222", || {
        "Minted".into()
    });
    assert_eq!(
        minted.passwords,
        BTreeMap::from([("sample-fx".to_string(), "Minted".to_string())])
    );
    assert_eq!(
        minted.changes,
        BTreeMap::from([
            (password_key("meridian-runtime-lake"), None),
            (url_key("meridian-runtime-lake"), None),
            (password_key("sample-fx"), Some("Minted".into())),
            (
                url_key("sample-fx"),
                Some("nats://sample-fx:Minted@broker:4222".into())
            ),
        ])
    );

    let hashes = launched
        .iter()
        .map(|plugin| (plugin.instance_id.clone(), "$2b$12$abc".to_string()))
        .collect();
    let (written, left_out) =
        configuration("", contract, &chart, &reserved, &launched, &hashes).unwrap();
    assert_eq!(
        left_out,
        [
            "meridian-runtime-bor is a name the deployment's own components send under",
            "meridian-runtime-lake is a name the deployment's own components send under",
        ]
    );
    assert!(!written.contains("user: meridian-runtime-"), "{written}");
    assert!(written.contains("user: sample-fx,"), "{written}");
}
