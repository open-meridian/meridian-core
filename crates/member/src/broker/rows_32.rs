//! Contract 32's rows the rendered rights carry (the contract-32 batch, rows
//! 15, 27 and 28), held on the contract compiled in, each red before the
//! re-pin that brings it.

use super::*;

fn user<'a>(users: &'a [User], name: &str) -> &'a User {
    users
        .iter()
        .find(|user| user.user == name)
        .unwrap_or_else(|| panic!("{name} is no user"))
}

/// Row 15: the broker reports on its own component row with a credential of
/// its own name, publishing that alone; it hears nothing but its inbox, into
/// which the runtime may publish, both until bundle 32.1.
#[test]
fn the_broker_holds_a_credential_of_its_own_that_publishes_its_report_alone() {
    let users = users(Contract::embedded(), &[]).expect("generates");
    let broker = user(&users, "broker");
    // INTERIM(v32): the generator grants the broker's own credential its inbox, though it serves with none (P-1 amendment 2), and the runtime's publish into it (its answer-inboxes rule, every other credential), until the registry-only bundle 32.1 removes both
    assert_eq!(
        broker.publish,
        vec![
            "platform.deployment.event.component-reported".to_string(),
            "_INBOX.broker.>".to_string(),
        ]
    );
    assert_eq!(broker.subscribe, vec!["_INBOX.broker.>".to_string()]);
    assert_eq!(
        broker.password,
        Password::Env("MERIDIAN_NATS_BROKER".into())
    );
    // The other side of the same interim: the runtime answers into every
    // other credential's inbox, the broker's too. Held on bundle 32.0 alone,
    // so 32.1 turns this red until it takes both sides away together.
    let runtime = user(&users, tables::RUNTIME_CREDENTIAL);
    assert!(
        runtime
            .publish
            .iter()
            .any(|subject| subject == "_INBOX.broker.>"),
        "{:?}",
        runtime.publish
    );
    let manifest: serde_json::Value =
        serde_json::from_str(include_str!("../../../../deploy/contract/contract.json"))
            .expect("parses");
    assert_eq!(
        (&manifest["contract"], &manifest["bundle"]),
        (&serde_json::json!(32), &serde_json::json!(0)),
        "bundle 32.1 removes the broker's inbox on both sides, its own credential's \
         and the runtime's publish into it: take both away here, with the INTERIM line"
    );
}

/// Row 27: the lake asks the instrument store's list of replacements, by the
/// right of the runtime's credential it connects with until v32's
/// credential split, under its own sender (M5 4.1), and the store answers
/// on the runtime's inboxes.
#[test]
fn the_lake_asks_the_list_of_replacements_with_the_runtimes_credential() {
    let users = users(Contract::embedded(), &[]).expect("generates");
    let runtime = user(&users, "runtime");
    assert!(
        runtime
            .publish
            .iter()
            .any(|subject| subject == "platform.reference.query.list-replacements.lake.*"),
        "{:?}",
        runtime.publish
    );
    assert!(user(&users, "instrument")
        .publish
        .iter()
        .any(|subject| subject == "_INBOX.runtime.>"));
}

/// Row 28: a dashboard replica tells the others on its own internal row;
/// the launcher, of the same class, holds no internal subject; and the
/// dashboard holds nothing of the configuration store's internal rows.
#[test]
fn the_dashboard_holds_its_person_row_and_the_launcher_no_internal_subject() {
    let users = users(
        Contract::embedded(),
        &[
            Instance::component("dashboard-1", "dashboard"),
            Instance::component("launcher-1", "launcher"),
        ],
    )
    .expect("generates");
    let person = "platform.dashboard.internal.event.person.*".to_string();
    let dashboard = user(&users, "dashboard-1");
    assert!(
        dashboard.publish.contains(&person),
        "{:?}",
        dashboard.publish
    );
    assert!(
        dashboard.subscribe.contains(&person),
        "{:?}",
        dashboard.subscribe
    );
    let conductors: Vec<&str> = tables::INTERNAL
        .iter()
        .filter(|row| row.publisher.contains(&"conductor"))
        .map(|row| row.topic)
        .collect();
    assert!(!conductors.is_empty());
    assert!(!dashboard
        .publish
        .iter()
        .chain(&dashboard.subscribe)
        .any(|subject| conductors.contains(&subject.as_str())));
    let launcher = user(&users, "launcher-1");
    assert!(
        !launcher
            .publish
            .iter()
            .chain(&launcher.subscribe)
            .any(|subject| subject.contains(".internal.")),
        "{launcher:?}"
    );
}
