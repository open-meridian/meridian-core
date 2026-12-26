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
/// its own name, publishing that alone. It serves no request, sends none and
/// uses no JetStream, so it has no inbox (P-1 amendment 2; bundle 32.1): it
/// hears nothing, and no credential publishes into one of its name.
#[test]
fn the_broker_holds_a_credential_of_its_own_that_publishes_its_report_alone() {
    let users = users(Contract::embedded(), &[]).expect("generates");
    let broker = user(&users, "broker");
    assert_eq!(
        broker.publish,
        vec!["platform.deployment.event.component-reported".to_string()]
    );
    assert_eq!(broker.subscribe, Vec::<String>::new());
    assert_eq!(
        broker.password,
        Password::Env("MERIDIAN_NATS_BROKER".into())
    );
    for other in &users {
        assert!(
            !other
                .publish
                .iter()
                .chain(&other.subscribe)
                .any(|subject| subject.starts_with("_INBOX.broker.")),
            "{} holds the broker's inbox",
            other.user
        );
    }
    // Its alone: every other credential of its own has one, with the
    // runtime's publish into it.
    let runtime = user(&users, tables::RUNTIME_CREDENTIAL);
    for name in tables::OWN_CREDENTIAL.iter().filter(|n| **n != "broker") {
        let own = own_inbox(name);
        assert!(user(&users, name).subscribe.contains(&own), "{name}");
        assert!(runtime.publish.contains(&own), "{name}");
    }
}

/// A side granted nothing is rendered as everything denied. The server reads
/// `allow: []` as no limit (nats 2.14.10), so the broker's credential, which
/// hears nothing, would otherwise hear every credential's inbox.
#[test]
fn a_credential_granted_nothing_on_a_side_is_denied_everything_there() {
    let users = users(Contract::embedded(), &[]).expect("generates");
    let conf = rendered("", &users);
    assert!(!conf.contains("allow: []"), "{conf}");
    let broker = conf
        .lines()
        .find(|line| line.contains("{ user: broker,"))
        .expect("the broker is admitted");
    assert!(broker.contains("subscribe: { deny: [\">\"] }"), "{broker}");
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
