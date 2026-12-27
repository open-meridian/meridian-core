//! The placeholders a row's topic holds (`{dataset}`, `{scope}`): each grant
//! is of the subjects a sender can really use, or is refused.

use super::*;

const CHANGED: &str = "owner-map-changed";

fn heard_scopes(user: &User) -> Vec<&str> {
    user.subscribe
        .iter()
        .filter(|subject| subject.contains(CHANGED))
        .filter_map(|subject| subject.split('.').nth(2))
        .collect()
}

/// The owner map's announcement (bundle 32.1) names its scope in the third
/// place. A plugin hears it for the stores its roles ask, the lake always,
/// the datasets it is entitled to and those it declares, and no other; one
/// that can't stand in a subject is granted nowhere. The dashboard,
/// analytics and the conductor's publish are of every scope.
#[test]
fn an_owner_map_change_is_heard_on_the_scopes_its_hearer_asks_by() {
    let users = users(
        Contract::embedded(),
        &[
            Instance::plugin("feed-1", &["data"])
                .with_declared(vec!["feed-1:daily".into(), "feed-1.bad".into()]),
            Instance::plugin("oms-1", &["oms"]).with_datasets(vec!["feed-1:daily".into()]),
            Instance::plugin("reference-1", &[]),
            Instance::component("dashboard-1", "dashboard"),
        ],
    )
    .expect("generates");
    let user = |name: &str| users.iter().find(|user| user.user == name).unwrap();
    assert_eq!(heard_scopes(user("feed-1")), ["feed-1:daily", "lake"]);
    assert_eq!(heard_scopes(user("oms-1")), ["bor", "feed-1:daily", "lake"]);
    assert_eq!(heard_scopes(user("reference-1")), ["lake"]);
    assert_eq!(heard_scopes(user("dashboard-1")), ["*"]);
    assert_eq!(heard_scopes(user("analytics")), ["*"]);
    let every = "platform.config.*.event.owner-map-changed".to_string();
    assert!(user("conductor").publish.contains(&every));
    // Declaring a dataset is no right on its own rows.
    let of = |name: &str, said: &str| user(name).subscribe.iter().any(|s| s.contains(said));
    assert!(of("oms-1", "platform.lake.feed-1:daily.event."));
    assert!(!of("feed-1", "platform.lake.feed-1:daily.event."));
}

/// No grant on the contract compiled in holds a placeholder, and a row
/// holding one nothing here knows refuses the whole configuration, naming
/// the row: the broker would read it as the segment's own letters.
#[test]
fn a_placeholder_nothing_renders_is_refused() {
    let users = users(
        Contract::embedded(),
        &[Instance::plugin("oms-1", &["oms", "data"])],
    )
    .expect("generates");
    for user in &users {
        for subject in user.publish.iter().chain(&user.subscribe) {
            assert!(!subject.contains(['{', '}']), "{}: {subject}", user.user);
        }
    }
    let topic = "platform.config.{region}.event.moved";
    for (publisher, subscriber) in [("conductor", "sidecar"), ("sidecar", "conductor")] {
        let contract = Contract::parse(
            &format!(
                "topic\tkind\tpublisher\tsubscriber\n{topic}\tevent\t{publisher}\t{subscriber}\n"
            ),
            "name\tkind\ncustody\trole\nconductor\tcomponent\nsidecar\tcomponent\n",
        )
        .expect("parses");
        let plugin = Instance::plugin("custody-1", &["custody"]);
        let refused = super::users(&contract, &[plugin]).unwrap_err();
        assert!(refused.contains(topic), "{refused}");
    }
}
