//! The four stores' own users (bundle 32.1; M5 3.2): each from its own rows
//! alone, and each answering, by a grant naming it, whoever may ask it.

use super::*;

const STORES: [&str; 4] = ["bor", "conductor", "lake", "street"];

fn deployment() -> Vec<User> {
    users(
        Contract::embedded(),
        &[
            Instance::plugin("custody-test-1", &["custody"]),
            Instance::plugin("data-test-1", &["data"]),
            Instance::component("dashboard-1", "dashboard"),
            Instance::component("launcher-1", "launcher"),
        ],
    )
    .expect("generates")
}

fn user<'a>(users: &'a [User], name: &str) -> &'a User {
    users
        .iter()
        .find(|user| user.user == name)
        .unwrap_or_else(|| panic!("{name} is no user"))
}

/// Every platform subject a store holds is of a row naming that store in the
/// same direction, and every such row is held; a request is sent under the
/// store's own name alone; it hears no inbox but its own; and the lake's
/// stream is the lake's alone. Read from the generated rows, not from what
/// renders them.
#[test]
fn each_store_holds_its_own_rows_and_no_other_stores() {
    let users = deployment();
    let written = |topic: &str| {
        topic
            .split('.')
            .map(|segment| {
                if segment.starts_with('{') {
                    "*"
                } else {
                    segment
                }
            })
            .collect::<Vec<_>>()
            .join(".")
    };
    let asked = |topic: &str, tail: &str| match meridian_bus::routing::request_row(topic) {
        Some(row) => format!("{row}.{tail}"),
        None => topic.to_string(),
    };
    for store in STORES {
        let (mut publish, mut subscribe) = (BTreeSet::new(), BTreeSet::new());
        for row in &tables::TOPICS {
            if row.publisher.contains(&store) {
                publish.insert(asked(&written(row.topic), &format!("{store}.*")));
            }
            if row.subscriber.contains(&store) {
                subscribe.insert(asked(&written(row.topic), "*.*"));
            }
        }
        for row in &tables::INTERNAL {
            let also = row.also_granted.contains(&store);
            if row.publisher.contains(&store) || also {
                publish.insert(asked(row.topic, &format!("{store}.*")));
            }
            if row.subscriber.contains(&store) || also {
                subscribe.insert(asked(row.topic, "*.*"));
            }
        }
        subscribe.insert(format!("_INBOX.{store}.>"));
        let user = user(&users, store);
        let held: BTreeSet<String> = user.subscribe.iter().cloned().collect();
        assert_eq!(held, subscribe, "what {store} hears");
        let (stream, sent): (Vec<&String>, Vec<&String>) = user
            .publish
            .iter()
            .filter(|subject| !subject.starts_with("_INBOX."))
            .partition(|subject| subject.starts_with("$JS."));
        assert_eq!(sent.into_iter().cloned().collect::<BTreeSet<_>>(), publish);
        assert_eq!(stream.is_empty(), store != "lake", "{store}: {stream:?}");
        assert_eq!(
            user.password,
            Password::Env(format!("MERIDIAN_NATS_{}", store.to_uppercase()))
        );
    }
}

/// The four answers to an internal row (the review of bundle 32.1's rights,
/// finding 1). No public row names any pair of them but analytics and the
/// book: without a grant by name the others would rest on `allow_responses`
/// alone, which a reload clears, and the lake waits on the book's before it
/// answers a plugin's take.
#[test]
fn a_store_answers_by_name_whoever_asks_it_on_an_internal_row() {
    let users = deployment();
    for (answers, asks) in [
        ("bor", "lake"),
        ("bor", "analytics"),
        ("lake", "conductor"),
        ("street", "conductor"),
    ] {
        assert!(
            user(&users, answers)
                .publish
                .contains(&format!("_INBOX.{asks}.>")),
            "{answers} is not granted {asks}'s inboxes"
        );
    }
}
