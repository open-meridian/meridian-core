//! The login 32.0's stores share, kept while a deployment rolls (CTO
//! 1226t): what 32.0's broker granted it, and nothing 32.1 brought.

use super::*;

const STORES: [&str; 4] = ["bor", "conductor", "lake", "street"];

/// What 32.0 granted the four stores and this release's rows do not: the
/// write handed on, and the announcement that named no scope.
const GONE: [(&str, &str); 3] = [
    ("publish", "platform.config.event.owner-map-changed"),
    ("publish", "platform.lake.internal.read-from-writer"),
    ("subscribe", "platform.lake.internal.read-from-writer"),
];

/// What this release's rows grant the four stores and 32.0's did not.
const NEW: [(&str, &str); 2] = [
    ("publish", "platform.book.command.move-account"),
    ("publish", "platform.config.*.event.owner-map-changed"),
];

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

fn runtime(users: &[User]) -> &User {
    users
        .iter()
        .find(|user| user.user == tables::RUNTIME_CREDENTIAL)
        .expect("runtime is admitted")
}

/// Whether one subject could fall under both grants.
fn meet(one: &str, other: &str) -> bool {
    let (mut one, mut other) = (one.split('.'), other.split('.'));
    loop {
        match (one.next(), other.next()) {
            (None, None) => return true,
            (Some(">"), Some(_)) | (Some(_), Some(">")) => return true,
            (Some(a), Some(b)) if a == b || a == "*" || b == "*" => {}
            _ => return false,
        }
    }
}

/// The four stores' own rows at this contract, each request on its topic
/// alone, as 32.0 rendered it.
fn rows_now() -> BTreeSet<(&'static str, String)> {
    let mut rows = BTreeSet::new();
    let mut take = |side, topic: &str| {
        rows.insert((side, on_every(topic).expect("a row's topic is rendered")));
    };
    for store in STORES {
        let grants = Contract::embedded().component(store);
        grants
            .publish
            .iter()
            .for_each(|topic| take("publish", topic));
        grants
            .subscribe
            .iter()
            .for_each(|topic| take("subscribe", topic));
        for row in &tables::INTERNAL {
            if row.publisher.contains(&store) || row.also_granted.contains(&store) {
                take("publish", row.topic);
            }
            if row.subscriber.contains(&store) || row.also_granted.contains(&store) {
                take("subscribe", row.topic);
            }
        }
    }
    rows
}

/// Exactly 32.0's: the kept lists against this contract's rows, whose only
/// differences are those named; and the user rendered holds the lists, and
/// the inboxes ruled, and nothing else.
#[test]
fn the_kept_login_holds_what_32_0_granted_it_and_nothing_new() {
    let topics = |side, kept: &[&str]| {
        kept.iter()
            .filter(|topic| topic.starts_with("platform."))
            .map(|topic| (side, topic.to_string()))
            .collect::<BTreeSet<_>>()
    };
    let kept = &topics("publish", &runtime_32_0::PUBLISHED)
        | &topics("subscribe", &runtime_32_0::SUBSCRIBED);
    let named = |rows: &[(&'static str, &str)]| {
        rows.iter()
            .map(|(side, topic)| (*side, topic.to_string()))
            .collect::<BTreeSet<_>>()
    };
    let now = rows_now();
    assert_eq!(&kept - &now, named(&GONE), "held then, and not now");
    assert_eq!(&now - &kept, named(&NEW), "new since, and not kept");

    let users = deployment();
    let runtime = runtime(&users);
    let set = |granted: &[String]| granted.iter().cloned().collect::<BTreeSet<_>>();
    let with = |kept: &[&str], inboxes: &[&str]| {
        kept.iter()
            .map(|topic| topic.to_string())
            .chain(inboxes.iter().map(|user| own_inbox(user)))
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(
        set(&runtime.publish),
        with(
            &runtime_32_0::PUBLISHED,
            &[
                "runtime",
                "bor",
                "conductor",
                "lake",
                "street",
                "data-test-1"
            ]
        )
    );
    // So none of the four stores' inboxes, nor any other's.
    assert_eq!(
        set(&runtime.subscribe),
        with(&runtime_32_0::SUBSCRIBED, &["runtime"])
    );
}

/// `runtime` may send no request a component or a plugin of this release
/// hears: it asks on bare topics, and they hear six tokens. What it may
/// still say to them is a store's events and change logs, which an old
/// store sends the new ones during the roll.
#[test]
fn nothing_the_kept_login_may_ask_is_heard_by_this_release() {
    let users = deployment();
    let runtime = runtime(&users);
    let mut heard = BTreeSet::new();
    for other in users.iter().filter(|user| user.user != runtime.user) {
        for said in runtime
            .publish
            .iter()
            .filter(|grant| grant.starts_with("platform."))
        {
            if other.subscribe.iter().any(|hears| meet(said, hears)) {
                heard.insert(said.as_str());
            }
        }
    }
    assert!(heard.contains("platform.lake.internal.changes.*"));
    let asked: Vec<&&str> = heard
        .iter()
        .filter(|said| !said.contains(".event.") && !said.contains(".internal.changes."))
        .collect();
    assert_eq!(asked, Vec::<&&str>::new());
}

/// Those who answer a store answer the kept login too, by a grant naming
/// its inboxes; a plugin does not.
#[test]
fn those_who_answer_a_store_may_answer_the_kept_login() {
    let users = deployment();
    let answers = |user: &User, inbox: &str| user.publish.contains(&own_inbox(inbox));
    for user in users.iter().filter(|user| user.user != "runtime") {
        let a_store = STORES
            .iter()
            .any(|store| *store != user.user && answers(user, store));
        assert_eq!(answers(user, "runtime"), a_store, "{}", user.user);
    }
}
