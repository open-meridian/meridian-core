//! The JetStream grants: what each credential may call, and on whose stream.

use super::*;

#[test]
fn the_grammar_the_jetstream_tests_read_grants_with() {
    assert!(grants(
        "$JS.API.>",
        "$JS.API.STREAM.DELETE.LAKE_WRITE_AHEAD"
    ));
    assert!(grants("$JS.API.STREAM.*.S", "$JS.API.STREAM.PURGE.S"));
    assert!(!grants("$JS.API.STREAM.*.S", "$JS.API.STREAM.MSG.DELETE.S"));
    assert!(!grants("$JS.API.STREAM.*.S", "$JS.API.STREAM.INFO.T"));
    assert!(!grants("$JS.ACK.S.>", "$JS.ACK.S"));
    assert!(grants("a.b", "a.b") && !grants("a.b", "a.b.c") && !grants("a.b.c", "a.b"));
}

/// Every JetStream call that reaches `stream`, short of a data plugin
/// reading back its own writes (contract v30, stage C): what every
/// credential is refused but the stream's owner, which is granted only the
/// calls it makes ([`owners_calls`]).
fn every_call_on(stream: &str) -> Vec<String> {
    let mut calls: Vec<String> = [
        "STREAM.CREATE",
        "STREAM.UPDATE",
        "STREAM.INFO",
        "STREAM.DELETE",
        "STREAM.PURGE",
        "STREAM.SNAPSHOT",
        "STREAM.RESTORE",
        "STREAM.MSG.GET",
        "STREAM.MSG.DELETE",
        "STREAM.LEADER.STEPDOWN",
        "STREAM.PEER.REMOVE",
        "ACCOUNT.STREAM.MOVE",
        "ACCOUNT.STREAM.CANCEL_MOVE",
        "CONSUMER.CREATE",
        "CONSUMER.NAMES",
        "CONSUMER.LIST",
        "DIRECT.GET",
    ]
    .iter()
    .map(|call| format!("$JS.API.{call}.{stream}"))
    .collect();
    for call in [
        "CONSUMER.CREATE",
        "CONSUMER.DURABLE.CREATE",
        "CONSUMER.INFO",
        "CONSUMER.DELETE",
        "CONSUMER.PAUSE",
        "CONSUMER.UNPIN",
        "CONSUMER.MSG.NEXT",
        "CONSUMER.LEADER.STEPDOWN",
    ] {
        calls.push(format!("$JS.API.{call}.{stream}.someone"));
    }
    calls.push(format!(
        "$JS.API.DIRECT.GET.{stream}.{}",
        write_ahead::subject("someone-else", "key")
    ));
    calls.push(format!("$JS.ACK.{stream}.someone.1.2.3.4.5"));
    calls.push(format!("$JS.FC.{stream}.someone.1"));
    calls
}

/// Of [`every_call_on`] its stream, the calls the stream's owner makes: the
/// analytics queue asks for and makes its stream (its consumer's calls name
/// `workers`, which no probe does); the lake's writer asks for, makes and
/// updates its stream, makes, asks, pulls from and lets go of its
/// reader, a consumer the server names, and reads a write by its sequence
/// (never by a subject: that call is a data plugin's, of its own).
fn owners_calls(stream: &str) -> Vec<String> {
    let mut calls = vec![
        format!("$JS.API.STREAM.INFO.{stream}"),
        format!("$JS.API.STREAM.CREATE.{stream}"),
    ];
    if stream == write_ahead::STREAM {
        calls.extend([
            format!("$JS.API.STREAM.UPDATE.{stream}"),
            format!("$JS.API.CONSUMER.CREATE.{stream}"),
            format!("$JS.API.CONSUMER.INFO.{stream}.someone"),
            format!("$JS.API.CONSUMER.MSG.NEXT.{stream}.someone"),
            format!("$JS.API.CONSUMER.DELETE.{stream}.someone"),
            format!("$JS.API.DIRECT.GET.{stream}"),
        ]);
    }
    calls
}

/// The calls on no one stream: every stream's names, the account's, the
/// cluster's, and the key-value and object stores' subjects.
const ACCOUNT_WIDE: [&str; 10] = [
    "$JS.API.INFO",
    "$JS.API.STREAM.NAMES",
    "$JS.API.STREAM.LIST",
    "$JS.API.ACCOUNT.PURGE.$G",
    "$JS.API.META.LEADER.STEPDOWN",
    "$JS.API.SERVER.REMOVE",
    "$JS.API.STREAM.TEMPLATE.CREATE.any",
    "$JS.FC.any.any.1",
    "$KV.bucket.key",
    "$O.bucket.C.chunk",
];

/// Review C (2026-11-20), X1: every credential is in one account, so a grant
/// over JetStream's whole API reaches every stream in the deployment. No
/// credential holds JetStream's API or acknowledgements wholesale, nor any
/// call on another component's stream or on the account's; and none
/// subscribes to a JetStream subject at all, where it would hear other
/// clients' calls and could answer for the server.
#[test]
fn no_credential_reaches_jetstream_wholesale_or_another_components_stream() {
    // An instance of every role and every component the contract names.
    let contract = Contract::embedded();
    let mut instances: Vec<Instance> = contract
        .roles()
        .map(|name| {
            Instance::plugin(format!("{name}-1"), &[name])
                .with_datasets(vec!["dataset-1".to_string()])
        })
        .collect();
    instances.extend(
        contract
            .components()
            .map(|name| Instance::component(format!("{name}-1"), name)),
    );
    assert!(instances.len() > 10, "the roles were not read");
    let users = users(Contract::embedded(), &instances).expect("generates");
    // Each stream, and the one credential that may call on it; the lake's by
    // the login the four stores shared before v32 too, while it is kept.
    let owners = [
        (meridian_analytics::queue::STREAM, "analytics"),
        (write_ahead::STREAM, "lake"),
    ];
    for user in &users {
        for wholesale in [
            "$JS.>",
            "$JS.API.>",
            "$JS.ACK.>",
            "$JS.FC.>",
            "$KV.>",
            "$O.>",
            ">",
        ] {
            assert!(
                !user.publish.iter().any(|s| s == wholesale),
                "{} publishes {wholesale}",
                user.user
            );
        }
        let heard: Vec<&String> = user
            .subscribe
            .iter()
            .filter(|s| s.starts_with("$JS") || s.as_str() == ">")
            .collect();
        assert!(heard.is_empty(), "{} subscribes to {heard:?}", user.user);
        for call in ACCOUNT_WIDE {
            assert!(
                !user.publish.iter().any(|grant| grants(grant, call)),
                "{} may call {call}",
                user.user
            );
        }
        for (stream, owner) in owners {
            let made = owners_calls(stream);
            for call in every_call_on(stream) {
                let holds = user.user == owner
                    || (owner == "lake" && user.user == tables::RUNTIME_CREDENTIAL);
                if holds && made.contains(&call) {
                    continue;
                }
                let by: Vec<&String> = user
                    .publish
                    .iter()
                    .filter(|grant| grants(grant, &call))
                    .collect();
                assert!(
                    by.is_empty(),
                    "{} may call {call} on {owner}'s stream, by {by:?}",
                    user.user
                );
            }
        }
    }
}

/// Review C (2026-11-20), X1: the analytics component's credential reaches
/// its units' stream (`meridian_analytics::queue`) by the calls it makes and
/// no others, and nothing of the lake's write-ahead stream. The calls, as
/// async-nats 0.47 spells them: `get_or_create_stream` asks the stream's
/// info and makes it when not found; `get_stream` asks its info;
/// `get_or_create_consumer` asks the consumer's info and makes it when not
/// found, by its durable name and no filter; `messages()` pulls, and asks the
/// consumer's info again on a reconnect; a unit is acknowledged on the
/// subject it was delivered with, `$JS.ACK.<stream>.<consumer>.` and five
/// counters (the broker's v1 form).
#[test]
fn analytics_reaches_its_own_queue_and_nothing_of_the_lakes_stream() {
    use meridian_analytics::queue::{CONSUMER, STREAM};
    assert_eq!((STREAM, CONSUMER), ("ANALYTICS_UNITS", "workers"));
    let users = users(Contract::embedded(), &[]).expect("generates");
    let analytics = user(&users, "analytics");
    let jetstream: Vec<&str> = analytics
        .publish
        .iter()
        .map(String::as_str)
        .filter(|s| s.starts_with("$JS"))
        .collect();
    assert_eq!(
        jetstream,
        vec![
            "$JS.API.STREAM.INFO.ANALYTICS_UNITS",
            "$JS.API.STREAM.CREATE.ANALYTICS_UNITS",
            "$JS.API.CONSUMER.INFO.ANALYTICS_UNITS.workers",
            "$JS.API.CONSUMER.CREATE.ANALYTICS_UNITS.workers",
            "$JS.API.CONSUMER.MSG.NEXT.ANALYTICS_UNITS.workers",
            "$JS.ACK.ANALYTICS_UNITS.workers.>",
        ]
    );
    for call in [
        "$JS.API.STREAM.INFO.ANALYTICS_UNITS",
        "$JS.API.STREAM.CREATE.ANALYTICS_UNITS",
        "$JS.API.CONSUMER.INFO.ANALYTICS_UNITS.workers",
        "$JS.API.CONSUMER.CREATE.ANALYTICS_UNITS.workers",
        "$JS.API.CONSUMER.MSG.NEXT.ANALYTICS_UNITS.workers",
        "$JS.ACK.ANALYTICS_UNITS.workers.1.17.17.1763600000000000000.0",
        // A unit put on the queue: the stream's subject, the component's own
        // topic.
        "platform.analytics.internal.compute-unit",
    ] {
        assert!(
            analytics.publish.iter().any(|grant| grants(grant, call)),
            "analytics is refused {call}, which its queue makes"
        );
    }
    for call in [
        "$JS.API.STREAM.DELETE.ANALYTICS_UNITS",
        "$JS.API.STREAM.PURGE.ANALYTICS_UNITS",
        "$JS.API.STREAM.UPDATE.ANALYTICS_UNITS",
        "$JS.API.CONSUMER.DELETE.ANALYTICS_UNITS.workers",
        "$JS.API.CONSUMER.CREATE.ANALYTICS_UNITS.another",
    ] {
        assert!(
            !analytics.publish.iter().any(|grant| grants(grant, call)),
            "analytics may call {call}, which its queue never makes"
        );
    }
    for call in every_call_on(write_ahead::STREAM)
        .into_iter()
        .chain([format!(
            "$JS.API.DIRECT.GET.{}.{}",
            write_ahead::STREAM,
            write_ahead::subject("truefx", "key")
        )])
    {
        assert!(
            !analytics.publish.iter().any(|grant| grants(grant, &call)),
            "analytics may call {call} on the lake's write-ahead stream"
        );
    }
}

/// The JetStream grants above are the calls async-nats 0.47 makes, read from
/// its source (review of #132, item 3): a bump of it must look at them again,
/// and this says so rather than a broker refusing a renamed call in `ha`.
#[test]
fn the_jetstream_grants_were_read_from_async_nats_0_47() {
    let lock = include_str!("../../../../Cargo.lock");
    let versions: Vec<&str> = lock
        .split("[[package]]")
        .filter(|package| package.contains("\nname = \"async-nats\"\n"))
        .filter_map(|package| package.lines().find(|l| l.starts_with("version = ")))
        .collect();
    assert_eq!(
        versions,
        vec!["version = \"0.47.0\""],
        "async-nats changed: read its JetStream calls again (context.rs, stream.rs, \
         consumer/pull.rs) against broker_tables::JETSTREAM, then update this"
    );
}
