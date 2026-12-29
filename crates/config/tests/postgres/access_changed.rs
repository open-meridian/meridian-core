//! The access records' announcement (v32 item 13; contract 32, row 28): the
//! configuration store's tail publishes one rowless event for each committed
//! transaction, whoever made it, followed or not.

use super::*;

use meridian_domain::v1::AccessChangedEvent;
use prost::Message;

/// Contract 32's subject, publisher conductor, subscriber dashboard.
const ACCESS_CHANGED: &str = "platform.config.event.access-changed";

/// The configuration store's newest change: its sequence and when it was
/// committed.
fn newest(url: &str) -> (u64, i64) {
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    let row = client
        .query_one(
            "SELECT sequence, committed_at_ns FROM config_change
              WHERE partition = 'config' ORDER BY sequence DESC, ordinal DESC LIMIT 1",
            &[],
        )
        .unwrap();
    (row.get::<_, i64>(0) as u64, row.get(1))
}

/// The next event heard within `bound`, as it was published.
fn heard(
    subscription: &mut meridian_bus::Subscription,
    bound: std::time::Duration,
) -> Option<(String, AccessChangedEvent)> {
    let deadline = std::time::Instant::now() + bound;
    loop {
        if let Some(delivery) = subscription.try_recv() {
            let event = AccessChangedEvent::decode(delivery.envelope.payload.as_slice())
                .expect("an AccessChangedEvent");
            return Some((delivery.envelope.payload_type, event));
        }
        if std::time::Instant::now() >= deadline {
            return None;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

/// v32 item 13 (the CTO's consensus of 2026-12-11, option 2): a dashboard
/// replica hears that the access records changed from the configuration
/// store's own tail, which hears every commit by any writer, not from the
/// change log's pages: those carry whole rows, and are published only while
/// a follower holds interest (ruling 1062). So the event is published with
/// no follower at all, names the transaction's sequence and commit time, and
/// carries no row; the log's page stays withheld.
#[test]
fn each_committed_transaction_is_announced_with_no_follower_and_no_row() {
    let (url, store) = store_at("announced");
    let bus = Arc::new(meridian_bus::Bus::single(
        "conductor-1",
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    let mut announced = bus.subscribe_every(ACCESS_CHANGED);
    let mut pages = bus.subscribe_every(&meridian_changes::changes_topic("config", "config"));
    meridian_changes::captured::Tail::spawn(
        url.to_string(),
        meridian_config::postgres::CHANGES,
        Arc::clone(&bus),
        "config",
    );
    let sign_in = |at: i64| SignInRecord {
        subject: "ada".into(),
        display_name: "Ada".into(),
        directory_groups: vec!["desk".into()],
        signed_in_at_ns: at,
    };
    // The tail starts at the head, once its thread has read it: a change
    // made before then is not its to publish. So changes are made until one
    // is heard.
    let mut at = 1;
    let started = std::time::Instant::now();
    loop {
        store.record_sign_in(&sign_in(at)).unwrap();
        at += 1;
        if heard(&mut announced, std::time::Duration::from_millis(500)).is_some() {
            break;
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(15),
            "no change was announced on {ACCESS_CHANGED}"
        );
    }
    while heard(&mut announced, std::time::Duration::from_millis(200)).is_some() {}

    // Each transaction from here on, one event each, in order.
    for _ in 0..3 {
        store.record_sign_in(&sign_in(at)).unwrap();
        at += 1;
        let (sequence, committed_at_ns) = newest(&url);
        let (payload_type, event) = heard(&mut announced, std::time::Duration::from_secs(10))
            .unwrap_or_else(|| panic!("change {sequence} was not announced"));
        assert_eq!(payload_type, "meridian.v1.AccessChangedEvent");
        assert_eq!(
            event,
            AccessChangedEvent {
                sequence,
                committed_at_ns,
            }
        );
        assert!(committed_at_ns > 0, "a dated change (decisions/031)");
    }
    assert!(
        heard(&mut announced, std::time::Duration::from_millis(300)).is_none(),
        "one event a transaction"
    );
    assert!(
        pages.try_recv().is_none(),
        "with no follower, the log's pages stay withheld (ruling 1062)"
    );
}

/// A store is not connected to a database that does not answer: its pool
/// keeps no session open for nothing, so it would be built all the same,
/// and the one session a store's connecting proves is what refuses it.
/// Nothing listens on port 1: the record's store is refused once the pool's own
/// wait for a session is over, no sooner, by the pool's words and the
/// attempt's.
#[test]
fn a_store_is_not_connected_to_a_database_that_refuses() {
    let asked = std::time::Instant::now();
    let refused = meridian_config::PostgresStore::connect("postgres://nobody@127.0.0.1:1/none", 8)
        .err()
        .expect("no session: no store");
    let waited = asked.elapsed().as_secs();
    assert!((25..=45).contains(&waited), "the pool's wait: {waited} s");
    let refused = refused.to_string();
    assert!(
        refused.contains("timed out waiting for connection"),
        "{refused}"
    );
    assert!(refused.contains("error connecting to server"), "{refused}");
}
