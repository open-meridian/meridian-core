//! Which of a store's rows its members answer at an owner value. Shared, by
//! its path, with the book's broker test (crates/conductor-bin/tests/it/broker/book.rs).

use std::collections::BTreeSet;
use std::time::Duration;

use meridian_bus::bus_tables::REQUESTS;
use meridian_bus::{Backend as _, BusError, Envelope, MessageMeta, NatsBackend};

/// The change logs, which the test beside this one asks of its own servers:
/// not served here, so none of its asks is answered by this store.
pub fn is_no_change_log(topic: &str) -> bool {
    !topic.ends_with(".read-changes")
}

pub async fn asker() -> NatsBackend {
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL")
        .expect("MERIDIAN_TEST_BROKER_URL is not set; run `make test-broker`.");
    NatsBackend::connect(&url).await.unwrap()
}

/// What a request of `topic` sent on [`asker`]'s credential says of itself:
/// that credential, `tests`, as its publisher, and its topic, or the sender
/// check refuses it before any handler (M5 3.4, step 2).
pub fn asked_as_tests(topic: &str, message_id: String) -> Option<MessageMeta> {
    Some(MessageMeta {
        message_id,
        publisher_instance_id: "tests".to_string(),
        topic: topic.to_string(),
        ..Default::default()
    })
}

/// The rows of `store` answered at `owner`: an answer or a refusal, not "no
/// responders".
pub async fn answered_at(asker: &NatsBackend, store: &str, owner: &str) -> BTreeSet<&'static str> {
    let mut answered = BTreeSet::new();
    for row in REQUESTS.iter().filter(|row| row.queue_group == Some(store)) {
        let envelope = Envelope {
            meta: asked_as_tests(row.topic, row.name.to_string()),
            ..Default::default()
        };
        let asked = asker.request_to(row.topic, owner, envelope, Duration::from_secs(5));
        match asked.await {
            Err(BusError::NoHandler(_)) => {}
            Ok(_) | Err(BusError::HandlerFailed { .. }) => {
                answered.insert(row.topic);
            }
            Err(other) => panic!("{} at {owner}: {other:?}", row.topic),
        }
    }
    answered
}
