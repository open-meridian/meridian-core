//! M5 3.5: a plugin's command that names its record by ID alone is taken only
//! with the write scope its sidecar stamps, asked of every command the book
//! serves.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use meridian_bus::sender::{class_of, within, Sender, Verified, BY_ID_ALONE};
use meridian_bus::{
    read_refusal_status, Backend, Bus, BusError, Envelope, Handler, MemoryBackend, MessageMeta,
    RefusalStatus, Subscription,
};

use crate::memory::MemoryStore;
use crate::store::Store;

/// The handlers the book offers, as the broker holds them.
#[derive(Default)]
struct Offered {
    inner: MemoryBackend,
    any: Mutex<BTreeMap<String, Handler>>,
}

impl Backend for Offered {
    fn publish(&self, topic: &str, envelope: Envelope) -> Result<u64, BusError> {
        self.inner.publish(topic, envelope)
    }

    fn subscribe(&self, pattern: &str) -> Subscription {
        self.inner.subscribe(pattern)
    }

    fn subscribe_shared(&self, pattern: &str, group: &str) -> Subscription {
        self.inner.subscribe_shared(pattern, group)
    }

    fn dropped(&self) -> u64 {
        self.inner.dropped()
    }

    fn serve(&self, topic: &str, _: &str, handler: Handler) {
        self.any.lock().unwrap().insert(topic.into(), handler);
    }
}

/// `handler`'s refusal of an empty `payload_type` `name` sent, its scope
/// said to apply or not; None where it answers.
async fn refused(
    handler: &Handler,
    topic: &str,
    payload_type: &str,
    name: &str,
    applies: bool,
) -> Option<String> {
    let envelope = Envelope {
        meta: Some(MessageMeta {
            publisher_instance_id: name.into(),
            topic: topic.into(),
            account_scope_applies: applies,
            ..Default::default()
        }),
        payload_type: payload_type.into(),
        payload: Vec::new(),
    };
    let asked = Verified::Sender(Sender {
        name: name.into(),
        class: class_of(name),
    });
    let handler = handler.clone();
    tokio::task::spawn_blocking(move || within(asked, || handler(envelope)).err())
        .await
        .unwrap()
}

/// Whether a refusal is the one of a command saying no scope applies.
fn unscoped(refusal: &Option<String>) -> bool {
    refusal.as_deref().is_some_and(|words| {
        read_refusal_status(words).is_some_and(|(status, fields, _)| {
            status == RefusalStatus::PermissionDenied && fields == ["account_scope_applies"]
        })
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plugins_command_by_id_alone_saying_no_scope_applies_is_refused_and_no_other_is() {
    let offered = Arc::new(Offered::default());
    let clock = Arc::new(meridian_clock::ManualClock::at(1_760_000_000_000_000_000));
    let bus = Arc::new(Bus::single("book-test-1", offered.clone(), clock));
    let store = Arc::new(MemoryStore::new());
    crate::service::serve(bus.clone(), store.clone(), bus.clock());
    let before = format!("{:?}", store.heads().unwrap());

    // Each handler's own type, by its refusal of another.
    let handlers = offered.any.lock().unwrap().clone();
    let mut types = BTreeMap::new();
    for (topic, handler) in &handlers {
        let words = refused(handler, topic, "none", "oems-1", true).await;
        let named = words.as_deref().and_then(|words| {
            let (named, _) = words.strip_prefix("expected ")?.split_once(',')?;
            Some(named.to_string())
        });
        if let Some(named) = named {
            types.insert(named, (topic, handler));
        }
    }
    for listed in BY_ID_ALONE {
        let (topic, handler) = types[listed];
        let words = refused(handler, topic, listed, "oems-1", false).await;
        assert!(unscoped(&words), "{listed}: {words:?}");
    }
    assert_eq!(format!("{:?}", store.heads().unwrap()), before);
    for listed in BY_ID_ALONE {
        let (topic, handler) = types[listed];
        // Its scope said, an empty one too, or a component's own: its
        // handler's to answer.
        for (name, applies) in [("oems-1", true), ("dashboard", false)] {
            let words = refused(handler, topic, listed, name, applies).await;
            assert!(!unscoped(&words), "{listed} {name}: {words:?}");
        }
    }
    // One that names its account, a fact's report included, and a read.
    let others = types.iter().filter(|(t, _)| !BY_ID_ALONE.contains(&&***t));
    let mut asked = 0;
    for (other, (topic, handler)) in others {
        let words = refused(handler, topic, other, "oems-1", false).await;
        assert!(!unscoped(&words), "{other}: {words:?}");
        asked += 1;
    }
    assert!(types.contains_key("meridian.v1.ReportExecutionRequest"));
    assert!(asked > 20, "{asked}");
}
