//! The book's and the conductor's reads of other stores' change logs,
//! against a real broker with the generated grants (review b2-part2a F1;
//! contract 32 row 32; M5 4.3, "who may send").
//!
//! Run by `make test-broker`, which starts the broker; no database. One
//! test, its parts in order, so no other test's server answers its asks.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_bus::{Bus, NatsBackend};
use prost::Message as _;

mod owners;

async fn runtime_bus(name: &str, sender: &str) -> Bus {
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL_RUNTIME")
        .expect("MERIDIAN_TEST_BROKER_URL_RUNTIME is not set; run `make test-broker`.");
    let backend = NatsBackend::connect(&url)
        .await
        .expect("could not reach the test broker as the runtime");
    let bus = Bus::single(name, Arc::new(backend), meridian_member::clock());
    bus.send_as(sender).unwrap();
    bus
}

/// One page of `domain`'s control partition: `changes` after sequence 0,
/// nothing after.
fn page(changes: &[meridian_changes::Change]) -> meridian_changes::ReadChangesReply {
    meridian_changes::ReadChangesReply {
        changes: changes.to_vec(),
        head: changes.last().map_or(0, |change| change.sequence),
        ..Default::default()
    }
}

/// A take's record in the lake's control partition.
fn took(sequence: u64, instance: &str, shard: u32, epoch: u64) -> meridian_changes::Change {
    meridian_changes::Change {
        sequence,
        kind: meridian_changes::shard_fence::CONTROL_SHARD_TOOK_OVER.to_string(),
        body: meridian_domain::v1::ShardTookOver {
            instance: instance.to_string(),
            shard,
            epoch,
            ..Default::default()
        }
        .encode_to_vec(),
        ..Default::default()
    }
}

/// Each store's change log served by the runtime as that store, answering
/// `changes` after sequence 0, and counting the asks it heard.
fn serve_logs(
    servers: &BTreeMap<&'static str, Bus>,
    changes: Vec<meridian_changes::Change>,
) -> Arc<Mutex<BTreeMap<&'static str, Arc<AtomicUsize>>>> {
    let heard = Arc::new(Mutex::new(BTreeMap::new()));
    for (domain, bus) in servers {
        let asked = Arc::new(AtomicUsize::new(0));
        heard.lock().unwrap().insert(*domain, Arc::clone(&asked));
        let changes = changes.clone();
        bus.serve(
            &meridian_changes::read_changes_topic(domain),
            move |envelope| {
                asked.fetch_add(1, Ordering::SeqCst);
                let request =
                    meridian_changes::ReadChangesRequest::decode(envelope.payload.as_slice())
                        .map_err(|failed| failed.to_string())?;
                let answered = if request.after_sequence == 0 {
                    page(&changes)
                } else {
                    page(&[])
                };
                Ok((
                    "meridian.v1.ReadChangesReply".to_string(),
                    answered.encode_to_vec(),
                ))
            },
        );
    }
    heard
}

fn asks(heard: &Arc<Mutex<BTreeMap<&'static str, Arc<AtomicUsize>>>>, domain: &str) -> usize {
    heard.lock().unwrap()[domain].load(Ordering::SeqCst)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_book_and_the_conductor_read_other_stores_change_logs_as_themselves() {
    // The runtime's four stores' change logs, each served as its own
    // component; the instrument store's by its own credential.
    let mut servers = BTreeMap::new();
    for (domain, component) in [
        ("lake", "lake"),
        ("book", "bor"),
        ("street", "street"),
        ("config", "conductor"),
    ] {
        servers.insert(
            domain,
            runtime_bus(&format!("{component}-serving"), component).await,
        );
    }
    let heard = serve_logs(
        &servers,
        vec![took(1, "custody-1", 0, 4), took(2, "custody-1", 0, 7)],
    );
    let instrument_url = std::env::var("MERIDIAN_TEST_BROKER_URL_INSTRUMENT")
        .expect("MERIDIAN_TEST_BROKER_URL_INSTRUMENT is not set; run `make test-broker`.");
    let instrument = Bus::single(
        "instrument-serving",
        Arc::new(NatsBackend::connect(&instrument_url).await.unwrap()),
        meridian_member::clock(),
    );
    let reference_asked = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&reference_asked);
    instrument.serve(
        &meridian_changes::read_changes_topic("reference"),
        move |_| {
            counted.fetch_add(1, Ordering::SeqCst);
            Ok((
                "meridian.v1.ReadChangesReply".to_string(),
                page(&[]).encode_to_vec(),
            ))
        },
    );
    tokio::time::sleep(Duration::from_millis(300)).await;

    // The book raises its plugin shard fences to the lake's records of the
    // takes (review c5a H1), asking as bor, as bor-bin's bus does.
    let book = runtime_bus("bor-asking", "bor").await;
    let epochs = meridian_member::shards::recorded_epochs(&book)
        .await
        .expect("the book read the lake's records of the takes");
    assert_eq!(epochs, BTreeMap::from([(("custody-1".to_string(), 0), 7)]));

    // The conductor's Resilience history reads every store's control
    // partition, asking as the conductor: the lake's, the book's and the
    // street's are granted (row 32), and its own config's.
    let conductor = runtime_bus("conductor-asking", "conductor").await;
    let before: BTreeMap<&str, usize> = ["lake", "book", "street", "config"]
        .into_iter()
        .map(|domain| (domain, asks(&heard, domain)))
        .collect();
    meridian_member::resilience::History::default()
        .catch_up(&conductor)
        .await;
    for (domain, was) in before {
        assert!(
            asks(&heard, domain) > was,
            "the conductor's read of the {domain} store's change log was not delivered"
        );
    }
    // Known gap (review b2-part2a F1; the CTO's F1 check, section 3): the
    // conductor holds no grant on the instrument store's change log, so
    // the history carries none of its takeovers where there is a broker.
    // Granting it is a separate proposal; this assertion changes with it.
    assert_eq!(reference_asked.load(Ordering::SeqCst), 0);

    // No asker beyond the row's: the runtime asking the lake's log as the
    // street is refused, and nothing reaches the lake.
    let street = runtime_bus("street-asking", "street").await;
    let was = asks(&heard, "lake");
    let refused = street
        .call(
            &meridian_changes::read_changes_topic("lake"),
            "meridian.v1.ReadChangesRequest",
            meridian_changes::ReadChangesRequest::default().encode_to_vec(),
            None,
            Some(Duration::from_secs(1)),
        )
        .await;
    assert!(refused.is_err(), "the street asked the lake's change log");
    assert_eq!(
        asks(&heard, "lake"),
        was,
        "the street's ask reached the lake"
    );
}
