//! Contract v31's further envelope fields reach the answering component as
//! the caller gave them, through each hop the bus stamps: never dropped,
//! whether or not anything reads them yet.

use std::sync::Arc;

use meridian_pb::v1::{MessageMeta, RoutedToken, SubjectKind, Watermark};
use prost::Message;

use super::{Bus, Stamp};
use crate::read_after::Session;
use crate::MemoryBackend;

/// A stamp with every field contract v31 adds to the envelope set, and the
/// person kind it adds beside them.
fn stamp() -> Stamp {
    Stamp {
        acting_for_subject: "https://directory.example.org|8812".into(),
        acting_for_kind: SubjectKind::Person as i32,
        deadline_ns: 1_900_000_000_000_000_000,
        shard_generation: 7,
        routed_tokens: vec![
            RoutedToken {
                generation: 7,
                epoch: 41,
                item: "ACC-1".into(),
            },
            RoutedToken {
                generation: 3,
                epoch: 9,
                item: "fx.spot".into(),
            },
        ],
        publisher_sequence: 12,
        previous_sequence: 11,
        acting_for_assertion: vec![0x0a, 0x03, b'a', b'c', b't'],
        scope_statement: vec![0x12, 0x05, b's', b'c', b'o', b'p', b'e'],
        ..Stamp::default()
    }
}

/// What a sidecar's session has seen: a read is stamped again with it, the
/// re-stamp a sidecar makes on each of its plugin's reads.
struct Seen;

impl Session for Seen {
    fn read_after(&self, _domain: &str) -> Option<Watermark> {
        Some(Watermark::default())
    }
    fn answered(&self, _topic: &str, _payload_type: &str, _payload: &[u8]) {}
    fn delivered(&self, _topic: &str, _partition: &str, _sequence: u64) {}
}

fn bus(instance: &str, backend: &Arc<MemoryBackend>) -> Bus {
    Bus::single(
        instance,
        Arc::clone(backend) as Arc<dyn crate::Backend>,
        Arc::new(meridian_clock::ManualClock::at(1_000)),
    )
}

/// Serve `topic` on `bus`, answering with the meta it was asked with.
fn answer_with_the_meta(bus: &Bus, topic: &str) {
    bus.serve(topic, |envelope| {
        Ok((
            "meridian.v1.MessageMeta".into(),
            envelope.meta.unwrap_or_default().encode_to_vec(),
        ))
    });
}

fn the_new_fields(meta: &MessageMeta) -> Stamp {
    Stamp {
        acting_for_subject: meta.acting_for_subject.clone(),
        acting_for_kind: meta.acting_for_kind,
        deadline_ns: meta.deadline_ns,
        shard_generation: meta.shard_generation,
        routed_tokens: meta.routed_tokens.clone(),
        publisher_sequence: meta.publisher_sequence,
        previous_sequence: meta.previous_sequence,
        acting_for_assertion: meta.acting_for_assertion.clone(),
        scope_statement: meta.scope_statement.clone(),
        ..Stamp::default()
    }
}

#[tokio::test]
async fn a_sidecars_restamped_read_carries_every_new_field_unchanged() {
    let backend = Arc::new(MemoryBackend::new());
    let sidecar = bus("sidecar-1", &backend);
    sidecar.reads_after().set_session(Arc::new(Seen));
    let topic = "platform.street.query.list-custodial-positions";
    answer_with_the_meta(&sidecar, topic);

    let (_, asked) = sidecar
        .call_stamped(topic, "", Vec::new(), None, None, &stamp())
        .await
        .expect("answered");
    let meta = MessageMeta::decode(asked.as_slice()).expect("a meta");

    assert!(meta.read_after.is_some(), "the session's re-stamp ran");
    assert_eq!(the_new_fields(&meta), stamp());
}

#[tokio::test]
async fn a_stamped_command_carries_every_new_field_and_so_does_its_envelope_on_the_wire() {
    let backend = Arc::new(MemoryBackend::new());
    let sidecar = bus("sidecar-1", &backend);
    let topic = "platform.street.command.record-holding";
    let heard = Arc::new(std::sync::Mutex::new(None));
    let hearing = Arc::clone(&heard);
    sidecar.serve(topic, move |envelope| {
        *hearing.lock().expect("not poisoned") = Some(envelope);
        Ok((String::new(), Vec::new()))
    });

    sidecar
        .call_stamped(topic, "", Vec::new(), None, None, &stamp())
        .await
        .expect("answered");
    let envelope = heard.lock().expect("not poisoned").take().expect("heard");
    let meta = envelope.meta.clone().expect("a meta");
    assert_eq!(meta.publisher_instance_id, "sidecar-1");
    assert_eq!(the_new_fields(&meta), stamp());

    // The broker carries the envelope as its bytes, which an answering
    // process reads back whole.
    let carried = meridian_domain::v1::Envelope::decode(envelope.encode_to_vec().as_slice())
        .expect("an envelope");
    assert_eq!(carried, envelope);
}
