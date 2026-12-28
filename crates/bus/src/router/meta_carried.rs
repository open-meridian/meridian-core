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
        // By the clock [`bus`] keeps, inside its default wait.
        deadline_ns: 2_000_000_000,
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

/// Contract 31, row 1 (P31b-2): a request core sends carries its deadline
/// beside its sending -- when its caller stops waiting, by the bus's own
/// clock. An event is awaited by nobody and carries none.
#[tokio::test]
async fn a_request_carries_its_deadline_beside_its_sending_and_an_event_none() {
    let backend = Arc::new(MemoryBackend::new());
    let core = bus("dashboard-1", &backend);
    let topic = "platform.street.query.list-custodial-positions";
    answer_with_the_meta(&core, topic);
    let asked = |answer: (String, Vec<u8>)| MessageMeta::decode(answer.1.as_slice()).unwrap();

    let waited = asked(core.call(topic, "", Vec::new(), None, None).await.unwrap());
    assert_eq!(waited.published_at_ns, 1_000);
    assert_eq!(
        waited.deadline_ns,
        1_000 + 5_000_000_000,
        "the bus's default wait"
    );

    let shorter = asked(
        core.call(
            topic,
            "",
            Vec::new(),
            None,
            Some(std::time::Duration::from_millis(250)),
        )
        .await
        .unwrap(),
    );
    assert_eq!(shorter.deadline_ns, 1_000 + 250_000_000);

    let event = "platform.street.event.custodial-position-changed";
    let mut heard = core.subscribe_every(event);
    core.publish(event, "", Vec::new(), None, None).unwrap();
    let published = heard
        .recv()
        .await
        .expect("heard")
        .envelope
        .meta
        .expect("a meta");
    assert_eq!(published.deadline_ns, 0);
}

/// A stamp's own deadline ends a request no later than this hop's wait does,
/// and ends its asker's wait with it where it is the sooner (M3 4.4).
#[tokio::test]
async fn a_stamps_deadline_is_carried_no_later_than_the_hops_own_wait() {
    let backend = Arc::new(MemoryBackend::new());
    let sidecar = bus("sidecar-1", &backend);
    let topic = "platform.street.query.list-custodial-positions";
    answer_with_the_meta(&sidecar, topic);
    let second = std::time::Duration::from_secs(1);
    for (stamped, carried) in [
        (0, 1_000_001_000),
        (500_000_000, 500_000_000),
        (1_900_000_000_000_000_000, 1_000_001_000),
    ] {
        let stamp = Stamp {
            deadline_ns: stamped,
            ..Stamp::default()
        };
        let (_, asked) = sidecar
            .call_stamped(topic, "", Vec::new(), None, Some(second), &stamp)
            .await
            .expect("answered");
        let meta = MessageMeta::decode(asked.as_slice()).expect("a meta");
        assert_eq!(meta.deadline_ns, carried, "of {stamped}");
    }
}

/// Contract 31, row 74 (P31b-2): a request core sends for a person names
/// them as one (SUBJECT_KIND_PERSON); a service account's given kind, and a
/// request for nobody, are stamped as before. Every reader still reads a
/// person so.
#[tokio::test]
async fn a_request_for_a_person_is_stamped_as_a_persons() {
    let backend = Arc::new(MemoryBackend::new());
    let core = bus("dashboard-1", &backend);
    let topic = "platform.street.query.list-custodial-positions";
    answer_with_the_meta(&core, topic);
    let kind_for = |stamp: Stamp| {
        let core = &core;
        async move {
            let (_, asked) = core
                .call_stamped(topic, "", Vec::new(), None, None, &stamp)
                .await
                .unwrap();
            MessageMeta::decode(asked.as_slice()).unwrap()
        }
    };
    let person = "https://directory.example.org|8812";

    let (_, asked) = core
        .call_for(topic, "", Vec::new(), None, None, person)
        .await
        .unwrap();
    let meta = MessageMeta::decode(asked.as_slice()).unwrap();
    assert_eq!(meta.acting_for_kind, SubjectKind::Person as i32);
    assert!(!meridian_domain::is_service_account(
        &meta.acting_for_subject,
        meta.acting_for_kind,
        &meta.owner_subject
    ));

    let unchanged = [
        (Stamp::default(), SubjectKind::Unspecified),
        (
            Stamp {
                acting_for_subject: "SA-7".into(),
                acting_for_kind: SubjectKind::ServiceAccount as i32,
                owner_subject: "local|ada".into(),
                ..Stamp::default()
            },
            SubjectKind::ServiceAccount,
        ),
    ];
    for (stamp, kind) in unchanged {
        let meta = kind_for(stamp.clone()).await;
        assert_eq!(meta.acting_for_kind, kind as i32, "{stamp:?}");
    }
}

/// Contract 31, row 74 (review-p31b-2 F2): `SUBJECT_KIND_UNSPECIFIED` means
/// nobody, so a request core sends for a service account named only by its
/// `SA-` subject, or by an owner beside its subject, names it as one
/// (SUBJECT_KIND_SERVICE_ACCOUNT), never unspecified with a subject.
#[tokio::test]
async fn a_request_for_a_service_account_named_by_its_subject_or_owner_is_stamped_as_one() {
    let backend = Arc::new(MemoryBackend::new());
    let core = bus("dashboard-1", &backend);
    let topic = "platform.street.query.list-custodial-positions";
    answer_with_the_meta(&core, topic);
    let named = [
        Stamp {
            acting_for_subject: "SA-7".into(),
            ..Stamp::default()
        },
        Stamp {
            acting_for_subject: "https://directory.example.org|8812".into(),
            owner_subject: "local|ada".into(),
            ..Stamp::default()
        },
    ];
    for stamp in named {
        let (_, asked) = core
            .call_stamped(topic, "", Vec::new(), None, None, &stamp)
            .await
            .unwrap();
        let meta = MessageMeta::decode(asked.as_slice()).unwrap();
        assert_eq!(
            meta.acting_for_kind,
            SubjectKind::ServiceAccount as i32,
            "{stamp:?}"
        );
        assert!(meridian_domain::is_service_account(
            &meta.acting_for_subject,
            meta.acting_for_kind,
            &meta.owner_subject
        ));
    }
}
