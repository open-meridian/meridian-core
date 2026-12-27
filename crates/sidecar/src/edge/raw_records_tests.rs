//! The eight requests to the book that carry a raw record, sent through the
//! typed path as the operations send them, against a stand-in that keeps
//! what reaches it.

use std::sync::{Arc, Mutex};

use meridian_bus::{Bus, MemoryBackend};
use meridian_domain::v1::{
    LifecycleEvent, PluginConfiguration, RecordLifecycleEventRequest, RecordLocateRequest,
    ReportChargeRequest, ReportExecutionRequest, ReportGiveUpRequest, ReportPlacementQuoteRequest,
    ReportPlacementRequest, ReportValueDateRollRequest,
};
use meridian_pb::v1::sidecar_service_server::SidecarService;
use meridian_pb::v1::{RawRecordRef, RegisterRequest};
use prost::Message;
use tonic::Request;

use crate::grants::Contract;
use crate::service::{Identity, Sidecar};

const ACTS: [&str; 8] = [
    "report-placement",
    "report-placement-quote",
    "report-execution",
    "report-charge",
    "report-value-date-roll",
    "record-locate",
    "report-give-up",
    "record-lifecycle-event",
];

const PRINCIPALS: &str = "name\tkind\nconnectivity\trole\nbor\tcomponent\n";

/// The sidecar of `fix-1`, and each payload the book was sent.
async fn registered() -> (Sidecar, Arc<Mutex<Vec<Vec<u8>>>>) {
    let mut table = String::from("topic\tkind\tpublisher\tsubscriber\n");
    for act in ACTS {
        table += &format!("platform.book.command.{act}\tcommand\tconnectivity\tbor\n");
    }
    let clock = Arc::new(meridian_clock::ManualClock::at(1_790_000_000_000_000_000));
    let bus = Arc::new(Bus::single("fix-1", Arc::new(MemoryBackend::new()), clock));
    bus.serve(crate::configuration::PLUGIN_CONFIGURATION, |_| {
        let configuration = PluginConfiguration {
            plugin_instance_id: "fix-1".into(),
            ..Default::default()
        };
        Ok((
            "meridian.v1.PluginConfiguration".into(),
            configuration.encode_to_vec(),
        ))
    });
    let sent = Arc::new(Mutex::new(Vec::new()));
    for act in ACTS {
        let keeping = Arc::clone(&sent);
        bus.serve(&format!("platform.book.command.{act}"), move |envelope| {
            keeping.lock().unwrap().push(envelope.payload.clone());
            Ok(("meridian.v1.FactReply".into(), Vec::new()))
        });
    }
    let sidecar = Sidecar::under(
        &Contract::parse(&table, PRINCIPALS).unwrap(),
        bus,
        "DEP-test",
        Identity::new("fix-1", vec!["connectivity".into()]),
    );
    let reply = sidecar
        .register(Request::new(RegisterRequest {
            schema_version: "v31".into(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(reply.admitted, "{}", reply.refusal_reason);
    (sidecar, sent)
}

/// A raw record naming no instance leaves with the sidecar's own, the same
/// bytes at a re-send; one naming its own is sent as it is; one naming
/// another's is refused here, and nothing is sent. Its key's length is not
/// held here.
#[tokio::test]
async fn a_raw_record_on_a_request_to_the_book_is_the_senders_own() {
    let (sidecar, sent) = registered().await;
    macro_rules! each {
        ($($act:literal $request:ident $path:literal $of:expr;)*) => {$(
            let of: fn(Option<RawRecordRef>) -> $request = $of;
            let topic = concat!("platform.book.command.", $act);
            let kind = concat!("meridian.v1.", stringify!($request));
            let named = |instance: &str| Some(RawRecordRef {
                instance_id: instance.into(),
                key: "k".repeat(4096),
            });
            for said in ["", "", "fix-1"] {
                sidecar
                    .command_typed::<_, ()>(topic, kind, of(named(said)), None, None)
                    .await
                    .unwrap_or_else(|refused| panic!("{topic} {said:?}: {refused}"));
                let left = sent.lock().unwrap().pop().expect("it was sent");
                assert_eq!(left, of(named("fix-1")).encode_to_vec(), "{topic} {said:?}");
            }
            let refused = sidecar
                .command_typed::<_, ()>(topic, kind, of(named("fix-2")), None, None)
                .await
                .expect_err(topic);
            assert_eq!(
                refused.message(),
                concat!(
                    $path,
                    ".instance_id names fix-2, and a plugin references only its own raw records"
                ),
            );
            sidecar
                .command_typed::<_, ()>(topic, kind, of(None), None, None)
                .await
                .unwrap_or_else(|refused| panic!("{topic}: {refused}"));
            let left = sent.lock().unwrap().pop().expect("it was sent");
            assert_eq!(left, of(None).encode_to_vec(), "{topic}: one absent stays absent");
            assert!(sent.lock().unwrap().is_empty(), "{topic}");
        )*};
    }
    each! {
        "report-placement" ReportPlacementRequest "raw_record"
            |raw_record| ReportPlacementRequest { raw_record, ..Default::default() };
        "report-placement-quote" ReportPlacementQuoteRequest "raw_record"
            |raw_record| ReportPlacementQuoteRequest { raw_record, ..Default::default() };
        "report-execution" ReportExecutionRequest "raw_record"
            |raw_record| ReportExecutionRequest { raw_record, ..Default::default() };
        "report-charge" ReportChargeRequest "raw_record"
            |raw_record| ReportChargeRequest { raw_record, ..Default::default() };
        "report-value-date-roll" ReportValueDateRollRequest "raw_record"
            |raw_record| ReportValueDateRollRequest { raw_record, ..Default::default() };
        "record-locate" RecordLocateRequest "raw_record"
            |raw_record| RecordLocateRequest { raw_record, ..Default::default() };
        "report-give-up" ReportGiveUpRequest "raw_record"
            |raw_record| ReportGiveUpRequest { raw_record, ..Default::default() };
        "record-lifecycle-event" RecordLifecycleEventRequest "event.raw_record"
            |raw_record| RecordLifecycleEventRequest {
                event: Some(LifecycleEvent { raw_record, ..Default::default() }),
                ..Default::default()
            };
    }
}
