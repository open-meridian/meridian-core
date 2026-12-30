//! The raw record a venue's fact names, held to the plugin that sent it.

use meridian_bus::sender::{stamped, Field};
use meridian_bus::Envelope;
use meridian_pb::v1::RawRecordRef;

/// Whether `raw`, at `path` in the request `envelope` carries, is its
/// sender's own (M5 3.4, step 6), asked once the request is decoded and
/// before anything is looked up: an unscoped read of the book of no account
/// is answered by it. Else its refusal, naming its instance's path. One that
/// names no instance passes, and is nobody's: a sidecar fills its own, and
/// one of the release before fills none.
pub(crate) fn own_raw_record(
    envelope: &Envelope,
    path: &str,
    raw: Option<&RawRecordRef>,
) -> Result<(), String> {
    let Some(raw) = raw.filter(|raw| !raw.instance_id.is_empty()) else {
        return Ok(());
    };
    stamped(
        envelope.meta.as_ref(),
        || format!("{path}.instance_id"),
        Field::Instance(&raw.instance_id),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use meridian_bus::{Bus, BusError, MemoryBackend};
    use meridian_domain::v1::*;
    use meridian_pb::v1::RefusalReason;
    use prost::Message;

    use super::*;

    /// Every request the book serves that carries one and may keep it. A
    /// proposed event may carry none (`crate::lifecycle::propose`).
    #[tokio::test(flavor = "multi_thread")]
    async fn each_request_naming_anothers_raw_record_is_refused() {
        let clock = Arc::new(meridian_clock::ManualClock::at(1_760_000_000_000_000_000));
        let bus = Bus::single("fix-1", Arc::new(MemoryBackend::new()), clock);
        let bus = Arc::new(bus);
        let store = Arc::new(crate::memory::MemoryStore::new());
        crate::service::serve(bus.clone(), store, bus.clock());
        for named in ["fix-2", "fix-1", ""] {
            let raw_record = Some(RawRecordRef {
                instance_id: named.into(),
                key: "orders/1".into(),
            });
            macro_rules! sent {
                ($topic:literal, $request:ident) => {{
                    let request = $request {
                        raw_record: raw_record.clone(),
                        ..Default::default()
                    };
                    sent!($topic, $request, request, "raw_record.instance_id")
                }};
                ($topic:literal, $request:ident, $message:expr, $path:literal) => {{
                    let topic = concat!("platform.book.command.", $topic);
                    let kind = concat!("meridian.v1.", stringify!($request));
                    let bytes = $message.encode_to_vec();
                    let words = match bus.call(topic, kind, bytes, None, None).await {
                        Err(BusError::HandlerFailed { detail, .. }) => detail,
                        Err(other) => panic!("{topic}: {other}"),
                        Ok(_) => String::new(),
                    };
                    let refused = meridian_bus::read_refusal(&words).map(|(reason, _)| reason)
                        == Some(RefusalReason::SenderMismatch as i32);
                    assert_eq!(refused, named == "fix-2", "{topic} {named}: {words}");
                    if refused {
                        assert_eq!(meridian_bus::refusal_fields(&words), [$path], "{topic}");
                    }
                }};
            }
            sent!("report-placement", ReportPlacementRequest);
            sent!("report-placement-quote", ReportPlacementQuoteRequest);
            sent!("report-execution", ReportExecutionRequest);
            sent!("report-charge", ReportChargeRequest);
            sent!("report-value-date-roll", ReportValueDateRollRequest);
            sent!("record-locate", RecordLocateRequest);
            sent!("report-give-up", ReportGiveUpRequest);
            let event = RecordLifecycleEventRequest {
                event: Some(LifecycleEvent {
                    raw_record: raw_record.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            };
            sent!(
                "record-lifecycle-event",
                RecordLifecycleEventRequest,
                event,
                "event.raw_record.instance_id"
            );
        }
    }
}
