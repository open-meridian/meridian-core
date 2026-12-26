//! A replacement the lake never heard, asked of the instrument store and
//! kept in each of two lake databases.

use meridian_domain::v1::{InstrumentRecord, InstrumentReplacedEvent, ListPricesReply};
use meridian_domain::v1::{ListPricesRequest, ListReplacementsReply, ListReplacementsRequest};
use meridian_lake::service;
use prost::Message;

use super::*;

#[test]
fn a_replacement_never_heard_is_kept_in_both_databases_and_read_by() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _entered = runtime.enter();
    let (urls, theirs, old) = tokio::task::block_in_place(|| {
        let urls = two_databases();
        let (theirs, old) = (owned_by(1), unique("LCL-OLD"));
        let one = spread(&urls, 1);
        one.adopt().unwrap();
        let row = close(&theirs, "a", &old, "2026-10-07", 20);
        one.record(&theirs, vec![row], 1_000).unwrap();
        (urls, theirs, old)
    });
    let zero = tokio::task::block_in_place(|| {
        let zero = spread(&urls, 0);
        zero.adopt().unwrap();
        Arc::new(zero)
    });
    let groups = meridian_changes::groups::Groups::new(0, 2).unwrap();
    let store: Arc<dyn Store> = zero.clone();
    let (bus, lake) = ha_lake_on(
        Arc::new(meridian_bus::MemoryBackend::new()),
        store,
        groups,
        "lake-0",
        &theirs,
    );
    let mut prices = kept(&[&theirs]);
    let declaration = prices.datasets[0].declaration.as_mut().unwrap();
    declaration.data_types = vec!["meridian.v1.Price".into()];
    lake.configured(&prices);
    let replaced = old.clone();
    bus.serve(service::LIST_REPLACEMENTS, move |envelope| {
        let asked = ListReplacementsRequest::decode(&envelope.payload[..]).unwrap();
        let event = InstrumentReplacedEvent {
            replaced_instrument_id: replaced.clone(),
            instrument: Some(InstrumentRecord {
                instrument_id: "INS-STAYS".into(),
                ..Default::default()
            }),
            sequence: 1,
            ..Default::default()
        };
        let reply = ListReplacementsReply {
            replacements: (asked.after_sequence == 0)
                .then_some(event)
                .into_iter()
                .collect(),
            sequence: 1,
        };
        Ok((
            "meridian.v1.ListReplacementsReply".into(),
            reply.encode_to_vec(),
        ))
    });
    let handle = runtime.handle().clone();
    // The closes a read by the record that stays answers, as recorded.
    let read = || {
        let asked = ListPricesRequest {
            subjects: vec![SubjectRef {
                entity_id: "INS-STAYS".into(),
                ..Default::default()
            }],
            sources: Some(meridian_domain::v1::SourceChoice {
                named_datasets: vec![theirs.clone()],
                ..Default::default()
            }),
            business_date: "2026-10-07".into(),
            ..Default::default()
        };
        let kind = "meridian.v1.ListPricesRequest";
        let within = Some(std::time::Duration::from_secs(10));
        let (_, payload) = handle
            .block_on(bus.call(
                service::LIST_PRICES,
                kind,
                asked.encode_to_vec(),
                None,
                within,
            ))
            .unwrap();
        let prices = ListPricesReply::decode(&payload[..]).unwrap().prices;
        let subjects = prices.into_iter().filter_map(|price| price.meta);
        subjects
            .map(|meta| meta.subjects[0].entity_id.clone())
            .collect::<Vec<_>>()
    };
    tokio::task::block_in_place(|| {
        assert_eq!(read(), Vec::<String>::new());
        lake.keep_listed();
        for database in 0..2 {
            let kept = zero.database(database).aliases().unwrap();
            assert_eq!(kept[&old], "INS-STAYS", "in database {database}");
        }
        assert_eq!(read(), std::slice::from_ref(&old));
    });
}
