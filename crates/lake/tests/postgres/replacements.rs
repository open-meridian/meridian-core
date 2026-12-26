//! A replacement the lake never heard, asked of the instrument store and
//! kept in each of two lake databases.

use meridian_changes::scratch::silence::Silence;
use meridian_domain::v1::{InstrumentRecord, InstrumentReplacedEvent, ListPricesReply};
use meridian_domain::v1::{
    ListPricesRequest, ListReplacementsReply, ListReplacementsRequest, SourceChoice,
};
use meridian_lake::service;
use prost::Message;

use super::*;

/// The instrument store lists each of `replaced` as `INS-STAYS`, on one page.
fn listed(bus: &meridian_bus::Bus, replaced: &[String]) {
    let last = replaced.len() as i64;
    let events = (1..)
        .zip(replaced)
        .map(|(sequence, old)| InstrumentReplacedEvent {
            replaced_instrument_id: old.clone(),
            instrument: Some(InstrumentRecord {
                instrument_id: "INS-STAYS".into(),
                ..Default::default()
            }),
            sequence,
            ..Default::default()
        });
    let events: Vec<_> = events.collect();
    bus.serve(service::LIST_REPLACEMENTS, move |envelope| {
        let asked = ListReplacementsRequest::decode(&envelope.payload[..]).unwrap();
        let since = events.iter().filter(|e| e.sequence > asked.after_sequence);
        let reply = ListReplacementsReply {
            replacements: since.cloned().collect(),
            sequence: last,
        };
        Ok((
            "meridian.v1.ListReplacementsReply".into(),
            reply.encode_to_vec(),
        ))
    });
}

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
    listed(&bus, std::slice::from_ref(&old));
    let sources = SourceChoice {
        named_datasets: vec![theirs.clone()],
        ..Default::default()
    };
    let read = || closes_read(runtime.handle(), &bus, sources.clone(), "INS-STAYS");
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

/// The subjects of the closes a read by `subject` answers, as recorded.
fn closes_read(
    runtime: &tokio::runtime::Handle,
    bus: &meridian_bus::Bus,
    sources: SourceChoice,
    subject: &str,
) -> Vec<String> {
    let asked = ListPricesRequest {
        subjects: vec![SubjectRef {
            entity_id: subject.into(),
            ..Default::default()
        }],
        sources: Some(sources),
        business_date: "2026-10-07".into(),
        ..Default::default()
    };
    let kind = "meridian.v1.ListPricesRequest";
    let within = Some(std::time::Duration::from_secs(10));
    let (_, payload) = runtime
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
    let mut subjects: Vec<String> = subjects
        .map(|meta| meta.subjects[0].entity_id.clone())
        .collect();
    subjects.sort();
    subjects
}

#[test]
fn a_chain_of_replacements_is_read_whole_over_two_databases() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _entered = runtime.enter();
    let chain = ["INS-1", "INS-2", "INS-3", "INS-4"].map(unique);
    let (_urls, zero, ours, theirs) = tokio::task::block_in_place(|| {
        let urls = two_databases();
        let (ours, theirs) = (owned_by(0), owned_by(1));
        let (zero, one) = (spread(&urls, 0), spread(&urls, 1));
        zero.adopt().unwrap();
        one.adopt().unwrap();
        // The first and the third in one database, the others in the other.
        for (i, subject) in chain.iter().enumerate() {
            let (store, dataset) = [(&one, &theirs), (&zero, &ours)][i % 2];
            let row = close(dataset, subject, subject, "2026-10-07", 20);
            store.record(dataset, vec![row], 1_000).unwrap();
        }
        for step in chain.windows(2) {
            zero.keep_alias(&step[0], &step[1], 1_000).unwrap();
        }
        (urls, Arc::new(zero), ours, theirs)
    });
    let store: Arc<dyn Store> = zero.clone();
    let (bus, lake) = ha_lake_on(
        Arc::new(meridian_bus::MemoryBackend::new()),
        store,
        meridian_changes::groups::Groups::new(0, 2).unwrap(),
        "lake-0",
        &theirs,
    );
    let mut prices = kept(&[&ours, &theirs]);
    for dataset in &mut prices.datasets {
        dataset.declaration.as_mut().unwrap().data_types = vec!["meridian.v1.Price".into()];
    }
    lake.configured(&prices);
    let sources = SourceChoice {
        side_by_side: true,
        ..Default::default()
    };
    let read = |subject| closes_read(runtime.handle(), &bus, sources.clone(), subject);
    tokio::task::block_in_place(|| {
        assert_eq!(read(&chain[3]), chain, "three steps");
        assert_eq!(read(&chain[2]), chain[..3], "replaced since");
        for database in 0..2 {
            let kept = zero.database(database).aliases().unwrap();
            assert_eq!(kept[&chain[0]], chain[1], "as kept, in {database}");
        }
    });
}

/// Each alias a page missed waited for the silent database in turn, and the
/// sweep's other work behind them.
#[test]
fn a_page_missed_is_kept_beside_a_silent_database_in_one_wait() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _entered = runtime.enter();
    let missed: Vec<String> = (0..50).map(|n| unique(&format!("LCL-{n}"))).collect();
    let (urls, silence, zero) = tokio::task::block_in_place(|| {
        let urls = two_databases();
        spread(&urls, 1).adopt().unwrap();
        let silence = Silence::before(&urls[1]);
        let zero = spread(&[urls[0].to_string(), silence.through(&urls[1])], 0);
        zero.adopt().unwrap();
        (urls, silence, Arc::new(zero))
    });
    let (bus, lake) = ha_lake_on(
        Arc::new(meridian_bus::MemoryBackend::new()),
        zero.clone(),
        meridian_changes::groups::Groups::new(0, 2).unwrap(),
        "lake-0",
        &owned_by(0),
    );
    listed(&bus, &missed);
    tokio::task::block_in_place(|| {
        silence.falls();
        let begun = std::time::Instant::now();
        lake.keep_listed();
        let took = begun.elapsed();
        silence.ends();
        let again = spread(&urls, 0);
        let kept = |database| again.database(database).aliases().unwrap();
        let at_home = kept(0);
        assert!(missed.iter().all(|old| at_home[old] == "INS-STAYS"));
        assert!(took < std::time::Duration::from_secs(5), "{took:?}");
        // What it did not take, the next reconcile copies.
        again.reconcile().unwrap();
        assert_eq!(kept(1), at_home);
    });
}

/// A replacement heard again by another record, one database without the
/// first: `ON CONFLICT DO NOTHING` would keep there what was heard for good.
#[test]
fn one_heard_by_another_record_is_copied_as_database_0_holds_it() {
    let urls = two_databases();
    spread(&urls, 1).adopt().unwrap();
    let zero = spread(&urls, 0);
    zero.adopt().unwrap();
    let old = unique("LCL-OLD");
    zero.database(0)
        .keep_alias(&old, "INS-FIRST", 1_000)
        .unwrap();
    let kept = |database| zero.database(database).alias_rows().unwrap();
    assert_eq!(kept(1), []);
    zero.keep_alias(&old, "INS-SECOND", 2_000).unwrap();
    let first = [(old, "INS-FIRST".to_string(), 1_000)];
    assert_eq!(kept(0), first);
    assert_eq!(kept(1), first, "as database 0 holds it, not as heard");
}
