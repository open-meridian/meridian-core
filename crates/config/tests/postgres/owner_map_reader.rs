//! An asker's reader over the conductor's own answers (M5 5.1; v32 item 3):
//! a listing of several answers, with a split committed between two of them.

use super::super::assignment::item;
use super::super::ownership::{client, seed, take};
use super::super::store_at;
use super::mapped;
use meridian_bus::routing::{OwnerMap, OwnerMapReader, READ_OWNER_MAP};
use meridian_bus::sender::Verified;
use meridian_changes::owner_map::HEADROOM;
use meridian_changes::scratch::answered_here;
use meridian_changes::{assignment, seat};
use meridian_config::owner_map::answered;
use meridian_config::PostgresStore;
use meridian_domain::v1::ReadOwnerMapRequest;
use prost::Message;
use std::sync::{Arc, Mutex};

const PARENT: &str = "feed-1:daily/0000-7fff";
const CHILDREN: [&str; 2] = ["feed-1:daily/0000-3fff", "feed-1:daily/4000-7fff"];

/// [`PARENT`] split, as the record will write it: one transaction takes the
/// parent's row out and puts its children in its group at its epoch, each
/// with a change of its own, and none for the parent.
fn split(record: &mut postgres::Client) {
    let mut tx = record.transaction().unwrap();
    tx.batch_execute("SET LOCAL session_replication_role = replica")
        .unwrap();
    for child in CHILDREN {
        tx.batch_execute(&format!(
            "INSERT INTO ownership_assignment
             SELECT (jsonb_populate_record(a, jsonb_build_object('item', '{child}'))).*
               FROM ownership_assignment a WHERE a.store = 'lake' AND a.item = '{PARENT}';
             UPDATE ownership_change_head SET last_sequence = last_sequence + 1;
             INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
             SELECT h.last_sequence, clock_timestamp(), 'assignment:lake/{child}', NULL, 'split',
                    session_user, 'split'
               FROM ownership_change_head h"
        ))
        .unwrap();
    }
    tx.batch_execute(&format!(
        "DELETE FROM ownership_assignment WHERE store = 'lake' AND item = '{PARENT}'"
    ))
    .unwrap();
    tx.commit().unwrap();
}

/// The conductor's answers, each of a few entries, and the record split once
/// the parent was told: the reader holds both children and no parent, at the
/// position the last answer gave, and reads a take of a group on from there,
/// one past an answer too.
#[test]
fn a_reader_lists_across_answers_with_a_split_between_two() {
    let (url, store, mut record) = mapped("map_reader");
    let bus = Arc::new(meridian_bus::Bus::single(
        "conductor-1",
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    let told: Arc<Mutex<Vec<usize>>> = Arc::default();
    let (tells, other) = (Arc::clone(&told), Mutex::new(Some(client(&url))));
    bus.serve(READ_OWNER_MAP, move |envelope| {
        let request = ReadOwnerMapRequest::decode(envelope.payload.as_slice()).unwrap();
        let reply = answered(&store, &Verified::Here, &request, HEADROOM + 100)?;
        tells.lock().unwrap().push(reply.entries.len());
        if reply.entries.iter().any(|entry| entry.item == PARENT) {
            split(&mut other.lock().unwrap().take().expect("told once"));
        }
        Ok((
            "meridian.v1.ReadOwnerMapReply".into(),
            reply.encode_to_vec(),
        ))
    });
    let map = Arc::new(OwnerMap::new());
    let needs = || vec!["bor".to_string(), "lake".to_string()];
    let reader = OwnerMapReader::new(bus, Arc::clone(&map), Box::new(needs));
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(reader.read()).unwrap();

    let answers = std::mem::take(&mut *told.lock().unwrap());
    assert!(
        answers.len() > 3,
        "two answers of entries or more: {answers:?}"
    );
    assert_eq!(answers.last(), Some(&0));
    assert!(map.item("lake", PARENT).is_none(), "no parent held");
    for item in [
        CHILDREN[0],
        CHILDREN[1],
        "feed-1:daily/8000-ffff",
        "control",
    ] {
        assert_eq!(map.item("lake", item).expect(item).segment, "g0");
    }
    assert_eq!(map.item("bor", "P2").unwrap().segment, "g1");
    assert!(map.shape("lake").is_some() && map.shape("bor").is_some());

    let before = map.read_position().unwrap();
    let (_, epoch) = take(&mut record, "bor", 0, 2, (None, 4), "bor-0").unwrap();
    runtime.block_on(reader.read()).unwrap();
    let answers = std::mem::take(&mut *told.lock().unwrap());
    assert_eq!(answers, [2, 0], "P0 and P1 alone");
    assert_eq!(map.item("bor", "P0").unwrap().token.epoch, epoch as u64);
    assert_eq!(map.read_position().unwrap().sequence, before.sequence + 1);

    // The lake's five items, one change past one answer: read on inside it.
    let (_, epoch) = take(&mut record, "lake", 0, 1, (None, 2), "lake-0").unwrap();
    runtime.block_on(reader.read()).unwrap();
    let answers = std::mem::take(&mut *told.lock().unwrap());
    assert_eq!(answers.iter().sum::<usize>(), 5, "each once: {answers:?}");
    assert!(answers.len() > 2, "{answers:?}");
    for item in [CHILDREN[0], CHILDREN[1], "feed-1:minute", "control"] {
        assert_eq!(map.item("lake", item).unwrap().token.epoch, epoch as u64);
    }
    assert_eq!(map.read_position().unwrap().sequence, before.sequence + 2);
}

/// An asker of the record `store` keeps that needs `needs`, its map, and the
/// position each of its requests named since the last look.
fn asker(
    store: PostgresStore,
    needs: &'static [&'static str],
) -> (OwnerMapReader, Arc<OwnerMap>, Arc<Mutex<Vec<u64>>>) {
    let bus = Arc::new(meridian_bus::Bus::single(
        "conductor-1",
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    let asked: Arc<Mutex<Vec<u64>>> = Arc::default();
    let heard = Arc::clone(&asked);
    bus.serve(READ_OWNER_MAP, move |envelope| {
        let request = ReadOwnerMapRequest::decode(envelope.payload.as_slice()).unwrap();
        heard.lock().unwrap().push(request.after_map_position);
        let reply = answered(&store, &Verified::Here, &request, 1024 * 1024)?;
        Ok((
            "meridian.v1.ReadOwnerMapReply".into(),
            reply.encode_to_vec(),
        ))
    });
    let map = Arc::new(OwnerMap::new());
    let needs = move || needs.iter().map(|store| store.to_string()).collect();
    let reader = OwnerMapReader::new(bus, Arc::clone(&map), Box::new(needs));
    (reader, map, asked)
}

/// Until each store it may see has its seed passed, an asker is told no
/// shape, nor anything else: every read is refused, and asks from the first
/// entry. The first after the seed is read whole, and the next is read on.
#[test]
fn a_shape_is_told_from_the_first_read_after_its_stores_seed_passed() {
    let (url, store) = store_at("map_reader_unseeded");
    let mut record = client(&url);
    answered_here(&mut record);
    seed(&mut record, "bor", 1, 0, 4).unwrap();
    assignment::seed(&mut record, &item("bor", "P0"), 0, 0, 3).unwrap();
    record
        .execute("SELECT ownership_seed_seat('lake', 1, 0, 2::bigint)", &[])
        .unwrap();
    let (reader, map, asked) = asker(store, &["bor", "lake"]);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for _ in 0..2 {
        let unread = runtime.block_on(reader.read()).unwrap_err().to_string();
        assert!(unread.contains("seed for lake has not passed"), "{unread}");
        assert_eq!(map.read_position(), None);
        assert_eq!(std::mem::take(&mut *asked.lock().unwrap()), [0]);
    }

    seat::pass_seed(&mut record, "lake").unwrap();
    runtime.block_on(reader.read()).unwrap();
    assert!(map.shape("lake").is_some() && map.shape("bor").is_some());
    let read = map.read_position().unwrap().sequence;
    assert_eq!(std::mem::take(&mut *asked.lock().unwrap()), [0, read]);
    runtime.block_on(reader.read()).unwrap();
    assert_eq!(*asked.lock().unwrap(), [read], "read on, not whole");
}

/// A store an asker needs and may not see is never told a shape, whatever
/// has passed. One whole read finds that out, and those after it are read
/// on.
#[test]
fn a_store_needed_and_never_answered_is_settled_by_one_whole_read() {
    let (_url, store, _record) = mapped("map_reader_not_told");
    let (reader, map, asked) = asker(store, &["bor", "street"]);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(reader.read()).unwrap();
    let read = map.read_position().unwrap().sequence;
    assert_eq!(std::mem::take(&mut *asked.lock().unwrap()), [0, read]);
    runtime.block_on(reader.read()).unwrap();
    assert_eq!(*asked.lock().unwrap(), [read], "read on, not whole");
    assert!(map.shape("bor").is_some());
    assert_eq!(map.shape("street"), None);
}
