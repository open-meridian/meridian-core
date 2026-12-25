//! What a read's answer and its `read_after` ask of the lake's heads: those
//! of the datasets it names, where the ownership record names them, and no
//! other (M2 6.2). A database silent holds only the reads of what it keeps.

use super::super::moves::opener;
use super::super::reads::{failed_over, moved_away, reader};
use super::*;
use prost::Message;

/// A dataset in each of two databases, a trade in each, served by a member
/// that reads both, and the second's subject.
struct Served {
    lake: Lake,
    _record: Swept,
    bus: Arc<meridian_bus::Bus>,
    near: (String, String),
    far: (String, String),
}

fn served(tag: &str) -> Served {
    let lake = Lake::new();
    let near = lake.standing_in(0, &format!("{tag}-near"));
    let far = lake.standing_in(1, &format!("{tag}-far"));
    let (record, stores, member) = seated(&lake, &[(&near.0, 0), (&far.0, 1)], &[]);
    let (bus, service) =
        ha_lake_and_bus(Arc::new(member), stores[0].groups(), "coinbase-1", &near.0);
    let mut read_by_itself = kept(&[&near.0, &far.0]);
    for entitled in &mut read_by_itself.entitlements {
        entitled.instance_id = "coinbase-1".into();
    }
    service.configured(&read_by_itself);
    Served {
        lake,
        _record: record,
        bus,
        near,
        far,
    }
}

/// The trades `bus`'s lake lists of `subject` after `sequence` of
/// `partition`, its dataset the one source chosen: how many, and the partitions the reply's watermark names.
async fn listed(
    bus: &meridian_bus::Bus,
    subject: &str,
    (partition, sequence): (&str, u64),
) -> Result<(usize, Vec<(String, u64)>), String> {
    let request = meridian_domain::v1::ListTradesRequest {
        subjects: vec![SubjectRef {
            entity_id: subject.to_string(),
            ..Default::default()
        }],
        sources: Some(meridian_domain::v1::SourceChoice {
            named_datasets: vec![partition.to_string()],
            ..Default::default()
        }),
        after_watermark: Some(meridian_pb::v1::Watermark {
            partitions: vec![meridian_pb::v1::PartitionSequence {
                partition: partition.to_string(),
                sequence,
                ..Default::default()
            }],
        }),
        ..Default::default()
    };
    let (_, reply) = bus
        .call_stamped(
            meridian_lake::service::LIST_TRADES,
            "meridian.v1.ListTradesRequest",
            request.encode_to_vec(),
            None,
            Some(Duration::from_secs(20)),
            &meridian_bus::Stamp {
                account_scope: Some(vec![]),
                ..Default::default()
            },
        )
        .await
        .map_err(|refused| refused.to_string())?;
    let reply = meridian_domain::v1::ListTradesReply::decode(&reply[..]).unwrap();
    let mark = reply.watermark.unwrap_or_default().partitions;
    let mark = mark.into_iter().map(|at| (at.partition, at.sequence));
    Ok((reply.trades.len(), mark.collect()))
}

/// A catch-up asks the heads of the datasets it names, and its reply those
/// of the ones it answered from: it was refused, its rows read, as every
/// database's heads were asked. A dataset in the silent database is refused still.
#[test]
fn a_reads_reply_is_made_beside_a_silent_database_that_holds_none_of_it() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let s = served("reply");
    let (near, on_near) = &s.near;
    let whole = runtime.block_on(sent(&s.bus, near, "t1", on_near));
    let head = places(&whole.expect("both answer"))[0].1;
    let silence = s.lake.silent(1);
    let after = runtime.block_on(listed(&s.bus, on_near, (near, head - 1)));
    let far = runtime.block_on(listed(&s.bus, &s.far.1, (&s.far.0, 0)));
    drop(silence);
    let marked = vec![(near.clone(), head)];
    assert_eq!(after, Ok((1, marked)), "a catch-up");
    let refused = far.expect_err("its database does not answer");
    assert!(refused.contains("retry="), "{refused}");
}

/// A `read_after` naming a dataset is held by the database that keeps it: it
/// was held by every database's heads, so a silent one held them all. One
/// naming the silent database's is not answered as reached.
#[test]
fn a_read_after_a_dataset_waits_for_no_silent_database_that_holds_none_of_it() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let s = served("after");
    let after = |(dataset, _): &(String, String)| {
        let asked = meridian_pb::v1::Watermark {
            partitions: vec![meridian_pb::v1::PartitionSequence {
                partition: dataset.clone(),
                sequence: 1,
                ..Default::default()
            }],
        };
        let until = std::time::Instant::now() + Duration::from_secs(4);
        meridian_bus::read_after::within_deadline(Some(until), || {
            meridian_bus::read_after::begin_read();
            let topic = meridian_lake::service::LIST_TRADES;
            let answered = s.bus.reads_after().answer(topic, &asked, || Ok(()));
            answered.map(|_| ())
        })
    };
    let silence = s.lake.silent(1);
    let (near, far) = (after(&s.near), after(&s.far));
    drop(silence);
    assert_eq!(near, Ok(()), "held by a database that keeps none of it");
    assert!(far.is_err(), "its head was not read");
}

/// The heads are asked where the record names the dataset after a move the
/// reader's map has not seen: the one read holds the row a write after it
/// was acknowledged at. Database 0, which it left, does not answer.
#[test]
fn a_moved_datasets_head_is_read_where_the_record_names_it_past_a_stale_map() {
    let (a, record, _mover, seated) = moved_away("lake-heads-moved");
    let reader = reader(&a, opener(&record), &seated);
    let of = [a.dataset.clone()];
    let held = reader.heads_of(&of).expect("both answer");
    // Another take: the map the reader holds is behind its token.
    let one = stores_of(&a.urls, Groups::new(1, 2).unwrap(), 2);
    failed_over(&record, &one[1], "lake-heads-1b");
    let silence = super::super::begun::silenced(&a.urls[0]);
    let after = reader.heads_of(&of);
    drop(silence);
    assert_eq!(after.expect("database 1 alone is asked"), held);
    assert_eq!(held, one[1].heads_of(&of).unwrap());
}

/// A dataset whose row the database the record names lost has no head to
/// say: refused by name, never answered as one not begun.
#[test]
fn a_lost_datasets_head_is_refused_never_left_out() {
    let (a, record, _mover, seated) = moved_away("lake-heads-lost");
    let reader = reader(&a, opener(&record), &seated);
    postgres::Client::connect(&a.urls[1], postgres::NoTls)
        .unwrap()
        .execute(
            "DELETE FROM lake_partition WHERE dataset = $1",
            &[&a.dataset],
        )
        .unwrap();
    let refused = reader
        .heads_of(std::slice::from_ref(&a.dataset))
        .expect_err("lost");
    assert!(
        refused.to_string().contains("holds no row of it"),
        "{refused}"
    );
}

/// A trade recorded between a catch-up's rows and its answer is past the
/// mark it is answered at, so the next catch-up is given it. The mark was
/// read after the rows: it named the trade the rows did not hold, and no
/// catch-up from there ever gave it.
#[test]
fn a_row_recorded_as_a_catch_up_is_answered_is_given_by_the_next() {
    use meridian_changes::moves::points;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _on = runtime.enter();
    let s = served("between");
    let (near, on_near) = &s.near;
    let whole = runtime.block_on(sent(&s.bus, near, "t1", on_near));
    let head = places(&whole.expect("recorded"))[0].1;
    let once = Arc::new(std::sync::Once::new());
    let (bus, on) = (s.bus.clone(), runtime.handle().clone());
    let (dataset, subject) = s.near.clone();
    points::arm(
        "lake.read.chosen",
        near,
        Arc::new(move |_| {
            let (bus, on) = (bus.clone(), on.clone());
            let (dataset, subject) = (dataset.clone(), subject.clone());
            once.call_once(|| {
                let sending = move || on.block_on(sent(&bus, &dataset, "t2", &subject));
                std::thread::spawn(sending).join().unwrap().unwrap();
            });
            Ok(())
        }),
    );
    let first = runtime.block_on(listed(&s.bus, on_near, (near, head - 1)));
    points::disarm("lake.read.chosen", near);
    let (rows, marked) = first.unwrap();
    assert_eq!(rows, 1, "the first trade alone");
    let after = marked[0].1;
    let next = runtime.block_on(listed(&s.bus, on_near, (near, after)));
    assert_eq!(next.unwrap().0, 1, "after {marked:?}: the second is lost");
}

/// A stale map's database, its let-go lost and written on, is further than
/// the one the record names: the second look's head is answered, never the
/// first's. The higher of the two was, a place the range hasn't reached.
#[test]
fn a_head_read_past_a_stale_map_is_the_named_databases_never_a_strays() {
    let (a, record, mover, seated) = moved_away("lake-heads-stray");
    let reader = reader(&a, opener(&record), &seated);
    let of = [a.dataset.clone()];
    reader.heads_of(&of).expect("both answer");
    let home = mover.run(&a.dataset, 0, &Default::default());
    assert!(home.is_ok(), "{home:?}");
    let changed = postgres::Client::connect(&a.urls[1], postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE lake_partition SET state = 'open', epoch = 1000, head = head + 10
              WHERE dataset = $1",
            &[&a.dataset],
        )
        .unwrap();
    assert_eq!(changed, 1, "the row its move left");
    let zero = stores_of(&a.urls, Groups::new(0, 2).unwrap(), 2);
    let there = zero[0].heads_of(&of).unwrap();
    assert_eq!(reader.heads_of(&of).unwrap(), there);
}
