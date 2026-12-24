//! The place the write-ahead stream's age bound is held to, while a range's
//! move between databases owes its target's open (spec 6.1): the open takes
//! again every write past its take-back point, so the bound may drop none of
//! them, whatever the writer groups have passed since.

use super::deposed::once_at;
use super::taken_back::*;
use super::*;
use meridian_bus::write_ahead::STREAM;
use meridian_changes::groups::Groups;
use meridian_lake::service::Lake;
use meridian_lake::write_ahead::{lowest_place, stream_key};

/// The lake of writer group `groups` over `a`'s databases.
fn lake(a: &Across, groups: Groups) -> Arc<Lake> {
    let spread = Arc::new(meridian_lake::spread::Spread::new(a.zeros.clone(), groups));
    ha_lake_over(spread, groups, "lake-0", &a.dataset)
}

/// The lowest place as writer group 0 reads it, its own next write 10.
fn lowest(a: &Across) -> u64 {
    let lake = lake(a, Groups::new(0, 2).unwrap());
    lowest_place(&lake, &stream_key(STREAM, IDENTITY), 10).unwrap()
}

/// `partition`'s move stopped between its two commits, its point at 1, and
/// both groups' places at 9 since: group 0's past the writes it left to
/// group 1, group 1's past them as not yet its own.
fn owed_an_open(tag: &str) -> (Across, Scratch, String) {
    let (a, record, partition) = streamed(tag);
    stopped_between(&partition, || moved(&a, &record, &partition));
    assert_eq!(point(&a.urls[0], 1, &partition), Some(1));
    at_place(&a.urls[0], 0, 9);
    at_place(&a.urls[1], 1, 9);
    (a, record, partition)
}

/// The point counts while the open is owed, and until the target has taken
/// the range's writes again.
#[tokio::test(flavor = "multi_thread")]
async fn the_lowest_place_counts_a_take_back_point_still_owed() {
    tokio::task::block_in_place(|| {
        let (a, record, partition) = owed_an_open("lake-age-point");
        assert_eq!(lowest(&a), 2, "the next write the owed open takes again");
        sweep(&a, &record);
        assert_eq!(state_of(&a.urls[1], &partition), "open");
        assert_eq!(point(&a.urls[0], 1, &partition), None);
        assert_eq!(lowest(&a), 2, "group 1's place, taken back with the open");
        at_place(&a.urls[1], 1, 9);
        assert_eq!(lowest(&a), 10, "taken again");
    });
}

/// The least of several, whichever database keeps it and whichever range
/// and group it is for; never one of a stream made before this one, nor one
/// that says nothing is taken back.
#[tokio::test(flavor = "multi_thread")]
async fn the_lowest_place_is_the_least_over_every_point_in_every_database() {
    tokio::task::block_in_place(|| {
        let (a, _record, _partition) = streamed("lake-age-least");
        at_place(&a.urls[0], 0, 9);
        at_place(&a.urls[1], 1, 9);
        let keep = |d: usize, identity: i64, group: u32, range: &str, sequence: i64| {
            let key = meridian_lake::write_ahead::group_key(&stream_key(STREAM, identity), group);
            session(&a.urls[d])
                .execute(
                    "INSERT INTO lake_write_ahead (stream, sequence, at_ns, committed_at_ns)
                     VALUES ($1, $2, 1, 1)",
                    &[&format!("{key} takes back {range}"), &sequence],
                )
                .unwrap();
        };
        keep(0, IDENTITY, 1, "x:home", -1);
        keep(0, 700, 1, "x:older", 2);
        keep(0, IDENTITY * 10 + 1, 0, "x:longer", 2);
        assert_eq!(
            lowest(&a),
            10,
            "none of these is this stream's to take back"
        );
        keep(0, IDENTITY, 1, "x:first", 7);
        assert_eq!(lowest(&a), 8);
        keep(1, IDENTITY, 0, "x:second", 5);
        assert_eq!(lowest(&a), 6, "group 0's, kept in database 1");
        keep(0, IDENTITY, 1, "x:third", 0);
        assert_eq!(lowest(&a), 1, "from before the stream's first write");
    });
}

/// A database whose points can't be read gives no lowest place, so no age
/// bound is lowered on it: here one that is no writer group's home, whose
/// groups' places are all read.
#[tokio::test(flavor = "multi_thread")]
async fn a_database_whose_points_are_not_read_gives_no_lowest_place() {
    tokio::task::block_in_place(|| {
        let (a, _record, _partition) = streamed("lake-age-silent");
        at_place(&a.urls[0], 0, 9);
        let lake = lake(&a, Groups::new(0, 1).unwrap());
        let base = stream_key(STREAM, IDENTITY);
        assert_eq!(lowest_place(&lake, &base, 10).unwrap(), 10);
        session(&a.urls[1])
            .batch_execute("ALTER TABLE lake_write_ahead RENAME TO lake_write_ahead_away")
            .unwrap();
        let read = lowest_place(&lake, &base, 10);
        assert!(read.is_err(), "answered without database 1: {read:?}");
    });
}

/// An open made between the reads of the groups' places and of the points:
/// its point is gone when they are read, and its target's place was read
/// before it was taken back. And the group's own place, which its writer
/// last knew before the open took it back.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_made_as_the_places_are_read_is_counted() {
    tokio::task::block_in_place(|| {
        for reader in [0, 1] {
            let (a, record, partition) = owed_an_open(&format!("lake-age-between{reader}"));
            let base = stream_key(STREAM, IDENTITY);
            let lake = lake(&a, Groups::new(reader, 2).unwrap());
            let a = Arc::new(a);
            let (all, made) = (Arc::clone(&a), std::sync::Once::new());
            points::arm(
                "lake.lowest.places",
                &base,
                Arc::new(move |_: &str| {
                    made.call_once(|| sweep(&all, &record));
                    Ok(())
                }),
            );
            let lowest = lowest_place(&lake, &base, 10).unwrap();
            points::disarm("lake.lowest.places", &base);
            assert_eq!(state_of(&a.urls[1], &partition), "open", "opened between");
            assert_eq!(lowest, 2, "as writer group {reader} reads it");
        }
    });
}

/// An open made before the points are read, and the range let go again from
/// its target before the places are read once more: the point the first
/// owed is gone, the second's is not kept yet, and the target is past the
/// writes at both reads of its place.
#[tokio::test(flavor = "multi_thread")]
async fn a_range_let_go_again_as_the_places_are_read_is_counted() {
    tokio::task::block_in_place(|| {
        let (a, record, partition) = owed_an_open("lake-age-again");
        let base = stream_key(STREAM, IDENTITY);
        let lake = lake(&a, Groups::new(0, 2).unwrap());
        let (a, record) = (Arc::new(a), Arc::new(record));
        let (all, taken) = (Arc::clone(&a), Arc::clone(&record));
        once_at("lake.lowest.places", &base, move || sweep(&all, &taken));
        let (all, taken, range) = (Arc::clone(&a), Arc::clone(&record), partition.clone());
        once_at("lake.lowest.points", &base, move || {
            assert_eq!(state_of(&all.urls[1], &range), "open", "the first is made");
            let back = all
                .mover()
                .through_record(opener(&taken), taken_by(&taken, "lake-0-next"));
            assert!(back.begin(&range));
            stopped_between(&range, || {
                back.run(&range, 0, &Asked::default()).ok();
            });
            at_place(&all.urls[1], 1, 9);
        });
        let lowest = lowest_place(&lake, &base, 10).unwrap();
        assert_eq!(state_of(&a.urls[1], &partition), "let-go");
        assert_eq!(point(&a.urls[1], 0, &partition), Some(1), "owed again");
        assert_eq!(lowest, 2, "the next write the second open takes again");
    });
}

/// A range moved on to group 1 and back again within one reading of the
/// places: each open made and its point deleted before the points are read,
/// and each group's place read before it was taken back, or once it had
/// gone on.
#[tokio::test(flavor = "multi_thread")]
async fn a_range_moved_twice_as_the_places_are_read_is_counted() {
    tokio::task::block_in_place(|| {
        let (a, record, partition) = owed_an_open("lake-age-twice");
        let base = stream_key(STREAM, IDENTITY);
        let lake = lake(&a, Groups::new(0, 2).unwrap());
        let (a, record) = (Arc::new(a), Arc::new(record));
        let (all, taken) = (Arc::clone(&a), Arc::clone(&record));
        once_at("lake.lowest.places", &base, move || sweep(&all, &taken));
        let (all, taken, range) = (Arc::clone(&a), Arc::clone(&record), partition.clone());
        let groups_read = std::sync::atomic::AtomicUsize::new(0);
        points::arm(
            "lake.lowest.group",
            &base,
            Arc::new(move |_: &str| {
                match groups_read.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                    // Group 0's place read again, group 1's not yet.
                    2 => {
                        assert_eq!(state_of(&all.urls[1], &range), "open", "the first is made");
                        let back = all
                            .mover()
                            .through_record(opener(&taken), taken_by(&taken, "lake-0-back"));
                        assert!(back.begin(&range));
                        stopped_between(&range, || {
                            back.run(&range, 0, &Asked::default()).ok();
                        });
                        at_place(&all.urls[1], 1, 9);
                    }
                    // Both read, the points not yet.
                    3 => sweep(&all, &taken),
                    _ => {}
                }
                Ok(())
            }),
        );
        let lowest = lowest_place(&lake, &base, 10).unwrap();
        points::disarm("lake.lowest.group", &base);
        assert_eq!(state_of(&a.urls[0], &partition), "open", "back again");
        assert_eq!(lowest, 2, "the next write the second open takes again");
    });
}

/// An open made in one database once its rows are read, and its point
/// deleted in the next before that one's are: no row the second reading
/// compares has changed, and the point the first one read still counts.
#[tokio::test(flavor = "multi_thread")]
async fn a_point_ended_between_two_databases_reads_is_counted() {
    tokio::task::block_in_place(|| {
        let (a, record, partition) = streamed("lake-age-between");
        moved(&a, &record, &partition);
        at_place(&a.urls[1], 1, 1);
        let back = a
            .mover()
            .through_record(opener(&record), taken_by(&record, "lake-0-back"));
        assert!(back.begin(&partition));
        stopped_between(&partition, || {
            back.run(&partition, 0, &Asked::default()).ok();
        });
        assert_eq!(point(&a.urls[1], 0, &partition), Some(1));
        at_place(&a.urls[0], 0, 9);
        at_place(&a.urls[1], 1, 9);
        let base = stream_key(STREAM, IDENTITY);
        let lake = lake(&a, Groups::new(0, 2).unwrap());
        let (a, record) = (Arc::new(a), Arc::new(record));
        let (all, taken) = (Arc::clone(&a), Arc::clone(&record));
        let read = std::sync::atomic::AtomicUsize::new(0);
        points::arm(
            "lake.lowest.database",
            &base,
            Arc::new(move |_: &str| {
                // Database 0 read the second time, database 1 not yet.
                if read.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 2 {
                    sweep(&all, &taken);
                }
                Ok(())
            }),
        );
        let lowest = lowest_place(&lake, &base, 10).unwrap();
        points::disarm("lake.lowest.database", &base);
        assert_eq!(state_of(&a.urls[0], &partition), "open", "the open is made");
        assert_eq!(point(&a.urls[1], 0, &partition), None, "its point ended");
        assert_eq!(lowest, 2, "the next write the open takes again");
    });
}

/// Ranges that move at every reading: no lowest place, never a guess.
#[tokio::test(flavor = "multi_thread")]
async fn a_lake_whose_ranges_move_at_every_reading_gives_no_lowest_place() {
    tokio::task::block_in_place(|| {
        let (a, _record, partition) = streamed("lake-age-moving");
        let base = stream_key(STREAM, IDENTITY);
        let lake = lake(&a, Groups::new(0, 2).unwrap());
        assert!(lowest_place(&lake, &base, 10).is_ok());
        let url = a.urls[1].to_string();
        session(&url)
            .execute(
                "INSERT INTO lake_partition (dataset, head, epoch, origin)
                 VALUES ($1, 0, 1, 1) ON CONFLICT DO NOTHING",
                &[&format!("{partition}-other")],
            )
            .unwrap();
        points::arm(
            "lake.lowest.places",
            &base,
            Arc::new(move |_: &str| {
                session(&url)
                    .execute("UPDATE lake_partition SET epoch = epoch + 1", &[])
                    .unwrap();
                Ok(())
            }),
        );
        let read = lowest_place(&lake, &base, 10);
        points::disarm("lake.lowest.places", &base);
        assert!(read.is_err(), "{read:?}");
    });
}

/// `partition`'s point left beside its source though its open is made, the
/// groups' places at 9 since, and a sweep: the point ends there, and the
/// lowest place is the groups' own again.
fn ended_by_the_sweep(a: &Across, by: &Mover, partition: &str) {
    assert_eq!(point(&a.urls[0], 1, partition), Some(1), "left");
    at_place(&a.urls[0], 0, 9);
    at_place(&a.urls[1], 1, 9);
    assert_eq!(lowest(a), 2, "counted until it is known to be used");
    by.finish_or_undo();
    assert_eq!(point(&a.urls[0], 1, partition), None);
    assert_eq!(lowest(a), 10);
}

/// The open made, and its mover stopped before it deleted the point it
/// used. Nothing deleted it but the range's next move from there: the
/// stream would never be brought to a lower age bound, and its member
/// would say the lake is behind for good.
#[tokio::test(flavor = "multi_thread")]
async fn a_point_left_by_an_open_that_used_it_is_ended_by_the_sweep() {
    tokio::task::block_in_place(|| {
        let (a, record, partition) = streamed("lake-age-left");
        points::arm(
            "lake.look.take-back-point",
            &partition,
            Arc::new(|_: &str| Err("the mover stopped here".into())),
        );
        moved(&a, &record, &partition);
        points::disarm("lake.look.take-back-point", &partition);
        assert_eq!(state_of(&a.urls[1], &partition), "open");
        let next = a
            .mover()
            .through_record(opener(&record), taken_by(&record, "lake-0-next"));
        ended_by_the_sweep(&a, &next, &partition);
    });
}

/// A move undone after its source let go: the source open again from its
/// own rows, and the point for no one.
#[tokio::test(flavor = "multi_thread")]
async fn a_point_of_a_move_since_undone_is_ended_by_the_sweep() {
    tokio::task::block_in_place(|| {
        let (a, record, partition) = streamed("lake-age-undone");
        deposed_across(&a, &record, "lake-0-b");
        let one = Mover::new(
            a.zeros.clone(),
            Groups::new(0, 1).unwrap(),
            Settings::default(),
            Arc::new(SystemClock),
        )
        .through_record(opener(&record), taken_by(&record, "lake-0-one"));
        one.finish_or_undo();
        assert_eq!(state_of(&a.urls[0], &partition), "open", "undone");
        ended_by_the_sweep(&a, &one, &partition);
    });
}

/// A point is ended only on what every read says. The range's row open in
/// the database the record names is lost again as the sweep looks, or that
/// database does not answer: the point stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_point_stays_where_its_open_is_not_seen_under_the_lock() {
    tokio::task::block_in_place(|| {
        for gone in [false, true] {
            let (a, record, partition) = streamed(&format!("lake-age-stays-{gone}"));
            let look = "lake.look.take-back-point";
            points::arm(look, &partition, Arc::new(|_: &str| Err("stopped".into())));
            moved(&a, &record, &partition);
            let (url, range) = (a.urls[1].to_string(), partition.clone());
            let closed = head_of(&url, &partition);
            let seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let looked = Arc::clone(&seen);
            points::arm(
                look,
                &partition,
                Arc::new(move |_: &str| {
                    looked.store(true, std::sync::atomic::Ordering::SeqCst);
                    if gone {
                        session(&url)
                            .batch_execute("ALTER TABLE lake_partition RENAME TO away")
                            .unwrap();
                    } else {
                        back_at(&url, &range, closed, "let-go");
                    }
                    Ok(())
                }),
            );
            sweep(&a, &record);
            points::disarm(look, &partition);
            assert!(seen.load(std::sync::atomic::Ordering::SeqCst), "looked at");
            assert_eq!(point(&a.urls[0], 1, &partition), Some(1), "gone: {gone}");
        }
    });
}

/// The carry of a lake's places from the stream's name to its identity
/// (item 191), over every row a writer group's key holds: its place at home
/// and the point an older build kept beside its source, under the group's
/// own key. Both are carried, and the lowest place is the point's. A point
/// that names its range has the identity in its key from the start: a
/// store that has not read the identity switches nothing.
#[tokio::test(flavor = "multi_thread")]
async fn the_identitys_carry_takes_a_groups_point_with_its_place() {
    tokio::task::block_in_place(|| {
        let (a, record, partition) = streamed("lake-age-carry");
        for url in &a.urls {
            let mut client = session(url);
            client.execute("DELETE FROM lake_write_ahead", &[]).unwrap();
        }
        for (d, key, sequence) in [
            (0, STREAM.to_string(), IDENTITY + 9),
            (1, format!("{STREAM}.group-1"), IDENTITY + 9),
            (0, format!("{STREAM}.group-1"), IDENTITY + 1),
        ] {
            session(&a.urls[d])
                .execute(
                    "INSERT INTO lake_write_ahead (stream, sequence, at_ns, committed_at_ns)
                     VALUES ($1, $2::bigint - $3, $2, $2)",
                    &[&key, &sequence, &IDENTITY],
                )
                .unwrap();
        }
        let base = stream_key(STREAM, IDENTITY);
        assert_eq!(lowest(&a), 1, "nothing carried: from the stream's first");
        for group in 0..2 {
            let key = |of: &str| meridian_lake::write_ahead::group_key(of, group);
            assert!(meridian_lake::Store::write_ahead_carried(
                &*a.zero,
                &key(STREAM),
                &key(&base),
                IDENTITY
            )
            .unwrap());
        }
        assert_eq!(lowest(&a), 2, "the point's");

        for store in a.zeros.iter().chain(&a.ones) {
            store.stream_not_read();
        }
        let mover = a.mover().through_record(opener(&record), mover_of(&record));
        let ran = mover.run(&partition, 1, &Asked::default());
        assert!(!matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
        let points: i64 = session(&a.urls[0])
            .query_one(
                "SELECT count(*) FROM lake_write_ahead WHERE stream LIKE '% takes back %'",
                &[],
            )
            .unwrap()
            .get(0);
        assert_eq!(
            (points, state_of(&a.urls[0], &partition)),
            (0, "open".into())
        );
    });
}

/// What the point is for, on a real stream and with the lake's own writers:
/// a chart's lower age bound while a range's open is owed. Group 0, its
/// place past the writes the range left to group 1, starts under a bound
/// the oldest of them is past. The stream keeps its own bound and those
/// writes, group 0's member says why, and the open made after has every one
/// of them recorded in the target's database. Before, the bound was lowered,
/// the stream dropped them, and they were in neither database.
///
/// Run by `make test-jetstream`, whose tests have a database too; by hand
/// with MERIDIAN_TEST_JETSTREAM_URL and MERIDIAN_TEST_DATABASE_URL. It
/// empties the broker of the lake's stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a JetStream broker: make test-jetstream runs it"]
async fn a_lower_age_bound_drops_no_write_an_open_still_owed_takes_again() {
    use async_nats::jetstream;
    use meridian_bus::write_ahead::{subject, TOPIC_HEADER};
    use meridian_domain::v1::RecordTradesRequest;
    use meridian_lake::write_ahead::{group_key, place, stream_config, write_forever, Bounds};
    use prost::Message;
    use std::time::Duration;
    let url = std::env::var("MERIDIAN_TEST_JETSTREAM_URL").unwrap();
    let client = meridian_bus::NatsBackend::client(&url).await.unwrap();
    let context = jetstream::new(client.clone());
    let _ = context.delete_stream(STREAM).await;
    let made = Bounds {
        max_age: Duration::from_secs(600),
        max_bytes: 256 << 20,
        replicas: 1,
    };
    let mut stream = context.create_stream(stream_config(&made)).await.unwrap();
    let identity = place(&client).await.unwrap().stream;
    let base = stream_key(STREAM, identity);
    let (a, record, partition) = tokio::task::block_in_place(|| across_recorded("lake-age-stream"));
    let (instance, key) = partition.split_once(':').unwrap();
    for n in 1..=4 {
        let Observation::Trade(trade) = trade(&partition, &format!("w{n}"), &a.low, 7_000 + n)
        else {
            unreachable!()
        };
        let envelope = meridian_bus::Envelope {
            meta: Some(meridian_bus::MessageMeta {
                publisher_instance_id: instance.into(),
                account_scope_applies: true,
                published_at_ns: SystemClock.now_ns(),
                message_id: format!("age-{n}"),
                ..Default::default()
            }),
            payload_type: "meridian.v1.RecordTradesRequest".into(),
            payload: RecordTradesRequest {
                trades: vec![*trade],
                want_id: String::new(),
            }
            .encode_to_vec(),
        };
        let mut headers = async_nats::HeaderMap::new();
        headers.insert(TOPIC_HEADER, meridian_lake::service::RECORD_TRADES);
        let sent = context.publish_with_headers(
            subject(instance, key),
            headers,
            envelope.encode_to_vec().into(),
        );
        sent.await.unwrap().await.unwrap();
    }
    let at = |url: &str, group: u32| -> Option<i64> {
        session(url)
            .query_opt(
                "SELECT sequence FROM lake_write_ahead WHERE stream = $1",
                &[&group_key(&base, group)],
            )
            .unwrap()
            .map(|row| row.get(0))
    };
    // Group 0 has recorded write 1, and group 1 passed all four as group
    // 0's, when the range's move stops between its two commits.
    tokio::task::block_in_place(|| {
        for store in a.zeros.iter().chain(&a.ones) {
            store.in_stream(identity);
        }
        for (url, group, sequence) in [(&a.urls[0], 0, 1i64), (&a.urls[1], 1, 4)] {
            session(url)
                .execute(
                    "INSERT INTO lake_write_ahead (stream, sequence, at_ns, committed_at_ns)
                     VALUES ($1, $2, $2, $2)",
                    &[&group_key(&base, group), &sequence],
                )
                .unwrap();
        }
        stopped_between(&partition, || moved(&a, &record, &partition));
    });
    let writing = |group: u32, bounds: Bounds| {
        let (store, groups) = match group {
            0 => (&a.zero, a.zeros[0].groups()),
            _ => (&a.one, a.ones[1].groups()),
        };
        let member = format!("lake-{group}");
        let lake = tokio::task::block_in_place(|| {
            ha_lake_over(store.clone(), groups, &member, &partition)
        });
        let said = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let (client, says) = (client.clone(), Arc::clone(&said));
        let writer = tokio::spawn(async move {
            write_forever(lake, client, bounds, move |why| {
                says.lock().unwrap().extend(why);
            })
            .await
        });
        (writer, said)
    };
    let until = |what: &'static str, holds: &dyn Fn() -> bool| {
        let began = std::time::Instant::now();
        while !tokio::task::block_in_place(holds) {
            assert!(began.elapsed() < Duration::from_secs(20), "{what}");
            tokio::task::block_in_place(|| std::thread::sleep(Duration::from_millis(100)));
        }
    };
    // Group 0 passes writes 2 to 4, group 1's now, as its own writer does.
    let (writer, _) = writing(0, made);
    until("group 0 passed the four", &|| at(&a.urls[0], 0) == Some(4));
    writer.abort();
    let _ = writer.await;
    // It starts again under the chart's lower bound, the writes past it.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let chart = Bounds {
        max_age: Duration::from_secs(2),
        ..made
    };
    let (writer, said) = writing(0, chart);
    tokio::time::sleep(Duration::from_secs(4)).await;
    writer.abort();
    let _ = writer.await;
    let held = stream.info().await.unwrap().clone();
    // The sweep makes the open owed, and group 1's writer takes from there.
    tokio::task::block_in_place(|| {
        group_1_seated(&a, &record);
        sweep(&a, &record);
        assert_eq!(state_of(&a.urls[1], &partition), "open");
        assert_eq!(at(&a.urls[1], 1), Some(1), "taken back to the point");
        for store in &a.ones {
            store.read_owners().unwrap();
        }
    });
    let (writer, _) = writing(1, chart);
    let recorded = || {
        let rows = a.rows(1, &partition);
        let written = |n: &i64| rows.iter().any(|(_, key)| *key == format!("w{n}"));
        (2..=4).filter(written).collect::<Vec<i64>>()
    };
    let began = std::time::Instant::now();
    while tokio::task::block_in_place(recorded).len() < 3 && began.elapsed().as_secs() < 15 {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    writer.abort();
    let _ = writer.await;
    let recorded = tokio::task::block_in_place(recorded);
    context.delete_stream(STREAM).await.unwrap();
    let said = said.lock().unwrap().clone();
    let bound = (held.config.max_age, held.state.messages);
    tokio::task::block_in_place(move || drop((a, record)));
    assert_eq!(
        (recorded, bound),
        (vec![2, 3, 4], (made.max_age, 4)),
        "the range's writes 2 to 4 in the target's database, and the stream's age bound and \
         writes as the open was owed: {said:?}"
    );
    assert!(
        said.iter()
            .any(|why| why.contains("past the 2s bound") && why.contains("3 write(s)")),
        "the member says why its stream is kept: {said:?}"
    );
}
