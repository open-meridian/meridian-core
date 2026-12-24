//! M2 4.2 step 5; 4.7 step 5: what another database's row of a range says
//! is read under the lock of the row it decides for, after the record.

use super::deposed::once_at;
use super::*;

/// Its own rows whole and no source of its move left, a range is opened
/// again from them. Its row open in the other database since the sweep
/// looked there: opened in neither, and named. Before, the sweep opened it
/// on what it had read there, and the range was open in both.
#[test]
fn a_range_open_in_another_database_since_the_sweep_looked_is_not_opened() {
    let (a, record, partition, closed) = moved_across_then("lake-elsewhere-open", |_, _, _| ());
    no_stream(&a);
    back_at(&a.urls[0], &partition, closed - 1, "let-go");
    let (at, of) = (a.urls[0].to_string(), partition.clone());
    once_at("lake.owed.listed", &partition, move || {
        back_at(&at, &of, closed - 1, "open");
    });
    let mover = a
        .mover()
        .through_record(opener(&record), taken_by(&record, "lake-0-next"));
    mover.finish_or_undo();
    points::disarm("lake.owed.listed", &partition);
    assert_eq!(range_row(&a.urls[0], &partition).3, "open");
    assert_eq!(
        range_row(&a.urls[1], &partition).3,
        "let-go",
        "open in both databases"
    );
    mover.finish_or_undo();
    assert_eq!(range_row(&a.urls[1], &partition).3, "let-go");
    let words = a.zeros[1]
        .item_served(&partition)
        .expect_err("held unserved and named");
    assert!(words.contains("lake database 0"), "{words}");
}

/// A range behind its close, with no database to copy it from, made whole
/// and opened by another mover since this one read the databases: not left
/// held on what they held then.
#[test]
fn a_range_made_whole_since_the_databases_were_read_is_not_held() {
    let (a, record, partition, closed) =
        moved_across_then("lake-elsewhere-whole", |url, of, whole| {
            back_at(url, of, whole - 1, "let-go")
        });
    no_stream(&a);
    row_gone(&a.urls[0], &partition);
    let token = now(&record, &partition).token;
    let (at, of) = (a.urls[1].to_string(), partition.clone());
    once_at("lake.owed.asked", &partition, move || {
        session(&at)
            .execute(
                "UPDATE lake_partition SET head = $2, state = 'open', writer_group = 1,
                        generation = $3, epoch = $4
                  WHERE dataset = $1",
                &[
                    &of,
                    &closed,
                    &(token.generation as i32),
                    &(token.epoch as i64),
                ],
            )
            .unwrap();
    });
    sweep(&a, &record);
    points::disarm("lake.owed.asked", &partition);
    assert_eq!(range_row(&a.urls[1], &partition).3, "open");
    let served = a.zeros[1].item_served(&partition);
    assert!(served.is_ok(), "open at its close, and held: {served:?}");
}

/// The other database asked under the row's lock and not answering: the
/// range is not opened, and the sweep goes on in the time a read of the
/// record there has. Before, it waited as long as that database did.
#[test]
fn a_database_that_does_not_answer_is_not_waited_for_under_the_lock() {
    let (a, record, partition, closed) = moved_across_then("lake-elsewhere-silent", |_, _, _| ());
    no_stream(&a);
    back_at(&a.urls[0], &partition, closed - 1, "let-go");
    let quiet = Arc::new(std::sync::Mutex::new(None));
    let (at, kept) = (a.urls[0].to_string(), Arc::clone(&quiet));
    once_at("lake.owed.asked", &partition, move || {
        let mut client = session(&at);
        client
            .batch_execute("BEGIN; LOCK TABLE lake_partition IN ACCESS EXCLUSIVE MODE")
            .unwrap();
        // Let go in the end, so a sweep that waits for it fails by its time.
        let held = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_secs(4));
            client.batch_execute("ROLLBACK").unwrap();
        });
        *kept.lock().unwrap() = Some((held, std::time::Instant::now()));
    });
    sweep(&a, &record);
    let (held, since) = quiet.lock().unwrap().take().expect("asked");
    let waited = since.elapsed();
    assert_eq!(range_row(&a.urls[1], &partition).3, "let-go");
    assert!(
        waited < std::time::Duration::from_millis(1500),
        "waited {waited:?}"
    );
    held.join().unwrap();
    sweep(&a, &record);
    assert_eq!(range_row(&a.urls[1], &partition).3, "open");
}
