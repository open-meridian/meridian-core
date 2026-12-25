//! M2 4.2 step 5; 4.7 step 5: what another database's head of a partition
//! says is read under the lock of the head it decides for, after the record.

use super::*;
use meridian_changes::moves::points;
use std::sync::Mutex;

/// At `point` for `partition`, once: `then`.
fn once_at(point: &'static str, partition: &str, then: impl Fn() + Send + Sync + 'static) {
    points::arm(
        point,
        partition,
        Arc::new(move |partition: &str| -> Result<(), String> {
            points::disarm(point, partition);
            then();
            Ok(())
        }),
    );
}

/// `partition`'s head in `url` in `state` at `sequence`.
fn head_at(url: &str, partition: &str, state: &str, sequence: i64) {
    losing(url)
        .execute(
            "UPDATE book_partition_head SET state = $2, sequence = $3 WHERE partition = $1",
            &[&partition, &state, &sequence],
        )
        .unwrap();
}

/// Two databases, a partition written in the first and let go there under
/// a row the record holds open: an undone move's source.
fn let_go_under_an_open_row(
    tag: &str,
) -> (Vec<Scratch>, Vec<Arc<PostgresStore>>, Scratch, String, i64) {
    let (urls, stores, record) = seated_databases(tag, 2);
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::super::super::seats::act_once(stores[0].as_ref(), &account).expect("written");
    let holds = stores[0].tip(&partition).unwrap().expect("a head").head as i64;
    head_at(&urls[0], &partition, "let-go", holds);
    (urls, stores, record, partition, holds)
}

fn sweeps(stores: &[Arc<PostgresStore>], record: &Scratch, holder: &str) {
    mover_over(
        stores.to_vec(),
        stores[0].groups(),
        record,
        taken_by(record, holder),
    )
    .finish_or_undo();
}

/// Its head open in the other database since the sweep looked there: opened
/// in neither, and named. Before, the sweep opened it on what it had read
/// there, and the partition was open in both.
#[test]
fn a_partition_open_in_another_database_since_the_sweep_looked_is_not_opened() {
    let (urls, stores, record, partition, holds) = let_go_under_an_open_row("bor_else_open");
    let (at, of) = (urls[1].to_string(), partition.clone());
    once_at("book.reopen.asked", &partition, move || {
        head_at(&at, &of, "open", holds);
    });
    sweeps(&stores, &record, "bor-0-next");
    points::disarm("book.reopen.asked", &partition);
    assert_eq!(head(&urls[1], &partition).3, "open");
    assert_eq!(
        head(&urls[0], &partition).3,
        "let-go",
        "open in both databases"
    );
    sweeps(&stores, &record, "bor-0-later");
    assert_eq!(head(&urls[0], &partition).3, "let-go");
    for store in &stores {
        let words = store.serves(&partition).expect_err("held and named");
        assert!(words.contains("book database 1"), "{words}");
    }
}

/// Its head open in the other database when the sweep looked, reconciled and
/// opened where the record names it before the sweep held it: not held.
#[test]
fn a_partition_reconciled_since_the_sweep_looked_is_not_held() {
    let (urls, stores, record, partition, holds) = let_go_under_an_open_row("bor_else_held");
    head_at(&urls[1], &partition, "open", holds);
    let (here, there, of) = (urls[0].to_string(), urls[1].to_string(), partition.clone());
    once_at("book.owed.asked", &partition, move || {
        head_at(&there, &of, "let-go", 0);
        head_at(&here, &of, "open", holds);
    });
    sweeps(&stores, &record, "bor-0-next");
    points::disarm("book.owed.asked", &partition);
    assert_eq!(head(&urls[0], &partition).3, "open");
    let served = stores[0].serves(&partition);
    assert!(served.is_ok(), "open in one database, and held: {served:?}");
}

/// No database to copy a partition from when the sweep looked, and one that
/// let it go since: copied from there. Before, it was held on what was read.
#[test]
fn a_partition_whose_source_let_go_since_the_sweep_looked_is_copied() {
    let moved = moved_across("bor_else_source", 2);
    moved.accounts_lost();
    let token = now(&moved.record, &moved.partition).token;
    losing(&moved.urls[0])
        .execute(
            "UPDATE book_partition_head SET state = 'open', generation = $2, epoch = $3
              WHERE partition = $1",
            &[
                &moved.partition,
                &(token.generation as i32),
                &(token.epoch as i64),
            ],
        )
        .unwrap();
    let (at, of, closed) = (
        moved.urls[0].to_string(),
        moved.partition.clone(),
        moved.closed as i64,
    );
    once_at("book.again.asked", &moved.partition, move || {
        head_at(&at, &of, "let-go", closed);
    });
    moved.sweep("bor-0-next");
    points::disarm("book.again.asked", &moved.partition);
    let target = moved.stores[1].tip(&moved.partition).unwrap().expect("one");
    assert_eq!(target.head, moved.closed, "held, not copied: {target:?}");
    assert!(moved.accounts(1).contains(&moved.account), "its accounts");
}

/// The other database asked under the head's lock and not answering: the
/// partition is not opened, and the sweep goes on in the time a read of the
/// record there has. Before, it waited as long as that database did.
#[test]
fn a_database_that_does_not_answer_is_not_waited_for_under_the_lock() {
    let (urls, stores, record, partition, _) = let_go_under_an_open_row("bor_else_silent");
    let quiet = Arc::new(Mutex::new(None));
    let (at, kept) = (urls[1].to_string(), Arc::clone(&quiet));
    once_at("book.reopen.asked", &partition, move || {
        let mut client = losing(&at);
        client
            .batch_execute("BEGIN; LOCK TABLE book_partition_head IN ACCESS EXCLUSIVE MODE")
            .unwrap();
        // Let go in the end, so a sweep that waits for it fails by its time.
        let held = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_secs(4));
            client.batch_execute("ROLLBACK").unwrap();
        });
        *kept.lock().unwrap() = Some((held, std::time::Instant::now()));
    });
    sweeps(&stores, &record, "bor-0-next");
    let (held, since) = quiet.lock().unwrap().take().expect("asked");
    let waited = since.elapsed();
    assert_eq!(head(&urls[0], &partition).3, "let-go");
    assert!(
        waited < std::time::Duration::from_millis(1500),
        "waited {waited:?}"
    );
    held.join().unwrap();
    sweeps(&stores, &record, "bor-0-later");
    assert_eq!(head(&urls[0], &partition).3, "open");
}
