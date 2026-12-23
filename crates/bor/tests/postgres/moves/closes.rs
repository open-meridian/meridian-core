//! M2 4.2 steps 4 and 5: the record's switch writes the sequence the
//! source closed at, and the target opens only where it holds exactly
//! that. A store database's failover between the two can lose the copy's
//! end (4.6), here imitated by taking it out again.

use super::*;

/// A session on `url` that may take entries out, as a failover that lost
/// them would.
fn losing(url: &str) -> postgres::Client {
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    client
        .batch_execute("SET session_replication_role = replica")
        .unwrap();
    client
}

/// `partition`'s last commit in `url` lost: its entries gone. The sequence
/// and the digest the entries left end at.
fn tail_lost(url: &str, partition: &str) -> (i64, Vec<u8>) {
    let mut client = losing(url);
    client
        .execute(
            "DELETE FROM book_entry WHERE partition = $1
                AND last_sequence = (SELECT max(last_sequence) FROM book_entry WHERE partition = $1)",
            &[&partition],
        )
        .unwrap();
    let left = client
        .query_one(
            "SELECT last_sequence, digest FROM book_entry
              WHERE partition = $1 ORDER BY last_sequence DESC LIMIT 1",
            &[&partition],
        )
        .expect("an entry left");
    (left.get(0), left.get(1))
}

/// Nothing opened, the partition held unserved, the refusal naming the
/// record's close and what the database holds.
fn opens_nothing(
    (store, opened): &(Arc<PostgresStore>, meridian_bor::store::Result<Option<u64>>),
    partition: &str,
    closed: u64,
    holds: i64,
) {
    let words = match opened {
        Err(failed) => failed.to_string(),
        Ok(opened) => panic!(
            "opened {opened:?} at {:?}, its last move closed at {closed}",
            store.tip(partition).unwrap()
        ),
    };
    for number in [
        format!("closed at sequence {closed}"),
        format!("holds it through {holds}"),
    ] {
        assert!(words.contains(&number), "both numbers said: {words}");
    }
    let unserved = store.serves(partition).expect_err("held unserved");
    assert!(unserved.contains(partition), "named: {unserved}");
}

/// Across two databases: the copy's end lost between the switch and the
/// open. Before, the target opened at the last entry it held.
#[test]
fn a_target_that_lost_its_copys_end_opens_nothing_and_says_both_sequences() {
    let (urls, stores, record) = seated_two_databases("bor_close_two");
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    for _ in 0..2 {
        super::super::seats::act_once(stores[0].as_ref(), &account).expect("written");
    }
    let mover = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    let ran = mover.run(&partition, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let closed = stores[0].tip(&partition).unwrap().expect("a head").head;
    let (left, _) = tail_lost(&urls[1], &partition);
    let opened = super::super::moved_in::open_asked_of_its_writer(
        &[&urls[0], &urls[1]],
        &record,
        &partition,
    );
    opens_nothing(&opened, &partition, closed, left);
    let source = stores[0].tip(&partition).unwrap().expect("a head");
    assert!(
        source.let_go && source.held == closed,
        "the source keeps the whole of it, let go: {source:?}"
    );
}

/// One database: head and entries are lost together, and the head reads as
/// it stood at an older sequence, in `state`. The record's switch stands.
fn moved_within_one_database_then_lost(
    tag: &str,
    state: &str,
) -> (Scratch, [Arc<PostgresStore>; 2], Scratch, String, u64, i64) {
    let (url, stores, record) = seated_book(tag);
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    for _ in 0..2 {
        super::super::seats::act_once(stores[0].as_ref(), &account).expect("written");
    }
    let mover = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    let ran = mover.run(&partition, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let closed = stores[0].tip(&partition).unwrap().expect("a head").head;
    let (left, digest) = tail_lost(&url, &partition);
    losing(&url)
        .execute(
            "UPDATE book_partition_head SET sequence = $2, last_digest = $3, state = $4
              WHERE partition = $1",
            &[&partition, &left, &digest, &state],
        )
        .unwrap();
    (url, stores, record, partition, closed, left)
}

/// The let-go head of an earlier move back, at an older sequence. Before,
/// it was opened there.
#[test]
fn a_head_let_go_at_an_older_sequence_than_the_records_close_opens_nothing() {
    let (url, stores, record, partition, closed, left) =
        moved_within_one_database_then_lost("bor_close_one_let_go", "let-go");
    let opened = super::super::moved_in::open_asked_of_its_writer(&[&url], &record, &partition);
    opens_nothing(&opened, &partition, closed, left);
    // Nor by the mover's sweep.
    let next = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        taken_by(&record, "bor-0-next"),
    );
    next.finish_or_undo();
    assert_eq!(head(&url, &partition).3, "let-go", "opened by no one");
}

/// The let-go lost as well: the head reads open, naming the group it moved
/// from. Neither its open nor a take of its group's seat serves it short.
#[test]
fn a_head_back_open_at_an_older_sequence_than_the_records_close_is_neither_opened_nor_raised() {
    let (url, _stores, record, partition, closed, left) =
        moved_within_one_database_then_lost("bor_close_one_open", "open");
    let opened = super::super::moved_in::open_asked_of_its_writer(&[&url], &record, &partition);
    opens_nothing(&opened, &partition, closed, left);
    // Named the target's, as a head raised under its group would be found.
    losing(&url)
        .execute(
            "UPDATE book_partition_head SET writer_group = 1 WHERE partition = $1",
            &[&partition],
        )
        .unwrap();
    let was = head(&url, &partition);
    let by = super::super::moved_in::take_of(&record, 1, "bor-1-next");
    opened.0.take_over(&by).expect("group 1's take raised");
    assert_eq!(head(&url, &partition), was, "not raised short of the close");
    let unserved = opened.0.serves(&partition).expect_err("held unserved");
    assert!(
        unserved.contains(&format!("closed at sequence {closed}")),
        "{unserved}"
    );
}

/// Review 2's point 7(a): a failover loses a move's let-go and nothing
/// else, so the source's head reads open, naming the source's group, at the
/// record's own close. The source's group takes its seat again: the record
/// places the partition in another group, so its head is not raised (M2
/// 4.6; 2.2).
#[test]
fn a_head_the_record_places_in_another_group_is_not_raised_by_the_group_it_left() {
    let (url, stores, record) = seated_book("bor_close_let_go_lost");
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::super::seats::act_once(stores[0].as_ref(), &account).expect("written");
    let mover = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    let ran = mover.run(&partition, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    losing(&url)
        .execute(
            "UPDATE book_partition_head SET state = 'open' WHERE partition = $1",
            &[&partition],
        )
        .unwrap();
    let was = head(&url, &partition);
    assert_eq!((was.0, was.3.as_str()), (0, "open"), "back at its source");
    let by = super::super::moved_in::take_of(&record, 0, "bor-0-again");
    stores[0].take_over(&by).expect("group 0's take raised");
    assert_eq!(
        head(&url, &partition),
        was,
        "raised by the group the record moved it out of"
    );
}
