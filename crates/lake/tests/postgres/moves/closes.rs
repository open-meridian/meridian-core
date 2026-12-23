//! M2 4.2 steps 4 and 5 in the lake: the record's switch writes the
//! sequence the source closed at, and the target opens only where it holds
//! exactly that. A failover that lost the end of what a database held (4.6)
//! is imitated by taking it out again.

use super::*;
use meridian_changes::moves::points;

fn session(url: &str) -> postgres::Client {
    postgres::Client::connect(url, postgres::NoTls).unwrap()
}

/// `partition`'s row in `url` as an earlier commit left it, and the rows
/// past it gone: `head`, let go or open, naming group 0.
fn back_at(url: &str, partition: &str, head: i64, state: &str) {
    let mut client = session(url);
    client
        .batch_execute("SET session_replication_role = replica")
        .unwrap();
    client
        .execute(
            "DELETE FROM lake_row WHERE partition = $1 AND sequence > $2",
            &[&partition, &head],
        )
        .unwrap();
    assert_eq!(
        client
            .execute(
                "UPDATE lake_partition SET head = $2, state = $3 WHERE dataset = $1",
                &[&partition, &head, &state],
            )
            .unwrap(),
        1
    );
}

fn head_of(url: &str, partition: &str) -> i64 {
    session(url)
        .query_one(
            "SELECT head FROM lake_partition WHERE dataset = $1",
            &[&partition],
        )
        .unwrap()
        .get(0)
}

fn both_said(words: &str, closed: i64, holds: i64) {
    for number in [
        format!("closed at sequence {closed}"),
        format!("holds it through {holds}"),
    ] {
        assert!(words.contains(&number), "both numbers said: {words}");
    }
}

/// Two databases: the mover opens the target right after the switch, and
/// the copy's end was lost between. Before, the row was opened at the
/// source's close with its last rows missing under it. The next sweep
/// copies on from the source's let-go row and opens it whole, as an open
/// owed always did.
#[test]
fn a_target_that_lost_its_copys_end_is_not_opened_until_it_is_copied_again() {
    let a = across("lake-close", false);
    let partition = a.dataset.clone();
    let record = Scratch::ownership_record(
        &test_database(),
        &unique("lake_close_record").replace(['-', ':'], "_"),
    );
    {
        let mut client = session(&record);
        for group in 0..2 {
            client
                .execute("SELECT ownership_seed_seat('lake', 2, $1, 1)", &[&group])
                .unwrap();
        }
        meridian_changes::seat::pass_seed(&mut client, "lake").unwrap();
        assignment::seed(&mut client, &item(&partition), 0, 0, 1).unwrap();
    }
    let mover = a.mover().through_record(opener(&record), mover_of(&record));
    let lost_at = a.urls[1].to_string();
    let lost_of = partition.clone();
    points::arm(
        "lake.switch.between",
        &partition,
        Arc::new(move |_: &str| -> Result<(), String> {
            // The copy's last row, and the let-go row that followed it.
            let whole = head_of(&lost_at, &lost_of);
            back_at(&lost_at, &lost_of, whole - 1, "let-go");
            Ok(())
        }),
    );
    assert!(mover.begin(&partition));
    let ran = mover.run(&partition, 1, &Asked::default());
    points::disarm("lake.switch.between", &partition);
    assert!(matches!(ran, Ok(Ended::Moved(_))), "switched: {ran:?}");
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.database), (1, Some(1)));
    let closed = head_of(&a.urls[0], &partition);
    assert_eq!(
        (
            head_of(&a.urls[1], &partition),
            range_row(&a.urls[1], &partition).3.as_str()
        ),
        (closed - 1, "let-go"),
        "opened with its last row missing"
    );
}

/// A range moved within one database, whole, and then its database failed
/// over: its row and its last rows as they stood before the last commit.
fn moved_within_one_database_then_lost(
    tag: &str,
    state: &str,
) -> (Scratch, Arc<PostgresStore>, String, Scratch, i64) {
    let (url, zero, dataset, record) = seated_lake(tag);
    zero.record(&dataset, vec![trade(&dataset, "r1", "BTC-USD", 11)], 2_000)
        .unwrap();
    let mover =
        mover(&zero, Settings::default()).through_record(opener(&record), mover_of(&record));
    assert!(mover.begin(&dataset));
    let ran = mover.run(&dataset, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let closed = head_of(&url, &dataset);
    let mut client = session(&url);
    client
        .execute(
            "UPDATE lake_partition SET writer_group = 0, epoch = 1 WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap();
    back_at(&url, &dataset, closed - 1, state);
    (url, zero, dataset, record, closed)
}

/// The row reads let go, at an older sequence. Before, the sweep opened it
/// there, as an aborted move's source.
#[test]
fn a_range_let_go_at_an_older_sequence_than_the_records_close_is_opened_by_no_sweep() {
    let (url, zero, dataset, record, closed) =
        moved_within_one_database_then_lost("lake_close_let_go", "let-go");
    let next = mover(&zero, Settings::default())
        .through_record(opener(&record), taken_by(&record, "lake-0-next"));
    next.finish_or_undo();
    assert_eq!(
        (
            head_of(&url, &dataset),
            range_row(&url, &dataset).3.as_str()
        ),
        (closed - 1, "let-go"),
        "opened short of the record's close"
    );
    both_said(
        &zero.item_served(&dataset).expect_err("held unserved"),
        closed,
        closed - 1,
    );
}

/// The row reads open. A take of the group the record names does not raise
/// it short, and holds it unserved, saying both numbers.
#[test]
fn a_range_back_open_at_an_older_sequence_than_the_records_close_is_not_raised() {
    let (url, _zero, dataset, record, closed) =
        moved_within_one_database_then_lost("lake_close_open", "open");
    session(&url)
        .execute(
            "UPDATE lake_partition SET writer_group = 1 WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap();
    let was = range_row(&url, &dataset);
    let one = PostgresStore::connect(&url, 4)
        .unwrap()
        .with_groups(Groups::new(1, 2).unwrap());
    one.take_over(&take_items_of(&record, 1, "lake-1-next"))
        .expect("group 1's take raised");
    assert_eq!(range_row(&url, &dataset), was, "raised short of the close");
    both_said(
        &one.item_served(&dataset).expect_err("held unserved"),
        closed,
        closed - 1,
    );
}

/// Review 2's point 7(a), as the book's test of the same name.
#[test]
fn a_range_the_record_places_in_another_group_is_not_raised_by_the_group_it_left() {
    let (url, zero, dataset, record) = seated_lake("lake_close_let_go_lost");
    let mover =
        mover(&zero, Settings::default()).through_record(opener(&record), mover_of(&record));
    assert!(mover.begin(&dataset));
    let ran = mover.run(&dataset, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    session(&url)
        .execute(
            "UPDATE lake_partition SET writer_group = 0, epoch = 1 WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap();
    let was = range_row(&url, &dataset);
    zero.take_over(&take_items_of(&record, 0, "lake-0-again"))
        .expect("group 0's take raised");
    assert_eq!(
        range_row(&url, &dataset),
        was,
        "raised by the group the record moved it out of"
    );
}

fn take_items_of(record: &Scratch, group: u32, holder: &str) -> meridian_changes::TookOver {
    let seat = Seat {
        store: "lake".into(),
        writer_group: group,
        writer_groups: 2,
    };
    let taken =
        meridian_changes::seat::take_items(&*opener(record), &seat, holder, "a next member")
            .unwrap();
    meridian_changes::TookOver {
        member: holder.into(),
        token: Some(taken.token),
        items: taken.items,
        ..meridian_changes::TookOver::unnamed("a next member")
    }
}
