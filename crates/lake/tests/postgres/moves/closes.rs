//! M2 4.2 steps 4 and 5 in the lake: the record's switch writes the
//! sequence the source closed at, and the target opens only where it holds
//! exactly that. A failover that lost the end of what a database held (4.6)
//! is imitated by taking it out again.

use super::*;
use meridian_changes::moves::points;

#[path = "closes/age_bound.rs"]
mod age_bound;
#[path = "closes/as_read.rs"]
mod as_read;
#[path = "closes/back_open.rs"]
mod back_open;
#[path = "closes/begun.rs"]
mod begun;
#[path = "closes/changed_counts.rs"]
mod changed_counts;
#[path = "closes/copy_source.rs"]
mod copy_source;
#[path = "closes/deposed.rs"]
mod deposed;
#[path = "closes/elsewhere.rs"]
mod elsewhere;
#[path = "closes/frozen_record.rs"]
mod frozen_record;
#[path = "closes/held_since.rs"]
mod held_since;
#[path = "closes/lacks_a_right.rs"]
mod lacks_a_right;
#[path = "closes/latest_lost.rs"]
mod latest_lost;
#[path = "closes/let_go_again.rs"]
mod let_go_again;
#[path = "closes/looks.rs"]
mod looks;
#[path = "closes/lower.rs"]
mod lower;
#[path = "closes/moved_home.rs"]
mod moved_home;
#[path = "closes/no_rows.rs"]
mod no_rows;
#[path = "closes/not_known.rs"]
mod not_known;
#[path = "closes/onward.rs"]
mod onward;
#[path = "closes/opens_asked.rs"]
mod opens_asked;
#[path = "closes/source_token.rs"]
mod source_token;
#[path = "closes/strays.rs"]
mod strays;
#[path = "closes/taken_back.rs"]
mod taken_back;
#[path = "closes/unheld.rs"]
mod unheld;
#[path = "closes/unrecorded.rs"]
mod unrecorded;
#[path = "closes/waits.rs"]
mod waits;
#[path = "closes/written_past.rs"]
mod written_past;

pub(super) fn session(url: &str) -> postgres::Client {
    postgres::Client::connect(url, postgres::NoTls).unwrap()
}

/// `partition`'s row in `url` as an earlier commit left it, and the rows
/// past it gone with their latest versions, each commit's as one: `head`,
/// let go or open, naming group 0.
pub(super) fn back_at(url: &str, partition: &str, head: i64, state: &str) {
    let mut client = session(url);
    client
        .batch_execute("SET session_replication_role = replica")
        .unwrap();
    for table in ["lake_row", "lake_latest"] {
        let sql = format!("DELETE FROM {table} WHERE partition = $1 AND sequence > $2");
        client.execute(&sql, &[&partition, &head]).unwrap();
    }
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

pub(super) fn head_of(url: &str, partition: &str) -> i64 {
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
/// source's close with its last rows missing under it.
#[test]
fn a_target_that_lost_its_copys_end_is_not_opened() {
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

/// `group`'s seat taken in the record at `record` by `holder`. By its URL
/// alone: the process keeps a re-take for good
/// ([`meridian_changes::seat::retake_through`]), and one that holds the
/// [`Scratch`] keeps its schema with it.
pub(in super::super) fn take_items_of(
    record: &str,
    group: u32,
    holder: &str,
) -> meridian_changes::TookOver {
    take_items_among(record, group, holder, 2)
}

/// [`take_items_of`], the lake's writer groups `writer_groups` in all.
pub(in super::super) fn take_items_among(
    record: &str,
    group: u32,
    holder: &str,
    writer_groups: u32,
) -> meridian_changes::TookOver {
    let seat = Seat {
        store: "lake".into(),
        writer_group: group,
        writer_groups,
    };
    let open =
        || postgres::Client::connect(record, postgres::NoTls).map_err(|failed| failed.to_string());
    let taken = meridian_changes::seat::take_items(&open, &seat, holder, "a next member").unwrap();
    meridian_changes::TookOver {
        member: holder.into(),
        token: Some(taken.token),
        items: taken.items,
        ..meridian_changes::TookOver::unnamed("a next member")
    }
}

/// A range moved within one database to group 1, its let-go and its open
/// then lost and nothing else: the row reads open at the record's close,
/// naming the group it left.
fn let_go_lost(tag: &str) -> (Scratch, Arc<PostgresStore>, String, Scratch) {
    let (url, zero, dataset, record) = seated_lake(tag);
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
    (url, zero, dataset, record)
}

/// Review 2's point 7(a), as the book's test of the same name.
#[test]
fn a_range_the_record_places_in_another_group_is_not_raised_by_the_group_it_left() {
    let (url, zero, dataset, record) = let_go_lost("lake_close_let_go_lost");
    zero.places_through_record(opener(&record), Arc::new(|| None));
    let was = range_row(&url, &dataset);
    zero.take_over(&take_items_of(&record, 0, "lake-0-again"))
        .expect("group 0's take raised");
    assert_eq!(
        range_row(&url, &dataset),
        was,
        "raised by the group the record moved it out of"
    );
}

/// Case C1: the let-go alone lost, the next mover's sweep opens the range
/// at the close for its group.
#[test]
fn a_range_whose_let_go_alone_was_lost_is_opened_for_its_group_by_the_sweep() {
    let (url, zero, dataset, record) = let_go_lost("lake_close_let_go_alone");
    mover(&zero, Settings::default())
        .through_record(opener(&record), taken_by(&record, "lake-0-next"))
        .finish_or_undo();
    let row = now(&record, &dataset);
    let (group, epoch, generation, state) = range_row(&url, &dataset);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, row.token.epoch, row.token.generation, "open"),
        "opened for its group, under the record's token"
    );
}

/// The same row with the record silent: nothing raised at a take, nor at a
/// look on a new timeline, which answers that the seat is not retaken.
#[test]
fn a_raise_with_the_record_silent_raises_nothing_and_is_looked_at_again() {
    use meridian_changes::timeline::Timeline;
    use std::sync::atomic::{AtomicBool, Ordering};
    let component = "lake-close-test-silent";
    let (url, _zero, dataset, record) = let_go_lost("lake_close_record_silent");
    let store = PostgresStore::connect(&url, 4)
        .unwrap()
        .with_groups(Groups::new(0, 2).unwrap())
        .retaking_as(component);
    let silent = Arc::new(AtomicBool::new(false));
    store.places_through_record(
        {
            let (open, silent) = (opener(&record), Arc::clone(&silent));
            Arc::new(move || match silent.load(Ordering::SeqCst) {
                true => Err("connection refused".to_string()),
                false => open(),
            })
        },
        Arc::new(|| None),
    );
    store
        .take_over(&take_items_of(&record, 0, "lake-0-again"))
        .expect("the record answers");
    let was = range_row(&url, &dataset);
    silent.store(true, Ordering::SeqCst);
    let took = store.take_over(&take_items_of(&record, 0, "lake-0-third"));
    assert!(took.is_err(), "raised, the record not read: {took:?}");
    assert_eq!(range_row(&url, &dataset), was, "nothing raised by the take");
    meridian_changes::seat::retake_through(component, {
        let record = record.to_string();
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            let by = take_items_of(&record, 0, "lake-0-fourth");
            Ok(meridian_changes::seat::Taken {
                token: by.token.expect("a token"),
                items: by.items,
            })
        })
    });
    store.known_by("another/00000001");
    let look = store.follow_timeline().unwrap();
    assert!(matches!(look, Timeline::NotRetaken(_)), "{look:?}");
    assert_eq!(range_row(&url, &dataset), was, "nothing raised by the look");
    silent.store(false, Ordering::SeqCst);
    let look = store.follow_timeline().unwrap();
    assert!(matches!(look, Timeline::Moved(_)), "{look:?}");
    assert_eq!(
        range_row(&url, &dataset),
        was,
        "raised by the group the record moved it out of"
    );
}

/// Two databases, the record's row of a range of group 0's in database 0,
/// written twice.
fn across_recorded(tag: &str) -> (Across, Scratch, String) {
    let a = across(tag, false);
    let partition = a.dataset.clone();
    a.zeros[0]
        .record(
            &partition,
            vec![trade(&partition, "again", "BTC-USD", 21)],
            3_000,
        )
        .unwrap();
    let record = Scratch::ownership_record(
        &test_database(),
        &unique(&format!("{tag}_record")).replace(['-', ':'], "_"),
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
    (a, record, partition)
}

/// Every member with no write-ahead stream, as `tolerant` has none. A test
/// store is in one otherwise, where an open lost after its take-back point
/// was used is not made again ([`taken_back`]).
pub(in super::super) fn no_stream(a: &Across) {
    for store in a.zeros.iter().chain(&a.ones) {
        meridian_lake::Store::in_stream(&**store, meridian_lake::postgres::NO_STREAM);
    }
}

/// A range of two commits moved from database 0 to group 1 in database 1,
/// `lost` done to it between the record's switch and its open there.
pub(super) fn moved_across_then(
    tag: &str,
    lost: impl Fn(&str, &str, i64) + Send + Sync + 'static,
) -> (Across, Scratch, String, i64) {
    let (a, record, partition) = across_recorded(tag);
    let mover = a.mover().through_record(opener(&record), mover_of(&record));
    let (at, of) = (a.urls[1].to_string(), partition.clone());
    points::arm(
        "lake.switch.between",
        &partition,
        Arc::new(move |_: &str| -> Result<(), String> {
            lost(&at, &of, head_of(&at, &of));
            Err("the target's database failed over".into())
        }),
    );
    assert!(mover.begin(&partition));
    let ran = mover.run(&partition, 1, &Asked::default());
    points::disarm("lake.switch.between", &partition);
    assert!(matches!(ran, Ok(Ended::Moved(_))), "switched: {ran:?}");
    let closed = head_of(&a.urls[0], &partition);
    (a, record, partition, closed)
}

pub(super) fn sweep(a: &Across, record: &Scratch) {
    a.mover()
        .through_record(opener(record), taken_by(record, "lake-0-next"))
        .finish_or_undo();
}

/// `act`, an open of `partition` in its target among it, the mover stopped
/// before the source lets its latest versions go: what a failover of the
/// target just after that open finds. A copy lost later than that is not
/// made again ([`latest_lost`]).
pub(super) fn before_the_let_go(partition: &str, act: impl FnOnce()) {
    let stopped = |_: &str| -> Result<(), String> { Err("stopped here".into()) };
    points::arm("lake.let-go.read", partition, Arc::new(stopped));
    act();
    points::disarm("lake.let-go.read", partition);
}

pub(super) fn row_gone(url: &str, partition: &str) {
    back_at(url, partition, 0, "let-go");
    session(url)
        .execute(
            "DELETE FROM lake_partition WHERE dataset = $1",
            &[&partition],
        )
        .unwrap();
}

/// Every latest version the database at `url` holds of `partition`'s.
fn latest_held(url: &str, partition: &str) -> Vec<(String, i64)> {
    let sql = "SELECT row_key, version FROM lake_latest WHERE dataset = $1 ORDER BY row_key";
    let rows = session(url).query(sql, &[&partition]).unwrap();
    rows.iter().map(|row| (row.get(0), row.get(1))).collect()
}

/// A latest read answers each key of `partition`'s rows in the source.
fn latest_answered(a: &Across, partition: &str) {
    let sql = "SELECT subject, row_key FROM lake_row WHERE partition = $1";
    let written = session(&a.urls[0]).query(sql, &[&partition]).unwrap();
    assert!(!written.is_empty(), "the source keeps its rows");
    for row in written {
        let (subject, key): (String, String) = (row.get(0), row.get(1));
        let read = a.zero.read(&latest_query(&a.dataset, &subject, true));
        let read = keys_of(&read.unwrap());
        assert!(read.contains(&key), "{key} not answered: {read:?}");
    }
}

/// Group 1's writer with its seat taken in `record`, and its take raised in
/// database 1.
fn group_1_seated(a: &Across, record: &Scratch) {
    let one = &a.ones[1];
    let by = take_items_of(record, 1, "lake-1");
    let seated = assignment::Mover {
        holder: by.member.clone(),
        seat: by.token.expect("a token"),
    };
    one.places_through_record(opener(record), Arc::new(move || Some(seated.clone())));
    one.take_over(&by).expect("group 1's take raised");
}

/// Copied again by one sweep and opened under the record's token, with the
/// source's digest at its close; its group's writer, which took its seat
/// before the sweep, writes to it with no take since. A latest read answers
/// every key of it: the source has its latest versions still and the copy
/// brings each. Once it let them go, a target that lost some is held by name
/// and never opened ([`latest_lost`]).
fn served_again(a: &Across, record: &Scratch, partition: &str, closed: i64) {
    let one = &a.ones[1];
    group_1_seated(a, record);
    let latest = latest_held(&a.urls[0], partition);
    sweep(a, record);
    assert!(!latest.is_empty(), "the source let its latest versions go");
    assert_eq!(latest_held(&a.urls[1], partition), latest, "copied whole");
    latest_answered(a, partition);
    let source = a.zeros[0].range_tip(partition).unwrap().expect("a row");
    let target = a.zeros[1].range_tip(partition).unwrap().expect("a row");
    assert_eq!(
        (target.head, target.held, &target.held_digest),
        (closed as u64, closed as u64, &source.held_digest),
        "the source's rows, at its close"
    );
    let row = now(record, partition);
    let (group, epoch, generation, state) = range_row(&a.urls[1], partition);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, row.token.epoch, row.token.generation, "open")
    );
    assert_eq!(range_row(&a.urls[0], partition).3, "let-go");
    one.record(
        partition,
        vec![trade(partition, "after", "BTC-USD", 31)],
        4_000,
    )
    .expect("written");
    assert_eq!(head_of(&a.urls[1], partition), closed + 1);
}

/// Case A, the target's row gone back below the close.
#[test]
fn a_copy_that_lost_its_end_is_made_again_by_the_sweep_and_served() {
    let (a, record, partition, closed) = moved_across_then("lake-again", |url, of, whole| {
        back_at(url, of, whole - 1, "let-go")
    });
    served_again(&a, &record, &partition, closed);
}

/// Case A, the target with no row of it at all, nor a latest version.
#[test]
fn a_copy_whose_row_was_lost_is_made_again_by_the_sweep_and_served() {
    let (a, record, partition, closed) = moved_across_then("lake-again-none", |url, of, _| {
        row_gone(url, of);
        assert_eq!(latest_held(url, of), []);
    });
    served_again(&a, &record, &partition, closed);
}

/// Case A, the target's row back open below the close, which its writer's
/// take then held unserved.
#[test]
fn a_copy_back_open_short_is_made_again_by_the_sweep_and_served() {
    let (a, record, partition, closed) = moved_across_then("lake-again-short", |url, of, whole| {
        back_at(url, of, whole - 1, "open")
    });
    session(&a.urls[1])
        .execute(
            "UPDATE lake_partition SET writer_group = 1 WHERE dataset = $1",
            &[&partition],
        )
        .unwrap();
    served_again(&a, &record, &partition, closed);
}

/// Case B1: the source's let-go lost too, its row back open at the close
/// under its older token.
#[test]
fn a_copy_is_made_again_from_a_source_whose_let_go_was_lost_too() {
    let (a, record, partition, closed) = moved_across_then("lake-again-open", |url, of, whole| {
        back_at(url, of, whole - 1, "let-go")
    });
    no_stream(&a);
    session(&a.urls[0])
        .execute(
            "UPDATE lake_partition SET writer_group = 0, state = 'open', generation = 1
              WHERE dataset = $1",
            &[&partition],
        )
        .unwrap();
    served_again(&a, &record, &partition, closed);
}

/// Case B2: the source went back below the close too. Unserved, with both
/// sequences, each database read, and that none holds the close.
#[test]
fn a_close_no_database_holds_is_named_with_every_database_read() {
    let (a, record, partition, closed) = moved_across_then("lake-nowhere", |url, of, whole| {
        back_at(url, of, whole - 1, "let-go")
    });
    back_at(&a.urls[0], &partition, closed - 1, "open");
    sweep(&a, &record);
    let words = a.zeros[1]
        .item_served(&partition)
        .expect_err("held unserved");
    both_said(&words, closed, closed - 1);
    for said in [
        partition.as_str(),
        "no database holds the close",
        "lake database 0 holds it",
        "lake database 1 holds it",
    ] {
        assert!(words.contains(said), "{said} not said: {words}");
    }
    assert_eq!(head_of(&a.urls[1], &partition), closed - 1, "not copied");
}

/// Case C2: one database, its tail lost. Named the same.
#[test]
fn a_close_the_one_database_lost_is_named() {
    let (url, zero, dataset, record, closed) =
        moved_within_one_database_then_lost("lake_close_one_named", "open");
    mover(&zero, Settings::default())
        .through_record(opener(&record), taken_by(&record, "lake-0-next"))
        .finish_or_undo();
    let words = zero.item_served(&dataset).expect_err("held unserved");
    both_said(&words, closed, closed - 1);
    assert!(words.contains("no database holds the close"), "{words}");
    assert_eq!(range_row(&url, &dataset).3, "open", "nothing written");
}

/// Two databases hold it whole and let go at the close, and the record can't
/// be asked yet which its last move came from: that is not known, so nothing
/// is copied and both are named.
#[test]
fn a_copy_with_two_databases_at_its_close_is_not_made_again_and_both_are_named() {
    let (urls, zeros, dataset, record) = three_databases("lake-two-sources");
    session(&record)
        .batch_execute("DROP FUNCTION ownership_item_last_switch(text, text)")
        .unwrap();
    let mover = |holder: &str| {
        Mover::new(
            zeros.clone(),
            zeros[0].groups(),
            Settings {
                switch: std::time::Duration::from_secs(5),
                ..Default::default()
            },
            Arc::new(SystemClock),
        )
        .through_record(opener(&record), taken_of(&record, holder, 3))
    };
    let (at, of) = (urls[0].to_string(), dataset.clone());
    points::arm(
        "lake.switch.between",
        &dataset,
        Arc::new(move |_: &str| -> Result<(), String> {
            row_gone(&at, &of);
            Err("the target's database failed over".into())
        }),
    );
    let ran = mover("lake-0").run(&dataset, 0, &Asked::default());
    points::disarm("lake.switch.between", &dataset);
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let source = zeros[2].range_tip(&dataset).unwrap().expect("a row");
    zeros[1]
        .copy_range_from(&zeros[2], &dataset, 0, None)
        .unwrap();
    zeros[1]
        .point_moved_in(&zeros[2], &dataset, source.head, 0, None)
        .unwrap();
    mover("lake-0-next").finish_or_undo();
    assert_eq!(
        zeros[0].range_tip(&dataset).unwrap(),
        None,
        "copied from one of two"
    );
    let words = zeros[0].item_served(&dataset).expect_err("held unserved");
    for said in [
        format!("closed at sequence {}", source.head),
        "2 other databases hold the close".to_string(),
        "lake database 1 holds it".to_string(),
        "lake database 2 holds it".to_string(),
    ] {
        assert!(words.contains(&said), "{said} not said: {words}");
    }
}

/// A row let go past its last move's close, in the one database: written
/// after its open, and let go by a move undone since (M2 4.2, Abort).
fn let_go_past_its_close(tag: &str) -> (Scratch, Arc<PostgresStore>, String, Scratch, i64) {
    let (url, zero, dataset, record) = seated_lake(tag);
    let mover =
        mover(&zero, Settings::default()).through_record(opener(&record), mover_of(&record));
    assert!(mover.begin(&dataset));
    let ran = mover.run(&dataset, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let one = PostgresStore::connect(&url, 4)
        .unwrap()
        .with_groups(Groups::new(1, 2).unwrap());
    one.places_through_record(opener(&record), Arc::new(|| None));
    one.take_over(&take_items_of(&record, 1, "lake-1"))
        .expect("group 1's take raised");
    one.record(&dataset, vec![trade(&dataset, "r1", "BTC-USD", 11)], 2_000)
        .expect("written");
    let past = head_of(&url, &dataset);
    let closed = now(&record, &dataset).closed_sequence;
    assert!(closed.is_some_and(|closed| (closed as i64) < past));
    session(&url)
        .execute(
            "UPDATE lake_partition SET state = 'let-go' WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap();
    (url, zero, dataset, record, past)
}

/// Its rows whole, it is this database's own history: opened where it let
/// go, as the book's.
#[test]
fn a_range_let_go_past_its_close_opens_where_it_let_go() {
    let (url, zero, dataset, record, past) = let_go_past_its_close("lake_close_past");
    mover(&zero, Settings::default())
        .through_record(opener(&record), taken_by(&record, "lake-0-next"))
        .finish_or_undo();
    assert_eq!(
        (
            head_of(&url, &dataset),
            range_row(&url, &dataset).3.as_str()
        ),
        (past, "open")
    );
}

/// Its rows not whole, it is not.
#[test]
fn a_range_let_go_past_its_close_with_a_row_missing_opens_nothing() {
    let (url, zero, dataset, record, past) = let_go_past_its_close("lake_close_past_broken");
    let mut client = session(&url);
    client
        .batch_execute("SET session_replication_role = replica")
        .unwrap();
    client
        .execute(
            "DELETE FROM lake_row WHERE partition = $1 AND sequence = $2",
            &[&dataset, &past],
        )
        .unwrap();
    mover(&zero, Settings::default())
        .through_record(opener(&record), taken_by(&record, "lake-0-next"))
        .finish_or_undo();
    assert_eq!(range_row(&url, &dataset).3, "let-go");
    assert!(zero.item_served(&dataset).is_err(), "held unserved");
}

/// A mark dropped before its move began leaves the dataset free, and one a
/// move takes over is freed as it ends, a later one's mark left alone.
#[test]
fn a_mark_is_free_dropped_before_its_move_and_as_its_move_ends() {
    let (_url, zero, dataset, record) = seated_lake("lake-mark");
    zero.record(&dataset, vec![trade(&dataset, "r1", "BTC-USD", 11)], 2_000)
        .unwrap();
    let mover =
        mover(&zero, Settings::default()).through_record(opener(&record), mover_of(&record));
    let marked = mover.mark(&dataset).expect("free");
    assert!(mover.mark(&dataset).is_none(), "a move is under way in it");
    drop(marked);
    let marked = mover.mark(&dataset).expect("free: its move never began");
    let ran = mover.run_marked(&dataset, 1, &Asked::default(), marked);
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let _later = mover.mark(&dataset).expect("free: its move ended");
    assert!(mover.mark(&dataset).is_none(), "the later one's stands");
}
