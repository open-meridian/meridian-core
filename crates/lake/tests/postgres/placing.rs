//! B1 rows part 4d, L9 and L10: a new lake dataset placed in the ownership
//! record by its own group's writer, under its own seat, before its first
//! write (M2 10.7, amended: DL 2026-12-20, "CONSENSUS: rows 4d L9"); and a
//! silent control database refusing a new dataset by name (T12).

use super::*;
use meridian_changes::assignment::{self, Assigned, Item};
use meridian_changes::groups::Groups;
use meridian_changes::moves::points;
use meridian_changes::seat::{Seat, CONTROL_SILENT};
use meridian_changes::token::Token;
use meridian_lake::partition_moves::OpenRecord;
use meridian_lake::store::StoreError;

/// A two-group lake in one database, a record with both seats seeded, and
/// group 1's writer taken over under its seat's token from the record
/// (`holder`), placing its new datasets through it.
struct Placing {
    url: Scratch,
    record: Scratch,
    one: Arc<PostgresStore>,
    seat: Token,
}

fn placing(tag: &str) -> Placing {
    let (url, migrated) = isolated(tag);
    drop(migrated);
    let one = Arc::new(
        PostgresStore::connect(&url, 4)
            .unwrap()
            .with_groups(Groups::new(1, 2).unwrap()),
    );
    one.adopt().unwrap();
    let record = Scratch::ownership_record(
        &test_database(),
        &unique(&format!("{tag}_record")).replace(['-', ':'], "_"),
    );
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    for group in 0..2 {
        client
            .execute("SELECT ownership_seed_seat('lake', 2, $1, 1)", &[&group])
            .unwrap();
    }
    meridian_changes::seat::pass_seed(&mut client, "lake").unwrap();
    let taken = meridian_changes::seat::take_items(
        &*opener(&record),
        &seat_of(1),
        "lake-1",
        "a test's writer",
    )
    .unwrap();
    Store::take_over(
        one.as_ref(),
        &meridian_changes::TookOver {
            member: "lake-1".into(),
            previous: String::new(),
            why: "a test's takeover".into(),
            at_ns: 1,
            token: Some(taken.token),
            items: taken.items,
        },
    )
    .unwrap();
    let seat = taken.token;
    one.places_through_record(
        opener(&record),
        Arc::new(move || {
            Some(assignment::Mover {
                holder: "lake-1".into(),
                seat,
            })
        }),
    );
    Placing {
        url,
        record,
        one,
        seat,
    }
}

fn seat_of(writer_group: u32) -> Seat {
    Seat {
        store: "lake".into(),
        writer_group,
        writer_groups: 2,
    }
}

fn opener(record: &Scratch) -> Arc<OpenRecord> {
    let record = record.clone();
    Arc::new(move || {
        postgres::Client::connect(&record, postgres::NoTls).map_err(|failed| failed.to_string())
    })
}

/// A new dataset whose rendezvous owner over two groups is `group`.
fn owned_by(group: u32, tag: &str) -> String {
    (0..)
        .map(|n| unique(&format!("coinbase-1:{tag}{n}")))
        .find(|dataset| meridian_changes::groups::owner(dataset, 2) == group)
        .unwrap()
}

fn item(dataset: &str) -> Item {
    Item {
        store: "lake".into(),
        item: dataset.into(),
    }
}

fn held(record: &Scratch, dataset: &str) -> Option<Assigned> {
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    assignment::now(&mut client, &item(dataset)).unwrap()
}

fn causes(record: &Scratch, dataset: &str) -> Vec<String> {
    postgres::Client::connect(record, postgres::NoTls)
        .unwrap()
        .query(
            "SELECT cause FROM ownership_change WHERE what = 'assignment:lake/' || $1
              ORDER BY sequence",
            &[&dataset],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The lake's row of `dataset`, where it has one: writer group, epoch,
/// generation, state.
fn head_row(url: &str, dataset: &str) -> Option<(Option<i32>, i64, i32, String)> {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query_opt(
            "SELECT writer_group, epoch, generation, state FROM lake_partition
              WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
}

fn write(store: &PostgresStore, dataset: &str, key: &str) -> Result<(), StoreError> {
    meridian_bus::read_after::within_deadline(
        Some(std::time::Instant::now() + std::time::Duration::from_secs(20)),
        || store.record(dataset, vec![trade(dataset, key, "BTC-USD", 10)], 1_000),
    )
    .map(|_| ())
}

/// L9 (DL 2026-12-20, CTO condition 6, first case): a first write to group
/// 1's new dataset in a two-group lake places it in the record -- the row
/// (group 1, its database, `ItemAssigned`) under group 1's seat's token --
/// then makes its head there at that token, and commits within the write's
/// deadline. Before, no row was placed: the head was begun under the
/// lake's own anchor alone.
#[test]
fn a_first_write_to_a_new_dataset_places_its_row_under_its_groups_seat_then_its_head() {
    let lake = placing("place_first");
    let dataset = owned_by(1, "new");
    write(&lake.one, &dataset, "n0").expect("committed within its deadline");
    let row = held(&lake.record, &dataset).expect("the record places the dataset");
    assert_eq!(
        (row.writer_group, row.database, row.moving_to, row.token),
        (1, Some(0), None, lake.seat),
        "group 1's, its database's, at its seat's token"
    );
    assert_eq!(causes(&lake.record, &dataset), ["ItemAssigned"]);
    assert_eq!(
        head_row(&lake.url, &dataset),
        Some((
            Some(1),
            lake.seat.epoch as i64,
            lake.seat.generation as i32,
            "open".to_string()
        )),
        "its head, naming its group, raised to the item's token"
    );
    // Placed once: a second write places nothing again.
    write(&lake.one, &dataset, "n1").expect("written again");
    assert_eq!(causes(&lake.record, &dataset), ["ItemAssigned"]);
}

/// L9 (CTO conditions 2 and 4): another group's new dataset -- by the
/// record's count -- is answered "not the owner" naming that group, and
/// nothing is written in the record or the lake. A race lost to another
/// group's insert leaves its one row, and the loser answers "not the
/// owner" naming the winner. Before, group 1 began both datasets itself.
#[test]
fn a_new_dataset_another_group_owns_or_won_is_answered_not_the_owner_naming_it() {
    let lake = placing("place_other");
    let theirs = owned_by(0, "theirs");
    match write(&lake.one, &theirs, "t0") {
        Err(StoreError::NotOwned { partition, group }) => {
            assert_eq!((partition.as_str(), group), (theirs.as_str(), 0));
        }
        other => panic!("not the owner, naming group 0: {other:?}"),
    }
    assert_eq!(held(&lake.record, &theirs), None, "nothing placed");
    assert_eq!(head_row(&lake.url, &theirs), None, "nothing begun");

    // The race: group 0's holder places group 1's dataset first, between
    // group 1's read and its insert.
    let zero =
        meridian_changes::seat::take(&*opener(&lake.record), &seat_of(0), "lake-0", "a test")
            .unwrap();
    let raced = owned_by(1, "raced");
    let record = lake.record.clone();
    points::arm(
        "lake.place.assign",
        &raced,
        Arc::new(move |dataset: &str| -> Result<(), String> {
            let mut client =
                postgres::Client::connect(&record, postgres::NoTls).map_err(|e| e.to_string())?;
            client
                .execute(
                    "SELECT * FROM ownership_assign_item('lake', $1, 0, 0, 'lake-0', $2, $3)",
                    &[&dataset, &(zero.generation as i32), &(zero.epoch as i64)],
                )
                .map(|_| ())
                .map_err(|e| e.to_string())
        }),
    );
    let answered = write(&lake.one, &raced, "r0");
    points::disarm("lake.place.assign", &raced);
    match answered {
        Err(StoreError::NotOwned { partition, group }) => {
            assert_eq!(
                (partition.as_str(), group),
                (raced.as_str(), 0),
                "the winner"
            );
        }
        other => panic!("not the owner, naming the winner: {other:?}"),
    }
    let row = held(&lake.record, &raced).unwrap();
    assert_eq!((row.writer_group, row.database), (0, Some(0)), "one row");
    assert_eq!(causes(&lake.record, &raced), ["ItemAssigned"]);
    assert_eq!(head_row(&lake.url, &raced), None, "nothing begun here");
}

/// L9 (CTO condition 3): a crash between the row and the head -- the row
/// inserted, the write ended before its transaction -- is finished by the
/// next write, which finds the row naming its group and makes the head.
/// Before, nothing was placed, so nothing was left to finish.
#[test]
fn a_crash_between_the_row_and_the_head_is_finished_by_the_next_write() {
    let lake = placing("place_crash");
    let dataset = owned_by(1, "crash");
    points::arm(
        "lake.place.assigned",
        &dataset,
        Arc::new(|_: &str| -> Result<(), String> {
            Err("a test's crash after the row".to_string())
        }),
    );
    let crashed = write(&lake.one, &dataset, "c0");
    points::disarm("lake.place.assigned", &dataset);
    assert!(crashed.is_err(), "ended after the row: {crashed:?}");
    assert_eq!(
        held(&lake.record, &dataset).map(|row| row.writer_group),
        Some(1)
    );
    assert_eq!(head_row(&lake.url, &dataset), None, "no head yet");
    write(&lake.one, &dataset, "c1").expect("the next write finishes it");
    assert_eq!(
        head_row(&lake.url, &dataset).map(|row| (row.0, row.1)),
        Some((Some(1), lake.seat.epoch as i64))
    );
    assert_eq!(causes(&lake.record, &dataset), ["ItemAssigned"], "one row");
}

/// L9 (CTO condition 6): a writer whose seat was taken by another since
/// places nothing: the record refuses its insert naming the seat, and the
/// write is refused with those words, nothing begun.
#[test]
fn a_deposed_holder_of_its_groups_seat_places_nothing() {
    let lake = placing("place_deposed");
    meridian_changes::seat::take(
        &*opener(&lake.record),
        &seat_of(1),
        "lake-1-next",
        "a test's next writer",
    )
    .unwrap();
    let dataset = owned_by(1, "deposed");
    match write(&lake.one, &dataset, "d0") {
        Err(StoreError::Unavailable(words)) => assert!(
            words.contains(&format!("dataset {dataset} cannot be begun"))
                && words.contains("the seat lake/1 is lake-1-next@"),
            "{words}"
        ),
        other => panic!("refused naming the seat: {other:?}"),
    }
    assert_eq!(held(&lake.record, &dataset), None, "nothing placed");
    assert_eq!(head_row(&lake.url, &dataset), None, "nothing begun");
}

/// L10 (T12): with the control database silent, a new dataset is refused
/// naming it, in T12's words, and nothing is begun; a dataset begun before
/// is written as ever. Before, the new dataset was begun without the
/// record.
#[test]
fn a_silent_control_database_refuses_a_new_dataset_naming_it() {
    let lake = placing("place_silent");
    let begun = owned_by(1, "begun");
    write(&lake.one, &begun, "b0").expect("placed while the record answers");
    let silent = Arc::new(
        PostgresStore::connect(&lake.url, 4)
            .unwrap()
            .with_groups(Groups::new(1, 2).unwrap()),
    );
    silent.adopt().unwrap();
    Store::take_over(
        silent.as_ref(),
        &meridian_changes::TookOver {
            member: "lake-1".into(),
            previous: String::new(),
            why: "a test's takeover".into(),
            at_ns: 2,
            token: Some(lake.seat),
            items: Vec::new(),
        },
    )
    .unwrap();
    let seat = lake.seat;
    silent.places_through_record(
        Arc::new(|| -> Result<postgres::Client, String> { Err("connection refused".to_string()) }),
        Arc::new(move || {
            Some(assignment::Mover {
                holder: "lake-1".into(),
                seat,
            })
        }),
    );
    let dataset = owned_by(1, "silent");
    match write(&silent, &dataset, "s0") {
        Err(StoreError::Unavailable(words)) => assert!(
            words.contains(&format!("dataset {dataset} cannot be begun"))
                && words.contains(CONTROL_SILENT),
            "{words}"
        ),
        other => panic!("refused naming the dataset and the silence: {other:?}"),
    }
    assert_eq!(head_row(&lake.url, &dataset), None, "nothing begun");
    write(&silent, &begun, "b1").expect("a begun dataset written as ever");
}

/// A one-group lake wired no record begins a new dataset as before. Wired
/// one that does not answer, it begins none, refused to be asked again (M2
/// 6.1; DL 2026-12-22, rows PR 1b session 3's traces, ruling 1(b), which
/// L9's last case gave way to), and what it had begun is written on.
#[test]
fn a_one_group_lake_begins_a_new_dataset_with_no_record_wired_and_none_where_it_is_silent() {
    let (url, store) = isolated("place_one");
    let dataset = unique("coinbase-1:one");
    write(&store, &dataset, "o0").expect("begun as before");
    assert!(head_row(&url, &dataset).is_some());
    store.places_through_record(
        Arc::new(|| -> Result<postgres::Client, String> { Err("connection refused".to_string()) }),
        Arc::new(|| None),
    );
    let new = unique("coinbase-1:two");
    match write(&store, &new, "n0") {
        Err(StoreError::Unavailable(words)) => assert!(
            words.contains(&format!("dataset {new} cannot be begun"))
                && words.contains(CONTROL_SILENT),
            "{words}"
        ),
        other => panic!("refused naming the dataset and the silence: {other:?}"),
    }
    assert_eq!(head_row(&url, &new), None, "nothing begun");
    write(&store, &dataset, "o1").expect("a begun dataset written as ever");
}

/// R3 F3 (M2 3.3 N1, the token the record answered for that act; liveness):
/// a dataset placed under a generation that its database's heads have
/// passed before its head is made -- a restore's raise, and a take at the
/// new generation, between the placing and the head -- is refused as
/// fenced at that write; once its writer's seat is taken again at the new
/// generation, its next write places it again and makes its head under
/// the record's token now. Before, the placing's token stayed cached: every
/// later write made the head under the old generation and was refused, the
/// dataset unwritable until the process restarted.
#[test]
fn a_dataset_whose_head_was_not_made_under_its_placing_is_placed_again_at_its_next_write() {
    let lake = placing("place_again");
    let dataset = owned_by(1, "again");
    let (url, record) = (lake.url.to_string(), lake.record.to_string());
    points::arm(
        "lake.place.assigned",
        &dataset,
        Arc::new(move |_: &str| -> Result<(), String> {
            let failed = |failed: postgres::Error| failed.to_string();
            postgres::Client::connect(&record, postgres::NoTls)
                .map_err(failed)?
                .execute(
                    "SELECT ownership_raise_generation('restore', 'a-test-restore', 1, 2)",
                    &[],
                )
                .map_err(failed)?;
            // As a take at the new generation leaves the database's heads.
            let raised = postgres::Client::connect(&url, postgres::NoTls)
                .map_err(failed)?
                .execute(
                    "UPDATE lake_change_head SET generation = 2 WHERE partition = 'control'",
                    &[],
                )
                .map_err(failed)?;
            (raised == 1)
                .then_some(())
                .ok_or_else(|| "no control head".to_string())
        }),
    );
    let first = write(&lake.one, &dataset, "a0");
    points::disarm("lake.place.assigned", &dataset);
    assert!(
        matches!(first, Err(StoreError::Fenced(_))),
        "made under the placing's generation, below its database's: {first:?}"
    );
    assert_eq!(head_row(&lake.url, &dataset), None, "no head made");
    let taken = meridian_changes::seat::take_items(
        &*opener(&lake.record),
        &seat_of(1),
        "lake-1",
        "a test's writer, at the new generation",
    )
    .unwrap();
    assert_eq!(taken.token.generation, 2);
    Store::take_over(
        lake.one.as_ref(),
        &meridian_changes::TookOver {
            member: "lake-1".into(),
            previous: String::new(),
            why: "a test's takeover at the new generation".into(),
            at_ns: 2,
            token: Some(taken.token),
            items: taken.items,
        },
    )
    .unwrap();
    write(&lake.one, &dataset, "a1")
        .expect("placed again at the next write, its head made under the record's token now");
    assert_eq!(
        head_row(&lake.url, &dataset),
        Some((Some(1), taken.token.epoch as i64, 2, "open".to_string())),
        "its head at the new generation"
    );
}

/// Two databases, a dataset of group 1's held in database 0 and split there,
/// its children's rows in the record and its own gone, as a seed after the
/// split leaves them; and a member of group 1, whose home is database 1,
/// that has read none of its ranges.
fn split_elsewhere() -> (Vec<Scratch>, meridian_lake::spread::Spread, String, Scratch) {
    clocked();
    let urls = two_databases();
    let dataset = owned_by(1, "again");
    let before = spread(&urls, 1);
    let there = before.database(0);
    there.adopt().unwrap();
    there
        .record(&dataset, vec![trade(&dataset, "s0", "BTC-USD", 10)], 1_000)
        .unwrap();
    let split = there
        .split_partition(&dataset, "tests", "before the record", 1_100)
        .unwrap();
    let record = Scratch::ownership_record(
        &test_database(),
        &unique("place_split_record").replace(['-', ':'], "_"),
    );
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    for group in 0..2 {
        client
            .execute("SELECT ownership_seed_seat('lake', 2, $1, 9)", &[&group])
            .unwrap();
    }
    for child in &split.children {
        assignment::seed(&mut client, &item(child), 1, 0, 1).unwrap();
    }
    meridian_changes::seat::pass_seed(&mut client, "lake").unwrap();
    let one = spread(&urls, 1);
    let taken = meridian_changes::seat::take_items(
        &*opener(&record),
        &seat_of(1),
        "lake-1_a",
        "a test's writer",
    )
    .unwrap();
    let seat = taken.token;
    Store::take_over(
        &one,
        &meridian_changes::TookOver {
            token: Some(seat),
            items: taken.items,
            ..meridian_changes::TookOver::unnamed("a test's takeover")
        },
    )
    .unwrap();
    for d in 0..2 {
        one.database(d).places_through_record(
            opener(&record),
            Arc::new(move || {
                Some(assignment::Mover {
                    holder: "lake-1_a".into(),
                    seat,
                })
            }),
        );
    }
    (urls, one, dataset, record)
}

/// The dataset's second row, asked of `write` within a write's deadline.
fn asked_second<T>(dataset: &str, write: impl FnOnce(Vec<Observation>) -> T) -> T {
    meridian_bus::read_after::within_deadline(
        Some(std::time::Instant::now() + std::time::Duration::from_secs(20)),
        || write(vec![trade(dataset, "s1", "BTC-USD", 20)]),
    )
}

/// The second row held once, in a child in database 0, and nothing of the
/// dataset begun in database 1.
fn held_in_a_child(urls: &[Scratch], dataset: &str) {
    assert_eq!(head_row(&urls[1], dataset), None, "no head in database 1");
    let heads: i64 = postgres::Client::connect(&urls[0], postgres::NoTls)
        .unwrap()
        .query_one(
            "SELECT count(*) FROM lake_partition WHERE parent = $1 AND head = 2",
            &[&dataset],
        )
        .unwrap()
        .get(0);
    assert_eq!(
        heads, 1,
        "one child holds the second row, past the parent's"
    );
}

/// DL 2026-12-22, "three follow-ups to the split ruling", 1 (test 3): the
/// dataset asked of its owner's home, database 1, itself: no head is made
/// there and the write is refused to be asked again; asked again of the
/// member, it is recorded in a child. Before, the record placed the dataset
/// again and its whole range was begun in database 1, beside its open
/// ranges.
#[test]
fn a_dataset_split_in_another_database_is_not_begun_again_by_a_member_that_never_read_it() {
    let (urls, one, dataset, record) = split_elsewhere();
    match asked_second(&dataset, |rows| {
        one.database(1).record(&dataset, rows, 2_000)
    }) {
        Err(StoreError::Unavailable(words)) => assert!(
            words.contains("was split") && words.contains("ask again"),
            "{words}"
        ),
        other => panic!("a split dataset is begun again: {other:?}"),
    }
    assert_eq!(head_row(&urls[1], &dataset), None, "no head in database 1");
    assert_eq!(held(&record, &dataset), None, "no row of it again");
    asked_second(&dataset, |rows| one.record(&dataset, rows, 2_000))
        .expect("recorded in a range of it, asked again");
    held_in_a_child(&urls, &dataset);
}

/// The same, asked of the member: its look at every database finds the
/// dataset's closed head in database 0 and the write goes there, to the
/// range that holds it, refused once at no database (DL 2026-12-22, rows PR
/// 1b session 3's traces, ruling 1(a)).
#[test]
fn a_dataset_split_in_another_database_is_written_there_by_a_member_that_never_read_it() {
    let (urls, one, dataset, record) = split_elsewhere();
    asked_second(&dataset, |rows| one.record(&dataset, rows, 2_000))
        .expect("recorded in a range of it");
    held_in_a_child(&urls, &dataset);
    assert_eq!(held(&record, &dataset), None, "no row of it again");
}
