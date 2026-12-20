//! B1 rows part 4d: the lake's range move through the ownership record
//! (M2 4.2 steps 1-5, and Abort): the mover's compare-and-sets around the
//! lake's own let-go, copy, compare and open.

use super::*;
use meridian_changes::assignment::{self, Assigned, Item};
use meridian_changes::groups::Groups;
use meridian_changes::seat::Seat;
use meridian_lake::partition_moves::{Asked, Ended, Mover, Settings};

/// One lake database, two writer groups, each taken over there (its epoch
/// its own), a dataset of group 0's written once, and a record holding
/// both groups' seats with the dataset seeded at group 0, database 0: the
/// lake, group 0's store, the dataset and the record.
fn seated_lake(tag: &str) -> (Scratch, Arc<PostgresStore>, String, Scratch) {
    let (url, migrated) = isolated(tag);
    drop(migrated);
    let member = |group: u32| {
        let store = Arc::new(
            PostgresStore::connect(&url, 4)
                .unwrap()
                .with_groups(Groups::new(group, 2).unwrap()),
        );
        store.adopt().unwrap();
        store
    };
    let (zero, _one) = (member(0), member(1));
    let dataset = (0..)
        .map(|n| unique(&format!("coinbase-1:rec{n}")))
        .find(|dataset| meridian_changes::groups::owner(dataset, 2) == 0)
        .unwrap();
    zero.record(&dataset, vec![trade(&dataset, "r0", "BTC-USD", 10)], 1_000)
        .unwrap();
    zero.pin_owners().unwrap();
    zero.read_owners().unwrap();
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
    assignment::seed(&mut client, &item(&dataset), 0, 0, 1).unwrap();
    (url, zero, dataset, record)
}

fn opener(record: &Scratch) -> Arc<meridian_lake::partition_moves::OpenRecord> {
    let record = record.clone();
    Arc::new(move || {
        postgres::Client::connect(&record, postgres::NoTls).map_err(|failed| failed.to_string())
    })
}

/// The mover's seat as the record answers it: group 0's seat taken there,
/// once, and answered at each ask.
fn mover_of(record: &Scratch) -> Arc<assignment::Seated> {
    let open = opener(record);
    let seat = Seat {
        store: "lake".into(),
        writer_group: 0,
        writer_groups: 2,
    };
    let token = meridian_changes::seat::take(&*open, &seat, "lake-0", "a test's mover").unwrap();
    Arc::new(move || {
        Some(assignment::Mover {
            holder: "lake-0".into(),
            seat: token,
        })
    })
}

fn item(dataset: &str) -> Item {
    Item {
        store: "lake".into(),
        item: dataset.into(),
    }
}

fn now(record: &Scratch, dataset: &str) -> Assigned {
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    assignment::now(&mut client, &item(dataset))
        .unwrap()
        .expect("the record holds the dataset")
}

/// The causes of the record's change rows for `dataset`'s item, oldest
/// first.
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

/// The lake's row of `dataset`: writer group, epoch, generation, state.
fn range_row(url: &str, dataset: &str) -> (i32, i64, i32, String) {
    let row = postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query_one(
            "SELECT writer_group, epoch, generation, state FROM lake_partition
              WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap();
    (row.get(0), row.get(1), row.get(2), row.get(3))
}

fn mover(zero: &Arc<PostgresStore>, settings: Settings) -> Mover {
    Mover::new(
        vec![Arc::clone(zero)],
        zero.groups(),
        settings,
        Arc::new(SystemClock),
    )
}

/// M2 4.2 steps 1, 4 and 5: a range's move between writer groups is
/// intended in the record, switched there with a new epoch, and the
/// target's row is opened under the record's new token, both its parts.
/// Before, the record was never asked: the row was named the target at its
/// group's epoch in the lake and the record still named group 0.
#[test]
fn a_ranges_move_is_switched_in_the_record_and_opened_under_its_new_token() {
    let (url, zero, dataset, record) = seated_lake("lake_move_record");
    let seat = mover_of(&record);
    let before = now(&record, &dataset);
    let mover = mover(
        &zero,
        Settings {
            switch: std::time::Duration::from_secs(2),
            ..Default::default()
        },
    )
    .through_record(opener(&record), seat);
    let ended = mover
        .run(&dataset, 1, &Asked::default())
        .expect("the move ran");
    assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    let after = now(&record, &dataset);
    assert_eq!(
        (after.writer_group, after.database, after.moving_to),
        (1, Some(0), None),
        "the record names the target: {after:?}"
    );
    assert!(
        after.token.epoch > before.token.epoch,
        "{after:?} {before:?}"
    );
    let (group, epoch, generation, state) = range_row(&url, &dataset);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, after.token.epoch, after.token.generation, "open"),
        "the range opened under the record's new token"
    );
    if let Ended::Moved(moved) = ended {
        assert_eq!(moved.epoch, after.token.epoch);
    }
}

/// M2 4.2, Abort: a range's move whose digests differ is intended and then
/// aborted in the record -- the row open under group 0 again, its token
/// unchanged -- and the source's row is never let go. Before, the record
/// was never asked: it held no change of the move.
#[test]
fn an_aborted_range_move_leaves_the_record_open_under_its_group_and_its_token_unchanged() {
    let (url, zero, dataset, record) = seated_lake("lake_move_abort");
    // Read after the mover's seat take, which raises the item's epoch.
    let seat = mover_of(&record);
    let before = now(&record, &dataset);
    let changed = causes(&record, &dataset);
    let row_before = range_row(&url, &dataset);
    let differ = std::env::temp_dir().join(unique("lake-move-digest"));
    std::fs::write(&differ, "differ").unwrap();
    let mover = mover(
        &zero,
        Settings {
            switch: std::time::Duration::from_secs(2),
            digest_file: Some(differ.clone()),
            ..Default::default()
        },
    )
    .through_record(opener(&record), seat);
    let ended = mover.run(&dataset, 1, &Asked::default());
    let _ = std::fs::remove_file(&differ);
    assert!(
        matches!(ended, Ok(Ended::Aborted(..))),
        "digests differ: {ended:?}"
    );
    assert_eq!(
        causes(&record, &dataset)[changed.len()..],
        [
            "moved by the changed count of writer groups",
            "PartitionMoveAborted"
        ],
        "intended, then aborted, in the record"
    );
    let after = now(&record, &dataset);
    assert_eq!(
        (
            after.writer_group,
            after.database,
            after.moving_to,
            after.token
        ),
        (0, Some(0), None, before.token),
        "open under group 0 again, its token unchanged"
    );
    assert_eq!(
        range_row(&url, &dataset),
        row_before,
        "the source's row is never let go"
    );
}

/// lake-bin's mover (M2 4.2, 4.6): a move by a mover through the record
/// whose seat was taken again since it was made (a new database timeline)
/// is intended there with the asker's reason and switched to the target,
/// the range opened under the switch's token. Before, a mover holding its
/// seat's token as it was when made was refused at its intent once the
/// seat was taken again.
#[test]
fn a_move_by_a_mover_whose_seat_was_taken_again_is_intended_and_switched_at_its_seat_now() {
    let (url, zero, dataset, record) = seated_lake("lake_move_retaken");
    let open = opener(&record);
    let seat = Seat {
        store: "lake".into(),
        writer_group: 0,
        writer_groups: 2,
    };
    let taken = meridian_changes::seat::take(&*open, &seat, "lake-0", "a test's writer").unwrap();
    let held = Arc::new(std::sync::Mutex::new(Some(taken)));
    let seated: Arc<assignment::Seated> = {
        let held = Arc::clone(&held);
        Arc::new(move || {
            held.lock().unwrap().map(|seat| assignment::Mover {
                holder: "lake-0".into(),
                seat,
            })
        })
    };
    let mover = mover(
        &zero,
        Settings {
            switch: std::time::Duration::from_secs(2),
            ..Default::default()
        },
    )
    .through_record(Arc::clone(&open), seated);
    // Its seat taken again, as on a new database timeline (4.6).
    let again =
        meridian_changes::seat::take_again(&*open, &seat, "lake-0", "a new timeline", taken.epoch)
            .unwrap();
    assert!(again > taken, "{again:?} {taken:?}");
    *held.lock().unwrap() = Some(again);
    let changed = causes(&record, &dataset);
    let reason = "spread the lake over both writer groups";
    let ended = mover.run(
        &dataset,
        1,
        &Asked {
            by_hand: true,
            moved_by: "https://directory.example.org|8812".into(),
            reason: reason.into(),
        },
    );
    assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
    let after = now(&record, &dataset);
    assert_eq!(
        (after.writer_group, after.moving_to),
        (1, None),
        "the record names the target: {after:?}"
    );
    assert_eq!(
        causes(&record, &dataset)[changed.len()..],
        [reason, "PartitionMoved"],
        "intended with the asker's reason, then switched, in the record"
    );
    let (group, epoch, generation, state) = range_row(&url, &dataset);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, after.token.epoch, after.token.generation, "open"),
        "the range opened under the switch's token"
    );
}
