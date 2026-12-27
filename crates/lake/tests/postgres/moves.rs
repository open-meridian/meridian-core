//! B1 rows part 4d: the lake's range move through the ownership record
//! (M2 4.2 steps 1-5, and Abort): the mover's compare-and-sets around the
//! lake's own let-go, copy, compare and open.

use super::*;
use meridian_changes::assignment::{self, Assigned, Item};
use meridian_changes::groups::Groups;
use meridian_changes::seat::Seat;
use meridian_lake::partition_moves::{Asked, Ended, Mover, Settings};
use meridian_lake::postgres::RangeTip;
pub(crate) use raised::taken_of;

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
    meridian_changes::seat::pass_seed(&mut client, "lake").unwrap();
    assignment::seed(&mut client, &item(&dataset), 0, 0, 1).unwrap();
    (url, zero, dataset, record)
}

/// Sessions on `record`, by its text: a store held past its test never
/// holds the Scratch.
pub(super) fn opener(record: &Scratch) -> Arc<meridian_lake::partition_moves::OpenRecord> {
    let record = record.to_string();
    Arc::new(move || {
        postgres::Client::connect(&record, postgres::NoTls).map_err(|failed| failed.to_string())
    })
}

/// The mover's seat as the record answers it: group 0's seat taken there,
/// once, and answered at each ask.
pub(super) fn mover_of(record: &Scratch) -> Arc<assignment::Seated> {
    taken_by(record, "lake-0")
}

/// Group 0's seat taken in the record by `holder`, once, and answered at
/// each ask.
pub(super) fn taken_by(record: &Scratch, holder: &str) -> Arc<assignment::Seated> {
    taken_of(record, holder, 2)
}

pub(super) fn item(dataset: &str) -> Item {
    Item {
        store: "lake".into(),
        item: dataset.into(),
    }
}

pub(super) fn now(record: &Scratch, dataset: &str) -> Assigned {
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
pub(super) fn range_row(url: &str, dataset: &str) -> (i32, i64, i32, String) {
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
            .unwrap()
            .token;
    assert!(again > taken, "{again:?} {taken:?}");
    *held.lock().unwrap() = Some(again);
    raised::raised(&record, Some(0));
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

/// Another dataset of group 0's in the lake `zero` writes, written once
/// and seeded in the record at group 0, database 0.
fn another_dataset(zero: &PostgresStore, record: &Scratch) -> String {
    let dataset = (0..)
        .map(|n| unique(&format!("coinbase-1:another{n}")))
        .find(|dataset| meridian_changes::groups::owner(dataset, 2) == 0)
        .unwrap();
    zero.record(&dataset, vec![trade(&dataset, "a0", "ETH-USD", 10)], 1_000)
        .unwrap();
    zero.pin_owners().unwrap();
    zero.read_owners().unwrap();
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    assignment::seed(&mut client, &item(&dataset), 0, 0, 1).unwrap();
    dataset
}

/// `mover` run to `target` with `point` armed to stop it there: refused.
fn stopped_at(mover: &Mover, point: &str, dataset: &str, target: u32) {
    use meridian_changes::moves::points;
    points::arm(
        point,
        dataset,
        Arc::new(|_: &str| -> Result<(), String> { Err("the mover stopped here".into()) }),
    );
    let ran = mover.run(dataset, target, &Asked::default());
    points::disarm(point, dataset);
    assert!(ran.is_err(), "stopped at {point}: {ran:?}");
}

/// M2 4.2, Crashes, before step 4: a mover stopped after its intent and
/// before the switch -- once before its source let go, once after --
/// leaves each row `moving` in the record; the next holder of its seat,
/// reading them there, undoes the first (its source never let go: open
/// under group 0 again, its token unchanged) and finishes the second
/// (switched, the range's row opened under the switch's token): each row
/// open at exactly one group, the one the record names. Before, nothing
/// read a `moving` row: each stayed moving for ever, the second's range
/// let go.
#[test]
fn a_range_move_its_mover_stopped_in_before_the_switch_is_undone_or_finished_from_the_record() {
    let (url, zero, undone, record) = seated_lake("lake_move_crash");
    let finished = another_dataset(&zero, &record);
    let settings = || Settings {
        switch: std::time::Duration::from_secs(2),
        ..Default::default()
    };
    let first = mover(&zero, settings()).through_record(opener(&record), mover_of(&record));
    stopped_at(&first, "lake.move.intended", &undone, 1);
    stopped_at(&first, "lake.switch.let-go", &finished, 1);
    for dataset in [&undone, &finished] {
        let row = now(&record, dataset);
        assert_eq!(row.moving_to, Some((1, 0)), "{dataset} moving: {row:?}");
    }
    assert_eq!(range_row(&url, &undone).3, "open");
    assert_eq!(range_row(&url, &finished).3, "let-go");
    let (undone_was, finished_was) = (causes(&record, &undone), causes(&record, &finished));
    // The next holder of the mover's seat.
    let next =
        mover(&zero, settings()).through_record(opener(&record), taken_by(&record, "lake-0-next"));
    let before = now(&record, &undone);
    let ended = next.finish_or_undo();
    let row = now(&record, &undone);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to, row.token),
        (0, Some(0), None, before.token),
        "undone: open under group 0, its token unchanged"
    );
    assert_eq!(
        causes(&record, &undone)[undone_was.len()..],
        ["PartitionMoveAborted"]
    );
    let (group, _, _, state) = range_row(&url, &undone);
    assert_eq!((group, state.as_str()), (0, "open"), "never let go");
    let row = now(&record, &finished);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (1, Some(0), None),
        "finished: open under the target"
    );
    assert_eq!(
        causes(&record, &finished)[finished_was.len()..],
        ["PartitionMoved"]
    );
    let (group, epoch, generation, state) = range_row(&url, &finished);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, row.token.epoch, row.token.generation, "open"),
        "the range opened under the switch's token"
    );
    assert!(
        matches!(ended.as_slice(), [Ended::Moved(moved)]
            if moved.partition == finished && moved.to_group == 1 && moved.epoch == row.token.epoch),
        "{ended:?}"
    );
    // Nothing more to finish or undo.
    assert!(next.finish_or_undo().is_empty());
    assert_eq!(now(&record, &undone).moving_to, None);
}

/// M2 4.2, Crashes, with one writer group: the control group's sweep at
/// start and each minute after reads the record whatever the count of
/// groups, and undoes a range's move left `moving` (the count lowered
/// after its mover stopped). Before, with one group the sweep never ran:
/// the row stayed moving.
#[test]
fn the_sweep_with_one_writer_group_undoes_a_range_move_left_moving() {
    let (url, zero, dataset, record) = seated_lake("lake_move_one_group");
    let settings = || Settings {
        switch: std::time::Duration::from_secs(2),
        ..Default::default()
    };
    let first = mover(&zero, settings()).through_record(opener(&record), mover_of(&record));
    stopped_at(&first, "lake.move.intended", &dataset, 1);
    assert_eq!(now(&record, &dataset).moving_to, Some((1, 0)));
    // The count lowered to one group: its sweep.
    let one = Mover::new(
        vec![Arc::clone(&zero)],
        Groups::new(0, 1).unwrap(),
        settings(),
        Arc::new(SystemClock),
    )
    .through_record(opener(&record), taken_by(&record, "lake-0-one"));
    let before = now(&record, &dataset);
    assert!(one.sweep().is_empty());
    let row = now(&record, &dataset);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to, row.token),
        (0, Some(0), None, before.token),
        "undone by the one group's sweep"
    );
    assert_eq!(range_row(&url, &dataset).3, "open");
}

/// M2 4.2, Crashes, after step 4 ("the record says the target ... the
/// target finishes step 5 from the record"): a range's move between
/// databases switched in the record whose target was not opened
/// (`lake.switch.between`: let go, its open owed) is opened by the sweep
/// at the source's close under the record's token. Before, nothing
/// through the record opened it: it stayed let go.
#[test]
fn a_target_left_let_go_after_its_switch_is_opened_by_the_sweep_under_the_records_token() {
    use meridian_changes::moves::points;
    let a = across("lake-owed", false);
    let partition = a.dataset.clone();
    let record = Scratch::ownership_record(
        &test_database(),
        &unique("lake_owed_record").replace(['-', ':'], "_"),
    );
    {
        let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
        for group in 0..2 {
            client
                .execute("SELECT ownership_seed_seat('lake', 2, $1, 1)", &[&group])
                .unwrap();
        }
        meridian_changes::seat::pass_seed(&mut client, "lake").unwrap();
        assignment::seed(&mut client, &item(&partition), 0, 0, 1).unwrap();
    }
    let mover = a.mover().through_record(opener(&record), mover_of(&record));
    points::arm(
        "lake.switch.between",
        &partition,
        Arc::new(|_: &str| -> Result<(), String> {
            Err("stopped between the two databases".into())
        }),
    );
    assert!(mover.begin(&partition));
    let ran = mover.run(
        &partition,
        1,
        &Asked {
            by_hand: true,
            moved_by: "https://directory.example.org|8812".into(),
            reason: "to group 1's database".into(),
        },
    );
    points::disarm("lake.switch.between", &partition);
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let row = now(&record, &partition);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (1, Some(1), None),
        "switched in the record: {row:?}"
    );
    assert_eq!(
        range_row(&a.urls[1], &partition).3,
        "let-go",
        "its open owed"
    );
    assert!(mover.finish_or_undo().is_empty());
    let (group, epoch, generation, state) = range_row(&a.urls[1], &partition);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, row.token.epoch, row.token.generation, "open"),
        "the target opened under the record's token"
    );
    assert_eq!(
        range_row(&a.urls[0], &partition).3,
        "let-go",
        "the source stays let go"
    );
    assert_eq!(now(&record, &partition), row, "the record unchanged");
}

/// M2 4.2, Abort, after step 2: a range's move whose source let go and
/// whose record row was then aborted -- the abort found after the
/// let-go, as a mover answered aborted -- has its source opened again by
/// the next holder's sweep, from its own rows, under the row's token,
/// named group 0. Before, the range stayed let go: nothing committed
/// under it, and nothing opened it.
#[test]
fn an_abort_found_after_a_ranges_source_let_go_reopens_it_from_its_own_rows() {
    let (url, zero, dataset, record) = seated_lake("lake_move_reopen");
    let settings = || Settings {
        switch: std::time::Duration::from_secs(2),
        ..Default::default()
    };
    let seat = mover_of(&record);
    let first = mover(&zero, settings()).through_record(opener(&record), Arc::clone(&seat));
    stopped_at(&first, "lake.switch.let-go", &dataset, 1);
    assert_eq!(range_row(&url, &dataset).3, "let-go");
    // The record's abort, found after the source let go.
    let moving = now(&record, &dataset);
    assignment::set(
        &Default::default(),
        &opener(&record),
        &item(&dataset),
        &assignment::Change::Abort { read: moving },
        &seat().unwrap(),
    )
    .unwrap();
    let next =
        mover(&zero, settings()).through_record(opener(&record), taken_by(&record, "lake-0-next"));
    let row = now(&record, &dataset);
    assert_eq!((row.writer_group, row.moving_to), (0, None), "{row:?}");
    assert!(next.finish_or_undo().is_empty());
    let (group, epoch, generation, state) = range_row(&url, &dataset);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (0, row.token.epoch, row.token.generation, "open"),
        "opened again from its own rows under the row's token"
    );
    assert_eq!(now(&record, &dataset), row, "the record unchanged");
}

/// M2 4.2, Abort, after step 2: a range's move left `moving` after its
/// source let go, its target's group past the count now (the count
/// lowered to one), is undone by the sweep: the record's abort -- open
/// under group 0, its token unchanged -- and the source opened again from
/// its own rows under it. Before, the row stayed moving and the range let
/// go.
#[test]
fn a_range_move_left_moving_after_its_source_let_go_to_a_group_past_the_count_is_undone_and_reopened(
) {
    let (url, zero, dataset, record) = seated_lake("lake_move_past_count");
    let settings = || Settings {
        switch: std::time::Duration::from_secs(2),
        ..Default::default()
    };
    let first = mover(&zero, settings()).through_record(opener(&record), mover_of(&record));
    stopped_at(&first, "lake.switch.let-go", &dataset, 1);
    let was = causes(&record, &dataset);
    let one = Mover::new(
        vec![Arc::clone(&zero)],
        Groups::new(0, 1).unwrap(),
        settings(),
        Arc::new(SystemClock),
    )
    .through_record(opener(&record), taken_by(&record, "lake-0-one"));
    let before = now(&record, &dataset);
    assert_eq!(before.moving_to, Some((1, 0)));
    assert!(one.sweep().is_empty());
    let row = now(&record, &dataset);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to, row.token),
        (0, Some(0), None, before.token),
        "undone: open under group 0, its token unchanged"
    );
    assert_eq!(
        causes(&record, &dataset)[was.len()..],
        ["PartitionMoveAborted"]
    );
    let (group, epoch, generation, state) = range_row(&url, &dataset);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (0, row.token.epoch, row.token.generation, "open"),
        "the source opened again under the row's token"
    );
}

/// A record holding `writer_groups` groups' seats in the lake, with
/// `partition` seeded at group `group`, database `database`.
pub(super) fn record_of(
    tag: &str,
    partition: &str,
    writer_groups: u32,
    (group, database): (u32, u32),
) -> Scratch {
    let record = Scratch::ownership_record(&test_database(), &unique(tag).replace(['-', ':'], "_"));
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    for seat in 0..writer_groups as i32 {
        client
            .execute(
                &format!("SELECT ownership_seed_seat('lake', {writer_groups}, $1, 1)"),
                &[&seat],
            )
            .unwrap();
    }
    meridian_changes::seat::pass_seed(&mut client, "lake").unwrap();
    assignment::seed(&mut client, &item(partition), group, database, 1).unwrap();
    record
}

/// Three lake databases and three writer groups, each group's home its own
/// database: group 0's stores over all three, a dataset of group 2's
/// written once in database 2, and a record holding the three groups'
/// seats with the dataset seeded there. The databases, group 0's stores,
/// the dataset and the record.
pub(super) fn three_databases(
    tag: &str,
) -> (Vec<Scratch>, Vec<Arc<PostgresStore>>, String, Scratch) {
    three_databases_owned(tag, 2)
}

/// [`three_databases`], the dataset group `owner`'s, in its database, each
/// group taken over in its own.
fn three_databases_owned(
    tag: &str,
    owner: u32,
) -> (Vec<Scratch>, Vec<Arc<PostgresStore>>, String, Scratch) {
    let urls = databases(3);
    let stores = |group: u32| -> Vec<Arc<PostgresStore>> {
        let groups = Groups::new(group, 3).unwrap();
        urls.iter()
            .enumerate()
            .map(|(d, url)| {
                Arc::new(
                    PostgresStore::connect(url, 4)
                        .unwrap()
                        .with_groups(groups)
                        .with_databases(3)
                        .in_database(d as u32),
                )
            })
            .collect()
    };
    let groups: Vec<Vec<Arc<PostgresStore>>> = (0..3).map(stores).collect();
    let members: Vec<meridian_lake::spread::Spread> = groups
        .iter()
        .map(|each| meridian_lake::spread::Spread::new(each.clone(), each[0].groups()))
        .collect();
    // Group 1 taken over only where a test moves a range to it.
    for (group, member) in members.iter().enumerate() {
        if group != 1 || owner != 2 {
            member.adopt().unwrap();
        }
    }
    let dataset = (0..)
        .map(|n| unique(&format!("coinbase-1:{tag}{n}")))
        .find(|dataset| meridian_changes::groups::owner(dataset, 3) == owner)
        .unwrap();
    members[owner as usize]
        .record(&dataset, vec![trade(&dataset, "t0", "BTC-USD", 10)], 1_000)
        .unwrap();
    let zeros = groups[0].clone();
    for store in &zeros {
        store.pin_owners().unwrap();
    }
    for store in groups.iter().flatten() {
        store.read_owners().unwrap();
    }
    let record = record_of(&format!("{tag}_record"), &dataset, 3, (owner, owner));
    (urls, zeros, dataset, record)
}

/// 4d-ii's open point (M2 4.2, Crashes, after step 4): a range switched in
/// the record from database 2 to group 0's database 0, its target left let
/// go, beside a stale let-go pointer to group 0 at the same head in a third
/// database (1) that holds none of its rows, is opened by the sweep from
/// its source, database 2, under the record's token; the stale pointer is
/// left as it is. Before, the sweep took the first other database holding
/// a let-go row naming the group at that head for the source -- the stale
/// pointer -- and the open owed failed there each sweep.
#[test]
fn a_target_left_let_go_is_opened_from_its_source_never_from_a_stale_pointer_at_the_same_head() {
    use meridian_changes::moves::points;
    let (urls, zeros, dataset, record) = three_databases("lake-stale");
    let mover = Mover::new(
        zeros.clone(),
        zeros[0].groups(),
        Settings {
            switch: std::time::Duration::from_secs(5),
            ..Default::default()
        },
        Arc::new(SystemClock),
    )
    .through_record(opener(&record), taken_of(&record, "lake-0", 3));
    points::arm(
        "lake.switch.between",
        &dataset,
        Arc::new(|_: &str| -> Result<(), String> {
            Err("stopped between the two databases".into())
        }),
    );
    let ran = mover.run(&dataset, 0, &Asked::default());
    points::disarm("lake.switch.between", &dataset);
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let row = now(&record, &dataset);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (0, Some(0), None),
        "switched in the record: {row:?}"
    );
    assert_eq!(range_row(&urls[0], &dataset).3, "let-go", "its open owed");
    let source = zeros[2]
        .range_tip(&dataset)
        .unwrap()
        .expect("the source's row");
    assert!(source.let_go && source.held == source.head, "{source:?}");
    // A stale pointer to group 0 at the same head in database 1, which
    // holds none of the range's rows.
    zeros[1]
        .point_moved_in(&zeros[2], &dataset, source.head, 0, None)
        .unwrap();
    let stale = zeros[1].range_tip(&dataset).unwrap().expect("the pointer");
    assert!(
        stale.let_go && stale.head == source.head && stale.writer_group == Some(0),
        "{stale:?}"
    );
    assert!(mover.finish_or_undo().is_empty());
    let (group, epoch, generation, state) = range_row(&urls[0], &dataset);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (0, row.token.epoch, row.token.generation, "open"),
        "the target opened under the record's token, from its source"
    );
    assert_eq!(
        zeros[1].range_tip(&dataset).unwrap(),
        Some(stale),
        "the stale pointer left as it is"
    );
    assert_eq!(now(&record, &dataset), row, "the record unchanged");
}

/// The record's generation raised, as a control database's new timeline
/// raises it: the generation after.
fn raised(record: &Scratch) -> u32 {
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    let g = meridian_changes::generation::generation(&mut client).unwrap();
    let raised = meridian_changes::generation::call(
        &mut client,
        meridian_changes::generation::CONTROL_TIMELINE,
        None,
        g,
        g + 1,
    );
    assert_eq!(raised, meridian_changes::generation::Raise::Won(g + 1));
    g + 1
}

/// The databases among `urls` whose row of `partition` is open.
fn open_in(urls: &[Scratch], partition: &str) -> Vec<usize> {
    (0..urls.len())
        .filter(|d| {
            postgres::Client::connect(&urls[*d], postgres::NoTls)
                .unwrap()
                .query_opt(
                    "SELECT 1 FROM lake_partition WHERE dataset = $1 AND state = 'open'",
                    &[&partition],
                )
                .unwrap()
                .is_some()
        })
        .collect()
}

/// `a`'s dataset moved to group 1, from database 0 to database 1, by the
/// mover of `record`, deposed under its switch -- its seat taken by `by`
/// once the source let go: the source let go and the copy made and let go,
/// the record left `moving`. Answers the source's row as it let go.
pub(super) fn deposed_across(a: &Across, record: &Scratch, by: &str) -> RangeTip {
    use meridian_changes::moves::points;
    let partition = a.dataset.clone();
    let first = a.mover().through_record(opener(record), mover_of(record));
    let (deposing, by) = (record.clone(), by.to_string());
    points::arm(
        "lake.switch.committed",
        &partition,
        Arc::new(move |_: &str| -> Result<(), String> {
            let seat = Seat {
                store: "lake".into(),
                writer_group: 0,
                writer_groups: 2,
            };
            meridian_changes::seat::take(&*opener(&deposing), &seat, &by, "a later mover")
                .map(|_| ())
                .map_err(|refused| format!("{refused:?}"))
        }),
    );
    let ran = first.run(&partition, 1, &Asked::default());
    points::disarm("lake.switch.committed", &partition);
    assert!(ran.is_err(), "its switch refused: {ran:?}");
    assert_eq!(now(record, &partition).moving_to, Some((1, 1)));
    let source = a.zeros[0]
        .range_tip(&partition)
        .unwrap()
        .expect("the source's row");
    assert!(source.let_go, "the source let go: {source:?}");
    assert_eq!(
        range_row(&a.urls[1], &partition).3,
        "let-go",
        "the copy let go"
    );
    source
}

/// The DL 2026-12-19 M2 batch 1219b item 1 interleaving (a lost abort
/// beside a finished move), for a lake range: a move between databases let
/// its source go and was not switched; a generation raise later, the next
/// holder of the mover's seat finishes it, and the source's member then
/// opens it again on an abort the record lost. The finishing side fences
/// the source's row in its database first, at the new generation, so the
/// straggler's reopen under its old token is refused: one row open, the
/// target's. Before, nobody fenced the source: the straggler opened it
/// beside the target's, two rows open.
#[test]
fn a_ranges_move_finished_at_a_later_generation_fences_its_source_before_the_target_opens() {
    let a = across("lake-fence", false);
    let partition = a.dataset.clone();
    let record = record_of("lake_fence_record", &partition, 2, (0, 0));
    deposed_across(&a, &record, "lake-0-next");
    let (_, epoch, generation, _) = range_row(&a.urls[0], &partition);
    let straggler = meridian_changes::token::Token {
        generation: generation as u32,
        epoch: epoch as u64,
    };
    let g = raised(&record);
    let third = a
        .mover()
        .through_record(opener(&record), taken_by(&record, "lake-0-third"));
    // The take's raise brought it there: no move lets go of it before that.
    let held = now(&record, &partition).token.epoch as i64;
    let ended = third.finish_or_undo();
    assert!(
        matches!(ended.as_slice(), [Ended::Moved(moved)] if moved.partition == partition),
        "finished at the later generation: {ended:?}"
    );
    let row = now(&record, &partition);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (1, Some(1), None)
    );
    // The straggler: the source's member opens it again under its old token.
    let reopened = a.zeros[0].reopen_let_go(&partition, 0, straggler, None);
    assert_eq!(
        open_in(&a.urls, &partition),
        [1],
        "one row open, the target's: {reopened:?}"
    );
    let (_, epoch, generation, state) = range_row(&a.urls[0], &partition);
    assert_eq!(
        (generation as u32, epoch, state.as_str()),
        (g, held, "let-go"),
        "the source at the later generation, still let go"
    );
}

/// DL 2026-12-19, M2 batch 1219b item 1, the undo's side, and `open_under`'s
/// compare (3.3, lower): a lake range's move between databases left
/// `moving` after its source let go, undone at a later generation -- its
/// target's group past the count -- has its copy's row fenced at the new
/// generation before the source opens again, and a straggler's open of the
/// copy under a switch's token of the earlier generation is refused as
/// fenced: one row open, the source's. Before, `open_under` compared
/// nothing: the straggler's open landed beside the source's, two rows open.
#[test]
fn a_ranges_move_undone_at_a_later_generation_refuses_a_straggler_open_under_an_older_token() {
    let a = across("lake-fence-undo", false);
    let partition = a.dataset.clone();
    let record = record_of("lake_fence_undo_record", &partition, 2, (0, 0));
    let source = deposed_across(&a, &record, "lake-0-next");
    let moving = now(&record, &partition);
    let g = raised(&record);
    let one = Mover::new(
        a.zeros.clone(),
        Groups::new(0, 1).unwrap(),
        Settings {
            switch: std::time::Duration::from_secs(5),
            ..Default::default()
        },
        Arc::new(SystemClock),
    )
    .through_record(opener(&record), taken_by(&record, "lake-0-after"));
    assert!(one.finish_or_undo().is_empty(), "undone, nothing moved");
    let row = now(&record, &partition);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (0, Some(0), None),
        "undone"
    );
    let (_, _, generation, state) = range_row(&a.urls[1], &partition);
    assert_eq!(
        (generation as u32, state.as_str()),
        (g, "let-go"),
        "the copy at the later generation, still let go"
    );
    assert_eq!(open_in(&a.urls, &partition), [0], "the source open again");
    // The straggler: the target's open under a switch's token of the
    // earlier generation, the record's switch since lost.
    let straggler = meridian_changes::token::Token {
        generation: moving.token.generation,
        epoch: moving.token.epoch + 1,
    };
    let opened = a.zeros[1].open_under(
        &a.zeros[0],
        &partition,
        source.head,
        1,
        None,
        Some(straggler),
        None,
    );
    assert!(
        matches!(opened, Err(meridian_lake::store::StoreError::Fenced(_))),
        "refused as fenced: {opened:?}"
    );
    assert_eq!(
        open_in(&a.urls, &partition),
        [0],
        "one row open, the source's"
    );
}

/// M2 4.2 step 5 and Abort (DL 2026-12-19, "an act needing a moved-in item
/// its member has not opened"), for a lake range: from its source's let-go
/// until it opens, the range is held unserved; a write needing it is held
/// as a write is through a move's switch, for the move's hold, then
/// refused naming it as not served and why, never written without it; once
/// the move is finished, it is served. Before, the write waited the hold
/// on the let-go row and was refused as a range moving between databases,
/// not named as not served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_to_a_range_its_move_let_go_is_held_for_the_hold_then_refused_naming_it() {
    use meridian_lake::service;
    use meridian_lake::write_ahead::{taken_past_a_switch, Taken, Writer};
    use prost::Message;
    const STREAM: &str = "LAKE_WRITE_AHEAD";
    let (_url, zero, dataset, record) =
        tokio::task::block_in_place(|| seated_lake("lake_move_unserved"));
    let zero = OffRuntime::new(zero);
    let settings = || Settings {
        switch: std::time::Duration::from_secs(2),
        ..Default::default()
    };
    tokio::task::block_in_place(|| {
        let first = mover(&zero, settings()).through_record(opener(&record), mover_of(&record));
        stopped_at(&first, "lake.switch.let-go", &dataset, 1);
    });
    let lake = OffRuntime::new(tokio::task::block_in_place(|| {
        ha_lake(&zero, "lake-0", &dataset)
    }));
    let mut writer = OffRuntime::new(
        tokio::task::block_in_place(|| Writer::start(lake.clone(), STREAM, 0)).unwrap(),
    );
    let write = Taken {
        sequence: 1,
        at_ns: 1_001,
        topic: service::RECORD_TRADES.into(),
        reply_to: Some("_INBOX.unserved.1".into()),
        after: None,
        envelope: meridian_bus::Envelope {
            meta: Some(meridian_bus::MessageMeta {
                publisher_instance_id: "coinbase-1".into(),
                account_scope_applies: true,
                published_at_ns: SystemClock.now_ns(),
                message_id: "unserved-1".into(),
                ..Default::default()
            }),
            payload_type: "meridian.v1.RecordTradesRequest".into(),
            payload: meridian_domain::v1::RecordTradesRequest {
                trades: vec![match trade(&dataset, "held", "BTC-USD", 20) {
                    Observation::Trade(trade) => *trade,
                    _ => unreachable!(),
                }],
                want_id: String::new(),
            }
            .encode_to_vec(),
        },
        dataset: dataset.clone(),
        timeout_ms: None,
    };
    let asked = std::time::Instant::now();
    let refused = taken_past_a_switch(&mut writer, vec![write])
        .await
        .expect_err("its range is held unserved");
    let waited = asked.elapsed();
    let words = refused.to_string();
    assert!(
        matches!(refused, meridian_lake::store::StoreError::Held(_))
            && meridian_changes::is_not_served(&words)
            && meridian_changes::moves::is_opened_not_yet(&words)
            && words.contains(&dataset),
        "held, then refused naming the range as not served and why: {words}"
    );
    assert!(
        waited >= meridian_changes::moves::hold() / 2,
        "held for the move's hold first: {waited:?}"
    );
    let held = zero.item_served(&dataset).expect_err("held unserved");
    assert!(meridian_changes::moves::is_opened_not_yet(&held), "{held}");
    tokio::task::block_in_place(|| {
        let next = mover(&zero, settings())
            .through_record(opener(&record), taken_by(&record, "lake-0-next"));
        let ended = next.finish_or_undo();
        assert!(matches!(ended.as_slice(), [Ended::Moved(_)]), "{ended:?}");
    });
    assert_eq!(zero.item_served(&dataset), Ok(()), "served once opened");
}

/// 4d-iii's open point 2 (DL 2026-12-19, M2 batch 1219b item 1; M2 4.2,
/// Abort): a lake range's move between databases left `moving` after its
/// source let go is run again at a later generation; that re-run fences the
/// source at the new generation before the record's switch and is deposed
/// there, the switch refused; the next re-run ends Aborted -- its target's
/// lag above readyLagMs -- and undoes the move. The undo opens the source
/// again from its own rows, and its writes land there. Green when written:
/// the record answers an item's token at its generation now, its epoch the
/// greater of the item's and its group's seat's (`ownership_list_items`,
/// M2 2.3), so the undo's reopen is under a token at or above the fence's
/// (g', 0). It would fail if the fence outlived its attempt above the
/// token the undo reads: the record open at the source, its row let go,
/// the range served by no one.
#[test]
fn a_ranges_move_whose_rerun_fenced_its_source_then_aborted_reopens_the_source_and_its_writes_land()
{
    use meridian_changes::moves::points;
    let a = across("lake-fence-abort", false);
    let partition = a.dataset.clone();
    let record = record_of("lake_fence_abort_record", &partition, 2, (0, 0));
    deposed_across(&a, &record, "lake-0-next");
    let g = raised(&record);
    // A re-run at the later generation: its switch fences the source, and
    // its seat is taken before the record's switch.
    let third = a
        .mover()
        .through_record(opener(&record), taken_by(&record, "lake-0-third"));
    let deposing = record.clone();
    points::arm(
        "lake.switch.fenced",
        &partition,
        Arc::new(move |_: &str| -> Result<(), String> {
            let seat = Seat {
                store: "lake".into(),
                writer_group: 0,
                writer_groups: 2,
            };
            meridian_changes::seat::take(&*opener(&deposing), &seat, "lake-0-between", "a mover")
                .map(|_| ())
                .map_err(|refused| format!("{refused:?}"))
        }),
    );
    // The take's raise brought it there: no move lets go of it before that.
    let held = now(&record, &partition).token.epoch as i64;
    let ended = third.finish_or_undo();
    points::disarm("lake.switch.fenced", &partition);
    assert!(ended.is_empty(), "not switched: {ended:?}");
    assert_eq!(now(&record, &partition).moving_to, Some((1, 1)), "moving");
    let (_, epoch, generation, state) = range_row(&a.urls[0], &partition);
    assert_eq!(
        (generation as u32, epoch, state.as_str()),
        (g, held, "let-go"),
        "the source at the later generation, still let go"
    );
    // The next re-run ends Aborted: its target's lag stays above readyLagMs.
    let lag = std::env::temp_dir().join(unique("lake-move-lag"));
    std::fs::write(&lag, "600000").unwrap();
    let fourth = Mover::new(
        a.zeros.clone(),
        a.zeros[0].groups(),
        Settings {
            switch: std::time::Duration::from_secs(1),
            lag_file: Some(lag.clone()),
            ..Default::default()
        },
        Arc::new(SystemClock),
    )
    .through_record(opener(&record), taken_by(&record, "lake-0-fourth"));
    let undone = fourth.finish_or_undo();
    let _ = std::fs::remove_file(&lag);
    assert!(undone.is_empty(), "undone, nothing moved: {undone:?}");
    let row = now(&record, &partition);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (0, Some(0), None),
        "undone"
    );
    assert_eq!(open_in(&a.urls, &partition), [0], "the source open again");
    assert_eq!(a.zeros[0].item_served(&partition), Ok(()), "served");
    // Its writes land: group 0's writer, its seat taken at the later
    // generation (M2 4.6), writes the range in the source's database.
    let seat = Seat {
        store: "lake".into(),
        writer_group: 0,
        writer_groups: 2,
    };
    let taken =
        meridian_changes::seat::take_items(&*opener(&record), &seat, "lake-0-writer", "a writer")
            .unwrap();
    Store::take_over(
        a.zero.as_ref(),
        &meridian_changes::TookOver {
            member: "lake-0-writer".into(),
            previous: String::new(),
            why: "a test's takeover".into(),
            at_ns: 1,
            token: Some(taken.token),
            items: taken.items,
        },
    )
    .unwrap();
    for store in a.zeros.iter() {
        store.read_owners().unwrap();
    }
    let rows = a.rows(0, &partition).len();
    a.zero
        .record(
            &partition,
            vec![trade(&partition, "after", &a.low, 30)],
            3_000,
        )
        .expect("written once open again");
    assert_eq!(
        a.rows(0, &partition).len(),
        rows + 1,
        "written at the source"
    );
}

/// The absent-head consensus (DL 2026-12-18 N1, DL 2026-12-19), in the
/// lake (rows part 4d, L7; the book's 840a9938): a write finding no row
/// for its range at its own database -- a database behind the record, as
/// restored to before the range's first write: its row and rows taken out
/// with their references unchecked -- makes it there, empty,
/// under 3.3's making rule, in the write's own transaction, and commits;
/// where a row of that database is at a later generation than the
/// writer's, none is made and the write is refused as fenced. Green when
/// written: the lake's first-write make already compares under N1 (4d's
/// plan, L7). It would fail if a write finding no row were refused, or if
/// one were made below the database's greatest generation.
#[test]
fn a_write_finding_no_row_for_its_range_makes_it_empty_at_its_own_database_under_its_generation() {
    let headless = |tag: &str| {
        let (url, store) = isolated(tag);
        Store::adopt(&store).unwrap();
        let dataset = unique("coinbase-1:headless");
        store
            .record(&dataset, vec![trade(&dataset, "r0", "BTC-USD", 10)], 1_000)
            .unwrap();
        let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        admin
            .execute("SET session_replication_role = replica", &[])
            .unwrap();
        for table in ["lake_partition", "lake_row", "lake_latest"] {
            admin
                .execute(
                    &format!("DELETE FROM {table} WHERE dataset = $1"),
                    &[&dataset],
                )
                .unwrap();
        }
        admin
            .execute("SET session_replication_role = origin", &[])
            .unwrap();
        assert_eq!(store.range_tip(&dataset).unwrap(), None);
        (url, store, admin, dataset)
    };
    let (_url, store, _admin, dataset) = headless("lake-headless");
    store
        .record(&dataset, vec![trade(&dataset, "r1", "BTC-USD", 20)], 2_000)
        .expect("its row made, and the write committed");
    let tip = store.range_tip(&dataset).unwrap().expect("a row");
    assert!(!tip.let_go && tip.head > 0, "made and written: {tip:?}");
    // Another range's row at a later generation than the writer's: none
    // made (N1: the greatest generation of the database's heads).
    let (_url, store, mut admin, dataset) = headless("lake-headless-later");
    let other = unique("coinbase-1:later");
    store
        .record(&other, vec![trade(&other, "o0", "ETH-USD", 10)], 1_500)
        .unwrap();
    admin
        .execute(
            "UPDATE lake_partition SET generation = generation + 1 WHERE dataset = $1",
            &[&other],
        )
        .unwrap();
    let refused = store
        .record(&dataset, vec![trade(&dataset, "r1", "BTC-USD", 20)], 2_000)
        .expect_err("made below");
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
    assert_eq!(store.range_tip(&dataset).unwrap(), None, "no row made");
}

// ---- T9 (M2 section 8) and the across tests, for a lake range (4d, L8) ----

/// The lake's tables at `url` locked by a session of its own until the
/// sender is dropped: a database that answers nothing in time.
pub(super) fn silenced(
    url: &Scratch,
) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
    let url = url.to_string();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (locked, is_locked) = std::sync::mpsc::channel::<()>();
    let locker = std::thread::spawn(move || {
        let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        admin
            .batch_execute(
                "BEGIN; LOCK TABLE lake_partition, lake_row, lake_change_head, lake_writer_group
                   IN ACCESS EXCLUSIVE MODE",
            )
            .unwrap();
        let _ = locked.send(());
        let _ = released.recv();
        let _ = admin.batch_execute("ROLLBACK");
    });
    is_locked.recv().expect("its tables locked");
    (release, locker)
}

/// T9: R2 and R4 (the review of 4b-moves, finding 2; option C rule 1), for
/// a lake range (the book's 6bd42cb0): a move between two databases
/// through the record finishes while a third database it plays no part in
/// is silent, its target opened and the third's row untouched. Green when
/// written: it would fail if the move read or wrote a database the record
/// does not name, its locked tables holding the mover past the test's 30 s.
#[test]
fn a_ranges_move_between_two_databases_finishes_while_a_third_is_silent() {
    let (urls, zeros, dataset, record) = three_databases_owned("lake-third-silent", 0);
    let third = zeros[2].range_tip(&dataset).unwrap();
    let silent = silenced(&urls[2]);
    let mover = Mover::new(
        zeros.clone(),
        zeros[0].groups(),
        Settings {
            switch: std::time::Duration::from_secs(5),
            ..Default::default()
        },
        Arc::new(SystemClock),
    )
    .through_record(opener(&record), taken_of(&record, "lake-0", 3));
    let (said, heard) = std::sync::mpsc::channel();
    {
        let dataset = dataset.clone();
        std::thread::spawn(move || {
            let ran = mover.run(&dataset, 1, &Asked::default());
            let _ = said.send(ran.map_err(|failed| failed.to_string()));
        });
    }
    let ran = heard.recv_timeout(std::time::Duration::from_secs(30));
    drop(silent.0);
    silent.1.join().expect("the lock let go");
    let ran = ran.expect("answered while the third database was silent");
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let row = now(&record, &dataset);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (1, Some(1), None)
    );
    assert_eq!(range_row(&urls[0], &dataset).3, "let-go");
    assert_eq!(open_in(&urls, &dataset), [1]);
    assert_eq!(
        zeros[2].range_tip(&dataset).unwrap(),
        third,
        "the third database's row untouched"
    );
}

/// T9: F1 on the record (DL 2026-11-24 item 6; M2 4.2, Abort: "the record
/// says which side owns, so the stuck move back cannot occur"), for a lake
/// range (the book's 6bd42cb0): moved to another database and back through
/// the record, it opens at home over what home kept from before -- its
/// let-go row and its rows to the first close -- at the other side's
/// close, under the record's token. Green when written: it would fail if
/// the copy home were refused over what home kept, or opened beside the
/// other side's row.
#[test]
fn a_range_moved_away_and_back_between_databases_opens_at_home() {
    let a = across("lake-away-back", false);
    let partition = a.dataset.clone();
    let record = record_of("lake_away_back_record", &partition, 2, (0, 0));
    let mover = a.mover().through_record(opener(&record), mover_of(&record));
    let away = mover.run(&partition, 1, &Asked::default());
    assert!(matches!(away, Ok(Ended::Moved(_))), "moved away: {away:?}");
    let there = a.zeros[1].range_tip(&partition).unwrap().expect("a row");
    let back = mover.run(&partition, 0, &Asked::default());
    assert!(matches!(back, Ok(Ended::Moved(_))), "moved back: {back:?}");
    let row = now(&record, &partition);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (0, Some(0), None)
    );
    let (group, epoch, generation, state) = range_row(&a.urls[0], &partition);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (0, row.token.epoch, row.token.generation, "open"),
        "opened at home under the record's token"
    );
    let home = a.zeros[0].range_tip(&partition).unwrap().expect("a row");
    assert_eq!(
        (home.head, &home.held_digest),
        (there.head, &there.held_digest),
        "at the other side's close"
    );
    assert_eq!(open_in(&a.urls, &partition), [0]);
}

/// `partition`'s row in `record` taken back to `row`: a lost tail, or a
/// restore to before a move, as the record would hold it.
fn lost_to(record: &Scratch, partition: &str, row: &Assigned) {
    postgres::Client::connect(record, postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE ownership_assignment
                SET writer_group = $2, database = $3, epoch = $4, state = 'open',
                    target_group = NULL, target_database = NULL
              WHERE store = 'lake' AND item = $1",
            &[
                &partition,
                &(row.writer_group as i32),
                &(row.database.unwrap_or(0) as i32),
                &(row.token.epoch as i64),
            ],
        )
        .unwrap();
}

/// M2 T22 (4.7 step 5, A9), the lake's side (the book's 18d64e93): a lost
/// `moving` commit -- the record taken back, by a restore or a lost tail,
/// to before a move whose switch the lake went past -- leaves the range
/// unserved and named, never guessed. The record says the source, open;
/// the source's row is let go and the target's is open. The sweep reopens
/// nothing beside the open row, and holds the range unserved naming the
/// database it is open in. Before, the source was opened again from its
/// own rows beside the target's: two rows open, and what the target had
/// committed guessed away.
#[test]
fn a_lost_moving_commit_leaves_the_range_unserved_and_named_never_reopened_beside_the_target() {
    let a = across("lake-lost", false);
    let partition = a.dataset.clone();
    let record = record_of("lake_lost_record", &partition, 2, (0, 0));
    let before = now(&record, &partition);
    let first = a.mover().through_record(opener(&record), mover_of(&record));
    let moved = first.run(&partition, 1, &Asked::default());
    assert!(matches!(moved, Ok(Ended::Moved(_))), "moved: {moved:?}");
    assert_eq!(open_in(&a.urls, &partition), [1]);
    assert_eq!(range_row(&a.urls[0], &partition).3, "let-go");
    lost_to(&record, &partition, &before);
    raised(&record);
    let next = a
        .mover()
        .through_record(opener(&record), taken_by(&record, "lake-0-next"));
    assert!(next.finish_or_undo().is_empty(), "nothing finished");
    assert_eq!(
        open_in(&a.urls, &partition),
        [1],
        "never reopened beside the target's"
    );
    assert_eq!(range_row(&a.urls[0], &partition).3, "let-go");
    let words = a.zeros[0]
        .item_served(&partition)
        .expect_err("unserved where the record names it");
    assert!(
        meridian_changes::is_not_served(&words)
            && words.contains(&partition)
            && words.contains("lake database 1"),
        "named: {words}"
    );
}

/// Rows part 4c-v, item 3, for a lake range (the book's f2f279e6; M2 4.2,
/// Crashes, before step 4): a move between databases whose mover was
/// deposed after its source let go and before the record's switch is
/// finished by the next holder of the mover's seat, at the same
/// generation: the copy taken to the source's close and compared, the
/// record switched, and the target's row opened at the close under the
/// switch's token, served; the source stays let go. Green when written: it
/// would fail if the sweep undid a move it can finish, or opened the
/// target without the record's switch.
#[test]
fn a_ranges_move_between_databases_stopped_before_its_switch_is_finished_by_the_next_holder() {
    let a = across("lake-across-finish", false);
    let partition = a.dataset.clone();
    let record = record_of("lake_across_finish_record", &partition, 2, (0, 0));
    let source = deposed_across(&a, &record, "lake-0-next");
    let next = a
        .mover()
        .through_record(opener(&record), taken_by(&record, "lake-0-after"));
    let ended = next.finish_or_undo();
    assert!(
        matches!(ended.as_slice(), [Ended::Moved(moved)]
            if moved.partition == partition && moved.to_group == 1),
        "{ended:?}"
    );
    let row = now(&record, &partition);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (1, Some(1), None)
    );
    let (group, epoch, generation, state) = range_row(&a.urls[1], &partition);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, row.token.epoch, row.token.generation, "open"),
        "the target opened under the switch's token"
    );
    let target = a.zeros[1].range_tip(&partition).unwrap().expect("a row");
    assert_eq!(
        (target.head, &target.held_digest),
        (source.head, &source.held_digest),
        "opened at the source's close, at its digest"
    );
    assert_eq!(
        range_row(&a.urls[0], &partition).3,
        "let-go",
        "the source stays let go"
    );
    assert_eq!(
        a.zeros[1].item_served(&partition),
        Ok(()),
        "served once opened"
    );
}

/// Rows part 4c-v, item 5, for a lake range (the book's 8a09d0fa): a move
/// between databases undone by the sweep (one group, after its mover was
/// deposed under its switch) opens the source again and leaves the copy in
/// the other database, its row let go: the copy is neither served nor
/// written. Group 1's writer in that database commits nothing to it, and a
/// read of the dataset through the lake's databases holds no row twice.
/// Green when written: it would fail if the undo left the copy's row open,
/// if a writer there could take a let-go row, or if a read across the
/// databases took the copy's rows beside the source's.
#[test]
fn a_copy_left_in_the_other_database_after_an_undo_is_neither_served_nor_written() {
    let a = across("lake-left-copy", false);
    let partition = a.dataset.clone();
    let record = record_of("lake_left_copy_record", &partition, 2, (0, 0));
    deposed_across(&a, &record, "lake-0-next");
    let one = Mover::new(
        a.zeros.clone(),
        Groups::new(0, 1).unwrap(),
        Settings {
            switch: std::time::Duration::from_secs(5),
            ..Default::default()
        },
        Arc::new(SystemClock),
    )
    .through_record(opener(&record), taken_by(&record, "lake-0-after"));
    assert!(one.finish_or_undo().is_empty(), "undone");
    assert_eq!(now(&record, &partition).moving_to, None);
    assert_eq!(open_in(&a.urls, &partition), [0]);
    let copy = a.zeros[1]
        .range_tip(&partition)
        .unwrap()
        .expect("the copy's row");
    assert!(copy.let_go && copy.held > 0, "{copy:?}");
    // Group 1's writer in the copy's database.
    let written = a.ones[1].record(
        &partition,
        vec![trade(&partition, "on-the-copy", &a.low, 40)],
        4_000,
    );
    assert!(written.is_err(), "the copy is not written: {written:?}");
    assert_eq!(
        a.zeros[1].range_tip(&partition).unwrap(),
        Some(copy),
        "nothing committed to the copy"
    );
    for store in a.zeros.iter() {
        store.read_owners().unwrap();
    }
    let read = a
        .zero
        .read_dataset(&partition, DataType::Trade, 0, 0)
        .unwrap();
    let mut seen = std::collections::BTreeSet::new();
    assert!(
        read.iter().all(|row| seen.insert(format!("{row:?}"))),
        "no row twice: {read:?}"
    );
    assert_eq!(read.len(), a.rows(0, &partition).len(), "the source's rows");
}

#[path = "moves/closes.rs"]
pub(super) mod closes;

#[path = "moves/raised.rs"]
pub(super) mod raised;

#[path = "moves/raises.rs"]
mod raises;
