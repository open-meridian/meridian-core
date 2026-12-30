//! B1 rows part 4c: the book's partition move through the ownership record
//! (M2 4.2 steps 1-5, and Abort): the mover's compare-and-sets around the
//! book's own let-go, copy, compare and open.

use super::*;
use meridian_bor::partition_moves::{Asked, Ended, Mover, Settings};
use meridian_changes::assignment::{self, Assigned, Item, Seated};
use meridian_changes::groups::Groups;
use meridian_changes::seat::Seat;

/// One book database, two writer groups, each started (its epoch its own
/// there), and a record holding both groups' seats, group 1's taken by its
/// member (group 0's is taken by each test's mover): the book, each
/// group's store, and the record.
fn seated_book(tag: &str) -> (Scratch, [Arc<PostgresStore>; 2], Scratch) {
    let (url, _) = isolated();
    let member = |group: u32| {
        let store = Arc::new(
            PostgresStore::connect(&url, 4)
                .unwrap()
                .with_groups(Groups::new(group, 2).unwrap())
                .with_partitions(8),
        );
        store.make_partitions(8).unwrap();
        store.pin_owners().unwrap();
        Store::adopt(store.as_ref()).unwrap();
        store
    };
    let stores = [member(0), member(1)];
    let record = Scratch::ownership_record(&super::url(), &unique(tag).replace('-', "_"));
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    for group in 0..2 {
        client
            .execute("SELECT ownership_seed_seat('bor', 2, $1, 1)", &[&group])
            .unwrap();
    }
    meridian_changes::seat::pass_seed(&mut client, "bor").unwrap();
    super::moved_in::group_ones_taken(&record);
    (url, stores, record)
}

/// Sessions on `record`, by its text: a mover a bus serves is held by it
/// past the test, and never holds the Scratch.
fn opener(record: &Scratch) -> Arc<meridian_bor::partition_moves::OpenRecord> {
    let record = record.to_string();
    Arc::new(move || {
        postgres::Client::connect(&record, postgres::NoTls).map_err(|failed| failed.to_string())
    })
}

/// The mover: group 0's seat taken in the record.
pub(super) fn mover_of(record: &Scratch) -> assignment::Mover {
    taken_by(record, "bor-0")
}

/// Group 0's seat taken in the record by `holder`.
pub(super) fn taken_by(record: &Scratch, holder: &str) -> assignment::Mover {
    let open = opener(record);
    let seat = Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 2,
    };
    let token = meridian_changes::seat::take(&*open, &seat, holder, "a test's mover").unwrap();
    assignment::Mover {
        holder: holder.into(),
        seat: token,
    }
}

/// `mover`, as held at every ask.
fn fixed(mover: assignment::Mover) -> Arc<Seated> {
    Arc::new(move || Some(mover.clone()))
}

/// A partition group 0 owns at two groups, seeded in the record at group
/// 0, database 0.
pub(super) fn group_zeros(record: &Scratch, nth: usize) -> String {
    let partition = (0..8)
        .map(meridian_bor::store::partition_named)
        .filter(|partition| meridian_changes::groups::owner(partition, 2) == 0)
        .nth(nth)
        .expect("group 0 owns partitions");
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    assignment::seed(&mut client, &item(&partition), 0, 0, 1).unwrap();
    partition
}

fn item(partition: &str) -> Item {
    Item {
        store: "bor".into(),
        item: partition.into(),
    }
}

pub(super) fn now(record: &Scratch, partition: &str) -> Assigned {
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    assignment::now(&mut client, &item(partition))
        .unwrap()
        .expect("the record holds the partition")
}

/// The causes of the record's change rows for `partition`'s item, oldest
/// first.
fn causes(record: &Scratch, partition: &str) -> Vec<String> {
    postgres::Client::connect(record, postgres::NoTls)
        .unwrap()
        .query(
            "SELECT cause FROM ownership_change WHERE what = 'assignment:bor/' || $1
              ORDER BY sequence",
            &[&partition],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The book's head of `partition`: writer group, epoch, generation, state.
fn head(url: &str, partition: &str) -> (i32, i64, i32, String) {
    let row = postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query_one(
            "SELECT writer_group, epoch, generation, state FROM book_partition_head
              WHERE partition = $1",
            &[&partition],
        )
        .unwrap();
    (row.get(0), row.get(1), row.get(2), row.get(3))
}

/// M2 4.2 steps 1, 4 and 5: a move between writer groups is intended in
/// the record, switched there with a new epoch, and the target's head is
/// opened under the record's new token, both its parts. Before, the record
/// was never asked: the head opened at the group's epoch in the book and
/// the record still named group 0.
#[test]
fn a_partitions_move_is_switched_in_the_record_and_opened_under_its_new_token() {
    let (url, stores, record) = seated_book("bor_move_record");
    let partition = group_zeros(&record, 0);
    let before = now(&record, &partition);
    let mover = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    let ended = mover
        .run(&partition, 1, &Asked::default())
        .expect("the move ran");
    assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    let after = now(&record, &partition);
    assert_eq!(
        (after.writer_group, after.database, after.moving_to),
        (1, Some(0), None),
        "the record names the target: {after:?}"
    );
    assert!(
        after.token.epoch > before.token.epoch,
        "{after:?} {before:?}"
    );
    assert_eq!(
        head(&url, &partition).3,
        "let-go",
        "the mover opened nothing"
    );
    super::moved_in::opened_by_its_writer(&[&url], &record, &partition);
    let (group, epoch, generation, state) = head(&url, &partition);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, after.token.epoch, after.token.generation, "open"),
        "the head opened under the record's new token"
    );
    if let Ended::Moved(moved) = ended {
        assert_eq!(moved.epoch, after.token.epoch);
    }
}

/// M2 4.2, Abort: a move whose digests differ is intended and then aborted
/// in the record -- the row open under group 0 again, its token unchanged
/// -- and the source's head is never let go. Before, the record was never
/// asked: it held no change of the move.
#[test]
fn an_aborted_move_leaves_the_record_open_under_its_group_and_its_token_unchanged() {
    let (url, stores, record) = seated_book("bor_move_abort");
    let partition = group_zeros(&record, 0);
    // Read after the mover's seat take, which raises the item's epoch.
    let seat = mover_of(&record);
    let before = now(&record, &partition);
    let changed = causes(&record, &partition);
    let differ = std::env::temp_dir().join(unique("bor-move-digest"));
    std::fs::write(&differ, "differ").unwrap();
    let mover = Mover::new(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        Settings {
            switch: std::time::Duration::from_secs(2),
            digest_file: Some(differ.clone()),
            ..Default::default()
        },
        Arc::new(meridian_clock::SystemClock),
    )
    .through_record(opener(&record), fixed(seat));
    let ended = mover.run(&partition, 1, &Asked::default());
    let _ = std::fs::remove_file(&differ);
    assert!(
        matches!(ended, Ok(Ended::Aborted(..))),
        "digests differ: {ended:?}"
    );
    assert_eq!(
        causes(&record, &partition)[changed.len()..],
        [
            "moved by the changed count of writer groups",
            "PartitionMoveAborted"
        ],
        "intended, then aborted, in the record"
    );
    assert_eq!(
        now(&record, &partition),
        before,
        "open under group 0, unchanged"
    );
    let (group, _, _, state) = head(&url, &partition);
    assert_eq!((group, state.as_str()), (0, "open"), "never let go");
}

/// bor-bin's mover (M2 4.2, 4.6): a move asked of the running book over
/// the bus, by its mover through the record whose seat was taken again
/// since it was made (a new database timeline), is intended there with the
/// asker's reason and switched to the target, the head opened under the
/// switch's token. Before, the binary's mover never asked the record; and
/// a mover holding its seat's token as it was when made was refused at its
/// intent once the seat was taken again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_asked_of_the_running_book_is_intended_and_switched_in_the_record_at_its_seat_now() {
    use meridian_bor::partition_moves::{serve, MOVE_PARTITION};
    let (url, stores, record) = blocking(|| seated_book("bor_move_running"));
    let partition = blocking(|| group_zeros(&record, 1));
    let open = opener(&record);
    let seat = Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 2,
    };
    let taken = blocking(|| {
        meridian_changes::seat::take(&*open, &seat, "bor-0", "a test's writer").unwrap()
    });
    let held = Arc::new(std::sync::Mutex::new(Some(taken)));
    let seated: Arc<Seated> = {
        let held = Arc::clone(&held);
        Arc::new(move || {
            held.lock().unwrap().map(|seat| assignment::Mover {
                holder: "bor-0".into(),
                seat,
            })
        })
    };
    let bus = Arc::new(Bus::single(
        "bor-move-record-test",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    let store: Arc<dyn Store> = stores[0].clone();
    let mover = Arc::new(
        Mover::new(
            vec![Arc::clone(&stores[0])],
            stores[0].groups(),
            Settings {
                switch: std::time::Duration::from_secs(2),
                ..Default::default()
            },
            Arc::new(meridian_clock::SystemClock),
        )
        .journalling(Arc::clone(&bus), Arc::clone(&store))
        .through_record(Arc::clone(&open), seated),
    );
    serve(&bus, &store, &mover);
    // Its seat taken again, as on a new database timeline (4.6).
    let again = blocking(|| {
        meridian_changes::seat::take_again(&*open, &seat, "bor-0", "a new timeline", taken.epoch)
            .unwrap()
            .token
    });
    assert!(again > taken, "{again:?} {taken:?}");
    *held.lock().unwrap() = Some(again);
    let seat_now = assignment::Mover {
        holder: "bor-0".into(),
        seat: again,
    };
    blocking(|| movers::take_raised(&stores[..1], &record, &seat_now));
    let changed = blocking(|| causes(&record, &partition));
    let reason = "spread the book over both writer groups";
    send(
        &bus,
        MOVE_PARTITION,
        &MoveBookPartitionRequest {
            partition: partition.clone(),
            target_group: 1,
            reason: reason.into(),
        },
        Some(PERSON),
    )
    .await
    .expect("the move is begun");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let after = loop {
        let after = blocking(|| now(&record, &partition));
        if after.writer_group == 1 && after.moving_to.is_none() {
            break after;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the record names the target: {after:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    };
    assert_eq!(after.database, Some(0));
    assert_eq!(
        blocking(|| causes(&record, &partition))[changed.len()..],
        [reason, "PartitionMoved"],
        "intended with the asker's reason, then switched"
    );
    blocking(|| super::moved_in::opened_by_its_writer(&[&url], &record, &partition));
    let (group, epoch, generation, state) = blocking(|| head(&url, &partition));
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, after.token.epoch, after.token.generation, "open"),
        "the head opened under the record's new token"
    );
    blocking(move || drop((mover, bus, store, stores, record, url)));
}

/// M2 4.2, Crashes, before step 4: a mover stopped after its intent and
/// before the switch -- once before its source let go, once after --
/// leaves each row `moving` in the record; the next holder of its seat,
/// reading them there, undoes the first (its source never let go: open
/// under group 0 again, its token unchanged) and finishes the second
/// (switched, the head opened under the switch's token): each row open at
/// exactly one group, with one open head, the one the record names.
/// Before, nothing read a `moving` row: each stayed moving for ever, the
/// second's head let go.
#[test]
fn a_move_its_mover_stopped_in_before_the_switch_is_undone_or_finished_from_the_record() {
    use meridian_changes::moves::points;
    let (url, stores, record) = seated_book("bor_move_crash");
    let (undone, finished) = (group_zeros(&record, 0), group_zeros(&record, 1));
    let mover = |seat: assignment::Mover| {
        let stores = vec![Arc::clone(&stores[0])];
        mover_over(stores.clone(), stores[0].groups(), &record, seat)
    };
    let first = mover(mover_of(&record));
    let stops = |point: &str, partition: &str| {
        points::arm(
            point,
            partition,
            Arc::new(|_: &str| -> Result<(), String> { Err("the mover stopped here".into()) }),
        );
        let ran = first.run(partition, 1, &Asked::default());
        points::disarm(point, partition);
        assert!(ran.is_err(), "stopped at {point}: {ran:?}");
    };
    stops("book.move.intended", &undone);
    stops("book.switch.let-go", &finished);
    for partition in [&undone, &finished] {
        let row = now(&record, partition);
        assert_eq!(row.moving_to, Some((1, 0)), "{partition} moving: {row:?}");
    }
    assert_eq!(head(&url, &undone).3, "open");
    assert_eq!(head(&url, &finished).3, "let-go");
    let (undone_was, finished_causes) = (causes(&record, &undone), causes(&record, &finished));
    // The next holder of the mover's seat.
    let next = mover(taken_by(&record, "bor-0-next"));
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
    let (group, _, _, state) = head(&url, &undone);
    assert_eq!((group, state.as_str()), (0, "open"), "never let go");
    let row = now(&record, &finished);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (1, Some(0), None),
        "finished: open under the target"
    );
    assert_eq!(
        causes(&record, &finished)[finished_causes.len()..],
        ["PartitionMoved"]
    );
    assert_eq!(
        head(&url, &finished).3,
        "let-go",
        "the mover opened nothing"
    );
    super::moved_in::opened_by_its_writer(&[&url], &record, &finished);
    let (group, epoch, generation, state) = head(&url, &finished);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, row.token.epoch, row.token.generation, "open"),
        "the head opened under the switch's token"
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

// ---- Rows part 4c-iv ------------------------------------------------------

/// `mover` run on `partition` to group 1, stopped at `point`.
pub(super) fn stopped_at(mover: &Mover, point: &str, partition: &str) {
    use meridian_changes::moves::points;
    points::arm(
        point,
        partition,
        Arc::new(|_: &str| -> Result<(), String> { Err("the mover stopped here".into()) }),
    );
    let ran = mover.run(partition, 1, &Asked::default());
    points::disarm(point, partition);
    assert!(ran.is_err(), "stopped at {point}: {ran:?}");
}

/// An account `store` places in `partition` (of `count`), placed.
pub(super) fn placed_in(store: &dyn Store, partition: &str, count: u32) -> String {
    loop {
        let account = unique("ACC-4c4");
        if meridian_bor::store::placement_of(&account, count) == partition {
            assert_eq!(store.place_first(&account, &account).unwrap(), partition);
            break account;
        }
    }
}

/// M2 4.2, Abort, after step 2 (s2a (A)): a move whose source let go, its
/// row then undone in the record -- a stale mover's let-go under a row
/// already `open` -- has its source opened again by the next holder of the
/// mover's seat, from its own chain: at the sequence and digest it let go
/// at, under the record's token for the item, named its group. Before, an
/// `open` row was never read: the head stayed let go for ever, the item
/// served by nobody.
#[test]
fn an_abort_found_after_the_source_let_go_reopens_it_from_its_own_chain() {
    use meridian_changes::assignment::Change;
    let (url, stores, record) = seated_book("bor_move_reopen");
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::seats::act_once(stores[0].as_ref(), &account).expect("written before the move");
    let before = stores[0].tip(&partition).unwrap().expect("a head");
    assert!(
        before.head > 0 && !before.head_digest.is_empty(),
        "{before:?}"
    );
    let first = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    stopped_at(&first, "book.switch.let-go", &partition);
    assert_eq!(head(&url, &partition).3, "let-go");
    // Undone in the record by the next holder of the mover's seat.
    let seat = taken_by(&record, "bor-0-next");
    let moving = now(&record, &partition);
    assert_eq!(moving.moving_to, Some((1, 0)), "{moving:?}");
    assignment::set(
        &Default::default(),
        &opener(&record),
        &item(&partition),
        &Change::Abort { read: moving },
        &seat,
    )
    .expect("the record's abort");
    let undone = now(&record, &partition);
    assert_eq!((undone.writer_group, undone.moving_to), (0, None));
    let next = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        seat,
    );
    assert!(next.finish_or_undo().is_empty(), "nothing moved");
    let after = stores[0].tip(&partition).unwrap().expect("a head");
    assert_eq!(
        (after.head, &after.head_digest, after.let_go),
        (before.head, &before.head_digest, false),
        "opened again at its own last digest"
    );
    let (group, epoch, generation, state) = head(&url, &partition);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (0, undone.token.epoch, undone.token.generation, "open"),
        "named its group, under the record's token"
    );
}

/// Two book databases of eight partitions each: group 0's stores over both
/// (by database) and group 1's over its own, database 1, each group
/// started where it writes; and a record holding both groups' seats, group
/// 1's taken by its member.
fn seated_two_databases(tag: &str) -> (Vec<Scratch>, Vec<Arc<PostgresStore>>, Scratch) {
    seated_databases(tag, 2)
}

/// [`seated_two_databases`] over `count` book databases: past the two
/// groups' own, databases neither group's home is in.
pub(super) fn seated_databases(
    tag: &str,
    count: usize,
) -> (Vec<Scratch>, Vec<Arc<PostgresStore>>, Scratch) {
    let urls: Vec<Scratch> = (0..count)
        .map(|_| {
            let (url, migrated) = isolated();
            migrated.make_partitions(8).unwrap();
            url
        })
        .collect();
    let store = |url: &Scratch, group: u32| {
        let store = Arc::new(
            PostgresStore::connect(url, 4)
                .unwrap()
                .with_groups(Groups::new(group, 2).unwrap())
                .with_partitions(8),
        );
        store.pin_owners().unwrap();
        store
    };
    let zeros: Vec<Arc<PostgresStore>> = urls.iter().map(|url| store(url, 0)).collect();
    // As a member's are: each knows which database it is.
    for zero in &zeros {
        zero.link_databases(&zeros);
    }
    Store::adopt(zeros[0].as_ref()).unwrap();
    Store::adopt(store(&urls[1], 1).as_ref()).unwrap();
    let record = Scratch::ownership_record(&super::url(), &unique(tag).replace('-', "_"));
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    for group in 0..2 {
        client
            .execute("SELECT ownership_seed_seat('bor', 2, $1, 1)", &[&group])
            .unwrap();
    }
    meridian_changes::seat::pass_seed(&mut client, "bor").unwrap();
    super::moved_in::group_ones_taken(&record);
    // Group 0's member places and looks its accounts up in the record, at
    // the seat as whoever holds it holds it (M2 4.5).
    super::placing::through_record(&zeros, &record, &super::placing::held_now(&record, 0, 2));
    (urls, zeros, record)
}

/// The DL 2026-12-19 M2 batch 1219b item 1 interleaving (a lost abort beside
/// a finished move): a move between databases let its source go and was not
/// switched; its source's member reopens it on an abort the record lost; a
/// generation raise later, the next holder of the mover's seat finishes it.
/// The finishing side fences the source's head in its database first, at
/// the new generation, so the straggler's reopen under its old token is
/// refused: one head open, the target's. Before, nobody fenced the source:
/// the straggler reopened it beside the target's, two heads open.
#[test]
fn a_move_finished_at_a_later_generation_fences_the_sources_head_before_the_target_opens() {
    use meridian_changes::moves::points;
    let (urls, stores, record) = seated_two_databases("bor_move_fence");
    let partition = group_zeros(&record, 0);
    let first = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    // The first mover deposed under the switch: its switch is refused, the
    // source let go in database 0 and the copy in database 1.
    let deposing = record.to_string();
    points::arm(
        "book.switch.committed",
        &partition,
        Arc::new(move |_: &str| -> Result<(), String> {
            let url = deposing.clone();
            let open = move || {
                postgres::Client::connect(&url, postgres::NoTls)
                    .map_err(|failed| failed.to_string())
            };
            let seat = Seat {
                store: "bor".into(),
                writer_group: 0,
                writer_groups: 2,
            };
            meridian_changes::seat::take(&open, &seat, "bor-0-next", "a later mover")
                .map(|_| ())
                .map_err(|refused| format!("{refused:?}"))
        }),
    );
    let ran = first.run(&partition, 1, &Asked::default());
    points::disarm("book.switch.committed", &partition);
    assert!(ran.is_err(), "its switch refused: {ran:?}");
    assert_eq!(now(&record, &partition).moving_to, Some((1, 1)));
    let (_, epoch, generation, state) = head(&urls[0], &partition);
    assert_eq!(state, "let-go", "the source let go");
    assert_eq!(head(&urls[1], &partition).3, "let-go", "the copy let go");
    let straggler = meridian_changes::token::Token {
        generation: generation as u32,
        epoch: epoch as u64,
    };
    // A control database's new timeline: the generation raised.
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    let g = meridian_changes::generation::generation(&mut client).unwrap();
    let raised = meridian_changes::generation::call(
        &mut client,
        meridian_changes::generation::CONTROL_TIMELINE,
        None,
        g,
        g + 1,
    );
    assert_eq!(raised, meridian_changes::generation::Raise::Won(g + 1));
    // Every seat taken again on the new timeline (4.6), group 1's by its
    // member, who opens the partition once the move is finished.
    super::moved_in::group_ones_taken(&record);
    let third = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        taken_by(&record, "bor-0-third"),
    );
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
    super::moved_in::opened_by_its_writer(&[&urls[0], &urls[1]], &record, &partition);
    // The straggler: the source's member reopens it under its old token.
    let reopened = stores[0].reopen_let_go(&partition, 0, straggler, None);
    let open: Vec<usize> = (0..2)
        .filter(|d| head(&urls[*d], &partition).3 == "open")
        .collect();
    assert_eq!(open, [1], "one head open, the target's: {reopened:?}");
    let (_, _, generation, state) = head(&urls[0], &partition);
    assert_eq!(
        (generation as u32, state.as_str()),
        (g + 1, "let-go"),
        "the source fenced at the later generation, its state unchanged"
    );
}

/// M2 4.2 step 5 and Abort (DL 2026-12-19, "an act needing a moved-in item
/// its member has not opened"): from the source's let-go until the target
/// opens, the item is held unserved; an act needing it is held for the
/// move's hold, then refused retryably naming it, never decided without
/// it; once the move is finished, it is served. Before, the act waited the
/// hold on the let-go head and was refused as a partition moving between
/// databases, the item not named as not served.
#[test]
fn an_act_needing_an_item_a_move_holds_is_held_then_refused_naming_it() {
    let (_url, stores, record) = seated_book("bor_move_unserved");
    let partition = group_zeros(&record, 0);
    let spread =
        meridian_bor::spread::Spread::new(vec![Arc::clone(&stores[0])], stores[0].groups());
    let account = placed_in(&spread, &partition, 8);
    super::seats::act_once(&spread, &account).expect("served before the move");
    let first = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    stopped_at(&first, "book.switch.let-go", &partition);
    let asked = std::time::Instant::now();
    let refused = super::seats::act_once(&spread, &account).expect_err("its item is held");
    let waited = asked.elapsed();
    let words = refused.to_string();
    assert!(
        matches!(refused, meridian_bor::store::StoreError::Unavailable(_))
            && meridian_changes::is_not_served(&words)
            && words.contains(&partition),
        "refused naming the item as not served: {words}"
    );
    assert!(
        waited >= meridian_changes::moves::hold() / 2,
        "held for the move's hold first: {waited:?}"
    );
    let next = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        taken_by(&record, "bor-0-next"),
    );
    assert!(matches!(
        next.finish_or_undo().as_slice(),
        [Ended::Moved(_)]
    ));
    assert_eq!(stores[0].serves(&partition), Ok(()), "served once opened");
}

/// The absent-head consensus (DL 2026-12-19), in the book: an act finding
/// no head row for its partition at its own database makes it there,
/// empty, under 3.3's making rule (N1), in its own transaction, and
/// commits; where the database holds a later generation than the writer's,
/// none is made and the act is refused as fenced. Before, the act was
/// refused: "the book has no partition".
#[test]
fn an_act_finding_no_head_makes_it_empty_at_its_own_database_under_its_generation() {
    // An account placed in P1, then its database without P1's head: a
    // database behind the record, which an open cannot tell from a first
    // placement (the head's row taken out with its references unchecked).
    let headless = || {
        let (url, migrated) = isolated();
        migrated.make_partitions(4).unwrap();
        let store = Arc::new(PostgresStore::connect(&url, 2).unwrap().with_partitions(4));
        Store::adopt(store.as_ref()).unwrap();
        let account = placed_in(store.as_ref(), "P1", 4);
        let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        admin
            .batch_execute(
                "SET session_replication_role = replica;
                 DELETE FROM book_partition_head WHERE partition = 'P1';
                 SET session_replication_role = origin;",
            )
            .unwrap();
        assert_eq!(store.tip("P1").unwrap(), None);
        (url, store, admin, account)
    };
    let (url, store, _admin, account) = headless();
    super::seats::act_once(store.as_ref(), &account).expect("its head made, and the act committed");
    assert_eq!(head(&url, "P1").3, "open");
    assert!(
        store.tip("P1").unwrap().expect("a head").head > 0,
        "written"
    );
    // A later generation in the database than the writer's: none made.
    let (_url, store, mut admin, account) = headless();
    admin
        .execute(
            "UPDATE book_partition_head SET generation = generation + 1 WHERE partition = 'control'",
            &[],
        )
        .unwrap();
    let refused = super::seats::act_once(store.as_ref(), &account).expect_err("made below");
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
    assert_eq!(store.tip("P1").unwrap(), None, "no head made");
}

/// The control group's sweep with one writer group (rows part 4c-iv, item
/// 5): a row the record holds `moving` -- its mover stopped after its
/// source let go, then the count lowered to one -- is undone at the start,
/// its target past the count: the record's abort, and the source opened
/// again from its own chain. Before, with one group the sweep never read
/// the record: the row stayed `moving` and the head let go.
#[test]
fn the_sweep_with_one_writer_group_undoes_a_move_left_moving() {
    let (url, stores, record) = seated_book("bor_move_one_group");
    let partition = group_zeros(&record, 0);
    let first = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    stopped_at(&first, "book.switch.let-go", &partition);
    let bus = Bus::single(
        "bor-move-one-group",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    );
    let one = mover_over(
        vec![Arc::clone(&stores[0])],
        Groups::one(),
        &record,
        taken_by(&record, "bor-0-one"),
    );
    meridian_bor::partition_moves::sweep_one_group(&bus, stores[0].as_ref(), &one);
    let row = now(&record, &partition);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (0, Some(0), None),
        "undone: open under group 0"
    );
    let (group, epoch, generation, state) = head(&url, &partition);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (0, row.token.epoch, row.token.generation, "open"),
        "the source opened again under the record's token"
    );
}

// ---- T9 (M2 section 8): option C's acceptance tests, on the record -------

/// Three book databases, each migrated with eight partitions.
pub(super) fn three_databases() -> Vec<Scratch> {
    (0..3)
        .map(|_| {
            let (url, migrated) = isolated();
            migrated.make_partitions(8).unwrap();
            url
        })
        .collect()
}

/// Writer group `group`'s member of a book of three groups over `urls`:
/// its stores over every database, the one it is at home in adopted.
pub(super) fn member_of_three(group: u32, urls: &[Scratch]) -> Arc<meridian_bor::spread::Spread> {
    let groups = Groups::new(group, 3).unwrap();
    let stores: Vec<Arc<PostgresStore>> = urls
        .iter()
        .map(|url| {
            let store = PostgresStore::connect(url, 4)
                .unwrap()
                .with_groups(groups)
                .with_partitions(8);
            store.pin_owners().unwrap();
            Arc::new(store)
        })
        .collect();
    Store::adopt(stores[group as usize].as_ref()).unwrap();
    Arc::new(meridian_bor::spread::Spread::new(stores, groups))
}

/// The book's tables at `url` locked by a session of its own until the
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
                "BEGIN; LOCK TABLE book_account, book_partition_head, book_entry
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

/// The databases at `urls` whose head of `partition` is open, by number.
fn open_in(urls: &[Scratch], partition: &str) -> Vec<usize> {
    (0..urls.len())
        .filter(|d| head(&urls[*d], partition).3 == "open")
        .collect()
}

/// T9: R1, R5 and R7 (the review of 4b-moves, finding 1; option C rule 1:
/// a silent database matters only if it is the one named), on the record
/// (M2 4.5: the record's row decides, read on a miss): an account wholly in
/// its member's own database is decided within its caller's deadline while
/// every other database of the book is silent, by a member that has never
/// seen it. Before, the act's placement was read from every database, the
/// first first, with no bound: no answer while one was silent.
#[test]
fn an_account_in_a_database_that_answers_is_decided_while_the_others_are_silent() {
    let urls = three_databases();
    let record = super::placing::record_of("bor_t9_r1", 3);
    let partition = (0..8)
        .map(meridian_bor::store::partition_named)
        .find(|p| meridian_changes::groups::owner(p, 3) == 2)
        .expect("a partition of group 2's");
    let items = [partition.clone()];
    let placing = super::placing::member_of_three_on(2, &urls, &record, (&items, 40));
    let account = placed_in(placing.as_ref(), &partition, 8);
    super::seats::act_once(placing.as_ref(), &account).expect("decided");
    let fresh = super::placing::member_of_three_on(2, &urls, &record, (&items, 41));
    let silent: Vec<_> = urls[..2].iter().map(silenced).collect();
    let (said, heard) = std::sync::mpsc::channel();
    {
        let (fresh, account) = (fresh.clone(), account.clone());
        std::thread::spawn(move || {
            let acted = super::seats::act_once(fresh.as_ref(), &account);
            let _ = said.send(acted.map_err(|refused| refused.to_string()));
        });
    }
    let answered = heard.recv_timeout(std::time::Duration::from_secs(5));
    for (release, locker) in silent {
        drop(release);
        locker.join().expect("the lock let go");
    }
    answered
        .expect("answered within the caller's deadline")
        .expect("decided where its database answers");
}

/// T9: R2 and R4 (the review of 4b-moves, finding 2; option C rule 1), for
/// a partition: a move between two databases through the record finishes
/// while a third database it plays no part in is silent, its target
/// opened. Before the record, a move's open asked every database and was
/// refused on the first that did not answer.
#[test]
fn a_move_between_two_databases_finishes_while_a_third_is_silent() {
    let (urls, stores, record) = seated_databases("bor_move_third_silent", 3);
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::seats::act_once(stores[0].as_ref(), &account).expect("written before the move");
    let third = stores[2].tip(&partition).unwrap();
    let silent = silenced(&urls[2]);
    let mover = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    let (said, heard) = std::sync::mpsc::channel();
    {
        let partition = partition.clone();
        std::thread::spawn(move || {
            let ran = mover.run(&partition, 1, &Asked::default());
            let _ = said.send(ran.map_err(|failed| failed.to_string()));
        });
    }
    let ran = heard.recv_timeout(std::time::Duration::from_secs(30));
    drop(silent.0);
    silent.1.join().expect("the lock let go");
    let ran = ran.expect("answered while the third database was silent");
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let row = now(&record, &partition);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (1, Some(1), None)
    );
    super::moved_in::opened_by_its_writer(&[&urls[0], &urls[1], &urls[2]], &record, &partition);
    assert_eq!(head(&urls[0], &partition).3, "let-go");
    assert_eq!(head(&urls[1], &partition).3, "open");
    assert_eq!(
        stores[2].tip(&partition).unwrap(),
        third,
        "the third database's head untouched"
    );
}

/// T9: F1 on the record (DL 2026-11-24 item 6; M2 4.2, Abort: "the record
/// says which side owns, so the stuck move back cannot occur"), for a
/// partition: moved to another database and back through the record, it
/// opens at home over what home kept from before -- its let-go head and its
/// entries to the first close -- at the other side's close, under the
/// record's token. Before the record, a move back over a row not let go
/// never opened.
#[test]
fn a_partition_moved_away_and_back_between_databases_opens_at_home() {
    let (urls, stores, record) = seated_two_databases("bor_move_back");
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::seats::act_once(stores[0].as_ref(), &account).expect("written before the move");
    let mover = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    let away = mover.run(&partition, 1, &Asked::default());
    assert!(matches!(away, Ok(Ended::Moved(_))), "moved away: {away:?}");
    super::moved_in::opened_by_its_writer(&[&urls[0], &urls[1]], &record, &partition);
    let there = stores[1].tip(&partition).unwrap().expect("a head");
    let back = mover.run(&partition, 0, &Asked::default());
    assert!(matches!(back, Ok(Ended::Moved(_))), "moved back: {back:?}");
    let row = now(&record, &partition);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (0, Some(0), None)
    );
    let (group, epoch, generation, state) = head(&urls[0], &partition);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (0, row.token.epoch, row.token.generation, "open"),
        "opened at home under the record's token"
    );
    let home = stores[0].tip(&partition).unwrap().expect("a head");
    assert_eq!(
        (home.head, &home.head_digest),
        (there.head, &there.head_digest),
        "at the other side's close"
    );
    assert_eq!(open_in(&urls, &partition), [0]);
}

/// T9: F1, as origin's d26eec09 asserts it for an account (the second
/// review of #149): a move there whose source database never let the
/// account go, then a move back, opens; what was written while away is
/// read once it is back, never the stale copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_back_over_a_row_not_let_go_opens() {
    let h = blocking(two_databases);
    let (home, away) = (partition_of(0, 1), partition_of(1, 1));
    let (zero_bus, zero_spread) = member_of(&h, 0);
    let (one_bus, _one_spread) = member_of(&h, 1);
    let account = accounts_in("ACC-MOVE-BACK", &home, 1, &zero_bus, zero_spread.as_ref())
        .await
        .remove(0);
    let there = MoveAccountRequest {
        account_id: account.clone(),
        target_partition: away.clone(),
        reason: "there".into(),
        idempotency_key: String::new(),
    };
    send(
        &zero_bus,
        meridian_bor::moves::MOVE_ACCOUNT,
        &there,
        Some(PERSON),
    )
    .await
    .expect("moved there and opened");
    let (source, target) = (zero_spread.of(&home), zero_spread.of(&away));
    assert_ne!(source, target, "a move between databases");
    blocking(|| {
        zero_spread
            .database(source)
            .copy_account_from(zero_spread.database(target), &account)
    })
    .expect("the copy not let go");
    assert_eq!(
        blocking(|| zero_spread.database(source).account_row(&account)).unwrap(),
        Some(away.clone())
    );
    write_within(
        &one_bus,
        &account,
        "while away",
        std::time::Duration::from_secs(5),
    )
    .await
    .expect("written while away");
    let back = MoveAccountRequest {
        account_id: account.clone(),
        target_partition: home.clone(),
        reason: "back".into(),
        idempotency_key: String::new(),
    };
    let moved = send(
        &one_bus,
        meridian_bor::moves::MOVE_ACCOUNT,
        &back,
        Some(PERSON),
    )
    .await;
    let rows: Vec<Option<String>> = blocking(|| {
        (0..zero_spread.count())
            .map(|d| zero_spread.database(d).account_row(&account).unwrap())
            .collect()
    });
    moved.unwrap_or_else(|refused| {
        panic!(
            "the move back opens (rows by database: {rows:?}, home {home}, away {away}): {refused}"
        )
    });
    assert_eq!(
        rows[source as usize].as_deref(),
        Some(home.as_str()),
        "{rows:?}"
    );
    let attributes = blocking(|| {
        zero_spread.attributes(&meridian_bor::store::AttributesRead {
            scope: meridian_bor::store::Scope::Everything,
            account_id: account.clone(),
            since: None,
            limit: 1,
            cursor: String::new(),
        })
    })
    .unwrap()
    .records;
    assert_eq!(
        attributes.first().map(|held| held.waits_for_compliance),
        Some(false),
        "what was written while it was away is read once it is back"
    );
    write_once(&zero_bus, &account, 2)
        .await
        .expect("written after the move back");
    let journal = blocking(|| zero_spread.journal(&account)).unwrap();
    assert_eq!(
        journal.last().map(|entry| entry.partition.as_str()),
        Some(home.as_str())
    );
    blocking(move || drop(h));
}

/// The record's generation raised, as a control database's new timeline
/// raises it: the new one.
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

/// `partition`'s row in `record` taken back to `row`: a lost tail, or a
/// restore to before a move, as the record would hold it.
fn lost_to(record: &Scratch, partition: &str, row: &Assigned) {
    postgres::Client::connect(record, postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE ownership_assignment
                SET writer_group = $2, database = $3, epoch = $4, state = 'open',
                    target_group = NULL, target_database = NULL
              WHERE store = 'bor' AND item = $1",
            &[
                &partition,
                &(row.writer_group as i32),
                &(row.database.unwrap_or(0) as i32),
                &(row.token.epoch as i64),
            ],
        )
        .unwrap();
}

/// M2 T22 (4.7 step 5, A9), the book's side: a lost `moving` commit -- the
/// record taken back, by a restore or a lost tail, to before a move whose
/// switch the stores went past -- leaves the item unserved and named, never
/// guessed. The record says the source, open; the source's head is let go
/// and the target's is open. The sweep reopens nothing beside the open
/// head, and holds the item unserved naming the database it is open in.
/// Before, the source was reopened from its own chain beside the target's:
/// two heads open, and what the target had committed guessed away.
#[test]
fn a_lost_moving_commit_leaves_the_item_unserved_and_named_never_reopened_beside_the_target() {
    let (urls, stores, record) = seated_two_databases("bor_move_lost");
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::seats::act_once(stores[0].as_ref(), &account).expect("written before the move");
    let before = now(&record, &partition);
    let first = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    let moved = first.run(&partition, 1, &Asked::default());
    assert!(matches!(moved, Ok(Ended::Moved(_))), "moved: {moved:?}");
    super::moved_in::opened_by_its_writer(&[&urls[0], &urls[1]], &record, &partition);
    assert_eq!(open_in(&urls, &partition), [1]);
    assert_eq!(head(&urls[0], &partition).3, "let-go");
    lost_to(&record, &partition, &before);
    raised(&record);
    let next = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        taken_by(&record, "bor-0-next"),
    );
    assert!(next.finish_or_undo().is_empty(), "nothing finished");
    assert_eq!(
        open_in(&urls, &partition),
        [1],
        "never reopened beside the target's"
    );
    assert_eq!(head(&urls[0], &partition).3, "let-go");
    let words = stores[0]
        .serves(&partition)
        .expect_err("unserved where the record names it");
    assert!(
        meridian_changes::is_not_served(&words)
            && words.contains(&partition)
            && words.contains("book database 1"),
        "named: {words}"
    );
}

/// `partition`'s move to group 1 between databases by the mover of
/// `record`, the mover deposed under the switch, its seat taken by `by`:
/// the source let go and the copy made, the record left `moving`. Answers
/// the source's head as it let go.
fn deposed_across(
    stores: &[Arc<PostgresStore>],
    record: &Scratch,
    partition: &str,
    by: &str,
) -> meridian_bor::postgres::Tip {
    use meridian_changes::moves::points;
    let groups = stores[0].groups();
    let first = mover_over(stores.to_vec(), groups, record, mover_of(record));
    let (deposing, by) = (record.to_string(), by.to_string());
    points::arm(
        "book.switch.committed",
        partition,
        Arc::new(move |_: &str| -> Result<(), String> {
            let url = deposing.clone();
            let open = move || {
                postgres::Client::connect(&url, postgres::NoTls)
                    .map_err(|failed| failed.to_string())
            };
            let seat = Seat {
                store: "bor".into(),
                writer_group: 0,
                writer_groups: 2,
            };
            meridian_changes::seat::take(&open, &seat, &by, "a later mover")
                .map(|_| ())
                .map_err(|refused| format!("{refused:?}"))
        }),
    );
    let ran = first.run(partition, 1, &Asked::default());
    points::disarm("book.switch.committed", partition);
    assert!(ran.is_err(), "its switch refused: {ran:?}");
    assert_eq!(now(record, partition).moving_to, Some((1, 1)));
    let source = stores[0].tip(partition).unwrap().expect("a head");
    assert!(source.let_go, "the source let go: {source:?}");
    source
}

/// Rows part 4c-v, item 3 (M2 4.2, Crashes, before step 4; 4c-iii's finish,
/// across databases): a move between databases whose mover stopped after
/// its source let go and before the record's switch is finished by the next
/// holder of the mover's seat: the copy taken to the source's close and
/// compared, the record switched, and the target's head opened at the close
/// under the switch's token; the source stays let go. Without the finish
/// across databases, the target stayed let go, the item served by no one.
#[test]
fn a_move_between_databases_stopped_before_its_switch_is_finished_by_the_next_holder() {
    let (urls, stores, record) = seated_two_databases("bor_move_across_finish");
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::seats::act_once(stores[0].as_ref(), &account).expect("written before the move");
    let source = deposed_across(&stores, &record, &partition, "bor-0-next");
    let next = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        taken_by(&record, "bor-0-after"),
    );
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
    assert_eq!(
        head(&urls[1], &partition).3,
        "let-go",
        "the mover opened nothing"
    );
    super::moved_in::opened_by_its_writer(&[&urls[0], &urls[1]], &record, &partition);
    let (group, epoch, generation, state) = head(&urls[1], &partition);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, row.token.epoch, row.token.generation, "open"),
        "the target opened under the switch's token"
    );
    let target = stores[1].tip(&partition).unwrap().expect("a head");
    assert_eq!(
        (target.head, &target.head_digest),
        (source.head, &source.head_digest),
        "opened at the source's close, at its digest"
    );
    assert_eq!(
        head(&urls[0], &partition).3,
        "let-go",
        "the source stays let go"
    );
    assert_eq!(stores[1].serves(&partition), Ok(()), "served once opened");
    let there = stores[1].accounts_in(&partition).unwrap();
    assert_eq!(there, [account], "opened with its accounts");
}

/// Rows part 4c-v, item 3 (DL 2026-12-19, M2 batch 1219b item 1, the undo's
/// side; 4c-iv item 2): a move between databases left `moving` after its
/// source let go, undone at a later generation -- its target past the
/// count -- has its copy's head fenced in the target's database at the new
/// generation before the source opens again: a straggler's open of the copy
/// under a switch's token of the earlier generation is refused, one head
/// open, the source's. Without the fence, the straggler's open landed
/// beside the source's, two heads open.
#[test]
fn a_move_between_databases_undone_at_a_later_generation_fences_the_copy_before_the_source_reopens()
{
    let (urls, stores, record) = seated_two_databases("bor_move_across_undo");
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::seats::act_once(stores[0].as_ref(), &account).expect("written before the move");
    let source = deposed_across(&stores, &record, &partition, "bor-0-next");
    let moving = now(&record, &partition);
    let g = raised(&record);
    let next = mover_over(
        stores.clone(),
        Groups::one(),
        &record,
        taken_by(&record, "bor-0-after"),
    );
    assert!(next.finish_or_undo().is_empty(), "undone, nothing moved");
    let row = now(&record, &partition);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (0, Some(0), None),
        "undone"
    );
    let (_, _, generation, state) = head(&urls[1], &partition);
    assert_eq!(
        (generation as u32, state.as_str()),
        (g, "let-go"),
        "the copy fenced at the later generation, still let go"
    );
    assert_eq!(open_in(&urls, &partition), [0], "the source open again");
    // The straggler: the target's open under a switch's token of the
    // earlier generation, the record's switch since lost.
    let straggler = meridian_changes::token::Token {
        generation: moving.token.generation,
        epoch: moving.token.epoch + 1,
    };
    let opened = stores[1].open_under(
        &partition,
        source.head,
        1,
        &source.head_digest,
        Some(straggler),
        None,
    );
    assert_eq!(
        open_in(&urls, &partition),
        [0],
        "one head open, the source's: {opened:?}"
    );
}

/// Rows part 4c-v, item 4 (M2 4.2, Crashes, after step 4: "the target ...
/// finishes step 5 from the record"): a move between databases switched in
/// the record whose target's open then failed (`Switched::LetGo`) leaves
/// the target's head let go at the close, its copy's last commit; the target
/// group's writer opens it from the record at the source's close under the
/// record's token, and it is served. The mover's sweep opens nothing at
/// another group's partition (DL 2026-12-20, ruling A). Before 4c-v, no
/// one opened it: `reopen_let_go` refused it as a copy's, each sweep, the
/// item served by no one. (Its name is kept for the Failing-First trailer
/// that names it; the open is now its writer's.)
#[test]
fn a_target_left_let_go_after_its_switch_is_opened_by_the_sweep_at_the_sources_close() {
    use meridian_changes::moves::points;
    let (urls, stores, record) = seated_two_databases("bor_move_owed_open");
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::seats::act_once(stores[0].as_ref(), &account).expect("written before the move");
    let first = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    points::arm(
        "book.switch.between",
        &partition,
        Arc::new(|_: &str| -> Result<(), String> { Err("the target's open failed".into()) }),
    );
    let ran = first.run(&partition, 1, &Asked::default());
    points::disarm("book.switch.between", &partition);
    assert!(
        matches!(ran, Ok(Ended::Moved(_))),
        "switched, its open owed: {ran:?}"
    );
    let row = now(&record, &partition);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (1, Some(1), None),
        "switched"
    );
    let source = stores[0].tip(&partition).unwrap().expect("a head");
    assert!(source.let_go, "{source:?}");
    let pointer = stores[1].tip(&partition).unwrap().expect("a head");
    assert!(
        pointer.let_go && pointer.head == source.head,
        "let go at the source's close by the copy's last commit: {pointer:?}"
    );
    let next = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        taken_by(&record, "bor-0-next"),
    );
    next.finish_or_undo();
    assert_eq!(
        head(&urls[1], &partition).3,
        "let-go",
        "the sweep opened nothing at another group's partition"
    );
    super::moved_in::opened_by_its_writer(&[&urls[0], &urls[1]], &record, &partition);
    let (group, epoch, generation, state) = head(&urls[1], &partition);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, row.token.epoch, row.token.generation, "open"),
        "opened under the record's token"
    );
    let target = stores[1].tip(&partition).unwrap().expect("a head");
    assert_eq!(
        (target.head, &target.head_digest),
        (source.head, &source.head_digest),
        "at the source's close"
    );
    assert_eq!(head(&urls[0], &partition).3, "let-go");
    assert_eq!(stores[1].serves(&partition), Ok(()), "served once opened");
}

/// Rows part 4c-v, item 5: a move between databases undone to `open` and
/// its source opened again, its copy left in the target's database (the
/// head let go, its entries kept): the copy is neither served nor written.
/// The target group's writer in that database commits nothing to it, and
/// a read of the account through the book's databases holds no entry
/// twice.
#[test]
fn a_copy_left_in_the_other_database_after_an_undo_is_neither_served_nor_written() {
    let (urls, stores, record) = seated_two_databases("bor_move_left_copy");
    // Every partition's row, as a migrate seeds them.
    {
        let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
        for partition in (0..8).map(meridian_bor::store::partition_named) {
            let owner = meridian_changes::groups::owner(&partition, 2);
            assignment::seed(&mut client, &item(&partition), owner, owner, 1).unwrap();
        }
    }
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::seats::act_once(stores[0].as_ref(), &account).expect("written before the move");
    deposed_across(&stores, &record, &partition, "bor-0-next");
    let next = mover_over(
        stores.clone(),
        Groups::one(),
        &record,
        taken_by(&record, "bor-0-after"),
    );
    assert!(next.finish_or_undo().is_empty(), "undone");
    assert_eq!(now(&record, &partition).moving_to, None);
    assert_eq!(open_in(&urls, &partition), [0]);
    let copy = stores[1].tip(&partition).unwrap().expect("the copy's head");
    assert!(copy.let_go && copy.held == copy.head, "{copy:?}");
    // The target group's writer in its own database.
    let one = Arc::new(
        PostgresStore::connect(&urls[1], 4)
            .unwrap()
            .with_groups(Groups::new(1, 2).unwrap())
            .with_partitions(8),
    );
    one.pin_owners().unwrap();
    Store::adopt(one.as_ref()).unwrap();
    let written = super::seats::act_once(one.as_ref(), &account);
    assert!(written.is_err(), "the copy is not written: {written:?}");
    assert_eq!(
        stores[1].tip(&partition).unwrap(),
        Some(copy),
        "nothing committed to the copy"
    );
    let journal = meridian_bor::spread::Spread::new(stores.clone(), stores[0].groups())
        .journal(&account)
        .unwrap();
    let mut seen = std::collections::BTreeSet::new();
    assert!(
        journal
            .iter()
            .all(|entry| seen.insert(entry.entry_id.clone())),
        "no entry twice: {journal:?}"
    );
}

#[path = "moves/by_hand.rs"]
mod by_hand;
#[path = "moves/closed_in.rs"]
mod closed_in;
#[path = "moves/closes.rs"]
mod closes;
#[path = "moves/movers.rs"]
pub(super) mod movers;
pub(super) use movers::mover_over;
use movers::{mover_unraised, take_raised};

#[path = "moves/raises.rs"]
mod raises;

#[path = "moves/seeded.rs"]
mod seeded;
#[path = "moves/settles.rs"]
mod settles;
