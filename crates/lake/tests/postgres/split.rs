//! Rows PR 1b: a range's split in the ownership record, made by the lake
//! after its own (DL 2026-12-22, "a split range in the ownership record",
//! its tests 4 to 10, and "three follow-ups to the split ruling"). Each
//! seat's holder here is a process, as a member's is, never its member's
//! name.

use super::moved_in::{mover, two_groups, written_by};
use super::moves::{now, opener, range_row};
use super::*;
use meridian_changes::assignment::{self, Assigned, Change, Item};
use meridian_changes::groups::Groups;
use meridian_changes::moves::points;
use meridian_changes::seat::Seat;
use meridian_changes::timeline::Timeline;
use meridian_changes::token::Token;
use meridian_lake::partition_moves::{Asked, Ended, Mover, OpenRecord};
use meridian_lake::store::StoreError;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

/// The seat a writer's store is wired to answer.
pub(super) type Held = Arc<Mutex<Option<assignment::Mover>>>;

/// `store` wired to the record `open` reaches, `held` its seat at each ask,
/// as a member wires it before it takes over.
pub(super) fn wired(
    store: &PostgresStore,
    open: Arc<OpenRecord>,
    held: &Held,
) -> Arc<assignment::Seated> {
    let held = Arc::clone(held);
    let seated: Arc<assignment::Seated> = Arc::new(move || held.lock().unwrap().clone());
    store.places_through_record(open, Arc::clone(&seated));
    seated
}

/// `group`'s seat of `count` taken in the record by the process `holder`,
/// kept in `held` as a member keeps it, and `store` taken over under it by
/// the member `lake-<group>`.
pub(super) fn taken_over(
    store: &PostgresStore,
    record: &Scratch,
    seat: (u32, u32),
    holder: &str,
    held: Option<&Held>,
) -> Token {
    let by = seat_taken(record, seat, holder, held);
    Store::take_over(store, &by).expect("a take never fails for a split owed");
    by.token.expect("the seat's")
}

/// [`taken_over`]'s take, raised nowhere yet.
pub(super) fn seat_taken(
    record: &Scratch,
    (group, count): (u32, u32),
    holder: &str,
    held: Option<&Held>,
) -> meridian_changes::TookOver {
    let seat = Seat {
        store: "lake".into(),
        writer_group: group,
        writer_groups: count,
    };
    let taken =
        meridian_changes::seat::take_items(&*opener(record), &seat, holder, "a test's writer")
            .unwrap();
    if let Some(held) = held {
        *held.lock().unwrap() = Some(assignment::Mover {
            holder: holder.into(),
            seat: taken.token,
        });
    }
    meridian_changes::TookOver {
        member: format!("lake-{group}"),
        token: Some(taken.token),
        items: taken.items,
        ..meridian_changes::TookOver::unnamed("a test's takeover")
    }
}

/// A record of the lake at `count` groups, each of `items` in group 0 and
/// database 0.
pub(super) fn seeded(tag: &str, count: i32, items: &[&str]) -> Scratch {
    clocked();
    let record = Scratch::ownership_record(&test_database(), &unique(tag).replace(['-', ':'], "_"));
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    for group in 0..count {
        client
            .execute(
                "SELECT ownership_seed_seat('lake', $1, $2, 1)",
                &[&count, &group],
            )
            .unwrap();
    }
    for name in items {
        assignment::seed(&mut client, &item(name), 0, 0, 1).unwrap();
    }
    meridian_changes::seat::pass_seed(&mut client, "lake").unwrap();
    record
}

fn item(name: &str) -> Item {
    Item {
        store: "lake".into(),
        item: name.into(),
    }
}

/// The record's rows of `dataset` and its ranges, by name.
fn rows(record: &Scratch, dataset: &str) -> Vec<(String, Assigned)> {
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    let mut rows: Vec<(String, Assigned)> = assignment::list(&mut client, "lake", None)
        .unwrap()
        .items
        .into_iter()
        .filter(|held| meridian_lake::range::dataset_of(&held.item) == dataset)
        .map(|held| (held.item, held.assigned))
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

fn names(record: &Scratch, dataset: &str) -> Vec<String> {
    rows(record, dataset).into_iter().map(|row| row.0).collect()
}

/// Two writer groups over one database, group 0's seated, a dataset of its
/// own in the record.
struct Lake {
    url: Scratch,
    zero: Arc<PostgresStore>,
    one: Arc<PostgresStore>,
    dataset: String,
    record: Scratch,
    held: Held,
    seated: Arc<assignment::Seated>,
    silent: Arc<AtomicBool>,
}

fn lake(tag: &str) -> Lake {
    let (url, zero, one) = two_groups(&format!("lake-split-{tag}"));
    let dataset = written_by(&zero, 0, tag);
    zero.pin_owners().unwrap();
    let record = seeded(&format!("lake_split_{tag}_record"), 2, &[&dataset]);
    let silent = Arc::new(AtomicBool::new(false));
    let open: Arc<OpenRecord> = {
        let (silent, record) = (Arc::clone(&silent), opener(&record));
        Arc::new(move || {
            if silent.load(Ordering::SeqCst) {
                return Err("connection refused: the record is out of reach".into());
            }
            record()
        })
    };
    let held = Held::default();
    let seated = wired(&zero, open, &held);
    taken_over(&zero, &record, (0, 2), "lake-0_a1", Some(&held));
    Lake {
        url,
        zero,
        one,
        dataset,
        record,
        held,
        seated,
        silent,
    }
}

impl Lake {
    fn mover(&self) -> Mover {
        mover(&self.zero, &self.record, Arc::clone(&self.seated))
    }

    fn halves(&self) -> [String; 2] {
        ["0000-7fff", "8000-ffff"].map(|range| format!("{}/{range}", self.dataset))
    }

    fn split(&self, partition: &str) -> Result<Vec<String>, StoreError> {
        self.zero
            .split_partition(partition, "tests", "a test", 1_500)
            .map(|split| split.children)
    }

    /// The dataset split, its writer stopped after its store's commit and
    /// before the record's.
    fn split_and_stopped(&self) {
        points::arm(
            "lake.split.committed",
            &self.dataset,
            Arc::new(|_| Err("a test's writer stopped here".into())),
        );
        let split = self.split(&self.dataset);
        points::disarm("lake.split.committed", &self.dataset);
        assert_eq!(split.expect("split in the store"), self.halves());
        assert_eq!(
            names(&self.record, &self.dataset),
            std::slice::from_ref(&self.dataset)
        );
    }

    fn write(&self, key: &str) {
        self.zero
            .record(
                &self.dataset,
                vec![trade(&self.dataset, key, "BTC-USD", 20)],
                2_000,
            )
            .unwrap_or_else(|refused| panic!("written on by its writer: {refused:?}"));
    }

    /// Written on until the record holds the split: an owed one tried is
    /// left a few seconds.
    fn written_until_recorded(&self) {
        let by = std::time::Instant::now() + std::time::Duration::from_secs(30);
        for n in 0.. {
            self.write(&format!("until{n}"));
            if names(&self.record, &self.dataset) == self.halves() {
                return;
            }
            assert!(std::time::Instant::now() < by, "its split stays owed");
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
    }

    /// `child` moved to group 1 by group 0's mover.
    fn moved(&self, child: &str) {
        let ended = self
            .mover()
            .run(child, 1, &Asked::default())
            .unwrap_or_else(|refused| panic!("{child} is moved: {refused:?}"));
        assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
        let row = now(&self.record, child);
        assert_eq!((row.writer_group, row.moving_to), (1, None), "{child}");
        let (group, epoch, _, state) = range_row(&self.url, child);
        assert_eq!(
            (group, epoch as u64, state.as_str()),
            (1, row.token.epoch, "open"),
            "{child} opened under the record's token"
        );
    }
}

/// Tests 1 and 4: a split in the lake leaves its two children's rows in the
/// record, at the parent's group, database and token, and none of the
/// parent's; a child is moved at once. Before, the record held the parent's
/// row alone and a child's move was refused: it held no row for it.
#[test]
fn a_range_split_is_split_in_the_record_and_its_child_moves_at_once() {
    let lake = lake("moves");
    let before = now(&lake.record, &lake.dataset);
    let children = lake.split(&lake.dataset).unwrap();
    assert_eq!(
        rows(&lake.record, &lake.dataset),
        children
            .iter()
            .map(|child| (child.clone(), before.clone()))
            .collect::<Vec<_>>(),
        "each child where its parent was, at its token"
    );
    lake.moved(&children[1]);
    assert_eq!(now(&lake.record, &children[0]), before, "the other stays");
}

/// Test 5: a writer stopped after its store's split and before the
/// record's. The record holds the parent still: a child's move is refused,
/// to be asked again, naming the group that owes the split, and the next
/// write to the dataset makes it.
#[test]
fn a_split_whose_writer_stopped_before_the_record_is_made_by_the_next_write() {
    let lake = lake("stopped");
    lake.split_and_stopped();
    let child = lake.halves()[1].clone();
    match lake.mover().run(&child, 1, &Asked::default()) {
        Err(StoreError::Unavailable(words)) => assert!(
            words.contains("writer group 0") && words.contains(&lake.dataset),
            "{words}"
        ),
        other => panic!("a child moved before its split is recorded: {other:?}"),
    }
    lake.write("next");
    assert_eq!(names(&lake.record, &lake.dataset), lake.halves());
    lake.moved(&child);
}

/// Test 5 with a failover in the window: the next holder of the seat makes
/// the split at its take, under the seat as this take holds it -- its
/// holder the process, not the member's name the take is recorded under.
#[test]
fn a_split_whose_writer_stopped_before_the_record_is_made_by_the_next_take() {
    let lake = lake("failover");
    lake.split_and_stopped();
    let held = Held::default();
    let next = lake.one_more_of_group_0();
    wired(&next, opener(&lake.record), &held);
    let seat = taken_over(&next, &lake.record, (0, 2), "lake-0_b2", Some(&held));
    assert_eq!(names(&lake.record, &lake.dataset), lake.halves());
    for (child, row) in rows(&lake.record, &lake.dataset) {
        assert_eq!((row.writer_group, row.token), (0, seat), "{child}");
    }
    next.record(
        &lake.dataset,
        vec![trade(&lake.dataset, "after", "BTC-USD", 20)],
        2_000,
    )
    .expect("written on by the next writer");
    assert!(!meridian_changes::fenced_seen());
}

/// The take raised by a look and not by the take itself, whose raise was
/// lost: the split is owed still, and the record isn't asked under the
/// look, which every writer waits for. Its rows are read whole meanwhile,
/// and the next write of this process makes it in the record (DL 2026-12-24
/// 22:37, 4). The same by a raise held, and by a connection's own look; and
/// by either whose session is lost as its raise is made, asked again.
#[test]
fn a_split_owed_past_a_raise_made_by_a_look_is_made_by_the_next_write() {
    for (by_connection, lost) in [(false, false), (true, false), (false, true), (true, true)] {
        let lake = lake("looked");
        lake.write("held");
        lake.split_and_stopped();
        let next = lake.one_more_of_group_0();
        let held = Held::default();
        wired(&next, opener(&lake.record), &held);
        let seat = Seat {
            store: "lake".into(),
            writer_group: 0,
            writer_groups: 2,
        };
        let (open, holder) = (opener(&lake.record), "lake-0_b2");
        let taken = meridian_changes::seat::take_items(&*open, &seat, holder, "a look's").unwrap();
        *held.lock().unwrap() = Some(assignment::Mover {
            holder: holder.into(),
            seat: taken.token,
        });
        let read = |store: &Arc<PostgresStore>| {
            let groups = Groups::new(0, 2).unwrap();
            let reader = meridian_lake::spread::Spread::new(vec![Arc::clone(store)], groups);
            latest_keys(&reader, &lake.dataset, "BTC-USD").expect("read")
        };
        let before = read(&lake.zero);
        assert!(before.contains(&"held".to_string()), "{before:?}");
        let by = meridian_changes::TookOver {
            member: "lake-0".into(),
            token: Some(taken.token),
            items: taken.items,
            ..meridian_changes::TookOver::unnamed("a look's")
        };
        if lost {
            points::arm(
                "lake.hold.look",
                &lake.dataset,
                Arc::new(|of: &str| {
                    points::disarm("lake.hold.look", of);
                    Err("the session was lost".into())
                }),
            );
        }
        if by_connection {
            next.hold_taken(&by);
            if lost {
                next.follow_timeline().expect_err("its session lost");
            }
            let looked = next.follow_timeline().expect("looked");
            let found = if lost {
                Timeline::Same
            } else {
                Timeline::First
            };
            assert_eq!(looked, found);
        } else {
            if lost {
                next.raise_held(&by).expect_err("its session lost");
            }
            assert!(next.raise_held(&by).expect("raised"));
        }
        assert_eq!(
            names(&lake.record, &lake.dataset),
            std::slice::from_ref(&lake.dataset),
            "owed still"
        );
        assert_eq!(read(&next), before, "read whole while it is owed");
        next.record(
            &lake.dataset,
            vec![trade(&lake.dataset, "after", "BTC-USD", 20)],
            2_000,
        )
        .expect("written on by the next writer");
        assert_eq!(names(&lake.record, &lake.dataset), lake.halves());
        let mut whole = before;
        whole.push("after".to_string());
        whole.sort();
        let mut now = read(&next);
        now.sort();
        assert_eq!(now, whole, "read whole once made");
    }
}

/// The take where the seat this store is wired to answer is not the one it
/// took: nothing is asked of the record under another's seat, the take is
/// good, and the split stays owed for a write once the seat is that one.
#[test]
fn a_take_under_a_seat_its_store_does_not_answer_leaves_the_split_owed() {
    let lake = lake("elsewhere");
    lake.split_and_stopped();
    let next = lake.one_more_of_group_0();
    let held: Held = Arc::new(Mutex::new(lake.held.lock().unwrap().clone()));
    wired(&next, opener(&lake.record), &held);
    let seat = taken_over(&next, &lake.record, (0, 2), "lake-0_b2", None);
    assert_eq!(
        names(&lake.record, &lake.dataset),
        std::slice::from_ref(&lake.dataset)
    );
    *held.lock().unwrap() = Some(assignment::Mover {
        holder: "lake-0_b2".into(),
        seat,
    });
    next.record(
        &lake.dataset,
        vec![trade(&lake.dataset, "after", "BTC-USD", 20)],
        2_000,
    )
    .expect("written on");
    assert_eq!(names(&lake.record, &lake.dataset), lake.halves());
}

/// A child's row where its parent's was `row`: the same owner and token,
/// and no close, which is that of the parent's last move. A child was never
/// moved, and no other database holds a row of it.
fn child_of(row: &Assigned) -> Assigned {
    Assigned {
        closed_sequence: None,
        ..row.clone()
    }
}

/// Test 6: a range moved into group 1 and split by its writer: its
/// children's rows are group 1's, at the switch's token, no epoch minted.
#[test]
fn a_range_moved_in_and_split_leaves_its_children_at_the_switchs_token() {
    let lake = lake("movedin");
    let held = Held::default();
    wired(&lake.one, opener(&lake.record), &held);
    taken_over(&lake.one, &lake.record, (1, 2), "lake-1_c3", Some(&held));
    lake.moved(&lake.dataset);
    let moved = now(&lake.record, &lake.dataset);
    lake.one.read_owners().unwrap();
    let children = lake
        .one
        .split_partition(&lake.dataset, "tests", "moved in", 1_500)
        .unwrap()
        .children;
    assert_eq!(
        rows(&lake.record, &lake.dataset),
        children
            .into_iter()
            .map(|child| (child, child_of(&moved)))
            .collect::<Vec<_>>()
    );
    lake.one
        .record(
            &lake.dataset,
            vec![trade(&lake.dataset, "in", "BTC-USD", 20)],
            2_000,
        )
        .expect("written on by group 1's writer");
    assert!(!meridian_changes::fenced_seen());
}

/// Test 7: a child's split is the same act, and is refused, to be asked
/// again and with nothing split, while the record owes the child itself:
/// here its parent's row is under a move, which the owed split waits for.
#[test]
fn a_childs_split_waits_for_its_own_row_and_is_the_same_act() {
    let lake = lake("child");
    lake.split_and_stopped();
    let [low, high] = lake.halves();
    let by = lake.held.lock().unwrap().clone().unwrap();
    let read = now(&lake.record, &lake.dataset);
    let change = |change: Change| {
        assignment::set(
            &Default::default(),
            &opener(&lake.record),
            &item(&lake.dataset),
            &change,
            &by,
        )
        .unwrap()
    };
    change(Change::Intent {
        read,
        to: (1, 0),
        why: "a test's move".into(),
    });
    match lake.split(&low) {
        Err(StoreError::Unavailable(words)) => assert!(words.contains(&lake.dataset), "{words}"),
        other => panic!("a child split before its own row: {other:?}"),
    }
    assert_eq!(range_row(&lake.url, &low).3, "open");
    lake.write("moving"); // A split not made refuses no write.
    change(Change::Abort {
        read: now(&lake.record, &lake.dataset),
    });
    lake.written_until_recorded();
    let row = now(&lake.record, &low);
    let quarters = lake.split(&low).expect("split once its row is there");
    assert_eq!(
        rows(&lake.record, &lake.dataset),
        [quarters[0].clone(), quarters[1].clone(), high].map(|range| (range, row.clone()))
    );
}

/// Test 8: the lake's own seed, run between the store's split and the
/// record's, makes the children's rows beside the parent's; the next take
/// removes the parent's, though it is answered with the children's. Run
/// again after, it leaves the same rows.
#[test]
fn a_seed_in_the_window_and_one_after_it_leave_the_childrens_rows_alone() {
    let lake = lake("seeded");
    lake.split_and_stopped();
    let seed = || {
        let mut client = postgres::Client::connect(&lake.record, postgres::NoTls).unwrap();
        for head in lake.zero.seed_heads(2, 0, 1).unwrap() {
            if meridian_lake::range::dataset_of(&head.item) == lake.dataset {
                assignment::seed_head(&mut client, "lake", 0, &head).unwrap();
            }
        }
    };
    seed();
    assert_eq!(names(&lake.record, &lake.dataset).len(), 3, "all three");
    let next = lake.one_more_of_group_0();
    let held = Held::default();
    wired(&next, opener(&lake.record), &held);
    taken_over(&next, &lake.record, (0, 2), "lake-0_b2", Some(&held));
    let after = rows(&lake.record, &lake.dataset);
    assert_eq!(names(&lake.record, &lake.dataset), lake.halves());
    seed();
    // But for each item's own epoch: a seed keeps the greater of it and its
    // head's, which the take raised to the token. The token is the same.
    let own_aside = |rows: Vec<(String, Assigned)>| -> Vec<_> {
        let own = |row: &Assigned| row.item_epoch.expect("a row of its own");
        assert!(rows.iter().all(|(_, row)| own(row) <= row.token.epoch));
        let aside = |(range, row)| {
            (
                range,
                Assigned {
                    item_epoch: None,
                    ..row
                },
            )
        };
        rows.into_iter().map(aside).collect()
    };
    assert_eq!(
        own_aside(rows(&lake.record, &lake.dataset)),
        own_aside(after)
    );
}

/// Test 9, the intent before the split's read: the split is refused at its
/// read, naming the move, nothing split; the move goes on and ends.
#[test]
fn a_split_asked_while_the_record_holds_its_range_moving_is_refused_and_the_move_ends() {
    let lake = lake("intended");
    let asked = Arc::new(Mutex::new(None));
    {
        let (zero, dataset, asked) = (lake.zero.clone(), lake.dataset.clone(), asked.clone());
        points::arm(
            "lake.move.intended",
            &lake.dataset,
            Arc::new(move |_| {
                *asked.lock().unwrap() =
                    Some(zero.split_partition(&dataset, "tests", "under a move", 1_500));
                Ok(())
            }),
        );
    }
    let ended = lake.mover().run(&lake.dataset, 1, &Asked::default());
    points::disarm("lake.move.intended", &lake.dataset);
    match asked.lock().unwrap().take() {
        Some(Err(StoreError::FailedPrecondition { words, .. })) => {
            assert!(words.contains("moving to writer group 1"), "{words}")
        }
        other => panic!("split under a move the record holds: {other:?}"),
    }
    assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
    let row = now(&lake.record, &lake.dataset);
    assert_eq!((row.writer_group, row.moving_to), (1, None));
}

/// Test 9, the intent between the split's read and its store's commit. The
/// split commits; its compare-and-set is refused, the row moving; the
/// mover finds the range closed at its switch, or stops there where
/// `ends`; its intent is aborted in the record; and the split is made by a
/// write after it.
fn intended_after_the_splits_read(tag: &str, ends: bool) {
    let lake = lake(tag);
    let before = now(&lake.record, &lake.dataset);
    let mover = lake.mover();
    let (at_intent, intended) = std::sync::mpsc::channel();
    let (split_made, made) = std::sync::mpsc::channel::<()>();
    let (at_intent, made) = (Mutex::new(at_intent), Mutex::new(made));
    let within = std::time::Duration::from_secs(20);
    points::arm(
        "lake.move.intended",
        &lake.dataset,
        Arc::new(move |_| {
            at_intent.lock().unwrap().send(()).unwrap();
            made.lock()
                .unwrap()
                .recv_timeout(within)
                .map_err(|_| "the split was never made".to_string())?;
            if ends {
                return Err("its mover stopped".into());
            }
            Ok(())
        }),
    );
    let (start, started) = std::sync::mpsc::channel::<()>();
    let (start, intended) = (Mutex::new(start), Mutex::new(intended));
    let started = Mutex::new(started);
    points::arm(
        "lake.split.read",
        &lake.dataset,
        Arc::new(move |_| {
            start.lock().unwrap().send(()).unwrap();
            intended
                .lock()
                .unwrap()
                .recv_timeout(within)
                .map_err(|_| "the move was never intended".to_string())
        }),
    );
    let (split, ended) = std::thread::scope(|scope| {
        let moving = scope.spawn(|| {
            started
                .lock()
                .unwrap()
                .recv_timeout(within)
                .expect("the split read its row");
            mover.run(&lake.dataset, 1, &Asked::default())
        });
        let split = lake.split(&lake.dataset);
        split_made.send(()).unwrap();
        (split, moving.join().unwrap())
    });
    points::disarm("lake.split.read", &lake.dataset);
    points::disarm("lake.move.intended", &lake.dataset);
    assert_eq!(split.expect("the store's split stands"), lake.halves());
    let refused = ended.expect_err("never moved").to_string();
    if ends {
        assert!(now(&lake.record, &lake.dataset).moving_to.is_some());
        assert!(mover.finish_or_undo().is_empty(), "undone, not finished");
    } else {
        assert!(refused.contains("was split"), "{refused}");
    }
    assert_eq!(now(&lake.record, &lake.dataset), before, "aborted");
    lake.written_until_recorded();
    for (child, row) in rows(&lake.record, &lake.dataset) {
        assert_eq!(row, before, "{child}: at its parent's token");
        let (group, _, _, state) = range_row(&lake.url, &child);
        assert_eq!((group, state.as_str()), (0, "open"), "{child}");
    }
}

#[test]
fn a_range_split_as_its_move_is_intended_aborts_the_move_and_is_recorded_after() {
    intended_after_the_splits_read("crossed", false);
}

#[test]
fn a_range_split_as_its_move_is_intended_by_a_mover_that_stops_is_recorded_after() {
    intended_after_the_splits_read("crossedstop", true);
}

/// Test 10: the control database silent, a split is refused, to be asked
/// again and naming it, and the lake is as it was; a write goes on.
#[test]
fn a_split_the_record_does_not_answer_for_is_refused_and_splits_nothing() {
    let lake = lake("silent");
    let row = range_row(&lake.url, &lake.dataset);
    lake.silent.store(true, Ordering::SeqCst);
    match lake.split(&lake.dataset) {
        Err(StoreError::Unavailable(words)) => {
            assert!(words.contains("control database"), "{words}")
        }
        other => panic!("split unrecorded: {other:?}"),
    }
    lake.silent.store(false, Ordering::SeqCst);
    assert_eq!(range_row(&lake.url, &lake.dataset), row);
    assert_eq!(lake.zero.splits().unwrap(), []);
    lake.split(&lake.dataset).expect("split once it answers");
    // Silent after the split committed: owed, and no write refused for it.
    let [low, _] = lake.halves();
    let silent = Arc::clone(&lake.silent);
    points::arm(
        "lake.split.read",
        &low,
        Arc::new(move |_| {
            silent.store(true, Ordering::SeqCst);
            Ok(())
        }),
    );
    let split = lake.split(&low);
    points::disarm("lake.split.read", &low);
    split.expect("the store's split stands");
    lake.write("silent");
    assert!(names(&lake.record, &lake.dataset).contains(&low), "owed");
}

/// With several groups, a range the record holds no row of is not split
/// (the ruling's point 2): not to be asked again as it is.
#[test]
fn a_range_the_record_does_not_place_is_not_split_with_several_groups() {
    let lake = lake("absent");
    let absent = written_by(&lake.zero, 0, "absentrow");
    postgres::Client::connect(&lake.record, postgres::NoTls)
        .unwrap()
        .execute(
            "DELETE FROM ownership_assignment WHERE store = 'lake' AND item = $1",
            &[&absent],
        )
        .unwrap();
    match lake.split(&absent) {
        Err(StoreError::FailedPrecondition { field, words }) => assert!(
            field == "partition"
                && words.contains("holds no row")
                && words.contains("run the lake's migrate again"),
            "{words}"
        ),
        other => panic!("split though the record places it nowhere: {other:?}"),
    }
    assert_eq!(range_row(&lake.url, &absent).3, "open");
    // The step it names: the seed the lake's migrate runs, run again.
    let mut client = postgres::Client::connect(&lake.record, postgres::NoTls).unwrap();
    for head in lake.zero.seed_heads(2, 0, 1).unwrap() {
        assignment::seed_head(&mut client, "lake", 0, &head).unwrap();
    }
    lake.split(&absent).expect("split once it is seeded");
}

/// Ruling 4 of rows PR 1b session 3's traces (DL 2026-12-22): a write that
/// finds a split owed asks the record within its own deadline alone. The
/// record's row held by another session throughout, the write is answered
/// before its caller stops waiting, and the split stays owed. Before, each
/// call was bounded by its session's own statement timeout, longer than the
/// caller waited, or by nothing.
#[test]
fn a_write_asks_the_record_for_an_owed_split_within_its_own_deadline() {
    let lake = lake("deadline");
    lake.split_and_stopped();
    let (locked, is_locked) = std::sync::mpsc::channel::<()>();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let url = lake.record.to_string();
    let locker = std::thread::spawn(move || {
        let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        admin
            .batch_execute("BEGIN; LOCK TABLE ownership_assignment IN ACCESS EXCLUSIVE MODE")
            .unwrap();
        locked.send(()).unwrap();
        let _ = released.recv_timeout(std::time::Duration::from_secs(8));
        admin.batch_execute("ROLLBACK").unwrap();
    });
    is_locked.recv().unwrap();
    let waits = std::time::Duration::from_secs(3);
    let asked = std::time::Instant::now();
    meridian_bus::read_after::within_deadline(Some(asked + waits), || lake.write("bounded"));
    let took = asked.elapsed();
    drop(release);
    locker.join().unwrap();
    assert!(took < waits, "answered after its caller stopped: {took:?}");
    assert_eq!(
        names(&lake.record, &lake.dataset),
        std::slice::from_ref(&lake.dataset),
        "owed still"
    );
    lake.written_until_recorded();
}

impl Lake {
    /// Another process's store of group 0's writer over the same database.
    fn one_more_of_group_0(&self) -> Arc<PostgresStore> {
        let store = Arc::new(
            PostgresStore::connect(&self.url, 4)
                .unwrap()
                .with_groups(Groups::new(0, 2).unwrap()),
        );
        store.read_owners().unwrap();
        store
    }
}

/// A lake of one writer group, its writer seated and wired, `dataset`
/// written before the record's seed where `seeds`, and after it otherwise.
fn one_group(tag: &str, seeds: bool) -> (Scratch, Arc<PostgresStore>, String, Scratch) {
    one_group_of(tag, seeds, 0)
}

/// The same, its dataset's owner at two groups `owner`.
fn one_group_of(
    tag: &str,
    seeds: bool,
    owner: u32,
) -> (Scratch, Arc<PostgresStore>, String, Scratch) {
    let (url, store) = isolated(&format!("lake-split-{tag}"));
    let store = Arc::new(store);
    store.adopt().unwrap();
    let dataset = (0..)
        .map(|n| unique(&format!("coinbase-1:{tag}{n}")))
        .find(|dataset| meridian_changes::groups::owner(dataset, 2) == owner)
        .unwrap();
    let begin = || {
        store
            .record(&dataset, vec![trade(&dataset, "g0", "BTC-USD", 10)], 1_000)
            .unwrap();
    };
    if seeds {
        begin();
    }
    let items: &[&str] = if seeds { &[&dataset] } else { &[] };
    let record = seeded(&format!("lake_split_{tag}_record"), 1, items);
    let held = Held::default();
    wired(&store, opener(&record), &held);
    taken_over(&store, &record, (0, 1), "lake-0_a1", Some(&held));
    if !seeds {
        begin();
    }
    (url, store, dataset, record)
}

/// The lake's count raised to two: its migrate seeds the record again.
fn raised_to_two(store: &PostgresStore, record: &Scratch) {
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    for group in 0..2 {
        client
            .execute("SELECT ownership_seed_seat('lake', 2, $1, 1)", &[&group])
            .unwrap();
    }
    for head in store.seed_heads(2, 0, 1).unwrap() {
        assignment::seed_head(&mut client, "lake", 0, &head).unwrap();
    }
    meridian_changes::seat::pass_seed(&mut client, "lake").unwrap();
}

/// Ruling 1(b) of rows PR 1b session 3's traces (DL 2026-12-22; M2 2.1,
/// 6.1, 10.7): with one writer group too, a dataset begun after the seed is
/// placed in the record by its writer, its head made under the token it was
/// placed under, its row and head at one token; written on; and its split
/// is split there. Before, it was given no row, so at two groups nothing
/// but every database's own answer said where it was begun.
#[test]
fn a_one_group_lakes_new_dataset_is_placed_in_the_record_and_split_there() {
    let (url, store, dataset, record) = one_group("onenew", false);
    assert_eq!(
        names(&record, &dataset),
        std::slice::from_ref(&dataset),
        "no row of it"
    );
    let row = now(&record, &dataset);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (0, Some(0), None)
    );
    let (group, epoch, generation, state) = range_row(&url, &dataset);
    assert_eq!(
        (group, state.as_str(), generation as u32, epoch as u64),
        (0, "open", row.token.generation, row.token.epoch)
    );
    store
        .record(&dataset, vec![trade(&dataset, "g1", "BTC-USD", 20)], 2_000)
        .expect("written on");
    let children = store
        .split_partition(&dataset, "tests", "one group", 2_500)
        .expect("split")
        .children;
    assert_eq!(names(&record, &dataset), children);
    store
        .record(&dataset, vec![trade(&dataset, "g2", "BTC-USD", 30)], 3_000)
        .expect("written on in its ranges");
}

/// Follow-ups 2, its first: with one writer group, a dataset begun after the
/// seed by a writer that placed none -- a release before this one's -- has
/// no row in the record, so its split records nothing, and is made.
#[test]
fn a_one_group_lake_splits_a_dataset_the_record_never_held_and_records_nothing() {
    let (url, store, _, record) = one_group("onenever", false);
    let dataset = unique("coinbase-1:onenever");
    PostgresStore::connect(&url, 2)
        .unwrap()
        .record(&dataset, vec![trade(&dataset, "g0", "BTC-USD", 10)], 1_000)
        .unwrap();
    store
        .split_partition(&dataset, "tests", "one group", 1_500)
        .expect("split as before");
    assert_eq!(store.splits().unwrap().len(), 1);
    assert_eq!(names(&record, &dataset), [] as [String; 0]);
    store
        .record(&dataset, vec![trade(&dataset, "g1", "BTC-USD", 20)], 2_000)
        .expect("written on");
}

/// The same writer started again: its new dataset is one its take answers,
/// and is written on, its head at the control partition's epoch as each of
/// a one-group lake's is.
#[test]
fn a_one_group_lakes_new_dataset_is_written_on_by_the_writer_started_again() {
    let (url, store, dataset, record) = one_group("oneagain", false);
    drop(store);
    let again = Arc::new(PostgresStore::connect(&url, 4).unwrap());
    let held = Held::default();
    wired(&again, opener(&record), &held);
    taken_over(&again, &record, (0, 1), "lake-0_a2", Some(&held));
    again
        .record(&dataset, vec![trade(&dataset, "g1", "BTC-USD", 20)], 2_000)
        .expect("written on");
    let control: i64 = postgres::Client::connect(&url, postgres::NoTls)
        .unwrap()
        .query_one(
            "SELECT epoch FROM lake_change_head WHERE partition = 'control'",
            &[],
        )
        .unwrap()
        .get(0);
    let row = now(&record, &dataset);
    assert_eq!(range_row(&url, &dataset).1, control);
    assert_eq!(row.token.epoch as i64, control);
}

/// Follow-ups 2, its second and third: with one writer group, a dataset the
/// seed gave a row is split in the record too; so once the record is seeded
/// at two groups a child of it is moved, and the dataset cannot be begun
/// again. Before, its row was left, and its children had none.
#[test]
fn a_one_group_lakes_seeded_dataset_is_split_in_the_record_and_moves_at_two_groups() {
    let (url, store, dataset, record) = one_group("oneseeded", true);
    let children = store
        .split_partition(&dataset, "tests", "one group", 1_500)
        .unwrap()
        .children;
    assert_eq!(names(&record, &dataset), children);
    raised_to_two(&store, &record);
    assert_eq!(names(&record, &dataset), children, "the same rows");
    drop(store);
    let zero = Arc::new(
        PostgresStore::connect(&url, 4)
            .unwrap()
            .with_groups(Groups::new(0, 2).unwrap()),
    );
    let held = Held::default();
    let seat = wired(&zero, opener(&record), &held);
    taken_over(&zero, &record, (0, 2), "lake-0_b2", Some(&held));
    // Group 1's writer too: a move waits for its target's.
    let one = PostgresStore::connect(&url, 4)
        .unwrap()
        .with_groups(Groups::new(1, 2).unwrap());
    let ones = Held::default();
    wired(&one, opener(&record), &ones);
    taken_over(&one, &record, (1, 2), "lake-1_c3", Some(&ones));
    zero.pin_owners().unwrap();
    zero.read_owners().unwrap();
    let ended = mover(&zero, &record, seat)
        .run(&children[0], 1, &Asked::default())
        .expect("a child is moved");
    assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    let begun = Change::Assign {
        writer_group: 0,
        database: 0,
    };
    let by = held.lock().unwrap().clone().unwrap();
    match assignment::set(
        &Default::default(),
        &opener(&record),
        &item(&dataset),
        &begun,
        &by,
    ) {
        Err(assignment::NotSet::Refused(words)) => assert!(words.contains("was split"), "{words}"),
        other => panic!("begun again beside its ranges: {other:?}"),
    }
}

/// A one-group lake's dataset begun before the lake asked the record names
/// no writer group, and nor do its halves. Split, the record's half of it
/// still owed as the count is raised to two: the seed gives the halves rows
/// in the group the record holds the dataset in, whatever its owner at two,
/// and the next take makes the split there. Before, they were seeded with
/// that owner, and the record refused the split at each ask.
#[test]
fn a_split_owed_at_one_group_is_made_after_a_seed_at_two() {
    let (url, store, dataset, record) = one_group_of("oneowed", true, 1);
    points::arm(
        "lake.split.committed",
        &dataset,
        Arc::new(|_| Err("a test's writer stopped here".into())),
    );
    let split = store.split_partition(&dataset, "tests", "one group", 1_500);
    points::disarm("lake.split.committed", &dataset);
    let children = split.expect("split in the store").children;
    assert_eq!(names(&record, &dataset), std::slice::from_ref(&dataset));
    let mut client = client_of(&url);
    let unnamed: i64 = client
        .query_one(
            "SELECT count(*) FROM lake_partition WHERE writer_group IS NULL
               AND (dataset = $1 OR parent = $1)",
            &[&dataset],
        )
        .unwrap()
        .get(0);
    assert_eq!(unnamed, 3, "the dataset and its halves name no group");
    raised_to_two(&store, &record);
    drop(store);
    let zero = PostgresStore::connect(&url, 4)
        .unwrap()
        .with_groups(Groups::new(0, 2).unwrap());
    let held = Held::default();
    wired(&zero, opener(&record), &held);
    // As a member starts: the halves named by the record's rows, then the take.
    zero.pin_owners().unwrap();
    taken_over(&zero, &record, (0, 2), "lake-0_b2", Some(&held));
    assert_eq!(names(&record, &dataset), children, "the split is made");
    for (child, row) in rows(&record, &dataset) {
        assert_eq!(row.writer_group, 0, "{child}");
        assert_eq!(range_row(&url, &child).0, 0, "{child}");
    }
}

/// The split alone lost in the lake's database, by a restore to before it,
/// once both halves are another group's: the next take holds the range by a
/// half the record places in that group, and nothing is written on in it
/// beside them. Before, a half was looked for among the taker's own, and the
/// range was raised and written.
#[test]
fn a_range_whose_split_was_lost_is_held_with_both_its_halves_in_another_group() {
    let lake = lake("lost");
    lake.split(&lake.dataset).unwrap();
    for half in &lake.halves() {
        lake.moved(half);
    }
    split_undone(&mut client_of(&lake.url), &lake.dataset);
    let stood = range_row(&lake.url, &lake.dataset);
    let next = lake.one_more_of_group_0();
    wired(&next, opener(&lake.record), &Held::default());
    taken_over(&next, &lake.record, (0, 2), "lake-0_b2", None);
    for ask in 0..3 {
        let rows = vec![trade(&lake.dataset, &format!("{ask}"), "BTC-USD", 20)];
        let refused = next
            .record(&lake.dataset, rows, 2_000)
            .expect_err("written beside its halves")
            .to_string();
        for named in [
            &format!("{}/", lake.dataset),
            "writer group 1",
            "holds no row of it",
        ] {
            assert!(refused.contains(named), "{ask}: {named}: {refused}");
        }
        assert_eq!(range_row(&lake.url, &lake.dataset), stood, "{refused}");
    }
    assert_eq!(names(&lake.record, &lake.dataset), lake.halves());
}

/// The dataset split and its commit's answer lost: refused, to be asked
/// again, with the split in the store and not in the record.
fn split_unanswered(lake: &Lake) {
    let lost = Arc::new(|_: &str| Err("the commit's answer was lost".into()));
    points::arm("lake.split.answered", &lake.dataset, lost);
    let split = lake.split(&lake.dataset);
    points::disarm("lake.split.answered", &lake.dataset);
    assert!(
        matches!(split, Err(StoreError::Unavailable(_))),
        "{split:?}"
    );
    assert_eq!(
        names(&lake.record, &lake.dataset),
        std::slice::from_ref(&lake.dataset)
    );
}

/// The split of `dataset` undone in the lake's database, as a failover to a
/// server its commit never reached leaves it.
fn split_undone(client: &mut impl postgres::GenericClient, dataset: &str) {
    for sql in [
        "DELETE FROM lake_partition WHERE parent = $1",
        "UPDATE lake_partition SET closed_at = NULL WHERE dataset = $1",
    ] {
        client.execute(sql, &[&dataset]).unwrap();
    }
}

/// A split whose commit landed and whose answer was lost is owed: the next
/// write makes it in the record, and a half moves. Before, nothing owed it
/// until the seat was next taken, and each half's move was to be asked again.
#[test]
fn a_split_whose_commits_answer_was_lost_is_made_by_the_next_write() {
    let lake = lake("unanswered");
    split_unanswered(&lake);
    lake.write("next");
    assert_eq!(names(&lake.record, &lake.dataset), lake.halves());
    lake.moved(&lake.halves()[1]);
}

/// One whose commit never landed is owed nothing: the record keeps the
/// range's row, which is written on, and split when asked again.
#[test]
fn a_split_whose_commit_never_landed_is_not_made_in_the_record() {
    let lake = lake("unlanded");
    split_unanswered(&lake);
    split_undone(&mut client_of(&lake.url), &lake.dataset);
    for key in ["first", "second"] {
        lake.write(key);
        assert_eq!(
            names(&lake.record, &lake.dataset),
            std::slice::from_ref(&lake.dataset),
            "{key}: split in the record alone"
        );
    }
    lake.split(&lake.dataset).expect("split when asked again");
    assert_eq!(names(&lake.record, &lake.dataset), lake.halves());
}

/// One whose commit is under way still, its connection lost, is owed until
/// it ends: found not split while it holds the range's row, it is not taken
/// as never made.
#[test]
fn a_split_whose_commit_is_under_way_stays_owed_until_it_lands() {
    let lake = lake("underway");
    split_unanswered(&lake);
    let mut client = client_of(&lake.url);
    client
        .batch_execute(
            "CREATE TABLE halves_kept AS SELECT * FROM lake_partition WHERE parent IS NOT NULL",
        )
        .unwrap();
    split_undone(&mut client, &lake.dataset);
    let mut landing = client.transaction().unwrap();
    let locked = "SELECT 1 FROM lake_partition WHERE dataset = $1 FOR UPDATE";
    landing.execute(locked, &[&lake.dataset]).unwrap();
    landing
        .execute(
            "UPDATE lake_partition SET closed_at = head WHERE dataset = $1",
            &[&lake.dataset],
        )
        .unwrap();
    landing
        .batch_execute("INSERT INTO lake_partition SELECT * FROM halves_kept")
        .unwrap();
    let row = trade(&lake.dataset, "beside", "BTC-USD", 20);
    let beside = lake.zero.record(&lake.dataset, vec![row], 2_000);
    assert!(beside.is_err(), "beside a split under way: {beside:?}");
    assert_eq!(
        names(&lake.record, &lake.dataset),
        std::slice::from_ref(&lake.dataset),
        "not made before it lands"
    );
    landing.commit().unwrap();
    lake.written_until_recorded();
}

/// The dataset split, and its low half split again, with the record alone
/// then restored to before both. The ranges the store has open.
fn split_twice_and_the_record_restored(lake: &Lake) -> Vec<String> {
    let before = now(&lake.record, &lake.dataset);
    let [low, high] = lake.halves();
    lake.split(&lake.dataset).unwrap();
    let mut open = lake.split(&low).unwrap();
    open.push(high);
    let mut record = client_of(&lake.record);
    let ranges = "DELETE FROM ownership_assignment WHERE parent IS NOT NULL";
    assert_eq!(record.execute(ranges, &[]).unwrap(), 3);
    assignment::seed(
        &mut record,
        &item(&lake.dataset),
        0,
        0,
        before.token.epoch as i64,
    )
    .unwrap();
    assert_eq!(
        names(&lake.record, &lake.dataset),
        std::slice::from_ref(&lake.dataset)
    );
    open
}

impl Lake {
    /// Group 0's seat taken again by its own writer.
    fn taken_again(&self) {
        let (zero, held) = (&self.zero, Some(&self.held));
        taken_over(zero, &self.record, (0, 2), "lake-0_a1", held);
    }
}

/// Two splits, one inside the other, and the record alone restored to before
/// both: one take makes the two, the outer first. Before, it made the outer
/// alone, and the inner one's ranges waited for another take.
#[test]
fn a_take_makes_a_split_and_the_split_inside_it() {
    let lake = lake("nested");
    let open = split_twice_and_the_record_restored(&lake);
    lake.taken_again();
    assert_eq!(names(&lake.record, &lake.dataset), open);
    lake.moved(&open[0]);
}

/// The same after an upgrade's seed, which gives each open range a row
/// beside the outermost's.
#[test]
fn a_take_after_a_seed_makes_a_split_and_the_split_inside_it() {
    let lake = lake("nestedseed");
    let open = split_twice_and_the_record_restored(&lake);
    let mut record = client_of(&lake.record);
    for head in lake.zero.seed_heads(2, 0, 1).unwrap() {
        if meridian_lake::range::dataset_of(&head.item) == lake.dataset {
            assignment::seed_head(&mut record, "lake", 0, &head).unwrap();
        }
    }
    assert_eq!(names(&lake.record, &lake.dataset).len(), 4, "seeded beside");
    lake.taken_again();
    assert_eq!(names(&lake.record, &lake.dataset), open);
}

/// The outer split made by a take whose record goes silent before the
/// inner: the inner one is owed, and a later write makes it.
#[test]
fn a_split_inside_one_made_is_owed_where_the_record_falls_silent_between() {
    let lake = lake("nestedsilent");
    let open = split_twice_and_the_record_restored(&lake);
    let silenced = Arc::new(|_: &str| Err("the record fell silent".into()));
    points::arm("lake.split.recorded", &lake.dataset, silenced);
    lake.taken_again();
    points::disarm("lake.split.recorded", &lake.dataset);
    assert_eq!(names(&lake.record, &lake.dataset), lake.halves());
    let by = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while names(&lake.record, &lake.dataset) != open {
        assert!(std::time::Instant::now() < by, "its split stays owed");
        std::thread::sleep(std::time::Duration::from_millis(200));
        lake.write("later");
    }
}

fn client_of(url: &str) -> postgres::Client {
    postgres::Client::connect(url, postgres::NoTls).unwrap()
}

/// A split whose change to the record landed, its answer lost and one of its
/// halves split on by then: not known, so owed; the next write finds the
/// range gone from the record and owes nothing more.
#[test]
fn a_split_not_known_to_be_in_the_record_is_owed_and_found_made() {
    let lake = lake("notknown");
    let (record, dataset, halves) = (lake.record.clone(), lake.dataset.clone(), lake.halves());
    let held = Arc::clone(&lake.held);
    let lost = meridian_changes::scratch::unanswered::once(
        &lake.record,
        "ownership_split_item",
        move |client| {
            let by = held.lock().unwrap().clone().expect("seated");
            for (parent, children) in [
                (dataset.clone(), halves.clone()),
                (
                    halves[0].clone(),
                    ["0000-3fff", "4000-7fff"].map(|half| format!("{dataset}/{half}")),
                ),
            ] {
                let read = now(&record, &parent);
                let of = Item {
                    store: "lake".into(),
                    item: parent,
                };
                let made = assignment::call(client, &of, &Change::Split { read, children }, &by);
                assert!(matches!(made, assignment::Set::Won(_)), "{made:?}");
            }
        },
    );
    let next = lake.one_more_of_group_0();
    wired(&next, lost.open(), &lake.held);
    let holder = "lake-0_b2";
    taken_over(&next, &lake.record, (0, 2), holder, Some(&lake.held));
    next.split_partition(&lake.dataset, "tests", "a test", 1_500)
        .expect("split in the store");
    let after = names(&lake.record, &lake.dataset);
    assert_eq!(after.len(), 3, "{after:?}");
    for key in ["first", "second"] {
        let rows = vec![trade(&lake.dataset, key, "BTC-USD", 20)];
        next.record(&lake.dataset, rows, 2_000).expect("written");
        assert_eq!(names(&lake.record, &lake.dataset), after, "{key}");
    }
}

/// The record silent on a split's change: the split stands and is owed in
/// time, and the record answering again, a write makes it there.
#[test]
fn a_split_on_a_frozen_record_is_owed_in_time() {
    let lake = lake("frozen");
    let frozen =
        meridian_changes::scratch::unanswered::Frozen::at(&lake.record, "ownership_split_item");
    let next = lake.one_more_of_group_0();
    wired(&next, frozen.open(), &lake.held);
    taken_over(&next, &lake.record, (0, 2), "lake-0_b3", Some(&lake.held));
    let (say, said) = std::sync::mpsc::channel();
    let (store, dataset) = (Arc::clone(&next), lake.dataset.clone());
    std::thread::spawn(move || {
        say.send(
            store
                .split_partition(&dataset, "tests", "a test", 1_500)
                .is_ok(),
        )
    });
    let split = said.recv_timeout(std::time::Duration::from_secs(8));
    assert_eq!(split, Ok(true), "held by a silent record");
    assert_eq!(names(&lake.record, &lake.dataset).len(), 1);
    frozen.answers();
    // Tried again a while after it was not known, by a write.
    let recorded = (0..100).any(|key| {
        let rows = vec![trade(&lake.dataset, &key.to_string(), "BTC-USD", 20)];
        next.record(&lake.dataset, rows, 2_000).expect("written");
        let made = names(&lake.record, &lake.dataset).len() == 2;
        if !made {
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        made
    });
    assert!(recorded, "owed still");
}

/// A split's children take their numbers up from their parent's: memory
/// reads its places again after one, or an answer from it would be marked
/// short of each child for good (the change-record spec's section 5, rule 5).
#[test]
fn an_answer_from_memory_after_a_split_is_marked_at_its_children() {
    let lake = lake("hot-split");
    let hot = meridian_lake::hot::HotStore::new(
        lake.zero.clone() as Arc<dyn Store>,
        meridian_lake::hot::Bounds::DEFAULT,
    );
    let of = [lake.dataset.clone()];
    let query = Query {
        datasets: of.to_vec(),
        subjects: vec!["INS-hot".into()],
        data_type: DataType::Trade,
        kinds: Vec::new(),
        interval_ns: 0,
        when: When::Latest { at_ns: 0 },
        as_of_ns: 0,
        published_as_of_ns: 0,
        latest_only: true,
    };
    let written = |key: &str, at: i64| {
        let row = trade(&lake.dataset, key, "INS-hot", at);
        hot.record(&lake.dataset, vec![row], at).unwrap();
        meridian_lake::hot::noted::begin();
        let (marked, _) = hot.heads_apart(&of);
        let rows = hot.read(&query).unwrap();
        let memory = meridian_lake::hot::noted::take().0;
        hot.load_wanted();
        (marked, rows.len(), memory)
    };
    written("h1", 1_600);
    assert!(written("h2", 1_601).2, "held");
    hot.split_partition(&lake.dataset, "tests", "a test", 1_700)
        .unwrap();
    written("h3", 1_800);
    let (marked, _, memory) = written("h4", 1_801);
    assert!(memory, "held again");
    assert_eq!(marked, lake.zero.heads_of(&of).unwrap());
    assert!(marked.len() > 1, "{marked:?}");
    lake.record.drop_now();
}

/// Two halves number on from one close, so a row of each can hold one
/// sequence: read together, by two subjects or by one both name.
struct Halves {
    lake: Lake,
    hot: Arc<meridian_lake::hot::HotStore>,
    /// A subject of the lower half and one of the upper.
    subjects: [String; 2],
}

/// What each of `Halves`' rows names after its own subject.
const BOTH: &str = "INS-in-both";

/// Memory's loader can hold the store, and the record's last clone, as the
/// test ends.
impl Drop for Halves {
    fn drop(&mut self) {
        self.lake.record.drop_now();
    }
}

impl Halves {
    fn new(tag: &str) -> Self {
        let lake = lake(tag);
        let hot = meridian_lake::hot::HotStore::new(
            lake.zero.clone() as Arc<dyn Store>,
            meridian_lake::hot::Bounds::DEFAULT,
        );
        let in_half = |upper: bool| {
            let of = |subject: &String| (meridian_lake::range::hash(subject) >= 0x8000) == upper;
            (0..).map(|n| format!("INS-{n}")).find(of).unwrap()
        };
        let subjects = [in_half(false), in_half(true)];
        let made = Self {
            lake,
            hot,
            subjects,
        };
        made.record("before", 0);
        (made.hot)
            .split_partition(&made.lake.dataset, "tests", "a test", 1_700)
            .unwrap();
        made
    }

    fn record(&self, key: &str, half: usize) {
        let mut row = trade(&self.lake.dataset, key, &self.subjects[half], 1_800);
        let both = meridian_domain::v1::SubjectRef {
            entity_id: BOTH.into(),
            ..Default::default()
        };
        row.meta_mut().subjects.push(both);
        (self.hot)
            .record(&self.lake.dataset, vec![row], 1_800)
            .unwrap();
    }

    /// The sequences of `low` and `high` as a read of `subjects` answers
    /// them, and whether memory did.
    fn read(&self, subjects: &[String]) -> ([Option<u64>; 2], bool) {
        let query = Query {
            datasets: vec![self.lake.dataset.clone()],
            subjects: subjects.to_vec(),
            data_type: DataType::Trade,
            kinds: Vec::new(),
            interval_ns: 0,
            when: When::Latest { at_ns: 0 },
            as_of_ns: 0,
            published_as_of_ns: 0,
            latest_only: true,
        };
        meridian_lake::hot::noted::begin();
        let rows = self.hot.read(&query).unwrap();
        let at = |key: &str| {
            let row = rows.iter().find(|row| row.meta().row_key == key);
            row.map(|row| row.meta().sequence)
        };
        let answered = ["low", "high"].map(at);
        (answered, meridian_lake::hot::noted::take().0)
    }
}

#[test]
fn two_halves_rows_of_one_sequence_are_both_read_from_memory() {
    let halves = Halves::new("hot-halves");
    halves.record("low", 0);
    halves.record("high", 1);
    let (kept, memory) = halves.read(&halves.subjects);
    assert!(!memory, "read from the record first");
    assert!(kept[0].is_some() && kept[0] == kept[1], "{kept:?}");
    halves.hot.load_wanted();
    assert_eq!(halves.read(&halves.subjects), (kept, true));
}

#[test]
fn a_row_committed_as_the_other_halfs_of_its_sequence_loads_is_kept_in_memory() {
    let halves = Halves::new("hot-halves-load");
    halves.record("low", 0);
    let of = [BOTH.to_string()];
    let mut held = postgres::Client::connect(&halves.lake.url, postgres::NoTls).unwrap();
    held.batch_execute("BEGIN; LOCK TABLE lake_closed_day IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let (kept, memory) = std::thread::scope(|scope| {
        let read = scope.spawn(|| halves.read(&of));
        // The read and the load it asks for: each has its snapshot, and
        // waits to read its rows' re-checks.
        let waiting = "SELECT 1 FROM pg_locks
                        WHERE NOT granted AND relation = 'lake_closed_day'::regclass";
        let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while held.query(waiting, &[]).unwrap().len() < 2 {
            assert!(std::time::Instant::now() < until, "the load never waited");
        }
        halves.record("high", 1);
        held.batch_execute("ROLLBACK").unwrap();
        read.join().unwrap()
    });
    assert!(
        !memory && kept[0].is_some() && kept[1].is_none(),
        "{kept:?}"
    );
    halves.hot.load_wanted();
    assert_eq!(halves.read(&of), ([kept[0]; 2], true));
}
