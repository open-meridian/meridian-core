//! B1 rows part 5e: a partition moved between writer groups through the
//! ownership record is opened by its new group's writer (M2 4.2 step 5,
//! and Crashes after step 4: the target, or the target group's next
//! writer, finishes step 5 from the record; 7.1's switch-learn window: the
//! refreshed map is the learn; DL 2026-12-20, ruling A). That writer learns
//! the item's token from the record's row and opens and serves under it;
//! the mover never opens at another group's partition.

use super::*;
use meridian_bor::partition_moves::{Asked, Ended};
use meridian_changes::assignment::{self, Assigned, Item};
use meridian_changes::groups::Groups;
use meridian_changes::moves::points;
use meridian_changes::seat::Seat;

/// Sessions on `record`, by its text.
fn opener(record: &str) -> Arc<meridian_bor::partition_moves::OpenRecord> {
    let record = record.to_string();
    Arc::new(move || {
        postgres::Client::connect(&record, postgres::NoTls).map_err(|failed| failed.to_string())
    })
}

/// Writer group `group`'s seat of two.
fn seat(group: u32) -> Seat {
    Seat {
        store: "bor".into(),
        writer_group: group,
        writer_groups: 2,
    }
}

/// Group 1's seat of two taken in `record` by its member, `bor-1`.
pub(super) fn group_ones_taken(record: &str) {
    meridian_changes::seat::take(&*opener(record), &seat(1), "bor-1", "group 1's member").unwrap();
}

/// `partition`, moved into another writer group, opened by that group's
/// writer from the record (M2 4.2 step 5; DL 2026-12-20, ruling A: the
/// mover never opens at another group's partition): that group's member's
/// stores over `urls`, each wired to `record` at its seat as held now, the
/// one at the database the record's row names opening it -- the handed-on
/// open. Its epoch.
pub(super) fn opened_by_its_writer(urls: &[&str], record: &str, partition: &str) -> u64 {
    let open = opener(record);
    let row = assignment::now(&mut open().unwrap(), &item(partition))
        .unwrap()
        .expect("the record holds the partition");
    let now = meridian_changes::seat::now(&mut open().unwrap(), &seat(row.writer_group)).unwrap();
    let held = assignment::Mover {
        holder: now.holder.expect("its seat taken"),
        seat: meridian_changes::token::Token {
            generation: now.generation,
            epoch: now.epoch,
        },
    };
    let stores: Vec<Arc<PostgresStore>> = urls
        .iter()
        .map(|url| {
            let store = Arc::new(
                PostgresStore::connect(url, 2)
                    .unwrap()
                    .with_groups(Groups::new(row.writer_group, 2).unwrap())
                    .with_partitions(8),
            );
            let held = held.clone();
            store.places_through_record(Arc::clone(&open), Arc::new(move || Some(held.clone())));
            store
        })
        .collect();
    for store in &stores {
        store.link_databases(&stores);
    }
    stores[row.database.expect("a database") as usize]
        .open_from_record(partition)
        .expect("opened by its writer")
        .expect("its writer's to open")
}

fn item(partition: &str) -> Item {
    Item {
        store: "bor".into(),
        item: partition.into(),
    }
}

/// `partition`'s row in `h`'s record.
pub(super) fn row_of(h: &TwoDatabases, partition: &str) -> Assigned {
    let mut client = postgres::Client::connect(&h.record, postgres::NoTls).unwrap();
    assignment::now(&mut client, &item(partition))
        .unwrap()
        .expect("the record holds a row of it")
}

/// `partition` moved to writer group `to` by `h`'s mover, through the
/// record: how it ended, and how many opens of it the mover reached.
fn moved_counting_opens(h: &TwoDatabases, partition: &str, to: u32) -> (Ended, usize) {
    let opens = Arc::new(AtomicU64::new(0));
    {
        let opens = Arc::clone(&opens);
        points::arm(
            "book.open.epoch",
            partition,
            Arc::new(move |_| {
                opens.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
        );
    }
    h.mover.begin(partition);
    let ended = h.mover.run(
        partition,
        to,
        &Asked {
            by_hand: true,
            moved_by: PERSON.into(),
            reason: "moved between writer groups".into(),
        },
    );
    points::disarm("book.open.epoch", partition);
    (ended.unwrap(), opens.load(Ordering::SeqCst) as usize)
}

/// The target's next write after a move between writer groups through
/// the record is accepted, never fenced, either way: into the mover's own
/// group, whose member the mover opens it at, and into the other group,
/// whose writer opens it. Before, the target's writer held its seat's
/// token alone, below the item's, which the switch minted: its next write
/// was refused as fenced ("this writer's epoch is no longer the
/// partition's"), and its member stepped down.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_targets_next_write_after_a_move_between_writer_groups_is_accepted_not_fenced() {
    let h = blocking(two_databases);
    let (into_zero, into_one) = (partition_of(1, 2), partition_of(0, 2));
    let zeros = accounts_in("ACC-5E-IN0", &into_zero, 1, &h.one.0, h.one.1.as_ref()).await;
    let ones = accounts_in("ACC-5E-IN1", &into_one, 1, &h.zero.0, h.zero.1.as_ref()).await;
    let (ended, _) = blocking(|| moved_counting_opens(&h, &into_zero, 0));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    let (ended, _) = blocking(|| moved_counting_opens(&h, &into_one, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    // Each written through its new group's member, then handed on from
    // the other's.
    write_once(&h.zero.0, &zeros[0], 1).await.unwrap();
    write_once(&h.one.0, &ones[0], 2).await.unwrap();
    write_once(&h.one.0, &zeros[0], 3).await.unwrap();
    write_once(&h.zero.0, &ones[0], 4).await.unwrap();
    assert!(!meridian_changes::fenced_seen(), "no writer fenced");
    blocking(move || drop(h));
}

/// The target group's writer serves a partition moved into its group: it
/// learns the item's token from the record's row and opens the head there
/// under it, served on its own store; the mover, group 0's, never opens at
/// group 1's partition. Before, the mover opened the target's head itself
/// and marked it served on its own store: the target's writer held
/// neither the token nor the open.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_target_group_serves_a_partition_moved_into_it_and_the_mover_never_opens_it() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 3);
    let accounts = accounts_in("ACC-5E-SERVE", &partition, 1, &h.zero.0, h.zero.1.as_ref()).await;
    write_once(&h.zero.0, &accounts[0], 1).await.unwrap();
    let (ended, opens) = blocking(|| moved_counting_opens(&h, &partition, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    assert_eq!(opens, 0, "the mover opened group 1's partition");
    write_once(&h.one.0, &accounts[0], 2).await.unwrap();
    blocking(|| {
        let row = row_of(&h, &partition);
        assert_eq!((row.writer_group, row.database), (1, Some(1)), "{row:?}");
        let tips = heads_of(&h.urls, &partition);
        assert!(!tips[1].let_go, "opened: {tips:?}");
        assert_eq!(tips[1].writer_group, Some(1), "{tips:?}");
        assert_eq!(
            tips[1].epoch, row.token.epoch,
            "under the item's token: {tips:?}"
        );
        assert!(tips[1].head > tips[0].head, "written on there: {tips:?}");
        assert_eq!(h.one.1.database(1).serves(&partition), Ok(()));
    });
    assert!(!meridian_changes::fenced_seen(), "no writer fenced");
    blocking(move || drop(h));
}

/// A move between writer groups stopped after the record's switch and
/// before the target's open (M2 4.2, Crashes, after step 4): the record
/// names the target, and the target group's next writer finishes step 5
/// from it -- its next write opens the partition and commits, with no
/// sweep. Before, the write was held until its hold ran out, the open
/// owed to the mover's sweep.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_stopped_after_its_switch_is_finished_by_the_target_groups_next_writer() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 4);
    let accounts = accounts_in("ACC-5E-CRASH", &partition, 1, &h.zero.0, h.zero.1.as_ref()).await;
    write_once(&h.zero.0, &accounts[0], 1).await.unwrap();
    points::arm(
        "book.switch.between",
        &partition,
        Arc::new(|_| Err("its mover stopped after the switch".into())),
    );
    let ended = blocking(|| {
        h.mover.begin(&partition);
        h.mover.run(&partition, 1, &Asked::default())
    });
    points::disarm("book.switch.between", &partition);
    assert!(matches!(ended, Ok(Ended::Moved(..))), "{ended:?}");
    let switched = blocking(|| row_of(&h, &partition));
    assert_eq!(
        (switched.writer_group, switched.moving_to),
        (1, None),
        "switched in the record: {switched:?}"
    );
    write_once(&h.one.0, &accounts[0], 2).await.unwrap();
    write_once(&h.zero.0, &accounts[0], 3).await.unwrap();
    blocking(|| {
        let tips = heads_of(&h.urls, &partition);
        assert!(!tips[1].let_go, "opened: {tips:?}");
        assert_eq!(tips[1].writer_group, Some(1), "{tips:?}");
        assert_eq!(tips[1].epoch, switched.token.epoch, "{tips:?}");
        assert!(tips[0].let_go, "its source stays let go: {tips:?}");
        assert_eq!(
            tips[1].head,
            tips[0].head + 2,
            "written there twice: {tips:?}"
        );
    });
    assert!(!meridian_changes::fenced_seen(), "no writer fenced");
    blocking(move || drop(h));
}

/// The handed-on open (M2 4.2 step 5; DL 2026-12-20, ruling A): the mover
/// hands a partition it switched to another writer group to that group's
/// member, which opens it from the record's row -- under the item's
/// token, served on its own store -- before any write of it arrives. A
/// read of it at that member, with no write since the move, is answered
/// from an open head its writer serves. Before, nothing handed the open on: the head stayed let go, a copy's,
/// until the target group's first write of the partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_of_a_partition_moved_into_a_group_is_served_before_any_write_of_it() {
    let h = blocking(two_databases_handing_opens);
    let partition = partition_of(0, 1);
    let accounts = accounts_in("ACC-5F-READ", &partition, 1, &h.zero.0, h.zero.1.as_ref()).await;
    write_once(&h.zero.0, &accounts[0], 1).await.unwrap();
    let written = blocking(|| {
        Store::journal(h.zero.1.as_ref(), &accounts[0])
            .unwrap()
            .len()
    });
    assert!(written > 0, "its account's entries, written at group 0");
    let ended = blocking(|| {
        h.mover.begin(&partition);
        h.mover.run(&partition, 1, &Asked::default())
    });
    assert!(matches!(ended, Ok(Ended::Moved(..))), "{ended:?}");
    // No write since the move: opened by group 1's writer, handed on.
    blocking(|| {
        let row = row_of(&h, &partition);
        assert_eq!((row.writer_group, row.database), (1, Some(1)), "{row:?}");
        let tips = heads_of(&h.urls, &partition);
        assert!(!tips[1].let_go, "opened before any write: {tips:?}");
        assert_eq!(tips[1].writer_group, Some(1), "{tips:?}");
        assert_eq!(
            tips[1].epoch, row.token.epoch,
            "under the item's token: {tips:?}"
        );
        assert!(tips[0].let_go, "its source stays let go: {tips:?}");
        assert_eq!(h.one.1.database(1).serves(&partition), Ok(()));
        // And read at group 1's member: its account's entries, as written.
        meridian_bus::read_after::begin_read();
        let read = Store::journal(h.one.1.as_ref(), &accounts[0])
            .unwrap()
            .len();
        assert_eq!(read, written, "read at its new group before any write");
    });
    // Its first write there commits on that open: never fenced, never
    // opened a second time.
    write_once(&h.one.0, &accounts[0], 2).await.unwrap();
    blocking(|| {
        let tips = heads_of(&h.urls, &partition);
        assert_eq!(
            tips[1].epoch,
            row_of(&h, &partition).token.epoch,
            "{tips:?}"
        );
        assert!(tips[1].head > tips[0].head, "written on there: {tips:?}");
    });
    assert!(!meridian_changes::fenced_seen(), "no writer fenced");
    blocking(move || drop(h));
}
