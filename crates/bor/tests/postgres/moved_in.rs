//! B1 rows part 5e: a partition moved between writer groups through the
//! ownership record is opened by its new group's writer (M2 4.2 step 5,
//! and Crashes after step 4: the target, or the target group's next
//! writer, finishes step 5 from the record; 7.1's switch-learn window: the
//! refreshed map is the learn; DL 2026-12-20, ruling A). That writer learns
//! the item's token from the record's row and opens and serves under it;
//! the mover never opens at another group's partition.

use super::*;
use meridian_bor::partition_moves::{Asked, Ended};
use meridian_bor::store::StoreError;
use meridian_changes::assignment::{self, Assigned, Item};
use meridian_changes::groups::Groups;
use meridian_changes::moves::points;
use meridian_changes::seat::Seat;
use meridian_changes::token::Token;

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

/// Writer group `group`'s seat taken in `record` by `holder`, as its member
/// hands it to its store: the token, and the items the take answered.
pub(super) fn take_of(record: &str, group: u32, holder: &str) -> meridian_changes::TookOver {
    let taken =
        meridian_changes::seat::take_items(&*opener(record), &seat(group), holder, "a next member")
            .unwrap();
    meridian_changes::TookOver {
        member: holder.into(),
        token: Some(taken.token),
        items: taken.items,
        ..meridian_changes::TookOver::unnamed("a next member")
    }
}

/// `partition`, moved into another writer group, opened by that group's
/// writer from the record (M2 4.2 step 5; DL 2026-12-20, ruling A: the
/// mover never opens at another group's partition): that group's member's
/// stores over `urls`, each wired to `record` at its seat as held now, the
/// one at the database the record's row names opening it -- the handed-on
/// open. Its epoch.
pub(super) fn opened_by_its_writer(urls: &[&str], record: &str, partition: &str) -> u64 {
    open_asked_of_its_writer(urls, record, partition)
        .1
        .expect("opened by its writer")
        .expect("its writer's to open")
}

/// [`opened_by_its_writer`]'s open, as it ended, and the store it was
/// asked of.
pub(super) fn open_asked_of_its_writer(
    urls: &[&str],
    record: &str,
    partition: &str,
) -> (Arc<PostgresStore>, meridian_bor::store::Result<Option<u64>>) {
    let row = record_row(record, partition);
    let stores = members_stores(urls, record, row.writer_group);
    let store = Arc::clone(&stores[row.database.expect("a database") as usize]);
    let opened = store.open_from_record(partition);
    (store, opened)
}

/// [`open_asked_of_its_writer`], in the order a member starts in: its take
/// `by` of its group's seat raised in each of its databases first (M2 4.1
/// step 2), and only then the open handed on to it.
pub(super) fn open_asked_once_raised(
    urls: &[&str],
    record: &str,
    partition: &str,
    by: &meridian_changes::TookOver,
) -> (Arc<PostgresStore>, meridian_bor::store::Result<Option<u64>>) {
    let row = record_row(record, partition);
    let stores = members_stores(urls, record, row.writer_group);
    meridian_bor::spread::Spread::new(stores.clone(), stores[0].groups())
        .take_over(by)
        .expect("its take raised");
    let store = Arc::clone(&stores[row.database.expect("a database") as usize]);
    let opened = store.open_from_record(partition);
    (store, opened)
}

fn record_row(record: &str, partition: &str) -> Assigned {
    assignment::now(&mut opener(record)().unwrap(), &item(partition))
        .unwrap()
        .expect("the record holds the partition")
}

/// Writer group `group`'s member's stores over `urls`, each wired to
/// `record` at the group's seat as held now.
pub(super) fn members_stores(urls: &[&str], record: &str, group: u32) -> Vec<Arc<PostgresStore>> {
    let open = opener(record);
    let now = meridian_changes::seat::now(&mut open().unwrap(), &seat(group)).unwrap();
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
                    .with_groups(Groups::new(group, 2).unwrap())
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
    stores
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

/// What a migrate seeds from each of `h`'s book databases, run again beside
/// its seated members, as every `helm upgrade` runs it
/// ([`seed::seed_database`]).
fn seeded_again(h: &TwoDatabases) {
    let mut record = postgres::Client::connect(&h.record, postgres::NoTls).unwrap();
    let databases = h.urls.len() as u32;
    for d in 0..databases {
        seed::seed_database(&mut record, h.one.1.database(d), 2, d, databases);
    }
}

/// PR CI 51223450425 (failover ha part 2, rebalance; the book's own line
/// there, "bor writer_group=0 from=25 seat_epoch=25", a seat at an epoch no
/// take minted; M2 3.2; DL 2026-12-22, the seat seed and a held seat): a
/// migrate's seed run beside the seated members leaves each seat as its
/// holder took it, though a partition moved between the groups stands
/// above their seats. The partition is moved away and back, and group 1's
/// writer learns the new token from the record and writes it, never
/// fenced. Before, the seed raised a held seat to the moved partition's
/// epoch under its holder -- here group 0's, the mover's -- and the move
/// away was refused: "item move refused: the mover's seat bor/0 is
/// bor-0@10 under generation 1 now, not bor-0@2 under generation 1 as
/// this move holds it".
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partition_moved_in_again_after_a_migrates_seed_is_written_by_its_seated_writer() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let accounts = accounts_in("ACC-SEED-IN", &partition, 1, &h.zero.0, h.zero.1.as_ref()).await;
    write_once(&h.zero.0, &accounts[0], 1).await.unwrap();
    let (ended, _) = blocking(|| moved_counting_opens(&h, &partition, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    write_once(&h.one.0, &accounts[0], 2).await.unwrap();
    let took = blocking(|| {
        let mut record = postgres::Client::connect(&h.record, postgres::NoTls).unwrap();
        meridian_changes::seat::now(&mut record, &seat(1)).unwrap()
    });
    let above = blocking(|| row_of(&h, &partition)).token.epoch;
    assert!(above > took.epoch, "the partition stands above the seat");
    blocking(|| seeded_again(&h));
    let (ended, _) = blocking(|| moved_counting_opens(&h, &partition, 0));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    write_once(&h.zero.0, &accounts[0], 3).await.unwrap();
    let (ended, _) = blocking(|| moved_counting_opens(&h, &partition, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    write_once(&h.one.0, &accounts[0], 4)
        .await
        .expect("group 1's writer writes the partition moved in again, after the seed");
    assert!(!meridian_changes::fenced_seen(), "no writer fenced");
    let after = blocking(|| {
        let mut record = postgres::Client::connect(&h.record, postgres::NoTls).unwrap();
        meridian_changes::seat::now(&mut record, &seat(1)).unwrap()
    });
    assert_eq!(
        (after.holder, after.generation, after.epoch),
        (took.holder, took.generation, took.epoch),
        "the seat is as its holder took it"
    );
    blocking(move || drop(h));
}

/// The mover's half of the same (M2 4.2: every compare-and-set of a move
/// reads the mover's seat as it took it): a partition moved into group 0
/// stands above group 0's seat; a migrate's seed runs; group 0's writer,
/// the mover, makes its next move, and its intent wins. Before, the seed
/// raised group 0's seat under its holder and the mover's every
/// compare-and-set was refused by name ("item move refused: the mover's
/// seat ..."): no move was made until the writer took its seat again.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_mover_makes_its_next_move_after_a_migrates_seed_ran_over_its_seat() {
    let h = blocking(two_databases);
    let partition = partition_of(1, 0);
    let accounts = accounts_in("ACC-SEED-MOVER", &partition, 1, &h.one.0, h.one.1.as_ref()).await;
    write_once(&h.one.0, &accounts[0], 1).await.unwrap();
    let (ended, _) = blocking(|| moved_counting_opens(&h, &partition, 0));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    write_once(&h.zero.0, &accounts[0], 2).await.unwrap();
    let took = blocking(|| {
        let mut record = postgres::Client::connect(&h.record, postgres::NoTls).unwrap();
        meridian_changes::seat::now(&mut record, &seat(0)).unwrap()
    });
    let above = blocking(|| row_of(&h, &partition)).token.epoch;
    assert!(
        above > took.epoch,
        "the partition stands above the mover's seat"
    );
    blocking(|| seeded_again(&h));
    let (ended, _) = blocking(|| moved_counting_opens(&h, &partition, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    write_once(&h.one.0, &accounts[0], 3).await.unwrap();
    assert!(!meridian_changes::fenced_seen(), "no writer fenced");
    blocking(move || drop(h));
}

/// PR CI 50963125803 (failover ha-2 and tolerant, scaled, reconfigure: "the
/// store's epoch is 34, another writer's"): a partition moved into group 1
/// is opened by its writer under the record's token for it, the item's own
/// (M2 2.3: a token per item; 4.2 step 5), above its seat's. Where that
/// partition is the one its look reads -- the first its group owns in its
/// database -- the look compares the head with the token this writer holds
/// for that item, as its commits do (3.3), and finds it its own: never
/// "another writer's", which steps its member down. Before, the look
/// compared it with the seat's epoch alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partition_moved_into_a_group_is_its_writers_own_at_the_look_never_another_writers() {
    use meridian_changes::timeline::Timeline;
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let accounts = accounts_in("ACC-CI1-LOOK", &partition, 1, &h.zero.0, h.zero.1.as_ref()).await;
    write_once(&h.zero.0, &accounts[0], 1).await.unwrap();
    let (ended, _) = blocking(|| moved_counting_opens(&h, &partition, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    // Written by group 1's member, which learns the item's token from the
    // record and opens it under that.
    write_once(&h.one.0, &accounts[0], 2).await.unwrap();
    let row = blocking(|| row_of(&h, &partition));
    let database = row.database.expect("the record names its database");
    let own = h.one.1.database(database).clone();
    let seat = Store::epoch(own.as_ref());
    assert!(
        row.token.epoch > seat,
        "the move's switch gave the item its own token, above the seat's: {row:?}, seat {seat}"
    );
    let looks = blocking(|| {
        [
            Store::follow_timeline(own.as_ref()).unwrap(),
            Store::follow_timeline(own.as_ref()).unwrap(),
        ]
    });
    assert!(
        !matches!(looks[0], Timeline::NotMine(_)) && looks[1] == Timeline::Same,
        "the head a move opened under the item's token is this writer's own at its look: {looks:?}"
    );
    assert_eq!(Store::epoch(own.as_ref()), seat, "no epoch raised");
    blocking(move || drop((own, h)));
}

/// M2 7.1 I1, the tail (PR CI 51017592445's review, finding 2): a commit
/// to a partition held above its writer's seat -- moved into its group
/// through the record, so under its move's token -- is told under the
/// epoch its entry says in the store, the head's as the commit read it:
/// carried out of the commit. Before, the commit's observer was told the
/// writer's seat's epoch, read again after the commit: below the entry's,
/// so a follower comparing the change with the store's dropped the
/// partition and read it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_commit_to_a_partition_held_above_its_writers_seat_is_told_under_its_entrys_epoch() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let accounts = accounts_in("ACC-CI2-TOLD", &partition, 1, &h.zero.0, h.zero.1.as_ref()).await;
    write_once(&h.zero.0, &accounts[0], 1).await.unwrap();
    let (ended, _) = blocking(|| moved_counting_opens(&h, &partition, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    let row = blocking(|| row_of(&h, &partition));
    let own = h
        .one
        .1
        .database(row.database.expect("the record names its database"))
        .clone();
    // Each commit's epoch as its store tells it, in place of the writer's
    // own observer.
    let told = Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));
    {
        let told = Arc::clone(&told);
        assert!(own.on_commit(Box::new(move |epoch, decided| {
            told.lock().unwrap().extend(decided.iter().map(|_| epoch));
        })));
    }
    write_once(&h.one.0, &accounts[0], 2).await.unwrap();
    let seat = Store::epoch(own.as_ref());
    assert!(
        row.token.epoch > seat,
        "held above its seat: {row:?}, seat {seat}"
    );
    let kept = blocking(|| {
        own.read_changes(&partition, 0, meridian_changes::PAGE_MOST)
            .expect("the partition's log is read")
    });
    let entry = kept.changes.last().expect("the entry committed").epoch;
    assert_eq!(entry, row.token.epoch, "the entry says the record's token");
    assert_eq!(
        told.lock().unwrap().as_slice(),
        [entry],
        "told under its entry's epoch (the seat's is {seat})"
    );
    blocking(move || drop((own, h)));
}

/// `h`'s record's item reads made to fail, or to answer again: what a
/// control database out of reach leaves a member reading an item's row.
fn item_reads_fail(h: &TwoDatabases, fail: bool) {
    let (from, to) = if fail {
        ("ownership_item_now", "ownership_item_now_away")
    } else {
        ("ownership_item_now_away", "ownership_item_now")
    };
    let mut admin = postgres::Client::connect(&h.record, postgres::NoTls).unwrap();
    admin
        .batch_execute(&format!("ALTER FUNCTION {from}(text, text) RENAME TO {to}"))
        .unwrap();
}

/// R4 F1 (M2 6.1: "commits and reads go on under the tokens members hold";
/// 4.1, a refusal per item; section 5 rule 8; T12): a partition moved into
/// group 1 and opened there by its writer's seat in another process, written
/// at group 1's member while the record's item rows cannot be read. The
/// token it holds for the partition is not learnt: that write alone is
/// refused, to be asked again, naming the control database and the
/// partition -- never fenced, so the member never steps down -- and once
/// the record answers it is written under the record's token. Before, the
/// read failed silently, the head decided, and the write was refused as
/// fenced.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partition_moved_into_a_group_written_while_the_record_does_not_answer_is_refused_by_name_never_fenced(
) {
    let h = blocking(two_databases);
    let partition = partition_of(0, 7);
    let accounts = accounts_in("ACC-R4-SILENT", &partition, 1, &h.zero.0, h.zero.1.as_ref()).await;
    write_once(&h.zero.0, &accounts[0], 1).await.unwrap();
    let (ended, _) = blocking(|| moved_counting_opens(&h, &partition, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    // Opened under the record's token by group 1's seat in another
    // process: this member holds its seat's token for it alone.
    let urls = [h.urls[0].to_string(), h.urls[1].to_string()];
    let record = h.record.to_string();
    blocking(|| opened_by_its_writer(&[&urls[0], &urls[1]], &record, &partition));
    blocking(|| h.one.1.database(1).read_owner(&partition)).unwrap();
    blocking(|| item_reads_fail(&h, true));
    let act = |key: &'static str| {
        let (one, account) = (h.one.1.clone(), accounts[0].clone());
        blocking(move || {
            let mut decided = false;
            let acted = Store::act(
                one.as_ref(),
                &account,
                "",
                key,
                key.as_bytes(),
                &mut |_, _| {
                    decided = true;
                    Err(StoreError::Invalid("decided".into()))
                },
            );
            (decided, acted.map(|_| ()))
        })
    };
    let (decided, acted) = act("r4-silent-1");
    assert!(!decided, "never decided while its token is not learnt");
    match &acted {
        Err(StoreError::Unavailable(words)) => assert!(
            words.contains("control database") && words.contains(partition.as_str()),
            "refused naming the control database and the partition: {words}"
        ),
        other => panic!("refused to be asked again, never fenced: {other:?}"),
    }
    assert!(!meridian_changes::fenced_seen(), "no writer fenced");
    blocking(|| item_reads_fail(&h, false));
    let (decided, _) = act("r4-silent-2");
    assert!(decided, "decided once the record answers");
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

// ---- A seat taken while its last holder opens from the record -------------
// (M2 3.3, 4.1 steps 2 and 4; DL 2026-12-20, rows 5f's stopped questions, A)

/// Another member of a writer group of `h`'s book, over its databases,
/// each store wired to its record at the seat this member holds once it
/// has taken it ([`Next::takes`]).
pub(super) struct Next {
    pub(super) spread: Arc<meridian_bor::spread::Spread>,
    group: u32,
    record: String,
    held: Arc<std::sync::Mutex<Option<assignment::Mover>>>,
}

pub(super) fn next_member(h: &TwoDatabases, group: u32) -> Next {
    let groups = Groups::new(group, 2).unwrap();
    let held: Arc<std::sync::Mutex<Option<assignment::Mover>>> = Default::default();
    let open = opener(&h.record);
    let stores: Vec<Arc<PostgresStore>> = h
        .urls
        .iter()
        .map(|url| {
            let store = Arc::new(
                PostgresStore::connect(url, 2)
                    .unwrap()
                    .with_groups(groups)
                    .with_partitions(8),
            );
            let held = Arc::clone(&held);
            store.places_through_record(
                Arc::clone(&open),
                Arc::new(move || held.lock().unwrap().clone()),
            );
            store
        })
        .collect();
    Next {
        spread: Arc::new(meridian_bor::spread::Spread::new(stores, groups)),
        group,
        record: h.record.to_string(),
        held,
    }
}

impl Next {
    /// Its group's seat taken in the record from whoever holds it, and
    /// its stores taken over by the take's answer, one raise in each
    /// database the record names (M2 4.1 steps 1-2): the takeover.
    pub(super) fn takes(&self) -> Result<meridian_changes::TookOver, String> {
        let holder = format!("bor-{}-next", self.group);
        let taken = meridian_changes::seat::take_items(
            &*opener(&self.record),
            &seat(self.group),
            &holder,
            "a test's next member",
        )
        .map_err(|not| format!("{not:?}"))?;
        let by = meridian_changes::TookOver {
            member: holder.clone(),
            token: Some(taken.token),
            items: taken.items,
            ..meridian_changes::TookOver::unnamed("a test's next member took its group's seat")
        };
        *self.held.lock().unwrap() = Some(assignment::Mover {
            holder,
            seat: taken.token,
        });
        Store::take_over(self.spread.as_ref(), &by).map_err(|failed| format!("{failed:?}"))?;
        Ok(by)
    }
}

/// The token `by`'s take answered for `partition`.
pub(super) fn token_in(by: &meridian_changes::TookOver, partition: &str) -> Token {
    by.items
        .iter()
        .find(|held| held.item == partition)
        .unwrap_or_else(|| panic!("the take answered no {partition}: {:?}", by.items))
        .assigned
        .token
}

/// `opened` as an epoch, where it opened.
pub(super) fn epoch_opened(opened: &Result<Option<u64>, StoreError>) -> Option<u64> {
    opened.as_ref().ok().copied().flatten()
}

/// A writer deposed between its seat's read and its open from the record.
struct Deposed {
    account: String,
    /// The partition's row in the record before the seat was taken.
    before: Assigned,
    /// The next member's takeover, and the member.
    by: meridian_changes::TookOver,
    next: Arc<Next>,
    /// What the deposed writer's open from the record answered.
    opened: Result<Option<u64>, StoreError>,
}

/// `partition` of group 0's, written, moved to group 1 through the record
/// and not opened; then group 1's member opens it from the record, and
/// where its open has read its seat and chosen its token
/// (`book.open.epoch`), another member of group 1 takes the group's seat
/// and its stores over. The open goes on after the takeover.
async fn deposed_at_its_open(h: &TwoDatabases, partition: &str, tag: &str) -> Deposed {
    let accounts = accounts_in(tag, partition, 1, &h.zero.0, h.zero.1.as_ref()).await;
    write_once(&h.zero.0, &accounts[0], 1).await.unwrap();
    blocking(|| {
        let (ended, opens) = moved_counting_opens(h, partition, 1);
        assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
        assert_eq!(opens, 0, "the mover opened group 1's partition");
        let before = row_of(h, partition);
        let next = Arc::new(next_member(h, 1));
        type Took = Arc<std::sync::Mutex<Option<Result<meridian_changes::TookOver, String>>>>;
        let took: Took = Default::default();
        points::arm("book.open.epoch", partition, {
            let (next, took) = (Arc::clone(&next), Arc::clone(&took));
            Arc::new(move |_| {
                *took.lock().unwrap() = Some(next.takes());
                Ok(())
            })
        });
        let opened = h.one.1.database(1).open_from_record(partition);
        points::disarm("book.open.epoch", partition);
        let by = took
            .lock()
            .unwrap()
            .take()
            .expect("the open was reached")
            .expect("group 1's seat taken by its next member");
        Deposed {
            account: accounts[0].clone(),
            before,
            by,
            next,
            opened,
        }
    })
}

/// R1 (M2 3.3, lower; 4.1 steps 2 and 4): a writer whose group's seat is
/// taken between its read of the seat and its open of a partition moved
/// into its group is refused at the head as fenced -- its token and the
/// head's both said -- and the head stays let go, at the token the take
/// answered for it. Before, the take's raise passed over a head let go:
/// it stayed at the token before the take, and the deposed writer opened
/// it there after its successor's raise.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_writer_deposed_between_its_seats_read_and_its_open_from_the_record_is_fenced_at_the_head(
) {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let d = deposed_at_its_open(&h, &partition, "ACC-5H-R1").await;
    let taken = token_in(&d.by, &partition);
    assert!(taken > d.before.token, "{taken:?} {:?}", d.before);
    match &d.opened {
        Err(StoreError::Fenced(fenced)) => assert_eq!(
            (fenced.mine, fenced.head),
            (d.before.token, taken),
            "its own token, and the head's, which the take raised"
        ),
        other => panic!("the deposed writer's open was not refused as fenced: {other:?}"),
    }
    blocking(|| {
        let tips = heads_of(&h.urls, &partition);
        assert_eq!(
            (tips[1].let_go, tips[1].epoch),
            (true, taken.epoch),
            "let go still, at the token the take answered: {tips:?}"
        );
    });
    blocking(move || drop((d, h)));
}

/// R2: after R1, the deposed writer's next write of the partition is
/// refused, and nothing is written. Before, it had opened the head at its
/// own token after its successor's raise, and its write committed there.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_writer_deposed_at_its_open_from_the_record_writes_nothing_after() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let d = deposed_at_its_open(&h, &partition, "ACC-5H-R2").await;
    let taken = token_in(&d.by, &partition);
    blocking(|| {
        let held = heads_of(&h.urls, &partition)[1].held;
        let written = seats::act_once(h.one.1.as_ref(), &d.account);
        assert!(
            written.is_err(),
            "the deposed writer committed after its group's seat was taken"
        );
        let tips = heads_of(&h.urls, &partition);
        assert_eq!(
            (tips[1].held, tips[1].let_go, tips[1].epoch),
            (held, true, taken.epoch),
            "nothing written, and the head as the take left it: {tips:?}"
        );
    });
    blocking(move || drop((d, h)));
}

/// R3: after R1, the next writer opens the partition from the record at
/// the token its take answered, serves it and writes it. Before, the
/// deposed writer had opened the head below that token, and the next
/// writer's open found a head it could neither open nor take for its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_next_writer_opens_from_the_record_what_the_writer_it_deposed_could_not() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let d = deposed_at_its_open(&h, &partition, "ACC-5H-R3").await;
    let taken = token_in(&d.by, &partition);
    blocking(|| {
        let next = d.next.spread.database(1);
        let opened = next.open_from_record(&partition);
        assert_eq!(
            epoch_opened(&opened),
            Some(taken.epoch),
            "opened by the next writer under its take's token: {opened:?}"
        );
        let tips = heads_of(&h.urls, &partition);
        assert_eq!(
            (tips[1].let_go, tips[1].writer_group, tips[1].epoch),
            (false, Some(1), taken.epoch),
            "{tips:?}"
        );
        assert_eq!(next.serves(&partition), Ok(()));
        seats::act_once(d.next.spread.as_ref(), &d.account).expect("written by the next writer");
    });
    blocking(move || drop((d, h)));
}

/// Guard, the other order: the writer opens from the record and commits,
/// and then its group's seat is taken. The take's raise lifts the open
/// head to the token it answered; the next writer reads the last commit of
/// the writer it deposed; that writer's next commit is refused as fenced.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_seat_taken_after_its_holder_opened_from_the_record_raises_the_open_head_and_reads_its_last_commit(
) {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let accounts = accounts_in("ACC-5H-G1", &partition, 1, &h.zero.0, h.zero.1.as_ref()).await;
    write_once(&h.zero.0, &accounts[0], 1).await.unwrap();
    blocking(|| {
        let (ended, _) = moved_counting_opens(&h, &partition, 1);
        assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
        let before = row_of(&h, &partition);
        let opened = h.one.1.database(1).open_from_record(&partition);
        assert_eq!(
            epoch_opened(&opened),
            Some(before.token.epoch),
            "{opened:?}"
        );
        seats::act_once(h.one.1.as_ref(), &accounts[0]).expect("its last commit");
        meridian_bus::read_after::begin_read();
        let written = Store::journal(h.one.1.as_ref(), &accounts[0])
            .unwrap()
            .len();
        let next = next_member(&h, 1);
        let by = next
            .takes()
            .expect("group 1's seat taken by its next member");
        let taken = token_in(&by, &partition);
        assert!(taken > before.token, "{taken:?} {before:?}");
        let tips = heads_of(&h.urls, &partition);
        assert_eq!(
            (tips[1].let_go, tips[1].epoch),
            (false, taken.epoch),
            "open, raised to the token the take answered: {tips:?}"
        );
        meridian_bus::read_after::begin_read();
        let read = Store::journal(next.spread.as_ref(), &accounts[0])
            .unwrap()
            .len();
        assert_eq!(read, written, "the deposed writer's last commit, read");
        let refused = seats::act_once(h.one.1.as_ref(), &accounts[0])
            .expect_err("the deposed writer's next commit");
        assert!(matches!(refused, StoreError::Fenced(_)), "{refused}");
        drop(next);
    });
    blocking(move || drop(h));
}

/// A partition of group 1's, written in database 1, moved to group 0 --
/// the mover's own, which opens it -- with group 0's seat taken through
/// the record by another member where the move's open in database 0 has
/// chosen its token (`book.open.epoch`): the epoch the take answered, the
/// partition's head and the control partition's epoch in database 0 after
/// both, the member that took the seat, and the partition.
pub(super) async fn a_move_into_the_first_group_with_its_seat_taken_at_the_open(
    h: &TwoDatabases,
) -> (u64, meridian_bor::postgres::Tip, u64, Arc<Next>, String) {
    let partition = (0..8)
        .map(meridian_bor::store::partition_named)
        .find(|p| meridian_changes::groups::owner(p, 2) == 1)
        .unwrap();
    let accounts = accounts_in("ACC-ORDER", &partition, 1, &h.one.0, h.one.1.as_ref()).await;
    write_once(&h.one.0, &accounts[0], 1).await.unwrap();
    blocking(|| {
        let next = Arc::new(next_member(h, 0));
        type Took = Arc<std::sync::Mutex<Option<Result<meridian_changes::TookOver, String>>>>;
        let took: Took = Default::default();
        points::arm("book.open.epoch", &partition, {
            let (next, took) = (Arc::clone(&next), Arc::clone(&took));
            Arc::new(move |_| {
                *took.lock().unwrap() = Some(next.takes());
                Ok(())
            })
        });
        assert!(h.mover.begin(&partition));
        let ended = h.mover.run(&partition, 0, &Asked::default());
        points::disarm("book.open.epoch", &partition);
        assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
        let by = took
            .lock()
            .unwrap()
            .take()
            .expect("the open was reached")
            .expect("group 0's seat taken by its next member");
        let control: i64 = postgres::Client::connect(&h.urls[0], postgres::NoTls)
            .unwrap()
            .query_one(
                "SELECT epoch FROM book_partition_head WHERE partition = 'control'",
                &[],
            )
            .unwrap()
            .get(0);
        let tip = heads_of(&h.urls, &partition).swap_remove(0);
        let took = by.token.expect("a take through the record").epoch;
        (took, tip, control as u64, next, partition.clone())
    })
}

// ---- The carrier of the handed-on open ------------------------------------
// (DL 2026-12-20, rows 5f's stopped questions, B)

/// B, condition 4 (M2 4.1 step 4): a writer refused as fenced at its open
/// from the record drops the token it learnt for the item there, and its
/// database, and its member is told to step down. Before, it kept the
/// token it had learnt from a row read before its seat was taken, and
/// nothing told its member.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_writer_fenced_at_its_open_from_the_record_drops_the_token_it_learnt_and_steps_down() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 0);
    let d = deposed_at_its_open(&h, &partition, "ACC-5H-B4").await;
    assert!(
        matches!(d.opened, Err(StoreError::Fenced(_))),
        "refused as fenced: {:?}",
        d.opened
    );
    assert_eq!(
        h.one.1.database(1).placed_in(&partition),
        None,
        "the token it learnt, and its database, dropped"
    );
    assert!(meridian_changes::fenced_seen(), "its member steps down");
    blocking(move || drop((d, h)));
}

/// `partition`'s open handed by group 0's member of `h` to group 1's, as
/// the mover hands it on, naming writer group `named`: what it answered.
fn open_handed_to_group_one(
    h: &TwoDatabases,
    partition: &str,
    named: u32,
) -> meridian_bus::HandlerReply {
    use meridian_bor::partition_moves::MOVE_PARTITION;
    let bus = &h.zero.0;
    let now = bus.clock().now_ns();
    let envelope = Envelope {
        meta: Some(meridian_bus::MessageMeta {
            topic: MOVE_PARTITION.into(),
            publisher_instance_id: bus.instance_id().to_string(),
            message_id: format!("partition-open:{partition}:{named}:{now}"),
            published_at_ns: now,
            deadline_ns: bus.deadline_from(now),
            ..Default::default()
        }),
        payload_type: "meridian.v1.MoveBookPartitionRequest".into(),
        payload: MoveBookPartitionRequest {
            partition: partition.to_string(),
            target_group: named,
            ..Default::default()
        }
        .encode_to_vec(),
    };
    bus.hand_to_owner(1, MOVE_PARTITION, envelope)
}

/// B, condition 3: an open handed to a member naming another writer group
/// than its own is refused, nothing opened and nothing handed on; the same
/// hand-on naming its own group opens the partition. Before, the member
/// opened whatever partition was handed to it, whichever group the
/// request named.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_open_handed_on_naming_another_writer_group_is_refused_and_opens_nothing() {
    let h = blocking(two_databases);
    meridian_bor::partition_moves::serve_opens(
        &h.one.0,
        (0..h.urls.len() as u32)
            .map(|d| h.one.1.database(d).clone())
            .collect(),
    );
    let partition = partition_of(0, 0);
    let accounts = accounts_in("ACC-5H-B3", &partition, 1, &h.zero.0, h.zero.1.as_ref()).await;
    write_once(&h.zero.0, &accounts[0], 1).await.unwrap();
    blocking(|| {
        let (ended, opens) = moved_counting_opens(&h, &partition, 1);
        assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
        assert_eq!(opens, 0, "the mover opened group 1's partition");
        let handed = h.broker.handed.load(Ordering::SeqCst);
        let refused = open_handed_to_group_one(&h, &partition, 0);
        assert!(
            refused.is_err(),
            "handed to group 1's member to open for group 0, and answered: {refused:?}"
        );
        let tips = heads_of(&h.urls, &partition);
        assert!(tips[1].let_go, "nothing opened: {tips:?}");
        assert_eq!(
            h.broker.handed.load(Ordering::SeqCst),
            handed + 1,
            "nothing handed on from there"
        );
        open_handed_to_group_one(&h, &partition, 1).expect("handed to group 1 for group 1");
        let tips = heads_of(&h.urls, &partition);
        assert!(!tips[1].let_go, "opened by its writer: {tips:?}");
    });
    blocking(move || drop(h));
}

/// B, condition 2: a deployment admin's move of a partition asked of a
/// member that does not run the moves -- one that serves the handed-on
/// open on the same topic -- is the control group's: handed on to it once,
/// run by its mover, and never taken as an open. The mover's own hand-on
/// of the open to the target group follows it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partitions_move_asked_of_a_member_that_does_not_run_the_moves_is_run_by_the_control_group_handed_on_once(
) {
    use meridian_bor::partition_moves::{serve, MOVE_PARTITION};
    let TwoDatabases {
        zero,
        one,
        mover,
        broker,
        urls,
        record,
    } = blocking(two_databases_handing_opens);
    let mover = Arc::new(mover);
    let store: Arc<dyn Store> = zero.1.clone();
    serve(&zero.0, &store, &mover);
    let partition = partition_of(0, 0);
    let accounts = accounts_in("ACC-5H-B2", &partition, 1, &zero.0, zero.1.as_ref()).await;
    write_once(&zero.0, &accounts[0], 1).await.unwrap();
    HANDED_IN_ORDER.lock().unwrap().clear();
    let asked = send(
        &one.0,
        MOVE_PARTITION,
        &MoveBookPartitionRequest {
            partition: partition.clone(),
            target_group: 1,
            reason: "asked of group 1's member".into(),
        },
        Some(PERSON),
    )
    .await;
    assert!(asked.is_ok(), "run by the control group: {asked:?}");
    // The move runs on the control group's own thread: until the record
    // names group 1 and its writer has opened the head, twenty seconds.
    let moved = blocking(|| {
        let began = std::time::Instant::now();
        loop {
            let row = assignment::now(
                &mut postgres::Client::connect(&record, postgres::NoTls).unwrap(),
                &item(&partition),
            )
            .unwrap()
            .expect("the record holds a row of it");
            let there = (row.writer_group, row.moving_to) == (1, None)
                && !heads_of(&urls, &partition)[1].let_go;
            if there || began.elapsed() > std::time::Duration::from_secs(20) {
                return there;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    });
    assert!(moved, "moved to group 1 by the control group's mover");
    let handed = handed_by_message(MOVE_PARTITION);
    let (opens, asks): (Vec<_>, Vec<_>) = handed
        .iter()
        .partition(|(message, _)| message.starts_with("partition-open:"));
    assert_eq!(
        asks.iter()
            .map(|(_, way)| way.as_slice())
            .collect::<Vec<_>>(),
        [&[0][..]],
        "the request, handed on once, to the control group: {handed:?}"
    );
    assert_eq!(
        opens
            .iter()
            .map(|(_, way)| way.as_slice())
            .collect::<Vec<_>>(),
        [&[1][..]],
        "the open, handed on by the mover to group 1 once: {handed:?}"
    );
    blocking(move || drop((mover, store, zero, one, broker, urls, record)));
}

/// M2 4.5 ("An account that has left is answered 'not the owner', naming
/// the partition its close entry names. The caller re-routes once"; "the
/// record is read on a member's cache miss only, never per act"), and the
/// routing spec's 5.3 ("the account has left its partition"): an account
/// moved out of a partition of writer group 0's, whose partition then
/// moved into group 1's database -- which holds the partition's journal,
/// the account's close in it, and no row of the account -- is answered by
/// group 1's writer from that close: not the owner, naming group 0 and the
/// partition the close names, while the record's account rows are held.
/// Before, the partition's batch answered moved to no partition, and the
/// writer read the record for an act its view had placed: not answered
/// while the record was held.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_that_left_its_partition_is_answered_from_its_close_naming_where_it_went() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 5), partition_of(0, 6));
    assert_ne!(from, to);
    let accounts = accounts_in("ACC-LEFT", &from, 2, &h.zero.0, h.zero.1.as_ref()).await;
    let (stays, left) = (accounts[0].clone(), accounts[1].clone());
    super::placing::moved_by_request(&h, 0, &left, &to)
        .await
        .expect("moved within group 0");
    let (ended, _) = blocking(|| moved_counting_opens(&h, &from, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    // Opened at group 1's database by its writer's next write there.
    write_once(&h.one.0, &stays, 1).await.unwrap();
    let url = h.urls[1].to_string();
    let (row, closes) = blocking(|| {
        let mut db = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        let row: Option<String> = db
            .query_opt(
                "SELECT partition FROM book_account WHERE account_id = $1",
                &[&left],
            )
            .unwrap()
            .map(|row| row.get(0));
        let closes: i64 = db
            .query_one(
                "SELECT count(*) FROM book_entry
                  WHERE account_id = $1 AND partition = $2 AND kind = $3",
                &[&left, &from, &meridian_bor::journal::ACCOUNT_MOVED],
            )
            .unwrap()
            .get(0);
        (row, closes)
    });
    assert_eq!(
        (row, closes),
        (None, 1),
        "group 1's database holds the account's close in {from} and no row of it"
    );
    // Group 1's member last found it in the partition it left.
    h.one.1.database(1).learn_placement(&left, &from);
    let record = h.record.to_string();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (locked, is_locked) = std::sync::mpsc::channel::<()>();
    let locker = std::thread::spawn(move || {
        let mut admin = postgres::Client::connect(&record, postgres::NoTls).unwrap();
        admin
            .batch_execute("BEGIN; LOCK TABLE ownership_account IN ACCESS EXCLUSIVE MODE")
            .unwrap();
        let _ = locked.send(());
        let _ = released.recv();
        let _ = admin.batch_execute("ROLLBACK");
    });
    is_locked.recv().expect("the record's account rows held");
    let (said, heard) = std::sync::mpsc::channel();
    {
        let (one, left) = (h.one.1.clone(), left.clone());
        std::thread::spawn(move || {
            let mut decided = false;
            let acted = Store::act(one.as_ref(), &left, "", "left-1", b"left-1", &mut |_, _| {
                decided = true;
                Err(StoreError::Invalid("decided".into()))
            });
            let _ = said.send((decided, acted.map(|_| ())));
        });
    }
    let answered = heard.recv_timeout(std::time::Duration::from_secs(5));
    drop(release);
    locker.join().expect("the lock let go");
    let (decided, acted) = answered.expect("answered while the record's account rows were held");
    assert!(!decided, "never decided at group 1");
    match acted {
        Err(StoreError::NotOwned { group, partition }) => assert_eq!(
            (group, partition.as_str()),
            (0, to.as_str()),
            "not the owner, naming the partition its close names"
        ),
        other => panic!("answered not the owner: {other:?}"),
    }
    blocking(move || drop(h));
}

/// R4 F2 (M2 4.2 step 5: a request that reaches the target before its head
/// is open is held there until it opens; 4.5, "which wins: the record's
/// row"; the routing spec's 5.3: the record names it owner and its head is
/// not open yet, held): an account moved out of a partition of group 0's,
/// the partition then moved into group 1's database, and the account moved
/// back -- closed where it went, switched in the record to the partition
/// it first left, and not opened there yet. Acted on at group 1, by the
/// record's word read on its member's miss, it meets its first close in
/// that partition, older than the record's switch: the record is read once
/// and holds it there, so the act is held for its open, never decided and
/// never sent back where that close named; once opened, it is served at
/// group 1. Before, the old close answered "not the owner", naming group
/// 0 and the partition it had left, over the record's word.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_moved_back_and_not_opened_yet_is_held_for_its_open_never_sent_where_an_older_close_names(
) {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 5), partition_of(0, 6));
    assert_ne!(from, to);
    let accounts = accounts_in("ACC-BACK", &from, 2, &h.zero.0, h.zero.1.as_ref()).await;
    let (stays, back) = (accounts[0].clone(), accounts[1].clone());
    super::placing::moved_by_request(&h, 0, &back, &to)
        .await
        .expect("moved within group 0");
    let (ended, _) = blocking(|| moved_counting_opens(&h, &from, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    // Opened at group 1's database by its writer's next write there.
    write_once(&h.one.0, &stays, 1).await.unwrap();
    points::arm(
        "book.account.switched",
        &back,
        Arc::new(|_| Err("its member stopped after the switch".into())),
    );
    let stopped = super::placing::moved_by_request(&h, 0, &back, &from).await;
    points::disarm("book.account.switched", &back);
    assert!(stopped.is_err(), "stopped after its switch: {stopped:?}");
    assert_eq!(
        blocking(|| super::placing::held_in(&h, &back)).as_deref(),
        Some(from.as_str()),
        "the record names the partition it moved back to"
    );
    let act = |key: &str| {
        blocking(|| {
            let mut decided = false;
            let acted = Store::act(
                h.one.1.as_ref(),
                &back,
                "",
                key,
                key.as_bytes(),
                &mut |_, _| {
                    decided = true;
                    Err(StoreError::Invalid("decided".into()))
                },
            );
            (decided, acted.map(|_| ()))
        })
    };
    let (decided, acted) = act("back-1");
    assert!(!decided, "never decided before its open");
    match &acted {
        Err(StoreError::Held(words)) | Err(StoreError::Unavailable(words)) => assert!(
            words.contains(back.as_str()),
            "held for its open, naming the account: {words}"
        ),
        other => panic!("held for its open, never sent where its older close names: {other:?}"),
    }
    assert!(
        blocking(|| super::placing::swept_until_opened(&h, &back, &from)),
        "opened in {from}"
    );
    let (decided, acted) = act("back-2");
    assert!(decided, "served at group 1 once opened: {acted:?}");
    blocking(move || drop(h));
}

/// How many rows database `d` of `h` holds of `account` in each table the
/// book projects it into.
fn projected(h: &TwoDatabases, d: usize, account: &str) -> Vec<(&'static str, i64)> {
    let mut client = postgres::Client::connect(&h.urls[d], postgres::NoTls).unwrap();
    [
        "book_position",
        "book_lot",
        "book_figures",
        "book_attributes",
    ]
    .into_iter()
    .map(|table| {
        let count = client
            .query_one(
                &format!("SELECT count(*) FROM {table} WHERE account_id = $1"),
                &[&account],
            )
            .unwrap()
            .get(0);
        (table, count)
    })
    .collect()
}

/// R4 F7 (M2 4.2 step 3: the open is made over the account's copied data):
/// two accounts closed in a partition of group 0's toward partitions of
/// group 1's, their moves stopped there, and the partition they left then
/// moved into group 1's database. The open picks the database it copies
/// from by where that partition is now, which holds no row of either
/// account. Each open is refused, to be asked again, naming the partition
/// -- never made without what the account held -- and once the partition
/// is back in the database the closes were made in, each is opened with
/// all of it. One goes to the book's first partition, where an account no
/// row is held of is taken to be: before, it was opened there without its
/// projections. The other goes to another partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_open_whose_named_source_holds_no_row_of_its_account_is_refused_by_name_never_made_without_its_data(
) {
    let h = blocking(two_databases);
    let from = partition_of(0, 3);
    let targets = [
        meridian_bor::store::FIRST_PARTITION.to_string(),
        partition_of(1, 3),
    ];
    let theirs = accounts_in("ACC-SOURCE", &from, 3, &h.zero.0, h.zero.1.as_ref()).await;
    let mut moving = Vec::new();
    for (account, to) in theirs[1..].iter().zip(&targets) {
        write_once(&h.zero.0, account, 1).await.unwrap();
        let held = blocking(|| projected(&h, 0, account));
        super::placing::stopped_after_its_close(&h, 0, account, &from, to).await;
        moving.push((account, to, held));
    }
    let (ended, _) = blocking(|| moved_counting_opens(&h, &from, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    // Opened at group 1's database by its writer's next write there.
    write_once(&h.one.0, &theirs[0], 1).await.unwrap();
    for (account, to, held) in &moving {
        let opened = super::placing::moved_by_request(&h, 1, account, to).await;
        if opened.is_ok() {
            assert_eq!(
                &blocking(|| projected(&h, 1, account)),
                held,
                "{account} opened in {to} without what it held"
            );
        }
        let refused = opened.expect_err("refused while its source holds no row of it");
        assert!(
            refused.contains(from.as_str()) && refused.contains("holds no row"),
            "refused naming its source: {refused}"
        );
    }
    let (ended, _) = blocking(|| moved_counting_opens(&h, &from, 0));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    for (account, to, held) in &moving {
        assert!(
            blocking(|| super::placing::swept_until_opened(&h, account, to)),
            "{account} opened in {to} once its source is back"
        );
        assert_eq!(
            &blocking(|| projected(&h, 1, account)),
            held,
            "{account} opened in {to} with what it held"
        );
    }
    blocking(move || drop(h));
}

// ---- Rows PR 1, review R5: where a member writes a partition that moved ---

/// The mover's sweep of `h` over each partition, which moves home one
/// written in another database than its group's (M2 2.5): what ended.
fn swept(h: &TwoDatabases) -> Vec<Ended> {
    meridian_bor::partition_moves::rebalance(&h.zero.0, h.zero.1.as_ref(), &h.mover)
}

/// R5 F3 (M2 4.2, Crashes after step 4: the target group's writer finishes
/// step 5 from the record; 2.3): a partition of group 1's the record
/// placed in database 0 -- the count of databases raised -- moved home to
/// database 1 by group 0's mover, its group unchanged, and its open not
/// handed on. Group 1's next write of it finds its head let go in
/// database 0 and the record naming database 1, and is written there: it
/// opens the partition from the record. Before, it was held at database
/// 0's head to its deadline, and every write after it, until a sweep
/// handed the open on. While the record does not answer, the write is
/// refused naming it and nothing the member holds changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partition_moved_home_within_its_group_is_written_where_the_record_names_it_with_no_open_handed_on(
) {
    let partition = partition_of(1, 0);
    let h = blocking({
        let placed = [(partition.clone(), 0)];
        move || databases_placing(2, None, &placed)
    });
    assert_eq!(h.one.1.of(&partition), 0, "placed in database 0");
    let account = accounts_in("ACC-R5-HOME", &partition, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    let ended = blocking(|| swept(&h));
    assert!(
        matches!(&ended[..], [Ended::Moved(moved)]
            if moved.partition == partition && (moved.from_group, moved.to_group) == (1, 1)),
        "moved home, its group unchanged: {ended:?}"
    );
    blocking(|| {
        let row = row_of(&h, &partition);
        assert_eq!(
            (row.writer_group, row.database, row.moving_to),
            (1, Some(1), None),
            "switched in the record: {row:?}"
        );
        let tips = heads_of(&h.urls, &partition);
        assert!(tips.iter().all(|tip| tip.let_go), "not opened: {tips:?}");
    });
    let within = std::time::Duration::from_secs(5);
    // The record silent: refused naming the control database, and where the
    // member holds the partition to be is kept.
    blocking(|| item_reads_fail(&h, true));
    let refused = write_within(&h.one.0, &account, "the record silent", within)
        .await
        .expect_err("never written where a silent record was not read");
    assert!(refused.contains("control database"), "{refused}");
    assert_eq!(h.one.1.of(&partition), 0, "a silent record moves nothing");
    blocking(|| item_reads_fail(&h, false));
    let started = std::time::Instant::now();
    let written = write_within(&h.one.0, &account, "after its move home", within).await;
    assert!(
        written.is_ok(),
        "written in database 1, not refused after {:?}: {written:?}",
        started.elapsed()
    );
    blocking(|| {
        let tips = heads_of(&h.urls, &partition);
        assert!(tips[0].let_go, "its source stays let go: {tips:?}");
        assert!(!tips[1].let_go, "opened at home: {tips:?}");
        assert_eq!(tips[1].head, tips[0].head + 1, "written there once");
        for d in 0..2 {
            let held = h.one.1.database(d).placed_in(&partition);
            assert_eq!(held, Some(1), "learnt by database {d}'s store");
        }
    });
    assert!(!meridian_changes::fenced_seen(), "no writer fenced");
    blocking(move || drop(h));
}

/// R5 F4 (M2 4.2, between steps 2 and 4: an account closed and not
/// switched has no writer, and its writes are held; 4.5, "which wins: the
/// record's row"): a partition of group 1's moved to group 0, then an
/// account of group 1's closed toward it, its member stopped before the
/// switch. A write asked of group 1 is held for the switch, and written
/// once the move, asked again, switches and opens it. Before, group 1's
/// member still took the partition for one in its own database, by the
/// record's answer to its take, so it handed the write to group 0, which
/// handed it back by the record's row.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_write_of_an_account_closed_toward_a_partition_that_left_its_group_is_held_for_its_switch(
) {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(1, 0), partition_of(1, 1));
    assert_ne!(from, to);
    let there = accounts_in("ACC-R5-LEFT", &to, 1, &h.one.0, h.one.1.as_ref()).await;
    let account = accounts_in("ACC-R5-CLOSED", &from, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    let (ended, _) = blocking(|| moved_counting_opens(&h, &to, 0));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    // Handed on by group 1's member, whose view names group 0 from then on.
    write_once(&h.one.0, &there[0], 1).await.unwrap();
    super::placing::stopped_after_its_close(&h, 1, &account, &from, &to).await;
    let handed = h.broker.handed.load(Ordering::SeqCst);
    let started = std::time::Instant::now();
    let write = {
        let (bus, account) = (h.one.0.clone(), account.clone());
        tokio::spawn(async move {
            let within = std::time::Duration::from_secs(5);
            let written = write_within(&bus, &account, "between close and switch", within).await;
            (written, started.elapsed())
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let handed = h.broker.handed.load(Ordering::SeqCst) - handed;
    let switched = super::placing::moved_by_request(&h, 1, &account, &to).await;
    assert!(switched.is_ok(), "switched and opened: {switched:?}");
    let (written, after) = write.await.unwrap();
    assert!(
        written.is_ok(),
        "held for the switch and written once it opened, not refused after {after:?}: {written:?}"
    );
    assert_eq!(
        handed, 0,
        "held at group 1, never handed on before its switch"
    );
    assert_eq!(
        blocking(|| h.one.1.of(&to)),
        0,
        "read by group 1's member where group 0 writes it"
    );
    assert_eq!(
        blocking(|| super::placing::held_in(&h, &account)).as_deref(),
        Some(to.as_str()),
        "the record's row names the target"
    );
    blocking(move || drop(h));
}

#[path = "look.rs"]
mod look;

#[path = "identity.rs"]
mod identity;
