//! A partition moved into another writer group with nothing handed on is
//! opened by that group's writer, from the record: when it is first asked
//! for an item of it, a write or a read, or by its follower's loop.

#[path = "first_act_held.rs"]
mod first_act_held;

use std::time::{Duration, Instant};

use meridian_bor::partition_moves::Ended;
use meridian_bor::writer::Writer;
use meridian_changes::moves::points;

use super::*;

/// `partition` moved into group 1 with nothing handed on: its new writer's
/// head let go. An account in it, written once at the source.
async fn moved_unopened(h: &Arc<TwoDatabases>, tag: &str, partition: &str) -> String {
    let account = accounts_in(tag, partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    write_once(&h.zero.0, &account, 1).await.unwrap();
    let (moving, partition) = (Arc::clone(h), partition.to_string());
    blocking(move || {
        let (ended, _) = moved_in::moved_counting_opens(&moving, &partition, 1);
        assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
        assert!(let_go_at_one(&moving, &partition), "not opened by the move");
    });
    account
}

/// Whether group 1's database holds `partition`'s head let go.
fn let_go_at_one(h: &TwoDatabases, partition: &str) -> bool {
    heads_of(&h.urls, partition)[1].let_go
}

/// `read` of group 1's writer, addressed to it by the token the record
/// holds for `partition`.
fn read_of_one<R>(
    h: &TwoDatabases,
    partition: &str,
    read: impl FnOnce(&Spread) -> Result<R, StoreError>,
) -> Result<R, String> {
    let routed = token_of(h, partition).routed(partition);
    asked::within(Asked::new(&routing::writer(1), &[routed]), || {
        meridian_bus::read_after::begin_read();
        read(&h.one.1).map_err(|failed| failed.on_the_bus())
    })
}

/// How often `partition`'s open is written while `during` runs.
fn opens_written(partition: &str, during: impl FnOnce()) -> usize {
    let opens = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&opens);
    let count = Arc::new(move |_: &str| {
        counted.fetch_add(1, Ordering::SeqCst);
        Ok(())
    });
    points::arm("book.open.written", partition, count);
    during();
    points::disarm("book.open.written", partition);
    opens.load(Ordering::SeqCst) as usize
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_write_asked_first_opens_a_moved_partition() {
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 0);
    let account = moved_unopened(&h, "ACC-4F-W", &partition).await;
    blocking(move || {
        let routed = token_of(&h, &partition);
        asked_of(
            &h.one.1,
            &routing::writer(1),
            (&partition, &account),
            routed,
        )
        .expect("opened and written");
        assert!(!let_go_at_one(&h, &partition), "opened by its writer");
    });
}

/// An account the book never placed, which its key places in `partition`.
fn never_placed(tag: &str, partition: &str) -> String {
    (0..)
        .map(|n| unique(&format!("{tag}-{n}")))
        .find(|account| meridian_bor::store::placement_of(account, 8) == partition)
        .expect("one of its accounts")
}

/// `member`'s writer, the conductor holding `account`.
fn writer_of((bus, book): &(Arc<Bus>, Arc<Spread>), account: &str) -> Writer {
    let held = meridian_domain::v1::Accounts {
        accounts: vec![meridian_domain::v1::AccountRecord {
            account_id: account.to_string(),
            ..Default::default()
        }],
    };
    bus.serve(meridian_bor::store::READ_ACCOUNTS, move |_| {
        Ok(("meridian.v1.Accounts".into(), held.encode_to_vec()))
    });
    Writer::new(Arc::clone(book) as Arc<dyn Store>, Arc::clone(bus))
}

/// An act on `account`, addressed to writer group `group`'s `writer` by
/// `routed`, the token its asker's map holds for `partition`.
fn act_routed(
    writer: &Writer,
    group: u32,
    (partition, account): (&str, &str),
    routed: Token,
) -> Result<(), String> {
    let asked = Asked::new(&routing::writer(group), &[routed.routed(partition)]);
    asked::within(asked, || {
        seats::act_once(writer, account).map_err(|failed| failed.on_the_bus())
    })
}

/// The partition each of the book's databases places `account` in, by its row.
fn rows_of(h: &TwoDatabases, account: &str) -> Vec<Option<String>> {
    let row = "SELECT partition FROM book_account WHERE account_id = $1";
    h.urls
        .iter()
        .map(|url| {
            let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
            let row = client.query_opt(row, &[&account]).unwrap();
            row.map(|row| row.get(0))
        })
        .collect()
}

/// The first act of an account the book never placed. Before, its row was
/// refused by the head let go here, whose open came after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_first_act_of_an_account_opens_a_moved_partition() {
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 0);
    moved_unopened(&h, "ACC-4F-N", &partition).await;
    blocking(move || {
        let account = never_placed("ACC-4F-NEW", &partition);
        let writer = writer_of(&h.one, &account);
        let routed = token_of(&h, &partition);
        act_routed(&writer, 1, (&partition, &account), routed).expect("placed and written");
        assert!(!let_go_at_one(&h, &partition), "opened by its writer");
        assert_eq!(rows_of(&h, &account), [None, Some(partition)]);
    });
}

/// The first act of an account, asked of a member whose group's its
/// partition is not: by a map that never held it the owner's, and by one
/// from before the partition left that member's group, as the member's own
/// view is. "Not the owner", naming the owner and its token, as an act of an
/// account placed there is; the record holds where it is placed first and no
/// database of the book does, until its owner's first act of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_first_act_of_an_account_of_another_groups_partition_names_its_owner() {
    let h = Arc::new(blocking(two_databases));
    let (never, left) = (partition_of(0, 0), partition_of(1, 0));
    let before = blocking(|| [token_of(&h, &never), token_of(&h, &left)]);
    let there = accounts_in("ACC-4F-LEFT", &left, 1, &h.one.0, h.one.1.as_ref()).await;
    moved_in::left::moved_and_written(&h, &left, 0, &there[0]).await;
    blocking(move || {
        for (partition, routed) in [&never, &left].into_iter().zip(before) {
            let account = never_placed("ACC-4F-OTHER", partition);
            let writer = writer_of(&h.one, &account);
            let refused = act_routed(&writer, 1, (partition, &account), routed).unwrap_err();
            let (said, owner) = (facts_of(&refused), token_of(&h, partition));
            assert_eq!(said.owner_segment, "g0", "{refused}");
            assert_eq!(
                (said.owner_generation, said.owner_epoch),
                (owner.generation, owner.epoch)
            );
            assert_eq!(rows_of(&h, &account), [None, None], "no row in the book");
            let mut record = postgres::Client::connect(&h.record, postgres::NoTls).unwrap();
            let placed = meridian_changes::account::recorded(&mut record, &account).unwrap();
            let placed = placed.expect("placed in the record");
            assert!(placed.placed_first(), "{placed:?}");
            assert_eq!(&placed.partition, partition);

            let writer = writer_of(&h.zero, &account);
            act_routed(&writer, 0, (partition, &account), owner).expect("placed by its owner");
            assert_eq!(rows_of(&h, &account), [Some(partition.clone()), None]);
        }
    });
}

/// The open refused: a first act is answered as an act of an account placed
/// there before is, and makes no row in the book.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_first_act_whose_partition_is_not_opened_is_answered_as_any_act_there() {
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 0);
    let placed = moved_unopened(&h, "ACC-4F-P", &partition).await;
    blocking(move || {
        let account = never_placed("ACC-4F-Q", &partition);
        let writer = writer_of(&h.one, &account);
        let at_one = |sql: &str| {
            let mut client = postgres::Client::connect(&h.urls[1], postgres::NoTls).unwrap();
            client.batch_execute(sql).unwrap();
        };
        at_one(
            "CREATE FUNCTION no_open() RETURNS trigger LANGUAGE plpgsql AS
                 $$ BEGIN RAISE EXCEPTION 'no open now'; END $$;
             CREATE TRIGGER no_open BEFORE UPDATE ON book_partition_head FOR EACH ROW
                 WHEN (OLD.state <> 'open' AND NEW.state = 'open') EXECUTE FUNCTION no_open()",
        );
        let routed = token_of(&h, &partition);
        let answers = [&account, &placed].map(|account| {
            let answered = act_routed(&writer, 1, (&partition, account), routed);
            answered.expect_err("not opened")
        });
        at_one("DROP TRIGGER no_open ON book_partition_head");
        assert!(answers[0].contains("no open now"), "{}", answers[0]);
        assert_eq!(answers[0], answers[1]);
        assert_eq!(rows_of(&h, &account), [None, None], "no row in the book");
        act_routed(&writer, 1, (&partition, &account), routed).expect("opened, asked again");
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_asked_first_opens_a_moved_partition() {
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 0);
    let account = moved_unopened(&h, "ACC-4F-R", &partition).await;
    blocking(move || {
        let read = read_of_one(&h, &partition, |one| one.journal(&account));
        assert_eq!(
            read.map(|read| read.len()),
            Ok(2),
            "its placing and its write"
        );
        assert!(!let_go_at_one(&h, &partition), "opened by the read");
    });
}

/// The same read, its member told by its follower's look that the partition
/// is its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_opens_a_moved_partition_its_member_knows_is_its_own() {
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 0);
    let account = moved_unopened(&h, "ACC-4F-K", &partition).await;
    blocking(move || {
        let stores = [h.one.1.database(0).clone(), h.one.1.database(1).clone()];
        PostgresStore::read_owners_from(&stores).unwrap();
        read_of_one(&h, &partition, |one| one.book(&account)).expect("read");
        assert!(!let_go_at_one(&h, &partition), "opened by the read");
    });
}

/// Nobody asks: the follower's loop opens it, within the hold a reader
/// asked first waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_followers_loop_opens_a_moved_partition_nobody_asks_for() {
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 0);
    moved_unopened(&h, "ACC-4F-L", &partition).await;
    let stores = vec![h.one.1.database(0).clone(), h.one.1.database(1).clone()];
    let following = tokio::spawn(meridian_bor::partition_moves::follow_owners(stores));
    let began = Instant::now();
    while began.elapsed() < meridian_changes::moves::hold()
        && blocking(|| let_go_at_one(&h, &partition))
    {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let left = blocking(|| let_go_at_one(&h, &partition));
    following.abort();
    assert!(!left, "not opened within the hold");
    blocking(move || drop(h));
}

/// Two writes asked at once open it once, and neither holds the partition's
/// lane while it is opened from the record.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_askers_at_once_open_a_moved_partition_once_and_hold_no_lane() {
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 0);
    let account = moved_unopened(&h, "ACC-4F-T", &partition).await;
    blocking(move || {
        let (opening, reached) = std::sync::mpsc::channel();
        let (go, going) = std::sync::mpsc::channel::<()>();
        let held = std::sync::Mutex::new((opening, going));
        let hold = Arc::new(move |_: &str| {
            let held = held.lock().unwrap();
            let _ = held.0.send(());
            let _ = held.1.recv_timeout(Duration::from_secs(4));
            Ok(())
        });
        points::arm("book.open.asked", &partition, hold);
        let routed = token_of(&h, &partition);
        let opens = opens_written(&partition, || {
            std::thread::scope(|askers| {
                let ask = || {
                    asked_of(
                        &h.one.1,
                        &routing::writer(1),
                        (&partition, &account),
                        routed,
                    )
                };
                let first = askers.spawn(ask);
                reached
                    .recv_timeout(Duration::from_secs(4))
                    .expect("an open begun");
                let second = askers.spawn(ask);
                std::thread::sleep(Duration::from_millis(500));
                let waiting = h.one.1.database(1).waiting(&partition);
                points::disarm("book.open.asked", &partition);
                drop(go);
                assert_eq!(first.join().unwrap(), Ok(()));
                assert_eq!(second.join().unwrap(), Ok(()));
                assert_eq!(
                    waiting, 0,
                    "a command waits behind an open made in its lane"
                );
            });
        });
        assert_eq!(opens, 1, "opened once");
    });
}

/// A head read open by a look, then moved away and back before the look is
/// over, this member told of the move back: its head is let go here again,
/// and the follower's next look opens it. Before, the look kept the tokens
/// it read after the move as those the head was found open at, so no look
/// of the follower's opened it until an act asked for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partition_moved_out_and_back_during_a_look_is_looked_at_again() {
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(1, 0);
    blocking(move || {
        let (looked, reached) = std::sync::mpsc::channel();
        let (go, going) = std::sync::mpsc::channel::<()>();
        let held = std::sync::Mutex::new((looked, going));
        let hold = Arc::new(move |_: &str| {
            let held = held.lock().unwrap();
            let _ = held.0.send(());
            let _ = held.1.recv_timeout(Duration::from_secs(60));
            Ok(())
        });
        let stores = [h.one.1.database(0).clone(), h.one.1.database(1).clone()];
        std::thread::scope(|looks| {
            points::arm("book.open.looked", &partition, hold);
            let look = looks.spawn(|| stores[1].opens_owned());
            reached
                .recv_timeout(Duration::from_secs(10))
                .expect("its head read");
            points::disarm("book.open.looked", &partition);
            for to in [0, 1] {
                let (ended, _) = moved_in::moved_counting_opens(&h, &partition, to);
                assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
            }
            PostgresStore::read_owners_from(&stores).unwrap();
            assert!(let_go_at_one(&h, &partition), "not opened yet");
            drop(go);
            look.join().unwrap();
        });
        assert!(let_go_at_one(&h, &partition), "the look opened nothing");
        followed_once(&h.one.1);
        assert!(!let_go_at_one(&h, &partition), "opened by the next look");
    });
}

/// The source not let go yet: a write, a read and a look of the follower's
/// open nothing at the target.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn nothing_is_opened_at_a_target_before_the_source_lets_go() {
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-4F-S", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    write_once(&h.zero.0, &account, 1).await.unwrap();
    blocking(move || {
        let said = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (asking, asked, p, a) = (
            Arc::downgrade(&h),
            Arc::clone(&said),
            partition.clone(),
            account.clone(),
        );
        // Intended in the record, and nothing copied or let go.
        let ask = Arc::new(move |_: &str| {
            let h = asking.upgrade().expect("held by the test");
            let routed = token_of(&h, &p);
            let written = asked_of(&h.one.1, &routing::writer(1), (&p, &a), routed);
            let stores = [h.one.1.database(0).clone(), h.one.1.database(1).clone()];
            PostgresStore::read_owners_from(&stores).unwrap();
            stores.iter().for_each(|store| store.opens_owned());
            let opened = heads_of(&h.urls, &p)[1].clone();
            asked.lock().unwrap().push((written, opened));
            Ok(())
        });
        points::arm("book.move.intended", &partition, ask);
        let opens = opens_written(&partition, || {
            let (ended, _) = moved_in::moved_counting_opens(&h, &partition, 1);
            assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
        });
        points::disarm("book.move.intended", &partition);
        let said = said.lock().unwrap();
        assert_eq!(said.len(), 1, "asked once, under the move");
        assert!(said[0].0.is_err(), "refused: {:?}", said[0].0);
        assert!(!said[0].1.let_go || said[0].1.head == 0, "{:?}", said[0].1);
        assert_eq!(opens, 0, "opened by nobody");
    });
}
