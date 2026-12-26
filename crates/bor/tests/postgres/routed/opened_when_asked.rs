//! A partition moved into another writer group with nothing handed on is
//! opened by that group's writer, from the record: when it is first asked
//! for an item of it, a write or a read, or by its follower's loop.

use std::time::{Duration, Instant};

use meridian_bor::partition_moves::Ended;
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
