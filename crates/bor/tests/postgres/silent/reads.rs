//! Reads naming one account, answered while a database that is not the
//! account's is silent (M2 6.2: items in other databases are served; DL
//! 2026-12-25 01:49).

use super::super::crossed::one::reads_of_one;
use super::super::placing::moved_by_request;
use super::*;
use meridian_bor::reader::ReaderStore;
use meridian_bor::store::{Mark, StoreError};
use meridian_bus::read_after::{begin_read, primary_answered_part};
use meridian_changes::moves::points;

/// A partition of group 1's the record places in database 0, database 1 --
/// its owner's home -- silent: each read naming its account is answered
/// within the bound, by either group's member, no database but the one the
/// record names asked for it.
#[test]
fn each_read_naming_an_account_is_answered_while_another_database_is_silent() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let late = runtime.block_on(async {
        let (h, _swept, account) = beside_a_silent_database("ACC-SILENT-R").await;
        let mut late = Vec::new();
        for (who, member) in [("its owner's", &h.one), ("the other group's", &h.zero)] {
            for (name, read) in reads_of_one() {
                let (spread, account) = (Arc::clone(&member.1), account.clone());
                let began = Instant::now();
                let answered = tokio::time::timeout(
                    SERVED_WITHIN,
                    tokio::task::spawn_blocking(move || read(spread.as_ref(), &account)),
                )
                .await;
                if !matches!(&answered, Ok(Ok(Ok(given))) if *given > 0) {
                    let took = began.elapsed();
                    late.push(format!("{name} by {who} member, {took:?}: {answered:?}"));
                    break;
                }
            }
        }
        late
    });
    runtime.shutdown_background();
    assert!(late.is_empty(), "{late:?}");
}

/// The heads of an account's partition too, of a reader whose primary
/// answered part of the read: asked of that partition's database alone.
/// Before, every database's were. What the reader has applied is said of
/// the partitions asked for and no other.
#[test]
fn a_readers_heads_of_a_partition_are_read_while_another_database_is_silent() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (h, _swept, account) = beside_a_silent_database("ACC-SILENT-H").await;
        let primary = Arc::clone(&h.zero.1);
        let asked = tokio::task::spawn_blocking(move || {
            let partition = primary.partition_of(&account).unwrap();
            let applied = Mark::from([
                (partition.clone(), 1.into()),
                ("P-OTHER".to_string(), 9.into()),
            ]);
            let reader =
                ReaderStore::new(primary, None, 1 << 20, Arc::new(move || applied.clone()));
            let asked = std::slice::from_ref(&partition);
            begin_read();
            let here = reader.heads_of(asked).unwrap();
            // What it applied, and under no token: it is told none, and
            // never takes the head's for it.
            assert_eq!(here, Mark::from([(partition.clone(), 1.into())]));
            primary_answered_part();
            let heads = reader.heads_of(asked);
            (partition, heads)
        });
        let answered = tokio::time::timeout(SERVED_WITHIN, asked).await;
        let (partition, heads) = answered.expect("within the bound").unwrap();
        let heads = heads.expect("the partition's own database answers");
        let head = heads[&partition];
        assert!(heads.len() == 1 && head.sequence > 0, "{heads:?}");
        assert!(
            head.generation > 0 && head.epoch > 0,
            "the primary says its token: {heads:?}"
        );
    });
    runtime.shutdown_background();
}

/// Its lifecycle events too, asked over the bus: marked by its partition's
/// head, and no other database's asked. Before, every database's heads were.
#[test]
fn an_accounts_lifecycle_events_are_listed_while_another_database_is_silent() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let listed = runtime.block_on(async {
        let (h, _swept, account) = beside_a_silent_database("ACC-SILENT-L").await;
        let asked = meridian_domain::v1::ListLifecycleEventsRequest {
            account_id: account,
            ..Default::default()
        };
        let kind = meridian_bor::service::LIST_LIFECYCLE_EVENTS;
        let listed = send(&h.one.0, kind, &asked, Some(PERSON));
        tokio::time::timeout(SERVED_WITHIN, listed).await
    });
    runtime.shutdown_background();
    assert!(matches!(&listed, Ok(Ok(_))), "{listed:?}");
}

/// The book of [`an_item_in_the_first_database_is_served_while_its_owners_home_is_silent`]:
/// an account in group 1's partition in database 0, written once, and
/// database 1 fallen silent since.
pub(super) async fn beside_a_silent_database(
    tag: &str,
) -> (std::mem::ManuallyDrop<TwoDatabases>, Swept, String) {
    let away = partition_of(1, 0);
    let silence = Arc::new(Silence::before(&url()));
    // Never dropped: each store's pool would wait for its silent sessions.
    let h = std::mem::ManuallyDrop::new(blocking({
        let placed = [(away.clone(), 0)];
        let silence = Arc::clone(&silence);
        move || {
            databases_reached(2, None, &placed, &|d, url| match d {
                1 => silence.through(url),
                _ => url.to_string(),
            })
        }
    }));
    let swept = Swept::after(&h);
    assert_eq!(h.one.1.of(&away), 0);
    let account = accounts_in(tag, &away, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    write_within(&h.one.0, &account, "before", SERVED_WITHIN)
        .await
        .unwrap();
    silence.falls();
    (h, swept, account)
}

/// An account moved, between a read's look and the read, to a database that
/// falls silent then, its sessions open and never answering: the read made
/// again there is refused within the bound, naming the account, the
/// partition and the database, and never waits for it.
#[test]
fn a_read_made_again_in_a_database_fallen_silent_is_refused_by_name_within_the_bound() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let (read, looks) = runtime.block_on(async {
        let silence = Arc::new(Silence::before(&url()));
        let h = Arc::new(std::mem::ManuallyDrop::new(blocking({
            let silence = Arc::clone(&silence);
            move || {
                databases_reached(2, None, &[], &|d, url| match d {
                    1 => silence.through(url),
                    _ => url.to_string(),
                })
            }
        })));
        let _swept = Swept::after(&h);
        let (from, to) = (partition_of(0, 3), partition_of(1, 1));
        let account = accounts_in("ACC-SILENT-MOVED", &from, 1, &h.zero.0, h.zero.1.as_ref())
            .await
            .remove(0);
        write_once(&h.zero.0, &account, 1).await.unwrap();
        let looks = Arc::new(AtomicU64::new(0));
        points::arm("book.read.held", &account, {
            let (h, looks, runtime) = (h.clone(), looks.clone(), tokio::runtime::Handle::current());
            let (account, to) = (account.clone(), to.clone());
            Arc::new(move |_: &str| {
                if looks.fetch_add(1, Ordering::SeqCst) == 0 {
                    runtime
                        .block_on(moved_by_request(&h, 0, &account, &to))
                        .expect("moved");
                    silence.falls();
                }
                Ok(())
            })
        });
        let (spread, named) = (Arc::clone(&h.zero.1), account.clone());
        let read = tokio::time::timeout(
            SERVED_WITHIN,
            tokio::task::spawn_blocking(move || spread.book(&named).map(|b| b.entries.len())),
        )
        .await;
        points::disarm("book.read.held", &account);
        let named = |why: &str| {
            [&account, &to, "database 1"]
                .iter()
                .all(|w| why.contains(*w))
        };
        let refused = matches!(&read, Ok(Ok(Err(StoreError::RecordUnread(why)))) if named(why));
        (
            (!refused).then(|| format!("{read:?}")),
            looks.load(Ordering::SeqCst),
        )
    });
    runtime.shutdown_background();
    assert_eq!(read, None, "refused by name within the bound");
    assert_eq!(looks, 2, "made again once, where the account went");
}
