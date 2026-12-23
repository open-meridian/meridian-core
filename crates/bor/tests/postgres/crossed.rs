//! M2 T8, the book's half: a read of every account crossed by a move of a
//! partition between databases (section 5 rules 3 and 4; stale-owner
//! finding 2). Refused to be asked again or read again, never an answer
//! with an account missing or twice.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use super::moves::{mover_over, taken_by};
use super::*;
use meridian_bor::partition_moves::{opens_handed_on, Asked, Ended};
use meridian_changes::moves::points;

/// `read` made of a book of two databases while a partition of group 0's,
/// holding an account, moves to database 1 between the read's look at which
/// database answers for which partition and its reads of them: how many
/// times it answered the account, where it answered.
async fn crossed(
    tag: &str,
    read: impl Fn(&meridian_bor::spread::Spread, &str) -> Result<usize, meridian_bor::store::StoreError>,
) {
    let h = Arc::new(blocking(two_databases_handing_opens));
    let partition = partition_of(0, 3);
    let account = accounts_in(tag, &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    write_once(&h.zero.0, &account, 1).await.unwrap();
    assert_eq!(blocking(|| read(&h.zero.1, &account)).unwrap(), 1, "before");
    let ran = Arc::new(AtomicBool::new(false));
    let (inner, then) = (Arc::downgrade(&h), ran.clone());
    points::arm(
        "book.read.shared",
        "book",
        Arc::new(move |_: &str| {
            if !then.swap(true, Ordering::SeqCst) {
                let h = inner.upgrade().expect("the book");
                let stores: Vec<_> = (0..2).map(|d| h.zero.1.database(d).clone()).collect();
                let groups = stores[0].groups();
                let seat = taken_by(&h.record, "bor-0-next");
                let moved = mover_over(stores, groups, &h.record, seat)
                    .handing_opens(opens_handed_on(h.zero.0.clone()))
                    .run(&partition, 1, &Asked::default());
                assert!(matches!(moved, Ok(Ended::Moved(_))), "{moved:?}");
            }
            Ok(())
        }),
    );
    let answered = blocking(|| read(&h.zero.1, &account));
    points::disarm("book.read.shared", "book");
    assert!(ran.load(Ordering::SeqCst), "moved within the read");
    assert!(
        matches!(
            answered,
            Ok(1) | Err(meridian_bor::store::StoreError::Unavailable(_))
        ),
        "answered once, or refused to be asked again: {answered:?}"
    );
    blocking(move || drop(h));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_accounts_listed_while_a_partition_moves_miss_none() {
    crossed("ACC-CROSSED-LIST", |book, account| {
        Ok(Store::accounts(book)?
            .iter()
            .filter(|held| held.as_str() == account)
            .count())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_accounts_attributes_read_while_a_partition_moves_miss_none() {
    crossed("ACC-CROSSED-PAGE", |book, account| {
        let read = book.attributes(&meridian_bor::store::AttributesRead {
            scope: meridian_bor::store::Scope::Everything,
            account_id: String::new(),
            since: None,
            limit: 100,
            cursor: String::new(),
        })?;
        Ok(read
            .records
            .iter()
            .filter(|row| row.account_id == account)
            .count())
    })
    .await;
}

/// A partition that leaves its database and is back in it between the
/// read's look and its reads: written there again, under another token than
/// the read was routed by, so the first answer is dropped and the read made
/// again, or refused. Before, it was answered from the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_a_partition_left_and_came_back_within_is_made_again() {
    let h = Arc::new(blocking(two_databases_handing_opens));
    let partition = partition_of(0, 3);
    let account = accounts_in(
        "ACC-CROSSED-BACK",
        &partition,
        1,
        &h.zero.0,
        h.zero.1.as_ref(),
    )
    .await
    .remove(0);
    write_once(&h.zero.0, &account, 1).await.unwrap();
    // The member's look at the owners, as its timer makes: each partition's
    // token.
    blocking(|| {
        let own: Vec<_> = (0..2).map(|d| h.zero.1.database(d).clone()).collect();
        PostgresStore::read_owners_from(&own).unwrap();
    });
    let looks = Arc::new(AtomicU64::new(0));
    let (inner, looked) = (Arc::downgrade(&h), looks.clone());
    points::arm(
        "book.read.shared",
        "book",
        Arc::new(move |_: &str| {
            if looked.fetch_add(1, Ordering::SeqCst) == 0 {
                let h = inner.upgrade().expect("the book");
                for (to, opener) in [(1, &h.one), (0, &h.zero)] {
                    h.mover.begin(&partition);
                    let moved = h.mover.run(&partition, to, &Asked::default());
                    assert!(matches!(moved, Ok(Ended::Moved(_))), "{moved:?}");
                    let opened = opener.1.database(to).open_from_record(&partition);
                    assert!(opened.is_ok(), "{opened:?}");
                }
            }
            Ok(())
        }),
    );
    let read = blocking(|| Store::accounts(h.zero.1.as_ref()));
    points::disarm("book.read.shared", "book");
    match read {
        Ok(accounts) => {
            assert!(accounts.contains(&account), "{accounts:?}");
            assert_eq!(looks.load(Ordering::SeqCst), 2, "made again");
        }
        Err(meridian_bor::store::StoreError::Unavailable(_)) => {}
        Err(failed) => panic!("{failed:?}"),
    }
    blocking(move || drop(h));
}

type EveryRead = (
    &'static str,
    fn(&dyn Store) -> Result<usize, meridian_bor::store::StoreError>,
);

/// Every read of every account, by name, each answering how many records it
/// gave.
fn every_read() -> Vec<EveryRead> {
    use meridian_bor::store::*;
    const ALL: Scope = Scope::Everything;
    vec![
        ("accounts", |b| Ok(b.accounts()?.len())),
        ("book_health", |b| Ok(b.book_health(None, "", 100)?.len())),
        ("accounts_holding", |b| {
            Ok(b.accounts_holding("INS-AAPL")?.len())
        }),
        ("instruments_held", |b| Ok(b.instruments_held()?.len())),
        ("expiring", |b| Ok(b.expiring(i64::MAX)?.len())),
        ("blocks_naming", |b| Ok(b.blocks_naming("ORD-1")?.len())),
        ("live_order_instruments", |b| {
            Ok(b.live_order_instruments()?.len())
        }),
        ("positions", |b| {
            let page = b.positions(&PositionsRead {
                scope: ALL,
                account_id: String::new(),
                since: None,
                business_date: String::new(),
                at: None,
                limit: 100,
                cursor: String::new(),
            })?;
            Ok(page.records.len())
        }),
        ("breaks", |b| {
            let page = b.breaks(&BreaksRead {
                scope: ALL,
                account_id: String::new(),
                states: vec![],
                since: None,
                limit: 100,
                cursor: String::new(),
            })?;
            Ok(page.records.len())
        }),
        ("figures", |b| {
            let page = b.figures(&FiguresRead {
                scope: ALL,
                account_id: String::new(),
                agreement: None,
                from_date: String::new(),
                to_date: String::new(),
                since: None,
                at: None,
                limit: 100,
                cursor: String::new(),
            })?;
            Ok(page.records.len())
        }),
        ("attributes", |b| {
            let page = b.attributes(&AttributesRead {
                scope: ALL,
                account_id: String::new(),
                since: None,
                limit: 100,
                cursor: String::new(),
            })?;
            Ok(page.records.len())
        }),
        ("orders", |b| {
            let page = b.orders(&OrdersRead {
                scope: ALL,
                account_id: String::new(),
                since: None,
                limit: 100,
                cursor: String::new(),
                execution_state: 0,
            })?;
            Ok(page.orders.len())
        }),
        ("order_history", |b| {
            let page = b.order_history(&HistoryRead {
                scope: ALL,
                account_id: String::new(),
                order_id: "ORD-1".into(),
                limit: 100,
                cursor: String::new(),
            })?;
            Ok(page.records.len())
        }),
        ("locates", |b| {
            let page = b.locates(&LocatesRead {
                scope: ALL,
                account_id: String::new(),
                since: None,
                limit: 100,
                cursor: String::new(),
            })?;
            Ok(page.records.len())
        }),
        ("instructions", |b| {
            let page = b.instructions(&InstructionsRead {
                since: None,
                limit: 100,
                cursor: String::new(),
            })?;
            Ok(page.records.len())
        }),
        ("bookings", |b| {
            let page = b.bookings(&BookingsRead {
                scope: ALL,
                account_id: String::new(),
                since: None,
                state: 0,
                limit: 100,
                cursor: String::new(),
            })?;
            Ok(page.records.len())
        }),
        ("alerts", |b| {
            let page = b.alerts(&AlertsRead {
                scope: ALL,
                account_id: String::new(),
                since: None,
                state: 0,
                kind: 0,
                limit: 100,
                cursor: String::new(),
            })?;
            Ok(page.records.len())
        }),
    ]
}

/// The same crossing read on replicas, the target's behind its primary: the
/// partition's move is in the member's map and in database 0's replica, and
/// not yet in database 1's. Every read of every account is refused, so the
/// primary is asked, never answered without the partition's accounts.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_read_on_a_replica_behind_a_partitions_move_is_refused() {
    let h = Arc::new(blocking(two_databases_handing_opens));
    let partition = partition_of(0, 3);
    let account = accounts_in(
        "ACC-CROSSED-BEHIND",
        &partition,
        1,
        &h.zero.0,
        h.zero.1.as_ref(),
    )
    .await
    .remove(0);
    write_once(&h.zero.0, &account, 1).await.unwrap();
    // Database 1's replica, as it was before the move: a head of every
    // partition, none written.
    let (_url, behind) = blocking(|| {
        let (url, store) = isolated();
        store.make_partitions(8).unwrap();
        (url, store)
    });
    let moved = blocking(|| {
        h.mover.begin(&partition);
        h.mover.run(&partition, 1, &Asked::default())
    });
    assert!(matches!(moved, Ok(Ended::Moved(_))), "{moved:?}");
    let answered = blocking(|| {
        let own: Vec<_> = (0..2).map(|d| h.zero.1.database(d).clone()).collect();
        // Every other partition of the member's map as the replicas hold it:
        // only the moved one is looked at.
        let groups = own[0].groups();
        PostgresStore::read_owners_from(&own).unwrap();
        for other in (0..8).map(|n| format!("P{n}")).filter(|p| *p != partition) {
            groups.hold_token(&other, None);
        }
        let replicas =
            meridian_bor::spread::Spread::new(vec![own[0].clone(), behind.clone()], groups);
        every_read()
            .into_iter()
            .map(|(name, read)| (name, read(&replicas)))
            .collect::<Vec<_>>()
    });
    let answered: Vec<_> = answered
        .into_iter()
        .filter(|(_, read)| {
            !matches!(read, Err(meridian_bor::store::StoreError::Unavailable(why))
                if why.contains(&partition))
        })
        .collect();
    assert!(
        answered.is_empty(),
        "answered without {account}: {answered:?}"
    );
    blocking(move || drop((h, behind)));
}

/// Guard: a member with no record wired (a reader's replicas) reads its map
/// again from the heads. A head raised since its last look -- a takeover's
/// -- answers; one behind the map's token is a replica that has not reached
/// it, and refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_replica_ahead_of_the_map_answers_every_account_and_one_behind_it_refuses() {
    use meridian_changes::token::Token;
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 3);
    let account = accounts_in(
        "ACC-CROSSED-MAP",
        &partition,
        1,
        &h.zero.0,
        h.zero.1.as_ref(),
    )
    .await
    .remove(0);
    write_once(&h.zero.0, &account, 1).await.unwrap();
    blocking(|| {
        let groups = meridian_changes::groups::Groups::new(0, 2).unwrap();
        let replicas: Vec<_> = h
            .urls
            .iter()
            .map(|url| {
                let store = PostgresStore::connect(url, 2).unwrap();
                Arc::new(store.with_groups(groups).with_partitions(8))
            })
            .collect();
        PostgresStore::read_owners_from(&replicas).unwrap();
        let held = groups.token(&partition).expect("written, so its token");
        let book = meridian_bor::spread::Spread::new(replicas, groups);
        let at = |epoch: u64| {
            groups.hold_token(&partition, Some(Token { epoch, ..held }));
            Store::accounts(&book)
        };
        for map in [held.epoch, held.epoch - 1] {
            let read = at(map);
            assert!(
                matches!(&read, Ok(accounts) if accounts.contains(&account)),
                "the map at {map}, the head at {held:?}: {read:?}"
            );
        }
        let behind = at(held.epoch + 1);
        assert!(
            matches!(&behind, Err(meridian_bor::store::StoreError::Unavailable(why))
                if why.contains(&partition)),
            "the head behind the map: {behind:?}"
        );
    });
    blocking(move || drop(h));
}
