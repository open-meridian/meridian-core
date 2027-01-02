//! M2 T8, the book's half: a read of every account crossed by a move of a
//! partition between databases (section 5 rules 3 and 4; stale-owner
//! finding 2). Refused to be asked again or read again, never an answer
//! with an account missing or twice.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use super::moves::{mover_over, taken_by};
use super::*;
use meridian_bor::partition_moves::{Asked, Ended};
use meridian_changes::moves::points;

#[path = "crossed/accounts.rs"]
mod accounts;
#[path = "crossed/changes.rs"]
mod changes;
#[path = "crossed/events.rs"]
pub(super) mod events;
#[path = "crossed/first.rs"]
mod first;
#[path = "crossed/listed.rs"]
mod listed;
#[path = "crossed/one.rs"]
pub(super) mod one;
#[path = "crossed/twice.rs"]
mod twice;

/// `read` made of a book of two databases while a partition of group 0's,
/// holding an account, moves to database 1 between the read's look at which
/// database answers for which partition and its reads of them: how many
/// times it answered the account, where it answered.
async fn crossed(
    tag: &str,
    read: impl Fn(&meridian_bor::spread::Spread, &str) -> Result<usize, meridian_bor::store::StoreError>,
) {
    let h = Arc::new(blocking(two_databases));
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
                let moved = mover_over(stores, groups, &h.record, seat).run(
                    &partition,
                    1,
                    &Asked::default(),
                );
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
            Ok(1)
                | Err(meridian_bor::store::StoreError::MovedAgain(_))
                | Err(meridian_bor::store::StoreError::RecordUnread(_))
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
    let h = Arc::new(blocking(two_databases));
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
        Err(meridian_bor::store::StoreError::MovedAgain(_))
        | Err(meridian_bor::store::StoreError::RecordUnread(_)) => {}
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
        // What it did not read it names beside the rest.
        ("expiring", |b| {
            let due = b.expiring(i64::MAX)?;
            match due.left.is_empty() {
                true => Ok(due.orders.len()),
                false => Err(StoreError::Unavailable(due.left.join("; "))),
            }
        }),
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
    let h = Arc::new(blocking(two_databases));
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
            meridian_bor::spread::Spread::new(vec![own[0].clone(), behind.clone()], groups)
                .over_replicas();
        every_read()
            .into_iter()
            .map(|(name, read)| (name, read(&replicas)))
            .collect::<Vec<_>>()
    });
    let answered: Vec<_> = answered
        .into_iter()
        // The look for orders due asks each database for itself.
        .filter(|(name, read)| match (*name, read) {
            ("expiring", Err(meridian_bor::store::StoreError::Unavailable(why)))
            | (_, Err(meridian_bor::store::StoreError::MovedAgain(why))) => {
                !why.contains(&partition)
            }
            _ => true,
        })
        .collect();
    assert!(
        answered.is_empty(),
        "answered without {account}: {answered:?}"
    );
    blocking(move || drop((h, behind)));
}

/// Guard: a reader's replicas read their map again from the record. A head
/// raised since the member's last look -- a takeover's -- answers; one
/// behind the record's token is a replica that has not reached it, and
/// refuses.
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
        let reader = || {
            let groups = meridian_changes::groups::Groups::new(0, 2).unwrap();
            let replicas: Vec<_> = h
                .urls
                .iter()
                .map(|url| {
                    let store = PostgresStore::connect(url, 2).unwrap();
                    let store = store.with_groups(groups).with_partitions(8);
                    store.places_through_record(
                        super::placing::opener(&h.record),
                        Arc::new(|| None),
                    );
                    Arc::new(store)
                })
                .collect();
            PostgresStore::read_owners_from(&replicas).unwrap();
            let book = meridian_bor::spread::Spread::new(replicas, groups).over_replicas();
            (groups, book)
        };
        let (groups, book) = reader();
        let held = groups.token(&partition).expect("written, so its token");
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
        // The record raised past the head, and past its group's seat, the
        // greater of the two being its token: the replicas have not
        // reached it.
        postgres::Client::connect(&h.record, postgres::NoTls)
            .unwrap()
            .execute(
                "UPDATE ownership_assignment SET epoch = epoch + 100
                  WHERE store = 'bor' AND item = $1",
                &[&partition],
            )
            .unwrap();
        let behind = Store::accounts(&reader().1);
        assert!(
            matches!(&behind, Err(meridian_bor::store::StoreError::MovedAgain(why))
                if why.contains(&partition)),
            "the head behind the map: {behind:?}"
        );
    });
    blocking(move || drop(h));
}

/// A book of two databases, and an account written in a partition of
/// group 0's.
async fn with_an_account(tag: &str) -> (Arc<TwoDatabases>, String, String) {
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 3);
    let account = accounts_in(tag, &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    write_once(&h.zero.0, &account, 1).await.unwrap();
    (h, partition, account)
}

/// DL 2026-12-23, "PR 1b session 6's findings", 2: a read of every account
/// begun while a partition is between its move's let-go and its target's
/// open waits for the open, and answers whole. Before, its second try
/// followed at once and was refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_begun_between_a_partitions_let_go_and_its_open_answers_whole_once_it_opens() {
    const WITHIN: std::time::Duration = std::time::Duration::from_secs(20);
    let (h, partition, account) = with_an_account("ACC-CROSSED-WAITS").await;
    let looks = Arc::new(AtomicU64::new(0));
    let looked = looks.clone();
    points::arm(
        "book.read.shared",
        "book",
        Arc::new(move |_: &str| {
            looked.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }),
    );
    let reading = Arc::new(std::sync::Mutex::new(None));
    let (book, read) = (h.zero.1.clone(), reading.clone());
    points::arm(
        "book.switch.between",
        &partition,
        Arc::new(move |_: &str| {
            let (book, looks) = (book.clone(), looks.clone());
            *read.lock().unwrap() =
                Some(std::thread::spawn(move || Store::accounts(book.as_ref())));
            let until = std::time::Instant::now() + WITHIN;
            while looks.load(Ordering::SeqCst) == 0 && std::time::Instant::now() < until {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            // Long enough for its first try, and for a second made at once.
            std::thread::sleep(std::time::Duration::from_millis(300));
            Ok(())
        }),
    );
    let moved = blocking(|| {
        h.mover.begin(&partition);
        h.mover.run(&partition, 1, &Asked::default())
    });
    let opened = blocking(|| h.one.1.database(1).open_from_record(&partition));
    let read = reading.lock().unwrap().take().expect("begun in the window");
    let read = blocking(|| read.join().unwrap());
    points::disarm("book.switch.between", &partition);
    points::disarm("book.read.shared", "book");
    assert!(matches!(moved, Ok(Ended::Moved(_))), "{moved:?}");
    assert!(opened.is_ok(), "{opened:?}");
    let times = read.map(|all| all.iter().filter(|held| **held == account).count());
    assert!(matches!(times, Ok(1)), "whole once it opened: {times:?}");
    blocking(move || drop(h));
}

/// The same read where the partition does not open: refused once the hold
/// has run out, naming the partition; and before its caller's deadline,
/// where that comes first.
///
/// The hold bounds the wait, not the read around it: the wait is timed from
/// its first try's start to its last's (`book.read.again`), with the read of
/// each database before it slowed, and the answer from the last try's start
/// (PR CI 51790398317: 5.242 s for the whole call, against the hold's 5 s
/// and 200 ms). One try more than the hold allows is not caught: it starts
/// within the same 200 ms.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_of_a_partition_that_does_not_open_is_refused_by_the_hold_and_the_deadline() {
    use meridian_bus::read_after::within_deadline;
    use meridian_changes::moves::{hold, ANSWERED_BEFORE};
    use std::time::{Duration, Instant};
    let (h, partition, _) = with_an_account("ACC-CROSSED-REFUSED").await;
    let caller = Duration::from_millis(1_500);
    let refused = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (book, said) = (h.zero.1.clone(), refused.clone());
    // Each try's start, of the read this thread makes.
    let tries = Arc::new(std::sync::Mutex::new((None, Vec::new())));
    let tried = tries.clone();
    points::arm(
        "book.read.again",
        "book",
        Arc::new(move |_: &str| {
            let mut tried = tried.lock().unwrap();
            if tried.0 == Some(std::thread::current().id()) {
                tried.1.push(Instant::now());
            }
            Ok(())
        }),
    );
    // What the read does before its wait is no part of the hold.
    points::arm(
        "book.read.database",
        "0",
        Arc::new(|_: &str| {
            std::thread::sleep(Duration::from_millis(300));
            Ok(())
        }),
    );
    points::arm(
        "book.switch.between",
        &partition,
        Arc::new(move |_: &str| {
            tries.lock().unwrap().0 = Some(std::thread::current().id());
            for waits in [None, Some(caller)] {
                let began = Instant::now();
                let read = within_deadline(waits.map(|waits| began + waits), || {
                    Store::accounts(book.as_ref())
                });
                let ended = Instant::now();
                let tries = std::mem::take(&mut tries.lock().unwrap().1);
                said.lock().unwrap().push((read, began, ended, tries));
            }
            tries.lock().unwrap().0 = None;
            Ok(())
        }),
    );
    let moved = blocking(|| {
        h.mover.begin(&partition);
        h.mover.run(&partition, 1, &Asked::default())
    });
    points::disarm("book.switch.between", &partition);
    points::disarm("book.read.database", "0");
    points::disarm("book.read.again", "book");
    assert!(matches!(moved, Ok(Ended::Moved(_))), "{moved:?}");
    let refused = std::mem::take(&mut *refused.lock().unwrap());
    assert_eq!(refused.len(), 2, "read in the window");
    // Waited for to within its longest pause of the bound, and not past it.
    let pause = Duration::from_millis(200);
    for ((read, began, ended, tries), waits) in refused.into_iter().zip([None, Some(caller)]) {
        assert!(
            matches!(&read, Err(meridian_bor::store::StoreError::RecordUnread(why))
                if why.contains(&partition)),
            "{read:?}"
        );
        let took = ended - began;
        let (first, last) = (tries[0], tries[tries.len() - 1]);
        let parts = format!(
            "refused after {took:?}: {:?} before its first try, {:?} from that to its last \
             try's start ({} tries), {:?} from there to its answer",
            first - began,
            last - first,
            tries.len(),
            ended - last
        );
        match waits {
            // Its caller's deadline: answered before it, whatever came first.
            Some(caller) => assert!(
                took + pause >= caller - ANSWERED_BEFORE && took < caller,
                "{parts}; its caller waits {caller:?}"
            ),
            // The hold: no try begun past it, and the last one answered as a
            // held act is, in time to reach its caller.
            None => assert!(
                took + pause >= hold()
                    && last - first < hold() + pause
                    && ended - last < ANSWERED_BEFORE,
                "{parts}; the hold {:?}",
                hold()
            ),
        }
    }
    blocking(move || drop(h));
}
