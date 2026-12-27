//! A read naming one account, of a book of several databases (M2 section
//! 5; DL 2026-12-25 01:49): taken from the database the record names for
//! the account's partition, and it stands only by what that database held
//! in the answer's own snapshot -- never empty while the account moves, and
//! no other database asked.

use std::time::{Duration, Instant};

use super::super::placing::{moved_by_request, stopped_after_its_close, swept_until_opened};
use super::*;
use meridian_bor::store::StoreError;

type Read = (
    &'static str,
    fn(&dyn Store, &str) -> Result<usize, StoreError>,
);

/// Every read naming an account but its journal, by name, each answering
/// how much it gave of the account.
pub(in super::super) fn reads_of_one() -> Vec<Read> {
    use meridian_bor::store::*;
    const ALL: Scope = Scope::Everything;
    vec![
        ("book", |b, a| Ok(b.book(a)?.entries.len())),
        ("book_as_of", |b, a| {
            let whole: Mark = (0..8)
                .map(|n| (partition_named(n), (u64::MAX >> 1).into()))
                .collect();
            Ok(b.book_as_of(a, &whole, None)?.entries.len())
        }),
        ("bodies", |b, a| {
            let entries: Vec<String> = b
                .book(a)?
                .entries
                .iter()
                .map(|entry| entry.entry_id.clone())
                .collect();
            Ok(b.bodies(a, &entries)?.len())
        }),
        ("book_health", |b, a| {
            Ok(b.book_health(Some(a), "", 100)?.len())
        }),
        ("positions", |b, a| {
            let page = b.positions(&PositionsRead {
                scope: ALL,
                account_id: a.into(),
                since: None,
                business_date: String::new(),
                at: None,
                limit: 100,
                cursor: String::new(),
            })?;
            Ok(page.records.len())
        }),
        ("attributes", |b, a| {
            let page = b.attributes(&AttributesRead {
                scope: ALL,
                account_id: a.into(),
                since: None,
                limit: 100,
                cursor: String::new(),
            })?;
            Ok(page.records.len())
        }),
    ]
}

/// Those that give nothing of an account that holds something, or refuse:
/// each named with what it answered.
fn wrong(book: &dyn Store, account: &str) -> Vec<String> {
    reads_of_one()
        .into_iter()
        .map(|(name, read)| (name, read(book, account)))
        .filter(|(_, answered)| !matches!(answered, Ok(given) if *given > 0))
        .map(|(name, answered)| format!("{name}: {answered:?}"))
        .collect()
}

/// An account of group 1's in database 1, holding a position and an
/// attribute, and a partition of group 0's in database 0 to move it to.
pub(super) async fn placed(h: &TwoDatabases, tag: &str) -> (String, String, String) {
    let (from, to) = (partition_of(1, 1), partition_of(0, 3));
    let account = accounts_in(tag, &from, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    write_once(&h.one.0, &account, 2).await.unwrap();
    (account, from, to)
}

/// Closed in its partition toward another database's, its row in the record
/// not switched yet: the record names where it closed, whose database holds
/// all of it, so each read of it is answered there, by either group's member.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_closed_and_not_switched_yet_is_read_where_the_record_holds_it() {
    let h = blocking(two_databases);
    let (account, from, to) = placed(&h, "ACC-ONE-CLOSED").await;
    stopped_after_its_close(&h, 1, &account, &from, &to).await;
    for member in [&h.zero, &h.one] {
        let wrong = blocking(|| wrong(member.1.as_ref(), &account));
        assert!(wrong.is_empty(), "{wrong:?}");
    }
    blocking(move || drop(h));
}

/// Switched in the record and not opened yet: the database the record names
/// holds nothing of it. Refused within the hold, to be asked again, naming
/// the account and its move -- never empty, and never answered from another
/// database found by asking all. A read that waits is answered once the open
/// is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_switched_and_not_opened_yet_is_refused_by_name_then_read_once_opened() {
    let h = Arc::new(blocking(two_databases));
    let (account, _, to) = placed(&h, "ACC-ONE-SWITCHED").await;
    points::arm(
        "book.account.switched",
        &account,
        Arc::new(|_| Err("its member stopped after the switch".into())),
    );
    let stopped = moved_by_request(&h, 1, &account, &to).await;
    points::disarm("book.account.switched", &account);
    assert!(stopped.is_err(), "stopped after its switch: {stopped:?}");
    for member in [&h.zero, &h.one] {
        let began = Instant::now();
        let read = blocking(|| member.1.book(&account).map(|book| book.entries.len()));
        assert!(
            matches!(&read, Err(StoreError::Unavailable(why))
                if why.contains(&account) && why.contains("move") && why.contains(&to)),
            "refused, naming the account and its move: {read:?}"
        );
        assert!(began.elapsed() < Duration::from_secs(10), "within the hold");
    }
    // One that waits meanwhile is answered.
    let waiting = {
        let (h, account) = (h.clone(), account.clone());
        tokio::task::spawn_blocking(move || h.zero.1.book(&account).map(|book| book.entries.len()))
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        blocking(|| swept_until_opened(&h, &account, &to)),
        "opened in {to}"
    );
    let waited = waiting.await.unwrap();
    assert!(matches!(waited, Ok(entries) if entries > 0), "{waited:?}");
    let wrong = blocking(|| wrong(h.one.1.as_ref(), &account));
    assert!(wrong.is_empty(), "{wrong:?}");
    blocking(move || drop(h));
}

/// The account's partition moved to the other database between a read's
/// look at where it is and the read: made again there, once, by the map read
/// again, and never answered from what the partition left behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_of_an_account_whose_partition_moves_under_it_is_made_again_where_it_went() {
    let h = Arc::new(blocking(two_databases_handing_opens));
    let partition = partition_of(0, 3);
    let account = accounts_in("ACC-ONE-MOVED", &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    write_once(&h.zero.0, &account, 1).await.unwrap();
    let before = blocking(|| h.zero.1.book(&account)).unwrap().entries.len();
    let looks = Arc::new(AtomicU64::new(0));
    let (inner, looked) = (Arc::downgrade(&h), looks.clone());
    let (moving, of) = (partition.clone(), account.clone());
    let runtime = tokio::runtime::Handle::current();
    points::arm(
        "book.read.held",
        &account,
        Arc::new(move |_: &str| {
            if looked.fetch_add(1, Ordering::SeqCst) == 0 {
                let h = inner.upgrade().expect("the book");
                h.mover.begin(&moving);
                let moved = h.mover.run(&moving, 1, &Asked::default());
                assert!(matches!(moved, Ok(Ended::Moved(_))), "{moved:?}");
                // Written on where it went, so what it left is short.
                runtime
                    .block_on(write_once(&h.one.0, &of, 2))
                    .expect("written where it went");
            }
            Ok(())
        }),
    );
    let read = blocking(|| h.zero.1.book(&account).map(|book| book.entries.len()));
    points::disarm("book.read.held", &account);
    assert_eq!(read.unwrap(), before + 1, "whole, where it went");
    assert_eq!(looks.load(Ordering::SeqCst), 2, "made again once");
    blocking(move || drop(h));
}

/// The database the record names for its partition holds no open head of it:
/// refused naming the partition, never answered from what is there.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_whose_partition_has_no_open_head_at_home_is_refused_by_name() {
    let h = blocking(two_databases);
    let (account, from, _) = placed(&h, "ACC-ONE-SHUT").await;
    blocking(|| {
        let mut client = postgres::Client::connect(&h.urls[1], postgres::NoTls).unwrap();
        let shut = client.execute(
            "UPDATE book_partition_head SET state = 'let-go' WHERE partition = $1",
            &[&from],
        );
        assert_eq!(shut.unwrap(), 1);
    });
    let read = blocking(|| h.zero.1.book(&account).map(|book| book.entries.len()));
    assert!(
        matches!(&read, Err(StoreError::Unavailable(why)) if why.contains(&from)),
        "{read:?}"
    );
    blocking(move || drop(h));
}

/// The head a read's `read_after` waits on, of a partition moved since this
/// member's map was read: the one written where the record names it now, the
/// map read again -- never where it closed in the database the map still
/// names, which a read after a later write would wait on in vain.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_head_a_read_after_waits_on_is_read_where_a_partition_went_past_a_stale_map() {
    let (closed, head) = head_past_a_stale_map("ACC-ONE-AFTER", 0).await;
    assert!(head > closed, "written where it went: {head}, {closed}");
}

/// What the partition left behind further on than where it is written now,
/// as a failover there that lost its end leaves it: the head it is written
/// at is the one answered. Before, the higher of the two was, of a lineage
/// the partition does not have.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_head_a_read_after_waits_on_is_never_a_let_go_copys_past_the_partitions_own() {
    let (closed, head) = head_past_a_stale_map("ACC-ONE-LINEAGE", 50).await;
    assert!(closed > head, "past where it went: {closed}, {head}");
}

/// A partition moved and written on past a member's map, its let-go head
/// put `further` on: the member answers the head where it went. The two.
async fn head_past_a_stale_map(tag: &str, further: i64) -> (u64, u64) {
    let h = Arc::new(blocking(two_databases_handing_opens));
    let partition = partition_of(0, 3);
    let account = accounts_in(tag, &partition, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    write_once(&h.zero.0, &account, 1).await.unwrap();
    let view = blocking(|| {
        let groups = meridian_changes::groups::Groups::new(0, 2).unwrap();
        let stores = super::super::reading(&h, groups);
        PostgresStore::read_owners_from(&stores).unwrap();
        meridian_bor::spread::Spread::new(stores, groups)
    });
    blocking(|| {
        h.mover.begin(&partition);
        let moved = h.mover.run(&partition, 1, &Asked::default());
        assert!(matches!(moved, Ok(Ended::Moved(_))), "{moved:?}");
    });
    write_once(&h.one.0, &account, 2).await.unwrap();
    assert_eq!(view.of(&partition), 0, "its map names where it was");
    blocking(|| {
        let mut left = postgres::Client::connect(&h.urls[0], postgres::NoTls).unwrap();
        let put = "UPDATE book_partition_head SET sequence = sequence + $2 WHERE partition = $1";
        left.execute(put, &[&partition, &further]).unwrap();
    });
    let at = |d: u32| blocking(|| view.database(d).heads()).unwrap()[&partition];
    let (closed, head) = (at(0), at(1));
    let heads = blocking(|| view.heads_of(std::slice::from_ref(&partition))).unwrap();
    assert_eq!(heads, [(partition.clone(), head)].into());
    assert_eq!(view.of(&partition), 1, "the map read again");
    blocking(move || drop((view, h)));
    (closed.sequence, head.sequence)
}

/// An act on an account committed once its book was read for a listing of
/// lifecycle events, and before the next account's is: past the mark the
/// listing is answered at, so a caller asking again since that mark is given
/// what it made. Before, the mark was read last, and past it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_listing_of_lifecycle_events_is_marked_before_its_books_are_read() {
    use meridian_domain::v1::{ListLifecycleEventsReply, ListLifecycleEventsRequest};
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 3);
    let mut held = accounts_in("ACC-MARKED", &partition, 2, &h.zero.0, h.zero.1.as_ref()).await;
    held.sort();
    let (first, last) = (held[0].clone(), held[1].clone());
    let head = |h: &TwoDatabases| {
        let heads = h.zero.1.heads_of(std::slice::from_ref(&partition)).unwrap();
        heads[&partition].sequence
    };
    let before = blocking(|| head(&h));
    let (inner, runtime) = (Arc::downgrade(&h), tokio::runtime::Handle::current());
    let ran = Arc::new(AtomicBool::new(false));
    let once = ran.clone();
    points::arm(
        "book.read.held",
        &last,
        Arc::new(move |_: &str| {
            if !once.swap(true, Ordering::SeqCst) {
                let h = inner.upgrade().expect("the book");
                let wrote = runtime.block_on(write_once(&h.zero.0, &first, 1));
                wrote.expect("written within the listing");
            }
            Ok(())
        }),
    );
    let asked = ListLifecycleEventsRequest::default();
    let kind = meridian_bor::service::LIST_LIFECYCLE_EVENTS;
    let listed = send(&h.zero.0, kind, &asked, Some(PERSON)).await;
    points::disarm("book.read.held", &last);
    let listed = ListLifecycleEventsReply::decode(&listed.unwrap()[..]).unwrap();
    assert!(ran.load(Ordering::SeqCst), "written within the listing");
    assert_eq!(blocking(|| head(&h)), before + 1);
    let mark = meridian_bor::store::mark_of(listed.watermark.as_ref()).unwrap();
    assert_eq!(
        mark.get(&partition).map(|at| at.sequence),
        Some(before),
        "{mark:?}"
    );
    blocking(move || drop(h));
}
