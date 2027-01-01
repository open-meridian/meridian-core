//! A read whose account, or whose partition, moved again under its second
//! try: refused UNAVAILABLE with a retry-after of a second and in its own
//! words, however it was asked, with nothing waited for (CTO 1228f, 1). Asked
//! again, it is answered where the account is by then.

use super::super::placing::moved_by_request;
use super::super::silent::record;
use super::*;
use meridian_bor::partition_moves::{Asked, Ended};
use meridian_changes::moves::points;
use std::sync::atomic::AtomicBool;

type Count = fn(&Spread, &str) -> Result<usize, StoreError>;

/// `count` of `account` by group 0's member, delivered by the broker and
/// not, `moves` run under its first two looks, at `point`: refused as moved
/// again, naming `named`, and then answered whole.
fn moved_again(
    h: &Arc<TwoDatabases>,
    (point, key): (&'static str, &str),
    count: Count,
    (account, named): (&str, &str),
    moves: impl Fn(&TwoDatabases, u64) + Clone + Send + Sync + 'static,
) {
    let before = count(&h.zero.1, account).expect("read");
    assert!(before > 0, "{account} is read");
    for delivered in [true, false] {
        let looks = Arc::new(AtomicU64::new(0));
        let (inner, looked, moves) = (Arc::downgrade(h), looks.clone(), moves.clone());
        let armed = Arc::new(move |_: &str| {
            let look = looked.fetch_add(1, Ordering::SeqCst);
            if look < 2 {
                moves(&inner.upgrade().expect("the book"), look);
            }
            Ok(())
        });
        points::arm(point, key, armed);
        let read = || count(&h.zero.1, account).map_err(|refused| refused.on_the_bus());
        let read = match delivered {
            true => asked::within_any(read),
            false => read(),
        };
        points::disarm(point, key);
        let said = read.expect_err("moved again under it");
        hold_ended(&said);
        assert!(said.contains(named) && said.contains("ask again"), "{said}");
        assert!(!said.contains("the book is unavailable"), "{said}");
        // A hold's wait would have looked again.
        assert_eq!(looks.load(Ordering::SeqCst), 2, "nothing waited for");
        let now = count(&h.zero.1, account).expect("where it is now");
        assert!(now >= before, "{now} after {before}");
        assert_eq!(now, count(&h.one.1, account).expect("its owner's"));
    }
}

/// The account's own move, to the other database and back.
fn there_and_back(
    account: &str,
    from: String,
    to: String,
) -> impl Fn(&TwoDatabases, u64) + Clone + Send + Sync + 'static {
    let (runtime, account) = (tokio::runtime::Handle::current(), account.to_string());
    move |h, look| {
        let (group, target) = [(1, &to), (0, &from)][look as usize];
        let moved = runtime.block_on(moved_by_request(h, group, &account, target));
        moved.expect("moved and opened");
    }
}

/// Its partition's, likewise.
fn partition_there_and_back(
    partition: String,
) -> impl Fn(&TwoDatabases, u64) + Clone + Send + Sync + 'static {
    move |h, look| {
        h.mover.begin(&partition);
        let (target, opener) = [(1, &h.one), (0, &h.zero)][look as usize];
        let moved = h.mover.run(&partition, target, &Asked::default());
        assert!(matches!(moved, Ok(Ended::Moved(_))), "{moved:?}");
        let opened = opener.1.database(target).open_from_record(&partition);
        assert!(opened.is_ok(), "{opened:?}");
    }
}

/// An account of `partition`, `member`'s, written once.
async fn written(
    tag: &str,
    partition: &str,
    member: &(Arc<Bus>, Arc<Spread>),
) -> Result<String, String> {
    let account = accounts_in(tag, partition, 1, &member.0, member.1.as_ref())
        .await
        .remove(0);
    write_once(&member.0, &account, 1).await.map(|_| account)
}

/// Its entries, by a read naming it.
fn named(book: &Spread, account: &str) -> Result<usize, StoreError> {
    Ok(book.book(account)?.entries.len())
}

/// How often a read of every account lists it.
fn listed(book: &Spread, account: &str) -> Result<usize, StoreError> {
    let accounts = book.accounts()?;
    Ok(accounts.iter().filter(|held| *held == account).count())
}

/// Before, in words alone, as a book that is unavailable.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_of_an_account_that_moves_twice_under_it_is_told_to_ask_again_in_a_second() {
    let h = Arc::new(blocking(two_databases));
    let (from, to) = (partition_of(1, 1), partition_of(0, 3));
    let account = written("ACC-AGAIN-ONE", &from, &h.one).await.unwrap();
    let moves = there_and_back(&account, from, to);
    let at = ("book.read.held", account.as_str());
    blocking(|| moved_again(&h, at, named, (&account, &account), moves));
    blocking(move || drop(h));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_of_an_account_whose_partition_moves_twice_under_it_is_told_to_ask_again() {
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 3);
    let account = written("ACC-AGAIN-P", &partition, &h.zero).await.unwrap();
    let moves = partition_there_and_back(partition.clone());
    let at = ("book.read.held", account.as_str());
    blocking(|| moved_again(&h, at, named, (&account, &partition), moves));
    blocking(move || drop(h));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_of_every_account_one_moves_within_twice_is_told_to_ask_again_in_a_second() {
    let h = Arc::new(blocking(two_databases));
    let (from, to) = (partition_of(1, 1), partition_of(0, 3));
    let account = written("ACC-AGAIN-ALL", &from, &h.one).await.unwrap();
    let moves = there_and_back(&account, from, to);
    let at = ("book.read.database", "0");
    blocking(|| moved_again(&h, at, listed, (&account, &account), moves));
    blocking(move || drop(h));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_of_every_account_a_partition_moves_within_twice_is_told_to_ask_again() {
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 3);
    let account = written("ACC-AGAIN-PS", &partition, &h.zero).await.unwrap();
    let moves = partition_there_and_back(partition.clone());
    let at = ("book.read.shared", "book");
    blocking(|| moved_again(&h, at, listed, (&account, &partition), moves));
    blocking(move || drop(h));
}

/// Its partition moved under the read, and the record silent since, so where
/// it is now is not known: told so too, and answered once the record does.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_moved_under_with_the_record_silent_is_told_to_ask_again_however_it_was_asked() {
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 3);
    let account = written("ACC-AGAIN-R", &partition, &h.zero).await.unwrap();
    blocking(|| {
        let (url, silent) = (h.record.to_string(), Arc::new(AtomicBool::new(false)));
        let told = Arc::clone(&silent);
        let member = record::asking(&h, move || match told.load(Ordering::SeqCst) {
            true => Err("no route to host".into()),
            false => postgres::Client::connect(&url, postgres::NoTls).map_err(|e| e.to_string()),
        });
        let before = named(&member, &account).expect("read");
        let moves = partition_there_and_back(partition.clone());
        let (inner, falls) = (Arc::downgrade(&h), Arc::clone(&silent));
        let armed = Arc::new(move |_: &str| {
            if !falls.swap(true, Ordering::SeqCst) {
                moves(&inner.upgrade().expect("the book"), 0);
            }
            Ok(())
        });
        points::arm("book.read.held", &account, armed);
        let said = named(&member, &account).map_err(|refused| refused.on_the_bus());
        points::disarm("book.read.held", &account);
        let said = said.expect_err("where it is now is not known");
        hold_ended(&said);
        assert!(said.contains("could not be read"), "{said}");
        silent.store(false, Ordering::SeqCst);
        assert_eq!(named(&member, &account).expect("where it went"), before);
    });
    blocking(move || drop(h));
}
