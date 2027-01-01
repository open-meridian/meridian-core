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

/// `member`'s read naming `account`, `partition` moved under it and `then`
/// run, so where it is now is not read: as the bus carries it.
fn moved_then(
    h: &Arc<TwoDatabases>,
    (member, delivered): (&Spread, bool),
    (account, partition): (&str, &str),
    (back, then): (u64, impl Fn() + Send + Sync + 'static),
) -> String {
    let moves = partition_there_and_back(partition.to_string());
    let (inner, done) = (Arc::downgrade(h), AtomicBool::new(false));
    let armed = Arc::new(move |_: &str| {
        if !done.swap(true, Ordering::SeqCst) {
            moves(&inner.upgrade().expect("the book"), back);
            then();
        }
        Ok(())
    });
    points::arm("book.read.held", account, armed);
    let read = || named(member, account).map_err(|refused| refused.on_the_bus());
    let said = match delivered {
        true => asked::within_any(read),
        false => read(),
    };
    points::disarm("book.read.held", account);
    let said = said.expect_err("where it is now is not known");
    assert!(said.contains("where it is now could not be read"), "{said}");
    said
}

/// Its partition moved under the read, and the record silent since, so where
/// it is now is not known: told to ask again in words, and where it was
/// delivered with a retry-after; then answered once the record does.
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
        for (back, delivered) in [(0, true), (1, false)] {
            let falls = Arc::clone(&silent);
            let falls = move || falls.store(true, Ordering::SeqCst);
            let asked = (&*member, delivered);
            let said = moved_then(&h, asked, (&account, &partition), (back, falls));
            assert!(said.contains("ask again"), "{said}");
            if delivered {
                hold_ended(&said);
            }
            silent.store(false, Ordering::SeqCst);
            assert_eq!(named(&member, &account).expect("where it went"), before);
        }
    });
    blocking(move || drop(h));
}

/// The same with the record answering that it has no such function: asking
/// again ends that no more than it does where an account's own read meets
/// it, so neither the words nor a retry-after say it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_moved_under_with_the_records_function_gone_is_not_told_to_ask_again() {
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 3);
    let account = written("ACC-AGAIN-F", &partition, &h.zero).await.unwrap();
    blocking(|| {
        let url = h.record.to_string();
        let member = record::asking(&h, move || {
            postgres::Client::connect(&url, postgres::NoTls).map_err(|e| e.to_string())
        });
        let before = named(&member, &account).expect("read");
        let url = h.record.to_string();
        let gone = move || silence_told::run(&url, &renamed("ownership_list_items", "away"));
        let asked = (&*member, true);
        let said = moved_then(&h, asked, (&account, &partition), (0, gone));
        silence_told::run(&h.record, &renamed("away", "ownership_list_items"));
        assert!(
            said.contains("ownership_list_items") && said.contains("does not exist"),
            "{said}"
        );
        silence_told::stands(&said);
        assert!(!said.contains("ask again"), "{said}");
        assert_eq!(named(&member, &account).expect("where it went"), before);
    });
    blocking(move || drop(h));
}

fn renamed(from: &str, to: &str) -> String {
    format!("ALTER FUNCTION {from} RENAME TO {to}")
}

/// A partition whose record names one database after another under a read
/// of an account it holds no row of: refused as moved again the second time.
#[test]
fn a_read_whose_record_names_another_database_twice_is_told_to_ask_again_in_a_second() {
    let partition = partition_of(0, 3);
    let h = databases_placing(2, None, &[(partition.clone(), 1)]);
    let (account, url) = ("ACC-AGAIN-D", h.record.to_string());
    let mut record = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    meridian_changes::account::place(&mut record, account, &partition).unwrap();
    let names = |d: u32| {
        format!("UPDATE ownership_assignment SET database = {d} WHERE store = 'bor' AND item = '{partition}'")
    };
    // No map of its own: its first look goes to the partition's home.
    let member = record::asking(&h, {
        let url = url.clone();
        move || postgres::Client::connect(&url, postgres::NoTls).map_err(|e| e.to_string())
    });
    let (looks, moved, at) = (Arc::new(AtomicU64::new(0)), names(0), url.clone());
    let looked = Arc::clone(&looks);
    let armed = Arc::new(move |_: &str| {
        if looked.fetch_add(1, Ordering::SeqCst) == 1 {
            silence_told::run(&at, &moved);
        }
        Ok(())
    });
    points::arm("book.read.held", account, armed);
    let said = named(&member, account).map_err(|refused| refused.on_the_bus());
    points::disarm("book.read.held", account);
    let said = said.expect_err("moved again under it");
    hold_ended(&said);
    assert!(
        said.contains(&partition) && said.contains("moved again"),
        "{said}"
    );
    assert_eq!(looks.load(Ordering::SeqCst), 2, "nothing waited for");
    silence_told::run(&url, &names(1));
    assert_eq!(named(&member, account).expect("where it is"), 0);
}
