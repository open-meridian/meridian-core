//! A book taken back to fewer databases than the ownership record's
//! partitions are in (DL 2026-12-23, "A store of one database asks the
//! record too"): an account it does not reach is refused by name, never
//! begun again, and is as it was once the count is raised again.

use super::going::the_one_left;
use super::*;
use meridian_bor::store::{AttributesRead, FiguresRead, OrdersRead};
use meridian_bor::StoreError;

/// Refused, to be asked again, naming `named`, the database it is in and
/// the way back.
fn names_it<T: std::fmt::Debug>(what: &str, answered: Result<T, String>, named: &str) {
    match answered {
        Err(words) => assert!(
            words.contains(named)
                && words.contains("database 1")
                && words.contains("bor.databases"),
            "{what}: {words}"
        ),
        other => panic!("{what} of {named}: {other:?}"),
    }
}

/// Every read a caller makes of `account` alone, and of every account.
fn every_read_names_it(book: &dyn Store, account: &str) {
    // A read of every account names the first partition out of reach.
    let partition = "out of reach too";
    let said = |failed: StoreError| failed.to_string();
    let of = |named: &str| -> Vec<(&'static str, Result<(), String>)> {
        let account_id = named.to_string();
        let limit = 10;
        vec![
            (
                "the positions",
                book.positions(&PositionsRead {
                    scope: Scope::Everything,
                    account_id: account_id.clone(),
                    since: None,
                    business_date: String::new(),
                    at: None,
                    limit,
                    cursor: String::new(),
                })
                .map(|_| ())
                .map_err(said),
            ),
            (
                "the figures",
                book.figures(&FiguresRead {
                    scope: Scope::Everything,
                    account_id: account_id.clone(),
                    agreement: None,
                    from_date: String::new(),
                    to_date: String::new(),
                    since: None,
                    at: None,
                    limit,
                    cursor: String::new(),
                })
                .map(|_| ())
                .map_err(said),
            ),
            (
                "the attributes",
                book.attributes(&AttributesRead {
                    scope: Scope::Everything,
                    account_id: account_id.clone(),
                    since: None,
                    limit,
                    cursor: String::new(),
                })
                .map(|_| ())
                .map_err(said),
            ),
            (
                "the orders",
                book.orders(&OrdersRead {
                    scope: Scope::Everything,
                    account_id,
                    since: None,
                    limit,
                    cursor: String::new(),
                    execution_state: 0,
                })
                .map(|_| ())
                .map_err(said),
            ),
        ]
    };
    names_it("the journal", book.journal(account).map_err(said), account);
    names_it(
        "the book",
        book.book(account).map(|_| ()).map_err(said),
        account,
    );
    let health = book.book_health(Some(account), "", 10);
    names_it("its health", health.map(|_| ()).map_err(said), account);
    for (what, answered) in of(account) {
        names_it(what, answered, account);
    }
    for (what, answered) in of("") {
        names_it(what, answered, partition);
    }
    names_it("every account", book.accounts().map_err(said), partition);
    let holding = book.accounts_holding("INS-AAPL").map_err(said);
    names_it("the accounts holding", holding, partition);
    names_it(
        "the instruments",
        book.instruments_held().map_err(said),
        partition,
    );
    let health = book.book_health(None, "", 10);
    names_it("the health", health.map(|_| ()).map_err(said), partition);
}

/// Two databases and two groups taken back to one of each, an account left
/// in database 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_in_a_database_the_book_no_longer_runs_is_refused_by_name_until_it_does() {
    let h = blocking(|| databases(2, None));
    let partition = partition_of(1, 1);
    let account = accounts_in("ACC-back", &partition, 1, &h.one.0, h.one.1.as_ref()).await;
    write_once(&h.one.0, &account[0], 0).await.unwrap();
    let journal = |book: &dyn Store| blocking(|| book.journal(&account[0]).unwrap().len());
    let before = journal(h.one.1.as_ref());
    assert!(before > 0);
    let heads = || -> Vec<u64> {
        blocking(|| heads_of(&h.urls, &partition))
            .iter()
            .map(|tip| tip.head)
            .collect()
    };
    let stood = heads();
    let (left, spread) = blocking(|| the_one_left(&h.urls[..1], &h.record));
    let store = spread.database(0).clone();
    blocking(|| every_read_names_it(store.as_ref(), &account[0]));
    blocking(|| every_read_names_it(spread.as_ref(), &account[0]));
    let alone = blocking(|| wired_with(store.clone())).0;
    for bus in [&left, &alone] {
        names_it(
            "a write",
            write_once(bus, &account[0], 1).await,
            &account[0],
        );
    }
    assert_eq!(heads(), stood);
    let begun: i64 = blocking(|| {
        postgres::Client::connect(&h.urls[0], postgres::NoTls)
            .unwrap()
            .query_one(
                "SELECT count(*) FROM book_account WHERE account_id = $1",
                &[&account[0]],
            )
            .unwrap()
            .get(0)
    });
    assert_eq!(begun, 0, "no row of it is begun in database 0");
    // What it does run is placed, written and read, beside it.
    let ours = partition_of(0, 0);
    let beside = accounts_in("ACC-beside", &ours, 1, &left, spread.as_ref()).await;
    write_once(&left, &beside[0], 0).await.unwrap();
    assert!(!blocking(|| store.journal(&beside[0])).unwrap().is_empty());
    // Raised again: as it was, and written on.
    assert_eq!(journal(h.one.1.as_ref()), before);
    write_once(&h.one.0, &account[0], 1).await.unwrap();
    assert_eq!(journal(h.one.1.as_ref()), before + 1);
    blocking(move || drop((h, left, alone, spread, store)));
}

/// An account an older binary began again in the database left, before it
/// asked the record: its second book is never answered nor written as the
/// account's. It is refused, naming where the record holds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_an_older_binary_began_again_is_not_read_as_the_account() {
    let h = blocking(|| databases(2, None));
    let partition = partition_of(1, 1);
    let account = accounts_in("ACC-twice", &partition, 1, &h.one.0, h.one.1.as_ref()).await;
    write_once(&h.one.0, &account[0], 0).await.unwrap();
    let (left, spread) = blocking(|| the_one_left(&h.urls[..1], &h.record));
    let store = spread.database(0).clone();
    blocking(|| {
        postgres::Client::connect(&h.urls[0], postgres::NoTls)
            .unwrap()
            .execute(
                "INSERT INTO book_account (account_id, partition) VALUES ($1, $2)",
                &[&account[0], &partition_of(0, 0)],
            )
            .unwrap()
    });
    let read = blocking(|| store.journal(&account[0]));
    names_it("the journal", read.map_err(|e| e.to_string()), &account[0]);
    names_it(
        "a write",
        write_once(&left, &account[0], 1).await,
        &account[0],
    );
    blocking(move || drop((h, left, spread, store)));
}
