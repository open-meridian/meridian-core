//! A book taken back to fewer databases than the ownership record's
//! partitions are in (DL 2026-12-23, "A store of one database asks the
//! record too"): an account it does not reach is refused by name, never
//! begun again, and is as it was once the count is raised again.

use super::going::the_one_left;
use super::*;
use meridian_bor::store::{AttributesRead, FiguresRead, InstructionsRead, OrdersRead};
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
    let instructions = book.instructions(&InstructionsRead {
        since: None,
        limit: 10,
        cursor: String::new(),
    });
    names_it(
        "the instructions",
        instructions.map(|_| ()).map_err(said),
        partition,
    );
    names_it(
        "the live orders' instruments",
        book.live_order_instruments().map_err(said),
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

/// An order proposed in `account` for `instrument` through `bus`.
async fn proposed(bus: &Bus, account: &str) -> String {
    let proposal = ProposeOrderRequest {
        account_id: account.to_string(),
        instrument_id: "INS-AAPL".into(),
        sleeve: "core".into(),
        side: Side::Buy as i32,
        quantity: d("10"),
        order_type: OrderType::Limit as i32,
        limit_price: usd("227.50"),
        time_in_force: TimeInForce::GoodTillCancelled as i32,
        idempotency_key: unique("propose"),
        ..Default::default()
    };
    let made = send_order(
        bus,
        meridian_bor::order_service::PROPOSE_ORDER,
        &proposal,
        Some(PERSON),
        None,
    );
    OrderReply::decode(&made.await.unwrap()[..])
        .unwrap()
        .order
        .unwrap()
        .order_id
}

/// The count of live orders on provisional records is of every account's:
/// refused by name while one is out of reach, never a number short; and so
/// is whether an order is in a block already, never taken for no. A record
/// in a database it does run is found, though those before it hold none.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_total_is_refused_and_a_record_found_while_an_account_is_out_of_reach() {
    use meridian_bor::booking_service::{member_views, READ_LOCAL_RECORD_ORDERS};
    use meridian_bor::store::Record;
    let past = partition_of(0, 1);
    let placed = [(past.clone(), 2)];
    let h = blocking(|| databases_placing(3, None, &placed));
    let account = accounts_in("ACC-past", &past, 1, &h.zero.0, h.zero.1.as_ref()).await;
    let ours = partition_of(1, 1);
    let beside = accounts_in("ACC-ours", &ours, 1, &h.one.0, h.one.1.as_ref()).await;
    let order = proposed(&h.one.0, &beside[0]).await;
    let (left, spread) = blocking(|| the_one_left(&h.urls[..2], &h.record));
    let said = |failed: StoreError| failed.to_string();
    assert_eq!(
        blocking(|| spread.owner(Record::Order, &order)).map_err(said),
        Ok(Some(beside[0].clone())),
        "an order in database 1, which it runs"
    );
    let nowhere = blocking(|| spread.owner(Record::Order, "ORD-nowhere")).map_err(said);
    let setting = send(
        &left,
        READ_LOCAL_RECORD_ORDERS,
        &ReadLocalRecordOrdersRequest::default(),
        Some(PERSON),
    )
    .await
    .map(|_| ());
    let members = [order];
    let member = blocking(|| member_views(spread.as_ref(), &members)).map_err(said);
    for (what, answered) in [
        ("an order not found", nowhere.map(|_| ())),
        ("the blocks a member may be in", member.map(|_| ())),
        ("the setting's count", setting),
        (
            "the book",
            blocking(|| spread.book(&account[0]))
                .map(|_| ())
                .map_err(said),
        ),
    ] {
        match answered {
            Err(words) => assert!(
                words.contains(&past) && words.contains("database 2"),
                "{what}: {words}"
            ),
            other => panic!("{what}: {other:?}"),
        }
    }
    blocking(move || drop((h, left, spread)));
}

/// The conservation check compares accounts with each other: it is not made
/// while one is out of reach, whose half of a booking it would call lost,
/// in a finding kept for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_conservation_check_waits_while_an_account_is_out_of_reach() {
    let h = blocking(|| databases(2, None));
    let partition = partition_of(1, 1);
    accounts_in("ACC-half", &partition, 1, &h.one.0, h.one.1.as_ref()).await;
    let (left, spread) = blocking(|| the_one_left(&h.urls[..1], &h.record));
    let check = |member: &Arc<PostgresStore>, urls: &[Scratch]| {
        meridian_bor::postgres::conservation_once(
            Arc::clone(member),
            urls.iter().map(|url| url.to_string()).collect(),
            Arc::new(meridian_clock::SystemClock),
            Arc::new(std::sync::Mutex::new(Running::default())),
        )
    };
    let checked = check(spread.database(0), &h.urls[..1]).await;
    names_it("the check", checked, "out of reach too");
    let whole = check(h.one.1.database(0), &h.urls).await;
    assert_eq!(whole, Ok(()), "every account in reach");
    blocking(move || drop((h, left, spread)));
}
