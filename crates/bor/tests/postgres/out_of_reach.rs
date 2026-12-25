//! A book taken back to fewer databases than the ownership record's
//! partitions are in (DL 2026-12-23, "A store of one database asks the
//! record too"): an account it does not reach is refused by name, never
//! begun again, and is as it was once the count is raised again.

use super::going::the_one_left;
use super::*;
use meridian_bor::partition_moves::Ended;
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

/// An account it does reach, beside one it does not: its positions and its
/// figures by date, and at a watermark, are answered as those of now are.
/// Before, they were refused for the other's partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_dated_read_of_an_account_in_reach_is_answered_whatever_else_is_out_of_it() {
    let h = blocking(|| databases(2, None));
    let far = accounts_in(
        "ACC-far",
        &partition_of(1, 1),
        1,
        &h.one.0,
        h.one.1.as_ref(),
    )
    .await;
    write_once(&h.one.0, &far[0], 0).await.unwrap();
    let (left, spread) = blocking(|| the_one_left(&h.urls[..1], &h.record));
    let near = accounts_in("ACC-near", &partition_of(0, 0), 1, &left, spread.as_ref()).await;
    let heads = blocking(|| Store::heads(spread.as_ref())).unwrap();
    let one: Arc<dyn Store> = spread.database(0).clone();
    let both: [(&str, Arc<dyn Store>); 2] = [("the store", one), ("the book", spread.clone())];
    for (book, read) in both {
        for (business_date, at) in [("2026-12-31", None), ("", Some(heads.clone()))] {
            let read_of = |account: &str| {
                let positions = PositionsRead {
                    scope: Scope::Everything,
                    account_id: account.into(),
                    since: None,
                    business_date: business_date.into(),
                    at: at.clone(),
                    limit: 10,
                    cursor: String::new(),
                };
                let figures = FiguresRead {
                    scope: Scope::Everything,
                    account_id: account.into(),
                    agreement: None,
                    from_date: String::new(),
                    to_date: String::new(),
                    since: None,
                    at: at.clone(),
                    limit: 10,
                    cursor: String::new(),
                };
                let said = |failed: StoreError| failed.to_string();
                let held = blocking(|| read.positions(&positions));
                let stated = blocking(|| read.figures(&figures));
                (
                    held.map(|page| page.records.len()).map_err(said),
                    stated.map(|page| page.records.len()).map_err(said),
                )
            };
            let what = format!("{book}, by {business_date:?} at {at:?}");
            assert_eq!(read_of(&near[0]), (Ok(1), Ok(0)), "{what}");
            assert_eq!(read_of("ACC-none"), (Ok(0), Ok(0)), "{what}");
            let (positions, figures) = read_of(&far[0]);
            names_it(&what, positions, &far[0]);
            names_it(&what, figures, &far[0]);
            let (every, figures) = read_of("");
            names_it(&what, every, "out of reach too");
            names_it(&what, figures, "out of reach too");
        }
    }
    blocking(move || drop((h, left, spread)));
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

/// An account whose one entry states nothing of whether it waits for
/// compliance, as one the book held before contract v22.
fn stated_nothing(store: &dyn Store, account: &str) {
    use meridian_bor::decide::{set_attribute, Context};
    let request = SetAccountAttributeRequest {
        account_id: account.to_string(),
        attribute: Some(set_account_attribute_request::Attribute::WaitsForCompliance(false)),
        reason: "before v22".into(),
        idempotency_key: String::new(),
    };
    let ctx = Context {
        acting_for: PERSON.into(),
        ..Default::default()
    };
    store
        .act(account, "", "", &[], &mut |book, head| {
            let mut made = set_attribute(book, head, &ctx, &request)?;
            made.entry.body.states_waits = false;
            made.book.waits_stated = false;
            Ok(meridian_bor::store::Decided {
                entry: made.entry,
                book: made.book,
                changes: made.changes,
                reply: Vec::new(),
            })
        })
        .unwrap();
}

/// Work decided from each account alone, marking nothing done for the whole
/// book, goes on over the accounts in reach, and what it left is done once
/// the count is raised again. Work that compares accounts, or says the
/// whole book done, is refused by name.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn work_of_each_account_alone_goes_on_over_those_in_reach_and_the_rest_waits() {
    use meridian_bor::order_service::backfill_waits;
    let h = blocking(|| databases(2, None));
    let mut held = Vec::new();
    for (tag, partition) in [
        ("OLD-far", partition_of(1, 1)),
        ("OLD-near", partition_of(0, 0)),
    ] {
        let account = (0..)
            .map(|n| unique(&format!("{tag}-{n}")))
            .find(|a| meridian_bor::store::placement_of(a, 8) == partition)
            .unwrap();
        let (_, member) = if tag == "OLD-far" { &h.one } else { &h.zero };
        blocking(|| {
            member.place_first(&account, &account).unwrap();
            stated_nothing(member.as_ref(), &account);
        });
        held.push(account);
    }
    let [far, near] = [held[0].clone(), held[1].clone()];
    let (left, spread) = blocking(|| the_one_left(&h.urls[..1], &h.record));
    let backfilled = |store: &dyn Store, account: &str| {
        let journal = blocking(|| store.journal(account)).unwrap();
        let kind = "waits-for-compliance-backfilled";
        journal
            .iter()
            .filter(|entry| entry.meta.kind == kind)
            .count()
    };
    let reach = blocking(|| spread.accounts_in_reach()).unwrap();
    assert_eq!(reach.accounts, vec![near.clone()]);
    assert!(reach.left > 0, "the partitions it leaves are counted");
    // One begun again here by an older binary is left too.
    blocking(|| {
        postgres::Client::connect(&h.urls[0], postgres::NoTls)
            .unwrap()
            .execute(
                "INSERT INTO book_account (account_id, partition) VALUES ($1, $2)",
                &[&far, &partition_of(0, 0)],
            )
            .unwrap()
    });
    assert_eq!(blocking(|| spread.accounts_in_reach()).unwrap(), reach);
    blocking(|| {
        postgres::Client::connect(&h.urls[0], postgres::NoTls)
            .unwrap()
            .execute("DELETE FROM book_account WHERE account_id = $1", &[&far])
            .unwrap()
    });
    assert_eq!(blocking(|| backfill_waits(&left, spread.as_ref())), Ok(1));
    assert_eq!(backfilled(spread.as_ref(), &near), 1);
    assert_eq!(
        blocking(|| meridian_bor::factors::sweep(&left, spread.as_ref())),
        Ok(0)
    );
    // Work over accounts together, or that says the whole book done.
    let children =
        blocking(|| meridian_bor::booking_service::sweep_children(&left, spread.as_ref()));
    names_it("the child entries", children, "out of reach too");
    let income = blocking(|| meridian_bor::fixed_income_backfill::backfill(&left, spread.as_ref()));
    names_it("the fixed-income backfill", income, "out of reach too");
    let done = blocking(|| spread.book(meridian_bor::store::CONTROL_ACCOUNT)).unwrap();
    assert!(
        done.ledger
            .fixed_income_backfill
            .is_none_or(|(_, done)| !done),
        "never said done"
    );
    let released = send(
        &left,
        RELEASE_LIFECYCLE_EVENT,
        &ReleaseLifecycleEventRequest {
            event_id: "LCE-nowhere".into(),
            ..Default::default()
        },
        None,
    )
    .await;
    names_it(
        "a lifecycle release",
        released.map(|_| ()),
        "out of reach too",
    );
    // Raised again: the account left is done, the other not again.
    // Group 1's seat taken at the count raised, its items' heads with it.
    blocking(|| {
        postgres::Client::connect(&h.record, postgres::NoTls)
            .unwrap()
            .batch_execute(
                "SELECT ownership_seed_seat('bor', 2, 0, 1);
                 SELECT ownership_seed_seat('bor', 2, 1, 1)",
            )
            .unwrap();
        let (_, by) = placing::seat_taken(&h.record, 1, 2);
        Store::take_over(h.one.1.as_ref(), &by).expect("raised again");
        let stores: Vec<_> = (0..2).map(|d| h.one.1.database(d).clone()).collect();
        PostgresStore::read_owners_from(&stores).unwrap();
    });
    assert_eq!(
        blocking(|| backfill_waits(&h.one.0, h.one.1.as_ref())),
        Ok(1)
    );
    assert_eq!(backfilled(h.one.1.as_ref(), &far), 1);
    assert_eq!(backfilled(h.zero.1.as_ref(), &near), 1);
    blocking(move || drop((h, left, spread)));
}

/// An account whose partition moved to the other group's database, read by
/// a member whose count of writer groups was lowered since (DL 2026-12-23,
/// "A member whose counts differ", test 6): answered as its own writer
/// answers it, or refused; never as its old database left it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_moved_account_is_answered_rightly_or_refused_at_a_lowered_group_count() {
    let h = blocking(|| databases(2, None));
    let partition = partition_of(0, 0);
    let account = accounts_in("ACC-moved", &partition, 1, &h.zero.0, h.zero.1.as_ref()).await;
    write_once(&h.zero.0, &account[0], 0).await.unwrap();
    let read = |book: &dyn Store| -> [Result<String, String>; 4] {
        let account = account[0].as_str();
        let said = |failed: StoreError| failed.to_string();
        let positions = PositionsRead {
            scope: Scope::Everything,
            account_id: account.to_string(),
            since: None,
            business_date: String::new(),
            at: None,
            limit: 100,
            cursor: String::new(),
        };
        blocking(|| {
            [
                book.journal(account).map(|read| read.len().to_string()),
                book.positions(&positions).map(|read| format!("{read:?}")),
                book.orders(&OrdersRead {
                    scope: Scope::Everything,
                    account_id: account.to_string(),
                    since: None,
                    limit: 100,
                    cursor: String::new(),
                    execution_state: 0,
                })
                .map(|read| format!("{read:?}")),
                book.accounts().map(|every| format!("{:?}", every.len())),
            ]
            .map(|read| read.map_err(said))
        })
    };
    let first = read(h.zero.1.as_ref());
    let (ended, _) = blocking(|| super::moved_in::moved_counting_opens(&h, &partition, 1));
    assert!(matches!(ended, Ended::Moved(_)), "{ended:?}");
    write_once(&h.one.0, &account[0], 1).await.unwrap();
    let right = read(h.one.1.as_ref());
    assert!(right.iter().all(Result::is_ok), "{right:?}");
    assert_ne!(first[0], right[0], "written since");
    let (left, after) = blocking(|| the_one_left(&h.urls, &h.record));
    for (answered, right) in read(after.as_ref()).iter().zip(&right) {
        assert!(
            answered.is_err() || answered == right,
            "{answered:?}, not {right:?}"
        );
    }
    blocking(move || drop((h, left, after)));
}
