//! The failover harness's read of what each database of the book keeps of
//! the write driver (e2e/failover/kept_book.sql, run.py's `KEPT_SQL`), read
//! here against the book's own move of an account between databases: a key
//! is held only in the one database that serves its account (PR 257, run
//! 51527790962).

use super::*;
use meridian_bor::order_service::PROPOSE_ORDER;
use std::collections::BTreeSet;

/// The harness's own file, compiled in: the image CI runs these tests from
/// holds no `e2e` but what its build is given (Dockerfile.rust's `base`),
/// so a file it lacks fails the build and not a test.
const KEPT_BOOK: &str = include_str!("../../../../e2e/failover/kept_book.sql");

/// The harness's read of `table` in the database at `url`: the keys it
/// counts held there (`home`), and how many it read in all.
fn kept(url: &str, table: &str, key: &str) -> (BTreeSet<String>, usize) {
    let sql: String = KEPT_BOOK
        .lines()
        .filter(|line| !line.starts_with("--"))
        .collect::<Vec<_>>()
        .join(" ")
        .replace("{table}", table)
        .replace("{key}", key);
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    let rows: Vec<String> = client
        .query(&sql, &[])
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    let home = rows
        .iter()
        .filter_map(|line| line.strip_suffix("|home"))
        .map(str::to_string)
        .collect();
    (home, rows.len())
}

/// Two databases, a member of each writer group over both, and one of the
/// driver's accounts with three orders in a partition of group 1's, in
/// database 1, closed toward a partition of group 0's, in database 0: its
/// open not made yet.
struct Closed {
    urls: Vec<Scratch>,
    /// The book's ownership record, kept as long as its members are.
    _record: std::sync::OnceLock<Scratch>,
    bus_zero: Arc<Bus>,
    account: String,
    from: String,
    request: MoveAccountRequest,
    orders: BTreeSet<String>,
}

async fn closed_toward_the_first_database() -> Closed {
    use meridian_changes::groups::Groups;
    let record = std::sync::OnceLock::new();
    let urls: Vec<Scratch> = blocking(|| {
        (0..2)
            .map(|_| {
                let (url, migrated) = isolated();
                migrated.make_partitions(4).unwrap();
                url
            })
            .collect()
    });
    let spread = |group: u32| {
        let groups = Groups::new(group, 2).unwrap();
        let stores = urls
            .iter()
            .map(|url| {
                Arc::new(
                    PostgresStore::connect(url, 4)
                        .unwrap()
                        .with_groups(groups)
                        .with_partitions(4),
                )
            })
            .collect();
        Arc::new(placing::recorded_book(&record, stores, groups))
    };
    let (zero, one) = blocking(|| (spread(0), spread(1)));
    let groups = Groups::new(0, 2).unwrap();
    let account = (0..)
        .map(|n| unique(&format!("ACC-DRIVE-KEPT-{n}")))
        .find(|account| groups.owner(&meridian_bor::store::placement_of(account, 4)) == 1)
        .unwrap();
    let from = blocking(|| one.place_first(&account, &account)).unwrap();
    let to = (0..4)
        .map(meridian_bor::store::partition_named)
        .find(|partition| groups.owner(partition) == 0)
        .unwrap();
    let bus = |name: &str, store: Arc<meridian_bor::spread::Spread>| {
        let bus = Arc::new(Bus::single(
            name,
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::SystemClock),
        ));
        serve(bus.clone(), store, bus.clock());
        resolving_equities(&bus);
        bus
    };
    let (bus_zero, bus_one) = (bus("kept-0", zero), bus("kept-1", one));
    meridian_domain::money::learn("USD", "INS-CASH-USD");
    open(&bus_one, &account, "INS-AAPL").await;
    let mut orders = BTreeSet::new();
    for _ in 0..3 {
        let proposal = ProposeOrderRequest {
            account_id: account.clone(),
            instrument_id: "INS-AAPL".into(),
            sleeve: "core".into(),
            side: Side::Buy as i32,
            quantity: d("10"),
            order_type: OrderType::Limit as i32,
            limit_price: usd("227.50"),
            time_in_force: TimeInForce::GoodTillCancelled as i32,
            idempotency_key: unique("kept"),
            ..Default::default()
        };
        let made = send_order(&bus_one, PROPOSE_ORDER, &proposal, Some(PERSON), None)
            .await
            .unwrap();
        orders.insert(
            OrderReply::decode(&made[..])
                .unwrap()
                .order
                .unwrap()
                .order_id,
        );
    }
    let request = MoveAccountRequest {
        account_id: account.clone(),
        target_partition: to,
        reason: "the harness's read of what is kept".into(),
        idempotency_key: String::new(),
    };
    // The close, by group 1 in its database; its open is group 0's.
    let handed = send(
        &bus_one,
        meridian_bor::moves::MOVE_ACCOUNT,
        &request,
        Some(PERSON),
    )
    .await;
    assert!(handed.is_err(), "the open is the new partition's group's");
    Closed {
        urls,
        _record: record,
        bus_zero,
        account,
        from,
        request,
        orders,
    }
}

/// An account moved into a database whose head of the partition it left is
/// one a move let go: every row the move copied keeps that partition's
/// label, and each is held there, the database that serves the account.
/// Before, the read judged a row by the head of its own label, and counted
/// every one a copy left behind: lost, in no database.
///
/// The head is let go here by its state alone, as a partition's move home
/// leaves it (M2 4.2 step 2), in place of that move.
#[tokio::test(flavor = "multi_thread")]
async fn an_account_moved_into_a_database_that_let_its_old_partition_go_is_held_there() {
    let h = closed_toward_the_first_database().await;
    send(
        &h.bus_zero,
        meridian_bor::moves::MOVE_ACCOUNT,
        &h.request,
        Some(PERSON),
    )
    .await
    .unwrap();
    let (urls, from, orders) = (h.urls.clone(), h.from.clone(), h.orders.clone());
    blocking(move || {
        let read = |d: usize| kept(&urls[d], "book_order", "order_id");
        assert_eq!(read(0), (orders.clone(), 3), "held where the account is");
        assert_eq!(read(1).0, BTreeSet::new(), "let go where it left");
        let mut client = postgres::Client::connect(&urls[0], postgres::NoTls).unwrap();
        let labelled: i64 = client
            .query_one(
                "SELECT count(*) FROM book_order WHERE partition = $1",
                &[&from],
            )
            .unwrap()
            .get(0);
        assert_eq!(labelled, 3, "each copied row keeps its old label");
        let let_go = client
            .execute(
                "UPDATE book_partition_head SET state = 'let-go' WHERE partition = $1",
                &[&from],
            )
            .unwrap();
        assert_eq!(let_go, 1);
        assert_eq!(
            read(0),
            (orders, 3),
            "held in the database that serves the account, whatever its rows' old partition is there"
        );
    });
}

/// A source that closed the account and has not let it go keeps every row,
/// and the target the account is now served in lost one: that key is held
/// in no database. Before, the source's rows read at home by their old
/// partition's head, open there, and the lost key read as held.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_the_target_lost_is_not_held_by_the_source_that_closed_its_account() {
    let h = closed_toward_the_first_database().await;
    let (urls, account, orders) = (h.urls.clone(), h.account.clone(), h.orders.clone());
    let lost = orders.iter().next().unwrap().clone();
    blocking(move || {
        let read = |d: usize| kept(&urls[d], "book_order", "order_id");
        // Closed and not opened: served in neither, held in neither.
        assert_eq!(read(1), (BTreeSet::new(), 3), "the source closed it");
        assert_eq!(read(0).1, 0);
        // The open's copy, its open's entry stood in for by the head it
        // moves, and one row of the copy lost in the target.
        let (target, source) = (
            PostgresStore::connect(&urls[0], 2).unwrap(),
            PostgresStore::connect(&urls[1], 2).unwrap(),
        );
        target.copy_account_from(&source, &account).unwrap();
        let mut client = postgres::Client::connect(&urls[0], postgres::NoTls).unwrap();
        client
            .execute(
                "UPDATE book_partition_head SET sequence = 1 WHERE sequence = 0 AND partition =
                    (SELECT partition FROM book_account WHERE account_id = $1)",
                &[&account],
            )
            .unwrap();
        assert_eq!(read(0), (orders.clone(), 3), "the target serves it, whole");
        client
            .execute("DELETE FROM book_order WHERE order_id = $1", &[&lost])
            .unwrap();
        let held: BTreeSet<String> = read(0).0.union(&read(1).0).cloned().collect();
        assert_eq!(read(1).1, 3, "the source still has every row");
        assert!(
            !held.contains(&lost),
            "{lost} is lost in the database that serves its account, and read as held"
        );
        assert_eq!(held.len(), 2);
    });
}
