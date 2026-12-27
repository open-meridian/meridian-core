//! A database that answers a reader and that the reader has not begun
//! (M2 6.2; the CTO's ruling 1225x, 1): every read that can name an account
//! or a partition there is refused by name, to be asked again, though its
//! rows are there to read.

use super::super::placing::moved_by_request;
use super::*;
use meridian_bor::reader::ReaderStore;
use meridian_bor::spread::Spread;
use meridian_bor::store::*;
use meridian_changes::groups::Groups;
use meridian_changes::not_begun::{NotBegun, Silent};

/// A reader's two stores of `h`'s book, or its replicas', reading where its
/// partitions are in the record, and refusing what `left` holds.
fn reads(h: &TwoDatabases, left: &Arc<NotBegun>, replicas: bool) -> Arc<Spread> {
    let groups = Groups::new(0, 2).unwrap();
    let stores: Vec<Arc<PostgresStore>> = (h.urls.iter())
        .map(|url| {
            let store = PostgresStore::connect(url, 4).unwrap();
            Arc::new(store.with_groups(groups).with_partitions(8))
        })
        .collect();
    // Before its record is followed: it says how many databases there are.
    let spread = Spread::new(stores.clone(), groups);
    for store in &stores {
        let record = h.record.to_string();
        let open = move || {
            postgres::Client::connect(&record, postgres::NoTls).map_err(|failed| failed.to_string())
        };
        store.places_through_record(Arc::new(open), Arc::new(|| None));
        store.refuse_not_begun(left);
        store.look_out_of_reach().unwrap();
    }
    PostgresStore::read_owners_from(&stores).unwrap();
    Arc::new(match replicas {
        true => spread.over_replicas(),
        false => spread,
    })
}

type Said = Result<String>;

fn said<T: std::fmt::Debug>(answered: Result<T>) -> Said {
    answered.map(|answer| format!("{answer:?}"))
}

/// The pages of `account` alone, or where it is empty of every account
/// `scope` admits.
fn pages(book: &dyn Store, scope: &Scope, account: &str) -> Vec<(&'static str, Said)> {
    let (scope, account_id) = (|| scope.clone(), || account.to_string());
    let (limit, cursor) = (10, String::new);
    let positions = |business_date: &str, at: Option<Mark>| {
        said(book.positions(&PositionsRead {
            scope: scope(),
            account_id: account_id(),
            since: None,
            business_date: business_date.into(),
            at,
            limit,
            cursor: cursor(),
        }))
    };
    let figures = |at: Option<Mark>| {
        said(book.figures(&FiguresRead {
            scope: scope(),
            account_id: account_id(),
            agreement: None,
            from_date: String::new(),
            to_date: String::new(),
            since: None,
            at,
            limit,
            cursor: cursor(),
        }))
    };
    vec![
        ("positions", positions("", None)),
        ("positions by date", positions("2026-10-07", None)),
        ("positions at a mark", positions("", Some(Mark::new()))),
        ("figures", figures(None)),
        ("figures at a mark", figures(Some(Mark::new()))),
        (
            "breaks",
            said(book.breaks(&BreaksRead {
                scope: scope(),
                account_id: account_id(),
                states: Vec::new(),
                since: None,
                limit,
                cursor: cursor(),
            })),
        ),
        (
            "attributes",
            said(book.attributes(&AttributesRead {
                scope: scope(),
                account_id: account_id(),
                since: None,
                limit,
                cursor: cursor(),
            })),
        ),
        (
            "orders, placements and executions",
            said(
                book.orders(&OrdersRead {
                    scope: scope(),
                    account_id: account_id(),
                    since: None,
                    limit,
                    cursor: cursor(),
                    execution_state: 0,
                })
                .map(|page| page.orders),
            ),
        ),
        (
            "an order's history",
            said(book.order_history(&HistoryRead {
                scope: scope(),
                account_id: account_id(),
                order_id: "ORD-none".into(),
                limit,
                cursor: cursor(),
            })),
        ),
        (
            "locates",
            said(book.locates(&LocatesRead {
                scope: scope(),
                account_id: account_id(),
                since: None,
                limit,
                cursor: cursor(),
            })),
        ),
        (
            "bookings",
            said(book.bookings(&BookingsRead {
                scope: scope(),
                account_id: account_id(),
                since: None,
                state: 0,
                limit,
                cursor: cursor(),
            })),
        ),
        (
            "alerts",
            said(book.alerts(&AlertsRead {
                scope: scope(),
                account_id: account_id(),
                since: None,
                state: 0,
                kind: 0,
                limit,
                cursor: cursor(),
            })),
        ),
    ]
}

/// Each read a caller makes that names `account`, by its name here.
fn reads_naming(book: &dyn Store, account: &str) -> Vec<(&'static str, Said)> {
    let mut out = pages(book, &Scope::Everything, account);
    let whole: Mark = (0..8)
        .map(|n| (partition_named(n), (u64::MAX >> 1).into()))
        .collect();
    let entries = |book: meridian_bor::book::Book| book.entries.len();
    out.extend([
        ("the journal", said(book.journal(account))),
        ("the bodies", said(book.bodies(account, &["E-1".into()]))),
        ("the book", said(book.book(account).map(entries))),
        (
            "the book as of",
            said(book.book_as_of(account, &whole, None).map(entries)),
        ),
        ("its health", said(book.book_health(Some(account), "", 10))),
    ]);
    out
}

/// Each read that would leave the accounts of `partition` out, and its
/// changes.
fn reads_over(book: &dyn Store, partition: &str) -> Vec<(&'static str, Said)> {
    let mut out = pages(book, &Scope::Everything, "");
    let changes = book.read_changes(partition, 0, 1 << 20);
    let instructions = InstructionsRead {
        since: None,
        limit: 10,
        cursor: String::new(),
    };
    let nowhere = [
        Record::Order,
        Record::Placement,
        Record::ChangeRequest,
        Record::Locate,
        Record::Execution,
        Record::Booking,
        Record::Alert,
    ];
    out.extend(nowhere.map(|record| ("whose a record is", said(book.owner(record, "none")))));
    out.extend([
        (
            "the changes",
            match changes {
                Ok(page) => Ok(format!("{page:?}")),
                Err(meridian_changes::ReadError::Unavailable(why)) => {
                    Err(StoreError::Unavailable(why))
                }
                Err(other) => Ok(format!("{other:?}")),
            },
        ),
        ("every account", said(book.accounts())),
        ("every health", said(book.book_health(None, "", 10))),
        ("who holds", said(book.accounts_holding("INS-AAPL"))),
        ("the instruments", said(book.instruments_held())),
        ("the instructions", said(book.instructions(&instructions))),
        ("the blocks naming", said(book.blocks_naming("ORD-none"))),
        ("live orders", said(book.live_order_instruments())),
    ]);
    out
}

/// Those of `reads` not refused, to be asked again, naming `named` and
/// database 1 as one that has not answered since the reader started.
fn not_refused(reads: Vec<(&'static str, Said)>, named: &str) -> Vec<String> {
    let refused = |answered: &Said| {
        matches!(answered, Err(StoreError::Unavailable(words))
            if words.contains(named) && words.contains("database 1") && words.contains("since it started"))
    };
    reads
        .into_iter()
        .filter(|(_, answered)| !refused(answered))
        .map(|(what, answered)| format!("{what}: {answered:?}"))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_read_of_a_database_that_answers_and_is_not_begun_is_refused_by_name() {
    let h = blocking(|| databases(2, None));
    let (here, there) = (partition_of(0, 0), partition_of(1, 1));
    let near = accounts_in("ACC-NB-NEAR", &here, 1, &h.zero.0, h.zero.1.as_ref()).await;
    let far = accounts_in("ACC-NB-FAR", &there, 1, &h.one.0, h.one.1.as_ref()).await;
    // One that has left it for database 0, its first entries still there.
    let left_it = accounts_in("ACC-NB-LEFT", &there, 1, &h.one.0, h.one.1.as_ref()).await;
    let left_it = left_it[0].as_str();
    write_once(&h.one.0, left_it, 0).await.unwrap();
    moved_by_request(&h, 0, left_it, &here).await.unwrap();
    let (near, far) = (near[0].as_str(), far[0].as_str());
    write_once(&h.zero.0, near, 0).await.unwrap();
    write_once(&h.one.0, far, 0).await.unwrap();
    blocking(|| {
        // Its rows are there to read, by a reader that has begun them.
        let none = Arc::new(NotBegun::new("bor"));
        let begun = reads(&h, &none, false);
        assert!(!begun.journal(far).unwrap().is_empty());

        // As a start beside a silent database 1 leaves its one partition.
        let left = Arc::new(NotBegun::new("bor"));
        let silent = Silent {
            database: 1,
            why: "it is not seeded in the ownership record yet".into(),
        };
        assert!(left.leave(&there, &silent, || false));
        let (primary, replica) = (reads(&h, &left, false), reads(&h, &left, true));
        let reader = |replica: Option<Arc<Spread>>| {
            let replica = replica.map(|replica| replica as Arc<dyn Store>);
            ReaderStore::new(primary.clone(), replica, 1 << 20, Arc::new(Mark::new))
        };
        let (alone, beside) = (reader(None), reader(Some(replica)));
        let layers: [(&str, &dyn Store); 3] = [
            ("the store", primary.as_ref()),
            ("the reader", &alone),
            ("the reader with its replica", &beside),
        ];
        let mut wrong = Vec::new();
        for (layer, store) in layers {
            // Served first, so the reader's held books hold one.
            for _ in 0..2 {
                assert!(!store.book(near).unwrap().entries.is_empty(), "{layer}");
            }
            assert!(!store.journal(near).unwrap().is_empty(), "{layer}");
            let within = Scope::Within([near, far].map(String::from).into());
            assert!(!store.book(left_it).unwrap().entries.is_empty(), "{layer}");
            let journal = vec![("the journal of one that left", said(store.journal(left_it)))];
            let not = [
                not_refused(journal, &there),
                not_refused(reads_naming(store, far), far),
                not_refused(reads_over(store, &there), &there),
                not_refused(pages(store, &within, ""), far),
            ]
            .concat();
            wrong.extend(not.into_iter().map(|what| format!("{layer}, {what}")));
            let reached = store.accounts_in_reach().unwrap();
            assert_eq!(reached.left, 1, "{layer}");
            assert!(!reached.accounts.iter().any(|a| a == far), "{layer}");
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    });
    blocking(move || drop(h));
}

/// A database migrated past this binary's release: no reader starts from it,
/// and one already running reconciles with what it holds (M2 2.5).
#[test]
fn a_database_migrated_past_a_running_reader_is_read_to_reconcile_and_not_to_begin() {
    let h = two_databases();
    let stores: Vec<Arc<PostgresStore>> = (h.urls.iter())
        .map(|url| Arc::new(PostgresStore::connect(url, 2).unwrap()))
        .collect();
    for store in &stores {
        store.stamp_generation(3).unwrap();
    }
    let mut far = postgres::Client::connect(&h.urls[1], postgres::NoTls).unwrap();
    let moved = "UPDATE book_schema_migration SET version = version + 1
                  WHERE version = (SELECT max(version) FROM book_schema_migration)";
    assert_eq!(far.execute(moved, &[]).unwrap(), 1);
    let row = "SELECT partition FROM book_partition_head WHERE partition <> 'control' LIMIT 1";
    let there: String = far.query_one(row, &[]).unwrap().get(0);
    let named = [(there.clone(), Some(1))].into();

    let start = PostgresStore::heads_to_begin(&stores, &named).unwrap();
    assert!(!start.heads.contains_key(&there), "{start:?}");
    let why = &start.silent[&there].why;
    assert!(why.contains("newer than this binary"), "{why}");
    let running = PostgresStore::heads_to_reconcile(&stores, &named).unwrap();
    assert!(running.silent.is_empty(), "{running:?}");
    assert!(running.heads.contains_key(&there), "{running:?}");
    // The book's heads name `control`, in database 0.
    for read in [start, running] {
        assert!(read.control.is_some(), "{read:?}");
        assert_eq!(read.heads.get("control").copied(), read.control);
    }
}

/// A database not migrated to this release yet answers: it is refused, not
/// taken for one that did not answer, or a running reader that finds an
/// account new there waits, unready, for the migrate.
#[test]
fn a_database_behind_this_release_is_refused_to_a_starting_reader_not_unheard() {
    let h = two_databases();
    let stores: Vec<Arc<PostgresStore>> = (h.urls.iter())
        .map(|url| Arc::new(PostgresStore::connect(url, 2).unwrap()))
        .collect();
    for store in &stores {
        store.stamp_generation(3).unwrap();
    }
    let mut far = postgres::Client::connect(&h.urls[1], postgres::NoTls).unwrap();
    let behind = "UPDATE book_schema_migration SET version = -version
                   WHERE version = (SELECT max(version) FROM book_schema_migration)";
    assert_eq!(far.execute(behind, &[]).unwrap(), 1);
    let row = "SELECT partition FROM book_partition_head WHERE partition <> 'control' LIMIT 1";
    let there: String = far.query_one(row, &[]).unwrap().get(0);

    let named = [(there.clone(), Some(1))].into();
    let start = PostgresStore::heads_to_begin(&stores, &named).unwrap();
    let why = &start.silent[&there].why;
    assert!(why.contains("this binary expects"), "{why}");
    assert!(start.unheard.is_empty(), "{start:?}");
}
