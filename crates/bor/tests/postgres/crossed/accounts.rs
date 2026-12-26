//! A read of every account crossed by an account's own move between
//! databases (M2 section 5 rule 4; DL 2026-12-25 03:47, 1): no partition's
//! head says so. The account is given once, or the read is refused to be
//! asked again.

use super::super::moved_in::left::{held_whole, moved_and_written};
use super::super::placing::{moved_by_request, swept_until_opened};
use super::one::placed;
use super::*;
use meridian_bor::store::StoreError;

/// `read` by group 0's member, `moves` run once, at `point`: how it was
/// answered, and that `moves` ran.
fn read_while<T>(
    h: &Arc<TwoDatabases>,
    (point, key): (&'static str, &str),
    read: impl FnOnce(&dyn Store) -> Result<T, StoreError>,
    moves: impl Fn(&TwoDatabases) + Send + Sync + 'static,
) -> Result<T, StoreError> {
    let ran = Arc::new(AtomicBool::new(false));
    let (inner, then) = (Arc::downgrade(h), ran.clone());
    points::arm(
        point,
        key,
        Arc::new(move |_: &str| {
            if !then.swap(true, Ordering::SeqCst) {
                moves(&inner.upgrade().expect("the book"));
            }
            Ok(())
        }),
    );
    let answered = blocking(|| read(h.zero.1.as_ref()));
    points::disarm(point, key);
    assert!(ran.load(Ordering::SeqCst), "moved within the read");
    answered
}

/// Moved whole -- closed, switched, opened and let go -- once database 0 has
/// answered and before database 1 has: from 1 to 0, both were read without
/// it; from 0 to 1, both with it. Before, every read answered so.
///
/// Not the look for orders due (`expiring`): it asks each database at once
/// and for itself, with no look between them. Each order it gives is decided
/// again under its account's lock, and one it missed is due at its next pass
/// ([`Store::expiring`]).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_read_an_account_moves_within_gives_it_once_or_is_refused() {
    let h = Arc::new(blocking(two_databases));
    let (account, from, to) = placed(&h, "ACC-CROSSED-ITSELF").await;
    let mut wrong = Vec::new();
    let between = every_read().into_iter();
    for (name, read) in between.filter(|(name, _)| *name != "expiring") {
        for (group, target) in [(1, &to), (0, &from)] {
            let before = blocking(|| read(h.zero.1.as_ref())).unwrap();
            let runtime = tokio::runtime::Handle::current();
            let (account, target) = (account.clone(), target.clone());
            let answered = read_while(&h, ("book.read.database", "0"), read, move |h| {
                let moved = runtime.block_on(moved_by_request(h, group, &account, &target));
                moved.expect("moved and opened");
            });
            match answered {
                Ok(given) if given == before => {}
                Err(StoreError::Unavailable(_)) => {}
                other => wrong.push(format!(
                    "{name}, by group {group}: {before}, then {other:?}"
                )),
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    blocking(move || drop(h));
}

/// Closed in database 1 between the look at the shares and their reads, and
/// not opened yet: given from where it closed. Before, neither database
/// gave it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_closed_within_a_read_of_every_account_is_given_where_it_closed() {
    let h = Arc::new(blocking(two_databases));
    let (account, _, to) = placed(&h, "ACC-CROSSED-CLOSED").await;
    points::arm(
        "book.account.switched",
        &account,
        Arc::new(|_| Err("its member stopped after the switch".into())),
    );
    let runtime = tokio::runtime::Handle::current();
    let (moved, target) = (account.clone(), to.clone());
    let accounts = read_while(
        &h,
        ("book.read.shared", "book"),
        |book| book.accounts(),
        move |h| {
            let stopped = runtime.block_on(moved_by_request(h, 1, &moved, &target));
            assert!(stopped.is_err(), "{stopped:?}");
        },
    );
    points::disarm("book.account.switched", &account);
    let accounts = accounts.expect("made again");
    let given = accounts.iter().filter(|held| **held == account).count();
    assert_eq!(given, 1, "{accounts:?}");
    assert!(blocking(|| swept_until_opened(&h, &account, &to)));
    blocking(move || drop(h));
}

/// Moved again under the second try: refused, naming it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_an_account_moves_within_twice_is_refused_naming_it() {
    let h = Arc::new(blocking(two_databases));
    let (account, from, to) = placed(&h, "ACC-CROSSED-TWICE").await;
    let runtime = tokio::runtime::Handle::current();
    let (inner, moved, tries) = (Arc::downgrade(&h), account.clone(), AtomicU64::new(0));
    points::arm(
        "book.read.database",
        "0",
        Arc::new(move |_: &str| {
            let h = inner.upgrade().expect("the book");
            let (group, target) = match tries.fetch_add(1, Ordering::SeqCst) % 2 {
                0 => (1, &to),
                _ => (0, &from),
            };
            let made = runtime.block_on(moved_by_request(&h, group, &moved, target));
            made.expect("moved and opened");
            Ok(())
        }),
    );
    let read = blocking(|| Store::accounts(h.zero.1.as_ref()));
    points::disarm("book.read.database", "0");
    assert!(
        matches!(&read, Err(StoreError::Unavailable(why))
            if why.contains(&account) && why.contains("ask again")),
        "{read:?}"
    );
    blocking(move || drop(h));
}

/// Closed toward the database it had left, which never let go of its row,
/// and not opened there yet: given once by every read, from where it closed.
/// Before, the row left there was taken for its open, and neither database
/// gave it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_read_gives_an_account_moving_back_over_a_row_not_let_go_once() {
    let h = blocking(two_databases);
    let (account, from, to) = placed(&h, "ACC-CROSSED-LEFT").await;
    let whole: Vec<usize> = blocking(|| {
        let reads = every_read().into_iter();
        reads
            .map(|(_, read)| read(h.zero.1.as_ref()).unwrap())
            .collect()
    });
    let stop = |point: &'static str| {
        let stopped = |_: &str| -> Result<(), String> { Err("stopped here".into()) };
        points::arm(point, &account, Arc::new(stopped));
    };
    stop("book.account.left");
    let moved = moved_by_request(&h, 1, &account, &to).await;
    points::disarm("book.account.left", &account);
    moved.expect("open, whatever is left where it was");
    stop("book.account.switched");
    let back = moved_by_request(&h, 0, &account, &from).await;
    points::disarm("book.account.switched", &account);
    assert!(back.is_err(), "closed, and not opened: {back:?}");
    let mut wrong = Vec::new();
    for ((name, read), whole) in every_read().into_iter().zip(whole) {
        let given = blocking(|| read(h.zero.1.as_ref()));
        if !matches!(&given, Ok(given) if *given == whole) {
            wrong.push(format!("{name}: {whole}, then {given:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert!(blocking(|| swept_until_opened(&h, &account, &from)));
    blocking(move || drop(h));
}

/// Its partition moved from database 0 to 1, which let none of its accounts
/// go, and the account moved on from it to a partition in database 2: given
/// once by every read, both while it is closed in 1 and not opened in 2, and
/// once it is open there. Before, database 0 took it for one between its
/// close and its open, and gave it beside the database that holds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_read_gives_an_account_moved_on_from_a_partition_not_let_go_once() {
    let (from, to) = (partition_of(0, 3), partition_of(1, 1));
    let placed = [(to.clone(), 2)];
    let h = blocking(|| databases_placing(3, None, &placed));
    let account = accounts_in("ACC-CROSSED-ON", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    write_once(&h.zero.0, &account, 2).await.unwrap();
    let whole: Vec<usize> = blocking(|| {
        let reads = every_read().into_iter();
        reads
            .map(|(_, read)| read(h.zero.1.as_ref()).unwrap())
            .collect()
    });
    let stop = |point: &'static str, key: &str| {
        let stopped = |_: &str| -> Result<(), String> { Err("stopped here".into()) };
        points::arm(point, key, Arc::new(stopped));
    };
    let rows = |h: &TwoDatabases| -> Vec<Option<String>> {
        blocking(|| (0..3).map(|d| held_whole(h, d, &account).0).collect())
    };
    let mut wrong = Vec::new();
    let mut look = |h: &TwoDatabases, when: &str| {
        for ((name, read), whole) in every_read().into_iter().zip(&whole) {
            let given = blocking(|| read(h.zero.1.as_ref()));
            if !matches!(&given, Ok(given) if given == whole) {
                wrong.push(format!("{when}, {name}: {whole}, then {given:?}"));
            }
        }
    };
    let (on, there) = (Some(from.clone()), Some(to.clone()));
    stop("book.forget.listed", &from);
    moved_and_written(&h, &from, 1, &account).await;
    points::disarm("book.forget.listed", &from);
    assert_eq!(rows(&h), [on.clone(), on.clone(), None], "not let go in 0");
    look(&h, "its partition moved");
    stop("book.account.switched", &account);
    let closed = moved_by_request(&h, 1, &account, &to).await;
    points::disarm("book.account.switched", &account);
    assert!(closed.is_err(), "closed, and not opened: {closed:?}");
    assert_eq!(rows(&h), [on.clone(), there.clone(), None], "closed in 1");
    look(&h, "closed");
    stop("book.account.left", &account);
    let opened = moved_by_request(&h, 1, &account, &to).await;
    points::disarm("book.account.left", &account);
    opened.expect("open, whatever is left where it was");
    assert_eq!(rows(&h), [on, there.clone(), there], "let go nowhere");
    look(&h, "opened");
    assert!(wrong.is_empty(), "{wrong:#?}");
    blocking(move || drop(h));
}

/// Closed in database 2 toward a partition of database 1, copied there by an
/// open that got no further, and that partition then moved to database 0,
/// database 1 letting nothing go: given once by every read, from where it
/// closed. Before, databases 1 and 2 both gave it, by the one close each
/// holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_read_gives_an_account_copied_for_an_open_its_partition_moved_from_once() {
    let (from, to) = (partition_of(1, 0), partition_of(1, 1));
    let placed = [(from.clone(), 2)];
    let h = blocking(|| databases_placing(3, None, &placed));
    let account = accounts_in("ACC-CROSSED-COPY", &from, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    let beside = accounts_in("ACC-CROSSED-BESIDE", &to, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    let whole: Vec<usize> = blocking(|| {
        let reads = every_read().into_iter();
        reads
            .map(|(_, read)| read(h.zero.1.as_ref()).unwrap())
            .collect()
    });
    let stop = |point: &'static str, key: &str| {
        let stopped = |_: &str| -> Result<(), String> { Err("stopped here".into()) };
        points::arm(point, key, Arc::new(stopped));
    };
    stop("book.account.switched", &account);
    let closed = moved_by_request(&h, 1, &account, &to).await;
    points::disarm("book.account.switched", &account);
    assert!(closed.is_err(), "closed, and not opened: {closed:?}");
    // Its open asked in database 1: the account copied, and nothing decided.
    blocking(|| {
        let journal = h.one.1.database(2).journal(&account).unwrap();
        let close = journal.last().expect("its close");
        let key = meridian_bor::moves::open_key(&account, &from, close.first_sequence);
        let opened = h.one.1.act(&account, "copied", &key, b"", &mut |_, _| {
            Err(StoreError::Unavailable("its opener stopped".into()))
        });
        assert!(opened.is_err(), "copied, and not opened");
    });
    stop("book.forget.listed", &to);
    moved_and_written(&h, &to, 0, &beside).await;
    points::disarm("book.forget.listed", &to);
    let rows: Vec<_> = blocking(|| (0..3).map(|d| held_whole(&h, d, &account).0).collect());
    let there = Some(to.clone());
    assert_eq!(rows[1..], [there.clone(), there], "in 1 as in 2: {rows:?}");
    let mut wrong = Vec::new();
    for ((name, read), whole) in every_read().into_iter().zip(&whole) {
        let given = blocking(|| read(h.zero.1.as_ref()));
        if !matches!(&given, Ok(given) if given == whole) {
            wrong.push(format!("{name}: {whole}, then {given:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert!(blocking(|| swept_until_opened(&h, &account, &to)));
    blocking(move || drop(h));
}

/// A row a settle does not let go: database 0's of an account that moved to
/// database 1, the copy of its open there beside it, as a move back that was
/// given up leaves both. An act, asked of either member, is decided where
/// the record says and nowhere else, and every read gives the account once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_row_left_beside_a_copy_of_its_open_decides_no_act_and_is_given_by_no_read() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 3), partition_of(1, 1));
    let account = accounts_in(
        "ACC-CROSSED-GIVEN-UP",
        &from,
        1,
        &h.zero.0,
        h.zero.1.as_ref(),
    )
    .await
    .remove(0);
    let whole: Vec<usize> = blocking(|| {
        let reads = every_read().into_iter();
        reads
            .map(|(_, read)| read(h.zero.1.as_ref()).unwrap())
            .collect()
    });
    super::super::moved_in::left::moved_and_never_let_go(&h, &account, &to).await;
    blocking(|| {
        use std::io::{Read, Write};
        let mut there = postgres::Client::connect(&h.urls[1], postgres::NoTls).unwrap();
        let mut here = postgres::Client::connect(&h.urls[0], postgres::NoTls).unwrap();
        let opened = format!(
            "COPY (SELECT * FROM book_entry WHERE account_id = '{account}' AND partition = '{to}'
                    ORDER BY first_sequence LIMIT 1) TO STDOUT"
        );
        let mut open = Vec::new();
        there
            .copy_out(&opened)
            .unwrap()
            .read_to_end(&mut open)
            .unwrap();
        let mut copied = here.copy_in("COPY book_entry FROM STDIN").unwrap();
        copied.write_all(&open).unwrap();
        assert_eq!(copied.finish().unwrap(), 1, "its open copied");
        assert_eq!(
            h.zero
                .1
                .database(0)
                .forget_moved_out(&account, &to, h.zero.1.database(1))
                .unwrap(),
            0
        );
    });
    let held = |d: usize| blocking(|| h.zero.1.database(d as u32).journal(&account).unwrap().len());
    let stale = blocking(|| held_whole(&h, 0, &account));
    assert_eq!(stale.0.as_deref(), Some(to.as_str()), "a settle keeps it");
    let (left, written) = (held(0), held(1));
    let asked = write_once(&h.zero.0, &account, 3).await;
    let more = usize::from(asked.is_ok());
    write_once(&h.one.0, &account, 4).await.unwrap();
    assert_eq!((held(0), held(1)), (left, written + 1 + more), "{asked:?}");
    assert_eq!(blocking(|| held_whole(&h, 0, &account)), stale, "as it was");
    for ((name, read), whole) in every_read().into_iter().zip(whole) {
        for member in [&h.zero.1, &h.one.1] {
            let given = blocking(|| read(member.as_ref()));
            assert!(
                matches!(given, Ok(given) if given == whole),
                "{name}: {given:?}"
            );
        }
    }
    let accounts = blocking(|| Store::accounts(h.zero.1.as_ref())).unwrap();
    assert_eq!(accounts.iter().filter(|held| **held == account).count(), 1);
    blocking(move || drop(h));
}

/// An account first placed by a member whose map is from before its
/// partition moved: refused by the head let go here, and placed where the
/// partition is written once the member's map is read again. Before, its row
/// was made in the database the partition left, and no listing gave it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_is_first_placed_where_its_partition_is_written() {
    let h = blocking(two_databases);
    let partition = partition_of(1, 1);
    let there = accounts_in("ACC-PLACED-STAY", &partition, 1, &h.one.0, h.one.1.as_ref()).await;
    moved_and_written(&h, &partition, 0, &there[0]).await;
    let account = (0..)
        .map(|n| unique(&format!("ACC-PLACED-LATE-{n}")))
        .find(|a| meridian_bor::store::placement_of(a, 8) == partition)
        .expect("one of its accounts");
    let late = blocking(|| h.one.1.place_first(&account, &account));
    assert!(
        matches!(&late, Err(StoreError::NotPlaced(words)) if words.contains(&partition)),
        "{late:?}"
    );
    blocking(|| {
        let own: Vec<_> = (0..2).map(|d| h.one.1.database(d).clone()).collect();
        PostgresStore::read_owners_from(&own).unwrap();
    });
    let placed = blocking(|| h.one.1.place_first(&account, &account)).unwrap();
    assert_eq!(placed, partition);
    let listed = blocking(|| Store::accounts(h.zero.1.as_ref())).unwrap();
    assert!(listed.contains(&account), "{listed:?}");
    blocking(move || drop(h));
}

/// The sweep of group 0's member asks its own store first for an open of
/// group 1's: no copy of the account is made in its home, and the open is
/// handed on. Before, the home and the source both gave it until the open.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_read_gives_an_account_whose_open_another_group_makes_once() {
    let (from, to) = (partition_of(1, 0), partition_of(1, 1));
    let placed = [(to.clone(), 2)];
    let h = blocking(|| databases_placing(3, None, &placed));
    let account = accounts_in("ACC-CROSSED-SWEPT", &from, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    write_once(&h.one.0, &account, 2).await.unwrap();
    let stopped = |_: &str| -> Result<(), String> { Err("stopped here".into()) };
    points::arm("book.account.switched", &account, Arc::new(stopped));
    let closed = moved_by_request(&h, 1, &account, &to).await;
    points::disarm("book.account.switched", &account);
    assert!(closed.is_err(), "{closed:?}");
    let asked = Arc::new(AtomicU64::new(0));
    let counted = asked.clone();
    points::arm(
        "book.account.copying",
        &account,
        Arc::new(
            move |_: &str| match counted.fetch_add(1, Ordering::SeqCst) {
                0 => Ok(()),
                _ => Err("its opener stopped".into()),
            },
        ),
    );
    let databases: Vec<_> = (0..3).map(|d| h.zero.1.database(d).clone()).collect();
    blocking(|| {
        meridian_bor::moves::finish_opens(
            &h.zero.0,
            h.zero.1.as_ref(),
            &databases,
            &meridian_changes::moves::Settings::default(),
            meridian_changes::now_ns() + 1_000_000_000,
        )
    });
    std::thread::sleep(std::time::Duration::from_secs(2));
    let rows: Vec<_> = blocking(|| (0..3).map(|d| held_whole(&h, d, &account).0).collect());
    let given: Vec<_> = every_read()
        .into_iter()
        .map(|(name, read)| (name, blocking(|| read(h.zero.1.as_ref()))))
        .filter(|(_, given)| !matches!(given, Ok(0 | 1)))
        .collect();
    points::disarm("book.account.copying", &account);
    assert_eq!(rows[0], None, "{rows:?} asked {asked:?}");
    assert!(given.is_empty(), "{rows:?} asked {asked:?}: {given:#?}");
    blocking(move || drop(h));
}

/// An account placed before the record's seed and never written has a row in
/// its database and none in the record, its key naming another partition
/// since the count changed. Asked of its group's member and then of the
/// other's, it is written in one partition. Before, the first wrote no row
/// in the record, and the second placed it again by its key.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_the_record_holds_no_row_of_is_recorded_where_its_own_row_is() {
    let h = blocking(two_databases);
    let (here, by_key) = (partition_of(0, 3), partition_of(1, 1));
    let account = (0..)
        .map(|n| unique(&format!("ACC-ADOPTED-{n}")))
        .find(|a| meridian_bor::store::placement_of(a, 8) == by_key)
        .expect("one its key places elsewhere");
    let recorded = || {
        blocking(|| {
            let mut client = postgres::Client::connect(&h.record, postgres::NoTls).unwrap();
            let row = meridian_changes::account::recorded(&mut client, &account).unwrap();
            row.map(|row| (row.placed_first(), row.partition))
        })
    };
    blocking(|| {
        let mut client = postgres::Client::connect(&h.urls[0], postgres::NoTls).unwrap();
        let row = "INSERT INTO book_account (account_id, partition, placement_key)
                   VALUES ($1, $2, $1)";
        client.execute(row, &[&account, &here]).unwrap();
    });
    assert_eq!(recorded(), None);
    // What a member's writer asks before each act.
    let placed_first = |store: &dyn Store| {
        blocking(|| {
            if store.placement_needed(&account).unwrap() {
                store.place_first(&account, &account).unwrap();
            }
        });
    };
    placed_first(h.zero.1.as_ref());
    open(&h.zero.0, &account, "INS-AAPL").await;
    placed_first(h.one.1.as_ref());
    write_once(&h.one.0, &account, 2).await.unwrap();
    let written: Vec<Vec<String>> = blocking(|| {
        let written_in = |url| {
            let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
            let of = "SELECT DISTINCT partition FROM book_entry WHERE account_id = $1";
            let rows = client.query(of, &[&account]).unwrap();
            rows.iter().map(|row| row.get(0)).collect()
        };
        h.urls.iter().map(|url| written_in(url)).collect()
    });
    assert_eq!(written, [vec![here.clone()], vec![]]);
    assert_eq!(recorded(), Some((true, here)));
    blocking(move || drop(h));
}
