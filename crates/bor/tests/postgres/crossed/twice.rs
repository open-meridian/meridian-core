//! One account with a row in two databases, each in a partition it writes:
//! as a replica that lags shows a move, and as an older binary leaves the
//! primaries. No answer tells the two apart.

use std::collections::BTreeMap;
use std::io::{Read, Write};

use super::super::placing::{moved_by_request, opener, swept_until_opened};
use super::*;
use meridian_bor::reader::ReaderStore;
use meridian_bor::spread::Spread;
use meridian_bor::store::{PositionsRead, Scope, StoreError};
use meridian_changes::groups::Groups;

fn client(url: &str) -> postgres::Client {
    postgres::Client::connect(url, postgres::NoTls).unwrap()
}

/// `rows` of `from`, a query's, put into `table` of `to` where it holds none
/// under their keys, no trigger asked.
fn put(from: &mut postgres::Client, rows: &str, to: &mut postgres::Client, table: &str) {
    let mut held = Vec::new();
    from.copy_out(&format!("COPY ({rows}) TO STDOUT"))
        .unwrap()
        .read_to_end(&mut held)
        .unwrap();
    to.batch_execute(&format!(
        "SET session_replication_role = replica;
         CREATE TEMP TABLE brought AS SELECT * FROM {table} LIMIT 0"
    ))
    .unwrap();
    let mut copied = to.copy_in("COPY brought FROM STDIN").unwrap();
    copied.write_all(&held).unwrap();
    copied.finish().unwrap();
    to.batch_execute(&format!(
        "INSERT INTO {table} SELECT * FROM brought ON CONFLICT DO NOTHING; DROP TABLE brought"
    ))
    .unwrap();
}

/// Database `url` as it stands now, in a database of its own that no later
/// change reaches: a replica that lags from here on.
fn as_it_stands(url: &str) -> Scratch {
    let (copy, store) = isolated();
    drop(store);
    let (mut from, mut to) = (client(url), client(&copy));
    let tables = from
        .query(
            "SELECT c.relname::text FROM pg_class c
              WHERE c.relnamespace = current_schema()::regnamespace AND c.relkind IN ('r', 'p')
                AND NOT c.relispartition AND c.relname LIKE 'book\\_%'",
            &[],
        )
        .unwrap();
    for table in tables.iter().map(|row| row.get::<_, String>(0)) {
        to.batch_execute(&format!(
            "SET session_replication_role = replica; DELETE FROM {table}"
        ))
        .unwrap();
        put(
            &mut from,
            &format!("SELECT * FROM {table}"),
            &mut to,
            &table,
        );
    }
    copy
}

/// Every position there is, now or at the end of `business_date`.
fn every_position(business_date: &str) -> PositionsRead {
    PositionsRead {
        scope: Scope::Everything,
        account_id: String::new(),
        since: None,
        business_date: business_date.into(),
        at: None,
        limit: 100,
        cursor: String::new(),
    }
}

const LATE: &str = "2099-12-31";

/// How many positions `book` gives of each account.
fn given(book: &dyn Store, read: &PositionsRead) -> Result<BTreeMap<String, usize>, StoreError> {
    let mut each = BTreeMap::new();
    for row in book.positions(read)?.records {
        *each.entry(row.account_id).or_default() += 1;
    }
    Ok(each)
}

/// A reader's book over the replicas at `urls`, its map the record's.
fn replicas(h: &TwoDatabases, urls: [&str; 2]) -> Spread {
    let groups = Groups::new(0, 2).unwrap();
    let stores: Vec<_> = urls
        .iter()
        .map(|url| {
            let store = PostgresStore::connect(url, 2).unwrap();
            let store = store.with_groups(groups).with_partitions(8);
            store.places_through_record(opener(&h.record), Arc::new(|| None));
            Arc::new(store)
        })
        .collect();
    PostgresStore::read_owners_from(&stores).unwrap();
    Spread::new(stores, groups).over_replicas()
}

/// A reader over `h`'s primaries and `replicas`.
fn reader(h: &TwoDatabases, replicas: Spread) -> ReaderStore {
    ReaderStore::new(
        h.zero.1.clone(),
        Some(Arc::new(replicas)),
        1 << 20,
        Arc::new(meridian_bor::store::Mark::new),
    )
}

/// `read` of `reader` as the bus makes it: its answer, and whether the
/// primary gave any of it.
fn asked<T>(read: impl FnOnce() -> T) -> (T, bool) {
    meridian_bus::read_after::begin_read();
    let answer = read();
    (answer, meridian_bus::read_after::answered_by_primary())
}

/// Two accounts that stay, one in each database, and one that moved from
/// database 0 to database 1, with database 0 as it stood before the move.
struct Moved {
    h: TwoDatabases,
    before: Scratch,
    stays: [String; 2],
    moved: String,
}

async fn moved(tag: &str) -> Moved {
    let h = blocking(|| databases(2, None));
    let (from, to) = (partition_of(0, 0), partition_of(1, 1));
    let mut here = accounts_in(tag, &from, 2, &h.zero.0, h.zero.1.as_ref()).await;
    let there = accounts_in(tag, &to, 1, &h.one.0, h.one.1.as_ref()).await;
    let before = blocking(|| as_it_stands(&h.urls[0]));
    let moved = here.remove(0);
    moved_by_request(&h, 0, &moved, &to).await.unwrap();
    assert!(blocking(|| swept_until_opened(&h, &moved, &to)));
    let stays = [here.remove(0), there[0].clone()];
    Moved {
        h,
        before,
        stays,
        moved,
    }
}

impl Moved {
    /// Each account with one position.
    fn once(&self) -> BTreeMap<String, usize> {
        let accounts = self.stays.iter().chain([&self.moved]);
        accounts.map(|account| (account.clone(), 1)).collect()
    }
}

/// Refused to be asked again, naming `account`.
fn refused(what: &str, answered: Result<BTreeMap<String, usize>, StoreError>, account: &str) {
    assert!(
        matches!(&answered, Err(StoreError::Unavailable(why))
            if why.contains(account) && why.contains("ask again")),
        "{what}: {answered:?}"
    );
}

/// Database 0's replica lags behind an account's move to database 1, whose
/// own has it: a page of every account's positions would count it twice, and
/// is refused. With no replica behind, and of an account named, answered as
/// before.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_page_holding_an_account_from_two_replicas_is_refused_to_be_asked_again() {
    let m = moved("ACC-TWICE-PAGE").await;
    blocking(|| {
        let level = replicas(&m.h, [&m.h.urls[0], &m.h.urls[1]]);
        let behind = replicas(&m.h, [&m.before, &m.h.urls[1]]);
        for date in ["", LATE] {
            let read = every_position(date);
            assert_eq!(given(&level, &read).unwrap(), m.once(), "level, {date:?}");
            refused(date, given(&behind, &read), &m.moved);
            let mut named = read;
            named.account_id = m.stays[0].clone();
            let one = BTreeMap::from([(m.stays[0].clone(), 1)]);
            assert_eq!(given(&behind, &named).unwrap(), one, "named, {date:?}");
        }
    });
    blocking(move || drop(m));
}

/// The same through a reader: the primary answers the page, each account
/// once, and the caller sees no refusal. With no replica behind, the
/// replicas answer it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_page_two_replicas_hold_an_account_in_is_answered_by_the_primary() {
    let m = moved("ACC-TWICE-READER").await;
    blocking(|| {
        let read = every_position(LATE);
        for (zero, by_primary) in [(&m.h.urls[0], false), (&m.before, true)] {
            let reader = reader(&m.h, replicas(&m.h, [zero, &m.h.urls[1]]));
            let (page, primary) = asked(|| given(&reader, &read));
            assert_eq!(page.unwrap(), m.once());
            assert_eq!(primary, by_primary, "answered by the primary");
        }
    });
    blocking(move || drop(m));
}

/// An account that moved out of the partition it starts in, begun again
/// there by a binary from before the record: its row and its entries stand
/// in database 0 beside its book in database 1. Every listing names it once;
/// its health and the pages give both books. Over replicas such a page is
/// refused, so a reader's is the primary's, which gives both.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_begun_again_beside_its_book_is_listed_once_and_its_pages_give_both() {
    let m = moved("ACC-TWICE-STANDS").await;
    blocking(|| {
        let counts = |book: &dyn Store| -> Vec<(&str, usize)> {
            let reads = every_read().into_iter();
            reads
                .map(|(name, read)| (name, read(book).unwrap()))
                .collect()
        };
        let was = counts(m.h.zero.1.as_ref());
        let of_it = format!("account_id = '{}'", m.moved);
        for table in [
            "book_account",
            "book_entry",
            "book_position",
            "book_lot",
            "book_attributes",
        ] {
            let rows = format!("SELECT * FROM {table} WHERE {of_it}");
            put(
                &mut client(&m.before),
                &rows,
                &mut client(&m.h.urls[0]),
                table,
            );
        }
        let first = m.h.zero.1.database(0).journal(&m.moved).unwrap();
        assert!(!first.is_empty(), "its entries in database 0");
        let mut both = m.once();
        both.insert(m.moved.clone(), 2);
        for member in [&m.h.zero.1, &m.h.one.1] {
            let now = counts(member.as_ref());
            let more: Vec<_> = was
                .iter()
                .zip(&now)
                .filter(|(was, now)| was != now)
                .map(|((name, was), (_, now))| (*name, now - was))
                .collect();
            assert_eq!(
                more,
                [("book_health", 1), ("positions", 1), ("attributes", 1)],
                "{was:?} was, {now:?} is"
            );
            let reach = member.accounts_in_reach().unwrap();
            let listed = |held: &[String]| held.iter().filter(|held| **held == m.moved).count();
            assert_eq!(listed(&reach.accounts), 1);
            assert_eq!(listed(&member.accounts().unwrap()), 1);
            assert_eq!(listed(&member.accounts_holding("INS-AAPL").unwrap()), 1);
            for date in ["", LATE] {
                assert_eq!(given(member.as_ref(), &every_position(date)).unwrap(), both);
            }
        }
        let level = || replicas(&m.h, [&m.h.urls[0], &m.h.urls[1]]);
        refused(
            "over replicas",
            given(&level(), &every_position(LATE)),
            &m.moved,
        );
        let reader = reader(&m.h, level());
        let (page, primary) = asked(|| given(&reader, &every_position(LATE)));
        assert_eq!((page.unwrap(), primary), (both, true), "the primary's");
    });
    blocking(move || drop(m));
}
