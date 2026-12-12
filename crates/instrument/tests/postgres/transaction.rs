//! S6's helper (`meridian_changes::transaction`), the drop test: a
//! transaction its statements left, by failing, by unwinding or by asking it
//! undone, never goes back to the pool open, so the next caller's statements
//! never run inside it. The instrument store is the first to open its
//! transactions through the helper; the helper's own test runs here, against
//! the same database.

use std::panic::{catch_unwind, AssertUnwindSafe};

use meridian_changes::transaction;
use postgres::{Client, NoTls};
use r2d2_postgres::PostgresConnectionManager;

type Pool = r2d2::Pool<PostgresConnectionManager<NoTls>>;

/// One connection, so the next checkout is the connection the last one left.
fn one_connection() -> Pool {
    let url = std::env::var("MERIDIAN_TEST_DATABASE_URL").expect("MERIDIAN_TEST_DATABASE_URL");
    meridian_changes::pool(1)
        .build(PostgresConnectionManager::new(url.parse().unwrap(), NoTls))
        .expect("could not reach the test database")
}

/// Whether the pool's connection is inside a transaction an earlier
/// checkout began, open or aborted: a savepoint is refused only outside one
/// (SQLSTATE 25P01, `no_active_sql_transaction`). Not `now()` against
/// `statement_timestamp()`: those are one instant only for a transaction's
/// first command sent as a simple query, and an extended-protocol statement's
/// Bind and Execute are timed apart.
fn left_open(pool: &Pool) -> bool {
    let probed = pool.get().unwrap().batch_execute("SAVEPOINT left_open");
    !matches!(
        probed,
        Err(refused) if refused.code() == Some(&postgres::error::SqlState::NO_ACTIVE_SQL_TRANSACTION)
    )
}

/// What a test's statements run on: a transaction, or the planted shape's
/// bare client.
trait Runs {
    fn run(&mut self, statement: &str) -> Result<(), postgres::Error>;
}

impl Runs for Client {
    fn run(&mut self, statement: &str) -> Result<(), postgres::Error> {
        self.batch_execute(statement)
    }
}

impl Runs for transaction::Tx<'_> {
    fn run(&mut self, statement: &str) -> Result<(), postgres::Error> {
        self.batch_execute(statement)
    }
}

type Statements<'a> = &'a mut dyn FnMut(&mut dyn Runs) -> Result<(), postgres::Error>;

/// How a transaction is opened and ended: the helper's write and read, and
/// the shape S6 forbids, planted here to show the test is red on it.
type Ending = fn(&mut Client, Statements<'_>) -> Result<(), postgres::Error>;

fn by_write(client: &mut Client, run: Statements<'_>) -> Result<(), postgres::Error> {
    transaction::write(client, |e| e, |tx| run(tx))
}

fn by_read(client: &mut Client, run: Statements<'_>) -> Result<(), postgres::Error> {
    transaction::read(client, |e| e, |tx| run(tx))
}

/// Planted: a transaction begun by text, which nothing ends when the code
/// between unwinds.
fn by_text(client: &mut Client, run: Statements<'_>) -> Result<(), postgres::Error> {
    client.batch_execute("BEGIN")?;
    let answered = run(client);
    client.batch_execute(if answered.is_ok() {
        "COMMIT"
    } else {
        "ROLLBACK"
    })?;
    answered
}

/// Whether `ending`, its statements failing and then unwinding, gave a
/// connection back inside its transaction.
fn leaves_one_open(ending: Ending) -> (bool, bool) {
    let pool = one_connection();
    let failed = ending(&mut pool.get().unwrap(), &mut |on| {
        on.run("SELECT 1")?;
        on.run("SELECT no_such_column FROM pg_class")
    });
    assert!(failed.is_err(), "the statement was to fail");
    let after_failing = left_open(&pool);
    let unwound = catch_unwind(AssertUnwindSafe(|| {
        ending(&mut pool.get().unwrap(), &mut |on| {
            on.run("SELECT 1")?;
            panic!("a store's code unwinding mid-transaction");
        })
    }));
    assert!(unwound.is_err(), "the closure was to unwind");
    (after_failing, left_open(&pool))
}

#[test]
fn a_transaction_its_statements_left_never_goes_back_to_the_pool_open() {
    for (name, ending) in [("write", by_write as Ending), ("read", by_read as Ending)] {
        assert_eq!(
            leaves_one_open(ending),
            (false, false),
            "the helper's {name}: after a failed statement, then an unwinding one, the next checkout \
             is to start a transaction of its own"
        );
    }
    // Planted: the shape the check forbids, and the test is red on it.
    assert_eq!(
        leaves_one_open(by_text),
        (false, true),
        "a transaction begun by text goes back to the pool open when its code unwinds"
    );
}

#[test]
fn an_undone_transaction_keeps_nothing_and_an_answered_one_is_kept() {
    let pool = one_connection();
    let mut client = pool.get().unwrap();
    let table = format!(
        "s6_{}",
        super::unique("undo").replace('-', "_").to_lowercase()
    );
    client
        .batch_execute(&format!("CREATE TEMP TABLE {table} (n int)"))
        .unwrap();
    transaction::write(
        &mut client,
        |e| e,
        |tx| {
            tx.execute(&format!("INSERT INTO {table} VALUES (1)"), &[])?;
            tx.undo();
            Ok(())
        },
    )
    .unwrap();
    transaction::write(
        &mut client,
        |e| e,
        |tx| tx.execute(&format!("INSERT INTO {table} VALUES (2)"), &[]),
    )
    .unwrap();
    let kept: Vec<i32> = client
        .query(&format!("SELECT n FROM {table}"), &[])
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        kept,
        vec![2],
        "the undone insert is not kept; the answered one is"
    );
    drop(client);
    assert!(!left_open(&pool));
}

/// A statement whose error the store's closure swallowed aborts the
/// transaction; COMMIT then completes with the tag `ROLLBACK` and no error,
/// so a helper that sent it would report the write kept when nothing was
/// (M3 3.3 step 6). The helper refuses to commit an aborted transaction and
/// answers an error; an error rolled back to a savepoint leaves the
/// transaction whole, and its write is kept.
#[test]
fn a_transaction_a_swallowed_statement_error_aborted_is_never_reported_kept() {
    let pool = one_connection();
    let mut client = pool.get().unwrap();
    let table = format!(
        "s6_{}",
        super::unique("swallowed").replace('-', "_").to_lowercase()
    );
    client
        .batch_execute(&format!("CREATE TEMP TABLE {table} (n int)"))
        .unwrap();
    let swallowed = transaction::write(
        &mut client,
        |e| e,
        |tx| {
            tx.execute(&format!("INSERT INTO {table} VALUES (1)"), &[])?;
            // The store's own mistake: the statement's error dropped.
            let _ = tx.execute("SELECT no_such_column FROM pg_class", &[]);
            Ok(())
        },
    );
    assert!(
        swallowed.is_err(),
        "a transaction aborted by a swallowed statement error is answered an error, not Ok"
    );
    let rolled_back_to_savepoint = transaction::write(
        &mut client,
        |e| e,
        |tx| {
            tx.execute(&format!("INSERT INTO {table} VALUES (2)"), &[])?;
            let mut inner = tx.savepoint("swallowed")?;
            let _ = inner.execute("SELECT no_such_column FROM pg_class", &[]);
            inner.rollback()?;
            Ok(())
        },
    );
    assert!(
        rolled_back_to_savepoint.is_ok(),
        "an error rolled back to a savepoint leaves the transaction whole: {rolled_back_to_savepoint:?}"
    );
    let kept: Vec<i32> = client
        .query(&format!("SELECT n FROM {table}"), &[])
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        kept,
        vec![2],
        "the aborted write is not kept; the one whose error was rolled back to its savepoint is"
    );
    drop(client);
    assert!(!left_open(&pool));
}
