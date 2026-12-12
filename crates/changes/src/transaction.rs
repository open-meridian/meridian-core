//! The one place a store opens a transaction (S6; the record-store
//! interface's two helpers, a write and a read).
//!
//! A store crate reaches its database's transactions only through [`write`]
//! and [`read`] (`make check-transactions`). Each takes the connection's
//! transaction, hands the store's statements the transaction and nothing
//! else, and ends it itself: COMMIT when the statements answered, ROLLBACK
//! when they failed or asked it undone ([`Tx::undo`]). No other code in a
//! store crate begins or ends one.
//!
//! **Rule 1: a connection is held only while its own statements run.** This
//! module uses no bus, HTTP or timer, and a closure handed to it may not
//! sleep or call the bus; the check reads both.
//!
//! **Rule 2: a transaction that ends any other way gives its connection
//! back clean or not at all.** A closure that fails or unwinds drops the
//! driver's transaction, which rolls it back before the connection can be
//! used again (the synchronous driver's `Transaction` sends ROLLBACK as it
//! drops); a rollback that cannot be sent leaves the client closed, and the
//! pool discards a closed client rather than handing it out. What a store
//! may not do is begin one by text (`BEGIN`), which nothing ends when its
//! code unwinds: the connection would go back to the pool inside it, and the
//! next caller's statements would run in someone else's transaction.
//!
//! **A transaction a statement error aborted is never committed.** A store's
//! closure can drop a statement's error and answer; Postgres has then ended
//! the transaction's work, and COMMIT would complete with the tag
//! `ROLLBACK` and no error, so a write would be reported kept that was not
//! (the record-store interface, 3.3 step 6). So before COMMIT the helper
//! asks the transaction one statement more ([`ABORTED`]): an aborted
//! transaction refuses it, and the helper answers that refusal, rolled back,
//! instead of committing ([`aborted`] tells it from a COMMIT's own error).
//! An error rolled back to a savepoint leaves the transaction whole, and it
//! commits.
//!
//! **Where the caller ends it** ([`write_ending`], [`read_ending`]): a store
//! whose answer depends on the COMMIT's own outcome -- an epoch adopted
//! around it, a commit failure read rather than passed on, a snapshot whose
//! commit failure is nothing to its answer -- is handed the COMMIT as a
//! one-shot [`Commit`] once its statements have answered. It sends COMMIT
//! here, in this module, after the same check, and gives back the driver's
//! result; dropped unused, it rolls back, as a transaction a lock's timeout
//! aborted must.
//!
//! Errors are the store's own: `fail` maps the driver's.

use std::ops::{Deref, DerefMut};

use postgres::{Client, IsolationLevel, Transaction};

/// A transaction as a store's statements see it: the driver's, and a way to
/// end it with nothing kept.
pub struct Tx<'a> {
    transaction: Transaction<'a>,
    undone: bool,
}

impl Tx<'_> {
    /// End the transaction with ROLLBACK when the statements answer: they
    /// found what refuses the write, and what they did is not kept.
    pub fn undo(&mut self) {
        self.undone = true;
    }
}

impl<'a> Deref for Tx<'a> {
    type Target = Transaction<'a>;

    fn deref(&self) -> &Transaction<'a> {
        &self.transaction
    }
}

impl<'a> DerefMut for Tx<'a> {
    fn deref_mut(&mut self) -> &mut Transaction<'a> {
        &mut self.transaction
    }
}

/// `run`'s statements in one read-write transaction at the database's own
/// isolation, committed when they answer and rolled back when they fail or
/// call [`Tx::undo`].
pub fn write<T, E>(
    client: &mut Client,
    fail: impl Fn(postgres::Error) -> E,
    run: impl FnOnce(&mut Tx<'_>) -> Result<T, E>,
) -> Result<T, E> {
    let transaction = client.transaction().map_err(&fail)?;
    end(transaction, fail, run)
}

/// `run`'s reads in one repeatable-read, read-only snapshot: everything
/// they read is as of one moment.
pub fn read<T, E>(
    client: &mut Client,
    fail: impl Fn(postgres::Error) -> E,
    run: impl FnOnce(&mut Tx<'_>) -> Result<T, E>,
) -> Result<T, E> {
    let transaction = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .map_err(&fail)?;
    end(transaction, fail, run)
}

/// `run`'s statements in one read-write transaction, as [`write`]; then
/// `end`, handed what they answered and the transaction's [`Commit`], ends
/// it: committed when it calls [`Commit::commit`], rolled back when it drops
/// the handle unused. A transaction the statements failed never reaches
/// `end`.
pub fn write_ending<T, U, E>(
    client: &mut Client,
    fail: impl Fn(postgres::Error) -> E,
    run: impl FnOnce(&mut Tx<'_>) -> Result<T, E>,
    end: impl FnOnce(T, Commit<'_>) -> Result<U, E>,
) -> Result<U, E> {
    let transaction = client.transaction().map_err(&fail)?;
    ending(transaction, run, end)
}

/// `run`'s reads in one snapshot, as [`read`]; then `end` ends it, as in
/// [`write_ending`].
pub fn read_ending<T, U, E>(
    client: &mut Client,
    fail: impl Fn(postgres::Error) -> E,
    run: impl FnOnce(&mut Tx<'_>) -> Result<T, E>,
    end: impl FnOnce(T, Commit<'_>) -> Result<U, E>,
) -> Result<U, E> {
    let transaction = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .map_err(&fail)?;
    ending(transaction, run, end)
}

/// A transaction whose statements answered: its COMMIT, sent once, by
/// [`Commit::commit`]. Dropped unused, the driver's transaction rolls back.
pub struct Commit<'a> {
    transaction: Transaction<'a>,
    undone: bool,
}

impl Commit<'_> {
    /// End the transaction: COMMIT, or ROLLBACK where its statements called
    /// [`Tx::undo`]. A transaction a statement error aborted is refused
    /// before COMMIT is sent ([`aborted`] is true of that error), and rolled
    /// back: nothing of it was kept. Any other error is the COMMIT's own.
    pub fn commit(mut self) -> Result<(), postgres::Error> {
        if self.undone {
            return self.transaction.rollback();
        }
        // Aborted by a statement error its closure did not pass on: refused
        // here, and dropped, so rolled back -- never committed (3.3 step 6).
        self.transaction.batch_execute(ABORTED)?;
        self.transaction.commit()
    }
}

/// The statement the helper asks before COMMIT. An aborted transaction
/// refuses every statement but its end (SQLSTATE 25P02,
/// `in_failed_sql_transaction`), so this one answers only where COMMIT
/// would commit. It reads nothing, and costs the transaction one round
/// trip.
pub const ABORTED: &str = "SELECT 1";

/// Whether `error`, from [`Commit::commit`], is the transaction found
/// aborted before its COMMIT was sent: a refusal, nothing kept -- never a
/// COMMIT whose outcome is not known. A COMMIT itself never answers this
/// code: in an aborted transaction it completes, with the tag `ROLLBACK`.
pub fn aborted(error: &postgres::Error) -> bool {
    error.code() == Some(&postgres::error::SqlState::IN_FAILED_SQL_TRANSACTION)
}

fn ending<T, U, E>(
    transaction: Transaction<'_>,
    run: impl FnOnce(&mut Tx<'_>) -> Result<T, E>,
    end: impl FnOnce(T, Commit<'_>) -> Result<U, E>,
) -> Result<U, E> {
    let mut tx = Tx {
        transaction,
        undone: false,
    };
    // A failure drops `tx` here, and with it the driver's transaction,
    // which rolls back (rule 2).
    let answered = run(&mut tx)?;
    let Tx {
        transaction,
        undone,
    } = tx;
    end(
        answered,
        Commit {
            transaction,
            undone,
        },
    )
}

fn end<T, E>(
    transaction: Transaction<'_>,
    fail: impl Fn(postgres::Error) -> E,
    run: impl FnOnce(&mut Tx<'_>) -> Result<T, E>,
) -> Result<T, E> {
    ending(transaction, run, |answered, commit| {
        commit.commit().map_err(&fail)?;
        Ok(answered)
    })
}
