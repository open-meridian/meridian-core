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

fn end<T, E>(
    transaction: Transaction<'_>,
    fail: impl Fn(postgres::Error) -> E,
    run: impl FnOnce(&mut Tx<'_>) -> Result<T, E>,
) -> Result<T, E> {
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
    if undone {
        transaction.rollback().map_err(fail)?;
    } else {
        transaction.commit().map_err(fail)?;
    }
    Ok(answered)
}
