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

use std::cell::Cell;
use std::collections::HashMap;
use std::future::{poll_fn, Future};
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use postgres::{Client, IsolationLevel, Transaction};
use tokio::task::JoinHandle;
use tokio_postgres::tls::{MakeTlsConnect, TlsConnect};
use tokio_postgres::{AsyncMessage, Socket};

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

/// Whether `client`'s connection is inside a transaction, open or aborted,
/// ended here if it is: what rule 2 says a connection the helper gives back
/// never is (the shared store suite's probe, [`crate`]'s `conformance`). A
/// savepoint is refused only outside one (SQLSTATE 25P01,
/// `no_active_sql_transaction`).
pub fn left_open(client: &mut Client) -> bool {
    let probed = client.batch_execute("SAVEPOINT left_open");
    let open = !matches!(
        probed,
        Err(ref refused) if refused.code() == Some(&postgres::error::SqlState::NO_ACTIVE_SQL_TRANSACTION)
    );
    if open {
        let _ = client.batch_execute("ROLLBACK");
    }
    open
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

// The async helpers (decision 42; the record-store interface, 3.3 and 3.6),
// for the stores that run on the async driver: the same order, on a pool of
// connections whose driver this module runs.

/// A store's pool for its async transactions: deadpool's, each connection
/// opened by this module ([`Driven`]), which runs the connection's driver
/// itself and so reads the notices a COMMIT draws (3.3 [CTO 4]); the stock
/// driver logs them and drops them.
pub struct Pool {
    pool: deadpool_postgres::Pool,
    /// Each connection's driver, by the pool's id for it: what its notices
    /// set.
    drivers: Mutex<HashMap<deadpool_postgres::ObjectId, Weak<Warned>>>,
}

impl Pool {
    /// At most `size` connections to the database `config` names, opened
    /// through `tls`. A checkout waits no longer than `wait` for one, and
    /// is refused past it, nothing sent. Recycling is deadpool's `Fast`,
    /// which looks only at whether a connection closed: a connection whose
    /// transaction did not end in a completed COMMIT or ROLLBACK never comes
    /// back to the pool (rule 2), so it need not look further (3.6).
    pub fn new<T>(
        config: tokio_postgres::Config,
        tls: T,
        size: usize,
        wait: Duration,
    ) -> Result<Pool, deadpool_postgres::BuildError>
    where
        T: MakeTlsConnect<Socket> + Clone + Sync + Send + 'static,
        T::Stream: Sync + Send,
        T::TlsConnect: Sync + Send,
        <T::TlsConnect as TlsConnect<Socket>>::Future: Send,
    {
        let manager = deadpool_postgres::Manager::from_connect(
            config,
            Driven { tls },
            deadpool_postgres::ManagerConfig {
                recycling_method: deadpool_postgres::RecyclingMethod::Fast,
            },
        );
        let pool = deadpool_postgres::Pool::builder(manager)
            .max_size(size.max(1))
            .wait_timeout(Some(wait))
            .runtime(deadpool_postgres::Runtime::Tokio1)
            .build()?;
        Ok(Pool {
            pool,
            drivers: Mutex::default(),
        })
    }

    /// A connection for one transaction, with its driver's flag. One whose
    /// driver this module did not start, or whose driver has ended, is not
    /// a connection a transaction may run on: it is discarded and refused
    /// (8.5).
    async fn hold(&self) -> Result<Held, Failure> {
        // deadpool opens a connection inside the checkout that wants it, on
        // its task: the driver the opening started is found here.
        let (got, made) = MADE
            .scope(Cell::new(None), async {
                let got = self.pool.get().await;
                (got, MADE.with(Cell::take))
            })
            .await;
        let object = got.map_err(|failed| Failure::Checkout(Some(failed)))?;
        let id = deadpool_postgres::Object::id(&object);
        let warned = {
            let mut drivers = self.drivers.lock().expect("the pool's drivers poisoned");
            match made {
                Some(warned) => {
                    drivers.retain(|_, driver| driver.strong_count() > 0);
                    drivers.insert(id, Arc::downgrade(&warned));
                    Some(warned)
                }
                None => drivers.get(&id).and_then(Weak::upgrade),
            }
        };
        match warned {
            Some(warned) => Ok(Held {
                object: Some(object),
                warned,
            }),
            None => {
                drop(deadpool_postgres::Object::take(object));
                Err(Failure::Checkout(None))
            }
        }
    }
}

/// Why an async transaction answered no: which side of COMMIT it failed on
/// decides what the store may say (5.2).
#[derive(Debug)]
pub enum Failure {
    /// No connection: the pool's wait passed, a connection could not be
    /// opened, or the one given had lost its driver (`None`). Nothing was
    /// sent.
    Checkout(Option<deadpool_postgres::PoolError>),
    /// Refused, nothing kept: a failure before COMMIT was sent (BEGIN, a
    /// connection lost mid-transaction, the transaction found aborted by a
    /// statement error its statements did not pass on, which [`aborted`]
    /// tells), or a COMMIT answered an error that says the transaction did
    /// not commit ([`not_committed`]: 40001, 40P01, 40002 or class 23).
    Refused(tokio_postgres::Error),
    /// COMMIT was sent and its outcome is not known: the connection was
    /// lost before its completion, or the COMMIT answered an error the
    /// helper cannot class (`None`: its task ended without an answer).
    NotKnown(Option<tokio_postgres::Error>),
    /// COMMIT completed, and a notice at WARNING or above arrived with it:
    /// the synchronous standby's wait was cancelled, so the commit is kept
    /// on this server and not known to be on the standby. Not known, and
    /// the writer takes no write for this database until a standby holds
    /// its flush position (M4 3.1 step 6).
    Warned,
}

impl Failure {
    /// Whether COMMIT was sent and its outcome is not known: settled by the
    /// act's re-send, never answered as a refusal (5.2).
    pub fn not_known(&self) -> bool {
        matches!(self, Failure::NotKnown(_) | Failure::Warned)
    }
}

/// A transaction as a store's async statements see it: the pooled
/// connection's client, and a way to end it with nothing kept.
pub struct AsyncTx<'a> {
    client: &'a deadpool_postgres::ClientWrapper,
    undone: bool,
}

impl AsyncTx<'_> {
    /// End the transaction with ROLLBACK when the statements answer, as
    /// [`Tx::undo`].
    pub fn undo(&mut self) {
        self.undone = true;
    }
}

impl Deref for AsyncTx<'_> {
    type Target = deadpool_postgres::ClientWrapper;

    fn deref(&self) -> &deadpool_postgres::ClientWrapper {
        self.client
    }
}

/// `run`'s statements in one read-write transaction on a connection of
/// `pool`, in 3.3's order: a connection; BEGIN; the statements; the
/// aborted check ([`ABORTED`]); COMMIT, sent from a task of its own so the
/// caller's cancellation cannot stop it, its outcome classed here alone
/// ([`Failure`]). Rolled back when the statements fail or call
/// [`AsyncTx::undo`]. A future dropped before its COMMIT was sent -- mid-
/// statement, at its caller's deadline -- discards its connection (rule 2).
pub async fn write_async<T, E>(
    pool: &Pool,
    fail: impl Fn(Failure) -> E,
    run: impl AsyncFnOnce(&mut AsyncTx<'_>) -> Result<T, E>,
) -> Result<T, E> {
    transact(pool, "BEGIN", true, fail, run).await
}

/// `run`'s reads in one repeatable-read, read-only snapshot on a connection
/// of `pool`, as [`read`]: an answer whose snapshot a swallowed statement
/// error aborted is refused. Ended with ROLLBACK: a snapshot keeps nothing.
pub async fn read_async<T, E>(
    pool: &Pool,
    fail: impl Fn(Failure) -> E,
    run: impl AsyncFnOnce(&mut AsyncTx<'_>) -> Result<T, E>,
) -> Result<T, E> {
    transact(
        pool,
        "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
        false,
        fail,
        run,
    )
    .await
}

async fn transact<T, E>(
    pool: &Pool,
    begin: &str,
    write: bool,
    fail: impl Fn(Failure) -> E,
    run: impl AsyncFnOnce(&mut AsyncTx<'_>) -> Result<T, E>,
) -> Result<T, E> {
    let held = pool.hold().await.map_err(&fail)?;
    let refused = |failed| fail(Failure::Refused(failed));
    // From here every early return drops `held`, which discards the
    // connection: a transaction that did not end by a completed COMMIT or
    // ROLLBACK never goes back to the pool (rule 2).
    held.client().batch_execute(begin).await.map_err(refused)?;
    let mut tx = AsyncTx {
        client: held.client(),
        undone: false,
    };
    let answered = run(&mut tx).await;
    let undone = tx.undone;
    let answer = match answered {
        Ok(answer) => answer,
        Err(failed) => {
            held.roll_back().await;
            return Err(failed);
        }
    };
    if undone {
        held.roll_back().await;
        return Ok(answer);
    }
    // Aborted by a statement error the statements did not pass on: refused
    // here, never committed (3.3 step 6).
    held.client()
        .batch_execute(ABORTED)
        .await
        .map_err(refused)?;
    if !write {
        held.roll_back().await;
        return Ok(answer);
    }
    // Shielded: once sent, a COMMIT ends as 5.2 says, whatever happens to
    // the caller (3.3 step 6; 4.5).
    match tokio::spawn(held.commit()).await {
        Ok(Ok(())) => Ok(answer),
        Ok(Err(failed)) => Err(fail(failed)),
        Err(_ended) => Err(fail(Failure::NotKnown(None))),
    }
}

/// A connection held for one transaction, and what its driver saw. Dropped
/// while held, it is taken out of the pool and closed (rule 2,
/// `Object::take`); only a completed COMMIT or ROLLBACK gives it back.
struct Held {
    object: Option<deadpool_postgres::Object>,
    warned: Arc<Warned>,
}

impl Held {
    fn client(&self) -> &deadpool_postgres::ClientWrapper {
        self.object
            .as_ref()
            .expect("a connection is held until it is given back")
    }

    /// Back to the pool: its transaction ended.
    fn give_back(mut self) {
        drop(self.object.take());
    }

    /// ROLLBACK; given back only if it completed.
    async fn roll_back(self) {
        if self.client().batch_execute("ROLLBACK").await.is_ok() {
            self.give_back();
        }
    }

    /// COMMIT, its outcome classed (5.2): recorded only when it completed
    /// and no notice at WARNING or above arrived with it. The driver sets
    /// the flag before it hands the COMMIT's completion over: a notice
    /// comes before its statement's completion on the connection.
    async fn commit(self) -> Result<(), Failure> {
        self.warned.0.store(false, Ordering::SeqCst);
        let sent = self.client().batch_execute("COMMIT").await;
        match sent {
            Ok(()) if !self.warned.0.load(Ordering::SeqCst) => {
                self.give_back();
                Ok(())
            }
            Ok(()) => Err(Failure::Warned),
            Err(failed) if not_committed(failed.code()) => Err(Failure::Refused(failed)),
            Err(failed) => Err(Failure::NotKnown(Some(failed))),
        }
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        if let Some(object) = self.object.take() {
            drop(deadpool_postgres::Object::take(object));
        }
    }
}

/// Whether a COMMIT's error says the transaction did not commit (M3 5.2),
/// each SQLSTATE named: a serialization failure (40001), a deadlock
/// (40P01), a transaction integrity violation (40002, a deferred
/// constraint's at COMMIT), or a constraint (class 23). Anything else after
/// COMMIT was sent is not known: 40003, statement completion unknown, is
/// class 40 and says exactly that.
pub(crate) fn not_committed(code: Option<&tokio_postgres::error::SqlState>) -> bool {
    code.is_some_and(|code| {
        matches!(code.code(), "40001" | "40P01" | "40002") || code.code().starts_with("23")
    })
}

/// What a connection's driver saw: a notice at WARNING or above since the
/// helper last cleared it.
#[derive(Default)]
struct Warned(AtomicBool);

impl Warned {
    fn saw(&self, notice: &tokio_postgres::error::DbError) {
        use tokio_postgres::error::Severity;
        let warning = match notice.parsed_severity() {
            Some(Severity::Warning | Severity::Error | Severity::Fatal | Severity::Panic) => true,
            Some(_) => false,
            // A server too old to send the severity unlocalised: a notice
            // the helper cannot class counts as the one it must not miss.
            None => true,
        };
        if warning {
            self.0.store(true, Ordering::SeqCst);
        }
    }
}

tokio::task_local! {
    /// The driver a connection opened inside this checkout started.
    static MADE: Cell<Option<Arc<Warned>>>;
}

/// How [`Pool`] opens a connection: as deadpool's own does, except that
/// the connection's driver is this module's, polling its messages and
/// setting [`Warned`] on a notice at WARNING or above.
struct Driven<T> {
    tls: T,
}

type Opening<'a> = Pin<
    Box<
        dyn Future<Output = Result<(tokio_postgres::Client, JoinHandle<()>), tokio_postgres::Error>>
            + Send
            + 'a,
    >,
>;

impl<T> deadpool_postgres::Connect for Driven<T>
where
    T: MakeTlsConnect<Socket> + Clone + Sync + Send + 'static,
    T::Stream: Sync + Send,
    T::TlsConnect: Sync + Send,
    <T::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    fn connect(&self, config: &tokio_postgres::Config) -> Opening<'_> {
        let tls = self.tls.clone();
        let config = config.clone();
        Box::pin(async move {
            let (client, mut connection) = config.connect(tls).await?;
            let warned = Arc::new(Warned::default());
            let seen = Arc::clone(&warned);
            let driver = tokio::spawn(async move {
                while let Some(message) = poll_fn(|cx| connection.poll_message(cx)).await {
                    match message {
                        Ok(AsyncMessage::Notice(notice)) => {
                            seen.saw(&notice);
                            tracing::debug!(
                                severity = notice.severity(),
                                code = notice.code().code(),
                                "a database notice"
                            );
                        }
                        Ok(_) => {}
                        Err(failed) => {
                            tracing::warn!(%failed, "a database connection ended");
                            break;
                        }
                    }
                }
            });
            // Outside a checkout of this module (none opens one) the
            // connection has no flag found for it, and is refused at hold.
            let _ = MADE.try_with(|made| made.set(Some(warned)));
            Ok((client, driver))
        })
    }
}
