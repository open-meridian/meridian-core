//! S6's async helpers (`meridian_changes::transaction::{write_async,
//! read_async}`), on the pool whose connections the helper drives itself:
//! rule 2's drop test mid-statement (the record-store interface, T4), no
//! COMMIT after a swallowed statement error (T7a), and a COMMIT that draws a
//! warning answered "not known" (5.2). They run here, beside the sync
//! helper's, against the same database.

use std::sync::Arc;
use std::time::Duration;

use meridian_changes::transaction::{self, AsyncTx, Failure, Pool};
use tokio_postgres::NoTls;

/// One connection, so the next checkout is the connection the last one gave
/// back, if it gave one back.
fn one_connection() -> Pool {
    let url = std::env::var("MERIDIAN_TEST_DATABASE_URL").expect("MERIDIAN_TEST_DATABASE_URL");
    Pool::new(url.parse().unwrap(), NoTls, 1, Duration::from_secs(10))
        .expect("could not make the pool")
}

/// The server process behind the connection a call is given.
async fn backend(pool: &Pool) -> i32 {
    transaction::read_async(
        pool,
        |failed| failed,
        async |tx: &mut AsyncTx<'_>| {
            let row = tx
                .query_one("SELECT pg_backend_pid()", &[])
                .await
                .map_err(Failure::Refused)?;
            Ok(row.get(0))
        },
    )
    .await
    .expect("a read answers")
}

/// A transaction that ended by a completed ROLLBACK gives its connection
/// back; one whose future was dropped while a statement ran never does, and
/// the next call is given another (rule 2; T4). Spawned, so the helper's
/// future is shown to be one a multi-threaded runtime can run.
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_dropped_mid_statement_discards_its_connection() {
    let pool = Arc::new(one_connection());
    let first = backend(&pool).await;
    let failed = transaction::write_async(
        &pool,
        |failed| failed,
        async |tx: &mut AsyncTx<'_>| {
            tx.batch_execute("SELECT no_such_column FROM pg_class")
                .await
                .map_err(Failure::Refused)
        },
    )
    .await;
    assert!(failed.is_err(), "the statement was to fail");
    assert_eq!(
        backend(&pool).await,
        first,
        "a transaction its failed statement rolled back gives its connection back"
    );
    let running = tokio::spawn({
        let pool = Arc::clone(&pool);
        async move {
            transaction::write_async(
                &pool,
                |failed| failed,
                async |tx: &mut AsyncTx<'_>| {
                    tx.batch_execute("SELECT pg_sleep(3)")
                        .await
                        .map_err(Failure::Refused)
                },
            )
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    running.abort();
    assert!(
        running.await.is_err_and(|ended| ended.is_cancelled()),
        "the write was still running"
    );
    assert_ne!(
        backend(&pool).await,
        first,
        "a transaction dropped mid-statement discards its connection; the next call gets another"
    );
}

/// A statement error the store's statements swallowed aborts the
/// transaction, and COMMIT would complete with the tag `ROLLBACK` and no
/// error: the helper sends none, and answers a refusal that [`aborted`]
/// tells (3.3 step 6; T7a).
///
/// [`aborted`]: transaction::aborted
#[tokio::test(flavor = "multi_thread")]
async fn a_swallowed_statement_error_is_refused_never_committed() {
    let pool = one_connection();
    let swallowed = transaction::write_async(
        &pool,
        |failed| failed,
        async |tx: &mut AsyncTx<'_>| {
            tx.batch_execute("SELECT 1")
                .await
                .map_err(Failure::Refused)?;
            // The store's own mistake: the statement's error dropped.
            let _ = tx
                .batch_execute("SELECT no_such_column FROM pg_class")
                .await;
            Ok(())
        },
    )
    .await;
    assert!(
        matches!(&swallowed, Err(Failure::Refused(refused)) if transaction::aborted(refused)),
        "a transaction a swallowed statement error aborted is refused, never committed: {swallowed:?}"
    );
    let answered = transaction::write_async(
        &pool,
        |failed| failed,
        async |tx: &mut AsyncTx<'_>| tx.batch_execute("SELECT 1").await.map_err(Failure::Refused),
    )
    .await;
    assert!(
        answered.is_ok(),
        "a whole transaction commits: {answered:?}"
    );
}

/// A notice at WARNING or above with a COMMIT's completion -- the shape of
/// a synchronous standby's cancelled wait, made here by a deferred trigger
/// that warns as the transaction commits -- is answered "not known", never
/// recorded (5.2); one during the statements is nothing to the outcome.
#[tokio::test(flavor = "multi_thread")]
async fn a_warning_at_commit_is_answered_not_known() {
    let pool = one_connection();
    let warned_at_commit = transaction::write_async(
        &pool,
        |failed| failed,
        async |tx: &mut AsyncTx<'_>| {
            tx.batch_execute(
                "CREATE TEMP TABLE warned (n int) ON COMMIT DROP;
             CREATE FUNCTION pg_temp.warn() RETURNS trigger LANGUAGE plpgsql
               AS $$ BEGIN RAISE WARNING 'at commit'; RETURN NULL; END $$;
             CREATE CONSTRAINT TRIGGER warn AFTER INSERT ON warned
               DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION pg_temp.warn();
             INSERT INTO warned VALUES (1)",
            )
            .await
            .map_err(Failure::Refused)
        },
    )
    .await;
    assert!(
        matches!(warned_at_commit, Err(Failure::Warned)),
        "a COMMIT that completed with a warning is not known to be on the standby: {warned_at_commit:?}"
    );
    assert!(warned_at_commit.is_err_and(|failed| failed.not_known()));
    let warned_before = transaction::write_async(
        &pool,
        |failed| failed,
        async |tx: &mut AsyncTx<'_>| {
            tx.batch_execute("DO $$ BEGIN RAISE WARNING 'before commit'; END $$")
                .await
                .map_err(Failure::Refused)
        },
    )
    .await;
    assert!(
        warned_before.is_ok(),
        "a warning before COMMIT is sent is nothing to the COMMIT's outcome: {warned_before:?}"
    );
}
