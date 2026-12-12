//! The shared store suite (S7's conformance clause; the record-store
//! interface's T1): the cases every store in `store_crates` runs from its
//! own Postgres tests, on its own database, so a store that skips them turns
//! the gate red (`make check-conformance`).
//!
//! Its first cases are what every store holds today through the one helper
//! (S6): a transaction its statements left never goes back to the pool open
//! (rule 2, T4), one a swallowed statement error aborted is never reported
//! kept (T7a), and a writer's names last its transaction only, so a pooler in
//! front of the store changes nothing (3.7, T2). M3's cases (the call, the
//! bound, the four outcomes) join as the interface is built.
//!
//! Test code only: the `scratch` feature, which the stores' tests turn on.

use std::panic::{catch_unwind, AssertUnwindSafe};

use postgres::{Client, NoTls};

use crate::{captured, transaction};

/// Run the shared suite against the database at `url`, the store's own
/// (migrated, so a captured store's trigger is there). `captured` names the
/// store's change log where it has one. Panics naming the case that failed.
pub fn suite(url: &str, captured: Option<&captured::Spec>) {
    let mut client = Client::connect(url, NoTls).expect("the suite reaches the store's database");
    a_transaction_its_statements_left_never_goes_back_open(&mut client);
    a_swallowed_statement_error_is_never_reported_kept(&mut client);
    if let Some(spec) = captured {
        a_writers_names_last_its_transaction_only(&mut client, spec);
    }
}

/// Whether `client` is inside a transaction an earlier one left, open or
/// aborted: a savepoint is refused only outside one (SQLSTATE 25P01).
fn left_open(client: &mut Client) -> bool {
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

fn a_transaction_its_statements_left_never_goes_back_open(client: &mut Client) {
    let failed = transaction::write(
        client,
        |e| e,
        |tx| tx.batch_execute("SELECT no_such_column FROM pg_class"),
    );
    assert!(failed.is_err(), "conformance: the statement was to fail");
    assert!(
        !left_open(client),
        "conformance (rule 2): a write whose statement failed left its connection inside it"
    );
    let unwound = catch_unwind(AssertUnwindSafe(|| {
        transaction::read(
            client,
            |e| e,
            |tx| -> Result<(), postgres::Error> {
                tx.batch_execute("SELECT 1")?;
                panic!("a store's code unwinding mid-transaction");
            },
        )
    }));
    assert!(unwound.is_err(), "conformance: the closure was to unwind");
    assert!(
        !left_open(client),
        "conformance (rule 2): a read whose code unwound left its connection inside it"
    );
}

fn a_swallowed_statement_error_is_never_reported_kept(client: &mut Client) {
    let swallowed = transaction::write(
        client,
        |e| e,
        |tx| {
            // The store's own mistake: the statement's error dropped.
            let _ = tx.execute("SELECT no_such_column FROM pg_class", &[]);
            Ok(())
        },
    );
    assert!(
        swallowed.is_err(),
        "conformance (T7a): a transaction a swallowed statement error aborted was answered Ok"
    );
    assert!(!left_open(client));
}

/// A writer's epoch and clock, named in its transaction the way the store
/// names them, are gone from its connection once the transaction ends: a
/// pooler in transaction mode hands the next transaction any backend, and a
/// name left on a session would fence another writer's commits by it.
fn a_writers_names_last_its_transaction_only(client: &mut Client, spec: &captured::Spec) {
    transaction::write(
        client,
        |e| e,
        |tx| spec.prepare(&mut **tx, 7, 1_700_000_000_000_000_000),
    )
    .expect("conformance: a writer names its epoch and clock");
    let left: (String, String) = {
        let row = client
            .query_one(
                "SELECT coalesce(current_setting($1, true), ''), coalesce(current_setting($2, true), '')",
                &[&spec.epoch_setting(), &spec.now_setting()],
            )
            .expect("conformance: the session's settings are read");
        (row.get(0), row.get(1))
    };
    assert_eq!(
        left,
        (String::new(), String::new()),
        "conformance (3.7): a writer's epoch and clock outlived its transaction, on the session"
    );
}
