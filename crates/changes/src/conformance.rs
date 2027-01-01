//! The shared store suite (S7's conformance clause; the record-store
//! interface's T1): the cases every store in `store_crates` runs from its
//! own Postgres tests, on its own database, so a store that skips them turns
//! the gate red (`make check-conformance`).
//!
//! Its first cases are what every store holds today through the one helper
//! (S6): a transaction its statements left never goes back to the pool open
//! (rule 2, T4), one a swallowed statement error aborted is never reported
//! kept (T7a), and a writer's names last its transaction only, so a pooler in
//! front of the store changes nothing (3.7, T2). Then the store's own writes,
//! through the hook its tests implement ([`Writes`]): each commits under its
//! writer's epoch with a time, leaves nothing open, and is refused, fenced,
//! once another writer took the store over (3.3 steps 3b and 4; review A1
//! F2: the suite tests the store, not the helper alone). M3's cases (the
//! call, the bound, the four outcomes) join as the interface is built.
//!
//! Test code only: the `scratch` feature, which the stores' tests turn on.

use std::panic::{catch_unwind, AssertUnwindSafe};

use postgres::{Client, NoTls};

use crate::token::Token;
use crate::{captured, transaction, FENCED};

mod refused_reads;
pub use refused_reads::a_read_not_answered_says_when_to_ask_again;

/// The store hook: a store's own writes, as the suite runs them. Each
/// store's tests implement it over stores of their own, on a database or
/// schema the test isolates (a takeover raises its database's epoch).
pub trait Writes {
    /// The store's writes the suite runs, by name: at the least one for
    /// each way its code reaches a table its change log captures. The suite
    /// cannot tell a list that leaves some out: a hook may list one write.
    /// That every captured write is named is S6's (`make check-transactions`:
    /// a captured store writes a captured table only through `write_named`),
    /// so the suite needs one write a way to prove the way (re-review R5).
    fn names(&self) -> Vec<&'static str>;

    /// Open the writer: a store on a database or schema of its own, reached
    /// at its URL [`named`] `application_name` (so the suite tells its
    /// connections), on a pool of one connection, its epoch adopted. Answers
    /// that epoch.
    fn open(&mut self, application_name: &str) -> u64;

    /// Write `name` once by the writer opened, on inputs of its own each
    /// time; the store's error, said, when it is refused.
    fn write(&mut self, name: &str) -> Result<(), String>;

    /// Another store on the same database takes it over, so the writer
    /// opened is deposed. Answers the epoch raised.
    fn take_over(&mut self) -> u64;

    /// The changes committed in the partitions the writes go to since this
    /// was last asked: each one's epoch and time.
    fn changes(&mut self) -> Vec<(u64, i64)>;

    /// The writer opened takes the store over itself, presenting `token`
    /// as the record's answer for its seat (M2 4.1 step 2): its heads
    /// raised to it, none minted. The epoch, or the store's refusal said.
    fn writer_takes(&mut self, token: Token) -> Result<u64, String>;

    /// Another store on the same database takes it over presenting
    /// `token`. The epoch, or the store's refusal said.
    fn another_takes(&mut self, token: Token) -> Result<u64, String>;

    /// Every head the writes go to set to `token`, below the writer's: what
    /// a head the takeover did not reach holds (M2 3.3, higher).
    fn heads_to(&mut self, token: Token);
}

/// A takeover presenting `token` as the record's answer for its seat: what
/// a hook's [`Writes::writer_takes`] and [`Writes::another_takes`] hand
/// their store.
pub fn seated(token: Token) -> crate::TookOver {
    crate::TookOver {
        token: Some(token),
        ..crate::TookOver::unnamed("the shared suite")
    }
}

/// A captured store's heads set to `token` ([`Writes::heads_to`]).
pub fn captured_heads_to(url: &str, spec: &captured::Spec, token: Token) {
    Client::connect(url, NoTls)
        .expect("conformance: the store's database is reached")
        .execute(
            &format!("UPDATE {} SET generation = $1, epoch = $2", spec.head),
            &[
                &i32::try_from(token.generation).unwrap_or(i32::MAX),
                &i64::try_from(token.epoch).unwrap_or(i64::MAX),
            ],
        )
        .expect("conformance: the store's heads are set");
}

/// `url` reached under `application_name`, beside whatever it names.
pub fn named(url: &str, application_name: &str) -> String {
    let joined = if url.contains('?') { '&' } else { '?' };
    format!("{url}{joined}application_name={application_name}")
}

/// A captured store's changes in its partition after `*after`, each one's
/// epoch and time, `*after` moved past them: a captured store's hook's
/// [`Writes::changes`].
pub fn captured_changes(url: &str, spec: &captured::Spec, after: &mut i64) -> Vec<(u64, i64)> {
    let mut client =
        Client::connect(url, NoTls).expect("conformance: the store's database is reached");
    let rows = client
        .query(
            &format!(
                "SELECT sequence, epoch, committed_at_ns FROM {}_change
                  WHERE partition = $1 AND sequence > $2 ORDER BY sequence, ordinal",
                spec.prefix
            ),
            &[&spec.partition, &*after],
        )
        .expect("conformance: the store's changes are read");
    if let Some(last) = rows.last() {
        *after = last.get(0);
    }
    rows.iter()
        .map(|row| (row.get::<_, i64>(1).unsigned_abs(), row.get(2)))
        .collect()
}

/// Run the shared suite against the database at `url`, the store's own
/// (migrated, so a captured store's trigger is there). `captured` names the
/// store's change log where it has one; `store` is its hook. Panics naming
/// the case that failed.
pub fn suite(url: &str, captured: Option<&captured::Spec>, store: &mut dyn Writes) {
    let mut client = Client::connect(url, NoTls).expect("the suite reaches the store's database");
    a_transaction_its_statements_left_never_goes_back_open(&mut client);
    a_swallowed_statement_error_is_never_reported_kept(&mut client);
    if let Some(spec) = captured {
        a_writers_names_last_its_transaction_only(&mut client, spec);
    }
    the_stores_own_writes_name_their_writer_and_are_fenced(&mut client, store);
    the_records_tokens_compare_lower_equal_higher_and_by_generation(store);
    the_idle_check_sees_a_named_connection_in_a_transaction(&mut client, url);
    if let Some(spec) = captured {
        an_altered_row_past_a_reads_batch_is_refused(&mut client, spec);
    }
}

/// How many of the connections named `application_name` are not idle: in a
/// transaction, aborted or not, or running.
fn not_idle(client: &mut Client, application_name: &str) -> i64 {
    client
        .query_one(
            "SELECT count(*) FROM pg_stat_activity
              WHERE application_name = $1 AND state IS DISTINCT FROM 'idle'",
            &[&application_name],
        )
        .expect("conformance: the server's sessions are read")
        .get(0)
}

/// How many connections are named `application_name`, in any state.
fn connections(client: &mut Client, application_name: &str) -> i64 {
    client
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1",
            &[&application_name],
        )
        .expect("conformance: the server's sessions are read")
        .get(0)
}

/// Each of the store's own writes by its writer commits under the writer's
/// epoch with the deployment's time, never 0, and gives its connection back
/// idle; after another writer takes the store over, each by the deposed
/// writer is refused, fenced, keeps nothing and gives it back idle too.
fn the_stores_own_writes_name_their_writer_and_are_fenced(
    client: &mut Client,
    store: &mut dyn Writes,
) {
    let names = store.names();
    assert!(
        !names.is_empty(),
        "conformance (T1): the store's hook names none of its writes"
    );
    // Its own among the connections open now: this process's, and its nth.
    static OPENED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let opened = OPENED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let application = format!("conformance-{}-{opened}", std::process::id());
    let epoch = store.open(&application);
    assert!(epoch > 0, "conformance: the writer adopted no epoch");
    // The writer's own connections carry the name, as the hook's URL gave it
    // (review A1c N5): were the store's path to the database to drop or
    // replace it, the idle check below would count none of its writes.
    assert!(
        connections(client, &application) > 0,
        "conformance (rule 2): no connection of the store's writer is named {application}, so the idle check \
         could not see its writes"
    );
    store.changes();
    for name in &names {
        if let Err(refused) = store.write(name) {
            panic!("conformance: {name} by the store's writer was refused: {refused}");
        }
        let made = store.changes();
        assert!(
            !made.is_empty(),
            "conformance (T1): {name} committed no change"
        );
        assert!(
            made.iter().all(|&(at_epoch, at_ns)| at_epoch == epoch && at_ns != 0),
            "conformance (3.3 step 4, decisions/031): {name} committed changes without its writer's epoch {epoch} \
             and a time: {made:?}"
        );
        assert_eq!(
            not_idle(client, &application),
            0,
            "conformance (rule 2): {name} left its writer's connection in a transaction"
        );
    }
    let raised = store.take_over();
    assert!(
        raised > epoch,
        "conformance: the takeover raised no epoch ({epoch}, then {raised})"
    );
    store.changes();
    for name in &names {
        match store.write(name) {
            Ok(()) => panic!("conformance (3.3 step 3b): {name} by a deposed writer was kept"),
            Err(refused) => assert!(
                refused.contains(FENCED),
                "conformance (3.3 step 3b): {name} by a deposed writer was refused, but not fenced: {refused}"
            ),
        }
        let made = store.changes();
        assert!(
            made.is_empty(),
            "conformance (3.3 step 3b): {name} by a deposed writer kept changes: {made:?}"
        );
        assert_eq!(
            not_idle(client, &application),
            0,
            "conformance (rule 2): {name}, refused, left its writer's connection in a transaction"
        );
    }
}

/// T17 (M2 3.3): the store compares the token its writer holds with its
/// heads', generation then epoch, under the record's tokens. The writer's
/// own take at the record's token raises its heads (equal: each write
/// passes under it); heads below the writer's token, which its take did not
/// reach, are raised by the write, which passes (higher); a take below
/// what the heads hold is refused, fenced, nothing written (lower); and a
/// take at a later generation, its epoch below every one before, fences the
/// writer, whose writes are refused and keep nothing (an old generation).
fn the_records_tokens_compare_lower_equal_higher_and_by_generation(store: &mut dyn Writes) {
    let names = store.names();
    static OPENED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let opened = OPENED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let epoch = store.open(&format!(
        "conformance-tokens-{}-{opened}",
        std::process::id()
    ));
    let seat = Token {
        generation: 1,
        epoch: epoch + 20,
    };
    assert_eq!(
        store.writer_takes(seat),
        Ok(seat.epoch),
        "conformance (T17): the writer's take at the record's token {seat:?}"
    );
    store.changes();
    let each_passes_under = |store: &mut dyn Writes,
                             case: &str,
                             before: &dyn Fn(&mut dyn Writes)| {
        for name in &names {
            before(store);
            if let Err(refused) = store.write(name) {
                panic!("conformance (T17, {case}): {name} by the writer was refused: {refused}");
            }
            let made = store.changes();
            assert!(
                !made.is_empty() && made.iter().all(|&(at, _)| at == seat.epoch),
                "conformance (T17, {case}): {name} committed changes not under the writer's token {seat:?}: {made:?}"
            );
        }
    };
    each_passes_under(store, "equal", &|_| {});
    let below = Token {
        generation: seat.generation,
        epoch: seat.epoch - 10,
    };
    each_passes_under(store, "higher", &|store| store.heads_to(below));
    let lower = Token {
        generation: seat.generation,
        epoch: seat.epoch - 5,
    };
    match store.another_takes(lower) {
        Ok(raised) => panic!("conformance (T17, lower): a take at {lower:?} below the heads' was answered {raised}"),
        Err(refused) => assert!(
            refused.contains(FENCED),
            "conformance (T17, lower): a take below the heads' was refused, but not fenced: {refused}"
        ),
    }
    each_passes_under(store, "after a take refused", &|_| {});
    let later = Token {
        generation: seat.generation + 1,
        epoch: 1,
    };
    assert_eq!(
        store.another_takes(later),
        Ok(later.epoch),
        "conformance (T17): a take at a later generation, its epoch below every one before"
    );
    store.changes();
    for name in &names {
        match store.write(name) {
            Ok(()) => panic!(
                "conformance (T17, an old generation): {name} by a writer at {seat:?} was kept under {later:?}"
            ),
            Err(refused) => assert!(
                refused.contains(FENCED),
                "conformance (T17, an old generation): {name} was refused, but not fenced: {refused}"
            ),
        }
        let made = store.changes();
        assert!(
            made.is_empty(),
            "conformance (T17, an old generation): {name} kept changes: {made:?}"
        );
    }
}

/// The positive control of the idle check the writes are held to (re-review
/// R5): a connection reached at [`named`]'s URL and left in a transaction is
/// counted, and is not once it ends. Without it a name the server never
/// applied would count nothing, and every write would pass for idle.
fn the_idle_check_sees_a_named_connection_in_a_transaction(client: &mut Client, url: &str) {
    static OPENED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let opened = OPENED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let application = format!("conformance-control-{}-{opened}", std::process::id());
    let mut held = Client::connect(&named(url, &application), NoTls)
        .expect("conformance: the control's connection is made");
    let counted = transaction::read(
        &mut held,
        |e| e,
        |tx| {
            tx.batch_execute("SELECT 1")?;
            Ok(not_idle(client, &application))
        },
    )
    .expect("conformance: the control's transaction ends");
    assert_eq!(
        counted, 1,
        "conformance (rule 2): the idle check does not see a connection named {application} \
         left in a transaction, so it could not see a write's"
    );
    assert_eq!(
        not_idle(client, &application),
        0,
        "conformance (rule 2): the control's connection, its transaction ended, is not idle"
    );
}

fn a_transaction_its_statements_left_never_goes_back_open(client: &mut Client) {
    let failed = transaction::write(
        client,
        |e| e,
        |tx| tx.batch_execute("SELECT no_such_column FROM pg_class"),
    );
    assert!(failed.is_err(), "conformance: the statement was to fail");
    assert!(
        !transaction::left_open(client),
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
        !transaction::left_open(client),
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
    assert!(!transaction::left_open(client));
}

/// A writer's token, its identity and its clock, named in its transaction the way the store
/// names them, are gone from its connection once the transaction ends: a
/// pooler in transaction mode hands the next transaction any backend, and a
/// name left on a session would fence another writer's commits by it.
fn a_writers_names_last_its_transaction_only(client: &mut Client, spec: &captured::Spec) {
    let fence = crate::Fence::new();
    fence.adopt(7);
    fence.known_by("another/00000001");
    let named = captured::Named::held(&fence);
    transaction::write(
        client,
        |e| e,
        |tx| spec.prepare(&mut **tx, &named, 1_700_000_000_000_000_000),
    )
    .expect("conformance: a writer names its token, identity and clock");
    for setting in [
        spec.epoch_setting(),
        spec.generation_setting(),
        spec.identity_setting(),
        spec.now_setting(),
    ] {
        let left: String = client
            .query_one(
                "SELECT coalesce(current_setting($1, true), '')",
                &[&setting],
            )
            .expect("conformance: the session's settings are read")
            .get(0);
        assert_eq!(
            left, "",
            "conformance (3.7): {setting} outlived its transaction, on the session"
        );
    }
}

/// One change of a row more than a read takes at once is read whole; its
/// last row altered beneath the store, it is refused by its number, as one
/// of the first rows is. Last in the suite: it leaves the change so.
fn an_altered_row_past_a_reads_batch_is_refused(client: &mut Client, spec: &captured::Spec) {
    let rows = captured::BATCH + 1;
    let (head, partition) = (spec.head, spec.partition);
    let change = format!("{}_change", spec.prefix);
    let sequence: i64 = client
        .query(
            &format!(
                "WITH made AS (UPDATE {head} SET sequence = sequence + 1
                                WHERE partition = $1 RETURNING sequence)
                 INSERT INTO {change} (partition, sequence, ordinal, epoch, committed_at_ns,
                                       kind, body, digest)
                 SELECT $1, made.sequence, n::integer, 1, 1, 'suite', to_jsonb(n),
                        sha256(convert_to(to_jsonb(n)::text, 'UTF8'))
                   FROM made, generate_series(0, $2::bigint - 1) n
                 RETURNING sequence"
            ),
            &[&partition, &rows],
        )
        .expect("conformance: a change of many rows is made")[0]
        .get(0);
    let after = sequence.unsigned_abs() - 1;
    let read = |client: &mut Client| spec.read(client, partition, after, crate::PAGE_MOST);
    let page = read(client).expect("conformance: the change is read");
    let body = String::from_utf8(page.changes[0].body.clone()).expect("conformance: text");
    assert_eq!(
        body.matches("\"kind\":\"suite\"").count() as i64,
        rows,
        "conformance (3.7): a change past a read's batch is read whole"
    );
    client
        .execute(
            &format!(
                "UPDATE {change} SET body = '\"altered\"'
                  WHERE partition = $1 AND sequence = $2 AND ordinal = $3::bigint"
            ),
            &[&partition, &sequence, &(rows - 1)],
        )
        .expect("conformance: a row is altered beneath the store");
    let refused = read(client).map(|page| page.changes.len());
    assert!(
        matches!(&refused, Err(crate::ReadError::Unavailable(why))
            if why.contains(&format!("change {sequence} of partition {partition} does not match its digest"))),
        "conformance (3.7): a row altered past a read's batch was served: {refused:?}"
    );
    let told = refused.expect_err("refused").on_the_bus();
    assert!(
        meridian_bus::refusal_retry_after(&told).is_none(),
        "conformance (3.7): asking again does not mend a digest: {told}"
    );
}
