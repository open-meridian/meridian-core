//! A read, or a move's request, that finds a partition not open yet, a
//! database or the ownership record silent, delivered by the broker: refused
//! UNAVAILABLE with a retry-after, since nothing of it was recorded. One
//! that asking again does not end, a record that does not decode among them,
//! has none.

use super::super::silent::{record, Swept};
use super::*;
use meridian_bor::store::{AttributesRead, Scope};
use meridian_changes::moves::points;
use meridian_changes::scratch::silence::Silence;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

/// `read` of `book`, delivered on `any` by a caller that waits a second, and
/// refused: as the bus carries it.
fn refused<T: std::fmt::Debug>(
    book: &Spread,
    read: impl Fn(&Spread) -> Result<T, StoreError>,
) -> String {
    let until = Some(Instant::now() + Duration::from_secs(1));
    let answered = asked::within_any(|| {
        meridian_bus::read_after::within_deadline(until, || {
            read(book).map_err(|refused| refused.on_the_bus())
        })
    });
    answered.unwrap_err()
}

/// The harness of two databases, `silence` before the one `database` names:
/// never dropped, for a pool waits for its silent sessions as it ends.
fn reached(silence: &Arc<Silence>, database: usize) -> std::mem::ManuallyDrop<TwoDatabases> {
    std::mem::ManuallyDrop::new(databases_reached(
        2,
        None,
        &[],
        &|d, url| match d == database {
            true => silence.through(url),
            _ => url.to_string(),
        },
    ))
}

/// `said` is no silence: no retry-after, and the bus is told of none.
pub(super) fn stands(said: &str) {
    assert_eq!(meridian_bus::refusal_retry_after(said), None, "{said}");
    assert!(
        meridian_bus::read_refusal_status(said).is_none(),
        "in words alone: {said}"
    );
}

pub(super) fn run(url: &str, sql: &str) {
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    client.batch_execute(sql).unwrap();
}

/// An account whose move is switched and not opened: a read naming it, past
/// its hold. Before, in words alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_of_an_account_not_opened_yet_is_told_when_to_ask_again() {
    let h = Arc::new(blocking(two_databases));
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-TOLD-ONE", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let stop = Arc::new(|_: &str| Err("its member stopped after the switch".to_string()));
        points::arm("book.account.switched", &account, stop);
        let stopped = moved_at(&h, "g0", &account, &to);
        points::disarm("book.account.switched", &account);
        assert!(stopped.is_err(), "stopped after its switch: {stopped:?}");
        let said = refused(&h.zero.1, |book| book.book(&account).map(drop));
        assert!(said.contains("is not opened"), "{said}");
        hold_ended(&said);
    });
    blocking(move || drop(h));
}

/// An account whose database went silent: its read, given up on in its
/// caller's time. Before, in words alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_of_an_account_in_a_silent_database_is_told_when_to_ask_again() {
    let silence = Arc::new(Silence::before(&url()));
    let h = blocking({
        let silence = Arc::clone(&silence);
        move || reached(&silence, 1)
    });
    let _swept = Swept::after(&h);
    let partition = partition_of(1, 0);
    let account = accounts_in("ACC-TOLD-GONE", &partition, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    silence.falls();
    blocking(|| hold_ended(&refused(&h.one.1, |book| book.book(&account).map(drop))));
}

/// A database gone silent under a read of every account, once where each
/// partition is read was decided. Before, in words alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_of_every_account_a_database_falls_silent_under_is_told_when_to_ask_again() {
    let silence = Arc::new(Silence::before(&url()));
    let h = blocking({
        let silence = Arc::clone(&silence);
        move || reached(&silence, 1)
    });
    let _swept = Swept::after(&h);
    blocking(|| {
        h.zero.1.accounts().expect("both answer");
        let falls = Arc::new(move |_: &str| {
            silence.falls();
            Ok(())
        });
        points::arm("book.read.shared", "book", falls);
        let said = refused(&h.zero.1, |book| book.accounts());
        points::disarm("book.read.shared", "book");
        hold_ended(&said);
    });
}

/// What the account's database answers stands: a record, kept before
/// digests, that does not decode, and a relation it does not have. Neither is told to be asked
/// again, for asking again does not end it. A read it cancelled at its
/// statement's bound stays the kind the bus answers for load.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_its_database_answers_in_error_is_not_told_to_be_asked_again() {
    let h = blocking(|| {
        databases_reached(2, None, &[], &|d, url| match (d, url.contains('?')) {
            (1, true) => format!("{url}&options=-c%20statement_timeout%3D900"),
            (1, false) => format!("{url}?options=-c%20statement_timeout%3D900"),
            _ => url.to_string(),
        })
    });
    let partition = partition_of(1, 0);
    let account = accounts_in("ACC-TOLD-BAD", &partition, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    write_within(&h.one.0, &account, "one", Duration::from_secs(10))
        .await
        .unwrap();
    blocking(|| {
        let whole = |book: &Spread| book.book(&account).map(drop);
        whole(&h.one.1).expect("it reads");
        // Cancelled: the table locked past the session's bound.
        let mut locks = postgres::Client::connect(&h.urls[1], postgres::NoTls).unwrap();
        let mut held = locks.transaction().unwrap();
        held.batch_execute("LOCK TABLE book_entry IN ACCESS EXCLUSIVE MODE")
            .unwrap();
        let said = whole(&h.one.1).unwrap_err().on_the_bus();
        held.rollback().unwrap();
        assert!(said.contains(meridian_bus::CANCELLED_QUERY), "{said}");
        stands(&said);
        run(
            &h.urls[1],
            &format!(
                "ALTER TABLE book_entry DISABLE TRIGGER book_entry_append_only;
                 UPDATE book_entry SET meta = '\\xff', digest = '' WHERE account_id = '{account}'"
            ),
        );
        let said = refused(&h.one.1, whole);
        assert!(said.contains("did not read"), "{said}");
        stands(&said);
        // The account's move reads its entries too, and does not decode one.
        let to = partition_of(0, 0);
        let said = asked::within_any(|| moved_at(&h, "g1", &account, &to)).unwrap_err();
        assert!(said.contains("did not read"), "{said}");
        stands(&said);
        run(
            &h.urls[1],
            "ALTER TABLE book_entry RENAME TO book_entry_away",
        );
        let said = refused(&h.one.1, whole);
        run(
            &h.urls[1],
            "ALTER TABLE book_entry_away RENAME TO book_entry",
        );
        assert!(said.contains("[sqlstate 42P01]"), "{said}");
        stands(&said);
    });
    blocking(move || drop(h));
}

/// A partition let go and not opened: a read of every account, past its
/// hold. Its row naming a writer group past the count, asking again does not
/// help, and no retry-after says it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_of_every_account_is_told_when_to_ask_again_but_not_past_the_count() {
    let h = blocking(two_databases);
    let partition = partition_of(1, 0);
    accounts_in("ACC-TOLD-ALL", &partition, 1, &h.one.0, h.one.1.as_ref()).await;
    blocking(|| {
        let shut = "UPDATE book_partition_head SET state = 'let-go' WHERE partition";
        run(&h.urls[1], &format!("{shut} = '{partition}'"));
        let every = |book: &Spread| Store::accounts(book).map(drop);
        let said = refused(&h.zero.1, every);
        assert!(said.contains("is not open again yet"), "{said}");
        hold_ended(&said);
        let past = "UPDATE ownership_assignment SET writer_group = 2 WHERE store = 'bor' AND item";
        run(&h.record, &format!("{past} = '{partition}'"));
        let said = refused(&h.zero.1, every);
        assert!(said.contains("past the count"), "{said}");
        stands(&said);
    });
    blocking(move || drop(h));
}

/// A listing's first page at a member that holds no map yet, the record
/// silent; then answering, and refusing its login the right to be read: in
/// the server's words, naming the right, and not told to ask again, which
/// mends no grant (CTO 1228e, 4).
#[test]
fn a_listings_first_page_with_the_record_silent_is_told_when_to_ask_again() {
    let h = databases_placing(2, None, &[]);
    let (url, silent) = (h.record.to_string(), Arc::new(AtomicBool::new(false)));
    let told = Arc::clone(&silent);
    let member = record::asking(&h, move || match told.load(Ordering::SeqCst) {
        true => Err("no route to host".into()),
        false => postgres::Client::connect(&url, postgres::NoTls).map_err(|e| e.to_string()),
    });
    for d in 0..2 {
        member
            .database(d)
            .look_out_of_reach()
            .expect("the record answers");
    }
    silent.store(true, Ordering::SeqCst);
    let listed = |book: &Spread| {
        let read = AttributesRead {
            scope: Scope::Everything,
            account_id: String::new(),
            since: None,
            limit: 1,
            cursor: String::new(),
        };
        book.attributes(&read).map(drop)
    };
    let said = refused(&member, listed);
    assert!(said.contains("writer groups cannot be read"), "{said}");
    hold_ended(&said);
    for d in 0..2 {
        member.database(d).names_through_record(Arc::new(|| {
            let words = "permission denied for function ownership_items [sqlstate 42501]";
            Err(meridian_changes::generation::Unread::NoRight(words.into()))
        }));
    }
    let said = refused(&member, listed);
    assert!(said.contains("[sqlstate 42501]"), "{said}");
    assert!(!said.contains("ask again"), "{said}");
    stands(&said);
}

/// An account's move whose source, or target, went silent: nothing closed,
/// and told when to ask again.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_a_silent_database_stops_before_its_close_is_told_when_to_ask_again() {
    for silent in 0..2 {
        let silence = Arc::new(Silence::before(&url()));
        let h = blocking({
            let silence = Arc::clone(&silence);
            move || reached(&silence, silent)
        });
        let _swept = Swept::after(&h);
        let (from, to) = (partition_of(0, 0), partition_of(1, 0));
        let account = accounts_in("ACC-TOLD-MOVE", &from, 1, &h.zero.0, h.zero.1.as_ref())
            .await
            .remove(0);
        blocking(|| {
            let entries = |partition: &str| -> i64 {
                let mut client = postgres::Client::connect(&h.urls[0], postgres::NoTls).unwrap();
                let count = "SELECT count(*) FROM book_entry WHERE account_id = $1
                              AND partition = $2";
                let row = client.query_one(count, &[&account, &partition]).unwrap();
                row.get(0)
            };
            let before = entries(&from);
            silence.falls();
            let until = Some(Instant::now() + Duration::from_secs(4));
            let said = meridian_bus::read_after::within_deadline(until, || {
                asked::within_any(|| moved_at(&h, "g0", &account, &to))
            });
            let said = said.unwrap_err();
            hold_ended(&said);
            assert_eq!(entries(&from), before, "database {silent}: nothing closed");
        });
    }
}
