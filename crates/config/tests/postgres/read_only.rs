//! M2 6.2: no write runs under a caller's time but the ones named. A test's
//! build gives what is asked in time sessions that can't write.

use std::time::Duration;

use super::account::moving_accounts;
use super::assignment::{intent, item, movable, opener};
use meridian_changes::answering::{until, Answers, Sessions};
use meridian_changes::as_read::{AsRead, Asks};
use meridian_changes::seat::Seat;
use meridian_changes::{account, assignment};
use meridian_clock::Deadline;

const WRITES: &str = "INSERT INTO ownership_account (account_id, partition) VALUES ('ACC-9', 'P0')";

fn refused(wrote: Result<u64, postgres::Error>) {
    let code = wrote
        .expect_err("written under a caller's time")
        .code()
        .cloned();
    let read_only = postgres::error::SqlState::READ_ONLY_SQL_TRANSACTION;
    assert_eq!(code, Some(read_only));
}

/// A session of a store's pool writes for whoever gives it no time, before
/// and after it was one that is given one's.
#[test]
fn a_session_checked_out_under_a_callers_time_writes_nothing() {
    let (url, _store, _holders) = moving_accounts("own_read_only_pool");
    let config: postgres::Config = url.parse().unwrap();
    let tls = meridian_changes::tls::database_tls().unwrap();
    let pool = r2d2::Pool::builder().max_size(1);
    let pool = Sessions::new(pool, config, tls, Answers::of("the record")).unwrap();
    let undo = "DELETE FROM ownership_account WHERE account_id = 'ACC-9'";
    for _ in 0..2 {
        let mut session = pool.get().unwrap();
        assert_eq!(session.execute(WRITES, &[]).unwrap(), 1);
        assert_eq!(session.execute(undo, &[]).unwrap(), 1);
        drop(session);
        let end = Deadline::after(Duration::from_secs(5));
        refused(until(end, || pool.get().unwrap().execute(WRITES, &[])));
    }
}

/// A session on the record opened for an ask given a time: only a first
/// placement and the record's changes write on it, and the reads that hold
/// the rows they read answer.
#[test]
fn a_session_on_the_record_given_a_time_writes_what_is_named_alone() {
    let (url, _store, [zero, _]) = moving_accounts("own_read_only");
    let (open, asks) = (opener(&url), Asks::default());
    let wrote = asks.list_in_time(&open, |client| Ok(client.execute(WRITES, &[])));
    refused(wrote.unwrap());

    let placed = asks.list_in_time(&open, |client| account::place(client, "ACC-2", "P0"));
    assert_eq!(placed.as_deref(), Ok("P0"));
    let read = super::account::newest(&url);
    let moved = account::move_to(&asks, &open, "ACC-1", "P0", "P1", &zero, read);
    assert_eq!(moved.as_deref(), Ok("P1"));

    let (url, _store, mover) = movable("own_read_only_item", "bor");
    let (open, of) = (opener(&url), item("bor", "P1"));
    let read = asks.list_in_time(&open, {
        let of = of.clone();
        move |client| {
            let read = assignment::now(client, &of)?;
            // Held as it was read, the session writes nothing after.
            refused(client.execute(WRITES, &[]));
            Ok(read)
        }
    });
    let read = read.unwrap().unwrap();
    let seat = Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 2,
    };
    let as_read = AsRead::new(open.clone(), of.clone(), read.clone(), seat, mover.clone());
    as_read.still().unwrap();
    as_read.still().unwrap();
    let change = intent(&read, (1, 1), "first");
    assignment::set(&asks, &open, &of, &change, &mover).unwrap();
}
