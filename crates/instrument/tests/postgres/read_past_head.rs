//! A read of a captured log past its partition's head, as a member's probe
//! asks it: answered from the head row alone, so a page of the log that
//! cannot be read does not fail it.

use super::change_log::isolated;
use super::*;
use meridian_changes::{ReadChangesReply, ReadError, CONTROL, PAGE_MOST};
use meridian_instrument::postgres::CHANGES;

/// What a member's probe asks after.
const PAST: u64 = i64::MAX as u64;

fn ask(
    client: &mut postgres::Client,
    partition: &str,
    after: u64,
) -> Result<ReadChangesReply, ReadError> {
    CHANGES.read(client, partition, after, PAGE_MOST)
}

#[test]
fn a_read_past_the_head_answers_while_the_log_itself_cannot_be_read() {
    let (url, store) = isolated();
    store
        .take_over(&meridian_changes::TookOver::unnamed("a test"))
        .unwrap();
    minted(&store, "PST");
    let mut holding = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    holding
        .batch_execute("BEGIN; LOCK TABLE instrument_change IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let mut reader = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    reader.batch_execute("SET statement_timeout = 500").unwrap();
    for partition in ["instrument", CONTROL] {
        // At the head it does read the log: the lock is what it says it is.
        let at_head = ask(&mut reader, partition, 1);
        assert!(
            matches!(at_head, Err(ReadError::Unavailable(_))),
            "{partition}, at its head: {at_head:?}"
        );
        for after in [2, PAST, u64::MAX] {
            let reply = ask(&mut reader, partition, after)
                .unwrap_or_else(|failed| panic!("{partition}, after {after}: {failed}"));
            assert!(reply.changes.is_empty());
            assert_eq!(
                (reply.head, reply.lowest_kept, reply.epoch),
                (1, 1, 2),
                "{partition}, after {after}"
            );
        }
    }
    holding.batch_execute("ROLLBACK").unwrap();
}

#[test]
fn a_read_at_the_head_still_says_the_lowest_sequence_the_log_holds() {
    let (url, store) = isolated();
    minted(&store, "ATA");
    minted(&store, "ATB");
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    client
        .batch_execute("DELETE FROM instrument_change WHERE sequence = 1")
        .unwrap();
    let at = ask(&mut client, "instrument", 2).unwrap();
    assert!(at.changes.is_empty());
    assert_eq!((at.head, at.lowest_kept), (2, 2));
}

#[test]
fn what_a_read_past_the_head_says_is_kept_is_never_above_the_logs_floor() {
    let (url, store) = isolated();
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    // The least sequence an asker may stand after, and one more: the floor
    // the reads up to the head are held to.
    let floor = |client: &mut postgres::Client, head: u64| {
        (0..=head)
            .find(|after| {
                !matches!(
                    ask(client, "instrument", *after),
                    Err(ReadError::Behind { .. })
                )
            })
            .expect("an asker at the head is never behind")
            + 1
    };
    let mut said = |shape: &str, change: &str, lowest_kept: u64, floor_is: u64| {
        client.batch_execute(change).unwrap();
        let past = ask(&mut client, "instrument", PAST).unwrap();
        let floor = floor(&mut client, past.head);
        assert_eq!(
            (past.lowest_kept, floor),
            (lowest_kept, floor_is),
            "{shape}"
        );
        assert!(past.lowest_kept <= floor, "{shape}");
    };
    said("no change yet", "", 0, 1);
    for tag in ["FLA", "FLB", "FLC"] {
        minted(&store, tag);
    }
    said("whole", "", 1, 1);
    said(
        "its first change gone",
        "DELETE FROM instrument_change WHERE sequence = 1",
        1,
        2,
    );
    said(
        "kept from its last change",
        "UPDATE instrument_change_head SET kept_from = 3 WHERE partition = 'instrument'",
        3,
        3,
    );
    said(
        "installed over rows it held, nothing logged since",
        "DELETE FROM instrument_change;
         UPDATE instrument_change_head SET kept_from = 4 WHERE partition = 'instrument'",
        0,
        4,
    );
}

#[test]
fn a_partition_the_log_does_not_hold_is_refused_past_any_head() {
    let (url, _store) = isolated();
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let refused = ask(&mut client, "book", PAST);
    assert!(
        matches!(&refused, Err(ReadError::UnknownPartition(named)) if named == "book"),
        "{refused:?}"
    );
    // Nor one its head table has no row for.
    client
        .batch_execute("DELETE FROM instrument_change_head WHERE partition = 'control'")
        .unwrap();
    let refused = ask(&mut client, CONTROL, PAST);
    assert!(
        matches!(&refused, Err(ReadError::UnknownPartition(named)) if named == CONTROL),
        "{refused:?}"
    );
}
