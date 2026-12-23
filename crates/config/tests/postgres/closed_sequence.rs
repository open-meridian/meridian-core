//! M2 2.2; 4.2 step 4: the sequence an item's last move closed at, on its
//! row in the record, written by the switch in its own transaction
//! (configuration migration 0045).

use super::assignment::{intent, item, movable, opener};
use super::ownership::client;
use super::*;
use meridian_changes::assignment::{self, Change, Moved};

/// The switch writes it, and the read of the item and the list both answer
/// it; an abort of the next move keeps it.
#[test]
fn a_switch_writes_the_sequence_its_source_closed_at() {
    let (url, _store, mover) = movable("own_closed_seq", "bor");
    let open = opener(&url);
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    assert_eq!(read.closed_sequence, None, "never moved");
    let set = |change: &Change| assignment::set(&open, &p1, change, &mover).unwrap();
    set(&intent(&read, (1, 1), "moved by the operator"));
    set(&Change::Switch {
        read: assignment::now(&mut record, &p1).unwrap().unwrap(),
        kind: Moved::Partition,
        closed_sequence: 412,
    });
    let switched = assignment::now(&mut record, &p1).unwrap().unwrap();
    assert_eq!(switched.closed_sequence, Some(412));
    let listed = assignment::list(&mut record, "bor", Some(1)).unwrap();
    assert_eq!(
        listed
            .items
            .iter()
            .find(|held| held.item == "P1")
            .map(|held| held.assigned.closed_sequence),
        Some(Some(412)),
        "answered with a take's items"
    );
    set(&intent(&switched, (0, 0), "moved back"));
    set(&Change::Abort {
        read: assignment::now(&mut record, &p1).unwrap().unwrap(),
    });
    assert_eq!(
        assignment::now(&mut record, &p1).unwrap(),
        Some(switched),
        "an abort leaves the row as the last switch wrote it"
    );
}

/// An older binary's switch names no sequence: still answered, and the row
/// keeps none, never the one an earlier move closed at.
#[test]
fn a_switch_that_names_no_sequence_leaves_none() {
    let (url, _store, mover) = movable("own_closed_none", "bor");
    let open = opener(&url);
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    assignment::set(&open, &p1, &intent(&read, (1, 1), "moved"), &mover).unwrap();
    record
        .execute(
            "UPDATE ownership_assignment SET closed_sequence = 5 WHERE store = 'bor' AND item = 'P1'",
            &[],
        )
        .unwrap();
    record
        .query_one(
            "SELECT generation, epoch
               FROM ownership_move_switch('bor', 'P1', $1, $2, $3, 1, 1, 'PartitionMoved', $4, $5,
                                          $6)",
            &[
                &(read.writer_group as i32),
                &(read.database.unwrap() as i32),
                &(read.token.epoch as i64),
                &mover.holder,
                &(mover.seat.generation as i32),
                &(mover.seat.epoch as i64),
            ],
        )
        .expect("an older binary's call, by its eleven arguments");
    let row = assignment::now(&mut record, &p1).unwrap().unwrap();
    assert_eq!((row.writer_group, row.closed_sequence), (1, None));
}

/// The functions made again keep who may call them: a member of the
/// version before, still serving while the migration has run, is not
/// refused.
#[test]
fn the_functions_made_again_keep_the_logins_that_could_call_them() {
    let (url, _store, _mover) = movable("own_closed_acl", "bor");
    let mut record = client(&url);
    let schema = format!("before_45_{}", unique());
    let login = format!("own_closed_{}", unique());
    record
        .batch_execute(&format!(
            "CREATE SCHEMA {schema}; CREATE ROLE {login}; SET search_path = {schema}"
        ))
        .unwrap();
    let (last, before) = meridian_changes::scratch::OWNERSHIP_RECORD
        .split_last()
        .unwrap();
    assert_eq!(last.0, 45);
    for (version, sql) in before {
        record
            .batch_execute(sql)
            .unwrap_or_else(|failed| panic!("{version}: {failed:?}"));
    }
    record
        .batch_execute(&format!(
            "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA {schema} TO {login}"
        ))
        .unwrap();
    record
        .batch_execute(last.1)
        .unwrap_or_else(|failed| panic!("45: {failed:?}"));
    let refused: Vec<String> = record
        .query(
            "SELECT p.proname::text FROM pg_proc p
              WHERE p.pronamespace = $1::text::regnamespace
                AND NOT has_function_privilege($2::text, p.oid, 'EXECUTE')",
            &[&schema, &login],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    record
        .batch_execute(&format!(
            "DROP SCHEMA {schema} CASCADE; DROP OWNED BY {login}; DROP ROLE {login}"
        ))
        .unwrap();
    assert!(refused.is_empty(), "no longer callable: {refused:?}");
}
