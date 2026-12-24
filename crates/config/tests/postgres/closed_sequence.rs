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

/// A switch that names no close is refused, by a call without one, as an
/// older binary's, and by one that gives null: nothing is written, so no
/// target is ever opened at whatever its database holds.
#[test]
fn a_switch_that_names_no_close_is_refused_and_writes_nothing() {
    let (url, _store, mover) = movable("own_closed_none", "bor");
    let open = opener(&url);
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    assignment::set(&open, &p1, &intent(&read, (1, 1), "moved"), &mover).unwrap();
    let moving = assignment::now(&mut record, &p1).unwrap();
    let changes = |record: &mut postgres::Client| -> i64 {
        record
            .query_one("SELECT count(*) FROM ownership_change", &[])
            .unwrap()
            .get(0)
    };
    let before = changes(&mut record);
    for (last, says) in [("", "does not exist"), (", NULL", "names no close")] {
        let words = record
            .query_one(
                &format!(
                    "SELECT generation, epoch
                       FROM ownership_move_switch('bor', 'P1', $1, $2, $3, 1, 1, 'PartitionMoved',
                                                  $4, $5, $6{last})"
                ),
                &[
                    &(read.writer_group as i32),
                    &(read.database.unwrap() as i32),
                    &(read.token.epoch as i64),
                    &mover.holder,
                    &(mover.seat.generation as i32),
                    &(mover.seat.epoch as i64),
                ],
            )
            .err()
            .and_then(|failed| failed.as_db_error().map(|db| db.message().to_string()))
            .unwrap_or_else(|| "switched".into());
        assert!(words.contains(says), "{words}");
    }
    assert_eq!(assignment::now(&mut record, &p1).unwrap(), moving);
    assert_eq!(changes(&mut record), before, "nothing written");
}

/// M2 4.2 step 5: a later move closes at the last one's sequence or past
/// it, or its source lost what the last one compared. A switch below it is
/// refused by name, and the row keeps the close. Before, it was lowered,
/// and nothing said any more that something was missing.
#[test]
fn a_switch_below_the_last_moves_close_is_refused_and_the_close_kept() {
    let (url, _store, mover) = movable("own_closed_lower", "bor");
    let open = opener(&url);
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let read = |record: &mut postgres::Client| assignment::now(record, &p1).unwrap().unwrap();
    let moved = |record: &mut postgres::Client, to: (u32, u32), closed_sequence: u64| {
        let intended = intent(&read(record), to, "moved");
        assignment::set(&open, &p1, &intended, &mover).unwrap();
        let switch = Change::Switch {
            read: read(record),
            kind: Moved::Partition,
            closed_sequence,
        };
        assignment::set(&open, &p1, &switch, &mover)
    };
    moved(&mut record, (1, 1), 10).unwrap();
    let refused = moved(&mut record, (0, 0), 7);
    let row = read(&mut record);
    assert_eq!(row.closed_sequence, Some(10), "lowered: {refused:?}");
    assert_eq!((row.writer_group, row.moving_to), (1, Some((0, 0))));
    let words = refused.expect_err("switched below its close").to_string();
    for said in ["P1", "closed at sequence 10", "at 7"] {
        assert!(words.contains(said), "{said} not said: {words}");
    }
    // At the same sequence, nothing written between, it is switched.
    assignment::set(&open, &p1, &Change::Abort { read: row }, &mover).unwrap();
    moved(&mut record, (0, 0), 10).unwrap();
    assert_eq!(read(&mut record).closed_sequence, Some(10));
}

/// The switch's own change row says the close too (decisions/031).
#[test]
fn a_switchs_change_row_says_the_sequence_its_source_closed_at() {
    let (url, _store, mover) = movable("own_closed_change", "bor");
    let open = opener(&url);
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    assignment::set(&open, &p1, &intent(&read, (1, 1), "moved"), &mover).unwrap();
    let switch = Change::Switch {
        read: assignment::now(&mut record, &p1).unwrap().unwrap(),
        kind: Moved::Partition,
        closed_sequence: 412,
    };
    let token = assignment::set(&open, &p1, &switch, &mover).unwrap();
    let became: String = record
        .query_one(
            "SELECT became FROM ownership_change WHERE cause = 'PartitionMoved'
              ORDER BY sequence DESC LIMIT 1",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(became, format!("1/1@{} closed at 412", token.epoch));
}

/// The functions made again keep who may call them: a member of the
/// version before, still serving while the migration has run, is not
/// refused.
#[test]
fn the_functions_made_again_keep_the_logins_that_could_call_them() {
    for made_again in [45, 46] {
        logins_kept_by(made_again);
    }
}

fn logins_kept_by(made_again: i32) {
    let (url, _store, _mover) = movable("own_closed_acl", "bor");
    let mut record = client(&url);
    let schema = format!("before_{made_again}_{}", unique());
    let login = format!("own_closed_{}", unique());
    record
        .batch_execute(&format!(
            "CREATE SCHEMA {schema}; CREATE ROLE {login}; SET search_path = {schema}"
        ))
        .unwrap();
    let versions = meridian_changes::scratch::OWNERSHIP_RECORD;
    let at = versions
        .iter()
        .position(|(version, _)| i64::from(*version) == i64::from(made_again))
        .expect("the migration");
    let (before, last) = (&versions[..at], versions[at]);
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
        .unwrap_or_else(|failed| panic!("{made_again}: {failed:?}"));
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
    assert!(
        refused.is_empty(),
        "no longer callable after {made_again}: {refused:?}"
    );
}

/// The item's own epoch, which its last switch minted, is answered beside
/// its token (0046): a take of its group's seat raises the token's epoch and
/// leaves the item's. By the read of the item and by the list alike.
#[test]
fn an_items_own_epoch_is_answered_apart_from_its_tokens() {
    let (url, _store, mover) = movable("own_item_epoch", "bor");
    let open = opener(&url);
    let mut record = client(&url);
    let p1 = item("bor", "P1");
    let read = assignment::now(&mut record, &p1).unwrap().unwrap();
    assignment::set(&open, &p1, &intent(&read, (1, 1), "moved"), &mover).unwrap();
    let switch = Change::Switch {
        read: assignment::now(&mut record, &p1).unwrap().unwrap(),
        kind: Moved::Partition,
        closed_sequence: 3,
    };
    let switched = assignment::set(&open, &p1, &switch, &mover).unwrap();
    let raised = i64::try_from(switched.epoch + 5).unwrap();
    record
        .execute(
            "UPDATE ownership_seat SET epoch = $1 WHERE store = 'bor' AND writer_group = 1",
            &[&raised],
        )
        .unwrap();
    let now = assignment::now(&mut record, &p1).unwrap().unwrap();
    assert_eq!(
        (now.token.epoch, now.item_epoch),
        (switched.epoch + 5, Some(switched.epoch)),
        "the seat's take raises the token's alone"
    );
    let listed = assignment::list(&mut record, "bor", Some(1)).unwrap();
    let held = listed.items.iter().find(|held| held.item == "P1");
    assert_eq!(held.map(|held| &held.assigned), Some(&now), "the list's too");
}

/// A record whose functions do not answer an item's own epoch yet, a store
/// started before configuration migration 0046: read all the same, that
/// epoch as not known, never as the token's.
#[test]
fn a_record_before_the_items_own_epoch_answers_none() {
    let (url, _store, _mover) = movable("own_item_epoch_none", "bor");
    let mut record = client(&url);
    record
        .batch_execute(
            "ALTER FUNCTION ownership_item_now(text, text) RENAME TO item_now_46;
             ALTER FUNCTION ownership_list_items(text, integer) RENAME TO list_items_46;
             CREATE FUNCTION ownership_item_now(store text, item text, OUT writer_group integer,
                 OUT database integer, OUT state text, OUT target_group integer,
                 OUT target_database integer, OUT generation integer, OUT epoch bigint,
                 OUT closed_sequence bigint) LANGUAGE sql AS $$
                 SELECT writer_group, database, state, target_group, target_database, generation,
                        epoch, closed_sequence FROM item_now_46($1, $2) $$;
             CREATE FUNCTION ownership_list_items(s text, g integer)
             RETURNS TABLE (watermark bigint, seat_epoch bigint, item text, writer_group integer,
                 database integer, state text, target_group integer, target_database integer,
                 generation integer, epoch bigint, closed_sequence bigint) LANGUAGE sql AS $$
                 SELECT watermark, seat_epoch, item, writer_group, database, state, target_group,
                        target_database, generation, epoch, closed_sequence
                   FROM list_items_46($1, $2) $$;",
        )
        .unwrap();
    let now = assignment::now(&mut record, &item("bor", "P1")).unwrap();
    let now = now.expect("the item");
    assert!(now.token.epoch > 0, "its token is answered: {now:?}");
    assert_eq!(now.item_epoch, None);
    let listed = assignment::list(&mut record, "bor", None).unwrap();
    let held = listed.items.iter().find(|held| held.item == "P1");
    assert_eq!(held.map(|held| held.assigned.item_epoch), Some(None));
}
