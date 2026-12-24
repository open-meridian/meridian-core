//! M2 4.2, Crashes, and I8: a move's source back open, its let-go lost,
//! once its target has opened. The sweep lets it go again where the range
//! open in the database the record names holds all of it, and holds the
//! range on both sides where that is not shown.

use super::back_open::{beside, in_record, Beside, Rows};
use super::*;

/// The range moved from database 2 to database 0 and open there, group 0's,
/// its source open again at the close.
fn stray(tag: &str) -> (Beside, Mover) {
    let made = beside(tag);
    let mover = made.mover("lake-0-next");
    let row = now(&made.record, &made.range);
    mover.finish_or_undo();
    made.finished(&row);
    made.set(2, "state = 'open', writer_group = 2");
    (made, mover)
}

/// Rows of `lake_latest` the range has in database `d`.
fn latest(made: &Beside, d: usize) -> i64 {
    session(&made.urls[d])
        .query_one(
            "SELECT count(*) FROM lake_latest WHERE partition = $1",
            &[&made.range],
        )
        .unwrap()
        .get(0)
}

/// One sweep lets the stray go, toward the group the record names, and
/// changes nothing where the range is open; it is served there.
fn let_go(made: &Beside, mover: &Mover) {
    let (before, row) = (made.rows(), now(&made.record, &made.range));
    mover.finish_or_undo();
    let mut after: Rows = before.clone();
    let stray = after[2].as_mut().unwrap();
    (stray.0, stray.3) = (0, "let-go".into());
    assert_eq!(made.rows(), after);
    assert_eq!(now(&made.record, &made.range), row, "the record written");
    assert_eq!(latest(made, 2), 0, "a latest read there answers none");
    assert_eq!(made.zeros[0].item_served(&made.range), Ok(()));
}

/// Held on both sides by a sweep for `why`, nothing written; still so after
/// the next, and a move by hand is refused in the same words.
fn stays_held(made: &Beside, mover: &Mover, why: &str) {
    let (before, row) = (made.rows(), now(&made.record, &made.range));
    for _ in 0..2 {
        mover.sweep();
        made.held_for(made.said(), why);
    }
    assert!(mover.begin(&made.range));
    let refused = mover.run(&made.range, 1, &Asked::default());
    let words = format!("{:?}", refused.expect_err("moved"));
    assert!(words.contains(why), "{words}");
    assert_eq!(made.rows(), before, "a row changed");
    assert_eq!(now(&made.record, &made.range), row, "the record written");
}

fn change_rows(made: &Beside, d: usize, change: &str) {
    let mut client = session(&made.urls[d]);
    client
        .batch_execute("SET session_replication_role = replica")
        .unwrap();
    let changed = client.execute(change, &[&made.range]).unwrap();
    assert!(changed > 0, "{change}");
}

#[test]
fn a_source_back_open_beside_its_open_target_is_let_go_by_the_sweep() {
    let (made, mover) = stray("lake-stray");
    assert!(latest(&made, 0) > 0, "the target's own latest versions");
    let kept = latest(&made, 0);
    let_go(&made, &mover);
    assert_eq!(latest(&made, 0), kept);
}

/// The oldest rows gone from one database and not yet from the other, as
/// each one's retention leaves them: no difference between the two.
#[test]
fn a_stray_is_let_go_whichever_database_kept_its_oldest_rows() {
    for d in [0, 2] {
        let (made, mover) = stray(&format!("lake-stray-kept{d}"));
        for database in [0, 2] {
            session(&made.urls[database])
                .batch_execute(&format!(
                    "CREATE TEMP TABLE next AS SELECT * FROM lake_row WHERE partition = '{range}';
                     UPDATE next SET sequence = 2, row_key = row_key || '-next';
                     INSERT INTO lake_row SELECT * FROM next;
                     UPDATE lake_partition SET head = 2 WHERE dataset = '{range}'",
                    range = made.range
                ))
                .unwrap();
        }
        in_record(&made, "closed_sequence = 2");
        let oldest = "DELETE FROM lake_row WHERE partition = $1 AND sequence = 1";
        change_rows(&made, d, oldest);
        let_go(&made, &mover);
    }
}

/// Written past the close: acknowledged there by a move the record lost.
#[test]
fn a_stray_past_the_close_is_held_and_named() {
    let (made, mover) = stray("lake-stray-past");
    made.set(2, "head = head + 1");
    stays_held(&made, &mover, "lake database 2 holds it through");
}

/// Another row at the same sequence.
#[test]
fn a_stray_whose_rows_differ_is_held_until_it_is_settled() {
    let (made, mover) = stray("lake-stray-differs");
    let changed = "UPDATE lake_row SET body = body || '\\x00'::bytea WHERE partition = $1";
    change_rows(&made, 2, changed);
    stays_held(&made, &mover, "the two differ there");
    // Reconciled: the sweep's own hold of it ends, on both sides.
    made.set(2, "state = 'let-go', writer_group = 0");
    mover.sweep();
    for d in [0, 2] {
        assert_eq!(made.zeros[d].item_served(&made.range), Ok(()));
    }
}

/// Written on between the compare and the lock: nothing is let go on what
/// was compared, and the next sweep names it.
#[test]
fn a_stray_written_after_it_was_compared_is_not_let_go() {
    let (made, mover) = stray("lake-stray-late");
    let (url, range) = (made.urls[2].to_string(), made.range.clone());
    points::arm(
        "lake.stray.compared",
        &made.range,
        Arc::new(move |_: &str| {
            let on = "UPDATE lake_partition SET head = head - 1 WHERE dataset = $1";
            session(&url).execute(on, &[&range]).unwrap();
            Ok(())
        }),
    );
    mover.sweep();
    points::disarm("lake.stray.compared", &made.range);
    let left = made.rows()[2].clone().unwrap();
    assert_eq!((left.3.as_str(), left.4), ("open", made.closed - 1));
}
