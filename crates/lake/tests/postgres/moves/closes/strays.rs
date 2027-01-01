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

/// A second row at `second` in both databases, the record's close there.
fn closed_at(made: &Beside, second: i64) {
    for database in [0, 2] {
        session(&made.urls[database])
            .batch_execute(&format!(
                "CREATE TEMP TABLE next AS SELECT * FROM lake_row WHERE partition = '{range}';
                 UPDATE next SET sequence = {second}, row_key = row_key || '-next';
                 INSERT INTO lake_row SELECT * FROM next;
                 UPDATE lake_partition SET head = {second} WHERE dataset = '{range}'",
                range = made.range
            ))
            .unwrap();
    }
    in_record(made, &format!("closed_sequence = {second}"));
}

/// How often `then` ran, at each compare of the range's rows.
fn at_each_compare(
    made: &Beside,
    then: impl Fn() + Send + Sync + 'static,
) -> Arc<std::sync::atomic::AtomicUsize> {
    let compared = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = Arc::clone(&compared);
    points::arm(
        "lake.stray.kept",
        &made.range,
        Arc::new(move |_: &str| {
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            then();
            Ok(())
        }),
    );
    compared
}

const DIFFERS: &str = "UPDATE lake_row SET body = body || '\\x00'::bytea WHERE partition = $1";

/// A mismatch is compared once, and again only where a head it was found at
/// has changed: every sweep holds the range all the same.
#[test]
fn a_mismatch_is_compared_again_only_where_a_head_changes() {
    let (made, mover) = stray("lake-stray-once");
    change_rows(&made, 2, DIFFERS);
    let compared = at_each_compare(&made, || ());
    let count = || compared.load(std::sync::atomic::Ordering::SeqCst);
    for _ in 0..3 {
        mover.finish_or_undo();
        made.held_for(made.said(), "the two differ there");
    }
    assert_eq!(count(), 1, "compared at each sweep");
    made.set(2, "epoch = epoch + 1");
    mover.finish_or_undo();
    points::disarm("lake.stray.kept", &made.range);
    assert_eq!(count(), 2, "not compared at its other token");
}

/// However long it is compared, a move of another range goes on.
#[test]
fn a_move_does_not_wait_for_a_compare() {
    let (made, mover) = stray("lake-stray-apart");
    let mover = Arc::new(mover);
    let (another, went) = (Arc::clone(&mover), Arc::new(std::sync::Mutex::new(None)));
    let answered = Arc::clone(&went);
    at_each_compare(&made, move || {
        let (said, ran) = std::sync::mpsc::channel();
        let another = Arc::clone(&another);
        std::thread::spawn(move || {
            let ran = another.run("coinbase-1:no-such-range", 1, &Asked::default());
            said.send(ran.is_err()).ok();
        });
        let ran = ran.recv_timeout(std::time::Duration::from_secs(5));
        *answered.lock().unwrap() = Some(ran.is_ok());
    });
    let_go(&made, &mover);
    points::disarm("lake.stray.kept", &made.range);
    assert_eq!(*went.lock().unwrap(), Some(true), "it waited");
}

/// Retention removes the oldest rows of one database as the two are
/// compared: no mismatch, and the next sweep compares them again.
#[test]
fn rows_removed_as_a_stray_is_compared_are_no_mismatch() {
    for d in [0, 2] {
        let (made, mover) = stray(&format!("lake-stray-aged{d}"));
        closed_at(&made, 2);
        let (url, range) = (made.urls[d].to_string(), made.range.clone());
        at_each_compare(&made, move || {
            let mut client = session(&url);
            client
                .batch_execute("SET session_replication_role = replica")
                .unwrap();
            let oldest = "DELETE FROM lake_row WHERE partition = $1 AND sequence = 1";
            client.execute(oldest, &[&range]).unwrap();
        });
        let before = made.rows();
        mover.finish_or_undo();
        points::disarm("lake.stray.kept", &made.range);
        assert_eq!(made.rows(), before, "let go on what was not alike");
        assert_eq!(made.zeros[0].item_served(&made.range), Ok(()), "held");
        let_go(&made, &mover);
    }
}

/// A difference past the sequences one statement digests is one.
#[test]
fn a_stray_whose_last_row_differs_far_on_is_held() {
    let (made, mover) = stray("lake-stray-far");
    closed_at(&made, 1_000_001);
    change_rows(&made, 2, &format!("{DIFFERS} AND sequence > 1"));
    stays_held(&made, &mover, "the two differ there");
}

/// Every row up to the stray's head aged out where the record names the
/// range, which was written on there: nothing to compare. Let go, its own
/// rows kept, and the range served; one row left as old, it is compared.
#[test]
fn a_stray_the_named_range_has_aged_out_is_let_go_and_keeps_its_rows() {
    for all in [true, false] {
        let (made, mover) = stray("lake-stray-out");
        closed_at(&made, 2);
        session(&made.urls[0])
            .batch_execute(&format!(
                "CREATE TEMP TABLE next AS SELECT * FROM lake_row
                  WHERE partition = '{range}' AND sequence = 2;
                 UPDATE next SET sequence = 3, row_key = row_key || '-on';
                 INSERT INTO lake_row SELECT * FROM next;
                 UPDATE lake_partition SET head = 3 WHERE dataset = '{range}'",
                range = made.range
            ))
            .unwrap();
        // Unlike the named range's, were they compared.
        change_rows(&made, 2, DIFFERS);
        let aged = if all { 3 } else { 2 };
        let aged = format!("DELETE FROM lake_row WHERE partition = $1 AND sequence < {aged}");
        change_rows(&made, 0, &aged);
        let kept = if all {
            "kept_from = 3"
        } else {
            "kept_from = 2"
        };
        made.set(0, kept);
        if !all {
            stays_held(&made, &mover, "the two differ there");
            continue;
        }
        let_go(&made, &mover);
        let kept: i64 = session(&made.urls[2])
            .query_one(
                "SELECT count(*) FROM lake_row WHERE partition = $1",
                &[&made.range],
            )
            .unwrap()
            .get(0);
        assert_eq!(kept, 2, "its rows");
    }
}

/// Every row of the stray removed before the named database's are: the two
/// differ, and it is held. Once those are removed too there is nothing left
/// to compare, and it is let go. Before, the named database's first row was
/// asked for, of which there is none: it was held for good.
#[test]
fn a_stray_with_every_row_removed_is_let_go_once_the_named_ranges_are_too() {
    let (made, mover) = stray("lake-stray-emptied");
    super::no_rows::emptied(&made.urls[2], &made.range, true);
    stays_held(&made, &mover, "the two differ there");
    super::no_rows::emptied(&made.urls[0], &made.range, true);
    let_go(&made, &mover);
}

/// A write to a range held as a mismatch, open in two databases, is refused
/// as one held for a reason read ([`meridian_lake::StoreError::Unserved`]),
/// which the stream passes with a warning; one whose open is still owed
/// waits, and the stream behind it (M2 6.2; the ruling of 2026-12-24).
#[test]
fn a_write_to_a_range_held_as_a_mismatch_is_told_from_one_whose_open_is_owed() {
    let write = |made: &Beside| {
        let rows = vec![trade(&made.range, "held", "BTC-USD", 11)];
        made.zeros[0].record(&made.range, rows, 2_000)
    };
    let (made, mover) = stray("lake-stray-stated");
    made.set(2, "head = head + 1");
    stays_held(&made, &mover, "lake database 2 holds it through");
    let refused = write(&made).expect_err("held");
    assert!(
        matches!(&refused, meridian_lake::StoreError::Unserved(words)
            if words.contains("lake database 2 holds it through")),
        "{refused:?}"
    );
    let owed = beside("lake-owed-waits");
    let refused = write(&owed).expect_err("not opened yet");
    assert!(
        matches!(refused, meridian_lake::StoreError::Held(_)),
        "{refused:?}"
    );
}
