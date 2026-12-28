//! M2 4.2 step 5, 4.6 (DL 2026-12-23, "PR 1a-moves, the hold on an `open`
//! row"): a move switched, its target let go and whole, and its source back
//! open where a failover lost its let-go. The next sweep finishes it where
//! all eight conditions hold; where any one does not, both stay as they are,
//! held and named.

use super::deposed::once_at;
use super::*;

/// The three databases, group 0's stores over them, a range moved from
/// database 2 to database 0 and closed at `closed`, and the record.
pub(super) struct Beside {
    pub(super) urls: Vec<Scratch>,
    pub(super) zeros: Vec<Arc<PostgresStore>>,
    pub(super) range: String,
    pub(super) record: Scratch,
    pub(super) closed: i64,
}

/// What a sweep changes: each database's row.
pub(super) type Rows = Vec<Option<(i32, i64, i32, String, i64)>>;

/// The range switched to database 0 and not opened there, its source open
/// again in database 2 as a writer's take left it.
pub(super) fn beside(tag: &str) -> Beside {
    let (urls, zeros, range, record) = three_databases(tag);
    let made = Beside {
        closed: head_of(&urls[2], &range),
        urls,
        zeros,
        range,
        record,
    };
    points::arm(
        "lake.switch.between",
        &made.range,
        Arc::new(|_: &str| -> Result<(), String> { Err("the mover stopped here".into()) }),
    );
    let ran = made.mover("lake-0").run(&made.range, 0, &Asked::default());
    points::disarm("lake.switch.between", &made.range);
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    for store in &made.zeros {
        meridian_lake::Store::in_stream(&**store, meridian_lake::postgres::NO_STREAM);
    }
    made.set(2, "state = 'open', writer_group = 2, generation = 1");
    made
}

impl Beside {
    pub(super) fn mover(&self, holder: &str) -> Mover {
        Mover::new(
            self.zeros.clone(),
            self.zeros[0].groups(),
            Settings {
                switch: std::time::Duration::from_secs(5),
                ..Default::default()
            },
            Arc::new(SystemClock),
        )
        .through_record(
            opener(&self.record),
            super::raised::seat_of(&self.record, holder, 3),
        )
    }

    pub(super) fn set(&self, d: usize, what: &str) {
        set(&self.urls[d], &self.range, what);
    }

    /// Whole in database 1 too, let go there.
    pub(super) fn also_in_the_third(&self) {
        let source = &self.zeros[2];
        self.zeros[1]
            .copy_range_from(source, &self.range, 0, None)
            .unwrap();
        self.zeros[1]
            .point_moved_in(source, &self.range, self.closed as u64, 1, None)
            .unwrap();
    }

    pub(super) fn rows(&self) -> Rows {
        let row = |url: &Scratch| {
            session(url)
                .query_opt(
                    "SELECT writer_group, epoch, generation, state, head FROM lake_partition
                      WHERE dataset = $1",
                    &[&self.range],
                )
                .unwrap()
                .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4)))
        };
        self.urls.iter().map(row).collect()
    }

    /// One sweep changes no row; and what it says of the range is answered.
    pub(super) fn not_finished(&self) -> String {
        let before = self.rows();
        self.mover("lake-0-next").finish_or_undo();
        assert_eq!(self.rows(), before, "a row changed");
        self.said()
    }

    pub(super) fn said(&self) -> String {
        let here = self.zeros[0].item_served(&self.range);
        here.err().unwrap_or_else(|| "not held".into())
    }

    /// Held in database 0 and database 2, for `why`, by one sweep, and by
    /// the whole of the next: the count's moves come after the owed ones.
    pub(super) fn stays_held(&self, why: &str) {
        self.held_for(self.not_finished(), why);
        let before = self.rows();
        let mover = self.mover("lake-0-whole");
        let row = now(&self.record, &self.range);
        mover.sweep();
        assert_eq!(self.rows(), before, "a row changed by the count's move");
        assert_eq!(now(&self.record, &self.range), row, "the record written");
        self.held_for(self.said(), why);
    }

    pub(super) fn held_for(&self, words: String, why: &str) {
        for said in ["lake database 0", "until it is reconciled", why] {
            assert!(words.contains(said), "{said} not said: {words}");
        }
        assert_eq!(
            self.zeros[2].item_served(&self.range),
            Err(words),
            "the source's side"
        );
    }

    /// The source let go at the close and the range open in database 0
    /// under the record's token, with the source's rows; the record as it
    /// was.
    pub(super) fn finished(&self, row: &meridian_changes::assignment::Assigned) {
        assert_eq!(now(&self.record, &self.range), *row, "the record written");
        let rows = self.rows();
        let (source, target) = (rows[2].clone().unwrap(), rows[0].clone().unwrap());
        assert_eq!((source.3.as_str(), source.4), ("let-go", self.closed));
        assert_eq!(
            target,
            (
                0,
                row.token.epoch as i64,
                row.token.generation as i32,
                "open".into(),
                self.closed
            )
        );
        let tip = |d: usize| self.zeros[d].range_tip(&self.range).unwrap().unwrap();
        assert_eq!(tip(0).held_digest, tip(2).held_digest);
    }
}

fn set(url: &str, range: &str, what: &str) {
    let set = format!("UPDATE lake_partition SET {what} WHERE dataset = $1");
    assert_eq!(session(url).execute(&set, &[&range]).unwrap(), 1);
}

/// The item's own row and its seat, as `what` sets them in the record.
pub(super) fn in_record(made: &Beside, what: &str) {
    let set = format!("UPDATE ownership_assignment SET {what} WHERE store = 'lake' AND item = $1");
    let mut client = session(&made.record);
    assert_eq!(client.execute(&set, &[&made.range]).unwrap(), 1);
}

/// With no write-ahead stream, as `tolerant` has none.
#[test]
fn a_move_whose_source_is_back_open_at_its_close_is_finished_in_no_stream() {
    let made = beside("lake-beside");
    let mover = made.mover("lake-0-next");
    let row = now(&made.record, &made.range);
    mover.finish_or_undo();
    made.finished(&row);
}

/// The same in a stream, as `ha` has one, its move from one writer group to
/// another: the let-go was lost with its take-back point, so where the
/// target takes the source's writes from is not known. Held, and named.
#[test]
fn a_move_whose_source_is_back_open_in_a_stream_is_held() {
    let made = beside("lake-beside-stream");
    for store in &made.zeros {
        meridian_lake::Store::in_stream(&**store, 1);
    }
    let words = made.not_finished();
    for said in ["the write-ahead stream writer group 0", "is not known"] {
        assert!(words.contains(said), "{said} not said: {words}");
    }
}

/// The mover stopped once the source is let go again: the next sweep opens
/// the range, as any whose two rows are let go.
#[test]
fn a_finish_stopped_before_its_open_is_opened_by_the_next_sweep() {
    let made = beside("lake-beside-stop");
    points::arm(
        "lake.look.switch-owed",
        &made.range,
        Arc::new(|_: &str| -> Result<(), String> { Err("the mover stopped here".into()) }),
    );
    made.mover("lake-0-stops").finish_or_undo();
    points::disarm("lake.look.switch-owed", &made.range);
    let states: Vec<_> = made.rows().into_iter().map(|r| r.map(|r| r.3)).collect();
    assert_eq!(states, [Some("let-go".into()), None, Some("let-go".into())]);
    let mover = made.mover("lake-0-next");
    let row = now(&made.record, &made.range);
    mover.finish_or_undo();
    made.finished(&row);
}

/// 1: a row with no close, as one a release before the close was kept
/// switched.
#[test]
fn not_finished_where_the_record_keeps_no_close() {
    let made = beside("lake-beside-1");
    in_record(&made, "closed_sequence = NULL");
    made.stays_held("the record holds no close");
}

/// 1, where the source names the group the record does: the sweep that
/// holds it does not have it opened by the count's move after.
#[test]
fn not_opened_by_the_count_where_the_record_keeps_no_close() {
    let made = beside("lake-beside-1-count");
    in_record(&made, "closed_sequence = NULL");
    made.set(2, "writer_group = 0");
    made.stays_held("the record holds no close");
}

/// 2: the copy lost its end and its head did not.
#[test]
fn not_finished_where_the_copy_is_not_whole() {
    let made = beside("lake-beside-2");
    let mut client = session(&made.urls[0]);
    client
        .batch_execute("SET session_replication_role = replica")
        .unwrap();
    client
        .execute("DELETE FROM lake_row WHERE partition = $1", &[&made.range])
        .unwrap();
    made.stays_held("is not let go and whole");
}

/// 3: open in two other databases, each whole at the close: finished from
/// the one the record says its last move came from, and the other judged by
/// the sweep after, as an earlier move's.
#[test]
fn finished_from_its_source_where_two_other_databases_hold_it_open() {
    let made = beside("lake-beside-3-known");
    made.also_in_the_third();
    made.set(
        1,
        "state = 'open', writer_group = 1, generation = 1, epoch = 1",
    );
    made.mover("lake-0-next").finish_or_undo();
    made.finished(&now(&made.record, &made.range));
    made.mover("lake-0-later").finish_or_undo();
    let state = |d: usize| made.rows()[d].clone().expect("a row").3;
    assert_eq!((state(0).as_str(), state(1).as_str()), ("open", "let-go"));
}

/// The same where the record does not say which: a seed raised its row since.
#[test]
fn not_finished_where_two_other_databases_hold_it_open() {
    let made = beside("lake-beside-3");
    in_record(&made, "epoch = epoch + 1");
    made.also_in_the_third();
    made.set(
        1,
        "state = 'open', writer_group = 1, generation = 1, epoch = 1",
    );
    made.stays_held("more than one other database holds it open");
    assert!(made.said().contains("lake database 1 and lake database 2"));
}

/// 3: open short of the close, its end lost too.
#[test]
fn not_finished_where_the_source_is_short_of_the_close() {
    let made = beside("lake-beside-3-short");
    back_at(&made.urls[2], &made.range, made.closed - 1, "open");
    made.stays_held("not at its last move's close");
}

/// 3, under the source's own lock: written to between the look and the
/// let-go. Nothing is let go, and the copy is not brought past the close.
#[test]
fn not_finished_where_a_write_lands_on_the_source_after_the_look() {
    let made = beside("lake-beside-3-landed");
    let (url, of) = (made.urls[2].to_string(), made.range.clone());
    once_at("lake.owed.listed", &made.range, move || {
        set(&url, &of, "head = head + 1");
    });
    made.mover("lake-0-next").finish_or_undo();
    let rows = made.rows();
    let (source, target) = (rows[2].clone().unwrap(), rows[0].clone().unwrap());
    assert_eq!((source.3.as_str(), source.4), ("open", made.closed + 1));
    assert_eq!((target.3.as_str(), target.4), ("let-go", made.closed));
}

/// 4: a head opened by a switch the record lost: above the item's own
/// epoch, and below the one its group's seat was taken at since, which the
/// token carries.
#[test]
fn not_finished_from_a_head_a_lost_switch_opened() {
    let made = beside("lake-beside-4");
    let own = now(&made.record, &made.range).item_epoch.expect("its own");
    let lost = super::raised::seat_of(&made.record, "lake-0-since", 3)()
        .unwrap()
        .seat
        .epoch;
    super::raised::seat_of(&made.record, "lake-0-later", 3);
    let row = now(&made.record, &made.range);
    assert_eq!(row.item_epoch, Some(own), "a take raised the item's own");
    assert!(own < lost && lost < row.token.epoch, "{lost}: {row:?}");
    made.set(2, &format!("epoch = {lost}"));
    made.stays_held("opened by a change the record lost");
}

/// 4: a record that does not answer the item's own epoch yet.
#[test]
fn not_finished_where_the_record_does_not_answer_the_items_own_epoch() {
    let made = beside("lake-beside-4-before");
    session(&made.record)
        .batch_execute(meridian_changes::scratch::BEFORE_ITEM_EPOCH)
        .unwrap();
    made.stays_held("configuration migration 0046");
}

/// `made`'s database `d` silent from the sweep's listing of the ranges on,
/// for one sweep.
pub(super) fn swept_with_silent(made: &Beside, d: usize) {
    let url = made.urls[d].to_string();
    once_at("lake.owed.asked", &made.range, move || {
        session(&url)
            .batch_execute("ALTER TABLE lake_partition RENAME TO lake_partition_away")
            .unwrap();
    });
    made.mover("lake-0-next").finish_or_undo();
    session(&made.urls[d])
        .batch_execute("ALTER TABLE lake_partition_away RENAME TO lake_partition")
        .unwrap();
}

fn swept_with_the_third_silent(made: &Beside) {
    swept_with_silent(made, 1);
}

/// Its last move left a database the store does not reach, as the record says
/// it: not opened on what the others answer.
#[test]
fn not_opened_where_its_last_move_left_a_database_not_reached() {
    let made = beside("lake-beside-5-unreached");
    session(&made.record)
        .batch_execute(
            "ALTER FUNCTION ownership_item_last_switch(text, text) RENAME TO as_it_was;
             CREATE FUNCTION ownership_item_last_switch(store text, item text)
                RETURNS TABLE (was text, became text) LANGUAGE sql AS
                $$ SELECT replace(w.was, '/2@', '/7@'), w.became FROM as_it_was($1, $2) w $$;",
        )
        .unwrap();
    let before = made.rows();
    made.mover("lake-0-next").finish_or_undo();
    assert_eq!(made.rows(), before, "opened");
    let words = made.said();
    assert!(words.contains("lake database 7"), "{words}");
}

/// 7: a third database that holds it past the close and answers late, within
/// the time it has, once the others have: not opened, whether the source is
/// back open or not.
#[test]
fn not_opened_where_a_third_database_past_the_close_answers_late() {
    for back_open in [true, false] {
        let made = beside("lake-beside-7-late");
        if !back_open {
            made.set(2, "state = 'let-go', writer_group = 0");
        }
        made.also_in_the_third();
        made.set(1, "head = head + 1");
        let before = made.rows();
        let url = made.urls[1].to_string();
        once_at("lake.owed.asked", &made.range, move || {
            let mut client = session(&url);
            client
                .batch_execute("BEGIN; LOCK TABLE lake_partition IN ACCESS EXCLUSIVE MODE")
                .unwrap();
            std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(350));
                drop(client);
            });
        });
        made.mover("lake-0-next").finish_or_undo();
        assert_eq!(made.rows(), before, "a row changed");
        let words = made.said();
        for said in [
            "lake database 1 holds it through",
            "no command settles this yet",
        ] {
            assert!(words.contains(said), "{said} not said: {words}");
        }
    }
}

/// 5: the source does not answer.
#[test]
fn not_finished_where_a_database_does_not_answer() {
    let made = beside("lake-beside-5");
    let before = made.rows();
    swept_with_silent(&made, 2);
    assert_eq!(made.rows(), before, "a row changed");
    let words = made.said();
    assert!(words.contains("lake database 2 did not answer"), "{words}");
}

/// 5: a third database does not answer, and has nothing to do with the move.
#[test]
fn finished_where_a_third_database_does_not_answer() {
    let made = beside("lake-beside-5-third");
    swept_with_the_third_silent(&made);
    made.finished(&now(&made.record, &made.range));
}

/// The copy whose source kept its let-go, a third database silent: opened.
#[test]
fn a_copy_is_opened_where_a_third_database_does_not_answer() {
    let made = beside("lake-beside-none-third");
    made.set(2, "state = 'let-go', writer_group = 0");
    swept_with_the_third_silent(&made);
    made.finished(&now(&made.record, &made.range));
}

/// 7: the source itself written on since it came back open, a third database
/// silent: found, and nothing opened over it.
#[test]
fn not_finished_where_the_source_was_written_on_beside_a_silent_database() {
    let made = beside("lake-beside-7-source");
    made.set(2, "head = head + 1");
    let before = made.rows();
    swept_with_the_third_silent(&made);
    assert_eq!(made.rows(), before, "a row changed");
    let words = made.said();
    assert!(
        words.contains("lake database 2 holds it through"),
        "{words}"
    );
}

/// The copy again rests on every database too, and names the silent one.
#[test]
fn not_copied_again_where_a_database_does_not_answer() {
    let made = beside("lake-again-5");
    row_gone(&made.urls[0], &made.range);
    let before = made.rows();
    swept_with_the_third_silent(&made);
    assert_eq!(made.rows(), before, "a row changed");
    let words = made.said();
    assert!(words.contains("lake database 1 did not answer"), "{words}");
}

/// Let go in database 2 toward `named`, by a move the record undid or
/// switched within that database, its row there as the move left it.
fn let_go_at_home(made: &Beside, named: i32) {
    row_gone(&made.urls[0], &made.range);
    in_record(made, "writer_group = 2, database = 2");
    made.set(2, &format!("state = 'let-go', writer_group = {named}"));
}

/// The reopen of a move between databases the record undid asks the one its
/// row there points to: another's silence does not keep it closed.
#[test]
fn an_undone_move_is_reopened_beside_a_database_it_does_not_name() {
    let made = beside("lake-undone-silent");
    let_go_at_home(&made, 0);
    swept_with_the_third_silent(&made);
    let row = made.rows()[2].clone().unwrap();
    assert_eq!((row.0, row.3.as_str()), (2, "open"), "{}", made.said());
}

/// A move within one database, stopped once the record switched it: its open
/// rests on no other database, and one that is silent does not keep it
/// closed. Group 3 of four, whose home is group 0's.
#[test]
fn an_open_owed_within_one_database_is_made_beside_a_silent_one() {
    let made = beside("lake-within-silent");
    made.set(2, "state = 'let-go', writer_group = 0");
    in_record(&made, "writer_group = 3");
    let of = |group: u32| -> Vec<Arc<PostgresStore>> {
        let one = |(d, url): (usize, &Scratch)| {
            let store = PostgresStore::connect(url, 4).unwrap();
            let store = store.with_groups(Groups::new(group, 4).unwrap());
            Arc::new(store.with_databases(3).in_database(d as u32))
        };
        made.urls.iter().enumerate().map(one).collect()
    };
    let threes = of(3);
    let groups = threes[0].groups();
    meridian_lake::spread::Spread::new(threes, groups)
        .adopt()
        .unwrap();
    let of_four = Beside {
        zeros: of(0),
        ..made
    };
    for store in &of_four.zeros {
        meridian_lake::Store::in_stream(&**store, meridian_lake::postgres::NO_STREAM);
    }
    swept_with_the_third_silent(&of_four);
    let row = of_four.rows()[0].clone().unwrap();
    assert_eq!((row.0, row.3.as_str()), (3, "open"), "{}", of_four.said());
}

/// Undone within its database, the row points nowhere: every database is
/// asked, and the silent one named.
#[test]
fn an_undone_move_that_points_nowhere_is_not_reopened_beside_a_silent_database() {
    let made = beside("lake-undone-nowhere");
    let_go_at_home(&made, 2);
    swept_with_the_third_silent(&made);
    assert_eq!(made.rows()[2].clone().unwrap().3, "let-go");
    let words = made.zeros[2].item_served(&made.range).unwrap_err();
    assert!(words.contains("lake database 1 did not answer"), "{words}");
}

/// Held further on, let go, in the database an undone move's row points to:
/// moved on by moves the record lost. Not reopened behind it.
#[test]
fn an_undone_move_is_not_reopened_behind_another_databases_rows() {
    let made = beside("lake-undone-past");
    made.also_in_the_third();
    made.set(1, "head = head + 1");
    let_go_at_home(&made, 1);
    made.mover("lake-0-next").sweep();
    assert_eq!(made.rows()[2].clone().unwrap().3, "let-go");
    let words = made.zeros[2].item_served(&made.range).unwrap_err();
    assert!(
        words.contains("lake database 1 holds it through"),
        "{words}"
    );
}

/// 6: the two hold other rows at the same close.
#[test]
fn not_finished_where_the_two_differ_at_the_close() {
    let made = beside("lake-beside-6");
    let mut client = session(&made.urls[2]);
    client
        .batch_execute("SET session_replication_role = replica")
        .unwrap();
    client
        .execute(
            "UPDATE lake_row SET body = body || '\\x00'::bytea WHERE partition = $1",
            &[&made.range],
        )
        .unwrap();
    let words = made.not_finished();
    assert!(
        words.contains("does not hold it at its source's close"),
        "{words}"
    );
    assert_eq!(made.zeros[2].item_served(&made.range), Err(words));
}

/// 7: let go past the close in a third database: written there by a move
/// the record does not hold.
#[test]
fn not_finished_where_a_third_database_holds_it_past_the_close() {
    let made = beside("lake-beside-7");
    made.also_in_the_third();
    made.set(1, "head = head + 1");
    made.stays_held("lake database 1 holds it through");
}

/// 8: the source's head as a restore stamped it, its epoch 0.
#[test]
fn not_finished_from_a_head_a_restore_stamped() {
    let made = beside("lake-beside-8");
    made.set(2, "epoch = 0");
    made.stays_held("not settled across a restore or a raise");
}

/// 8: the generation raised since the source was opened.
#[test]
fn not_finished_from_a_head_of_the_generation_before() {
    let made = beside("lake-beside-8-raised");
    raised(&made.record);
    made.stays_held("not settled across a restore or a raise");
}

/// The copy again (4.2 step 5), its target's row gone: in the state the
/// CTO's second state leaves, a third database's row let go past the close
/// by a move the record lost. Copied from the source, what was written there
/// would be stranded.
#[test]
fn not_copied_again_where_a_third_database_holds_it_past_the_close() {
    let made = beside("lake-again-7");
    made.also_in_the_third();
    made.set(1, "head = head + 1");
    row_gone(&made.urls[0], &made.range);
    let words = made.not_finished();
    assert!(
        words.contains("lake database 1 holds it through"),
        "{words}"
    );
}

/// The same act, from an open head a restore stamped, and from one of the
/// generation before.
#[test]
fn not_copied_again_from_a_head_of_no_known_opening() {
    for stamped in [true, false] {
        let made = beside("lake-again-8");
        row_gone(&made.urls[0], &made.range);
        if stamped {
            made.set(2, "epoch = 0");
        } else {
            raised(&made.record);
        }
        let words = made.not_finished();
        let why = "not settled across a restore or a raise";
        assert!(words.contains(why), "{stamped}: {words}");
    }
}

/// 7, where every row names the group the record does, as a changed count
/// of databases leaves them: the count's move goes by the copy let go beside
/// it, and opens no more than the sweep did.
#[test]
fn not_opened_by_the_count_where_a_third_database_holds_it_past_the_close() {
    let made = beside("lake-beside-7-count");
    made.also_in_the_third();
    made.set(1, "head = head + 1");
    made.set(2, "writer_group = 0");
    made.stays_held("lake database 1 holds it through");
}

/// A move by hand of a range that owes its open, to the group the record
/// names for it and to another: refused, in the words it is held for.
#[test]
fn a_range_held_beside_its_open_source_is_not_moved_by_hand() {
    let made = beside("lake-beside-hand");
    made.also_in_the_third();
    made.set(1, "head = head + 1");
    let before = made.rows();
    for target in [0, 1] {
        let asked = made.mover("lake-0-hand");
        let row = now(&made.record, &made.range);
        assert!(asked.begin(&made.range));
        let refused = asked.run(&made.range, target, &Asked::default());
        let words = format!("{:?}", refused.expect_err("moved"));
        assert!(
            words.contains("lake database 1 holds it through"),
            "{words}"
        );
        assert_eq!(made.rows(), before, "to group {target}: a row changed");
        assert_eq!(now(&made.record, &made.range), row, "the record written");
    }
}

/// A row with no close, held by the sweep as a mismatch: to the group and
/// database the record names already, a move by hand opens it no more than
/// the sweep does.
#[test]
fn a_range_held_with_no_close_is_not_opened_by_hand() {
    let made = beside("lake-beside-hand-1");
    in_record(&made, "closed_sequence = NULL");
    made.set(2, "writer_group = 0");
    made.stays_held("the record holds no close");
    let before = made.rows();
    let asked = made.mover("lake-0-hand");
    assert!(asked.begin(&made.range));
    let refused = asked.run(&made.range, 0, &Asked::default());
    let words = format!("{:?}", refused.expect_err("moved"));
    assert!(words.contains("the record holds no close"), "{words}");
    assert_eq!(made.rows(), before, "a row changed");
}

/// The same with every condition met: the move by hand to the group the
/// record names makes the open it owes, as the sweep does.
#[test]
fn a_move_by_hand_makes_the_open_its_range_owes() {
    let made = beside("lake-beside-hand-owed");
    let mover = made.mover("lake-0-hand");
    let row = now(&made.record, &made.range);
    assert!(mover.begin(&made.range));
    let ran = mover.run(&made.range, 0, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    made.finished(&row);
}

/// Open in the database the record names, and written since, with a stray
/// open beside it at the close: a move by hand is never made from the stray.
#[test]
fn a_range_is_not_moved_from_a_database_the_record_does_not_name() {
    let made = beside("lake-beside-hand-stray");
    let mover = made.mover("lake-0-hand");
    let row = now(&made.record, &made.range);
    made.set(
        0,
        &format!(
            "state = 'open', head = head + 1, epoch = {}, generation = {}",
            row.token.epoch, row.token.generation
        ),
    );
    // As a mover started since reads it: by the stray's own row.
    made.zeros[0].groups().assign(&made.range, Some(2));
    let before = made.rows();
    assert!(mover.begin(&made.range));
    let ran = mover.run(&made.range, 1, &Asked::default());
    let words = format!("{:?}", ran.expect_err("moved from the stray"));
    assert!(
        words.contains("the ownership record names lake database 0"),
        "{words}"
    );
    assert_eq!(made.rows(), before, "a row changed");
    assert_eq!(now(&made.record, &made.range), row, "the record written");
}
