//! M2 4.2 step 5, 4.6 (DL 2026-12-23, "PR 1a-moves, the hold on an `open`
//! row"): a move switched, its target let go and whole, and its source back
//! open where a failover lost its let-go. The next sweep finishes it where
//! all eight conditions hold; where any one does not, both stay as they are,
//! held and named.

use super::deposed::once_at;
use super::*;

/// The three databases, group 0's stores over them, a range moved from
/// database 2 to database 0 and closed at `closed`, and the record.
struct Beside {
    urls: Vec<Scratch>,
    zeros: Vec<Arc<PostgresStore>>,
    range: String,
    record: Scratch,
    closed: i64,
}

/// What a sweep changes: each database's row.
type Rows = Vec<Option<(i32, i64, i32, String, i64)>>;

/// The range switched to database 0 and not opened there, its source open
/// again in database 2 as a writer's take left it.
fn beside(tag: &str) -> Beside {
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
    fn mover(&self, holder: &str) -> Mover {
        Mover::new(
            self.zeros.clone(),
            self.zeros[0].groups(),
            Settings {
                switch: std::time::Duration::from_secs(5),
                ..Default::default()
            },
            Arc::new(SystemClock),
        )
        .through_record(opener(&self.record), taken_of(&self.record, holder, 3))
    }

    fn set(&self, d: usize, what: &str) {
        set(&self.urls[d], &self.range, what);
    }

    /// Whole in database 1 too, let go there.
    fn also_in_the_third(&self) {
        let source = &self.zeros[2];
        self.zeros[1]
            .copy_range_from(source, &self.range, 0)
            .unwrap();
        self.zeros[1]
            .point_moved_in(source, &self.range, self.closed as u64, 1, None)
            .unwrap();
    }

    fn rows(&self) -> Rows {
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
    fn not_finished(&self) -> String {
        let before = self.rows();
        self.mover("lake-0-next").finish_or_undo();
        assert_eq!(self.rows(), before, "a row changed");
        self.said()
    }

    fn said(&self) -> String {
        let here = self.zeros[0].item_served(&self.range);
        here.err().unwrap_or_else(|| "not held".into())
    }

    /// Held by one sweep in database 0 and database 2, for `why`.
    fn stays_held(&self, why: &str) {
        let words = self.not_finished();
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
    fn finished(&self, row: &meridian_changes::assignment::Assigned) {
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
fn in_record(made: &Beside, what: &str) {
    let set = format!("UPDATE ownership_assignment SET {what} WHERE store = 'lake' AND item = $1");
    let mut client = session(&made.record);
    assert_eq!(client.execute(&set, &[&made.range]).unwrap(), 1);
}

#[test]
fn a_move_whose_source_is_back_open_at_its_close_is_finished() {
    let made = beside("lake-beside");
    let mover = made.mover("lake-0-next");
    let row = now(&made.record, &made.range);
    mover.finish_or_undo();
    made.finished(&row);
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

/// 3: open in two other databases, each whole at the close.
#[test]
fn not_finished_where_two_other_databases_hold_it_open() {
    let made = beside("lake-beside-3");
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
    let lost = taken_of(&made.record, "lake-0-since", 3)()
        .unwrap()
        .seat
        .epoch;
    taken_of(&made.record, "lake-0-later", 3);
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

/// 5: a third database that does not answer, once the sweep has listed the
/// ranges.
#[test]
fn not_finished_where_a_database_does_not_answer() {
    let made = beside("lake-beside-5");
    let before = made.rows();
    let url = made.urls[1].to_string();
    once_at("lake.owed.asked", &made.range, move || {
        session(&url)
            .batch_execute("ALTER TABLE lake_partition RENAME TO lake_partition_away")
            .unwrap();
    });
    made.mover("lake-0-next").finish_or_undo();
    session(&made.urls[1])
        .batch_execute("ALTER TABLE lake_partition_away RENAME TO lake_partition")
        .unwrap();
    assert_eq!(made.rows(), before, "a row changed");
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
