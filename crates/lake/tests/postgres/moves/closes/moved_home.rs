//! A range moved out and home again with nothing written between, and the
//! copy at home then lost: its database is back where its first move left
//! it, every row there at the very close, let go to the group it went to,
//! and none of its latest versions. It is not a source whose move was
//! undone: opened from its own rows, its latest reads would answer nothing
//! (M2 4.2 step 5 and Abort; DL 2026-12-24 22:37, 2).

use super::latest_lost::{latest_as, latest_rows};
use super::*;

struct Home {
    a: Across,
    record: Scratch,
    partition: String,
    closed: i64,
    /// Every latest version of it, each whole.
    whole: Vec<String>,
}

/// Moved from database 0 to database 1 and home, database 0 then back as
/// its first move left it: once it had `opened` there, and database 1 let
/// its latest versions go, or before it had.
fn lost_at_home(tag: &str, opened: bool) -> Home {
    let (a, record, partition, closed) = moved_across_then(tag, |_, _, _| ());
    no_stream(&a);
    sweep(&a, &record);
    assert_eq!(range_row(&a.urls[1], &partition).3, "open");
    assert_eq!(latest_rows(&a.urls[0], &partition).len(), 0, "let go");
    let whole = latest_rows(&a.urls[1], &partition);
    assert!(!whole.is_empty());
    let left: String = session(&a.urls[0])
        .query_one(
            "SELECT to_jsonb(p)::text FROM lake_partition p WHERE dataset = $1",
            &[&partition],
        )
        .unwrap()
        .get(0);
    if !opened {
        points::arm(
            "lake.switch.between",
            &partition,
            Arc::new(|_: &str| -> Result<(), String> { Err("the mover stopped here".into()) }),
        );
    }
    let ran = a
        .mover()
        .through_record(opener(&record), taken_by(&record, "lake-0-home"))
        .run(&partition, 0, &Asked::default());
    points::disarm("lake.switch.between", &partition);
    assert!(matches!(ran, Ok(Ended::Moved(_))), "moved home: {ran:?}");
    let row = now(&record, &partition);
    assert_eq!(
        (row.writer_group, row.database, row.closed_sequence),
        (0, Some(0), Some(closed as u64)),
        "at the same close"
    );
    let at_the_source = latest_rows(&a.urls[1], &partition);
    assert_eq!(at_the_source.is_empty(), opened, "{at_the_source:#?}");
    let mut client = session(&a.urls[0]);
    for table in ["lake_latest", "lake_partition"] {
        let sql = format!("DELETE FROM {table} WHERE dataset = $1");
        client.execute(&sql, &[&partition]).unwrap();
    }
    client
        .execute(
            "INSERT INTO lake_partition
             SELECT * FROM jsonb_populate_record(NULL::lake_partition, $1::text::jsonb)",
            &[&left],
        )
        .unwrap();
    let (named, _, _, state) = range_row(&a.urls[0], &partition);
    assert_eq!((named, state.as_str()), (1, "let-go"));
    let tip = a.zeros[0].range_tip(&partition).unwrap().expect("a row");
    assert_eq!((tip.head, tip.held), (closed as u64, closed as u64));
    Home {
        a,
        record,
        partition,
        closed,
        whole,
    }
}

impl Home {
    fn latest(&self, d: usize) -> Vec<String> {
        latest_rows(&self.a.urls[d], &self.partition)
    }

    fn open_and_whole(&self) {
        let held = self.a.zeros[0].item_served(&self.partition);
        let state = range_row(&self.a.urls[0], &self.partition).3;
        assert_eq!(state, "open", "{held:?}");
        assert_eq!(self.latest(0), self.whole, "opened without them");
        assert_eq!(head_of(&self.a.urls[0], &self.partition), self.closed);
        latest_answered(&self.a, &self.partition);
    }
}

/// Database 1 has them still. Before, the range was opened with none.
#[test]
fn a_range_lost_as_it_came_home_idle_is_copied_again_with_its_latest_versions() {
    let it = lost_at_home("lake-home-idle", false);
    sweep(&it.a, &it.record);
    it.open_and_whole();
}

/// Before, the sweep that opened the range without them let the last copy
/// of them go. Nor are they while its open is still owed.
#[test]
fn the_last_copy_of_a_ranges_latest_versions_is_not_let_go() {
    let it = lost_at_home("lake-home-last", false);
    points::arm(
        "lake.owed.listed",
        &it.partition,
        Arc::new(|_: &str| -> Result<(), String> { Err("the mover stopped here".into()) }),
    );
    sweep(&it.a, &it.record);
    points::disarm("lake.owed.listed", &it.partition);
    assert_eq!(it.latest(1), it.whole, "let go, its open still owed");
    sweep(&it.a, &it.record);
    let left = [it.latest(0), it.latest(1)];
    assert!(left.contains(&it.whole), "in neither database: {left:#?}");
}

/// Database 1 let its own go: held by name, nothing opened, until they are
/// restored at either. Before, it was opened with none.
#[test]
fn a_range_lost_once_home_and_open_is_held_where_no_database_has_its_latest_versions() {
    let it = lost_at_home("lake-home-none", true);
    for _ in 0..2 {
        sweep(&it.a, &it.record);
        let state = range_row(&it.a.urls[0], &it.partition).3;
        assert_eq!(state, "let-go", "opened, its latest versions lost");
        let words = it.a.zeros[0].item_served(&it.partition);
        let words = words.expect_err("held unserved");
        for said in [
            "lake database 0 holds its rows and not the latest version of each",
            "lake database 1",
            "until the latest versions are restored there, or lake database 0 holds the rows and \
             their latest versions both",
            &it.partition,
        ] {
            assert!(words.contains(said), "{said} not said: {words}");
        }
    }
    latest_as(&it.a.urls[1], &it.partition, &it.whole);
    sweep(&it.a, &it.record);
    it.open_and_whole();
}

/// The database its last move left has gone back too: named, not guessed.
#[test]
fn a_range_lost_at_home_and_at_its_source_is_held_and_both_are_named() {
    let it = lost_at_home("lake-home-both", false);
    back_at(&it.a.urls[1], &it.partition, it.closed - 1, "let-go");
    sweep(&it.a, &it.record);
    assert_eq!(range_row(&it.a.urls[0], &it.partition).3, "let-go");
    let words = it.a.zeros[0].item_served(&it.partition);
    let words = words.expect_err("held unserved");
    for said in [
        "lake database 0 let its latest",
        "lake database 1",
        &it.partition,
    ] {
        assert!(words.contains(said), "{said} not said: {words}");
    }
}

/// A move let go and undone in the record: its source kept its latest
/// versions, and is opened from its own rows, copied from nowhere.
#[test]
fn a_source_whose_move_was_undone_is_opened_from_its_own_rows() {
    let (a, record, partition) = across_recorded("lake-home-undone");
    no_stream(&a);
    let whole = latest_rows(&a.urls[0], &partition);
    let (undoing, of) = (record.clone(), partition.clone());
    points::arm(
        "lake.switch.committed",
        &partition,
        Arc::new(move |_: &str| -> Result<(), String> {
            not_known::undone(&undoing, &of, &not_known::next_holder(&undoing));
            Ok(())
        }),
    );
    let ran = a
        .mover()
        .through_record(opener(&record), mover_of(&record))
        .run(&partition, 1, &Asked::default());
    points::disarm("lake.switch.committed", &partition);
    assert!(ran.is_err(), "undone as it let go: {ran:?}");
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (0, None));
    let (named, _, _, state) = range_row(&a.urls[0], &partition);
    assert_eq!((named, state.as_str()), (1, "let-go"));
    // A copy into it would be one more thing to go wrong.
    points::arm(
        "lake.copy.read",
        &partition,
        Arc::new(|_: &str| -> Result<(), String> { Err("copied".into()) }),
    );
    sweep(&a, &record);
    points::disarm("lake.copy.read", &partition);
    let held = a.zeros[0].item_served(&partition);
    assert_eq!(range_row(&a.urls[0], &partition).3, "open", "{held:?}");
    assert_eq!(latest_rows(&a.urls[0], &partition), whole);
}
