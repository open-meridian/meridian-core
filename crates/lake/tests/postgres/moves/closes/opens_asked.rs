//! Every open from a range's own rows in a database asks whether its latest
//! versions are there (M2 4.2 step 5; DL 2026-12-28, "Follow-up review 2").
//! Two databases and three writer groups, 0 and 2 of database 0: a range
//! that left database 0 and came home with nothing written between, database
//! 0 then back at the row an earlier stay left, every row there and none of
//! their latest versions.

use super::changed_counts::{placed, Lake};
use super::latest_lost::{latest_as, latest_rows};
use super::*;
use meridian_lake::postgres::NO_STREAM;

struct Stay {
    lake: Lake,
    closed: i64,
    /// Every latest version of the range, each whole.
    whole: Vec<String>,
}

impl Stay {
    /// The range moved to group 1 in database 1, and database 0's latest
    /// versions of it let go.
    fn away(tag: &str) -> Self {
        let range = (0..)
            .map(|n| unique(&format!("coinbase-1:{tag}{n}")))
            .find(|range| placed(range, 3) == 0)
            .unwrap();
        let record = record_of(&format!("{tag}_record"), &range, 3, (0, 0));
        let urls = databases(2);
        let lake = Lake {
            urls,
            range,
            record,
            stream: NO_STREAM,
        };
        for group in 0..3 {
            for store in lake.stores(group, 3) {
                store.adopt().unwrap();
            }
        }
        let rows = vec![
            trade(&lake.range, "t0", "BTC-USD", 10),
            trade(&lake.range, "t1", "BTC-USD", 11),
        ];
        lake.stores(0, 3)[0]
            .record(&lake.range, rows, 1_000)
            .unwrap();
        let (closed, whole) = (
            head_of(&lake.urls[0], &lake.range),
            latest_rows(&lake.urls[0], &lake.range),
        );
        let it = Self {
            lake,
            closed,
            whole,
        };
        it.moved_to(1);
        assert_eq!(it.latest(0).len(), 0, "let go");
        assert_eq!(it.latest(1), it.whole);
        it
    }

    fn latest(&self, d: usize) -> Vec<String> {
        latest_rows(&self.lake.urls[d], &self.lake.range)
    }

    fn moved_to(&self, group: u32) {
        let mover = self.lake.mover(&format!("lake-0-to-{group}"), 3);
        let ran = mover.run(&self.lake.range, group, &Asked::default());
        assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    }

    /// Home to group `group` in database 0; where `kept`, its mover stopped
    /// before database 1 lets its latest versions go.
    fn home_to(&self, group: u32, kept: bool) {
        match kept {
            true => before_the_let_go(&self.lake.range, || self.moved_to(group)),
            false => self.moved_to(group),
        }
        self.lake.served(0, group, self.closed);
        assert_eq!(self.latest(1).is_empty(), !kept);
    }

    /// Database 0's row of the range, whole.
    fn row(&self) -> String {
        row_of(&self.lake.urls[0], &self.lake.range)
    }

    /// Database 0 failed over to when its row was `left`, its latest
    /// versions gone.
    fn back_to(&self, left: &str) {
        latest_as(&self.lake.urls[0], &self.lake.range, &[]);
        let mut client = session(&self.lake.urls[0]);
        let gone = "DELETE FROM lake_partition WHERE dataset = $1";
        client.execute(gone, &[&self.lake.range]).unwrap();
        client
            .execute(
                "INSERT INTO lake_partition
                 SELECT * FROM jsonb_populate_record(NULL::lake_partition, $1::text::jsonb)",
                &[&left],
            )
            .unwrap();
    }

    /// The record's row `moving` on to group `target`, nothing done yet.
    fn intended(&self, target: u32) {
        let seated = taken_of(&self.lake.record, "lake-0-intends", 3);
        let change = assignment::Change::Intent {
            read: now(&self.lake.record, &self.lake.range),
            to: (target, target % 2),
            why: "moved on".into(),
        };
        assignment::set(
            &Default::default(),
            &opener(&self.lake.record),
            &item(&self.lake.range),
            &change,
            &seated().unwrap(),
        )
        .unwrap();
    }

    fn swept(&self, holder: &str, groups: u32) {
        self.lake.mover(holder, groups).finish_or_undo();
    }

    /// Neither let-go took the last copy of the latest versions.
    fn not_lost(&self) {
        let left = [self.latest(0), self.latest(1)];
        assert!(left.contains(&self.whole), "in neither database: {left:#?}");
    }

    /// Open for `group` in database 0 with every latest version, copied
    /// there from database 1.
    fn open_and_whole(&self, group: u32) {
        self.not_lost();
        assert_eq!(self.latest(0), self.whole, "opened without them");
        self.lake.served(0, group, self.closed);
    }

    /// Neither database's row open, and what database 0 says of the range.
    fn held(&self) -> String {
        let open =
            |row: &Option<(i32, i64, String, i64)>| row.as_ref().is_some_and(|row| row.2 == "open");
        let rows = self.lake.rows();
        assert!(!rows.iter().any(open), "opened without them: {rows:?}");
        let stores = self.lake.stores(0, 3);
        let mover = self.lake.mover_over(stores.clone(), "lake-0-says", 3);
        mover.finish_or_undo();
        assert!(!self.lake.rows().iter().any(open), "opened without them");
        stores[0].item_served(&self.lake.range).expect_err("held")
    }
}

fn row_of(url: &str, range: &str) -> String {
    let sql = "SELECT to_jsonb(p)::text FROM lake_partition p WHERE dataset = $1";
    session(url).query_one(sql, &[&range]).unwrap().get(0)
}

/// A move home to group 0 whose mover stopped once database 0's row named
/// that group, undone, and the range then moved home to group 2. Database 0
/// fails over to the row the first of the two left.
fn back_naming_another_group(tag: &str) -> Stay {
    let it = Stay::away(tag);
    let (url, range) = (it.lake.urls[0].to_string(), it.lake.range.clone());
    let left = Arc::new(std::sync::Mutex::new(None));
    let kept = Arc::clone(&left);
    points::arm(
        "lake.look.let-go",
        &it.lake.range,
        Arc::new(move |_: &str| -> Result<(), String> {
            *kept.lock().unwrap() = Some(row_of(&url, &range));
            Err("the mover stopped here".into())
        }),
    );
    let ran = it
        .lake
        .mover("lake-0-stops", 3)
        .run(&it.lake.range, 0, &Asked::default());
    points::disarm("lake.look.let-go", &it.lake.range);
    assert!(ran.is_err(), "{ran:?}");
    it.swept("lake-0-undoes", 3);
    it.lake.served(1, 1, it.closed);
    assert_eq!(it.latest(0).len(), 0, "the copy's let go");
    it.home_to(2, true);
    it.back_to(&left.lock().unwrap().take().expect("stopped there"));
    let row = it.lake.rows()[0].clone().expect("a row");
    assert_eq!((row.0, row.2.as_str(), row.3), (0, "let-go", it.closed));
    it
}

/// Its row names group 0 and the record group 2, both of database 0: the
/// switch owed was made there, no latest version with it, and the last copy
/// of them then let go in database 1.
#[test]
fn a_row_naming_another_group_of_its_database_is_not_opened_without_its_latest_versions() {
    let it = back_naming_another_group("lake-asked-named");
    it.swept("lake-0-next", 3);
    it.open_and_whole(2);
}

/// The same, the count lowered past the group its open is owed to: held, not
/// moved on, until it is raised again.
#[test]
fn a_row_naming_another_group_is_not_moved_on_from_without_its_latest_versions() {
    let it = back_naming_another_group("lake-asked-lowered");
    let stores = it.lake.stores(0, 2);
    it.lake
        .mover_over(stores.clone(), "lake-0-lowered", 2)
        .finish_or_undo();
    let words = stores[0].item_served(&it.lake.range).expect_err("held");
    assert!(words.contains("writer groups to 3 again"), "{words}");
    it.not_lost();
    it.swept("lake-0-back", 3);
    it.open_and_whole(2);
}

/// Home to group 0, database 1's latest versions `kept` or let go, and a
/// move on to group `target` intended; database 0 then back as the range's
/// first move left it, its writer's next take stamping that row.
fn back_as_a_move_begins(tag: &str, kept: bool, target: u32) -> Stay {
    let it = Stay::away(tag);
    let left = it.row();
    it.home_to(0, kept);
    it.intended(target);
    it.back_to(&left);
    it
}

/// A move on within database 0 was finished from it, and the last copy of
/// the latest versions, database 1's, then let go. Undone, and the range
/// copied again from there.
#[test]
fn a_move_under_way_is_not_finished_from_a_source_without_its_latest_versions() {
    let it = back_as_a_move_begins("lake-asked-finish", true, 2);
    it.swept("lake-0-finds", 3);
    it.not_lost();
    it.swept("lake-0-next", 3);
    it.open_and_whole(0);
}

/// The same undone, its target's group past the count: its source was opened
/// again from its own rows, and the last copy let go.
#[test]
fn a_move_under_way_is_not_undone_onto_a_source_without_its_latest_versions() {
    let it = back_as_a_move_begins("lake-asked-undo", true, 2);
    it.swept("lake-0-lowered", 2);
    it.not_lost();
    it.swept("lake-0-next", 2);
    it.open_and_whole(0);
}

/// A move on to database 1, which let its own go too: opened there with
/// none. Held by name, no database having them.
#[test]
fn a_move_under_way_to_a_database_without_them_either_is_held() {
    let it = back_as_a_move_begins("lake-asked-none", false, 1);
    it.swept("lake-0-finds", 3);
    let words = it.held();
    for said in ["lake database 0", "lake database 1", "latest version"] {
        assert!(words.contains(said), "{said} not said: {words}");
    }
}

/// A move on to database 1, which holds the rows and their latest versions
/// whole: finished, nothing owed from its source.
#[test]
fn a_move_under_way_to_a_database_that_has_them_is_finished() {
    let it = back_as_a_move_begins("lake-asked-whole", true, 1);
    it.swept("lake-0-finds", 3);
    it.lake.served(1, 1, it.closed);
    assert_eq!(it.latest(1), it.whole);
}
