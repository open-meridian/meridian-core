//! A copy lost and made again, and the latest versions of its rows (M2 4.2
//! step 5; DL 2026-12-24 22:37, 2). While the source holds them the copy
//! brings each, whatever the target was left with; once the source let them
//! go, a target that does not hold them all is held by name and never
//! opened, and nothing is copied into it.

use super::*;
use crate::moved_reads::{priced_at, rated, written_on};

/// `dataset`'s every row of `lake_latest` at `url`, each whole.
pub(super) fn latest_rows(url: &str, dataset: &str) -> Vec<String> {
    let sql = "SELECT to_jsonb(l)::text FROM lake_latest l WHERE dataset = $1 ORDER BY row_key";
    let rows = session(url).query(sql, &[&dataset]).unwrap();
    rows.iter().map(|row| row.get(0)).collect()
}

/// `latest` all that `lake_latest` holds of `dataset` at `url`.
pub(super) fn latest_as(url: &str, dataset: &str, latest: &[String]) {
    let mut client = session(url);
    client
        .execute("DELETE FROM lake_latest WHERE dataset = $1", &[&dataset])
        .unwrap();
    for row in latest {
        let sql = "INSERT INTO lake_latest
                   SELECT * FROM jsonb_populate_record(NULL::lake_latest, $1::text::jsonb)";
        client.execute(sql, &[row]).unwrap();
    }
}

/// A range of database 0's as it stood at an earlier commit, `mid`, and
/// written on: a key restated and another new.
struct Restated {
    a: Across,
    record: Scratch,
    partition: String,
    mid: i64,
    latest: Vec<String>,
}

fn restated(tag: &str) -> Restated {
    let (a, record, partition) = across_recorded(tag);
    let mid = head_of(&a.urls[0], &partition);
    let latest = latest_rows(&a.urls[0], &partition);
    let rows = vec![
        priced_at(&partition, "again", "BTC-USD", 9, 21),
        trade(&partition, "new", "BTC-USD", 23),
    ];
    a.zeros[0].record(&partition, rows, 3_500).unwrap();
    assert_eq!(head_of(&a.urls[0], &partition), mid + 2);
    Restated {
        a,
        record,
        partition,
        mid,
        latest,
    }
}

impl Restated {
    /// Database 1 as it stood in the middle of the copy: its rows and
    /// their latest versions at `mid`.
    fn back_at_the_middle(&self) {
        back_at(&self.a.urls[1], &self.partition, self.mid, "let-go");
        latest_as(&self.a.urls[1], &self.partition, &self.latest);
    }

    /// Moved to group 1, `lost` done between the switch and its open.
    fn moved(&self, lost: impl FnOnce() + Send + 'static) {
        let mover = (self.a.mover()).through_record(opener(&self.record), mover_of(&self.record));
        let lost = std::sync::Mutex::new(Some(lost));
        points::arm(
            "lake.switch.between",
            &self.partition,
            Arc::new(move |_: &str| -> Result<(), String> {
                lost.lock().unwrap().take().expect("once")();
                Err("the target's database failed over".into())
            }),
        );
        let ran = mover.run(&self.partition, 1, &Asked::default());
        points::disarm("lake.switch.between", &self.partition);
        assert!(matches!(ran, Ok(Ended::Moved(_))), "switched: {ran:?}");
    }

    /// Held by two sweeps, `said` and both databases named, and never
    /// opened: its row in database 1 as it was.
    fn held(&self, said: &str) {
        let was = head_of(&self.a.urls[1], &self.partition);
        for nth in 0..2 {
            sweep(&self.a, &self.record);
            let state = range_row(&self.a.urls[1], &self.partition).3;
            assert_eq!(state, "let-go", "opened by sweep {nth}, a key missing");
            assert_eq!(head_of(&self.a.urls[1], &self.partition), was, "copied");
            let words = self.a.zeros[1].item_served(&self.partition);
            let words = words.expect_err("held unserved");
            for said in [said, "lake database 0", "lake database 1", &self.partition] {
                assert!(words.contains(said), "{said} not said: {words}");
            }
        }
    }
}

/// The target opened, its source's latest versions let go, and database 1
/// back in the middle of its copy, with the latest versions of then. Before,
/// one latest version left there was enough: the rows were copied again and
/// the range opened, `again` answered at the version before its last, and
/// `new` not at all.
#[test]
fn a_copy_that_lost_its_end_once_opened_is_not_opened_without_its_latest_versions() {
    let it = restated("lake-end-lost");
    it.moved(|| ());
    no_stream(&it.a);
    sweep(&it.a, &it.record);
    assert_eq!(range_row(&it.a.urls[1], &it.partition).3, "open");
    assert_eq!(latest_rows(&it.a.urls[0], &it.partition).len(), 0, "let go");
    let whole = latest_rows(&it.a.urls[1], &it.partition);
    it.back_at_the_middle();
    it.held(&format!("its rows through sequence {}", it.mid));
    let rows = "SELECT count(*) FROM lake_row WHERE partition = $1 AND sequence > $2";
    let count = |rows: &postgres::Row| rows.get::<_, i64>(0);
    let copied = session(&it.a.urls[1]).query_one(rows, &[&it.partition, &it.mid]);
    assert_eq!(count(&copied.unwrap()), 0, "copied without them");
    // Every row there, and `again`'s latest version still its older one: no
    // key is missing, and it is held all the same.
    it.a.zeros[1]
        .copy_range_from(&it.a.zeros[0], &it.partition, 0, None)
        .unwrap();
    latest_as(&it.a.urls[1], &it.partition, &whole);
    let older = it.latest.iter().find(|row| row.contains("\"again\""));
    session(&it.a.urls[1])
        .execute(
            "DELETE FROM lake_latest WHERE dataset = $1 AND row_key = 'again'",
            &[&it.partition],
        )
        .unwrap();
    session(&it.a.urls[1])
        .execute(
            "INSERT INTO lake_latest
             SELECT * FROM jsonb_populate_record(NULL::lake_latest, $1::text::jsonb)",
            &[older.expect("written")],
        )
        .unwrap();
    let at_the_close = "UPDATE lake_partition SET head = $2 WHERE dataset = $1";
    session(&it.a.urls[1])
        .execute(at_the_close, &[&it.partition, &(it.mid + 2)])
        .unwrap();
    it.held("its rows and not the latest version of each");
    // Restored, it opens: its open alone is owed.
    latest_as(&it.a.urls[1], &it.partition, &whole);
    sweep(&it.a, &it.record);
    assert_eq!(range_row(&it.a.urls[1], &it.partition).3, "open");
}

/// The target back before its copy, with the rows an earlier stay there
/// left and none of their latest versions, let go as it ended: the source
/// holds them all still. Before, it was held for good, in words saying that
/// the source had let them go.
#[test]
fn a_copy_lost_before_its_open_is_made_again_over_an_earlier_stays_rows() {
    let (a, record, partition, closed) =
        moved_across_then("lake-earlier-stay", |url, of, whole| {
            back_at(url, of, whole - 1, "let-go");
            latest_as(url, of, &[]);
        });
    no_stream(&a);
    assert_eq!(latest_rows(&a.urls[1], &partition).len(), 0);
    served_again(&a, &record, &partition, closed);
}

/// The target back in the middle of its copy while the source holds its
/// latest versions still: those of then are replaced by the copy made
/// again, each whole, a key restated since among them.
#[test]
fn a_copy_made_again_replaces_the_latest_versions_the_target_was_left_with() {
    let it = Arc::new(restated("lake-middle"));
    let lost = Arc::clone(&it);
    it.moved(move || lost.back_at_the_middle());
    no_stream(&it.a);
    let whole = latest_rows(&it.a.urls[0], &it.partition);
    assert_ne!(latest_rows(&it.a.urls[1], &it.partition), whole);
    sweep(&it.a, &it.record);
    assert_eq!(range_row(&it.a.urls[1], &it.partition).3, "open");
    assert_eq!(latest_rows(&it.a.urls[1], &it.partition), whole);
}

/// A split's child whose one key is in force in its parent has no latest
/// version for its source to let go: it let none go, and its copy, lost once
/// open, is made again from there with that key's.
#[test]
fn a_child_with_every_key_in_force_in_its_parent_is_copied_again() {
    let a = written_on("lake-parents-keys");
    let (dataset, child) = (a.dataset.clone(), a.lower());
    a.zero
        .split_partition(&dataset, "admin-1", "two halves", 5_000)
        .unwrap();
    a.zero
        .record(&dataset, vec![rated(&dataset, "r1", &a.low, 200)], 6_000)
        .unwrap();
    let record = record_of("lake_parents_keys", &child, 2, (0, 0));
    let mover = a.mover().through_record(opener(&record), mover_of(&record));
    let ran = mover.run(&child, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    no_stream(&a);
    let of_the_child = |url: &str| -> Vec<String> {
        let named = format!("\"partition\": \"{child}\"");
        let mut rows = latest_rows(url, &dataset);
        rows.retain(|row| row.contains(&named));
        rows
    };
    let kept = of_the_child(&a.urls[0]);
    let in_the_parent = format!("\"force_partition\": \"{dataset}\"");
    assert!(
        matches!(&kept[..], [r1] if r1.contains(&in_the_parent)),
        "{kept:#?}"
    );
    row_gone(&a.urls[1], &child);
    assert_eq!(of_the_child(&a.urls[1]).len(), 0, "lost");
    sweep(&a, &record);
    let held = a.zeros[1].item_served(&child);
    assert_eq!(range_row(&a.urls[1], &child).3, "open", "{held:?}");
    assert_eq!(of_the_child(&a.urls[1]), kept, "copied whole");
}

/// The target whole, its open alone lost once the source had let its latest
/// versions go, and the look at every row for its latest version slower than
/// a serving session's statement may run: opened all the same. Before, that
/// look was cancelled at every sweep, and the range never opened.
#[test]
fn a_whole_copy_is_opened_however_long_the_look_at_its_latest_versions_takes() {
    let (a, record, partition, _) = moved_across_then("lake-long-look", |_, _, _| ());
    no_stream(&a);
    sweep(&a, &record);
    assert_eq!(latest_rows(&a.urls[0], &partition).len(), 0, "let go");
    session(&a.urls[1])
        .execute(
            "UPDATE lake_partition SET state = 'let-go' WHERE dataset = $1",
            &[&partition],
        )
        .unwrap();
    let bounded = |(d, url): (usize, &Scratch)| {
        let joined = if url.contains('?') { "&" } else { "?" };
        let url = format!("{}{joined}options=-c%20statement_timeout%3D1000", &**url);
        let store = PostgresStore::connect(&url, 4).unwrap();
        let store = store.with_groups(Groups::new(0, 2).unwrap());
        let store = store.with_databases(2).in_database(d as u32);
        meridian_lake::Store::in_stream(&store, meridian_lake::postgres::NO_STREAM);
        store.read_owners().unwrap();
        Arc::new(store)
    };
    let stores: Vec<_> = a.urls.iter().enumerate().map(bounded).collect();
    let settings = Settings {
        switch: std::time::Duration::from_secs(5),
        ..Default::default()
    };
    let groups = stores[0].groups();
    let mover = Mover::new(stores, groups, settings, Arc::new(SystemClock))
        .through_record(opener(&record), taken_by(&record, "lake-0-next"));
    let at = a.urls[1].to_string();
    points::arm(
        "lake.owed.listed",
        &partition,
        Arc::new(move |_: &str| -> Result<(), String> {
            let (locked, waited) = std::sync::mpsc::channel();
            let at = at.clone();
            std::thread::spawn(move || {
                let mut slow = session(&at);
                let lock = "BEGIN; LOCK TABLE lake_latest IN ACCESS EXCLUSIVE MODE";
                slow.batch_execute(lock).unwrap();
                locked.send(()).unwrap();
                std::thread::sleep(std::time::Duration::from_millis(1_500));
                slow.batch_execute("ROLLBACK").unwrap();
            });
            waited.recv().map_err(|failed| failed.to_string())
        }),
    );
    mover.finish_or_undo();
    points::disarm("lake.owed.listed", &partition);
    assert_eq!(range_row(&a.urls[1], &partition).3, "open");
}
