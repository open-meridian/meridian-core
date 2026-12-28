//! A range with a head and no row of its own here: a split's child not
//! written yet, or one whose every row was removed. Its rows reach its head,
//! as its row says (`kept_from`), so a move of it is undone, finished and
//! copied again as any other's (M2 4.2); one that lost its rows is never
//! taken for one.

use super::*;

/// `partition`'s rows in `url` gone, and their latest versions, its head
/// kept; `removed`, its log reaching from past them, as a removal of every
/// one leaves it. Lost, it says nothing of them.
pub(super) fn emptied(url: &str, partition: &str, removed: bool) {
    let mut client = session(url);
    client
        .batch_execute("SET session_replication_role = replica")
        .unwrap();
    for table in ["lake_row", "lake_latest"] {
        let sql = format!("DELETE FROM {table} WHERE partition = $1");
        client.execute(&sql, &[&partition]).unwrap();
    }
    if removed {
        let sql = "UPDATE lake_partition SET kept_from = head + 1, in_force = 0 WHERE dataset = $1";
        assert_eq!(client.execute(sql, &[&partition]).unwrap(), 1);
    }
}

/// A dataset split in one database, its lower half written where `written`,
/// then let go toward group 1 and that move aborted in the record: its
/// source is to be opened again from its own rows.
fn child_let_go(tag: &str, written: bool) -> (Scratch, Arc<PostgresStore>, String, Scratch) {
    let (url, zero, dataset, _) = seated_lake(tag);
    zero.split_partition(&dataset, "admin-1", "two halves", 5_000)
        .unwrap();
    let ((lo, mid), _) = meridian_lake::range::halves(0, u16::MAX).unwrap();
    let child = meridian_lake::range::id(&dataset, lo, mid);
    if written {
        write_to_the_child(&zero, &dataset, "w1");
    }
    let record = record_of(&format!("{tag}_child"), &child, 2, (0, 0));
    let seat = mover_of(&record);
    let first =
        mover(&zero, Settings::default()).through_record(opener(&record), Arc::clone(&seat));
    stopped_at(&first, "lake.switch.let-go", &child, 1);
    let abort = assignment::Change::Abort {
        read: now(&record, &child),
    };
    assignment::set(
        &Default::default(),
        &opener(&record),
        &item(&child),
        &abort,
        &seat().unwrap(),
    )
    .unwrap();
    assert_eq!(range_row(&url, &child).3, "let-go");
    (url, zero, child, record)
}

/// A row of `dataset`'s written in its lower half.
fn write_to_the_child(zero: &PostgresStore, dataset: &str, key: &str) {
    let ((_, mid), _) = meridian_lake::range::halves(0, u16::MAX).unwrap();
    let low = (0..)
        .map(|n| format!("LOW{n}-USD"))
        .find(|subject| meridian_lake::range::hash(subject) <= mid)
        .unwrap();
    zero.record(dataset, vec![trade(dataset, key, &low, 11)], 6_000)
        .expect("written");
}

fn next_sweep(zero: &Arc<PostgresStore>, record: &Scratch) {
    mover(zero, Settings::default())
        .through_record(opener(record), taken_by(record, "lake-0-next"))
        .finish_or_undo();
}

/// Before, it was refused at every sweep, its rows said to reach 0, and
/// every write to that half with it.
#[test]
fn a_childs_move_undone_before_it_was_written_opens_it_again() {
    let (url, zero, child, record) = child_let_go("lake_child_no_rows", false);
    let tip = zero.range_tip(&child).unwrap().expect("a row");
    assert!(tip.head > 0 && tip.held == 0, "{tip:?}");
    next_sweep(&zero, &record);
    let held = zero.item_served(&child);
    assert_eq!(range_row(&url, &child).3, "open", "{held:?}");
    // Written by its group's writer, its seat taken.
    zero.places_through_record(opener(&record), Arc::new(|| None));
    zero.take_over(&take_items_of(&record, 0, "lake-0-writer"))
        .expect("raised");
    let dataset = meridian_lake::range::dataset_of(&child);
    write_to_the_child(&zero, dataset, "after");
    assert_eq!(head_of(&url, &child) as u64, tip.head + 1);
}

/// The child had a row, and its database lost it: its row says no removal
/// took it, and it is not opened at a head its rows do not reach.
#[test]
fn a_child_that_lost_its_rows_is_not_opened_as_one_never_written() {
    let (url, zero, child, record) = child_let_go("lake_child_lost_rows", true);
    emptied(&url, &child, false);
    next_sweep(&zero, &record);
    assert_eq!(range_row(&url, &child).3, "let-go", "opened, its rows lost");
    assert!(zero
        .reopen_let_go(&child, 0, now(&record, &child).token, None)
        .is_err());
}

/// A range of database 0's, every row of it gone there, moved to group 1 in
/// database 1, its open there owed; its row there gone too where `lost`.
/// After the sweep: the state of its row there, and what holds it.
fn owed_with_no_rows(tag: &str, removed: bool, lost: bool) -> (Option<String>, String) {
    let (a, record, partition) = across_recorded(tag);
    if removed {
        emptied(&a.urls[0], &partition, true);
    }
    let mover = a.mover().through_record(opener(&record), mover_of(&record));
    let (at, of) = (a.urls[1].to_string(), partition.clone());
    points::arm(
        "lake.switch.between",
        &partition,
        Arc::new(move |_: &str| -> Result<(), String> {
            if lost {
                row_gone(&at, &of);
            }
            Err("the target's database failed over".into())
        }),
    );
    let ran = mover.run(&partition, 1, &Asked::default());
    points::disarm("lake.switch.between", &partition);
    assert!(matches!(ran, Ok(Ended::Moved(_))), "switched: {ran:?}");
    if !removed {
        emptied(&a.urls[0], &partition, false);
    }
    no_stream(&a);
    sweep(&a, &record);
    let row = a.zeros[1].range_tip(&partition).unwrap();
    let state = row.map(|row| if row.let_go { "let-go" } else { "open" }.to_string());
    let held = a.zeros[1].item_served(&partition).err();
    (state, held.unwrap_or_default())
}

/// Before, its copy there was opened by no sweep, its rows said to reach 0.
#[test]
fn a_range_with_every_row_removed_is_opened_where_its_open_was_owed() {
    let (state, held) = owed_with_no_rows("lake-removed-owed", true, false);
    assert_eq!(state.as_deref(), Some("open"), "{held}");
}

/// Before, no database was found to hold it at its close.
#[test]
fn a_range_with_every_row_removed_is_copied_again() {
    let (state, held) = owed_with_no_rows("lake-removed-lost", true, true);
    assert_eq!(state.as_deref(), Some("open"), "{held}");
}

/// The source's rows lost, not removed: it is no whole copy to go by.
#[test]
fn a_range_whose_source_lost_its_rows_is_not_copied_again() {
    let (state, held) = owed_with_no_rows("lake-lost-rows", false, true);
    assert_eq!(state, None, "made again from a source with no rows");
    assert!(held.contains("lake database 0"), "{held}");
}

/// Database 0's every row removed since the switch to database 1, whose own
/// retention has not run yet, `lost` done there; after the sweep.
fn emptied_since_its_switch(
    tag: &str,
    lost: impl Fn(&str, &str, i64) + Send + Sync + 'static,
) -> (Across, String, i64) {
    let (a, record, partition, closed) = moved_across_then(tag, lost);
    no_stream(&a);
    emptied(&a.urls[0], &partition, true);
    sweep(&a, &record);
    (a, partition, closed)
}

/// The target whole, its open owed: opened from its own rows. Before, the
/// two were compared and differed at every sweep, and it was never opened.
#[test]
fn a_whole_copy_is_opened_though_its_source_has_removed_every_row() {
    let (a, partition, closed) = emptied_since_its_switch("lake-aged-source", |_, _, _| ());
    let held = a.zeros[1].item_served(&partition);
    assert_eq!(range_row(&a.urls[1], &partition).3, "open", "{held:?}");
    let tip = a.zeros[1].range_tip(&partition).unwrap().expect("a row");
    assert_eq!((tip.head, tip.held), (closed as u64, closed as u64));
    assert!(!latest_held(&a.urls[1], &partition).is_empty());
}

/// The target short of the close with rows of its own: no copy brings what
/// the source removed, so it is held by name. Before, it was copied again
/// and compared at every sweep, and refused as not alike.
#[test]
fn a_short_copy_is_not_made_again_from_a_source_that_removed_every_row() {
    let (a, partition, closed) = emptied_since_its_switch("lake-aged-short", |url, of, whole| {
        back_at(url, of, whole - 1, "let-go")
    });
    assert_eq!(range_row(&a.urls[1], &partition).3, "let-go");
    assert_eq!(head_of(&a.urls[1], &partition), closed - 1);
    let words = a.zeros[1].item_served(&partition).expect_err("held");
    let said = "its last move came from lake database 0, which no longer holds it whole there";
    assert!(words.contains(said), "{words}");
}
