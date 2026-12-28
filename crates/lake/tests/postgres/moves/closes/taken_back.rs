//! The place in the write-ahead stream a move between databases takes its
//! target's group back to, where the target's open is owed again (spec 6.1;
//! M2 4.2 step 5): kept until an open that used it is committed, and an open
//! with none known is made by nobody.

use super::*;
use meridian_bus::write_ahead::STREAM;
use meridian_lake::write_ahead::{group_key, stream_key};
use meridian_lake::Store;

pub(super) const IDENTITY: i64 = 7_000;

/// Group `group`'s place, or a point kept for it, in database `url`.
pub(super) fn place(url: &str, group: u32) -> Option<i64> {
    session(url)
        .query_opt(
            "SELECT sequence FROM lake_write_ahead WHERE stream = $1",
            &[&group_key(&stream_key(STREAM, IDENTITY), group)],
        )
        .unwrap()
        .map(|row| row.get(0))
}

/// The point `range` keeps in `url` for `group`'s open of it.
pub(super) fn point(url: &str, group: u32, range: &str) -> Option<i64> {
    let key = group_key(&stream_key(STREAM, IDENTITY), group);
    session(url)
        .query_opt(
            "SELECT sequence FROM lake_write_ahead WHERE stream = $1",
            &[&format!("{key} takes back {range}")],
        )
        .unwrap()
        .map(|row| row.get(0))
}

pub(super) fn at_place(url: &str, group: u32, sequence: i64) {
    session(url)
        .execute(
            "INSERT INTO lake_write_ahead (stream, sequence, at_ns, committed_at_ns)
             VALUES ($1, $2, $2, $2)
             ON CONFLICT (stream) DO UPDATE
                SET sequence = EXCLUDED.sequence, at_ns = EXCLUDED.at_ns",
            &[&group_key(&stream_key(STREAM, IDENTITY), group), &sequence],
        )
        .unwrap();
}

/// [`across_recorded`] in `ha`: group 0 at 1 in the stream, group 1 at 3,
/// having passed the range's writes 2 and 3 as not its own.
pub(super) fn streamed(tag: &str) -> (Across, Scratch, String) {
    let (a, record, partition) = across_recorded(tag);
    for store in a.zeros.iter().chain(&a.ones) {
        store.in_stream(IDENTITY);
    }
    at_place(&a.urls[0], 0, 1);
    at_place(&a.urls[1], 1, 3);
    (a, record, partition)
}

pub(super) fn moved(a: &Across, record: &Scratch, partition: &str) {
    let mover = a.mover().through_record(opener(record), mover_of(record));
    assert!(mover.begin(partition));
    let ran = mover.run(partition, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "switched: {ran:?}");
}

/// `then` with every switch of `partition` stopped between its two commits.
pub(super) fn stopped_between(partition: &str, then: impl FnOnce()) {
    points::arm(
        "lake.switch.between",
        partition,
        Arc::new(|_: &str| Err("stopped between the two databases".into())),
    );
    then();
    points::disarm("lake.switch.between", partition);
}

pub(super) fn state_of(url: &str, partition: &str) -> String {
    range_row(url, partition).3
}

/// The range moved and opened, group 1 having taken its writes again, and
/// then what `lost` takes out of the databases; the sweep opens nothing and
/// says why, and group 1's place is left where it is.
fn not_opened_bare(tag: &str, lost: impl Fn(&Across, &str, i64)) {
    let (a, record, partition) = streamed(tag);
    before_the_let_go(&partition, || moved(&a, &record, &partition));
    assert_eq!(place(&a.urls[1], 1), Some(1), "taken back with the open");
    assert_eq!(
        point(&a.urls[0], 1, &partition),
        None,
        "its point deleted once used"
    );
    at_place(&a.urls[1], 1, 3);
    let closed = head_of(&a.urls[0], &partition);
    lost(&a, &partition, closed);
    let mover = a
        .mover()
        .through_record(opener(&record), taken_by(&record, "lake-0-next"));
    for _ in 0..2 {
        mover.finish_or_undo();
        let open = a.zeros[1]
            .range_tip(&partition)
            .unwrap()
            .is_some_and(|tip| !tip.let_go);
        assert!(!open, "opened with nothing taken back");
        assert_eq!(place(&a.urls[1], 1), Some(3));
    }
    let words = a.zeros[1].item_served(&partition).expect_err("held");
    assert!(
        words.contains(&partition)
            && words.contains("is not known: not opened")
            && words.contains("write-ahead stream waits behind it"),
        "{words}"
    );
}

/// The failover lost the open alone. Before, it was made again bare, and
/// writes 2 and 3, answered, were in neither database.
#[test]
fn an_open_lost_after_its_point_was_used_is_not_made_again() {
    not_opened_bare("lake-point-open", |a, partition, closed| {
        back_at(&a.urls[1], partition, closed, "let-go")
    });
}

/// The failover lost the row too, so the range would be copied again.
#[test]
fn a_copy_made_again_with_no_point_known_is_not_opened() {
    not_opened_bare("lake-point-copy", |a, partition, _| {
        row_gone(&a.urls[1], partition)
    });
}

/// The source's let-go lost as well: its group's place now is past writes it
/// left to group 1, and is no point.
#[test]
fn a_source_back_open_after_the_switch_gives_no_point() {
    not_opened_bare("lake-point-source", |a, partition, closed| {
        row_gone(&a.urls[1], partition);
        back_at(&a.urls[0], partition, closed, "open");
        session(&a.urls[0])
            .execute(
                "UPDATE lake_partition SET epoch = 1, writer_group = 0, generation = 1 WHERE dataset = $1",
                &[&partition],
            )
            .unwrap();
        at_place(&a.urls[0], 0, 9);
    });
}

/// Stopped between its two commits by its move and by the next sweep, and
/// opened by the one after. Before, that sweep's let-go deleted the point,
/// and the open took nothing back.
#[test]
fn a_switch_stopped_twice_between_its_commits_is_taken_back() {
    let (a, record, partition) = streamed("lake-point-twice");
    stopped_between(&partition, || {
        moved(&a, &record, &partition);
        assert_eq!(
            point(&a.urls[0], 1, &partition),
            Some(1),
            "kept with the let-go"
        );
        sweep(&a, &record);
    });
    assert_eq!(state_of(&a.urls[1], &partition), "let-go");
    assert_eq!(
        point(&a.urls[0], 1, &partition),
        Some(1),
        "kept until an open used it"
    );
    sweep(&a, &record);
    assert_eq!(state_of(&a.urls[1], &partition), "open");
    assert_eq!(place(&a.urls[1], 1), Some(1), "taken back");
    assert_eq!(point(&a.urls[0], 1, &partition), None, "deleted once used");
}

/// The source's group with no place in the stream, stopped the same way: the
/// target goes back to before the stream's first write.
#[test]
fn a_stopped_switch_from_a_group_with_no_place_is_taken_back_to_the_first_write() {
    let (a, record, partition) = streamed("lake-point-none");
    session(&a.urls[0])
        .execute("DELETE FROM lake_write_ahead", &[])
        .unwrap();
    stopped_between(&partition, || moved(&a, &record, &partition));
    sweep(&a, &record);
    assert_eq!(state_of(&a.urls[1], &partition), "open");
    assert_eq!(place(&a.urls[1], 1), Some(0));
}

/// Two ranges let go to one group, their opens both owed, the second let go
/// at a later place: each keeps its own point, and both are opened, their
/// group taken back to the earlier.
#[test]
fn a_second_range_let_go_to_the_same_group_leaves_the_lower_point() {
    let (a, record, first) = streamed("lake-point-two");
    let second = (0..)
        .map(|n| format!("{first}-{n}"))
        .find(|dataset| meridian_changes::groups::owner(dataset, 2) == 0)
        .unwrap();
    a.zeros[0]
        .record(
            &second,
            vec![trade(&second, "second", "BTC-USD", 22)],
            3_100,
        )
        .unwrap();
    assignment::seed(&mut session(&record), &item(&second), 0, 0, 1).unwrap();
    stopped_between(&first, || moved(&a, &record, &first));
    at_place(&a.urls[0], 0, 5);
    at_place(&a.urls[1], 1, 6);
    stopped_between(&second, || {
        moved(&a, &record, &second);
        assert_eq!(point(&a.urls[0], 1, &first), Some(1));
        assert_eq!(point(&a.urls[0], 1, &second), Some(5));
    });
    sweep(&a, &record);
    assert_eq!(state_of(&a.urls[1], &first), "open");
    assert_eq!(state_of(&a.urls[1], &second), "open");
    assert!(
        place(&a.urls[1], 1) <= Some(1),
        "back to the first one's: {:?}",
        place(&a.urls[1], 1)
    );
}

/// A range of group 1's in database 0 from before the count was raised,
/// moved home: group 1's own places, there and at home, left as they are.
#[test]
fn a_range_moved_home_within_its_group_takes_nothing_back() {
    let (a, record, partition) = streamed("lake-point-home");
    session(&a.urls[0])
        .execute(
            "UPDATE lake_partition SET writer_group = 1 WHERE dataset = $1",
            &[&partition],
        )
        .unwrap();
    session(&record)
        .execute(
            "UPDATE ownership_assignment SET writer_group = 1 WHERE item = $1",
            &[&partition],
        )
        .unwrap();
    at_place(&a.urls[0], 1, 2);
    for store in a.zeros.iter().chain(&a.ones) {
        store.read_owners().unwrap();
    }
    a.mover()
        .through_record(opener(&record), mover_of(&record))
        .rebalance();
    assert_eq!(state_of(&a.urls[1], &partition), "open");
    assert_eq!(
        (place(&a.urls[0], 1), place(&a.urls[1], 1)),
        (Some(2), Some(3))
    );
}

/// The first range's point used and deleted, its open lost, and the second
/// stopped after its let-go. Before, the second's later point was the one
/// known for their group, and the first was opened with it, past its own
/// writes.
#[test]
fn a_later_ranges_point_is_not_taken_for_an_earlier_ones() {
    let (a, record, first) = streamed("lake-gap-two");
    let second = (0..)
        .map(|n| format!("{first}-{n}"))
        .find(|dataset| meridian_changes::groups::owner(dataset, 2) == 0)
        .unwrap();
    a.zeros[0]
        .record(
            &second,
            vec![trade(&second, "second", "BTC-USD", 22)],
            3_100,
        )
        .unwrap();
    assignment::seed(&mut session(&record), &item(&second), 0, 0, 1).unwrap();
    moved(&a, &record, &first);
    at_place(&a.urls[0], 0, 5);
    at_place(&a.urls[1], 1, 6);
    back_at(&a.urls[1], &first, head_of(&a.urls[0], &first), "let-go");
    stopped_between(&second, || moved(&a, &record, &second));
    sweep(&a, &record);
    let at = (state_of(&a.urls[1], &first), place(&a.urls[1], 1));
    assert!(
        at.0 == "let-go" || at.1 <= Some(1),
        "opened past its own writes 2 to 5: {at:?}"
    );
}

/// A range moved home within its group, stopped after its let-go, its group
/// with no former place there: nothing needs taking back. Before, it was
/// refused all the same, and held for good.
#[test]
fn a_move_home_stopped_after_its_let_go_is_opened() {
    let (a, record, partition) = streamed("lake-gap-home");
    for (url, statement) in [
        (
            &a.urls[0],
            "UPDATE lake_partition SET writer_group = 1 WHERE dataset = $1",
        ),
        (
            &record,
            "UPDATE ownership_assignment SET writer_group = 1 WHERE item = $1",
        ),
    ] {
        session(url).execute(statement, &[&partition]).unwrap();
    }
    for store in a.zeros.iter().chain(&a.ones) {
        store.read_owners().unwrap();
    }
    stopped_between(&partition, || {
        a.mover()
            .through_record(opener(&record), mover_of(&record))
            .rebalance();
    });
    assert_eq!(state_of(&a.urls[0], &partition), "let-go", "let go");
    sweep(&a, &record);
    assert_eq!(
        state_of(&a.urls[1], &partition),
        "open",
        "{:?}",
        a.zeros[1].item_served(&partition)
    );
    assert_eq!(place(&a.urls[1], 1), Some(3), "nothing taken back");
    assert_eq!(point(&a.urls[0], 1, &partition), None, "deleted once used");
}

/// A point an earlier release kept, under the group's own key with no range
/// named, in the source's database: it says no range it was kept for, so
/// none is opened with it. Held, and named; the point and the group's place
/// at home are left as they are.
#[test]
fn a_point_kept_with_no_range_named_opens_nothing() {
    let (a, record, partition) = streamed("lake-point-plain");
    stopped_between(&partition, || moved(&a, &record, &partition));
    let plain = group_key(&stream_key(STREAM, IDENTITY), 1);
    let named = session(&a.urls[0])
        .execute(
            "UPDATE lake_write_ahead SET stream = $1 WHERE stream = $2",
            &[&plain, &format!("{plain} takes back {partition}")],
        )
        .unwrap();
    assert_eq!(named, 1, "the range's point, now under the group's own key");
    for _ in 0..2 {
        sweep(&a, &record);
        assert_ne!(state_of(&a.urls[1], &partition), "open");
        assert_eq!(
            (place(&a.urls[0], 1), place(&a.urls[1], 1)),
            (Some(1), Some(3)),
            "used by nothing, and kept"
        );
    }
    let words = a.zeros[1].item_served(&partition).expect_err("held");
    assert!(
        words.contains(&partition) && words.contains("is not known: not opened"),
        "{words}"
    );
}
