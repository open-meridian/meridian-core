//! Rows PR 1b: a range split while a move of it is under way (DL
//! 2026-12-22, "a split range in the ownership record", test 9): the split
//! is one transaction and cannot abort, so the move does. Whatever the
//! mover read before, it finds the range closed at its switch.

use super::moved_in::{mover, two_groups, written_by};
use super::moves::{mover_of, now, range_row, record_of};
use super::*;
use meridian_changes::moves::points;
use meridian_lake::partition_moves::Asked;

/// Group 0's range, its row in the record, and a mover stopped just after
/// its intent, where `dataset` is split by its writer: what the move
/// answered, the mover then ended there where `ends`.
fn split_after_the_intent(
    tag: &str,
    ends: bool,
    after: impl FnOnce(&meridian_lake::partition_moves::Mover, Result<String, String>),
) {
    let (url, zero, _one) = two_groups(&format!("lake-split-{tag}"));
    let dataset = written_by(&zero, 0, tag);
    zero.pin_owners().unwrap();
    let record = record_of(&format!("lake_split_{tag}_record"), &dataset, 2, (0, 0));
    // Read once the seat is taken: the take raises its group's token.
    let seated = mover_of(&record);
    let read = now(&record, &dataset);
    let mover = mover(&zero, &record, seated);
    let children = Arc::new(std::sync::Mutex::new(Vec::new()));
    {
        let (zero, children, dataset) = (zero.clone(), children.clone(), dataset.clone());
        points::arm(
            "lake.move.intended",
            &dataset.clone(),
            Arc::new(move |_| {
                let split = zero
                    .split_partition(&dataset, "tests", "under a move", 1_500)
                    .map_err(|failed| failed.to_string())?;
                *children.lock().unwrap() = split.children;
                if ends {
                    return Err("its mover stopped".into());
                }
                Ok(())
            }),
        );
    }
    let ended = mover.run(&dataset, 1, &Asked::default());
    points::disarm("lake.move.intended", &dataset);
    let children = children.lock().unwrap().clone();
    assert_eq!(children.len(), 2, "split after the intent: {ended:?}");
    if ends {
        assert!(
            now(&record, &dataset).moving_to.is_some(),
            "a mover stopped there leaves the row moving"
        );
    }
    after(
        &mover,
        ended
            .map(|ended| format!("{ended:?}"))
            .map_err(|failed| failed.to_string()),
    );
    assert_eq!(
        now(&record, &dataset),
        read,
        "the parent's row open, as the split's writer read it, its token unchanged"
    );
    let closed: Option<i64> = postgres::Client::connect(&url, postgres::NoTls)
        .unwrap()
        .query_one(
            "SELECT closed_at FROM lake_partition WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap()
        .get(0);
    assert_eq!(
        closed,
        Some(1),
        "the parent stays closed where it was split"
    );
    let (group, _, _, state) = range_row(&url, &dataset);
    assert_eq!((group, state.as_str()), (0, "open"), "and never let go");
    zero.record(&dataset, vec![trade(&dataset, "w1", "BTC-USD", 20)], 2_000)
        .expect("its children are written on by their writer");
    for child in children {
        let (group, _, _, state) = range_row(&url, &child);
        assert_eq!((group, state.as_str()), (0, "open"), "{child}");
    }
}

/// The mover goes on to its switch: refused there by name, and its intent
/// aborted in the record.
#[test]
fn a_range_split_after_its_mover_intended_a_move_aborts_the_move_cleanly() {
    split_after_the_intent("live", false, |_, ended| {
        let refused = ended.expect_err("never moved");
        assert!(refused.contains("was split"), "{refused}");
    });
}

/// The mover stops there: the next sweep undoes its intent from the
/// record, and opens nothing.
#[test]
fn a_range_split_after_a_mover_intended_its_move_and_stopped_is_undone_from_the_record() {
    split_after_the_intent("stopped", true, |mover, ended| {
        assert!(ended.is_err(), "{ended:?}");
        assert!(mover.finish_or_undo().is_empty(), "nothing finished");
    });
}
