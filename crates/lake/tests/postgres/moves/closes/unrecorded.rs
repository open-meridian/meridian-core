//! M2 4.2: every act of a move goes by the ownership record's word. A
//! writer with no record named to it runs no move.

use super::*;

/// A range asked of such a writer's mover stays where it is, and the
/// refusal names it and what is missing.
#[test]
fn a_move_with_no_record_is_refused_and_changes_nothing() {
    let (url, zero, dataset, _record) = seated_lake("lake_unrecorded");
    let was = range_row(&url, &dataset);
    let mover = mover(&zero, Settings::default()).with_no_record();
    let ran = mover.run(&dataset, 1, &Asked::default());
    assert_eq!(range_row(&url, &dataset), was, "moved: {ran:?}");
    let words = ran.expect_err("refused").to_string();
    assert!(words.contains(&*dataset), "{words}");
    assert!(words.contains("no ownership record"), "{words}");
}
