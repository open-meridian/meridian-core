//! M2 4.2: every act of a move goes by the ownership record's word. A
//! writer with no record named to it runs no move.

use super::*;

/// A partition asked of such a writer's mover stays where it is, and the
/// refusal names it and what is missing.
#[test]
fn a_move_with_no_record_is_refused_and_changes_nothing() {
    let (url, stores, record) = seated_book("bor_unrecorded");
    let store = Arc::clone(&stores[0]);
    let partition = group_zeros(&record, 0);
    let was = head(&url, &partition);
    let mover = Mover::new(
        vec![Arc::clone(&store)],
        store.groups(),
        Settings::default(),
        Arc::new(meridian_clock::SystemClock),
    )
    .with_no_record();
    let ran = mover.run(&partition, 1, &Asked::default());
    assert_eq!(head(&url, &partition), was, "moved: {ran:?}");
    let words = ran.expect_err("refused").to_string();
    assert!(words.contains(&partition), "{words}");
    assert!(words.contains("no ownership record"), "{words}");
}
