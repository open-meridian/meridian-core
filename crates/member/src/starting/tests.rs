use std::sync::atomic::{AtomicU32, Ordering};

use meridian_changes::answering::ends;

use super::*;

/// A database that passes its check and never answers the statement after it
/// is given up on: with no end of its own, that ask held the start for as long
/// as the freeze lasted.
#[test]
fn each_ask_of_a_database_as_a_reader_starts_has_an_end() {
    let asked = AtomicU32::new(0);
    one_answers("each database that answers", 2, |database| {
        asked.fetch_add(1, Ordering::SeqCst);
        assert!(ends(), "database {database} is waited for without an end");
        Stands::Seeded
    })
    .unwrap();
    assert_eq!(asked.load(Ordering::SeqCst), 2);
    assert!(!ends(), "the start's own thread is given none");
}
