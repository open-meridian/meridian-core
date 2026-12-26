//! The book's process on a real broker, under the generated grants: what its
//! writer answers at its owner value (M5 4.2, 5.5), and where it sends what
//! it asks of the lake (5.1, 5.2). Run by `make test-broker`, which starts
//! the broker; no database.

use std::collections::BTreeSet;
use std::sync::Arc;

use meridian_bus::routing::ANY;

#[path = "../../member/tests/at_a_broker/as_the_runtime.rs"]
mod as_the_runtime;
#[path = "../../member/tests/at_a_broker/asks_the_lake.rs"]
mod asks_the_lake;
#[path = "../../member/tests/at_a_broker/by_the_record.rs"]
mod by_the_record;
#[path = "../../member/tests/at_a_broker/what_answers.rs"]
mod what_answers;

use as_the_runtime::{held, runtime_bus};
use what_answers::{answered_at, asker, is_no_change_log};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_books_writer_answers_at_its_groups_owner_value_every_row_it_serves() {
    let asker = asker().await;
    let book = Arc::new(runtime_bus("bor", "bor").await);
    book.serve_only(is_no_change_log);
    meridian_bor::service::serve(
        Arc::clone(&book),
        Arc::new(meridian_bor::MemoryStore::new()),
        meridian_member::clock(),
    );
    book.serve_as_writer_of(0).unwrap();
    held(&book).await;
    let at_g0 = answered_at(&asker, "bor", "g0").await;
    assert!(at_g0.contains("platform.book.command.record-order"));
    assert_eq!(at_g0, answered_at(&asker, "bor", ANY).await);
    for other in ["g1", "r0"] {
        let answered = answered_at(&asker, "bor", other).await;
        assert_eq!(answered, BTreeSet::new(), "at {other}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_factors_are_asked_at_r0_of_a_lake_reader_and_of_the_writer_with_none() {
    let asking = runtime_bus("bor-1", "bor").await;
    let topic = meridian_bor::service::LIST_FACTORS;
    by_the_record::at_r0_of_a_reader_else_the_writer("bor", &asking, topic).await;
}
