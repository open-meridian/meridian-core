//! M2 4.2, Abort; I8: a sweep reads every head once and comes to a
//! partition later, when its writer may have opened it.

use super::*;
use meridian_changes::moves::points;

/// A head let go under a row the record holds open, opened by a write
/// after the sweep listed it let go. Before, the sweep held the partition
/// unserved, then found nothing to reopen and left it so: every write was
/// refused until the next take.
#[test]
fn a_partition_opened_since_the_sweep_listed_it_is_not_held() {
    let (url, stores, record) = seated_book("bor_reopen_listed");
    let store = Arc::clone(&stores[0]);
    let partition = group_zeros(&record, 0);
    let account = placed_in(store.as_ref(), &partition, 8);
    super::super::super::seats::act_once(store.as_ref(), &account).expect("written");
    losing(&url)
        .execute(
            "UPDATE book_partition_head SET state = 'let-go' WHERE partition = $1",
            &[&partition],
        )
        .unwrap();
    let mover = mover_over(
        vec![Arc::clone(&store)],
        store.groups(),
        &record,
        mover_of(&record),
    );
    store.places_through_record(
        super::super::super::placing::opener(&record),
        super::super::super::placing::held_now(&record, 0, 2),
    );
    let row = now(&record, &partition);
    let writer = Arc::clone(&store);
    points::arm(
        "book.owed.listed",
        &partition,
        Arc::new(move |partition: &str| -> Result<(), String> {
            writer
                .reopen_let_go(partition, row.writer_group, row.token, None)
                .expect("opened by its writer");
            Ok(())
        }),
    );
    mover.finish_or_undo();
    points::disarm("book.owed.listed", &partition);
    assert_eq!(head(&url, &partition).3, "open");
    store.serves(&partition).expect("served, its head open");
    super::super::super::seats::act_once(store.as_ref(), &account).expect("written");
}

/// A third database holds more than the head let go, let go there too: it
/// was written to by a move the record does not hold. Neither an undone
/// move's source nor a copy is opened behind it by the sweep.
#[test]
fn a_head_let_go_is_not_opened_behind_another_databases_rows() {
    let undone = written_in_the_first("bor_reopen_behind", 3);
    undone.set(0, "state = 'let-go', copy_whole = true");
    let copied = moved_across("bor_open_behind", 3);
    super::back_open::in_record(&copied, "writer_group = 0");
    copied.set(1, "writer_group = 0");
    for (moved, here) in [(undone, 0), (copied, 1)] {
        moved.also_let_go_in(2);
        moved.set(2, "sequence = sequence + 1");
        let before = moved.heads();
        moved.sweep("bor-0-next");
        assert_eq!(moved.heads(), before, "opened in database {here}");
        let words = moved.stores[here]
            .serves(&moved.partition)
            .expect_err("held")
            .to_string();
        assert!(
            words.contains("book database 2 holds it through"),
            "{words}"
        );
        // Settled by hand, the next sweep opens it.
        moved.set(2, "sequence = sequence - 1");
        moved.sweep("bor-0-later");
        assert_eq!(head(&moved.urls[here], &moved.partition).3, "open");
    }
}
