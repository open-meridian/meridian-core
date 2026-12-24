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
