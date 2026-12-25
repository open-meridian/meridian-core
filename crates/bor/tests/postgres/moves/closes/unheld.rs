//! M2 4.2 step 5: a partition moved with accounts and no entry closes at 0,
//! where a database that never held it reads the same as one that holds it
//! whole. Only one a move left it in is copied from.

use super::*;

/// Three databases; the partition, its account placed and nothing written,
/// moved from database 0 and open in database 1.
pub(super) fn moved_at_zero(tag: &str) -> MovedAcross {
    let (urls, stores, record) = seated_databases(tag, 3);
    for store in &stores {
        store.link_databases(&stores);
    }
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    let ran = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    )
    .run(&partition, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let moved = MovedAcross {
        urls,
        stores,
        record,
        partition,
        account,
        closed: 0,
    };
    assert_eq!(
        now(&moved.record, &moved.partition).closed_sequence,
        Some(0)
    );
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    assert!(!moved.accounts(2).contains(&moved.account));
    moved
}

/// Database 1's copy lost whole: its accounts, and its head as the database
/// was made with it, open at 0 at the control head's epoch.
fn copy_lost(moved: &MovedAcross) {
    let mut client = losing(&moved.urls[1]);
    client
        .execute(
            "DELETE FROM book_account WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap();
    client
        .execute(
            "UPDATE book_partition_head
                SET state = 'open', sequence = 0, epoch = 1, last_digest = NULL, writer_group = 0,
                    copy_whole = false
              WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap();
}

/// Neither the sweep nor its group's writer, asked, opened it in database 1.
fn opened_nowhere(moved: &MovedAcross) {
    let (_, opened) = moved.open_asked();
    assert!(
        opened.is_err(),
        "opened without its accounts: {opened:?}, {:?}",
        moved.stores[1].tip(&moved.partition)
    );
    let tip = moved.stores[1].tip(&moved.partition).unwrap();
    assert_eq!(tip.map(|tip| tip.epoch), Some(1), "opened or raised");
}

/// The source's accounts kept: copied again from it, and opened with them.
/// Before, two databases counted as whole, and it was never copied.
#[test]
fn a_partition_closed_at_0_is_copied_again_past_a_database_that_never_held_it() {
    let moved = moved_at_zero("bor_unheld_kept");
    copy_lost(&moved);
    moved.sweep("bor-0-next");
    let (_, opened) = moved.open_asked();
    assert!(
        matches!(opened, Ok(Some(_))),
        "{opened:?}, {:?}",
        moved.stores[1].serves(&moved.partition)
    );
    assert!(
        moved.accounts(1).contains(&moved.account),
        "opened without its accounts"
    );
}

/// The same with the head there raised once, by a take made before the
/// record placed partitions: open at 0, and still without the accounts.
#[test]
fn a_partition_closed_at_0_is_never_copied_from_an_open_head_that_places_no_account() {
    let moved = moved_at_zero("bor_unheld_raised");
    losing(&moved.urls[2])
        .execute(
            "UPDATE book_partition_head SET epoch = 1, writer_group = 0 WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap();
    moved.stores[0]
        .forget_partition(&moved.partition, None, &|_| Ok(Some(&*moved.stores[1])))
        .unwrap();
    copy_lost(&moved);
    moved.sweep("bor-0-next");
    opened_nowhere(&moved);
}

/// The group's writer taking its seat again before any sweep: the head no
/// writer was admitted under is not raised, and the partition is held.
/// Before, the raise opened it without its accounts.
#[test]
fn a_take_raises_no_head_its_groups_move_never_opened() {
    let moved = moved_at_zero("bor_unheld_taken");
    copy_lost(&moved);
    losing(&moved.urls[1])
        .execute(
            "UPDATE book_partition_head SET writer_group = 1 WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap();
    let by = super::super::super::moved_in::take_of(&moved.record, 1, "bor-1-again");
    let store = moved.targets_store();
    store.take_over(&by).expect("raised");
    let tip = store.tip(&moved.partition).unwrap().expect("a head");
    assert_eq!(tip.epoch, 1, "raised: {tip:?}");
    let words = store.serves(&moved.partition).expect_err("held unserved");
    assert!(words.contains(&moved.partition), "{words}");
}

/// The source's accounts let go: nothing holds them, and it is named so.
/// Before, the database that never held it was copied from, and the
/// partition was opened without its accounts.
#[test]
fn a_partition_closed_at_0_is_never_copied_from_a_database_that_never_held_it() {
    let moved = moved_at_zero("bor_unheld_gone");
    moved.stores[0]
        .forget_partition(&moved.partition, None, &|_| Ok(Some(&*moved.stores[1])))
        .unwrap();
    copy_lost(&moved);
    moved.sweep("bor-0-next");
    opened_nowhere(&moved);
    let words = moved.stores[1]
        .serves(&moved.partition)
        .expect_err("held unserved");
    for said in [
        moved.partition.as_str(),
        "its accounts let go,",
        "no database holds the close",
    ] {
        assert!(words.contains(said), "{said} not said: {words}");
    }
}

/// A restore's stamp leaves every head at epoch 0, its state unchanged: a
/// partition whole at a close of 0 is raised by the next take and served.
#[test]
fn a_take_raises_a_partition_closed_at_0_that_a_restore_stamped() {
    let moved = moved_at_zero("bor_unheld_restored");
    losing(&moved.urls[1])
        .execute(
            "UPDATE book_partition_head SET epoch = 0 WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap();
    let by = super::super::super::moved_in::take_of(&moved.record, 1, "bor-1-again");
    let store = moved.targets_store();
    store.take_over(&by).expect("raised");
    store.serves(&moved.partition).expect("served");
    assert!(moved.accounts(1).contains(&moved.account));
    let tip = store.tip(&moved.partition).unwrap().expect("a head");
    assert!(tip.epoch > 0, "not raised: {tip:?}");
}

/// A partition moved with an entry, and its head in database 1 at epoch 0
/// with everything the move closed at: a written head, whatever its epoch.
fn written_at_epoch_0(tag: &str) -> MovedAcross {
    let moved = moved_across(tag, 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    assert!(moved.closed > 0, "entries moved");
    losing(&moved.urls[1])
        .execute(
            "UPDATE book_partition_head SET epoch = 0 WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap();
    moved
}

/// Its group's writer taking its seat again raises it and serves it.
/// Before, it was held as one no writer opened.
#[test]
fn a_take_raises_a_written_head_at_epoch_0() {
    let moved = written_at_epoch_0("bor_unheld_written");
    let by = super::super::super::moved_in::take_of(&moved.record, 1, "bor-1-again");
    let store = moved.targets_store();
    store.take_over(&by).expect("raised");
    store.serves(&moved.partition).expect("served");
    let tip = store.tip(&moved.partition).unwrap().expect("a head");
    assert_eq!(tip.head, moved.closed);
    assert!(tip.epoch > 0, "not raised: {tip:?}");
}

/// The sweep leaves it open. Before, it was copied over and let go.
#[test]
fn a_sweep_copies_nothing_over_a_written_head_at_epoch_0() {
    let moved = written_at_epoch_0("bor_unheld_swept");
    moved.sweep("bor-0-next");
    let tip = moved.stores[1]
        .tip(&moved.partition)
        .unwrap()
        .expect("a head");
    assert!(!tip.let_go, "copied over: {tip:?}");
    assert_eq!(tip.head, moved.closed);
}
