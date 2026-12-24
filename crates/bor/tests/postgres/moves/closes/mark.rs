//! M2 4.2 step 5: an account placed writes no entry, so a head at its last
//! move's close is opened only where it says the copy there is whole.

use super::*;
use meridian_changes::moves::points;

/// A partition back in database 1 at the close it left it at, an account
/// placed in database 0 meanwhile, and the second copy lost: what the first
/// stay left there is let go at that same close, without the account.
#[test]
fn what_an_earlier_stay_left_at_the_same_close_is_not_opened_for_a_lost_copy() {
    let moved = moved_across("bor_mark_left", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let mover = mover_over(
        moved.stores.clone(),
        moved.stores[0].groups(),
        &moved.record,
        mover_of(&moved.record),
    );
    let back = mover.run(&moved.partition, 0, &Asked::default());
    assert!(matches!(back, Ok(Ended::Moved(_))), "{back:?}");
    let placed = placed_in(moved.stores[0].as_ref(), &moved.partition, 8);
    assert_ne!(placed, moved.account);
    let again = mover.run(&moved.partition, 1, &Asked::default());
    assert!(matches!(again, Ok(Ended::Moved(_))), "{again:?}");
    let row = now(&moved.record, &moved.partition);
    assert_eq!(row.closed_sequence, Some(moved.closed), "the same close");
    let mut client = losing(&moved.urls[1]);
    client
        .execute("DELETE FROM book_account WHERE account_id = $1", &[&placed])
        .unwrap();
    client
        .execute(
            "UPDATE book_partition_head SET state = 'let-go', writer_group = 0, copy_whole = false
              WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap();
    moved.sweep("bor-0-next");
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let held = moved.accounts(1);
    assert!(held.contains(&placed), "opened without {placed}: {held:?}");
}

/// A head brought back open below its token, its let-go lost, while the
/// record is moving the partition out: nothing is admitted there.
#[test]
fn a_head_brought_back_open_admits_nothing_while_its_partition_moves() {
    let moved = moved_across("bor_mark_moving", 2);
    let (store, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let act = || super::super::super::seats::act_once(store.as_ref(), &moved.account);
    act().expect("written once raised");
    let mut record = postgres::Client::connect(&moved.record, postgres::NoTls).unwrap();
    record
        .execute(
            "UPDATE ownership_assignment SET state = 'moving', target_group = 0,
                    target_database = 0
              WHERE store = 'bor' AND item = $1",
            &[&moved.partition],
        )
        .unwrap();
    losing(&moved.urls[1])
        .execute(
            "UPDATE book_partition_head SET epoch = epoch - 1 WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap();
    let wrote = act();
    let tip = store.tip(&moved.partition).unwrap().expect("a head");
    assert_eq!(tip.head, moved.closed + 1, "admitted: {wrote:?}");
    assert!(wrote.is_err());
}

/// A move back stopped after its source let go, whose copy is not known
/// whole, is undone: its source, at its last move's close exactly, is open
/// again and served, its mark back.
#[test]
fn a_source_at_its_close_is_reopened_when_its_move_is_undone() {
    let moved = moved_across("bor_mark_undone", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let mover = mover_over(
        moved.stores.clone(),
        moved.stores[0].groups(),
        &moved.record,
        mover_of(&moved.record),
    );
    super::as_read::stopped(&mover, &moved.record, &moved.partition, 0);
    let left = moved.stores[1].tip(&moved.partition).unwrap().unwrap();
    assert!(left.let_go && !left.whole, "{left:?}");
    losing(&moved.urls[0])
        .execute(
            "UPDATE book_partition_head SET copy_whole = false WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap();
    moved.sweep("bor-0-next");
    let tip = moved.stores[1].tip(&moved.partition).unwrap().unwrap();
    assert!(!tip.let_go && tip.whole, "{tip:?}");
    assert_eq!(tip.head, moved.closed);
    assert_eq!(now(&moved.record, &moved.partition).database, Some(1));
}

/// A move left after its let-go, its source open again and written past that
/// close as the next mover goes on: neither switched nor undone on the close
/// that mover read. Before, the source was left unmarked and the record
/// changed all the same.
#[test]
fn a_move_is_neither_finished_nor_undone_from_a_source_not_at_its_close() {
    for undone in [false, true] {
        let moved = written_in_the_first(&format!("bor_mark_source_{undone}"), 2);
        let mover = mover_over(
            moved.stores.clone(),
            moved.stores[0].groups(),
            &moved.record,
            mover_of(&moved.record),
        );
        super::as_read::stopped(&mover, &moved.record, &moved.partition, 1);
        if undone {
            moved.set(1, "copy_whole = false");
        }
        let row = now(&moved.record, &moved.partition);
        assert!(row.moving_to.is_some(), "{row:?}");
        let (url, of) = (moved.urls[0].to_string(), moved.partition.clone());
        points::arm(
            "book.finish.held",
            &moved.partition,
            Arc::new(move |_: &str| -> Result<(), String> {
                losing(&url)
                    .execute(
                        "UPDATE book_partition_head SET state = 'open', sequence = sequence + 1
                          WHERE partition = $1",
                        &[&of],
                    )
                    .unwrap();
                Ok(())
            }),
        );
        moved.sweep("bor-0-next");
        points::disarm("book.finish.held", &moved.partition);
        let after = now(&moved.record, &moved.partition);
        assert_eq!(after.moving_to, row.moving_to, "undone {undone}: {after:?}");
    }
}

/// A take of the source's group while the record moves the partition out,
/// its head open again, its let-go lost: not raised, so nothing is written
/// at a close the switch may still go by. The move undone, the next write
/// raises it and is served.
#[test]
fn a_take_raises_no_head_whose_partition_the_record_moves() {
    let moved = moved_across("bor_mark_taken", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let to = |state: &str, target: &str| {
        super::back_open::in_record(
            &moved,
            &format!("state = '{state}', target_group = {target}, target_database = {target}"),
        );
    };
    to("moving", "0");
    let was = head(&moved.urls[1], &moved.partition);
    let by = super::super::super::moved_in::take_of(&moved.record, 1, "bor-1-again");
    let store = moved.targets_store();
    store.take_over(&by).expect("its other heads raised");
    assert_eq!(head(&moved.urls[1], &moved.partition), was, "raised");
    let act = || super::super::super::seats::act_once(store.as_ref(), &moved.account);
    let refused = act().expect_err("refused while it moves").to_string();
    assert!(refused.contains(&moved.partition), "{refused}");
    assert_eq!(head(&moved.urls[1], &moved.partition), was, "written");
    to("open", "NULL");
    act().expect("served once the move is undone");
}

/// A store from before the mark: a head open where its partition is written
/// or places an account is marked, so a take serves it at its close; one as
/// its database was made is not, and stays held where a close is recorded.
#[test]
fn an_upgraded_stores_heads_are_marked_where_the_partition_is_written() {
    let moved = moved_across("bor_mark_upgraded", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let empty = group_zeros(&moved.record, 1);
    let mut client = losing(&moved.urls[1]);
    client
        .batch_execute("ALTER TABLE book_partition_head DROP COLUMN copy_whole")
        .unwrap();
    client
        .batch_execute(include_str!(
            "../../../../../bor-migrations/migrations/0022_head_copy_whole.sql"
        ))
        .unwrap();
    let whole = |partition: &str| moved.stores[1].tip(partition).unwrap().unwrap().whole;
    assert!(whole(&moved.partition));
    assert!(!whole(&empty), "{empty} is as its database was made");
    let by = super::super::super::moved_in::take_of(&moved.record, 1, "bor-1-again");
    let store = moved.targets_store();
    store.take_over(&by).expect("raised");
    store.serves(&moved.partition).expect("served");
    assert!(store.serves(&empty).is_ok(), "no close recorded: not held");
}
