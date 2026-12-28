//! M2 4.2 step 5, 6.2 (DL 2026-12-25, "CTO batch 1225v", 2): a lost copy is
//! made again only from the database the record names for the partition's
//! last move, never from one an earlier move left whole at the same close.

use super::*;
use meridian_changes::moves::points;

/// The partition moved from database 2 to 0 and from there to 1, database 1's
/// copy then lost: 2 is still whole at the close, as the earlier move left
/// it, and the record names 0.
fn copy_lost_after_two_moves(tag: &str) -> MovedAcross {
    let moved = moved_across(tag, 3);
    moved.also_let_go_in(2);
    moved.accounts_lost();
    moved
}

/// One sweep copies nothing, and the partition is held in database 1 with
/// these words.
fn held(moved: &MovedAcross) -> String {
    let before = moved.heads();
    moved.sweep("bor-0-next");
    assert_eq!(moved.heads(), before, "copied, from a database not named");
    let words = moved.stores[1].serves(&moved.partition);
    words.expect_err("held unserved")
}

/// The record's read of the last switch made `body`.
fn last_switch_reads(moved: &MovedAcross, body: &str) {
    losing(&moved.record)
        .batch_execute(&format!(
            "ALTER FUNCTION ownership_item_last_switch(text, text) RENAME TO as_it_was;
             CREATE FUNCTION ownership_item_last_switch(store text, item text)
                RETURNS TABLE (was text, became text) LANGUAGE sql AS $$ {body} $$;"
        ))
        .unwrap();
}

/// The named source whole: copied from it. Before, two databases were whole
/// and which was the source was not known, so it was held.
#[test]
fn a_lost_copy_is_made_again_from_the_source_the_record_names() {
    copy_lost_after_two_moves("bor_source_named").served_again();
}

/// The named source has lost its end, or let its accounts go: held by name
/// with the way out. Before, it was copied from database 2.
#[test]
fn a_lost_copy_is_never_made_again_from_what_an_earlier_move_left() {
    for lost_its_end in [true, false] {
        let moved = copy_lost_after_two_moves("bor_source_earlier");
        if lost_its_end {
            super::lower::end_lost(&moved.urls[0], &moved.partition);
        } else {
            moved.stores[0]
                .forget_partition(&moved.partition, None, &|_| Ok(Some(&*moved.stores[1])))
                .unwrap();
        }
        let words = held(&moved);
        for said in [
            "its last move came from book database 0",
            "Next: restore book database 0 or book database 1",
        ] {
            assert!(words.contains(said), "{said} not said: {words}");
        }
    }
}

/// The record does not say in time which the source is: nothing is copied
/// until it does. Before, it was not asked.
#[test]
fn a_lost_copy_waits_for_a_record_that_does_not_say_its_source() {
    let moved = moved_across("bor_source_unsaid", 3);
    moved.accounts_lost();
    last_switch_reads(
        &moved,
        "SELECT w.was, w.became FROM pg_sleep(20), as_it_was($1, $2) w",
    );
    let words = held(&moved);
    assert!(words.contains("does not answer"), "{words}");
    losing(&moved.record)
        .batch_execute(
            "DROP FUNCTION ownership_item_last_switch(text, text);
             ALTER FUNCTION as_it_was(text, text) RENAME TO ownership_item_last_switch;",
        )
        .unwrap();
    moved.served_again();
}

/// The named source is silent, and database 2 whole: nothing is copied
/// until the source answers.
#[test]
fn a_lost_copy_waits_for_a_source_that_does_not_answer() {
    let moved = copy_lost_after_two_moves("bor_source_silent");
    let silent = Arc::new(std::sync::Mutex::new(None));
    let (url, kept) = (moved.urls[0].to_string(), Arc::clone(&silent));
    points::arm(
        "book.again.asked",
        &moved.partition,
        Arc::new(move |_: &str| -> Result<(), String> {
            let mut client = losing(&url);
            client
                .batch_execute("BEGIN; LOCK TABLE book_partition_head IN ACCESS EXCLUSIVE MODE")
                .unwrap();
            *kept.lock().unwrap() = Some(client);
            Ok(())
        }),
    );
    moved.sweep("bor-0-next");
    points::disarm("book.again.asked", &moved.partition);
    drop(silent.lock().unwrap().take().expect("the sweep asked"));
    assert!(!moved.accounts(1).contains(&moved.account), "copied");
    let words = moved.stores[1].serves(&moved.partition);
    let words = words.expect_err("held unserved");
    assert!(words.contains("book database 0 did not answer"), "{words}");
    moved.served_again();
}

/// The record names no switch of it, or can't be asked for one yet: as
/// before, copied from the one database that is whole, and held where two
/// are.
#[test]
fn a_lost_copy_whose_source_no_switch_names_is_made_from_the_one_whole() {
    for asked in [true, false] {
        for two in [false, true] {
            let moved = moved_across("bor_source_none", 3);
            moved.accounts_lost();
            last_switch_reads(&moved, "SELECT ''::text, ''::text WHERE false");
            if !asked {
                losing(&moved.record)
                    .batch_execute("DROP FUNCTION ownership_item_last_switch(text, text)")
                    .unwrap();
            }
            if two {
                moved.also_let_go_in(2);
                let words = held(&moved);
                assert!(words.contains("which is its source is not"), "{words}");
            } else {
                moved.served_again();
            }
        }
    }
}
