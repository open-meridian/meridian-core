//! M2 4.2 step 5: a partition's writer opens the copy its last move made,
//! and nothing else: a head let go, marked whole, exactly at the close the
//! record keeps. Any other head let go is the mover's to open, once it has
//! read what the other databases hold; and what the mover holds as a
//! mismatch, no write opens.

use super::back_open::{beside, in_record};
use super::*;

impl MovedAcross {
    /// Group 0's next member's stores, its take raised in each database.
    fn next_member(&self) -> Vec<Arc<PostgresStore>> {
        let by = super::super::moved_in::take_of(&self.record, 0, "bor-0-member");
        let urls: Vec<&str> = self.urls.iter().map(|url| &**url).collect();
        let stores = super::super::moved_in::members_stores(&urls, &self.record, 0);
        meridian_bor::spread::Spread::new(stores.clone(), stores[0].groups())
            .take_over(&by)
            .expect("its take raised");
        stores
    }

    /// A write by `store` is refused, naming the partition, and changes no
    /// head.
    fn write_refused(&self, store: &PostgresStore) -> String {
        let before = self.heads();
        let written = super::super::seats::act_once(store, &self.account);
        assert_eq!(self.heads(), before, "opened by a write: {written:?}");
        let refused = written.expect_err("refused").to_string();
        assert!(refused.contains(&self.partition), "{refused}");
        refused
    }
}

/// The record lost the switch, and the target was written to: the row is
/// open where the source let go, with the close of the move before, or none.
fn switch_lost(tag: &str, closed: &str) {
    let moved = moved_across(tag, 3);
    moved.set(1, "state = 'open', generation = 1, sequence = sequence + 1");
    in_record(
        &moved,
        &format!("writer_group = 0, database = 0, closed_sequence = {closed}"),
    );
    moved.write_refused(&moved.next_member()[0]);
    let before = moved.heads();
    moved.sweep("bor-0-next");
    assert_eq!(moved.heads(), before, "a head changed");
    assert!(moved.stores[0].serves(&moved.partition).is_err(), "held");
    moved.write_refused(&moved.next_member()[0]);
}

#[test]
fn a_write_opens_no_head_let_go_whose_row_keeps_no_close() {
    switch_lost("bor_writer_no_close", "NULL");
}

#[test]
fn a_write_opens_no_head_let_go_past_its_rows_close() {
    switch_lost("bor_writer_older_close", "closed_sequence - 1");
}

/// 4.2, Abort: its mover died before the reopen. The next write is refused,
/// to be asked again; the next sweep reopens it; the write after is served.
#[test]
fn an_abort_not_reopened_waits_for_the_sweep_and_is_then_served() {
    let moved = written_in_the_first("bor_writer_abort", 2);
    moved.set(0, "state = 'let-go', copy_whole = true");
    moved.write_refused(&moved.next_member()[0]);
    moved.sweep("bor-0-next");
    assert_eq!(head(&moved.urls[0], &moved.partition).3, "open");
    let store = &moved.next_member()[0];
    super::super::seats::act_once(store.as_ref(), &moved.account).expect("served");
}

/// The mover's own group's partition, its copy whole at the close and its
/// source back open, a third database past the close: what the sweep holds,
/// its own writer opens neither by a write nor as asked to.
#[test]
fn what_the_sweep_holds_as_a_mismatch_its_writer_does_not_open() {
    let moved = beside(moved_across("bor_writer_mismatch", 3));
    in_record(&moved, "writer_group = 0");
    moved.set(1, "writer_group = 0");
    moved.also_let_go_in(2);
    moved.set(2, "sequence = sequence + 1");
    moved.sweep("bor-0-next");
    let before = moved.heads();
    let opened = moved.stores[1].open_from_record(&moved.partition);
    assert_eq!(moved.heads(), before, "opened as asked: {opened:?}");
    assert!(opened.is_err(), "{opened:?}");
    let refused = moved.write_refused(&moved.stores[1]);
    assert!(refused.contains("until it is reconciled"), "{refused}");
    // Settled by hand, the next sweep opens it.
    moved.set(2, "sequence = sequence - 1");
    moved.sweep("bor-0-next");
    assert_eq!(head(&moved.urls[1], &moved.partition).3, "open");
    super::super::seats::act_once(moved.stores[1].as_ref(), &moved.account).expect("served");
}

/// A move by hand of a partition whose last move is still owed goes through
/// what the sweep does of it, and is refused where that holds it.
#[test]
fn a_move_by_hand_of_a_partition_held_is_refused_and_changes_nothing() {
    let moved = beside(moved_across("bor_writer_by_hand", 3));
    moved.also_let_go_in(2);
    moved.set(2, "sequence = sequence + 1");
    let (before, row) = (moved.heads(), now(&moved.record, &moved.partition));
    for target in [0, 1] {
        let ran = mover_by(&moved, "bor-0").run(&moved.partition, target, &Asked::default());
        assert_eq!(moved.heads(), before, "to {target}: {ran:?}");
        assert_eq!(
            now(&moved.record, &moved.partition).moving_to,
            row.moving_to
        );
        let refused = ran.expect_err("refused").to_string();
        assert!(refused.contains("until it is reconciled"), "{refused}");
    }
}
