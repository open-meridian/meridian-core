//! A partition past a lowered count once the record's seed has run at that
//! count: the seed brings its row's epoch to its head's, and the group the
//! count places it in, which raised that head, still serves and writes it.

use super::*;

impl Lowered {
    /// The record seeded from each database, at the lowered count, as an
    /// upgrade's migrate seeds it.
    fn seeded(&self) {
        let (count, databases) = (self.members.len() as u32, self.urls.len() as u32);
        let mut record = losing(&self.record);
        for d in 0..databases {
            let store = self.members[0].database(d);
            crate::seed::seed_database(&mut record, store, count, d, databases);
        }
    }

    /// Its head's token against its row's in the record.
    fn head_against_row(&self) -> std::cmp::Ordering {
        let (row, (_, epoch, generation, _)) = (now(&self.record, &self.partition), self.head());
        (generation as i64, epoch).cmp(&(row.token.generation as i64, row.token.epoch as i64))
    }

    /// A sweep, after which `member` serves it and writes it.
    fn swept_and_written_by(&self, member: &Spread) {
        self.mover().finish_or_undo();
        for store in [mover_store(self), Arc::clone(member.database(0))] {
            if let Err(held) = store.serves(&self.partition) {
                panic!("held after a sweep: {held}");
            }
        }
        self.written_by(member);
    }
}

/// The seat taken at the lowered count, a sweep, the seed, a write and a
/// second sweep: the seed brought the row to the head's own token, which the
/// placed group's take raised it to, and it is served and written still.
#[test]
fn a_partition_past_a_lowered_count_is_served_after_the_seed_and_a_second_sweep() {
    let book = three_lowered("bor_seeded_after_take", 1, 1, 0);
    let only = &book.members[0];
    assert!(book.head_against_row().is_gt(), "raised above its row");
    book.swept_and_written_by(only);
    book.seeded();
    assert!(book.head_against_row().is_eq(), "seeded to its head's");
    book.written_by(only);
    book.swept_and_written_by(only);
    book.swept_and_written_by(only);
}

/// The same at two writer groups left of three, the placed group not the
/// mover's own.
#[test]
fn a_partition_past_a_lowered_count_is_served_after_the_seed_by_another_group() {
    let book = three_lowered("bor_seeded_two", 1, 2, 1);
    let placed = &book.members[1];
    book.swept_and_written_by(placed);
    book.seeded();
    assert!(book.head_against_row().is_eq(), "seeded to its head's");
    book.swept_and_written_by(placed);
    book.not_moved();
    book.written_by(placed);
}

/// The seed first and the take after it: raised above the seeded row.
#[test]
fn a_partition_past_a_lowered_count_is_served_where_the_seed_came_before_the_take() {
    let book = three_lowered("bor_seeded_before_take", 1, 1, 0);
    book.seeded();
    let at: Vec<&str> = book.urls.iter().map(|url| &**url).collect();
    let next = started(&at, &book.record, 0, 1);
    assert!(book.head_against_row().is_gt(), "raised above its row");
    book.swept_and_written_by(&next);
    book.swept_and_written_by(&next);
}

/// The seed run again changes nothing more: served after each sweep.
#[test]
fn a_partition_past_a_lowered_count_is_served_after_the_seed_is_repeated() {
    let book = three_lowered("bor_seeded_twice", 1, 1, 0);
    let only = &book.members[0];
    book.seeded();
    book.swept_and_written_by(only);
    let row = now(&book.record, &book.partition);
    book.seeded();
    assert_eq!(now(&book.record, &book.partition), row, "seeded again");
    book.swept_and_written_by(only);
}

/// Seeded where the group the count places it in does not raise it: its
/// head is under no token that group raised to, and it is held by name as
/// before the seed.
#[test]
fn a_partition_past_a_lowered_count_out_of_reach_is_held_after_the_seed_too() {
    let book = three_lowered("bor_seeded_apart", 2, 2, 1);
    book.seeded();
    assert!(book.head_against_row().is_le());
    book.mover().finish_or_undo();
    let held = book.members[0].database(0).serves(&book.partition);
    let words = held.expect_err("held").to_string();
    assert!(words.contains("not raised by writer group 1"), "{words}");
}
