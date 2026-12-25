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

/// Its head's sequence and epoch in database 0.
fn recorded(book: &Lowered) -> (i64, i64) {
    let read = "SELECT sequence, epoch FROM book_partition_head WHERE partition = $1";
    let row = losing(&book.urls[0]).query_one(read, &[&book.partition]);
    let row = row.unwrap();
    (row.get(0), row.get(1))
}

/// Raised by an earlier writer of the placed group and seeded, a new writer
/// of that group holding its seat, its take not raised: the database did
/// not answer its raise. The head stands at its row's token and at what the
/// group last raised to, so the sweep leaves it, as it does the same head
/// not seeded. The new writer's acts are refused until its raise, nothing
/// recorded under the old token, and taken after it, under its own.
#[test]
fn a_partition_past_a_lowered_count_seeded_waits_for_a_new_writers_raise() {
    let book = three_lowered("bor_seeded_new_writer", 1, 2, 1);
    book.swept_and_written_by(&book.members[1]);
    book.seeded();
    assert!(book.head_against_row().is_eq(), "seeded to its head's");
    let mine = Groups::new(1, 2).unwrap();
    let joined = if book.urls[0].contains('?') { "&" } else { "?" };
    let bounded = format!(
        "{}{joined}options=-c%20statement_timeout%3D1000",
        &*book.urls[0]
    );
    let store = PostgresStore::connect(&bounded, 4).unwrap();
    let store = store.with_groups(mine).with_partitions(8);
    store.pin_owners().unwrap();
    let stores = vec![Arc::new(store)];
    let (seated, by) = crate::placing::seat_taken(&book.record, 1, 2);
    crate::placing::through_record(&stores, &book.record, &seated);
    let next = Spread::new(stores, mine);
    let was = recorded(&book);
    let taken = by.token.expect("a token").epoch as i64;
    assert!(taken > was.1, "{taken}");
    book.mover().finish_or_undo();
    if let Err(held) = mover_store(&book).serves(&book.partition) {
        panic!("held by the sweep: {held}");
    }
    let mut silent = losing(&book.urls[0]);
    let lock = "BEGIN; LOCK TABLE book_partition_head IN ACCESS EXCLUSIVE MODE";
    silent.batch_execute(lock).unwrap();
    next.take_over(&by).expect_err("its raise not answered");
    crate::seats::act_once(&next, &book.account).expect_err("refused before its raise");
    silent.batch_execute("ROLLBACK").unwrap();
    let refused = crate::seats::act_once(&next, &book.account);
    let words = refused.expect_err("refused, answered").to_string();
    assert!(words.contains("is not raised"), "{words}");
    assert_eq!(recorded(&book), was, "recorded before its raise");
    next.take_over(&by).expect("raised");
    crate::seats::act_once(&next, &book.account).expect("written after its raise");
    let (sequence, epoch) = recorded(&book);
    assert!(sequence > was.0, "{sequence}");
    assert_eq!(epoch, taken, "under its own token");
    assert!(book.head_against_row().is_gt(), "raised above its row");
    book.swept_and_written_by(&next);
}

/// A read of every account, refused while the partition's head is above the
/// token the record holds for it, is answered at the lowered count once the
/// seed has brought its row to its head's.
#[test]
fn a_read_of_every_account_past_a_lowered_count_is_answered_after_the_seed() {
    let book = three_lowered("bor_seeded_every", 2, 2, 1);
    let (_, by) = super::super::super::super::placing::seat_taken(&book.record, 1, 2);
    // In both databases: a partition of its group left below the token its
    // take was given is refused for that, seeded or not.
    for store in stores_of(&book.members[1], 2) {
        store.take_over(&by).expect("raised");
    }
    book.written_by(&book.members[1]);
    assert!(book.head_against_row().is_gt(), "raised above its row");
    for member in &book.members {
        PostgresStore::read_owners_from(&stores_of(member, 2)).unwrap();
        let refused = member.accounts().expect_err("read above its token");
        let ends = "an upgrade's migrate seeds the record at this count";
        assert!(refused.to_string().contains(ends), "{refused}");
    }
    book.seeded();
    assert!(book.head_against_row().is_eq(), "seeded to its head's");
    for member in &book.members {
        assert_eq!(member.accounts().unwrap(), vec![book.account.clone()]);
    }
}
