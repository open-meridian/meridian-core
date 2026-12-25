//! A range past a lowered count once the record's seed has run at that
//! count: the seed brings its row's epoch to its range's, and the group the
//! count places it in, which raised it, still serves and writes it.

use super::*;
use meridian_changes::assignment;
use meridian_changes::seat::{self, Seat};

/// The record seeded from each database at two writer groups, as an
/// upgrade's migrate seeds it.
fn seeded(made: &Lake) {
    let mut record = session(&made.record);
    let databases = made.urls.len() as u32;
    for (d, store) in made.stores(1, 2).iter().enumerate() {
        for (group, epoch) in store.seed_epochs(2).unwrap() {
            let seat = Seat {
                store: "lake".into(),
                writer_group: group,
                writer_groups: 2,
            };
            seat::seed(&mut record, &seat, epoch).unwrap();
        }
        for head in store.seed_heads(2, d as u32, databases).unwrap() {
            assignment::seed_head(&mut record, "lake", d as u32, &head).unwrap();
        }
    }
}

/// The range lowered past, the mover's own stores, the mover, and the
/// member of group 1, which the count places it in, not taken over yet.
fn lowered(tag: &str, count: usize) -> (Lake, Vec<Arc<PostgresStore>>, Mover, Spread) {
    let made = lowered_to_two(tag, count);
    let zero = made.stores(0, 2);
    let mover = made.mover_over(zero.clone(), "lake-0", 2);
    let one = member(&made, 1, 2);
    (made, zero, mover, one)
}

/// A sweep, after which the mover's store of its home serves it and `one`
/// writes it.
fn swept_and_written(made: &Lake, home: &PostgresStore, mover: &Mover, one: &Spread, key: &str) {
    assert!(mover.sweep().is_empty());
    if let Err(held) = home.item_served(&made.range) {
        panic!("held after a sweep: {held}");
    }
    write(one, made, key).expect("written on");
}

/// The seat taken at the lowered count, a sweep, the seed, a write and a
/// second sweep: the seed brought the row to the range's own token, which
/// the placed group's take raised it to, and it is served and written
/// still; and after the seed is run again.
#[test]
fn a_range_past_a_lowered_count_is_served_after_the_seed_and_a_second_sweep() {
    for count in [3, 1] {
        let (made, zero, mover, one) = lowered("lake-past-seeded", count);
        let home = &zero[2 % count];
        let by = take_items_among(&made.record, 1, "lake-1", 2);
        one.take_over(&by).unwrap();
        assert!(held(&made) > now(&made.record, &made.range).token);
        swept_and_written(&made, home, &mover, &one, "t1");
        seeded(&made);
        let row = now(&made.record, &made.range);
        assert_eq!(held(&made), row.token, "seeded to its range's");
        write(&one, &made, "t2").expect("written on");
        swept_and_written(&made, home, &mover, &one, "t3");
        seeded(&made);
        assert_eq!(now(&made.record, &made.range), row, "seeded again");
        swept_and_written(&made, home, &mover, &one, "t4");
    }
}

/// The seed first, the range not raised yet and held by name still; then
/// the take, raised above the seeded row: served and written.
#[test]
fn a_range_past_a_lowered_count_is_served_where_the_seed_came_before_the_take() {
    for count in [3, 1] {
        let (made, zero, mover, one) = lowered("lake-past-seeded-first", count);
        let home = &zero[2 % count];
        seeded(&made);
        assert!(held(&made) <= now(&made.record, &made.range).token);
        assert!(mover.sweep().is_empty());
        let words = home.item_served(&made.range).expect_err("held");
        assert!(words.contains("not raised by writer group 1"), "{words}");
        let by = take_items_among(&made.record, 1, "lake-1", 2);
        one.take_over(&by).unwrap();
        assert!(held(&made) > now(&made.record, &made.range).token);
        swept_and_written(&made, home, &mover, &one, "t1");
        swept_and_written(&made, home, &mover, &one, "t2");
    }
}
