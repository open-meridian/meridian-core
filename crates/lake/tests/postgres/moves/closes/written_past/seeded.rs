//! A range past a lowered count once the record's seed has run at that
//! count: the seed brings its row's epoch to its range's, and the group the
//! count places it in, which raised it, still serves and writes it.

use super::*;
use meridian_changes::assignment;
use meridian_changes::seat::{self, Seat};

/// The record seeded from each database at two writer groups, as an
/// upgrade's migrate seeds it.
fn seeded(made: &Lake) {
    seeded_at(made, 2)
}

/// [`seeded`], at `groups` writer groups.
fn seeded_at(made: &Lake, groups: u32) {
    let mut record = session(&made.record);
    let databases = made.urls.len() as u32;
    for (d, store) in made.stores(1, groups).iter().enumerate() {
        for (group, epoch) in store.seed_epochs(groups).unwrap() {
            let seat = Seat {
                store: "lake".into(),
                writer_group: group,
                writer_groups: groups,
            };
            seat::seed(&mut record, &seat, epoch).unwrap();
        }
        for head in store.seed_heads(groups, d as u32, databases).unwrap() {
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

/// A range of group 3's four, open in its home, the second of two
/// databases, after one write, the count then lowered to three: that places
/// it in group 0, whose own row there is not the control head, which group
/// 1, leading that database, raises.
fn lowered_into_group_0(tag: &str) -> Lake {
    let range = (0..)
        .map(|n| unique(&format!("coinbase-1:{tag}{n}")))
        .find(|range| [4, 3].map(|groups| placed(range, groups)) == [3, 0])
        .unwrap();
    let record = record_of(&tag.replace('-', "_"), &range, 4, (3, 1));
    let made = Lake {
        urls: databases(2),
        range,
        record,
        stream: NO_STREAM,
    };
    let first: Vec<_> = (0..4).map(|group| member(&made, group, 4)).collect();
    for member in &first {
        member.adopt().unwrap();
    }
    let rows = vec![trade(&made.range, "t0", "BTC-USD", 10)];
    first[3].record(&made.range, rows, 1_000).unwrap();
    made.stores(3, 4)[1].pin_owners().unwrap();
    let by = take_items_among(&made.record, 3, "lake-3", 4);
    first[3].take_over(&by).unwrap();
    counted(&made.record, 3);
    made
}

/// The token its row is held at in its home, the second database, read
/// without its group: group 0's rows name none.
fn held_there(made: &Lake) -> meridian_changes::token::Token {
    let read = "SELECT generation, epoch FROM lake_partition WHERE dataset = $1";
    let row = session(&made.urls[1])
        .query_one(read, &[&made.range])
        .unwrap();
    meridian_changes::captured::stored(row.get(0), row.get(1))
}

/// The same in a database past the first, the count placing the range in
/// group 0: what group 0 last raised to there is its own row's token, not
/// the control head's, which the group leading that database raises.
#[test]
fn a_range_past_a_lowered_count_placed_in_group_0_is_served_after_the_seed_in_a_database_past_the_first(
) {
    let made = lowered_into_group_0("lake-past-seeded-zero");
    let leads = member(&made, 1, 3);
    let by = take_items_among(&made.record, 1, "lake-1", 3);
    leads.take_over(&by).unwrap();
    let zero = made.stores(0, 3);
    let writer = Spread::new(zero.clone(), zero[0].groups());
    let by = take_items_among(&made.record, 0, "lake-0", 3);
    writer.take_over(&by).unwrap();
    assert!(held_there(&made) > now(&made.record, &made.range).token);
    let mover = made.mover_over(zero.clone(), "lake-0", 3);
    swept_and_written(&made, &zero[1], &mover, &writer, "t1");
    seeded_at(&made, 3);
    assert_eq!(held_there(&made), now(&made.record, &made.range).token);
    swept_and_written(&made, &zero[1], &mover, &writer, "t2");
    swept_and_written(&made, &zero[1], &mover, &writer, "t3");
}

/// Held by name before the take, then raised above its row: that is told
/// by the two tokens alone, so the sweep ends its hold where the placed
/// group's own row cannot be read.
#[test]
fn a_range_raised_above_its_row_is_served_where_its_groups_row_is_not_read() {
    let (made, zero, mover, one) = lowered("lake-past-unread", 3);
    let home = &zero[2];
    assert!(mover.sweep().is_empty());
    home.item_served(&made.range).expect_err("held");
    let by = take_items_among(&made.record, 1, "lake-1", 2);
    one.take_over(&by).unwrap();
    assert!(held(&made) > now(&made.record, &made.range).token);
    let renamed = |from: &str, to: &str| {
        let rename = format!("ALTER TABLE {from} RENAME TO {to}");
        session(&made.urls[2]).batch_execute(&rename).unwrap();
    };
    renamed("lake_writer_group", "lake_writer_group_away");
    let swept = mover.sweep();
    let served = home.item_served(&made.range);
    renamed("lake_writer_group_away", "lake_writer_group");
    assert!(swept.is_empty(), "{swept:?}");
    if let Err(held) = served {
        panic!("held after a sweep: {held}");
    }
    write(&one, &made, "t1").expect("written on");
}

/// Raised by an earlier writer of the placed group and seeded, a new writer
/// of that group holding its seat, its take not raised: its range's
/// database did not answer its raise. The range stands at its row's token
/// and at what the group last raised to, so the sweep leaves it, as it does
/// the same range not seeded. The new writer's write to it is refused until its raise,
/// nothing recorded under the old token, and taken after it under its own;
/// a new dataset of its group's there is taken, raising first, under its
/// own token too.
#[test]
fn a_range_past_a_lowered_count_seeded_waits_for_a_new_writers_raise() {
    let (made, zero, mover, one) = lowered("lake-past-seeded-next", 3);
    let home = &zero[2];
    let by = take_items_among(&made.record, 1, "lake-1", 2);
    one.take_over(&by).unwrap();
    swept_and_written(&made, home, &mover, &one, "t1");
    seeded(&made);
    let (was, rows) = (held(&made), made.rows());
    assert_eq!(was, now(&made.record, &made.range).token, "seeded");
    let bounded = |(d, url): (usize, &Scratch)| {
        let joined = if url.contains('?') { "&" } else { "?" };
        let url = format!("{}{joined}options=-c%20statement_timeout%3D1000", &**url);
        let store = PostgresStore::connect(&url, 4).unwrap();
        let store = store.with_groups(Groups::new(1, 2).unwrap());
        let store = store.with_databases(3).in_database(d as u32);
        meridian_lake::Store::in_stream(&store, made.stream);
        store.read_owners().unwrap();
        Arc::new(store)
    };
    let stores: Vec<_> = made.urls.iter().enumerate().map(bounded).collect();
    let next = Spread::new(stores.clone(), stores[0].groups());
    let by = take_items_among(&made.record, 1, "lake-1", 2);
    assert!(by.token.expect("a token") > was);
    let mut silent = session(&made.urls[2]);
    let lock = "BEGIN; LOCK TABLE lake_partition IN ACCESS EXCLUSIVE MODE";
    silent.batch_execute(lock).unwrap();
    next.take_over(&by)
        .expect("taken, its range's database silent");
    silent.batch_execute("ROLLBACK").unwrap();
    assert_eq!(held(&made), was, "not raised");
    assert!(mover.sweep().is_empty());
    if let Err(held) = home.item_served(&made.range) {
        panic!("held by the sweep: {held}");
    }
    let refused = write(&next, &made, "t2").expect_err("refused before its raise");
    assert!(
        refused.to_string().contains("until it is raised again"),
        "{refused}"
    );
    assert_eq!((held(&made), made.rows()), (was, rows), "recorded");
    // A new dataset of its group's there is its raise: under its own token.
    let fresh = (0..).map(|n| format!("{}-new{n}", made.range));
    let fresh = fresh.into_iter().find(|new| placed(new, 2) == 1).unwrap();
    let new = vec![trade(&fresh, "n1", "BTC-USD", 12)];
    stores[2].record(&fresh, new, 3_000).expect("a new dataset");
    let read = "SELECT generation, epoch FROM lake_partition WHERE dataset = $1";
    let row = session(&made.urls[2]).query_one(read, &[&fresh]).unwrap();
    let under = meridian_changes::captured::stored(row.get(0), row.get(1));
    assert_eq!(Some(under), by.token, "the new dataset's token");
    next.take_over(&by).expect("raised");
    write(&next, &made, "t2").expect("written after its raise");
    assert_eq!(held(&made), by.token.unwrap(), "under its own token");
    swept_and_written(&made, home, &mover, &next, "t3");
}
