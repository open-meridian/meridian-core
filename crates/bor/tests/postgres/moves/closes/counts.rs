//! M2 4.2 step 5 across a changed count: an open owed to a writer group
//! past a lowered count, a partition moved before the count of databases
//! was raised, and what a look that writes nothing costs.

use super::strays::source_back_open;
use super::*;

/// A mover of a book lowered to one writer group, over the databases of
/// `moved`, the record's count brought to that as an upgrade's seed does.
fn lowered(moved: &MovedAcross) -> (Vec<Arc<PostgresStore>>, Mover) {
    let mut client = losing(&moved.record);
    client
        .execute("SELECT ownership_seed_seat('bor', 1, 0, 1)", &[])
        .unwrap();
    meridian_changes::seat::pass_seed(&mut client, "bor").unwrap();
    let store = |url: &Scratch| {
        Arc::new(
            PostgresStore::connect(url, 4)
                .unwrap()
                .with_groups(Groups::new(0, 1).unwrap())
                .with_partitions(8),
        )
    };
    let stores: Vec<_> = moved.urls.iter().map(store).collect();
    for store in &stores {
        store.link_databases(&stores);
    }
    let seat = Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 1,
    };
    let open = opener(&moved.record);
    let token = meridian_changes::seat::take(&*open, &seat, "bor-0-lowered", "a test's mover");
    let by = assignment::Mover {
        holder: "bor-0-lowered".into(),
        seat: token.unwrap(),
    };
    let mover = mover_over(stores.clone(), stores[0].groups(), &moved.record, by);
    (stores, mover)
}

/// The count lowered past the group its open is owed to: moved on from its
/// copy there, whole at the close, to the group the count places it in,
/// under a new token, the record written first.
#[test]
fn an_open_owed_past_a_lowered_count_is_moved_on_from_its_copy() {
    let moved = moved_across("bor_lowered", 2);
    let owed = now(&moved.record, &moved.partition);
    assert_eq!((owed.writer_group, owed.database), (1, Some(1)));
    let (stores, mover) = lowered(&moved);
    let ended = mover.finish_or_undo();
    let row = now(&moved.record, &moved.partition);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (0, Some(0), None),
        "{ended:?}"
    );
    assert!(row.token > owed.token, "a new token: {row:?}");
    assert_eq!(row.closed_sequence, owed.closed_sequence);
    let copy = stores[0].tip(&moved.partition).unwrap().unwrap();
    assert_eq!(copy.head, moved.closed);
    assert_eq!(copy.writer_group, Some(0));
    assert!(matches!(&ended[..], [Ended::Moved(_)]), "{ended:?}");
}

/// Its copy there short of the close, or another database past it: held,
/// nothing written, and the first says what ends it.
#[test]
fn an_open_owed_past_a_lowered_count_is_held_where_its_copy_is_not_the_last_of_it() {
    for (d, change, why) in [
        (
            1,
            "copy_whole = false",
            "raise the count of writer groups to 2 again",
        ),
        (0, "sequence = sequence + 1", "holds it through"),
    ] {
        let moved = moved_across("bor_lowered_held", 2);
        moved.set(d, change);
        let (stores, mover) = lowered(&moved);
        let (heads, row) = (moved.heads(), now(&moved.record, &moved.partition));
        assert!(mover.finish_or_undo().is_empty());
        assert_eq!(moved.heads(), heads, "a head changed");
        assert_eq!(now(&moved.record, &moved.partition), row, "the record");
        let words = stores[1].serves(&moved.partition).expect_err("held");
        assert!(words.to_string().contains(why), "{words}");
    }
}

/// Its let-go there alone lost, its head open at the close under the token
/// before: held until the group is back, and not opened for nobody.
#[test]
fn an_open_owed_past_a_lowered_count_is_held_where_its_let_go_was_lost() {
    let moved = moved_across("bor_lowered_open", 2);
    moved.set(1, "state = 'open', writer_group = 0, copy_whole = true");
    let (stores, mover) = lowered(&moved);
    let heads = moved.heads();
    assert!(mover.finish_or_undo().is_empty());
    assert_eq!(moved.heads(), heads, "a head changed");
    let words = stores[1].serves(&moved.partition).expect_err("held");
    assert!(
        words.to_string().contains("its let-go there was lost"),
        "{words}"
    );
}

/// A partition the record names in database 1, written on there, its group's
/// home a third database since the count was raised; and what its first
/// move left in database 0 names that group too. Moved home from where the
/// record names it, with every entry; never from what was left.
#[test]
fn a_partition_moved_before_a_raise_is_moved_from_where_the_record_names_it() {
    let (moved, one) = source_back_open("bor_raised");
    super::super::super::seats::act_once(one.as_ref(), &moved.account).expect("written there");
    let written = one.tip(&moved.partition).unwrap().unwrap().head;
    assert!(written > moved.closed);
    moved.set(0, "state = 'let-go', writer_group = 1");
    // Group 1's home database 2 of a list in this order.
    let order = [0, 2, 1].map(|d| Arc::clone(&moved.stores[d]));
    let set = "UPDATE ownership_assignment SET database = 2 WHERE store = 'bor' AND item = $1";
    let changed = losing(&moved.record).execute(set, &[&moved.partition]);
    assert_eq!(changed.unwrap(), 1);
    moved.set(2, "writer_group = 1");
    // Its group's writer has taken over in its new home.
    let home = Arc::new(
        PostgresStore::connect(&moved.urls[2], 4)
            .unwrap()
            .with_groups(Groups::new(1, 2).unwrap())
            .with_partitions(8),
    );
    Store::adopt(home.as_ref()).unwrap();
    let mover = mover_over(
        order.to_vec(),
        moved.stores[0].groups(),
        &moved.record,
        taken_by(&moved.record, "bor-0-raised"),
    );
    let bus = Bus::single(
        "bor-raised",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    );
    let ended = meridian_bor::partition_moves::rebalance(&bus, moved.stores[0].as_ref(), &mover);
    let row = now(&moved.record, &moved.partition);
    assert_eq!(
        (row.database, row.closed_sequence),
        (Some(1), Some(written)),
        "{ended:?}"
    );
    let home = moved.stores[2].tip(&moved.partition).unwrap().unwrap();
    assert_eq!((home.head, home.held), (written, written));
}

/// How the last transaction to lock the partition's head in database `d`
/// ended.
fn last_look(moved: &MovedAcross, d: usize) -> String {
    losing(&moved.urls[d])
        .query_one(
            "SELECT pg_xact_status(xmax::text::xid8) FROM book_partition_head
              WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap()
        .get(0)
}

/// A look at a head that writes nothing is rolled back, so its end waits for
/// no standby: at an open owed to another process, and at a stray held.
#[test]
fn a_look_that_writes_nothing_is_rolled_back() {
    let moved = moved_across("bor_look_undone", 3);
    moved.sweep("bor-0-next");
    assert_eq!(last_look(&moved, 1), "aborted");
    let (stray, _) = source_back_open("bor_look_stray");
    stray.set(0, "sequence = sequence + 1");
    stray.sweep("bor-0-next");
    assert_eq!(last_look(&stray, 0), "aborted");
}
