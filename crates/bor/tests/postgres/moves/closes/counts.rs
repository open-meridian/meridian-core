//! M2 4.2 step 5 across a changed count: an open owed to a writer group
//! past a lowered count, a partition moved before the count of databases
//! was raised, and what a look that writes nothing costs.

use super::strays::source_back_open;
use super::*;
use meridian_changes::moves::points;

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
    let mover = only_mover(moved, &stores, "bor-0-lowered");
    (stores, mover)
}

/// The mover of the one writer group left, its seat taken by `holder`.
fn only_mover(moved: &MovedAcross, stores: &[Arc<PostgresStore>], holder: &str) -> Mover {
    let by = only_seat_taken(&moved.record, holder);
    mover_over(stores.to_vec(), stores[0].groups(), &moved.record, by)
}

fn only_seat_taken(record: &str, holder: &str) -> assignment::Mover {
    let seat = Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 1,
    };
    let open =
        || postgres::Client::connect(record, postgres::NoTls).map_err(|failed| failed.to_string());
    let token = meridian_changes::seat::take(&open, &seat, holder, "a test's mover");
    assignment::Mover {
        holder: holder.into(),
        seat: token.unwrap(),
    }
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

/// A move onward left `moving` as `stopped` leaves it, undone by the next
/// sweep: in the record alone, its head let go as the switch before it left
/// it, naming the group it was let go for and whole; and the sweep after
/// moves it on.
fn undone_and_moved_on(tag: &str, stopped: impl Fn(&MovedAcross, &Mover)) {
    let moved = moved_across(tag, 2);
    let (stores, mover) = lowered(&moved);
    let owed = now(&moved.record, &moved.partition);
    let was = stores[1].tip(&moved.partition).unwrap().unwrap();
    assert!(was.let_go && was.whole && was.writer_group == Some(1));
    stopped(&moved, &mover);
    let row = now(&moved.record, &moved.partition);
    assert_eq!(row.moving_to, Some((0, 0)), "{row:?}");
    let next = only_mover(&moved, &stores, "bor-0-next");
    assert!(next.finish_or_undo().is_empty());
    let left = stores[1].tip(&moved.partition).unwrap().unwrap();
    assert!(
        left.let_go,
        "opened for a group nobody writes for: {left:?}"
    );
    assert_eq!((left.writer_group, left.whole), (Some(1), true), "{left:?}");
    assert_eq!(now(&moved.record, &moved.partition), owed);
    let ended = next.finish_or_undo();
    assert!(matches!(&ended[..], [Ended::Moved(_)]), "{ended:?}");
    let row = now(&moved.record, &moved.partition);
    assert_eq!(
        (row.writer_group, row.database, row.closed_sequence),
        (0, Some(0), Some(moved.closed))
    );
    let open = stores[0].tip(&moved.partition).unwrap().unwrap();
    assert!(!open.let_go && open.head == moved.closed, "{open:?}");
}

/// Its mover stopped after the intent: the source was let go before it.
#[test]
fn a_move_onward_stopped_after_its_intent_is_undone_in_the_record_alone() {
    undone_and_moved_on("bor_onward_intent", |moved, mover| {
        points::arm(
            "book.move.intended",
            &moved.partition,
            Arc::new(|_: &str| -> Result<(), String> { Err("the mover stopped here".into()) }),
        );
        assert!(mover.finish_or_undo().is_empty());
        points::disarm("book.move.intended", &moved.partition);
    });
}

/// Its mover deposed after its own let-go, which named the group the
/// partition was to go to, and its copy lost since.
#[test]
fn a_move_onward_undone_after_its_let_go_is_let_go_for_the_group_before() {
    undone_and_moved_on("bor_onward_let_go", |moved, mover| {
        let record = moved.record.to_string();
        super::as_read::once_at("book.switch.committed", &moved.partition, move |_| {
            only_seat_taken(&record, "bor-0-stops-it");
        });
        assert!(mover.finish_or_undo().is_empty());
        points::disarm("book.switch.committed", &moved.partition);
        let source = moved.stores[1].tip(&moved.partition).unwrap().unwrap();
        assert_eq!((source.writer_group, source.whole), (Some(0), false));
        moved.set(0, "copy_whole = false");
    });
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

/// A move onward stamps its source, let go before it for a group past the
/// count, at the record's token: after its own intent, and not before it.
#[test]
fn a_move_onward_stamps_its_let_go_source_after_its_intent() {
    let moved = moved_across("bor_onward_stamp", 2);
    let (_, mover) = lowered(&moved);
    let held = {
        let (url, record) = (moved.urls[1].to_string(), moved.record.to_string());
        let of = moved.partition.clone();
        move || {
            let mut record = postgres::Client::connect(&record, postgres::NoTls).unwrap();
            let row = assignment::now(&mut record, &item(&of)).unwrap().unwrap();
            let (_, epoch, _, state) = head(&url, &of);
            assert_eq!(state, "let-go");
            (epoch as u64, row.token.epoch, row.moving_to)
        }
    };
    let (was, token, _) = held();
    assert!(was < token, "{was} at {token}");
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let acts = ["book.move.intended", "book.switch.committed"];
    for point in acts {
        let (held, seen) = (held.clone(), Arc::clone(&seen));
        super::as_read::once_at(point, &moved.partition, move |_| {
            seen.lock().unwrap().push(held());
        });
    }
    let ended = mover.finish_or_undo();
    for point in acts {
        points::disarm(point, &moved.partition);
    }
    assert!(matches!(&ended[..], [Ended::Moved(_)]), "{ended:?}");
    let to = Some((0, 0));
    assert_eq!(
        *seen.lock().unwrap(),
        [(was, token, to), (token, token, to)]
    );
}

/// Changed since the sweep looked and before the mover's own let-go: open,
/// past the close, or not whole any more. Not stamped, and not switched.
#[test]
fn a_move_onward_stamps_only_the_whole_copy_let_go_at_the_close() {
    for change in [
        "state = 'open'",
        "sequence = sequence + 1",
        "copy_whole = false",
    ] {
        let moved = moved_across("bor_onward_changed", 2);
        let (_, mover) = lowered(&moved);
        let was = head(&moved.urls[1], &moved.partition).1;
        let (url, of) = (moved.urls[1].to_string(), moved.partition.clone());
        super::as_read::once_at("book.move.intended", &moved.partition, move |_| {
            let set = format!("UPDATE book_partition_head SET {change} WHERE partition = $1");
            losing(&url).execute(&set, &[&of]).unwrap();
        });
        let ended = mover.finish_or_undo();
        points::disarm("book.move.intended", &moved.partition);
        let switched = |ended: &Ended| matches!(ended, Ended::Moved(_));
        assert!(!ended.iter().any(switched), "{change}: {ended:?}");
        assert_eq!(head(&moved.urls[1], &moved.partition).1, was, "{change}");
        let row = now(&moved.record, &moved.partition);
        assert_eq!(row.database, Some(1), "{change}: {row:?}");
    }
}

/// A partition the third of three writer groups wrote, open, the count then
/// lowered to two, both of them started: the group the count places it in
/// has raised it.
struct ThreeToTwo {
    url: Scratch,
    record: Scratch,
    partition: String,
    account: String,
    wanted: u32,
    stores: Vec<Arc<PostgresStore>>,
}

/// Writer group `group`'s member of `groups` over `url`, its seat taken and
/// the take raised.
fn started(url: &str, record: &Scratch, group: u32, groups: u32) -> Arc<PostgresStore> {
    use super::super::super::placing;
    let store = PostgresStore::connect(url, 4)
        .unwrap()
        .with_groups(Groups::new(group, groups).unwrap())
        .with_partitions(8);
    let store = Arc::new(store);
    store.pin_owners().unwrap();
    let (seated, by) = placing::seat_taken(record, group, groups);
    placing::through_record(&[Arc::clone(&store)], record, &seated);
    store.take_over(&by).expect("raised");
    store
}

/// The record's count of writer groups brought to `groups`.
fn counted(record: &str, groups: i32) {
    let mut client = losing(record);
    for group in 0..groups {
        client
            .execute(
                "SELECT ownership_seed_seat('bor', $1, $2, 1)",
                &[&groups, &group],
            )
            .unwrap();
    }
    meridian_changes::seat::pass_seed(&mut client, "bor").unwrap();
}

fn three_to_two(tag: &str) -> ThreeToTwo {
    let (url, migrated) = isolated();
    migrated.make_partitions(8).unwrap();
    let record = super::super::super::placing::book_record(tag, 3, 1);
    let partition = (0..8)
        .map(meridian_bor::store::partition_named)
        .find(|partition| meridian_changes::groups::owner(partition, 3) == 2)
        .expect("one of group 2's");
    let _first = started(&url, &record, 0, 3);
    let third = started(&url, &record, 2, 3);
    let account = placed_in(third.as_ref(), &partition, 8);
    super::super::super::seats::act_once(third.as_ref(), &account).expect("written");
    counted(&record, 2);
    let stores = (0..2).map(|group| started(&url, &record, group, 2));
    let stores: Vec<_> = stores.collect();
    let wanted = meridian_changes::groups::owner(&partition, 2);
    let (row, held) = (now(&record, &partition), head(&url, &partition));
    assert_eq!(row.writer_group, 2);
    assert!(held.1 > row.token.epoch as i64, "{held:?}: {row:?}");
    ThreeToTwo {
        url,
        record,
        partition,
        account,
        wanted,
        stores,
    }
}

impl ThreeToTwo {
    fn moved(&self) -> meridian_bor::store::Result<Ended> {
        let seat = super::super::super::placing::held_now(&self.record, 0, 2)().unwrap();
        let zero = &self.stores[0];
        mover_unraised(vec![Arc::clone(zero)], zero.groups(), &self.record, seat).run(
            &self.partition,
            self.wanted,
            &Asked::default(),
        )
    }

    /// Moved, `taken` once the source is let go and before the switch: the
    /// move is undone in its own run, the partition open again. Its row.
    fn undone_by(&self, taken: impl Fn() + Send + Sync + 'static) -> Assigned {
        let before = head(&self.url, &self.partition);
        super::as_read::once_at("book.switch.let-go", &self.partition, move |_| taken());
        let ran = self.moved();
        points::disarm("book.switch.let-go", &self.partition);
        let row = now(&self.record, &self.partition);
        assert_eq!((row.writer_group, row.moving_to), (2, None), "{ran:?}");
        let words = ran.expect_err("not switched").to_string();
        assert!(words.contains("was taken since it was let go"), "{words}");
        let after = head(&self.url, &self.partition);
        assert_eq!(after.3, "open", "{after:?}");
        assert!(after.1 >= before.1, "brought down: {before:?}, {after:?}");
        row
    }
}

/// Three writer groups lowered to two: a partition the third wrote, open,
/// is raised by the group the count places it in, and moved to that group
/// in the record.
#[test]
fn a_partition_written_by_a_group_past_a_lowered_count_is_moved_by_the_count() {
    let book = three_to_two("bor_three_to_two");
    let ran = book.moved();
    let after = now(&book.record, &book.partition);
    assert_eq!(
        (after.writer_group, after.moving_to),
        (book.wanted, None),
        "{ran:?}"
    );
}

/// The seat of the group that writes it taken again before the switch: the
/// move is undone, that group goes on writing the partition, and the next
/// move carries what it wrote.
#[test]
fn a_take_by_the_placed_group_before_the_switch_undoes_the_move() {
    let book = three_to_two("bor_three_take");
    let (record, group) = (book.record.to_string(), book.wanted);
    let took = Arc::new(std::sync::Mutex::new(None));
    let by = Arc::clone(&took);
    book.undone_by(move || {
        let taken = super::super::super::moved_in::take_of(&record, group, "bor-again");
        *by.lock().unwrap() = Some(taken);
    });
    let by = took.lock().unwrap().take().unwrap();
    let store = &book.stores[book.wanted as usize];
    store.take_over(&by).expect("raised");
    super::super::super::seats::act_once(store.as_ref(), &book.account).expect("written");
    let written = store.tip(&book.partition).unwrap().unwrap().head;
    let ran = book.moved();
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let row = now(&book.record, &book.partition);
    assert_eq!(
        (row.writer_group, row.closed_sequence),
        (book.wanted, Some(written))
    );
}

/// The count raised back, and the partition's own group started, before the
/// switch: the move is undone, and its group opens and writes it.
#[test]
fn a_count_raised_back_before_the_switch_undoes_the_move() {
    let book = three_to_two("bor_three_back");
    let record = book.record.to_string();
    book.undone_by(move || {
        counted(&record, 3);
        let seat = Seat {
            store: "bor".into(),
            writer_group: 2,
            writer_groups: 3,
        };
        let open = || {
            postgres::Client::connect(&record, postgres::NoTls).map_err(|failed| failed.to_string())
        };
        meridian_changes::seat::take(&open, &seat, "bor-2-back", "raised back").unwrap();
    });
    let third = started(&book.url, &book.record, 2, 3);
    super::super::super::seats::act_once(third.as_ref(), &book.account).expect("written");
}
