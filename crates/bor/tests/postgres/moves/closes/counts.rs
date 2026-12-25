//! M2 4.2 step 5 across a changed count: an open owed to a writer group
//! past a lowered count, a partition moved before the count of databases
//! was raised, and what a look that writes nothing costs.

use super::strays::source_back_open;
use super::*;
use meridian_bor::spread::Spread;
use meridian_changes::moves::points;

#[path = "counts/seeded.rs"]
mod seeded;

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

/// A partition the record names in database 1, written on there, its group's
/// home a third database since the count was raised; and what its first
/// move left in database 0 names that group too. Moved home from where the
/// record names it, with every entry; never from what was left.
#[test]
fn a_partition_moved_before_a_raise_is_moved_from_where_the_record_names_it() {
    raised_and_moved_home("bor_raised", |_| None);
}

/// The same with a database whose heads are not read, which holds nothing
/// of the partition: the sweep moves it all the same. Before, it was passed
/// over until that database answered.
#[test]
fn the_sweep_moves_a_partition_beside_a_database_it_does_not_touch() {
    raised_and_moved_home("bor_raised_beside", |stores| {
        let (url, migrated) = isolated();
        migrated.make_partitions(8).unwrap();
        losing(&url)
            .batch_execute("ALTER TABLE book_partition_head RENAME TO heads_away")
            .unwrap();
        stores.insert(2, migrated);
        Some(url)
    });
}

/// `beside` adds a database to the mover's, and answers its address, kept
/// until the test ends.
fn raised_and_moved_home(
    tag: &str,
    beside: impl Fn(&mut Vec<Arc<PostgresStore>>) -> Option<Scratch>,
) {
    let (moved, one) = source_back_open(tag);
    super::super::super::seats::act_once(one.as_ref(), &moved.account).expect("written there");
    let written = one.tip(&moved.partition).unwrap().unwrap().head;
    assert!(written > moved.closed);
    moved.set(0, "state = 'let-go', writer_group = 1");
    // Group 1's home database 2 of a list in this order.
    let mut order = [0, 2, 1].map(|d| Arc::clone(&moved.stores[d])).to_vec();
    let _kept = beside(&mut order);
    let set = "UPDATE ownership_assignment SET database = $2 WHERE store = 'bor' AND item = $1";
    let last = order.len() as i32 - 1;
    let changed = losing(&moved.record).execute(set, &[&moved.partition, &last]);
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
        order,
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

/// Writer group `group`'s member of `groups` over `urls`, its seat taken and
/// the take raised.
fn started(urls: &[&str], record: &Scratch, group: u32, groups: u32) -> Arc<Spread> {
    use super::super::super::placing;
    let mine = Groups::new(group, groups).unwrap();
    let store = |url: &&str| {
        let store = PostgresStore::connect(url, 4)
            .unwrap()
            .with_groups(mine)
            .with_partitions(8);
        store.pin_owners().unwrap();
        Arc::new(store)
    };
    let stores: Vec<_> = urls.iter().map(store).collect();
    let (seated, by) = placing::seat_taken(record, group, groups);
    placing::through_record(&stores, record, &seated);
    PostgresStore::read_owners_from(&stores).unwrap();
    let member = Arc::new(Spread::new(stores, mine));
    member.take_over(&by).expect("raised");
    member
}

/// A member's stores, one for each of `databases`.
fn stores_of(member: &Spread, databases: usize) -> Vec<Arc<PostgresStore>> {
    let store = |d| Arc::clone(member.database(d as u32));
    (0..databases).map(store).collect()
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

/// A partition the third of three writer groups wrote, open, in a book of
/// `urls.len()` databases, the count then lowered to `groups`, each started.
struct Lowered {
    urls: Vec<Scratch>,
    record: Scratch,
    partition: String,
    account: String,
    members: Vec<Arc<Spread>>,
}

fn three_lowered(tag: &str, databases: u32, groups: u32, placed: u32) -> Lowered {
    use meridian_changes::groups::owner;
    let database = |_| {
        let (url, migrated) = isolated();
        migrated.make_partitions(8).unwrap();
        url
    };
    let urls: Vec<Scratch> = (0..databases).map(database).collect();
    let at: Vec<&str> = urls.iter().map(|url| &**url).collect();
    let record = super::super::super::placing::book_record(tag, 3, databases);
    let partition = (0..8)
        .map(meridian_bor::store::partition_named)
        .find(|partition| owner(partition, 3) == 2 && owner(partition, groups) == placed)
        .expect("one of group 2's");
    let _first = started(&at, &record, 0, 3);
    let third = started(&at, &record, 2, 3);
    let account = placed_in(third.as_ref(), &partition, 8);
    super::super::super::seats::act_once(third.as_ref(), &account).expect("written");
    counted(&record, groups as i32);
    let members = (0..groups).map(|group| started(&at, &record, group, groups));
    let members: Vec<_> = members.collect();
    assert_eq!(now(&record, &partition).writer_group, 2);
    Lowered {
        urls,
        record,
        partition,
        account,
        members,
    }
}

impl Lowered {
    fn mover(&self) -> Mover {
        let count = self.members.len() as u32;
        let seat = super::super::super::placing::held_now(&self.record, 0, count)().unwrap();
        let zero = stores_of(&self.members[0], self.urls.len());
        let groups = zero[0].groups();
        mover_unraised(zero, groups, &self.record, seat)
    }

    /// Where its head is in database 0, which its group wrote it in.
    fn head(&self) -> (i32, i64, i32, String) {
        head(&self.urls[0], &self.partition)
    }

    fn written_by(&self, member: &Spread) {
        super::super::super::seats::act_once(member, &self.account).expect("written");
    }

    /// No move of it begins, by the sweep, by the count or by hand: each
    /// says or leaves what it stands on. The record and the head unchanged.
    fn not_moved(&self) {
        let (row, was) = (now(&self.record, &self.partition), self.head());
        assert_eq!(was.3, "open", "{was:?}");
        let mover = self.mover();
        let bus = Bus::single(
            "bor-lowered",
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::SystemClock),
        );
        let ours = |ended: &Ended| format!("{ended:?}").contains(&format!("{:?}", self.partition));
        let ended =
            meridian_bor::partition_moves::rebalance(&bus, mover_store(self).as_ref(), &mover);
        assert!(!ended.iter().any(ours), "{ended:?}");
        for target in 0..self.members.len() as u32 {
            let ran = mover.run(&self.partition, target, &Asked::default());
            let words = ran.expect_err("not moved").to_string();
            assert!(words.contains("writer groups to 3 again"), "{words}");
            assert!(!words.contains("  "), "{words}");
        }
        assert_eq!(now(&self.record, &self.partition), row, "an intent");
        assert_eq!(self.head(), was);
    }
}

fn mover_store(book: &Lowered) -> Arc<PostgresStore> {
    Arc::clone(book.members[0].database(0))
}

/// Three writer groups lowered to two: a partition the third wrote, open, is
/// raised and written by the group the count places it in, and not moved. A
/// move by hand is refused as it is asked for, naming the count that ends it.
#[test]
fn an_open_partition_past_a_lowered_count_is_not_moved() {
    let book = three_lowered("bor_three_to_two", 1, 2, 1);
    book.written_by(&book.members[1]);
    book.not_moved();
    let asked = book
        .mover()
        .check(&meridian_domain::v1::MoveBookPartitionRequest {
            partition: book.partition.clone(),
            target_group: 0,
            ..Default::default()
        });
    let words = asked.expect_err("refused when asked").to_string();
    assert!(words.contains("writer groups to 3 again"), "{words}");
    book.written_by(&book.members[1]);
}

/// The same with the partition in a database the group the count places it
/// in does not raise: no move of it begins, and it is refused by name.
#[test]
fn an_open_partition_past_a_lowered_count_out_of_reach_is_refused_by_name() {
    let book = three_lowered("bor_three_apart", 2, 2, 1);
    assert!(book.head().1 <= now(&book.record, &book.partition).token.epoch as i64);
    book.not_moved();
    let words = book.members[0]
        .database(0)
        .serves(&book.partition)
        .expect_err("held")
        .to_string();
    assert!(words.contains("not raised by writer group 1"), "{words}");
    assert!(!words.contains("  "), "{words}");
    assert!(words.contains("writer groups to 3 again"), "{words}");
    let refused = super::super::super::seats::act_once(book.members[1].as_ref(), &book.account);
    let words = refused.expect_err("not served").to_string();
    assert!(words.contains(&book.partition), "{words}");
}

/// The same with its head of an older generation than its row, at a higher
/// epoch, as a restore leaves one: compared by the whole token under the lock
/// too, and held by name.
#[test]
fn a_head_of_an_older_generation_at_a_higher_epoch_is_held_past_a_lowered_count() {
    let book = three_lowered("bor_three_restored", 2, 2, 1);
    losing(&book.record)
        .execute(
            "UPDATE ownership_generation SET generation = generation + 1",
            &[],
        )
        .unwrap();
    let token = now(&book.record, &book.partition).token;
    losing(&book.urls[0])
        .execute(
            "UPDATE book_partition_head SET epoch = $2 WHERE partition = $1",
            &[&book.partition, &(token.epoch as i64 + 100)],
        )
        .unwrap();
    let (_, epoch, generation, _) = book.head();
    assert!(generation < token.generation as i32 && epoch > token.epoch as i64);
    book.mover().finish_or_undo();
    let store = book.members[0].database(0);
    let words = store.serves(&book.partition).expect_err("held").to_string();
    assert!(words.contains("not raised by writer group 1"), "{words}");
}

/// Three writer groups, one, and three again, each started: what the one
/// wrote meanwhile is kept, and the group the record names writes on.
#[test]
fn a_partition_past_a_lowered_count_is_its_groups_again_once_the_count_is_raised() {
    let book = three_lowered("bor_three_one_three", 1, 1, 0);
    let only = &book.members[0];
    book.written_by(only);
    book.written_by(only);
    book.not_moved();
    let through = |member: &Spread| {
        let tip = member.database(0).tip(&book.partition).unwrap();
        tip.unwrap().head
    };
    let written = through(only);
    counted(&book.record, 3);
    let at: Vec<&str> = book.urls.iter().map(|url| &**url).collect();
    let _first = started(&at, &book.record, 0, 3);
    let third = started(&at, &book.record, 2, 3);
    book.written_by(third.as_ref());
    assert!(through(&third) > written, "not written after {written}");
    super::super::super::seats::act_once(only.as_ref(), &book.account).expect_err("deposed");
    assert_eq!(now(&book.record, &book.partition).writer_group, 2);
}

/// Three writer groups lowered to two, in two databases: a partition the
/// third wrote, written on by the group the count places it in, stands above
/// the token the record routes a read by. A read naming its account follows
/// the head and answers; one of every account is refused, saying the count
/// that ends it, and answers once the count is raised again (DL 2026-12-24
/// 23:16, 1).
#[test]
fn a_read_of_every_account_past_a_lowered_count_is_refused_until_it_is_raised() {
    let book = three_lowered("bor_three_two_every", 2, 2, 1);
    // Raised in the database the partition is in, which its next group's
    // other partitions are not.
    let (_, by) = super::super::super::placing::seat_taken(&book.record, 1, 2);
    let stores = stores_of(&book.members[1], 2);
    stores[0].take_over(&by).expect("raised");
    book.written_by(&book.members[1]);
    let written = &book.partition;
    let (head, row) = (book.head(), now(&book.record, written));
    assert!(head.1 as u64 > row.token.epoch, "{head:?}, {row:?}");
    for member in &book.members {
        PostgresStore::read_owners_from(&stores_of(member, 2)).unwrap();
        assert_eq!(member.journal(&book.account).unwrap().len(), 2);
        let words = member
            .accounts()
            .expect_err("read above its token")
            .to_string();
        for named in [written.as_str(), "writer groups to 3 again"] {
            assert!(words.contains(named), "{named}: {words}");
        }
    }
    counted(&book.record, 3);
    let at: Vec<&str> = book.urls.iter().map(|url| &**url).collect();
    let started: Vec<_> = (0..3).map(|g| started(&at, &book.record, g, 3)).collect();
    book.written_by(&started[2]);
    for member in &started {
        assert_eq!(member.accounts().unwrap(), vec![book.account.clone()]);
    }
}

/// The one writer group left of `moved`, its seat taken by its member and
/// raised in database 1: that database's store, and the member's mover.
fn only_member_raised(moved: &MovedAcross) -> (Arc<PostgresStore>, Mover) {
    counted(&moved.record, 1);
    let at: Vec<&str> = moved.urls.iter().map(|url| &**url).collect();
    let member = started(&at, &moved.record, 0, 1);
    let (_, by) = super::super::super::placing::seat_taken(&moved.record, 0, 1);
    let stores = stores_of(&member, 2);
    stores[1].take_over(&by).expect("raised");
    let seat = super::super::super::placing::held_now(&moved.record, 0, 1)().unwrap();
    let mover = mover_unraised(stores.clone(), stores[0].groups(), &moved.record, seat);
    (Arc::clone(&stores[1]), mover)
}

/// A real take at a count of one of a head whose row names the group past
/// it: one behind its last move's close, or not known whole, is not raised
/// and is held by the take itself; one at the close, its let-go alone lost,
/// is raised and written, and the sweep leaves it.
#[test]
fn a_take_at_a_count_of_one_serves_no_head_short_of_its_close() {
    for change in ["sequence = sequence - 1", "copy_whole = false"] {
        let moved = moved_across("bor_one_short", 2);
        let open = "state = 'open', writer_group = 0, copy_whole = true";
        moved.set(1, open);
        moved.set(1, change);
        let was = head(&moved.urls[1], &moved.partition);
        let (store, mover) = only_member_raised(&moved);
        store.serves(&moved.partition).expect_err(change);
        assert_eq!(head(&moved.urls[1], &moved.partition), was, "{change}");
        mover.finish_or_undo();
        let words = store.serves(&moved.partition).expect_err(change);
        assert!(words.contains("writer groups to 2 again"), "{words}");
        assert_eq!(head(&moved.urls[1], &moved.partition), was, "{change}");
    }
    let moved = moved_across("bor_one_lost", 2);
    moved.set(1, "state = 'open', writer_group = 0, copy_whole = true");
    let (store, mover) = only_member_raised(&moved);
    super::super::super::seats::act_once(store.as_ref(), &moved.account).expect("written");
    let (row, was) = (now(&moved.record, &moved.partition), moved.heads());
    assert!(mover.finish_or_undo().is_empty());
    assert_eq!(
        (now(&moved.record, &moved.partition), moved.heads()),
        (row, was)
    );
    store.serves(&moved.partition).expect("served");
}

/// The same head written on by the one group left, the count then raised
/// back: neither group's take raises it, and the sweep holds it by name for
/// a person. A move by hand is refused with the same words.
#[test]
fn a_head_written_past_its_close_under_another_groups_name_is_held_by_name() {
    let moved = moved_across("bor_one_two", 2);
    moved.set(1, "state = 'open', writer_group = 0, copy_whole = true");
    let (store, _) = only_member_raised(&moved);
    super::super::super::seats::act_once(store.as_ref(), &moved.account).expect("written");
    counted(&moved.record, 2);
    let at: Vec<&str> = moved.urls.iter().map(|url| &**url).collect();
    let zero = started(&at, &moved.record, 0, 2);
    let _one = started(&at, &moved.record, 1, 2);
    let was = moved.heads();
    let seat = super::super::super::placing::held_now(&moved.record, 0, 2)().unwrap();
    let stores = stores_of(&zero, 2);
    let mover = mover_unraised(stores.clone(), stores[0].groups(), &moved.record, seat);
    assert!(mover.finish_or_undo().is_empty());
    let words = stores[1].serves(&moved.partition).expect_err("held");
    assert!(words.contains("for a person to settle"), "{words}");
    assert!(!words.contains("  "), "{words}");
    let ran = mover.run(&moved.partition, 0, &Asked::default());
    ran.expect_err("not moved");
    assert_eq!(moved.heads(), was);
}

/// A move let go and not switched, the count lowered since past the group
/// it was let go of: held as it is, neither switched, undone nor opened,
/// until the count is raised again; then ended as any other.
#[test]
fn a_move_let_go_before_the_count_was_lowered_is_held_until_it_is_raised() {
    let (moved, _) = super::takes::opened_and_written("bor_lowered_moving");
    let mover = super::takes::mover_back(&moved);
    super::as_read::stopped(&mover, &moved.record, &moved.partition, 0);
    let (row, was) = (now(&moved.record, &moved.partition), moved.heads());
    let (stores, mover) = lowered(&moved);
    assert!(mover.finish_or_undo().is_empty());
    assert_eq!(
        now(&moved.record, &moved.partition).moving_to,
        row.moving_to
    );
    assert_eq!(moved.heads(), was, "a head changed");
    let words = stores[1].serves(&moved.partition).expect_err("held");
    assert!(words.contains("writer groups to 2 again"), "{words}");
    counted(&moved.record, 2);
    let at: Vec<&str> = moved.urls.iter().map(|url| &**url).collect();
    let _one = started(&at, &moved.record, 1, 2);
    moved.sweep("bor-0-raised");
    let row = now(&moved.record, &moved.partition);
    assert_eq!(row.moving_to, None, "{row:?}");
}

/// A copy opened, written and let go again past its last move's close since
/// the sweep looked, whole and its chain true: not what that move left, and
/// refused on that alone.
#[test]
fn a_move_onward_is_made_only_from_exactly_the_close() {
    let moved = moved_across("bor_onward_past", 2);
    let (_, mover) = lowered(&moved);
    let was = head(&moved.urls[1], &moved.partition);
    let writer = Arc::new(
        PostgresStore::connect(&moved.urls[1], 4)
            .unwrap()
            .with_partitions(8),
    );
    let (url, of, account) = (
        moved.urls[1].to_string(),
        moved.partition.clone(),
        moved.account.clone(),
    );
    super::as_read::once_at("book.move.intended", &moved.partition, move |_| {
        let set = |change: &str| {
            let set = format!("UPDATE book_partition_head SET {change} WHERE partition = $1");
            losing(&url).execute(&set, &[&of]).unwrap();
        };
        set("state = 'open'");
        Store::adopt(writer.as_ref()).unwrap();
        super::super::super::seats::act_once(writer.as_ref(), &account).expect("written");
        set(&format!(
            "state = 'let-go', copy_whole = true, epoch = {}",
            was.1
        ));
    });
    let ended = mover.finish_or_undo();
    points::disarm("book.move.intended", &moved.partition);
    let tip = moved.stores[1].tip(&moved.partition).unwrap().unwrap();
    assert!(tip.let_go && tip.head > moved.closed, "{tip:?}");
    let row = now(&moved.record, &moved.partition);
    assert_eq!((row.writer_group, row.database), (1, Some(1)), "{ended:?}");
}
