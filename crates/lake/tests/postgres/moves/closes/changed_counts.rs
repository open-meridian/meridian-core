//! M2 4.2 step 5 across a changed count: an open owed to a writer group
//! past a lowered count, and a range moved before the count of databases was
//! raised.

use super::taken_back::{at_place, place, point, stopped_between, IDENTITY};
use super::*;
use meridian_bus::write_ahead::STREAM;
use meridian_lake::postgres::NO_STREAM;
use meridian_lake::write_ahead::{group_key, stream_key};

/// A lake's databases and its record, a range in them, and the write-ahead
/// stream its members are in.
pub(super) struct Lake {
    pub(super) urls: Vec<Scratch>,
    pub(super) range: String,
    pub(super) record: Scratch,
    pub(super) stream: i64,
}

impl Lake {
    /// Writer group `group` of `groups`, its store of each database.
    pub(super) fn stores(&self, group: u32, groups: u32) -> Vec<Arc<PostgresStore>> {
        let store = |(d, url): (usize, &Scratch)| {
            let store = PostgresStore::connect(url, 4)
                .unwrap()
                .with_groups(Groups::new(group, groups).unwrap())
                .with_databases(self.urls.len() as u32)
                .in_database(d as u32);
            meridian_lake::Store::in_stream(&store, self.stream);
            store.read_owners().unwrap();
            Arc::new(store)
        };
        self.urls.iter().enumerate().map(store).collect()
    }

    /// The mover of a lake of `groups` writer groups, started now, the
    /// record's count of them brought to that as an upgrade's seed does.
    pub(super) fn mover(&self, holder: &str, groups: u32) -> Mover {
        self.mover_over(self.stores(0, groups), holder, groups)
    }

    pub(super) fn mover_over(
        &self,
        stores: Vec<Arc<PostgresStore>>,
        holder: &str,
        groups: u32,
    ) -> Mover {
        let mut client = session(&self.record);
        for group in 0..groups as i32 {
            client
                .execute(
                    "SELECT ownership_seed_seat('lake', $1, $2, 1)",
                    &[&(groups as i32), &group],
                )
                .unwrap();
        }
        meridian_changes::seat::pass_seed(&mut client, "lake").unwrap();
        let its = stores[0].groups();
        let settings = Settings {
            switch: std::time::Duration::from_secs(5),
            ..Default::default()
        };
        Mover::new(stores, its, settings, Arc::new(SystemClock))
            .through_record(opener(&self.record), taken_of(&self.record, holder, groups))
    }

    /// The range's row in each database: group, epoch, state and head.
    pub(super) fn rows(&self) -> Vec<Option<(i32, i64, String, i64)>> {
        let row = |url: &Scratch| {
            session(url)
                .query_opt(
                    "SELECT writer_group, epoch, state, head FROM lake_partition
                      WHERE dataset = $1",
                    &[&self.range],
                )
                .unwrap()
                .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        };
        self.urls.iter().map(row).collect()
    }

    /// Open in database `d` alone, group `group`'s, under the token of the
    /// record's row, which names it; at `head`, with every row up to it.
    pub(super) fn served(&self, d: usize, group: u32, head: i64) {
        let row = now(&self.record, &self.range);
        assert_eq!(
            (row.writer_group, row.database, row.moving_to),
            (group, Some(d as u32), None),
            "{row:?}"
        );
        let rows = self.rows();
        let open = (group as i32, row.token.epoch as i64, "open".into(), head);
        assert_eq!(rows[d], Some(open));
        let open = |row: &&Option<(i32, i64, String, i64)>| {
            row.as_ref().is_some_and(|row| row.2 == "open")
        };
        assert_eq!(rows.iter().filter(open).count(), 1, "{rows:?}");
        let tip = self.stores(0, 3)[d].range_tip(&self.range).unwrap();
        assert_eq!(tip.unwrap().reach(), head as u64, "its rows");
    }

    /// The rows database 0 holds of the range past `closed` are the trades
    /// of the stream's `writes`, each once and in their order.
    pub(super) fn each_once(&self, closed: i64, writes: std::ops::RangeInclusive<u64>) {
        let keys: Vec<String> = session(&self.urls[0])
            .query(
                "SELECT row_key FROM lake_row WHERE partition = $1 AND sequence > $2
                  ORDER BY sequence",
                &[&self.range, &closed],
            )
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(keys.len(), writes.clone().count(), "{keys:?}");
        for (key, sequence) in keys.iter().zip(writes) {
            assert!(key.contains(&format!("w{sequence}")), "{keys:?}");
        }
    }

    /// One sweep of `mover` changes neither a row nor the record; what
    /// database `d` says of the range.
    fn unchanged(&self, mover: &Mover, stores: &[Arc<PostgresStore>], d: usize) -> String {
        let (rows, row) = (self.rows(), now(&self.record, &self.range));
        mover.sweep();
        assert_eq!(self.rows(), rows, "a row changed");
        assert_eq!(now(&self.record, &self.range), row, "the record written");
        stores[d].item_served(&self.range).expect_err("held")
    }
}

/// Three databases, a range of group 0's in database 0 moved to group 2 in
/// database 2, the record switched and the open there owed; and its close.
fn owed_to_group_2(tag: &str, stream: i64) -> (Lake, i64) {
    let (urls, _, range, record) = three_databases_owned(tag, 0);
    let made = Lake {
        urls,
        range,
        record,
        stream,
    };
    if stream != NO_STREAM {
        at_place(&made.urls[0], 0, 1);
        at_place(&made.urls[1], 1, 3);
        at_place(&made.urls[2], 2, 3);
    }
    let first = made.mover("lake-0", 3);
    stopped_between(&made.range, || {
        let ran = first.run(&made.range, 2, &Asked::default());
        assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    });
    let row = now(&made.record, &made.range);
    assert_eq!((row.writer_group, row.database), (2, Some(2)));
    let let_go = made.rows()[2].clone().expect("a pointer").2;
    assert_eq!(let_go, "let-go", "its open owed");
    let closed = head_of(&made.urls[0], &made.range);
    (made, closed)
}

fn set(url: &str, range: &str, what: &str) {
    let set = format!("UPDATE lake_partition SET {what} WHERE dataset = $1");
    assert_eq!(session(url).execute(&set, &[&range]).unwrap(), 1);
}

/// Where a lake of `groups` writer groups and three databases places it.
pub(super) fn placed(range: &str, groups: u32) -> u32 {
    meridian_changes::groups::owner(range, groups)
}

/// The count lowered past the group its open is owed to: the range is moved
/// on from its copy there, whole at the close, to the group the count places
/// it in, under a new token, the record written first.
#[test]
fn an_open_owed_past_a_lowered_count_is_moved_on_from_its_copy() {
    for groups in [2, 1] {
        let (made, closed) = owed_to_group_2("lake-lowered", NO_STREAM);
        let owed = now(&made.record, &made.range);
        let ended = made.mover("lake-0-lowered", groups).sweep();
        let to = placed(&made.range, groups);
        made.served(to as usize, to, closed);
        assert!(now(&made.record, &made.range).token > owed.token);
        let [Ended::Moved(moved)] = &ended[..] else {
            panic!("one move, answered and logged: {ended:?}");
        };
        assert_eq!((moved.from_group, moved.to_group), (2, to));
    }
}

/// Its row there back as an earlier stay left it, at the close and with none
/// of its latest versions: no copy to move it on from. Held as it is, and
/// once the count is raised again copied from its source and opened.
#[test]
fn an_open_owed_past_a_lowered_count_is_not_moved_on_without_its_latest_versions() {
    held_without_its_latest(0);
}

/// The same where its row there names the group its open is owed to: a move
/// to it was undone and its row not named back, the same move run again with
/// nothing written, and what that brought lost by a failover.
#[test]
fn a_copy_naming_its_own_group_is_not_moved_on_from_without_its_latest_versions() {
    held_without_its_latest(2);
}

fn held_without_its_latest(names: u32) {
    let (made, closed) = owed_to_group_2("lake-lowered-stay", NO_STREAM);
    let latest = |d: usize| super::latest_lost::latest_rows(&made.urls[d], &made.range);
    let whole = latest(0);
    let named = format!("writer_group = {names}");
    set(&made.urls[2], &made.range, &named);
    super::latest_lost::latest_as(&made.urls[2], &made.range, &[]);
    let stores = made.stores(0, 2);
    let mover = made.mover_over(stores.clone(), "lake-0-lowered", 2);
    let words = made.unchanged(&mover, &stores, 2);
    assert!(words.contains("writer groups to 3 again"), "{words}");
    made.mover("lake-0-back", 3).finish_or_undo();
    made.served(2, 2, closed);
    assert_eq!(latest(2), whole);
}

/// The same by hand, to the group the count places it in.
#[test]
fn an_open_owed_past_a_lowered_count_is_moved_on_by_hand() {
    let (made, closed) = owed_to_group_2("lake-lowered-hand", NO_STREAM);
    let to = placed(&made.range, 2);
    let mover = made.mover("lake-0-hand", 2);
    assert!(mover.begin(&made.range));
    let ran = mover.run(&made.range, to, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    made.served(to as usize, to, closed);
}

/// In a stream, its move between two databases: the group that is gone
/// passed writes of the range its open would have taken again, and where it
/// would have been taken back to is kept for it alone. Held, saying what
/// ends it; and the count raised again, it is opened there from that point.
#[test]
fn an_open_owed_past_a_lowered_count_is_held_in_a_stream_until_it_is_raised() {
    let (made, closed) = owed_to_group_2("lake-lowered-stream", IDENTITY);
    assert_eq!(point(&made.urls[0], 2, &made.range), Some(1));
    let stores = made.stores(0, 2);
    let mover = made.mover_over(stores.clone(), "lake-0-lowered", 2);
    let words = made.unchanged(&mover, &stores, 2);
    assert!(
        words.contains("raise the count of writer groups to 3 again"),
        "{words}"
    );
    assert_eq!(point(&made.urls[0], 2, &made.range), Some(1), "kept");
    made.mover("lake-0-raised", 3).finish_or_undo();
    made.served(2, 2, closed);
    assert_eq!(place(&made.urls[2], 2), Some(1), "taken back to the point");
}

/// Not moved on where another database holds it past the close, nor where
/// its copy there is not whole: held, nothing written.
#[test]
fn an_open_owed_past_a_lowered_count_is_held_where_its_copy_is_not_the_last_of_it() {
    for lost in [true, false] {
        let (made, closed) = owed_to_group_2("lake-lowered-held", NO_STREAM);
        let why = if lost {
            back_at(&made.urls[2], &made.range, closed - 1, "let-go");
            "raise the count of writer groups to 3 again"
        } else {
            set(&made.urls[0], &made.range, "head = head + 1");
            "lake database 0 holds it through"
        };
        let stores = made.stores(0, 2);
        let mover = made.mover_over(stores.clone(), "lake-0-lowered", 2);
        let words = made.unchanged(&mover, &stores, 2);
        assert!(words.contains(why), "{words}");
    }
}

/// Its source back open at the close, its let-go lost: held on both sides,
/// never moved on beside an open row.
#[test]
fn an_open_owed_past_a_lowered_count_is_held_beside_its_open_source() {
    let (made, _) = owed_to_group_2("lake-lowered-open", NO_STREAM);
    set(
        &made.urls[0],
        &made.range,
        "state = 'open', writer_group = 0, generation = 1, epoch = 1",
    );
    let stores = made.stores(0, 2);
    let mover = made.mover_over(stores.clone(), "lake-0-lowered", 2);
    let words = made.unchanged(&mover, &stores, 2);
    assert!(words.contains("raise the count"), "{words}");
    assert_eq!(stores[0].item_served(&made.range), Err(words), "its source");
}

/// Within one database, in a stream: its row there still names the group it
/// left, whose place no write of the range was passed at, so it is moved on.
#[test]
fn an_open_owed_past_a_lowered_count_is_moved_on_within_a_database() {
    let (url, zero, range, record) = seated_lake("lake-lowered-within");
    meridian_lake::Store::in_stream(&*zero, IDENTITY);
    at_place(&url, 0, 4);
    at_place(&url, 1, 9);
    points::arm(
        "lake.look.open",
        &range,
        Arc::new(|_: &str| Err("the mover stopped here".into())),
    );
    let first = mover(&zero, Settings::default())
        .through_record(opener(&record), taken_by(&record, "lake-0"));
    first.run(&range, 1, &Asked::default()).ok();
    points::disarm("lake.look.open", &range);
    let made = Lake {
        urls: vec![url],
        range,
        record,
        stream: IDENTITY,
    };
    assert_eq!(now(&made.record, &made.range).writer_group, 1);
    assert_eq!(made.rows()[0].clone().unwrap().2, "let-go");
    let closed = head_of(&made.urls[0], &made.range);
    made.mover("lake-0-lowered", 1).sweep();
    made.served(0, 0, closed);
    assert_eq!(
        place(&made.urls[0], 0),
        Some(4),
        "group 0 goes on from there"
    );
}

/// The write at `sequence` of the stream, a trade of `range`, taken by
/// `store`'s writer group from its place after `after`.
pub(super) fn taken(
    store: &PostgresStore,
    range: &str,
    (after, sequence): (u64, u64),
) -> meridian_lake::store::Result<()> {
    use meridian_lake::store::{WriteAheadBatch, WriteAheadPosition};
    let at = |sequence: u64| WriteAheadPosition {
        sequence,
        at_ns: sequence as i64,
    };
    let row = trade(range, &format!("w{sequence}"), "BTC-USD", sequence as i64);
    let batch = WriteAheadBatch {
        stream: group_key(&stream_key(STREAM, IDENTITY), store.groups().mine()),
        after: Some(at(after)),
        through: at(sequence),
        parts: vec![(range.to_string(), vec![row])],
        ..Default::default()
    };
    let answered = meridian_lake::Store::record_write_ahead(store, batch, 2_000)?;
    answered.into_iter().try_for_each(|part| part.map(|_| ()))
}

/// The same, its writer taking the range's writes from the stream all the
/// while. Let go there still naming the writer's group, the range's writes
/// are refused and its place is not passed; moved on, each is taken once.
#[test]
fn a_writer_in_a_stream_passes_no_write_of_a_range_moved_on_within_a_database() {
    let (url, zero, range, record) = seated_lake("lake-lowered-stream");
    meridian_lake::Store::in_stream(&*zero, IDENTITY);
    at_place(&url, 0, 4);
    at_place(&url, 1, 9);
    points::arm(
        "lake.look.open",
        &range,
        Arc::new(|_: &str| Err("the mover stopped here".into())),
    );
    mover(&zero, Settings::default())
        .through_record(opener(&record), taken_by(&record, "lake-0"))
        .run(&range, 1, &Asked::default())
        .ok();
    points::disarm("lake.look.open", &range);
    let refused = taken(&zero, &range, (4, 5));
    assert!(refused.is_err(), "taken of a range let go: {refused:?}");
    assert_eq!(place(&url, 0), Some(4), "passed at group 0's place");
    let made = Lake {
        urls: vec![url],
        range,
        record,
        stream: IDENTITY,
    };
    let closed = head_of(&made.urls[0], &made.range);
    let stores = made.stores(0, 1);
    let mover = made.mover_over(stores.clone(), "lake-0-lowered", 1);
    let (tried, first) = std::sync::mpsc::channel();
    let writes = 5..=24_u64;
    std::thread::scope(|scope| {
        let (writer, of, writes) = (&stores[0], &made.range, writes.clone());
        scope.spawn(move || {
            let mut tried = Some(tried);
            for sequence in writes {
                let asked = std::time::Instant::now();
                while let Err(refused) = taken(writer, of, (sequence - 1, sequence)) {
                    tried.take().map(|tried| tried.send(()));
                    let waited = asked.elapsed();
                    assert!(waited < std::time::Duration::from_secs(20), "{refused}");
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
            }
        });
        first.recv().expect("refused before it is moved on");
        mover.sweep();
    });
    let written = writes.clone().count() as i64;
    made.served(0, 0, closed + written);
    assert_eq!(place(&made.urls[0], 0), Some(24));
    made.each_once(closed, writes);
}

/// Four writer groups over two databases, a range moved from group 0's to
/// group 3's and written there, and the databases then raised to four: it is
/// moved to group 3's new home from the database the record names, never
/// from the row its first move left.
#[test]
fn a_range_moved_before_a_second_raise_goes_home_from_where_the_record_names_it() {
    let range = (0..)
        .map(|n| unique(&format!("coinbase-1:lake-raised{n}")))
        .find(|range| placed(range, 4) == 0)
        .unwrap();
    let mut urls = databases(4);
    let raised = urls.split_off(2);
    let record = record_of("lake_raised_record", &range, 4, (0, 0));
    let mut made = Lake {
        urls,
        range: range.clone(),
        record,
        stream: NO_STREAM,
    };
    for group in 0..4 {
        for store in made.stores(group, 4) {
            store.adopt().unwrap();
        }
    }
    made.stores(0, 4)[0]
        .record(&range, vec![trade(&range, "t0", "BTC-USD", 10)], 1_000)
        .unwrap();
    let by_hand = Asked {
        by_hand: true,
        ..Default::default()
    };
    let ran = made.mover("lake-0", 4).run(&range, 3, &by_hand);
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    // Group 3's writer, its seat taken in the record.
    let three = &made.stores(3, 4)[1];
    let by = take_items_among(&made.record, 3, "lake-3", 4);
    let seated = assignment::Mover {
        holder: by.member.clone(),
        seat: by.token.expect("a token"),
    };
    three.places_through_record(opener(&made.record), Arc::new(move || Some(seated.clone())));
    three.take_over(&by).expect("group 3's take raised");
    three
        .record(&range, vec![trade(&range, "t1", "BTC-USD", 11)], 2_000)
        .unwrap();
    let head = head_of(&made.urls[1], &range);
    assert!(head > head_of(&made.urls[0], &range), "written on there");
    made.urls.extend(raised);
    for group in [2, 3] {
        made.stores(group, 4)[group as usize].adopt().unwrap();
    }
    made.mover("lake-0-raised", 4).sweep();
    let row = now(&made.record, &made.range);
    assert_eq!((row.writer_group, row.database), (3, Some(3)), "{row:?}");
    let home = made.rows()[3].clone().expect("moved home");
    assert_eq!((home.0, home.2.as_str(), home.3), (3, "open", head));
}

/// Within one database, its let-go lost with the open it owed: open there at
/// the close for the group it left. Held, saying what ends it, never moved
/// on: only the writer of the group the record names raises that head.
#[test]
fn an_open_owed_past_a_lowered_count_is_held_where_its_let_go_was_lost() {
    let (url, zero, range, record) = seated_lake("lake-lowered-lost");
    points::arm(
        "lake.look.open",
        &range,
        Arc::new(|_: &str| Err("the mover stopped here".into())),
    );
    mover(&zero, Settings::default())
        .through_record(opener(&record), taken_by(&record, "lake-0"))
        .run(&range, 1, &Asked::default())
        .ok();
    points::disarm("lake.look.open", &range);
    set(&url, &range, "state = 'open'");
    let made = Lake {
        urls: vec![url],
        range,
        record,
        stream: NO_STREAM,
    };
    let stores = made.stores(0, 1);
    let mover = made.mover_over(stores.clone(), "lake-0-lowered", 1);
    let words = made.unchanged(&mover, &stores, 0);
    assert!(
        words.contains("raise the count of writer groups to 2 again"),
        "{words}"
    );
}
