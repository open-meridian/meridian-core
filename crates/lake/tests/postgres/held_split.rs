//! A split dataset's ranges are not moved to another database (ruled
//! 2026-12-23): a move by hand is refused by name, a changed count leaves
//! them where they are, and what a lowered count then refuses says why and
//! the way back.

use super::moves::{now, opener};
use super::*;
use meridian_changes::assignment;
use meridian_changes::groups::{owner, Groups};
use meridian_changes::scratch::silence::Silence;
use meridian_changes::seat::Seat;
use meridian_domain::v1::MoveLakePartitionRequest;
use meridian_lake::partition_moves::{Asked, Ended, Mover, Refused, Settings};
use meridian_lake::spread::Spread;
use meridian_lake::store::{Recorded, StoreError};
use std::sync::Mutex;

/// A member of one writer group, started as the lake's writer starts.
pub(super) struct Member {
    pub(super) stores: Vec<Arc<PostgresStore>>,
    pub(super) lake: Arc<Spread>,
    seated: Arc<assignment::Seated>,
}

/// Group `group` of `groups` over `urls`: its owners read, its seat taken in
/// `record`.
pub(super) fn started(urls: &[Scratch], group: u32, groups: u32, record: &Scratch) -> Member {
    let counted = Groups::new(group, groups).unwrap();
    let stores = stores_of(urls, counted, 4);
    let lake = Arc::new(Spread::new(stores.clone(), counted));
    let held: Arc<Mutex<Option<assignment::Mover>>> = Arc::default();
    let seated: Arc<assignment::Seated> = {
        let held = Arc::clone(&held);
        Arc::new(move || held.lock().unwrap().clone())
    };
    if counted.several() {
        if counted.holds_control() {
            for store in &stores {
                store.pin_owners().unwrap();
            }
        }
        lake.read_owners_again().unwrap();
    }
    for store in &stores {
        store.places_through_record(opener(record), Arc::clone(&seated));
    }
    // As a member's take registers it: a writer holding its seat through the
    // record mints no epoch.
    meridian_changes::seat::retake_through(
        "lake",
        Arc::new(|_: &meridian_changes::TookOver, _: u64| Err("no new timeline here".into())),
    );
    let seat = Seat {
        store: "lake".into(),
        writer_group: group,
        writer_groups: groups,
    };
    let holder = unique(&format!("lake-{group}_"));
    let taken =
        meridian_changes::seat::take_items(&*opener(record), &seat, &holder, "started").unwrap();
    *held.lock().unwrap() = Some(assignment::Mover {
        holder,
        seat: taken.token,
    });
    lake.take_over(&meridian_changes::TookOver {
        member: format!("lake-{group}"),
        token: Some(taken.token),
        items: taken.items,
        ..meridian_changes::TookOver::unnamed("started")
    })
    .unwrap();
    Member {
        stores,
        lake,
        seated,
    }
}

/// Every group of `groups` started.
pub(super) fn all(urls: &[Scratch], groups: u32, record: &Scratch) -> Vec<Member> {
    (0..groups)
        .map(|group| started(urls, group, groups, record))
        .collect()
}

/// `record` as an upgrade's migrate leaves it at `groups` groups over
/// `urls`: the count's seats, then each head no row names.
pub(super) fn migrated(record: &Scratch, urls: &[Scratch], groups: u32) {
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    for group in 0..groups as i32 {
        client
            .execute(
                "SELECT ownership_seed_seat('lake', $1, $2, 1)",
                &[&(groups as i32), &group],
            )
            .unwrap();
    }
    let stores = stores_of(urls, Groups::new(0, groups).unwrap(), 2);
    for (d, store) in stores.iter().enumerate() {
        for head in store
            .seed_heads(groups, d as u32, urls.len() as u32)
            .unwrap()
        {
            assignment::seed_head(&mut client, "lake", d as u32, &head).unwrap();
        }
    }
}

/// A record of the lake at `groups` groups, its seed passed.
pub(super) fn recorded(tag: &str, urls: &[Scratch], groups: u32) -> Scratch {
    let made = Scratch::ownership_record(&test_database(), &unique(tag).replace(['-', ':'], "_"));
    migrated(&made, urls, groups);
    let mut client = postgres::Client::connect(&made, postgres::NoTls).unwrap();
    meridian_changes::seat::pass_seed(&mut client, "lake").unwrap();
    made
}

/// A dataset whose rendezvous owner is `owners[i].1` of `owners[i].0`
/// groups, for each.
pub(super) fn owned(tag: &str, owners: &[(u32, u32)]) -> String {
    (0..)
        .map(|n| unique(&format!("coinbase-1:{tag}{n}")))
        .find(|name| {
            owners
                .iter()
                .all(|(groups, by)| owner(name, *groups) == *by)
        })
        .unwrap()
}

/// The mover of `members`' group 0, through `record`.
fn mover(members: &[Member], record: &Scratch) -> Mover {
    let zero = &members[0];
    let settings = Settings {
        switch: std::time::Duration::from_secs(5),
        ..Default::default()
    };
    Mover::new(
        zero.stores.clone(),
        zero.stores[0].groups(),
        settings,
        Arc::new(SystemClock),
    )
    .through_record(opener(record), Arc::clone(&zero.seated))
    .logging()
}

fn asked(mover: &Mover, partition: &str, target_group: u32) -> Result<u32, Refused> {
    mover.check(&MoveLakePartitionRequest {
        partition: partition.to_string(),
        target_group,
        reason: "by hand".into(),
    })
}

fn by_hand(mover: &Mover, partition: &str, target: u32) {
    let by_hand = Asked {
        by_hand: true,
        moved_by: "admin-1".into(),
        reason: "by hand".into(),
    };
    asked(mover, partition, target).unwrap();
    assert!(mover.begin(partition));
    let ended = mover.run(partition, target, &by_hand);
    assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
}

/// A dataset, its two halves, and the keys its latest read is to answer
/// of each.
struct Halves {
    dataset: String,
    ranges: [String; 2],
    subjects: [String; 2],
    keys: [Vec<String>; 2],
    at: i64,
}

impl Halves {
    /// `dataset` begun, split and written on at `by`.
    fn split(tag: &str, dataset: String, by: &Spread) -> Self {
        let (low, high) = halves_of(tag);
        let row = |key: &str, subject: &str, at: i64| vec![trade(&dataset, key, subject, at)];
        by.record(&dataset, row("l0", &low, 10), 1_000).unwrap();
        by.record(&dataset, row("h0", &high, 11), 1_001).unwrap();
        by.split_partition(&dataset, "admin-1", "two halves", 1_100)
            .unwrap();
        by.record(&dataset, row("l1", &low, 12), 1_200).unwrap();
        Self {
            ranges: ["0000-7fff", "8000-ffff"].map(|range| format!("{dataset}/{range}")),
            subjects: [low, high],
            keys: [vec!["l0".into(), "l1".into()], vec!["h0".into()]],
            at: 10_000,
            dataset,
        }
    }

    /// Each half written, by the group that owns it, with a new key and with
    /// a key of before the split restated: what each write answered.
    fn written(&mut self, members: &[Member]) -> Vec<Result<Recorded, StoreError>> {
        self.written_or(members, &|_| false)
    }

    /// [`Self::written`], a write refused as `again` says sent again once.
    fn written_or(
        &mut self,
        members: &[Member],
        again: &dyn Fn(&StoreError) -> bool,
    ) -> Vec<Result<Recorded, StoreError>> {
        for member in members {
            member.lake.read_owners_again().unwrap();
        }
        let mut out = vec![];
        for half in 0..2 {
            self.at += 1;
            let to = members[0].stores[0]
                .groups()
                .owner_by(&self.ranges[half], &self.dataset);
            let (key, subject) = (format!("k{}", self.at), &self.subjects[half]);
            let (old, from) = [("l0", 10), ("h0", 11)][half];
            let rows = vec![
                trade(&self.dataset, &key, subject, 20),
                super::moved_reads::priced_at(&self.dataset, old, subject, self.at as u64, from),
            ];
            let to = &members[to as usize].lake;
            let mut done = to.record(&self.dataset, rows.clone(), self.at);
            if done.as_ref().is_err_and(again) {
                done = to.record(&self.dataset, rows, self.at);
            }
            if done.is_ok() {
                self.keys[half].push(key);
                self.keys[half].sort();
            }
            out.push(done);
        }
        out
    }

    /// Both halves written, and read and counted rightly by every member.
    fn right(&mut self, members: &[Member], when: &str) {
        for done in self.written(members) {
            let done = done.unwrap_or_else(|refused| panic!("{when}: {refused:?}"));
            assert_eq!((done.recorded, done.restated), (1, 1), "{when}");
        }
        for (g, member) in members.iter().enumerate() {
            for half in 0..2 {
                assert_eq!(
                    latest_keys(&member.lake, &self.dataset, &self.subjects[half]).unwrap(),
                    self.keys[half],
                    "{when}: member {g}, half {half}"
                );
            }
            assert_eq!(
                member.lake.rows_in_force().unwrap().get(&self.dataset),
                Some(&(self.keys.iter().map(Vec::len).sum::<usize>() as u64)),
                "{when}: member {g} counts"
            );
        }
    }

    /// Both halves open in database `d` of `urls`, and in the record.
    fn stands_in(&self, urls: &[Scratch], record: &Scratch, (group, d): (u32, u32)) {
        for range in &self.ranges {
            let row = now(record, range);
            assert_eq!(
                (row.writer_group, row.database),
                (group, Some(d)),
                "{range}"
            );
            for (at, url) in urls.iter().enumerate() {
                let store = PostgresStore::connect(url, 1).unwrap();
                let open = store.range_tip(range).unwrap();
                assert_eq!(open.is_some(), at as u32 == d, "{range} in database {at}");
            }
        }
    }
}

fn says(words: &str, all: &[&str]) {
    for part in all {
        assert!(words.contains(part), "{part:?} is not in {words:?}");
    }
}

/// By hand, a split dataset's range moves to a group of the database it is
/// in and to no other, where the dataset had moved before its split too; a
/// dataset never split moves to any.
#[test]
fn a_split_datasets_range_is_refused_a_move_to_another_database_by_name() {
    clocked();
    let urls = databases(2);
    let record = recorded("lake-heldhand", &urls, 3);
    let members = all(&urls, 3, &record);
    let mover = mover(&members, &record);
    let whole = owned("heldwhole", &[(3, 0)]);
    let row = |dataset: &str| vec![trade(dataset, "t0", "BTC-USD", 10)];
    members[0].lake.record(&whole, row(&whole), 1_000).unwrap();
    let mut split = Halves::split("lake-heldhand", owned("held", &[(3, 0)]), &members[0].lake);
    let child = split.ranges[0].clone();
    let refused = asked(&mover, &child, 1).unwrap_err();
    assert_eq!(
        (refused.status, refused.field),
        (meridian_bus::RefusalStatus::FailedPrecondition, "partition")
    );
    says(
        &refused.words,
        &[
            &child,
            "is in database 0; writer group 1 writes database 1",
            "it may move to writer group 2, of database 0",
            "A dataset never split moves to any group",
        ],
    );
    by_hand(&mover, &child, 2);
    split.right(&members, "a half with group 2, of its own database");
    by_hand(&mover, &whole, 1);
    // Split where it had moved to, its half asked home: refused the same.
    for member in &members {
        member.lake.read_owners_again().unwrap();
    }
    members[1]
        .lake
        .split_partition(&whole, "admin-1", "where it went", 2_000)
        .unwrap();
    let refused = asked(&mover, &format!("{whole}/0000-7fff"), 0).unwrap_err();
    says(
        &refused.words,
        &[
            "is in database 1",
            "no other writer group writes database 1",
        ],
    );
    assert!(mover.sweep().is_empty(), "the sweep moves neither");
}

/// The counts of writer groups the chart lets through, raised: a split
/// dataset stays with its group and database, written and read rightly,
/// where its owner by the count writes another.
fn raised(tag: &str, counts: [u32; 3], owners: [(u32, u32); 3], at: (u32, u32)) {
    clocked();
    let urls = databases(2);
    let record = recorded(tag, &urls, counts[0]);
    let first = all(&urls, counts[0], &record);
    let mut split = Halves::split(tag, owned(tag, &owners), &first[at.0 as usize].lake);
    drop(first);
    for groups in &counts[1..] {
        migrated(&record, &urls, *groups);
        for start in 0..2 {
            let members = all(&urls, *groups, &record);
            let when = format!("{groups} groups, start {start}");
            split.right(&members, &when);
            assert!(mover(&members, &record).sweep().is_empty(), "{when}");
            split.right(&members, &format!("{when}, swept"));
            split.stands_in(&urls, &record, at);
        }
    }
}

#[test]
fn a_raised_group_count_leaves_a_split_dataset_in_its_database() {
    raised("lake-up-a", [2, 3, 4], [(2, 1), (3, 2), (4, 2)], (1, 1));
    raised("lake-up-b", [3, 4, 5], [(3, 2), (4, 3), (5, 3)], (2, 0));
}

/// The databases raised 2 to 3: a split dataset stays in database 0, which
/// its group no longer writes, written and read rightly. A half is refused
/// another split there, and refused a move home, until it is moved by hand
/// to a group of that database: then it is split again.
#[test]
fn a_raised_database_count_leaves_a_split_dataset_which_moves_by_hand_to_split_again() {
    clocked();
    let urls = databases(3);
    let record = recorded("lake-heldraise", &urls[..2], 3);
    let first = all(&urls[..2], 3, &record);
    let mut split = Halves::split("lake-heldraise", owned("heldup", &[(3, 2)]), &first[2].lake);
    drop(first);
    migrated(&record, &urls, 3);
    let members = all(&urls, 3, &record);
    let mover = mover(&members, &record);
    split.right(&members, "raised");
    let said = Said::while_(|| {
        assert!(mover.sweep().is_empty());
        assert!(mover.sweep().is_empty(), "a second sweep moves neither");
    });
    // One line for each half, not one for each sweep.
    for range in &split.ranges {
        let lines: Vec<&String> = said.iter().filter(|line| line.contains(range)).collect();
        assert_eq!(lines.len(), 1, "{said:?}");
        says(
            lines[0],
            &[
                "stays in database 0, written and read there by writer group 2",
                "by hand it may move to writer group 0, of the same database",
            ],
        );
    }
    split.right(&members, "raised, swept");
    split.stands_in(&urls, &record, (2, 0));
    let child = split.ranges[0].clone();
    let again = members[2]
        .lake
        .split_partition(&child, "admin-1", "again", 50_000);
    let Err(StoreError::FailedPrecondition { words, .. }) = again else {
        panic!("{again:?}")
    };
    says(
        &words,
        &[
            "is not split",
            "move it by hand to writer group 0, of database 0, and split it there",
        ],
    );
    let home = asked(&mover, &child, 2).unwrap_err();
    says(
        &home.words,
        &[
            "is in database 0; writer group 2 writes database 2",
            "it may move to writer group 0",
        ],
    );
    by_hand(&mover, &child, 0);
    split.right(&members, "a half beside where it is");
    members[0]
        .lake
        .split_partition(&child, "admin-1", "again", 60_000)
        .unwrap();
    split.right(&members, "split again");
}

/// Groups lowered 3 to 2 before the going group's halves are moved: their
/// writes are taken by the group the count places them in (Addition 3; DL
/// 2026-12-24 22:37, 3), which `holds` an item of its own or none. Their
/// heads are then above the token the record routes a read by, so a read of
/// either is refused, as a move of it is, naming why and the way back (DL
/// 2026-12-24 23:16, 1); the count raised to 3 again, both are written and
/// read rightly, and moved and lowered as the words say.
fn lowered(tag: &str, holds: bool) {
    clocked();
    let urls = databases(2);
    let record = recorded(tag, &urls, 3);
    let first = all(&urls, 3, &record);
    let mut split = Halves::split(tag, owned("heldlow", &[(3, 2), (2, 1)]), &first[2].lake);
    if holds {
        let mine = owned("heldmine", &[(3, 1), (2, 1)]);
        first[1]
            .lake
            .record(&mine, vec![trade(&mine, "o0", "BTC-USD", 10)], 1_000)
            .unwrap();
    }
    drop(first);
    migrated(&record, &urls, 2);
    let way_back = [
        "is writer group 2's in database 0, and the lake has 2 writer group(s)",
        "the count was lowered while group 2 held it",
        "set lake.writerGroups to 3 or more again",
        "move the range by hand to writer group 0, of the same database, then lower the count",
    ];
    for start in 0..2 {
        let members = all(&urls, 2, &record);
        let mover = mover(&members, &record);
        let said = Said::while_(|| {
            assert!(mover.sweep().is_empty(), "start {start}");
            assert!(mover.sweep().is_empty(), "start {start}");
        });
        for range in &split.ranges {
            let lines: Vec<&String> = said.iter().filter(|line| line.contains(range)).collect();
            assert_eq!(lines.len(), 1, "{said:?}");
            says(lines[0], &way_back);
            for target in 0..2 {
                says(&asked(&mover, range, target).unwrap_err().words, &way_back);
            }
        }
        // The placed group's writer holds no pair for a database it wrote
        // nothing in: its next look raises there (M2 4.6).
        let looks = |refused: &StoreError| {
            holds
                && refused
                    .to_string()
                    .contains(meridian_changes::timeline::NOT_GOOD_HERE)
        };
        for done in split.written_or(&members, &looks) {
            let done = done.expect("taken by the group the count places it in");
            assert_eq!((done.recorded, done.restated), (1, 1), "start {start}");
        }
        for member in &members {
            for subject in &split.subjects {
                let read = latest_keys(&member.lake, &split.dataset, subject);
                let refused = read.expect_err("read under a token it was not routed by");
                says(&refused.to_string(), &way_back);
            }
        }
        split.stands_in(&urls, &record, (2, 0));
    }
    migrated(&record, &urls, 3);
    let members = all(&urls, 3, &record);
    split.right(&members, "three again");
    let mover_ = mover(&members, &record);
    assert!(mover_.sweep().is_empty());
    split.right(&members, "three again, swept");
    for range in split.ranges.clone() {
        by_hand(&mover_, &range, 0);
    }
    split.right(&members, "three again, moved");
    drop((mover_, members));
    migrated(&record, &urls, 2);
    split.right(&all(&urls, 2, &record), "lowered again");
}

#[test]
fn a_half_past_a_lowered_count_is_written_by_its_placed_group_and_read_once_it_is_raised() {
    lowered("lake-heldwrite", true);
}

#[test]
fn a_half_whose_reads_a_lowered_count_refuses_says_the_way_back_which_recovers_it() {
    lowered("lake-heldread", false);
}

/// A half past a lowered count, written by the group the count places it
/// in, is read again at the lowered count once the record's seed has brought
/// its row to its head's token; and refused again from that group's next
/// raise until the next seed.
#[test]
fn a_half_past_a_lowered_count_is_read_once_the_record_is_seeded() {
    clocked();
    let urls = databases(2);
    let record = recorded("lake-heldseeded", &urls, 3);
    let first = all(&urls, 3, &record);
    let dataset = owned("heldseeded", &[(3, 2), (2, 1)]);
    let mut split = Halves::split("lake-heldseeded", dataset, &first[2].lake);
    drop(first);
    migrated(&record, &urls, 2);
    for start in 0..2 {
        let members = all(&urls, 2, &record);
        let looks = |refused: &StoreError| {
            refused
                .to_string()
                .contains(meridian_changes::timeline::NOT_GOOD_HERE)
        };
        for done in split.written_or(&members, &looks) {
            let done = done.expect("taken by the group the count places it in");
            assert_eq!((done.recorded, done.restated), (1, 1), "start {start}");
        }
        for member in &members {
            for subject in &split.subjects {
                let read = latest_keys(&member.lake, &split.dataset, subject);
                let refused = read.expect_err("read above its row's token");
                let named = [
                    "is above the token the ownership record holds for it",
                    "an upgrade's migrate seeds the record at this count",
                    "set lake.writerGroups to 3 or more again",
                ];
                says(&refused.to_string(), &named);
            }
        }
        migrated(&record, &urls, 2);
        split.right(&members, &format!("start {start}, seeded"));
        split.stands_in(&urls, &record, (2, 0));
    }
}

/// A half's move to the going group switched in the record, its open lost
/// with a failover, and the count lowered: the open is owed to a group past
/// the count from a copy whole at its close, which a range never split is
/// moved on from. The count places this one in another database, where no
/// half goes: left let go where it is, naming the way back, by the sweep and
/// a move asked for alike, and opened there once the count is raised.
#[test]
fn a_half_whose_open_is_owed_past_a_lowered_count_is_moved_on_to_no_other_database() {
    clocked();
    let urls = databases(2);
    let record = recorded("lake-heldowed", &urls, 3);
    let first = all(&urls, 3, &record);
    let dataset = owned("heldowed", &[(3, 2), (2, 1)]);
    let mut split = Halves::split("lake-heldowed", dataset, &first[2].lake);
    let half = split.ranges[0].clone();
    let mover_ = mover(&first, &record);
    by_hand(&mover_, &half, 0);
    by_hand(&mover_, &half, 2);
    drop(mover_);
    drop(first);
    let switched = now(&record, &half).item_epoch.expect("switched") as i64;
    let mut client = postgres::Client::connect(&urls[0], postgres::NoTls).unwrap();
    let lost = "UPDATE lake_partition SET state = 'let-go', writer_group = 0, epoch = $2
                 WHERE dataset = $1";
    assert_eq!(client.execute(lost, &[&half, &(switched - 1)]).unwrap(), 1);
    migrated(&record, &urls, 2);
    let members = all(&urls, 2, &record);
    let mover_ = mover(&members, &record);
    assert!(mover_.sweep().is_empty());
    let asked = mover_.run(&half, 1, &Asked::default());
    says(
        &format!("{asked:?}"),
        &[
            "is writer group 2's in database 0, and the lake has 2 writer group(s)",
            "set lake.writerGroups to 3 or more again",
        ],
    );
    let row = now(&record, &half);
    assert_eq!((row.writer_group, row.database), (2, Some(0)));
    let there = members[0].stores[1].range_tip(&half).unwrap();
    assert!(there.is_none(), "copied to the other database: {there:?}");
    drop((mover_, members));
    migrated(&record, &urls, 3);
    let members = all(&urls, 3, &record);
    mover(&members, &record).sweep();
    split.right(&members, "three again, swept");
}

/// Groups 3 to 2 as the words say to do it: each half moved by hand to a
/// staying group of its database, then the count lowered. Right at each
/// start and sweep, by both members, and split again after.
#[test]
fn a_split_dataset_moved_beside_where_it_is_before_the_count_is_lowered_is_right_after() {
    clocked();
    let urls = databases(2);
    let record = recorded("lake-drain", &urls, 3);
    let first = all(&urls, 3, &record);
    // Its owner by the lowered count is group 1, of database 1.
    let dataset = owned("drain", &[(3, 2), (2, 1)]);
    let mut split = Halves::split("lake-drain", dataset, &first[2].lake);
    let mover_ = mover(&first, &record);
    for range in split.ranges.clone() {
        by_hand(&mover_, &range, 0);
    }
    split.right(&first, "drained");
    drop((mover_, first));
    for start in 0..3 {
        migrated(&record, &urls, 2);
        let members = all(&urls, 2, &record);
        split.right(&members, &format!("start {start}"));
        assert!(mover(&members, &record).sweep().is_empty());
        split.right(&members, &format!("start {start}, swept"));
        split.stands_in(&urls, &record, (0, 0));
        if start == 2 {
            members[0]
                .lake
                .split_partition(&split.ranges[0], "admin-1", "again", 90_000)
                .unwrap();
            split.right(&members, "split again");
        }
    }
}

/// The messages logged on this thread, kept.
#[derive(Clone, Default)]
struct Said(Arc<Mutex<Vec<String>>>);

impl Said {
    fn while_(run: impl FnOnce()) -> Vec<String> {
        let said = Self::default();
        tracing::subscriber::with_default(said.clone(), run);
        let lines = said.0.lock().unwrap().clone();
        lines
    }
}

impl tracing::Subscriber for Said {
    fn enabled(&self, at: &tracing::Metadata<'_>) -> bool {
        *at.level() <= tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Message(String);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        self.0.lock().unwrap().push(message.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// A move by hand whose check one of the lake's databases does not answer:
/// refused UNAVAILABLE with a retry-after, nothing recorded, and answered
/// asked again of one that does. What asking again does not end, a relation
/// the database does not have, has none.
#[test]
fn a_move_checked_with_a_database_silent_is_told_when_to_ask_again() {
    clocked();
    let urls = databases(2);
    let record = recorded("lake-told", &urls, 2);
    let members = all(&urls, 2, &record);
    let whole = owned("told", &[(2, 0)]);
    let row = vec![trade(&whole, "t0", "BTC-USD", 10)];
    members[0].lake.record(&whole, row, 1_000).unwrap();
    let status = |refused: &Refused| {
        let said = refused.on_the_bus();
        let (status, ..) = meridian_bus::read_refusal_status(&said).expect(&said);
        assert_eq!(status, meridian_bus::RefusalStatus::Unavailable, "{said}");
        meridian_bus::refusal_retry_after(&said)
    };
    let silence = Silence::before(&urls[0]);
    let reached = [silence.through(&urls[0]), urls[1].to_string()];
    let stores = stores_of(&reached, Groups::new(0, 2).unwrap(), 2);
    // Never dropped: a session with a server that never answers waits for
    // it as it ends.
    std::mem::forget(stores.clone());
    let groups = stores[0].groups();
    let over = Mover::new(stores, groups, Settings::default(), Arc::new(SystemClock))
        .through_record(opener(&record), Arc::clone(&members[0].seated));
    silence.falls();
    let refused = asked(&over, &whole, 1).unwrap_err();
    assert_eq!(status(&refused), Some(1), "{refused:?}");
    let mover = mover(&members, &record);
    let run = |sql: &str| {
        let mut client = postgres::Client::connect(&urls[0], postgres::NoTls).unwrap();
        client.batch_execute(sql).unwrap();
    };
    run("ALTER TABLE lake_partition RENAME TO lake_partition_away");
    let refused = asked(&mover, &whole, 1).unwrap_err();
    run("ALTER TABLE lake_partition_away RENAME TO lake_partition");
    assert!(refused.words.contains("[sqlstate 42P01]"), "{refused:?}");
    assert_eq!(status(&refused), None, "{refused:?}");
    assert_eq!(asked(&mover, &whole, 1), Ok(0), "asked once it answers");
}
