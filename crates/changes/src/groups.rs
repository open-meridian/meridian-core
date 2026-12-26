//! Writer groups (step 3d; spec/a-deployment-scales-out-and-fails-over-by-
//! configuration sections 6.1, 6.3 and 6.7): a store's partitions owned by
//! `lake.writerGroups` or `bor.writerGroups` groups, each with its own
//! writer, standby and lease.
//!
//! **Ownership by rendezvous hashing** (highest random weight): a partition
//! belongs to the group whose weight for it is highest, the weight the first
//! eight bytes of SHA-256 over `<partition>/<group>`. A count raised or
//! lowered moves only the partitions whose highest weight was the group
//! added or removed; `hash mod N` would move nearly all (Kafka's and NATS's
//! warning). `control` is always group 0's, whatever the count.
//!
//! With one group, the default, group 0 owns every partition and no act is
//! another group's.

pub use meridian_bus::routing::range::{dataset_of, parse};
use sha2::{Digest, Sha256};

/// This member's writer group (`MERIDIAN_WRITER_GROUP`, approved
/// 2026-11-12): 0 where the chart says nothing.
pub const GROUP_VAR: &str = "MERIDIAN_WRITER_GROUP";

/// Its store's count of writer groups (`MERIDIAN_WRITER_GROUPS`, from
/// `lake.writerGroups` or `bor.writerGroups`): 1 where the chart says
/// nothing.
pub const COUNT_VAR: &str = "MERIDIAN_WRITER_GROUPS";

/// Why a writer took its group's partitions over at start, unled by a
/// lease: they were assigned to its group -- the store's count of groups
/// changed -- and held at an epoch not its group's alone.
pub const ASSIGNED: &str = "the writer group's partitions were assigned to it";

/// The most writer groups a store takes: more than a deployment's writers
/// would ever need, and a count CI does not test is never offered.
pub const MOST: u32 = 64;

/// Where a member last found its store's partitions assigned (step 3d;
/// ruled 2026-11-14): each partition's `writer_group` column as read, by
/// partition name. Shared by every copy of one [`Groups`], so one member's
/// stores and its router see one view; never by two made apart, so two
/// members in one process -- tests' -- keep their own.
type Assigned = std::sync::RwLock<View>;

/// A member's view: each partition's group by name, and each lake dataset's
/// ranges named apart from it (`<dataset>/<lo>-<hi>`), so a write finds its
/// dataset's ranges without reading every partition's name.
#[derive(Debug, Default)]
struct View {
    by_partition: std::collections::HashMap<String, u32>,
    ranges: std::collections::HashMap<String, std::collections::BTreeSet<String>>,
    /// The token each partition was last read under, where one was read.
    tokens: std::collections::HashMap<String, crate::token::Token>,
    /// The database the ownership record named for each partition when last
    /// read, where it named one.
    databases: std::collections::HashMap<String, u32>,
    /// How many times each lake dataset's ranges (or the dataset itself)
    /// changed group in this view: what a cache of its rows is kept by.
    changed: std::collections::HashMap<String, u64>,
}

impl View {
    /// `partition`'s writer group as just read. Named for another group than
    /// before, the database held for it is let go: where that group's take
    /// or move put it is not known until the record is read again.
    fn assign(&mut self, partition: &str, group: Option<u32>) {
        match group {
            Some(group) => {
                // Its first naming too (none before): it was its
                // rendezvous owner's by no name, and a move named it.
                if self.by_partition.insert(partition.to_string(), group) != Some(group) {
                    self.databases.remove(partition);
                    let dataset = dataset_of_range(partition).unwrap_or(partition).to_string();
                    *self.changed.entry(dataset).or_default() += 1;
                }
                if let Some(dataset) = dataset_of_range(partition) {
                    if !self
                        .ranges
                        .get(dataset)
                        .is_some_and(|ranges| ranges.contains(partition))
                    {
                        self.ranges
                            .entry(dataset.to_string())
                            .or_default()
                            .insert(partition.to_string());
                    }
                }
            }
            None => {
                if self.by_partition.remove(partition).is_some() {
                    self.databases.remove(partition);
                    let dataset = dataset_of_range(partition).unwrap_or(partition).to_string();
                    *self.changed.entry(dataset).or_default() += 1;
                }
            }
        }
    }
}

/// The dataset a lake range's ID names (`<dataset>/<lo>-<hi>`); none for any
/// other partition.
fn dataset_of_range(partition: &str) -> Option<&str> {
    let (dataset, range) = partition.rsplit_once('/')?;
    let (lo, hi) = range.split_once('-')?;
    let hex = |said: &str| {
        said.len() == 4
            && said
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    };
    (hex(lo) && hex(hi) && !dataset.is_empty()).then_some(dataset)
}

/// A member's writer group and its store's count.
#[derive(Debug, Clone, Copy)]
pub struct Groups {
    mine: u32,
    count: u32,
    /// The assignments this member has read; none with one group, where
    /// group 0 owns everything.
    assigned: Option<&'static Assigned>,
}

impl PartialEq for Groups {
    fn eq(&self, other: &Self) -> bool {
        (self.mine, self.count) == (other.mine, other.count)
    }
}

impl Eq for Groups {}

impl Default for Groups {
    fn default() -> Self {
        Self::one()
    }
}

impl Groups {
    /// One group, which owns every partition: the default.
    pub const fn one() -> Self {
        Self {
            mine: 0,
            count: 1,
            assigned: None,
        }
    }

    /// Group `mine` of `count`; refused where it is not one of them.
    pub fn new(mine: u32, count: u32) -> Result<Self, String> {
        if count == 0 || count > MOST {
            return Err(format!(
                "a store's writer groups are {count}; from 1 to {MOST}"
            ));
        }
        if mine >= count {
            return Err(format!(
                "this member's writer group is {mine}, and its store has {count}: \
                 groups are numbered from 0 below the count"
            ));
        }
        // One view of the assignments for this member's life: a process
        // makes its groups once, and each test its own.
        let assigned = (count > 1).then(|| -> &'static Assigned { Box::leak(Box::default()) });
        Ok(Self {
            mine,
            count,
            assigned,
        })
    }

    /// From what the chart sets: [`GROUP_VAR`] and [`COUNT_VAR`].
    pub fn from_env() -> Result<Self, String> {
        let read = |name: &str, default: u32| -> Result<u32, String> {
            match std::env::var(name) {
                Err(_) => Ok(default),
                Ok(said) if said.trim().is_empty() => Ok(default),
                Ok(said) => said
                    .trim()
                    .parse::<u32>()
                    .map_err(|_| format!("{name} is {said:?}; a whole number")),
            }
        };
        Self::new(read(GROUP_VAR, 0)?, read(COUNT_VAR, 1)?)
    }

    /// This member's group.
    pub fn mine(&self) -> u32 {
        self.mine
    }

    /// The store's count of groups.
    pub fn count(&self) -> u32 {
        self.count
    }

    /// Whether the store has more than one group: only then is any act
    /// another group's.
    pub fn several(&self) -> bool {
        self.count > 1
    }

    /// The group that owns `partition`: the one its `writer_group` names,
    /// as last read (step 3d; ruled 2026-11-14), else its rendezvous owner.
    pub fn owner(&self, partition: &str) -> u32 {
        self.owner_by(partition, partition)
    }

    /// The group that owns `partition`: the one assigned to it, else the
    /// rendezvous owner of `hashed` -- a lake range's dataset, whose ranges
    /// stay with its group until moved.
    pub fn owner_by(&self, partition: &str, hashed: &str) -> u32 {
        if partition == crate::CONTROL {
            return 0;
        }
        self.assigned(partition)
            .unwrap_or_else(|| owner(hashed, self.count))
    }

    /// The group `partition`'s `writer_group` named when last read; none
    /// where it named none, or a group the store no longer has.
    pub fn assigned(&self, partition: &str) -> Option<u32> {
        let assigned = self.assigned?;
        let group = *assigned
            .read()
            .expect("assignments poisoned")
            .by_partition
            .get(partition)?;
        (group < self.count).then_some(group)
    }

    /// `row` where it names its item's writer: none where the group it names
    /// is past the count. That item is written by the group the count places
    /// it in ([`Groups::owner_by`]), and the row's token is not that group's:
    /// what the owner map says of it (migration 0050).
    pub fn naming<'a>(
        &self,
        row: Option<&'a crate::assignment::Assigned>,
    ) -> Option<&'a crate::assignment::Assigned> {
        row.filter(|row| row.writer_group < self.count)
    }

    /// `partition` counted as changed though its writer group reads the
    /// same: the record names it under another token than at the last look,
    /// so it left and came back between the two, and what is held of it is
    /// from before (M2 section 5, rule 5).
    pub fn reassigned(&self, partition: &str) {
        let Some(assigned) = self.assigned else {
            return;
        };
        let dataset = dataset_of_range(partition).unwrap_or(partition).to_string();
        let mut assigned = assigned.write().expect("assignments poisoned");
        *assigned.changed.entry(dataset).or_default() += 1;
    }

    /// The token `partition` was last read under: what a read is routed by
    /// (M2 section 5, rule 2). None where this member has read none.
    pub fn token(&self, partition: &str) -> Option<crate::token::Token> {
        let assigned = self.assigned?.read().expect("assignments poisoned");
        assigned.tokens.get(partition).copied()
    }

    /// `partition`'s token as just read, or none: held until the next look,
    /// a writer group assigned meanwhile included, so a read routed by what
    /// is held from before finds another at the head and reads again.
    pub fn hold_token(&self, partition: &str, token: Option<crate::token::Token>) {
        let Some(assigned) = self.assigned else {
            return;
        };
        let mut assigned = assigned.write().expect("assignments poisoned");
        match token {
            Some(token) => assigned.tokens.insert(partition.to_string(), token),
            None => assigned.tokens.remove(partition),
        };
    }

    /// `partition`'s `writer_group` as just read: `group`, or none (the
    /// rendezvous owner). What a member does at start, on its sweep, and on
    /// every write handed back to it by the group the column names.
    pub fn assign(&self, partition: &str, group: Option<u32>) {
        let Some(assigned) = self.assigned else {
            return;
        };
        let mut assigned = assigned.write().expect("assignments poisoned");
        assigned.assign(partition, group);
    }

    /// `partition`'s writer group and database as the ownership record names
    /// them, read together and held together until the next look.
    pub fn place(&self, partition: &str, group: u32, database: Option<u32>) {
        let Some(assigned) = self.assigned else {
            return;
        };
        let mut assigned = assigned.write().expect("assignments poisoned");
        assigned.assign(partition, Some(group));
        match database {
            Some(database) => assigned.databases.insert(partition.to_string(), database),
            None => assigned.databases.remove(partition),
        };
    }

    /// The database the ownership record named for `partition` when last
    /// read (M2 2.2, "per-item database"). None where it named none, holds
    /// no row of it, or its writer group was found to be another since.
    pub fn database(&self, partition: &str) -> Option<u32> {
        let assigned = self.assigned?.read().expect("assignments poisoned");
        assigned.databases.get(partition).copied()
    }

    /// How many times lake dataset `dataset`'s ranges changed group in
    /// this member's view: a cache of its rows taken at another count is
    /// stale (step 3d).
    pub fn changes_of(&self, dataset: &str) -> u64 {
        self.assigned.map_or(0, |assigned| {
            assigned
                .read()
                .expect("assignments poisoned")
                .changed
                .get(dataset)
                .copied()
                .unwrap_or(0)
        })
    }

    /// The ranges split from lake dataset `dataset` this member has read,
    /// open and closed, each with the group named its owner (or its
    /// dataset's rendezvous owner): none where the dataset is whole, as
    /// last read (step 3d; ruling 2, 2026-11-14).
    pub fn ranges_of(&self, dataset: &str) -> Vec<(String, u32)> {
        let Some(assigned) = self.assigned else {
            return Vec::new();
        };
        let view = assigned.read().expect("assignments poisoned");
        let Some(ranges) = view.ranges.get(dataset) else {
            return Vec::new();
        };
        ranges
            .iter()
            .map(|range| {
                let group = view
                    .by_partition
                    .get(range)
                    .copied()
                    .filter(|group| *group < self.count)
                    .unwrap_or_else(|| owner(dataset, self.count));
                (range.clone(), group)
            })
            .collect()
    }

    /// Whether this member's group owns `partition`.
    pub fn owns(&self, partition: &str) -> bool {
        self.owner(partition) == self.mine
    }

    /// Whether this member's group owns the store's `control` partition:
    /// group 0, which does the store's own work -- its control records, its
    /// sweeps -- and serves its reads.
    pub fn holds_control(&self) -> bool {
        self.mine == 0
    }
}

/// The group of `count` that owns `partition`: `control` group 0's, every
/// other the group of highest weight for it.
pub fn owner(partition: &str, count: u32) -> u32 {
    if count <= 1 || partition == crate::CONTROL {
        return 0;
    }
    (0..count)
        .max_by_key(|group| (weight(partition, *group), std::cmp::Reverse(*group)))
        .unwrap_or(0)
}

/// The group of `count` that writes `item` of `store` where the record names
/// none inside the count: a lake range's by its dataset, whose ranges stay
/// with one group, any other item's by its own name. What its member writes
/// by ([`Groups::owner_by`]), for the owner map to name.
pub fn placed(store: &str, item: &str, count: u32) -> u32 {
    match store {
        "lake" => owner(dataset_of(item), count),
        _ => owner(item, count),
    }
}

/// A partition's weight for a group: the first eight bytes of SHA-256 over
/// `<partition>/<group>`, a constant of the product.
fn weight(partition: &str, group: u32) -> u64 {
    let digest = Sha256::digest(format!("{partition}/{group}").as_bytes());
    let mut first = [0u8; 8];
    first.copy_from_slice(&digest[..8]);
    u64::from_be_bytes(first)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_group_owns_every_partition_and_control_is_group_zeros() {
        for partition in ["P0", "P1", "coinbase-1:daily", "control"] {
            assert_eq!(owner(partition, 1), 0);
        }
        for count in 2..8 {
            assert_eq!(owner("control", count), 0, "control at {count} groups");
        }
        assert!(Groups::one().owns("P0"));
        assert!(!Groups::one().several());
    }

    #[test]
    fn ownership_is_stable_and_a_group_added_takes_only_partitions_it_wins() {
        // A constant of the product: the book's P0 at two groups is group 1's.
        assert_eq!(owner("P0", 2), 1);
        let partitions: Vec<String> = (0..400).map(|n| format!("dataset-{n}")).collect();
        let at = |count: u32| -> Vec<u32> { partitions.iter().map(|p| owner(p, count)).collect() };
        let (two, three) = (at(2), at(3));
        for (before, after) in two.iter().zip(&three) {
            assert!(
                before == after || *after == 2,
                "a third group moves only what the third group takes"
            );
        }
        // Spread about evenly.
        let ones = two.iter().filter(|g| **g == 1).count();
        assert!((150..250).contains(&ones), "{ones} of 400 at group 1");
    }

    /// What the owner map names past a lowered count is what a member
    /// writes by: a range by its dataset, as [`Groups::owner_by`] is asked.
    #[test]
    fn an_item_is_placed_as_its_member_places_it() {
        for n in 0..32 {
            let dataset = format!("feed-{n}:daily");
            let range = format!("{dataset}/0000-7fff");
            for count in 1..=4 {
                let groups = Groups::new(0, count).unwrap();
                assert_eq!(
                    placed("lake", &range, count),
                    groups.owner_by(&range, dataset_of(&range)),
                );
                assert_eq!(placed("lake", &dataset, count), owner(&dataset, count));
                assert_eq!(placed("bor", &range, count), groups.owner(&range));
            }
        }
        assert_eq!(placed("lake", crate::CONTROL, 4), 0);
    }

    #[test]
    fn a_group_outside_its_count_is_refused() {
        assert!(Groups::new(2, 2).is_err());
        assert!(Groups::new(0, 0).is_err());
        assert!(Groups::new(0, MOST + 1).is_err());
        let g = Groups::new(1, 2).unwrap();
        assert!(g.owns("P0") && !g.owns("control") && !g.holds_control());
    }

    #[test]
    fn an_assignment_read_decides_the_owner_and_each_member_keeps_its_own() {
        let (one, other) = (Groups::new(0, 2).unwrap(), Groups::new(1, 2).unwrap());
        assert_eq!(one.owner("P0"), 1);
        let copy = one;
        copy.assign("P0", Some(0));
        assert_eq!(one.owner("P0"), 0, "a copy shares its member's view");
        assert_eq!(other.owner("P0"), 1, "another member's view is its own");
        // A range unassigned is its dataset's group's; assigned, its own.
        let dataset = "dataset-7";
        let range = "dataset-7/8000-ffff";
        assert_eq!(one.owner_by(range, dataset), owner(dataset, 2));
        one.assign(range, Some(1 - owner(dataset, 2)));
        assert_eq!(one.owner_by(range, dataset), 1 - owner(dataset, 2));
        // A group the store no longer has is no assignment; nor is control.
        one.assign("P1", Some(5));
        assert_eq!(one.owner("P1"), owner("P1", 2));
        one.assign("control", Some(1));
        assert_eq!(one.owner("control"), 0);
        one.assign("P0", None);
        assert_eq!(one.owner("P0"), 1);
        // One group assigns nothing.
        Groups::one().assign("P0", Some(0));
        assert_eq!(Groups::one().assigned("P0"), None);
    }

    #[test]
    fn a_partitions_first_naming_is_counted_as_a_change_of_its_owner() {
        let one = Groups::new(0, 2).unwrap();
        assert_eq!(one.changes_of("P2"), 0);
        // Named for the first time, whichever group: it may have been
        // another's and back since it was last read, unnamed.
        one.assign("P2", Some(owner("P2", 2)));
        assert_eq!(one.changes_of("P2"), 1);
        one.assign("P2", Some(owner("P2", 2)));
        assert_eq!(one.changes_of("P2"), 1, "read again, the same: no change");
        one.assign("P2", Some(1 - owner("P2", 2)));
        assert_eq!(one.changes_of("P2"), 2);
        one.assign("P2", None);
        assert_eq!(one.changes_of("P2"), 3);
        // A lake range's, counted on its dataset.
        one.assign("a:b/0000-7fff", Some(1));
        assert_eq!(one.changes_of("a:b"), 1);
    }

    #[test]
    fn a_datasets_ranges_are_found_by_its_name_alone() {
        let one = Groups::new(0, 2).unwrap();
        assert!(one.ranges_of("a:b").is_empty());
        one.assign("a:b", Some(0));
        one.assign("a:b/0000-7fff", Some(1));
        one.assign("a:b/8000-ffff", Some(0));
        one.assign("a:bc/0000-7fff", Some(1));
        one.assign("P3", Some(1));
        assert_eq!(
            one.ranges_of("a:b"),
            vec![
                ("a:b/0000-7fff".to_string(), 1),
                ("a:b/8000-ffff".to_string(), 0)
            ]
        );
        // A range let go of is its dataset's group's again.
        one.assign("a:b/0000-7fff", None);
        assert_eq!(one.ranges_of("a:b")[0].1, owner("a:b", 2));
    }

    #[test]
    fn a_partitions_database_is_held_until_its_group_changes() {
        let one = Groups::new(0, 2).unwrap();
        assert_eq!(one.database("P2"), None);
        one.place("P2", 1, Some(2));
        assert_eq!((one.owner("P2"), one.database("P2")), (1, Some(2)));
        one.assign("P2", Some(1));
        assert_eq!(one.database("P2"), Some(2), "the same group read again");
        one.assign("P2", Some(0));
        assert_eq!(one.database("P2"), None, "another group's: not known");
        one.place("P2", 0, None);
        assert_eq!((one.owner("P2"), one.database("P2")), (0, None));
        Groups::one().place("P2", 0, Some(1));
        assert_eq!(Groups::one().database("P2"), None);
    }
}
