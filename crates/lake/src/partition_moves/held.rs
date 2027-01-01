//! The hold on a split dataset's ranges: none is moved to another database
//! (ruled 2026-12-23). A split leaves a key's earlier versions in the range
//! it split; moved to another database, the range split off is read there
//! while what it came from is read where it stayed, and each database
//! chooses the version in force from the part it holds. Moves within a
//! database, and every move of a dataset never split, go on.
//!
//! Held at the mover -- a move by hand refused by name ([`Mover::check`]),
//! a move by a changed count not made ([`Mover::rebalance`]) -- and never
//! at the store, whose copy and switch are as they were. A move whose
//! source let the range go already is finished: held there, nothing would
//! write it.
//!
//! Lifted only with these, each reached by nothing while it stands: a key
//! read by business date and latest alone with the dataset's halves in two
//! databases, and refused by name, never short, where one is silent; the
//! hot layer not left short where a write was recorded in one of the two; a
//! follower's catch-up read naming the parent; a routed write that is held
//! remembering that an earlier try of it recorded a part, and one recorded
//! in part never answered as refused for load.
// INTERIM(v32): a split dataset's ranges are not moved between databases, so one dataset's halves can't sit in two and a changed count leaves them where they are; the cluster check's second-database class kills no lake database that holds a split's range, as both halves stay in the first; a half away from its group's home can't be split again until it is moved by hand to a group of the database it is in; a lake whose split range was moved between databases by an earlier release is not mended by this and still reads wrongly, until v32 item 2's stage 2 reads each key in one database

use meridian_changes::databases::of_group;

use super::{Mover, Silent};
use crate::store::Result;

/// Whether `partition` came of a split.
pub(crate) fn of_a_split(partition: &str) -> bool {
    crate::range::dataset_of(partition) != partition
}

/// "writer group 0", "writer groups 0 and 2": the groups of `groups` but
/// `not` that write database `d` of `databases`, to which a held range
/// there may move; none where there is none.
fn let_through(d: u32, groups: u32, databases: u32, not: Option<u32>) -> Option<String> {
    let homed: Vec<String> = (0..groups)
        .filter(|group| of_group(*group, databases) == d && Some(*group) != not)
        .map(|group| group.to_string())
        .collect();
    match homed.as_slice() {
        [] => None,
        [one] => Some(format!("writer group {one}")),
        [rest @ .., last] => Some(format!("writer groups {} and {last}", rest.join(", "))),
    }
}

/// Why `partition`, a split dataset's range that writer group `group` holds
/// in database `d`, is refused where the lake has `groups` groups and
/// `group` is not one of them; and the way back.
pub(crate) fn past_the_count(
    partition: &str,
    (group, d): (u32, u32),
    groups: u32,
    databases: u32,
) -> String {
    let to = let_through(d, groups, databases, None).unwrap_or_else(|| "a group that stays".into());
    format!(
        "range {partition} is writer group {group}'s in database {d}, and the lake has {groups} \
         writer group(s), numbered from 0: the count was lowered while group {group} held it, \
         and a split dataset's range is not moved to another database. Next: set \
         lake.writerGroups to {} or more again, move the range by hand to {to}, of the same \
         database, then lower the count",
        group + 1
    )
}

/// The words after a split refused because `partition`, of a split itself,
/// stands in database `d` and its writer group writes another.
pub(crate) fn split_where_it_is(partition: &str, d: u32, groups: u32, databases: u32) -> String {
    match let_through(d, groups, databases, None) {
        Some(to) if of_a_split(partition) => {
            format!(". Next: move it by hand to {to}, of database {d}, and split it there")
        }
        _ => String::new(),
    }
}

impl Mover {
    /// The writer group and database a split dataset's range is open in,
    /// where that database is not its group's: a changed count left it
    /// there.
    pub(super) fn held_away(
        &self,
        partition: &str,
        silent: &mut Silent,
    ) -> Result<Option<(u32, usize)>> {
        if !of_a_split(partition) {
            return Ok(None);
        }
        let Some((_, d)) = self.misplaced(partition, silent)? else {
            return Ok(None);
        };
        Ok(self.stores[d]
            .range_tip(partition)?
            .filter(|tip| !tip.let_go)
            .and_then(|tip| tip.writer_group)
            .map(|group| (group, d)))
    }

    /// The words refusing `partition`, writer group `from`'s in database
    /// `at`, a move by hand to `target`: none where it may move there.
    pub(super) fn not_to_another(
        &self,
        partition: &str,
        (from, at): (u32, u32),
        target: u32,
    ) -> Option<String> {
        let databases = self.stores.len() as u32;
        let there = of_group(target, databases);
        if !of_a_split(partition) || there == at {
            return None;
        }
        let may = match let_through(at, self.groups.count(), databases, Some(from)) {
            Some(to) => format!("it may move to {to}, of database {at}"),
            None => format!("no other writer group writes database {at}"),
        };
        Some(format!(
            "{partition} came of a split of {} and is in database {at}; writer group {target} \
             writes database {there}. A split dataset's range is not moved to another database, \
             where its keys would be read without their versions from before the split: {may}. A \
             dataset never split moves to any group",
            crate::range::dataset_of(partition)
        ))
    }

    /// [`Self::left_where_it_is`] of a range open in database `at`, away
    /// from the home of `owner`, its group at the count now. Not read, it
    /// is left too: the next sweep reads it again.
    pub(super) fn left_away(
        &self,
        partition: &str,
        (owner, at): (u32, usize),
        silent: &mut Silent,
    ) -> bool {
        match self.held_away(partition, silent) {
            Ok(held) => {
                let of = held.map_or(owner, |(group, _)| group);
                self.left_where_it_is(partition, (of, at as u32), owner)
            }
            Err(failed) => {
                tracing::warn!(partition, %failed, "a range's databases were not read");
                true
            }
        }
    }

    /// Whether `partition`, open in database `at`, is left there rather
    /// than moved to writer group `to` by a changed count, `of` the group
    /// that has it. Said once for each range and reason, by one mover.
    pub(super) fn left_where_it_is(&self, partition: &str, (of, at): (u32, u32), to: u32) -> bool {
        let databases = self.stores.len() as u32;
        let groups = self.groups.count();
        let there = of_group(to, databases);
        if !of_a_split(partition) || there == at {
            return false;
        }
        let words = if of >= groups {
            past_the_count(partition, (of, at), groups, databases)
        } else {
            let may = let_through(at, groups, databases, Some(of)).map_or_else(
                || format!("no other writer group writes database {at}"),
                |may| format!("by hand it may move to {may}, of the same database"),
            );
            format!(
                "range {partition} stays in database {at}, written and read there by writer \
                 group {of}: the count of writer groups or databases changed and places it in \
                 database {there}, and a split dataset's range is not moved to another database; \
                 {may}"
            )
        };
        if self
            .held_said
            .lock()
            .expect("moves poisoned")
            .insert(words.clone())
        {
            tracing::warn!(partition, group = of, database = at, "{words}");
        }
        true
    }
}
