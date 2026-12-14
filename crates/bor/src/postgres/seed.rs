//! The book's half of the ownership record's seed (M2 2.4, 2.5; v32 item
//! 1's stage, part 2): what one of the book's databases holds of its items
//! and its accounts, read by its migrate container and seeded in the record
//! by `meridian_member::record`. The record keeps the greatest epoch across
//! databases and decides, once every database has seeded, that each item
//! has an open head somewhere and each account a partition it holds.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use meridian_changes::account::Placed;
use meridian_changes::assignment::Head;

use super::{entry_of, unavailable, PostgresStore, ENTRY_COLUMNS};
use crate::store::{is_account, Result, CONTROL_PARTITION};

impl PostgresStore {
    /// This database's heads, as items for the record's seed, at `count`
    /// writer groups, this database `database` of `databases` (M2 2.5):
    /// each partition's group its `writer_group`, else its rendezvous owner
    /// at the count; its epoch, -1 for a move's pointer; the takeover's time
    /// that raised it there, where `book_writer_took_over` keeps one.
    ///
    /// Every database of the book holds a head row of every partition
    /// (`make_partitions`): a head no one has written (sequence 0) is this
    /// database's only where it is the home of the group the row names,
    /// and is otherwise left out, as the book's own reads leave it
    /// (`spread::follow_owner`); where it is kept it says so, and a written
    /// head of the item in another database outranks it (v31's furthest
    /// head, `read_owner`). `control` is database 0's alone, group 0's.
    pub fn seed_heads(&self, count: u32, database: u32, databases: u32) -> Result<Vec<Head>> {
        let mut conn = self.conn()?;
        let took: HashMap<i64, i64> = conn
            .query(
                "SELECT epoch, max(at_ns) FROM book_writer_took_over GROUP BY epoch",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        let rows = conn
            .query(
                "SELECT partition, writer_group, epoch, sequence FROM book_partition_head
                  ORDER BY partition",
                &[],
            )
            .map_err(unavailable)?;
        let mut heads = Vec::new();
        for row in rows {
            let partition: String = row.get(0);
            let named: Option<i32> = row.get(1);
            let epoch: i64 = row.get(2);
            let sequence: i64 = row.get(3);
            let group = if partition == CONTROL_PARTITION {
                if database != 0 {
                    continue;
                }
                0
            } else {
                named
                    .and_then(|group| u32::try_from(group).ok())
                    .filter(|group| *group < count)
                    .unwrap_or_else(|| meridian_changes::groups::owner(&partition, count))
            };
            let pointer = epoch == meridian_changes::moves::POINTER_EPOCH;
            let home = meridian_changes::databases::of_group(group, databases.max(1)) == database;
            if !pointer && sequence <= 0 && !home && partition != CONTROL_PARTITION {
                continue;
            }
            heads.push(Head {
                valid_from_ns: (!pointer).then(|| took.get(&epoch).copied()).flatten(),
                item: partition,
                writer_group: group,
                epoch,
                written: sequence > 0,
            });
        }
        Ok(heads)
    }

    /// The accounts this database's journals place, for the record's seed
    /// (M2 2.5, 4.5): read from the entries of `partitions` -- those whose
    /// head is open here ([`Self::seed_heads`]) -- by their close and open
    /// entries. An account whose last entry in a partition is not a move's
    /// close is open there: placed there, its valid time its last open
    /// entry's there, else its first entry's (2.4). An account open in no
    /// partition here whose one close was not opened here is placed where
    /// that close names, with no valid time (a gap): the move's open is to
    /// come, or is in another database, which seeds the same partition. An
    /// account open in two partitions is answered in both, for the record
    /// to refuse by name; one with two closes opened nowhere here is
    /// refused here, by name: the seed never guesses which is the later.
    pub fn seed_accounts(&self, partitions: &[String]) -> Result<Vec<Placed>> {
        let mut conn = self.conn()?;
        // Each account's last entry in each partition, and its first's time.
        let mut last: BTreeMap<(String, String), String> = BTreeMap::new();
        for row in conn
            .query(
                "SELECT DISTINCT ON (account_id, partition) account_id, partition, entry_id
                   FROM book_entry WHERE partition = ANY($1)
                  ORDER BY account_id, partition, first_sequence DESC",
                &[&partitions],
            )
            .map_err(unavailable)?
        {
            last.insert((row.get(0), row.get(1)), row.get(2));
        }
        let mut first_at: HashMap<(String, String), i64> = HashMap::new();
        for row in conn
            .query(
                "SELECT DISTINCT ON (account_id, partition) account_id, partition, committed_at_ns
                   FROM book_entry WHERE partition = ANY($1)
                  ORDER BY account_id, partition, first_sequence",
                &[&partitions],
            )
            .map_err(unavailable)?
        {
            first_at.insert((row.get(0), row.get(1)), row.get(2));
        }
        // The moves' close and open entries.
        let mut closes: HashMap<String, (String, String, u64)> = HashMap::new();
        let mut opens: HashMap<(String, String), (u64, i64)> = HashMap::new();
        let mut opened: BTreeSet<(String, String, u64)> = BTreeSet::new();
        for row in conn
            .query(
                &format!(
                    "SELECT {ENTRY_COLUMNS}, committed_at_ns FROM book_entry
                      WHERE partition = ANY($1) AND kind = $2"
                ),
                &[&partitions, &crate::journal::ACCOUNT_MOVED],
            )
            .map_err(unavailable)?
        {
            let entry = entry_of(&row)?;
            let at: i64 = row.get(ENTRY_COLUMNS.split(',').count());
            let Some(moved) = crate::journal::moved_of(&entry) else {
                continue;
            };
            if moved.from_partition == entry.partition {
                closes.insert(
                    entry.entry_id.clone(),
                    (
                        entry.account_id.clone(),
                        moved.to_partition.clone(),
                        moved.closing_sequence,
                    ),
                );
            } else if moved.to_partition == entry.partition {
                opened.insert((
                    entry.account_id.clone(),
                    moved.from_partition.clone(),
                    moved.closing_sequence,
                ));
                let key = (entry.account_id.clone(), entry.partition.clone());
                let latest = opens.entry(key).or_insert((moved.opening_sequence, at));
                if moved.opening_sequence >= latest.0 {
                    *latest = (moved.opening_sequence, at);
                }
            }
        }
        // By account: where it is open, and its closes not opened here.
        let mut open_in: BTreeMap<String, Vec<(String, Option<i64>)>> = BTreeMap::new();
        let mut toward: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for ((account, partition), entry_id) in &last {
            if !is_account(account) {
                continue;
            }
            match closes.get(entry_id) {
                None => {
                    let key = (account.clone(), partition.clone());
                    let at = opens
                        .get(&key)
                        .map(|(_, at)| *at)
                        .or_else(|| first_at.get(&key).copied());
                    open_in
                        .entry(account.clone())
                        .or_default()
                        .push((partition.clone(), at));
                }
                Some((_, to, closing)) => {
                    if !opened.contains(&(account.clone(), partition.clone(), *closing)) {
                        toward.entry(account.clone()).or_default().push(to.clone());
                    }
                }
            }
        }
        let mut placed = Vec::new();
        for (account, open) in &open_in {
            for (partition, at) in open {
                placed.push(Placed {
                    account: account.clone(),
                    partition: partition.clone(),
                    valid_from_ns: *at,
                });
            }
        }
        for (account, targets) in toward {
            if open_in.contains_key(&account) {
                continue;
            }
            if let [to] = targets.as_slice() {
                placed.push(Placed {
                    account,
                    partition: to.clone(),
                    valid_from_ns: None,
                });
            } else {
                return Err(crate::store::StoreError::Invalid(format!(
                    "account seed refused: account {account} is closed toward {} in this \
                     database's journals and opened in none of them here: the seed never \
                     guesses which close is the later",
                    targets.join(" and ")
                )));
            }
        }
        Ok(placed)
    }
}
