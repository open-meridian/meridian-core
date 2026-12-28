//! The book's half of the ownership record's seed (M2 2.4, 2.5; v32 item
//! 1's stage, part 2): what one of the book's databases holds of its items
//! and its accounts, read by its migrate container and seeded in the record
//! by `meridian_member::record`. The record keeps the greatest epoch across
//! databases and decides, once every database has seeded, that each item
//! has an open head somewhere and each account a partition it holds.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use meridian_changes::account::Placed;
use meridian_changes::assignment::Head;
use meridian_changes::groups::Groups;
use meridian_changes::transaction;
use postgres::GenericClient;

use super::{entry_of, owned_in_row, unavailable, PostgresStore, ENTRY_COLUMNS};
use crate::store::{is_account, Result, StoreError, CONTROL_PARTITION};

/// What one of the book's databases holds for the record's seed (M2 2.5):
/// each writer group's epoch, each item's head, each account's partition,
/// each shard fence.
#[derive(Debug, Clone, Default)]
pub struct SeedHeld {
    pub epochs: Vec<(u32, i64)>,
    pub heads: Vec<Head>,
    pub accounts: Vec<Placed>,
    pub shards: Vec<meridian_changes::seat::ShardFence>,
}

impl PostgresStore {
    /// What this database holds for the record's seed, at `count` writer
    /// groups, this database `database` of `databases`: [`Self::seed_epochs`],
    /// [`Self::seed_heads`], the accounts of the partitions whose head is
    /// open here ([`Self::seed_accounts`]) and [`Self::seed_shards`], read in one `REPEATABLE READ`,
    /// read-only transaction: one snapshot of the database, so a writer
    /// committing meanwhile is read wholly or not at all (review-b1-rows-1-2
    /// F2). Read on a connection as the pool gives it: a look that raises
    /// nothing. Refused on a server in recovery, asked in the same snapshot
    /// ([`meridian_changes::timeline::read_on_the_primary`]).
    pub fn seed_held(&self, count: u32, database: u32, databases: u32) -> Result<SeedHeld> {
        let mut conn = self.pool.get().map_err(unavailable)?;
        Self::seed_held_on(&mut conn, count, database, databases)
    }

    /// [`Self::seed_held`] on `session`, a session of the caller's own: a
    /// migrate's seed makes one for every attempt and ends it with the
    /// read. Made again after it was cut off or refused on a standby, a
    /// read on a session a pool kept from the attempt before -- alive, on
    /// a primary since demoted -- would be refused for as long as it lived.
    pub fn seed_held_on(
        session: &mut postgres::Client,
        count: u32,
        database: u32,
        databases: u32,
    ) -> Result<SeedHeld> {
        transaction::read(session, unavailable, |tx| {
            let tx: &mut postgres::Transaction<'_> = tx;
            meridian_changes::timeline::read_on_the_primary(tx).map_err(StoreError::Unavailable)?;
            let epochs = epochs_in(tx, count)?;
            meridian_changes::moves::points::reached("book.seed.read", "seed")
                .map_err(StoreError::Invalid)?;
            let heads = heads_in(tx, count, database, databases)?;
            let open: Vec<String> = heads
                .iter()
                .filter(|head| head.epoch >= 0)
                .map(|head| head.item.clone())
                .collect();
            let accounts = accounts_in(tx, &open)?;
            Ok(SeedHeld {
                epochs,
                heads,
                accounts,
                shards: shards_in(tx)?,
            })
        })
    }

    /// `read` in one `REPEATABLE READ`, read-only transaction.
    fn snapshot<T>(
        &self,
        read: impl FnOnce(&mut postgres::Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut conn = self.pool.get().map_err(unavailable)?;
        transaction::read(&mut conn, unavailable, |tx| read(tx))
    }

    /// This database's heads, as items for the record's seed, at `count`
    /// writer groups, this database `database` of `databases` (M2 2.5):
    /// each partition's group its `writer_group`, else its rendezvous owner
    /// at the count; its epoch, -1 for a head a move let go; the takeover's time
    /// that raised it there, where `book_writer_took_over` keeps one.
    ///
    /// Every database of the book holds a head row of every partition
    /// (`make_partitions`): a head no one has written (sequence 0) is this
    /// database's only where it is the home of the group the row names,
    /// and is otherwise left out; where it is kept it says so, and a written
    /// head of the item in another database outranks it (v31's furthest
    /// head, `read_owner`). `control` is database 0's alone, group 0's.
    pub fn seed_heads(&self, count: u32, database: u32, databases: u32) -> Result<Vec<Head>> {
        self.snapshot(|tx| heads_in(tx, count, database, databases))
    }

    /// The shard fences this database keeps (`book_shard_fence`), for the
    /// record's seed (M2 2.4, 2.5: "the per-group epoch tables and shard
    /// fences included"; ruled 2026-12-14): each (instance, shard) and its
    /// epoch. The record keeps the greatest across stores and databases.
    pub fn seed_shards(&self) -> Result<Vec<meridian_changes::seat::ShardFence>> {
        self.snapshot(|tx| shards_in(tx))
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
        self.snapshot(|tx| accounts_in(tx, partitions))
    }

    /// Each writer group's epoch to seed its seat from, at `count` groups
    /// (M2 2.5; `ownership_seed_seat`): the greatest of the open heads the group
    /// owns in this database (`owned_in_row`) and its own row
    /// (`book_writer_group`; group 0's is the control head). -1 for a group
    /// that holds only heads let go here and no row: reported, not refused
    /// here, since the store's last migrate container decides across its
    /// databases (`ownership_check_seed`). A group holding nothing here is
    /// left out: another of the book's databases seeds it, and the record
    /// keeps the greatest. The record raises a seat to it only where no
    /// take has ever set the seat, and moves its sequence past it either
    /// way: a partition moved into a group stands above that group's seat,
    /// which stays as its last holder took it.
    pub fn seed_epochs(&self, count: u32) -> Result<Vec<(u32, i64)>> {
        self.snapshot(|tx| epochs_in(tx, count))
    }
}

fn shards_in(conn: &mut impl GenericClient) -> Result<Vec<meridian_changes::seat::ShardFence>> {
    Ok(conn
        .query(
            "SELECT instance, shard, epoch FROM book_shard_fence ORDER BY instance, shard",
            &[],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| meridian_changes::seat::ShardFence {
            instance: row.get(0),
            shard: u32::try_from(row.get::<_, i64>(1)).unwrap_or(u32::MAX),
            epoch: row.get(2),
        })
        .collect())
}

fn heads_in(
    conn: &mut impl GenericClient,
    count: u32,
    database: u32,
    databases: u32,
) -> Result<Vec<Head>> {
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
            "SELECT partition, writer_group, epoch, sequence, state FROM book_partition_head
              ORDER BY partition",
            &[],
        )
        .map_err(unavailable)?;
    let mut heads = Vec::new();
    for row in rows {
        let partition: String = row.get(0);
        let named: Option<i32> = row.get(1);
        let sequence: i64 = row.get(3);
        let pointer = row.get::<_, &str>(4) == meridian_changes::moves::LET_GO;
        // A head a move let go is reported at -1, the seed's word for it
        // (`meridian_changes::assignment::seed`), whatever token it keeps.
        let epoch: i64 = if pointer { -1 } else { row.get(2) };
        let named = named
            .and_then(|group| u32::try_from(group).ok())
            .filter(|group| *group < count && partition != CONTROL_PARTITION);
        let group = if partition == CONTROL_PARTITION {
            if database != 0 {
                continue;
            }
            0
        } else {
            named.unwrap_or_else(|| meridian_changes::groups::owner(&partition, count))
        };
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
            named: named.is_some(),
        });
    }
    Ok(heads)
}

fn accounts_in(conn: &mut impl GenericClient, partitions: &[String]) -> Result<Vec<Placed>> {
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
                 guesses which close is the later. Nothing from this database is written in \
                 the record. Next: read the account's entries in each of the book's databases \
                 (`book_entry`, its `meridian.v1.AccountMoved` entries) and report this \
                 message with them. To go back to the release before, restore a backup taken \
                 before this upgrade (`meridian restore`)",
                targets.join(" and ")
            )));
        }
    }
    Ok(placed)
}

fn epochs_in(conn: &mut impl GenericClient, count: u32) -> Result<Vec<(u32, i64)>> {
    let heads = conn
        .query(
            // A head a move let go reads -1, the seed's word for it
            // (`meridian_changes::assignment::seed`).
            "SELECT partition, writer_group,
                    CASE WHEN state = 'let-go' THEN -1 ELSE epoch END
               FROM book_partition_head",
            &[],
        )
        .map_err(unavailable)?;
    let rows: HashMap<u32, i64> = conn
        .query("SELECT writer_group, epoch FROM book_writer_group", &[])
        .map_err(unavailable)?
        .iter()
        .map(|row| (row.get::<_, i32>(0) as u32, row.get::<_, i64>(1)))
        .collect();
    let mut seeds = Vec::new();
    for group in 0..count {
        let groups = Groups::new(group, count).map_err(StoreError::Invalid)?;
        let owned: Vec<i64> = heads
            .iter()
            .filter(|row| owned_in_row(groups, row))
            .map(|row| row.get::<_, i64>(2))
            .collect();
        let open = owned.iter().copied().filter(|epoch| *epoch >= 0).max();
        // At one group every row is the one group's (`raise`).
        let row = if count == 1 {
            rows.values().copied().max()
        } else {
            rows.get(&group).copied().filter(|_| group > 0)
        };
        match (open.max(row), owned.is_empty()) {
            (Some(epoch), _) => seeds.push((group, epoch)),
            // Only heads let go here: -1, the seed's word for them.
            (None, false) => seeds.push((group, -1)),
            (None, true) => {}
        }
    }
    Ok(seeds)
}

/// What the stamp writes, locked before it writes any of it, in the raise's
/// order: the control head, the group rows at generation 0, then every head
/// at generation 0 by name. A takeover waits at the control head, holding
/// nothing. An open of a move locks its group's epoch, then its head: a
/// stamp that took the heads first would cross it. False, and nothing locked,
/// where no row is left to stamp with `generation`: a raise holds the control
/// head while its COMMIT waits, longer than a migrate's statement may.
pub(super) fn lock_unstamped(tx: &mut transaction::Tx<'_>, generation: i32) -> Result<bool> {
    let unstamped: bool = tx
        .query_one(
            "SELECT EXISTS (SELECT FROM book_partition_head WHERE generation = 0)
                OR EXISTS (SELECT FROM book_writer_group WHERE generation = 0)
                OR EXISTS (SELECT FROM book_writer_took_over AS took WHERE generation = 0
                            AND NOT EXISTS (SELECT FROM book_writer_took_over AS stamped
                                             WHERE stamped.generation = $1
                                               AND stamped.epoch = took.epoch))",
            &[&generation],
        )
        .map_err(unavailable)?
        .get(0);
    if !unstamped {
        return Ok(false);
    }
    for locks in [
        "SELECT 1 FROM book_partition_head WHERE partition = 'control' FOR UPDATE",
        "SELECT 1 FROM book_writer_group WHERE generation = 0 ORDER BY writer_group FOR UPDATE",
        "SELECT 1 FROM book_partition_head WHERE generation = 0 ORDER BY partition FOR UPDATE",
    ] {
        tx.execute(locks, &[]).map_err(unavailable)?;
    }
    Ok(true)
}
