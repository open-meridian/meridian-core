//! The lake's half of the ownership record's seed (M2 2.4, 2.5; v32 item
//! 1's stage, part 2): what one of the lake's databases holds of its items
//! -- each dataset and range, and the lake's `control` -- read by its
//! migrate container and seeded in the record by `meridian_member::record`,
//! which keeps the greatest epoch across databases and decides, once every
//! database has seeded, that each item has an open head somewhere.

use std::collections::HashMap;

use meridian_changes::assignment::Head;
use meridian_changes::transaction;
use postgres::GenericClient;

use super::*;

/// What one of the lake's databases holds for the record's seed (M2 2.5):
/// each writer group's epoch, each item's head and each shard fence.
#[derive(Debug, Clone, Default)]
pub struct SeedHeld {
    pub epochs: Vec<(u32, i64)>,
    pub heads: Vec<Head>,
    pub shards: Vec<meridian_changes::seat::ShardFence>,
}

impl PostgresStore {
    /// What this database holds for the record's seed, at `count` writer
    /// groups, this database `database` of `databases`:
    /// [`Self::seed_epochs`], [`Self::seed_heads`] and
    /// [`Self::seed_shards`] read in one
    /// `REPEATABLE READ`, read-only transaction, one snapshot of the
    /// database, so a writer committing meanwhile is read wholly or not at
    /// all (review-b1-rows-1-2 F2). Read on a connection as the pool gives
    /// it: a look that raises nothing. Refused on a server in recovery,
    /// asked in the same snapshot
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
            meridian_changes::moves::points::reached("lake.seed.read", "seed")
                .map_err(StoreError::Unavailable)?;
            Ok(SeedHeld {
                epochs,
                heads: heads_in(tx, count, database, databases)?,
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

    /// Each writer group's epoch to seed its seat from, at `count` groups
    /// (M2 2.5; `ownership_seed_seat`): the greatest of the open ranges the
    /// group owns in this database (`owned_in_row`), its own row
    /// (`lake_writer_group`; at one group, every row) and, for group 0, the
    /// control head. Group 0's own row is that head in database 0, and
    /// `lake_writer_group` row 0 in a database past the first
    /// (`look::own_row`), where the group leading the database raises the
    /// control head too: both are counted, the greater taken. -1 for a group that holds only pointer ranges here and
    /// no row: reported, not refused here, since the store's last migrate
    /// container decides across its databases (`ownership_check_seed`). A
    /// group holding nothing here is left out: another of the lake's
    /// databases seeds it, and the record keeps the greatest. The record
    /// raises a seat to it only where no take has ever set the seat, and
    /// moves its sequence past it either way: a range moved into a group
    /// stands above that group's seat, which stays as its last holder took
    /// it.
    pub fn seed_epochs(&self, count: u32) -> Result<Vec<(u32, i64)>> {
        self.snapshot(|tx| epochs_in(tx, count))
    }

    /// This database's items for the record's seed, at `count` writer
    /// groups, this database `database` of `databases` (M2 2.5): each
    /// dataset's and range's group its `writer_group`, else its dataset's
    /// rendezvous owner at the count (a split's child that names none is given
    /// its nearest recorded ancestor's group by the record's own seed, 0047);
    /// its epoch, -1 for a move's pointer; the takeover's time
    /// that raised it there, where `lake_writer_took_over` keeps one. A row
    /// no one has written (head 0) is this database's only where it is the
    /// home of its group, and a written row of the item in another database
    /// outranks it. A range a split closed is left out: no item. The lake's
    /// `control` (M2 2.2, a reserved item) is database 0's, at group 0.
    pub fn seed_heads(&self, count: u32, database: u32, databases: u32) -> Result<Vec<Head>> {
        self.snapshot(|tx| heads_in(tx, count, database, databases))
    }

    /// The shard fences this database keeps (`lake_shard_fence`), for the
    /// record's seed (M2 2.4, 2.5: "the per-group epoch tables and shard
    /// fences included"; ruled 2026-12-14): each (instance, shard) and its
    /// epoch. The record keeps the greatest across stores and databases.
    pub fn seed_shards(&self) -> Result<Vec<meridian_changes::seat::ShardFence>> {
        self.snapshot(|tx| shards_in(tx))
    }
}

fn shards_in(conn: &mut impl GenericClient) -> Result<Vec<meridian_changes::seat::ShardFence>> {
    Ok(conn
        .query(
            "SELECT instance, shard, epoch FROM lake_shard_fence ORDER BY instance, shard",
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
            "SELECT epoch, max(at_ns) FROM lake_writer_took_over GROUP BY epoch",
            &[],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    let mut heads = Vec::new();
    if database == 0 {
        if let Some(row) = conn
            .query_opt(
                "SELECT epoch FROM lake_change_head WHERE partition = 'control'",
                &[],
            )
            .map_err(unavailable)?
        {
            let epoch: i64 = row.get(0);
            heads.push(Head {
                item: meridian_changes::CONTROL.to_string(),
                writer_group: 0,
                epoch,
                valid_from_ns: took.get(&epoch).copied(),
                written: true,
                named: false,
            });
        }
    }
    for row in conn
        .query(
            // A range a split closed is no item: it admits no write and has
            // no writer to fence; its rows are read up to its close through
            // the store's lineage (review-b1-rows-1-2 F10; M2 2.2's states
            // are `open` and `moving`).
            "SELECT dataset, writer_group, epoch, head, state FROM lake_partition
              WHERE closed_at IS NULL ORDER BY dataset",
            &[],
        )
        .map_err(unavailable)?
    {
        let partition: String = row.get(0);
        let named: Option<i32> = row.get(1);
        let written: i64 = row.get(3);
        let pointer = row.get::<_, &str>(4) == meridian_changes::moves::LET_GO;
        // A row a move let go is reported at -1, the seed's word for it
        // (`meridian_changes::assignment::seed`), whatever token it keeps.
        let epoch: i64 = if pointer { -1 } else { row.get(2) };
        let named = named
            .and_then(|group| u32::try_from(group).ok())
            .filter(|group| *group < count);
        let group = named.unwrap_or_else(|| {
            meridian_changes::groups::owner(crate::range::dataset_of(&partition), count)
        });
        let home = meridian_changes::databases::of_group(group, databases.max(1)) == database;
        if !pointer && written <= 0 && !home {
            continue;
        }
        heads.push(Head {
            valid_from_ns: (!pointer).then(|| took.get(&epoch).copied()).flatten(),
            item: partition,
            writer_group: group,
            epoch,
            written: written > 0,
            named: named.is_some(),
        });
    }
    Ok(heads)
}

/// [`PostgresStore::seed_epochs`], in the snapshot `conn` reads. Every row
/// of `lake_writer_group` is its group's own, row 0 group 0's
/// (`look::own_row`).
fn epochs_in(conn: &mut impl GenericClient, count: u32) -> Result<Vec<(u32, i64)>> {
    let control: Option<i64> = conn
        .query_opt(
            "SELECT epoch FROM lake_change_head WHERE partition = 'control'",
            &[],
        )
        .map_err(unavailable)?
        .map(|row| row.get(0));
    let ranges = conn
        .query(
            // A row a move let go reads -1, the seed's word for it
            // (`meridian_changes::assignment::seed`).
            "SELECT dataset, writer_group,
                    CASE WHEN state = 'let-go' THEN -1 ELSE epoch END
               FROM lake_partition",
            &[],
        )
        .map_err(unavailable)?;
    let rows: std::collections::HashMap<u32, i64> = conn
        .query("SELECT writer_group, epoch FROM lake_writer_group", &[])
        .map_err(unavailable)?
        .iter()
        .map(|row| (row.get::<_, i32>(0) as u32, row.get::<_, i64>(1)))
        .collect();
    let mut seeds = Vec::new();
    for group in 0..count {
        let groups =
            meridian_changes::groups::Groups::new(group, count).map_err(StoreError::Unavailable)?;
        let owned: Vec<i64> = ranges
            .iter()
            .filter(|row| owned_in_row(groups, row))
            .map(|row| row.get::<_, i64>(2))
            .collect();
        let open = owned.iter().copied().filter(|epoch| *epoch >= 0).max();
        let own = if count == 1 {
            rows.values().copied().max()
        } else {
            rows.get(&group).copied()
        };
        let control = control.filter(|_| group == 0);
        match (open.max(own).max(control), owned.is_empty()) {
            (Some(epoch), _) => seeds.push((group, epoch)),
            // Only rows let go here: -1, the seed's word for them.
            (None, false) => seeds.push((group, -1)),
            (None, true) => {}
        }
    }
    Ok(seeds)
}

/// What the stamp writes, locked before it writes any of it, in the raise's
/// order: the control head, the group rows at generation 0, then every range
/// at generation 0 by name. A takeover waits at the control head, holding
/// nothing. An open of a move locks its group's epoch, then its range: a
/// stamp that took the ranges first would cross it. False, and nothing locked,
/// where no row is left to stamp with `generation`: a raise holds the control
/// head while its COMMIT waits, longer than a migrate's statement may.
pub(super) fn lock_unstamped(tx: &mut transaction::Tx<'_>, generation: i32) -> Result<bool> {
    let unstamped: bool = tx
        .query_one(
            "SELECT EXISTS (SELECT FROM lake_change_head WHERE generation = 0)
                OR EXISTS (SELECT FROM lake_partition WHERE generation = 0)
                OR EXISTS (SELECT FROM lake_writer_group WHERE generation = 0)
                OR EXISTS (SELECT FROM lake_writer_took_over AS took WHERE generation = 0
                            AND NOT EXISTS (SELECT FROM lake_writer_took_over AS stamped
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
        "SELECT 1 FROM lake_change_head WHERE partition = 'control' FOR UPDATE",
        "SELECT 1 FROM lake_writer_group WHERE generation = 0 ORDER BY writer_group FOR UPDATE",
        "SELECT 1 FROM lake_partition WHERE generation = 0 ORDER BY dataset FOR UPDATE",
    ] {
        tx.execute(locks, &[]).map_err(unavailable)?;
    }
    Ok(true)
}
