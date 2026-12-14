//! The lake's half of the ownership record's seed (M2 2.4, 2.5; v32 item
//! 1's stage, part 2): what one of the lake's databases holds of its items
//! -- each dataset and range, and the lake's `control` -- read by its
//! migrate container and seeded in the record by `meridian_member::record`,
//! which keeps the greatest epoch across databases and decides, once every
//! database has seeded, that each item has an open head somewhere.

use std::collections::HashMap;

use meridian_changes::assignment::Head;
use postgres::GenericClient;

use super::*;

/// What one of the lake's databases holds for the record's seed (M2 2.5):
/// each writer group's epoch and each item's head.
#[derive(Debug, Clone, Default)]
pub struct SeedHeld {
    pub epochs: Vec<(u32, i64)>,
    pub heads: Vec<Head>,
}

impl PostgresStore {
    /// What this database holds for the record's seed, at `count` writer
    /// groups, this database `database` of `databases`:
    /// [`Self::seed_epochs`] and [`Self::seed_heads`] read in one
    /// `REPEATABLE READ`, read-only transaction, one snapshot of the
    /// database, so a writer committing meanwhile is read wholly or not at
    /// all (review-b1-rows-1-2 F2). Read on a connection as the pool gives
    /// it: a look that raises nothing.
    pub fn seed_held(&self, count: u32, database: u32, databases: u32) -> Result<SeedHeld> {
        self.snapshot(|tx| {
            let epochs = epochs_in(tx, count)?;
            meridian_changes::moves::points::reached("lake.seed.read", "seed")
                .map_err(StoreError::Unavailable)?;
            Ok(SeedHeld {
                epochs,
                heads: heads_in(tx, count, database, databases)?,
            })
        })
    }

    /// `read` in one `REPEATABLE READ`, read-only transaction.
    fn snapshot<T>(
        &self,
        read: impl FnOnce(&mut postgres::Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut conn = self.pool.get().map_err(unavailable)?;
        let mut tx = conn
            .build_transaction()
            .isolation_level(postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .map_err(unavailable)?;
        let held = read(&mut tx)?;
        tx.commit().map_err(unavailable)?;
        Ok(held)
    }

    /// Each writer group's epoch to seed its seat from, at `count` groups
    /// (M2 2.5; `ownership_seed_seat`): the greatest of the open ranges the
    /// group owns in this database (`owned_in_row`), its own row
    /// (`lake_writer_group`; at one group, every row) and, for group 0, the
    /// control head. -1 for a group that holds only pointer ranges here and
    /// no row: reported, not refused here, since the store's last migrate
    /// container decides across its databases (`ownership_check_seed`). A
    /// group holding nothing here is left out: another of the lake's
    /// databases seeds it, and the record keeps the greatest.
    pub fn seed_epochs(&self, count: u32) -> Result<Vec<(u32, i64)>> {
        self.snapshot(|tx| epochs_in(tx, count))
    }

    /// This database's items for the record's seed, at `count` writer
    /// groups, this database `database` of `databases` (M2 2.5): each
    /// dataset's and range's group its `writer_group`, else its dataset's
    /// rendezvous owner at the count (a range stays with its dataset's group
    /// until moved); its epoch, -1 for a move's pointer; the takeover's time
    /// that raised it there, where `lake_writer_took_over` keeps one. A row
    /// no one has written (head 0) is this database's only where it is the
    /// home of its group, and a written row of the item in another database
    /// outranks it. The lake's `control` (M2 2.2, a reserved item) is
    /// database 0's, at group 0.
    pub fn seed_heads(&self, count: u32, database: u32, databases: u32) -> Result<Vec<Head>> {
        self.snapshot(|tx| heads_in(tx, count, database, databases))
    }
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
            "SELECT dataset, writer_group, epoch, head FROM lake_partition ORDER BY dataset",
            &[],
        )
        .map_err(unavailable)?
    {
        let partition: String = row.get(0);
        let named: Option<i32> = row.get(1);
        let epoch: i64 = row.get(2);
        let written: i64 = row.get(3);
        let named = named
            .and_then(|group| u32::try_from(group).ok())
            .filter(|group| *group < count);
        let group = named.unwrap_or_else(|| {
            meridian_changes::groups::owner(crate::range::dataset_of(&partition), count)
        });
        let pointer = epoch == meridian_changes::moves::POINTER_EPOCH;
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
            "SELECT dataset, writer_group, epoch FROM lake_partition",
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
        let groups = meridian_changes::groups::Groups::new(group, count)
            .map_err(StoreError::Unavailable)?;
        let owned: Vec<i64> = ranges
            .iter()
            .filter(|row| owned_in_row(groups, row))
            .map(|row| row.get::<_, i64>(2))
            .collect();
        let open = owned.iter().copied().filter(|epoch| *epoch >= 0).max();
        let own = if count == 1 {
            rows.values().copied().max()
        } else {
            rows.get(&group).copied().filter(|_| group > 0)
        };
        let control = control.filter(|_| group == 0);
        match (open.max(own).max(control), owned.is_empty()) {
            (Some(epoch), _) => seeds.push((group, epoch)),
            (None, false) => seeds.push((group, meridian_changes::moves::POINTER_EPOCH)),
            (None, true) => {}
        }
    }
    Ok(seeds)
}
